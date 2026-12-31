// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package handler

import (
	"context"
	"time"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/sqltypes"
)

func transactionChainOutsideBlockError(kind ast.TransactionStmtKind) error {
	command := "COMMIT"
	if kind == ast.TRANS_STMT_ROLLBACK {
		command = "ROLLBACK"
	}
	return mterrors.NewPgError("ERROR", mterrors.PgSSNoActiveTransaction,
		command+" AND CHAIN can only be used in transaction blocks", "")
}

func savepointOutsideBlockError(kind ast.TransactionStmtKind) error {
	command := "SAVEPOINT"
	switch kind {
	case ast.TRANS_STMT_ROLLBACK_TO:
		command = "ROLLBACK TO SAVEPOINT"
	case ast.TRANS_STMT_RELEASE:
		command = "RELEASE SAVEPOINT"
	}
	return mterrors.NewPgError("ERROR", mterrors.PgSSNoActiveTransaction,
		command+" can only be used in transaction blocks", "")
}

func implicitConclusionWarning() *sqltypes.Result {
	return &sqltypes.Result{Notices: []*mterrors.PgDiagnostic{
		mterrors.NewPgNotice("WARNING", mterrors.PgSSNoActiveTransaction, "there is no transaction in progress", ""),
	}}
}

// implicitRollbackTimeout bounds the ROLLBACK the gateway sends on its own to
// end an implicit transaction that failed.
const implicitRollbackTimeout = 5 * time.Second

// implicitRollbackCtx returns the context for the ROLLBACK the gateway sends on
// its own to end an implicit transaction. It keeps what ctx carries (the caller
// identity, the logging task, the trace) and not its cancellation: the
// statement that failed may have failed because a cancel request, or the
// client going away, ended ctx, and a ROLLBACK sent with an ended context
// never reaches the multipooler. The gateway would then forget the reserved
// backend while its transaction is still open, holding its locks until the
// multipooler reaps it for inactivity. The ROLLBACK is the gateway's own
// cleanup, not something the client can cancel, so it gets its own bound.
func implicitRollbackCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), implicitRollbackTimeout)
}

// executeWithImplicitTransaction handles multi-statement batches by:
// - Injecting synthetic BEGIN at start and after each COMMIT/ROLLBACK
// - Tracking implicit vs explicit transaction segments
// - Auto-ROLLBACK on failure in implicit segments (matching PostgreSQL behavior)
// - Auto-COMMIT at end of implicit segments
//
// This preserves PostgreSQL's "adoption" semantics where BEGIN mid-batch adopts
// preceding statements into the explicit transaction.
//
// If already in a transaction, it continues without injecting BEGIN but still
// handles mid-batch COMMIT/ROLLBACK that may start new implicit segments.
//
// # CommandComplete deferral for the last statement
//
// When PostgreSQL executes a multi-statement simple query like "S1; S2; S3;",
// it wraps them in an implicit transaction. It commits the transaction *before*
// sending the last statement's CommandComplete. If the commit fails (e.g.,
// deferred constraint violation, serialization failure), the last statement's
// CommandComplete is replaced by an ErrorResponse:
//
//	→ CommandComplete (S1)
//	→ CommandComplete (S2)
//	→ ErrorResponse         ← replaces S3's CommandComplete; commit failed
//	→ ReadyForQuery 'I'     ← back to idle, nothing committed
//
// We replicate this behavior by intercepting the callback for the last statement
// in an implicit transaction. DataRow and RowDescription messages stream normally
// (we can't and shouldn't hold back potentially millions of rows), but the
// CommandComplete (identified by a non-empty CommandTag on the Result) is held
// until the commit succeeds. If the commit fails, the held CommandComplete is
// discarded and the client sees an ErrorResponse instead — exactly matching
// PostgreSQL's wire protocol behavior.
//
// See exec_simple_query() in postgres.c (line ~1290) for PostgreSQL's implementation.
func (h *MultigatewayHandler) executeWithImplicitTransaction(
	ctx context.Context,
	conn *server.Conn,
	state *MultigatewayConnectionState,
	queryStr string,
	stmts []ast.Stmt,
	callback func(ctx context.Context, result *sqltypes.Result) error,
) error {
	// recordTableMetrics emits per-table metrics for a single statement's ExecuteResult.
	dbNamespace := conn.Database()
	recordTableMetrics := func(result *ExecuteResult, stmt ast.Stmt) {
		if result == nil {
			return
		}
		opName := stmt.StatementType()
		for _, t := range result.TablesUsed {
			h.metrics.tableQueries.Add(ctx, dbNamespace, t, opName)
		}
	}

	execute := func(stmt ast.Stmt) error {
		stmtCtx, cancel := h.statementTimeoutCtx(ctx, state, stmt)
		defer cancel()
		result, err := h.executor.StreamExecute(stmtCtx, conn, state, stmt.SqlString(), stmt, callback)
		recordTableMetrics(result, stmt)
		return err
	}
	// silentExecute runs a statement without sending results to the client.
	// Used for synthetic BEGIN/COMMIT/ROLLBACK injected by implicit transaction handling.
	silentExecute := func(stmt ast.Stmt) error {
		stmtCtx, cancel := h.statementTimeoutCtx(ctx, state, stmt)
		defer cancel()
		_, err := h.executor.StreamExecute(stmtCtx, conn, state, stmt.SqlString(), stmt,
			func(context.Context, *sqltypes.Result) error { return nil })
		return err
	}

	rollbackImplicit := func() {
		rollbackStmt := ast.NewRollbackStmt()
		rollbackCtx, cancel := implicitRollbackCtx(ctx)
		defer cancel()
		_, _ = h.executor.StreamExecute(rollbackCtx, conn, state, rollbackStmt.SqlString(), rollbackStmt,
			func(context.Context, *sqltypes.Result) error { return nil })
		conn.SetTxnStatus(protocol.TxnStatusIdle)
		state.PendingBeginQuery = ""
		state.ActiveTransactionBeginQuery = ""
		state.RollbackTransaction()
	}

	// If already in a transaction, don't inject BEGIN at start
	needsBegin := !conn.IsInTransaction()
	// An implicit pipeline transaction opened by the extended protocol IS the
	// implicit block this machine manages — adopt it as such, so the batch's
	// transaction statements get their implicit-block semantics at the moment
	// they execute (BEGIN adopts, COMMIT/ROLLBACK warn, savepoints refuse) and
	// the batch's end commits it, exactly as exec_simple_query does for a
	// simple query arriving mid-pipeline.
	isImplicitTx := state.InImplicitPipelineTxn()

	// heldCommandTag stores the CommandTag (e.g., "SELECT 42", "INSERT 0 1") from the
	// last statement's final callback when we're in an implicit transaction. We hold it
	// here instead of sending it immediately so we can attempt the commit first. If the
	// commit succeeds, we flush it to the client. If the commit fails, we discard it —
	// the client sees an ErrorResponse instead of a CommandComplete.
	var heldCommandTag string

	for i, stmt := range stmts {
		// Inject BEGIN if needed (start of batch or after COMMIT/ROLLBACK)
		if needsBegin {
			if err := silentExecute(ast.NewBeginStmt()); err != nil {
				return err
			}
			// The real transaction primitive sets these while executing the synthetic
			// BEGIN. Keep them here too so unit-test executors that only record the
			// statement still observe PostgreSQL's in-transaction/deferred-BEGIN state.
			conn.SetTxnStatus(protocol.TxnStatusInBlock)
			state.PendingBeginQuery = "BEGIN"
			state.ActiveTransactionBeginQuery = "BEGIN"
			state.BeginTransaction()
			needsBegin = false
			isImplicitTx = true
		}

		// A synthetic BEGIN makes the physical backend transactional, but PostgreSQL
		// still treats savepoint commands as outside an explicit transaction until a
		// user BEGIN adopts the implicit block.
		if txStmt, ok := stmt.(*ast.TransactionStmt); ok && isImplicitTx {
			switch txStmt.Kind {
			case ast.TRANS_STMT_SAVEPOINT, ast.TRANS_STMT_ROLLBACK_TO, ast.TRANS_STMT_RELEASE:
				rollbackImplicit()
				return savepointOutsideBlockError(txStmt.Kind)
			}
		}

		// User's BEGIN - skip execution (we already started), mark as explicit.
		// Still send a result to the client so the response count matches their statements.
		//
		// If the user's BEGIN has transaction options (e.g., ISOLATION LEVEL SERIALIZABLE),
		// we must preserve them. Two cases:
		//   - PendingBeginQuery is set (deferred, no backend call yet): replace it with
		//     the user's full BEGIN so the options are sent when the connection is created.
		//   - PendingBeginQuery is empty (backend already has plain BEGIN + queries ran):
		//     error out matching PostgreSQL behavior — SET TRANSACTION ISOLATION LEVEL
		//     must be called before any query.
		if ast.IsBeginStatement(stmt) {
			wasImplicitTx := isImplicitTx
			isImplicitTx = false
			// The block is explicit from here on; neither this batch's end nor
			// a pipeline's Sync may commit it. Cleared here, at execution time:
			// a BEGIN later in the batch that an earlier failure prevents from
			// running must leave the pipeline transaction's conclusion intact.
			state.SetImplicitPipelineTxn(false)
			if txStmt, ok := stmt.(*ast.TransactionStmt); ok && txStmt.Options != nil && len(txStmt.Options.Items) > 0 {
				if state.PendingBeginQuery != "" {
					// BEGIN still deferred — adopt the user's isolation level / access mode.
					state.PendingBeginQuery = stmt.SqlString()
					state.ActiveTransactionBeginQuery = state.PendingBeginQuery
				} else {
					// Backend transaction already has queries executed.
					// PostgreSQL rejects this with SQLSTATE 25001.
					// Rollback the implicit transaction before returning the error.
					if wasImplicitTx {
						rollbackImplicit()
					}
					return mterrors.NewPgError("ERROR", mterrors.PgSSActiveTransaction,
						"SET TRANSACTION ISOLATION LEVEL must be called before any query", "")
				}
			}
			if err := callback(ctx, &sqltypes.Result{CommandTag: "BEGIN"}); err != nil {
				return err
			}
			continue
		}

		// User's COMMIT/ROLLBACK - execute and prepare for next segment.
		if ast.IsCommitStatement(stmt) || ast.IsRollbackStatement(stmt) {
			txStmt, _ := stmt.(*ast.TransactionStmt)
			if txStmt != nil && txStmt.Chain && isImplicitTx {
				// PostgreSQL rejects COMMIT/ROLLBACK AND CHAIN in the implicit
				// transaction block created for a multi-statement Query message.
				// Roll back the synthetic transaction before surfacing the error so
				// preceding statements in this batch do not commit.
				rollbackImplicit()
				return transactionChainOutsideBlockError(txStmt.Kind)
			}
			if isImplicitTx {
				// COMMIT/ROLLBACK ends the implicit segment but PostgreSQL warns that
				// no explicit transaction is in progress.
				if err := callback(ctx, implicitConclusionWarning()); err != nil {
					return err
				}
			}
			if err := execute(stmt); err != nil {
				return err
			}
			if txStmt != nil && txStmt.Chain {
				needsBegin = false
			} else {
				needsBegin = true
			}
			isImplicitTx = false
			continue
		}

		// Regular statement execution.
		//
		// For the last statement in an implicit transaction, we use an intercepting
		// callback that defers the CommandComplete. The streaming callback is invoked
		// multiple times per statement:
		//   - Intermediate calls: Fields + batched Rows, CommandTag="" → stream to client
		//   - Final call: last batch of Rows + CommandTag="SELECT 42"  → hold CommandTag
		//
		// We detect the final call by checking CommandTag != "". When we see it, we
		// save the CommandTag in heldCommandTag and forward the remaining rows/notices
		// without it. This causes the server to write DataRow messages but NOT the
		// CommandComplete message — that waits for the commit outcome.
		var execErr error
		if i == len(stmts)-1 && isImplicitTx {
			stmtCtx, cancel := h.statementTimeoutCtx(ctx, state, stmt)
			result, execErrInner := h.executor.StreamExecute(stmtCtx, conn, state, stmt.SqlString(), stmt,
				func(ctx context.Context, result *sqltypes.Result) error {
					if result.CommandTag != "" {
						// Hold the CommandTag — we'll send it after a successful commit,
						// or discard it if the commit fails.
						heldCommandTag = result.CommandTag

						// The final callback may also carry the last batch of rows and
						// any notices. Forward those immediately — only the CommandComplete
						// (derived from CommandTag) should be deferred.
						if len(result.Rows) > 0 || len(result.PassthroughBlock) > 0 || len(result.Fields) > 0 || len(result.Notices) > 0 {
							return callback(ctx, &sqltypes.Result{
								Fields:              result.Fields,
								Rows:                result.Rows,
								PassthroughBlock:    result.PassthroughBlock,
								PassthroughRowCount: result.PassthroughRowCount,
								Notices:             result.Notices,
							})
						}
						return nil
					}
					// Intermediate callback (rows streaming) — forward as-is.
					return callback(ctx, result)
				},
			)
			recordTableMetrics(result, stmt)
			execErr = execErrInner
			cancel()
		} else {
			execErr = execute(stmt)
		}
		if execErr != nil {
			if isImplicitTx {
				// Auto-rollback implicit transaction on failure.
				rollbackImplicit()
			} else if conn.TxnStatus() == protocol.TxnStatusInBlock && h.abortsTransactionOnError(execErr) {
				// Explicit transaction: enter aborted state only if the failing
				// statement left the transaction open. Transaction-ending statements
				// such as failed PREPARE TRANSACTION can return an error after the
				// backend has already gone idle; their primitive owns that transition.
				//
				// A gateway policy rejection (feature_not_supported) never reached the
				// backend, so with keep-transaction-on-gateway-rejection enabled we
				// leave the session in-block so the client can keep working, matching
				// backend state.
				conn.SetTxnStatus(protocol.TxnStatusFailed)
			}
			return execErr
		}
	}

	// Auto-commit if we ended in an implicit transaction.
	//
	// At this point, the last statement's DataRows have been streamed to the client,
	// but its CommandComplete is held in heldCommandTag. We now attempt the commit:
	//
	//   Commit succeeds → flush heldCommandTag → client sees CommandComplete
	//   Commit fails    → rollback, return error → client sees ErrorResponse
	//
	// This matches PostgreSQL's behavior in exec_simple_query(): the commit is
	// attempted before the last statement's CommandComplete is sent to the client.
	if isImplicitTx {
		// Commit may emit NoticeResponse diagnostics while firing deferred
		// constraint triggers. PostgreSQL sends those notices before the held
		// CommandComplete for the last statement in the implicit transaction, so use
		// a custom callback that forwards notices but suppresses the synthetic COMMIT
		// command tag.
		commitStmt := ast.NewCommitStmt()
		stmtCtx, cancel := h.statementTimeoutCtx(ctx, state, commitStmt)
		_, err := h.executor.StreamExecute(stmtCtx, conn, state, commitStmt.SqlString(), commitStmt, func(ctx context.Context, result *sqltypes.Result) error {
			if len(result.Notices) > 0 {
				return callback(ctx, &sqltypes.Result{Notices: result.Notices})
			}
			return nil
		})
		cancel()
		if err != nil {
			// Commit failed — rollback to clean up. The held CommandComplete is
			// discarded; the caller will send an ErrorResponse instead.
			rollbackImplicit()
			return err
		}
		conn.SetTxnStatus(protocol.TxnStatusIdle)
		state.PendingBeginQuery = ""
		state.ActiveTransactionBeginQuery = ""
		state.CommitTransaction()
		// Commit succeeded — now send the deferred CommandComplete for the last
		// statement. The client sees the full expected response sequence:
		// DataRow... → CommandComplete → ReadyForQuery.
		if heldCommandTag != "" {
			if err := callback(ctx, &sqltypes.Result{CommandTag: heldCommandTag}); err != nil {
				return err
			}
		}
	}

	return nil
}
