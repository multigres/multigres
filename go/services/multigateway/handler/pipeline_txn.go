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

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/sqltypes"
)

// Implicit pipeline transactions (extended query protocol).
//
// PostgreSQL runs every statement between two Sync messages in one implicit
// transaction: if any of them fails, everything since the last Sync is rolled
// back (exec_execute_message sets XACT_FLAGS_PIPELINING instead of committing;
// finish_xact_command at Sync does the commit). The statements in
// commitsAtExecute (transaction statements, VACUUM, CREATE DATABASE, …) are
// the exception — they commit at Execute. (PostgreSQL additionally restricts
// what may follow them in the same pipeline — e.g. a second VACUUM is refused
// with 25001 — a divergence the gateway does not yet mirror.)
//
// The gateway mirrors this with the same machinery the simple-query
// multi-statement path uses (executeWithImplicitTransaction): a synthetic
// deferred BEGIN when HandleExecute learns the pipeline continues past the
// statement (Conn.PipelineContinues — the protocol server's non-blocking peek
// at the next buffered message byte), and a synthetic COMMIT at HandleSync,
// or a ROLLBACK if anything in the batch errored. The common single-statement
// cycle (Parse/Bind/Execute/Sync) arrives in one write, so the peek sees the
// trailing Sync and the Execute keeps the one-round-trip autocommit path.
// When the peek cannot see the next message it reports the pipeline as
// continuing, and the statement commits at Sync inside the implicit
// transaction — PostgreSQL's own behavior for every extended-protocol
// statement, at the cost of a reserved connection and a COMMIT round trip for
// that rare split. Either way the client observes the commit while waiting on
// the same Sync.

// silentResultCallback discards results. Used for the synthetic
// BEGIN/COMMIT/ROLLBACK statements of the implicit pipeline transaction, whose
// command tags must not reach the client.
func silentResultCallback(context.Context, *sqltypes.Result) error { return nil }

// beginImplicitPipelineTxn opens the implicit transaction for a pipelined
// Execute: a synthetic BEGIN, deferred like a user BEGIN (PendingBeginQuery),
// so it costs no backend round trip of its own — the next routed statement
// carries it.
func (h *MultigatewayHandler) beginImplicitPipelineTxn(ctx context.Context, conn *server.Conn, state *MultigatewayConnectionState) error {
	beginStmt := ast.NewBeginStmt()
	stmtCtx, cancel := h.statementTimeoutCtx(ctx, state, beginStmt)
	defer cancel()
	if _, err := h.executor.StreamExecute(stmtCtx, conn, state, beginStmt.SqlString(), beginStmt, silentResultCallback); err != nil {
		return err
	}
	// The real transaction primitive sets these while executing the synthetic
	// BEGIN. Keep them here too so unit-test executors that only record the
	// statement still observe PostgreSQL's in-transaction/deferred-BEGIN state.
	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	state.PendingBeginQuery = "BEGIN"
	state.ActiveTransactionBeginQuery = "BEGIN"
	state.BeginTransaction()
	state.SetImplicitPipelineTxn(true)
	return nil
}

// commitImplicitPipelineTxn concludes the implicit pipeline transaction with a
// synthetic COMMIT, as PostgreSQL's finish_xact_command does at Sync. On a
// commit failure (e.g. a deferred constraint), the transaction is rolled back
// and the error returned so the client sees ErrorResponse before
// ReadyForQuery — nothing from the batch commits, matching PostgreSQL.
func (h *MultigatewayHandler) commitImplicitPipelineTxn(ctx context.Context, conn *server.Conn, state *MultigatewayConnectionState) error {
	commitStmt := ast.NewCommitStmt()
	stmtCtx, cancel := h.statementTimeoutCtx(ctx, state, commitStmt)
	defer cancel()
	_, err := h.executor.StreamExecute(stmtCtx, conn, state, commitStmt.SqlString(), commitStmt, silentResultCallback)
	if err != nil {
		h.rollbackImplicitPipelineTxn(ctx, conn, state)
		return err
	}
	conn.SetTxnStatus(protocol.TxnStatusIdle)
	state.PendingBeginQuery = ""
	state.ActiveTransactionBeginQuery = ""
	state.CommitTransaction()
	state.SetImplicitPipelineTxn(false)
	return nil
}

// rollbackImplicitPipelineTxn aborts the implicit pipeline transaction,
// discarding every statement since the last Sync. Best effort: the backend
// reservation is released by the ROLLBACK when one exists, and the gateway
// state is reset regardless.
func (h *MultigatewayHandler) rollbackImplicitPipelineTxn(ctx context.Context, conn *server.Conn, state *MultigatewayConnectionState) {
	rollbackStmt := ast.NewRollbackStmt()
	stmtCtx, cancel := h.statementTimeoutCtx(ctx, state, rollbackStmt)
	defer cancel()
	_, _ = h.executor.StreamExecute(stmtCtx, conn, state, rollbackStmt.SqlString(), rollbackStmt, silentResultCallback)
	conn.SetTxnStatus(protocol.TxnStatusIdle)
	state.PendingBeginQuery = ""
	state.ActiveTransactionBeginQuery = ""
	state.RollbackTransaction()
	state.SetImplicitPipelineTxn(false)
}

// handleImplicitPipelineTxnStmt applies PostgreSQL's transaction-statement
// semantics inside an open implicit pipeline transaction, mirroring what
// executeWithImplicitTransaction does for the simple-query batch:
//
//   - SAVEPOINT / ROLLBACK TO / RELEASE: refused — PostgreSQL treats the
//     session as outside a transaction block until a user BEGIN adopts it —
//     and the implicit transaction aborts.
//   - BEGIN / START TRANSACTION: adopts the implicit transaction into an
//     explicit block (PostgreSQL's TBLOCK_IMPLICIT_INPROGRESS →
//     BeginTransactionBlock), keeping prior statements; nothing runs on the
//     backend. Options (isolation level, access mode) are honored only while
//     the deferred BEGIN hasn't materialized, as PostgreSQL requires SET
//     TRANSACTION before any query.
//   - COMMIT / ROLLBACK: PostgreSQL warns "there is no transaction in
//     progress" and ends the block; the warning is emitted here and the
//     regular transaction primitive then performs the actual COMMIT/ROLLBACK
//     (handled=false). AND CHAIN is refused, as PostgreSQL refuses it in an
//     implicit block.
//
// Returns handled=true when the statement was fully answered (or refused)
// here and must not reach the executor.
func (h *MultigatewayHandler) handleImplicitPipelineTxnStmt(
	ctx context.Context,
	conn *server.Conn,
	state *MultigatewayConnectionState,
	stmt ast.Stmt,
	callback func(ctx context.Context, result *sqltypes.Result) error,
) (bool, error) {
	if !state.InImplicitPipelineTxn() {
		return false, nil
	}
	txStmt, ok := stmt.(*ast.TransactionStmt)
	if !ok {
		return false, nil
	}

	switch txStmt.Kind {
	case ast.TRANS_STMT_SAVEPOINT, ast.TRANS_STMT_ROLLBACK_TO, ast.TRANS_STMT_RELEASE:
		h.rollbackImplicitPipelineTxn(ctx, conn, state)
		return true, savepointOutsideBlockError(txStmt.Kind)
	}

	if ast.IsBeginStatement(stmt) {
		if txStmt.Options != nil && len(txStmt.Options.Items) > 0 {
			if state.PendingBeginQuery != "" {
				// BEGIN still deferred — adopt the user's isolation level / access mode.
				state.PendingBeginQuery = stmt.SqlString()
				state.ActiveTransactionBeginQuery = state.PendingBeginQuery
			} else {
				// Backend transaction already has queries executed.
				// PostgreSQL rejects this with SQLSTATE 25001.
				h.rollbackImplicitPipelineTxn(ctx, conn, state)
				return true, mterrors.NewPgError("ERROR", mterrors.PgSSActiveTransaction,
					"SET TRANSACTION ISOLATION LEVEL must be called before any query", "")
			}
		}
		// The block is explicit from here on; Sync no longer commits it.
		state.SetImplicitPipelineTxn(false)
		// BEGIN is in commitsAtExecute, so mirror notePipelinedExecute's
		// bookkeeping for the statement the executor never sees.
		state.SetPipelining(false)
		return true, callback(ctx, &sqltypes.Result{CommandTag: "BEGIN"})
	}

	if ast.IsCommitStatement(stmt) || ast.IsRollbackStatement(stmt) {
		if txStmt.Chain {
			h.rollbackImplicitPipelineTxn(ctx, conn, state)
			return true, transactionChainOutsideBlockError(txStmt.Kind)
		}
		// COMMIT/ROLLBACK ends the implicit block but PostgreSQL warns that
		// no explicit transaction is in progress. The statement itself still
		// executes through the regular transaction primitive.
		if err := callback(ctx, implicitConclusionWarning()); err != nil {
			return true, err
		}
		return false, nil
	}

	// PREPARE TRANSACTION and other transaction forms fall through to the
	// executor; the backend refuses them inside a transaction block itself.
	return false, nil
}
