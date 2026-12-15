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

package engine

import (
	"context"
	"fmt"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/sqltypes"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// TransactionPrimitive handles transaction control statements (BEGIN, COMMIT, ROLLBACK).
//
// Key behaviors:
//   - BEGIN: Deferred execution - sets TxState to InTransaction and returns a synthetic
//     result without making a backend call. The actual BEGIN is sent with the first
//     real query via StreamExecute with reservation options.
//   - COMMIT: Concludes the transaction on all shards (removes the transaction
//     reservation reason; connections are fully released only if no other reasons
//     remain), syncs pending LISTEN/UNLISTEN subscriptions.
//   - ROLLBACK: Concludes the transaction on all shards (same reservation semantics
//     as COMMIT), discards pending LISTEN/UNLISTEN subscriptions.
//   - SAVEPOINT / RELEASE / ROLLBACK TO: Pass through to backend; on success, push
//     or pop the gateway's per-savepoint snapshot stack so SessionSettings and
//     gateway-managed variables track PostgreSQL's GUC stack semantics.
type TransactionPrimitive struct {
	// Kind is the type of transaction statement (BEGIN, COMMIT, ROLLBACK, etc.)
	Kind ast.TransactionStmtKind

	// SavepointName is the savepoint identifier for SAVEPOINT / RELEASE /
	// ROLLBACK TO statements. Empty for other kinds.
	SavepointName string

	// Chain is true for COMMIT AND CHAIN / ROLLBACK AND CHAIN.
	Chain bool

	// Query is the original Query string for this statement.
	Query string

	// TableGroup is the target tablegroup (used for COMMIT/ROLLBACK routing).
	TableGroup string

	// metrics records transaction duration and count. Nil-safe: if nil,
	// metrics are silently skipped (e.g., in tests without OTel setup).
	metrics *TransactionMetrics

	// catalog is where the transaction's sharded table changes are recorded:
	// the statement that ends the transaction also ends its catalog
	// transaction there (see catalog_transaction.go). Nil when sharded table
	// DDL is not enabled, in which case no session has a catalog transaction.
	catalog ShardedTableCatalog
}

// NewTransactionPrimitive creates a new TransactionPrimitive.
func NewTransactionPrimitive(kind ast.TransactionStmtKind, savepointName string, chain bool, sql, tableGroup string, metrics *TransactionMetrics) *TransactionPrimitive {
	return &TransactionPrimitive{
		Kind:          kind,
		SavepointName: savepointName,
		Chain:         chain,
		Query:         sql,
		TableGroup:    tableGroup,
		metrics:       metrics,
	}
}

// WithShardedTableCatalog sets the catalog the transaction's sharded table
// changes are recorded in, and returns t.
func (t *TransactionPrimitive) WithShardedTableCatalog(catalog ShardedTableCatalog) *TransactionPrimitive {
	t.catalog = catalog
	return t
}

// StreamExecute executes the transaction primitive.
func (t *TransactionPrimitive) StreamExecute(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	_ []*ast.A_Const,
	info PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	switch t.Kind {
	case ast.TRANS_STMT_BEGIN, ast.TRANS_STMT_START:
		return t.executeBegin(ctx, conn, state, callback)

	case ast.TRANS_STMT_COMMIT:
		return t.executeCommit(ctx, exec, conn, state, callback)

	case ast.TRANS_STMT_ROLLBACK:
		return t.executeRollback(ctx, exec, conn, state, callback)

	case ast.TRANS_STMT_SAVEPOINT:
		return t.executeSavepoint(ctx, exec, conn, state, callback)

	case ast.TRANS_STMT_RELEASE:
		return t.executeReleaseSavepoint(ctx, exec, conn, state, callback)

	case ast.TRANS_STMT_ROLLBACK_TO:
		return t.executeRollbackToSavepoint(ctx, exec, conn, state, callback)

	case ast.TRANS_STMT_PREPARE:
		return t.executePrepareTransaction(ctx, exec, conn, state, info, callback)

	case ast.TRANS_STMT_COMMIT_PREPARED, ast.TRANS_STMT_ROLLBACK_PREPARED:
		return t.executePreparedTransactionConclusion(ctx, exec, conn, state, callback)

	default:
		// Fail closed for future parser enum values or planner mismatches. Passing
		// through an unknown transaction-control kind could leave the gateway's
		// transaction state inconsistent with PostgreSQL.
		return mterrors.NewFeatureNotSupported(fmt.Sprintf("transaction statement kind %d is not supported", t.Kind))
	}
}

// executeBegin handles BEGIN/START TRANSACTION with deferred execution.
// Sets transaction state but doesn't send to backend - the actual BEGIN
// will be sent atomically with the first real query.
// Stores the original query text so isolation level and access mode options
// (e.g., "BEGIN ISOLATION LEVEL SERIALIZABLE") are preserved.
func (t *TransactionPrimitive) executeBegin(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	// A catalog transaction never outlives the transaction that opened it.
	// One that is still recorded here was left by a transaction that ended
	// without COMMIT or ROLLBACK reaching this primitive; joining it would
	// commit that transaction's catalog changes with this one.
	if conn.TxnStatus() == protocol.TxnStatusIdle {
		rollbackCatalogTransaction(ctx, t.catalog, conn, state)
	}

	// Set transaction state (deferred - no backend call yet)
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	// Store the original BEGIN query so the multipooler can replay it with
	// the correct isolation level and access mode when creating the reserved connection.
	state.PendingBeginQuery = t.Query
	state.ActiveTransactionBeginQuery = t.Query

	// Record transaction start time for duration tracking.
	state.TxnStartTime = time.Now()

	// Push a BEGIN-level snapshot of SessionSettings and gateway-managed variables
	// so a subsequent ROLLBACK can revert any SET / RESET issued in the transaction.
	state.BeginTransaction()

	// Return synthetic result to client
	return callback(ctx, &sqltypes.Result{
		CommandTag: "BEGIN",
	})
}

// executeCommit handles COMMIT by concluding the transaction on all reserved connections.
// Pending LISTEN/UNLISTEN subscriptions are synced before the COMMIT result is sent
// to the client, ensuring subscriptions are active before the client is told the
// transaction committed.
func (t *TransactionPrimitive) executeCommit(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	if t.Chain && !conn.IsInTransaction() {
		return chainOutsideTransactionError("COMMIT")
	}

	// PostgreSQL warns (25P01) when COMMIT/END runs outside a transaction
	// block and still returns the COMMIT tag. Captured at entry, attached to
	// the synthetic result below — outside a transaction there is never a
	// backend transaction to conclude, so the synthetic branch always runs.
	warnNoTxn := conn.TxnStatus() == protocol.TxnStatusIdle

	// A transaction that changed sharded tables has the catalog primary check
	// that its catalog transaction can commit, before anything is committed.
	if err := t.prepareCatalogCommit(ctx, exec, conn, state); err != nil {
		return err
	}

	chainBeginQuery := inheritedBeginQuery(state)

	// Clear pending begin query — transaction is ending. COMMIT AND CHAIN may
	// restore it below when the old transaction never reached a backend.
	state.PendingBeginQuery = ""
	// PostgreSQL converts COMMIT into ROLLBACK when the transaction is in a
	// failed state, so SET / RESET issued before the failure must revert rather
	// than persist, every open cursor (including WITH HOLD) is closed, and the
	// wire-level command tag returned to the client is `ROLLBACK` rather than
	// `COMMIT`. For a healthy COMMIT, drop the savepoint stack and clear SET
	// LOCAL overrides — current values of non-LOCAL SETs become persistent
	// session state.
	implicitRollback := conn.TxnStatus() == protocol.TxnStatusFailed
	var rollbackPortalReleases []string
	if implicitRollback {
		rollbackPortalReleases = state.HoldCursorsDeclaredInTxn()
	}

	// Choose the conclusion + synthetic command tag based on whether PG will
	// honour or rewrite this COMMIT. Implicit ROLLBACK uses the multipooler's
	// ROLLBACK path so ReleaseAllPortals fires and any pinned HOLD cursors are
	// unpinned alongside the txn reason.
	conclusion := multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT
	commandTag := "COMMIT"
	if implicitRollback {
		conclusion = multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK
		commandTag = "ROLLBACK"
	}

	// If no reserved connections, or if the reserved connections don't have an
	// active transaction (e.g., temp-table-reserved session where BEGIN was
	// deferred but never sent to PG), return synthetic result. For AND CHAIN,
	// keep the gateway in a transaction and preserve the inherited BEGIN query so
	// the eventual backend transaction starts with the same characteristics.
	hasActiveTransaction := hasTransactionReservation(state)
	if len(state.ShardStates) == 0 || !hasActiveTransaction {
		finalizeGatewayCommitState(ctx, t, conn, state, implicitRollback, chainBeginQuery)
		if t.Chain {
			conn.SetTxnStatus(protocol.TxnStatusInBlock)
			state.PendingBeginQuery = chainBeginQuery
		} else {
			conn.SetTxnStatus(protocol.TxnStatusIdle)
		}
		// Pending LISTEN/UNLISTEN buffered inside a failed transaction must be
		// discarded — PG's implicit ROLLBACK invalidates them. A healthy COMMIT
		// promotes them as usual.
		if implicitRollback {
			state.DiscardPendingListens()
		} else {
			syncPendingSubscriptions(conn, state)
		}
		return callback(ctx, syntheticConclusionResult(commandTag, warnNoTxn))
	}

	// Capture the backend result so gateway snapshots are finalized before the
	// client observes CommandComplete.
	var commitResult *sqltypes.Result
	captureResult := func(_ context.Context, result *sqltypes.Result) error {
		commitResult = result
		return nil
	}

	// Conclude the transaction on all shards via the ConcludeTransaction RPC.
	// With AND CHAIN, the multipooler executes COMMIT/ROLLBACK AND CHAIN and
	// keeps the transaction reservation on the same backend; without it, the
	// transaction reason is removed as before.
	err := exec.ConcludeTransaction(ctx, conn, state, conclusion,
		rollbackPortalReleases, false /* releaseAllPortals */, t.Chain, captureResult)
	if err != nil {
		// A clean PostgreSQL COMMIT failure (for example a deferred constraint)
		// rolls the transaction back; an uncertain transport failure is also
		// failed closed to the pre-BEGIN logical snapshot.
		// clearFailedChainedTransaction runs CommitTransaction on the stack
		// RollbackTransaction just tore down — a deliberate double transition:
		// both end at savepoints == nil, so it is idempotent, and it is what
		// returns the connection's txn status to Idle even on conclude
		// failure (see TestTransactionPrimitive_Commit_ConcludeTransactionError).
		state.RestoreOpenHoldCursorsToBeginSnapshot()
		state.RollbackTransaction()
		state.DiscardPendingListens()
		t.recordTxnMetrics(ctx, conn, state, TxnOutcomeRollback)
		clearFailedChainedTransaction(conn, state)
		if state.CatalogTransactionID() != "" {
			// The shards did not all commit, so the catalog must not.
			rollbackCatalogTransaction(ctx, t.catalog, conn, state)
			return shardCommitFailedError(err)
		}
		return err
	}

	finalizeGatewayCommitState(ctx, t, conn, state, implicitRollback, chainBeginQuery)

	if t.Chain {
		conn.SetTxnStatus(protocol.TxnStatusInBlock)
		// PostgreSQL started the new transaction as part of COMMIT AND CHAIN
		// itself, so there is no deferred BEGIN text left to send here.
		// Restoring PendingBeginQuery still signals that this (new, chained)
		// transaction has not run a statement yet, the same way it does for
		// a fresh BEGIN. The reservation is already transactional, so the
		// scatter_conn.go consumers that would otherwise send this as a real
		// BeginQuery skip that and just clear it once a statement lands.
		state.PendingBeginQuery = chainBeginQuery
		if !hasTransactionReservation(state) {
			// This should not happen after a successful backend COMMIT AND CHAIN, but
			// if the reservation disappeared, fail closed locally rather than
			// transparently re-reserving a different backend.
			clearFailedChainedTransaction(conn, state)
		}
	} else {
		conn.SetTxnStatus(protocol.TxnStatusIdle)
	}

	if implicitRollback {
		state.DiscardPendingListens()
	} else {
		syncPendingSubscriptions(conn, state)
	}
	// The shards are committed: commit the catalog transaction that recorded
	// what the transaction did to sharded tables.
	if err := commitCatalogTransaction(ctx, t.catalog, conn, state); err != nil {
		return err
	}
	if commitResult == nil {
		commitResult = &sqltypes.Result{CommandTag: commandTag}
	}
	return callback(ctx, commitResult)
}

func finalizeGatewayCommitState(
	ctx context.Context,
	t *TransactionPrimitive,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	implicitRollback bool,
	chainBeginQuery string,
) {
	outcome := TxnOutcomeCommit
	if implicitRollback {
		state.RestoreOpenHoldCursorsToBeginSnapshot()
		state.RollbackTransaction()
		outcome = TxnOutcomeRollback
	} else {
		state.CommitTransaction()
	}
	t.recordTxnMetrics(ctx, conn, state, outcome)

	if t.Chain {
		state.BeginTransaction()
		state.ActiveTransactionBeginQuery = chainBeginQuery
		state.TxnStartTime = time.Now()
	} else {
		state.ActiveTransactionBeginQuery = ""
	}
}

func chainOutsideTransactionError(command string) error {
	return mterrors.NewPgError("ERROR", mterrors.PgSSNoActiveTransaction,
		command+" AND CHAIN can only be used in transaction blocks", "")
}

func inheritedBeginQuery(state *handler.MultigatewayConnectionState) string {
	if state.ActiveTransactionBeginQuery != "" {
		return state.ActiveTransactionBeginQuery
	}
	if state.PendingBeginQuery != "" {
		return state.PendingBeginQuery
	}
	return "BEGIN"
}

func hasTransactionReservation(state *handler.MultigatewayConnectionState) bool {
	for _, ss := range state.ShardStates {
		if ss.ReservedState != nil && protoutil.HasTransactionReason(ss.ReservedState.GetReservationReasons()) {
			return true
		}
	}
	return false
}

func clearFailedChainedTransaction(conn *server.Conn, state *handler.MultigatewayConnectionState) {
	conn.SetTxnStatus(protocol.TxnStatusIdle)
	state.PendingBeginQuery = ""
	state.ActiveTransactionBeginQuery = ""
	state.TxnStartTime = time.Time{}
	// Clear the synthetic chained transaction frame. CommitTransaction clears the
	// whole savepoint stack; that is safe here because conclude finalization runs
	// before any user statement can execute in the chained transaction, so the
	// stack contains only the fresh BEGIN-level frame.
	state.CommitTransaction()
}

// syncPendingSubscriptions applies buffered LISTEN/UNLISTEN changes via the
// connection's SubscriptionSync. Called during COMMIT to ensure subscriptions
// are active before the client is told the transaction committed.
func syncPendingSubscriptions(conn *server.Conn, state *handler.MultigatewayConnectionState) {
	if !state.HasPendingListens() {
		return
	}
	subs, unsubs, unsubAll := state.CommitPendingListens()
	state.SubSync.SyncSubscriptions(conn.Context(), conn, state, subs, unsubs, unsubAll)
}

// syntheticConclusionResult builds the gateway-synthesized COMMIT/ROLLBACK
// result. When the statement ran outside any transaction block, PostgreSQL
// emits WARNING 25P01 "there is no transaction in progress" ahead of the
// command tag; mirror it.
func syntheticConclusionResult(commandTag string, warnNoTxn bool) *sqltypes.Result {
	res := &sqltypes.Result{CommandTag: commandTag}
	if warnNoTxn {
		res.Notices = []*mterrors.PgDiagnostic{
			mterrors.NewPgNotice("WARNING", "25P01", "there is no transaction in progress", ""),
		}
	}
	return res
}

// executeRollback handles ROLLBACK by concluding the transaction on all reserved connections.
func (t *TransactionPrimitive) executeRollback(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	if t.Chain && !conn.IsInTransaction() {
		return chainOutsideTransactionError("ROLLBACK")
	}

	// PostgreSQL warns (25P01) when ROLLBACK/ABORT runs outside a transaction
	// block and still returns the ROLLBACK tag — see executeCommit.
	warnNoTxn := conn.TxnStatus() == protocol.TxnStatusIdle

	// What the transaction did to sharded tables goes with it.
	rollbackCatalogTransaction(ctx, t.catalog, conn, state)

	chainBeginQuery := inheritedBeginQuery(state)

	// Clear pending begin query — transaction is ending. ROLLBACK AND CHAIN may
	// restore it below when the old transaction never reached a backend.
	state.PendingBeginQuery = ""
	// Discard any pending LISTEN/UNLISTEN changes — ROLLBACK cancels them.
	state.DiscardPendingListens()
	// Restore HOLD-cursor tracking to the pre-BEGIN snapshot BEFORE
	// RollbackTransaction tears the savepoint stack down — the snapshot lives on
	// savepoints[0] and is gone once RollbackTransaction nils the stack. Cursors
	// declared inside this transaction are dropped; cursors that pre-date BEGIN
	// are kept (PG preserves them). The multipooler-side pin set is updated by
	// ConcludeTransaction's ROLLBACK path below using rollbackPortalReleases.
	rollbackPortalReleases := state.HoldCursorsDeclaredInTxn()
	state.RestoreOpenHoldCursorsToBeginSnapshot()
	// Restore SessionSettings and gateway-managed variables from the BEGIN-level
	// snapshot so any SET / RESET issued in the transaction is reverted.
	//
	// ORDERING IS LOAD-BEARING: rollback finalizes gateway state BEFORE the
	// ConcludeTransaction RPC below, while executeCommit finalizes AFTER its
	// RPC. RollbackTransaction destroys the depth-0 snapshot frame, so by the
	// time ScatterConn builds the conclude request GetRollbackSessionSettings
	// returns nil and its fallback sends the current — already reverted — map
	// as rollback_session_settings, which is exactly the post-rollback truth.
	// Reordering this after the RPC would send the still-in-transaction map
	// on the rollback path and mislabel every released backend; reordering
	// executeCommit's finalization before its RPC would destroy the snapshot
	// the outcome-conditional stamp depends on.
	state.RollbackTransaction()

	// Record transaction metrics before starting the chained transaction's timer.
	t.recordTxnMetrics(ctx, conn, state, TxnOutcomeRollback)

	if t.Chain {
		state.BeginTransaction()
		state.ActiveTransactionBeginQuery = chainBeginQuery
		state.TxnStartTime = time.Now()
	} else {
		state.ActiveTransactionBeginQuery = ""
	}

	// If no reserved connections, or if the reserved connections don't have an
	// active transaction, return synthetic result. For AND CHAIN, keep the gateway
	// in a transaction and preserve the inherited BEGIN query so the eventual
	// backend transaction starts with the same characteristics.
	hasActiveRbTransaction := hasTransactionReservation(state)
	if len(state.ShardStates) == 0 || !hasActiveRbTransaction {
		if t.Chain {
			conn.SetTxnStatus(protocol.TxnStatusInBlock)
			state.PendingBeginQuery = chainBeginQuery
		} else {
			conn.SetTxnStatus(protocol.TxnStatusIdle)
		}
		return callback(ctx, syntheticConclusionResult("ROLLBACK", warnNoTxn))
	}

	// Conclude the transaction on all shards via the ConcludeTransaction RPC.
	// With AND CHAIN, the multipooler executes ROLLBACK AND CHAIN and keeps the
	// transaction reservation on the same backend; without it, the transaction
	// reason is removed as before.
	err := exec.ConcludeTransaction(ctx, conn, state,
		multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK,
		rollbackPortalReleases, false /* releaseAllPortals */, t.Chain, callback)

	if t.Chain {
		if err != nil {
			// A backend-backed ROLLBACK AND CHAIN must preserve backend continuity. If
			// conclusion failed and ScatterConn cleared the reservation, do not
			// synthesize a replacement transaction on a different backend: the old
			// backend may have carried unreplayable state. Fail closed and leave the
			// session out of transaction.
			clearFailedChainedTransaction(conn, state)
			return err
		}
		conn.SetTxnStatus(protocol.TxnStatusInBlock)
		// See executeCommit's identical assignment: PostgreSQL already started
		// the new transaction as part of ROLLBACK AND CHAIN, so this is not a
		// real BEGIN to send, just a signal that the new transaction has not
		// run a statement yet.
		state.PendingBeginQuery = chainBeginQuery
		if !hasTransactionReservation(state) {
			// This should not happen after a successful backend ROLLBACK AND CHAIN,
			// but if the reservation disappeared, fail closed locally rather than
			// transparently re-reserving a different backend.
			clearFailedChainedTransaction(conn, state)
		}
	} else {
		conn.SetTxnStatus(protocol.TxnStatusIdle)
	}

	return err
}

// executePrepareTransaction handles PREPARE TRANSACTION as a transaction-ending
// statement. PostgreSQL ends the current transaction even when PREPARE fails
// during end-of-transaction checks (for example max_prepared_transactions=0 or
// temporary-object usage). If the gateway treated that backend error like a
// normal in-transaction statement failure, it would leave the client in failed
// transaction state and keep the multipooler reservation marked as in a
// transaction, causing every following statement to cascade with "current
// transaction is aborted" despite the backend already being idle.
func (t *TransactionPrimitive) executePrepareTransaction(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	info PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	// A prepared transaction outlives the session, and the catalog
	// transaction cannot: refused before PostgreSQL sees it, so the
	// transaction stays open.
	if state.CatalogTransactionID() != "" {
		return mterrors.NewFeatureNotSupported(
			"PREPARE TRANSACTION is not supported in a transaction that created or dropped a sharded table")
	}

	state.PendingBeginQuery = ""

	var preparedResult *sqltypes.Result
	err := exec.StreamExecute(ctx, conn, t.TableGroup, constants.DefaultShard, t.Query, nil, state, info, false,
		func(cbCtx context.Context, result *sqltypes.Result) error {
			// Capture PostgreSQL's final PREPARE result so gateway transaction
			// bookkeeping can be updated before we emit CommandComplete. Successful
			// PREPARE is authoritative and will be returned before best-effort
			// reservation cleanup below; ROLLBACK-tag PREPARE follows rollback
			// semantics instead.
			preparedResult = result
			return nil
		})
	if err != nil {
		// Failed PREPARE behaves like a rollback of the transaction being
		// prepared; PostgreSQL has already ended the backend transaction.
		t.rollbackPrepareTransactionState(ctx, exec, conn, state)
		return err
	}

	if preparedResult != nil && preparedResult.CommandTag == "ROLLBACK" {
		// PostgreSQL accepts PREPARE TRANSACTION in an already-aborted transaction,
		// but resolves it as a ROLLBACK rather than creating a prepared transaction.
		t.rollbackPrepareTransactionState(ctx, exec, conn, state)
		return callback(ctx, preparedResult)
	}

	// Successful PREPARE ends the transaction without committing it yet; from the
	// session's perspective the transaction block is over and the backend is idle.
	// Keep committed session state and clear transaction-local state before
	// returning PostgreSQL's authoritative PREPARE result to the client. The
	// prepared transaction may already be durable, so reservation cleanup is
	// best-effort and must not turn a successful PREPARE into a client-visible
	// failure.
	state.CommitTransaction()
	t.recordTxnMetrics(ctx, conn, state, TxnOutcomeCommit)
	conn.SetTxnStatus(protocol.TxnStatusIdle)

	var callbackErr error
	if preparedResult != nil {
		callbackErr = callback(ctx, preparedResult)
	}

	_ = t.cleanupPreparedTransactionReservation(ctx, exec, conn, state,
		multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT, nil)
	return callbackErr
}

// rollbackPrepareTransactionState applies the gateway and multipooler cleanup
// for PREPARE TRANSACTION paths that PostgreSQL resolves as a rollback. It
// mirrors ordinary rollback behavior: discard pending LISTEN/UNLISTEN changes,
// release HOLD cursors declared in the transaction, restore transaction-local
// gateway state from the BEGIN snapshot, and mark the session idle.
func (t *TransactionPrimitive) rollbackPrepareTransactionState(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
) {
	state.DiscardPendingListens()
	rollbackPortalReleases := state.HoldCursorsDeclaredInTxn()
	state.RestoreOpenHoldCursorsToBeginSnapshot()
	state.RollbackTransaction()
	t.recordTxnMetrics(ctx, conn, state, TxnOutcomeRollback)
	_ = t.cleanupPreparedTransactionReservation(ctx, exec, conn, state,
		multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK, rollbackPortalReleases)
	conn.SetTxnStatus(protocol.TxnStatusIdle)
}

// cleanupPreparedTransactionReservation drops the multipooler's transaction
// reservation after PREPARE TRANSACTION has already driven the backend to idle.
// We intentionally reuse ConcludeTransaction with a silent callback so the
// reserved.Conn bookkeeping (transaction reason, rollback snapshot, release vs
// remaining temp/portal reasons) stays centralized. The COMMIT/ROLLBACK sent by
// that cleanup runs against an idle backend and is used only to select whether
// reserved.Conn keeps or restores its cached session-state snapshot.
func (t *TransactionPrimitive) cleanupPreparedTransactionReservation(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	conclusion multipoolerpb.TransactionConclusion,
	releasePortalNames []string,
) error {
	if !hasTransactionReservation(state) {
		return nil
	}
	return exec.ConcludeTransaction(ctx, conn, state, conclusion, releasePortalNames, false, false,
		func(context.Context, *sqltypes.Result) error { return nil })
}

func (t *TransactionPrimitive) executePreparedTransactionConclusion(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	// COMMIT/ROLLBACK PREPARED operate on a previously prepared global
	// transaction, not the current session's transaction block. Route the command
	// to PostgreSQL unchanged and let it enforce checks such as "cannot run inside
	// a transaction block", missing GIDs, and ownership/permission errors. Keep
	// the default case fail-closed for any future transaction-control enum that
	// might require gateway state bookkeeping.
	return exec.StreamExecute(ctx, conn, t.TableGroup, constants.DefaultShard, t.Query, nil, state, PlanExecInfo{}, false, callback)
}

// executeSavepoint handles SAVEPOINT by passing through to the backend, then
// pushing a frame onto the gateway's savepoint stack so SessionSettings and
// gateway-managed variables can be reverted on a later ROLLBACK TO. State is
// only mutated on backend success.
func (t *TransactionPrimitive) executeSavepoint(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	// ROLLBACK TO a savepoint would have to undo part of the catalog
	// transaction, and the savepoint itself would have to exist on every
	// shard the transaction touched. Neither is done yet.
	if state.CatalogTransactionID() != "" {
		return mterrors.NewFeatureNotSupported(
			"SAVEPOINT is not supported in a transaction that created or dropped a sharded table")
	}
	if err := exec.StreamExecute(ctx, conn, t.TableGroup, constants.DefaultShard, t.Query, nil, state, PlanExecInfo{}, false, callback); err != nil {
		return err
	}
	state.PushSavepoint(t.SavepointName)
	return nil
}

// executeReleaseSavepoint handles RELEASE SAVEPOINT by passing through to the
// backend, then dropping the named frame (and any nested ones) from the gateway
// stack. Per PostgreSQL semantics, current SessionSettings and variable values
// are kept — RELEASE merges sub-transaction state into the parent scope.
func (t *TransactionPrimitive) executeReleaseSavepoint(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	if err := exec.StreamExecute(ctx, conn, t.TableGroup, constants.DefaultShard, t.Query, nil, state, PlanExecInfo{}, false, callback); err != nil {
		return err
	}
	state.ReleaseSavepoint(t.SavepointName)
	return nil
}

// executeRollbackToSavepoint handles ROLLBACK TO SAVEPOINT by passing through
// to the backend. On success, transitions TxnStatus from Failed back to InBlock
// so subsequent statements can execute normally, and restores SessionSettings
// + gateway-managed variables from the named savepoint's snapshot. This matches
// PostgreSQL's behavior where ROLLBACK TO SAVEPOINT is the primary mechanism
// for recovering from errors within a transaction and reverts SET / RESET
// commands issued under the savepoint.
func (t *TransactionPrimitive) executeRollbackToSavepoint(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	wasFailed := conn.TxnStatus() == protocol.TxnStatusFailed

	// PG closes any cursor (including WITH HOLD) declared in the
	// rolled-back sub-transaction. Pass those names as the ROLLBACK TO
	// statement's release-portal intent so ScatterConn forwards them as
	// release_portal_names on the same RPC and the multipooler's portal pin set
	// matches what the server keeps.
	//
	// NOTE: CLOSE itself is *not* transactional in PostgreSQL — a
	// cursor explicitly CLOSE'd inside the sub-transaction stays
	// closed after ROLLBACK TO. We do not attempt to "revive" such
	// cursors; the savepoint snapshot is intersected with the current
	// open set (see RollbackToSavepoint) so the gateway's tracking
	// drops them too.
	lostHoldCursors := state.HoldCursorsDeclaredAfterSavepoint(t.SavepointName)

	err := exec.StreamExecute(ctx, conn, t.TableGroup, constants.DefaultShard, t.Query, nil, state,
		PlanExecInfo{ReleasePortals: lostHoldCursors}, false, callback)
	if err != nil {
		return err
	}

	// On success, restore transaction state if we were in the aborted state.
	// The backend has rolled back to the savepoint and is now in a normal
	// in-transaction state.
	if wasFailed {
		conn.SetTxnStatus(protocol.TxnStatusInBlock)
	}

	// Revert SessionSettings, gateway-managed variables, and the
	// OpenHoldCursors set to the snapshot captured when this savepoint was
	// opened. The named frame stays on the stack — PostgreSQL leaves the
	// savepoint active after ROLLBACK TO.
	state.RollbackToSavepoint(t.SavepointName)

	return nil
}

// recordTxnMetrics records transaction duration and count if TxnStartTime
// was set (i.e., a BEGIN was executed). Clears TxnStartTime after recording.
func (t *TransactionPrimitive) recordTxnMetrics(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	outcome string,
) {
	if state.TxnStartTime.IsZero() {
		return
	}
	txnDuration := time.Since(state.TxnStartTime)
	state.TxnStartTime = time.Time{}
	t.metrics.RecordCompletion(ctx, txnDuration.Seconds(), conn.Database(), outcome)
}

// PortalStreamExecute satisfies the Primitive interface for the
// extended-protocol path. BEGIN / COMMIT / ROLLBACK / SAVEPOINT carry
// no parameter binds; Plan routes every TransactionStmt through
// planTransactionStmt on both protocols so this primitive runs locally
// rather than being portal-forwarded. Delegate.
func (t *TransactionPrimitive) PortalStreamExecute(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	_ *preparedstatement.PortalInfo,
	_ int32,
	_ bool,
	info PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	return t.StreamExecute(ctx, exec, conn, state, nil, info, callback)
}

// GetTableGroup returns the target tablegroup.
func (t *TransactionPrimitive) GetTableGroup() string {
	return t.TableGroup
}

// GetQuery returns the Query query.
func (t *TransactionPrimitive) GetQuery() string {
	return t.Query
}

// String returns a description of the primitive for debugging.
func (t *TransactionPrimitive) String() string {
	return fmt.Sprintf("Transaction(%s)", t.Kind.String())
}

// Ensure TransactionPrimitive implements Primitive interface.
var _ Primitive = (*TransactionPrimitive)(nil)
