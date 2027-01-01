// Copyright 2025 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package executor implements query execution for multipooler.
// It provides the QueryService interface implementation that executes queries
// against PostgreSQL using per-user connection pools.
package executor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/queryservice"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/connpoolmanager"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/admin"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/reserved"
	"github.com/multigres/multigres/go/tools/ctxutil"
)

// preExecutionUnavailableError marks connection failures that occurred while
// acquiring a backend, before query execution or reservation state changed.
// Other acquisition failures (pool exhaustion, invalid settings, cancellation)
// retain their original classification.
func preExecutionUnavailableError(err error) error {
	if !mterrors.IsConnectionError(err) {
		return err
	}
	return mterrors.MarkPreExecutionUnavailable(err)
}

// Executor implements the QueryService interface for executing queries against PostgreSQL.
// It uses the connpoolmanager for per-user connection pool management and consolidates
// prepared statements across connections to avoid redundant parsing.
type Executor struct {
	logger             *slog.Logger
	poolManager        connpoolmanager.PoolManager
	poolerConsolidator *preparedstatement.PoolerConsolidator
	poolerID           *clustermetadatapb.ID
	metrics            *queryStats

	// backendVpidTrackingEnabled controls whether gateway-vpid/backend-pid
	// associations are written to multigres.backend_vpid. The table is always
	// provisioned, but writes are opt-in because they add metadata round trips on
	// the query path and are currently needed only by pgregress isolation tests.
	backendVpidTrackingEnabled bool

	// backendVpidTrackingWritable mirrors the pooler's current PostgreSQL
	// writability (!pg_is_in_recovery). VPID tracking mutates an unlogged sidecar
	// table, so replicas/standbys must skip the best-effort writes even when the
	// feature flag is enabled.
	backendVpidTrackingWritable atomic.Bool

	// cleanupLockWait is how long ConcludeTransaction, DiscardTempTables,
	// CopyAbort and ReleaseReservedConnection wait for an operation still
	// running on their reserved connection before terminating its backend (see
	// lockReservedConnForCleanup). defaultCleanupLockWait outside tests.
	cleanupLockWait time.Duration
}

func (e *Executor) sessionSettingsFromOptions(options *query.ExecuteOptions) map[string]string {
	if options == nil {
		return nil
	}
	return options.SessionSettings
}

// vpidReleaseTimeout bounds the best-effort vpid mapping cleanup that runs at
// reserved-connection release.
const vpidReleaseTimeout = 5 * time.Second

// defaultCleanupLockWait bounds how long a request that ends a transaction, a
// COPY or a reservation waits for an operation still running on its reserved
// connection before it terminates the backend (see
// lockReservedConnForCleanup). A cancelled statement unwinds in milliseconds.
// The wait leaves room inside the 5 seconds the gateway gives its cleanup on a
// client disconnect. If the terminate itself is slow, the gateway stops
// waiting and clears its tracking, and the pooler finishes on its own.
const defaultCleanupLockWait = 3 * time.Second

func (e *Executor) vpidReleaseCleanup() reserved.ReleaseCleanup {
	return func(conn *regular.Conn) bool {
		// Deliberately not the client request context: release must still
		// clear the mapping after a client cancellation. Bounded so a hung
		// backend cannot hold the release path open indefinitely.
		ctx, cancel := context.WithTimeout(ctxutil.Detach(context.TODO()), vpidReleaseTimeout)
		defer cancel()
		return e.clearVpidOnRegular(ctx, conn)
	}
}

func (e *Executor) reservedConnOptions(opts ...reserved.ReservedConnOption) []reserved.ReservedConnOption {
	if !e.backendVpidTrackingEnabled {
		return opts
	}
	reservedOpts := make([]reserved.ReservedConnOption, 0, len(opts)+1)
	reservedOpts = append(reservedOpts, reserved.WithReleaseCleanup(e.vpidReleaseCleanup()))
	reservedOpts = append(reservedOpts, opts...)
	return reservedOpts
}

// NewExecutor creates a new Executor instance.
func NewExecutor(logger *slog.Logger, poolManager connpoolmanager.PoolManager, poolerID *clustermetadatapb.ID, backendVpidTrackingEnabled bool) *Executor {
	return &Executor{
		logger:                     logger,
		poolManager:                poolManager,
		poolerConsolidator:         preparedstatement.NewPoolerConsolidator(),
		poolerID:                   poolerID,
		metrics:                    newQueryStats(),
		backendVpidTrackingEnabled: backendVpidTrackingEnabled,
		cleanupLockWait:            defaultCleanupLockWait,
	}
}

// buildReservedState constructs a ReservedState from the current state of a reserved connection.
func (e *Executor) buildReservedState(reservedConn *reserved.Conn) *query.ReservedState {
	return e.buildReservedStateFromAPI(reservedConn)
}

// buildReservedStateFromAPI constructs a ReservedState from any value satisfying
// reservedConnAPI. Used by streamExecuteOnReservedConn so the helper can be exercised
// in unit tests with a mock conn instead of a real *reserved.Conn.
func (e *Executor) buildReservedStateFromAPI(rc reservedConnAPI) *query.ReservedState {
	return &query.ReservedState{
		ReservedConnectionId: uint64(rc.ConnID()),
		PoolerId:             e.poolerID,
		ReservationReasons:   rc.RemainingReasons(),
		BackendProcessId:     rc.ProcessID(),
	}
}

// ExecuteQuery implements queryservice.QueryService.
// It executes a query using a pooled connection for the specified user.
// If ReservedConnectionId is set in options, uses that reserved connection instead.
// Returns ReservedState with the authoritative reservation state from the multipooler.
func (e *Executor) ExecuteQuery(ctx context.Context, target *query.Target, sql string, options *query.ExecuteOptions) (result *sqltypes.Result, reservedState *query.ReservedState, err error) {
	if target == nil {
		target = &query.Target{}
	}

	// poolType is updated to "reserved" once we know the query runs on a
	// reserved connection; the deferred record reads its final value.
	poolType := poolTypeRegular
	start := time.Now()
	defer func() {
		var rows int64
		if result != nil {
			rows = int64(len(result.Rows))
		}
		e.metrics.recordQuery(ctx, poolType, time.Since(start), rows, err)
	}()

	user := e.getUserFromOptions(options)
	e.logger.DebugContext(ctx, "executing query",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"user", user,
		"query", sql)

	// Check if we should use an existing reserved connection
	if options != nil && options.ReservedConnectionId > 0 {
		poolType = poolTypeReserved
		reservedConn, done, err := e.lookupReservedConn(ctx, options, user)
		if err != nil {
			return nil, nil, err
		}
		defer done()

		// No vpid tracking here: when tracking is enabled, the mapping row was
		// written when this connection was reserved. The backend stays bound to
		// the same gateway session for the life of the reservation, and the conn
		// may be mid-transaction (a row written now would be invisible to the
		// probing session anyway).

		results, err := reservedConn.Query(ctx, sql)
		if err != nil {
			state, rerr := e.reservedConnError(reservedConn, "query execution failed", err)
			return nil, state, rerr
		}

		if len(results) == 0 {
			return &sqltypes.Result{}, e.buildReservedState(reservedConn), nil
		}
		return results[0], e.buildReservedState(reservedConn), nil
	}

	// Get session settings from options
	var settings map[string]string
	if options != nil {
		settings = options.SessionSettings
	}

	// Get a connection from the pool for this user
	clientKey, serverKey := scramKeysFromOptions(options)
	acqStart := time.Now()
	conn, err := e.poolManager.GetRegularConnWithSettings(ctx, settings, user, clientKey, serverKey)
	e.metrics.recordPoolAcquire(ctx, poolTypeRegular, time.Since(acqStart), err)
	if err != nil {
		return nil, nil, preExecutionUnavailableError(fmt.Errorf("failed to get connection for user %s: %w", user, err))
	}
	defer e.recycleTrackedRegularConn(conn)

	// When tracking is enabled, record the vpid mapping for this pooled regular
	// conn; the defer above clears it before the backend returns to the idle pool.
	e.trackVpidOnRegular(ctx, conn.Conn, options)

	// Execute the query - the regular.Conn.StatelessQuery returns []*sqltypes.Result
	// with proper field info, rows, and command tags already populated.
	// A pooled autocommit query carries no session state, so the stateless
	// variant may replace a closed socket before sending.
	results, err := conn.Conn.StatelessQuery(ctx, sql)
	if err != nil {
		return nil, nil, wrapQueryError(err)
	}

	// Return first result (simple query returns single result)
	if len(results) == 0 {
		return &sqltypes.Result{}, nil, nil
	}
	return results[0], nil, nil
}

// StreamExecute executes a query and streams results back via callback.
// This implements the queryservice.QueryService interface.
//
// Handles three cases based on the request:
//   - options.ReservedConnectionId > 0: use existing reserved connection
//   - reservationOptions has non-zero reasons && ReservedConnectionId == 0: create new reserved connection
//   - Neither: use regular pooled connection
//
// When reservationOptions is set on an existing reserved connection, the reasons are
// OR'd into the reservation (e.g., adding ReasonTransaction to a temp-table-reserved conn).
//
// If options.EagerParsePreparedStatement is set, the multipooler prepares that
// consolidated statement on the reserved backend (eager parse inside an
// explicit transaction) instead of executing `sql`.
//
// Returns ReservedState with the authoritative reservation state from the multipooler.
func (e *Executor) StreamExecute(
	ctx context.Context,
	target *query.Target,
	sql string,
	options *query.ExecuteOptions,
	reservationOptions *query.ReservationOptions,
	callback func(context.Context, *sqltypes.Result) error,
) (reservedState *query.ReservedState, err error) {
	if target == nil {
		target = &query.Target{}
	}

	// Wrap the caller's callback to count rows streamed for mg.pooler.query.rows.
	// Reassigning the param routes every downstream path through the counter.
	poolType := poolTypeRegular
	start := time.Now()
	var rowsStreamed int64
	origCallback := callback
	callback = func(ctx context.Context, r *sqltypes.Result) error {
		if r != nil {
			rowsStreamed += int64(r.RowCount())
		}
		return origCallback(ctx, r)
	}
	defer func() {
		e.metrics.recordQuery(ctx, poolType, time.Since(start), rowsStreamed, err)
	}()

	user := e.getUserFromOptions(options)
	reasons := protoutil.GetReasons(reservationOptions)
	e.logger.DebugContext(ctx, "stream executing query",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"user", user,
		"query", sql)

	eagerParsePreparedStmt := options.GetEagerParsePreparedStatement()
	eagerParse := eagerParsePreparedStmt != nil

	// Case 1: Use an existing reserved connection
	if options != nil && options.ReservedConnectionId > 0 {
		poolType = poolTypeReserved
		reservedConn, done, err := e.lookupReservedConn(ctx, options, user)
		if err != nil {
			return nil, err
		}
		defer done()

		// No vpid tracking here — when tracking is enabled, the mapping row was
		// written at reservation time and survives RESET ALL (see ExecuteQuery).

		if eagerParse {
			return e.eagerParseOnReservedConn(ctx, reservedConn, eagerParsePreparedStmt, reservationOptions)
		}

		return e.streamExecuteOnReservedConnWithOptions(ctx, reservedConn, sql, reservationOptions, options, callback)
	}

	// Case 2: Create a new reserved connection
	if reasons != 0 {
		poolType = poolTypeReserved
		return e.reserveAndStreamExecute(ctx, sql, options, reservationOptions, callback)
	}

	// Case 3: Use regular pooled connection
	var settings map[string]string
	if options != nil {
		settings = options.SessionSettings
	}

	// Get a connection from the pool for this user
	clientKey, serverKey := scramKeysFromOptions(options)
	acqStart := time.Now()
	conn, err := e.poolManager.GetRegularConnWithSettings(ctx, settings, user, clientKey, serverKey)
	e.metrics.recordPoolAcquire(ctx, poolTypeRegular, time.Since(acqStart), err)
	if err != nil {
		return nil, preExecutionUnavailableError(fmt.Errorf("failed to get connection for user %s: %w", user, err))
	}
	defer e.recycleTrackedRegularConn(conn)

	// Opaque row passthrough (test-only): tell the backend connection to keep
	// raw DataRow frames for this query instead of parsing them into columns.
	// Reset on return (runs before the recycle defer, LIFO) so the pooled
	// connection goes back structured-by-default and no later query inherits it.
	conn.Conn.SetPassthroughRow(options.GetPassthroughRow())
	defer func() { conn.Conn.SetPassthroughRow(false) }()

	// When tracking is enabled, record the vpid mapping for this pooled regular
	// conn. The defer above clears it before the backend returns to the idle pool.
	e.trackVpidOnRegular(ctx, conn.Conn, options)

	if eagerParse {
		return nil, errors.New("eager parse requires a reserved transaction")
	}

	// A pooled autocommit query carries no session state, so the stateless
	// variant may replace a closed socket before sending.
	if err := conn.Conn.StatelessQueryStreaming(ctx, sql, callback); err != nil {
		return nil, wrapQueryError(err)
	}

	return nil, nil
}

// reserveAndStreamExecute creates a new reserved connection and executes a query.
// Based on reservationOptions.Reasons, it may execute setup commands (e.g., BEGIN for transactions).
func (e *Executor) reserveAndStreamExecute(
	ctx context.Context,
	sql string,
	options *query.ExecuteOptions,
	reservationOptions *query.ReservationOptions,
	callback func(context.Context, *sqltypes.Result) error,
) (*query.ReservedState, error) {
	user := e.getUserFromOptions(options)
	var settings map[string]string
	if options != nil {
		settings = options.SessionSettings
	}

	// Get the reasons bitmask and determine if we need to execute BEGIN
	reasons := reservationOptions.GetReasons()
	beginTx := protoutil.RequiresBegin(reasons)

	e.logger.DebugContext(ctx, "reserve stream execute",
		"user", user,
		"reasons", protoutil.ReasonsString(reasons),
		"begin_tx", beginTx,
		"query", sql)

	beginQuery := "BEGIN"
	if reservationOptions.GetBeginQuery() != "" {
		beginQuery = reservationOptions.GetBeginQuery()
	}

	// Do the first state-modifying writes on a newly borrowed socket inside the
	// reserved-pool validate callback. If the regular pool hands us a stale socket
	// that PostgreSQL closed while idle (for example after a backend restart or a
	// client-set idle_session_timeout), the validate path taints it and retries on
	// a fresh socket before registering the reserved connection.
	//
	// Parse is a session-level operation in PostgreSQL, so running it before BEGIN
	// is safe; the prepared statement persists into the transaction. When VPID
	// tracking is enabled, stamping happens before BEGIN so lock-detection can map
	// this backend for the full transaction lifetime.
	var reservedOpts []reserved.ReservedConnOption
	eagerParsePreparedStmt := options.GetEagerParsePreparedStatement()
	eagerParse := eagerParsePreparedStmt != nil
	if beginTx {
		validate := func(ctx context.Context, conn *regular.Conn) error {
			e.trackVpidOnRegular(ctx, conn, options)
			if _, err := conn.Query(ctx, beginQuery); err != nil {
				return fmt.Errorf("failed to begin transaction: %w", err)
			}
			return nil
		}
		reservedOpts = append(reservedOpts, reserved.WithValidate(validate))
	} else {
		// Non-transaction reservations (for example CREATE TEMP) have no other
		// pre-registration write to expose a socket PostgreSQL closed while idle.
		// Probe it here so the reserved pool can discard and retry stale sockets.
		reservedOpts = append(reservedOpts, reserved.WithValidate(func(ctx context.Context, conn *regular.Conn) error {
			_, err := conn.Query(ctx, "SELECT 1")
			return err
		}))
	}

	// Create a reserved connection
	clientKey, serverKey := scramKeysFromOptions(options)
	acqStart := time.Now()
	reservedConn, done, err := e.poolManager.NewReservedConn(ctx, settings, user, clientKey, serverKey, e.reservedConnOptions(reservedOpts...)...)
	e.metrics.recordPoolAcquire(ctx, poolTypeReserved, time.Since(acqStart), err)
	if err != nil {
		return nil, preExecutionUnavailableError(fmt.Errorf("failed to create reserved connection: %w", err))
	}
	defer done()

	if beginTx {
		// validate ran BEGIN via the raw *regular.Conn, which bypassed
		// reserved.Conn.BeginWithQuery's bookkeeping. Mark the transaction reason
		// explicitly and capture the rollback snapshot before any client statement
		// runs in the transaction.
		reservedConn.AddReservationReason(protoutil.ReasonTransaction)
		reservedConn.SnapshotTxnState()
	} else {
		// When tracking is enabled, record the vpid mapping for the freshly
		// reserved backend so lock-detection probes can map vpid → real pid for
		// the entire transaction lifecycle.
		e.trackVpidOnReserved(ctx, reservedConn, options)
	}

	// Apply all non-transaction reservation reasons to the reserved connection
	// (e.g., temp_table) so buildReservedState returns the correct bitmask and
	// DiscardTempTables can find the shard.
	if nonBeginReasons := reasons &^ protoutil.ReasonTransaction; nonBeginReasons != 0 {
		reservedConn.AddReservationReason(nonBeginReasons)
	}

	// Register pin-portal entries from the gateway. Each name is a cursor
	// declared with WITH HOLD; ReserveForPortal adds the name to the
	// per-conn portal set and ORs ReasonPortal into the reservation
	// bitmask (idempotent with the AddReservationReason call above).
	// If the statement fails but the explicit transaction survives, these
	// statement-local pins are unwound before returning the surviving
	// transaction reservation below, mirroring streamExecuteOnReservedConn.
	pinNames := reservationOptions.GetPinPortalNames()
	for _, name := range pinNames {
		reservedConn.ReserveForPortal(name)
	}

	if eagerParse {
		if err := e.prepareOnly(ctx, reservedConn.Conn(), eagerParsePreparedStmt); err != nil {
			if mterrors.IsConnectionDead(err) {
				if beginTx {
					_ = reservedConn.Rollback(ctx)
				}
				reservedConn.Release(reserved.ReleaseError, nil)
				return nil, wrapQueryError(err)
			}
			return e.buildReservedState(reservedConn), wrapQueryError(err)
		}
		return e.buildReservedState(reservedConn), nil
	}

	// Execute the actual query and stream results to the callback as they arrive,
	// matching the non-reserved StreamExecute path. This avoids buffering the entire
	// result set in memory for large queries inside transactions.
	//
	// Opaque row passthrough for this statement; reset immediately after so the
	// reserved connection does not carry the mode into later transaction statements.
	reservedConn.Conn().SetPassthroughRow(options.GetPassthroughRow())
	streamErr := reservedConn.QueryStreaming(ctx, sql, callback)
	reservedConn.Conn().SetPassthroughRow(false)
	if err := streamErr; err != nil {
		// If this call opened the client's explicit transaction, a PostgreSQL-level
		// statement error leaves that transaction open in failed state. Preserve the
		// transaction reservation so the gateway can route the eventual ROLLBACK to
		// the same backend instead of silently rolling back early and drifting from
		// PG semantics. Statement-local reservations installed before the failed
		// query (DECLARE WITH HOLD pins, CREATE TEMP TABLE pins) must be unwound
		// first because the gateway records them only after backend success.
		// Connection-level failures still taint and drop the backend.
		if beginTx && !mterrors.IsConnectionDead(err) {
			for _, name := range pinNames {
				reservedConn.ReleasePortal(name)
			}
			// Unwind via the protoutil.StatementLocalReasons mask rather than a
			// hardcoded list, so a reason added to that set is unwound here
			// automatically instead of silently outliving the failed statement
			// and pinning the backend past the eventual COMMIT/ROLLBACK.
			// ReasonPortal is excluded when pins were registered: ReleasePortal
			// above owns the portal bookkeeping then.
			unwind := reasons & protoutil.StatementLocalReasons
			if len(pinNames) > 0 {
				unwind &^= protoutil.ReasonPortal
			}
			if unwind != 0 {
				reservedConn.RemoveReservationReason(unwind)
			}
			return e.buildReservedState(reservedConn), wrapQueryError(err)
		}
		// No transaction to preserve. A clean PostgreSQL statement error
		// aborted atomically, so the statement-local reasons this call added
		// never materialized (no temp table, no portal) and the backend is
		// unchanged since acquisition: unwind them and release the connection
		// for reuse rather than closing a healthy backend on every failing
		// statement.
		//
		// Only those unwind, and the split is load-bearing: they are exactly
		// the TRANSACTIONAL reasons, whose side effects a clean abort provably
		// rolled back. Non-transactional reasons (session advisory locks,
		// setseed) deliberately SURVIVE a clean failure — their side effects
		// can materialize before the error and outlive it
		// (SELECT pg_advisory_lock(1), 1/0 leaves the lock held on real
		// PostgreSQL; PRNG state is backend-process state), so the pin is the
		// only release disposition that preserves client-visible state.
		// Worst case is a spurious pin when the side effect never ran:
		// harmless (backend clean, label truthful), self-healing for
		// advisory locks via the next recheck probe, and bounded by the
		// inactivity killer when idle.
		if !beginTx && reserved.IsRecoverableSQLError(err) {
			for _, name := range pinNames {
				reservedConn.ReleasePortal(name)
			}
			// ReasonPortal is excluded when pins were registered: ReleasePortal
			// above owns the portal bookkeeping then, and a wholesale removal
			// could clobber a pre-existing HOLD cursor's reservation.
			unwind := reasons & protoutil.StatementLocalReasons
			if len(pinNames) > 0 {
				unwind &^= protoutil.ReasonPortal
			}
			if unwind != 0 {
				reservedConn.RemoveReservationReason(unwind)
			}
			if reservedConn.RemainingReasons() == 0 {
				reservedConn.Release(reserved.ReleaseStatementError, e.sessionSettingsFromOptions(options))
				return nil, wrapQueryError(err)
			}
			return e.buildReservedState(reservedConn), wrapQueryError(err)
		}
		if beginTx {
			_ = reservedConn.Rollback(ctx)
		}
		reservedConn.Release(reserved.ReleaseError, nil)
		return nil, wrapQueryError(err)
	}

	// The temp statement succeeded, so the backend now (or may now) hold temp
	// objects and frozen temp_buffers — taint it so release closes it. Done
	// only on success: the failure branch above unwinds the statement-local
	// temp reason instead. (A failed temp statement can still freeze
	// temp_buffers — non-transactional local-buffer latch — but that residue
	// is repaired at pool checkout via mterrors.IsTempBuffersFreeze recovery
	// rather than by closing every failed statement's backend here.)
	if reasons&protoutil.ReasonTempTable != 0 {
		reservedConn.MarkTempTainted()
	}

	// If the gateway flagged this statement as touching an advisory lock,
	// re-probe pg_locks and drop the reason if none remain (e.g. a
	// pg_try_advisory_lock that didn't acquire). Gated on the recheck signal so
	// the probe stays off the per-statement hot path.
	if reservationOptions.GetRecheckAdvisoryLocks() {
		e.maybeUnpinSessionAdvisoryLock(ctx, reservedConn)
	}

	// The gateway routed this statement down the reserved path because it planned
	// it to reserve the backend — e.g. a statement touching an advisory lock is
	// planned with its set_config kept as is_local=false (persisting), on the bet
	// that the backend stays pinned to this session. But that reservation can fail
	// to materialize at runtime: a pg_try_advisory_lock that returns false acquires
	// no lock, so nothing keeps the backend reserved and it leaves here with no
	// reservation reason. The bet was wrong, and the persisting set_config already
	// ran, so the backend must not go back to the pool carrying that state under a
	// label that doesn't describe it. Reset it clean and release it (as
	// ReleaseUnreserved) instead of handing back a reason-less reservation.
	if reservedConn.RemainingReasons() == 0 {
		e.resetAndRelease(ctx, reservedConn)
		return nil, nil
	}

	reservedState := e.buildReservedState(reservedConn)

	e.logger.DebugContext(ctx, "reserve stream execute completed",
		"reserved_conn_id", reservedState.ReservedConnectionId)

	return reservedState, nil
}

func (e *Executor) eagerParseOnReservedConn(
	ctx context.Context,
	reservedConn *reserved.Conn,
	stmt *query.PreparedStatement,
	reservationOptions *query.ReservationOptions,
) (*query.ReservedState, error) {
	reasons := protoutil.GetReasons(reservationOptions)
	if reasons != 0 {
		if protoutil.RequiresBegin(reasons) && !reservedConn.IsInTransaction() {
			beginQuery := "BEGIN"
			if reservationOptions.GetBeginQuery() != "" {
				beginQuery = reservationOptions.GetBeginQuery()
			}
			if err := reservedConn.BeginWithQuery(ctx, beginQuery); err != nil {
				return e.buildReservedState(reservedConn), fmt.Errorf("failed to begin transaction on reserved connection: %w", err)
			}
		}
		reservedConn.AddReservationReason(reasons)
	}

	if err := e.prepareOnly(ctx, reservedConn.Conn(), stmt); err != nil {
		return e.reservedConnError(reservedConn, "failed to eager parse transaction PREPARE", err)
	}
	return e.buildReservedState(reservedConn), nil
}

// prepareOnly prepares the consolidated named statement (ppstmt*) on the
// reserved backend without executing SQL, for a PREPARE/Parse issued inside an
// explicit transaction. Running the backend Parse here (after any deferred
// BEGIN) preserves PostgreSQL's prepare-time validation and lock acquisition,
// and leaves the statement ready for a later Describe/Execute to reuse. When
// stmt.ForceReparse is set the existing statement is dropped and re-Parsed, so
// a fresh client Parse recovers from a schema change that left the shared
// backend statement stale (see ensurePrepared).
func (e *Executor) prepareOnly(ctx context.Context, conn *regular.Conn, stmt *query.PreparedStatement) error {
	if stmt == nil {
		return errors.New("prepared statement is required")
	}
	_, err := e.ensurePrepared(ctx, conn, stmt)
	return err
}

// streamExecuteOnReservedConn executes a query on an existing reserved
// connection. It optionally promotes the reservation by adding new reasons
// (e.g., starting a transaction on a temp-table-reserved connection) before
// running the query.
//
// Defined over reservedConnAPI rather than *reserved.Conn so that unit tests
// can substitute a mock and exercise this path without a live PG connection.
func (e *Executor) streamExecuteOnReservedConn(
	ctx context.Context,
	rc reservedConnAPI,
	sql string,
	reservationOptions *query.ReservationOptions,
	gatewaySessionSettings map[string]string,
	callback func(context.Context, *sqltypes.Result) error,
) (*query.ReservedState, error) {
	return e.streamExecuteOnReservedConnWithPostState(ctx, rc, sql, reservationOptions, gatewaySessionSettings, false, callback)
}

func (e *Executor) streamExecuteOnReservedConnWithOptions(
	ctx context.Context,
	rc reservedConnAPI,
	sql string,
	reservationOptions *query.ReservationOptions,
	options *query.ExecuteOptions,
	callback func(context.Context, *sqltypes.Result) error,
) (*query.ReservedState, error) {
	return e.streamExecuteOnReservedConnWithPostState(ctx, rc, sql, reservationOptions, e.sessionSettingsFromOptions(options), options.GetPassthroughRow(), callback)
}

func (e *Executor) streamExecuteOnReservedConnWithPostState(
	ctx context.Context,
	rc reservedConnAPI,
	sql string,
	reservationOptions *query.ReservationOptions,
	gatewaySessionSettings map[string]string,
	passthroughRow bool,
	callback func(context.Context, *sqltypes.Result) error,
) (*query.ReservedState, error) {
	reasons := protoutil.GetReasons(reservationOptions)
	preQueryReasons := rc.RemainingReasons()
	addedStatementLocalReasons := uint32(0)

	// If the caller is adding reservation reasons (e.g., promoting a temp-table
	// reservation to also hold a transaction), apply them now.
	if reasons != 0 {
		// If the new reasons include transaction and the connection is not
		// already in a transaction, execute BEGIN before the query.
		if protoutil.RequiresBegin(reasons) && !rc.IsInTransaction() {
			beginQuery := "BEGIN"
			if reservationOptions.GetBeginQuery() != "" {
				beginQuery = reservationOptions.GetBeginQuery()
			}
			if err := rc.BeginWithQuery(ctx, beginQuery); err != nil {
				return e.buildReservedStateFromAPI(rc), fmt.Errorf("failed to begin transaction on reserved connection: %w", err)
			}
		}
		// Add all requested non-transaction reasons to the reservation
		// (BeginWithQuery already added ReasonTransaction internally). Track the
		// statement-local bits that were not present before this query so we can
		// unwind them if PostgreSQL rejects the statement. Session-level reasons
		// such as advisory locks are deliberately not included here: if the lock
		// was acquired before a later statement error, PostgreSQL can keep it.
		if nonBeginReasons := reasons &^ protoutil.ReasonTransaction; nonBeginReasons != 0 {
			addedStatementLocalReasons = (nonBeginReasons &^ preQueryReasons) & protoutil.StatementLocalReasons
			rc.AddReservationReason(nonBeginReasons)
		}
	}

	// Register pin-portal entries for DECLARE … WITH HOLD before running
	// the DECLARE itself so the bitmask is consistent during the round
	// trip. The gateway only records the cursor in OpenHoldCursors on
	// DECLARE success, so we mirror that here: if PG rejects the
	// DECLARE (outside-of-transaction, syntax error, table missing,
	// duplicate name, etc.) we roll back every pin we just added so
	// the multipooler-side bitmask matches what the gateway thinks is
	// open. Without this, a failed DECLARE outside an explicit
	// transaction block would leak ReasonPortal on the reserved
	// connection until session disconnect.
	pinNames := reservationOptions.GetPinPortalNames()
	for _, name := range pinNames {
		rc.ReserveForPortal(name)
	}

	// Opaque row passthrough for this statement; set and reset here where the
	// reserved connection is still owned (not yet released by the error paths
	// below), so a failover-time release cannot race a deferred reset.
	rc.Conn().SetPassthroughRow(passthroughRow)
	streamErr := rc.QueryStreaming(ctx, sql, callback)
	rc.Conn().SetPassthroughRow(false)
	if err := streamErr; err != nil {
		// A dead backend session means the reserved conn is gone regardless of
		// any pinned portals — release it instead of reporting a bogus live state.
		if mterrors.IsConnectionDead(err) {
			_, rerr := e.reservedConnError(rc, "query execution failed", err)
			return nil, rerr
		}
		// Roll back every pin we registered for this DECLARE — PG
		// rejected the statement, so the gateway will never call
		// AddOpenHoldCursor and any matching CLOSE will not arrive.
		// ReleasePortal returns true iff the call drained the *last*
		// reservation reason on the connection (the bool propagates
		// IsEmpty(), not "ReasonPortal cleared"), so a single true
		// is sufficient to know the conn should be released.
		shouldRelease := false
		for _, name := range pinNames {
			if rc.ReleasePortal(name) {
				shouldRelease = true
			}
		}
		if addedStatementLocalReasons&protoutil.ReasonTempTable != 0 {
			if rc.RemoveReservationReason(protoutil.ReasonTempTable) {
				shouldRelease = true
			}
		}
		if len(pinNames) == 0 && addedStatementLocalReasons&protoutil.ReasonPortal != 0 {
			if rc.RemoveReservationReason(protoutil.ReasonPortal) {
				shouldRelease = true
			}
		}
		if shouldRelease {
			// A clean PostgreSQL statement error aborted atomically: the
			// backend's session state is unchanged since acquisition, so the
			// label applied then is still truthful and the connection is
			// reusable. Indeterminate failures (cancellation, deadline, dead
			// socket) keep the tainting ReleaseError.
			if reserved.IsRecoverableSQLError(err) {
				rc.Release(reserved.ReleaseStatementError, gatewaySessionSettings)
			} else {
				rc.Release(reserved.ReleaseError, nil)
			}
			return nil, wrapQueryError(err)
		}
		return e.buildReservedStateFromAPI(rc), wrapQueryError(err)
	}

	// The statement succeeded with a temp reason requested — taint the backend
	// so release closes it (see MarkTempTainted; the failure branch above
	// unwinds instead). Keyed on this statement's requested reasons, not the
	// unwind-tracking addedStatementLocalReasons: a repeat temp statement on an
	// already-reserved conn re-latches idempotently.
	if reasons&protoutil.ReasonTempTable != 0 {
		rc.MarkTempTainted()
	}

	releaseSettings := gatewaySessionSettings

	// Apply portal releases after the query succeeds. CLOSE forwards the
	// statement to PG first; only on success do we unpin so the
	// gateway's HOLD-cursor bookkeeping matches the server side.
	// ReleasePortal returns true iff this call drained the last
	// reservation reason on the connection — when that happens, return
	// the backend to the pool and surface a zero ReservedState so the
	// gateway clears its shard tracking.
	shouldRelease := false
	for _, name := range reservationOptions.GetReleasePortalNames() {
		if rc.ReleasePortal(name) {
			shouldRelease = true
		}
	}
	if shouldRelease {
		rc.Release(reserved.ReleasePortalComplete, releaseSettings)
		return nil, nil
	}

	// This is the existing-reservation path (the caller holds a reservedId). If the
	// gateway flagged this statement as touching an advisory lock (e.g.
	// pg_advisory_unlock), re-probe pg_locks; when that releases the last
	// session-level lock the backend was pinned for, the reservation is genuinely
	// over. Unpin the backend and return it to the pool. This mirrors the
	// ReleasePortalComplete unpin above — the reservation genuinely existed, so its
	// session state is already tracked and releaseSettings describes it truthfully;
	// no reset is needed (that is only for the fresh, never-actually-reserved
	// paths). Gated on the recheck signal so the probe runs only on
	// advisory-touching statements, not after every query on a pinned connection.
	if reservationOptions.GetRecheckAdvisoryLocks() && e.maybeUnpinSessionAdvisoryLock(ctx, rc) {
		rc.Release(reserved.ReleaseAdvisoryUnlock, releaseSettings)
		return nil, nil
	}

	return e.buildReservedStateFromAPI(rc), nil
}

// maybeUnpinSessionAdvisoryLock checks, after a statement on a connection
// reserved for session-level advisory locks, whether the session still holds
// any advisory lock. If none remain it clears ReasonSessionAdvisoryLock and
// returns true iff that cleared the connection's last reservation reason — i.e.
// the advisory lock was the only thing pinning it, so the caller should release
// the now-unreserved connection. Returns false whenever the connection stays
// pinned (a lock is still held, another reason remains, or the probe was skipped
// or failed).
//
// PostgreSQL is the source of truth for the (reference-counted) lock state, so
// this is robust against pg_try_advisory_lock calls that failed, keys locked
// and unlocked an equal number of times, pg_advisory_unlock_all(), and unlock
// calls buried in functions or dynamic SQL — cases gateway-side counting could
// never get right. The cost is one extra round trip per statement while the
// session holds an advisory lock, which is a rare and already-pinned state.
func (e *Executor) maybeUnpinSessionAdvisoryLock(ctx context.Context, rc reservedConnAPI) bool {
	// Only meaningful for advisory-lock reservations, and only outside a
	// transaction: inside one ReasonTransaction keeps the backend pinned anyway,
	// and transaction-level advisory locks would pollute the probe.
	if !protoutil.HasSessionAdvisoryLockReason(rc.RemainingReasons()) || rc.IsInTransaction() {
		return false
	}

	results, err := rc.Query(ctx, constants.PgLocksAdvisoryProbeSQL)
	if err != nil {
		// Err on the side of staying pinned: handing back a connection that may
		// still hold the client's locks would leak them to the next session.
		// The connection is reclaimed when the session ends regardless.
		e.logger.WarnContext(ctx, "advisory-lock probe failed; keeping connection pinned",
			"reserved_conn_id", rc.ConnID(), "error", err)
		return false
	}

	// SELECT EXISTS always returns exactly one row, so an empty result is
	// unexpected — treat it like a probe failure and stay pinned rather than
	// fall through with held=false and risk releasing a backend that may still
	// hold the client's locks.
	if len(results) == 0 {
		e.logger.WarnContext(ctx, "advisory-lock probe returned no rows; keeping connection pinned",
			"reserved_conn_id", rc.ConnID())
		return false
	}

	var held bool
	if scanErr := ScanSingleRow(results[0], &held); scanErr != nil {
		e.logger.WarnContext(ctx, "advisory-lock probe returned unexpected result; keeping connection pinned",
			"reserved_conn_id", rc.ConnID(), "error", scanErr)
		return false
	}
	if held {
		return false
	}

	// No advisory locks remain: drop the reason. RemoveReservationReason returns
	// true iff that drained the last reservation reason, i.e. the advisory lock was
	// the only thing keeping the connection reserved.
	drained := rc.RemoveReservationReason(protoutil.ReasonSessionAdvisoryLock)
	e.logger.DebugContext(ctx, "dropped advisory-lock reservation reason; no locks remain",
		"reserved_conn_id", rc.ConnID())
	return drained
}

// resetAndRelease returns a connection that took the reserved path but never
// ultimately reserved a backend — a failed pg_try_advisory_lock, or a maxRows
// portal that completed without suspending — to the pool as a CLEAN backend. The
// gateway planned the statement as if it would reserve (keeping a pinned
// set_config as is_local=false), so the statement may have left session state the
// release label does not describe; RESET ALL discards it and the backend re-enters
// the pool with an empty label under ReleaseUnreserved. If the reset fails the
// backend cannot be trusted clean, so it is tainted rather than recycled.
//
// This is distinct from unpinning a reservation that genuinely existed (e.g. an
// advisory unlock, a portal close), which releases with the truthful settings map
// and does not reset — see the ReleaseAdvisoryUnlock / ReleasePortalComplete
// releases on the existing-reservation path.
func (e *Executor) resetAndRelease(ctx context.Context, rc reservedConnAPI) {
	if err := rc.ResetAllSettings(ctx); err != nil {
		e.logger.WarnContext(ctx, "failed to reset backend before release; tainting",
			"reserved_conn_id", rc.ConnID(), "error", err)
		rc.Release(reserved.ReleaseError, nil)
		return
	}
	rc.Release(reserved.ReleaseUnreserved, nil)
}

// Close closes the executor and releases resources.
// Note: The poolManager is managed by the caller (QueryPoolerServer), not closed here.
func (e *Executor) Close() error {
	return nil
}

// PortalStreamExecute executes a portal (bound prepared statement) and streams results back via callback.
// A reserved connection is used when any of these hold: ReservedConnectionId is
// already set, MaxRows > 0 (the portal may be suspended and need resumption), or
// reservationOptions carries reasons (the caller wants this portal to reserve a
// backend — e.g. it opens a transaction or temp table). Otherwise a regular
// connection is used for better pool efficiency.
//
// portalOptions carries portal-only knobs (e.g. include_describe). Nil leaves
// every field at the proto default.
//
// reservationOptions mirrors StreamExecute: when it carries reasons and no
// ReservedConnectionId is set, a fresh backend is reserved with those reasons
// (running BeginQuery first if ReasonTransaction is set) before the portal runs;
// when a reserved connection already exists, the reasons are OR'd onto it.
func (e *Executor) PortalStreamExecute(
	ctx context.Context,
	target *query.Target,
	preparedStatement *query.PreparedStatement,
	portal *query.Portal,
	options *query.ExecuteOptions,
	portalOptions *multipoolerpb.PortalExecuteOptions,
	reservationOptions *query.ReservationOptions,
	callback func(context.Context, *sqltypes.Result) error,
) (reservedState *query.ReservedState, err error) {
	if target == nil {
		target = &query.Target{}
	}
	if preparedStatement == nil {
		return nil, errors.New("prepared statement is required")
	}
	if portal == nil {
		return nil, errors.New("portal is required")
	}

	// Record the portal execution in mg.pooler.query.* like the simple-query
	// paths do. The extended protocol is what drivers use, so without this the
	// pooler's own query metrics missed most traffic and the otelgrpc rpc.*
	// metrics were the only per-statement signal. Rows are counted through the
	// callback; pool_type is decided below once the branch is known.
	poolType := poolTypeRegular
	start := time.Now()
	var rowsStreamed int64
	origCallback := callback
	callback = func(ctx context.Context, r *sqltypes.Result) error {
		if r != nil {
			rowsStreamed += int64(r.RowCount())
		}
		return origCallback(ctx, r)
	}
	defer func() {
		e.metrics.recordQuery(ctx, poolType, time.Since(start), rowsStreamed, err)
	}()

	user := e.getUserFromOptions(options)
	var settings map[string]string
	if options != nil {
		settings = options.SessionSettings
	}

	maxRows := int32(0)
	if options != nil && options.MaxRows > 0 {
		maxRows = int32(options.MaxRows)
	}

	e.logger.DebugContext(ctx, "portal stream execute",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"user", user,
		"statement", preparedStatement.Name,
		"portal", portal.Name,
		"max_rows", maxRows)

	// Convert formats from int32 to int16
	paramFormats := int32ToInt16Slice(portal.ParamFormats)
	resultFormats := int32ToInt16Slice(portal.ResultFormats)

	includeDescribe := portalOptions.GetIncludeDescribe()
	reasons := protoutil.GetReasons(reservationOptions)

	// Use reserved connection if:
	// 1. ReservedConnectionId is already set (e.g., from transaction or previous portal)
	// 2. MaxRows > 0 (portal may be suspended and need resumption)
	// 3. reservationOptions carries reasons (caller wants this portal to reserve
	//    a backend, e.g. it opens a transaction or temp table)
	if (options != nil && options.ReservedConnectionId > 0) || maxRows > 0 || reasons != 0 {
		poolType = poolTypeReserved
		return e.portalExecuteWithReserved(ctx, preparedStatement, portal, options, reservationOptions, settings, user, maxRows, includeDescribe, paramFormats, resultFormats, callback)
	}

	// Use regular connection for non-suspended execution with no existing reservation
	clientKey, serverKey := scramKeysFromOptions(options)
	return e.portalExecuteWithRegular(ctx, preparedStatement, portal, settings, user, includeDescribe, clientKey, serverKey, paramFormats, resultFormats, options, callback)
}

// portalExecuteWithReserved executes a portal using a reserved connection.
//
// reservationOptions lets a portal reserve-and-run atomically (mirroring
// reserveAndStreamExecute on the simple path): when the connection is freshly
// reserved here, BEGIN runs first if ReasonTransaction is set and the remaining
// reasons are applied; when an existing reservation is promoted, the new reasons
// are OR'd onto it. nil/zero reservationOptions preserves the prior behavior of
// just running the portal on the (existing or new) reserved connection.
func (e *Executor) portalExecuteWithReserved(
	ctx context.Context,
	preparedStatement *query.PreparedStatement,
	portal *query.Portal,
	options *query.ExecuteOptions,
	reservationOptions *query.ReservationOptions,
	settings map[string]string,
	user string,
	maxRows int32,
	includeDescribe bool,
	paramFormats, resultFormats []int16,
	callback func(context.Context, *sqltypes.Result) error,
) (*query.ReservedState, error) {
	var reservedConn *reserved.Conn
	var err error

	// Track whether this call created the reservation. A freshly reserved
	// backend is owned by this call, so reservation-setup failures (e.g. BEGIN)
	// release it; an existing reservation is owned by the session and must
	// survive a single failed portal — the gateway decides its fate.
	newlyReserved := false

	// Check if we should use an existing reserved connection
	if options != nil && options.ReservedConnectionId > 0 {
		var done func()
		reservedConn, done, err = e.lookupReservedConn(ctx, options, user)
		if err != nil {
			return nil, err
		}
		defer done()
	} else {
		// Create a new reserved connection. Wire ensurePrepared as the
		// validate hook so that the Parse — the first user-issued write
		// on this freshly acquired socket — triggers a transparent
		// retry on a fresh socket if the pooled conn has been silently
		// closed by PostgreSQL. The post-acquire ensurePrepared call
		// below is a no-op for the new-conn path because connState
		// dedupes by canonical name.
		//
		// Parse is a session-level operation in PostgreSQL, so running it via
		// the validate hook (before any BEGIN below) is safe; the prepared
		// statement persists into the transaction.
		clientKey, serverKey := scramKeysFromOptions(options)
		acqStart := time.Now()
		var done func()
		reservedConn, done, err = e.poolManager.NewReservedConn(ctx, settings, user, clientKey, serverKey, e.reservedConnOptions(reserved.WithValidate(func(ctx context.Context, conn *regular.Conn) error {
			_, err := e.ensurePrepared(ctx, conn, preparedStatement)
			return err
		}))...)
		e.metrics.recordPoolAcquire(ctx, poolTypeReserved, time.Since(acqStart), err)
		if err != nil {
			return nil, preExecutionUnavailableError(fmt.Errorf("failed to create reserved connection for user %s: %w", user, err))
		}
		defer done()
		newlyReserved = true
	}

	// When tracking is enabled, record the vpid mapping only for a freshly
	// reserved backend before the BEGIN below can run. A resumed reservation
	// already has its row; the mapping lives outside PostgreSQL session GUC
	// state, so ApplySettings RESET ALL does not affect it.
	if newlyReserved {
		e.trackVpidOnReserved(ctx, reservedConn, options)
	}

	// Apply reservation reasons requested for this portal, mirroring
	// reserveAndStreamExecute / streamExecuteOnReservedConn: run BEGIN when a
	// transaction reason is added (and the connection isn't already in one),
	// then OR the remaining reasons onto the connection. Done before
	// Bind/Execute so the portal runs inside the transaction.
	reasons := protoutil.GetReasons(reservationOptions)
	addedStatementLocal := uint32(0)
	if reasons != 0 {
		if protoutil.RequiresBegin(reasons) && !reservedConn.IsInTransaction() {
			beginQuery := "BEGIN"
			if reservationOptions.GetBeginQuery() != "" {
				beginQuery = reservationOptions.GetBeginQuery()
			}
			if err := reservedConn.BeginWithQuery(ctx, beginQuery); err != nil {
				if newlyReserved {
					reservedConn.Release(reserved.ReleaseError, nil)
					return nil, err
				}
				return e.buildReservedState(reservedConn), fmt.Errorf("failed to begin transaction on reserved connection: %w", err)
			}
		}
		// Track the statement-local bits not present before this portal so
		// portalReservedError can unwind them if PostgreSQL rejects the
		// statement, mirroring streamExecuteOnReservedConnWithPostState.
		addedStatementLocal = (reasons &^ reservedConn.RemainingReasons()) & protoutil.StatementLocalReasons
		// OR the requested reasons onto the connection. AddReservationReason is
		// idempotent, so re-adding ReasonTransaction (already set by
		// BeginWithQuery above) is harmless.
		reservedConn.AddReservationReason(reasons)
	}

	// Ensure the statement is prepared on this connection (with consolidation).
	// For the new-conn branch this is a no-op because the validate hook above
	// already parsed it; for the existing-conn branch this is the only call.
	canonicalName, err := e.ensurePrepared(ctx, reservedConn.Conn(), preparedStatement)
	if err != nil {
		return e.portalReservedError(reservedConn, portal.Name, options, newlyReserved, addedStatementLocal, err)
	}

	// Bind and execute using the portal's own name and the canonical statement name.
	// When the protocol layer folded Describe('P') into Execute, fuse the
	// backend round trip too so the portal description rides on the Execute
	// response. Heals a stale cached plan transparently the same way the
	// regular-connection path does: this backend may have been reserved by an
	// entirely different caller before a DDL invalidated the canonical
	// statement it left prepared, so a 0A000 here is not necessarily this
	// caller's fault, and it cannot recover on its own either.
	params := sqltypes.ParamsFromProto(portal.ParamLengths, portal.ParamValues)
	// Opaque row passthrough for this statement; reset after so the reserved
	// connection does not carry the mode into later transaction statements.
	reservedConn.Conn().SetPassthroughRow(options.GetPassthroughRow())
	bindExecute := func(canonicalName string) (bool, error) {
		if includeDescribe {
			return reservedConn.BindDescribeAndExecute(ctx, portal.Name, canonicalName, params, paramFormats, resultFormats, maxRows, callback)
		}
		return reservedConn.BindAndExecute(ctx, portal.Name, canonicalName, params, paramFormats, resultFormats, maxRows, callback)
	}
	completed, err := cachedPlanRetry(ctx, e, reservedConn.Conn(), preparedStatement, canonicalName, bindExecute)
	reservedConn.Conn().SetPassthroughRow(false)
	if err != nil {
		return e.portalReservedError(reservedConn, portal.Name, options, newlyReserved, addedStatementLocal, err)
	}

	releaseSettings := e.sessionSettingsFromOptions(options)

	// The portal executed successfully with a temp reason requested — taint
	// the backend so release closes it (see MarkTempTainted).
	if protoutil.GetReasons(reservationOptions)&protoutil.ReasonTempTable != 0 {
		reservedConn.MarkTempTainted()
	}

	// If portal is suspended (not completed), keep the reserved connection for
	// continuation. Do NOT probe advisory locks here: the extended-protocol
	// portal is mid-Execute, so issuing a simple probe query would corrupt the
	// protocol state on this backend.
	if !completed {
		reservedConn.ReserveForPortal(portal.Name)
		return e.buildReservedState(reservedConn), nil
	}

	// Portal completed — release this portal's reservation. ReleasePortal returns
	// true only when all reservation reasons are gone.
	if reservedConn.ReleasePortal(portal.Name) {
		reservedConn.Release(reserved.ReleasePortalComplete, releaseSettings)
		return nil, nil
	}

	// The connection stays reserved for other reasons. If the gateway flagged
	// this portal as touching an advisory lock (acquire that may have failed, or
	// a release over the extended protocol), re-probe pg_locks and unpin if none
	// remain. Gated on the recheck signal to keep the probe off the hot path.
	if reservationOptions.GetRecheckAdvisoryLocks() {
		e.maybeUnpinSessionAdvisoryLock(ctx, reservedConn)
	}

	// A backend freshly reserved by this call that holds no reservation reason
	// (e.g. a maxRows portal that completed on its first Execute without ever
	// suspending, so ReserveForPortal was never called) must not be handed back
	// as a reservation — nothing keeps it pinned. Reset it clean and release it to
	// the pool instead of leaving a reason-less reservation dangling; the portal's
	// set_config may have committed is_local=false state that must not ride back
	// into the pool. Gate on newlyReserved so a caller-held reservation is left
	// untouched (matching portalReservedError).
	if newlyReserved && reservedConn.RemainingReasons() == 0 {
		e.resetAndRelease(ctx, reservedConn)
		return nil, nil
	}

	return e.buildReservedState(reservedConn), nil
}

// portalReservedError reconciles reservation bookkeeping after a portal-path
// error on a reserved backend. PostgreSQL-level errors leave the connection
// protocol-synchronized (the client drains through ReadyForQuery), so an
// explicit transaction/advisory reservation must survive for the client to
// observe normal failed-transaction semantics and issue ROLLBACK. Only
// connection-level failures taint the backend. If this call created the
// reservation and no reason survived the failed statement, release the backend
// and return a zero ReservedState.
//
// addedStatementLocal carries the protoutil.StatementLocalReasons bits this
// portal execute newly added: the failed statement aborted atomically, so the
// state those reasons stand for (a temp table, a portal) never materialized
// and they unwind here (ReasonPortal is owned by ReleasePortal below).
// Without the unwind the portal path unwound nothing at all, so a reason added
// by a failed Bind/Execute outlived it and pinned an otherwise healthy backend
// until the inactivity timeout.
func (e *Executor) portalReservedError(reservedConn *reserved.Conn, portalName string, options *query.ExecuteOptions, newlyReserved bool, addedStatementLocal uint32, err error) (*query.ReservedState, error) {
	if mterrors.IsConnectionDead(err) {
		reservedConn.Release(reserved.ReleaseError, nil)
		return nil, wrapQueryError(err)
	}

	shouldRelease := false
	if unwind := addedStatementLocal &^ protoutil.ReasonPortal; unwind != 0 {
		if reservedConn.RemoveReservationReason(unwind) {
			shouldRelease = true
		}
	}
	if reservedConn.ReleasePortal(portalName) {
		shouldRelease = true
	}
	if shouldRelease || (newlyReserved && reservedConn.RemainingReasons() == 0) {
		reservedConn.Release(reserved.ReleasePortalComplete, e.sessionSettingsFromOptions(options))
		return nil, wrapQueryError(err)
	}
	return e.buildReservedState(reservedConn), wrapQueryError(err)
}

// cachedPlanRetry runs op against canonicalName and heals a stale cached
// plan when the connection is still able to run a retry. If a DDL changed
// the result type of the cached plan, PostgreSQL returns 0A000 "cached plan
// must not change result type" — on Bind/Execute, and on a bare statement
// Describe too (for any statement that returns rows:
// exec_describe_statement_message calls CachedPlanGetTargetList, which calls
// RevalidateCachedQuery, just like Bind does).
//
// Because prepared statements are shared by canonical name across every
// caller of this connection, no caller can recover just by re-preparing
// under its own name (that maps right back to the same stale backend
// statement), so on 0A000 this always closes the stale backend statement —
// PostgreSQL's Close ('C') protocol message has no aborted-transaction
// guard, unlike Describe/Bind, since it's handled directly rather than
// routed through the SQL executor — and drops the per-connection cache
// entry. Without this, whoever next tries this canonical name on this
// connection would either wrongly trust the stale entry (if only the local
// bookkeeping were dropped) or collide with "prepared statement already
// exists" on its next Parse (if only the backend statement were closed).
//
// The retry itself only happens if the connection is still usable
// afterward. A stale plan invalidated while running inside an explicit
// transaction leaves that transaction itself unusable — PostgreSQL fails
// every subsequent command with "transaction is aborted" once any statement
// in it errors, so a caller in that state cannot retry in place no matter
// what multipooler does; retrying would only trade the diagnosable 0A000
// for that opaque secondary error. TxnStatusFailed is exactly this case
// (never seen except after an error inside an explicit transaction); the
// original 0A000 is preserved instead, and the caller has to deal with it
// the same way it would deal with any other error inside that transaction —
// by rolling back and retrying the transaction as a whole.
//
// A free function rather than a method: Go methods cannot have type
// parameters, and op's result type (bool for Bind/Execute,
// *query.StatementDescription for Describe) is the only thing that differs
// between callers.
func cachedPlanRetry[T any](
	ctx context.Context,
	e *Executor,
	conn *regular.Conn,
	preparedStatement *query.PreparedStatement,
	canonicalName string,
	op func(canonicalName string) (T, error),
) (T, error) {
	result, err := op(canonicalName)
	if err != nil && mterrors.IsStalePreparedStatementError(err) {
		_ = conn.CloseStatement(ctx, canonicalName)
		conn.State().DeletePreparedStatement(canonicalName)

		if conn.TxnStatus() == protocol.TxnStatusFailed {
			return result, err
		}

		var perr error
		canonicalName, perr = e.ensurePrepared(ctx, conn, preparedStatement)
		if perr != nil {
			var zero T
			return zero, perr
		}
		result, err = op(canonicalName)
	}
	return result, err
}

// portalExecuteWithRegular executes a portal using a regular pooled connection.
// clientKey and serverKey are the SCRAM passthrough keys forwarded by the
// caller's session; see connpoolmanager.GetRegularConn.
func (e *Executor) portalExecuteWithRegular(
	ctx context.Context,
	preparedStatement *query.PreparedStatement,
	portal *query.Portal,
	settings map[string]string,
	user string,
	includeDescribe bool,
	clientKey, serverKey []byte,
	paramFormats, resultFormats []int16,
	options *query.ExecuteOptions,
	callback func(context.Context, *sqltypes.Result) error,
) (*query.ReservedState, error) {
	acqStart := time.Now()
	conn, err := e.poolManager.GetRegularConnWithSettings(ctx, settings, user, clientKey, serverKey)
	e.metrics.recordPoolAcquire(ctx, poolTypeRegular, time.Since(acqStart), err)
	if err != nil {
		return nil, preExecutionUnavailableError(fmt.Errorf("failed to get connection for user %s: %w", user, err))
	}
	defer e.recycleTrackedRegularConn(conn)

	// Opaque row passthrough (test-only): see the StreamExecute path. Reset on
	// return so the pooled connection goes back structured-by-default.
	conn.Conn.SetPassthroughRow(options.GetPassthroughRow())
	defer func() { conn.Conn.SetPassthroughRow(false) }()

	// When tracking is enabled, record the vpid mapping for this pooled regular
	// conn. The defer above clears it before the backend returns to the idle pool.
	e.trackVpidOnRegular(ctx, conn.Conn, options)

	params := sqltypes.ParamsFromProto(portal.ParamLengths, portal.ParamValues)

	bindExecute := func(canonicalName string) (bool, error) {
		if includeDescribe {
			return conn.Conn.BindDescribeAndExecute(ctx, portal.Name, canonicalName, params, paramFormats, resultFormats, 0, callback)
		}
		return conn.Conn.BindAndExecute(ctx, portal.Name, canonicalName, params, paramFormats, resultFormats, 0, callback)
	}

	canonicalName, err := e.ensurePrepared(ctx, conn.Conn, preparedStatement)
	if err != nil {
		return nil, err
	}

	_, err = cachedPlanRetry(ctx, e, conn.Conn, preparedStatement, canonicalName, bindExecute)
	if err != nil {
		return nil, wrapQueryError(err)
	}

	// No reserved connection for regular execution
	return nil, nil
}

// lookupReservedConn looks up the reserved connection that options names and
// takes its lock for the calling operation, waiting for an operation already
// running on it for as long as ctx allows (see reserved.Pool.Get). On success
// the caller must call the returned done function when its operation has
// finished. done is never nil.
//
// On failure the error is the one the entry point returns to the gateway,
// with no reservation state:
//
//   - The reservation is gone: the reserved-connection-terminated error
//     (mterrors.IsReservedConnectionTerminated), so the gateway clears its
//     tracking.
//   - ctx ended while another operation still held the connection: an error
//     that wraps reserved.ErrConnInUse and the cause of the context's end.
//     The reservation is still there and this operation did not touch it, so
//     it is not reported terminated. No state goes with the error: its
//     caller's context has ended.
//
// This is the lookup for statements and for the steps of a COPY. The requests
// that end a transaction, a COPY or the reservation itself use
// lockReservedConnForCleanup.
func (e *Executor) lookupReservedConn(ctx context.Context, options *query.ExecuteOptions, user string) (*reserved.Conn, func(), error) {
	connID := options.GetReservedConnectionId()
	rc, done, err := e.poolManager.GetReservedConn(ctx, int64(connID), user)
	if errors.Is(err, reserved.ErrConnNotFound) {
		// Connection destroyed: the gateway clears its tracking on this error.
		err = mterrors.NewReservedConnectionTerminated(connID)
	}
	return rc, done, err
}

// lockReservedConnForCleanup is the lookup for the requests that end something
// on a reserved connection: ConcludeTransaction, DiscardTempTables, CopyAbort
// and ReleaseReservedConnection. what names the request in the log.
//
// The gateway acts on the answer of such a request at once: it tells the
// client the transaction is over, goes on using the reservation as if the COPY
// had ended, or forgets the reservation. So the request cannot fail with "in
// use": it either gets the connection or makes sure it is gone.
//
//   - It waits for an operation already running on the connection for up to
//     Executor.cleanupLockWait, whatever the state of ctx: a release or a COPY
//     abort cleans up after a caller that has gone, and a session with no
//     statement timeout sends COMMIT and ROLLBACK with no deadline at all.
//   - If the operation outlasts the wait, the backend is terminated through
//     the pool's kill path, which does not take the lock. PostgreSQL rolls the
//     transaction back and frees its locks. The operation that held the
//     connection fails on a dead backend and releases the connection when it
//     ends. If the terminate itself fails, the socket is closed all the same
//     and the reservation ends; the backend then rolls back when it next
//     reads or writes that socket.
//
// ctx may have ended by the time the lock is taken. ConcludeTransaction and
// DiscardTempTables then send nothing (see there).
//
// On failure the error is the reserved-connection-terminated error, as for a
// reservation that was already gone, and the gateway clears its tracking.
// done is never nil.
func (e *Executor) lockReservedConnForCleanup(ctx context.Context, options *query.ExecuteOptions, user, what string) (*reserved.Conn, func(), error) {
	connID := options.GetReservedConnectionId()
	waitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.cleanupLockWait)
	defer cancel()

	rc, done, err := e.poolManager.GetReservedConn(waitCtx, int64(connID), user)
	if err == nil {
		return rc, done, nil
	}

	if errors.Is(err, reserved.ErrConnInUse) {
		killCtx, cancelKill := context.WithTimeout(context.WithoutCancel(ctx), admin.DefaultCancelTimeout)
		defer cancelKill()
		found := e.poolManager.KillReservedConn(killCtx, int64(connID), user)
		// What became of the backend is in the pool's own log line: terminated,
		// or socket closed after a failed terminate.
		e.logger.WarnContext(ctx, "an operation still held a reserved connection after the wait: ending the reservation",
			"request", what,
			"reserved_conn_id", connID,
			"waited", e.cleanupLockWait,
			// false: the reservation was already gone when the wait ended.
			"reservation_found", found)
	}
	return nil, done, mterrors.NewReservedConnectionTerminated(connID)
}

func reservedConnTerminatedError(connID int64, err error) error {
	var diag *mterrors.PgDiagnostic
	if errors.As(err, &diag) {
		return diag
	}
	return mterrors.NewReservedConnectionTerminated(uint64(connID))
}

// reservedConnError converts an error from an operation on an EXISTING reserved
// connection into the (ReservedState, error) pair the RPC should return, so call sites
// never repeat the connection-vs-ordinary-error decision.
//
// On a dead reserved backend, release the reservation. If PostgreSQL sent a
// diagnostic before closing, return it verbatim; synthesize reserved-connection
// terminated only for a bare transport death with no diagnostic.
//
// Any other error leaves the backend usable (e.g. an aborted-transaction PG
// ErrorResponse), so return (buildReservedState, wrapped-error) — keep the reservation
// and let the gateway keep tracking it. RPCs that report no ReservedState (Describe,
// CopySendData) discard the state.
func (e *Executor) reservedConnError(rc reservedConnAPI, wrap string, err error) (*query.ReservedState, error) {
	if mterrors.IsConnectionDead(err) {
		rc.Release(reserved.ReleaseError, nil)
		return nil, reservedConnTerminatedError(rc.ConnID(), err)
	}
	return e.buildReservedStateFromAPI(rc), mterrors.Wrap(err, wrap)
}

// concludeTransactionError classifies a CommitResult/RollbackResult failure
// for ConcludeTransaction. Release/taint on anything that isn't provably a
// clean SQL-level error from PostgreSQL itself — reserved.IsRecoverableSQLError
// is the same predicate CommitResult/RollbackResult already used to decide
// whether to reconcile the reservation bitmask and connstate, so a
// connection this returns false for was never given that reconciliation:
// trusting it as "still reserved and healthy" here would be exactly as much
// of a guess as clearing its transaction reason would have been at the
// query layer. This folds the indeterminate case (e.g. a context
// cancellation, which carries no proof PG ever replied) into the same
// defensive taint path as a confirmed-dead connection, matching this
// package's pre-existing default of tainting on any conclude failure except
// the one case this fix specifically carves out.
//
// Otherwise the backend is confirmed still healthy: CommitResult/RollbackResult
// already reconciled the reservation bitmask and connstate with what
// PostgreSQL actually did (e.g. a COMMIT that failed on a deferred
// constraint behaves like ROLLBACK and already cleared the transaction
// reason). So release only if no other reason (temp table, portal, ...)
// still holds the connection — and never taint a connection we've confirmed
// is fine — otherwise return the authoritative surviving state so the
// caller can propagate it.
func (e *Executor) concludeTransactionError(reservedConn *reserved.Conn, releaseReason reserved.ReleaseReason, options *query.ExecuteOptions, rollbackSessionSettings map[string]string, err error) (*query.ReservedState, error) {
	if !reserved.IsRecoverableSQLError(err) {
		reservedConn.Release(reserved.ReleaseError, nil)
		return nil, err
	}
	if reservedConn.RemainingReasons() == 0 {
		// A recoverable conclusion failure means PostgreSQL resolved the
		// transaction as a rollback (a COMMIT that fails cleanly — e.g. a
		// deferred constraint — rolls back), so the backend's session state
		// reverted to the pre-BEGIN map. Label it with that, never the
		// in-transaction map the request options carry; a missing rollback map
		// is an invariant violation (the gateway always sends it), so fail
		// closed and replace the connection.
		if rollbackSessionSettings == nil {
			e.logger.Error("conclude missing rollback_session_settings on a rollback outcome; tainting the backend")
			reservedConn.Release(reserved.ReleaseError, nil)
			return nil, err
		}
		reservedConn.Release(releaseReason, rollbackSessionSettings)
		return nil, err
	}
	return e.buildReservedState(reservedConn), err
}

// Describe returns metadata about a prepared statement or portal.
func (e *Executor) Describe(
	ctx context.Context,
	target *query.Target,
	preparedStatement *query.PreparedStatement,
	portal *query.Portal,
	options *query.ExecuteOptions,
) (*query.StatementDescription, error) {
	if target == nil {
		target = &query.Target{}
	}

	if preparedStatement == nil {
		return nil, errors.New("no prepared statement provided")
	}

	user := e.getUserFromOptions(options)
	var settings map[string]string
	if options != nil {
		settings = options.SessionSettings
	}

	e.logger.DebugContext(ctx, "describe",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"user", user,
		"has_statement", preparedStatement != nil,
		"has_portal", portal != nil,
		"reserved_connection_id", options.GetReservedConnectionId())

	// Acquire the connection: reserved (transactional) or regular (pooled).
	var conn *regular.Conn
	var reservedConn *reserved.Conn // non-nil iff using an existing reserved connection
	if options != nil && options.ReservedConnectionId > 0 {
		var done func()
		var err error
		reservedConn, done, err = e.lookupReservedConn(ctx, options, user)
		if err != nil {
			return nil, err
		}
		defer done()

		conn = reservedConn.Conn()
	} else {
		clientKey, serverKey := scramKeysFromOptions(options)
		pooled, err := e.poolManager.GetRegularConnWithSettings(ctx, settings, user, clientKey, serverKey)
		if err != nil {
			return nil, preExecutionUnavailableError(fmt.Errorf("failed to get connection for user %s: %w", user, err))
		}
		defer e.recycleTrackedRegularConn(pooled)

		conn = pooled.Conn
	}

	// Ensure the statement is prepared on this connection
	canonicalName, err := e.ensurePrepared(ctx, conn, preparedStatement)
	if err != nil {
		if reservedConn != nil {
			_, rerr := e.reservedConnError(reservedConn, "failed to ensure prepared statement", err)
			return nil, rerr
		}
		return nil, preExecutionUnavailableError(err)
	}

	// Both branches below heal a stale cached plan the same way the
	// execute paths do (cachedPlanRetry): PostgreSQL
	// revalidates a prepared statement's result shape on Describe too, not
	// just Bind/Execute, so a DDL that invalidated the canonical statement
	// since this connection last prepared it surfaces the same 0A000 here.
	// Without healing, a caller who never touched the original statement —
	// this connection may have been reserved, or pulled from the regular
	// pool, from an entirely different session — would get hit with a raw,
	// unrecoverable error for something that isn't its fault.
	if portal != nil {
		paramFormats := int32ToInt16Slice(portal.ParamFormats)
		resultFormats := int32ToInt16Slice(portal.ResultFormats)
		params := sqltypes.ParamsFromProto(portal.ParamLengths, portal.ParamValues)
		desc, err := cachedPlanRetry(ctx, e, conn, preparedStatement, canonicalName, func(name string) (*query.StatementDescription, error) {
			return conn.BindAndDescribe(ctx, name, params, paramFormats, resultFormats)
		})
		if err != nil {
			if reservedConn != nil {
				_, rerr := e.reservedConnError(reservedConn, "failed to describe portal", err)
				return nil, rerr
			}
			return nil, preExecutionUnavailableError(fmt.Errorf("failed to describe portal: %w", err))
		}
		return desc, nil
	}

	// Describe prepared using canonical name
	desc, err := cachedPlanRetry(ctx, e, conn, preparedStatement, canonicalName, func(name string) (*query.StatementDescription, error) {
		return conn.DescribePrepared(ctx, name)
	})
	if err != nil {
		if reservedConn != nil {
			_, rerr := e.reservedConnError(reservedConn, "failed to describe prepared statement", err)
			return nil, rerr
		}
		return nil, preExecutionUnavailableError(fmt.Errorf("failed to describe prepared statement: %w", err))
	}
	return desc, nil
}

// ensurePrepared ensures the prepared statement is available on the connection.
// It uses the PoolerConsolidator to get a canonical name by (query, paramTypes),
// then checks the connection state to avoid redundant parsing.
// Returns the canonical statement name to use.
func (e *Executor) ensurePrepared(ctx context.Context, conn *regular.Conn, stmt *query.PreparedStatement) (string, error) {
	canonicalName := e.poolerConsolidator.CanonicalName(stmt.Query, stmt.ParamTypes)

	// Check if this connection already has the statement prepared
	connState := conn.State()
	existing := connState.GetPreparedStatement(canonicalName)
	if existing != nil && existing.Query == stmt.Query {
		if !stmt.GetForceReparse() {
			// Statement already prepared on this connection, reuse it
			return canonicalName, nil
		}
		// The client issued a fresh Parse for this query (force_reparse), which in
		// PostgreSQL always re-plans against the current catalog. The consolidated
		// backend statement on THIS connection may have been Parsed before a schema
		// change, so drop and re-Parse it rather than hand back a stale plan. This
		// covers the in-transaction path (a transaction is pinned to one backend,
		// so re-Parsing it here is sufficient); the reactive cachedPlanRetry heal
		// backstops the autocommit case where a later Bind/Execute lands on a
		// different pooled backend that still has the stale statement. Uses the
		// same invalidation primitives as that heal.
		_ = conn.CloseStatement(ctx, canonicalName)
		connState.DeletePreparedStatement(canonicalName)
	}

	// Parse the statement on this connection
	if err := conn.Parse(ctx, canonicalName, stmt.Query, stmt.ParamTypes); err != nil {
		return "", fmt.Errorf("failed to parse statement: %w", err)
	}

	// Store in connection state for future reuse
	connState.StorePreparedStatement(&query.PreparedStatement{
		Name:       canonicalName,
		Query:      stmt.Query,
		ParamTypes: stmt.ParamTypes,
	})

	return canonicalName, nil
}

// CopyReady initiates a COPY FROM STDIN operation and returns format information.
// Uses an existing reserved connection if ReservedConnectionId is set in options,
// otherwise creates a new reserved connection (COPY requires connection affinity).
func (e *Executor) CopyReady(
	ctx context.Context,
	target *query.Target,
	copyQuery string,
	options *query.ExecuteOptions,
	reservationOptions *query.ReservationOptions,
) (int16, []int16, *query.ReservedState, error) {
	user := e.getUserFromOptions(options)
	var settings map[string]string
	if options != nil {
		settings = options.SessionSettings
	}

	e.logger.DebugContext(ctx, "initiating COPY FROM STDIN",
		"query", copyQuery,
		"user", user)

	var (
		reservedConn  *reserved.Conn
		err           error
		format        int16
		columnFormats []int16
	)

	// Check if we should use an existing reserved connection
	if options != nil && options.ReservedConnectionId > 0 {
		var done func()
		reservedConn, done, err = e.lookupReservedConn(ctx, options, user)
		if err != nil {
			return 0, nil, nil, err
		}
		defer done()

		// Existing reserved conns are actively held (never idle in the
		// regular pool), so PostgreSQL's idle timeout cannot have closed
		// the socket between uses. InitiateCopyFromStdin runs directly
		// here without a stale-socket retry hop. When tracking is enabled, the
		// vpid mapping row was written at reservation time and stays valid through
		// COPY mode.
		// InitiateCopyFromStdin may return NoticeResponse diagnostics that
		// arrive before CopyInResponse (e.g. BEFORE STATEMENT triggers).
		// They are uncommon and harmless to drop here; the gateway's main
		// regression-test concern is trigger NOTICE output during the data
		// phase, which surfaces via ReadCopyDoneResponse in CopyFinalize.
		format, columnFormats, _, err = initiateCopyFromStdin(ctx, reservedConn.Conn(), copyQuery)
		if err != nil {
			// InitiateCopyFromStdin distinguishes two failure modes:
			//   - Connection-level error (broken socket): conn is dead, release it.
			//   - PG ErrorResponse + drained ReadyForQuery (e.g., "column does
			//     not exist", "conflicting options"): conn is back in a clean
			//     'I'/'T'/'E' state and is safe to reuse. The reserved conn may
			//     still be holding other reasons (transaction, temp table), so
			//     destroying it here would orphan that state and force every
			//     subsequent statement to fail with "reserved connection not
			//     found". Return the current state alongside the error so the
			//     gateway can keep tracking the conn.
			// A statement cancelled because ctx was cancelled is the second
			// kind: PostgreSQL answers the cancel with an ErrorResponse.
			// Surface PG errors un-wrapped so the gateway can re-emit a
			// verbatim ErrorResponse — see ReadCopyDoneResponse error path
			// in CopyFinalize for the same rationale.
			if mterrors.IsConnectionDead(err) {
				reservedConn.Release(reserved.ReleaseError, nil)
				return 0, nil, nil, err
			}
			return 0, nil, e.buildReservedState(reservedConn), err
		}
	} else {
		// New reserved conn — wire BEGIN-if-needed and InitiateCopyFromStdin
		// through the validate hook so that the first writes on this
		// freshly acquired socket can be transparently retried on a fresh
		// socket if the pooled conn was silently closed by PostgreSQL.
		// Capture format / columnFormats via closure for use after acquisition.
		requiresBegin := protoutil.RequiresBegin(protoutil.GetReasons(reservationOptions))
		beginQuery := "BEGIN"
		if reservationOptions != nil && reservationOptions.BeginQuery != "" {
			beginQuery = reservationOptions.BeginQuery
		}

		validate := func(ctx context.Context, conn *regular.Conn) error {
			// When tracking is enabled, record the vpid mapping before any BEGIN. The
			// *regular.Conn is the same underlying socket that NewReservedConn will
			// promote to a *reserved.Conn, so the row carries through COPY mode.
			e.trackVpidOnRegular(ctx, conn, options)
			if requiresBegin {
				if _, err := conn.Query(ctx, beginQuery); err != nil {
					return fmt.Errorf("failed to begin transaction for COPY: %w", err)
				}
			}
			var initErr error
			format, columnFormats, _, initErr = initiateCopyFromStdin(ctx, conn, copyQuery)
			// Surface PG errors un-wrapped — see comment above.
			return initErr
		}

		clientKey, serverKey := scramKeysFromOptions(options)
		var done func()
		reservedConn, done, err = e.poolManager.NewReservedConn(ctx, settings, user, clientKey, serverKey, e.reservedConnOptions(reserved.WithValidate(validate))...)
		if err != nil {
			return 0, nil, nil, preExecutionUnavailableError(fmt.Errorf("failed to create reserved connection for COPY: %w", err))
		}
		defer done()

		// validate ran BEGIN via the raw *regular.Conn, which bypassed
		// reserved.Conn.BeginWithQuery's bookkeeping. Mark the
		// reservation reason explicitly so the txn shows up in
		// RemainingReasons / RequiresBegin checks.
		if requiresBegin {
			reservedConn.AddReservationReason(protoutil.ReasonTransaction)
			// BeginWithQuery's snapshot was bypassed too; capture it now (before any
			// client statement) so a ROLLBACK can revert the pool's cached connstate.
			reservedConn.SnapshotTxnState()
		}
	}

	connID := reservedConn.ConnID()

	// Mark the connection as reserved for COPY. If the connection is also
	// reserved for a transaction, this adds the COPY reason alongside it.
	reservedConn.AddReservationReason(protoutil.ReasonCopy)

	e.logger.DebugContext(ctx, "COPY INITIATE successful",
		"conn_id", connID,
		"format", format,
		"num_columns", len(columnFormats))

	return format, columnFormats, e.buildReservedState(reservedConn), nil
}

// initiateCopyFromStdin sends a COPY ... FROM STDIN and reads PostgreSQL's
// CopyInResponse, cancelling the statement if ctx is cancelled first.
// PostgreSQL sends the CopyInResponse only once the COPY has its locks and its
// BEFORE STATEMENT triggers have run, so without the watcher a cancelled
// client would leave the backend waiting for them.
func initiateCopyFromStdin(ctx context.Context, conn *regular.Conn, copyQuery string) (int16, []int16, []*mterrors.PgDiagnostic, error) {
	stop := conn.WatchContextCancel(ctx)
	defer stop()
	return conn.InitiateCopyFromStdin(ctx, copyQuery)
}

// CopySendData sends a chunk of data for an active COPY operation.
func (e *Executor) CopySendData(
	ctx context.Context,
	target *query.Target,
	data []byte,
	options *query.ExecuteOptions,
) error {
	if options == nil || options.ReservedConnectionId == 0 {
		return errors.New("options.ReservedConnectionId is required for CopySendData")
	}

	// A request that is already cancelled must not feed its COPY any further:
	// its caller aborts the COPY next. When the caller is in this process
	// (Minigres) and not a pooler RPC that ends with its request, this is
	// where a cancel that arrived between two chunks is first seen.
	if err := context.Cause(ctx); err != nil {
		return err
	}

	user := e.getUserFromOptions(options)

	// Get the reserved connection
	reservedConn, done, err := e.lookupReservedConn(ctx, options, user)
	if err != nil {
		return err
	}
	defer done()

	e.logger.DebugContext(ctx, "sending COPY data",
		"data_size", len(data),
		"conn_id", options.ReservedConnectionId)

	// Get the pooled connection for COPY operations
	conn := reservedConn.Conn()

	// Write CopyData to PostgreSQL. The write blocks for as long as PostgreSQL
	// is not reading (a row trigger waiting on a lock, say), so cancel the
	// statement if ctx is cancelled meanwhile: PostgreSQL then ends the COPY
	// and drops what it is sent, and the write returns.
	stopWatch := conn.WatchContextCancel(ctx)
	err = conn.WriteCopyData(data)
	stopWatch()
	if err != nil {
		e.logger.ErrorContext(ctx, "failed to write COPY data",
			"error", err,
			"data_size", len(data))
		_, rerr := e.reservedConnError(reservedConn, "failed to write COPY data", err)
		return rerr
	}
	// A write that returned because the watcher cancelled the COPY wrote
	// nothing PostgreSQL kept: report the cancellation. The connection is
	// intact, and the caller's abort reads the ErrorResponse that ended the
	// COPY.
	if err := context.Cause(ctx); err != nil {
		return err
	}

	e.logger.DebugContext(ctx, "COPY DATA sent successfully",
		"data_size", len(data))

	return nil
}

// CopyFinalize completes a COPY operation, sending final data and returning the result.
// Returns ReservedState with the authoritative reservation state from the multipooler.
func (e *Executor) CopyFinalize(
	ctx context.Context,
	target *query.Target,
	finalData []byte,
	options *query.ExecuteOptions,
) (*sqltypes.Result, *query.ReservedState, error) {
	if options == nil || options.ReservedConnectionId == 0 {
		return nil, nil, errors.New("options.ReservedConnectionId is required for CopyFinalize")
	}

	user := e.getUserFromOptions(options)

	// Get the reserved connection
	reservedConn, done, err := e.lookupReservedConn(ctx, options, user)
	if err != nil {
		return nil, nil, err
	}
	defer done()

	e.logger.DebugContext(ctx, "finalizing COPY",
		"final_data_size", len(finalData),
		"conn_id", options.ReservedConnectionId)

	// Get the pooled connection for COPY operations
	conn := reservedConn.Conn()

	// Send any remaining data and CopyDone, then read CommandComplete from
	// PostgreSQL. Notices from triggers / progress reporting that fired during
	// the data phase arrive between CopyDone and CommandComplete; capture them
	// so the gateway can forward them to the client as NoticeResponse frames.
	commandTag, rowsAffected, notices, writeErr, err := finishCopyFromStdin(ctx, conn, finalData)
	if writeErr != nil {
		e.logger.ErrorContext(ctx, "failed to finish COPY", "error", writeErr)
		// Connection is in bad state - close it instead of recycling
		reservedConn.Release(reserved.ReleaseError, nil)
		return nil, nil, writeErr
	}
	if err != nil {
		e.logger.ErrorContext(ctx, "COPY operation failed", "error", err)
		// For a PG ErrorResponse (e.g., constraint violation, type mismatch,
		// missing column), ReadCopyDoneResponse drains the trailing
		// ReadyForQuery so the socket is back in a clean state. A COPY that
		// was cancelled because ctx was cancelled ends the same way. The
		// reserved conn may still be holding other reasons (transaction, temp
		// table), so we mirror CopyAbort here: remove the COPY reason and
		// release only if no other reasons remain. A connection-level failure
		// (broken socket) still falls through to Release(ReleaseError).
		//
		// We deliberately do NOT wrap the PG error with "COPY operation
		// failed:". The gateway round-trips a structured PgDiagnostic over the
		// bidi stream's error_diagnostic field and re-emits a verbatim
		// ErrorResponse to the client, preserving SQLSTATE and the COPY CONTEXT
		// (the diagnostic's Where field). Adding a Go-style prefix here would
		// strip that context and break the parity asserted by
		// TestErrorFormat_CopyFromStdinContext in
		// go/test/endtoend/queryserving, which compares ERROR / CONTEXT output
		// against upstream PostgreSQL.
		//
		// Notices that PG delivered before the ErrorResponse ride back on a
		// notices-only Result so the gateway can emit NOTICE before ERROR.
		errResult := &sqltypes.Result{Notices: notices}
		if !mterrors.IsConnectionDead(err) {
			if reservedConn.RemoveReservationReason(protoutil.ReasonCopy) {
				reservedConn.Release(reserved.ReleasePortalComplete, e.sessionSettingsFromOptions(options))
				return errResult, nil, err
			}
			return errResult, e.buildReservedState(reservedConn), err
		}
		reservedConn.Release(reserved.ReleaseError, nil)
		return errResult, nil, err
	}

	e.logger.DebugContext(ctx, "COPY DONE successful",
		"rows_affected", rowsAffected,
		"command_tag", commandTag)

	// Build result. Attach any NoticeResponse diagnostics captured during
	// CopyDone → CommandComplete; the gateway serializes them into the
	// CopyBidiExecuteResponse.notices proto field and re-emits them as
	// NoticeResponse frames to the client before CommandComplete.
	result := &sqltypes.Result{
		CommandTag:   commandTag,
		RowsAffected: rowsAffected,
		Notices:      notices,
	}

	// Remove the COPY reason. If other reasons remain (e.g., transaction),
	// keep the connection reserved. Otherwise, release it back to the pool.
	if reservedConn.RemoveReservationReason(protoutil.ReasonCopy) {
		reservedConn.Release(reserved.ReleasePortalComplete, e.sessionSettingsFromOptions(options))
		return result, nil, nil
	}

	return result, e.buildReservedState(reservedConn), nil
}

// finishCopyFromStdin ends the data of a COPY ... FROM STDIN: it sends
// finalData, if any, and CopyDone, then reads PostgreSQL's answer. The work a
// COPY does once its data is complete (constraint checks, AFTER triggers) can
// run for a long time or wait on a lock, so the statement is cancelled if ctx
// is cancelled before PostgreSQL has answered.
//
// writeErr is set when a write failed: PostgreSQL was not told that the COPY
// is over, and the connection cannot be reused. err is what PostgreSQL
// answered, or a failure to read it.
func finishCopyFromStdin(ctx context.Context, conn *regular.Conn, finalData []byte) (commandTag string, rowsAffected uint64, notices []*mterrors.PgDiagnostic, writeErr, err error) {
	stop := conn.WatchContextCancel(ctx)
	defer stop()

	if len(finalData) > 0 {
		if err := conn.WriteCopyData(finalData); err != nil {
			return "", 0, nil, fmt.Errorf("failed to write final COPY data: %w", err), nil
		}
	}
	if err := conn.WriteCopyDone(); err != nil {
		return "", 0, nil, fmt.Errorf("failed to write CopyDone: %w", err), nil
	}
	commandTag, rowsAffected, notices, err = conn.ReadCopyDoneResponse(ctx)
	return commandTag, rowsAffected, notices, nil, err
}

// CopyAbort aborts a COPY operation.
// Returns ReservedState with the authoritative reservation state from the multipooler.
func (e *Executor) CopyAbort(
	ctx context.Context,
	target *query.Target,
	errorMsg string,
	options *query.ExecuteOptions,
) (*query.ReservedState, error) {
	if options == nil || options.ReservedConnectionId == 0 {
		// Already cleaned up or never initiated
		return nil, nil
	}

	user := e.getUserFromOptions(options)

	// Get the reserved connection
	// The abort must leave the backend out of the COPY or gone: the gateway
	// goes on using the reservation as if the COPY were over. So it waits for
	// an operation still running on the connection, and terminates the backend
	// if that operation outlasts the wait (see lockReservedConnForCleanup).
	reservedConn, done, err := e.lockReservedConnForCleanup(ctx, options, user, "COPY abort")
	if err != nil {
		// Already cleaned up, or terminated just now — return zero state
		e.logger.DebugContext(ctx, "COPY connection already cleaned up",
			"conn_id", options.ReservedConnectionId)
		return nil, nil
	}
	defer done()

	// If the conn is no longer in COPY mode (CopyReady never added the reason,
	// or CopyFinalize already removed it), the backend is back at RFQ and a
	// CopyFail here would be a protocol violation. This happens on the
	// gateway-side deferred abort that fires after CopyFinalize already
	// completed its own cleanup. Just return the current state.
	if !protoutil.HasCopyReason(reservedConn.RemainingReasons()) {
		e.logger.DebugContext(ctx, "CopyAbort: no COPY reason on conn, nothing to abort", //nolint:sloglint // message intentionally starts with an operation name or proper noun
			"conn_id", options.ReservedConnectionId)
		return e.buildReservedState(reservedConn), nil
	}

	e.logger.DebugContext(ctx, "aborting COPY",
		"error", errorMsg,
		"conn_id", options.ReservedConnectionId)

	// Get the pooled connection for COPY operations
	conn := reservedConn.Conn()

	// Cancel the statement if ctx is cancelled before PostgreSQL has answered
	// the CopyFail: a backend that is not reading (in a row trigger, waiting
	// on a lock) does not see the CopyFail until it is done. Many aborts run
	// because ctx was cancelled, and then the cancel goes out at once,
	// alongside the CopyFail. Whichever PostgreSQL acts on first ends the COPY
	// with one ErrorResponse, and it ignores the other. Stopped before the
	// conn is released, so a cancel cannot reach the conn's next statement.
	stopWatch := conn.WatchContextCancel(ctx)

	// Send CopyFail to abort the operation
	writeFailed := false
	if err := conn.WriteCopyFail(errorMsg); err != nil {
		e.logger.ErrorContext(ctx, "failed to write CopyFail", "error", err)
		writeFailed = true
		// Continue to try reading response
	}

	// Read ErrorResponse + ReadyForQuery from PostgreSQL.
	// After CopyFail, PostgreSQL responds with ErrorResponse then ReadyForQuery.
	// ReadCopyFailResponse drains both, leaving the connection in a clean state.
	// Any notices that arrived between CopyFail and ReadyForQuery are
	// discarded here — the client has already initiated an abort, so the
	// abort outcome is what matters, not pre-abort trigger output.
	_, readErr := conn.ReadCopyFailResponse(ctx)
	stopWatch()
	if readErr != nil {
		e.logger.ErrorContext(ctx, "failed to read response after CopyFail", "error", readErr)
	}

	e.logger.DebugContext(ctx, "COPY FAIL completed")

	if writeFailed || readErr != nil {
		// Connection is in a bad protocol state — release it.
		// We intentionally return nil error: abort is best-effort cleanup and
		// the caller needs a zero ReservedState to know the connection is gone.
		reservedConn.Release(reserved.ReleaseError, nil)
		return nil, nil
	}

	// Clean abort — remove the COPY reason. If other reasons remain
	// (e.g., transaction), keep the connection reserved.
	if reservedConn.RemoveReservationReason(protoutil.ReasonCopy) {
		reservedConn.Release(reserved.ReleasePortalComplete, e.sessionSettingsFromOptions(options))
		return nil, nil
	}

	return e.buildReservedState(reservedConn), nil
}

// CopyOutReady initiates a COPY ... TO STDOUT operation and returns format
// information plus any pre-CopyOutResponse notices. The caller (the
// multipooler bidi gRPC handler) then calls CopyOutStream to pump CopyData
// chunks back to the gateway, ending with the trailing CommandComplete +
// ReadyForQuery.
//
// Structure mirrors CopyReady (FROM STDIN) so the reservation lifecycle is
// identical: reuse an existing reserved conn when ReservedConnectionId is
// set, or create a new one (with optional BEGIN-if-needed). The reservation
// reason ReasonCopy is added on success; it must be removed by
// CopyOutStream / CopyAbort.
func (e *Executor) CopyOutReady(
	ctx context.Context,
	target *query.Target,
	copyQuery string,
	options *query.ExecuteOptions,
	reservationOptions *query.ReservationOptions,
) (int16, []int16, []*mterrors.PgDiagnostic, *query.ReservedState, error) {
	user := e.getUserFromOptions(options)
	var settings map[string]string
	if options != nil {
		settings = options.SessionSettings
	}

	e.logger.DebugContext(ctx, "initiating COPY TO STDOUT",
		"query", copyQuery,
		"user", user)

	var (
		reservedConn  *reserved.Conn
		err           error
		format        int16
		columnFormats []int16
		notices       []*mterrors.PgDiagnostic
	)

	if options != nil && options.ReservedConnectionId > 0 {
		var done func()
		reservedConn, done, err = e.lookupReservedConn(ctx, options, user)
		if err != nil {
			return 0, nil, nil, nil, err
		}
		defer done()
		// When tracking is enabled, the vpid mapping row was written at reservation
		// time; no re-tracking needed (and the conn may be mid-transaction).
		format, columnFormats, notices, err = initiateCopyToStdout(ctx, reservedConn.Conn(), copyQuery)
		if err != nil {
			// Same dual failure handling as CopyReady (FROM STDIN): a PG
			// ErrorResponse leaves the conn at RFQ and reusable if other
			// reservation reasons remain; a connection-level error means
			// the socket is dead. Surface the PG error un-wrapped so the
			// gateway can re-emit the verbatim ErrorResponse.
			if mterrors.IsConnectionDead(err) {
				reservedConn.Release(reserved.ReleaseError, nil)
				return 0, nil, notices, nil, err
			}
			return 0, nil, notices, e.buildReservedState(reservedConn), err
		}
	} else {
		requiresBegin := protoutil.RequiresBegin(protoutil.GetReasons(reservationOptions))
		beginQuery := "BEGIN"
		if reservationOptions != nil && reservationOptions.BeginQuery != "" {
			beginQuery = reservationOptions.BeginQuery
		}

		validate := func(ctx context.Context, conn *regular.Conn) error {
			// When tracking is enabled, record the vpid mapping before any BEGIN (see
			// the CopyReady FROM-STDIN counterpart).
			e.trackVpidOnRegular(ctx, conn, options)
			if requiresBegin {
				if _, err := conn.Query(ctx, beginQuery); err != nil {
					return fmt.Errorf("failed to begin transaction for COPY: %w", err)
				}
			}
			var initErr error
			format, columnFormats, notices, initErr = initiateCopyToStdout(ctx, conn, copyQuery)
			// Surface PG errors un-wrapped — see CopyOutReady comment above.
			return initErr
		}

		clientKey, serverKey := scramKeysFromOptions(options)
		var done func()
		reservedConn, done, err = e.poolManager.NewReservedConn(ctx, settings, user, clientKey, serverKey, e.reservedConnOptions(reserved.WithValidate(validate))...)
		if err != nil {
			return 0, nil, notices, nil, preExecutionUnavailableError(fmt.Errorf("failed to create reserved connection for COPY OUT: %w", err))
		}
		defer done()

		if requiresBegin {
			reservedConn.AddReservationReason(protoutil.ReasonTransaction)
			// BeginWithQuery's snapshot was bypassed too; capture it now (before any
			// client statement) so a ROLLBACK can revert the pool's cached connstate.
			reservedConn.SnapshotTxnState()
		}
	}

	reservedConn.AddReservationReason(protoutil.ReasonCopy)

	e.logger.DebugContext(ctx, "COPY OUT INITIATE successful",
		"conn_id", reservedConn.ConnID(),
		"format", format,
		"num_columns", len(columnFormats))

	return format, columnFormats, notices, e.buildReservedState(reservedConn), nil
}

// initiateCopyToStdout sends a COPY ... TO STDOUT and reads PostgreSQL's
// CopyOutResponse, cancelling the statement if ctx is cancelled first.
// PostgreSQL may hold the CopyOutResponse until the first 8 KB of data are
// ready or the query has finished, so without the watcher a cancelled client
// would wait for the whole query.
func initiateCopyToStdout(ctx context.Context, conn *regular.Conn, copyQuery string) (int16, []int16, []*mterrors.PgDiagnostic, error) {
	stop := conn.WatchContextCancel(ctx)
	defer stop()
	return conn.InitiateCopyToStdout(ctx, copyQuery)
}

// CopyOutStream pumps the COPY ... TO STDOUT response stream back to the
// caller via onMessage callbacks. PG drives the stream: a series of
// CopyData chunks interleaved with NoticeResponse diagnostics, terminated
// by CopyDone followed by CommandComplete + ReadyForQuery. The callback
// receives one CopyOutMessage per CopyData / NoticeResponse seen; a
// CopyData chunk has Data set, a notice has Notice set. CopyDone is
// consumed internally and signals end-of-stream.
//
// After the stream ends, the trailing CommandComplete + ReadyForQuery is
// drained via FinishCopyToStdout and the resulting (*sqltypes.Result with
// CommandTag + RowsAffected + post-data Notices) is returned. On a PG
// ErrorResponse anywhere in the stream, the connection is left in a clean
// state by the underlying client helpers and the ReasonCopy reservation
// reason is dropped; the surviving ReservedState (or nil) is returned for
// the gateway to apply.
func (e *Executor) CopyOutStream(
	ctx context.Context,
	target *query.Target,
	options *query.ExecuteOptions,
	onMessage func(client.CopyOutMessage) error,
) (*sqltypes.Result, *query.ReservedState, error) {
	if options == nil || options.ReservedConnectionId == 0 {
		return nil, nil, errors.New("options.ReservedConnectionId is required for CopyOutStream")
	}

	user := e.getUserFromOptions(options)
	reservedConn, done, err := e.lookupReservedConn(ctx, options, user)
	if err != nil {
		return nil, nil, err
	}
	defer done()

	conn := reservedConn.Conn()

	// abortCopyOut releases the reserved conn with ReleaseError, which
	// destroys the backend socket. This is the correct cleanup during a
	// COPY ... TO STDOUT abort because PG is in copy-out mode and is NOT
	// reading from the frontend — writing CopyFail (the FROM STDIN abort
	// message) would only buffer in the kernel and a subsequent
	// ReadCopyFailResponse would receive CopyData where ErrorResponse is
	// expected, fail, and fall through to the same ReleaseError. Skipping
	// the wasted round-trip avoids that I/O. Destroying the socket makes
	// PG see EOF and abort the COPY on its own — the protocol-correct
	// way for a frontend to cancel an in-progress COPY OUT (there is no
	// in-band cancel; pg_cancel_backend on a separate session is the only
	// other PG-blessed option).
	abortCopyOut := func(reason string) {
		e.logger.DebugContext(ctx, "aborting COPY TO STDOUT via socket destroy",
			"conn_id", options.ReservedConnectionId,
			"reason", reason)
		reservedConn.Release(reserved.ReleaseError, nil)
	}

	// Cancel the statement if ctx is cancelled while a read is blocked: PG may
	// go a long time between messages (a slow query behind the COPY), and the
	// reads do not watch ctx themselves. Stopped before the conn is released,
	// so a cancel cannot reach the conn's next statement.
	stopWatch := conn.WatchContextCancel(ctx)
	commandTag, rowsAffected, notices, abortReason, err := pumpCopyOut(ctx, conn, onMessage)
	stopWatch()

	if abortReason != "" {
		abortCopyOut(abortReason)
		return nil, nil, err
	}
	if err != nil {
		// PG ErrorResponse path (including a cancelled statement): the helper
		// already drained RFQ. Mirror CopyFinalize's release semantics.
		if !mterrors.IsConnectionDead(err) {
			if reservedConn.RemoveReservationReason(protoutil.ReasonCopy) {
				reservedConn.Release(reserved.ReleasePortalComplete, e.sessionSettingsFromOptions(options))
				return nil, nil, err
			}
			return nil, e.buildReservedState(reservedConn), err
		}
		reservedConn.Release(reserved.ReleaseError, nil)
		return nil, nil, err
	}

	result := &sqltypes.Result{
		CommandTag:   commandTag,
		RowsAffected: rowsAffected,
		Notices:      notices,
	}

	if reservedConn.RemoveReservationReason(protoutil.ReasonCopy) {
		reservedConn.Release(reserved.ReleasePortalComplete, e.sessionSettingsFromOptions(options))
		return result, nil, nil
	}
	return result, e.buildReservedState(reservedConn), nil
}

// pumpCopyOut reads a COPY ... TO STDOUT stream, passing each CopyData and
// NoticeResponse to onMessage, until CopyDone, then reads the trailing
// CommandComplete + ReadyForQuery. A non-empty abortReason means the stream
// was abandoned mid-copy (ctx cancelled or onMessage failed) with PG still in
// copy-out mode, so the conn must be destroyed; otherwise err, if set, came
// from reading the backend.
func pumpCopyOut(ctx context.Context, conn *regular.Conn, onMessage func(client.CopyOutMessage) error) (commandTag string, rowsAffected uint64, notices []*mterrors.PgDiagnostic, abortReason string, err error) {
	for {
		if err := ctx.Err(); err != nil {
			return "", 0, nil, "stream canceled: " + err.Error(), err
		}
		msg, err := conn.ReadCopyOutMessage(ctx)
		if err != nil {
			return "", 0, nil, "", err
		}
		if msg.Done {
			break
		}
		if cbErr := onMessage(msg); cbErr != nil {
			return "", 0, nil, "callback failed: " + cbErr.Error(), cbErr
		}
	}
	commandTag, rowsAffected, notices, err = conn.FinishCopyToStdout(ctx)
	return commandTag, rowsAffected, notices, "", err
}

// getUserFromOptions extracts the user from ExecuteOptions.
// Returns "postgres" as default if no user is specified.
func (e *Executor) getUserFromOptions(options *query.ExecuteOptions) string {
	if options != nil && options.User != "" {
		return options.User
	}
	// Default to postgres superuser if no user specified
	return "postgres"
}

// scramKeysFromOptions returns the SCRAM passthrough keys carried on the
// request, or (nil, nil) if no keys were forwarded. The connpoolmanager
// consults the passthrough flag before consuming them, so it is always safe
// to pass these through.
func scramKeysFromOptions(options *query.ExecuteOptions) (clientKey, serverKey []byte) {
	if options == nil {
		return nil, nil
	}
	auth := options.GetUserAuth()
	if auth == nil {
		return nil, nil
	}
	return auth.GetClientKey(), auth.GetServerKey()
}

// int32ToInt16Slice converts a slice of int32 to int16.
func int32ToInt16Slice(in []int32) []int16 {
	if in == nil {
		return nil
	}
	out := make([]int16, len(in))
	for i, v := range in {
		out[i] = int16(v)
	}
	return out
}

// wrapQueryError wraps query execution errors with context.
// PostgreSQL errors (*mterrors.PgDiagnostic) are wrapped like any other error;
// the display boundary (writeError) extracts the underlying diagnostic via errors.As.
//
// A lost backend socket (EOF, ECONNRESET, ...) carries no diagnostic, so the
// gateway would report it as XX000 internal_error, which clients treat as not
// retryable. Such errors get a 08006 connection_failure diagnostic instead.
// The statement may have run before the socket broke, so the client must not
// assume it did not. Severity stays ERROR: the gateway session survives and
// the next statement gets a fresh backend.
func wrapQueryError(err error) error {
	if err == nil {
		return nil
	}
	var diag *mterrors.PgDiagnostic
	if !errors.As(err, &diag) && mterrors.IsConnectionError(err) {
		err = mterrors.NewPgError("ERROR", mterrors.PgSSConnectionFailure,
			"connection to server lost", err.Error())
	}
	return mterrors.Wrapf(err, "query execution failed")
}

// ConcludeTransaction concludes a transaction on a reserved connection.
// The connection may remain reserved if there are other reasons to keep it (e.g., temp tables).
//
// On ROLLBACK, the caller controls which portal pins are dropped via
// releasePortalNames + releaseAllPortals. PostgreSQL closes only the
// cursors created inside the rolled-back transaction block; cursors
// declared outside the explicit block (under autocommit, before BEGIN)
// survive the ROLLBACK. The gateway computes the per-txn diff and
// passes the inside-txn cursor names so the multipooler unpins exactly
// those, matching PG. When releaseAllPortals is true (or no diff is
// supplied — e.g. by an older gateway that doesn't yet compute it), the
// historical "drop every pin" semantics are used.
//
// Returns ReservedState with the authoritative reservation state.
func (e *Executor) ConcludeTransaction(
	ctx context.Context,
	target *query.Target,
	options *query.ExecuteOptions,
	conclusion multipoolerpb.TransactionConclusion,
	releasePortalNames []string,
	releaseAllPortals bool,
	chain bool,
	rollbackSessionSettings map[string]string,
) (*sqltypes.Result, *query.ReservedState, error) {
	if options == nil || options.ReservedConnectionId == 0 {
		return nil, nil, errors.New("reserved_connection_id is required")
	}

	user := e.getUserFromOptions(options)

	e.logger.DebugContext(ctx, "conclude transaction",
		"user", user,
		"reserved_conn_id", options.ReservedConnectionId,
		"conclusion", conclusion.String(),
		"chain", chain)

	// Get the reserved connection
	// A conclusion that cannot have the connection concludes nothing, and the
	// gateway reports any failed conclusion to the client as a transaction that
	// is over. So if the operation running on the connection outlasts the wait,
	// the backend is terminated, which ends the transaction for certain and
	// frees its locks, and the reservation is reported gone (see
	// lockReservedConnForCleanup).
	reservedConn, done, err := e.lockReservedConnForCleanup(ctx, options, user, "transaction conclusion")
	if err != nil {
		// Connection destroyed — return zero state so gateway clears its tracking
		return nil, nil, err
	}
	defer done()

	// The wait for the connection does not end with ctx. A conclusion whose
	// caller has gone is not sent. The request returns an error and no state,
	// on which the gateway clears its reservation (over gRPC it has usually
	// stopped listening already), so nobody would track what survived. The
	// backend is closed, which rolls the transaction back: what a conclusion
	// that fails on an ended context already leads to
	// (concludeTransactionError), without sending a COMMIT that could still
	// take effect.
	if ctx.Err() != nil {
		reservedConn.Release(reserved.ReleaseError, nil)
		return nil, nil, context.Cause(ctx)
	}

	// Execute COMMIT or ROLLBACK using the reserved connection's methods,
	// which handle both the SQL execution and reason removal. Keep PostgreSQL's
	// returned Result so deferred trigger notices emitted at COMMIT/ROLLBACK are
	// forwarded before the CommandComplete instead of being dropped.
	var result *sqltypes.Result
	var commandTag string
	var releaseReason reserved.ReleaseReason
	switch conclusion {
	case multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT:
		commandTag = "COMMIT"
		releaseReason = reserved.ReleaseCommit
		var err error
		if chain {
			result, err = reservedConn.CommitAndChainResult(ctx)
		} else {
			result, err = reservedConn.CommitResult(ctx)
		}
		if err != nil {
			state, rerr := e.concludeTransactionError(reservedConn, releaseReason, options, rollbackSessionSettings, err)
			return nil, state, rerr
		}
	case multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK:
		commandTag = "ROLLBACK"
		releaseReason = reserved.ReleaseRollback
		var err error
		if chain {
			result, err = reservedConn.RollbackAndChainResult(ctx)
		} else {
			result, err = reservedConn.RollbackResult(ctx)
		}
		if err != nil {
			state, rerr := e.concludeTransactionError(reservedConn, releaseReason, options, rollbackSessionSettings, err)
			return nil, state, rerr
		}
		// PostgreSQL closes the cursors created inside this transaction
		// block at ROLLBACK; cursors declared outside the block (under
		// autocommit, before BEGIN) survive. Honor the caller's diff so
		// the multipooler pin set tracks PG exactly. When the diff isn't
		// supplied (releaseAllPortals==true), fall back to the historical
		// "drop every pin" behavior — back-compat for callers that
		// haven't been updated yet.
		if releaseAllPortals {
			reservedConn.ReleaseAllPortals()
		} else {
			for _, name := range releasePortalNames {
				reservedConn.ReleasePortal(name)
			}
		}
	default:
		return nil, nil, fmt.Errorf("invalid transaction conclusion: %v", conclusion)
	}

	if result == nil {
		result = &sqltypes.Result{CommandTag: commandTag}
	} else if result.CommandTag == "" {
		result.CommandTag = commandTag
	}

	// A DISCARD TEMP in this transaction kept the temp table reason, because a
	// rollback would have brought the tables back. Now the outcome is known.
	if reservedConn.TakeTempDiscardedInTransaction() {
		e.settleTempTableReason(ctx, reservedConn)
	}

	// Commit/Rollback already removed the transaction reason.
	// If other reasons remain (e.g., temp tables, portals), the connection stays reserved.
	remainingReasons := reservedConn.RemainingReasons()
	shouldRelease := remainingReasons == 0

	if shouldRelease {
		// Label the released backend by the OUTCOME: PostgreSQL reverted its
		// session state on ROLLBACK, so the pre-BEGIN map — which the gateway
		// always sends — is the truth there; the in-transaction map is the
		// truth only on COMMIT success. A missing rollback map on a rollback
		// outcome is an invariant violation: stamping the in-transaction map
		// would label the backend with settings PostgreSQL just reverted, so
		// fail closed and replace the connection instead.
		releaseSettings := e.sessionSettingsFromOptions(options)
		if releaseReason == reserved.ReleaseRollback {
			if rollbackSessionSettings == nil {
				e.logger.ErrorContext(ctx, "conclude missing rollback_session_settings on a rollback outcome; tainting the backend",
					"reserved_conn_id", options.ReservedConnectionId)
				reservedConn.Release(reserved.ReleaseError, nil)
				return result, nil, nil
			}
			releaseSettings = rollbackSessionSettings
		}
		reservedConn.Release(releaseReason, releaseSettings)
		e.logger.DebugContext(ctx, "transaction concluded",
			"reserved_conn_id", options.ReservedConnectionId,
			"command_tag", commandTag,
			"released", true)
		return result, nil, nil
	}

	e.logger.DebugContext(ctx, "transaction concluded",
		"reserved_conn_id", options.ReservedConnectionId,
		"command_tag", commandTag,
		"released", false,
		"remaining_reasons", protoutil.ReasonsString(remainingReasons))

	return result, e.buildReservedState(reservedConn), nil
}

// settleTempTableReason checks, after a transaction in which DISCARD TEMP ran
// concluded, whether the backend still has temp objects, and drops the temp
// table reason if it has none. After COMMIT the objects are gone; after a
// ROLLBACK they are back, and so is the reason's job. PostgreSQL is the source of
// truth, so objects the gateway never saw (created in a function body, say) are
// counted too.
//
// Like the advisory-lock probe, it errs on the side of staying reserved: if the
// probe fails or returns something unexpected the reason is kept, because
// releasing a backend that still has the session's temp tables would lose them.
// The connection is reclaimed when the session ends regardless.
func (e *Executor) settleTempTableReason(ctx context.Context, rc reservedConnAPI) {
	if !protoutil.HasTempTableReason(rc.RemainingReasons()) {
		return
	}

	results, err := rc.Query(ctx, constants.TempObjectsProbeSQL)
	if err != nil {
		e.logger.WarnContext(ctx, "temp object probe failed; keeping the temp table reservation",
			"reserved_conn_id", rc.ConnID(), "error", err)
		return
	}
	if len(results) != 1 {
		e.logger.WarnContext(ctx, "temp object probe returned an unexpected result count; keeping the temp table reservation",
			"reserved_conn_id", rc.ConnID(), "results", len(results))
		return
	}
	if results[0].RowCount() > 0 {
		return
	}

	rc.RemoveReservationReason(protoutil.ReasonTempTable)
	e.logger.DebugContext(ctx, "dropped temp table reservation reason; no temp objects remain",
		"reserved_conn_id", rc.ConnID())
}

// DiscardTempTables sends DISCARD TEMP on a reserved connection and, outside a transaction,
// removes the temp table reason. The connection may remain reserved if there are other reasons
// to keep it (e.g., transaction).
// Returns ReservedState with the authoritative reservation state.
func (e *Executor) DiscardTempTables(
	ctx context.Context,
	target *query.Target,
	options *query.ExecuteOptions,
) (*sqltypes.Result, *query.ReservedState, error) {
	if options == nil || options.ReservedConnectionId == 0 {
		return nil, nil, errors.New("reserved_connection_id is required")
	}

	user := e.getUserFromOptions(options)

	e.logger.DebugContext(ctx, "discard temp tables",
		"user", user,
		"reserved_conn_id", options.ReservedConnectionId)

	// Get the reserved connection.
	//
	// The gateway forgets the reservation after any error from this request,
	// and any error below closes the backend. So a DISCARD TEMP that cannot
	// have the connection must not leave it behind with its locks and nobody
	// tracking it: if the operation running on it outlasts the wait, the
	// backend is terminated and the reservation reported gone (see
	// lockReservedConnForCleanup).
	reservedConn, done, err := e.lockReservedConnForCleanup(ctx, options, user, "DISCARD TEMP")
	if err != nil {
		return nil, nil, err
	}
	defer done()

	// The wait does not end with ctx. A DISCARD TEMP whose caller has gone is
	// not sent, and the backend is closed, as after any other failure here
	// (see ConcludeTransaction).
	if ctx.Err() != nil {
		reservedConn.Release(reserved.ReleaseError, nil)
		return nil, nil, fmt.Errorf("DISCARD TEMP failed: %w", context.Cause(ctx))
	}

	// Send DISCARD TEMP to PostgreSQL to drop all temp tables on this backend.
	if _, err := reservedConn.Query(ctx, "DISCARD TEMP"); err != nil {
		reservedConn.Release(reserved.ReleaseError, nil)
		return nil, nil, fmt.Errorf("DISCARD TEMP failed: %w", err)
	}

	// DISCARD TEMP is transactional: inside a transaction, a ROLLBACK (or a ROLLBACK
	// TO SAVEPOINT) brings the temp tables back. The temp table reason therefore
	// stays while a transaction is open, so the connection is not handed to another
	// session with the restored tables on it, and its own session keeps them. When
	// the transaction concludes, ConcludeTransaction asks the backend which temp
	// objects are left and drops the reason if there are none. A DISCARD TEMP
	// outside a transaction is final.
	if reservedConn.IsInTransaction() {
		reservedConn.MarkTempDiscardedInTransaction()
	} else {
		reservedConn.RemoveReservationReason(protoutil.ReasonTempTable)
	}

	result := &sqltypes.Result{CommandTag: "DISCARD"}

	// If no other reasons remain, release the connection
	remainingReasons := reservedConn.RemainingReasons()
	if remainingReasons == 0 {
		reservedConn.Release(reserved.ReleaseCommit, e.sessionSettingsFromOptions(options))
		e.logger.DebugContext(ctx, "discard temp tables completed, connection released",
			"reserved_conn_id", options.ReservedConnectionId)
		return result, nil, nil
	}

	e.logger.DebugContext(ctx, "discard temp tables completed, connection still reserved",
		"reserved_conn_id", options.ReservedConnectionId,
		"remaining_reasons", protoutil.ReasonsString(remainingReasons))

	return result, e.buildReservedState(reservedConn), nil
}

// ReleaseReservedConnection releases a reserved connection. Handles
// transaction rollback, COPY abort, temp table discard, and advisory unlock
// internally. If any cleanup step fails, the connection is tainted and closed
// so the pool creates a fresh one.
//
// keepStickyReservations, when true, leaves the connection reserved instead
// of returning it to the pool if a sticky reason (ReasonSetSeed or
// ReasonUnsafeConnection) remains after the above cleanup — a sticky reason has
// no PostgreSQL command that undoes it, so it must survive until the
// connection's real teardown. Real client-disconnect cleanup always passes
// false, so a sticky reason never blocks the connection's actual teardown.
// Returns the still-reserved state in that case, nil otherwise.
func (e *Executor) ReleaseReservedConnection(
	ctx context.Context,
	target *query.Target,
	options *query.ExecuteOptions,
	keepStickyReservations bool,
) (*query.ReservedState, error) {
	if options == nil || options.ReservedConnectionId == 0 {
		return nil, nil // Nothing to release
	}

	user := e.getUserFromOptions(options)

	// The lookup waits for an operation still running on the connection, such
	// as a cancelled statement that is unwinding: the cleanup below must have
	// the backend to itself, or its ROLLBACK and CopyFail would interleave with
	// that operation's protocol exchange and the backend could go back to the
	// pool while the operation still used it. If the operation outlasts the
	// wait, the backend is terminated: nobody is coming back for this
	// reservation (see lockReservedConnForCleanup).
	reservedConn, done, err := e.lockReservedConnForCleanup(ctx, options, user, "release")
	if err != nil {
		// Already cleaned up, timed out, or terminated just now
		return nil, nil
	}
	defer done()

	e.logger.DebugContext(ctx, "releasing reserved connection",
		"user", user,
		"reserved_conn_id", options.ReservedConnectionId,
		"reasons", protoutil.ReasonsString(reservedConn.RemainingReasons()))

	cleanupFailed := false

	// Step 1: If there's a transaction, rollback.
	if reservedConn.IsInTransaction() {
		if err := reservedConn.Rollback(ctx); err != nil {
			e.logger.ErrorContext(ctx, "rollback failed during release",
				"reserved_conn_id", options.ReservedConnectionId, "error", err)
			cleanupFailed = true
		}
	}

	// Step 2: If there's a COPY reason, send CopyFail and read the response.
	// After CopyFail PG sends ErrorResponse + ReadyForQuery (not
	// CommandComplete), so use ReadCopyFailResponse — it expects that
	// shape, leaves the conn in a clean RFQ state, and reports cleanup
	// success without flipping cleanupFailed. ReadCopyDoneResponse would
	// happen to drain the same bytes but treat the ErrorResponse as a
	// failure, falsely marking the conn unrecyclable.
	//
	// The exchange runs under the cancel watcher, like every other COPY step:
	// a backend that is not reading (in a row trigger, waiting on a lock) does
	// not answer the CopyFail until it is done, and a release must not wait
	// past its deadline for that. The other steps here go through Query, which
	// watches ctx itself. The watcher is stopped before the conn is released,
	// so a cancel cannot reach the conn's next statement.
	if !cleanupFailed && protoutil.HasCopyReason(reservedConn.RemainingReasons()) {
		conn := reservedConn.Conn()
		stopWatch := conn.WatchContextCancel(ctx)
		if err := conn.WriteCopyFail("connection closing"); err != nil {
			e.logger.ErrorContext(ctx, "CopyFail write failed during release", //nolint:sloglint // message intentionally starts with an operation name or proper noun
				"reserved_conn_id", options.ReservedConnectionId, "error", err)
			cleanupFailed = true
		} else if _, err := conn.ReadCopyFailResponse(ctx); err != nil {
			e.logger.DebugContext(ctx, "error reading response after CopyFail",
				"reserved_conn_id", options.ReservedConnectionId, "error", err)
			cleanupFailed = true
		}
		stopWatch()
	}

	// Step 3: If there are temp tables, discard them so the backend is clean
	// when returned to the pool.
	if !cleanupFailed && protoutil.HasTempTableReason(reservedConn.RemainingReasons()) {
		if _, err := reservedConn.Conn().Query(ctx, "DISCARD TEMP"); err != nil {
			e.logger.ErrorContext(ctx, "DISCARD TEMP failed during release",
				"reserved_conn_id", options.ReservedConnectionId, "error", err)
			cleanupFailed = true
		} else {
			reservedConn.RemoveReservationReason(protoutil.ReasonTempTable)
		}
	}

	// Step 3b: If the session holds session-level advisory locks, release them
	// before the backend returns to the pool. Rolling back (Step 1) only drops
	// transaction-level locks; session-level advisory locks would otherwise leak
	// to whichever client next reuses this pooled backend. pg_advisory_unlock_all
	// is the narrow, targeted fix — unlike DISCARD ALL it leaves prepared
	// statements and other backend state intact, so the multipooler's
	// per-connection prepared-statement tracking stays in sync.
	if !cleanupFailed && protoutil.HasSessionAdvisoryLockReason(reservedConn.RemainingReasons()) {
		if _, err := reservedConn.Conn().Query(ctx, "SELECT pg_advisory_unlock_all()"); err != nil {
			e.logger.ErrorContext(ctx, "pg_advisory_unlock_all failed during release",
				"reserved_conn_id", options.ReservedConnectionId, "error", err)
			cleanupFailed = true
		} else {
			reservedConn.RemoveReservationReason(protoutil.ReasonSessionAdvisoryLock)
		}
	}

	// Step 4: Release all portals (in-memory only, always succeeds). Done
	// regardless of the sticky check below: a portal pin has a PG-visible
	// unpin event (CLOSE ALL, which DISCARD ALL implies), unlike a sticky
	// reason.
	reservedConn.ReleaseAllPortals()

	// Step 3c: if only a sticky reason remains, leave the connection reserved
	// instead of returning it to the pool. Only DISCARD ALL passes
	// keepStickyReservations; real disconnect cleanup always releases fully,
	// so a sticky reason never blocks a connection's actual teardown.
	if !cleanupFailed && keepStickyReservations && protoutil.HasStickyReason(reservedConn.RemainingReasons()) {
		e.logger.DebugContext(ctx, "release skipped, sticky reservation remains",
			"reserved_conn_id", options.ReservedConnectionId,
			"remaining_reasons", protoutil.ReasonsString(reservedConn.RemainingReasons()))
		return e.buildReservedState(reservedConn), nil
	}

	// Step 5: Release or close the connection. The clean path forwards the
	// gateway's authoritative session settings so release can relabel the
	// backend into its correct settings bucket — passing nil here would relabel
	// it clean and leak the backend's real session GUCs to the next client that
	// reuses this pooled backend.
	if cleanupFailed {
		reservedConn.Release(reserved.ReleaseError, nil)
	} else {
		reservedConn.Release(reserved.ReleaseRollback, e.sessionSettingsFromOptions(options))
	}

	e.logger.DebugContext(ctx, "reserved connection released",
		"reserved_conn_id", options.ReservedConnectionId,
		"cleanup_failed", cleanupFailed)

	return nil, nil
}

// StreamReplication implements queryservice.QueryService.
//
// Replication is served as a dedicated bidi RPC by the pooler's gRPC service,
// not through the executor's query path. The executor satisfies the interface
// only so callers can treat it uniformly; this method is never invoked here.
func (e *Executor) StreamReplication(
	_ context.Context,
	_ *multipoolerpb.StreamReplicationInit,
) (queryservice.ReplicationStream, error) {
	return nil, mterrors.New(mtrpcpb.Code_UNIMPLEMENTED, "StreamReplication is not served via the executor")
}

// Ensure Executor implements queryservice.QueryService
var _ queryservice.QueryService = (*Executor)(nil)
