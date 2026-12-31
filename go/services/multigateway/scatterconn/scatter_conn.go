// Copyright 2025 Supabase, Inc.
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

// Package scatterconn handles coordinated query execution across multiple
// multipooler instances. It implements the IExecute interface from the engine
// package and is responsible for:
// - Selecting appropriate poolers for a given tablegroup
// - Executing queries via gRPC
// - Streaming results back
// - Handling failures and retries
package scatterconn

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/multigres/multigres/go/common/mterrors"
	pgClient "github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/queryservice"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	querypb "github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
	"github.com/multigres/multigres/go/services/multigateway/poolergateway"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// ScatterConn coordinates query execution across multiple multipooler instances.
// It implements the engine.IExecute interface.
type ScatterConn struct {
	logger *slog.Logger

	// gateway is used for executing queries (typically a PoolerGateway)
	gateway poolergateway.Gateway

	metrics *ScatterMetrics
}

// NewScatterConn creates a new ScatterConn instance.
func NewScatterConn(gateway poolergateway.Gateway, logger *slog.Logger) *ScatterConn {
	metrics, err := NewScatterMetrics()
	if err != nil {
		logger.Warn("failed to initialise some scatter metrics", "error", err)
	}
	return &ScatterConn{
		logger:  logger,
		gateway: gateway,
		metrics: metrics,
	}
}

// userAuthFrom builds the outbound UserAuth payload from the session's captured
// SCRAM passthrough keys. Returns nil for sessions that did not authenticate via
// SCRAM (e.g. trust in tests), so this field stays absent on the wire instead of
// carrying empty slices.
//
// Keys are copied rather than referenced: Conn.Close zeroizes the accessor's
// backing slice in place, and gRPC may marshal lazily (stream init) or re-
// marshal on transient retry. A detached copy guarantees the proto carries
// live bytes for the full lifetime of the RPC.
func userAuthFrom(conn *server.Conn) *querypb.UserAuth {
	clientKey := conn.ScramClientKey()
	serverKey := conn.ScramServerKey()
	if clientKey == nil && serverKey == nil {
		return nil
	}
	return &querypb.UserAuth{
		ClientKey: append([]byte(nil), clientKey...),
		ServerKey: append([]byte(nil), serverKey...),
	}
}

// cancelForwardTimeout bounds the request that takes a client's cancel to the
// pooler holding the statement's reserved connection. When it runs out, the
// cancel falls back to cancelling the statement's context.
const cancelForwardTimeout = 5 * time.Second

// routeCancel sets how a client's cancel request reaches the statement being
// executed, for the request about to be made on the session's connection for
// ss. Every request that reaches a pooler calls it once its target is known,
// and calls the function it returns when the request is over, so the route
// follows the statement from request to request and never outlives one: a
// statement that goes on to wait in the gateway (for a fence to lift, for a
// tablegroup's schema to arrive) is cancelled through its context, as is one
// that has not reached a pooler yet.
//
// With a reserved connection, the cancel is forwarded to the pooler holding
// it, which has PostgreSQL cancel whatever that backend is running. The
// statement's context is left alone, so the statement ends with PostgreSQL's
// own error (SQLSTATE 57014) and the reservation state the pooler returns
// with it: the transaction, or the temporary tables, survive the cancel as
// they do in PostgreSQL. Cancelling the context instead abandons the request,
// and with it the reserved connection.
//
// Without one (ss is nil or holds no reservation), or when the cancel cannot
// be forwarded (an older pooler without the RPC, a pooler that does not
// answer in time, a reservation the pooler no longer holds), the context is
// cancelled, which is all a cancel request did before.
//
// The request names the reserved connection, which belongs to this session
// for as long as it is reserved. A cancel that arrives late therefore finds
// either this session's backend, running a later statement or nothing, or no
// reservation at all; it cannot reach another session. One that arrives early,
// before the backend has read the statement, finds the backend idle and is
// dropped by PostgreSQL, as a cancel sent to PostgreSQL just before a
// statement is.
//
// A COPY is the one statement made of several requests with the backend busy
// in between (COPY FROM STDIN waits for the client's data): the request that
// starts it does not end its route when it succeeds, and the one that ends
// the COPY does.
func (sc *ScatterConn) routeCancel(ctx context.Context, conn *server.Conn, ss *handler.ShardState) (end func()) {
	if conn == nil {
		return func() {}
	}
	end = func() { conn.ForwardQueryCancel(nil) }
	var connID uint64
	if ss != nil {
		connID = ss.ReservedState.GetReservedConnectionId()
	}
	if connID == 0 {
		conn.ForwardQueryCancel(nil)
		return end
	}
	poolerID := ss.ReservedState.GetPoolerId()
	target := ss.Target

	conn.ForwardQueryCancel(func() bool {
		// The cancel can arrive after the request that set this route has
		// returned and ended ctx (COPY FROM STDIN waits for the client's data
		// between requests), so it keeps ctx's values, for tracing and the
		// caller's identity, and takes its own deadline.
		ctx, done := context.WithTimeout(context.WithoutCancel(ctx), cancelForwardTimeout)
		defer done()

		signaled, err := sc.cancelReservedConnection(ctx, poolerID, target, &querypb.ExecuteOptions{
			User:                 conn.User(),
			ReservedConnectionId: connID,
		})
		if err != nil {
			sc.logger.WarnContext(ctx, "cancel request not forwarded to the reserved connection, cancelling the statement's context",
				"reserved_conn_id", connID, "error", err)
			return false
		}
		sc.logger.DebugContext(ctx, "cancel request forwarded to the reserved connection",
			"reserved_conn_id", connID, "signaled", signaled)
		return signaled
	})
	return end
}

// canceledBeforeSending returns the reason ctx has ended when the request
// about to be made on the session's reserved connection for ss has not been
// sent yet, and nil otherwise. A cancel request that arrives while no request
// is on its way to a pooler cancels the statement's context (see routeCancel).
// Sending the request with that context would fail it before the pooler
// answers, and a request on a reserved connection that fails without an
// answer costs the session the reservation. Nothing has run, so the caller
// returns the error and leaves the reservation as it is. Call it after
// routeCancel: a cancel request that arrives later is forwarded.
func canceledBeforeSending(ctx context.Context, ss *handler.ShardState) error {
	if ss == nil || ss.ReservedState.GetReservedConnectionId() == 0 || ctx.Err() == nil {
		return nil
	}
	return context.Cause(ctx)
}

// cancelReservedConnection asks the pooler poolerID, which holds the reserved
// connection options names, to cancel whatever that connection is running.
func (sc *ScatterConn) cancelReservedConnection(ctx context.Context, poolerID *clustermetadatapb.ID, target *querypb.Target, options *querypb.ExecuteOptions) (bool, error) {
	qs, err := sc.gateway.QueryServiceByID(ctx, poolerID, target)
	if err != nil {
		return false, err
	}
	return qs.CancelReservedConnection(ctx, target, options)
}

// buildTarget constructs a routing target for the given (database,
// tableGroup, shard). The database comes from the connection's bound
// database (conn.Database()) so the gateway routes within the database
// the client authenticated to.
//
// When the connection arrived on the replica-reads port (state.TargetReplica()),
// the mode is INCONSISTENT (any replica within lag tolerance); otherwise
// WRITABLE (must hit the leader). Callers that want CONSISTENT must
// surface that explicitly — today the SQL layer doesn't distinguish
// read-your-writes from stale.
func (sc *ScatterConn) buildTarget(database, tableGroup, shard string, state *handler.MultigatewayConnectionState) *querypb.Target {
	mode := querypb.Mode_MODE_WRITABLE
	if state.TargetReplica() {
		mode = querypb.Mode_MODE_INCONSISTENT
	}
	return &querypb.Target{
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   database,
			TableGroup: tableGroup,
			Shard:      shard,
		},
		Mode: mode,
	}
}

// isCancellationError reports whether err is a query cancellation: an explicit
// cancel or statement_timeout (PostgreSQL SQLSTATE 57014, query_canceled) or a
// context cancellation/deadline. After such a cancellation the backend has
// rolled back the cancelled statement and returned to an idle, reusable state,
// so a reserved connection that hit it is still valid and must not be dropped.
func isCancellationError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var pgDiag *mterrors.PgDiagnostic
	if errors.As(err, &pgDiag) {
		return pgDiag.Code == mterrors.PgSSQueryCanceled
	}
	return false
}

// applyReservedState replaces independent bookkeeping with the authoritative reservation
// state from the multipooler. If the reserved connection ID is zero, the connection was
// destroyed or released — clear the shard state. Otherwise, update the reservation reasons.
//
// When a reserved connection is destroyed while in a transaction, the transaction is marked
// as failed (TxnStatusFailed) so subsequent queries are rejected until ROLLBACK. This is
// defense-in-depth — handler.go also sets TxnStatusFailed on query errors, but setting it
// here ensures coverage for all code paths (COPY, portal, etc.).
//
// Callers applying the state returned with an error use applyReservedStateOnError.
func (sc *ScatterConn) applyReservedState(
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	target *querypb.Target,
	rs *querypb.ReservedState,
) {
	if rs.GetReservedConnectionId() == 0 {
		state.ClearReservedConnection(target)
		if conn.TxnStatus() == protocol.TxnStatusInBlock {
			conn.SetTxnStatus(protocol.TxnStatusFailed)
		}
	} else {
		state.SetReservedConnection(target, rs)
	}
}

// applyReservedStateOnError is applyReservedState for the state an RPC returned
// together with err (nil if it succeeded). If the RPC failed and left no
// reservation where the gateway tracked one holding session state, that state is
// lost, and the FATAL that ends the session is returned instead of err (see
// lostSessionState). A reservation released without an error was released on
// purpose (COMMIT, an advisory unlock, a closed cursor) and loses nothing.
//
// A request the pooler refused at admission (refusedAtAdmission) ran nothing
// on any backend, so the session's state is left as it was: in particular an
// open transaction whose first request it was is not marked failed, and the
// request's retry, or the client's next statement, continues it.
func (sc *ScatterConn) applyReservedStateOnError(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	target *querypb.Target,
	rs *querypb.ReservedState,
	err error,
) error {
	if refusedAtAdmission(err) {
		return err
	}
	var lost uint32
	if err != nil {
		lost = droppedSessionState(state, target, rs)
	}
	sc.applyReservedState(conn, state, target, rs)
	if lost != 0 {
		return sc.sessionStateLostError(ctx, conn, lost, err)
	}
	return err
}

// takeDeferredBegin moves the session's deferred BEGIN (PendingBeginQuery), if
// any, into opts, for a request that creates the reservation the session's
// transaction starts on. It returns the BEGIN, for giveBackDeferredBegin.
func takeDeferredBegin(state *handler.MultigatewayConnectionState, opts *querypb.ReservationOptions) string {
	begin := state.PendingBeginQuery
	if begin != "" {
		opts.BeginQuery = begin
		state.PendingBeginQuery = ""
	}
	return begin
}

// giveBackDeferredBegin returns begin, which takeDeferredBegin took for a
// request that failed, to the session when the request left no reservation:
// no backend holds the transaction, so the session's next request must start
// it with the same BEGIN, and not a plain one. A request the pooler refused
// before running any of it (MTF02, MTF03) is retried this way with its
// isolation level and access mode.
func giveBackDeferredBegin(state *handler.MultigatewayConnectionState, begin string, rs *querypb.ReservedState) {
	if begin != "" && rs.GetReservedConnectionId() == 0 {
		state.PendingBeginQuery = begin
	}
}

// refusedAtAdmission reports whether err is a pooler's refusal of a request at
// admission, before it ran any of it: MTF01 (the pooler is not serving), MTF02
// (the target is fenced) or MTF03 (the request was planned under an older
// plan_epoch). Only a request that opens a reservation can be refused: one on
// an existing reservation is always admitted.
func refusedAtAdmission(err error) bool {
	return mterrors.IsErrorCode(err, mterrors.MTF01.ID, mterrors.MTF02.ID, mterrors.MTF03.ID)
}

// droppedSessionState returns the session state the gateway tracks on target's
// reservation (see lostSessionState) when rs no longer holds that reservation,
// 0 otherwise. Call it before applying rs, which clears the tracked reasons.
func droppedSessionState(state *handler.MultigatewayConnectionState, target *querypb.Target, rs *querypb.ReservedState) uint32 {
	ss := state.GetMatchingShardState(target)
	if ss == nil || rs.GetReservedConnectionId() != 0 {
		return 0
	}
	return lostSessionState(ss.ReservedState.GetReservationReasons(), state)
}

// reservationReasonsForExecInfo ORs together the reservation reason bits
// requested by info's boolean flags. PinPortals/ReleasePortals and the
// transaction/BEGIN handling carry auxiliary data (names, query text) and are
// composed separately by each call site.
func reservationReasonsForExecInfo(info engine.PlanExecInfo) uint32 {
	var reasons uint32
	if info.TempTable {
		reasons |= protoutil.ReasonTempTable
	}
	if info.AdvisoryLock {
		reasons |= protoutil.ReasonSessionAdvisoryLock
	}
	if info.LogicalReplicationSlot {
		reasons |= protoutil.ReasonLogicalReplication
	}
	if info.SetSeed {
		reasons |= protoutil.ReasonSetSeed
	}
	return reasons
}

// StreamExecute executes a query on the specified tablegroup and streams results.
// This is the implementation of engine.IExecute.StreamExecute().
//
// Implements 3-case reservation logic for transactions:
//   - Case 1: Has reserved connection → use it
//   - Case 2: In transaction, no reserved conn → call StreamExecute with reservation options
//   - Case 3: Not in transaction → use regular pooled connection
//
// If executeSQLPreparedStatement is non-nil, it is attached to the
// ExecuteOptions so the multipooler can resolve the prepared statement through
// pooler-level consolidation and materialize the SQL EXECUTE wrapper before
// running the query.
// wantPassthroughRow reports whether this statement should use opaque row passthrough.
// Opaque is the default: the multipooler returns rows as raw DataRow blocks the
// multigateway writes straight to the client, skipping per-row marshalling and
// re-framing. A route opts out via keepStructured (Route.KeepStructured) when
// the gateway consumes the result rows itself (for example resolve_set_config)
// rather than streaming them to the client.
func wantPassthroughRow(keepStructured bool) bool {
	return !keepStructured
}

func (sc *ScatterConn) StreamExecute(
	ctx context.Context,
	conn *server.Conn,
	tableGroup string,
	shard string,
	sql string,
	eagerParsePreparedStatement *querypb.PreparedStatement,
	state *handler.MultigatewayConnectionState,
	info engine.PlanExecInfo,
	keepStructured bool,
	callback func(context.Context, *sqltypes.Result) error,
) (retErr error) {
	if tableGroup, shard, retErr = engine.TransactionTarget(conn, state, tableGroup, shard, info.BoundTarget); retErr != nil {
		return retErr
	}
	ctx, span := telemetry.Tracer().Start(ctx, "shard.execute",
		trace.WithAttributes(
			attribute.String("tablegroup", tableGroup),
			attribute.String("shard", shard),
			attribute.String("db.namespace", conn.Database()),
		),
	)
	defer span.End()
	start := time.Now()
	defer sc.endAction(ctx, span, start, conn.Database(), tableGroup, shard, &retErr)

	sc.logger.DebugContext(ctx, "scatter conn executing query",
		"tablegroup", tableGroup,
		"shard", shard,
		"query", sql,
		"user", conn.User(),
		"database", conn.Database(),
		"connection_id", conn.ConnectionID(),
		"in_transaction", conn.IsInTransaction())

	target := sc.buildTarget(conn.Database(), tableGroup, shard, state)
	target.PlanEpoch = info.PlanEpoch

	eo := &querypb.ExecuteOptions{
		UserAuth:                    userAuthFrom(conn),
		User:                        conn.User(),
		ClientConnectionId:          conn.ConnectionID(),
		SessionSettings:             state.GetSessionSettings(),
		EagerParsePreparedStatement: eagerParsePreparedStatement,
		PassthroughRow:              wantPassthroughRow(keepStructured),
	}

	ss := state.GetMatchingShardState(target)
	defer sc.routeCancel(ctx, conn, ss)()
	if err := canceledBeforeSending(ctx, ss); err != nil {
		return err
	}

	// This statement may touch a session-level advisory lock (acquire or
	// release). When it does, ask the multipooler to re-probe pg_locks afterward
	// and unpin if none remain — keeping that probe off the per-statement hot
	// path. Attached to whichever reservation path runs below (Case 3 has no
	// reserved connection, so there's nothing to recheck).
	recheckAdvisory := info.RecheckAdvisoryLocks

	// Case 1: Already have reserved connection - use it
	if ss != nil && ss.ReservedState.GetReservedConnectionId() != 0 {
		sc.logger.DebugContext(ctx, "using existing reserved connection",
			"reserved_conn_id", ss.ReservedState.GetReservedConnectionId())

		eo.ReservedConnectionId = ss.ReservedState.GetReservedConnectionId()
		qs, err := sc.gateway.QueryServiceByID(ctx, ss.ReservedState.GetPoolerId(), target)
		if err != nil {
			return err
		}

		// Build reservation options for any reasons we need to add to the
		// existing reserved connection.
		var reservationOpts *querypb.ReservationOptions

		// For any already-reserved backend and a deferred BEGIN, promote the
		// reservation to a transaction before running the user's first statement.
		// Temp-table reservations were the original case, but session advisory locks
		// and holdable portals also pin a backend; once the client sends BEGIN, the
		// transaction must start on that same reserved backend.
		//
		// A non-empty PendingBeginQuery here does not always mean there is real
		// BEGIN text left to send: after a COMMIT/ROLLBACK AND CHAIN that kept
		// this same reservation active, PendingBeginQuery is restored purely to
		// signal that the new (chained) transaction has not run a statement
		// yet, even though PostgreSQL already started it as part of the CHAIN
		// itself. HasTransactionReason is already true in that case, so this
		// statement is reaching the backend either way; only clear it.
		if state.PendingBeginQuery != "" {
			if !protoutil.HasTransactionReason(ss.ReservedState.GetReservationReasons()) {
				sc.logger.DebugContext(ctx, "adding deferred BEGIN via reservation options",
					"pending_begin", state.PendingBeginQuery,
					"existing_reasons", protoutil.ReasonsString(ss.ReservedState.GetReservationReasons()))
				reservationOpts = &querypb.ReservationOptions{
					Reasons:    protoutil.ReasonTransaction,
					BeginQuery: state.PendingBeginQuery,
				}
			}
			state.PendingBeginQuery = ""
		}

		// If this query touches a temp table, a session-level advisory lock, or
		// a logical replication slot, add the corresponding reason(s) so the
		// multipooler keeps the backend pinned accordingly. Promotes an existing
		// reservation (e.g. an open transaction) to also hold these reasons. A
		// unsafe connection ORs in its reason too, so an already-reserved backend
		// stays pinned+quarantined once the other reason (e.g. the transaction) ends.
		reasons := reservationReasonsForExecInfo(info)
		if conn.UnsafeConnection() {
			reasons |= protoutil.ReasonUnsafeConnection
		}
		if reasons != 0 {
			if reservationOpts == nil {
				reservationOpts = &querypb.ReservationOptions{}
			}
			reservationOpts.Reasons |= reasons
		}

		// If this query declares a `WITH HOLD` cursor, pin the cursor name on
		// the reserved backend so the cursor survives COMMIT.
		if pinNames := info.PinPortals; len(pinNames) > 0 {
			if reservationOpts == nil {
				reservationOpts = &querypb.ReservationOptions{}
			}
			reservationOpts.Reasons |= protoutil.ReasonPortal
			reservationOpts.PinPortalNames = append(reservationOpts.PinPortalNames, pinNames...)
		}

		// If this query closes a `WITH HOLD` cursor, unpin it after the CLOSE
		// runs on the backend. The multipooler will drop the reservation
		// (returning ReservedConnectionId=0) when the last reason clears.
		if releaseNames := info.ReleasePortals; len(releaseNames) > 0 {
			if reservationOpts == nil {
				reservationOpts = &querypb.ReservationOptions{}
			}
			reservationOpts.ReleasePortalNames = append(reservationOpts.ReleasePortalNames, releaseNames...)
		}

		// If this statement touched an advisory lock, ask for a post-statement
		// pg_locks recheck so the multipooler unpins once the last lock is gone.
		if recheckAdvisory {
			if reservationOpts == nil {
				reservationOpts = &querypb.ReservationOptions{}
			}
			reservationOpts.RecheckAdvisoryLocks = true
		}

		reservedState, err := qs.StreamExecute(ctx, target, sql, eo, reservationOpts, callback)

		// A query error on an existing reserved connection does not, by itself, mean
		// the reserved backend is gone. The pooler returns a non-zero reserved state
		// whenever it can still vouch for the connection (the common error case). But
		// the gateway enforces statement_timeout with a context deadline, and when
		// that fires mid-stream the RPC can return before the reserved-state trailer
		// arrives, yielding a zero reserved state even though the backend — and the
		// session's temp tables — are still alive. Clearing the reservation here would
		// route the next statement to a different pooled backend and lose those temp
		// tables (the PostGIS interrupt tests' CREATE TEMP TABLE ... AS + statement
		// timeout reproduce this).
		//
		// Keep the existing reservation only when all of these hold: the query failed,
		// no fresh reserved state came back, we are NOT inside an explicit transaction,
		// and the failure was a cancellation (statement_timeout / context cancel, after
		// which the backend has returned to an idle, reusable state). Every other case
		// — all in-transaction behaviour, genuine connection loss, and ordinary query
		// errors — goes through applyReservedStateOnError.
		keepReservation := err != nil &&
			reservedState.GetReservedConnectionId() == 0 &&
			conn.TxnStatus() != protocol.TxnStatusInBlock &&
			isCancellationError(err)
		if !keepReservation {
			err = sc.applyReservedStateOnError(ctx, conn, state, target, reservedState, err)
		}

		if err != nil {
			return fmt.Errorf("query execution failed: %w", err)
		}
		return nil
	}

	// Case 2: Need a new reserved connection — for transaction, temp table,
	// portal pin (DECLARE WITH HOLD), or any combination.
	pinPortalNames := info.PinPortals
	if conn.IsInTransaction() || conn.UnsafeConnection() || info.TempTable || info.AdvisoryLock || info.LogicalReplicationSlot || info.SetSeed || len(pinPortalNames) > 0 {
		reasons := reservationReasonsForExecInfo(info)
		if conn.IsInTransaction() {
			reasons |= protoutil.ReasonTransaction
		}
		// A unsafe connection reserves (and quarantines) its own backend on every
		// statement — including plain ones that would otherwise skip reservation.
		if conn.UnsafeConnection() {
			reasons |= protoutil.ReasonUnsafeConnection
		}
		// If the session already has a temp table reservation on another shard,
		// include the temp table reason so the connection survives COMMIT.
		if state.HasTempTableReservation() {
			reasons |= protoutil.ReasonTempTable
		}
		if len(pinPortalNames) > 0 {
			reasons |= protoutil.ReasonPortal
		}

		sc.logger.DebugContext(ctx, "creating reserved connection",
			"reasons", protoutil.ReasonsString(reasons))

		reservationOpts := &querypb.ReservationOptions{Reasons: reasons}
		if len(pinPortalNames) > 0 {
			reservationOpts.PinPortalNames = pinPortalNames
		}
		// Pass the original BEGIN query (e.g., "BEGIN ISOLATION LEVEL SERIALIZABLE")
		// so the multipooler preserves transaction options instead of using plain "BEGIN".
		begin := takeDeferredBegin(state, reservationOpts)
		// A new reservation created by an advisory acquire also wants a recheck
		// (so a failed pg_try_advisory_lock unpins immediately).
		reservationOpts.RecheckAdvisoryLocks = recheckAdvisory
		reservedState, err := sc.gateway.StreamExecute(ctx, target, sql, eo, reservationOpts, callback)
		if err != nil {
			giveBackDeferredBegin(state, begin, reservedState)
			// The multipooler can return a surviving ReservedState when the first
			// statement in an explicit transaction fails with a PostgreSQL error. Keep
			// tracking it so ROLLBACK is routed to the backend that is now in failed
			// transaction state.
			if reservedState.GetReservedConnectionId() != 0 {
				sc.applyReservedState(conn, state, target, reservedState)
			}
			return fmt.Errorf("query execution failed: %w", err)
		}

		sc.applyReservedState(conn, state, target, reservedState)

		sc.logger.DebugContext(ctx, "reserved connection created",
			"reserved_conn_id", reservedState.GetReservedConnectionId())
		return nil
	}

	// Case 3: Not in transaction, no temp table — use regular pooled connection
	sc.logger.DebugContext(ctx, "executing query via regular pooled connection",
		"tablegroup", tableGroup,
		"shard", shard,
		"mode", target.GetMode().String())

	if _, err := sc.gateway.StreamExecute(ctx, target, sql, eo, nil, callback); err != nil {
		// If it's a PostgreSQL error, don't wrap it - pass through unchanged
		var pgDiag *mterrors.PgDiagnostic
		if errors.As(err, &pgDiag) {
			return err
		}
		return fmt.Errorf("query execution failed: %w", err)
	}

	sc.logger.DebugContext(ctx, "query execution completed successfully",
		"tablegroup", tableGroup,
		"shard", shard)

	return nil
}

// PortalStreamExecute executes a portal (bound prepared statement) and streams results.
// This is the implementation of engine.IExecute.PortalStreamExecute().
func (sc *ScatterConn) PortalStreamExecute(
	ctx context.Context,
	tableGroup string,
	shard string,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	portalInfo *preparedstatement.PortalInfo,
	maxRows int32,
	includeDescribe bool,
	info engine.PlanExecInfo,
	keepStructured bool,
	callback func(context.Context, *sqltypes.Result) error,
) (retErr error) {
	if tableGroup, shard, retErr = engine.TransactionTarget(conn, state, tableGroup, shard, info.BoundTarget); retErr != nil {
		return retErr
	}
	ctx, span := telemetry.Tracer().Start(ctx, "shard.execute",
		trace.WithAttributes(
			attribute.String("tablegroup", tableGroup),
			attribute.String("shard", shard),
			attribute.String("db.namespace", conn.Database()),
		),
	)
	defer span.End()
	start := time.Now()
	defer sc.endAction(ctx, span, start, conn.Database(), tableGroup, shard, &retErr)

	sc.logger.DebugContext(ctx, "scatter conn executing portal",
		"tablegroup", tableGroup,
		"shard", shard,
		"portal", portalInfo.Portal.Name,
		"max_rows", maxRows,
		"user", conn.User(),
		"database", conn.Database(),
		"connection_id", conn.ConnectionID())

	// Create target for routing
	target := sc.buildTarget(conn.Database(), tableGroup, shard, state)
	target.PlanEpoch = info.PlanEpoch

	eo := &querypb.ExecuteOptions{
		UserAuth:           userAuthFrom(conn),
		User:               conn.User(),
		ClientConnectionId: conn.ConnectionID(),
		MaxRows:            uint64(maxRows),
		SessionSettings:    state.GetSessionSettings(),
		PassthroughRow:     wantPassthroughRow(keepStructured),
	}

	// When the protocol layer folded a Describe('P') into this Execute, ask
	// the multipooler to fuse Bind+Describe(P)+Execute+Sync into one
	// backend round trip. The portal RowDescription rides back through
	// the streaming callback's Fields on the first chunk; pgwire-server's
	// handleExecute writes it to the wire before any DataRow.
	var portalOpts *multipoolerpb.PortalExecuteOptions
	if includeDescribe {
		portalOpts = &multipoolerpb.PortalExecuteOptions{IncludeDescribe: true}
	}

	var qs queryservice.QueryService = sc.gateway
	var err error

	// reservationOpts carries the reservation reasons for this portal. When the
	// portal needs a fresh reservation (Case 2), the multipooler reserves a
	// backend with these reasons and runs the portal on it atomically — no
	// separate no-op "SELECT 1" reserve round trip.
	var reservationOpts *querypb.ReservationOptions
	// begin is the deferred BEGIN a new reservation takes (takeDeferredBegin).
	var begin string

	// Advisory recheck signal — attached to reservationOpts after the
	// reservation path below is chosen (see the end of the if/else).
	recheckAdvisory := info.RecheckAdvisoryLocks

	ss := state.GetMatchingShardState(target)
	defer sc.routeCancel(ctx, conn, ss)()
	if err := canceledBeforeSending(ctx, ss); err != nil {
		return err
	}
	// If we have a reserved connection, we have to ensure
	// we are routing the query to the pooler where we got the reserved
	// connection from. If a reparent happened, then we will get an error
	// back.
	if ss != nil && ss.ReservedState.GetReservedConnectionId() != 0 {
		eo.ReservedConnectionId = ss.ReservedState.GetReservedConnectionId()
		qs, err = sc.gateway.QueryServiceByID(ctx, ss.ReservedState.GetPoolerId(), target)

		// A deferred BEGIN (user or synthetic) reaching an already-reserved
		// backend — pinned by a temp table, advisory lock, or holdable portal —
		// must start the transaction on that same backend, exactly as
		// StreamExecute's Case 1 does: promote the reservation to a transaction
		// and carry the BEGIN text on this portal RPC. The multipooler applies
		// it atomically before running the portal (portalExecuteWithReserved).
		//
		// A non-empty PendingBeginQuery with HasTransactionReason already set is
		// only the COMMIT/ROLLBACK AND CHAIN signal that the chained transaction
		// has not run a statement yet — PostgreSQL started it as part of the
		// CHAIN itself, so there is nothing to send; only clear it.
		var reasons uint32
		var beginQuery string
		if state.PendingBeginQuery != "" {
			if !protoutil.HasTransactionReason(ss.ReservedState.GetReservationReasons()) {
				sc.logger.DebugContext(ctx, "adding deferred BEGIN via portal reservation options",
					"pending_begin", state.PendingBeginQuery,
					"existing_reasons", protoutil.ReasonsString(ss.ReservedState.GetReservationReasons()))
				reasons |= protoutil.ReasonTransaction
				beginQuery = state.PendingBeginQuery
			}
			state.PendingBeginQuery = ""
		}

		// If this portal touches a session-level advisory lock or a logical
		// replication slot, OR the reason(s) onto the existing reservation so
		// the backend stays pinned and survives another reason ending (e.g. a
		// COMMIT).
		//
		// Deliberately narrower than reservationReasonsForExecInfo: unlike
		// StreamExecute's Case 1, a temp table on an already-reserved portal
		// connection does not re-add its reason here (pre-existing behavior,
		// unrelated to this helper's introduction).
		if info.AdvisoryLock {
			reasons |= protoutil.ReasonSessionAdvisoryLock
		}
		if info.LogicalReplicationSlot {
			reasons |= protoutil.ReasonLogicalReplication
		}
		if info.SetSeed {
			reasons |= protoutil.ReasonSetSeed
		}
		// A unsafe connection keeps its reason on the already-reserved backend so
		// it stays pinned+quarantined after the other reason ends.
		if conn.UnsafeConnection() {
			reasons |= protoutil.ReasonUnsafeConnection
		}
		if reasons != 0 {
			reservationOpts = &querypb.ReservationOptions{Reasons: reasons, BeginQuery: beginQuery}
		}
	} else if conn.IsInTransaction() || conn.UnsafeConnection() || info.TempTable || info.AdvisoryLock || info.LogicalReplicationSlot || info.SetSeed {
		// Case 2: Need a new reserved connection — for transaction, temp table,
		// advisory lock, unsafe connection, or a combination. Build reservation
		// options the same way the simple StreamExecute path does and pass them on
		// the portal RPC; the multipooler reserves-and-runs atomically.
		reasons := reservationReasonsForExecInfo(info)
		if conn.IsInTransaction() {
			reasons |= protoutil.ReasonTransaction
		}
		// A unsafe connection reserves (and quarantines) its own backend on every
		// statement — including plain ones that would otherwise skip reservation.
		if conn.UnsafeConnection() {
			reasons |= protoutil.ReasonUnsafeConnection
		}
		if state.HasTempTableReservation() {
			reasons |= protoutil.ReasonTempTable
		}

		sc.logger.DebugContext(ctx, "reserving connection for portal via reservation options",
			"reasons", protoutil.ReasonsString(reasons))

		reservationOpts = &querypb.ReservationOptions{Reasons: reasons}
		// Pass the original BEGIN query (e.g., "BEGIN ISOLATION LEVEL SERIALIZABLE")
		// so the multipooler preserves transaction options instead of plain "BEGIN".
		begin = takeDeferredBegin(state, reservationOpts)
	}

	// If this portal touched an advisory lock, ask for a post-statement
	// pg_locks recheck (covers both the existing-reservation and new-reservation
	// paths above). A bare release on an already-pinned session needs options
	// allocated just to carry the flag.
	if recheckAdvisory {
		if reservationOpts == nil {
			reservationOpts = &querypb.ReservationOptions{}
		}
		reservationOpts.RecheckAdvisoryLocks = true
	}

	if err != nil {
		return err
	}

	// Execute portal via QueryService (PoolerGateway) and stream results
	sc.logger.DebugContext(ctx, "executing portal via query service",
		"tablegroup", tableGroup,
		"shard", shard,
		"portal", portalInfo.Portal.Name,
		"mode", target.GetMode().String())

	reservedState, err := qs.PortalStreamExecute(ctx, target, portalInfo.PreparedStatementInfo.PreparedStatement, portalInfo.Portal, eo, portalOpts, reservationOpts, callback)
	if err != nil {
		giveBackDeferredBegin(state, begin, reservedState)
		// PostgreSQL-level portal errors can leave an existing reserved backend
		// alive (for example an explicit transaction that is now aborted). Apply any
		// state the multipooler managed to send before the gRPC error so gateway
		// cleanup/ROLLBACK stays routed to the same backend.
		keepReservation := reservedState.GetReservedConnectionId() == 0 &&
			conn.TxnStatus() != protocol.TxnStatusInBlock &&
			isCancellationError(err)
		if !keepReservation {
			err = sc.applyReservedStateOnError(ctx, conn, state, target, reservedState, err)
		}

		// If it's a PostgreSQL error, don't wrap it - pass through unchanged
		var pgDiag *mterrors.PgDiagnostic
		if errors.As(err, &pgDiag) {
			return err
		}
		return fmt.Errorf("portal execution failed: %w", err)
	}
	// Use authoritative state from multipooler. The multipooler already OR'd in
	// the portal reason (if suspended) or removed it (if completed). If no reasons
	// remain (ReservedConnectionId == 0) the connection was released.
	sc.applyReservedState(conn, state, target, reservedState)

	sc.logger.DebugContext(ctx, "portal execution completed successfully",
		"tablegroup", tableGroup,
		"shard", shard,
		"portal", portalInfo.Portal.Name,
		"reserved_connection_id", reservedState.GetReservedConnectionId())

	return nil
}

// Describe returns metadata about a prepared statement or portal.
// This is the implementation of engine.IExecute.Describe().
func (sc *ScatterConn) Describe(
	ctx context.Context,
	tableGroup string,
	shard string,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	portalInfo *preparedstatement.PortalInfo,
	preparedStatementInfo *preparedstatement.PreparedStatementInfo,
) (*querypb.StatementDescription, error) {
	sc.logger.DebugContext(ctx, "scatter conn describing",
		"tablegroup", tableGroup,
		"shard", shard,
		"user", conn.User(),
		"database", conn.Database(),
		"connection_id", conn.ConnectionID())

	// Create target for routing
	target := sc.buildTarget(conn.Database(), tableGroup, shard, state)

	eo := &querypb.ExecuteOptions{
		UserAuth:           userAuthFrom(conn),
		User:               conn.User(),
		ClientConnectionId: conn.ConnectionID(),
		SessionSettings:    state.GetSessionSettings(),
	}
	var preparedStatement *querypb.PreparedStatement
	var portal *querypb.Portal
	if portalInfo != nil {
		preparedStatement = portalInfo.PreparedStatementInfo.PreparedStatement
		portal = portalInfo.Portal
	} else if preparedStatementInfo != nil {
		preparedStatement = preparedStatementInfo.PreparedStatement
	}

	var qs queryservice.QueryService = sc.gateway
	var err error

	ss := state.GetMatchingShardState(target)
	defer sc.routeCancel(ctx, conn, ss)()
	// If we have a reserved connection, use it
	if ss != nil && ss.ReservedState.GetReservedConnectionId() != 0 {
		eo.ReservedConnectionId = ss.ReservedState.GetReservedConnectionId()
		qs, err = sc.gateway.QueryServiceByID(ctx, ss.ReservedState.GetPoolerId(), target)
	}
	if err != nil {
		return nil, err
	}

	// Call Describe on the query service
	sc.logger.DebugContext(ctx, "describing via query service",
		"tablegroup", tableGroup,
		"shard", shard,
		"mode", target.GetMode().String())

	description, err := qs.Describe(ctx, target, preparedStatement, portal, eo)
	if err != nil {
		// Describe's RPC carries no ReservedState, so the only signal that the
		// multipooler dropped the reserved connection is the error itself. If it
		// did, apply the loss as the execute and COPY paths do: the reservation is
		// forgotten, and the session ends if it held session state. Otherwise every
		// later statement would be routed at the dead reservation and fail the same
		// way. Any other error (e.g. a bad statement) leaves the backend usable.
		if eo.ReservedConnectionId != 0 &&
			(mterrors.IsReservedConnectionTerminated(err) || mterrors.IsConnectionDead(err)) {
			err = sc.applyReservedStateOnError(ctx, conn, state, target, nil, err)
		}

		// If it's a PostgreSQL error, don't wrap it - pass through unchanged
		var pgDiag *mterrors.PgDiagnostic
		if errors.As(err, &pgDiag) {
			return nil, err
		}
		return nil, fmt.Errorf("describe failed: %w", err)
	}

	sc.logger.DebugContext(ctx, "describe completed successfully",
		"tablegroup", tableGroup,
		"shard", shard)

	return description, nil
}

// ConcludeTransaction concludes a transaction on reserved connections that have
// the transaction reason set. Shards reserved for other reasons only (e.g., temp
// tables, portals) are left untouched. Based on the returned remainingReasons from
// the multipooler, shard state entries are either cleared (connection fully released)
// or updated with the new reason bitmask.
func (sc *ScatterConn) ConcludeTransaction(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	conclusion multipoolerpb.TransactionConclusion,
	releasePortalNames []string,
	releaseAllPortals bool,
	chain bool,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	ctx, span := telemetry.Tracer().Start(ctx, "shard.conclude_transaction",
		trace.WithAttributes(
			attribute.String("db.namespace", conn.Database()),
		),
	)
	defer span.End()

	// Collect shard state updates to apply after iteration.
	// We cannot call ClearReservedConnection during iteration because it
	// uses swap-and-truncate which mutates the underlying slice.
	type shardUpdate struct {
		target        *querypb.Target
		clear         bool                   // true = remove entry, false = set state
		reservedState *querypb.ReservedState // only used when clear == false
	}
	var updates []shardUpdate
	var errs []error
	var callbackResult *sqltypes.Result
	// Session state held by reservations lost while concluding (see
	// lostSessionState). It ends the session whatever the conclusion.
	var lost uint32
	var lostCause error

	// Count shards with a transaction reason — multi-shard transactions are not
	// yet supported (distributed transactions). Log a warning as a sentinel so
	// unexpected multi-shard cases are visible before DT is implemented.
	// The rollback-outcome settings map: what the released backend really has
	// if PostgreSQL concludes this transaction as a rollback (which a COMMIT
	// request can — a failed transaction, or a commit-time failure). Computed
	// once; the pooler picks between this and options.SessionSettings by the
	// outcome it observes. Every conclude carries it: on the plain-ROLLBACK
	// path the gateway already reverted its state before this call
	// (executeRollback runs RollbackTransaction first), so the current map IS
	// the rollback map. The pooler treats absence as an invariant violation
	// and fails closed.
	rollbackSessionSettings := state.GetRollbackSessionSettings()
	if rollbackSessionSettings == nil {
		rollbackSessionSettings = state.GetSessionSettings()
		if rollbackSessionSettings == nil {
			rollbackSessionSettings = map[string]string{}
		}
	}

	var txnShardCount int
	for _, ss := range state.ShardStates {
		if ss.ReservedState.GetReservedConnectionId() != 0 && protoutil.HasTransactionReason(ss.ReservedState.GetReservationReasons()) {
			txnShardCount++
		}
	}
	if txnShardCount > 1 {
		sc.logger.WarnContext(ctx, "multi-shard transaction detected — distributed transactions not yet supported",
			"shard_count", txnShardCount)
	}

	// Iterate over all shard states with reserved connections.
	// Only conclude on shards that have the transaction reason.
	// Continue on errors so all shards get concluded.
	for _, ss := range state.ShardStates {
		if ss.ReservedState.GetReservedConnectionId() == 0 {
			continue
		}
		if !protoutil.HasTransactionReason(ss.ReservedState.GetReservationReasons()) {
			continue
		}

		eo := &querypb.ExecuteOptions{
			UserAuth:             userAuthFrom(conn),
			User:                 conn.User(),
			ClientConnectionId:   conn.ConnectionID(),
			SessionSettings:      state.GetSessionSettings(),
			ReservedConnectionId: ss.ReservedState.GetReservedConnectionId(),
		}

		lostOnError := lostSessionState(ss.ReservedState.GetReservationReasons(), state)

		qs, err := sc.gateway.QueryServiceByID(ctx, ss.ReservedState.GetPoolerId(), ss.Target)
		if err != nil {
			// Connection lost — mark for clearing, continue to other shards
			updates = append(updates, shardUpdate{target: ss.Target, clear: true})
			errs = append(errs, fmt.Errorf("conclude transaction: pooler lookup failed for %s: %w", ss.Target, err))
			if lostOnError != 0 {
				lost, lostCause = lost|lostOnError, err
			}
			continue
		}

		endCancelRoute := sc.routeCancel(ctx, conn, ss)
		result, reservedState, err := qs.ConcludeTransaction(ctx, ss.Target, eo, conclusion, releasePortalNames, releaseAllPortals, chain, rollbackSessionSettings)
		endCancelRoute()
		if err != nil {
			if reservedState.GetReservedConnectionId() != 0 {
				// The multipooler reported the backend is still healthy and
				// reserved for a surviving non-transaction reason (e.g. a temp
				// table) even though the conclusion itself failed (e.g. COMMIT
				// hit a deferred constraint violation). Keep tracking it
				// instead of assuming the whole reservation is gone.
				updates = append(updates, shardUpdate{target: ss.Target, reservedState: reservedState})
			} else {
				updates = append(updates, shardUpdate{target: ss.Target, clear: true})
				if lostNow := lostWithRolledBackTransaction(lostOnError, err, state); lostNow != 0 {
					lost, lostCause = lost|lostNow, err
				}
			}
			// Plain ROLLBACK on a destroyed connection is graceful recovery — don't
			// propagate error. ROLLBACK AND CHAIN is different: PostgreSQL promises a
			// new transaction on the same backend, so losing that backend must fail
			// closed rather than silently moving the chained transaction elsewhere.
			// Session state lost with the connection still ends the session below.
			if conclusion == multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK && !chain {
				callbackResult = &sqltypes.Result{CommandTag: "ROLLBACK"}
				continue
			}
			errs = append(errs, fmt.Errorf("conclude transaction failed for %s: %w", ss.Target, err))
			continue
		}

		if reservedState.GetReservedConnectionId() == 0 {
			// Connection fully released by multipooler
			updates = append(updates, shardUpdate{target: ss.Target, clear: true})
		} else {
			// Connection still reserved for other reasons — update our local tracking
			updates = append(updates, shardUpdate{target: ss.Target, reservedState: reservedState})
		}

		// Keep the last successful result for the callback
		callbackResult = result
	}

	// Apply collected updates outside the iteration loop.
	for _, u := range updates {
		if u.clear {
			state.ClearReservedConnection(u.target)
		} else {
			state.SetReservedConnection(u.target, u.reservedState)
		}
	}

	if lost != 0 {
		return sc.sessionStateLostError(ctx, conn, lost, lostCause)
	}

	if len(errs) > 0 {
		// Return only the first error. PostgreSQL clients expect a single ErrorResponse
		// with a SQLSTATE — a joined multi-line error confuses ORMs and connection poolers.
		if len(errs) > 1 {
			sc.logger.ErrorContext(ctx, "multiple shard errors during conclude transaction",
				"error_count", len(errs),
				"errors", errors.Join(errs...))
		}
		return errs[0]
	}

	// Send the result to the client (COMMIT/ROLLBACK command tag)
	if callbackResult != nil {
		if err := callback(ctx, callbackResult); err != nil {
			return err
		}
	}

	return nil
}

// DiscardTempTables sends DISCARD TEMP on reserved connections that have the
// temp table reason set. Based on the returned state from the multipooler,
// shard state entries are either cleared (connection fully released) or updated.
func (sc *ScatterConn) DiscardTempTables(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	ctx, span := telemetry.Tracer().Start(ctx, "shard.discard_temp_tables",
		trace.WithAttributes(
			attribute.String("db.namespace", conn.Database()),
		),
	)
	defer span.End()

	// Collect shard state updates to apply after iteration.
	type shardUpdate struct {
		target        *querypb.Target
		clear         bool
		reservedState *querypb.ReservedState
	}
	var updates []shardUpdate
	var errs []error
	var callbackResult *sqltypes.Result
	// Session state other than the temp tables being discarded, held by
	// reservations lost on the way (see lostSessionState).
	var lost uint32
	var lostCause error

	// Iterate over all shard states with reserved connections.
	// Only discard on shards that have the temp table reason.
	for _, ss := range state.ShardStates {
		if ss.ReservedState.GetReservedConnectionId() == 0 {
			continue
		}
		if !protoutil.HasTempTableReason(ss.ReservedState.GetReservationReasons()) {
			continue
		}

		eo := &querypb.ExecuteOptions{
			UserAuth:             userAuthFrom(conn),
			User:                 conn.User(),
			ClientConnectionId:   conn.ConnectionID(),
			SessionSettings:      state.GetSessionSettings(),
			ReservedConnectionId: ss.ReservedState.GetReservedConnectionId(),
		}

		// Session state other than the temp tables this statement discards is
		// lost with the reservation if the discard fails.
		lostOnError := lostSessionState(ss.ReservedState.GetReservationReasons()&^protoutil.ReasonTempTable, state)

		qs, err := sc.gateway.QueryServiceByID(ctx, ss.ReservedState.GetPoolerId(), ss.Target)
		if err != nil {
			updates = append(updates, shardUpdate{target: ss.Target, clear: true})
			errs = append(errs, fmt.Errorf("discard temp tables: pooler lookup failed for %s: %w", ss.Target, err))
			if lostOnError != 0 {
				lost, lostCause = lost|lostOnError, err
			}
			continue
		}

		endCancelRoute := sc.routeCancel(ctx, conn, ss)
		result, reservedState, err := qs.DiscardTempTables(ctx, ss.Target, eo)
		endCancelRoute()
		if err != nil {
			updates = append(updates, shardUpdate{target: ss.Target, clear: true})
			errs = append(errs, fmt.Errorf("discard temp tables failed for %s: %w", ss.Target, err))
			if lostOnError != 0 {
				lost, lostCause = lost|lostOnError, err
			}
			continue
		}

		if reservedState.GetReservedConnectionId() == 0 {
			// Connection fully released by multipooler
			updates = append(updates, shardUpdate{target: ss.Target, clear: true})
		} else {
			// Connection still reserved for other reasons — update our local tracking
			updates = append(updates, shardUpdate{target: ss.Target, reservedState: reservedState})
		}

		// Keep the last successful result for the callback
		callbackResult = result
	}

	// Apply collected updates outside the iteration loop.
	for _, u := range updates {
		if u.clear {
			state.ClearReservedConnection(u.target)
		} else {
			state.SetReservedConnection(u.target, u.reservedState)
		}
	}

	if lost != 0 {
		return sc.sessionStateLostError(ctx, conn, lost, lostCause)
	}

	if len(errs) > 0 {
		if len(errs) > 1 {
			sc.logger.ErrorContext(ctx, "multiple shard errors during discard temp tables",
				"error_count", len(errs),
				"errors", errors.Join(errs...))
		}
		return errs[0]
	}

	// Send the result to the client
	if callbackResult != nil {
		if err := callback(ctx, callbackResult); err != nil {
			return err
		}
	}

	return nil
}

// --- COPY FROM STDIN methods ---

// CopyOutInitiate initiates a COPY ... TO STDOUT operation using
// bidirectional streaming. Stores reserved connection info in
// state.ShardStates for the given tableGroup/shard. Returns format,
// columnFormats, and any NoticeResponse diagnostics that arrived before
// the CopyOutResponse (e.g. BEFORE STATEMENT trigger output). The caller
// then drives the data stream with CopyOutStream.
func (sc *ScatterConn) CopyOutInitiate(
	ctx context.Context,
	conn *server.Conn,
	tableGroup string,
	shard string,
	queryStr string,
	planEpoch int64,
	state *handler.MultigatewayConnectionState,
) (int16, []int16, []*mterrors.PgDiagnostic, error) {
	// COPY names the table or query it copies, so it is bound to its target.
	if _, _, err := engine.TransactionTarget(conn, state, tableGroup, shard, true); err != nil {
		return 0, nil, nil, err
	}
	ctx, span := telemetry.Tracer().Start(ctx, "shard.copy_out_initiate",
		trace.WithAttributes(
			attribute.String("tablegroup", tableGroup),
			attribute.String("shard", shard),
			attribute.String("db.namespace", conn.Database()),
		),
	)
	defer span.End()

	target := &querypb.Target{
		ShardRef:  &clustermetadatapb.ShardRef{Database: conn.Database(), TableGroup: tableGroup, Shard: shard},
		Mode:      querypb.Mode_MODE_WRITABLE,
		PlanEpoch: planEpoch,
	}

	execOptions := &querypb.ExecuteOptions{
		UserAuth:           userAuthFrom(conn),
		User:               conn.User(),
		ClientConnectionId: conn.ConnectionID(),
		SessionSettings:    state.GetSessionSettings(),
	}

	// Reuse an existing reserved connection (e.g. one already held by a
	// transaction or temp-table reservation) so the COPY runs on the same
	// backend that owns the in-flight session state. Otherwise pass deferred
	// BEGIN options so the new connection enters the transaction before
	// starting COPY. Mirrors CopyInitiate (FROM STDIN).
	var reservationOpts *querypb.ReservationOptions
	// begin is the deferred BEGIN a new reservation takes (takeDeferredBegin).
	var begin string
	ss := state.GetMatchingShardState(target)
	endCancelRoute := sc.routeCancel(ctx, conn, ss)
	if ss != nil && ss.ReservedState.GetReservedConnectionId() != 0 {
		execOptions.ReservedConnectionId = ss.ReservedState.GetReservedConnectionId()
		// COPY reaching an already-reserved connection never promotes it (no
		// BeginQuery is ever sent here, unlike the branch below), so any
		// PendingBeginQuery surviving to here is only ever the COMMIT/ROLLBACK
		// AND CHAIN signal that the new transaction has not run a statement
		// yet; clear it now that one has.
		state.PendingBeginQuery = ""
	} else if conn.IsInTransaction() || conn.UnsafeConnection() {
		// A transaction needs a reserved connection (with a possibly deferred
		// BEGIN); an unsafe connection needs its backend pinned and quarantined even
		// for a first COPY, so untracked session state a trigger or function changes
		// mid-COPY is never recycled to another client. Either — or both — reserves.
		reservationOpts = &querypb.ReservationOptions{}
		if conn.IsInTransaction() {
			reservationOpts.Reasons |= protoutil.ReasonTransaction
		}
		if conn.UnsafeConnection() {
			reservationOpts.Reasons |= protoutil.ReasonUnsafeConnection
		}
		if state.HasTempTableReservation() {
			reservationOpts.Reasons |= protoutil.ReasonTempTable
		}
		begin = takeDeferredBegin(state, reservationOpts)
	}

	format, columnFormats, notices, reservedState, err := sc.gateway.CopyOutReady(ctx, target, queryStr, execOptions, reservationOpts)
	if err != nil {
		endCancelRoute()
		giveBackDeferredBegin(state, begin, reservedState)
		// Surface the PG error un-wrapped — see the comment on CopyInitiate
		// below for the rationale.
		return 0, nil, notices, sc.applyReservedStateOnError(ctx, conn, state, target, reservedState, err)
	}

	sc.applyReservedState(conn, state, target, reservedState)
	// The COPY is now running on a reserved connection that this request may
	// just have created, and CopyOutStream is about to read from it: a cancel
	// that arrives in between goes to that connection.
	sc.routeCancel(ctx, conn, state.GetMatchingShardState(target))
	return format, columnFormats, notices, nil
}

// CopyOutStream drives the COPY ... TO STDOUT data stream, invoking
// onMessage for each CopyData chunk / NoticeResponse pumped by the
// multipooler. Returns the final Result (CommandTag, RowsAffected, plus any
// trailing notices in result.Notices) and applies the authoritative
// ReservedState to shard tracking on completion. PG ErrorResponse mid-stream
// surfaces un-wrapped so the gateway re-emits a verbatim ErrorResponse.
func (sc *ScatterConn) CopyOutStream(
	ctx context.Context,
	conn *server.Conn,
	tableGroup string,
	shard string,
	state *handler.MultigatewayConnectionState,
	onMessage func(pgClient.CopyOutMessage) error,
) (*sqltypes.Result, error) {
	ctx, span := telemetry.Tracer().Start(ctx, "shard.copy_out_stream",
		trace.WithAttributes(
			attribute.String("tablegroup", tableGroup),
			attribute.String("shard", shard),
			attribute.String("db.namespace", conn.Database()),
		),
	)
	defer span.End()

	target := &querypb.Target{
		ShardRef: &clustermetadatapb.ShardRef{Database: conn.Database(), TableGroup: tableGroup, Shard: shard},
		Mode:     querypb.Mode_MODE_WRITABLE,
	}

	ss := state.GetMatchingShardState(target)
	defer sc.routeCancel(ctx, conn, ss)()
	if ss == nil || ss.ReservedState.GetReservedConnectionId() == 0 {
		return nil, errors.New("no active COPY connection")
	}

	copyOptions := &querypb.ExecuteOptions{
		UserAuth:             userAuthFrom(conn),
		User:                 conn.User(),
		ClientConnectionId:   conn.ConnectionID(),
		SessionSettings:      state.GetSessionSettings(),
		ReservedConnectionId: ss.ReservedState.GetReservedConnectionId(),
	}

	result, reservedState, err := sc.gateway.CopyOutStream(ctx, target, copyOptions, onMessage)
	if err := sc.applyReservedStateOnError(ctx, conn, state, target, reservedState, err); err != nil {
		return nil, err
	}
	return result, nil
}

// StreamReplication opens a replication tunnel to the PRIMARY pooler for the
// given tablegroup/shard. It fills the init's Target from buildTarget (the
// gateway forces PoolerType=PRIMARY regardless) and forwards to the gateway,
// which performs the Init/Ready handshake and returns the live bidi stream.
//
// The User and UserAuth fields on init are populated by the caller before the
// client socket is detached (DetachConn zeroizes the SCRAM keys), so they are
// not touched here.
func (sc *ScatterConn) StreamReplication(
	ctx context.Context,
	conn *server.Conn,
	tableGroup string,
	shard string,
	state *handler.MultigatewayConnectionState,
	init *multipoolerpb.StreamReplicationInit,
) (queryservice.ReplicationStream, error) {
	ctx, span := telemetry.Tracer().Start(ctx, "shard.stream_replication",
		trace.WithAttributes(
			attribute.String("tablegroup", tableGroup),
			attribute.String("shard", shard),
			attribute.String("db.namespace", conn.Database()),
		),
	)
	defer span.End()

	init.Target = sc.buildTarget(conn.Database(), tableGroup, shard, state)
	return sc.gateway.StreamReplication(ctx, init)
}

// CopyInitiate initiates a COPY FROM STDIN operation using bidirectional streaming.
// Stores reserved connection info in state.ShardStates for the given tableGroup/shard.
// Returns: format, columnFormats, error
func (sc *ScatterConn) CopyInitiate(
	ctx context.Context,
	conn *server.Conn,
	tableGroup string,
	shard string,
	queryStr string,
	planEpoch int64,
	state *handler.MultigatewayConnectionState,
	callback func(ctx context.Context, result *sqltypes.Result) error,
) (int16, []int16, error) {
	// COPY names the table it copies into, so it is bound to its target.
	if _, _, err := engine.TransactionTarget(conn, state, tableGroup, shard, true); err != nil {
		return 0, nil, err
	}
	ctx, span := telemetry.Tracer().Start(ctx, "shard.copy_initiate",
		trace.WithAttributes(
			attribute.String("tablegroup", tableGroup),
			attribute.String("shard", shard),
			attribute.String("db.namespace", conn.Database()),
		),
	)
	defer span.End()

	sc.logger.DebugContext(ctx, "initiating COPY FROM STDIN",
		"query", queryStr,
		"tablegroup", tableGroup,
		"shard", shard,
		"user", conn.User(),
		"database", conn.Database())

	// Create target for routing - COPY always goes to PRIMARY
	target := &querypb.Target{
		ShardRef:  &clustermetadatapb.ShardRef{Database: conn.Database(), TableGroup: tableGroup, Shard: shard},
		Mode:      querypb.Mode_MODE_WRITABLE,
		PlanEpoch: planEpoch,
	}

	// Create execute options
	execOptions := &querypb.ExecuteOptions{
		UserAuth:           userAuthFrom(conn),
		User:               conn.User(),
		ClientConnectionId: conn.ConnectionID(),
		SessionSettings:    state.GetSessionSettings(),
	}

	// If there's already a reserved connection for this target (e.g., in a transaction),
	// pass its ID so CopyReady reuses it instead of creating a new one.
	// If we're in a transaction but no reserved connection exists yet (deferred BEGIN),
	// pass ReservationOptions so CopyReady creates a connection with the pending BEGIN.
	var reservationOpts *querypb.ReservationOptions
	// begin is the deferred BEGIN a new reservation takes (takeDeferredBegin).
	var begin string
	ss := state.GetMatchingShardState(target)
	endCancelRoute := sc.routeCancel(ctx, conn, ss)
	if ss != nil && ss.ReservedState.GetReservedConnectionId() != 0 {
		execOptions.ReservedConnectionId = ss.ReservedState.GetReservedConnectionId()
		// COPY reaching an already-reserved connection never promotes it (no
		// BeginQuery is ever sent here, unlike the branch below), so any
		// PendingBeginQuery surviving to here is only ever the COMMIT/ROLLBACK
		// AND CHAIN signal that the new transaction has not run a statement
		// yet; clear it now that one has.
		state.PendingBeginQuery = ""
	} else if conn.IsInTransaction() || conn.UnsafeConnection() {
		// A transaction needs a reserved connection with a (possibly deferred)
		// BEGIN executed before COPY; an unsafe connection needs its backend pinned
		// and quarantined even for a first COPY, so untracked session state a
		// trigger or function changes mid-COPY is never recycled to another client.
		// Either — or both — reserves here.
		reservationOpts = &querypb.ReservationOptions{}
		if conn.IsInTransaction() {
			reservationOpts.Reasons |= protoutil.ReasonTransaction
		}
		if conn.UnsafeConnection() {
			reservationOpts.Reasons |= protoutil.ReasonUnsafeConnection
		}
		if state.HasTempTableReservation() {
			reservationOpts.Reasons |= protoutil.ReasonTempTable
		}
		begin = takeDeferredBegin(state, reservationOpts)
	}

	// Call CopyReady on gateway to initiate the COPY and get format info
	format, columnFormats, reservedState, err := sc.gateway.CopyReady(ctx, target, queryStr, execOptions, reservationOpts)
	if err != nil {
		endCancelRoute()
		giveBackDeferredBegin(state, begin, reservedState)
		// When init fails, the multipooler may still have a live reserved
		// connection (e.g., it was already held for a transaction or temp
		// tables and only the COPY query itself was rejected). Apply whatever
		// state came back: a non-nil ReservedState keeps the gateway pointed
		// at the surviving conn, while a nil/zero state clears the tracking
		// so we don't end up sending future statements to a connection that
		// no longer exists.
		//
		// Surface the PG error un-wrapped: the gateway re-emits a verbatim
		// ErrorResponse to the client. Wrapping here with
		// "failed to initiate COPY:" would diverge from upstream PG output
		// that regression-test fixtures match against.
		return 0, nil, sc.applyReservedStateOnError(ctx, conn, state, target, reservedState, err)
	}

	// Use authoritative state from multipooler (reasons already include copy + transaction if applicable)
	sc.applyReservedState(conn, state, target, reservedState)
	// The COPY now waits for the client's data on a reserved connection that
	// this request may just have created: a cancel that arrives before the
	// first CopyData goes to that connection, where PostgreSQL treats it as it
	// treats a cancel during its own COPY FROM STDIN. The route stays until
	// CopyFinalize or CopyAbort ends the COPY.
	sc.routeCancel(ctx, conn, state.GetMatchingShardState(target))

	sc.logger.DebugContext(ctx, "COPY initiated successfully",
		"reserved_conn_id", reservedState.GetReservedConnectionId(),
		"format", format,
		"num_columns", len(columnFormats))

	return format, columnFormats, nil
}

// CopySendData sends a chunk of COPY data via bidirectional stream.
// Looks up reserved connection from state.ShardStates based on tableGroup/shard.
func (sc *ScatterConn) CopySendData(
	ctx context.Context,
	conn *server.Conn,
	tableGroup string,
	shard string,
	state *handler.MultigatewayConnectionState,
	data []byte,
) error {
	sc.logger.DebugContext(ctx, "sending COPY data chunk",
		"size", len(data),
		"tablegroup", tableGroup,
		"shard", shard)

	// Create target for routing
	target := &querypb.Target{
		ShardRef: &clustermetadatapb.ShardRef{Database: conn.Database(), TableGroup: tableGroup, Shard: shard},
		Mode:     querypb.Mode_MODE_WRITABLE,
	}

	// Get the reserved connection ID from shard state
	ss := state.GetMatchingShardState(target)
	if ss == nil || ss.ReservedState.GetReservedConnectionId() == 0 {
		return errors.New("no active COPY connection")
	}

	// Build options with reserved connection ID
	copyOptions := &querypb.ExecuteOptions{
		UserAuth:             userAuthFrom(conn),
		User:                 conn.User(),
		ClientConnectionId:   conn.ConnectionID(),
		SessionSettings:      state.GetSessionSettings(),
		ReservedConnectionId: ss.ReservedState.GetReservedConnectionId(),
	}

	// Send data via gateway
	if err := sc.gateway.CopySendData(ctx, target, data, copyOptions); err != nil {
		// Surface PG errors un-wrapped — see CopyInitiate comment above.
		return err
	}

	sc.logger.DebugContext(ctx, "sent COPY data", "size", len(data))

	return nil
}

// CopyFinalize sends the final chunk and CopyDone via bidirectional stream.
// Looks up reserved connection from state.ShardStates based on tableGroup/shard.
func (sc *ScatterConn) CopyFinalize(
	ctx context.Context,
	conn *server.Conn,
	tableGroup string,
	shard string,
	state *handler.MultigatewayConnectionState,
	finalData []byte,
	callback func(ctx context.Context, result *sqltypes.Result) error,
) error {
	ctx, span := telemetry.Tracer().Start(ctx, "shard.copy_finalize",
		trace.WithAttributes(
			attribute.String("tablegroup", tableGroup),
			attribute.String("shard", shard),
			attribute.String("db.namespace", conn.Database()),
		),
	)
	defer span.End()

	sc.logger.DebugContext(ctx, "finalizing COPY",
		"final_chunk_size", len(finalData),
		"tablegroup", tableGroup,
		"shard", shard)

	// Create target for routing
	target := &querypb.Target{
		ShardRef: &clustermetadatapb.ShardRef{Database: conn.Database(), TableGroup: tableGroup, Shard: shard},
		Mode:     querypb.Mode_MODE_WRITABLE,
	}

	// Get the reserved connection ID from shard state
	ss := state.GetMatchingShardState(target)
	defer sc.routeCancel(ctx, conn, ss)()
	if ss == nil || ss.ReservedState.GetReservedConnectionId() == 0 {
		return errors.New("no active COPY connection")
	}

	// Build options with reserved connection ID
	copyOptions := &querypb.ExecuteOptions{
		UserAuth:             userAuthFrom(conn),
		User:                 conn.User(),
		ClientConnectionId:   conn.ConnectionID(),
		SessionSettings:      state.GetSessionSettings(),
		ReservedConnectionId: ss.ReservedState.GetReservedConnectionId(),
	}

	// Finalize the COPY operation via gateway
	result, reservedState, err := sc.gateway.CopyFinalize(ctx, target, finalData, copyOptions)
	if err != nil {
		// Forward notices PostgreSQL sent before the ErrorResponse, so clients see
		// NOTICE before ERROR like they would against PostgreSQL directly.
		if result != nil && len(result.Notices) > 0 {
			if cbErr := callback(ctx, &sqltypes.Result{Notices: result.Notices}); cbErr != nil {
				return sc.applyReservedStateOnError(ctx, conn, state, target, reservedState, cbErr)
			}
		}
		// CopyFinalize returns a non-nil ReservedState when a PG-level error
		// (e.g., constraint violation) left the underlying reserved connection
		// alive because it is still holding another reason such as a
		// transaction. A nil state means the connection was released. Either
		// way, applyReservedState does the right thing: keep tracking if the
		// state has a non-zero conn ID, clear it and mark the transaction
		// failed if not.
		//
		// Surface PG errors un-wrapped — see CopyInitiate comment above.
		return sc.applyReservedStateOnError(ctx, conn, state, target, reservedState, err)
	}

	sc.logger.DebugContext(ctx, "COPY finalized successfully",
		"command_tag", result.CommandTag,
		"rows_affected", result.RowsAffected)

	// Call callback with result
	if err := callback(ctx, result); err != nil {
		sc.logger.ErrorContext(ctx, "callback error in CopyFinalize", "error", err)
		sc.applyReservedState(conn, state, target, reservedState)
		return err
	}

	// Update shard state with authoritative state from multipooler
	sc.applyReservedState(conn, state, target, reservedState)

	return nil
}

// CopyAbort aborts the COPY operation via bidirectional stream.
// Looks up reserved connection from state.ShardStates based on tableGroup/shard.
func (sc *ScatterConn) CopyAbort(
	ctx context.Context,
	conn *server.Conn,
	tableGroup string,
	shard string,
	state *handler.MultigatewayConnectionState,
) error {
	sc.logger.DebugContext(ctx, "aborting COPY",
		"tablegroup", tableGroup,
		"shard", shard)

	// Create target for routing
	target := &querypb.Target{
		ShardRef: &clustermetadatapb.ShardRef{Database: conn.Database(), TableGroup: tableGroup, Shard: shard},
		Mode:     querypb.Mode_MODE_WRITABLE,
	}

	// Get the reserved connection ID from shard state
	ss := state.GetMatchingShardState(target)
	defer sc.routeCancel(ctx, conn, ss)()
	if ss == nil || ss.ReservedState.GetReservedConnectionId() == 0 {
		// Already cleaned up
		sc.logger.DebugContext(ctx, "COPY already cleaned up")
		return nil
	}

	// Build options with reserved connection ID
	copyOptions := &querypb.ExecuteOptions{
		UserAuth:             userAuthFrom(conn),
		User:                 conn.User(),
		ClientConnectionId:   conn.ConnectionID(),
		SessionSettings:      state.GetSessionSettings(),
		ReservedConnectionId: ss.ReservedState.GetReservedConnectionId(),
	}

	// Abort the COPY operation via gateway
	reservedState, err := sc.gateway.CopyAbort(ctx, target, "operation aborted by client", copyOptions)
	if err != nil {
		sc.logger.WarnContext(ctx, "error during COPY abort", "error", err)
	}

	// The abort is best effort: the multipooler reports a broken or missing
	// connection as a zero ReservedState with no error. A clean abort only
	// releases the reservation when COPY was its last reason, so a zero state
	// with session state still tracked means that state was lost, error or not.
	lost := droppedSessionState(state, target, reservedState)

	// Update shard state with authoritative state from multipooler
	sc.applyReservedState(conn, state, target, reservedState)

	if lost != 0 {
		return sc.sessionStateLostError(ctx, conn, lost, err)
	}

	sc.logger.DebugContext(ctx, "COPY aborted")

	return nil
}

// ReleaseAllReservedConnections releases all reserved connections. Iterates
// all shard states and calls ReleaseReservedConnection on the multipooler for
// each one. Errors are logged and collected but do not stop the iteration
// (best-effort). keepStickyReservations is forwarded to each RPC: when a
// shard's connection stays reserved because of a sticky reason (see
// protoutil.ReasonSetSeed), its shard state is updated with the returned
// ReservedState instead of being cleared, mirroring DiscardTempTables.
func (sc *ScatterConn) ReleaseAllReservedConnections(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	keepStickyReservations bool,
) error {
	type shardUpdate struct {
		target        *querypb.Target
		clear         bool
		reservedState *querypb.ReservedState
	}
	var updates []shardUpdate
	var errs []error
	// The sticky reasons DISCARD ALL keeps, held by reservations lost on the
	// way (see lostSessionState). A disconnecting client has nobody to tell.
	var lost uint32
	var lostCause error

	// The settings map the released backend will REALLY hold. The multipooler
	// rolls an open transaction back before releasing (ReleaseReservedConnection
	// Step 1), and PostgreSQL's rollback discards every non-LOCAL SET issued
	// inside it — so on a mid-transaction disconnect the correct label is the
	// pre-BEGIN snapshot, not the current map (which nothing reverts on an
	// abrupt disconnect and still carries the abandoned transaction's SETs).
	// Transaction frames exist exactly when the pooler-side rollback will run,
	// so the pick mirrors the pooler's own conditional; with no frames the
	// backend keeps its session state and the current map is the truth.
	releaseSettings := state.GetRollbackSessionSettings()
	if releaseSettings == nil {
		releaseSettings = state.GetSessionSettings()
	}

	for _, ss := range state.ShardStates {
		if ss.ReservedState.GetReservedConnectionId() == 0 {
			continue
		}

		eo := &querypb.ExecuteOptions{
			UserAuth:             userAuthFrom(conn),
			User:                 conn.User(),
			ClientConnectionId:   conn.ConnectionID(),
			SessionSettings:      releaseSettings,
			ReservedConnectionId: ss.ReservedState.GetReservedConnectionId(),
		}

		var lostOnError uint32
		if keepStickyReservations {
			lostOnError = lostSessionState(ss.ReservedState.GetReservationReasons()&protoutil.StickyReasons, state)
		}

		qs, err := sc.gateway.QueryServiceByID(ctx, ss.ReservedState.GetPoolerId(), ss.Target)
		if err != nil {
			sc.logger.ErrorContext(ctx, "release: pooler lookup failed",
				"target", ss.Target, "error", err)
			errs = append(errs, err)
			updates = append(updates, shardUpdate{target: ss.Target, clear: true})
			if lostOnError != 0 {
				lost, lostCause = lost|lostOnError, err
			}
			continue
		}

		reservedState, err := qs.ReleaseReservedConnection(ctx, ss.Target, eo, keepStickyReservations)
		if err != nil {
			sc.logger.ErrorContext(ctx, "release: RPC failed",
				"target", ss.Target,
				"reserved_conn_id", ss.ReservedState.GetReservedConnectionId(),
				"error", err)
			errs = append(errs, err)
			updates = append(updates, shardUpdate{target: ss.Target, clear: true})
			if lostOnError != 0 {
				lost, lostCause = lost|lostOnError, err
			}
			continue
		}

		if reservedState.GetReservedConnectionId() == 0 {
			updates = append(updates, shardUpdate{target: ss.Target, clear: true})
		} else {
			// A sticky reason kept the connection reserved — track the
			// authoritative state instead of clearing it.
			updates = append(updates, shardUpdate{target: ss.Target, reservedState: reservedState})
		}
	}

	for _, u := range updates {
		if u.clear {
			state.ClearReservedConnection(u.target)
		} else {
			state.SetReservedConnection(u.target, u.reservedState)
		}
	}

	if lost != 0 {
		return sc.sessionStateLostError(ctx, conn, lost, lostCause)
	}
	return errors.Join(errs...)
}

// endAction records shard-level metrics and span status for both success and
// error outcomes. Designed to be called via defer with a pointer to the named
// error return.
func (sc *ScatterConn) endAction(ctx context.Context, span trace.Span, start time.Time, dbNamespace, tableGroup, shard string, err *error) {
	duration := time.Since(start).Seconds()
	if *err != nil {
		sqlstate := mterrors.ExtractSQLSTATE(*err)
		span.RecordError(*err)
		span.SetStatus(codes.Error, (*err).Error())
		if sqlstate != "" {
			span.SetAttributes(attribute.String("db.response.status_code", sqlstate))
		}
		sc.metrics.executeDuration.Record(ctx, duration, dbNamespace, tableGroup, shard, ScatterStatusError)
		// TODO: Consider filtering out client-caused errors (e.g. unique constraint violations)
		// from the counter to avoid inflating error rates. We currently count all errors and
		// rely on the error.type label for dashboard filtering. Revisit if counters get noisy.
		sc.metrics.executeErrors.Add(ctx, tableGroup, shard, sqlstate)
		return
	}
	sc.metrics.executeDuration.Record(ctx, duration, dbNamespace, tableGroup, shard, ScatterStatusOK)
}

// Ensure ScatterConn implements engine.IExecute interface.
// This will be checked at compile time.
var _ engine.IExecute = (*ScatterConn)(nil)
