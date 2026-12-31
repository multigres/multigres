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

package reserved

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/connstate"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
)

// ReleaseCleanup runs just before a clean reserved backend is returned to the
// regular pool. Returning false means the backend must not be recycled as clean
// and should be tainted/closed instead.
type ReleaseCleanup func(*regular.Conn) bool

// Conn wraps a regular connection with transaction/reservation state.
// It provides a unique ID for client-side tracking across requests.
//
// Key features:
//   - Unique ConnID for resuming sessions across requests
//   - Transaction state tracking (BEGIN, COMMIT, ROLLBACK)
//   - Portal reservation for partial Execute operations
//   - Timeout enforcement for reserved connections
type Conn struct {
	// pooled is the underlying pooled regular connection.
	pooled regular.PooledConn

	// connID is the unique identifier for this reservation.
	// Clients use this to resume their session across requests.
	// Exposed via the ConnID() accessor.
	connID int64

	// pool is a back-reference to the owning pool.
	// Used for Release operations.
	pool *Pool

	// reservedProps tracks why the connection is reserved.
	reservedProps *ReservationProperties

	// releaseCleanups run before clean release recycles the backend.
	releaseCleanups []ReleaseCleanup

	// inactivityTimeout is the maximum duration the connection can stay idle
	// (no operation running on it) before expiring. A value of 0 means no
	// timeout.
	inactivityTimeout time.Duration

	// expiryNanos stores the expiry time as Unix nanoseconds for atomic access.
	// It only matters while the connection is idle (inUse is false).
	expiryNanos atomic.Int64

	// inUse is the connection's exclusive lock: true while an operation holds
	// the connection. Pool.NewConn and a successful Pool.Get take it, and the
	// done function they return gives it back, so at most one operation runs
	// on the connection at a time and a second one waits in Pool.Get. The idle
	// killer leaves the connection alone while it is held, so the inactivity
	// timeout measures the time between operations and never the length of
	// one. Guarded by pool.mu.
	inUse bool

	// freed is closed to wake the lookups parked in Pool.Get: when the lock is
	// given back, and when the connection leaves the pool, so that they find
	// it gone. Nil while nothing has parked since it was last closed. Guarded
	// by pool.mu.
	freed chan struct{}

	// inUseSince is when the current operation took the lock. Zero while idle.
	// Guarded by pool.mu.
	inUseSince time.Time

	// longUseWarned records that the current operation has already been
	// reported as long (see Pool.WarnLongInUse), so that it is reported once.
	// Cleared when the connection goes idle. Guarded by pool.mu.
	longUseWarned bool

	// noDone records that whoever created the connection keeps it in use
	// until it releases it and never calls a done function (see WithoutDone):
	// the pubsub LISTEN connection, an internal transaction, a logical
	// replication tunnel. Set at creation and never changed.
	noDone bool

	// killed records that a kill found an operation holding the connection
	// and left the release to it: Pool.endUse releases the connection when
	// the operation calls its done function. Guarded by pool.mu.
	killed bool

	// released indicates whether this connection has been released.
	released atomic.Bool

	// closeOnRelease marks this backend as no longer safe to hand to another
	// logical session: at release it is closed rather than recycled into the
	// pool. It is one-way — nothing clears it — because the conditions that
	// set it are ones no cleanup statement can reliably undo.
	//
	// Temporary-object access is currently the only thing that sets it (via
	// MarkTempTainted), and it is set only after a temp-reason statement
	// SUCCEEDS: a rejected statement leaves no temp objects behind (an aborted
	// creating transaction rolls back even the namespace instantiation), so it
	// must not cost the backend its life. That case is also why the flag is
	// one-way — DISCARD TEMP drops the objects but cannot unfreeze
	// temp_buffers. Other reasons to retire a backend can set it the same way.
	closeOnRelease atomic.Bool

	// txnStartTime is when the current transaction began. Set by the begin
	// paths (BeginWithQuery / SnapshotTxnState), cleared when the transaction is
	// concluded by Commit/Rollback. Used to compute mg.pooler.txn.duration.
	// Zero when no transaction is active.
	txnStartTime time.Time
}

// recordTxnOutcome reports a concluded transaction to the pool's metrics with
// its lifetime, then clears the start time. No-op when the connection has no
// owning pool (e.g. unit-test fixtures).
func (c *Conn) recordTxnOutcome(ctx context.Context, outcome string) {
	if c.pool == nil {
		return
	}
	var d time.Duration
	if !c.txnStartTime.IsZero() {
		d = time.Since(c.txnStartTime)
	}
	c.pool.txnMetrics.record(ctx, outcome, d)
	c.txnStartTime = time.Time{}
}

// newConn creates a new reserved connection.
func newConn(pooled regular.PooledConn, connID int64, pool *Pool, releaseCleanups []ReleaseCleanup) *Conn {
	return &Conn{
		pooled:          pooled,
		connID:          connID,
		pool:            pool,
		releaseCleanups: append([]ReleaseCleanup(nil), releaseCleanups...),
	}
}

// ConnID returns the unique identifier for this reservation.
func (c *Conn) ConnID() int64 {
	return c.connID
}

// Conn returns the underlying regular connection.
func (c *Conn) Conn() *regular.Conn {
	return c.pooled.Conn
}

// ResetAllSettings discards all session state on the underlying backend
// (RESET ROLE / SESSION AUTHORIZATION / ALL), returning it to a clean state.
func (c *Conn) ResetAllSettings(ctx context.Context) error {
	return c.pooled.Conn.ResetAllSettings(ctx)
}

// TxnStatus returns the underlying PG protocol transaction status from the
// most recent ReadyForQuery message.
func (c *Conn) TxnStatus() protocol.TransactionStatus {
	return c.pooled.Conn.TxnStatus()
}

// State returns the connection's state.
func (c *Conn) State() *connstate.ConnectionState {
	return c.pooled.Conn.State()
}

// --- Transaction lifecycle ---

// Begin starts a transaction on this connection with a plain "BEGIN".
func (c *Conn) Begin(ctx context.Context) error {
	return c.BeginWithQuery(ctx, "BEGIN")
}

// BeginWithQuery starts a transaction using the provided query string.
// This allows preserving transaction options like isolation level and access mode
// (e.g., "BEGIN ISOLATION LEVEL SERIALIZABLE" or "START TRANSACTION READ ONLY").
func (c *Conn) BeginWithQuery(ctx context.Context, beginQuery string) error {
	if c.IsInTransaction() {
		return errors.New("transaction already in progress")
	}

	_, err := c.pooled.Conn.Query(ctx, beginQuery)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	c.txnStartTime = time.Now()

	c.AddReservationReason(protoutil.ReasonTransaction)
	return nil
}

// SnapshotTxnState records the transaction start time. Transaction-start paths
// that run BEGIN outside BeginWithQuery (COPY initiation and transaction starts
// on fresh reserved connections run BEGIN on the raw *regular.Conn inside a
// connection-acquisition validate callback, then add the transaction reason
// manually) call this so mg.pooler.txn.duration is measured from the real
// BEGIN. Session-state bookkeeping needs no snapshot: the gateway's map is
// authoritative and is re-stamped onto the connection at release.
func (c *Conn) SnapshotTxnState() {
	c.txnStartTime = time.Now()
}

// IsRecoverableSQLError reports whether err is a normal (non-fatal) SQL-level
// error that PostgreSQL itself sent as an ErrorResponse, as opposed to an
// error where we have no proof PG ever replied at all — a context
// cancellation or deadline surfaces as a plain context error, not a
// *mterrors.PgDiagnostic, since the caller gave up waiting rather than PG
// answering. Only when this is true can COMMIT/ROLLBACK's failure-path
// bookkeeping trust that PostgreSQL's own transaction semantics already
// resolved the transaction and the backend connection is still healthy;
// anything else — including the indeterminate case where we can't prove
// PG ever replied — must be treated the same as a confirmed-dead connection
// and fall back to the release/taint behavior. Exported so callers outside
// this package (e.g. the executor's post-ConcludeTransaction-error decision
// of whether to keep trusting the connection) can apply the identical
// predicate instead of only checking mterrors.IsConnectionDead, which
// otherwise misses the indeterminate case.
func IsRecoverableSQLError(err error) bool {
	var diag *mterrors.PgDiagnostic
	return errors.As(err, &diag) && !mterrors.IsConnectionDead(err)
}

// markTransactionRolledBack applies the bookkeeping PostgreSQL's ROLLBACK
// semantics guarantee: the transaction reservation reason no longer applies.
// Session-state reversion needs no pooler-side action — the gateway's savepoint
// frames revert its authoritative map, which is re-stamped onto the connection
// at release. Used both by RollbackResult's success path and by the
// confirmed-clean failure paths of CommitResult/CommitAndChainResult/
// RollbackResult/RollbackAndChainResult, where PostgreSQL treats the failure
// (e.g. a COMMIT that hits a deferred constraint, or a ROLLBACK that itself
// errors cleanly) exactly like a successful ROLLBACK.
func (c *Conn) markTransactionRolledBack(ctx context.Context) {
	c.recordTxnOutcome(ctx, txnOutcomeRollback)
	c.RemoveReservationReason(protoutil.ReasonTransaction)
}

// Commit commits the current transaction.
func (c *Conn) Commit(ctx context.Context) error {
	_, err := c.CommitResult(ctx)
	return err
}

// CommitResult commits the current transaction and returns PostgreSQL's
// CommandComplete result, including any NoticeResponse diagnostics emitted while
// committing deferred work (for example deferred constraint triggers). Callers
// that forward a COMMIT result to the client should use this variant so notice
// ordering matches the backend.
func (c *Conn) CommitResult(ctx context.Context) (*sqltypes.Result, error) {
	if !c.IsInTransaction() {
		return nil, errors.New("no active transaction")
	}

	results, err := c.pooled.Conn.Query(ctx, "COMMIT")
	if err != nil {
		if IsRecoverableSQLError(err) {
			// PostgreSQL treats a COMMIT that fails on a deferred constraint
			// check exactly like ROLLBACK: the transaction is cleanly rolled
			// back and the session returns to idle on a still-healthy
			// connection. Mirror RollbackResult's bookkeeping so the
			// reservation bitmask and cached connstate agree with what
			// PostgreSQL actually did, instead of leaving the transaction
			// reason set and connstate stale.
			c.markTransactionRolledBack(ctx)
		}
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}

	c.recordTxnOutcome(ctx, txnOutcomeCommit)
	c.RemoveReservationReason(protoutil.ReasonTransaction)
	return firstTxnResult(results, "COMMIT"), nil
}

// CommitAndChain commits the current transaction and immediately starts the
// next transaction on the same backend, inheriting PostgreSQL's transaction
// characteristics (isolation level, read-only flag, deferrable flag). The
// transaction reservation remains active.
func (c *Conn) CommitAndChain(ctx context.Context) error {
	_, err := c.CommitAndChainResult(ctx)
	return err
}

// CommitAndChainResult commits the current transaction, starts the next one,
// and returns PostgreSQL's CommandComplete result including notices.
func (c *Conn) CommitAndChainResult(ctx context.Context) (*sqltypes.Result, error) {
	if !c.IsInTransaction() {
		return nil, errors.New("no active transaction")
	}

	results, err := c.pooled.Conn.Query(ctx, "COMMIT AND CHAIN")
	if err != nil {
		if IsRecoverableSQLError(err) {
			// A COMMIT AND CHAIN that fails on a deferred constraint check
			// behaves like plain ROLLBACK — PostgreSQL does not start the
			// chained transaction when the commit itself fails. Mirror
			// RollbackResult's bookkeeping, same as CommitResult above.
			c.markTransactionRolledBack(ctx)
		}
		return nil, fmt.Errorf("failed to commit transaction and chain: %w", err)
	}

	// The committed changes are durable and PostgreSQL is already inside the
	// chained transaction.
	c.AddReservationReason(protoutil.ReasonTransaction)
	return firstTxnResult(results, "COMMIT"), nil
}

// Rollback rolls back the current transaction.
func (c *Conn) Rollback(ctx context.Context) error {
	_, err := c.RollbackResult(ctx)
	return err
}

// RollbackResult rolls back the current transaction and returns PostgreSQL's
// CommandComplete result, including notices. A rollback with no active
// transaction remains a no-op and returns a synthetic ROLLBACK tag.
func (c *Conn) RollbackResult(ctx context.Context) (*sqltypes.Result, error) {
	if !c.IsInTransaction() {
		// No active transaction, but that's okay for rollback.
		return &sqltypes.Result{CommandTag: "ROLLBACK"}, nil
	}

	results, err := c.pooled.Conn.Query(ctx, "ROLLBACK")
	if err != nil {
		if IsRecoverableSQLError(err) {
			// A clean SQL-level error on ROLLBACK still leaves PostgreSQL
			// having processed the command and reached idle — mirror the
			// same bookkeeping as the success path below so the reservation
			// bitmask and cached connstate don't go stale with a transaction
			// reason that PostgreSQL itself already cleared. Without this,
			// RemainingReasons() never reaches 0 for a ROLLBACK that errors
			// this way, and concludeTransactionError can never release the
			// connection even though nothing else holds it reserved.
			c.markTransactionRolledBack(ctx)
		}
		return nil, fmt.Errorf("failed to rollback transaction: %w", err)
	}

	c.markTransactionRolledBack(ctx)
	return firstTxnResult(results, "ROLLBACK"), nil
}

func firstTxnResult(results []*sqltypes.Result, fallbackTag string) *sqltypes.Result {
	if len(results) == 0 || results[0] == nil {
		return &sqltypes.Result{CommandTag: fallbackTag}
	}
	if results[0].CommandTag == "" {
		clone := *results[0]
		clone.CommandTag = fallbackTag
		return &clone
	}
	return results[0]
}

// RollbackAndChain rolls back the current transaction and immediately starts
// the next transaction on the same backend, inheriting PostgreSQL's transaction
// characteristics. The transaction reservation remains active.
func (c *Conn) RollbackAndChain(ctx context.Context) error {
	_, err := c.RollbackAndChainResult(ctx)
	return err
}

// RollbackAndChainResult rolls back the current transaction, starts the next
// one, and returns PostgreSQL's CommandComplete result including notices.
func (c *Conn) RollbackAndChainResult(ctx context.Context) (*sqltypes.Result, error) {
	if !c.IsInTransaction() {
		return nil, errors.New("no active transaction")
	}

	results, err := c.pooled.Conn.Query(ctx, "ROLLBACK AND CHAIN")
	if err != nil {
		if IsRecoverableSQLError(err) {
			// A ROLLBACK AND CHAIN that fails cleanly behaves like plain
			// ROLLBACK — PostgreSQL does not start the chained transaction
			// when the rollback itself fails. Mirror RollbackResult's
			// bookkeeping, same as above.
			c.markTransactionRolledBack(ctx)
		}
		return nil, fmt.Errorf("failed to rollback transaction and chain: %w", err)
	}

	c.AddReservationReason(protoutil.ReasonTransaction)
	return firstTxnResult(results, "ROLLBACK"), nil
}

// IsInTransaction returns true if there's an active transaction.
//
// The kill paths call it without holding the connection's lock, while the
// operation that holds it may be changing the reasons, so the pointer is
// loaded once: the answer may be stale there, but it cannot dereference nil.
func (c *Conn) IsInTransaction() bool {
	props := c.reservedProps
	return props != nil && props.IsForTransaction()
}

// --- Portal reservations ---

// ReserveForPortal marks the connection as reserved for a portal.
// This is used when Execute returns suspended (portal not fully consumed).
// Multiple portals can be reserved on the same connection.
// Preserves any existing reservation reasons (e.g., transaction).
func (c *Conn) ReserveForPortal(portalName string) {
	c.AddReservationReason(protoutil.ReasonPortal)
	c.reservedProps.AddPortal(portalName)
}

// ReleasePortal removes a specific portal from the reservation.
// If no portals remain, the portal reason is removed from the bitmask.
// Returns true if all reservation reasons are gone (connection should be released).
func (c *Conn) ReleasePortal(portalName string) bool {
	if c.reservedProps == nil {
		return false
	}
	c.reservedProps.RemovePortal(portalName)
	if !c.reservedProps.HasPortals() {
		return c.RemoveReservationReason(protoutil.ReasonPortal)
	}
	return false
}

// ReleaseAllPortals clears all portal reservations.
// Removes the portal reason from the bitmask but preserves other reasons.
func (c *Conn) ReleaseAllPortals() {
	if c.reservedProps == nil {
		return
	}
	c.reservedProps.Portals = nil
	c.RemoveReservationReason(protoutil.ReasonPortal)
}

// IsReservedForPortal returns true if reserved for any portal.
func (c *Conn) IsReservedForPortal() bool {
	return c.reservedProps != nil && c.reservedProps.IsForPortal()
}

// HasPortal returns true if the specified portal is reserved on this connection.
func (c *Conn) HasPortal(portalName string) bool {
	return c.reservedProps != nil && c.reservedProps.HasPortal(portalName)
}

// ReservedProps returns the reservation properties.
func (c *Conn) ReservedProps() *ReservationProperties {
	return c.reservedProps
}

// --- Reason management ---

// AddReservationReason adds a reason to the reservation bitmask.
// Creates reservedProps if needed (sets StartTime to now).
//
// Deliberately does NOT set closeOnRelease for the temp reason: reasons are
// applied before the statement runs and unwound by the executor when
// PostgreSQL rejects it — the taint is applied separately by MarkTempTainted
// on the success path.
//
// The unsafe-connection reason IS tainted here, unconditionally: such a
// connection may change backend session state the gateway does not track, so
// once used this way the backend is forever suspect — the gateway's settings
// label can no longer describe it and recycling would leak that state. Unlike
// temp this is set at add time (not success), because the connection is unsafe
// for its whole life and even a failed statement may have changed untracked
// state.
func (c *Conn) AddReservationReason(reason uint32) {
	if c.reservedProps == nil {
		c.reservedProps = NewReservationProperties(reason)
	} else {
		c.reservedProps.AddReason(reason)
	}
	if reason&protoutil.ReasonUnsafeConnection != 0 {
		c.closeOnRelease.Store(true)
	}
}

// MarkTempTainted records that a temp-reason statement succeeded on this
// backend, so it must be closed (not recycled) at release. Called by the
// executor after PostgreSQL accepts the statement — never on the add-reasons
// path, where a subsequent rejection would leave a needless taint. Idempotent
// and one-way: a later failed temp statement (e.g. duplicate name, which
// implies this backend already holds the temp table) must not clear it, and
// neither does DISCARD TEMP, which cannot unfreeze temp_buffers.
//
// A FAILED temp statement can also freeze temp_buffers (the local-buffer
// latch is not transactional), but that recycled residue is deliberately not
// tainted here — it is repaired lazily, only when it actually bites, by the
// pool's checkout-time recovery (connpool.applySettingsWithReconnect and the
// regular pool's StatelessQueryStreaming, both keyed on
// mterrors.IsTempBuffersFreeze). Tainting on failure would instead close a
// healthy backend for every rejected temp statement, mostly unfrozen ones.
func (c *Conn) MarkTempTainted() {
	c.closeOnRelease.Store(true)
}

// MarkTempDiscardedInTransaction records that DISCARD TEMP ran in the open
// transaction, so the temp table reservation must be settled against the
// backend when the transaction concludes (see TakeTempDiscardedInTransaction).
func (c *Conn) MarkTempDiscardedInTransaction() {
	if c.reservedProps != nil {
		c.reservedProps.TempDiscardedInTxn = true
	}
}

// TakeTempDiscardedInTransaction reports whether DISCARD TEMP ran in the
// transaction that just concluded, and clears the mark.
func (c *Conn) TakeTempDiscardedInTransaction() bool {
	if c.reservedProps == nil || !c.reservedProps.TempDiscardedInTxn {
		return false
	}
	c.reservedProps.TempDiscardedInTxn = false
	return true
}

// RemoveReservationReason removes a reason from the reservation bitmask.
// If all reasons are removed, clears reservedProps.
// Returns true if all reservation reasons are gone (connection should be released).
func (c *Conn) RemoveReservationReason(reason uint32) bool {
	if c.reservedProps == nil {
		return true
	}
	c.reservedProps.RemoveReason(reason)
	if c.reservedProps.IsEmpty() {
		c.reservedProps = nil
		return true
	}
	return false
}

// RemainingReasons returns the current reasons bitmask, or 0 if not reserved.
// It loads the pointer once, like IsInTransaction.
func (c *Conn) RemainingReasons() uint32 {
	props := c.reservedProps
	if props == nil {
		return 0
	}
	return props.Reasons
}

// --- Timeout ---

// SetInactivityTimeout sets the inactivity timeout and resets the expiry time.
func (c *Conn) SetInactivityTimeout(timeout time.Duration) {
	c.inactivityTimeout = timeout
	c.ResetExpiryTime()
}

// ResetExpiryTime resets the expiry time based on the inactivity timeout.
// Called when the connection becomes idle, to start its timeout afresh.
func (c *Conn) ResetExpiryTime() {
	if c.inactivityTimeout > 0 {
		c.expiryNanos.Store(time.Now().Add(c.inactivityTimeout).UnixNano())
	}
}

// IsTimedOut returns true if the inactivity timeout has passed since the
// expiry time was last reset. It looks at the clock alone: the pool also
// requires that no operation holds the connection before it treats the
// connection as timed out (see Conn.reapable).
func (c *Conn) IsTimedOut() bool {
	if c.inactivityTimeout <= 0 {
		return false
	}
	return time.Now().UnixNano() > c.expiryNanos.Load()
}

// idleDuration returns how long the connection has been idle: the time since
// its expiry was last reset. Meaningful only for a connection that has an
// inactivity timeout and no operation running.
func (c *Conn) idleDuration() time.Duration {
	idleSince := time.Unix(0, c.expiryNanos.Load()).Add(-c.inactivityTimeout)
	return time.Since(idleSince)
}

// reapable reports whether the idle killer may reap the connection: no
// operation holds it and its inactivity timeout has passed. A lookup waiting
// for the lock needs no protection here: it only waits while the connection
// is held, and giving the lock back starts the timeout afresh. The caller
// holds pool.mu.
func (c *Conn) reapable() bool {
	return !c.inUse && c.IsTimedOut()
}

// wakeWaiters wakes every lookup parked in Pool.Get for this connection. Each
// looks the connection up again, and waits again if it is still in use. The
// caller holds pool.mu.
func (c *Conn) wakeWaiters() {
	if c.freed != nil {
		close(c.freed)
		c.freed = nil
	}
}

// InactivityTimeout returns the inactivity timeout duration.
func (c *Conn) InactivityTimeout() time.Duration {
	return c.inactivityTimeout
}

// heldForLife reports whether the connection has opted out of the inactivity
// timeout. Such a connection is kept by one holder for as long as it exists
// and is in use all that time by design: the pubsub LISTEN connection and
// logical-replication tunnels. How long it has been in use says nothing about
// whether something is stuck, so it is left out of the long-use accounting.
func (c *Conn) heldForLife() bool {
	return c.inactivityTimeout <= 0
}

// --- Lifecycle ---

// Release releases this connection back to the pool.
func (c *Conn) Release(reason ReleaseReason, gatewaySessionSettings map[string]string) {
	if !c.released.CompareAndSwap(false, true) {
		return // Already released.
	}

	if c.pool != nil {
		c.pool.release(c, reason, gatewaySessionSettings, c.releaseCleanups)
	}
}

// IsReleased returns true if the connection has been released.
func (c *Conn) IsReleased() bool {
	return c.released.Load()
}

// Kill cancels the current operation on this connection.
func (c *Conn) Kill(ctx context.Context) error {
	return c.pooled.Conn.Kill(ctx)
}

// IsClosed returns true if the underlying connection is closed.
func (c *Conn) IsClosed() bool {
	return c.pooled.Conn.IsClosed()
}

// --- Backend info ---

// ProcessID returns the backend process ID.
func (c *Conn) ProcessID() uint32 {
	return c.pooled.Conn.ProcessID()
}

// SecretKey returns the backend secret key.
func (c *Conn) SecretKey() uint32 {
	return c.pooled.Conn.SecretKey()
}

// --- Query execution ---

// Query executes a simple query and returns all results.
func (c *Conn) Query(ctx context.Context, sql string) ([]*sqltypes.Result, error) {
	return c.pooled.Conn.Query(ctx, sql)
}

// QueryStreaming executes a query with streaming results via callback.
func (c *Conn) QueryStreaming(ctx context.Context, sql string, callback func(context.Context, *sqltypes.Result) error) error {
	return c.pooled.Conn.QueryStreaming(ctx, sql, callback)
}

// --- Extended query protocol ---

// Parse sends a Parse message to prepare a statement.
func (c *Conn) Parse(ctx context.Context, name, queryStr string, paramTypes []uint32) error {
	return c.pooled.Conn.Parse(ctx, name, queryStr, paramTypes)
}

// BindAndExecute binds parameters and executes atomically.
// Returns true if the execution completed (CommandComplete), false if suspended (PortalSuspended).
func (c *Conn) BindAndExecute(ctx context.Context, portalName, stmtName string, params [][]byte, paramFormats, resultFormats []int16, maxRows int32, callback func(ctx context.Context, result *sqltypes.Result) error) (completed bool, err error) {
	return c.pooled.Conn.BindAndExecute(ctx, portalName, stmtName, params, paramFormats, resultFormats, maxRows, callback)
}

// BindAndDescribe binds parameters and describes the resulting portal.
func (c *Conn) BindAndDescribe(ctx context.Context, stmtName string, params [][]byte, paramFormats, resultFormats []int16) (*query.StatementDescription, error) {
	return c.pooled.Conn.BindAndDescribe(ctx, stmtName, params, paramFormats, resultFormats)
}

// BindDescribeAndExecute fuses Bind+Describe(P)+Execute+Sync into a single
// backend round trip.
func (c *Conn) BindDescribeAndExecute(ctx context.Context, portalName, stmtName string, params [][]byte, paramFormats, resultFormats []int16, maxRows int32, callback func(ctx context.Context, result *sqltypes.Result) error) (bool, error) {
	return c.pooled.Conn.BindDescribeAndExecute(ctx, portalName, stmtName, params, paramFormats, resultFormats, maxRows, callback)
}

// DescribePrepared describes a prepared statement.
func (c *Conn) DescribePrepared(ctx context.Context, name string) (*query.StatementDescription, error) {
	return c.pooled.Conn.DescribePrepared(ctx, name)
}

// CloseStatement closes a prepared statement.
func (c *Conn) CloseStatement(ctx context.Context, name string) error {
	return c.pooled.Conn.CloseStatement(ctx, name)
}

// ClosePortal closes a portal.
func (c *Conn) ClosePortal(ctx context.Context, name string) error {
	return c.pooled.Conn.ClosePortal(ctx, name)
}

// Sync sends a Sync message to synchronize the extended query protocol.
func (c *Conn) Sync(ctx context.Context) error {
	return c.pooled.Conn.Sync(ctx)
}

// PrepareAndExecute is a convenience method that prepares and executes in one round trip.
// name is the statement/portal name (use "" for unnamed, which is cleared after Sync).
func (c *Conn) PrepareAndExecute(ctx context.Context, name, queryStr string, params [][]byte, callback func(ctx context.Context, result *sqltypes.Result) error) error {
	return c.pooled.Conn.PrepareAndExecute(ctx, name, queryStr, params, callback)
}

// QueryArgs executes a parameterized query using the extended query protocol.
// This is a convenience method that accepts Go values as arguments and converts
// them to the appropriate text format for PostgreSQL.
func (c *Conn) QueryArgs(ctx context.Context, queryStr string, args ...any) ([]*sqltypes.Result, error) {
	return c.pooled.Conn.QueryArgs(ctx, queryStr, args...)
}

// Execute continues execution of a previously bound portal.
// This is used to fetch more rows from a portal that was executed with maxRows > 0
// and returned PortalSuspended.
// Returns true if the portal completed (CommandComplete), false if suspended (PortalSuspended).
func (c *Conn) Execute(ctx context.Context, portalName string, maxRows int32, callback func(ctx context.Context, result *sqltypes.Result) error) (completed bool, err error) {
	return c.pooled.Conn.Execute(ctx, portalName, maxRows, callback)
}

// --- LISTEN/NOTIFY operations ---

// SendQuery writes a simple query message without reading the response.
// Used for LISTEN/UNLISTEN commands in the split read/write pattern.
func (c *Conn) SendQuery(sql string) error {
	return c.pooled.Conn.RawConn().SendQuery(sql)
}

// ReadRawMessage reads the next raw PostgreSQL protocol message.
// Returns the message type byte and body.
func (c *Conn) ReadRawMessage() (byte, []byte, error) {
	return c.pooled.Conn.RawConn().ReadRawMessage()
}

// ParseNotification parses a NotificationResponse message body.
func (c *Conn) ParseNotification(body []byte) (*sqltypes.Notification, error) {
	return c.pooled.Conn.RawConn().ParseNotification(body)
}

// ParseErrorResponse parses an ErrorResponse message body into a
// *mterrors.PgDiagnostic, preserving the full diagnostic fields.
func (c *Conn) ParseErrorResponse(body []byte) error {
	return c.pooled.Conn.RawConn().ParseErrorResponse(body)
}
