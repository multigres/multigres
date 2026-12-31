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
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/services/multipooler/internal/connstate"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/admin"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// defaultLongUseWarnAfter is how long a reserved connection may stay in use
// before the pool warns about it, unless PoolConfig.LongUseWarnAfter says
// otherwise.
const defaultLongUseWarnAfter = 10 * time.Minute

// PoolConfig holds configuration for the reserved pool.
type PoolConfig struct {
	// InactivityTimeout is the maximum duration a reserved connection can stay
	// idle (no operation running on it) before being killed. Time spent running
	// an operation does not count: the timeout starts when the operation ends.
	// Zero or negative selects the default of 30s; the pool has no setting that
	// turns the timeout off (a single connection can opt out with
	// Conn.SetInactivityTimeout(0)).
	InactivityTimeout time.Duration

	// LongUseWarnAfter is how long a reserved connection may stay in use
	// before the pool logs a warning about it. Nothing is killed: an operation
	// is bounded by its request's cancellation, and this only makes a stuck
	// operation, or a caller that never ended its use, visible. Zero or
	// negative selects the default of 10 minutes.
	LongUseWarnAfter time.Duration

	// Logger for pool operations.
	Logger *slog.Logger

	// RegularPoolConfig is the configuration for the underlying regular pool.
	// The reserved pool creates and manages this pool internally.
	RegularPoolConfig *regular.PoolConfig

	// OnReserve is called after a new reserved connection is created (optional).
	OnReserve func()

	// OnRelease is called after a reserved connection is released or killed (optional).
	OnRelease func()

	// SettingsCache interns the gateway's authoritative session settings at
	// clean release so the backend re-enters the pool in the right settings
	// bucket.
	SettingsCache *connstate.SettingsCache
}

// Pool manages reserved connections with ID-based tracking.
// It wraps a regular connection pool and adds:
//   - Unique connection IDs for client-side tracking
//   - Transaction state management
//   - Portal reservation tracking
//   - In-use tracking, so a connection with an operation running is not idle
//   - Background killer for idle connections
type Pool struct {
	config *PoolConfig
	logger *slog.Logger

	// conns is the underlying pool of regular connections.
	conns *regular.Pool

	// mu protects active map and closed flag.
	mu sync.Mutex

	// active tracks reserved connections by their unique ID.
	active map[int64]*Conn

	// lastID generates unique connection IDs. Initialized with current Unix nanoseconds
	// to prevent ID collisions after multipooler restarts.
	lastID atomic.Int64

	// closed indicates whether the pool has been closed.
	closed bool

	// ctx is the pool's context, derived from the context passed to NewPool.
	// It is canceled when the pool is closed.
	ctx context.Context

	// cancel cancels the pool's context, signaling the background killer to stop.
	cancel context.CancelFunc

	// Metrics
	reserveCount    atomic.Int64
	releaseCount    atomic.Int64
	killCount       atomic.Int64
	timeoutCount    atomic.Int64
	txCommitCount   atomic.Int64
	txRollbackCount atomic.Int64
	overlapCount    atomic.Int64

	// txnMetrics publishes transaction outcomes (commit/rollback/abort) and
	// durations as OTel metrics.
	txnMetrics *txnMetrics

	// useMetrics publishes how often operations overlap on one reserved
	// connection as an OTel metric.
	useMetrics *useMetrics
}

// NewPool creates a new reserved connection pool.
// The pool creates and manages its own underlying regular connection pool.
// Starts a background goroutine to kill idle connections.
// The provided context is used to derive the pool's lifecycle context.
func NewPool(ctx context.Context, config *PoolConfig) *Pool {
	if config.InactivityTimeout <= 0 {
		config.InactivityTimeout = 30 * time.Second
	}
	if config.LongUseWarnAfter <= 0 {
		config.LongUseWarnAfter = defaultLongUseWarnAfter
	}
	logger := config.Logger
	if logger == nil {
		logger = slog.Default()
	}

	poolCtx, cancel := context.WithCancel(ctx)

	// Create the underlying regular pool.
	regularPool := regular.NewPool(ctx, config.RegularPoolConfig)
	regularPool.Open()

	p := &Pool{
		config:     config,
		logger:     logger,
		conns:      regularPool,
		active:     make(map[int64]*Conn),
		ctx:        poolCtx,
		cancel:     cancel,
		txnMetrics: newTxnMetrics(),
		useMetrics: newUseMetrics(),
	}

	// Initialize lastID with current Unix nanoseconds to prevent ID collisions
	// after multipooler restarts. Sequential IDs from this starting point
	// won't collide with IDs from previous pool instances.
	p.lastID.Store(time.Now().UnixNano())

	// Start background killer goroutine.
	// Ticker interval is 1/10th the idle timeout (like Vitess).
	interval := p.config.InactivityTimeout / 10
	go p.idleKiller(interval)

	return p
}

// idleKiller periodically scans for and kills idle connections that have
// timed out, and reports connections that have been in use for a long time.
func (p *Pool) idleKiller(interval time.Duration) {
	ctx := telemetry.WithTask(p.ctx, "reserved-idle-killer")
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.KillTimedOut(ctx)
			p.WarnLongInUse(ctx)
		}
	}
}

// NewConn acquires a new reserved connection.
// The connection is assigned a unique ID for client-side tracking.
// The connection is already authenticated as the pool's configured user.
//
// The connection is returned in use, as from Get, together with the done
// function that ends that use: the caller must call done when the operation the
// connection was created for has finished, or the idle killer will never reap
// it (see Get). A caller that keeps the connection to itself for the whole
// reservation (it holds the pointer and never has it looked up by ID) discards
// done and goes straight to Release: the connection then stays in use for its
// whole life.
//
// done is never nil: when NewConn fails it does nothing.
//
// If WithValidate is supplied, the callback runs against the freshly
// acquired *regular.Conn before the reserved connection is registered.
// On a connection error from validate (e.g. the pool handed back a socket
// that PostgreSQL has silently closed), the underlying connection is
// tainted and a replacement is fetched, up to constants.MaxConnPoolRetryAttempts total.
func (p *Pool) NewConn(ctx context.Context, settings *connstate.Settings, opts ...ReservedConnOption) (conn *Conn, done func(), err error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, noopDone, fmt.Errorf("reserved pool: %w", connpool.ErrPoolClosed)
	}
	p.mu.Unlock()

	o := reservedConnOpts{}
	for _, opt := range opts {
		opt(&o)
	}

	pooled, err := p.acquireValidated(ctx, settings, o.validate)
	if err != nil {
		return nil, noopDone, err
	}

	// Generate unique ID. Since lastID is initialized with Unix nanoseconds,
	// IDs won't collide with previous pool instances after restarts.
	connID := p.lastID.Add(1)

	// Create reserved connection.
	rc := newConn(pooled, connID, p, o.releaseCleanups)
	rc.SetInactivityTimeout(p.config.InactivityTimeout)
	// In use by the caller from the start: the statement that created the
	// reservation may run for longer than the inactivity timeout. Not yet
	// shared, so no lock is needed.
	rc.inUse = 1
	rc.inUseSince = time.Now()

	// Register in active map.
	p.mu.Lock()
	p.active[connID] = rc
	p.mu.Unlock()

	p.reserveCount.Add(1)
	if p.config.OnReserve != nil {
		p.config.OnReserve()
	}

	p.logger.DebugContext(ctx, "reserved connection created",
		"conn_id", connID,
		"process_id", rc.ProcessID())

	return rc, p.doneFunc(rc), nil
}

// acquireValidated borrows a regular connection from the underlying pool
// and, if validate is non-nil, runs it against the connection. A
// connection error from validate (stale socket exposed by the first
// user-issued write) triggers another attempt on a fresh socket, up to
// constants.MaxConnPoolRetryAttempts.
//
// Any non-nil error from validate — connection or otherwise — taints
// the pooled conn before returning or retrying. Validate hooks perform
// real state-modifying work on the conn (Parse, BEGIN, COPY initiation),
// so a failure in one of those steps may leave the conn in a partially
// modified state (e.g. BEGIN succeeded, then InitiateCopyFromStdin
// failed — the conn is now stuck in failed-transaction 'E' state).
// Recycling such a conn back to the pool would poison the next user;
// discarding it is the safe default and matches the pre-primitive
// behavior of every caller (Release(ReleaseError) on failure).
//
// Connection errors from GetWithSettings itself (stale socket exposed
// while applying SETs) are handled inside regular.Pool.GetWithSettings,
// which retries with the same regime; this layer does not double-retry.
func (p *Pool) acquireValidated(
	ctx context.Context,
	settings *connstate.Settings,
	validate func(context.Context, *regular.Conn) error,
) (regular.PooledConn, error) {
	if validate == nil {
		pooled, err := p.conns.GetWithSettings(ctx, settings)
		if err != nil {
			return nil, fmt.Errorf("failed to get connection: %w", err)
		}
		return pooled, nil
	}

	var lastErr error
	for attempt := 1; attempt <= constants.MaxConnPoolRetryAttempts; attempt++ {
		pooled, err := p.conns.GetWithSettings(ctx, settings)
		if err != nil {
			return nil, fmt.Errorf("failed to get connection: %w", err)
		}

		validateErr := validate(ctx, pooled.Conn)
		if validateErr == nil {
			return pooled, nil
		}

		// Any validate failure discards the conn. Taint nils out
		// pooled.pool, so the subsequent Recycle takes the pool==nil
		// branch and closes the orphaned socket immediately rather than
		// waiting on the idle killer.
		pooled.Taint()
		pooled.Recycle()

		if !mterrors.IsConnectionError(validateErr) {
			return nil, validateErr
		}
		lastErr = validateErr

		if attempt == constants.MaxConnPoolRetryAttempts {
			break
		}
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		backoffTimer := time.NewTimer(constants.ConnPoolRetryBackoff)
		select {
		case <-backoffTimer.C:
		case <-ctx.Done():
			backoffTimer.Stop()
			return nil, context.Cause(ctx)
		}
	}
	return nil, fmt.Errorf("reserved connection validate failed after %d attempts: %w", constants.MaxConnPoolRetryAttempts, lastErr)
}

// Get retrieves a reserved connection by ID and marks it in use. It returns the
// connection together with the done function that ends that use: the caller
// must call done, normally with defer, when its operation has finished. While
// a connection is in use the idle killer leaves it alone, however long the
// operation runs; when the last running operation is done, the inactivity
// timeout starts afresh.
//
// Every successful Get, and every NewConn, hands out its own done, which ends
// that one use and no other. Calling it again does nothing, so a second call
// cannot end an operation that another caller still has running. It is safe to
// call from any goroutine, and after the connection has been released, where
// it does nothing useful. The connection must not be used once done has been
// called: from then on the idle killer may reap it.
//
// Returns nil, false if the connection is not found, or if it is idle and has
// timed out: the idle killer is about to reap it. done is never nil: when no
// connection is returned it does nothing.
//
// In use is a count and not a lock, so a Get on a connection that already has
// an operation running succeeds, as it did before in-use tracking existed.
// The gateway sends one request at a time for a session, but its cleanup on
// client disconnect can arrive while a cancelled statement is still unwinding
// here, and refusing it would leave the reservation behind. Overlaps are
// counted in mg.pooler.reserved.overlapping_operations.
func (p *Pool) Get(connID int64) (conn *Conn, done func(), ok bool) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, noopDone, false
	}

	rc, ok := p.active[connID]
	if !ok {
		p.mu.Unlock()
		return nil, noopDone, false
	}

	// Only an idle connection can time out. One with an operation running has
	// an expiry left over from before that operation started.
	if rc.inUse == 0 && rc.IsTimedOut() {
		p.mu.Unlock()
		return nil, noopDone, false
	}

	overlap := rc.inUse > 0
	if !overlap {
		rc.inUseSince = time.Now()
	}
	rc.inUse++
	p.mu.Unlock()

	if overlap {
		p.overlapCount.Add(1)
		// p.ctx is the pool's lifecycle context, matching the pool's other OTel
		// calls; metric recording is synchronous and unaffected by cancellation.
		p.useMetrics.recordOverlap(p.ctx)
	}

	return rc, p.doneFunc(rc), true
}

// noopDone is the done function that NewConn and Get return when they return
// no connection. It lets a caller defer done before it has looked at the
// error.
func noopDone() {}

// doneFunc returns the done function for one use of rc: the one the caller has
// just been given by NewConn or Get. The first call ends that use; later calls
// do nothing, so that each use is taken off the count exactly once, however
// many times its done is called.
func (p *Pool) doneFunc(rc *Conn) func() {
	var ended atomic.Bool
	return func() {
		if ended.Swap(true) {
			return
		}
		p.endUse(rc)
	}
}

// endUse records that one operation on rc has finished. When the last one
// finishes, the inactivity timeout starts afresh: the connection has been idle
// since now, not since that operation looked it up.
//
// The count and the expiry change together under p.mu, so the idle killer
// never finds the connection idle while its expiry is still the one from
// before the operation started.
func (p *Pool) endUse(rc *Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if rc.inUse > 0 {
		rc.inUse--
	}
	if rc.inUse == 0 {
		rc.inUseSince = time.Time{}
		rc.longUseWarned = false
		rc.ResetExpiryTime()
	}
}

// CancelRunning asks PostgreSQL to cancel whatever is running on the reserved
// connection connID, and leaves the connection reserved. It reports whether
// the pool holds the connection and PostgreSQL accepted the signal.
//
// It neither marks the connection in use nor waits for the operation running
// on it: that operation is what the cancel interrupts, and it ends with
// PostgreSQL's own error. A backend that is running nothing ignores the
// signal, as it ignores a cancel request sent to PostgreSQL directly.
//
// The signal names a backend process, and a released backend goes to another
// session. So the cancel is counted on the connection while the connection is
// still in the active map, and release waits for that count before the backend
// goes back to the regular pool: once another session can have the backend, no
// cancel for this reservation is still on its way to it. A cancel that fails
// may still be on its way (PostgreSQL can run a query whose answer was not
// waited for), so it marks the backend to be closed at release instead of
// reused. p.mu is not held across the round trip to PostgreSQL.
func (p *Pool) CancelRunning(ctx context.Context, connID int64) (bool, error) {
	p.mu.Lock()
	rc, ok := p.active[connID]
	if !ok {
		p.mu.Unlock()
		return false, nil
	}
	rc.cancels.Add(1)
	p.mu.Unlock()
	defer rc.cancels.Done()

	ctx, cancel := context.WithTimeout(ctx, admin.DefaultCancelTimeout)
	defer cancel()
	signaled, err := rc.pooled.Conn.CancelBackend(ctx)
	if err != nil {
		rc.closeOnRelease.Store(true)
	}
	return signaled, err
}

// KillConnection kills a reserved connection by ID, whether or not an
// operation is running on it.
func (p *Pool) KillConnection(ctx context.Context, connID int64) error {
	p.mu.Lock()
	rc, ok := p.active[connID]
	if !ok {
		p.mu.Unlock()
		return fmt.Errorf("connection %d not found", connID)
	}
	delete(p.active, connID)
	p.mu.Unlock()

	processID := rc.ProcessID()
	p.killRemoved(ctx, rc, ReleaseKill)

	p.logger.InfoContext(ctx, "connection killed",
		"conn_id", connID,
		"process_id", processID)

	return nil
}

// killRemoved terminates the backend of rc and releases it with reason. The
// caller has already removed rc from the active map, so no Get can find it.
func (p *Pool) killRemoved(ctx context.Context, rc *Conn, reason ReleaseReason) {
	// Kill the backend process.
	if err := rc.Kill(ctx); err != nil {
		p.logger.WarnContext(ctx, "failed to kill connection",
			"conn_id", rc.ConnID(),
			"error", err)
	}

	// Taint the connection - it's dead after kill.
	rc.pooled.Taint()

	// Release handles OnRelease, Recycle, and metrics. The CAS inside
	// Release prevents double-release if an in-flight request also calls
	// Release after Kill causes it to fail.
	rc.Release(reason, nil)
}

// release is called when a reserved connection is released. Clean releases
// stamp the gateway's authoritative session settings onto the connection's
// state before the backend re-enters the regular pool — the gateway tracks
// every session mutation, so at release the backend's real session state
// equals that map and no reconciliation SQL is needed; reasons that prevent
// reuse taint/close instead. OnRelease is intentionally invoked after
// relabel/recycle so finalizing backends remain counted as lent.
func (p *Pool) release(rc *Conn, reason ReleaseReason, gatewaySessionSettings map[string]string, cleanups []ReleaseCleanup) {
	p.mu.Lock()
	delete(p.active, rc.ConnID())
	p.mu.Unlock()

	// No new cancel can find the connection now. Wait for those already on
	// their way to PostgreSQL (see CancelRunning) before anything else runs on
	// the backend: the cleanups below, and then another session.
	rc.cancels.Wait()

	p.releaseCount.Add(1)

	// A connection still flagged in-transaction here was never concluded by a
	// successful Commit/Rollback (both remove the transaction reason), so it
	// ended via error/timeout/kill — count it as an abort. This single check
	// covers every scattered ReleaseError path without instrumenting each.
	if rc.IsInTransaction() {
		var d time.Duration
		if !rc.txnStartTime.IsZero() {
			d = time.Since(rc.txnStartTime)
		}
		// p.ctx is the pool's lifecycle context, matching the pool's other OTel
		// calls; metric recording is synchronous and unaffected by cancellation.
		p.txnMetrics.record(p.ctx, txnOutcomeAbort, d)
	}

	// Update metrics based on reason.
	switch reason {
	case ReleaseCommit:
		p.txCommitCount.Add(1)
	case ReleaseRollback:
		p.txRollbackCount.Add(1)
	case ReleaseTimeout:
		p.timeoutCount.Add(1)
	case ReleaseKill:
		p.killCount.Add(1)
	}

	// Uncertain-state releases must never be reused. closeOnRelease is checked
	// here rather than by rewriting the caller's reason so the metrics switch
	// and the debug log keep the true release reason.
	if reason.preventsReuse() || rc.closeOnRelease.Load() {
		rc.pooled.Taint()
	} else if !p.runReleaseCleanups(rc, reason, cleanups) {
		rc.pooled.Taint()
	} else if status := rc.pooled.Conn.TxnStatus(); status != protocol.TxnStatusIdle {
		// Every clean release follows a transaction that ended, so the backend
		// reports idle. One that does not is still inside a transaction,
		// whatever the caller concluded from the reply it got (an error on
		// COMMIT is not proof that the transaction is over): close it, so the
		// next session does not start inside that transaction.
		p.logger.Warn("reserved connection released inside a transaction; closing the backend",
			"conn_id", rc.ConnID(),
			"reason", reason.String(),
			"txn_status", string(status))
		rc.pooled.Taint()
	} else if p.config.SettingsCache == nil {
		// A clean release REQUIRES the relabel below: recycling with the stale
		// acquisition-time label would hand the backend's real session state
		// to the next same-bucket borrower. No cache means no relabel, so fail
		// closed and replace the connection — production wiring always
		// supplies the cache; only hand-built pools can reach this.
		rc.pooled.Taint()
	} else {
		// Clean release: the gateway's map is the truth of this backend's session
		// state. Intern it and relabel the connection so it re-enters the pool in
		// the right settings bucket with zero SQL. An empty map relabels to clean.
		rc.pooled.Conn.State().SetSettings(p.config.SettingsCache.GetOrCreate(gatewaySessionSettings))
	}

	// Return the underlying connection to the pool, or close/free capacity if it
	// was tainted above.
	rc.pooled.Recycle()

	// Skip the serving-drain counter for logical-replication tunnels, mirroring
	// the OnReserve skip at their creation: they are never counted, so the
	// counter stays balanced across every release path. A read-only streaming
	// walsender must not gate a not-serving transition.
	if p.config.OnRelease != nil &&
		!(rc.reservedProps != nil && protoutil.HasLogicalReplicationReason(rc.reservedProps.Reasons)) {
		p.config.OnRelease()
	}

	p.logger.Debug("reserved connection released",
		"conn_id", rc.ConnID(),
		"reason", reason.String())
}

func (p *Pool) runReleaseCleanups(rc *Conn, reason ReleaseReason, cleanups []ReleaseCleanup) bool {
	for _, cleanup := range cleanups {
		if cleanup == nil {
			continue
		}
		if !cleanup(rc.Conn()) {
			p.logger.Warn("reserved clean-release cleanup failed; tainting backend",
				"conn_id", rc.ConnID(),
				"reason", reason.String())
			return false
		}
	}
	return true
}

// Close closes all reserved connections, the underlying regular pool, and the pool itself.
func (p *Pool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true

	// Cancel the pool's context to stop the background killer.
	p.cancel()

	// Collect all connections to taint.
	conns := make([]*Conn, 0, len(p.active))
	for _, rc := range p.active {
		conns = append(conns, rc)
	}
	p.active = make(map[int64]*Conn)
	p.mu.Unlock()

	// Release every connection with an error reason, which taints it since it may be in an
	// inconsistent state, and closes it. That calls OnRelease for each, so a count of open
	// reservations reaches zero when the pool closes with some open, and a Release that a
	// handler may still make for the connection is a no-op.
	for _, rc := range conns {
		rc.Release(ReleaseError, nil)
	}

	// Close the underlying regular pool.
	p.conns.Close()

	p.logger.Info("reserved pool closed")
}

// Stats returns current pool statistics.
func (p *Pool) Stats() PoolStats {
	p.mu.Lock()
	active := len(p.active)
	now := time.Now()
	var inUse, heldForLife int
	var longestInUse time.Duration
	var replActive int
	// activeByReason is an overlapping breakdown: a connection holding several
	// reasons at once (e.g. transaction+portal) increments each of its reasons,
	// so the per-reason counts sum to more than Active. Keyed by the stable
	// reason label from protoutil.ReasonLabels.
	activeByReason := make(map[string]int)
	for _, rc := range p.active {
		if rc.inUse > 0 {
			inUse++
			if rc.heldForLife() {
				heldForLife++
			} else if d := now.Sub(rc.inUseSince); d > longestInUse {
				longestInUse = d
			}
		}
		if rc.reservedProps == nil {
			continue
		}
		if protoutil.HasLogicalReplicationReason(rc.reservedProps.Reasons) {
			replActive++
		}
		for _, r := range protoutil.ReasonLabels() {
			if protoutil.HasReason(rc.reservedProps.Reasons, r.Bit) {
				activeByReason[r.Name]++
			}
		}
	}
	p.mu.Unlock()

	return PoolStats{
		Active:                   active,
		InUse:                    inUse,
		HeldForLife:              heldForLife,
		LongestInUse:             longestInUse,
		LogicalReplicationActive: replActive,
		ActiveByReason:           activeByReason,
		ReserveCount:             p.reserveCount.Load(),
		ReleaseCount:             p.releaseCount.Load(),
		KillCount:                p.killCount.Load(),
		TimeoutCount:             p.timeoutCount.Load(),
		OverlapCount:             p.overlapCount.Load(),
		TxCommitCount:            p.txCommitCount.Load(),
		TxRollbackCount:          p.txRollbackCount.Load(),
		RegularPool:              p.conns.Stats(),
	}
}

// SetCapacity changes the pool's maximum capacity.
// If reducing capacity, may block waiting for borrowed connections to return.
func (p *Pool) SetCapacity(ctx context.Context, newcap int64) error {
	return p.conns.SetCapacity(ctx, newcap)
}

// Requested returns the number of currently requested connections (borrowed + waiters).
// Used for demand tracking in the rebalancer.
func (p *Pool) Requested() int64 {
	return p.conns.Requested()
}

// PeakRequestedAndReset returns the peak demand since the last reset and resets the peak.
// This captures burst demand that point-in-time sampling might miss.
func (p *Pool) PeakRequestedAndReset() int64 {
	return p.conns.PeakRequestedAndReset()
}

// WaitCount returns the total number of times a client had to wait for a connection.
func (p *Pool) WaitCount() int64 {
	return p.conns.WaitCount()
}

// WaitTime returns the total time clients spent waiting for a connection.
func (p *Pool) WaitTime() time.Duration {
	return p.conns.WaitTime()
}

// GetCount returns the total number of Get() calls (connections borrowed).
func (p *Pool) GetCount() int64 {
	return p.conns.GetCount()
}

// PoolStats contains pool statistics for reserved connections.
type PoolStats struct {
	// Active is the number of currently reserved connections.
	Active int

	// InUse is the number of active reserved conns that have an operation
	// running on them. Sub-count of Active; the rest are idle and subject to
	// the inactivity timeout.
	InUse int

	// HeldForLife is the number of reserved conns that are in use for as long
	// as they exist, by design: those that have opted out of the inactivity
	// timeout (the pubsub LISTEN connection, logical-replication tunnels).
	// Sub-count of InUse.
	HeldForLife int

	// LongestInUse is how long the reserved conn that has been in use the
	// longest has been in use without going idle, leaving out the HeldForLife
	// ones. Zero when none is in use. A value that only grows points at a
	// stuck operation, or at a caller that never called its done function.
	LongestInUse time.Duration

	// LogicalReplicationActive is the number of active reserved conns that
	// have ReasonLogicalReplication set. Sub-count of Active.
	LogicalReplicationActive int

	// ActiveByReason counts active reserved conns holding each reservation
	// reason, keyed by the stable reason label (protoutil.ReasonLabels). It is
	// an overlapping breakdown — a connection with multiple reasons is counted
	// under each — so the values sum to more than Active. Reasons with no active
	// connections are absent from the map.
	ActiveByReason map[string]int

	// ReserveCount is the total number of reservations.
	ReserveCount int64

	// ReleaseCount is the total number of releases.
	ReleaseCount int64

	// KillCount is the total number of connections killed for a reason other
	// than inactivity (a drain, or KillConnection).
	KillCount int64

	// TimeoutCount is the total number of connections the idle killer reaped
	// for exceeding the inactivity timeout.
	TimeoutCount int64

	// OverlapCount is the total number of operations that started on a
	// connection while another operation was still running on it.
	OverlapCount int64

	// TxCommitCount is the total number of committed transactions.
	TxCommitCount int64

	// TxRollbackCount is the total number of rolled back transactions.
	TxRollbackCount int64

	// RegularPool contains statistics for the underlying regular connection pool.
	RegularPool connpool.PoolStats
}

// ForEachActive calls fn for each active reserved connection.
// This is useful for monitoring and cleanup operations.
func (p *Pool) ForEachActive(fn func(connID int64, rc *Conn) bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for id, rc := range p.active {
		if !fn(id, rc) {
			return
		}
	}
}

// Seal stops the pool from making reserved connections until Unseal: a new
// reservation fails with err (see connpool.Pool.Seal). The reserved
// connections already made are not affected; KillAllForDrain ends them.
func (p *Pool) Seal(err error) {
	p.conns.Seal(err)
}

// Unseal lets a sealed pool make reserved connections again.
func (p *Pool) Unseal() {
	p.conns.Unseal()
}

// KillAllForDrain ends a drain's reserved connections: it terminates the
// backend of every active reserved connection except the logical-replication
// tunnels, waits up to timeout for each to exit, and returns how many it
// killed and an error if any backend may still be running. A connection is
// released, and leaves the drain's accounting, only once its backend is
// confirmed gone: one whose kill is not confirmed stays reserved and counted,
// so the drain fails and a retry kills it again. Once ctx ends it kills no
// more, and a connection it has not reached stays reserved.
//
// Logical-replication streaming tunnels are deliberately preserved: once
// streaming, such a tunnel is a read-only WAL walsender that cannot write to
// this backend, so the serving gate, which exists to stop client writes to a
// subscriber-mode target, has no reason to sever it. Killing it here
// deadlocked migration DEACTIVATE: the drain cut the reverse stream and the
// migration drain barrier then waited forever for it. These tunnels are also
// excluded from the drain counter. Process shutdown closes every connection
// via Close(), not through this path.
func (p *Pool) KillAllForDrain(ctx context.Context, timeout time.Duration) (int, error) {
	p.mu.Lock()
	ids := make([]int64, 0, len(p.active))
	for id, rc := range p.active {
		if rc.reservedProps != nil && protoutil.HasLogicalReplicationReason(rc.reservedProps.Reasons) {
			continue
		}
		ids = append(ids, id)
	}
	p.mu.Unlock()

	return regular.RunKills(ctx, len(ids), func(ctx context.Context, i int) error {
		p.mu.Lock()
		rc, ok := p.active[ids[i]]
		p.mu.Unlock()
		if !ok {
			// Released since: nothing runs on it any more.
			return nil
		}
		if err := rc.pooled.Conn.KillAndWait(ctx, timeout); err != nil {
			// The backend may still be running: keep the connection
			// reserved, and counted, rather than lose track of it.
			return err
		}
		rc.pooled.Taint()
		rc.Release(ReleaseKill, nil)
		p.logger.InfoContext(ctx, "connection killed for drain", "conn_id", ids[i])
		return nil
	})
}

// WarnLongInUse logs a warning for every connection that has been in use for
// longer than PoolConfig.LongUseWarnAfter without going idle, and returns how
// many it reported. Each stretch of use is reported once. Nothing is killed:
// what bounds an operation is its request's cancellation, and a long one can
// be legitimate. The warning is there so that an operation that is stuck, or a
// caller that never called its done function, does not hold a backend
// unnoticed.
//
// Connections held for life (see Conn.heldForLife) are not reported.
// This should be called periodically by a background goroutine.
func (p *Pool) WarnLongInUse(ctx context.Context) int {
	type longUse struct {
		connID    int64
		processID uint32
		inUseFor  time.Duration
		reasons   uint32
	}
	var found []longUse

	now := time.Now()
	p.mu.Lock()
	for id, rc := range p.active {
		if rc.inUse == 0 || rc.longUseWarned || rc.heldForLife() {
			continue
		}
		inUseFor := now.Sub(rc.inUseSince)
		if inUseFor <= p.config.LongUseWarnAfter {
			continue
		}
		rc.longUseWarned = true
		found = append(found, longUse{
			connID:    id,
			processID: rc.ProcessID(),
			inUseFor:  inUseFor,
			reasons:   rc.RemainingReasons(),
		})
	}
	p.mu.Unlock()

	for _, u := range found {
		p.logger.WarnContext(ctx, "reserved connection in use for a long time",
			"conn_id", u.connID,
			"process_id", u.processID,
			"in_use_for", u.inUseFor,
			"warn_after", p.config.LongUseWarnAfter,
			"reservation_reasons", protoutil.ReasonsString(u.reasons))
	}

	return len(found)
}

// KillTimedOut kills every connection that is idle and has exceeded its
// inactivity timeout, and returns how many it killed. A connection with an
// operation running is never killed here, however long that operation has
// run: its timeout starts when the operation ends (see Get).
// This should be called periodically by a background goroutine.
func (p *Pool) KillTimedOut(ctx context.Context) int {
	// Decide and remove in one critical section: once a connection is chosen
	// here no Get can find it, so nothing can start an operation on a
	// connection that is about to be killed.
	var timedOut []*Conn
	p.mu.Lock()
	for id, rc := range p.active {
		if rc.inUse == 0 && rc.IsTimedOut() {
			delete(p.active, id)
			timedOut = append(timedOut, rc)
		}
	}
	p.mu.Unlock()

	for _, rc := range timedOut {
		// Read before the release: nothing else uses the connection now that
		// it is idle and out of the active map.
		processID := rc.ProcessID()
		idle := rc.idleDuration()
		reasons := rc.RemainingReasons()

		p.killRemoved(ctx, rc, ReleaseTimeout)

		p.logger.InfoContext(ctx, "reserved connection killed after inactivity timeout",
			"conn_id", rc.ConnID(),
			"process_id", processID,
			"idle", idle,
			"inactivity_timeout", rc.InactivityTimeout(),
			"reservation_reasons", protoutil.ReasonsString(reasons))
	}

	return len(timedOut)
}
