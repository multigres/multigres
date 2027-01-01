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
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/services/multipooler/internal/connstate"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// defaultLongUseWarnAfter is how long a reserved connection may stay in use
// before the pool warns about it, unless PoolConfig.LongUseWarnAfter says
// otherwise.
const defaultLongUseWarnAfter = 10 * time.Minute

// ErrConnNotFound is returned by Pool.Get when the pool holds no reserved
// connection with the given ID: it was never there, or it has been released,
// killed or reaped since, or it is idle past its inactivity timeout and about
// to be reaped, or the pool is closed. The reservation is gone.
var ErrConnNotFound = errors.New("reserved connection not found")

// ErrConnInUse is returned by Pool.Get, wrapped together with the cause of the
// context's end, when the caller's context ended while another operation still
// held the connection. The reservation still exists and the caller did not
// touch it, so this must not be reported as a lost reservation.
var ErrConnInUse = errors.New("reserved connection is in use by another operation")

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
//   - An exclusive lock per connection, so one operation runs on it at a time
//     and a connection with an operation running is not idle
//   - Background killer for idle connections
type Pool struct {
	config *PoolConfig
	logger *slog.Logger

	// conns is the underlying pool of regular connections.
	conns *regular.Pool

	// mu protects the active map, the closed flag, and each connection's lock
	// state (Conn.inUse, freed, inUseSince, longUseWarned).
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
	lockWaitCount   atomic.Int64

	// txnMetrics publishes transaction outcomes (commit/rollback/abort) and
	// durations as OTel metrics.
	txnMetrics *txnMetrics

	// useMetrics publishes how often a lookup has to wait for the operation
	// running on its reserved connection as an OTel metric.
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
// reservation (it holds the pointer and never has it looked up by ID) passes
// WithoutDone, discards done and goes straight to Release: the connection then
// stays in use for its whole life, and a kill knows no done call is coming.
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
	// Locked by the caller from the start: the statement that created the
	// reservation may run for longer than the inactivity timeout, and nothing
	// else may run on the connection until it has finished. Not yet shared, so
	// the pool mutex is not needed.
	rc.inUse = true
	rc.inUseSince = time.Now()
	rc.noDone = o.noDone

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

// Get retrieves a reserved connection by ID and takes its lock for the
// caller's operation. It returns the connection together with the done
// function that gives the lock back: the caller must call done, normally with
// defer, when its operation has finished. While the lock is held the idle
// killer leaves the connection alone, however long the operation runs, and no
// other operation can use the connection; done starts the inactivity timeout
// afresh.
//
// Every successful Get, and every NewConn, hands out its own done, which gives
// back that one hold of the lock and no other. Calling it again does nothing,
// so a second call cannot give away a lock that another operation has taken
// since. It is safe to call from any goroutine, and after the connection has
// been released, where it does nothing useful. The connection must not be used
// once done has been called.
//
// A connection has one PostgreSQL socket, so only one operation can use it at
// a time. If another operation holds the lock, Get waits for it to finish,
// for as long as ctx allows. The gateway sends one request at a time for a
// session, but its cleanup on client disconnect can arrive while a cancelled
// statement is still unwinding here; the cleanup then waits for the statement
// instead of sharing the socket with it. Waits are counted in
// mg.pooler.reserved.lock_waits.
//
// Get returns one of:
//   - the connection, locked, and its done function;
//   - ErrConnNotFound: the reservation is gone. The connection was released,
//     killed or reaped, before the call or while it waited, or the pool is
//     closed, or the connection is idle and has timed out, so that the idle
//     killer is about to reap it;
//   - an error that wraps ErrConnInUse and the cause of ctx's end: ctx ended
//     while a running operation still held the connection. The reservation
//     still exists.
//
// ctx bounds the wait and nothing else. A connection that nothing holds is
// taken whatever the state of ctx: the cleanup that follows a cancelled
// request runs with that request's context and must still reach the
// connection.
//
// done is never nil: when no connection is returned it does nothing, so a
// caller can defer it before looking at the error.
func (p *Pool) Get(ctx context.Context, connID int64) (conn *Conn, done func(), err error) {
	// waited records that this call found the connection in use. Every pass
	// of the loop starts with p.mu held.
	waited := false
	p.mu.Lock()
	for {
		rc, ok := p.active[connID]
		// Never there, or released, killed or reaped since, possibly while
		// this call waited; or idle and timed out. The timeout check and the
		// lock are one critical section with the idle killer's check and
		// removal, so a connection the killer has chosen cannot be locked,
		// and a locked connection cannot be chosen.
		if p.closed || !ok || rc.reapable() {
			p.mu.Unlock()
			p.recordLockWait(waited, lockWaitGone)
			return nil, noopDone, ErrConnNotFound
		}

		if !rc.inUse {
			rc.inUse = true
			rc.inUseSince = time.Now()
			p.mu.Unlock()
			p.recordLockWait(waited, lockWaitAcquired)
			return rc, p.doneFunc(rc), nil
		}

		// Another operation holds the connection. Counted here, when the
		// lookup finds it so, and once per lookup.
		if !waited {
			waited = true
			p.lockWaitCount.Add(1)
		}

		// With no time left to wait, report the reservation as it is: in use,
		// and still there.
		if ctx.Err() != nil {
			p.mu.Unlock()
			p.recordLockWait(waited, lockWaitCancelled)
			return nil, noopDone, fmt.Errorf("%w (connection %d): %w", ErrConnInUse, connID, context.Cause(ctx))
		}

		// Wait until the operation gives the lock back, the connection leaves
		// the pool, or ctx ends, then look again. The lock is never handed to
		// a parked call: whoever finds the connection free under p.mu takes
		// it. So a call that gives up has nothing to give back, and a lock
		// cannot be left with a call that has gone.
		if rc.freed == nil {
			rc.freed = make(chan struct{})
		}
		freed := rc.freed
		p.mu.Unlock()

		select {
		case <-freed:
		case <-ctx.Done():
		}

		p.mu.Lock()
	}
}

// noopDone is the done function that NewConn and Get return when they return
// no connection. It lets a caller defer done before it has looked at the
// error.
func noopDone() {}

// doneFunc returns the done function for one hold of rc's lock: the one the
// caller has just been given by NewConn or Get. The first call gives the lock
// back; later calls do nothing, so a second call cannot give away a lock that
// another operation has taken since.
func (p *Pool) doneFunc(rc *Conn) func() {
	var ended atomic.Bool
	return func() {
		if ended.Swap(true) {
			return
		}
		p.endUse(rc)
	}
}

// recordLockWait publishes how the wait of a lookup that found its connection
// held by a running operation ended. A lookup that did not have to wait is not
// counted.
func (p *Pool) recordLockWait(waited bool, outcome string) {
	if !waited {
		return
	}
	// p.ctx is the pool's lifecycle context, matching the pool's other OTel
	// calls; metric recording is synchronous and unaffected by cancellation.
	p.useMetrics.recordLockWait(p.ctx, outcome)
}

// endUse gives back the lock on rc and starts its inactivity timeout afresh:
// the connection has been idle since now, not since the operation looked it
// up. The lookups waiting for it are woken, and one of them takes the lock.
//
// The lock and the expiry change together under p.mu, so the idle killer never
// finds the connection idle while its expiry is still the one from before the
// operation started.
//
// It is reached only through a done function, which calls it once for the hold
// it was handed out with (see doneFunc), so the lock given back here is always
// the caller's own.
func (p *Pool) endUse(rc *Conn) {
	p.mu.Lock()
	rc.inUse = false
	rc.inUseSince = time.Time{}
	rc.longUseWarned = false
	rc.ResetExpiryTime()
	rc.wakeWaiters()
	killed := rc.killed
	p.mu.Unlock()

	// A kill found this operation on the connection and left the release to
	// it (see removeForKill). A no-op if the operation released the connection
	// itself.
	if killed {
		rc.Release(ReleaseKill, nil)
	}
}

// forget removes rc from the active map and wakes the lookups waiting for its
// lock, which then find it gone. The caller holds p.mu.
func (p *Pool) forget(rc *Conn) {
	delete(p.active, rc.ConnID())
	rc.wakeWaiters()
}

// removeForKill takes rc out of the pool for a kill and reports whether the
// kill must leave its release to the operation that holds it. The caller holds
// p.mu and has just found rc in the active map.
//
// Only the operation that holds a connection's lock releases it: a release
// returns the backend's slot and closes the connection's state, and the
// operation is still using both. So a kill of a held connection terminates the
// backend, closes the socket and stops there (see finishKill), and the
// operation releases the connection when it calls done (see endUse). A
// connection that nothing holds, or whose holder never calls done (see
// WithoutDone), is released by the kill.
//
// The rule covers KillConnection, the drain and the idle killer (which only
// takes connections that nothing holds). Close is the exception: it releases
// every connection itself.
//
// The removal, the mark and closeOnRelease are one critical section with the
// lookup. An operation that releases the connection itself either did so
// before, and then the kill found nothing in the map and kills nothing, or does
// so after, and then closes the backend and never recycles it.
func (p *Pool) removeForKill(rc *Conn) (held bool) {
	p.forget(rc)
	rc.closeOnRelease.Store(true)
	if rc.inUse && !rc.noDone {
		rc.killed = true
		return true
	}
	return false
}

// KillConnection kills a reserved connection by ID, whether or not an
// operation is running on it. It does not wait for the connection's lock: its
// job is to interrupt whatever holds it. Lookups waiting for the lock find the
// connection gone. A connection that an operation holds is released by that
// operation when it ends, not here (see removeForKill).
func (p *Pool) KillConnection(ctx context.Context, connID int64) error {
	p.mu.Lock()
	rc, ok := p.active[connID]
	if !ok {
		p.mu.Unlock()
		return fmt.Errorf("connection %d not found", connID)
	}
	held := p.removeForKill(rc)
	p.mu.Unlock()

	processID := rc.ProcessID()
	if p.killRemoved(ctx, rc, held, ReleaseKill) {
		p.logger.InfoContext(ctx, "connection killed",
			"conn_id", connID,
			"process_id", processID)
	}

	return nil
}

// killRemoved terminates the backend of rc, which the caller has taken out of
// the active map, and finishes the kill (see finishKill). It reports whether
// the backend was terminated.
//
// If the terminate fails it is logged, and the socket is closed all the same:
// the reservation ends, and PostgreSQL rolls the backend's transaction back
// when the backend next reads or writes the closed socket.
func (p *Pool) killRemoved(ctx context.Context, rc *Conn, held bool, reason ReleaseReason) bool {
	killErr := rc.Kill(ctx)
	if killErr != nil {
		p.logger.WarnContext(ctx, "failed to terminate the backend of a reserved connection; closing its socket, the backend ends when it next uses it",
			"conn_id", rc.ConnID(),
			"process_id", rc.ProcessID(),
			"error", killErr)
	}
	p.finishKill(rc, held, reason)
	return killErr == nil
}

// finishKill closes the socket of rc, which a kill has taken out of the active
// map, and releases rc with reason unless an operation holds it: that
// operation releases it when it ends (see removeForKill).
func (p *Pool) finishKill(rc *Conn, held bool, reason ReleaseReason) {
	// ForceClose is the close that is safe beside a goroutine reading or
	// writing the socket. It makes an operation on the connection fail at
	// once, also when the backend could not be terminated.
	_ = rc.pooled.Conn.RawConn().ForceClose()
	if !held {
		rc.Release(reason, nil)
	}
}

// release is called when a reserved connection is released. Clean releases
// stamp the gateway's authoritative session settings onto the connection's
// state before the backend re-enters the regular pool — the gateway tracks
// every session mutation, so at release the backend's real session state
// equals that map and no reconciliation SQL is needed; reasons that prevent
// reuse taint/close instead. OnRelease is intentionally invoked after
// relabel/recycle so finalizing backends remain counted as lent.
func (p *Pool) release(rc *Conn, reason ReleaseReason, gatewaySessionSettings map[string]string, cleanups []ReleaseCleanup) {
	// Out of the active map before the backend goes anywhere: a lookup waiting
	// for the lock is woken here and finds the connection gone, so it never
	// gets a backend that is on its way back to the regular pool.
	p.mu.Lock()
	p.forget(rc)
	if rc.killed {
		// Whatever the operation that held it made of its failure, the
		// connection ended because it was killed.
		reason = ReleaseKill
	}
	p.mu.Unlock()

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
		!protoutil.HasLogicalReplicationReason(rc.RemainingReasons()) {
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
		if rc.inUse {
			inUse++
			if rc.heldForLife() {
				heldForLife++
			} else if d := now.Sub(rc.inUseSince); d > longestInUse {
				longestInUse = d
			}
		}
		reasons := rc.RemainingReasons()
		if reasons == 0 {
			continue
		}
		if protoutil.HasLogicalReplicationReason(reasons) {
			replActive++
		}
		for _, r := range protoutil.ReasonLabels() {
			if protoutil.HasReason(reasons, r.Bit) {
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
		LockWaitCount:            p.lockWaitCount.Load(),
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

	// InUse is the number of active reserved conns that an operation holds the
	// lock of. Sub-count of Active; the rest are idle and subject to the
	// inactivity timeout.
	InUse int

	// HeldForLife is the number of reserved conns that are in use for as long
	// as they exist, by design: those that have opted out of the inactivity
	// timeout (the pubsub LISTEN connection, logical-replication tunnels).
	// Sub-count of InUse.
	HeldForLife int

	// LongestInUse is how long the reserved conn that has been in use the
	// longest has been held by its operation, leaving out the HeldForLife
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

	// LockWaitCount is the total number of lookups that found an operation
	// running on their connection, counted when they find it so and however
	// their wait ends. It includes a lookup whose context had already ended
	// and which therefore gave up at once.
	LockWaitCount int64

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
// killed and an error if any backend may still be running. It does not wait
// for a connection's lock: an operation running on a connection is interrupted
// with it, and releases the connection when it ends (see removeForKill); the
// drain's accounting follows that release. A connection leaves the pool only
// once its backend is confirmed gone: one whose kill is not confirmed stays
// reserved and counted, so the drain fails and a retry kills it again. Once
// ctx ends it kills no more, and a connection it has not reached stays
// reserved.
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
		if protoutil.HasLogicalReplicationReason(rc.RemainingReasons()) {
			continue
		}
		ids = append(ids, id)
	}
	p.mu.Unlock()

	return regular.RunKills(ctx, len(ids), func(ctx context.Context, i int) error {
		p.mu.Lock()
		rc, ok := p.active[ids[i]]
		if ok {
			// From here on whoever releases the connection closes its backend:
			// an operation that releases it cleanly while the kill is on its
			// way must not hand a terminated backend to the regular pool.
			rc.closeOnRelease.Store(true)
		}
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

		p.mu.Lock()
		if p.active[ids[i]] != rc {
			// Released by its operation while the kill was on its way.
			p.mu.Unlock()
			return nil
		}
		held := p.removeForKill(rc)
		p.mu.Unlock()

		p.finishKill(rc, held, ReleaseKill)
		p.logger.InfoContext(ctx, "connection killed for drain", "conn_id", ids[i])
		return nil
	})
}

// WarnLongInUse logs a warning for every connection whose operation has held
// it for longer than PoolConfig.LongUseWarnAfter, and returns how many it
// reported. Each operation is reported once. Nothing is killed:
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
		if !rc.inUse || rc.longUseWarned || rc.heldForLife() {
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
	// Decide and remove in one critical section, the one Get takes the lock
	// in: once a connection is chosen here no Get can find it, so nothing can
	// start an operation on a connection that is about to be killed.
	var timedOut []*Conn
	p.mu.Lock()
	for _, rc := range p.active {
		if rc.reapable() {
			p.forget(rc)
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

		// Nothing holds an idle connection, so the kill releases it.
		if !p.killRemoved(ctx, rc, false, ReleaseTimeout) {
			continue
		}

		p.logger.InfoContext(ctx, "reserved connection killed after inactivity timeout",
			"conn_id", rc.ConnID(),
			"process_id", processID,
			"idle", idle,
			"inactivity_timeout", rc.InactivityTimeout(),
			"reservation_reasons", protoutil.ReasonsString(reasons))
	}

	return len(timedOut)
}
