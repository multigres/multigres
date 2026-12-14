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

package connpool

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/semconv/v1.37.0/dbconv"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/services/multipooler/internal/connstate"
)

var (
	// ErrTimeout is returned if a connection get times out.
	ErrTimeout = errors.New("connection pool timed out")

	// ErrCtxTimeout is returned if a ctx is already expired by the time the connection pool is used
	ErrCtxTimeout = errors.New("connection pool context already expired")

	// ErrPoolClosed is returned when trying to get a connection from a closed pool
	ErrPoolClosed = errors.New("connection pool is closed")

	// PoolCloseTimeout is how long to wait for all connections to be returned to the pool during close
	PoolCloseTimeout = 10 * time.Second
)

// Metrics holds pool metrics for monitoring.
type Metrics struct {
	maxLifetimeClosed atomic.Int64
	getCount          atomic.Int64
	getWithStateCount atomic.Int64
	waitCount         atomic.Int64
	waitTime          atomic.Int64
	idleClosed        atomic.Int64
	diffState         atomic.Int64
	resetState        atomic.Int64
	scrubChecked      atomic.Int64
	scrubDivergent    atomic.Int64
	scrubErrors       atomic.Int64
}

func (m *Metrics) MaxLifetimeClosed() int64 { return m.maxLifetimeClosed.Load() }
func (m *Metrics) GetCount() int64          { return m.getCount.Load() }
func (m *Metrics) GetStateCount() int64     { return m.getWithStateCount.Load() }
func (m *Metrics) WaitCount() int64         { return m.waitCount.Load() }
func (m *Metrics) WaitTime() time.Duration  { return time.Duration(m.waitTime.Load()) }
func (m *Metrics) IdleClosed() int64        { return m.idleClosed.Load() }
func (m *Metrics) DiffStateCount() int64    { return m.diffState.Load() }
func (m *Metrics) ResetStateCount() int64   { return m.resetState.Load() }

// ScrubCheckedCount is the number of idle connections probed by the
// session-state scrubber.
func (m *Metrics) ScrubCheckedCount() int64 { return m.scrubChecked.Load() }

// ScrubDivergentCount is the number of connections the scrubber found with
// real session state diverged from their tracked settings label (each was
// closed and replaced).
func (m *Metrics) ScrubDivergentCount() int64 { return m.scrubDivergent.Load() }

// ScrubErrorCount is the number of scrub probes that failed to produce a
// verdict.
func (m *Metrics) ScrubErrorCount() int64 { return m.scrubErrors.Load() }

// Connector is a function that creates a new connection.
// ctx is used for the dial/startup operations.
// poolCtx is the pool's lifecycle context, used to tie the connection's lifetime to the pool.
type Connector[C Connection] func(ctx context.Context, poolCtx context.Context) (C, error)

// RefreshCheck is a callback to check whether the pool needs to be refreshed.
type RefreshCheck func() (bool, error)

// Config holds configuration for the connection pool.
type Config struct {
	// Name is the pool name for logging and metrics (defaults to "" if not set).
	// The name is used in metrics to distinguish between different pools.
	Name string

	Capacity        int64
	MaxIdleCount    int64
	IdleTimeout     time.Duration
	MaxLifetime     time.Duration
	RefreshInterval time.Duration
	LogWait         func(time.Time)
	Logger          *slog.Logger

	// ConnectTimeout bounds background connection attempts (replacement connections
	// created during put, idle cleanup, and capacity increases). When non-zero,
	// a derived context with this timeout is used instead of the unbounded pool.ctx.
	// This prevents a hung dial from permanently consuming an active slot.
	ConnectTimeout time.Duration

	// OTel metrics instruments (optional, noop if not set).
	// These are shared across all pools and created by the owner (e.g., connpoolmanager).
	ConnectionCount ConnectionCount

	// ServerConnMetrics records connection-establishment events. Shared across
	// pools and created by the owner (connpoolmanager).
	ServerConnMetrics ServerConnMetrics

	// PoolType is the bounded pool category ("regular"/"reserved"/"admin") used
	// as the pool_type attribute on ServerConnMetrics. Unlike Name, it carries no
	// per-user suffix, keeping metric cardinality bounded.
	PoolType string

	// OnBorrow is called after a connection is borrowed from the pool (optional).
	OnBorrow func()

	// OnRecycle is called after a connection is returned to the pool (optional).
	OnRecycle func()

	// ScrubInterval is how often the session-state scrubber probes one idle
	// connection for divergence between its tracked settings label and the
	// backend's real session state. Divergent connections are closed and
	// replaced. Zero disables scrubbing. Only enable on pools whose
	// connections implement SessionStateVerifier.
	ScrubInterval time.Duration

	// ScrubMetrics records session-state scrub outcomes (optional, noop if
	// not set). Shared across pools and created by the owner.
	ScrubMetrics ScrubMetrics
}

// stackMask is the number of connection state stacks minus one;
// the number of stacks must always be a power of two
const stackMask = 7

// Pool is a connection pool for generic connections.
// It uses mutex-protected stacks for connection storage and a waitlist for
// blocking when the pool is at capacity.
type Pool[C Connection] struct {
	// clean is a connections stack for connections with no state applied
	clean connStack[C]
	// states are N connection stacks for connections with a state applied
	// connections are distributed between stacks based on their state hash bucket
	states [stackMask + 1]connStack[C]
	// freshStatesStack is the index in states to the last stack when a connection
	// was pushed, or -1 if no connection with a state has been opened in this pool
	freshStatesStack atomic.Int64
	// wait is the list of clients waiting for a connection to be returned to the pool
	wait waitlist[C]

	// sealErr is set while the pool is sealed (see seal.go): the error it
	// refuses connections with. A sealed pool lends nothing.
	sealErr atomic.Pointer[error]
	// dialed records the connections the pool has dialed (see seal.go).
	dialed openConns[C]

	// borrowed is the number of connections that the pool has given out to clients
	// and that haven't been returned yet
	borrowed atomic.Int64
	// requested is the number of pending connection requests (Get calls in progress).
	// This includes both waiting requests and borrowed connections.
	// Used for demand tracking: incremented on Get() start, decremented on Get() fail or Recycle().
	requested atomic.Int64
	// peakRequested tracks the highest requested value since last reset.
	// Used for demand tracking: captures burst demand that point-in-time sampling might miss.
	peakRequested atomic.Int64
	// active is the number of connections that the pool has opened; this includes connections
	// in the pool and borrowed by clients
	active atomic.Int64
	// capacity is the maximum number of connections that this pool can open
	capacity atomic.Int64
	// idleCount is the maximum idle connections in the pool
	idleCount atomic.Int64

	// workers is a waitgroup for all the currently running worker goroutines
	workers    sync.WaitGroup
	close      atomic.Pointer[chan struct{}]
	capacityMu sync.Mutex

	// ctx is the context used for background pool operations
	ctx context.Context

	// scrubCtx is derived from ctx on open and cancelled by CloseWithContext
	// before it drains, so an in-flight scrub probe cannot delay shutdown.
	scrubCtx    context.Context
	scrubCancel context.CancelFunc

	config struct {
		// connect is the callback to create a new connection for the pool
		connect Connector[C]
		// refresh is the callback to check whether the pool needs to be refreshed
		refresh RefreshCheck
		// maxCapacity is the maximum value to which capacity can be set; when the pool
		// is re-opened, it defaults to this capacity
		maxCapacity int64
		// maxIdleCount is the maximum idle connections in the pool
		maxIdleCount int64
		// maxLifetime is the maximum time a connection can be open
		maxLifetime atomic.Int64
		// idleTimeout is the maximum time a connection can remain idle
		idleTimeout atomic.Int64
		// refreshInterval is how often to call the refresh check
		refreshInterval atomic.Int64
		// connectTimeout bounds background connection attempts to prevent pool starvation
		connectTimeout time.Duration
		// logWait is called every time a client must block waiting for a connection
		logWait func(time.Time)
		// onBorrow is called after a connection is borrowed from the pool
		onBorrow func()
		// onRecycle is called after a connection is returned to the pool
		onRecycle func()
		// scrubInterval is how often the session-state scrubber probes one
		// idle connection; zero disables scrubbing
		scrubInterval time.Duration
	}

	Metrics Metrics
	Name    string
	logger  *slog.Logger

	// otelConnectionCount tracks connection state counts (idle/used).
	// Optional, noop if not set. Provided via Config.ConnectionCount.
	otelConnectionCount ConnectionCount

	// serverConnMetrics records connection-establishment events; poolType is the
	// bounded attribute applied to them. Provided via Config.
	serverConnMetrics ServerConnMetrics
	poolType          string

	// scrubMetrics records session-state scrub outcomes. Provided via Config.
	scrubMetrics ScrubMetrics

	// scrubPass numbers the scrubber's passes over the idle connections; a
	// pass ends when every idle connection has been probed once. Only the
	// scrub worker reads or writes it. See scrub.go.
	scrubPass uint64

	// checkers verify idle connections' real backend state against tracked
	// state; run by the scrub worker. Populated via RegisterChecker before
	// Open, read-only afterwards.
	checkers []ConnChecker[C]
}

// NewPool creates a new connection pool with the given Config.
// The pool must be Pool.Open before it can start giving out connections.
// The context is used for background pool operations and OTel tracking.
func NewPool[C Connection](ctx context.Context, config *Config) *Pool[C] {
	pool := &Pool[C]{}
	pool.ctx = ctx
	pool.Name = config.Name
	pool.config.maxCapacity = config.Capacity
	pool.config.maxIdleCount = config.MaxIdleCount
	pool.config.maxLifetime.Store(config.MaxLifetime.Nanoseconds())
	pool.config.idleTimeout.Store(config.IdleTimeout.Nanoseconds())
	pool.config.refreshInterval.Store(config.RefreshInterval.Nanoseconds())
	pool.config.connectTimeout = config.ConnectTimeout
	pool.config.logWait = config.LogWait
	pool.config.onBorrow = config.OnBorrow
	pool.config.onRecycle = config.OnRecycle
	pool.config.scrubInterval = config.ScrubInterval
	pool.logger = config.Logger
	if pool.logger == nil {
		pool.logger = slog.Default()
	}
	pool.otelConnectionCount = config.ConnectionCount.bind(config.Name)
	pool.serverConnMetrics = config.ServerConnMetrics
	pool.scrubMetrics = config.ScrubMetrics
	pool.poolType = config.PoolType
	pool.wait.init()

	// Set up OTel idle tracking callbacks on all idle stacks.
	onPush := func() { pool.otelConnectionCount.Add(pool.ctx, 1, dbconv.ClientConnectionStateIdle) }
	onPop := func() { pool.otelConnectionCount.Add(pool.ctx, -1, dbconv.ClientConnectionStateIdle) }
	pool.clean.onPush = onPush
	pool.clean.onPop = onPop
	for i := range pool.states {
		pool.states[i].onPush = onPush
		pool.states[i].onPop = onPop
	}

	return pool
}

func (pool *Pool[C]) runWorker(close <-chan struct{}, interval time.Duration, worker func(now time.Time) bool) {
	pool.workers.Go(func() {
		tick := time.NewTicker(interval)

		defer tick.Stop()

		for {
			select {
			case now := <-tick.C:
				if !worker(now) {
					return
				}
			case <-close:
				return
			}
		}
	})
}

func (pool *Pool[C]) open() {
	closeChan := make(chan struct{})
	if !pool.close.CompareAndSwap(nil, &closeChan) {
		// already open
		return
	}
	pool.capacity.Store(pool.config.maxCapacity)
	//nolint:gosec // G118: scrubCancel is called by CloseWithContext before draining.
	pool.scrubCtx, pool.scrubCancel = context.WithCancel(pool.ctx)
	pool.setIdleCount()

	// The expire worker takes care of removing from the waiter list any clients whose
	// context has been cancelled.
	pool.runWorker(closeChan, 100*time.Millisecond, func(_ time.Time) bool {
		maybeStarving := pool.wait.maybeStarvingCount()

		// Do not allow connections to starve; if there's waiters in the queue
		// and connections in the stack, it means we could be starving them.
		// Try getting out a connection and handing it over directly
		for n := 0; n < maybeStarving && pool.tryReturnAnyConn(); n++ {
		}
		return true
	})

	idleTimeout := pool.IdleTimeout()
	if idleTimeout != 0 {
		// The idle worker takes care of closing connections that have been idle too long
		pool.runWorker(closeChan, idleTimeout/10, func(now time.Time) bool {
			pool.closeIdleResources(now)
			return true
		})
	}

	if scrubInterval := pool.config.scrubInterval; scrubInterval > 0 && len(pool.checkers) > 0 {
		// The scrub worker probes one idle connection per tick for divergence
		// between its tracked settings label and the backend's real session
		// state, replacing connections that diverged. See scrub.go.
		var cursor int
		pool.runWorker(closeChan, scrubInterval, func(_ time.Time) bool {
			return pool.scrubOne(&cursor)
		})
	}

	refreshInterval := pool.RefreshInterval()
	if refreshInterval != 0 && pool.config.refresh != nil {
		// The refresh worker periodically checks the refresh callback in this pool
		// to decide whether all the connections in the pool need to be cycled
		pool.runWorker(closeChan, refreshInterval, func(_ time.Time) bool {
			refresh, err := pool.config.refresh()
			if err != nil {
				pool.logger.Error("pool refresh check failed", "pool", pool.Name, "error", err)
			}
			if refresh {
				go pool.reopen()
				return false
			}
			return true
		})
	}
}

// RegisterChecker adds a state checker for the scrub worker to run against
// idle connections. Must be called before Open (pool constructors register
// checkers; the worker reads the slice without locking). Scrubbing runs only
// when Config.ScrubInterval is set AND at least one checker is registered.
func (pool *Pool[C]) RegisterChecker(c ConnChecker[C]) {
	pool.checkers = append(pool.checkers, c)
}

// Open starts the background workers that manage the pool and gets it ready
// to start serving out connections.
func (pool *Pool[C]) Open(connect Connector[C], refresh RefreshCheck) *Pool[C] {
	pool.config.connect = connect
	pool.config.refresh = refresh
	pool.open()
	return pool
}

// Close shuts down the pool. No connections will be returned from Pool.Get after calling this,
// but calling Pool.Put is still allowed. This function will not return until all of the pool's
// connections have been returned or the default PoolCloseTimeout has elapsed.
func (pool *Pool[C]) Close() {
	if pool.ctx == nil {
		return
	}

	ctx, cancel := context.WithTimeout(pool.ctx, PoolCloseTimeout)
	defer cancel()

	if err := pool.CloseWithContext(ctx); err != nil {
		pool.logger.Error("failed to close pool", "pool", pool.Name, "error", err)
	}
}

// CloseWithContext behaves like Close but allows passing in a Context to time out the
// pool closing operation.
func (pool *Pool[C]) CloseWithContext(ctx context.Context) error {
	pool.capacityMu.Lock()
	defer pool.capacityMu.Unlock()

	closeChan := pool.close.Load()
	if closeChan == nil || pool.capacity.Load() == 0 {
		// already closed
		return nil
	}

	// Abort any in-flight scrub probe so the drain below does not wait on it.
	pool.scrubCancel()

	// Set capacity to 0 and close all idle connections immediately
	_ = pool.setCapacity(0)

	// Wait for borrowed connections to be returned (with timeout).
	// Unlike SetCapacity (which is non-blocking for rebalancer use),
	// Close should wait for graceful shutdown.
	err := pool.waitForDrain(ctx)

	close(*closeChan)
	pool.workers.Wait()
	pool.close.Store(nil)
	return err
}

// waitForDrain waits for all active connections to be closed.
// This is used during graceful shutdown to wait for borrowed connections.
func (pool *Pool[C]) waitForDrain(ctx context.Context) error {
	const delay = 10 * time.Millisecond
	for pool.active.Load() > 0 {
		if err := ctx.Err(); err != nil {
			return errors.New("timed out while waiting for connections to be returned to the pool")
		}
		time.Sleep(delay)
	}
	return nil
}

func (pool *Pool[C]) reopen() {
	pool.capacityMu.Lock()
	defer pool.capacityMu.Unlock()

	capacity := pool.capacity.Load()
	if capacity == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(pool.ctx, PoolCloseTimeout)
	defer cancel()

	// Set capacity to 0 to close all connections, then wait for drain
	if err := pool.setCapacity(0); err != nil {
		pool.logger.Error("failed to reopen pool", "pool", pool.Name, "error", err)
	}
	if err := pool.waitForDrain(ctx); err != nil {
		pool.logger.Error("failed to drain pool during reopen", "pool", pool.Name, "error", err)
	}

	// Restore original capacity
	_ = pool.setCapacity(capacity)
}

// IsOpen returns whether the pool is open.
func (pool *Pool[C]) IsOpen() bool {
	return pool.close.Load() != nil
}

// Capacity returns the maximum amount of connections that this pool can maintain open.
func (pool *Pool[C]) Capacity() int64 {
	return pool.capacity.Load()
}

// MaxCapacity returns the maximum value to which Capacity can be set via Pool.SetCapacity.
func (pool *Pool[C]) MaxCapacity() int64 {
	return pool.config.maxCapacity
}

func (pool *Pool[C]) setIdleCount() {
	capacity := pool.Capacity()
	maxIdleCount := pool.config.maxIdleCount
	if maxIdleCount == 0 || maxIdleCount > capacity {
		pool.idleCount.Store(capacity)
	} else {
		pool.idleCount.Store(maxIdleCount)
	}
}

// InUse returns the number of connections that the pool has lent out to clients and that
// haven't been returned yet.
func (pool *Pool[C]) InUse() int64 {
	return pool.borrowed.Load()
}

// Available returns the number of connections that the pool can immediately lend out to
// clients without blocking.
func (pool *Pool[C]) Available() int64 {
	return pool.capacity.Load() - pool.borrowed.Load()
}

// Active returns the number of connections that the pool has currently open.
func (pool *Pool[C]) Active() int64 {
	return pool.active.Load()
}

func (pool *Pool[D]) IdleTimeout() time.Duration {
	return time.Duration(pool.config.idleTimeout.Load())
}

func (pool *Pool[C]) SetIdleTimeout(duration time.Duration) {
	pool.config.idleTimeout.Store(duration.Nanoseconds())
}

func (pool *Pool[D]) IdleCount() int64 {
	return pool.idleCount.Load()
}

func (pool *Pool[D]) RefreshInterval() time.Duration {
	return time.Duration(pool.config.refreshInterval.Load())
}

func (pool *Pool[C]) recordWait(start time.Time) {
	pool.Metrics.waitCount.Add(1)
	pool.Metrics.waitTime.Add(time.Since(start).Nanoseconds())
	if pool.config.logWait != nil {
		pool.config.logWait(start)
	}
}

// Get returns a connection from the pool with no state applied.
// If there are no connections in the pool to be returned, Get blocks until one
// is returned, or until the given ctx is cancelled.
// The connection must be returned to the pool once it's not needed by calling Pooled.Recycle.
func (pool *Pool[C]) Get(ctx context.Context) (*Pooled[C], error) {
	if ctx.Err() != nil {
		return nil, ErrCtxTimeout
	}
	if pool.capacity.Load() == 0 {
		return nil, ErrPoolClosed
	}
	if err := pool.sealError(); err != nil {
		return nil, err
	}
	return pool.get(ctx)
}

// GetWithSettings returns a connection from the pool with the given settings applied.
// If there are no connections in the pool to be returned, Get blocks until one
// is returned, or until the given ctx is cancelled.
// The connection must be returned to the pool once it's not needed by calling Pooled.Recycle.
func (pool *Pool[C]) GetWithSettings(ctx context.Context, settings *connstate.Settings) (*Pooled[C], error) {
	if ctx.Err() != nil {
		return nil, ErrCtxTimeout
	}
	if pool.capacity.Load() == 0 {
		return nil, ErrPoolClosed
	}
	if err := pool.sealError(); err != nil {
		return nil, err
	}
	if settings == nil || settings.IsEmpty() {
		return pool.get(ctx)
	}
	return pool.getWithSettings(ctx, settings)
}

// connectionCtx returns a bounded context for connection operations (dial + startup).
// When connectTimeout is configured, it returns a context with that timeout derived
// from the given ctx. When zero, it returns ctx unchanged (backward compat).
func (pool *Pool[C]) connectionCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if pool.config.connectTimeout > 0 {
		return context.WithTimeout(ctx, pool.config.connectTimeout)
	}
	return ctx, func() {}
}

// put returns a connection to the pool. This is a private API.
// Return connections to the pool by calling Pooled.Recycle.
func (pool *Pool[C]) put(conn *Pooled[C]) {
	pool.borrowed.Add(-1)
	if pool.config.onRecycle != nil {
		pool.config.onRecycle()
	}
	pool.requested.Add(-1) // Track demand: decrement on return
	pool.otelConnectionCount.Add(pool.ctx, -1, dbconv.ClientConnectionStateUsed)

	// A sealed pool keeps nothing: the connection is closed, and a discarded
	// one is not replaced.
	if pool.sealError() != nil {
		if conn != nil {
			conn.Close()
		}
		pool.closedConn()
		return
	}

	if conn == nil {
		var err error
		conn, err = pool.connNew(pool.ctx)
		if err != nil {
			pool.closedConn()
			return
		}
	} else {
		conn.timeUsed.update()

		lifetime := pool.extendedMaxLifetime()
		if lifetime > 0 && conn.timeCreated.elapsed() > lifetime {
			pool.Metrics.maxLifetimeClosed.Add(1)
			conn.Close()
			if err := pool.connReopen(pool.ctx, conn, conn.timeUsed.get()); err != nil {
				pool.closedConn()
				return
			}
		}
	}

	pool.tryReturnConn(conn)
}

func (pool *Pool[C]) tryReturnConn(conn *Pooled[C]) bool {
	return pool.returnConnAt(conn, 0)
}

// returnConnAt is tryReturnConn with a choice of depth for the idle stack:
// 0 is the top, where a recycled connection belongs (LIFO keeps the hot
// connection hot). The scrubber passes the depth it took a probed connection
// from, so probing never promotes a cold connection into client traffic —
// which would refresh its idle clock and keep the pool from shrinking.
func (pool *Pool[C]) returnConnAt(conn *Pooled[C], depth int) bool {
	// A sealed pool keeps no connection idle.
	if pool.sealError() != nil {
		conn.Close()
		pool.closedConn()
		return false
	}
	// If we're over capacity, close the connection.
	// This enables non-blocking SetCapacity - excess connections are closed on recycle.
	if pool.closeOnOverCapacity(conn) {
		return false
	}
	if pool.wait.tryReturnConn(conn) {
		// Direct handoff to waiter: used→used, waiter will do otel used +1
		return true
	}
	if pool.closeOnIdleLimitReached(conn) {
		return false
	}
	// Connection goes to idle stack
	stack := &pool.clean
	if connSettings := conn.Conn.Settings(); connSettings != nil && !connSettings.IsEmpty() {
		bucket := connSettings.Bucket() & stackMask
		stack = &pool.states[bucket]
		pool.freshStatesStack.Store(int64(bucket))
	}
	if depth == 0 {
		stack.Push(conn)
	} else {
		stack.InsertAt(conn, depth)
	}
	return false
}

func (pool *Pool[C]) pop(stack *connStack[C]) *Pooled[C] {
	// Pop a connection from the stack and mark its idle clock as borrowed.
	// The idle worker unlinks a connection in the same critical section that
	// marks it expired (see closeIdleResources), so an expired connection
	// should never be found here. The loop still skips one if it is, rather
	// than hand out a connection that is marked for closing.
	for conn, ok := stack.Pop(); ok; conn, ok = stack.Pop() {
		if conn.timeUsed.borrow() {
			return conn
		}
	}
	return nil
}

func (pool *Pool[C]) tryReturnAnyConn() bool {
	if conn := pool.pop(&pool.clean); conn != nil {
		conn.timeUsed.update()
		return pool.tryReturnConn(conn)
	}
	for u := 0; u <= stackMask; u++ {
		if conn := pool.pop(&pool.states[u]); conn != nil {
			conn.timeUsed.update()
			return pool.tryReturnConn(conn)
		}
	}
	return false
}

// closeOnOverCapacity closes a connection if the number of active connections exceeds capacity.
// This enables non-blocking SetCapacity: capacity is set immediately, and excess connections
// are closed as they are recycled. Returns true if the connection was closed.
func (pool *Pool[C]) closeOnOverCapacity(conn *Pooled[C]) bool {
	for {
		open := pool.active.Load()
		if open <= pool.capacity.Load() {
			return false
		}
		if pool.active.CompareAndSwap(open, open-1) {
			conn.Close()
			return true
		}
	}
}

// closeOnIdleLimitReached closes a connection if the number of idle connections (active - inuse) in the pool
// exceeds the idleCount limit. It returns true if the connection is closed, false otherwise.
func (pool *Pool[C]) closeOnIdleLimitReached(conn *Pooled[C]) bool {
	for {
		open := pool.active.Load()
		idle := open - pool.borrowed.Load()
		if idle <= pool.idleCount.Load() {
			return false
		}
		if pool.active.CompareAndSwap(open, open-1) {
			pool.Metrics.idleClosed.Add(1)
			conn.Close()
			return true
		}
	}
}

func (pool *Pool[D]) extendedMaxLifetime() time.Duration {
	maxLifetime := pool.config.maxLifetime.Load()
	if maxLifetime == 0 {
		return 0
	}
	return time.Duration(maxLifetime) + time.Duration(rand.Uint32N(uint32(maxLifetime)))
}

func (pool *Pool[C]) connReopen(ctx context.Context, dbconn *Pooled[C], now time.Duration) (err error) {
	connCtx, cancel := pool.connectionCtx(ctx)
	defer cancel()

	connectStart := time.Now()
	dbconn.Conn, err = pool.config.connect(connCtx, pool.ctx)
	if err != nil {
		pool.serverConnMetrics.RecordOpenError(ctx, pool.poolType, err)
		return err
	}
	pool.dialed.add(dbconn.Conn)
	pool.serverConnMetrics.RecordOpen(ctx, pool.poolType, time.Since(connectStart))

	if settings := dbconn.Conn.Settings(); settings != nil && !settings.IsEmpty() {
		err = dbconn.Conn.ApplySettings(connCtx, settings)
		if err != nil {
			dbconn.Close()
			return err
		}
	}

	dbconn.timeCreated.set(now)
	dbconn.timeUsed.set(now)
	// A new backend has not been probed by the scrubber, whatever the old one
	// was marked with. The connection is borrowed here, so the scrubber cannot
	// hold it, and the push that follows orders this write before any read.
	dbconn.scrubPass = 0
	return nil
}

func (pool *Pool[C]) connNew(ctx context.Context) (*Pooled[C], error) {
	connCtx, cancel := pool.connectionCtx(ctx)
	defer cancel()

	connectStart := time.Now()
	conn, err := pool.config.connect(connCtx, pool.ctx)
	if err != nil {
		pool.serverConnMetrics.RecordOpenError(ctx, pool.poolType, err)
		return nil, err
	}
	pool.dialed.add(conn)
	pool.serverConnMetrics.RecordOpen(ctx, pool.poolType, time.Since(connectStart))
	pooled := &Pooled[C]{
		pool: pool,
		Conn: conn,
	}
	now := monotonicNow()
	pooled.timeUsed.set(now)
	pooled.timeCreated.set(now)
	return pooled, nil
}

func (pool *Pool[C]) getFromSettingsStack(settings *connstate.Settings) *Pooled[C] {
	var start uint32
	if settings == nil {
		start = uint32(pool.freshStatesStack.Load())
	} else {
		start = settings.Bucket() & stackMask
	}

	for i := uint32(0); i <= stackMask; i++ {
		pos := (i + start) & stackMask
		if conn := pool.pop(&pool.states[pos]); conn != nil {
			return conn
		}
	}
	return nil
}

func (pool *Pool[C]) closedConn() {
	_ = pool.active.Add(-1)
}

func (pool *Pool[C]) getNew(ctx context.Context) (*Pooled[C], error) {
	for {
		open := pool.active.Load()
		if open >= pool.capacity.Load() {
			return nil, nil
		}

		if pool.active.CompareAndSwap(open, open+1) {
			conn, err := pool.connNew(ctx)
			if err != nil {
				pool.closedConn()
				return nil, err
			}
			return conn, nil
		}
	}
}

// get returns a pooled connection with no settings applied.
func (pool *Pool[C]) get(ctx context.Context) (*Pooled[C], error) {
	pool.Metrics.getCount.Add(1)

	// Track demand: increment at start, decrement on error (success decrements in put on Recycle)
	newRequested := pool.requested.Add(1)
	// Update peak demand for accurate demand tracking (captures bursts that sampling might miss)
	for {
		peak := pool.peakRequested.Load()
		if newRequested <= peak || pool.peakRequested.CompareAndSwap(peak, newRequested) {
			break
		}
	}
	returnErr := func(err error) (*Pooled[C], error) {
		pool.requested.Add(-1)
		return nil, err
	}

	// best case: if there's a connection in the clean stack, return it right away
	if conn := pool.pop(&pool.clean); conn != nil {
		if err := pool.refuseIfSealed(conn); err != nil {
			return returnErr(err)
		}
		pool.borrowed.Add(1)
		if pool.config.onBorrow != nil {
			pool.config.onBorrow()
		}
		pool.otelConnectionCount.Add(ctx, 1, dbconv.ClientConnectionStateUsed)
		return conn, nil
	}

	// check if we have enough capacity to open a brand-new connection to return
	conn, err := pool.getNew(ctx)
	if err != nil {
		return returnErr(err)
	}
	// if we don't have capacity, try popping a connection from any of the settings stacks
	if conn == nil {
		conn = pool.getFromSettingsStack(nil)
	}
	// if there are no connections in the settings stacks and we've lent out connections
	// to other clients, wait until one of the connections is returned
	if conn == nil {
		closeChan := pool.close.Load()
		if closeChan == nil {
			return returnErr(ErrPoolClosed)
		}

		start := time.Now()
		conn, err = pool.wait.waitForConn(ctx, nil, *closeChan)
		if err != nil {
			return returnErr(pool.waitErr(err))
		}
		pool.recordWait(start)
	}
	// no connections available and no connections to wait for (pool is closed)
	if conn == nil {
		if err := pool.sealError(); err != nil {
			return returnErr(err)
		}
		return returnErr(ErrTimeout)
	}

	// if the connection we've acquired has settings applied, we must reset them before returning
	if settings := conn.Conn.Settings(); settings != nil && !settings.IsEmpty() {
		pool.Metrics.resetState.Add(1)

		err = conn.Conn.ResetAllSettings(ctx)
		if err != nil {
			conn.Close()
			err = pool.connReopen(ctx, conn, monotonicNow())
			if err != nil {
				pool.closedConn()
				return returnErr(err)
			}
		}
	}

	if err := pool.refuseIfSealed(conn); err != nil {
		return returnErr(err)
	}
	pool.borrowed.Add(1)
	if pool.config.onBorrow != nil {
		pool.config.onBorrow()
	}
	pool.otelConnectionCount.Add(ctx, 1, dbconv.ClientConnectionStateUsed)
	return conn, nil
}

// getWithSettings returns a connection from the pool with the given settings applied.
func (pool *Pool[C]) getWithSettings(ctx context.Context, settings *connstate.Settings) (*Pooled[C], error) {
	pool.Metrics.getWithStateCount.Add(1)

	// Track demand: increment at start, decrement on error (success decrements in put on Recycle)
	newRequested := pool.requested.Add(1)
	// Update peak demand for accurate demand tracking (captures bursts that sampling might miss)
	for {
		peak := pool.peakRequested.Load()
		if newRequested <= peak || pool.peakRequested.CompareAndSwap(peak, newRequested) {
			break
		}
	}
	returnErr := func(err error) (*Pooled[C], error) {
		pool.requested.Add(-1)
		return nil, err
	}

	bucket := settings.Bucket() & stackMask

	var err error
	// best case: check if there's a connection in the settings stack where our settings belongs
	conn := pool.pop(&pool.states[bucket])
	// if there's no connection with our settings, try popping a clean connection
	if conn == nil {
		conn = pool.pop(&pool.clean)
	}
	// otherwise try opening a brand new connection and we'll apply the settings to it
	if conn == nil {
		conn, err = pool.getNew(ctx)
		if err != nil {
			return returnErr(err)
		}
	}
	// try on the _other_ settings stacks, even if we have to reset the settings for the returned
	// connection
	if conn == nil {
		conn = pool.getFromSettingsStack(settings)
	}
	// no connections anywhere in the pool; if we've lent out connections to other clients
	// wait for one of them
	if conn == nil {
		closeChan := pool.close.Load()
		if closeChan == nil {
			return returnErr(ErrPoolClosed)
		}

		start := time.Now()
		conn, err = pool.wait.waitForConn(ctx, settings, *closeChan)
		if err != nil {
			return returnErr(pool.waitErr(err))
		}
		pool.recordWait(start)
	}
	// no connections available and no connections to wait for (pool is closed)
	if conn == nil {
		if err := pool.sealError(); err != nil {
			return returnErr(err)
		}
		return returnErr(ErrTimeout)
	}

	// ensure that the settings applied to the connection matches the one we want
	connSettings := conn.Conn.Settings()
	if connSettings != settings {
		// if there's other settings applied, reset them before applying our settings
		if connSettings != nil && !connSettings.IsEmpty() {
			pool.Metrics.diffState.Add(1)

			err = conn.Conn.ResetAllSettings(ctx)
			if err != nil {
				conn.Close()
				err = pool.connReopen(ctx, conn, monotonicNow())
				if err != nil {
					pool.closedConn()
					return returnErr(err)
				}
			}
		}
		// Apply the requested settings. If the idle socket died, reconnect this
		// same pooled slot and hydrate the fresh PostgreSQL session with the
		// requested settings instead of selecting another potentially dead idle
		// connection.
		if err := pool.applySettingsWithReconnect(ctx, conn, settings); err != nil {
			return returnErr(err)
		}
	} else if settings.NeedsReapplyOnReuse() {
		// Refresh role OIDs without replaying already-matching GUCs.
		if err := pool.applySettingsWithReconnect(ctx, conn, settings); err != nil {
			return returnErr(err)
		}
	}

	if err := pool.refuseIfSealed(conn); err != nil {
		return returnErr(err)
	}
	pool.borrowed.Add(1)
	if pool.config.onBorrow != nil {
		pool.config.onBorrow()
	}
	pool.otelConnectionCount.Add(ctx, 1, dbconv.ClientConnectionStateUsed)
	return conn, nil
}

// applySettingsWithReconnect applies desired settings and repairs a stale idle
// socket in place. A fresh PostgreSQL session starts clean, so desired must be
// applied successfully before the pooled slot can be handed to the caller or
// returned to a settings bucket.
//
// The temp_buffers freeze gets the same treatment as a stale socket: a backend
// whose FAILED temp statement latched local buffers (the latch is not
// transactional, so the failure-path recycle keeps it untainted — see
// mterrors.IsTempBuffersFreeze) rejects any later SET temp_buffers replay for
// the life of the process. The slot is checkout-time with no client work yet,
// so replacing the backend and reapplying is safe and the borrower never sees
// the error.
func (pool *Pool[C]) applySettingsWithReconnect(ctx context.Context, conn *Pooled[C], desired *connstate.Settings) error {
	err := conn.Conn.ApplySettings(ctx, desired)
	if err == nil {
		return nil
	}
	if !mterrors.IsConnectionError(err) && !mterrors.IsTempBuffersFreeze(err) {
		conn.Close()
		pool.closedConn()
		return err
	}

	conn.Close()
	if err := pool.connReopen(ctx, conn, monotonicNow()); err != nil {
		pool.closedConn()
		return err
	}
	if err := conn.Conn.ApplySettings(ctx, desired); err != nil {
		conn.Close()
		pool.closedConn()
		return err
	}
	return nil
}

// SetCapacity changes the capacity (number of open connections) on the pool.
// This is a non-blocking operation: capacity is set immediately, and idle
// connections are closed aggressively. Any remaining over-capacity connections
// will be closed when they are recycled back to the pool.
//
// This design ensures the rebalancer is never blocked waiting for borrowed
// connections to be returned.
func (pool *Pool[C]) SetCapacity(_ context.Context, newcap int64) error {
	pool.capacityMu.Lock()
	defer pool.capacityMu.Unlock()
	return pool.setCapacity(newcap)
}

// setCapacity is the internal implementation for SetCapacity; it must be called
// with pool.capacityMu being held.
func (pool *Pool[C]) setCapacity(newcap int64) error {
	if newcap < 0 {
		panic("negative capacity")
	}

	oldcap := pool.capacity.Swap(newcap)
	if oldcap == newcap {
		return nil
	}

	// Update the idle count to match the new capacity
	defer pool.setIdleCount()

	if newcap > oldcap {
		// Capacity increased: proactively create connections for any waiters.
		// This ensures waiters don't have to wait for existing connections to be recycled.
		pool.satisfyWaitersOnCapacityIncrease()
	} else {
		// Capacity decreased: close idle connections to get closer to new capacity.
		// Don't wait for borrowed connections - they will be closed on recycle
		// via closeOnOverCapacity() in tryReturnConn().
		for pool.active.Load() > newcap {
			// Try closing from connections which are currently idle in the stacks
			conn := pool.getFromSettingsStack(nil)
			if conn == nil {
				conn = pool.pop(&pool.clean)
			}
			if conn == nil {
				// No idle connections available to close.
				// Remaining over-capacity connections will be closed when recycled.
				break
			}
			conn.Close()
			pool.closedConn()
		}
	}

	return nil
}

// satisfyWaitersOnCapacityIncrease creates new connections for waiting clients
// when capacity has been increased. This is called from setCapacity.
func (pool *Pool[C]) satisfyWaitersOnCapacityIncrease() {
	// Create connections for waiters while we have capacity and waiters
	for pool.wait.waiting() > 0 {
		conn, err := pool.getNew(pool.ctx)
		if err != nil {
			// Connection creation failed, stop trying
			return
		}
		if conn == nil {
			// No capacity available (active >= capacity), stop
			return
		}
		// Try to hand the connection to a waiter
		if !pool.wait.tryReturnConn(conn) {
			// No more waiters, push connection to idle stack
			pool.clean.Push(conn)
			return
		}
	}
}

func (pool *Pool[C]) closeIdleResources(now time.Time) {
	timeout := pool.IdleTimeout()
	if timeout == 0 {
		return
	}
	if pool.Capacity() == 0 {
		return
	}

	mono := monotonicFromTime(now)

	closeInStack := func(s *connStack[C]) {
		// Take every expired connection out of the stack before closing it.
		// A closed connection left linked stays there, still holding its
		// buffers, until a client pops down to it. In a pool whose demand
		// never drains the stack that never happens, and every pass would
		// bury more closed connections under the replacements pushed on top.
		// PopFirst marks a connection expired and unlinks it under the same
		// stack mutex, so clients never find an expired connection.
		// see: timestamp.expired
		var expired []*Pooled[C]
		for {
			conn, _, ok := s.PopFirst(func(conn *Pooled[C]) bool {
				return conn.timeUsed.expired(mono, timeout)
			})
			if !ok {
				break
			}
			expired = append(expired, conn)
		}

		// Close outside the stack mutex: Close does network I/O, and clients
		// take that mutex on every Get and Recycle.
		for _, conn := range expired {
			pool.Metrics.idleClosed.Add(1)

			conn.Close()
			pool.closedConn()
		}

		// Create the replacement connections outside the stack mutex too:
		// tryReturnConn may Push to this same stack, and sync.Mutex is not
		// reentrant.
		for range expired {
			c, err := pool.getNew(pool.ctx)
			if err != nil || c == nil {
				return
			}
			pool.tryReturnConn(c)
		}
	}

	for i := 0; i <= stackMask; i++ {
		closeInStack(&pool.states[i])
	}
	closeInStack(&pool.clean)
}

// Requested returns the current demand (pending connection requests + borrowed connections).
// This is used for demand tracking: it represents how many connections would be needed
// if all current requests were served immediately.
func (pool *Pool[C]) Requested() int64 {
	return pool.requested.Load()
}

// PeakRequestedAndReset returns the peak demand since the last reset and resets the peak.
// This captures burst demand that point-in-time sampling might miss. For accurate demand
// tracking, call this method periodically to get the peak demand over an interval.
//
// The peak is reset to the current requested count, not zero: connections held
// across the whole interval (e.g. a long transaction on a reserved conn) are
// still demand even though no new Get raised the peak.
func (pool *Pool[C]) PeakRequestedAndReset() int64 {
	return pool.peakRequested.Swap(pool.requested.Load())
}

// Waiting returns the number of clients currently waiting for a connection.
func (pool *Pool[C]) Waiting() int {
	return pool.wait.waiting()
}

// Stats returns pool statistics.
func (pool *Pool[C]) Stats() PoolStats {
	return PoolStats{
		Active:    pool.active.Load(),
		Borrowed:  pool.borrowed.Load(),
		Idle:      pool.active.Load() - pool.borrowed.Load(),
		Capacity:  pool.capacity.Load(),
		Available: pool.Available(),
		Requested: pool.requested.Load(),
		Waiting:   pool.wait.waiting(),
	}
}

// PoolStats contains pool statistics.
type PoolStats struct {
	Active    int64 // Total connections
	Borrowed  int64 // Connections borrowed by clients
	Idle      int64 // Connections available in pool
	Capacity  int64 // Maximum connections
	Available int64 // Connections available for immediate use
	Requested int64 // Pending requests + borrowed (demand)
	Waiting   int   // Clients waiting for a connection
}
