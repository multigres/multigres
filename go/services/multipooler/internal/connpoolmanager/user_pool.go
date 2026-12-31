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

package connpoolmanager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/services/multipooler/internal/connstate"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/admin"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/reserved"
)

// UserPool manages connection pools for a specific user.
// Each user gets their own RegularPool and ReservedPool that connect
// directly as that user (with SCRAM passthrough), eliminating the need
// for SET ROLE.
type UserPool struct {
	username     string
	regularPool  *regular.Pool
	reservedPool *reserved.Pool
	adminPool    *admin.Pool // Shared reference for kill operations
	logger       *slog.Logger

	// Demand tracking for rebalancer
	regularDemandTracker  *DemandTracker
	reservedDemandTracker *DemandTracker

	// Last activity timestamp (Unix nanos) for garbage collection
	lastActivity atomic.Int64

	// acqMu serialises acquisitions against garbage collection. Every
	// acquire path holds it for read while it borrows; tryMarkInactive takes
	// it for write (TryLock, never blocking) to decide "idle" and set closing
	// in one step, so no acquisition can slip in between the check and the
	// close. closing is written only under the write lock; it is atomic so
	// the manager's lock-free lookup can skip a pool GC has already claimed.
	acqMu   sync.RWMutex
	closing atomic.Bool

	mu sync.Mutex
	// lastLoggedRegularCap and lastLoggedReservedCap are the capacities from
	// the most recent SetCapacity log line, seeded from the pool's
	// construction-time capacities so the first rebalance tick that just
	// re-asserts them doesn't log too. SetCapacity is called every rebalance
	// cycle (config.RebalanceInterval) regardless of whether the allocation
	// actually changed; without this, "user pool capacity updated" would log
	// at INFO on every cycle even when nothing moved.
	lastLoggedRegularCap  int64
	lastLoggedReservedCap int64
	closed                bool
}

// UserPoolConfig holds configuration for creating a UserPool.
type UserPoolConfig struct {
	// ClientConfig is the PostgreSQL connection configuration.
	// The User field specifies the PostgreSQL user for this pool.
	ClientConfig *client.Config

	// AdminPool is the shared admin pool for kill operations.
	AdminPool *admin.Pool

	// RegularPoolConfig is the configuration for the regular connection pool.
	RegularPoolConfig *connpool.Config

	// ReservedPoolConfig is the configuration for the reserved pool's underlying connection pool.
	ReservedPoolConfig *connpool.Config

	// ReservedInactivityTimeout is how long a reserved connection can stay idle (no operation
	// running on it) before being killed. This is typically more aggressive (e.g., 30s) than pool idle timeout.
	ReservedInactivityTimeout time.Duration

	// DemandWindow is how far back to consider when calculating peak demand.
	// Set to 0 to disable demand tracking.
	// Example: 30s means "allocate based on peak demand over the last 30 seconds"
	DemandWindow time.Duration

	// RebalanceInterval is how often the rebalancer runs.
	// Number of demand tracking buckets = DemandWindow / RebalanceInterval.
	RebalanceInterval time.Duration

	// Logger for pool operations.
	Logger *slog.Logger

	// OnBorrow is called after a regular connection is borrowed from any pool (optional).
	OnBorrow func()

	// OnRecycle is called after a regular connection is returned to any pool (optional).
	OnRecycle func()

	// OnReserve is called after a new reserved connection is created (optional).
	OnReserve func()

	// OnRelease is called after a reserved connection is released or killed (optional).
	OnRelease func()

	// SettingsCache interns the gateway's authoritative session settings when
	// a reserved connection is relabeled at clean release.
	SettingsCache *connstate.SettingsCache
}

// NewUserPool creates a new UserPool for the given user.
// The pool connects directly as the user, with SCRAM passthrough.
// Returns an error if demand tracker configuration is invalid.
func NewUserPool(ctx context.Context, config *UserPoolConfig) (*UserPool, error) {
	logger := config.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("user", config.ClientConfig.User)

	// Wire OnBorrow/OnRecycle callbacks into both regular and reserved pool configs.
	if config.OnBorrow != nil {
		config.RegularPoolConfig.OnBorrow = config.OnBorrow
	}
	if config.OnRecycle != nil {
		config.RegularPoolConfig.OnRecycle = config.OnRecycle
	}

	// Create regular pool for this user
	regularPool := regular.NewPool(ctx, &regular.PoolConfig{
		ClientConfig:   config.ClientConfig,
		ConnPoolConfig: config.RegularPoolConfig,
		AdminPool:      config.AdminPool,
	})
	regularPool.Open()

	// Create reserved pool for this user (it manages its own internal regular pool)
	// InactivityTimeout kills reserved connections if the client that reserved them
	// hasn't used them for this duration (typically aggressive, e.g., 30s).
	// The ReservedPoolConfig.IdleTimeout is for the underlying pool (less aggressive, e.g., 5min).
	reservedPool := reserved.NewPool(ctx, &reserved.PoolConfig{
		InactivityTimeout: config.ReservedInactivityTimeout,
		Logger:            logger,
		OnReserve:         config.OnReserve,
		OnRelease:         config.OnRelease,
		SettingsCache:     config.SettingsCache,
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig:   config.ClientConfig,
			ConnPoolConfig: config.ReservedPoolConfig,
			AdminPool:      config.AdminPool,
		},
	})

	// Create demand trackers for rebalancer (if demand tracking is enabled).
	// We use PeakRequestedAndReset instead of Requested to capture burst demand that
	// point-in-time sampling would miss (e.g., short-lived queries that complete between samples).
	var regularDemandTracker, reservedDemandTracker *DemandTracker
	if config.DemandWindow > 0 && config.RebalanceInterval > 0 {
		var err error
		regularDemandTracker, err = NewDemandTracker(&DemandTrackerConfig{
			DemandWindow:      config.DemandWindow,
			RebalanceInterval: config.RebalanceInterval,
			Sampler:           regularPool.PeakRequestedAndReset,
		})
		if err != nil {
			regularPool.Close()
			reservedPool.Close()
			return nil, fmt.Errorf("create regular demand tracker: %w", err)
		}

		reservedDemandTracker, err = NewDemandTracker(&DemandTrackerConfig{
			DemandWindow:      config.DemandWindow,
			RebalanceInterval: config.RebalanceInterval,
			Sampler:           reservedPool.PeakRequestedAndReset,
		})
		if err != nil {
			regularPool.Close()
			reservedPool.Close()
			return nil, fmt.Errorf("create reserved demand tracker: %w", err)
		}
	}

	logger.InfoContext(ctx, "user pool created",
		"regular_capacity", config.RegularPoolConfig.Capacity,
		"reserved_capacity", config.ReservedPoolConfig.Capacity)

	up := &UserPool{
		username:              config.ClientConfig.User,
		regularPool:           regularPool,
		reservedPool:          reservedPool,
		adminPool:             config.AdminPool,
		logger:                logger,
		regularDemandTracker:  regularDemandTracker,
		reservedDemandTracker: reservedDemandTracker,
		lastLoggedRegularCap:  config.RegularPoolConfig.Capacity,
		lastLoggedReservedCap: config.ReservedPoolConfig.Capacity,
	}
	up.lastActivity.Store(time.Now().UnixNano())
	return up, nil
}

// Username returns the username for this pool.
func (p *UserPool) Username() string {
	return p.username
}

// touchActivity updates the last activity timestamp.
// Called internally when a connection is acquired.
func (p *UserPool) touchActivity() {
	p.lastActivity.Store(time.Now().UnixNano())
}

// LastActivity returns the last activity timestamp (Unix nanos).
// Used by the rebalancer for garbage collection.
func (p *UserPool) LastActivity() int64 {
	return p.lastActivity.Load()
}

// HasCheckedOutConns reports whether any connection is currently lent out:
// a regular conn mid-statement or a reserved conn held by a client. Such a
// pool is in use regardless of lastActivity, which is touched only on
// acquire — a long-lived holder (e.g. the pubsub LISTEN conn) never touches it.
//
// The reserved side counts borrows from the reserved pool's underlying
// regular pool rather than registered reserved conns: a reserved conn holds
// its borrowed slot from before validation/dialing until release, so this is
// a superset of the registered set and also covers setup in progress.
func (p *UserPool) HasCheckedOutConns() bool {
	return p.regularPool.Stats().Borrowed > 0 || p.reservedPool.Stats().RegularPool.Borrowed > 0
}

// IsClosing reports whether garbage collection has claimed this pool. A
// closing pool refuses new acquisitions with connpool.ErrPoolClosed; callers
// should look up a fresh pool instead.
func (p *UserPool) IsClosing() bool {
	return p.closing.Load()
}

// tryMarkInactive atomically decides whether this pool may be garbage
// collected. It succeeds — and blocks all further acquisitions — only when no
// acquisition is in flight, the last acquire predates cutoff, and no
// connection is checked out. It never blocks: an in-flight acquisition makes
// TryLock fail, which is the correct answer ("busy") for this cycle.
func (p *UserPool) tryMarkInactive(cutoff int64) bool {
	if !p.acqMu.TryLock() {
		return false
	}
	defer p.acqMu.Unlock()
	if p.closing.Load() || p.LastActivity() >= cutoff || p.HasCheckedOutConns() {
		return false
	}
	p.closing.Store(true)
	return true
}

// acquire runs op under the acquisition read lock so it cannot interleave
// with tryMarkInactive. It records activity and refuses pools GC has claimed.
func acquire[T any](p *UserPool, op func() (T, error)) (T, error) {
	p.acqMu.RLock()
	defer p.acqMu.RUnlock()
	if p.closing.Load() {
		var zero T
		return zero, connpool.ErrPoolClosed
	}
	p.touchActivity()
	return op()
}

// RegularDemand returns the peak demand for regular connections over the sliding window.
// It also rotates the demand tracker to the next bucket, aging out old data.
// This should be called once per rebalance cycle. Returns 0 if demand tracking is disabled.
func (p *UserPool) RegularDemand() int64 {
	if p.regularDemandTracker == nil {
		return 0
	}
	return p.regularDemandTracker.GetPeakAndRotate()
}

// ReservedDemand returns the peak demand for reserved connections over the sliding window.
// It also rotates the demand tracker to the next bucket, aging out old data.
// This should be called once per rebalance cycle. Returns 0 if demand tracking is disabled.
func (p *UserPool) ReservedDemand() int64 {
	if p.reservedDemandTracker == nil {
		return 0
	}
	return p.reservedDemandTracker.GetPeakAndRotate()
}

// GetRegularConn acquires a regular connection from the pool.
// The connection is already authenticated as the pool's user.
func (p *UserPool) GetRegularConn(ctx context.Context) (regular.PooledConn, error) {
	return acquire(p, func() (regular.PooledConn, error) { return p.regularPool.Get(ctx) })
}

// GetRegularConnWithSettings acquires a regular connection with the given settings.
// The connection is already authenticated as the pool's user.
func (p *UserPool) GetRegularConnWithSettings(ctx context.Context, settings *connstate.Settings) (regular.PooledConn, error) {
	return acquire(p, func() (regular.PooledConn, error) { return p.regularPool.GetWithSettings(ctx, settings) })
}

// reservedUse pairs a reserved connection with the done function that ends
// the caller's use of it, so that the two travel as one value through the
// generic acquire and withReopenRetry helpers.
type reservedUse struct {
	conn *reserved.Conn
	done func()
}

// unpack returns the pair. done is never nil: a zero reservedUse, which is
// what the helpers return alongside an error, yields one that does nothing.
func (u reservedUse) unpack() (*reserved.Conn, func()) {
	if u.done == nil {
		return u.conn, noopDone
	}
	return u.conn, u.done
}

// noopDone is the done function returned when there is no reserved connection
// whose use it could end. It lets a caller defer done before it has looked at
// the error.
func noopDone() {}

// NewReservedConn creates a new reserved connection for transactions or portal operations.
// The connection is already authenticated as the pool's user. Optional
// ReservedConnOption values configure validate-with-retry behavior. The
// connection is returned in use, with the done function that ends that use
// (see reserved.Pool.NewConn). done is never nil.
func (p *UserPool) NewReservedConn(ctx context.Context, settings *connstate.Settings, opts ...reserved.ReservedConnOption) (conn *reserved.Conn, done func(), err error) {
	use, err := acquire(p, func() (reservedUse, error) {
		conn, done, err := p.reservedPool.NewConn(ctx, settings, opts...)
		return reservedUse{conn: conn, done: done}, err
	})
	conn, done = use.unpack()
	return conn, done, err
}

// NewLogicalReplicationConn returns a Postgres connection opened with
// replication=database in startup parameters and tagged with
// ReasonLogicalReplication. The connection is checked out from this user's
// reserved pool and authenticates as this user — required because the
// replication=database startup parameter is rejected for roles without the
// REPLICATION attribute.
func (p *UserPool) NewLogicalReplicationConn(ctx context.Context) (*reserved.Conn, error) {
	return acquire(p, func() (*reserved.Conn, error) { return p.reservedPool.NewLogicalReplicationConn(ctx) })
}

// GetReservedConn retrieves an existing reserved connection by ID and takes its
// lock until the caller calls the returned done function, waiting, for as long
// as ctx allows, for an operation already running on it (see
// reserved.Pool.Get). Returns reserved.ErrConnNotFound if the connection is not
// found or has timed out, and an error that wraps reserved.ErrConnInUse if ctx
// ended during the wait. done is never nil.
func (p *UserPool) GetReservedConn(ctx context.Context, connID int64) (conn *reserved.Conn, done func(), err error) {
	p.touchActivity()
	return p.reservedPool.Get(ctx, connID)
}

// KillReservedConn terminates the backend of a reserved connection and ends
// the reservation without waiting for its lock (see
// reserved.Pool.KillConnection). Returns false if the reservation was already
// gone.
func (p *UserPool) KillReservedConn(ctx context.Context, connID int64) bool {
	return p.reservedPool.KillConnection(ctx, connID) == nil
}

// Seal stops both pools from lending connections until Unseal (see
// connpool.Pool.Seal).
func (p *UserPool) Seal(err error) {
	p.regularPool.Seal(err)
	p.reservedPool.Seal(err)
}

// Unseal lets both pools lend connections again.
func (p *UserPool) Unseal() {
	p.regularPool.Unseal()
	p.reservedPool.Unseal()
}

// KillLent terminates the backends of the connections still lent, reserved
// and regular, except logical-replication tunnels, and confirms each kill (see
// reserved.Pool.KillAllForDrain and regular.Pool.KillOpen). Meant for a sealed
// pool, whose open regular connections are the lent ones.
func (p *UserPool) KillLent(ctx context.Context, timeout time.Duration) (int, error) {
	reservedKilled, reservedErr := p.reservedPool.KillAllForDrain(ctx, timeout)
	regularKilled, regularErr := p.regularPool.KillOpen(ctx, timeout)
	return reservedKilled + regularKilled, errors.Join(reservedErr, regularErr)
}

// Close closes both regular and reserved pools.
func (p *UserPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return
	}
	p.closed = true

	// Close reserved pool first (it has its own internal regular pool)
	p.reservedPool.Close()

	// Close regular pool
	p.regularPool.Close()

	p.logger.Info("user pool closed")
}

// Stats returns statistics for both pools.
func (p *UserPool) Stats() UserPoolStats {
	var regularDemand, reservedDemand int64
	if p.regularDemandTracker != nil {
		regularDemand = p.regularDemandTracker.Peak()
	}
	if p.reservedDemandTracker != nil {
		reservedDemand = p.reservedDemandTracker.Peak()
	}

	regularStats := p.regularPool.Stats()
	reservedStats := p.reservedPool.Stats()

	return UserPoolStats{
		Username:       p.username,
		Regular:        regularStats,
		Reserved:       reservedStats,
		RegularDemand:  regularDemand,
		ReservedDemand: reservedDemand,
		LastActivity:   p.lastActivity.Load(),
		WaitCount:      p.regularPool.WaitCount() + p.reservedPool.WaitCount(),
		WaitTime:       p.regularPool.WaitTime() + p.reservedPool.WaitTime(),
		GetCount:       p.regularPool.GetCount() + p.reservedPool.GetCount(),
		Waiting:        regularStats.Waiting + reservedStats.RegularPool.Waiting,
	}
}

// SetCapacity updates the capacity of both regular and reserved pools.
// This is a non-blocking operation: capacity is set immediately, idle connections
// are closed aggressively, and any remaining over-capacity connections are closed
// when they are recycled back to the pool.
func (p *UserPool) SetCapacity(ctx context.Context, regularCap, reservedCap int64) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return errors.New("pool is closed")
	}

	// Set regular pool capacity
	if err := p.regularPool.SetCapacity(ctx, regularCap); err != nil {
		return fmt.Errorf("regular pool: %w", err)
	}

	// Set reserved pool capacity
	if err := p.reservedPool.SetCapacity(ctx, reservedCap); err != nil {
		return fmt.Errorf("reserved pool: %w", err)
	}

	if regularCap != p.lastLoggedRegularCap || reservedCap != p.lastLoggedReservedCap {
		p.logger.InfoContext(ctx, "user pool capacity updated",
			"regular_capacity", regularCap,
			"reserved_capacity", reservedCap)
		p.lastLoggedRegularCap = regularCap
		p.lastLoggedReservedCap = reservedCap
	}

	return nil
}

// UserPoolStats holds statistics for a user's pools.
type UserPoolStats struct {
	Username       string
	Regular        connpool.PoolStats
	Reserved       reserved.PoolStats
	RegularDemand  int64 // Peak demand from tracker (0 if tracking not enabled)
	ReservedDemand int64 // Peak demand from tracker (0 if tracking not enabled)
	LastActivity   int64 // Unix nanos of last activity

	// Aggregate metrics across regular and reserved pools.
	WaitCount int64         // Total times a client had to wait for a connection
	WaitTime  time.Duration // Total time clients spent waiting for a connection
	GetCount  int64         // Total connections borrowed (Get() calls)
	Waiting   int           // Clients currently waiting for a connection
}
