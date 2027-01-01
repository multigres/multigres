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
	"time"

	"github.com/multigres/multigres/go/services/multipooler/internal/pools/admin"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/reserved"
)

// PoolManager defines the interface for connection pool management.
// Each user gets their own RegularPool and ReservedPool that connect
// directly as that user (with SCRAM passthrough), eliminating the need
// for SET ROLE.
//
// This interface is useful for testing components that depend on the manager,
// allowing them to use mock implementations.
//
// Example usage in tests:
//
//	type mockManager struct {
//	    connpoolmanager.PoolManager // embed for default nil implementations
//	    // override specific methods as needed
//	}
type PoolManager interface {
	// Open initializes all connection pools with the given connection configuration.
	// Connection settings (socket file, host, port, database) come from connConfig,
	// while credentials are managed internally via viper flags.
	Open(ctx context.Context, connConfig *ConnectionConfig)

	// Close shuts down all connection pools. This is a terminal close.
	Close()

	// CloseForReopen closes all pools as the first half of a reopen (a Close
	// immediately followed by an Open, e.g. to refresh stale file descriptors
	// after a PostgreSQL restart). It must be paired with a subsequent Open.
	// Unlike Close, it marks the close as transient so connection requests
	// racing the reopen wait for the Open and retry, rather than failing.
	CloseForReopen()

	// PgUser returns the configured PostgreSQL user for system queries.
	PgUser() string

	// PgDatabase returns the configured PostgreSQL database for system queries.
	PgDatabase() string

	// PgPassword returns the resolved PostgreSQL password and an "ok" flag
	// indicating whether a password source was successfully resolved at
	// startup. !ok means ResolvePgPassword has not run successfully and
	// should be treated as an invariant violation by callers (production
	// startup guarantees Resolve runs first).
	PgPassword() (string, bool)

	// --- Admin Pool Operations ---

	// GetAdminConn acquires an admin connection from the pool.
	GetAdminConn(ctx context.Context) (admin.PooledConn, error)

	// --- Regular Pool Operations ---

	// GetRegularConn acquires a regular connection for the specified user,
	// optionally carrying SCRAM passthrough keys from the caller's session.
	// Keys may be nil for admin/internal callers, which dial as the admin
	// user with its password. When non-nil, keys are consumed only
	// when this call triggers first-time user-pool creation; subsequent
	// calls reuse the existing pool regardless of the keys they pass.
	GetRegularConn(ctx context.Context, user string, clientKey, serverKey []byte) (regular.PooledConn, error)

	// GetRegularConnWithSettings is GetRegularConn that additionally applies
	// per-session settings. Settings are provided as a map and internally
	// converted via the shared SettingsCache.
	GetRegularConnWithSettings(ctx context.Context, settings map[string]string, user string, clientKey, serverKey []byte) (regular.PooledConn, error)

	// --- Reserved Pool Operations ---

	// NewReservedConn creates a new reserved connection for the specified
	// user, optionally carrying SCRAM passthrough keys. Settings are
	// provided as a map and internally converted via the shared
	// SettingsCache. Optional ReservedConnOption values configure
	// validate-with-retry behavior. Key-consumption semantics match
	// GetRegularConn. The connection is returned in use, as from
	// GetReservedConn, with the done function that ends that use. A caller
	// that holds the connection for its whole life passes
	// reserved.WithoutDone() and discards done. done is never nil: on error
	// it does nothing.
	NewReservedConn(ctx context.Context, settings map[string]string, user string, clientKey, serverKey []byte, opts ...reserved.ReservedConnOption) (conn *reserved.Conn, done func(), err error)

	// NewLogicalReplicationConn opens a dedicated, session-pinned backend with
	// replication=database in its startup packet (for the protocol tunnel /
	// slot management). SCRAM passthrough key semantics match NewReservedConn.
	// The connection is in use until it is released, so no done function is
	// returned.
	NewLogicalReplicationConn(ctx context.Context, user string, clientKey, serverKey []byte) (*reserved.Conn, error)

	// GetReservedConn retrieves an existing reserved connection by ID for the
	// specified user and takes its lock for the caller's operation, waiting,
	// for as long as ctx allows, for an operation already running on it. The
	// caller must call the returned done function when its operation has
	// finished: until then the inactivity timeout does not reap the connection
	// and no other operation can use it. done is never nil, and calling it
	// more than once is harmless. The error is reserved.ErrConnNotFound if the
	// reservation is gone, or one that wraps reserved.ErrConnInUse if ctx ended
	// during the wait (see reserved.Pool.Get).
	GetReservedConn(ctx context.Context, connID int64, user string) (conn *reserved.Conn, done func(), err error)

	// KillReservedConn terminates the backend of a reserved connection and
	// ends the reservation, whether or not an operation is running on it. It
	// does not wait for the connection's lock: its job is to interrupt
	// whatever holds it. Returns false if the reservation was already gone.
	KillReservedConn(ctx context.Context, connID int64, user string) bool

	// --- Drain ---

	// AddAdmitted counts a request the query server admitted, which may not
	// hold a connection yet, until RemoveAdmitted: a request that will reserve
	// a connection (reservation) as a reserved connection, any other as a
	// single-query borrow. The drains then wait for it as for a connection
	// already lent, so a request admitted just before a drain began, still
	// waiting for its connection, cannot escape the drain.
	AddAdmitted(reservation bool)

	// RemoveAdmitted uncounts a request AddAdmitted counted.
	RemoveAdmitted(reservation bool)

	// WaitForDrain blocks until all lent connections have been returned, and
	// every admitted request removed, or ctx is cancelled.
	// Used during graceful shutdown to wait for in-flight queries to complete.
	WaitForDrain(ctx context.Context) error

	// WaitForReservedDrain blocks until all RESERVED connections (transactions,
	// temp tables, portals, COPY), and every admitted request that will
	// reserve one, have been released or ctx is cancelled. It
	// ignores transient single-query borrows, so the first stage of a graceful
	// drain can wait for transactions while still serving single queries.
	WaitForReservedDrain(ctx context.Context) error

	// SealPools seals every user pool, and every one created until
	// UnsealPools: a sealed pool lends nothing, refuses requests (and wakes
	// the waiting ones) with err, closes its idle connections, and closes a
	// connection returned to it. A drain that runs out of time seals the
	// pools (see poolerserver drain.go).
	SealPools(err error)

	// UnsealPools lets the user pools lend connections again.
	UnsealPools()

	// KillLent terminates the backends of the connections the user pools
	// still lend, reserved and regular, except logical-replication tunnels,
	// and waits up to timeout for each to exit. It returns how many it
	// terminated, and an error if any backend may still be running or ctx
	// ended first. The admin pool is not touched.
	KillLent(ctx context.Context, timeout time.Duration) (int, error)

	// --- Stats ---

	// Stats returns statistics for all pools.
	Stats() ManagerStats

	// CredentialQueryRecorder returns a narrow recorder for auth-path
	// observations made by the gRPC service. May return nil when the
	// manager is unopened or metric init failed; the underlying *Metrics
	// receiver is nil-safe, so callers can treat nil as the noop sink.
	CredentialQueryRecorder() CredentialQueryRecorder
}

// CredentialQueryRecorder records credential-query latency and error-type
// labels. Implemented by *Metrics; declared as an interface so callers
// (e.g. grpcpoolerservice) do not couple to the full pool-manager metrics
// surface.
type CredentialQueryRecorder interface {
	RecordCredentialQuery(ctx context.Context, d time.Duration, errorType string)
}

// Compile-time check that Manager implements PoolManager.
var _ PoolManager = (*Manager)(nil)
