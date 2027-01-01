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
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/fakepgserver"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/reserved"
	"github.com/multigres/multigres/go/tools/viperutil"
)

// resolveTestPgPassword wires a benign password source into the Config so
// Manager.Open does not panic on the missing-Resolve invariant. The fake
// server uses trust authentication, so the value itself is never consulted —
// only the source string matters to satisfy the invariant.
func resolveTestPgPassword(t *testing.T, config *Config) {
	t.Helper()
	t.Setenv(constants.PgPasswordEnvVar, "test-password")
	require.NoError(t, config.ResolvePgPassword())
}

// newTestManager creates a Manager configured for testing with the given fake server.
// No password configuration is needed since fakepgserver uses trust authentication,
// which simulates the production behavior of Unix socket trust auth.
func newTestManager(t *testing.T, server *fakepgserver.Server) *Manager {
	t.Helper()

	reg := viperutil.NewRegistry()
	config := NewConfig(reg)
	resolveTestPgPassword(t, config)

	manager := config.NewManager(slog.Default())
	manager.Open(context.Background(), &ConnectionConfig{
		SocketFile: server.ClientConfig().SocketFile,
		Host:       server.ClientConfig().Host,
		Port:       server.ClientConfig().Port,
		Database:   server.ClientConfig().Database,
	})

	return manager
}

func TestManager_Open(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	// Verify manager is open and admin pool is created.
	require.NotNil(t, manager.adminPool)
	require.NotNil(t, manager.settingsCache)
	assert.Equal(t, 0, manager.UserPoolCount())
	assert.False(t, manager.IsClosed())
}

func TestManager_Close(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)

	ctx := context.Background()

	// Get a connection to create a user pool.
	conn, err := manager.GetRegularConn(ctx, "testuser", nil, nil)
	require.NoError(t, err)
	conn.Recycle()

	// Verify user pool exists.
	assert.Equal(t, 1, manager.UserPoolCount())

	// Close the manager.
	manager.Close()

	// Verify closed state.
	assert.True(t, manager.IsClosed())
	assert.Equal(t, 0, manager.UserPoolCount())
	assert.Nil(t, manager.adminPool)
}

func TestManager_Close_Idempotent(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)

	// Double close should not panic.
	manager.Close()
	manager.Close()

	assert.True(t, manager.IsClosed())
}

func TestManager_GetAdminConn(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	// Get an admin connection.
	conn, err := manager.GetAdminConn(ctx)
	require.NoError(t, err)
	require.NotNil(t, conn)

	// Verify connection is working.
	assert.False(t, conn.Conn.IsClosed())

	conn.Recycle()
}

func TestManager_GetRegularConn(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	// Get a regular connection for a user.
	conn, err := manager.GetRegularConn(ctx, "testuser", nil, nil)
	require.NoError(t, err)
	require.NotNil(t, conn)

	// Verify connection is working.
	assert.False(t, conn.Conn.IsClosed())

	conn.Recycle()

	// Verify user pool was created.
	assert.True(t, manager.HasUserPool("testuser"))
}

func TestManager_GetRegularConn_EmptyUser(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	// Empty user should error.
	_, err := manager.GetRegularConn(ctx, "", nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "user cannot be empty")
}

func TestManager_GetRegularConn_ClosedManager(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	manager.Close()

	ctx := context.Background()

	// Closed manager should error.
	_, err := manager.GetRegularConn(ctx, "testuser", nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "manager is closed")
}

func TestManager_GetRegularConnWithSettings(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()

	// Accept SET and RESET commands.
	server.AddQueryPattern(`SELECT pg_catalog\.set_config\(.+\)`, &sqltypes.Result{})
	server.AddQueryPattern(`RESET .+`, &sqltypes.Result{})

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	settings := map[string]string{
		"search_path": "public",
	}

	// Get a connection with settings.
	conn, err := manager.GetRegularConnWithSettings(ctx, settings, "testuser", nil, nil)
	require.NoError(t, err)
	require.NotNil(t, conn)

	// Verify settings were applied.
	assert.NotNil(t, conn.Conn.Settings())

	conn.Recycle()

	// Verify SET was called.
	assert.Greater(t, server.GetPatternCalledNum(`SELECT pg_catalog\.set_config\(.+\)`), 0)
}

func TestManager_NewReservedConn(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	// Create a reserved connection.
	conn, _, err := manager.NewReservedConn(ctx, nil, "testuser", nil, nil)
	require.NoError(t, err)
	require.NotNil(t, conn)

	// Verify connection has a unique ID.
	assert.Greater(t, conn.ConnID(), int64(0))

	conn.Release(reserved.ReleaseCommit, nil) // ReleaseCommit
}

func TestManager_NewReservedConn_WithSettings(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()

	// Accept SET commands.
	server.AddQueryPattern(`SELECT pg_catalog\.set_config\(.+\)`, &sqltypes.Result{})

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	settings := map[string]string{
		"timezone": "UTC",
	}

	// Create a reserved connection with settings.
	conn, _, err := manager.NewReservedConn(ctx, settings, "testuser", nil, nil)
	require.NoError(t, err)
	require.NotNil(t, conn)

	conn.Release(reserved.ReleaseCommit, nil)

	// Verify SET was called.
	assert.Greater(t, server.GetPatternCalledNum(`SELECT pg_catalog\.set_config\(.+\)`), 0)
}

// testConnConfig returns a ConnectionConfig pointing at the fake server, used
// to drive a simulated reopen (the Open half) in these tests.
func testConnConfig(server *fakepgserver.Server) *ConnectionConfig {
	return &ConnectionConfig{
		SocketFile: server.ClientConfig().SocketFile,
		Host:       server.ClientConfig().Host,
		Port:       server.ClientConfig().Port,
		Database:   server.ClientConfig().Database,
	}
}

// TestWithReopenRetry_RetriesOnReopen covers the race in which
// reopenConnections (triggered by MonitorPostgres after a postgres restart)
// closes the user pool while a connection acquisition is already in-flight.
// CloseForReopen marks a reopen window; the helper must wait for the paired
// Open to complete and retry against the fresh pool rather than surfacing the
// transient ErrPoolClosed to the caller.
func TestWithReopenRetry_RetriesOnReopen(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	calls := 0
	result, err := withReopenRetry(ctx, manager, "testuser", nil, nil, func(_ *UserPool) (int, error) {
		calls++
		if calls == 1 {
			// Simulate reopenConnections running mid-flight: close the pools as
			// part of a reopen window, then complete the reopen (Open) from a
			// goroutine. withReopenRetry must wait the window out and retry.
			manager.CloseForReopen()
			go manager.Open(ctx, testConnConfig(server))
			return 0, connpool.ErrPoolClosed
		}
		return 42, nil
	})

	require.NoError(t, err)
	assert.Equal(t, 42, result)
	assert.Equal(t, 2, calls, "should have retried once after the reopen completed")
}

// TestWithReopenRetry_WaitsForReopenThenRetries covers the close-but-not-yet-open
// window from the lookup side: getOrCreateUserPool sees a closed manager and
// returns ErrManagerClosed (op never runs, so no pool is created against a
// half-open manager). Because a reopen window is open, the helper waits for the
// Open to finish and then succeeds.
func TestWithReopenRetry_WaitsForReopenThenRetries(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()
	manager.CloseForReopen() // window open, pools closed

	go func() {
		// Let withReopenRetry block on the reopen window before completing it.
		time.Sleep(20 * time.Millisecond)
		manager.Open(ctx, testConnConfig(server))
	}()

	calls := 0
	result, err := withReopenRetry(ctx, manager, "testuser", nil, nil, func(_ *UserPool) (int, error) {
		calls++
		return 99, nil
	})

	require.NoError(t, err)
	assert.Equal(t, 99, result)
	assert.Equal(t, 1, calls, "op runs once, only after the reopen completes")
}

// TestWithReopenRetry_SurfacesGenuineClose covers the terminal-shutdown case:
// the manager is closed mid-flight with no reopen window, so the original
// ErrPoolClosed must be surfaced rather than retried into a closed manager.
func TestWithReopenRetry_SurfacesGenuineClose(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	calls := 0
	_, err := withReopenRetry(context.Background(), manager, "testuser", nil, nil, func(_ *UserPool) (int, error) {
		calls++
		// Genuine shutdown racing the op: terminal Close, no reopen window.
		manager.Close()
		return 0, connpool.ErrPoolClosed
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, connpool.ErrPoolClosed)
	assert.Equal(t, 1, calls, "should not retry once the manager is terminally closed")
}

// TestWithReopenRetry_FailsFastOnPreClosedManager covers a manager that is
// already terminally closed before the call: getOrCreateUserPool short-circuits
// with ErrManagerClosed and op is never invoked.
func TestWithReopenRetry_FailsFastOnPreClosedManager(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	manager.Close()

	calls := 0
	_, err := withReopenRetry(context.Background(), manager, "testuser", nil, nil, func(_ *UserPool) (int, error) {
		calls++
		return 0, nil
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrManagerClosed)
	assert.Equal(t, 0, calls, "op must not run when the manager is already closed")
}

// TestWithReopenRetry_RetriesErrPoolClosedUpToCap ensures ErrPoolClosed retries
// (e.g. repeated eviction/reopen races against a manager that stays up) are
// bounded by maxPoolClosedRetries instead of looping forever.
func TestWithReopenRetry_RetriesErrPoolClosedUpToCap(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	calls := 0
	_, err := withReopenRetry(context.Background(), manager, "testuser", nil, nil, func(_ *UserPool) (int, error) {
		calls++
		return 0, connpool.ErrPoolClosed
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, connpool.ErrPoolClosed)
	assert.Equal(t, maxPoolClosedRetries+1, calls, "should retry up to the cap, then surface")
}

// TestWithReopenRetry_ReopenWaitHonorsContextCancellation verifies callers do
// not block forever if a reopen never completes: waiting on the reopen window
// must respect the request context's deadline.
func TestWithReopenRetry_ReopenWaitHonorsContextCancellation(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	manager.CloseForReopen() // window open and never completed

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	calls := 0
	_, err := withReopenRetry(ctx, manager, "testuser", nil, nil, func(_ *UserPool) (int, error) {
		calls++
		return 0, connpool.ErrPoolClosed
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	// op never runs: getOrCreateUserPool sees the closed manager and we wait on
	// the reopen window until ctx expires.
	assert.Equal(t, 0, calls, "op must not run while waiting for the reopen to complete")
}

// TestWithReopenRetry_TerminalCloseDuringReopenWakesWaiter verifies the
// preemption behavior the single lifecycle enum makes representable: if a
// terminal Close lands while a caller is blocked on an in-progress reopen
// window, the caller is woken, observes the now-terminal lifecycle, and
// surfaces ErrManagerClosed instead of blocking until its context expires.
func TestWithReopenRetry_TerminalCloseDuringReopenWakesWaiter(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	manager.CloseForReopen() // window open; pools torn down, no paired Open coming

	type result struct {
		calls int
		err   error
	}
	resCh := make(chan result, 1)
	go func() {
		calls := 0
		// A generous deadline: the assertion is that we return via the terminal
		// Close below, well before this would fire.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := withReopenRetry(ctx, manager, "testuser", nil, nil, func(_ *UserPool) (int, error) {
			calls++
			return 0, nil
		})
		resCh <- result{calls: calls, err: err}
	}()

	// Let the caller reach the reopen wait, then preempt it with a terminal Close.
	time.Sleep(20 * time.Millisecond)
	manager.Close()

	select {
	case res := <-resCh:
		require.Error(t, res.err)
		assert.ErrorIs(t, res.err, ErrManagerClosed)
		assert.Equal(t, 0, res.calls, "op must not run once the reopen is preempted by a terminal close")
	case <-time.After(2 * time.Second):
		t.Fatal("withReopenRetry did not wake after a terminal Close preempted the reopen")
	}
}

// TestWithReopenRetry_EvictsStalePoolOnAuthError verifies the stale-key
// self-heal path: when op fails with a class-28 SQLSTATE (SCRAM auth
// failure against stale cached keys), withReopenRetry must evict the
// user pool and retry once against a freshly-built replacement so the
// session's known-current keys get a chance against pg_authid.
func TestWithReopenRetry_EvictsStalePoolOnAuthError(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	authErr := &mterrors.PgDiagnostic{MessageType: 'E', Severity: "FATAL", Code: "28P01", Message: "password authentication failed"}

	var seenPools []*UserPool
	calls := 0
	result, err := withReopenRetry(context.Background(), manager, "testuser", nil, nil, func(pool *UserPool) (int, error) {
		calls++
		seenPools = append(seenPools, pool)
		if calls == 1 {
			return 0, fmt.Errorf("dial failed: %w", authErr)
		}
		return 42, nil
	})

	require.NoError(t, err)
	assert.Equal(t, 42, result)
	assert.Equal(t, 2, calls, "should retry exactly once after auth failure")
	require.Len(t, seenPools, 2)
	assert.NotSame(t, seenPools[0], seenPools[1], "retry must run against a freshly-built pool, not the evicted one")

	snap := manager.userPoolsSnapshot.Load()
	require.NotNil(t, snap, "snapshot must be loaded after retry")
	assert.True(t, manager.HasUserPool("testuser"), "user pool must be present in fresh snapshot")
	assert.NotSame(t, seenPools[0], (*snap)["testuser"], "the original stale pool must no longer be in the snapshot")
}

// TestWithReopenRetry_SurfacesPersistentAuthError ensures that if the retry
// also fails with an auth error — e.g. because the retrier itself is holding
// old-password keys — we surface the clean 28xxx error and stop retrying.
// Without a retry cap this would loop forever.
func TestWithReopenRetry_SurfacesPersistentAuthError(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	authErr := &mterrors.PgDiagnostic{MessageType: 'E', Severity: "FATAL", Code: "28P01", Message: "password authentication failed"}

	calls := 0
	_, err := withReopenRetry(context.Background(), manager, "testuser", nil, nil, func(_ *UserPool) (int, error) {
		calls++
		return 0, fmt.Errorf("dial failed: %w", authErr)
	})

	require.Error(t, err)
	assert.True(t, mterrors.IsAuthenticationError(err), "auth error must propagate with class-28 SQLSTATE intact")
	assert.Equal(t, 2, calls, "should retry exactly once, not loop")
}

// TestEvictUserPool_RemovesFromSnapshotAndCloses verifies the direct
// eviction primitive: removes the pool from the snapshot, closes it, and
// returns true. A subsequent acquire must build a fresh pool.
func TestEvictUserPool_RemovesFromSnapshotAndCloses(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	// Warm up: create a user pool.
	stale, err := manager.getOrCreateUserPool("testuser", nil, nil)
	require.NoError(t, err)
	require.True(t, manager.HasUserPool("testuser"))

	evicted := manager.evictUserPool("testuser", stale)
	assert.True(t, evicted, "eviction of the current pool should return true")
	assert.False(t, manager.HasUserPool("testuser"), "pool must be removed from snapshot")

	// Subsequent acquire must produce a different pool instance.
	fresh, err := manager.getOrCreateUserPool("testuser", nil, nil)
	require.NoError(t, err)
	assert.NotSame(t, stale, fresh, "post-eviction acquire must build a fresh pool")

	// Real acquisition must still work against the fresh pool.
	conn, err := manager.GetRegularConn(ctx, "testuser", nil, nil)
	require.NoError(t, err)
	conn.Recycle()
}

// TestEvictUserPool_NoOpOnRacingEviction verifies that evicting a stale
// reference that no longer matches the snapshot (because a concurrent call
// already swapped it) is a no-op and returns false — preventing callers
// from clobbering a fresh pool built by a racing goroutine.
func TestEvictUserPool_NoOpOnRacingEviction(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	stale, err := manager.getOrCreateUserPool("testuser", nil, nil)
	require.NoError(t, err)

	// Racing goroutine already evicted + recreated.
	require.True(t, manager.evictUserPool("testuser", stale))
	fresh, err := manager.getOrCreateUserPool("testuser", nil, nil)
	require.NoError(t, err)
	require.NotSame(t, stale, fresh)

	// Late caller still holding the stale reference must not clobber fresh.
	assert.False(t, manager.evictUserPool("testuser", stale), "stale reference must not evict the fresh pool")
	assert.True(t, manager.HasUserPool("testuser"), "fresh pool must remain in the snapshot")
}

// TestManager_NewReservedConn_SurvivesReopen exercises the end-to-end path:
// close+reopen the manager between calls and verify subsequent reserved-conn
// acquisition still works. This mirrors the production crash-recovery path
// where reopenConnections swaps the pools after postgres auto-restart.
func TestManager_NewReservedConn_SurvivesReopen(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	// Warm up: create a user pool.
	c1, _, err := manager.NewReservedConn(ctx, nil, "testuser", nil, nil)
	require.NoError(t, err)
	c1.Release(reserved.ReleaseCommit, nil)

	// Simulate reopenConnections: close then reopen against the same fake server.
	manager.Close()
	manager.Open(ctx, &ConnectionConfig{
		SocketFile: server.ClientConfig().SocketFile,
		Host:       server.ClientConfig().Host,
		Port:       server.ClientConfig().Port,
		Database:   server.ClientConfig().Database,
	})

	// Reserved-conn acquisition must succeed against the fresh pool.
	c2, _, err := manager.NewReservedConn(ctx, nil, "testuser", nil, nil)
	require.NoError(t, err)
	require.NotNil(t, c2)
	c2.Release(reserved.ReleaseCommit, nil)
}

func TestManager_GetReservedConn(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	// Create a reserved connection.
	conn, connDone, err := manager.NewReservedConn(ctx, nil, "testuser", nil, nil)
	require.NoError(t, err)
	connID := conn.ConnID()

	// The operation that created it has finished: the connection is free.
	connDone()

	// Retrieve by ID.
	retrieved, retrievedDone, err := manager.GetReservedConn(ctx, connID, "testuser")
	require.NoError(t, err)
	assert.Equal(t, connID, retrieved.ConnID())

	retrieved.Release(reserved.ReleaseCommit, nil)
	retrievedDone()
}

func TestManager_GetReservedConn_NotFound(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	// Non-existent connection ID.
	_, _, err := manager.GetReservedConn(t.Context(), 999999, "testuser")
	assert.ErrorIs(t, err, reserved.ErrConnNotFound)
}

func TestManager_GetReservedConn_UserNotFound(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	// No user pools exist yet.
	_, _, err := manager.GetReservedConn(t.Context(), 1, "unknownuser")
	assert.ErrorIs(t, err, reserved.ErrConnNotFound)
}

// A manager that has not been opened has no pools to look in. It still returns
// a done function, so a caller can defer it before looking at the error.
func TestManager_GetReservedConn_NotOpened(t *testing.T) {
	manager := &Manager{}

	conn, done, err := manager.GetReservedConn(t.Context(), 1, "testuser")
	assert.ErrorIs(t, err, reserved.ErrConnNotFound)
	assert.Nil(t, conn)
	require.NotNil(t, done)
	done()
}

// The same goes for a kill: there is nothing to kill.
func TestManager_KillReservedConn_NotOpened(t *testing.T) {
	manager := &Manager{}
	assert.False(t, manager.KillReservedConn(t.Context(), 1, "testuser"))
}

// TestManager_ReservedConnDone: the done functions that NewReservedConn and
// GetReservedConn return are the reserved pool's own. The manager must not
// lose one on the way up: the connection would then stay locked for ever: no other
// operation could use it, and the idle killer never reaps a connection that is
// in use.
func TestManager_ReservedConnDone(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	inUse := func() int { return manager.Stats().UserPools["testuser"].Reserved.InUse }

	conn, done, err := manager.NewReservedConn(context.Background(), nil, "testuser", nil, nil)
	require.NoError(t, err)
	defer conn.Release(reserved.ReleaseCommit, nil)
	assert.Equal(t, 1, inUse(), "a new reserved connection is in use")
	done()
	assert.Zero(t, inUse(), "done must end the use that NewReservedConn started")

	_, done, err = manager.GetReservedConn(t.Context(), conn.ConnID(), "testuser")
	require.NoError(t, err)
	assert.Equal(t, 1, inUse(), "a looked-up reserved connection is in use")
	done()
	assert.Zero(t, inUse(), "done must end the use that GetReservedConn started")
}

// TestManager_ReservedConnDone_NeverNil: a caller may defer done before it
// has looked at the error, whichever layer the failure comes from.
func TestManager_ReservedConnDone_NeverNil(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)

	// No pool for this user.
	conn, done, err := manager.GetReservedConn(t.Context(), 1, "unknownuser")
	assert.ErrorIs(t, err, reserved.ErrConnNotFound)
	assert.Nil(t, conn)
	require.NotNil(t, done)
	done()

	// A pool for the user, but no such connection.
	created, createdDone, err := manager.NewReservedConn(context.Background(), nil, "testuser", nil, nil)
	require.NoError(t, err)
	createdDone()
	conn, done, err = manager.GetReservedConn(t.Context(), created.ConnID()+1, "testuser")
	assert.ErrorIs(t, err, reserved.ErrConnNotFound)
	assert.Nil(t, conn)
	require.NotNil(t, done)
	done()
	created.Release(reserved.ReleaseCommit, nil)

	// A closed manager: the failure comes from the retry helper, which never
	// reaches the reserved pool.
	manager.Close()
	conn, done, err = manager.NewReservedConn(context.Background(), nil, "testuser", nil, nil)
	require.ErrorIs(t, err, ErrManagerClosed)
	assert.Nil(t, conn)
	require.NotNil(t, done)
	done()

	conn, done, err = manager.GetReservedConn(t.Context(), created.ConnID(), "testuser")
	assert.ErrorIs(t, err, reserved.ErrConnNotFound)
	assert.Nil(t, conn)
	require.NotNil(t, done)
	done()
}

// TestManager_KillReservedConn: a kill ends a reservation whatever holds it,
// and the manager says whether there was one to end. The operation that holds
// the connection releases it when it ends.
func TestManager_KillReservedConn(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()
	ctx := t.Context()

	// Held by its creator: the kill does not wait for the lock.
	conn, done, err := manager.NewReservedConn(ctx, nil, "testuser", nil, nil)
	require.NoError(t, err)
	defer done()

	assert.False(t, manager.KillReservedConn(ctx, conn.ConnID(), "unknownuser"))
	assert.False(t, manager.KillReservedConn(ctx, conn.ConnID()+1, "testuser"))
	assert.False(t, conn.IsClosed())

	assert.True(t, manager.KillReservedConn(ctx, conn.ConnID(), "testuser"))
	assert.True(t, conn.IsClosed())
	_, _, err = manager.GetReservedConn(ctx, conn.ConnID(), "testuser")
	assert.ErrorIs(t, err, reserved.ErrConnNotFound)
	assert.False(t, manager.KillReservedConn(ctx, conn.ConnID(), "testuser"), "already gone")

	assert.False(t, conn.IsReleased(), "the operation that holds the connection releases it")
	done()
	assert.True(t, conn.IsReleased())
}

func TestManager_Stats(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	// Initial stats - no user pools.
	stats := manager.Stats()
	assert.NotNil(t, stats.Admin)
	assert.Empty(t, stats.UserPools)

	// Create some user pools.
	conn1, err := manager.GetRegularConn(ctx, "user1", nil, nil)
	require.NoError(t, err)
	conn1.Recycle()

	conn2, err := manager.GetRegularConn(ctx, "user2", nil, nil)
	require.NoError(t, err)
	conn2.Recycle()

	// Verify stats include user pools.
	stats = manager.Stats()
	assert.Len(t, stats.UserPools, 2)
	assert.Contains(t, stats.UserPools, "user1")
	assert.Contains(t, stats.UserPools, "user2")
}

func TestManager_UserPoolReuse(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	// Get connections for the same user multiple times.
	conn1, err := manager.GetRegularConn(ctx, "testuser", nil, nil)
	require.NoError(t, err)
	conn1.Recycle()

	conn2, err := manager.GetRegularConn(ctx, "testuser", nil, nil)
	require.NoError(t, err)
	conn2.Recycle()

	conn3, err := manager.GetRegularConn(ctx, "testuser", nil, nil)
	require.NoError(t, err)
	conn3.Recycle()

	// Only one user pool should exist.
	assert.Equal(t, 1, manager.UserPoolCount())
}

func TestManager_ConcurrentUserPoolCreation(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()
	numGoroutines := 10

	var wg sync.WaitGroup
	errs := make(chan error, numGoroutines)

	// Concurrently create connections for the same user.
	for range numGoroutines {
		wg.Go(func() {
			conn, err := manager.GetRegularConn(ctx, "concurrent-user", nil, nil)
			if err != nil {
				errs <- err
				return
			}
			conn.Recycle()
		})
	}

	wg.Wait()
	close(errs)

	// Collect any errors.
	for err := range errs {
		t.Errorf("unexpected error: %v", err)
	}

	// Only one user pool should exist.
	assert.Equal(t, 1, manager.UserPoolCount())
}

func TestManager_ConcurrentDifferentUsers(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()
	numUsers := 5

	var wg sync.WaitGroup

	// Concurrently create connections for different users.
	for i := range numUsers {
		wg.Add(1)
		go func(userNum int) {
			defer wg.Done()
			user := "user" + string(rune('A'+userNum))
			conn, err := manager.GetRegularConn(ctx, user, nil, nil)
			if err != nil {
				t.Errorf("unexpected error for %s: %v", user, err)
				return
			}
			conn.Recycle()
		}(i)
	}

	wg.Wait()

	// All user pools should exist.
	assert.Equal(t, numUsers, manager.UserPoolCount())
}

func TestManager_SettingsCacheIntegration(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()

	// Accept SET commands.
	server.AddQueryPattern(`SELECT pg_catalog\.set_config\(.+\)`, &sqltypes.Result{})

	manager := newTestManager(t, server)
	defer manager.Close()

	ctx := context.Background()

	settings := map[string]string{
		"search_path": "public",
	}

	// Get connections with the same settings multiple times.
	conn1, err := manager.GetRegularConnWithSettings(ctx, settings, "user1", nil, nil)
	require.NoError(t, err)
	settings1 := conn1.Conn.Settings()
	conn1.Recycle()

	conn2, err := manager.GetRegularConnWithSettings(ctx, settings, "user2", nil, nil)
	require.NoError(t, err)
	settings2 := conn2.Conn.Settings()
	conn2.Recycle()

	// Settings should be the same pointer (from cache).
	assert.Same(t, settings1, settings2)
}

// BenchmarkManager_GetUserPool_HotPath benchmarks the lock-free hot path
// for getting an existing user's pool. This is the most common operation
// and should be very fast (atomic load + map lookup).
func BenchmarkManager_GetUserPool_HotPath(b *testing.B) {
	server := fakepgserver.New(b)
	defer server.Close()
	server.SetNeverFail(true)

	reg := viperutil.NewRegistry()
	config := NewConfig(reg)
	manager := config.NewManager(slog.Default())

	ctx := context.Background()
	manager.Open(ctx, &ConnectionConfig{
		Host:     "127.0.0.1",
		Port:     server.ClientConfig().Port,
		Database: "testdb",
	})
	defer manager.Close()

	// Create the user pool first (cold path)
	conn, err := manager.GetRegularConn(ctx, "benchuser", nil, nil)
	if err != nil {
		b.Fatalf("failed to create user pool: %v", err)
	}
	conn.Recycle()

	// Benchmark the hot path (existing user)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			// This should only do: atomic load + map lookup
			if !manager.HasUserPool("benchuser") {
				b.Fatal("user pool should exist")
			}
		}
	})
}

// BenchmarkManager_GetRegularConn_ExistingUser benchmarks getting a connection
// for an existing user. This includes the hot path pool lookup plus connection
// acquisition from the pool.
func BenchmarkManager_GetRegularConn_ExistingUser(b *testing.B) {
	server := fakepgserver.New(b)
	defer server.Close()
	server.SetNeverFail(true)

	reg := viperutil.NewRegistry()
	config := NewConfig(reg)
	manager := config.NewManager(slog.Default())

	ctx := context.Background()
	manager.Open(ctx, &ConnectionConfig{
		Host:     "127.0.0.1",
		Port:     server.ClientConfig().Port,
		Database: "testdb",
	})
	defer manager.Close()

	// Create the user pool first
	conn, err := manager.GetRegularConn(ctx, "benchuser", nil, nil)
	if err != nil {
		b.Fatalf("failed to create user pool: %v", err)
	}
	conn.Recycle()

	// Benchmark getting connections for existing user
	b.ResetTimer()
	for b.Loop() {
		conn, err := manager.GetRegularConn(ctx, "benchuser", nil, nil)
		if err != nil {
			b.Fatalf("failed to get connection: %v", err)
		}
		conn.Recycle()
	}
}

// --- SCRAM passthrough ---

// TestBuildUserClientConfig_KeysApplied verifies that when both keys are
// supplied, the resulting client.Config carries them through to the dial.
func TestBuildUserClientConfig_KeysApplied(t *testing.T) {
	reg := viperutil.NewRegistry()
	config := NewConfig(reg)
	resolveTestPgPassword(t, config)
	manager := config.NewManager(slog.Default())
	manager.Open(context.Background(), &ConnectionConfig{Database: "db"})
	defer manager.Close()

	ck, sk := bytes32(1), bytes32(2)
	cfg := manager.buildUserClientConfig("alice", ck, sk)

	assert.Equal(t, ck, cfg.ScramClientKey)
	assert.Equal(t, sk, cfg.ScramServerKey)
	assert.Empty(t, cfg.Password)
	assert.Equal(t, "alice", cfg.User)
}

// TestBuildUserClientConfig_NilKeys_FallsBack ensures that an
// authenticated-but-keyless session (not expected in practice, but possible
// during rollout) does not crash and falls back to the empty-password path.
// pg_hba.conf now requires scram-sha-256 for all connections, so the resulting
// dial will fail authentication at PostgreSQL — but this test only checks that
// the config-building code returns a well-formed (empty-credential) config
// rather than panicking on nil keys.
func TestBuildUserClientConfig_NilKeys_FallsBack(t *testing.T) {
	reg := viperutil.NewRegistry()
	config := NewConfig(reg)
	resolveTestPgPassword(t, config)
	manager := config.NewManager(slog.Default())
	manager.Open(context.Background(), &ConnectionConfig{Database: "db"})
	defer manager.Close()

	cfg := manager.buildUserClientConfig("alice", nil, nil)

	assert.Nil(t, cfg.ScramClientKey)
	assert.Nil(t, cfg.ScramServerKey)
	assert.Empty(t, cfg.Password)
}

// bytes32 returns a deterministic 32-byte slice for key testing.
func bytes32(seed byte) []byte {
	out := make([]byte, 32)
	for i := range out {
		out[i] = seed
	}
	return out
}

func TestDeriveGlobalCapacity(t *testing.T) {
	// max_connections − superuser_reserved − reserved − admin capacity.
	assert.Equal(t, int64(100), deriveGlobalCapacity(110, 3, 2, 5))
	// Clamped to 1 when the server budget is smaller than the overheads.
	assert.Equal(t, int64(1), deriveGlobalCapacity(5, 3, 0, 5))
}

func TestManager_Open_DerivesGlobalCapacity(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.AddQuery(globalCapacityQuery, fakepgserver.MakeResult(
		[]string{"max_connections", "superuser_reserved_connections", "reserved_connections"},
		[][]any{{"200", "3", "2"}},
	))

	manager := newTestManager(t, server)
	defer manager.Close()

	// 200 − 3 − 2 − 5 (admin capacity default).
	assert.Equal(t, int64(190), manager.GlobalCapacity())
	assert.Equal(t, int64(190), manager.regularAllocator.Capacity()+manager.reservedAllocator.Capacity())
}

func TestManager_Open_DeriveFails_UsesConfigured(t *testing.T) {
	// No registered query: the derivation query errors and the configured
	// default must be used.
	server := fakepgserver.New(t)
	defer server.Close()

	manager := newTestManager(t, server)
	defer manager.Close()

	assert.Equal(t, int64(100), manager.GlobalCapacity())
}

func TestManager_Open_ExplicitGlobalCapacity_SkipsDerivation(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.AddQuery(globalCapacityQuery, fakepgserver.MakeResult(
		[]string{"max_connections", "superuser_reserved_connections", "reserved_connections"},
		[][]any{{"200", "3", "2"}},
	))
	t.Setenv("CONNPOOL_GLOBAL_CAPACITY", "42")

	manager := newTestManager(t, server)
	defer manager.Close()

	assert.Equal(t, int64(42), manager.GlobalCapacity())
	assert.Equal(t, 0, server.GetQueryCalledNum(globalCapacityQuery))
}

func TestManager_Open_TinyBudget_KeepsRegularPoolUsable(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	server.AddQuery(globalCapacityQuery, fakepgserver.MakeResult(
		[]string{"max_connections", "superuser_reserved_connections", "reserved_connections"},
		[][]any{{"10", "3", "2"}},
	))

	manager := newTestManager(t, server)
	defer manager.Close()

	// 10 − 3 − 2 − 5 (admin capacity) = 0, clamped to a derived budget of 1.
	// Each pool class still gets one connection so ordinary queries and
	// transactions both stay possible on a pathologically small server.
	assert.Equal(t, int64(1), manager.GlobalCapacity())
	assert.Equal(t, int64(1), manager.regularAllocator.Capacity())
	assert.Equal(t, int64(1), manager.reservedAllocator.Capacity())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := manager.GetRegularConn(ctx, "user1", nil, nil)
	require.NoError(t, err)
	conn.Recycle()

	// A rebalance must not zero the regular pool: with a zero-capacity
	// allocator every user would be allocated 0 and the Get below would hang
	// until the deadline.
	manager.rebalance(ctx)
	conn, err = manager.GetRegularConn(ctx, "user1", nil, nil)
	require.NoError(t, err)
	conn.Recycle()
}

func TestManager_Open_DeriveFails_SeedFallback(t *testing.T) {
	// No registered query: the SQL derivation fails; a pgctld-reported seed
	// beats the configured default, derived as seed − PG-default superuser
	// reserved (3) − admin capacity (5), clamped at the configured value.
	server := fakepgserver.New(t)
	defer server.Close()

	reg := viperutil.NewRegistry()
	config := NewConfig(reg)
	resolveTestPgPassword(t, config)
	config.SetSeedConnectionBudget(SeedConnectionBudget{MaxConnections: 60, SuperuserReservedConnections: 3, ReservedConnections: 0})

	manager := config.NewManager(slog.Default())
	manager.Open(context.Background(), &ConnectionConfig{
		SocketFile: server.ClientConfig().SocketFile,
		Database:   server.ClientConfig().Database,
	})
	defer manager.Close()

	assert.Equal(t, int64(52), manager.GlobalCapacity())
}

func TestManager_Open_DeriveFails_SeedClampedToConfigured(t *testing.T) {
	// A large seed must never budget past the configured value: the seed's
	// job is to shrink on small servers, not to grow speculatively.
	server := fakepgserver.New(t)
	defer server.Close()

	reg := viperutil.NewRegistry()
	config := NewConfig(reg)
	resolveTestPgPassword(t, config)
	config.SetSeedConnectionBudget(SeedConnectionBudget{MaxConnections: 500, SuperuserReservedConnections: 3, ReservedConnections: 0})

	manager := config.NewManager(slog.Default())
	manager.Open(context.Background(), &ConnectionConfig{
		SocketFile: server.ClientConfig().SocketFile,
		Database:   server.ClientConfig().Database,
	})
	defer manager.Close()

	assert.Equal(t, int64(100), manager.GlobalCapacity())
}

func TestManager_Open_DeriveFails_SeedUsesReportedReserves(t *testing.T) {
	// When pgctld also reported the reserved-slot GUCs, the fallback uses
	// them instead of the PostgreSQL defaults: 60 − 10 − 5 − 5 (admin) = 40,
	// not 60 − 3 − 0 − 5 = 52. A known zero is honored as zero.
	server := fakepgserver.New(t)
	defer server.Close()

	reg := viperutil.NewRegistry()
	config := NewConfig(reg)
	resolveTestPgPassword(t, config)
	config.SetSeedConnectionBudget(SeedConnectionBudget{
		MaxConnections:               60,
		SuperuserReservedConnections: 10,
		ReservedConnections:          5,
	})

	manager := config.NewManager(slog.Default())
	manager.Open(context.Background(), &ConnectionConfig{
		SocketFile: server.ClientConfig().SocketFile,
		Database:   server.ClientConfig().Database,
	})
	defer manager.Close()

	assert.Equal(t, int64(40), manager.GlobalCapacity())
}
