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

package reserved

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/fakepgserver"
	"github.com/multigres/multigres/go/services/multipooler/internal/connstate"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/admin"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
)

// The tests here cover Pool.CancelRunning: that it signals the backend of the
// reserved connection it names, and that the signal cannot reach a backend
// the pool has since given to another reservation.

const cancelBackendPattern = `SELECT pg_cancel_backend\(\d+\)`

var cancelBackendPID = regexp.MustCompile(`pg_cancel_backend\((\d+)\)`)

// cancelledPID returns the process ID a pg_cancel_backend query names.
func cancelledPID(t *testing.T, sql string) uint32 {
	t.Helper()
	m := cancelBackendPID.FindStringSubmatch(sql)
	require.NotNil(t, m, "not a pg_cancel_backend query: %s", sql)
	pid, err := strconv.ParseUint(m[1], 10, 32)
	require.NoError(t, err)
	return uint32(pid)
}

// newCancelTestPool returns a reserved pool of the given capacity whose
// connections can be cancelled through an admin pool on the same fake server,
// and whose clean releases recycle the backend. Cleanup closes both pools
// before the server, whose Close waits for its connections to go away.
func newCancelTestPool(t *testing.T, capacity int64) (*fakepgserver.Server, *Pool) {
	t.Helper()
	server := fakepgserver.New(t)
	server.SetNeverFail(true)

	adminPool := admin.NewPool(context.Background(), &admin.PoolConfig{
		ClientConfig:   server.ClientConfig(),
		ConnPoolConfig: &connpool.Config{Capacity: 8, MaxIdleCount: 8},
	})
	adminPool.Open()

	pool := NewPool(context.Background(), &PoolConfig{
		InactivityTimeout: manualKillTimeout,
		Logger:            slog.New(slog.DiscardHandler),
		SettingsCache:     connstate.NewSettingsCache(16),
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig:   server.ClientConfig(),
			AdminPool:      adminPool,
			ConnPoolConfig: &connpool.Config{Capacity: capacity, MaxIdleCount: capacity},
		},
	})
	t.Cleanup(func() {
		pool.Close()
		adminPool.Close()
		server.Close()
	})
	return server, pool
}

// acceptCancels makes the fake server answer pg_cancel_backend as PostgreSQL
// does for a backend it signalled.
func acceptCancels(server *fakepgserver.Server, callback func(sql string)) {
	server.AddQueryPatternWithCallback(cancelBackendPattern,
		fakepgserver.MakeResult([]string{"pg_cancel_backend"}, [][]any{{"t"}}), callback)
}

// blockCancels makes the fake server hold every pg_cancel_backend until the
// returned release function is called. started receives each one as it
// arrives: the cancel is then in flight, between the pool and PostgreSQL.
func blockCancels(server *fakepgserver.Server) (started chan string, release func()) {
	started = make(chan string, 16)
	gate := make(chan struct{})
	acceptCancels(server, func(sql string) {
		started <- sql
		<-gate
	})
	return started, sync.OnceFunc(func() { close(gate) })
}

// stillRunning fails the test if done is closed within a short wait: the
// operation behind it should be waiting for something.
func stillRunning(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
		t.Fatalf("%s did not wait for the cancel in flight", what)
	case <-time.After(100 * time.Millisecond):
	}
}

func waitFor(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not finish", what)
	}
}

// CancelRunning signals the backend of the connection it names and leaves the
// connection reserved, neither in use for longer nor released.
func TestCancelRunning_SignalsBackendAndKeepsReservation(t *testing.T) {
	server, pool := newCancelTestPool(t, 4)
	var mu sync.Mutex
	var cancelled []uint32
	acceptCancels(server, func(sql string) {
		mu.Lock()
		defer mu.Unlock()
		cancelled = append(cancelled, cancelledPID(t, sql))
	})
	ctx := t.Context()

	rc, _, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	other, _, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	require.NotEqual(t, rc.ProcessID(), other.ProcessID())
	before := pool.Stats()

	signaled, err := pool.CancelRunning(ctx, rc.ConnID())
	require.NoError(t, err)
	assert.True(t, signaled)
	mu.Lock()
	assert.Equal(t, []uint32{rc.ProcessID()}, cancelled, "only the named connection's backend is cancelled")
	mu.Unlock()

	assert.False(t, rc.IsReleased())
	after := pool.Stats()
	assert.Equal(t, before.Active, after.Active)
	assert.Equal(t, before.InUse, after.InUse, "a cancel is not an operation on the connection")
	assert.Equal(t, before.OverlapCount, after.OverlapCount)

	// The connection is still there for the operation that was cancelled, and
	// for the next one.
	got, done, ok := pool.Get(rc.ConnID())
	defer done()
	require.True(t, ok)
	assert.Same(t, rc, got)
}

// A cancel for a connection the pool does not hold reports that, without an
// error and without asking PostgreSQL anything.
func TestCancelRunning_UnknownConnection(t *testing.T) {
	server, pool := newCancelTestPool(t, 4)
	acceptCancels(server, nil)
	ctx := t.Context()

	signaled, err := pool.CancelRunning(ctx, 12345)
	require.NoError(t, err)
	assert.False(t, signaled)

	// Released: the ID no longer names a connection.
	rc, _, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	rc.Release(ReleaseCommit, nil)
	signaled, err = pool.CancelRunning(ctx, rc.ConnID())
	require.NoError(t, err)
	assert.False(t, signaled)

	assert.Zero(t, server.GetPatternCalledNum(cancelBackendPattern))
}

// PostgreSQL answers false for a process that is not one of its backends.
func TestCancelRunning_BackendGone(t *testing.T) {
	server, pool := newCancelTestPool(t, 4)
	server.AddQueryPattern(cancelBackendPattern,
		fakepgserver.MakeResult([]string{"pg_cancel_backend"}, [][]any{{"f"}}))
	ctx := t.Context()

	rc, _, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	signaled, err := pool.CancelRunning(ctx, rc.ConnID())
	require.NoError(t, err)
	assert.False(t, signaled)
}

// A cancel that fails may or may not have reached PostgreSQL, which can still
// act on it later. The backend must then not be reused: it is closed when the
// reservation ends, and the next reservation gets another.
func TestCancelRunning_FailedCancelKeepsBackendOutOfThePool(t *testing.T) {
	server, pool := newCancelTestPool(t, 1)
	server.RejectQueryPattern(cancelBackendPattern, "admin connection lost")
	ctx := t.Context()

	rc, _, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	backend := rc.ProcessID()

	signaled, err := pool.CancelRunning(ctx, rc.ConnID())
	require.Error(t, err)
	assert.False(t, signaled)
	assert.False(t, rc.IsReleased(), "the reservation itself is untouched")

	rc.Release(ReleaseCommit, nil)
	assert.True(t, rc.pooled.Conn.IsClosed(), "a clean release must close the backend, not recycle it")

	next, _, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	assert.NotEqual(t, backend, next.ProcessID())
}

// Without an admin pool there is no way to signal a backend: the caller is
// told, so that it can cancel some other way.
func TestCancelRunning_NoAdminPool(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	rc, _, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	signaled, err := pool.CancelRunning(ctx, rc.ConnID())
	require.Error(t, err)
	assert.False(t, signaled)
}

// The cancel does not hold the pool's mutex while it waits for PostgreSQL:
// other connections stay reachable.
func TestCancelRunning_DoesNotHoldThePoolMutex(t *testing.T) {
	server, pool := newCancelTestPool(t, 4)
	started, release := blockCancels(server)
	defer release()
	ctx := t.Context()

	rc, _, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	other, _, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	cancelDone := make(chan struct{})
	go func() {
		defer close(cancelDone)
		_, _ = pool.CancelRunning(ctx, rc.ConnID())
	}()
	<-started

	poolUsed := make(chan struct{})
	go func() {
		defer close(poolUsed)
		_ = pool.Stats()
		_, done, _ := pool.Get(other.ConnID())
		done()
	}()
	waitFor(t, poolUsed, "pool use during a cancel")

	release()
	waitFor(t, cancelDone, "the cancel")
}

// The guard: a release waits for a cancel in flight, so the backend is not in
// another reservation's hands when the signal arrives. The pool holds one
// backend, so the second reservation can only get the first one's.
func TestCancelRunning_ReleaseWaitsForCancelInFlight(t *testing.T) {
	server, pool := newCancelTestPool(t, 1)
	started, release := blockCancels(server)
	defer release()
	ctx := t.Context()

	rc, _, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	backend := rc.ProcessID()

	cancelDone := make(chan struct{})
	go func() {
		defer close(cancelDone)
		signaled, err := pool.CancelRunning(ctx, rc.ConnID())
		assert.NoError(t, err)
		assert.True(t, signaled)
	}()
	require.Equal(t, backend, cancelledPID(t, <-started))

	// The session's statement ends and its reservation is released cleanly,
	// while the cancel is still on its way.
	released := make(chan struct{})
	go func() {
		defer close(released)
		rc.Release(ReleaseCommit, nil)
	}()

	// Another session asks for a reserved connection.
	var next *Conn
	reserved := make(chan struct{})
	go func() {
		defer close(reserved)
		var err error
		next, _, err = pool.NewConn(ctx, nil)
		assert.NoError(t, err)
	}()

	stillRunning(t, released, "the release")
	stillRunning(t, reserved, "the next reservation")
	select {
	case <-cancelDone:
		t.Fatal("the cancel returned before PostgreSQL answered")
	default:
	}

	// A cancel that arrives now finds no connection: the ID is out of the map.
	signaled, err := pool.CancelRunning(ctx, rc.ConnID())
	require.NoError(t, err)
	assert.False(t, signaled)

	release()
	waitFor(t, cancelDone, "the cancel")
	waitFor(t, released, "the release")
	waitFor(t, reserved, "the next reservation")
	require.NotNil(t, next)
	assert.Equal(t, backend, next.ProcessID(), "the next reservation got the cancelled backend, after the cancel")
	assert.Equal(t, 1, server.GetPatternCalledNum(cancelBackendPattern))
}

// A kill and the idle killer release the connection too, and so wait for a
// cancel in flight like any release.
func TestCancelRunning_KillWaitsForCancelInFlight(t *testing.T) {
	kills := map[string]func(ctx context.Context, pool *Pool, rc *Conn, done func()){
		"KillConnection": func(ctx context.Context, pool *Pool, rc *Conn, _ func()) {
			_ = pool.KillConnection(ctx, rc.ConnID())
		},
		"KillTimedOut": func(ctx context.Context, pool *Pool, rc *Conn, done func()) {
			done()
			expire(rc)
			pool.KillTimedOut(ctx)
		},
		"Close": func(_ context.Context, pool *Pool, _ *Conn, _ func()) {
			pool.Close()
		},
	}
	for name, kill := range kills {
		t.Run(name, func(t *testing.T) {
			server, pool := newCancelTestPool(t, 1)
			started, release := blockCancels(server)
			defer release()
			ctx := t.Context()

			rc, done, err := pool.NewConn(ctx, nil)
			require.NoError(t, err)

			cancelDone := make(chan struct{})
			go func() {
				defer close(cancelDone)
				_, _ = pool.CancelRunning(ctx, rc.ConnID())
			}()
			<-started

			killed := make(chan struct{})
			go func() {
				defer close(killed)
				kill(ctx, pool, rc, done)
			}()
			stillRunning(t, killed, name)
			assert.False(t, rc.pooled.Conn.IsClosed(), "the backend connection is closed only after the cancel")

			release()
			waitFor(t, cancelDone, "the cancel")
			waitFor(t, killed, name)
			assert.True(t, rc.IsReleased())
		})
	}
}

// Cancels race releases and new reservations over a pool of two backends. A
// cancel names a backend process, so the property is checked where the signal
// would be delivered: no pg_cancel_backend may run for a backend while that
// backend belongs to a reservation nobody has asked to cancel yet.
func TestCancelRunning_NeverReachesAReusedBackend(t *testing.T) {
	server, pool := newCancelTestPool(t, 2)
	ctx := t.Context()

	var mu sync.Mutex
	// fresh holds the backends of reservations that no cancel was sent for.
	fresh := make(map[uint32]int64)
	var violations []string
	acceptCancels(server, func(sql string) {
		pid := cancelledPID(t, sql)
		// Widen the window between the pool's decision and the signal.
		time.Sleep(time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		if connID, ok := fresh[pid]; ok {
			violations = append(violations, fmt.Sprintf("backend %d cancelled while reserved as %d", pid, connID))
		}
	})

	const workers, rounds = 6, 40
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range rounds {
				rc, _, err := pool.NewConn(ctx, nil)
				if !assert.NoError(t, err) {
					return
				}
				pid := rc.ProcessID()
				mu.Lock()
				fresh[pid] = rc.ConnID()
				mu.Unlock()

				// The session runs for a moment, then is cancelled: from here
				// on a cancel for this backend is expected.
				time.Sleep(time.Millisecond)
				mu.Lock()
				delete(fresh, pid)
				mu.Unlock()

				// The release waits for a cancel to be on its way, so that the
				// two do race: released at once, the connection is gone before
				// any cancel looks for it.
				var cancels sync.WaitGroup
				cancelling := make(chan struct{}, 3)
				for range 3 {
					cancels.Go(func() {
						cancelling <- struct{}{}
						_, err := pool.CancelRunning(ctx, rc.ConnID())
						assert.NoError(t, err)
					})
				}
				<-cancelling
				rc.Release(ReleaseCommit, nil)
				cancels.Wait()
			}
		})
	}
	wg.Wait()

	assert.Empty(t, violations)
	assert.Positive(t, server.GetPatternCalledNum(cancelBackendPattern), "no cancel reached PostgreSQL: the test proved nothing")
	assert.Zero(t, pool.Stats().Active)
}
