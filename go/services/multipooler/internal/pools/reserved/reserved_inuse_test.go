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
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/fakepgserver"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/connstate"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/admin"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
)

// newInUseTestPool returns a pool whose background idle killer ticks every
// tenth of timeout. Tests that drive KillTimedOut themselves pass a timeout
// long enough that the background killer never ticks during the test. The
// caller closes the pool, and must do so before it closes the server: the fake
// server's Close waits for its connections to go away.
func newInUseTestPool(t *testing.T, server *fakepgserver.Server, timeout time.Duration) *Pool {
	t.Helper()
	pool := NewPool(context.Background(), &PoolConfig{
		InactivityTimeout: timeout,
		// The fake server has no admin pool, so every kill logs a warning that it
		// could not terminate the backend. Keep that out of the test output.
		Logger: slog.New(slog.DiscardHandler),
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig: server.ClientConfig(),
			ConnPoolConfig: &connpool.Config{
				Capacity:     8,
				MaxIdleCount: 8,
			},
		},
	})
	return pool
}

// manualKillTimeout keeps the background idle killer out of a test: it ticks
// once every six minutes, so the test's own KillTimedOut calls are the only
// ones that run.
const manualKillTimeout = time.Hour

// expire moves the connection's expiry into the past, as if the inactivity
// timeout had elapsed since it was last reset.
func expire(rc *Conn) {
	rc.expiryNanos.Store(time.Now().Add(-time.Second).UnixNano())
}

// TestKillTimedOut_SparesConnInUse is the bug this tracking exists for: a
// connection whose operation has run for longer than the inactivity timeout
// must not be killed, and the timeout must start only once the operation ends.
func TestKillTimedOut_SparesConnInUse(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	// NewConn returns the connection in use.
	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, pool.Stats().InUse)

	// Its operation outlasts the timeout: the clock alone says timed out.
	expire(conn)
	require.True(t, conn.IsTimedOut())
	assert.Zero(t, pool.KillTimedOut(ctx), "a connection in use must not be killed")
	assert.False(t, conn.IsReleased())
	assert.Equal(t, 1, pool.Stats().Active)

	// The operation ends: the connection is idle from now, not from when the
	// operation started, so it has a full timeout ahead of it.
	beforeDone := time.Now()
	connDone()
	assert.Zero(t, pool.Stats().InUse)
	assert.GreaterOrEqual(t, conn.expiryNanos.Load(), beforeDone.Add(manualKillTimeout).UnixNano(),
		"done must start the inactivity timeout afresh")
	assert.Zero(t, pool.KillTimedOut(ctx), "a connection that just became idle must not be killed")
	assert.False(t, conn.IsReleased())

	// Idle for longer than the timeout: now it is reaped, and counted as a
	// timeout rather than a kill.
	expire(conn)
	assert.Equal(t, 1, pool.KillTimedOut(ctx))
	assert.True(t, conn.IsReleased())
	stats := pool.Stats()
	assert.Zero(t, stats.Active)
	assert.Equal(t, int64(1), stats.TimeoutCount)
	assert.Zero(t, stats.KillCount)
}

// TestGet_MarksConnInUse: a lookup starts an operation exactly as NewConn does.
func TestGet_MarksConnInUse(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	connDone()
	require.Zero(t, pool.Stats().InUse)

	got, gotDone, err := pool.Get(ctx, conn.ConnID())
	require.NoError(t, err)
	require.Same(t, conn, got)
	assert.Equal(t, 1, pool.Stats().InUse)
	assert.Zero(t, pool.Stats().LockWaitCount, "a lookup of an idle connection does not wait")

	expire(conn)
	assert.Zero(t, pool.KillTimedOut(ctx), "a looked-up connection is in use until its done")
	assert.False(t, conn.IsReleased())

	gotDone()
	assert.Zero(t, pool.Stats().InUse)
	assert.False(t, conn.IsTimedOut(), "done must start the inactivity timeout afresh")
}

// TestGet_RefusesIdleTimedOutConn: an idle connection past its timeout is as
// good as gone, whether or not the idle killer has reached it yet.
func TestGet_RefusesIdleTimedOutConn(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	connDone()
	expire(conn)

	got, _, err := pool.Get(ctx, conn.ConnID())
	assert.ErrorIs(t, err, ErrConnNotFound)
	assert.Nil(t, got)
	assert.Zero(t, pool.Stats().InUse, "a refused lookup must not leave the connection in use")

	assert.Equal(t, 1, pool.KillTimedOut(ctx))
	assert.True(t, conn.IsReleased())
}

// TestDone_AfterRelease: operations release the connection and then return
// through a deferred done, so done on a released connection must be safe.
func TestDone_AfterRelease(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	conn, connDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	conn.Release(ReleaseCommit, nil)
	connDone()

	stats := pool.Stats()
	assert.Zero(t, stats.Active)
	assert.Zero(t, stats.InUse)
}

// TestDone_NeverNil: a caller may defer done before it has looked at the
// error, so NewConn and Get return one that does nothing when they return no
// connection.
func TestDone_NeverNil(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, done, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	defer done()

	// No such connection.
	got, gotDone, err := pool.Get(ctx, conn.ConnID()+1)
	assert.ErrorIs(t, err, ErrConnNotFound)
	assert.Nil(t, got)
	require.NotNil(t, gotDone)
	gotDone()
	assert.Equal(t, 1, pool.Stats().InUse, "the done of a failed lookup must not give back another connection's lock")

	// A connection that is in use, and no time to wait for it.
	ended, cancel := context.WithCancel(ctx)
	cancel()
	got, gotDone, err = pool.Get(ended, conn.ConnID())
	require.ErrorIs(t, err, ErrConnInUse)
	assert.Nil(t, got)
	require.NotNil(t, gotDone)
	gotDone()
	assert.Equal(t, 1, pool.Stats().InUse, "the done of a lookup that gave up must not give back the holder's lock")

	// A closed pool.
	pool.Close()
	got, gotDone, err = pool.Get(ctx, conn.ConnID())
	assert.ErrorIs(t, err, ErrConnNotFound)
	assert.Nil(t, got)
	require.NotNil(t, gotDone)
	gotDone()

	got, gotDone, err = pool.NewConn(ctx, nil)
	require.ErrorIs(t, err, connpool.ErrPoolClosed)
	assert.Nil(t, got)
	require.NotNil(t, gotDone)
	gotDone()
}

// TestDone_ConcurrentCalls: done may be called from any goroutine. However
// many call it at once, the lock it holds is given back once: the lookup that
// was waiting takes it, and the other calls do not give that one away. Run with
// -race, it also covers done against itself.
func TestDone_ConcurrentCalls(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	conn, firstDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	second := getAsync(t.Context(), pool, conn.ConnID())
	waitForLockWaits(t, pool, 1)

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(firstDone)
	}
	wg.Wait()

	got := second.wait(t)
	require.NoError(t, got.err)
	assert.Equal(t, 1, pool.Stats().InUse, "the second operation holds the connection")

	got.done()
	assert.Zero(t, pool.Stats().InUse)
}

// logRecorder collects the messages a pool logs.
type logRecorder struct {
	mu   sync.Mutex
	msgs []string
}

func (r *logRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (r *logRecorder) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, rec.Message)
	return nil
}

func (r *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *logRecorder) WithGroup(string) slog.Handler      { return r }

// has reports whether msg was logged, as a whole message.
func (r *logRecorder) has(msg string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(r.msgs, msg)
}

// The messages the kill paths log.
const (
	logKilled          = "connection killed"
	logKilledForDrain  = "connection killed for drain"
	logKilledIdle      = "reserved connection killed after inactivity timeout"
	logTerminateFailed = "failed to terminate the backend of a reserved connection; closing its socket, the backend ends when it next uses it"
)

// killTestPool is a pool for the kill and drain tests. It records what the
// pool logs and how often it calls OnRelease, which is what the drain's
// accounting follows.
type killTestPool struct {
	*Pool
	logs      *logRecorder
	onRelease atomic.Int64
}

// newKillTestPool returns a killTestPool. With canTerminate it has an admin
// pool, which a kill terminates the backend through; without, every terminate
// fails.
func newKillTestPool(t *testing.T, server *fakepgserver.Server, canTerminate bool) *killTestPool {
	t.Helper()
	kp := &killTestPool{logs: &logRecorder{}}
	regularConfig := &regular.PoolConfig{
		ClientConfig:   server.ClientConfig(),
		ConnPoolConfig: &connpool.Config{Capacity: 4, MaxIdleCount: 4},
	}
	if canTerminate {
		adminPool := admin.NewPool(context.Background(), &admin.PoolConfig{
			ClientConfig:   server.ClientConfig(),
			ConnPoolConfig: &connpool.Config{Capacity: 1, MaxIdleCount: 1},
		})
		adminPool.Open()
		t.Cleanup(adminPool.Close)
		regularConfig.AdminPool = adminPool
	}
	kp.Pool = NewPool(context.Background(), &PoolConfig{
		InactivityTimeout: manualKillTimeout,
		SettingsCache:     connstate.NewSettingsCache(16),
		Logger:            slog.New(kp.logs),
		OnRelease:         func() { kp.onRelease.Add(1) },
		RegularPoolConfig: regularConfig,
	})
	// Registered after the server's cleanup so that it runs first: the fake
	// server's Close waits for its connections to go away.
	t.Cleanup(kp.Pool.Close)
	return kp
}

// newKillTestServer returns a fake server that answers every statement, whose
// Close runs after the cleanups of the pools made for it.
func newKillTestServer(t *testing.T) *fakepgserver.Server {
	t.Helper()
	server := fakepgserver.New(t)
	t.Cleanup(server.Close)
	server.SetNeverFail(true)
	return server
}

// requireReleasedOnce checks that conn was released, that its backend was
// closed and so did not go back to the regular pool, and that its slot there
// was given up exactly once.
func requireReleasedOnce(t *testing.T, pool *killTestPool, conn *Conn) {
	t.Helper()
	require.True(t, conn.IsReleased())
	assert.True(t, conn.IsClosed(), "the backend is closed")
	assert.Equal(t, int64(1), pool.onRelease.Load(), "OnRelease is called once")
	stats := pool.Stats()
	assert.Zero(t, stats.Active)
	assert.Equal(t, int64(1), stats.ReleaseCount, "the connection is released once")
	assert.Zero(t, pool.conns.Stats().Borrowed, "the slot of the regular pool is given up once")
}

// TestKillConnection_FreeConn: a kill releases a connection that nothing
// holds. The idle killer is the same case.
func TestKillConnection_FreeConn(t *testing.T) {
	server := newKillTestServer(t)
	pool := newKillTestPool(t, server, true)
	ctx := t.Context()

	conn, done, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	done()

	require.NoError(t, pool.KillConnection(ctx, conn.ConnID()))
	requireReleasedOnce(t, pool, conn)
	assert.Equal(t, int64(1), pool.Stats().KillCount)
	assert.True(t, pool.logs.has(logKilled))
}

// TestKillConnection_HeldConnIsReleasedByItsOperation is the rule of the kill
// path: only the operation that holds a connection releases it. A kill ends
// the reservation, terminates the backend and closes the socket, and the
// operation releases the connection when it calls done. Until then the
// operation may go on using the connection: a release would return the
// backend's slot and close the connection's state under it.
func TestKillConnection_HeldConnIsReleasedByItsOperation(t *testing.T) {
	server := newKillTestServer(t)
	pool := newKillTestPool(t, server, true)
	ctx := t.Context()

	conn, done, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	defer done()

	require.NoError(t, pool.KillConnection(ctx, conn.ConnID()))

	// The reservation is over and the operation's statement fails.
	_, _, err = pool.Get(ctx, conn.ConnID())
	require.ErrorIs(t, err, ErrConnNotFound)
	assert.Zero(t, pool.Stats().Active)
	assert.True(t, conn.IsClosed(), "the socket is closed, so the operation fails at once")
	_, err = conn.Query(ctx, "select 1")
	require.Error(t, err)

	// The connection is not released: it is the operation's until done.
	assert.False(t, conn.IsReleased())
	assert.Zero(t, pool.onRelease.Load())
	assert.Equal(t, int64(1), pool.conns.Stats().Borrowed)

	// What an operation does between a statement and its done: it records
	// what the statement did, on the reservation and on the connection's state.
	conn.AddReservationReason(protoutil.ReasonTransaction)
	require.NotPanics(t, func() {
		conn.Conn().State().StorePreparedStatement(&query.PreparedStatement{Name: "stmt", Query: "select 1"})
	})

	done()
	requireReleasedOnce(t, pool, conn)
	assert.Equal(t, int64(1), pool.Stats().KillCount)

	// Nothing releases it a second time.
	done()
	conn.Release(ReleaseError, nil)
	requireReleasedOnce(t, pool, conn)
}

// TestKillConnection_HolderUsesConnWhileKilled: the operation that holds a
// connection goes on using it while the kill runs. Run with -race: a kill that
// released the connection read the reservation the operation was writing, and
// closed the state it was storing into.
func TestKillConnection_HolderUsesConnWhileKilled(t *testing.T) {
	server := newKillTestServer(t)
	pool := newKillTestPool(t, server, true)
	ctx := t.Context()

	const rounds = 50
	for range rounds {
		conn, done, err := pool.NewConn(ctx, nil)
		require.NoError(t, err)

		killing := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			close(killing)
			_ = pool.KillConnection(ctx, conn.ConnID())
		})
		wg.Go(func() {
			<-killing
			for range 200 {
				conn.AddReservationReason(protoutil.ReasonTransaction)
				conn.Conn().State().StorePreparedStatement(&query.PreparedStatement{Name: "stmt", Query: "select 1"})
				conn.RemoveReservationReason(protoutil.ReasonTransaction)
			}
			done()
		})
		wg.Wait()

		require.True(t, conn.IsReleased())
	}

	stats := pool.Stats()
	assert.Zero(t, stats.Active)
	assert.Equal(t, int64(rounds), stats.ReleaseCount)
	assert.Equal(t, int64(rounds), pool.onRelease.Load())
	assert.Zero(t, pool.conns.Stats().Borrowed)
}

// TestKillConnection_HolderReleasesAfterTheKillMarkedIt: the holder ends and
// releases the connection itself after the kill has taken the connection out
// of the pool and before the kill has reached the backend. Its release must
// close the backend, however clean: the kill is about to terminate it, and a
// terminated backend must not go back to the regular pool. That holds for an
// operation, which the kill leaves the release to, and for a holder that never
// calls done, which the kill does not.
func TestKillConnection_HolderReleasesAfterTheKillMarkedIt(t *testing.T) {
	for _, tc := range []struct {
		name        string
		reason      ReleaseReason
		withoutDone bool
	}{
		{name: "cleanly", reason: ReleaseCommit},
		{name: "after an error", reason: ReleaseError},
		{name: "cleanly, by a holder without done", reason: ReleaseCommit, withoutDone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newKillTestServer(t)
			pool := newKillTestPool(t, server, true)
			ctx := t.Context()

			var opts []ReservedConnOption
			if tc.withoutDone {
				opts = append(opts, WithoutDone())
			}
			conn, done, err := pool.NewConn(ctx, nil, opts...)
			require.NoError(t, err)

			// The first half of KillConnection.
			pool.mu.Lock()
			held := pool.removeForKill(conn)
			pool.mu.Unlock()
			assert.Equal(t, !tc.withoutDone, held)

			conn.Release(tc.reason, nil)
			requireReleasedOnce(t, pool, conn)

			// The second half, and the operation's done.
			pool.killRemoved(ctx, conn, held, ReleaseKill)
			if !tc.withoutDone {
				done()
			}
			requireReleasedOnce(t, pool, conn)
			if held {
				assert.Equal(t, int64(1), pool.Stats().KillCount, "the connection ended because it was killed")
			}
		})
	}
}

// TestKillConnection_RacesHolderRelease: a kill does not wait for the operation
// that holds the connection, and that operation may release the connection
// itself at the same moment. Whichever gets there first, the connection is
// released once and its slot in the regular pool is given up once, and a
// connection the kill found is closed. Run with -race.
func TestKillConnection_RacesHolderRelease(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason ReleaseReason
	}{
		{"clean release", ReleaseCommit},
		{"error release", ReleaseError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newKillTestServer(t)
			pool := newKillTestPool(t, server, true)
			ctx := t.Context()

			const rounds = 100
			for range rounds {
				conn, done, err := pool.NewConn(ctx, nil)
				require.NoError(t, err)

				var killErr error
				var wg sync.WaitGroup
				wg.Go(func() { killErr = pool.KillConnection(ctx, conn.ConnID()) })
				wg.Go(func() {
					conn.Release(tc.reason, nil)
					done()
				})
				wg.Wait()

				require.True(t, conn.IsReleased())
				if killErr == nil {
					require.True(t, conn.IsClosed(), "a connection the kill found must not be recycled")
				}
			}

			stats := pool.Stats()
			assert.Zero(t, stats.Active)
			assert.Equal(t, int64(rounds), stats.ReleaseCount, "each connection is released once")
			assert.Equal(t, int64(rounds), pool.onRelease.Load())
			assert.Zero(t, pool.conns.Stats().Borrowed, "each slot of the regular pool is given up once")
		})
	}
}

// TestKillConnection_WithoutDone: the holder of a connection made with
// WithoutDone never calls done, so a kill releases the connection itself.
func TestKillConnection_WithoutDone(t *testing.T) {
	server := newKillTestServer(t)
	pool := newKillTestPool(t, server, true)
	ctx := t.Context()

	conn, _, err := pool.NewConn(ctx, nil, WithoutDone())
	require.NoError(t, err)
	require.Equal(t, 1, pool.Stats().InUse)

	require.NoError(t, pool.KillConnection(ctx, conn.ConnID()))
	requireReleasedOnce(t, pool, conn)
}

// TestKill_FailedTerminate: a terminate that fails still ends the reservation.
// The socket is closed, so the operation on it fails and the backend ends when
// it next uses the socket, and the connection is released once. It is not
// logged as a kill.
func TestKill_FailedTerminate(t *testing.T) {
	t.Run("free connection", func(t *testing.T) {
		server := newKillTestServer(t)
		pool := newKillTestPool(t, server, false)
		ctx := t.Context()

		conn, done, err := pool.NewConn(ctx, nil)
		require.NoError(t, err)
		done()

		require.NoError(t, pool.KillConnection(ctx, conn.ConnID()))
		requireReleasedOnce(t, pool, conn)
		assert.True(t, pool.logs.has(logTerminateFailed))
		assert.False(t, pool.logs.has(logKilled))
	})

	t.Run("held connection", func(t *testing.T) {
		server := newKillTestServer(t)
		pool := newKillTestPool(t, server, false)
		ctx := t.Context()

		conn, done, err := pool.NewConn(ctx, nil)
		require.NoError(t, err)

		require.NoError(t, pool.KillConnection(ctx, conn.ConnID()))
		assert.True(t, conn.IsClosed(), "the socket is closed, so the operation fails at once")
		assert.False(t, conn.IsReleased())

		done()
		requireReleasedOnce(t, pool, conn)
		assert.True(t, pool.logs.has(logTerminateFailed))
		assert.False(t, pool.logs.has(logKilled))
	})

	t.Run("idle killer", func(t *testing.T) {
		server := newKillTestServer(t)
		pool := newKillTestPool(t, server, false)
		ctx := t.Context()

		conn, done, err := pool.NewConn(ctx, nil)
		require.NoError(t, err)
		done()
		expire(conn)

		require.Equal(t, 1, pool.KillTimedOut(ctx))
		requireReleasedOnce(t, pool, conn)
		assert.True(t, pool.logs.has(logTerminateFailed))
		assert.False(t, pool.logs.has(logKilledIdle))
	})

	t.Run("idle killer, terminated", func(t *testing.T) {
		server := newKillTestServer(t)
		pool := newKillTestPool(t, server, true)
		ctx := t.Context()

		conn, done, err := pool.NewConn(ctx, nil)
		require.NoError(t, err)
		done()
		expire(conn)

		require.Equal(t, 1, pool.KillTimedOut(ctx))
		requireReleasedOnce(t, pool, conn)
		assert.False(t, pool.logs.has(logTerminateFailed))
		assert.True(t, pool.logs.has(logKilledIdle))
	})
}

// drainKillPattern matches the statement a drain terminates a backend with.
const drainKillPattern = `SELECT CASE WHEN pg_terminate_backend.*`

// TestKillAllForDrain_HolderReleasedMeanwhile: a drain does not wait for the
// operation that holds a connection, and that operation can finish and release
// the connection while the drain's kill is on its way. The release is then the
// operation's own: the drain must not release the connection a second time,
// which gave its slot in the regular pool up twice. And however clean that
// release is, it closes the backend: the drain is terminating it, and a
// terminated backend must not go back to the regular pool.
func TestKillAllForDrain_HolderReleasedMeanwhile(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason ReleaseReason
	}{
		{"cleanly", ReleaseCommit},
		{"after an error", ReleaseError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newKillTestServer(t)
			pool := newKillTestPool(t, server, true)
			ctx := t.Context()

			conn, done, err := pool.NewConn(ctx, nil)
			require.NoError(t, err)

			// The operation ends and releases the connection while the drain
			// is terminating its backend.
			server.AddQueryPatternWithCallback(drainKillPattern, fakepgserver.MakeResult(
				[]string{"case"}, [][]any{{"t"}}), func(string) {
				conn.Release(tc.reason, nil)
				done()
			})

			_, err = pool.KillAllForDrain(ctx, time.Second)
			require.NoError(t, err)

			requireReleasedOnce(t, pool, conn)
			assert.False(t, pool.logs.has(logKilledForDrain), "the drain did not end this connection")
			assert.GreaterOrEqual(t, pool.conns.Stats().Requested, int64(0))
		})
	}
}

// TestKillAllForDrain_HolderStillOnTheSocket: the operation that holds a
// connection is still waiting for PostgreSQL when the drain terminates the
// backend. The drain closes the socket under it, so the operation fails at
// once, and leaves the release to the operation: the connection is released
// when the operation calls done, whether or not it released it itself first.
// Run with -race: the drain used to close the connection through the buffer
// the operation was using.
func TestKillAllForDrain_HolderStillOnTheSocket(t *testing.T) {
	for _, tc := range []struct {
		name           string
		holderReleases bool
	}{
		{"the operation only calls done", false},
		{"the operation releases the connection itself", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newKillTestServer(t)
			pool := newKillTestPool(t, server, true)
			ctx := t.Context()

			conn, done, err := pool.NewConn(ctx, nil)
			require.NoError(t, err)

			// The backend is terminated and gone.
			server.AddQueryPattern(drainKillPattern, fakepgserver.MakeResult([]string{"case"}, [][]any{{"t"}}))

			// PostgreSQL never answers the operation's statement.
			started := make(chan struct{})
			proceed := make(chan struct{})
			var startOnce, proceedOnce sync.Once
			t.Cleanup(func() { proceedOnce.Do(func() { close(proceed) }) })
			server.AddQueryPatternWithCallback("select slow_statement.*", &sqltypes.Result{CommandTag: "SELECT 1"}, func(string) {
				startOnce.Do(func() { close(started) })
				<-proceed
			})
			failed := make(chan error, 1)
			finish := make(chan struct{})
			var finishOnce sync.Once
			endOperation := func() { finishOnce.Do(func() { close(finish) }) }
			t.Cleanup(endOperation)
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				_, err := conn.Query(ctx, "select slow_statement()")
				failed <- err
				<-finish
				if tc.holderReleases {
					conn.Release(ReleaseError, nil)
				}
				done()
			}()
			<-started

			_, err = pool.KillAllForDrain(ctx, time.Second)
			require.NoError(t, err)

			select {
			case err := <-failed:
				require.Error(t, err, "the operation must fail when its backend is terminated")
			case <-time.After(10 * time.Second):
				t.Fatal("the operation was still waiting for PostgreSQL after the drain")
			}

			// The drain took the connection out of the pool and left the
			// release to the operation.
			assert.Zero(t, pool.Stats().Active)
			assert.False(t, conn.IsReleased())
			assert.Zero(t, pool.onRelease.Load())
			assert.True(t, pool.logs.has(logKilledForDrain))

			endOperation()
			<-finished
			requireReleasedOnce(t, pool, conn)
		})
	}
}

// TestKillAllForDrain_WithoutDone: the holder of a connection made with
// WithoutDone never calls done, so the drain releases the connection itself.
func TestKillAllForDrain_WithoutDone(t *testing.T) {
	server := newKillTestServer(t)
	pool := newKillTestPool(t, server, true)
	ctx := t.Context()

	conn, _, err := pool.NewConn(ctx, nil, WithoutDone())
	require.NoError(t, err)
	server.AddQueryPattern(drainKillPattern, fakepgserver.MakeResult([]string{"case"}, [][]any{{"t"}}))

	killed, err := pool.KillAllForDrain(ctx, time.Second)
	require.NoError(t, err)
	assert.Equal(t, 1, killed)
	requireReleasedOnce(t, pool, conn)
	assert.Equal(t, int64(1), pool.Stats().KillCount)
}

// TestNewLogicalReplicationConn_IsInUse: a replication tunnel is in use for
// its whole life, like every other connection the pool hands out.
func TestNewLogicalReplicationConn_IsInUse(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	conn, err := pool.NewLogicalReplicationConn(t.Context())
	require.NoError(t, err)
	defer conn.Release(ReleaseError, nil)

	assert.Equal(t, 1, pool.Stats().InUse)
}

// TestIdleKiller_SparesLongStatement runs the real background killer against
// a statement that takes several times the inactivity timeout, on the
// connection that statement created: the reservation's first statement has
// no earlier lookup to have reset anything.
func TestIdleKiller_SparesLongStatement(t *testing.T) {
	const timeout = 50 * time.Millisecond

	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	server.AddQueryPatternWithCallback("select slow", &sqltypes.Result{CommandTag: "SELECT 1"}, func(string) {
		// The idle killer scans every timeout/10, so it gets dozens of chances.
		time.Sleep(6 * timeout)
	})
	pool := newInUseTestPool(t, server, timeout)
	defer pool.Close()
	ctx := t.Context()

	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	_, err = conn.Query(ctx, "select slow")
	require.NoError(t, err, "a statement longer than the inactivity timeout must complete")
	assert.False(t, conn.IsReleased())
	assert.False(t, conn.IsClosed())
	assert.Zero(t, pool.Stats().TimeoutCount)

	// Once the statement is over the connection is idle, and is reaped after
	// the timeout as before.
	connDone()
	require.Eventually(t, func() bool { return pool.Stats().TimeoutCount == 1 }, 10*time.Second, 5*time.Millisecond,
		"an idle connection must still be reaped after the inactivity timeout")
	assert.True(t, conn.IsReleased())
}

// TestIdleKiller_NeverKillsConnInUse runs many sessions against a pool whose
// timeout is shorter than the operations they run, so the background killer is
// always looking for something to reap. Whatever the interleaving, a connection
// must never be released between a successful lookup and its done. Run with
// -race, it also covers the locking between Get, done and the killer.
func TestIdleKiller_NeverKillsConnInUse(t *testing.T) {
	const (
		timeout    = 2 * time.Millisecond
		sessions   = 8
		operations = 100
	)

	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, timeout)
	defer pool.Close()
	ctx := t.Context()

	var wg sync.WaitGroup
	killedInUse := make(chan int64, sessions*operations)
	for s := range sessions {
		wg.Go(func() {
			var conn *Conn // held in use while non-nil
			var connDone func()
			for op := range operations {
				if conn == nil {
					// The session has no reservation, or the killer reaped it
					// while it was idle: start a new one.
					var err error
					conn, connDone, err = pool.NewConn(ctx, nil)
					if !assert.NoError(t, err) {
						return
					}
				}

				// The operation: some longer than the timeout, some shorter.
				time.Sleep(time.Duration((s+op)%4) * time.Millisecond)
				if conn.IsReleased() {
					killedInUse <- conn.ConnID()
				}
				connDone()

				// The gap before the next statement, sometimes long enough for
				// the killer to take the connection.
				time.Sleep(time.Duration(op%3) * time.Millisecond)
				if next, nextDone, err := pool.Get(ctx, conn.ConnID()); err == nil {
					conn, connDone = next, nextDone
				} else {
					conn = nil
				}
			}
			if conn != nil {
				conn.Release(ReleaseCommit, nil)
				connDone()
			}
		})
	}
	wg.Wait()
	close(killedInUse)

	for connID := range killedInUse {
		t.Errorf("connection %d was released while an operation was running on it", connID)
	}
	require.Eventually(t, func() bool { return pool.Stats().Active == 0 }, 10*time.Second, 5*time.Millisecond,
		"every reservation is either released by its session or reaped once idle")
}

// BenchmarkGetDone measures one lookup of an idle reserved connection and the
// done that gives its lock back: what every statement on an existing
// reservation pays for the lock.
func BenchmarkGetDone(b *testing.B) {
	server := fakepgserver.New(b)
	defer server.Close()
	server.SetNeverFail(true)
	pool := NewPool(context.Background(), &PoolConfig{
		InactivityTimeout: manualKillTimeout,
		Logger:            slog.New(slog.DiscardHandler),
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig:   server.ClientConfig(),
			ConnPoolConfig: &connpool.Config{Capacity: 1, MaxIdleCount: 1},
		},
	})
	defer pool.Close()

	conn, done, err := pool.NewConn(b.Context(), nil)
	require.NoError(b, err)
	done()
	connID := conn.ConnID()

	b.ReportAllocs()
	for b.Loop() {
		_, done, err := pool.Get(b.Context(), connID)
		if err != nil {
			b.Fatal(err)
		}
		done()
	}
}
