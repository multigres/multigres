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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/multigres/multigres/go/common/fakepgserver"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
	"github.com/multigres/multigres/go/tools/telemetry"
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
	conn, done, err := pool.NewConn(ctx, nil)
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
	done()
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

	conn, done, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	done()
	require.Zero(t, pool.Stats().InUse)

	got, gotDone, ok := pool.Get(conn.ConnID())
	require.True(t, ok)
	require.Same(t, conn, got)
	assert.Equal(t, 1, pool.Stats().InUse)
	assert.Zero(t, pool.Stats().OverlapCount, "a lookup of an idle connection is not an overlap")

	expire(conn)
	assert.Zero(t, pool.KillTimedOut(ctx), "a looked-up connection is in use until its done is called")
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

	conn, done, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	done()
	expire(conn)

	got, gotDone, ok := pool.Get(conn.ConnID())
	assert.False(t, ok)
	assert.Nil(t, got)
	assert.Zero(t, pool.Stats().InUse, "a refused lookup must not leave the connection in use")

	// The done of a refused lookup has no use to end: it must not start the
	// timeout afresh and so save the connection from the idle killer.
	require.NotNil(t, gotDone)
	gotDone()
	assert.True(t, conn.IsTimedOut(), "the done of a refused lookup must not touch the connection")

	assert.Equal(t, 1, pool.KillTimedOut(ctx))
	assert.True(t, conn.IsReleased())
}

// TestGet_OverlapsOnConnInUse: in use is a count, not a lock. A second lookup
// while an operation runs succeeds even though the clock has expired, is
// counted as an overlap, and the connection stays in use until both have ended.
func TestGet_OverlapsOnConnInUse(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, done, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	// The first operation has run past the timeout when the second arrives.
	expire(conn)
	got, gotDone, ok := pool.Get(conn.ConnID())
	require.True(t, ok, "a connection in use cannot have timed out")
	require.Same(t, conn, got)
	stats := pool.Stats()
	assert.Equal(t, 1, stats.InUse, "InUse counts connections, not operations")
	assert.Equal(t, int64(1), stats.OverlapCount)

	// One of the two ends: still in use, and still spared.
	done()
	assert.Equal(t, 1, pool.Stats().InUse)
	assert.Zero(t, pool.KillTimedOut(ctx), "one operation is still running")
	assert.False(t, conn.IsReleased())

	// The last one ends: idle, with a fresh timeout.
	gotDone()
	assert.Zero(t, pool.Stats().InUse)
	assert.False(t, conn.IsTimedOut())
	assert.Zero(t, pool.KillTimedOut(ctx))

	expire(conn)
	assert.Equal(t, 1, pool.KillTimedOut(ctx))
	assert.True(t, conn.IsReleased())
}

// TestDone_ExtraCallDoesNotHideALaterOperation: a done called more than once
// must not drive the count below zero, or the next lookup would bring it back
// to zero and leave a running operation looking idle.
func TestDone_ExtraCallDoesNotHideALaterOperation(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, done, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	done()
	done() // extra

	_, gotDone, ok := pool.Get(conn.ConnID())
	require.True(t, ok)
	assert.Equal(t, 1, pool.Stats().InUse)

	expire(conn)
	assert.Zero(t, pool.KillTimedOut(ctx), "the looked-up connection is in use")
	assert.False(t, conn.IsReleased())
	gotDone()
}

// TestDone_ExtraCallDoesNotEndAnotherOperation: each done ends its own use and
// no other. Called a second time while another operation is running on the
// connection, it must not take that operation off the count: the connection
// would look idle, and the idle killer would reap it under a running
// operation.
func TestDone_ExtraCallDoesNotEndAnotherOperation(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, firstDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	_, secondDone, ok := pool.Get(conn.ConnID())
	require.True(t, ok)

	firstDone()
	firstDone() // extra: the second operation is still running
	assert.Equal(t, 1, pool.Stats().InUse, "an extra done ended an operation that was not its own")

	expire(conn)
	assert.Zero(t, pool.KillTimedOut(ctx), "the second operation is still running")
	assert.False(t, conn.IsReleased())

	secondDone()
	assert.Zero(t, pool.Stats().InUse)
	assert.False(t, conn.IsTimedOut(), "the last done must start the inactivity timeout afresh")

	// A done from a use that ended long ago does nothing to a later one.
	_, thirdDone, ok := pool.Get(conn.ConnID())
	require.True(t, ok)
	firstDone()
	secondDone()
	assert.Equal(t, 1, pool.Stats().InUse, "a done from an earlier use ended a later one")
	thirdDone()
	assert.Zero(t, pool.Stats().InUse)
}

// TestDone_ConcurrentCalls: done may be called from any goroutine. However
// many call it at once, the use it ends is taken off the count once. Run with
// -race, it also covers done against itself.
func TestDone_ConcurrentCalls(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	conn, firstDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	_, secondDone, ok := pool.Get(conn.ConnID())
	require.True(t, ok)

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(firstDone)
	}
	wg.Wait()
	assert.Equal(t, 1, pool.Stats().InUse, "the second operation is still running")

	secondDone()
	assert.Zero(t, pool.Stats().InUse)
}

// TestDone_AfterRelease: operations release the connection and then return
// through a deferred done, so done on a released connection must be safe.
func TestDone_AfterRelease(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	conn, done, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	conn.Release(ReleaseCommit, nil)
	done()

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
	got, gotDone, ok := pool.Get(conn.ConnID() + 1)
	assert.False(t, ok)
	assert.Nil(t, got)
	require.NotNil(t, gotDone)
	gotDone()
	assert.Equal(t, 1, pool.Stats().InUse, "the done of a failed lookup must not end another connection's use")

	// A closed pool.
	pool.Close()
	got, gotDone, ok = pool.Get(conn.ConnID())
	assert.False(t, ok)
	assert.Nil(t, got)
	require.NotNil(t, gotDone)
	gotDone()

	got, gotDone, err = pool.NewConn(ctx, nil)
	require.ErrorIs(t, err, connpool.ErrPoolClosed)
	assert.Nil(t, got)
	require.NotNil(t, gotDone)
	gotDone()
}

// TestKillConnection_KillsConnInUse: only the idle killer respects in use. An
// explicit kill ends the connection whatever is running on it.
func TestKillConnection_KillsConnInUse(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, done, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 1, pool.Stats().InUse)

	require.NoError(t, pool.KillConnection(ctx, conn.ConnID()))
	assert.True(t, conn.IsReleased())
	stats := pool.Stats()
	assert.Zero(t, stats.Active)
	assert.Equal(t, int64(1), stats.KillCount)
	assert.Zero(t, stats.TimeoutCount)

	// The operation the kill cut short still returns through its done.
	done()
	assert.Zero(t, pool.Stats().InUse)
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

	conn, done, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	_, err = conn.Query(ctx, "select slow")
	require.NoError(t, err, "a statement longer than the inactivity timeout must complete")
	assert.False(t, conn.IsReleased())
	assert.False(t, conn.IsClosed())
	assert.Zero(t, pool.Stats().TimeoutCount)

	// Once the statement is over the connection is idle, and is reaped after
	// the timeout as before.
	done()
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
			var conn *Conn  // held in use while non-nil
			var done func() // ends that use
			for op := range operations {
				if conn == nil {
					// The session has no reservation, or the killer reaped it
					// while it was idle: start a new one.
					var err error
					conn, done, err = pool.NewConn(ctx, nil)
					if !assert.NoError(t, err) {
						return
					}
				}

				// The operation: some longer than the timeout, some shorter.
				time.Sleep(time.Duration((s+op)%4) * time.Millisecond)
				if conn.IsReleased() {
					killedInUse <- conn.ConnID()
				}
				done()

				// The gap before the next statement, sometimes long enough for
				// the killer to take the connection.
				time.Sleep(time.Duration(op%3) * time.Millisecond)
				if next, nextDone, ok := pool.Get(conn.ConnID()); ok {
					conn, done = next, nextDone
				} else {
					conn = nil
				}
			}
			if conn != nil {
				conn.Release(ReleaseCommit, nil)
				done()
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

// overlappingOperations collects the mg.pooler.reserved.overlapping_operations counter.
func overlappingOperations(t *testing.T, reader *sdkmetric.ManualReader) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, mm := range sm.Metrics {
			if mm.Name != "mg.pooler.reserved.overlapping_operations" {
				continue
			}
			sum, ok := mm.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range sum.DataPoints {
				total += dp.Value
			}
		}
	}
	return total
}

// TestUseMetrics_OverlappingOperations: only a lookup of a connection that
// already has an operation running is counted.
func TestUseMetrics_OverlappingOperations(t *testing.T) {
	// Telemetry must be installed before NewPool so the pool's metrics bind to
	// the test reader's meter provider.
	setup := telemetry.SetupTestTelemetry(t)
	require.NoError(t, setup.Telemetry.InitTelemetry(t.Context(), "test-multipooler"))
	reader := setup.MetricReader

	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	conn, done, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	done()

	// One operation at a time: no overlap.
	_, gotDone, ok := pool.Get(conn.ConnID())
	require.True(t, ok)
	gotDone()
	assert.Zero(t, overlappingOperations(t, reader))

	// A second lookup while the first operation runs: one overlap.
	_, firstDone, ok := pool.Get(conn.ConnID())
	require.True(t, ok)
	_, secondDone, ok := pool.Get(conn.ConnID())
	require.True(t, ok)
	secondDone()
	firstDone()
	assert.Equal(t, int64(1), overlappingOperations(t, reader))

	// The nil receiver is a no-op, like txnMetrics.
	var nilM *useMetrics
	nilM.recordOverlap(context.Background())
}

// BenchmarkGetDone measures one lookup of an idle reserved connection and the
// done that ends it: what every statement on an existing reservation pays for
// in-use tracking.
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
		_, done, ok := pool.Get(connID)
		if !ok {
			b.Fatal("the connection is gone")
		}
		done()
	}
}
