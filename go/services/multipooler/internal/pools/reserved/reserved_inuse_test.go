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
	conn, err := pool.NewConn(ctx, nil)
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
	beforeEndUse := time.Now()
	conn.EndUse()
	assert.Zero(t, pool.Stats().InUse)
	assert.GreaterOrEqual(t, conn.expiryNanos.Load(), beforeEndUse.Add(manualKillTimeout).UnixNano(),
		"EndUse must start the inactivity timeout afresh")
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

	conn, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	conn.EndUse()
	require.Zero(t, pool.Stats().InUse)

	got, ok := pool.Get(conn.ConnID())
	require.True(t, ok)
	require.Same(t, conn, got)
	assert.Equal(t, 1, pool.Stats().InUse)
	assert.Zero(t, pool.Stats().OverlapCount, "a lookup of an idle connection is not an overlap")

	expire(conn)
	assert.Zero(t, pool.KillTimedOut(ctx), "a looked-up connection is in use until EndUse")
	assert.False(t, conn.IsReleased())

	got.EndUse()
	assert.Zero(t, pool.Stats().InUse)
	assert.False(t, conn.IsTimedOut(), "EndUse must start the inactivity timeout afresh")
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

	conn, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	conn.EndUse()
	expire(conn)

	got, ok := pool.Get(conn.ConnID())
	assert.False(t, ok)
	assert.Nil(t, got)
	assert.Zero(t, pool.Stats().InUse, "a refused lookup must not leave the connection in use")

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

	conn, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	// The first operation has run past the timeout when the second arrives.
	expire(conn)
	got, ok := pool.Get(conn.ConnID())
	require.True(t, ok, "a connection in use cannot have timed out")
	require.Same(t, conn, got)
	stats := pool.Stats()
	assert.Equal(t, 1, stats.InUse, "InUse counts connections, not operations")
	assert.Equal(t, int64(1), stats.OverlapCount)

	// One of the two ends: still in use, and still spared.
	conn.EndUse()
	assert.Equal(t, 1, pool.Stats().InUse)
	assert.Zero(t, pool.KillTimedOut(ctx), "one operation is still running")
	assert.False(t, conn.IsReleased())

	// The last one ends: idle, with a fresh timeout.
	got.EndUse()
	assert.Zero(t, pool.Stats().InUse)
	assert.False(t, conn.IsTimedOut())
	assert.Zero(t, pool.KillTimedOut(ctx))

	expire(conn)
	assert.Equal(t, 1, pool.KillTimedOut(ctx))
	assert.True(t, conn.IsReleased())
}

// TestEndUse_ExtraCallDoesNotHideALaterOperation: an unpaired EndUse must not
// drive the count below zero, or the next lookup would bring it back to zero
// and leave a running operation looking idle.
func TestEndUse_ExtraCallDoesNotHideALaterOperation(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	conn.EndUse()
	conn.EndUse() // unpaired

	got, ok := pool.Get(conn.ConnID())
	require.True(t, ok)
	assert.Equal(t, 1, pool.Stats().InUse)

	expire(conn)
	assert.Zero(t, pool.KillTimedOut(ctx), "the looked-up connection is in use")
	assert.False(t, conn.IsReleased())
	got.EndUse()
}

// TestEndUse_AfterRelease: operations release the connection and then return
// through a deferred EndUse, so EndUse on a released connection must be safe.
func TestEndUse_AfterRelease(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	conn, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	conn.Release(ReleaseCommit, nil)
	conn.EndUse()

	stats := pool.Stats()
	assert.Zero(t, stats.Active)
	assert.Zero(t, stats.InUse)

	// A connection that was never in a pool has nothing to record.
	(&Conn{}).EndUse()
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

	conn, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 1, pool.Stats().InUse)

	require.NoError(t, pool.KillConnection(ctx, conn.ConnID()))
	assert.True(t, conn.IsReleased())
	stats := pool.Stats()
	assert.Zero(t, stats.Active)
	assert.Equal(t, int64(1), stats.KillCount)
	assert.Zero(t, stats.TimeoutCount)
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

	conn, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	_, err = conn.Query(ctx, "select slow")
	require.NoError(t, err, "a statement longer than the inactivity timeout must complete")
	assert.False(t, conn.IsReleased())
	assert.False(t, conn.IsClosed())
	assert.Zero(t, pool.Stats().TimeoutCount)

	// Once the statement is over the connection is idle, and is reaped after
	// the timeout as before.
	conn.EndUse()
	require.Eventually(t, func() bool { return pool.Stats().TimeoutCount == 1 }, 10*time.Second, 5*time.Millisecond,
		"an idle connection must still be reaped after the inactivity timeout")
	assert.True(t, conn.IsReleased())
}

// TestIdleKiller_NeverKillsConnInUse runs many sessions against a pool whose
// timeout is shorter than the operations they run, so the background killer is
// always looking for something to reap. Whatever the interleaving, a connection
// must never be released between a successful lookup and its EndUse. Run with
// -race, it also covers the locking between Get, EndUse and the killer.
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
			for op := range operations {
				if conn == nil {
					// The session has no reservation, or the killer reaped it
					// while it was idle: start a new one.
					var err error
					conn, err = pool.NewConn(ctx, nil)
					if !assert.NoError(t, err) {
						return
					}
				}

				// The operation: some longer than the timeout, some shorter.
				time.Sleep(time.Duration((s+op)%4) * time.Millisecond)
				if conn.IsReleased() {
					killedInUse <- conn.ConnID()
				}
				conn.EndUse()

				// The gap before the next statement, sometimes long enough for
				// the killer to take the connection.
				time.Sleep(time.Duration(op%3) * time.Millisecond)
				if next, ok := pool.Get(conn.ConnID()); ok {
					conn = next
				} else {
					conn = nil
				}
			}
			if conn != nil {
				conn.Release(ReleaseCommit, nil)
				conn.EndUse()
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

	conn, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	conn.EndUse()

	// One operation at a time: no overlap.
	got, ok := pool.Get(conn.ConnID())
	require.True(t, ok)
	got.EndUse()
	assert.Zero(t, overlappingOperations(t, reader))

	// A second lookup while the first operation runs: one overlap.
	first, ok := pool.Get(conn.ConnID())
	require.True(t, ok)
	second, ok := pool.Get(conn.ConnID())
	require.True(t, ok)
	second.EndUse()
	first.EndUse()
	assert.Equal(t, int64(1), overlappingOperations(t, reader))

	// The nil receiver is a no-op, like txnMetrics.
	var nilM *useMetrics
	nilM.recordOverlap(context.Background())
}
