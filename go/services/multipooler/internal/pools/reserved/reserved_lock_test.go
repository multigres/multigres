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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/multigres/multigres/go/common/fakepgserver"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// getResult is what a Pool.Get returned.
type getResult struct {
	conn *Conn
	done func()
	err  error
}

// asyncGet is a Pool.Get running on its own goroutine, for a lookup that is
// expected to wait.
type asyncGet struct {
	done chan getResult
}

// getAsync starts a lookup of connID on its own goroutine.
func getAsync(ctx context.Context, pool *Pool, connID int64) *asyncGet {
	g := &asyncGet{done: make(chan getResult, 1)}
	go func() {
		conn, done, err := pool.Get(ctx, connID)
		g.done <- getResult{conn: conn, done: done, err: err}
	}()
	return g
}

// wait returns what the lookup returned, and fails the test if it has not
// returned within ten seconds: a lookup that should have been woken was not.
func (g *asyncGet) wait(t *testing.T) getResult {
	t.Helper()
	select {
	case res := <-g.done:
		return res
	case <-time.After(10 * time.Second):
		t.Fatal("the lookup was still waiting 10s after it should have returned")
		return getResult{}
	}
}

// stillWaiting fails the test if the lookup has returned. The lookup is known
// to have found the connection in use (see waitForLockWaits), so a short pause
// is enough to show that nothing lets it through.
func (g *asyncGet) stillWaiting(t *testing.T) {
	t.Helper()
	select {
	case res := <-g.done:
		t.Fatalf("the lookup returned (conn=%v, err=%v) while another operation held the connection", res.conn != nil, res.err)
	case <-time.After(20 * time.Millisecond):
	}
}

// waitForLockWaits waits until total lookups, counted since the pool was
// made, have found their connection in use: each is parked in Pool.Get, or is
// about to park.
func waitForLockWaits(t *testing.T, pool *Pool, total int64) {
	t.Helper()
	require.Eventually(t, func() bool { return pool.Stats().LockWaitCount == total }, 10*time.Second, time.Millisecond,
		"expected %d lookups to have found a connection in use", total)
}

// TestGet_WaitsForRunningOperation is what the lock is for: a lookup of a
// connection that an operation holds does not get it until that operation has
// ended, however far past the inactivity timeout that operation has run.
func TestGet_WaitsForRunningOperation(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	// The first operation has run past the timeout when the second arrives.
	expire(conn)
	second := getAsync(ctx, pool, conn.ConnID())
	waitForLockWaits(t, pool, 1)
	second.stillWaiting(t)
	assert.Equal(t, 1, pool.Stats().InUse)
	assert.Zero(t, pool.KillTimedOut(ctx), "the first operation is still running")

	// The first operation ends: the second gets the connection, in use again.
	connDone()
	got := second.wait(t)
	require.NoError(t, got.err)
	require.Same(t, conn, got.conn)
	stats := pool.Stats()
	assert.Equal(t, 1, stats.InUse)
	assert.Equal(t, int64(1), stats.LockWaitCount)

	expire(conn)
	assert.Zero(t, pool.KillTimedOut(ctx), "the second operation is running")
	assert.False(t, conn.IsReleased())

	// The second one ends: idle, with a fresh timeout.
	got.done()
	assert.Zero(t, pool.Stats().InUse)
	assert.False(t, conn.IsTimedOut())
	assert.Zero(t, pool.KillTimedOut(ctx))

	expire(conn)
	assert.Equal(t, 1, pool.KillTimedOut(ctx))
	assert.True(t, conn.IsReleased())
}

// TestGet_WaitersTakeTurns: every lookup waiting for a connection gets it, one
// at a time.
func TestGet_WaitersTakeTurns(t *testing.T) {
	const waiters = 5

	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	var holders atomic.Int32
	var wg sync.WaitGroup
	for range waiters {
		wg.Go(func() {
			_, gotDone, err := pool.Get(ctx, conn.ConnID())
			if !assert.NoError(t, err) {
				return
			}
			assert.Equal(t, int32(1), holders.Add(1), "two operations held the connection at once")
			time.Sleep(time.Millisecond)
			holders.Add(-1)
			gotDone()
		})
	}
	waitForLockWaits(t, pool, waiters)
	assert.Equal(t, int32(0), holders.Load(), "a lookup got the connection while its first operation held it")

	connDone()
	wg.Wait()
	stats := pool.Stats()
	assert.Zero(t, stats.InUse)
	assert.Equal(t, int64(waiters), stats.LockWaitCount)
}

// TestGet_ContextEndsWhileWaiting: a lookup whose context ends while it waits
// reports that the connection is in use, with the cause of the context's end.
// That is not a lost reservation: the connection stays where it is, held by
// the operation that has it.
func TestGet_ContextEndsWhileWaiting(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	// A reservation whose first operation left it holding a transaction and a
	// temp table, and which a second operation is now changing.
	conn, connDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	conn.AddReservationReason(protoutil.ReasonTransaction | protoutil.ReasonTempTable)
	connDone()
	holder, holderDone, err := pool.Get(t.Context(), conn.ConnID())
	require.NoError(t, err)
	holder.RemoveReservationReason(protoutil.ReasonTransaction)

	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()

		got, _, err := pool.Get(ctx, conn.ConnID())
		require.Nil(t, got)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, ErrConnInUse)
		assert.NotErrorIs(t, err, ErrConnNotFound, "a connection in use is not a lost reservation")
	})

	t.Run("cancellation with a cause", func(t *testing.T) {
		cause := errors.New("the client went away")
		ctx, cancel := context.WithCancelCause(t.Context())
		before := pool.Stats().LockWaitCount
		waiting := getAsync(ctx, pool, conn.ConnID())
		waitForLockWaits(t, pool, before+1)
		cancel(cause)

		got := waiting.wait(t)
		require.Nil(t, got.conn)
		require.ErrorIs(t, got.err, cause)
		require.ErrorIs(t, got.err, ErrConnInUse)
	})

	// Neither lookup took or disturbed anything: the operation still holds the
	// connection, and once it ends the connection can be looked up again.
	stats := pool.Stats()
	assert.Equal(t, 1, stats.Active)
	assert.Equal(t, 1, stats.InUse)
	assert.Equal(t, int64(2), stats.LockWaitCount)
	assert.False(t, conn.IsReleased())

	holderDone()
	next, nextDone, err := pool.Get(t.Context(), conn.ConnID())
	require.NoError(t, err, "the lock must not have been left with a lookup that gave up")
	assert.Equal(t, protoutil.ReasonTempTable, next.RemainingReasons())
	nextDone()
}

// TestGet_ContextEndsAsLockIsGivenBack: a waiting lookup's context ends at the
// very moment the operation it waits for gives the lock back. Whichever the
// lookup notices first, it either holds the connection, and gives it back like
// any other operation, or it does not hold it. The lock is never left with a
// lookup that has gone: the next lookup gets the connection at once.
func TestGet_ContextEndsAsLockIsGivenBack(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	conn, connDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	connDone()

	var acquired, gaveUp int
	for i := range 200 {
		_, holderDone, err := pool.Get(t.Context(), conn.ConnID())
		require.NoError(t, err, "the lock was left with a lookup that gave up")

		ctx, cancel := context.WithCancel(t.Context())
		waiting := getAsync(ctx, pool, conn.ConnID())
		waitForLockWaits(t, pool, int64(i)+1)

		var wg sync.WaitGroup
		wg.Go(holderDone)
		wg.Go(cancel)
		wg.Wait()

		got := waiting.wait(t)
		if got.err == nil {
			acquired++
			require.Same(t, conn, got.conn)
			require.Equal(t, 1, pool.Stats().InUse)
			got.done()
		} else {
			gaveUp++
			require.ErrorIs(t, got.err, ErrConnInUse)
			require.ErrorIs(t, got.err, context.Canceled)
		}

		require.Zero(t, pool.Stats().InUse)
	}
	t.Logf("the waiting lookup got the connection %d times and gave up %d times", acquired, gaveUp)
}

// TestGet_ConnInUseWithEndedContext: a lookup made with a context that has
// already ended does not wait at all for a connection in use.
func TestGet_ConnInUseWithEndedContext(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	conn, connDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	defer connDone()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	got, _, err := pool.Get(ctx, conn.ConnID())
	require.Nil(t, got)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, ErrConnInUse)
	assert.Equal(t, int64(1), pool.Stats().LockWaitCount, "it found the connection in use, so it counts")
}

// TestGet_FreeConnIgnoresEndedContext: the context only bounds the wait. The
// cleanup that follows a cancelled request (an abort of its COPY, say) runs
// with that request's context, and must still get a connection nothing holds.
func TestGet_FreeConnIgnoresEndedContext(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	conn, connDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	connDone()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	got, gotDone, err := pool.Get(ctx, conn.ConnID())
	require.NoError(t, err)
	require.Same(t, conn, got)
	assert.Equal(t, 1, pool.Stats().InUse)
	assert.Zero(t, pool.Stats().LockWaitCount)
	gotDone()

	// A reservation that is gone is reported gone whatever the context.
	_, _, err = pool.Get(ctx, conn.ConnID()+1000)
	require.ErrorIs(t, err, ErrConnNotFound)
}

// TestGet_ReleasedWhileWaiting: when the operation that holds the connection
// releases it, the lookups waiting for it find the reservation gone. They must
// not get a backend that is on its way back to the regular pool.
func TestGet_ReleasedWhileWaiting(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	first := getAsync(ctx, pool, conn.ConnID())
	second := getAsync(ctx, pool, conn.ConnID())
	waitForLockWaits(t, pool, 2)

	// What an executor entry point does when its statement ends the
	// reservation: release, then return through the deferred done.
	conn.Release(ReleaseCommit, nil)
	for _, waiting := range []*asyncGet{first, second} {
		got := waiting.wait(t)
		assert.Nil(t, got.conn)
		assert.ErrorIs(t, got.err, ErrConnNotFound)
	}
	connDone()

	assert.Zero(t, pool.Stats().Active)
}

// TestGet_KilledWhileWaiting: KillConnection does not wait for the lock. It
// ends a connection that one operation holds and another waits for, and the
// one waiting finds the reservation gone at once, before the holder returns.
// The connection itself is released when the holder does return.
func TestGet_KilledWhileWaiting(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	waiting := getAsync(ctx, pool, conn.ConnID())
	waitForLockWaits(t, pool, 1)

	require.NoError(t, pool.KillConnection(ctx, conn.ConnID()))
	got := waiting.wait(t)
	assert.Nil(t, got.conn)
	assert.ErrorIs(t, got.err, ErrConnNotFound)
	assert.False(t, conn.IsReleased())

	// The holder comes back from its interrupted operation.
	connDone()
	assert.True(t, conn.IsReleased())
	stats := pool.Stats()
	assert.Zero(t, stats.Active)
	assert.Equal(t, int64(1), stats.KillCount)
}

// TestGet_PoolClosedWhileWaiting: closing the pool does not wait for any lock
// either, and does not leave a lookup parked on a connection that is gone.
func TestGet_PoolClosedWhileWaiting(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	waiting := getAsync(ctx, pool, conn.ConnID())
	waitForLockWaits(t, pool, 1)

	pool.Close()
	got := waiting.wait(t)
	assert.Nil(t, got.conn)
	assert.ErrorIs(t, got.err, ErrConnNotFound)
	assert.True(t, conn.IsReleased())

	connDone()
	_, _, err = pool.Get(ctx, conn.ConnID())
	assert.ErrorIs(t, err, ErrConnNotFound)
}

// TestGet_WaiterFindsTimedOutConnGone: the timeout rule is the same for a
// lookup that waited as for one that did not. Giving the lock back starts the
// timeout afresh, so a waiting lookup normally gets the connection; if the
// connection is idle past its timeout all the same when the lookup wakes, it
// is gone, as for any other lookup.
func TestGet_WaiterFindsTimedOutConnGone(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)

	waiting := getAsync(ctx, pool, conn.ConnID())
	waitForLockWaits(t, pool, 1)

	// A timeout so short that the connection has expired again by the time
	// the waiting lookup wakes.
	conn.SetInactivityTimeout(time.Nanosecond)
	connDone()

	got := waiting.wait(t)
	require.Nil(t, got.conn)
	require.ErrorIs(t, got.err, ErrConnNotFound)
	assert.Zero(t, pool.Stats().InUse)
}

// TestDone_SecondCallDoesNotGiveAwayAnothersLock: a done function gives back
// the one hold it was handed out with. Called again after another operation
// has taken the connection, it must leave that operation's lock alone: the
// connection would look free, a waiting lookup would take it, and two
// operations would share one PostgreSQL socket.
func TestDone_SecondCallDoesNotGiveAwayAnothersLock(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()
	ctx := t.Context()

	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	connDone()

	// The next operation takes the connection.
	_, gotDone, err := pool.Get(ctx, conn.ConnID())
	require.NoError(t, err)
	assert.Equal(t, 1, pool.Stats().InUse)

	// The first holder's done, called again, changes nothing: a second lookup
	// still waits, and the idle killer still leaves the connection alone.
	connDone()
	assert.Equal(t, 1, pool.Stats().InUse)
	waiting := getAsync(ctx, pool, conn.ConnID())
	waitForLockWaits(t, pool, 1)
	waiting.stillWaiting(t)
	expire(conn)
	assert.Zero(t, pool.KillTimedOut(ctx), "the looked-up connection is in use")
	assert.False(t, conn.IsReleased())

	gotDone()
	next := waiting.wait(t)
	require.NoError(t, next.err)

	// And the done of the second holder does not give away the third's.
	gotDone()
	assert.Equal(t, 1, pool.Stats().InUse)
	next.done()
	assert.Zero(t, pool.Stats().InUse)
}

// TestLock_OneOperationAtATime hammers one reservation from many goroutines,
// some of which give up waiting after a deadline of about the length of an
// operation, so that a context ends at the moment a lock is given back as
// often as chance allows. Whatever the interleaving, two operations never hold
// the connection at once, and when everything has returned the lock is free:
// none was left with a lookup that gave up. Run with -race, it also covers the
// locking between Get, done and the lookups that wait.
func TestLock_OneOperationAtATime(t *testing.T) {
	const (
		workers    = 8
		operations = 150
	)

	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	conn, connDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	connDone()

	var holders, acquired, gaveUp atomic.Int64
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for op := range operations {
				// A deadline that is sometimes shorter than the operations
				// ahead in the queue, sometimes about as long, sometimes longer.
				ctx, cancel := context.WithTimeout(t.Context(), time.Duration((w+op)%5)*100*time.Microsecond)
				_, gotDone, err := pool.Get(ctx, conn.ConnID())
				cancel()
				if err != nil {
					if !assert.ErrorIs(t, err, ErrConnInUse, "the reservation is never gone in this test") {
						return
					}
					gaveUp.Add(1)
					continue
				}
				if n := holders.Add(1); n != 1 {
					t.Errorf("%d operations held the connection at once", n)
				}
				acquired.Add(1)
				time.Sleep(time.Duration(op%3) * 100 * time.Microsecond)
				holders.Add(-1)
				gotDone()
			}
		})
	}
	wg.Wait()

	assert.Equal(t, int64(workers*operations), acquired.Load()+gaveUp.Load())
	assert.NotZero(t, acquired.Load())
	stats := pool.Stats()
	assert.Equal(t, 1, stats.Active)
	assert.Zero(t, stats.InUse, "a lock was left held after every operation ended")

	// The lock is free: a lookup with no time to wait gets the connection.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, gotDone, err := pool.Get(ctx, conn.ConnID())
	require.NoError(t, err, "the lock was left with a lookup that gave up")
	gotDone()
}

// TestLock_ReleaseAndKillUnderContention runs the requests of one session
// against everything that can take its reservation away: the holder releasing
// it, an explicit kill, and the background idle killer with a timeout shorter
// than the operations. Two operations never hold a connection at once; an
// operation never finds its connection released under it; and no lookup is
// left parked on a connection that is gone.
func TestLock_ReleaseAndKillUnderContention(t *testing.T) {
	const (
		timeout    = 2 * time.Millisecond
		workers    = 4
		operations = 60
	)

	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	pool := newInUseTestPool(t, server, timeout)
	defer pool.Close()
	// A deadline, so that a failure cannot leave a worker waiting for good.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	// The session's current reservation, or 0 when it has none. A session has
	// one reservation at a time, so the worker that finds it gone starts the
	// next one alone, under startMu. That also keeps the number of backend
	// connections this test opens small: every reservation that ends here
	// closes one.
	var current atomic.Int64
	var startMu sync.Mutex
	// acquire returns the session's reservation, held by the caller.
	acquire := func() (*Conn, func(), bool) {
		for {
			connID := current.Load()
			if connID == 0 {
				startMu.Lock()
				if current.Load() != 0 {
					startMu.Unlock()
					continue
				}
				created, createdDone, err := pool.NewConn(ctx, nil)
				if err != nil {
					startMu.Unlock()
					t.Errorf("NewConn failed: %v (pool: %+v)", err, pool.Stats())
					return nil, nil, false
				}
				current.Store(created.ConnID())
				startMu.Unlock()
				return created, createdDone, true
			}
			got, gotDone, err := pool.Get(ctx, connID)
			switch {
			case err == nil:
				return got, gotDone, true
			case errors.Is(err, ErrConnNotFound):
				current.CompareAndSwap(connID, 0)
			default:
				t.Errorf("lookup failed with neither a connection nor ErrConnNotFound: %v (pool: %+v)", err, pool.Stats())
				return nil, nil, false
			}
		}
	}

	// holders counts the operations holding each connection.
	var holders sync.Map
	holdersOf := func(connID int64) *atomic.Int32 {
		n, _ := holders.LoadOrStore(connID, new(atomic.Int32))
		return n.(*atomic.Int32)
	}

	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for op := range operations {
				conn, connDone, ok := acquire()
				if !ok {
					return
				}

				n := holdersOf(conn.ConnID())
				if got := n.Add(1); got != 1 {
					t.Errorf("%d operations held connection %d at once", got, conn.ConnID())
				}
				// The operation: some longer than the timeout, some shorter.
				time.Sleep(time.Duration((w+op)%4) * time.Millisecond)
				if conn.IsReleased() {
					t.Errorf("connection %d was released while an operation held it", conn.ConnID())
				}
				n.Add(-1)

				switch (w + op) % 10 {
				case 0:
					// The operation ends the reservation.
					conn.Release(ReleaseCommit, nil)
				case 5:
					// Something kills the connection as the operation returns.
					_ = pool.KillConnection(ctx, conn.ConnID())
				}
				connDone()

				// The session's next request comes a moment later, often
				// later than the timeout, so that the idle killer sometimes
				// finds the connection with nobody waiting for it.
				time.Sleep(time.Duration((w+2*op)%4) * 4 * time.Millisecond)
			}
		})
	}
	wg.Wait()

	require.Eventually(t, func() bool { return pool.Stats().Active == 0 }, 10*time.Second, 5*time.Millisecond,
		"every reservation is released, killed, or reaped once idle")
	stats := pool.Stats()
	t.Logf("reservations: %d started, %d killed, %d reaped idle; %d lookups found their connection in use",
		stats.ReserveCount, stats.KillCount, stats.TimeoutCount, stats.LockWaitCount)
}

// lockWaits collects the mg.pooler.reserved.lock_waits counter by outcome.
func lockWaits(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	byOutcome := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, mm := range sm.Metrics {
			if mm.Name != "mg.pooler.reserved.lock_waits" {
				continue
			}
			sum, ok := mm.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range sum.DataPoints {
				outcome, _ := dp.Attributes.Value("outcome")
				byOutcome[outcome.AsString()] += dp.Value
			}
		}
	}
	return byOutcome
}

// TestUseMetrics_LockWaits: only a lookup that had to wait is counted, once,
// under how its wait ended.
func TestUseMetrics_LockWaits(t *testing.T) {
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
	ctx := t.Context()

	conn, connDone, err := pool.NewConn(ctx, nil)
	require.NoError(t, err)
	connDone()

	// One operation at a time, and a lookup of a reservation that is not
	// there: nothing waits.
	_, gotDone, err := pool.Get(ctx, conn.ConnID())
	require.NoError(t, err)
	gotDone()
	_, _, err = pool.Get(ctx, conn.ConnID()+1000)
	require.ErrorIs(t, err, ErrConnNotFound)
	assert.Empty(t, lockWaits(t, reader))
	assert.Zero(t, pool.Stats().LockWaitCount)

	// A lookup that waits and gets the connection.
	_, firstDone, err := pool.Get(ctx, conn.ConnID())
	require.NoError(t, err)
	waiting := getAsync(ctx, pool, conn.ConnID())
	waitForLockWaits(t, pool, 1)
	firstDone()
	holder := waiting.wait(t)
	require.NoError(t, holder.err)
	assert.Equal(t, map[string]int64{lockWaitAcquired: 1}, lockWaits(t, reader))

	// One whose context ends first.
	short, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	_, _, err = pool.Get(short, conn.ConnID())
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, map[string]int64{lockWaitAcquired: 1, lockWaitCancelled: 1}, lockWaits(t, reader))

	// One that finds the connection gone when it wakes.
	waiting = getAsync(ctx, pool, conn.ConnID())
	waitForLockWaits(t, pool, 3)
	holder.conn.Release(ReleaseCommit, nil)
	require.ErrorIs(t, waiting.wait(t).err, ErrConnNotFound)
	holder.done()
	assert.Equal(t, map[string]int64{lockWaitAcquired: 1, lockWaitCancelled: 1, lockWaitGone: 1}, lockWaits(t, reader))
	assert.Equal(t, int64(3), pool.Stats().LockWaitCount)

	// The nil receiver is a no-op, like txnMetrics.
	var nilM *useMetrics
	nilM.recordLockWait(context.Background(), lockWaitAcquired)
}
