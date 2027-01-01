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

package executor

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/fakepgserver"
	"github.com/multigres/multigres/go/common/protoutil"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/connstate"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/admin"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/reserved"
)

// lookupPoolManager is a stubPoolManager whose GetReservedConn looks the
// connection up in a real reserved pool, so that a lookup takes the
// connection's lock, and waits for it, exactly as the real pool manager's does.
type lookupPoolManager struct {
	stubPoolManager
	pool *reserved.Pool
}

func (m *lookupPoolManager) GetReservedConn(ctx context.Context, connID int64, _ string) (*reserved.Conn, func(), error) {
	return m.pool.Get(ctx, connID)
}

func (m *lookupPoolManager) KillReservedConn(ctx context.Context, connID int64, _ string) bool {
	return m.pool.KillConnection(ctx, connID) == nil
}

// newInUseTestExecutor returns an Executor over a real reserved pool on a fake
// server that accepts any query. The pool's inactivity timeout is long enough
// that its idle killer never runs during a test.
func newInUseTestExecutor(t *testing.T) (*Executor, *reserved.Pool, *connstate.SettingsCache) {
	t.Helper()
	e, pool, cache, _ := newInUseTestExecutorOnServer(t)
	return e, pool, cache
}

// newInUseTestExecutorOnServer is newInUseTestExecutor for a test that also
// scripts the fake server.
func newInUseTestExecutorOnServer(t *testing.T) (*Executor, *reserved.Pool, *connstate.SettingsCache, *fakepgserver.Server) {
	t.Helper()
	server := fakepgserver.New(t)
	t.Cleanup(server.Close)
	server.SetNeverFail(true)

	// The admin pool is what terminates a backend: the path a cleanup takes
	// when the operation holding its connection outlasts the wait.
	adminPool := admin.NewPool(context.Background(), &admin.PoolConfig{
		ClientConfig:   server.ClientConfig(),
		ConnPoolConfig: &connpool.Config{Capacity: 1, MaxIdleCount: 1},
	})
	adminPool.Open()

	cache := connstate.NewSettingsCache(16)
	pool := reserved.NewPool(context.Background(), &reserved.PoolConfig{
		InactivityTimeout: time.Hour,
		SettingsCache:     cache,
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig:   server.ClientConfig(),
			AdminPool:      adminPool,
			ConnPoolConfig: &connpool.Config{Capacity: 2, MaxIdleCount: 2},
		},
	})
	// Registered after the server's cleanup so that they run first: the fake
	// server's Close waits for its connections to go away.
	t.Cleanup(adminPool.Close)
	t.Cleanup(pool.Close)

	pm := &lookupPoolManager{
		stubPoolManager: stubPoolManager{newReservedPool: pool, settingsCache: cache},
		pool:            pool,
	}
	e := NewExecutor(slog.Default(), pm, &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}, false)
	return e, pool, cache, server
}

// TestEntryPointsLeaveReservedConnIdle: every executor entry point that looks
// up or creates a reserved connection must end its use of it, exactly once,
// before it returns. One that forgets leaves the connection locked for ever:
// every later statement of the session waits for it until its own deadline,
// and the idle killer never reaps a connection that is in use, so an abandoned
// reservation would hold its backend until the pooler restarts.
//
// Each case is arranged so that the reservation survives the call. A released
// connection is out of the pool whatever its lock says, so it would prove
// nothing.
//
// The COPY data path (CopyReady, CopyFinalize, CopyOutReady, CopyOutStream)
// needs a server that speaks the COPY sub-protocol, which the fake one does
// not. The end-to-end reserved connection tests cover it.
func TestEntryPointsLeaveReservedConnIdle(t *testing.T) {
	// The reasons an existing reservation holds, chosen so that no case below
	// removes the last one: COMMIT and ROLLBACK leave the temp table and
	// setseed reasons, and DISCARD ALL leaves setseed, which is sticky.
	const existingReasons = protoutil.ReasonTransaction | protoutil.ReasonTempTable | protoutil.ReasonSetSeed

	stmt := &query.PreparedStatement{Name: "stmt0", Query: "SELECT 1"}
	txnReservation := &query.ReservationOptions{Reasons: protoutil.ReasonTransaction}

	existing := []struct {
		name string
		run  func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error
	}{
		{"ExecuteQuery", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			_, _, err := e.ExecuteQuery(ctx, nil, "SELECT 1", opts)
			return err
		}},
		{"StreamExecute", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			_, err := e.StreamExecute(ctx, nil, "SELECT 1", opts, nil, noopCallback)
			return err
		}},
		{"PortalStreamExecute", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			_, err := e.PortalStreamExecute(ctx, nil, stmt, &query.Portal{Name: "p0"}, opts, nil, nil, noopCallback)
			return err
		}},
		{"Describe", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			_, err := e.Describe(ctx, nil, stmt, nil, opts)
			return err
		}},
		{"ConcludeTransaction commit", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			_, _, err := e.ConcludeTransaction(ctx, nil, opts,
				multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT, nil, false, false, nil)
			return err
		}},
		{"ConcludeTransaction rollback", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			_, _, err := e.ConcludeTransaction(ctx, nil, opts,
				multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK, nil, false, false, map[string]string{})
			return err
		}},
		{"DiscardTempTables", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			_, _, err := e.DiscardTempTables(ctx, nil, opts)
			return err
		}},
		{"ReleaseReservedConnection keeping sticky reservations", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			_, err := e.ReleaseReservedConnection(ctx, nil, opts, true)
			return err
		}},
		{"CopyAbort with no COPY in progress", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			_, err := e.CopyAbort(ctx, nil, "client gave up", opts)
			return err
		}},
		{"CopySendData", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			return e.CopySendData(ctx, nil, []byte("1\t2\n"), opts)
		}},
	}
	for _, tc := range existing {
		t.Run("existing reservation/"+tc.name, func(t *testing.T) {
			e, pool, cache := newInUseTestExecutor(t)
			ctx := t.Context()

			// A reservation between two statements: nothing is running on it.
			rconn, rconnDone, err := pool.NewConn(ctx, cache.GetOrCreate(nil))
			require.NoError(t, err)
			rconn.AddReservationReason(existingReasons)
			rconnDone()
			require.Zero(t, pool.Stats().InUse)

			err = tc.run(ctx, e, &query.ExecuteOptions{User: "postgres", ReservedConnectionId: uint64(rconn.ConnID())})
			require.NoError(t, err)

			stats := pool.Stats()
			require.Equal(t, 1, stats.Active, "the reservation must survive the call, or the check below proves nothing")
			assert.Zero(t, stats.InUse, "the entry point returned with the reserved connection still in use")
			assert.Zero(t, stats.LockWaitCount)
		})
	}

	created := []struct {
		name string
		run  func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error
	}{
		{"StreamExecute", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			_, err := e.StreamExecute(ctx, nil, "SELECT 1", opts, txnReservation, noopCallback)
			return err
		}},
		{"PortalStreamExecute", func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) error {
			_, err := e.PortalStreamExecute(ctx, nil, stmt, &query.Portal{Name: "p0"}, opts, nil, txnReservation, noopCallback)
			return err
		}},
	}
	for _, tc := range created {
		t.Run("new reservation/"+tc.name, func(t *testing.T) {
			e, pool, _ := newInUseTestExecutor(t)
			require.Zero(t, pool.Stats().Active)

			err := tc.run(t.Context(), e, &query.ExecuteOptions{User: "postgres"})
			require.NoError(t, err)

			stats := pool.Stats()
			require.Equal(t, 1, stats.Active, "the call must leave a reservation behind, or the check below proves nothing")
			assert.Zero(t, stats.InUse, "the entry point returned with the reserved connection it created still in use")
		})
	}
}

// TestCopySendData_CancelledRequest: a COPY data chunk of a request that is
// already cancelled is not written, and its backend is not cancelled a second
// time. The caller gets the cancellation and aborts the COPY, for which the
// reservation must still be there, untouched.
func TestCopySendData_CancelledRequest(t *testing.T) {
	e, pool, cache := newInUseTestExecutor(t)

	rconn, rconnDone, err := pool.NewConn(t.Context(), cache.GetOrCreate(nil))
	require.NoError(t, err)
	rconn.AddReservationReason(protoutil.ReasonCopy)
	rconnDone()
	opts := &query.ExecuteOptions{ReservedConnectionId: uint64(rconn.ConnID())}

	cause := errors.New("the client cancelled its COPY")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)

	err = e.CopySendData(ctx, nil, []byte("1\t2\n"), opts)
	require.ErrorIs(t, err, cause)

	stats := pool.Stats()
	assert.Equal(t, 1, stats.Active, "the reservation must be left for the abort that follows")
	assert.Zero(t, stats.InUse)
	assert.True(t, protoutil.HasCopyReason(rconn.RemainingReasons()))

	// Without an admin pool, as here, cancelling a backend closes its
	// connection: a statement that still runs shows that nothing was cancelled.
	_, _, err = e.ExecuteQuery(t.Context(), nil, "SELECT 1", opts)
	require.NoError(t, err, "the connection must be as it was before the cancelled chunk")
}

// TestReleaseReservedConnection_StuckCopyHonoursDeadline: the release of a
// reservation that is in the middle of a COPY sends a CopyFail and waits for
// the answer. A backend that is not reading does not answer, and the release
// must then give up when its request is cancelled or times out, instead of
// waiting for as long as the backend takes.
//
// The fake server stands in for that backend: it drops a CopyFail that arrives
// outside a COPY and sends nothing back.
func TestReleaseReservedConnection_StuckCopyHonoursDeadline(t *testing.T) {
	e, pool, cache := newInUseTestExecutor(t)

	rconn, rconnDone, err := pool.NewConn(t.Context(), cache.GetOrCreate(nil))
	require.NoError(t, err)
	rconn.AddReservationReason(protoutil.ReasonCopy)
	rconnDone()
	opts := &query.ExecuteOptions{ReservedConnectionId: uint64(rconn.ConnID())}
	backend := rconn.Conn()

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, err := e.ReleaseReservedConnection(ctx, nil, opts, false)
		done <- err
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		// Unblock the release so that the test can end: without an admin pool
		// nothing else closes this connection.
		backend.RawConn().ForceClose()
		<-done
		t.Fatal("the release was still waiting for an answer to its CopyFail 10s after its deadline")
	}

	// The backend never confirmed that the COPY ended, so it is closed and not
	// handed to another session. (The pool opens a new connection in its
	// place, so an idle one is expected.)
	assert.Zero(t, pool.Stats().Active, "the reservation must be gone")
	assert.True(t, backend.IsClosed(), "a backend left in the middle of a COPY must not go back to the pool")
}

// TestBegin_KeepsReservedConnInUse: the transaction handle Begin returns holds
// its connection by pointer for the whole transaction and nothing looks it up
// by ID, so only staying in use keeps the idle killer away from it.
func TestBegin_KeepsReservedConnInUse(t *testing.T) {
	e, pool, _ := newInUseTestExecutor(t)
	ctx := t.Context()

	tx, err := e.Begin(ctx)
	require.NoError(t, err)

	_, err = tx.Query(ctx, "SELECT 1")
	require.NoError(t, err)
	stats := pool.Stats()
	assert.Equal(t, 1, stats.Active)
	assert.Equal(t, 1, stats.InUse, "an open internal transaction must stay in use between its statements")

	require.NoError(t, tx.Commit(ctx))
	stats = pool.Stats()
	assert.Zero(t, stats.Active)
	assert.Zero(t, stats.InUse)
}

// TestBegin_HoldsConnWithoutDone: the handle never calls a done function, and
// says so when it creates its connection. So a kill that finds the connection
// in use (here the drain's) releases it, and does not leave the release to a
// done call that will never come.
func TestBegin_HoldsConnWithoutDone(t *testing.T) {
	e, pool, _, server := newInUseTestExecutorOnServer(t)
	ctx := t.Context()

	_, err := e.Begin(ctx)
	require.NoError(t, err)

	// The drain's terminate finds the backend gone.
	server.AddQueryPattern(`SELECT CASE WHEN pg_terminate_backend.*`,
		fakepgserver.MakeResult([]string{"case"}, [][]any{{"t"}}))
	killed, err := pool.KillAllForDrain(ctx, 5*time.Second)
	require.NoError(t, err)
	require.Equal(t, 1, killed)
	assert.Equal(t, int64(1), pool.Stats().ReleaseCount, "the drain releases a connection whose holder never calls done")
}
