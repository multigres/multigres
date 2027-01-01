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
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/fakepgserver"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/sqltypes"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/connstate"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/reserved"
)

// lookupEntryPoint is an executor entry point that looks up a reserved
// connection by the ID in its options.
type lookupEntryPoint struct {
	name string
	// endsSomething is true for the entry points that end a transaction, a
	// COPY or the reservation itself. They do not give up with "in use": they
	// wait for their own bound, whatever becomes of their request's context,
	// and then terminate the backend (see lockReservedConnForCleanup).
	endsSomething bool
	// goneIsNothingToDo is true for the cleanup entry points, for which a
	// reservation that no longer exists is what they were after.
	goneIsNothingToDo bool
	run               func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error)
}

// lookupEntryPoints lists every executor entry point that looks up a reserved
// connection: one for each call of lookupReservedConn.
func lookupEntryPoints() []lookupEntryPoint {
	stmt := &query.PreparedStatement{Name: "stmt0", Query: "SELECT 1"}
	return []lookupEntryPoint{
		{name: "ExecuteQuery", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			_, state, err := e.ExecuteQuery(ctx, nil, "SELECT 1", opts)
			return state, err
		}},
		{name: "StreamExecute", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			return e.StreamExecute(ctx, nil, "SELECT 1", opts, nil, noopCallback)
		}},
		{name: "PortalStreamExecute", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			return e.PortalStreamExecute(ctx, nil, stmt, &query.Portal{Name: "p0"}, opts, nil, nil, noopCallback)
		}},
		{name: "Describe", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			_, err := e.Describe(ctx, nil, stmt, nil, opts)
			return nil, err
		}},
		{name: "CopyReady", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			_, _, state, err := e.CopyReady(ctx, nil, "COPY t FROM STDIN", opts, nil)
			return state, err
		}},
		{name: "CopySendData", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			return nil, e.CopySendData(ctx, nil, []byte("1\t2\n"), opts)
		}},
		{name: "CopyFinalize", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			_, state, err := e.CopyFinalize(ctx, nil, nil, opts)
			return state, err
		}},
		{name: "CopyAbort", endsSomething: true, goneIsNothingToDo: true, run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			return e.CopyAbort(ctx, nil, "client gave up", opts)
		}},
		{name: "CopyOutReady", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			_, _, _, state, err := e.CopyOutReady(ctx, nil, "COPY t TO STDOUT", opts, nil)
			return state, err
		}},
		{name: "CopyOutStream", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			_, state, err := e.CopyOutStream(ctx, nil, opts, func(client.CopyOutMessage) error { return nil })
			return state, err
		}},
		{name: "ConcludeTransaction", endsSomething: true, run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			_, state, err := e.ConcludeTransaction(ctx, nil, opts,
				multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK, nil, false, false, nil)
			return state, err
		}},
		{name: "DiscardTempTables", endsSomething: true, run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			_, state, err := e.DiscardTempTables(ctx, nil, opts)
			return state, err
		}},
		{name: "ReleaseReservedConnection", endsSomething: true, goneIsNothingToDo: true, run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			return e.ReleaseReservedConnection(ctx, nil, opts, false)
		}},
	}
}

// entryPointResult is what an executor entry point returned.
type entryPointResult struct {
	state *query.ReservedState
	err   error
}

// runAsync runs the entry point on its own goroutine, for a call that is
// expected to wait for the reserved connection.
func (ep lookupEntryPoint) runAsync(ctx context.Context, e *Executor, opts *query.ExecuteOptions) <-chan entryPointResult {
	done := make(chan entryPointResult, 1)
	go func() {
		state, err := ep.run(ctx, e, opts)
		done <- entryPointResult{state: state, err: err}
	}()
	return done
}

// awaitResult returns what a call running on its own goroutine returned, and
// fails the test if it has not returned within ten seconds.
func awaitResult[T any](t *testing.T, done <-chan T, what string) T {
	t.Helper()
	select {
	case res := <-done:
		return res
	case <-time.After(10 * time.Second):
		t.Fatalf("%s had not returned after 10s", what)
		var zero T
		return zero
	}
}

// waitForLockWaiters waits until n lookups, counted since the pool was made,
// have found their reserved connection held by an operation: each is waiting
// for it, or is about to.
func waitForLockWaiters(t *testing.T, pool *reserved.Pool, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return pool.Stats().LockWaitCount == int64(n) }, 10*time.Second, time.Millisecond,
		"expected %d lookups to have found a reserved connection in use", n)
}

// idleReservation creates a reservation holding reasons, between two
// statements: nothing runs on it.
func idleReservation(t *testing.T, pool *reserved.Pool, cache *connstate.SettingsCache, reasons uint32) *reserved.Conn {
	t.Helper()
	rconn, rconnDone, err := pool.NewConn(t.Context(), cache.GetOrCreate(nil))
	require.NoError(t, err)
	rconn.AddReservationReason(reasons)
	rconnDone()
	return rconn
}

// blockStatement makes the fake server hold its answer to query until the
// returned release function is called. started is closed when the server has
// received the query.
func blockStatement(t *testing.T, server *fakepgserver.Server, queryPattern string) (started <-chan struct{}, release func()) {
	t.Helper()
	startedCh := make(chan struct{})
	proceed := make(chan struct{})
	var startOnce, releaseOnce sync.Once
	server.AddQueryPatternWithCallback(queryPattern, &sqltypes.Result{CommandTag: "SELECT 1"}, func(string) {
		startOnce.Do(func() { close(startedCh) })
		<-proceed
	})
	release = func() { releaseOnce.Do(func() { close(proceed) }) }
	// However the test ends, the server must not be left waiting.
	t.Cleanup(release)
	return startedCh, release
}

// TestReleaseReservedConnection_WaitsForRunningStatement is the bug the lock
// fixes. The gateway releases a session's reservation when its client goes
// away, and the statement the client was running can still be on the backend
// at that moment (a cancelled statement takes a while to unwind). The release
// must wait for it: run alongside, its cleanup statements interleave with the
// statement's exchange on the same socket, and the backend goes back to the
// regular pool while the statement still uses it.
func TestReleaseReservedConnection_WaitsForRunningStatement(t *testing.T) {
	e, pool, cache, server := newInUseTestExecutorOnServer(t)
	ctx := t.Context()

	rconn := idleReservation(t, pool, cache, protoutil.ReasonTempTable)
	opts := &query.ExecuteOptions{User: "postgres", ReservedConnectionId: uint64(rconn.ConnID())}
	backend := rconn.Conn()

	started, finishStatement := blockStatement(t, server, "SELECT slow_statement.*")
	statement := make(chan entryPointResult, 1)
	go func() {
		state, err := e.StreamExecute(ctx, nil, "SELECT slow_statement()", opts, nil, noopCallback)
		statement <- entryPointResult{state: state, err: err}
	}()
	awaitResult(t, started, "the start of the statement")

	release := make(chan entryPointResult, 1)
	go func() {
		state, err := e.ReleaseReservedConnection(ctx, nil, opts, false)
		release <- entryPointResult{state: state, err: err}
	}()

	// The release waits, and touches nothing while it does.
	waitForLockWaiters(t, pool, 1)
	select {
	case res := <-release:
		t.Fatalf("the release returned (err=%v) while the statement was still running", res.err)
	case <-time.After(50 * time.Millisecond):
	}
	assert.NotContains(t, server.QueryLog(), "discard temp", "the release ran its cleanup alongside the statement")
	assert.False(t, rconn.IsReleased(), "the release gave the backend away under the statement")
	assert.Equal(t, 1, pool.Stats().Active)

	// The statement ends, undisturbed, and reports the reservation it used.
	finishStatement()
	res := awaitResult(t, statement, "the statement")
	require.NoError(t, res.err)
	require.NotNil(t, res.state)
	assert.Equal(t, uint64(rconn.ConnID()), res.state.GetReservedConnectionId())

	// Only then does the release run its cleanup and give the backend back.
	res = awaitResult(t, release, "the release")
	require.NoError(t, res.err)
	assert.Nil(t, res.state)
	log := server.QueryLog()
	require.Contains(t, log, "discard temp")
	assert.Less(t, strings.Index(log, "select slow_statement()"), strings.Index(log, "discard temp"))
	assert.False(t, backend.IsClosed(), "a clean release recycles the backend")

	stats := pool.Stats()
	assert.Zero(t, stats.Active)
	assert.Equal(t, int64(1), stats.LockWaitCount)
}

// TestCleanup_TerminatesBackendHeldPastTheWait: a request that ends a
// transaction, a COPY or the reservation cannot leave the connection with the
// operation that holds it. The gateway acts on its answer at once: it tells the
// client the transaction is over, or forgets the reservation. So when the
// operation outlasts the wait, the backend is terminated, the reservation is
// gone from the pool, and the request answers as it does for a reservation
// that was already gone. The operation that held the connection fails on a
// dead backend instead of going on under a session that has moved on, and
// releases the connection when it ends.
//
// The same holds when the request's own caller has gone: the wait and the
// terminate do not depend on the request's context.
func TestCleanup_TerminatesBackendHeldPastTheWait(t *testing.T) {
	const reasons = protoutil.ReasonTransaction | protoutil.ReasonTempTable

	for _, tc := range []struct {
		name string
		run  func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error)
		// goneIsNothingToDo: the request answers a reservation that is gone
		// with success.
		goneIsNothingToDo bool
	}{
		{name: "release", goneIsNothingToDo: true, run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			return e.ReleaseReservedConnection(ctx, nil, opts, false)
		}},
		{name: "COMMIT", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			_, state, err := e.ConcludeTransaction(ctx, nil, opts,
				multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT, nil, false, false, nil)
			return state, err
		}},
		{name: "ROLLBACK", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			_, state, err := e.ConcludeTransaction(ctx, nil, opts,
				multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK, nil, false, false, map[string]string{})
			return state, err
		}},
		{name: "COPY abort", goneIsNothingToDo: true, run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			return e.CopyAbort(ctx, nil, "client gave up", opts)
		}},
		{name: "DISCARD TEMP", run: func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error) {
			_, state, err := e.DiscardTempTables(ctx, nil, opts)
			return state, err
		}},
	} {
		for _, callerGone := range []bool{false, true} {
			name := tc.name
			if callerGone {
				name += ", caller gone"
			}
			t.Run(name, func(t *testing.T) {
				testCleanupTerminates(t, reasons, tc.run, tc.goneIsNothingToDo, callerGone)
			})
		}
	}
}

func testCleanupTerminates(
	t *testing.T,
	reasons uint32,
	run func(ctx context.Context, e *Executor, opts *query.ExecuteOptions) (*query.ReservedState, error),
	goneIsNothingToDo, callerGone bool,
) {
	e, pool, cache, server := newInUseTestExecutorOnServer(t)
	e.cleanupLockWait = 100 * time.Millisecond
	ctx := t.Context()

	rconn := idleReservation(t, pool, cache, reasons)
	opts := &query.ExecuteOptions{User: "postgres", ReservedConnectionId: uint64(rconn.ConnID())}
	pid := rconn.ProcessID()

	// A statement of the session is running on the connection, and does
	// not end.
	started, finishStatement := blockStatement(t, server, "SELECT slow_statement.*")
	defer finishStatement()
	statement := make(chan entryPointResult, 1)
	go func() {
		state, err := e.StreamExecute(ctx, nil, "SELECT slow_statement()", opts, nil, noopCallback)
		statement <- entryPointResult{state: state, err: err}
	}()
	awaitResult(t, started, "the start of the statement")
	server.ResetQueryLog()

	// The request's own context has no deadline, or has ended already: either
	// way the wait is the pooler's to bound.
	reqCtx := ctx
	if callerGone {
		ended, cancel := context.WithCancel(ctx)
		cancel()
		reqCtx = ended
	}
	begun := time.Now()
	state, err := run(reqCtx, e, opts)
	assert.GreaterOrEqual(t, time.Since(begun), e.cleanupLockWait, "the request did not wait for the statement")
	assert.Nil(t, state, "the reservation is gone, and the gateway must stop tracking it")
	if goneIsNothingToDo {
		require.NoError(t, err)
	} else {
		require.True(t, mterrors.IsReservedConnectionTerminated(err), "got: %v", err)
	}

	// The backend was terminated through the admin connection, and the
	// reservation is out of the pool.
	assert.Equal(t, 1, server.GetQueryCalledNum(fmt.Sprintf("SELECT pg_terminate_backend(%d)", pid)),
		"queries: %s", server.QueryLog())
	assert.False(t, reservationActive(pool, rconn.ConnID()))
	assert.Zero(t, pool.Stats().Active)

	// Nothing of the request's own cleanup ran on the held connection.
	log := strings.ToLower(server.QueryLog())
	assert.NotContains(t, log, "discard temp")
	assert.NotContains(t, log, "rollback")
	assert.NotContains(t, log, "commit")

	// The statement that held the connection is no longer waiting for
	// PostgreSQL, which never answered it: its socket was closed under
	// it. It reports the reservation gone, so its caller stops
	// tracking it too, and as it ends the connection is released.
	held := awaitResult(t, statement, "the statement that held the connection")
	require.True(t, mterrors.IsReservedConnectionTerminated(held.err), "got: %v", held.err)
	assert.Nil(t, held.state)
	assert.True(t, rconn.IsReleased())
	stats := pool.Stats()
	assert.Zero(t, stats.InUse)
	assert.Equal(t, int64(1), stats.ReleaseCount)
	assert.Equal(t, int64(1), stats.KillCount)

	// A later request for the same reservation finds it gone. It gets
	// a deadline so that, were the reservation still held, it would
	// fail here instead of waiting for the statement.
	laterCtx, cancelLater := context.WithTimeout(ctx, time.Second)
	defer cancelLater()
	_, err = e.StreamExecute(laterCtx, nil, "SELECT 1", opts, nil, noopCallback)
	assert.True(t, mterrors.IsReservedConnectionTerminated(err), "got: %v", err)
}

// TestCleanup_WaitsOutAnEndedContext: a release cleans up after a caller that
// has gone, so it often arrives on a context that has already ended, while
// that caller's statement is still unwinding. The wait does not end with the
// context: the statement gets its moment to let go, and nothing is terminated.
func TestCleanup_WaitsOutAnEndedContext(t *testing.T) {
	e, pool, cache, server := newInUseTestExecutorOnServer(t)

	rconn := idleReservation(t, pool, cache, protoutil.ReasonTransaction|protoutil.ReasonTempTable)
	opts := &query.ExecuteOptions{User: "postgres", ReservedConnectionId: uint64(rconn.ConnID())}

	// Another operation of the session holds the connection.
	_, holderDone, err := pool.Get(t.Context(), rconn.ConnID())
	require.NoError(t, err)
	server.ResetQueryLog()

	ended, cancel := context.WithCancel(t.Context())
	cancel()
	release := make(chan entryPointResult, 1)
	go func() {
		state, err := e.ReleaseReservedConnection(ended, nil, opts, false)
		release <- entryPointResult{state: state, err: err}
	}()
	waitForLockWaiters(t, pool, 1)
	select {
	case res := <-release:
		t.Fatalf("the release returned (err=%v) while another operation held the connection", res.err)
	case <-time.After(50 * time.Millisecond):
	}
	assert.Empty(t, server.QueryLog(), "the release touched a connection another operation held")

	holderDone()
	res := awaitResult(t, release, "the release")
	require.NoError(t, res.err)
	assert.Nil(t, res.state)
	assert.True(t, rconn.IsReleased())
	assert.Zero(t, pool.Stats().Active)
	assert.Zero(t, pool.Stats().KillCount, "the operation let go in time: nothing is terminated")
	assert.NotContains(t, strings.ToLower(server.QueryLog()), "pg_terminate_backend")
}

// TestConclude_AfterCallerGone: a COMMIT or ROLLBACK waits for the connection
// whatever becomes of its request's context, so it can get the connection
// after its caller has gone. The gateway has by then told the client that the
// statement was cancelled or timed out, and has cleared its reservation.
//
// Nothing is then sent: a COMMIT must not commit, and a chained conclusion
// must not open a transaction nobody owns. The backend is closed, which rolls
// the transaction back, whatever else the reservation held, and the request
// fails with the reason its context ended.
func TestConclude_AfterCallerGone(t *testing.T) {
	const (
		commit   = multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT
		rollback = multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK
	)
	for _, tc := range []struct {
		name       string
		conclusion multipoolerpb.TransactionConclusion
		chain      bool
		reasons    uint32
	}{
		{name: "COMMIT", conclusion: commit, reasons: protoutil.ReasonTransaction},
		{name: "COMMIT AND CHAIN", conclusion: commit, chain: true, reasons: protoutil.ReasonTransaction},
		{name: "COMMIT with temporary tables", conclusion: commit, reasons: protoutil.ReasonTransaction | protoutil.ReasonTempTable},
		{name: "ROLLBACK", conclusion: rollback, reasons: protoutil.ReasonTransaction},
		{name: "ROLLBACK AND CHAIN", conclusion: rollback, chain: true, reasons: protoutil.ReasonTransaction},
		{name: "ROLLBACK with temporary tables", conclusion: rollback, reasons: protoutil.ReasonTransaction | protoutil.ReasonTempTable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, pool, cache, server := newInUseTestExecutorOnServer(t)

			rconn := idleReservation(t, pool, cache, tc.reasons)
			opts := &query.ExecuteOptions{User: "postgres", ReservedConnectionId: uint64(rconn.ConnID())}
			backend := rconn.Conn()

			// Another operation of the session holds the connection.
			_, holderDone, err := pool.Get(t.Context(), rconn.ConnID())
			require.NoError(t, err)
			server.ResetQueryLog()

			cause := errors.New("the client cancelled")
			ended, cancel := context.WithCancelCause(t.Context())
			cancel(cause)
			conclude := make(chan entryPointResult, 1)
			go func() {
				_, state, err := e.ConcludeTransaction(ended, nil, opts, tc.conclusion, nil, false, tc.chain, map[string]string{})
				conclude <- entryPointResult{state: state, err: err}
			}()
			waitForLockWaiters(t, pool, 1)
			holderDone()
			res := awaitResult(t, conclude, "the conclusion")

			require.ErrorIs(t, res.err, cause, "the conclusion did not run, and the request must say so")
			assert.Nil(t, res.state, "the gateway has cleared its reservation: nothing may stay reserved")
			assert.Empty(t, server.QueryLog(), "a conclusion whose caller had gone was sent to PostgreSQL")
			assert.True(t, rconn.IsReleased())
			assert.True(t, backend.IsClosed(), "the backend still holds the transaction and must not be reused")
			stats := pool.Stats()
			assert.Zero(t, stats.Active)
			assert.Zero(t, stats.KillCount)
		})
	}
}

// TestDiscardTempTables_AfterCallerGone: a DISCARD TEMP that gets the
// connection after its caller has gone is not sent, and the backend is closed,
// as after any other failure of a DISCARD TEMP: the gateway forgets the
// reservation after any error from this request, so the backend must not be
// left behind.
func TestDiscardTempTables_AfterCallerGone(t *testing.T) {
	e, pool, cache, server := newInUseTestExecutorOnServer(t)

	rconn := idleReservation(t, pool, cache, protoutil.ReasonTempTable)
	opts := &query.ExecuteOptions{User: "postgres", ReservedConnectionId: uint64(rconn.ConnID())}
	backend := rconn.Conn()

	_, holderDone, err := pool.Get(t.Context(), rconn.ConnID())
	require.NoError(t, err)
	server.ResetQueryLog()

	cause := errors.New("the client cancelled")
	ended, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	discard := make(chan entryPointResult, 1)
	go func() {
		_, state, err := e.DiscardTempTables(ended, nil, opts)
		discard <- entryPointResult{state: state, err: err}
	}()
	waitForLockWaiters(t, pool, 1)
	holderDone()
	res := awaitResult(t, discard, "the DISCARD TEMP")

	require.ErrorIs(t, res.err, cause)
	assert.Nil(t, res.state)
	assert.Empty(t, server.QueryLog(), "a DISCARD TEMP whose caller had gone was sent to PostgreSQL")
	assert.True(t, rconn.IsReleased())
	assert.True(t, backend.IsClosed(), "the backend still has the temporary tables and must not be reused")
	assert.Zero(t, pool.Stats().Active)
}

// TestEntryPoints_ReservedConnInUse: every entry point waits for an operation
// that holds the reserved connection it names. A statement, or a step of a
// COPY, whose own request ends first reports the cause of that end and never
// that the reservation is terminated: the pooler still holds it, and the
// backend is left alone, and usable once the operation that holds it has
// ended. The entry points that end something go on waiting instead
// (TestCleanup_*).
func TestEntryPoints_ReservedConnInUse(t *testing.T) {
	const reasons = protoutil.ReasonTransaction | protoutil.ReasonTempTable | protoutil.ReasonCopy

	for _, ep := range lookupEntryPoints() {
		t.Run(ep.name, func(t *testing.T) {
			e, pool, cache, server := newInUseTestExecutorOnServer(t)

			rconn := idleReservation(t, pool, cache, reasons)
			opts := &query.ExecuteOptions{User: "postgres", ReservedConnectionId: uint64(rconn.ConnID())}

			// Another operation of the session holds the connection.
			_, holderDone, err := pool.Get(t.Context(), rconn.ConnID())
			require.NoError(t, err)
			server.ResetQueryLog()

			cause := errors.New("the client went away")
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			done := ep.runAsync(ctx, e, opts)
			waitForLockWaiters(t, pool, 1)
			select {
			case res := <-done:
				t.Fatalf("%s returned (err=%v) while another operation held the connection", ep.name, res.err)
			case <-time.After(20 * time.Millisecond):
			}

			cancel(cause)
			if ep.endsSomething {
				// Its request has ended, and it is still waiting.
				select {
				case res := <-done:
					t.Fatalf("%s gave up (err=%v) when its request ended", ep.name, res.err)
				case <-time.After(50 * time.Millisecond):
				}
				assert.NotContains(t, server.QueryLog(), "pg_terminate_backend")
				holderDone()
				awaitResult(t, done, ep.name)
				return
			}
			res := awaitResult(t, done, ep.name)
			require.ErrorIs(t, res.err, cause)
			assert.False(t, mterrors.IsReservedConnectionTerminated(res.err),
				"a connection in use must not be reported as a lost reservation")
			assert.ErrorIs(t, res.err, reserved.ErrConnInUse)
			assert.Nil(t, res.state)

			// The call did nothing to the connection or its reservation.
			assert.Empty(t, server.QueryLog(), "the entry point used the connection another operation held")
			assert.False(t, rconn.IsReleased())
			assert.Equal(t, reasons, rconn.RemainingReasons())
			stats := pool.Stats()
			assert.Equal(t, 1, stats.Active)
			assert.Equal(t, 1, stats.InUse, "the other operation still holds the connection")

			// Once that operation ends, the reservation is there to be used.
			holderDone()
			next, nextDone, err := pool.Get(t.Context(), rconn.ConnID())
			require.NoError(t, err)
			assert.Same(t, rconn, next)
			nextDone()
			assert.Zero(t, pool.Stats().InUse)
		})
	}
}

// TestEntryPoints_ReservationEndsWhileWaiting: an entry point that waits for a
// reserved connection which the operation holding it then releases finds the
// reservation gone, exactly as if it had arrived after the release. It must
// not get hold of the backend, which is on its way back to the regular pool.
func TestEntryPoints_ReservationEndsWhileWaiting(t *testing.T) {
	for _, ep := range lookupEntryPoints() {
		t.Run(ep.name, func(t *testing.T) {
			e, pool, cache, server := newInUseTestExecutorOnServer(t)
			ctx := t.Context()

			rconn := idleReservation(t, pool, cache, protoutil.ReasonTransaction)
			opts := &query.ExecuteOptions{User: "postgres", ReservedConnectionId: uint64(rconn.ConnID())}

			holder, holderDone, err := pool.Get(ctx, rconn.ConnID())
			require.NoError(t, err)
			server.ResetQueryLog()

			done := ep.runAsync(ctx, e, opts)
			waitForLockWaiters(t, pool, 1)

			// The operation ends the reservation, as a COMMIT does.
			holder.Release(reserved.ReleaseCommit, nil)
			holderDone()

			res := awaitResult(t, done, ep.name)
			assert.Nil(t, res.state, "no reservation is left to report")
			if ep.goneIsNothingToDo {
				assert.NoError(t, res.err)
			} else {
				assert.True(t, mterrors.IsReservedConnectionTerminated(res.err),
					"expected the reservation to be reported terminated, got: %v", res.err)
			}
			assert.Empty(t, server.QueryLog(), "the entry point used a backend that had been released")

			assert.Zero(t, pool.Stats().Active)
		})
	}
}

// TestCopy_ReleaseBetweenSteps: a COPY holds its connection for one step at a
// time, not for its whole length, so the release that follows a client's
// disconnect can land between two steps. It then has the connection to itself,
// and the steps that were still on their way find the reservation gone.
//
// The fake server does not speak the COPY sub-protocol and never answers the
// release's CopyFail, so the release here ends at its deadline and closes the
// backend. The end-to-end COPY tests cover the clean abort against PostgreSQL.
func TestCopy_ReleaseBetweenSteps(t *testing.T) {
	e, pool, cache, _ := newInUseTestExecutorOnServer(t)
	ctx := t.Context()

	rconn := idleReservation(t, pool, cache, protoutil.ReasonCopy)
	opts := &query.ExecuteOptions{User: "postgres", ReservedConnectionId: uint64(rconn.ConnID())}

	// A data step ends and gives the connection back.
	require.NoError(t, e.CopySendData(ctx, nil, []byte("1\t2\n"), opts))
	require.Zero(t, pool.Stats().InUse, "a COPY step must not hold the connection once it has returned")

	// The release runs alone between two steps.
	releaseCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	state, err := e.ReleaseReservedConnection(releaseCtx, nil, opts, false)
	require.NoError(t, err)
	assert.Nil(t, state)
	assert.Zero(t, pool.Stats().Active)

	// The next steps find the reservation gone.
	err = e.CopySendData(ctx, nil, []byte("3\t4\n"), opts)
	assert.True(t, mterrors.IsReservedConnectionTerminated(err), "got: %v", err)
	_, state, err = e.CopyFinalize(ctx, nil, nil, opts)
	assert.True(t, mterrors.IsReservedConnectionTerminated(err), "got: %v", err)
	assert.Nil(t, state)
	state, err = e.CopyAbort(ctx, nil, "client gave up", opts)
	assert.NoError(t, err, "an abort of a COPY whose reservation is gone has nothing to do")
	assert.Nil(t, state)

	stats := pool.Stats()
	assert.Zero(t, stats.LockWaitCount, "the steps and the release took turns without waiting")
}

// TestCleanupWithEndedContext_GetsFreeReservedConn: the cleanup that follows a
// cancelled request runs with that request's context. The lookup uses the
// context only to bound its wait, so on a connection nothing holds the cleanup
// still runs.
func TestCleanupWithEndedContext_GetsFreeReservedConn(t *testing.T) {
	e, pool, cache, _ := newInUseTestExecutorOnServer(t)

	rconn := idleReservation(t, pool, cache, protoutil.ReasonTransaction)
	opts := &query.ExecuteOptions{User: "postgres", ReservedConnectionId: uint64(rconn.ConnID())}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	// No COPY is in progress, so the abort has nothing to send and returns the
	// reservation as it is.
	state, err := e.CopyAbort(ctx, nil, "client gave up", opts)
	require.NoError(t, err)
	require.NotNil(t, state)
	assert.Equal(t, uint64(rconn.ConnID()), state.GetReservedConnectionId())

	stats := pool.Stats()
	assert.Equal(t, 1, stats.Active)
	assert.Zero(t, stats.InUse)
	assert.Zero(t, stats.LockWaitCount)
}
