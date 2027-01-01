// Copyright 2026 Supabase, Inc.
// Portions derived from PgBouncer (ISC License),
// Copyright (c) 2007-2009 Marko Kreen, Skype Technologies OÜ.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pgbouncertests

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// Group 4 of the PgBouncer port — reserved-connection lifecycle & timeout,
// ported from test_timeouts.py (the idle-in-transaction killer).
//
// A "reserved" (pinned) connection keeps one physical backend attached to a
// client session across statements when the work is non-poolable — an open
// transaction, a temp table, a WITH HOLD cursor, COPY, or LISTEN
// (go/common/protoutil/reservation.go). There is no "prepared" reason: a bare
// named Parse does not pin (that is Group 1's concern).
//
// Two behaviors are exercised here:
//   - The reserved-inactivity timeout (--connpool-user-reserved-inactivity-timeout,
//     multigres's idle-in-transaction killer): an idle pinned backend is reaped,
//     and the session's next statement fails cleanly rather than hanging. Only
//     the time between operations counts: an operation that runs for longer than
//     the timeout is never reaped, and the timer starts again when it ends.
//   - The pin/release boundary: while pinned, every statement in the session runs
//     on the SAME backend even under pool churn that would otherwise rotate it;
//     once the reservation ends (COMMIT), the session returns to the pool and its
//     statements rotate across backends again.
//
// All assertions are black-box: the session reads pg_backend_pid() from its own
// result rows (a normal value, not a side channel) and observes only query
// success/failure. The timeout tests use NewIsolated clusters started with a
// short inactivity timeout via WithMultipoolerExtraArgs.

// shortReservedInactivityTimeout reaps an idle pinned backend after ~2s (the
// reaper ticks at timeout/10). Short enough to keep the test quick, long enough
// that a sub-second statement cadence comfortably keeps a session alive.
const shortReservedInactivityTimeout = "--connpool-user-reserved-inactivity-timeout=2s"

// TestReservedConnectionInactivityTimeout opens a transaction (pinning a
// backend), lets it sit idle past the inactivity timeout, and asserts the next
// statement fails cleanly — the multigres equivalent of PostgreSQL's
// idle_in_transaction_session_timeout killing an abandoned transaction. It then
// asserts the session recovers: a fresh statement succeeds on a pooled backend,
// proving the reaped reservation was reclaimed rather than wedging the session.
func TestReservedConnectionInactivityTimeout(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(2), // primary + standby (bootstrap needs 2)
		shardsetup.WithMultigateway(),
		shardsetup.WithMultipoolerExtraArgs(shortReservedInactivityTimeout),
	)
	defer cleanup()
	setup.WaitForMultigatewayQueryServing(t)

	ctx := utils.WithTimeout(t, 60*time.Second)
	gatewayDSN := shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5")

	conn := connectGateway(t, ctx, gatewayDSN)
	defer conn.Close(ctx)

	// Pin a backend: BEGIN, then a statement inside the transaction reserves it.
	_, err := conn.Exec(ctx, "BEGIN")
	require.NoError(t, err)
	pinnedPid := queryBackendPid(t, ctx, conn)
	t.Logf("transaction pinned backend pid %d", pinnedPid)

	// Idle past the inactivity timeout so the reaper kills the pinned backend.
	time.Sleep(4 * time.Second)

	// The next statement on the reaped reservation must fail cleanly (a returned
	// error within the deadline), not hang.
	stmtCtx := utils.WithShortDeadline(t)
	_, err = conn.Exec(stmtCtx, "SELECT 1")
	require.Error(t, err, "a statement on a reservation reaped for inactivity must fail, not succeed or hang")
	t.Logf("statement after inactivity-reap failed cleanly: %v", err)

	// The session must recover. Roll back the dead transaction (best effort) and
	// confirm a fresh statement succeeds — proving the backend was reclaimed.
	_, _ = conn.Exec(ctx, "ROLLBACK")
	require.Eventually(t, func() bool {
		recoverCtx := utils.WithShortDeadline(t)
		var n int
		return conn.QueryRow(recoverCtx, "SELECT 1").Scan(&n) == nil && n == 1
	}, 15*time.Second, 250*time.Millisecond,
		"after the reserved backend is reaped the session must serve again on a pooled connection")
}

// TestReservedConnectionSurvivesWithActivity is the inverse control: a
// transaction that keeps issuing statements faster than the inactivity timeout
// is never reaped, and — because it is pinned — every statement runs on the same
// backend. Proves the timeout is inactivity-based (reset by activity) and that a
// reservation pins one backend for the session's duration.
func TestReservedConnectionSurvivesWithActivity(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(2), // primary + standby (bootstrap needs 2)
		shardsetup.WithMultigateway(),
		shardsetup.WithMultipoolerExtraArgs(shortReservedInactivityTimeout),
	)
	defer cleanup()
	setup.WaitForMultigatewayQueryServing(t)

	ctx := utils.WithTimeout(t, 60*time.Second)
	gatewayDSN := shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5")

	conn := connectGateway(t, ctx, gatewayDSN)
	defer conn.Close(ctx)

	_, err := conn.Exec(ctx, "BEGIN")
	require.NoError(t, err)
	pinnedPid := queryBackendPid(t, ctx, conn)

	// Six statements at a 1s cadence spans 5s — well past the 2s timeout in
	// aggregate, but no single gap reaches it, so the pinned backend survives and
	// stays the same throughout.
	for i := range 6 {
		time.Sleep(time.Second)
		stmtCtx := utils.WithShortDeadline(t)
		var n int
		require.NoErrorf(t, conn.QueryRow(stmtCtx, "SELECT 1").Scan(&n),
			"statement %d should keep the pinned backend alive (activity resets the inactivity timer)", i)
		require.Equalf(t, pinnedPid, queryBackendPid(t, ctx, conn),
			"a pinned transaction must stay on backend %d across statements", pinnedPid)
	}

	_, err = conn.Exec(ctx, "COMMIT")
	require.NoError(t, err)
}

// longOperationSeconds is how long each slow operation in
// TestReservedConnectionSurvivesLongOperations runs: more than twice the 2s
// inactivity timeout, so a reaper that ignored the running operation would have
// killed its backend long before it finished, and far below the gateway's 30s
// statement timeout.
const longOperationSeconds = 5

// TestReservedConnectionSurvivesLongOperations: the inactivity timeout exists to
// reclaim a reservation nobody is using. An operation that runs for longer than
// the timeout is activity for as long as it runs, so the reaper must leave its
// backend alone: whichever operation it is, and whether the reservation existed
// before it or was created by it. Once the operation is over the reservation is
// idle again and is reaped as before; the last cases check that too, because a
// reservation that stayed "in use" after its operation would never be reaped.
func TestReservedConnectionSurvivesLongOperations(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(2), // primary + standby (bootstrap needs 2)
		shardsetup.WithMultigateway(),
		shardsetup.WithMultipoolerExtraArgs(shortReservedInactivityTimeout),
	)
	defer cleanup()
	setup.WaitForMultigatewayQueryServing(t)

	ctx := utils.WithTimeout(t, 120*time.Second)
	gatewayDSN := shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5")

	// long_op_sleep makes whatever fires it slow: the deferred constraint trigger
	// fires at COMMIT, and the plain AFTER trigger at the end of the statement,
	// which for COPY FROM STDIN is after the client's last byte has arrived.
	schemaConn := connectGateway(t, ctx, gatewayDSN)
	for _, ddl := range []string{
		"CREATE TABLE long_op_rows (id int)",
		fmt.Sprintf("CREATE FUNCTION long_op_sleep() RETURNS trigger LANGUAGE plpgsql AS "+
			"$$ BEGIN PERFORM pg_sleep(%d); RETURN NULL; END $$", longOperationSeconds),
		"CREATE TABLE long_op_slow_commit (id int)",
		"CREATE CONSTRAINT TRIGGER long_op_slow_commit_trg AFTER INSERT ON long_op_slow_commit " +
			"DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION long_op_sleep()",
		"CREATE TABLE long_op_slow_copy (id int)",
		"CREATE TRIGGER long_op_slow_copy_trg AFTER INSERT ON long_op_slow_copy " +
			"FOR EACH ROW EXECUTE FUNCTION long_op_sleep()",
	} {
		_, err := schemaConn.Exec(ctx, ddl)
		require.NoError(t, err, ddl)
	}
	require.NoError(t, schemaConn.Close(ctx))

	sleepSQL := fmt.Sprintf("SELECT pg_sleep(%d)", longOperationSeconds)

	// slowCopyOutSQL streams for longOperationSeconds with data flowing all the
	// while. The first 20 rows come at once and overflow PostgreSQL's 8 KB send
	// buffer, so the CopyOutResponse reaches the pooler straight away and the
	// slow part is the stream itself, not its start. Each later row then takes
	// 50ms: the correlated subquery makes PostgreSQL call pg_sleep once per row.
	const slowCopyOutRows = 20 + longOperationSeconds*20
	slowCopyOutSQL := fmt.Sprintf("COPY (SELECT repeat('x', 1000), "+
		"(SELECT 1 FROM pg_sleep(CASE WHEN i > 20 THEN 0.05 ELSE 0 END)) "+
		"FROM generate_series(1, %d) AS i) TO STDOUT", slowCopyOutRows)

	// begin opens a transaction and runs a statement in it, so that the
	// reservation exists (and has been looked up) before the operation under
	// test. It returns the pinned backend's pid.
	begin := func(t *testing.T, conn *pgx.Conn) int {
		t.Helper()
		_, err := conn.Exec(ctx, "BEGIN")
		require.NoError(t, err)
		return queryBackendPid(t, ctx, conn)
	}
	// commitOn checks the transaction is still on the backend it was pinned to,
	// then commits it.
	commitOn := func(t *testing.T, conn *pgx.Conn, pinnedPid int) {
		t.Helper()
		require.Equal(t, pinnedPid, queryBackendPid(t, ctx, conn),
			"the transaction must still be on the backend it was pinned to")
		_, err := conn.Exec(ctx, "COMMIT")
		require.NoError(t, err)
	}
	// took runs op and requires that it really was slow, so that a case cannot
	// pass because its operation finished inside the inactivity timeout.
	took := func(t *testing.T, op func() error) {
		t.Helper()
		start := time.Now()
		require.NoError(t, op(), "an operation longer than the inactivity timeout must complete")
		require.GreaterOrEqual(t, time.Since(start), (longOperationSeconds-1)*time.Second,
			"the operation under test was meant to outlast the inactivity timeout")
	}
	slowCopyOut := func(conn *pgx.Conn) error {
		var out bytes.Buffer
		if _, err := conn.PgConn().CopyTo(ctx, &out, slowCopyOutSQL); err != nil {
			return err
		}
		if rows := bytes.Count(out.Bytes(), []byte("\n")); rows != slowCopyOutRows {
			return fmt.Errorf("COPY TO STDOUT returned %d rows, want %d", rows, slowCopyOutRows)
		}
		return nil
	}
	slowCopyIn := func(conn *pgx.Conn) error {
		_, err := conn.PgConn().CopyFrom(ctx, strings.NewReader("1\n"), "COPY long_op_slow_copy FROM STDIN")
		return err
	}
	// reapedAfterIdle leaves the session's open transaction idle for longer than
	// the inactivity timeout and requires that its reservation was reaped.
	reapedAfterIdle := func(t *testing.T, conn *pgx.Conn) {
		t.Helper()
		time.Sleep(4 * time.Second)
		_, err := conn.Exec(utils.WithShortDeadline(t), "SELECT 1")
		require.Error(t, err, "an idle reservation must still be reaped after the inactivity timeout")
	}

	cases := []struct {
		name string
		run  func(t *testing.T, conn *pgx.Conn)
	}{
		{"simple-protocol statement on an existing reservation", func(t *testing.T, conn *pgx.Conn) {
			pid := begin(t, conn)
			took(t, func() error {
				_, err := conn.Exec(ctx, sleepSQL)
				return err
			})
			commitOn(t, conn, pid)
		}},
		{"extended-protocol statement on an existing reservation", func(t *testing.T, conn *pgx.Conn) {
			pid := begin(t, conn)
			took(t, func() error {
				var one int
				return conn.QueryRow(ctx, "SELECT 1 FROM pg_sleep($1)", float64(longOperationSeconds)).Scan(&one)
			})
			commitOn(t, conn, pid)
		}},
		{"first statement of a transaction", func(t *testing.T, conn *pgx.Conn) {
			// Nothing has run in the transaction yet, so this statement is the
			// one that reserves the backend.
			_, err := conn.Exec(ctx, "BEGIN")
			require.NoError(t, err)
			took(t, func() error {
				_, err := conn.Exec(ctx, sleepSQL)
				return err
			})
			commitOn(t, conn, queryBackendPid(t, ctx, conn))
		}},
		{"statement that reserves for a temp table", func(t *testing.T, conn *pgx.Conn) {
			took(t, func() error {
				_, err := conn.Exec(ctx, fmt.Sprintf(
					"CREATE TEMP TABLE long_op_tmp AS SELECT 1 AS id FROM pg_sleep(%d)", longOperationSeconds))
				return err
			})
			// The temp table lives on the reserved backend alone.
			var rows int
			require.NoError(t, conn.QueryRow(ctx, "SELECT count(*) FROM long_op_tmp").Scan(&rows))
			require.Equal(t, 1, rows)
		}},
		{"COMMIT", func(t *testing.T, conn *pgx.Conn) {
			begin(t, conn)
			_, err := conn.Exec(ctx, "INSERT INTO long_op_slow_commit VALUES (1)")
			require.NoError(t, err)
			took(t, func() error {
				_, err := conn.Exec(ctx, "COMMIT")
				return err
			})
			var rows int
			require.NoError(t, conn.QueryRow(ctx, "SELECT count(*) FROM long_op_slow_commit").Scan(&rows))
			require.Equal(t, 1, rows, "the slow COMMIT must have committed")
		}},
		{"COPY FROM STDIN that reserves", func(t *testing.T, conn *pgx.Conn) {
			took(t, func() error { return slowCopyIn(conn) })
		}},
		{"COPY FROM STDIN on an existing reservation", func(t *testing.T, conn *pgx.Conn) {
			pid := begin(t, conn)
			took(t, func() error { return slowCopyIn(conn) })
			commitOn(t, conn, pid)
		}},
		{"COPY TO STDOUT that reserves", func(t *testing.T, conn *pgx.Conn) {
			took(t, func() error { return slowCopyOut(conn) })
		}},
		{"COPY TO STDOUT on an existing reservation", func(t *testing.T, conn *pgx.Conn) {
			pid := begin(t, conn)
			took(t, func() error { return slowCopyOut(conn) })
			commitOn(t, conn, pid)
		}},
		{"idle after COPY on an existing reservation is reaped", func(t *testing.T, conn *pgx.Conn) {
			begin(t, conn)
			_, err := conn.PgConn().CopyFrom(ctx, strings.NewReader("1\n2\n"), "COPY long_op_rows FROM STDIN")
			require.NoError(t, err)
			_, err = conn.PgConn().CopyTo(ctx, &bytes.Buffer{}, "COPY (SELECT 1) TO STDOUT")
			require.NoError(t, err)
			reapedAfterIdle(t, conn)
		}},
		{"idle after COPY FROM STDIN that reserved is reaped", func(t *testing.T, conn *pgx.Conn) {
			_, err := conn.Exec(ctx, "BEGIN")
			require.NoError(t, err)
			_, err = conn.PgConn().CopyFrom(ctx, strings.NewReader("3\n"), "COPY long_op_rows FROM STDIN")
			require.NoError(t, err)
			reapedAfterIdle(t, conn)
		}},
		{"idle after COPY TO STDOUT that reserved is reaped", func(t *testing.T, conn *pgx.Conn) {
			_, err := conn.Exec(ctx, "BEGIN")
			require.NoError(t, err)
			_, err = conn.PgConn().CopyTo(ctx, &bytes.Buffer{}, "COPY (SELECT 1) TO STDOUT")
			require.NoError(t, err)
			reapedAfterIdle(t, conn)
		}},
		{"reservation abandoned during COPY FROM STDIN is reaped once the COPY ends", func(t *testing.T, conn *pgx.Conn) {
			// The client goes away while PostgreSQL is still running the COPY.
			// The pooler's operation carries on to its end, and the gateway has
			// forgotten the reservation by then: it must become idle and be
			// reaped like any other, not stay in use for ever.
			pid := begin(t, conn)
			copyDone := make(chan error, 1)
			go func() { copyDone <- slowCopyIn(conn) }()
			time.Sleep(time.Second) // the COPY is in its slow last step by now
			require.NoError(t, conn.PgConn().Conn().Close())
			require.Error(t, <-copyDone)

			// The reaper terminates the backend it reaps, so the pinned backend
			// disappearing is the sign that the reservation was reaped.
			observer := connectGateway(t, ctx, gatewayDSN)
			defer observer.Close(ctx)
			deadline := time.Now().Add(20 * time.Second)
			for {
				var backends int
				require.NoError(t, observer.QueryRow(ctx,
					"SELECT count(*) FROM pg_stat_activity WHERE pid = $1", pid).Scan(&backends))
				if backends == 0 {
					break
				}
				require.True(t, time.Now().Before(deadline),
					"the reservation of an abandoned COPY must be reaped once the COPY has ended")
				time.Sleep(200 * time.Millisecond)
			}
		}},
	}

	// The cases share nothing but the cluster, each on its own session, so they
	// run side by side and the test takes about as long as one of them. The
	// enclosing group makes the test wait for them before it tears the cluster
	// down.
	t.Run("operations", func(t *testing.T) {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				conn := connectGateway(t, ctx, gatewayDSN)
				defer conn.Close(ctx)
				tc.run(t, conn)
			})
		}
	})
}

// TestTransactionPinsBackendThenReleases proves the reservation boundary: inside
// a transaction every statement runs on the same backend even under pool churn
// that would otherwise rotate it (Group 1 shows non-pinned sessions DO rotate);
// after COMMIT the session rejoins the pool and its statements rotate across
// backends again. Uses the shared cluster (no fault injection, default timeouts).
func TestTransactionPinsBackendThenReleases(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	setup := getSharedSetup(t)
	ctx := utils.WithTimeout(t, 90*time.Second)
	gatewayDSN := shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5")

	conn := connectGateway(t, ctx, gatewayDSN)
	defer conn.Close(ctx)

	stopChurn := startPoolChurn(t, ctx, gatewayDSN, churnClients)
	defer stopChurn()

	// Pinned: every statement in the transaction must hit the same backend,
	// despite the churn rotating the pool underneath.
	_, err := conn.Exec(ctx, "BEGIN")
	require.NoError(t, err)
	pinnedPid := queryBackendPid(t, ctx, conn)
	for i := range minExecutes {
		require.Equalf(t, pinnedPid, queryBackendPid(t, ctx, conn),
			"statement %d inside the transaction must stay pinned to backend %d", i, pinnedPid)
	}
	t.Logf("transaction stayed pinned to backend %d across %d statements under churn", pinnedPid, minExecutes)

	_, err = conn.Exec(ctx, "COMMIT")
	require.NoError(t, err)

	// Released: back in the pool, the session's statements rotate across backends
	// again (>=2 distinct), confirming the reservation ended at COMMIT.
	runAcrossBackends(t, ctx, func(ctx context.Context, _ int) int {
		return queryBackendPid(t, ctx, conn)
	})
}

// queryBackendPid reads the backend pid serving the connection's current
// statement, via the connection's own result row.
func queryBackendPid(t *testing.T, ctx context.Context, conn *pgx.Conn) int {
	t.Helper()
	var pid int
	require.NoError(t, conn.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	return pid
}

// TestReservedConnectionReleaseWaitsForCancelledStatement covers the release
// that follows a cancelled statement. A client cancels a statement on its
// reserved connection and disconnects. The gateway cancels the request and,
// the client being gone, releases the session's reservation at once, while on
// the pooler the cancelled statement is still unwinding on the backend: here
// it spends a second in an exception handler before it gives up.
//
// One operation runs on a reserved connection at a time, so the release must
// wait for the statement: it then cleans the backend up alone and hands it
// back to the pool. Run alongside the statement, its cleanup would share the
// socket with it, and the backend could go back to the pool while the
// statement still used it.
//
// mg.pooler.reserved.lock_waits shows the wait. What is left behind shows that
// the cleanup ran: the session's temp table is gone, and its backend is either
// idle in the pool or closed, never left in the middle of something.
func TestReservedConnectionReleaseWaitsForCancelledStatement(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(2), // primary + standby (bootstrap needs 2)
		shardsetup.WithMultigateway(),
		shardsetup.WithMetricsExport(),
	)
	defer cleanup()
	setup.WaitForMultigatewayQueryServing(t)

	ctx := utils.WithTimeout(t, 120*time.Second)
	gatewayDSN := shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5")

	poolerPort, ok := setup.MetricsPorts[setup.GetPrimary(t).Name]
	require.True(t, ok, "no metrics port for the primary pooler")
	// lockWaits returns mg.pooler.reserved.lock_waits by outcome.
	lockWaits := func() map[string]float64 {
		byOutcome := map[string]float64{}
		for _, s := range utils.ParseMetrics(utils.ScrapeMetrics(t, poolerPort)) {
			if s.Name == "mg_pooler_reserved_lock_waits_total" {
				byOutcome[s.Labels["outcome"]] += s.Value
			}
		}
		return byOutcome
	}
	require.Empty(t, lockWaits(), "nothing has waited for a reserved connection yet")

	// eventually polls cond on the test goroutine: the conditions below scrape
	// metrics and query through one connection, and may fail the test, which
	// require.Eventually's own goroutine must not do.
	eventually := func(cond func() bool, timeout time.Duration, msg string) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatal(msg)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	observer := connectGateway(t, ctx, gatewayDSN)
	defer observer.Close(ctx)
	// backendState returns the pg_stat_activity state of the backend pid, or
	// "" once the backend is gone.
	backendState := func(pid int) string {
		var state string
		err := observer.QueryRow(ctx, "SELECT state FROM pg_stat_activity WHERE pid = $1", pid).Scan(&state)
		if err != nil {
			require.ErrorIs(t, err, pgx.ErrNoRows)
			return ""
		}
		return state
	}
	tempTables := func() int {
		var n int
		require.NoError(t, observer.QueryRow(ctx,
			"SELECT count(*) FROM pg_class WHERE relname = 'release_wait_tmp'").Scan(&n))
		return n
	}

	// A temp table reserves a backend for the session outside any transaction:
	// a cancelled statement then leaves the gateway tracking the reservation,
	// which it releases when the client goes away.
	conn := connectGateway(t, ctx, gatewayDSN)
	_, err := conn.Exec(ctx, "CREATE TEMP TABLE release_wait_tmp (id int)")
	require.NoError(t, err)
	pid := queryBackendPid(t, ctx, conn)
	require.Equal(t, pid, queryBackendPid(t, ctx, conn), "the temp table must pin the session to one backend")
	require.Equal(t, 1, tempTables())

	// The statement sleeps until it is cancelled, and then takes a second more
	// to unwind. That is inside the two seconds the pooler gives a cancelled
	// statement before it closes its connection.
	const slowToCancel = "DO $$ BEGIN PERFORM pg_sleep(60); " +
		"EXCEPTION WHEN query_canceled THEN PERFORM pg_sleep(1); RAISE; END $$"
	statementDone := make(chan error, 1)
	go func() {
		_, err := conn.Exec(ctx, slowToCancel)
		statementDone <- err
	}()
	eventually(func() bool { return backendState(pid) == "active" }, 15*time.Second,
		"the statement must be running on the reserved backend before it is cancelled")

	// Cancel the statement and go away without waiting for the answer.
	procID, secret := backendCancelKey(t, conn)
	require.NoError(t, sendCancelRequest("localhost", setup.MultigatewayPgPort, procID, secret))
	require.NoError(t, conn.PgConn().Conn().Close())
	select {
	case err := <-statementDone:
		require.Error(t, err, "the statement's connection was closed under it")
	case <-time.After(30 * time.Second):
		t.Fatal("the client's statement did not return after its connection was closed")
	}

	// The release found the statement still on the connection and waited. It
	// either got the connection once the statement had unwound, or found that
	// the statement's own failure had released it (a loaded machine can take
	// the unwinding past the pooler's grace).
	var waits map[string]float64
	eventually(func() bool {
		waits = lockWaits()
		return waits["acquired"]+waits["gone"] >= 1
	}, 20*time.Second, "the release must have waited for the cancelled statement on the reserved connection")
	t.Logf("mg.pooler.reserved.lock_waits by outcome: %v", waits)

	// The cleanup ran and left nothing half done: the temp table is gone, and
	// the backend is idle in the pool or closed.
	eventually(func() bool { return tempTables() == 0 }, 20*time.Second,
		"the session's temp table must be dropped by the release")
	eventually(func() bool {
		state := backendState(pid)
		return state == "" || state == "idle"
	}, 20*time.Second, "the reserved backend must end up idle in the pool or closed")

	// The pool is intact: new sessions are served, on a clean backend.
	fresh := connectGateway(t, ctx, gatewayDSN)
	defer fresh.Close(ctx)
	for range 5 {
		var one int
		require.NoError(t, fresh.QueryRow(ctx, "SELECT 1").Scan(&one))
		require.Equal(t, 1, one)
	}
	_, err = fresh.Exec(ctx, "SELECT * FROM release_wait_tmp")
	require.Error(t, err, "no later session may see the disconnected session's temp table")
}
