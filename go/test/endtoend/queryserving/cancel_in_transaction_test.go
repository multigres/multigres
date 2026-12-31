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

package queryserving

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// cancelInTxBlockSeconds is how long a statement these tests cancel would run
// if nothing stopped it: far longer than the tests wait for anything.
const cancelInTxBlockSeconds = 60

// cancelInTxGrace is how long a cancelled statement has to stop in PostgreSQL.
// It takes milliseconds; the margin is for a loaded CI machine.
const cancelInTxGrace = 10 * time.Second

// TestMultigateway_CancelKeepsTransaction: a cancel request stops one
// statement. In PostgreSQL the session keeps its backend and, inside a
// transaction, the transaction: it is failed, and the client ends it with
// ROLLBACK or takes it back to a savepoint and carries on. The multigateway
// must behave the same, which requires it to keep the reservation of the
// backend the cancelled statement ran on: it has the pooler cancel what that
// backend is running, and the statement ends with PostgreSQL's own error.
//
// The cases run against PostgreSQL directly and against the multigateway, and
// expect the same of both.
func TestMultigateway_CancelKeepsTransaction(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping cancel tests in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping cancel tests")
	}

	setup := getSharedSetup(t)
	setup.SetupTest(t)

	ctx := utils.WithTimeout(t, 240*time.Second)

	for _, target := range setup.ComparisonTargets(t) {
		t.Run(target.Name, func(t *testing.T) {
			connStr := shardsetup.GetTestUserDSN("localhost", target.Port, "sslmode=disable", "connect_timeout=5")
			runCancelKeepsTransactionCases(t, ctx, connStr)
		})
	}
}

// blockedMarker is the identifier that marks the blocked statement of the case
// named name.
func blockedMarker(name string) string {
	return "blocked_" + name
}

// thresholdWriter discards what is written to it and closes reached once it
// has been given threshold bytes.
type thresholdWriter struct {
	threshold int
	written   int
	reached   chan struct{}
}

func (w *thresholdWriter) Write(p []byte) (int, error) {
	if w.written < w.threshold && w.written+len(p) >= w.threshold {
		close(w.reached)
	}
	w.written += len(p)
	return len(p), nil
}

// runCancelKeepsTransactionCases runs the cases of
// TestMultigateway_CancelKeepsTransaction against the server at connStr.
func runCancelKeepsTransactionCases(t *testing.T, ctx context.Context, connStr string) {
	connect := func(t *testing.T) *pgx.Conn {
		t.Helper()
		conn, err := pgx.Connect(ctx, connStr)
		require.NoError(t, err, "failed to connect")
		return conn
	}
	exec := func(t *testing.T, conn *pgx.Conn, sql string) pgconn.CommandTag {
		t.Helper()
		tag, err := conn.Exec(ctx, sql)
		require.NoError(t, err, sql)
		return tag
	}

	// One table per case: a case finds its own backend in pg_stat_activity by
	// the marker in its blocked statement, and its rows by its own table. The
	// marker is an identifier in the statement (a column alias, a table name)
	// and not a comment: the gateway sends on a simple-protocol statement as
	// it parsed it, without its comments.
	newTable := func(t *testing.T, name string) {
		t.Helper()
		conn := connect(t)
		defer conn.Close(ctx)
		exec(t, conn, "DROP TABLE IF EXISTS "+name)
		exec(t, conn, "CREATE TABLE "+name+" (id int)")
		t.Cleanup(func() {
			// Best effort, and bounded: after a failure a backend may still
			// hold a lock on the table.
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			conn, err := pgx.Connect(cleanupCtx, connStr)
			if err != nil {
				return
			}
			defer conn.Close(cleanupCtx)
			_, _ = conn.Exec(cleanupCtx, "DROP TABLE IF EXISTS "+name)
		})
	}
	requireIDs := func(t *testing.T, observer *pgx.Conn, table string, want ...int32) {
		t.Helper()
		rows, err := observer.Query(ctx, "SELECT id FROM "+table+" ORDER BY id")
		require.NoError(t, err)
		got, err := pgx.CollectRows(rows, pgx.RowTo[int32])
		require.NoError(t, err)
		if len(want) == 0 {
			require.Empty(t, got, "rows in %s", table)
			return
		}
		require.Equal(t, want, got, "rows in %s", table)
	}
	backendPid := func(t *testing.T, conn *pgx.Conn) int {
		t.Helper()
		var pid int
		require.NoError(t, conn.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
		return pid
	}

	// start runs fn, which blocks in PostgreSQL, on its own goroutine.
	start := func(t *testing.T, conn *pgx.Conn, fn func() error) <-chan error {
		t.Helper()
		done := make(chan error, 1)
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			done <- fn()
		}()
		// A case that fails can leave its statement running. Break the
		// connection under it and wait for it, so that nothing is using the
		// connection when the case closes it.
		t.Cleanup(func() {
			select {
			case <-returned:
			default:
				_ = conn.PgConn().Conn().Close()
				<-returned
			}
		})
		return done
	}
	// waitForBlocked waits until a backend is running a statement that
	// contains marker and is blocked as wanted (a pg_stat_activity
	// wait_event_type or wait_event), and returns its pid.
	waitForBlocked := func(t *testing.T, observer *pgx.Conn, marker, wantWait string) int {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			var pid int
			var waitType, waitEvent string
			err := observer.QueryRow(ctx,
				"SELECT pid, coalesce(wait_event_type, ''), coalesce(wait_event, '') FROM pg_stat_activity "+
					"WHERE state = 'active' AND pid <> pg_backend_pid() AND position($1 in query) > 0",
				marker).Scan(&pid, &waitType, &waitEvent)
			if err == nil && (waitType == wantWait || waitEvent == wantWait) {
				return pid
			}
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				require.NoError(t, err)
			}
			require.True(t, time.Now().Before(deadline),
				"the statement marked %s never blocked on %s (last seen: wait_event_type=%q wait_event=%q)", marker, wantWait, waitType, waitEvent)
			time.Sleep(100 * time.Millisecond)
		}
	}
	cancel := func(t *testing.T, conn *pgx.Conn) {
		t.Helper()
		cancelCtx, done := context.WithTimeout(ctx, 10*time.Second)
		defer done()
		require.NoError(t, conn.PgConn().CancelRequest(cancelCtx))
	}
	// requireCancelled waits for the statement to return and requires the
	// error a cancelled statement gets from PostgreSQL.
	requireCancelled := func(t *testing.T, done <-chan error) {
		t.Helper()
		select {
		case err := <-done:
			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr, "a cancelled statement must fail")
			require.Equal(t, "57014", pgErr.Code, "a cancelled statement must fail with query_canceled, got: %v", err)
			require.Equal(t, "canceling statement due to user request", pgErr.Message)
		case <-time.After(30 * time.Second):
			t.Fatal("the cancelled statement never returned to the client")
		}
	}
	// requireStopped requires that the backend stops running the statement
	// that contains marker within cancelInTxGrace.
	requireStopped := func(t *testing.T, observer *pgx.Conn, pid int, marker string) {
		t.Helper()
		deadline := time.Now().Add(cancelInTxGrace)
		for {
			var running int
			require.NoError(t, observer.QueryRow(ctx,
				"SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND state = 'active' AND position($2 in query) > 0",
				pid, marker).Scan(&running))
			if running == 0 {
				return
			}
			require.True(t, time.Now().Before(deadline),
				"backend %d is still running the cancelled statement %v after the cancel", pid, cancelInTxGrace)
			time.Sleep(100 * time.Millisecond)
		}
	}
	// requireNotInTransaction requires that the backend is outside a
	// transaction, or gone.
	requireNotInTransaction := func(t *testing.T, observer *pgx.Conn, pid int) {
		t.Helper()
		deadline := time.Now().Add(cancelInTxGrace)
		for {
			var inTransaction int
			require.NoError(t, observer.QueryRow(ctx,
				"SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND state LIKE 'idle in transaction%'",
				pid).Scan(&inTransaction))
			if inTransaction == 0 {
				return
			}
			require.True(t, time.Now().Before(deadline), "backend %d is still in its transaction", pid)
			time.Sleep(100 * time.Millisecond)
		}
	}
	requireFailedTransaction := func(t *testing.T, conn *pgx.Conn) {
		t.Helper()
		_, err := conn.Exec(ctx, "SELECT 1")
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		require.Equal(t, "25P02", pgErr.Code, "the transaction must be failed, got: %v", err)
	}
	// sleepSimple and sleepExtended block in pg_sleep, in a statement that
	// carries blockedMarker(marker), over the simple and the extended query
	// protocol.
	sleepSimple := func(conn *pgx.Conn, marker string) func() error {
		return func() error {
			_, err := conn.PgConn().Exec(ctx, fmt.Sprintf("SELECT pg_sleep(%d) AS %s", cancelInTxBlockSeconds, blockedMarker(marker))).ReadAll()
			return err
		}
	}
	sleepExtended := func(conn *pgx.Conn, marker string) func() error {
		return func() error {
			_, err := conn.Exec(ctx, "SELECT pg_sleep($1) AS "+blockedMarker(marker), cancelInTxBlockSeconds)
			return err
		}
	}
	// lockTable takes an exclusive lock on table from another session and
	// returns a function that gives it up.
	lockTable := func(t *testing.T, table string) (unlock func()) {
		t.Helper()
		locker := connect(t)
		exec(t, locker, "BEGIN")
		exec(t, locker, "LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE")
		return func() {
			_, _ = locker.Exec(ctx, "ROLLBACK")
			_ = locker.Close(ctx)
		}
	}

	// startCopyFromStdin starts a COPY FROM STDIN into table that waits for
	// its data: whatever is written to the returned writer is the data, and
	// closing the writer ends it. done receives the COPY's result.
	startCopyFromStdin := func(t *testing.T, conn *pgx.Conn, table string) (io.WriteCloser, <-chan error) {
		t.Helper()
		reader, writer := io.Pipe()
		// Lets the COPY's read of its data return if the case fails first.
		t.Cleanup(func() { _ = writer.Close() })
		done := start(t, conn, func() error {
			_, err := conn.PgConn().CopyFrom(ctx, reader, "COPY "+table+" FROM STDIN")
			return err
		})
		return writer, done
	}
	// requireStillWaitingForData requires that, a moment after a cancel
	// request, the backend is still in its COPY, waiting for the client, and
	// the client has heard nothing.
	requireStillWaitingForData := func(t *testing.T, observer *pgx.Conn, pid int, marker string, done <-chan error) {
		t.Helper()
		time.Sleep(time.Second)
		var waitEvent string
		require.NoError(t, observer.QueryRow(ctx,
			"SELECT coalesce(wait_event, '') FROM pg_stat_activity WHERE pid = $1 AND state = 'active' AND position($2 in query) > 0",
			pid, marker).Scan(&waitEvent), "the COPY must still be running after the cancel request")
		require.Equal(t, "ClientRead", waitEvent)
		select {
		case err := <-done:
			t.Fatalf("the COPY ended before any data arrived: %v", err)
		default:
		}
	}

	// savepointCase: a statement is cancelled after a savepoint. The client
	// goes back to the savepoint and commits: what it did before the savepoint
	// and after going back to it is there, on the backend it started on.
	savepointCase := func(table string, blocked func(conn *pgx.Conn, marker string) func() error) func(t *testing.T, conn, observer *pgx.Conn) {
		return func(t *testing.T, conn, observer *pgx.Conn) {
			newTable(t, table)
			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (1)")
			pinnedPid := backendPid(t, conn)
			exec(t, conn, "SAVEPOINT a")
			exec(t, conn, "INSERT INTO "+table+" VALUES (2)")

			done := start(t, conn, blocked(conn, table))
			pid := waitForBlocked(t, observer, blockedMarker(table), "PgSleep")
			require.Equal(t, pinnedPid, pid, "the statement must run on the transaction's backend")
			cancel(t, conn)
			requireCancelled(t, done)
			requireStopped(t, observer, pid, blockedMarker(table))

			requireFailedTransaction(t, conn)
			exec(t, conn, "ROLLBACK TO SAVEPOINT a")
			require.Equal(t, pinnedPid, backendPid(t, conn), "the session must keep the transaction's backend")
			exec(t, conn, "INSERT INTO "+table+" VALUES (3)")
			require.Equal(t, "COMMIT", exec(t, conn, "COMMIT").String())
			requireIDs(t, observer, table, 1, 3)
		}
	}

	cases := []struct {
		name string
		run  func(t *testing.T, conn, observer *pgx.Conn)
	}{
		{"cancel request after a savepoint, simple protocol", savepointCase("cancel_tx_savepoint_simple", sleepSimple)},
		{"cancel request after a savepoint, extended protocol", savepointCase("cancel_tx_savepoint_extended", sleepExtended)},
		{"cancel request in a transaction, then ROLLBACK", func(t *testing.T, conn, observer *pgx.Conn) {
			const table = "cancel_tx_rollback"
			newTable(t, table)
			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (1)")
			pinnedPid := backendPid(t, conn)

			done := start(t, conn, sleepSimple(conn, table))
			pid := waitForBlocked(t, observer, blockedMarker(table), "PgSleep")
			require.Equal(t, pinnedPid, pid, "the statement must run on the transaction's backend")
			cancel(t, conn)
			requireCancelled(t, done)

			// The cancel fails the transaction and no more: the client's
			// ROLLBACK ends it on its backend, which is not left holding it.
			requireFailedTransaction(t, conn)
			require.Equal(t, "ROLLBACK", exec(t, conn, "ROLLBACK").String())
			requireNotInTransaction(t, observer, pid)
			requireIDs(t, observer, table)

			// The session goes on, and can open another transaction.
			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (2)")
			require.Equal(t, "COMMIT", exec(t, conn, "COMMIT").String())
			requireIDs(t, observer, table, 2)
		}},
		{"cancel request in a transaction, then COMMIT", func(t *testing.T, conn, observer *pgx.Conn) {
			const table = "cancel_tx_commit"
			newTable(t, table)
			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (1)")

			done := start(t, conn, sleepSimple(conn, table))
			pid := waitForBlocked(t, observer, blockedMarker(table), "PgSleep")
			cancel(t, conn)
			requireCancelled(t, done)

			// COMMIT of a failed transaction rolls it back, and says so.
			require.Equal(t, "ROLLBACK", exec(t, conn, "COMMIT").String())
			requireNotInTransaction(t, observer, pid)
			requireIDs(t, observer, table)
		}},
		{"cancel request during a FETCH from a cursor, after a savepoint", func(t *testing.T, conn, observer *pgx.Conn) {
			// The cursor carries the marker in its name: the statement that
			// blocks is the FETCH, which names the cursor and not its query.
			const table = "cancel_tx_cursor"
			cursor := blockedMarker(table)
			newTable(t, table)
			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (1)")
			pinnedPid := backendPid(t, conn)
			exec(t, conn, "SAVEPOINT a")
			exec(t, conn, fmt.Sprintf("DECLARE %s CURSOR FOR SELECT pg_sleep(%d)", cursor, cancelInTxBlockSeconds))

			done := start(t, conn, func() error {
				_, err := conn.PgConn().Exec(ctx, "FETCH 1 FROM "+cursor).ReadAll()
				return err
			})
			pid := waitForBlocked(t, observer, "FETCH 1 FROM "+cursor, "PgSleep")
			require.Equal(t, pinnedPid, pid, "the FETCH must run on the transaction's backend")
			cancel(t, conn)
			requireCancelled(t, done)
			requireStopped(t, observer, pid, "FETCH 1 FROM "+cursor)

			requireFailedTransaction(t, conn)
			exec(t, conn, "ROLLBACK TO SAVEPOINT a")
			require.Equal(t, pinnedPid, backendPid(t, conn), "the session must keep the transaction's backend")
			exec(t, conn, "INSERT INTO "+table+" VALUES (3)")
			require.Equal(t, "COMMIT", exec(t, conn, "COMMIT").String())
			requireIDs(t, observer, table, 1, 3)
		}},
		{"cancel request while COMMIT stores the rows of a WITH HOLD cursor", func(t *testing.T, conn, observer *pgx.Conn) {
			// COMMIT runs the query of an unread WITH HOLD cursor to its end,
			// to keep the rows after the transaction. That is where this
			// COMMIT blocks, and where the cancel request stops it: the
			// transaction is rolled back and the cursor is closed with it.
			const table, cursor = "cancel_tx_hold_commit", "cancel_tx_hold_commit_cursor"
			newTable(t, table)
			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (1)")
			pinnedPid := backendPid(t, conn)
			exec(t, conn, fmt.Sprintf("DECLARE %s CURSOR WITH HOLD FOR SELECT pg_sleep(%d)", cursor, cancelInTxBlockSeconds))

			done := start(t, conn, func() error {
				_, err := conn.PgConn().Exec(ctx, "COMMIT").ReadAll()
				return err
			})
			pid := waitForBlocked(t, observer, "COMMIT", "PgSleep")
			require.Equal(t, pinnedPid, pid, "the COMMIT must run on the transaction's backend")
			cancel(t, conn)
			requireCancelled(t, done)

			// The transaction is over, not failed: nothing of it is left, on
			// the backend or in the session.
			requireNotInTransaction(t, observer, pid)
			exec(t, conn, "SELECT 1")
			requireIDs(t, observer, table)
			_, err := conn.Exec(ctx, "FETCH 1 FROM "+cursor)
			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, "34000", pgErr.Code, "the rollback must have closed the cursor, got: %v", err)

			// The session goes on, and can open another transaction.
			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (2)")
			require.Equal(t, "COMMIT", exec(t, conn, "COMMIT").String())
			requireIDs(t, observer, table, 2)
		}},
		{"cancel request while a COPY FROM STDIN waits for a lock, after a savepoint", func(t *testing.T, conn, observer *pgx.Conn) {
			const table, copyTable = "cancel_tx_copy_lock", "cancel_tx_copy_lock_target"
			newTable(t, table)
			newTable(t, copyTable)
			unlock := lockTable(t, copyTable)
			defer unlock()

			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (1)")
			pinnedPid := backendPid(t, conn)
			exec(t, conn, "SAVEPOINT a")

			done := start(t, conn, func() error {
				_, err := conn.PgConn().CopyFrom(ctx, strings.NewReader("1\n"), "COPY "+copyTable+" FROM STDIN")
				return err
			})
			pid := waitForBlocked(t, observer, copyTable, "Lock")
			require.Equal(t, pinnedPid, pid, "the COPY must run on the transaction's backend")
			cancel(t, conn)
			requireCancelled(t, done)
			requireStopped(t, observer, pid, copyTable)

			exec(t, conn, "ROLLBACK TO SAVEPOINT a")
			require.Equal(t, pinnedPid, backendPid(t, conn), "the session must keep the transaction's backend")
			exec(t, conn, "INSERT INTO "+table+" VALUES (3)")
			require.Equal(t, "COMMIT", exec(t, conn, "COMMIT").String())
			requireIDs(t, observer, table, 1, 3)

			unlock()
			requireIDs(t, observer, copyTable)
		}},
		{"cancel request while a COPY TO STDOUT runs, after a savepoint", func(t *testing.T, conn, observer *pgx.Conn) {
			const table = "cancel_tx_copy_out"
			newTable(t, table)
			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (1)")
			pinnedPid := backendPid(t, conn)
			exec(t, conn, "SAVEPOINT a")

			done := start(t, conn, func() error {
				_, err := conn.PgConn().CopyTo(ctx, io.Discard,
					fmt.Sprintf("COPY (SELECT pg_sleep(%d) AS %s) TO STDOUT", cancelInTxBlockSeconds, blockedMarker(table)))
				return err
			})
			pid := waitForBlocked(t, observer, blockedMarker(table), "PgSleep")
			require.Equal(t, pinnedPid, pid, "the COPY must run on the transaction's backend")
			cancel(t, conn)
			requireCancelled(t, done)
			requireStopped(t, observer, pid, blockedMarker(table))

			exec(t, conn, "ROLLBACK TO SAVEPOINT a")
			require.Equal(t, pinnedPid, backendPid(t, conn), "the session must keep the transaction's backend")
			exec(t, conn, "INSERT INTO "+table+" VALUES (3)")
			require.Equal(t, "COMMIT", exec(t, conn, "COMMIT").String())
			requireIDs(t, observer, table, 1, 3)
		}},
		{"cancel request while a COPY TO STDOUT sends rows, after a savepoint", func(t *testing.T, conn, observer *pgx.Conn) {
			const table = "cancel_tx_copy_out_rows"
			newTable(t, table)
			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (1)")
			pinnedPid := backendPid(t, conn)
			exec(t, conn, "SAVEPOINT a")

			// The cancel arrives between two rows of a COPY that would go on
			// sending them for hours.
			received := &thresholdWriter{threshold: 64 << 10, reached: make(chan struct{})}
			done := start(t, conn, func() error {
				_, err := conn.PgConn().CopyTo(ctx, received, fmt.Sprintf(
					"COPY (SELECT repeat('x', 1000) AS %s, pg_sleep(0.001) FROM generate_series(1, 10000000)) TO STDOUT",
					blockedMarker(table)))
				return err
			})
			select {
			case <-received.reached:
			case <-time.After(30 * time.Second):
				t.Fatal("the COPY sent no rows")
			}
			cancel(t, conn)
			requireCancelled(t, done)
			requireStopped(t, observer, pinnedPid, blockedMarker(table))

			exec(t, conn, "ROLLBACK TO SAVEPOINT a")
			require.Equal(t, pinnedPid, backendPid(t, conn), "the session must keep the transaction's backend")
			exec(t, conn, "INSERT INTO "+table+" VALUES (3)")
			require.Equal(t, "COMMIT", exec(t, conn, "COMMIT").String())
			requireIDs(t, observer, table, 1, 3)
		}},
		{"cancel request with a temporary table, outside a transaction", func(t *testing.T, conn, observer *pgx.Conn) {
			const marker = "cancel_session_temp_table"
			exec(t, conn, "CREATE TEMP TABLE cancel_session_temp (id int)")
			exec(t, conn, "INSERT INTO cancel_session_temp VALUES (1)")
			pinnedPid := backendPid(t, conn)

			done := start(t, conn, sleepSimple(conn, marker))
			pid := waitForBlocked(t, observer, blockedMarker(marker), "PgSleep")
			require.Equal(t, pinnedPid, pid, "the statement must run on the session's backend")
			cancel(t, conn)
			requireCancelled(t, done)

			// The session keeps its backend, and the temporary table with it.
			var rows int
			require.NoError(t, conn.QueryRow(ctx, "SELECT count(*) FROM cancel_session_temp").Scan(&rows))
			require.Equal(t, 1, rows)
			require.Equal(t, pinnedPid, backendPid(t, conn))
		}},
		// A COPY FROM STDIN that is waiting for the client's data does not act
		// on a cancel until data arrives: PostgreSQL reads the cancel as
		// pending, and raises it when it next processes a row. The gateway
		// passes the cancel to the backend and so behaves the same; cancelling
		// the statement on its own account would end the COPY at once, or lose
		// the transaction.
		{"cancel request while a COPY FROM STDIN waits for data, then a row", func(t *testing.T, conn, observer *pgx.Conn) {
			const table, copyTable = "cancel_tx_copy_wait_row", "cancel_tx_copy_wait_row_target"
			newTable(t, table)
			newTable(t, copyTable)
			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (1)")
			pinnedPid := backendPid(t, conn)
			exec(t, conn, "SAVEPOINT a")

			data, done := startCopyFromStdin(t, conn, copyTable)
			pid := waitForBlocked(t, observer, copyTable, "ClientRead")
			require.Equal(t, pinnedPid, pid, "the COPY must run on the transaction's backend")
			cancel(t, conn)
			requireStillWaitingForData(t, observer, pid, copyTable, done)

			// The row arrives: the cancel takes effect.
			_, err := data.Write([]byte("1\n"))
			require.NoError(t, err)
			require.NoError(t, data.Close())
			requireCancelled(t, done)
			requireStopped(t, observer, pid, copyTable)

			requireFailedTransaction(t, conn)
			exec(t, conn, "ROLLBACK TO SAVEPOINT a")
			require.Equal(t, pinnedPid, backendPid(t, conn), "the session must keep the transaction's backend")
			exec(t, conn, "INSERT INTO "+table+" VALUES (3)")
			require.Equal(t, "COMMIT", exec(t, conn, "COMMIT").String())
			requireIDs(t, observer, table, 1, 3)
			requireIDs(t, observer, copyTable)
		}},
		{"cancel request while a COPY FROM STDIN waits for data, then the end of the data", func(t *testing.T, conn, observer *pgx.Conn) {
			const table, copyTable = "cancel_tx_copy_wait_done", "cancel_tx_copy_wait_done_target"
			newTable(t, table)
			newTable(t, copyTable)
			exec(t, conn, "BEGIN")
			exec(t, conn, "INSERT INTO "+table+" VALUES (1)")
			pinnedPid := backendPid(t, conn)

			data, done := startCopyFromStdin(t, conn, copyTable)
			pid := waitForBlocked(t, observer, copyTable, "ClientRead")
			require.Equal(t, pinnedPid, pid, "the COPY must run on the transaction's backend")
			cancel(t, conn)
			requireStillWaitingForData(t, observer, pid, copyTable, done)

			// The data ends without a row: the COPY has nothing left to
			// process, so it completes, and the cancel is spent.
			require.NoError(t, data.Close())
			select {
			case err := <-done:
				require.NoError(t, err, "a COPY that gets no row after the cancel completes")
			case <-time.After(30 * time.Second):
				t.Fatal("the COPY never returned to the client")
			}

			// The transaction is intact, on its backend.
			exec(t, conn, "INSERT INTO "+table+" VALUES (2)")
			require.Equal(t, pinnedPid, backendPid(t, conn), "the session must keep the transaction's backend")
			require.Equal(t, "COMMIT", exec(t, conn, "COMMIT").String())
			requireIDs(t, observer, table, 1, 2)
			requireIDs(t, observer, copyTable)
		}},
	}

	// One case at a time: a blocked statement holds a backend, and a pooler's
	// pool for a user starts with few of them.
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Closed by cleanups, which run after the one start registers.
			conn := connect(t)
			t.Cleanup(func() { _ = conn.Close(ctx) })
			observer := connect(t)
			t.Cleanup(func() { _ = observer.Close(ctx) })
			tc.run(t, conn, observer)
		})
	}
}
