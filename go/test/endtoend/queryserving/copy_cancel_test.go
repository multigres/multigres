// Copyright 2026 Supabase, Inc.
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

package queryserving

import (
	"bytes"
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

	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// copyFromCancelBlockSeconds is how long PostgreSQL stays blocked in each case
// of TestMultigateway_CopyFromStdinCancel unless the COPY is cancelled: far
// longer than copyFromCancelGrace, so a backend that stops inside the grace
// period stopped because it was cancelled, and below the gateway's 30s
// statement timeout.
const copyFromCancelBlockSeconds = 20

// copyFromCancelGrace is how long a cancelled COPY may take to stop on its
// backend. A cancel takes effect in milliseconds; the margin is for a loaded
// CI machine.
const copyFromCancelGrace = 5 * time.Second

// copyFromCancelStatementTimeout is the statement_timeout of the cases that let
// the timeout cancel the COPY: long enough for the test to see the COPY
// blocked first.
const copyFromCancelStatementTimeout = "3s"

// TestMultigateway_CopyFromStdinCancel: cancelling a COPY ... FROM STDIN, by a
// cancel request or by the statement timeout, must stop it in PostgreSQL as it
// does for any other statement, wherever the COPY is at that moment: waiting
// for a lock before it starts, in the middle of its data, or in the work it
// does once the data is complete. PostgreSQL rolls a cancelled COPY back, so a
// client that is told its COPY was cancelled must not find the rows committed.
//
// Each case blocks PostgreSQL for copyFromCancelBlockSeconds and requires the
// backend to be free of the COPY within copyFromCancelGrace of the cancel. The
// cases run against PostgreSQL directly and against the multigateway, which
// must behave the same.
func TestMultigateway_CopyFromStdinCancel(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping COPY cancel tests in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping COPY cancel tests")
	}

	setup := getSharedSetup(t)
	setup.SetupTest(t)

	ctx := utils.WithTimeout(t, 240*time.Second)

	for _, target := range setup.ComparisonTargets(t) {
		t.Run(target.Name, func(t *testing.T) {
			connStr := shardsetup.GetTestUserDSN("localhost", target.Port, "sslmode=disable", "connect_timeout=5")
			// While it waits for COPY data from the client, the multigateway
			// does not watch for the cancellation. With a multipooler behind
			// it, the pooler sees the cancelled request and stops PostgreSQL.
			// Minigres has no request in flight to see it, so the cancel
			// reaches PostgreSQL when the client next sends something.
			silentClientIsCancelled := target.Name != "multigateway" || !clustersetup.IsMinigres()
			runCopyFromStdinCancelCases(t, ctx, connStr, silentClientIsCancelled)
		})
	}
}

// runCopyFromStdinCancelCases runs the cases of
// TestMultigateway_CopyFromStdinCancel against the server at connStr.
// silentClientIsCancelled says whether a cancel stops a COPY whose client is
// sending nothing, as it does in PostgreSQL.
func runCopyFromStdinCancelCases(t *testing.T, ctx context.Context, connStr string, silentClientIsCancelled bool) {
	connect := func(t *testing.T) *pgx.Conn {
		t.Helper()
		conn, err := pgx.Connect(ctx, connStr)
		require.NoError(t, err, "failed to connect")
		return conn
	}

	// One table per case, so that a case can find its own backend in
	// pg_stat_activity by the table its COPY names: no table name is part of
	// another. The trigger function makes whatever fires it slow: a BEFORE ROW
	// trigger blocks the COPY while its data is still arriving, an AFTER ROW
	// trigger once the data is complete.
	const (
		lockedInTxTable = "copy_cancel_lock_in_tx"
		lockedTable     = "copy_cancel_lock_reserve"
		slowFinishTable = "copy_cancel_slow_finish"
		timeoutTable    = "copy_cancel_timeout"
		rowTriggerTable = "copy_cancel_row_trigger"
		notReadingTable = "copy_cancel_not_reading"
	)
	tables := []string{lockedInTxTable, lockedTable, slowFinishTable, timeoutTable, rowTriggerTable, notReadingTable}
	afterRowTrigger := map[string]bool{slowFinishTable: true, timeoutTable: true}
	beforeRowTrigger := map[string]bool{rowTriggerTable: true, notReadingTable: true}

	schemaConn := connect(t)
	ddl := []string{fmt.Sprintf("CREATE OR REPLACE FUNCTION copy_cancel_sleep() RETURNS trigger LANGUAGE plpgsql AS "+
		"$$ BEGIN PERFORM pg_sleep(%d); RETURN NEW; END $$", copyFromCancelBlockSeconds)}
	for _, table := range tables {
		ddl = append(ddl, "DROP TABLE IF EXISTS "+table, "CREATE TABLE "+table+" (id int)")
		switch {
		case afterRowTrigger[table]:
			ddl = append(ddl, "CREATE TRIGGER slow AFTER INSERT ON "+table+" FOR EACH ROW EXECUTE FUNCTION copy_cancel_sleep()")
		case beforeRowTrigger[table]:
			ddl = append(ddl, "CREATE TRIGGER slow BEFORE INSERT ON "+table+" FOR EACH ROW EXECUTE FUNCTION copy_cancel_sleep()")
		}
	}
	for _, stmt := range ddl {
		_, err := schemaConn.Exec(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	require.NoError(t, schemaConn.Close(ctx))
	t.Cleanup(func() {
		// Best effort, and bounded: after a failure a backend may still hold a
		// lock on one of the tables.
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		conn, err := pgx.Connect(cleanupCtx, connStr)
		if err != nil {
			return
		}
		defer conn.Close(cleanupCtx)
		for _, table := range tables {
			_, _ = conn.Exec(cleanupCtx, "DROP TABLE IF EXISTS "+table)
		}
		_, _ = conn.Exec(cleanupCtx, "DROP FUNCTION IF EXISTS copy_cancel_sleep()")
	})

	// startCopy runs a COPY FROM STDIN of data into table on its own goroutine.
	startCopy := func(t *testing.T, conn *pgx.Conn, table string, data io.Reader) <-chan error {
		t.Helper()
		done := make(chan error, 1)
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			_, err := conn.PgConn().CopyFrom(ctx, data, "COPY "+table+" FROM STDIN")
			done <- err
		}()
		// A case that fails can leave its COPY running. Break the connection
		// under it and wait for it, so that nothing is using the connection
		// when the case closes it.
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
	// requireCancelled waits for the COPY to return and requires the error a
	// cancelled statement gets from PostgreSQL.
	requireCancelled := func(t *testing.T, done <-chan error) {
		t.Helper()
		select {
		case err := <-done:
			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr, "a cancelled COPY must fail")
			require.Equal(t, "57014", pgErr.Code, "a cancelled COPY must fail with query_canceled, got: %v", err)
		case <-time.After(30 * time.Second):
			t.Fatal("the cancelled COPY never returned to the client")
		}
	}
	cancel := func(t *testing.T, conn *pgx.Conn) {
		t.Helper()
		cancelCtx, done := context.WithTimeout(ctx, 10*time.Second)
		defer done()
		require.NoError(t, conn.PgConn().CancelRequest(cancelCtx))
	}
	// waitForBlockedCopy waits until a backend is running a COPY on table and
	// is blocked as wanted (a pg_stat_activity wait_event_type or wait_event),
	// and returns its pid.
	waitForBlockedCopy := func(t *testing.T, observer *pgx.Conn, table, wantWait string) int {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			var pid int
			var waitType, waitEvent string
			err := observer.QueryRow(ctx,
				"SELECT pid, coalesce(wait_event_type, ''), coalesce(wait_event, '') FROM pg_stat_activity "+
					"WHERE state = 'active' AND pid <> pg_backend_pid() AND query ILIKE 'copy%' AND position($1 in query) > 0",
				table).Scan(&pid, &waitType, &waitEvent)
			if err == nil && (waitType == wantWait || waitEvent == wantWait) {
				return pid
			}
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				require.NoError(t, err)
			}
			require.True(t, time.Now().Before(deadline),
				"the COPY on %s never blocked on %s (last seen: wait_event_type=%q wait_event=%q)", table, wantWait, waitType, waitEvent)
			time.Sleep(100 * time.Millisecond)
		}
	}
	// requireCopyStopped requires that the backend stops running its COPY
	// within copyFromCancelGrace: it goes idle, or away.
	requireCopyStopped := func(t *testing.T, observer *pgx.Conn, pid int) {
		t.Helper()
		deadline := time.Now().Add(copyFromCancelGrace)
		for {
			var running int
			require.NoError(t, observer.QueryRow(ctx,
				"SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND state = 'active' AND query ILIKE 'copy%'",
				pid).Scan(&running))
			if running == 0 {
				return
			}
			require.True(t, time.Now().Before(deadline),
				"backend %d is still running the cancelled COPY %v after the cancel", pid, copyFromCancelGrace)
			time.Sleep(100 * time.Millisecond)
		}
	}
	requireRows := func(t *testing.T, observer *pgx.Conn, table string, want int) {
		t.Helper()
		var rows int
		require.NoError(t, observer.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&rows))
		require.Equal(t, want, rows, "rows in %s", table)
	}
	// requireNotInTransaction requires that the backend is outside a
	// transaction, or gone.
	requireNotInTransaction := func(t *testing.T, observer *pgx.Conn, pid int) {
		t.Helper()
		deadline := time.Now().Add(copyFromCancelGrace)
		for {
			var inTransaction int
			require.NoError(t, observer.QueryRow(ctx,
				"SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND state LIKE 'idle in transaction%'",
				pid).Scan(&inTransaction))
			if inTransaction == 0 {
				return
			}
			require.True(t, time.Now().Before(deadline), "backend %d is still in its transaction after the ROLLBACK", pid)
			time.Sleep(100 * time.Millisecond)
		}
	}
	requireUsable := func(t *testing.T, conn *pgx.Conn) {
		t.Helper()
		var one int
		require.NoError(t, conn.QueryRow(ctx, "SELECT 1").Scan(&one), "the session must stay usable after its COPY was cancelled")
		require.Equal(t, 1, one)
	}
	// lockTable takes an exclusive lock on table from another session and
	// returns a function that gives it up.
	lockTable := func(t *testing.T, table string) (unlock func()) {
		t.Helper()
		locker := connect(t)
		_, err := locker.Exec(ctx, "BEGIN")
		require.NoError(t, err)
		_, err = locker.Exec(ctx, "LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE")
		require.NoError(t, err)
		return func() {
			_, _ = locker.Exec(ctx, "ROLLBACK")
			_ = locker.Close(ctx)
		}
	}

	cases := []struct {
		name string
		run  func(t *testing.T, conn, observer *pgx.Conn)
	}{
		// A statement timeout and not a cancel request: the multigateway stops
		// tracking the backend of a transaction whose statement the client
		// cancels, whatever the statement, so the ROLLBACK below would not
		// reach it.
		{"statement timeout while the COPY waits for a lock, in a transaction", func(t *testing.T, conn, observer *pgx.Conn) {
			unlock := lockTable(t, lockedInTxTable)
			defer unlock()

			_, err := conn.Exec(ctx, "SET statement_timeout = '"+copyFromCancelStatementTimeout+"'")
			require.NoError(t, err)
			_, err = conn.Exec(ctx, "BEGIN")
			require.NoError(t, err)
			var pinnedPid int
			require.NoError(t, conn.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pinnedPid))
			done := startCopy(t, conn, lockedInTxTable, strings.NewReader("1\n"))
			pid := waitForBlockedCopy(t, observer, lockedInTxTable, "Lock")
			require.Equal(t, pinnedPid, pid, "the COPY must run on the transaction's backend")

			// No cancel from the client, and the lock is still held: the backend
			// stops waiting for it because the timeout cancelled the COPY.
			requireCancelled(t, done)
			requireCopyStopped(t, observer, pid)

			// The timeout fails the transaction, as in PostgreSQL, and no more:
			// the session keeps its backend, and its ROLLBACK ends the
			// transaction there.
			_, err = conn.Exec(ctx, "SELECT 1")
			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, "25P02", pgErr.Code, "the transaction must be failed, got: %v", err)
			_, err = conn.Exec(ctx, "ROLLBACK")
			require.NoError(t, err)
			requireNotInTransaction(t, observer, pid)
			requireUsable(t, conn)
		}},
		{"cancel request while the COPY waits for a lock", func(t *testing.T, conn, observer *pgx.Conn) {
			unlock := lockTable(t, lockedTable)
			defer unlock()

			done := startCopy(t, conn, lockedTable, strings.NewReader("1\n"))
			pid := waitForBlockedCopy(t, observer, lockedTable, "Lock")

			cancel(t, conn)
			requireCancelled(t, done)
			requireCopyStopped(t, observer, pid)
			requireUsable(t, conn)

			unlock()
			requireRows(t, observer, lockedTable, 0)
		}},
		{"cancel request while the COPY finishes", func(t *testing.T, conn, observer *pgx.Conn) {
			// The AFTER ROW trigger runs once PostgreSQL has all the data.
			done := startCopy(t, conn, slowFinishTable, strings.NewReader("1\n"))
			pid := waitForBlockedCopy(t, observer, slowFinishTable, "PgSleep")

			cancel(t, conn)
			requireCancelled(t, done)
			requireCopyStopped(t, observer, pid)
			requireRows(t, observer, slowFinishTable, 0)
			requireUsable(t, conn)
		}},
		{"statement timeout while the COPY finishes", func(t *testing.T, conn, observer *pgx.Conn) {
			_, err := conn.Exec(ctx, "SET statement_timeout = '"+copyFromCancelStatementTimeout+"'")
			require.NoError(t, err)
			done := startCopy(t, conn, timeoutTable, strings.NewReader("1\n"))
			pid := waitForBlockedCopy(t, observer, timeoutTable, "PgSleep")

			// No cancel from the client: the timeout is what stops the COPY.
			requireCancelled(t, done)
			requireCopyStopped(t, observer, pid)
			requireRows(t, observer, timeoutTable, 0)
			requireUsable(t, conn)
		}},
		{"cancel request while a row trigger blocks the COPY and the client is silent", func(t *testing.T, conn, observer *pgx.Conn) {
			// One row, and the data left open: PostgreSQL is in the BEFORE ROW
			// trigger of that row, reading nothing, with the COPY still in its
			// data phase.
			data, feed := io.Pipe()
			defer feed.Close()
			done := startCopy(t, conn, rowTriggerTable, data)
			_, err := feed.Write([]byte("1\n"))
			require.NoError(t, err)
			pid := waitForBlockedCopy(t, observer, rowTriggerTable, "PgSleep")

			cancel(t, conn)
			if silentClientIsCancelled {
				requireCopyStopped(t, observer, pid)
			}

			// The multigateway tells the client of the cancel when the client
			// next sends something.
			require.NoError(t, feed.Close())
			requireCancelled(t, done)
			requireCopyStopped(t, observer, pid)
			requireRows(t, observer, rowTriggerTable, 0)
			requireUsable(t, conn)
		}},
		{"cancel request while PostgreSQL is not reading the COPY data", func(t *testing.T, conn, observer *pgx.Conn) {
			// Far more data than the sockets between the client and PostgreSQL
			// can hold, while PostgreSQL sits in the BEFORE ROW trigger of the
			// first row: the pooler is blocked writing to PostgreSQL.
			data := bytes.NewReader(bytes.Repeat([]byte("1234567\n"), 4<<20))
			done := startCopy(t, conn, notReadingTable, data)
			pid := waitForBlockedCopy(t, observer, notReadingTable, "PgSleep")
			time.Sleep(time.Second) // let the data back up behind PostgreSQL

			cancel(t, conn)
			requireCopyStopped(t, observer, pid)
			requireCancelled(t, done)
			requireRows(t, observer, notReadingTable, 0)
			requireUsable(t, conn)
		}},
	}

	// One case at a time: a blocked COPY holds a backend, and a pooler's pool
	// for a user starts with few of them.
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Closed by cleanups, which run after the one startCopy registers.
			conn := connect(t)
			t.Cleanup(func() { _ = conn.Close(ctx) })
			observer := connect(t)
			t.Cleanup(func() { _ = observer.Close(ctx) })
			tc.run(t, conn, observer)
		})
	}
}
