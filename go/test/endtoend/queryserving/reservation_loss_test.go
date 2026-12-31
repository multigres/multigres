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
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// When the reserved connection holding a session's state (a session advisory
// lock, a temp table) is lost, the session must end with FATAL 57P01 rather than
// carry on, without that state, on a fresh backend. When the connection held
// only a transaction, the statement fails, the session stays open, and the
// client can roll back and retry.
//
// The loss is caused by terminating the reserved backend from another session.
// Every other cause (idle reap, failover, a killed primary) reaches the gateway
// the same way: an RPC error with no reservation left.
//
// Each scenario runs the statement that follows the loss once beforehand, so in
// pgx's cache_statement mode it is not described again afterwards. A statement
// Describe on a lost reservation errors without ending the session; the
// Execute that follows does.
func TestReservationLoss(t *testing.T) {
	skipIfNoRealPostgres(t)
	setup := getSharedSetup(t)
	ctx := utils.WithTimeout(t, 5*time.Minute)

	for _, m := range []struct {
		name string
		mode pgx.QueryExecMode
	}{
		{"simple", pgx.QueryExecModeSimpleProtocol},
		{"cache_statement", pgx.QueryExecModeCacheStatement},
		{"exec_unnamed", pgx.QueryExecModeExec},
	} {
		t.Run(m.name, func(t *testing.T) {
			t.Run("advisory_lock", func(t *testing.T) {
				const key = 7142
				a := openReservationLossConn(t, ctx, setup, m.mode)
				b := openReservationLossConn(t, ctx, setup, pgx.QueryExecModeSimpleProtocol)

				utils.RequirePgxExec(t, ctx, a, "SELECT pg_advisory_lock($1)", key)
				require.False(t, tryAdvisoryLock(t, ctx, b, key), "B must not get the lock while A holds it")
				utils.RequirePgxExec(t, ctx, a, "SELECT 1")

				terminateReservedBackend(t, ctx, setup, a)

				requireSessionEnded(t, ctx, a, utils.PgxExec(ctx, a, "SELECT 1"), "session_advisory_lock")
				require.True(t, tryAdvisoryLock(t, ctx, b, key), "the lock must be free once A's session ended")
				utils.RequirePgxExec(t, ctx, b, "SELECT pg_advisory_unlock($1)", key)
			})

			t.Run("temp_table_shadows_permanent", func(t *testing.T) {
				table := "rl_shadow_" + m.name
				admin := openReservationLossConn(t, ctx, setup, pgx.QueryExecModeSimpleProtocol)
				utils.RequirePgxExec(t, ctx, admin, fmt.Sprintf("CREATE TABLE public.%s (id int)", table))
				t.Cleanup(func() { _, _ = admin.Exec(context.Background(), "DROP TABLE IF EXISTS public."+table) })
				utils.RequirePgxExec(t, ctx, admin, fmt.Sprintf("INSERT INTO public.%s VALUES (1)", table))

				a := openReservationLossConn(t, ctx, setup, m.mode)
				utils.RequirePgxExec(t, ctx, a, fmt.Sprintf("CREATE TEMP TABLE %s (id int)", table))
				next := fmt.Sprintf("INSERT INTO %s VALUES (999)", table)
				utils.RequirePgxExec(t, ctx, a, next)

				terminateReservedBackend(t, ctx, setup, a)

				// Without the fix the INSERT falls through to the permanent table.
				requireSessionEnded(t, ctx, a, utils.PgxExec(ctx, a, next), "temp_table")
				var count int
				require.NoError(t, admin.QueryRow(ctx, "SELECT count(*) FROM public."+table).Scan(&count))
				require.Equal(t, 1, count, "the permanent table must be untouched")
			})

			t.Run("transaction_only", func(t *testing.T) {
				a := openReservationLossConn(t, ctx, setup, m.mode)
				utils.RequirePgxExec(t, ctx, a, "SELECT 4001")
				utils.RequirePgxExec(t, ctx, a, "BEGIN")

				terminateReservedBackend(t, ctx, setup, a)

				err := utils.PgxExec(ctx, a, "SELECT 4001")
				var pgErr *pgconn.PgError
				require.ErrorAs(t, err, &pgErr)
				require.Equal(t, "ERROR", pgErr.Severity, "a lost transaction must not end the session: %+v", pgErr)
				// The simple protocol reports the lost transaction as 40001; the portal
				// path can surface the dead backend's 08006 instead. Either way the
				// statement fails and the transaction must be rolled back.
				require.Contains(t, []string{"40001", "08006"}, pgErr.Code, "got %+v", pgErr)
				require.False(t, a.IsClosed())

				utils.RequirePgxExec(t, ctx, a, "ROLLBACK")
				utils.RequirePgxExec(t, ctx, a, "BEGIN")
				utils.RequirePgxExec(t, ctx, a, "SELECT 4002")
				utils.RequirePgxExec(t, ctx, a, "COMMIT")
			})
		})
	}
}

// TestReservationLoss_HoldCursorClosedInRolledBackTransaction closes a WITH HOLD
// cursor inside a transaction that then rolls back, either by ROLLBACK or by a
// COMMIT of a failed transaction. CLOSE is not transactional in PostgreSQL, so
// the cursor stays closed, and the gateway must not count it as open afterwards.
// A later transaction that suspends a portal and loses its reservation then lost
// only the transaction: the statement fails and the session stays open. With the
// cursor wrongly counted as open, the suspended portal counts as session state
// and the gateway ends the session instead.
//
// This relies on the multipooler adding ReasonPortal to a transaction's
// reservation when a portal suspends: lostSessionState only looks at open hold
// cursors when that reason is present. If suspended portals stop adding it, this
// test passes without the fix too; check that it still fails with the fix
// reverted.
func TestReservationLoss_HoldCursorClosedInRolledBackTransaction(t *testing.T) {
	skipIfNoRealPostgres(t)
	setup := getSharedSetup(t)
	ctx := utils.WithTimeout(t, 5*time.Minute)

	for _, end := range []struct {
		name string
		run  func(t *testing.T, conn *pgx.Conn)
	}{
		{"rollback", func(t *testing.T, conn *pgx.Conn) {
			utils.RequirePgxExec(t, ctx, conn, "ROLLBACK")
		}},
		{"commit_after_error", func(t *testing.T, conn *pgx.Conn) {
			_ = utils.RequirePgError(t, utils.PgxExec(ctx, conn, "SELECT 1/0"), "22012")
			tag, err := conn.Exec(ctx, "COMMIT")
			require.NoError(t, err)
			require.Equal(t, "ROLLBACK", tag.String(), "COMMIT of a failed transaction must roll it back")
		}},
	} {
		for _, closeSQL := range []string{"CLOSE rl_hold", "CLOSE ALL"} {
			t.Run(end.name+"/"+strings.ReplaceAll(strings.ToLower(closeSQL), " ", "_"), func(t *testing.T) {
				a := openReservationLossConn(t, ctx, setup, pgx.QueryExecModeSimpleProtocol)
				utils.RequirePgxExec(t, ctx, a, "DECLARE rl_hold CURSOR WITH HOLD FOR SELECT g FROM generate_series(1, 3) g")
				utils.RequirePgxExec(t, ctx, a, "BEGIN")
				utils.RequirePgxExec(t, ctx, a, closeSQL)
				end.run(t, a)
				_ = utils.RequirePgError(t, utils.PgxExec(ctx, a, "FETCH 1 FROM rl_hold"), "34000")

				utils.RequirePgxExec(t, ctx, a, "BEGIN")
				pid := pgxBackendPID(t, ctx, a)
				requireSuspendedPortal(t, ctx, a, "rl_portal", "SELECT g FROM generate_series(1, 3) g")

				terminateBackend(t, ctx, setup, pid)

				err := utils.PgxExec(ctx, a, "SELECT 1")
				var pgErr *pgconn.PgError
				require.ErrorAs(t, err, &pgErr)
				require.Equal(t, "ERROR", pgErr.Severity, "a lost transaction must not end the session: %+v", pgErr)
				require.Contains(t, []string{"40001", "08006"}, pgErr.Code, "got %+v", pgErr)
				require.False(t, a.IsClosed())

				utils.RequirePgxExec(t, ctx, a, "ROLLBACK")
				utils.RequirePgxExec(t, ctx, a, "SELECT 1")
			})
		}
	}
}

// TestReservationLoss_HoldCursorClosedByFailedCommit: a COMMIT that fails rolls
// its transaction back, and PostgreSQL closes the WITH HOLD cursors declared in
// it. The multipooler must drop their pins, or the session's backend stays
// reserved for a cursor that no longer exists; when that reservation is lost
// (it is reaped once it has been idle for the inactivity timeout), the gateway
// ends the session for losing a cursor the client never had after the COMMIT.
//
// A COMMIT ends as a rollback when a cancel request stops it while it stores the
// rows of an unread WITH HOLD cursor, and when it fails on a deferred
// constraint. Either way the session must not be left holding the backend the
// transaction ran on. The test takes that backend away, which is what the
// timeout would do, and the session must go on.
func TestReservationLoss_HoldCursorClosedByFailedCommit(t *testing.T) {
	skipIfNoRealPostgres(t)
	setup := getSharedSetup(t)
	ctx := utils.WithTimeout(t, 5*time.Minute)

	for _, tc := range []struct {
		name string
		// failCommit declares the cursor rl_hold in the open transaction and
		// runs a COMMIT that ends as a rollback.
		failCommit func(t *testing.T, a *pgx.Conn, pid int)
	}{
		{"cancelled_while_storing_the_cursor", func(t *testing.T, a *pgx.Conn, pid int) {
			utils.RequirePgxExec(t, ctx, a, "DECLARE rl_hold CURSOR WITH HOLD FOR SELECT pg_sleep(60)")
			commitDone := make(chan error, 1)
			go func() { commitDone <- utils.PgxExec(ctx, a, "COMMIT") }()

			observer := openReservationLossConn(t, ctx, setup, pgx.QueryExecModeSimpleProtocol)
			require.Eventually(t, func() bool {
				var storing int
				err := observer.QueryRow(ctx, fmt.Sprintf(
					"SELECT count(*) FROM pg_stat_activity WHERE pid = %d AND state = 'active' AND wait_event = 'PgSleep' AND query = 'COMMIT'",
					pid)).Scan(&storing)
				return err == nil && storing == 1
			}, 15*time.Second, 100*time.Millisecond, "the COMMIT never got to storing the cursor's rows")

			require.NoError(t, a.PgConn().CancelRequest(ctx))
			select {
			case err := <-commitDone:
				_ = utils.RequirePgError(t, err, "57014")
			case <-time.After(30 * time.Second):
				t.Fatal("the cancelled COMMIT never returned to the client")
			}
		}},
		{"deferred_constraint", func(t *testing.T, a *pgx.Conn, _ int) {
			utils.RequirePgxExec(t, ctx, a, "DECLARE rl_hold CURSOR WITH HOLD FOR SELECT g FROM generate_series(1, 3) g")
			utils.RequirePgxExec(t, ctx, a, "INSERT INTO rl_deferred VALUES (1), (1)")
			_ = utils.RequirePgError(t, utils.PgxExec(ctx, a, "COMMIT"), "23505")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := openReservationLossConn(t, ctx, setup, pgx.QueryExecModeSimpleProtocol)
			utils.RequirePgxExec(t, ctx, a, "DROP TABLE IF EXISTS rl_deferred")
			utils.RequirePgxExec(t, ctx, a, "CREATE TABLE rl_deferred (id int PRIMARY KEY DEFERRABLE INITIALLY DEFERRED)")
			t.Cleanup(func() {
				dropper := openReservationLossConn(t, ctx, setup, pgx.QueryExecModeSimpleProtocol)
				_, _ = dropper.Exec(context.Background(), "DROP TABLE IF EXISTS rl_deferred")
			})

			utils.RequirePgxExec(t, ctx, a, "BEGIN")
			pid := pgxBackendPID(t, ctx, a)
			tc.failCommit(t, a, pid)

			// The transaction is over and its cursor is closed.
			_ = utils.RequirePgError(t, utils.PgxExec(ctx, a, "FETCH 1 FROM rl_hold"), "34000")

			// Nothing ties the session to the transaction's backend any more,
			// so losing it costs the session nothing. The pooler may hand the
			// session that dead backend once before it notices; what it must
			// not do is end the session.
			terminateBackend(t, ctx, setup, pid)
			if err := utils.PgxExec(ctx, a, "SELECT 1"); err != nil {
				var pgErr *pgconn.PgError
				require.ErrorAs(t, err, &pgErr)
				require.NotEqual(t, "FATAL", pgErr.Severity, "the session must not end for a cursor its failed COMMIT closed: %+v", pgErr)
			}
			require.False(t, a.IsClosed(), "the session must stay open")
			utils.RequirePgxExec(t, ctx, a, "SELECT 1")
		})
	}
}

// A COMMIT that fails rolls back everything the transaction did, including a
// temporary table it created and a DISCARD TEMP that dropped it. No temporary
// table is left, so nothing the session relies on is gone: the client gets the
// COMMIT's own error and goes on using the session, as it would against
// PostgreSQL.
func TestReservationLoss_TempTableDiscardedInFailedCommit(t *testing.T) {
	skipIfNoRealPostgres(t)
	setup := getSharedSetup(t)
	ctx := utils.WithTimeout(t, 2*time.Minute)

	a := openReservationLossConn(t, ctx, setup, pgx.QueryExecModeSimpleProtocol)
	utils.RequirePgxExec(t, ctx, a, "DROP TABLE IF EXISTS rl_deferred_temp")
	utils.RequirePgxExec(t, ctx, a, "CREATE TABLE rl_deferred_temp (id int PRIMARY KEY DEFERRABLE INITIALLY DEFERRED)")
	// Opened now: the test's context has ended by the time cleanups run.
	dropper := openReservationLossConn(t, ctx, setup, pgx.QueryExecModeSimpleProtocol)
	t.Cleanup(func() {
		_, _ = dropper.Exec(context.Background(), "DROP TABLE IF EXISTS rl_deferred_temp")
	})

	utils.RequirePgxExec(t, ctx, a, "BEGIN")
	utils.RequirePgxExec(t, ctx, a, "CREATE TEMP TABLE rl_staging (id int)")
	utils.RequirePgxExec(t, ctx, a, "INSERT INTO rl_deferred_temp VALUES (1), (1)")
	utils.RequirePgxExec(t, ctx, a, "DISCARD TEMP")
	_ = utils.RequirePgError(t, utils.PgxExec(ctx, a, "COMMIT"), "23505")

	require.False(t, a.IsClosed(), "the session must stay open after the failed COMMIT")
	utils.RequirePgxExec(t, ctx, a, "SELECT 1")
	_ = utils.RequirePgError(t, utils.PgxExec(ctx, a, "SELECT * FROM rl_staging"), "42P01")

	// The session's next transaction works too.
	utils.RequirePgxExec(t, ctx, a, "BEGIN")
	utils.RequirePgxExec(t, ctx, a, "INSERT INTO rl_deferred_temp VALUES (1)")
	utils.RequirePgxExec(t, ctx, a, "COMMIT")
}

// requireSuspendedPortal binds sql, which must return more than one row, to
// portal and executes it for one row, so the portal suspends and stays open for
// the rest of the transaction.
func requireSuspendedPortal(t *testing.T, ctx context.Context, conn *pgx.Conn, portal, sql string) {
	t.Helper()
	fe := conn.PgConn().Frontend()
	fe.Send(&pgproto3.Parse{Query: sql})
	fe.Send(&pgproto3.Bind{DestinationPortal: portal})
	fe.Send(&pgproto3.Execute{Portal: portal, MaxRows: 1})
	fe.Send(&pgproto3.Sync{})
	require.NoError(t, fe.Flush())

	rows := 0
	for {
		msg, err := conn.PgConn().ReceiveMessage(ctx)
		require.NoError(t, err)
		switch m := msg.(type) {
		case *pgproto3.ErrorResponse:
			require.Failf(t, "portal execution failed", "%s: %s", m.Code, m.Message)
		case *pgproto3.DataRow:
			rows++
		case *pgproto3.CommandComplete:
			require.Failf(t, "portal ran to completion", "portal %s must suspend after one row", portal)
		case *pgproto3.ReadyForQuery:
			require.Equal(t, 1, rows, "portal %s must return exactly one row", portal)
			require.Equal(t, byte('T'), m.TxStatus, "the portal must run inside the transaction")
			return
		}
	}
}

// TestReservationLoss_CopyFromStdin loses a temp-table reservation in the middle
// of COPY FROM STDIN. Whichever COPY step observes the loss (sending data,
// finishing, or the abort that follows a failed send), the session must end.
func TestReservationLoss_CopyFromStdin(t *testing.T) {
	skipIfNoRealPostgres(t)
	setup := getSharedSetup(t)
	ctx := utils.WithTimeout(t, 2*time.Minute)

	a := openReservationLossConn(t, ctx, setup, pgx.QueryExecModeSimpleProtocol)
	utils.RequirePgxExec(t, ctx, a, "CREATE TEMP TABLE rl_copy (id int, pad text)")
	pid := pgxBackendPID(t, ctx, a)

	// Use protocol messages directly: pgx.CopyFrom writes concurrently with
	// reading the response, so a write error can mask the server's FATAL.
	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	require.NoError(t, a.PgConn().Conn().SetDeadline(deadline))
	frontend := a.PgConn().Frontend()
	frontend.SendQuery(&pgproto3.Query{String: "COPY rl_copy (id, pad) FROM STDIN"})
	require.NoError(t, frontend.Flush())
	msg, err := frontend.Receive()
	require.NoError(t, err)
	require.IsType(t, &pgproto3.CopyInResponse{}, msg)

	terminateBackend(t, ctx, setup, pid)

	// Flush a small upload and its end marker together before reading. The
	// dead backend must be detected by either the data send or finalization.
	frontend.Send(&pgproto3.CopyData{Data: []byte("1\tpadding\n")})
	frontend.Send(&pgproto3.CopyDone{})
	require.NoError(t, frontend.Flush())
	msg, err = frontend.Receive()
	require.NoError(t, err)
	require.IsType(t, &pgproto3.ErrorResponse{}, msg)
	pgErr := utils.RequirePgError(t, pgconn.ErrorResponseToPgError(msg.(*pgproto3.ErrorResponse)), "57P01")
	require.Equal(t, "FATAL", pgErr.Severity, "got %+v", pgErr)
	if pgErr.Message != "terminating connection due to administrator command" {
		require.Contains(t, pgErr.Detail, "temp_table")
	}
	_, err = frontend.Receive()
	// Frontend.Receive translates a closed socket's EOF to ErrUnexpectedEOF.
	require.ErrorIs(t, err, io.ErrUnexpectedEOF, "the gateway must close the connection after the FATAL")
}

func openReservationLossConn(t *testing.T, ctx context.Context, setup shardsetup.Cluster, mode pgx.QueryExecMode) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig(shardsetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	cfg.DefaultQueryExecMode = mode
	conn, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func tryAdvisoryLock(t *testing.T, ctx context.Context, conn *pgx.Conn, key int) bool {
	t.Helper()
	var got bool
	require.NoError(t, conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", key).Scan(&got))
	return got
}

// terminateReservedBackend terminates the backend conn's session is pinned to,
// from another session, and waits for its socket to close.
func terminateReservedBackend(t *testing.T, ctx context.Context, setup shardsetup.Cluster, conn *pgx.Conn) {
	t.Helper()
	terminateBackend(t, ctx, setup, pgxBackendPID(t, ctx, conn))
}

func terminateBackend(t *testing.T, ctx context.Context, setup shardsetup.Cluster, pid int) {
	t.Helper()
	killer := openReservationLossConn(t, ctx, setup, pgx.QueryExecModeSimpleProtocol)
	var terminated bool
	require.NoError(t, killer.QueryRow(ctx, "SELECT pg_terminate_backend($1)", pid).Scan(&terminated))
	require.True(t, terminated, "pg_terminate_backend(%d)", pid)
	time.Sleep(time.Second)
}

// requireSessionEnded asserts that err is FATAL 57P01 and that the gateway
// closed the client's connection. The FATAL is either the gateway's, naming the
// lost state, or PostgreSQL's own from the terminated backend, which the gateway
// passes through when the pooler relays it.
func requireSessionEnded(t *testing.T, ctx context.Context, conn *pgx.Conn, err error, lostState string) {
	t.Helper()
	pgErr := utils.RequirePgError(t, err, "57P01")
	require.Equal(t, "FATAL", pgErr.Severity, "got %+v", pgErr)
	if pgErr.Message != "terminating connection due to administrator command" {
		require.Contains(t, pgErr.Detail, lostState)
	}

	require.Error(t, utils.PgxExec(ctx, conn, "SELECT 1"), "the gateway must close the connection after the FATAL")
	require.True(t, conn.IsClosed())
}
