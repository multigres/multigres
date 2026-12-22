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

package poolerserver

import (
	"context"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/dtx"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	testutils "github.com/multigres/multigres/go/test/utils"
)

// connSession is an adminSession on one test connection. It runs Query the way
// the admin pool does: client.Conn.Query, the simple query protocol.
type connSession struct{ conn *client.Conn }

func (c connSession) Query(ctx context.Context, sql string) ([]*sqltypes.Result, error) {
	return c.conn.Query(ctx, sql)
}

func (c connSession) Release() {}

func acquireConn(conn *client.Conn) func(context.Context) (adminSession, error) {
	return func(context.Context) (adminSession, error) { return connSession{conn: conn}, nil }
}

func newPGGID(t *testing.T) string {
	gid, err := dtx.NewGID(7)
	require.NoError(t, err)
	return gid.String()
}

// mustQuery runs sql and fails the test on error.
func mustQuery(t *testing.T, conn *client.Conn, sql string) []*sqltypes.Result {
	t.Helper()
	results, err := conn.Query(t.Context(), sql)
	require.NoError(t, err, sql)
	return results
}

// queryInt runs sql, which returns one integer, and returns it.
func queryInt(t *testing.T, conn *client.Conn, sql string) int64 {
	t.Helper()
	results := mustQuery(t, conn, sql)
	require.Len(t, results, 1)
	require.Len(t, results[0].Rows, 1, sql)
	n, err := strconv.ParseInt(string(results[0].Rows[0].Values[0]), 10, 64)
	require.NoError(t, err)
	return n
}

// prepare runs a transaction that inserts id into dtx_t and prepares it as gid.
func prepare(t *testing.T, conn *client.Conn, gid string, id int) {
	t.Helper()
	mustQuery(t, conn, "BEGIN")
	mustQuery(t, conn, "INSERT INTO dtx_t VALUES ("+strconv.Itoa(id)+")")
	mustQuery(t, conn, "PREPARE TRANSACTION "+ast.QuoteStringLiteral(gid))
}

func preparedCount(t *testing.T, conn *client.Conn, gid string) int64 {
	return queryInt(t, conn, "SELECT count(*) FROM pg_prepared_xacts WHERE gid = "+ast.QuoteStringLiteral(gid))
}

func conclude(ctx context.Context, conn *client.Conn, gid string, commit bool) error {
	sql := "ROLLBACK PREPARED " + ast.QuoteStringLiteral(gid)
	if commit {
		sql = "COMMIT PREPARED " + ast.QuoteStringLiteral(gid)
	}
	return concludePrepared(ctx, slog.New(slog.DiscardHandler), acquireConn(conn), gid, sql, func() {})
}

func TestConcludePreparedPG(t *testing.T) {
	connect := testutils.StartTestPostgres(t, "max_prepared_transactions=10")
	setup := connect()
	mustQuery(t, setup, "CREATE TABLE dtx_t (id int)")

	t.Run("commit", func(t *testing.T) {
		gid := newPGGID(t)
		prepare(t, connect(), gid, 1)
		require.NoError(t, conclude(t.Context(), connect(), gid, true))
		assert.Zero(t, preparedCount(t, setup, gid))
		assert.Equal(t, int64(1), queryInt(t, setup, "SELECT count(*) FROM dtx_t WHERE id = 1"))
	})

	t.Run("rollback", func(t *testing.T) {
		gid := newPGGID(t)
		prepare(t, connect(), gid, 2)
		require.NoError(t, conclude(t.Context(), connect(), gid, false))
		assert.Zero(t, preparedCount(t, setup, gid))
		assert.Zero(t, queryInt(t, setup, "SELECT count(*) FROM dtx_t WHERE id = 2"))
	})

	t.Run("a missing prepared transaction counts as concluded", func(t *testing.T) {
		require.NoError(t, conclude(t.Context(), connect(), newPGGID(t), true))
		require.NoError(t, conclude(t.Context(), connect(), newPGGID(t), false))
	})

	t.Run("PostgreSQL reports a missing one as 42704", func(t *testing.T) {
		_, err := connect().Query(t.Context(), "COMMIT PREPARED "+ast.QuoteStringLiteral(newPGGID(t)))
		var diag *mterrors.PgDiagnostic
		require.ErrorAs(t, err, &diag)
		assert.Equal(t, sqlstatePreparedNotFound, diag.Code)
	})
}

// waitForSyncRepWait waits until a backend running a statement that starts
// with prefix is waiting for its synchronous standbys, and returns its pid.
func waitForSyncRepWait(t *testing.T, conn *client.Conn, prefix string) int64 {
	t.Helper()
	sql := "SELECT coalesce(max(pid), 0) FROM pg_stat_activity WHERE wait_event = 'SyncRep' AND query LIKE " +
		ast.QuoteStringLiteral(prefix+"%")
	var pid int64
	require.Eventually(t, func() bool {
		pid = queryInt(t, conn, sql)
		return pid != 0
	}, 10*time.Second, 20*time.Millisecond, "no backend waiting for its standbys on %q", prefix)
	return pid
}

// TestConcludePreparedSyncRepPG runs against a PostgreSQL whose commits wait
// for a standby that never connects, to check the behavior while a conclusion
// waits for its standbys.
func TestConcludePreparedSyncRepPG(t *testing.T) {
	connect := testutils.StartTestPostgres(t, "max_prepared_transactions=10", "synchronous_standby_names=ghost")
	// Sessions that only set up don't wait for the standby.
	local := func() *client.Conn {
		conn := connect()
		mustQuery(t, conn, "SET synchronous_commit = local")
		return conn
	}
	setup := local()
	mustQuery(t, setup, "CREATE TABLE dtx_t (id int)")

	t.Run("busy while another conclusion waits, and the cancel warning is reported", func(t *testing.T) {
		gid := newPGGID(t)
		prepare(t, local(), gid, 1)

		first := make(chan error, 1)
		go func() { first <- conclude(context.Background(), connect(), gid, true) }()
		pid := waitForSyncRepWait(t, setup, "COMMIT PREPARED")

		// A second conclusion finds it busy.
		err := conclude(t.Context(), connect(), gid, true)
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		assert.Contains(t, err.Error(), "is busy")

		// Cancelling the first one's wait commits it locally with a warning,
		// which must reach us through the simple query protocol.
		mustQuery(t, setup, "SELECT pg_cancel_backend("+strconv.FormatInt(pid, 10)+")")
		select {
		case err := <-first:
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
			assert.Contains(t, err.Error(), "standbys didn't confirm")
		case <-time.After(10 * time.Second):
			t.Fatal("the conclusion did not return after its wait was cancelled")
		}
		assert.Zero(t, preparedCount(t, setup, gid), "committed locally")
		assert.Equal(t, int64(1), queryInt(t, setup, "SELECT count(*) FROM dtx_t WHERE id = 1"))
	})

	t.Run("a caller giving up doesn't cancel the statement", func(t *testing.T) {
		gid := newPGGID(t)
		prepare(t, local(), gid, 2)

		ctx, cancel := context.WithCancel(t.Context())
		returned := make(chan error, 1)
		go func() { returned <- conclude(ctx, connect(), gid, true) }()
		pid := waitForSyncRepWait(t, setup, "COMMIT PREPARED")

		cancel()
		select {
		case err := <-returned:
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		case <-time.After(5 * time.Second):
			t.Fatal("ConcludePrepared did not return when the caller gave up")
		}

		// The backend is still waiting: nothing cancelled or closed it.
		time.Sleep(200 * time.Millisecond)
		assert.Equal(t, pid, waitForSyncRepWait(t, setup, "COMMIT PREPARED"))

		// Let it finish so the test ends cleanly.
		mustQuery(t, setup, "SELECT pg_cancel_backend("+strconv.FormatInt(pid, 10)+")")
		require.Eventually(t, func() bool { return preparedCount(t, setup, gid) == 0 }, 10*time.Second, 20*time.Millisecond)
	})
}
