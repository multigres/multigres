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

package shardsetup

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/test/utils"
)

// placeTables records each table of public as a member of the tablegroup with
// the given id, by writing multigres.tablegroup_table as RegisterShardedTable
// does (catalogTx advances routing_version and plan_epoch), waits until the
// gateway has installed the result, and removes the rows when the test ends.
func placeTables(t *testing.T, s *ShardSetup, placement map[string]int64) {
	t.Helper()
	ctx := t.Context()
	version, err := s.catalogTx(ctx, func(tx *sql.Tx) error {
		for table, tablegroupID := range placement {
			if _, err := tx.ExecContext(ctx, `INSERT INTO multigres.tablegroup_table (schema_name, table_name, tablegroup_id)
				VALUES ('public', $1, $2)`, table, tablegroupID); err != nil {
				return mterrors.Wrapf(err, "place %s", table)
			}
		}
		return nil
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		version, err := s.catalogTx(ctx, func(tx *sql.Tx) error {
			for table := range placement {
				if _, err := tx.ExecContext(ctx, `DELETE FROM multigres.tablegroup_table
					WHERE schema_name = 'public' AND table_name = $1`, table); err != nil {
					return mterrors.Wrapf(err, "unplace %s", table)
				}
			}
			return nil
		})
		require.NoError(t, err)
		s.requireCatalogSnapshot(ctx, t, version)
	})
	s.requireCatalogSnapshot(ctx, t, version)
	s.WaitForGatewayRoutingVersion(t, version)
}

// requireSQLState requires err to be a PostgreSQL error with SQLSTATE code,
// and returns it.
func requireSQLState(t *testing.T, err error, code string) *pgconn.PgError {
	t.Helper()
	var pgErr *pgconn.PgError
	require.True(t, errors.As(err, &pgErr), "want a PostgreSQL error, got %v", err)
	assert.Equal(t, code, pgErr.Code, "%s", pgErr.Message)
	return pgErr
}

// requireFeatureNotSupported requires err to be a PostgreSQL error with
// SQLSTATE 0A000 whose message contains msg.
func requireFeatureNotSupported(t *testing.T, err error, msg string) {
	t.Helper()
	assert.Contains(t, requireSQLState(t, err, mterrors.PgSSFeatureNotSupported).Message, msg)
}

// connectGateway logs in to the setup's gateway as the test user, on a
// connection whose statements use mode by default and which is closed when
// the test ends.
func connectGateway(t *testing.T, s *ShardSetup, mode pgx.QueryExecMode) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig(GetTestUserDSN("localhost", s.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	cfg.DefaultQueryExecMode = mode
	conn, err := pgx.ConnectConfig(t.Context(), cfg)
	require.NoError(t, err, "log in through the gateway")
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// servedBy runs query on conn and returns the one text value it selects,
// which in these tests names the shard that served it.
func servedBy(t *testing.T, conn *pgx.Conn, query string, args ...any) string {
	t.Helper()
	qctx := utils.WithTimeout(t, 30*time.Second)
	var where string
	require.NoError(t, conn.QueryRow(qctx, query, args...).Scan(&where), query)
	return where
}

// TestGatewayRoutesStatementsBetweenTablegroups runs statements through the
// gateway against three tablegroups: default, a second managed unsharded
// tablegroup, and a foreign tablegroup served from an external PostgreSQL.
// Each shard has a table of every name used here, holding one row that says
// which shard it is, so the row a statement returns proves where it ran.
func TestGatewayRoutesStatementsBetweenTablegroups(t *testing.T) {
	if testing.Short() {
		t.Skip("requires built binaries, etcd and PostgreSQL")
	}
	ctx := t.Context()
	s := getSharedSetup(t)

	// A second managed tablegroup with one shard.
	managed := s.AddTableGroup(t, "tgroute-managed")
	managedShard := managed.Shards[0]

	// A foreign tablegroup: an external PostgreSQL behind an unmanaged pooler.
	ext := startStoppableExternalPostgres(t)
	foreignID, creation := seedExternalTablegroup(t, s, "tgroute-foreign", "tgroute-foreign-conn", &backingconn.Conn{
		Hosts: []string{"127.0.0.1"}, Ports: []int{ext.port}, Database: "postgres", User: "postgres",
		Password: externalPostgresPassword, SSLMode: "disable",
	})
	pooler := startUnmanagedPooler(t, s, "tgroute-unmanaged", "tgroute-foreign", foreignID)
	poolerClient, err := NewMultipoolerClient(pooler.grpcPort)
	require.NoError(t, err)
	t.Cleanup(func() { poolerClient.Close() })
	requireServesQueries(t, poolerClient, "the unmanaged pooler never served a query")

	// The tablegroup's shard is active only once its creation completes: the
	// catalog primary completes it in a later pass of its operations loop,
	// after the topology records the pooler as serving. The gateway refuses
	// a statement on a table of a tablegroup with no active shard, so wait
	// before placing a table in it.
	catalog := s.NewPrimaryClient(t)
	t.Cleanup(func() { catalog.Close() })
	var last *multipoolermanagerdata.Operation
	if !assert.Eventually(t, func() bool {
		resp, err := catalog.Manager.GetOperation(ctx, &multipoolermanagerdata.GetOperationRequest{OperationId: creation})
		if err != nil {
			return false
		}
		last = resp.GetOperation()
		return last.GetState() == multipoolermanagerdata.OperationState_OPERATION_STATE_DONE
	}, utils.ScaleTimeout(provisionTimeout), 200*time.Millisecond) {
		t.Fatalf("creation of the foreign tablegroup never completed; last operation state: %v", last)
	}

	// The same three tables on every shard, each with the row naming its shard.
	tables := []string{"tgroute_in_managed", "tgroute_in_foreign", "tgroute_unplaced"}
	extConn, err := pgx.Connect(ctx, externalDSN(ext.port))
	require.NoError(t, err)
	t.Cleanup(func() { _ = extConn.Close(context.Background()) })
	defaultAdmin := s.ConnectPrimaryAdmin(t)
	managedDB := managedShard.PrimaryDB(t)
	seed := func(where string, exec func(stmt string) error) {
		for _, table := range tables {
			for _, stmt := range []string{
				fmt.Sprintf("CREATE TABLE public.%s (id int PRIMARY KEY, served_by text NOT NULL)", table),
				fmt.Sprintf("INSERT INTO public.%s VALUES (1, '%s')", table, where),
				fmt.Sprintf("GRANT ALL ON public.%s TO PUBLIC", table),
			} {
				require.NoError(t, exec(stmt), "%s: %s", where, stmt)
			}
		}
	}
	drop := func(exec func(stmt string) error) {
		for _, table := range tables {
			_ = exec("DROP TABLE IF EXISTS public." + table)
		}
	}
	execDefault := func(stmt string) error { _, err := defaultAdmin.Exec(context.Background(), stmt); return err }
	execManaged := func(stmt string) error { _, err := managedDB.ExecContext(context.Background(), stmt); return err }
	execForeign := func(stmt string) error { _, err := extConn.Exec(context.Background(), stmt); return err }
	t.Cleanup(func() { drop(execDefault); drop(execManaged) })
	seed("default", execDefault)
	seed("managed", execManaged)
	seed("foreign", execForeign)
	managedShard.WaitForReplicasCaughtUp(t)

	connect := func(t *testing.T, mode pgx.QueryExecMode) *pgx.Conn {
		t.Helper()
		return connectGateway(t, s, mode)
	}

	// Before any table is placed, every statement is served by default.
	before := connect(t, pgx.QueryExecModeSimpleProtocol)
	for _, table := range tables {
		assert.Equal(t, "default", servedBy(t, before, "SELECT served_by FROM "+table+" WHERE id = 1"), table)
	}

	placeTables(t, s, map[string]int64{"tgroute_in_managed": managed.ID, "tgroute_in_foreign": foreignID})

	modes := map[string]pgx.QueryExecMode{
		"simple protocol":                pgx.QueryExecModeSimpleProtocol,
		"extended protocol, unnamed":     pgx.QueryExecModeExec,
		"extended protocol, prepared":    pgx.QueryExecModeCacheStatement,
		"extended protocol, describe":    pgx.QueryExecModeDescribeExec,
		"extended protocol, cache descr": pgx.QueryExecModeCacheDescribe,
	}
	for name, mode := range modes {
		t.Run(name, func(t *testing.T) {
			conn := connect(t, mode)

			// A statement on each tablegroup's table is served by that tablegroup.
			assert.Equal(t, "managed", servedBy(t, conn, "SELECT served_by FROM tgroute_in_managed WHERE id = $1", 1))
			assert.Equal(t, "foreign", servedBy(t, conn, "SELECT served_by FROM public.tgroute_in_foreign WHERE id = $1", 1))
			// A statement naming no placed table is served by default.
			assert.Equal(t, "default", servedBy(t, conn, "SELECT served_by FROM tgroute_unplaced WHERE id = $1", 1))
			assert.Equal(t, "ok", servedBy(t, conn, "SELECT 'ok'"))
			// The same statements again, now from the plan cache.
			assert.Equal(t, "managed", servedBy(t, conn, "SELECT served_by FROM tgroute_in_managed WHERE id = $1", 1))
			assert.Equal(t, "foreign", servedBy(t, conn, "SELECT served_by FROM public.tgroute_in_foreign WHERE id = $1", 1))

			// Writes go where the table is too.
			qctx := utils.WithTimeout(t, 30*time.Second)
			_, err := conn.Exec(qctx, "UPDATE tgroute_in_managed SET served_by = served_by WHERE id = $1", 1)
			require.NoError(t, err)
			assert.Equal(t, "managed", servedBy(t, conn,
				"WITH touched AS (UPDATE tgroute_in_managed SET id = id WHERE id = $1 RETURNING served_by) SELECT served_by FROM touched", 1))

			// A statement mixing tablegroups is refused with 0A000.
			for _, mixed := range []string{
				"SELECT m.served_by FROM tgroute_in_managed m JOIN tgroute_in_foreign f USING (id)",
				"SELECT m.served_by FROM tgroute_in_managed m JOIN tgroute_unplaced u USING (id)",
				"INSERT INTO tgroute_unplaced SELECT id + 100, served_by FROM tgroute_in_foreign",
			} {
				_, err := conn.Exec(qctx, mixed)
				requireFeatureNotSupported(t, err, "more than one tablegroup")
			}
		})
	}

	t.Run("search_path decides an unqualified name", func(t *testing.T) {
		conn := connect(t, pgx.QueryExecModeSimpleProtocol)
		qctx := utils.WithTimeout(t, 30*time.Second)
		assert.Equal(t, "managed", servedBy(t, conn, "SELECT served_by FROM tgroute_in_managed WHERE id = 1"))
		// With public off the path, the catalog places no tgroute_in_managed in
		// it, so the statement goes to default, where PostgreSQL finds no such
		// relation in pg_catalog.
		_, err := conn.Exec(qctx, "SET search_path = pg_catalog")
		require.NoError(t, err)
		_, err = conn.Exec(qctx, "SELECT served_by FROM tgroute_in_managed WHERE id = 1")
		var pgErr *pgconn.PgError
		require.True(t, errors.As(err, &pgErr), "%v", err)
		assert.Equal(t, "42P01", pgErr.Code, "%s", pgErr.Message)
		assert.Equal(t, "managed", servedBy(t, conn, "SELECT served_by FROM public.tgroute_in_managed WHERE id = 1"))
		_, err = conn.Exec(qctx, "RESET search_path")
		require.NoError(t, err)
		assert.Equal(t, "managed", servedBy(t, conn, "SELECT served_by FROM tgroute_in_managed WHERE id = 1"))
	})

	t.Run("a transaction stays on one tablegroup", func(t *testing.T) {
		conn := connect(t, pgx.QueryExecModeSimpleProtocol)
		qctx := utils.WithTimeout(t, 30*time.Second)
		tx, err := conn.Begin(qctx)
		require.NoError(t, err)
		var where string
		require.NoError(t, tx.QueryRow(qctx, "SELECT served_by FROM tgroute_in_managed WHERE id = 1").Scan(&where))
		assert.Equal(t, "managed", where)
		// Statements that name no table run where the transaction does.
		_, err = tx.Exec(qctx, "SAVEPOINT sp")
		require.NoError(t, err)
		_, err = tx.Exec(qctx, "UPDATE tgroute_in_managed SET served_by = 'changed' WHERE id = 1")
		require.NoError(t, err)
		_, err = tx.Exec(qctx, "ROLLBACK TO SAVEPOINT sp")
		require.NoError(t, err)
		require.NoError(t, tx.QueryRow(qctx, "SELECT served_by FROM tgroute_in_managed WHERE id = 1").Scan(&where))
		assert.Equal(t, "managed", where, "ROLLBACK TO SAVEPOINT ran on the transaction's shard")
		// A table of another tablegroup, or one the catalog does not place, is refused.
		_, err = tx.Exec(qctx, "SELECT served_by FROM tgroute_unplaced")
		requireFeatureNotSupported(t, err, "a transaction cannot span tablegroups")
		require.NoError(t, tx.Rollback(qctx))

		assert.Equal(t, "default", servedBy(t, conn, "SELECT served_by FROM tgroute_unplaced WHERE id = 1"))
	})

	// A session can hold a backend on one tablegroup (here for a temporary
	// table, which lives on default) while it runs a statement on another. A
	// cancel request is for the statement that is running: it must stop that
	// statement where it runs, and must not cost the session the backend it
	// holds elsewhere.
	t.Run("a cancel on one tablegroup keeps the session's backend on another", func(t *testing.T) {
		conn := connect(t, pgx.QueryExecModeSimpleProtocol)
		qctx := utils.WithTimeout(t, 60*time.Second)
		_, err := conn.Exec(qctx, "CREATE TEMP TABLE tgroute_cancel_temp (id int)")
		require.NoError(t, err)
		_, err = conn.Exec(qctx, "INSERT INTO tgroute_cancel_temp VALUES (1)")
		require.NoError(t, err)
		var pinnedPid int
		require.NoError(t, conn.QueryRow(qctx, "SELECT pg_backend_pid() FROM tgroute_cancel_temp").Scan(&pinnedPid))

		// A statement that would run for a minute on the managed tablegroup.
		const marker = "tgroute_cancel_blocked"
		done := make(chan error, 1)
		go func() {
			_, err := conn.Exec(qctx, "SELECT pg_sleep(60) AS "+marker+" FROM tgroute_in_managed WHERE id = 1")
			done <- err
		}()
		running := func() (n int) {
			require.NoError(t, managedDB.QueryRowContext(qctx,
				"SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND wait_event = 'PgSleep' AND position($1 in query) > 0",
				marker).Scan(&n))
			return n
		}
		if !assert.Eventually(t, func() bool { return running() == 1 }, utils.ScaleTimeout(15*time.Second), 100*time.Millisecond,
			"the statement never ran on the managed tablegroup's shard") {
			_ = conn.PgConn().Conn().Close()
			<-done
			t.FailNow()
		}

		require.NoError(t, conn.PgConn().CancelRequest(qctx))
		select {
		case err := <-done:
			pgErr := requireSQLState(t, err, mterrors.PgSSQueryCanceled)
			assert.Equal(t, "canceling statement due to user request", pgErr.Message)
		case <-time.After(utils.ScaleTimeout(30 * time.Second)):
			_ = conn.PgConn().Conn().Close()
			<-done
			t.Fatal("the cancelled statement never returned to the client")
		}
		assert.Eventually(t, func() bool { return running() == 0 }, utils.ScaleTimeout(15*time.Second), 100*time.Millisecond,
			"the cancelled statement is still running on the managed tablegroup's shard")

		// The temporary table is still there, on the backend that has it.
		var rows, pid int
		require.NoError(t, conn.QueryRow(qctx, "SELECT count(*), pg_backend_pid() FROM tgroute_cancel_temp").Scan(&rows, &pid))
		assert.Equal(t, 1, rows)
		assert.Equal(t, pinnedPid, pid, "the session must keep its backend on default")
		// And the session still reaches the managed tablegroup.
		assert.Equal(t, "managed", servedBy(t, conn, "SELECT served_by FROM tgroute_in_managed WHERE id = 1"))
	})

	t.Run("COPY", func(t *testing.T) {
		conn := connect(t, pgx.QueryExecModeSimpleProtocol)
		qctx := utils.WithTimeout(t, 30*time.Second)
		_, err := conn.PgConn().CopyFrom(qctx, strings.NewReader("2\tcopied\n"), "COPY tgroute_in_managed FROM STDIN")
		require.NoError(t, err)
		t.Cleanup(func() { _ = execManaged("DELETE FROM public.tgroute_in_managed WHERE id = 2") })
		var n int
		require.NoError(t, managedDB.QueryRowContext(qctx, "SELECT count(*) FROM public.tgroute_in_managed WHERE id = 2").Scan(&n))
		assert.Equal(t, 1, n, "COPY FROM wrote to the managed tablegroup's shard")
		require.NoError(t, defaultAdmin.QueryRow(qctx, "SELECT count(*) FROM public.tgroute_in_managed WHERE id = 2").Scan(&n))
		assert.Zero(t, n, "COPY FROM did not write to default")

		var out bytes.Buffer
		_, err = conn.PgConn().CopyTo(qctx, &out, "COPY (SELECT served_by FROM tgroute_in_foreign) TO STDOUT")
		require.NoError(t, err)
		assert.Equal(t, "foreign\n", out.String())
	})
}
