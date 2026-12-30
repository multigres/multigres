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
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/test/utils"
)

// writeHomeTableGroup makes the tablegroup with catalog id tablegroupID the
// database's home tablegroup, 0 being the default tablegroup. It writes
// multigres.catalog_state.home_tablegroup_id directly, as placeTables writes
// tablegroup_table (catalogTx advances routing_version and plan_epoch),
// because nothing in the product moves the home yet: the import that will
// calls the catalog primary's setHomeTableGroupTx inside its own catalog
// write. It returns the name of the home the catalog primary then serves and
// the routing_version the write committed at.
func writeHomeTableGroup(ctx context.Context, t *testing.T, s *ShardSetup, tablegroupID int64) (string, int64) {
	t.Helper()
	version, err := s.catalogTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			"UPDATE multigres.catalog_state SET home_tablegroup_id = nullif($1::bigint, 0)", tablegroupID)
		return mterrors.Wrap(err, "set the home tablegroup")
	})
	require.NoError(t, err)
	return s.requireCatalogSnapshot(ctx, t, version).Home().Name(), version
}

// setHomeTableGroup is writeHomeTableGroup, and then waits until the gateway
// has installed the result.
func setHomeTableGroup(t *testing.T, s *ShardSetup, tablegroupID int64) string {
	t.Helper()
	home, version := writeHomeTableGroup(t.Context(), t, s, tablegroupID)
	s.WaitForGatewayRoutingVersion(t, version)
	return home
}

// TestGatewayFollowsTheHomeTablegroup moves the database's home tablegroup
// from default to a second unsharded tablegroup and back. Both shards have
// the same tables and function, each saying which shard it is, so what a
// statement returns proves where it ran.
func TestGatewayFollowsTheHomeTablegroup(t *testing.T) {
	if testing.Short() {
		t.Skip("requires built binaries, etcd and PostgreSQL")
	}
	ctx := t.Context()
	s := getSharedSetup(t)

	managed := s.AddTableGroup(t, "tghome-managed")
	managedShard := managed.Shards[0]
	defaultGroup, ok := s.requireCatalogSnapshot(ctx, t, 0).TableGroupByName(constants.DefaultTableGroup)
	require.True(t, ok)

	// On each shard: a table the catalog does not place, a table it places in
	// default, and a function, so that a statement naming no table at all
	// also says where it ran.
	tables := []string{"tghome_unplaced", "tghome_in_default"}
	defaultAdmin := s.ConnectPrimaryAdmin(t)
	managedDB := managedShard.PrimaryDB(t)
	execDefault := func(stmt string) error { _, err := defaultAdmin.Exec(context.Background(), stmt); return err }
	execManaged := func(stmt string) error { _, err := managedDB.ExecContext(context.Background(), stmt); return err }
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
		stmt := fmt.Sprintf("CREATE FUNCTION public.tghome_served_by() RETURNS text LANGUAGE sql AS $$ SELECT '%s' $$", where)
		require.NoError(t, exec(stmt), "%s: %s", where, stmt)
	}
	t.Cleanup(func() {
		for _, exec := range []func(string) error{execDefault, execManaged} {
			for _, table := range tables {
				_ = exec("DROP TABLE IF EXISTS public." + table)
			}
			_ = exec("DROP FUNCTION IF EXISTS public.tghome_served_by()")
		}
	})
	seed("default", execDefault)
	seed("managed", execManaged)
	managedShard.WaitForReplicasCaughtUp(t)
	placeTables(t, s, map[string]int64{"tghome_in_default": defaultGroup.ID()})

	// Whatever the test does, the shared setup gets its home back. Registered
	// after placeTables, so it runs before the placement is removed.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), utils.ScaleTimeout(60*time.Second))
		defer cancel()
		home, _ := writeHomeTableGroup(ctx, t, s, 0)
		assert.Equal(t, constants.DefaultTableGroup, home)
	})

	connect := func(t *testing.T, mode pgx.QueryExecMode) *pgx.Conn {
		t.Helper()
		return connectGateway(t, s, mode)
	}
	// requireServedBy checks every kind of statement on conn: home is where
	// those that name no placed table must run.
	requireServedBy := func(t *testing.T, conn *pgx.Conn, home string) {
		t.Helper()
		assert.Equal(t, home, servedBy(t, conn, "SELECT served_by FROM tghome_unplaced WHERE id = $1", 1),
			"a table the catalog does not place is in the home tablegroup")
		assert.Equal(t, home, servedBy(t, conn, "SELECT public.tghome_served_by()"),
			"a statement that names no table goes to the home tablegroup")
		assert.Equal(t, "default", servedBy(t, conn, "SELECT served_by FROM tghome_in_default WHERE id = $1", 1),
			"a table placed in default is served by default")

		// The catalog is read on default, wherever the home is. Only default
		// has multigres.tablegroup, so a statement sent to the other shard
		// fails with undefined_table; on default it runs, or is refused for
		// the test user's lack of privilege.
		qctx := utils.WithTimeout(t, 30*time.Second)
		var n int
		err := conn.QueryRow(qctx, "SELECT count(*) FROM multigres.tablegroup").Scan(&n)
		if err != nil {
			var pgErr *pgconn.PgError
			require.True(t, errors.As(err, &pgErr), "%v", err)
			assert.Equal(t, mterrors.PgSSInsufficientPrivilege, pgErr.Code, "%s", pgErr.Message)
		}
	}

	modes := map[string]pgx.QueryExecMode{
		"simple protocol":             pgx.QueryExecModeSimpleProtocol,
		"extended protocol, unnamed":  pgx.QueryExecModeExec,
		"extended protocol, prepared": pgx.QueryExecModeCacheStatement,
	}
	// These connections live through both moves, so each statement they run
	// again was planned, and for the prepared mode cached, under the previous
	// home.
	longLived := map[string]*pgx.Conn{}
	for name, mode := range modes {
		longLived[name] = connect(t, mode)
		requireServedBy(t, longLived[name], "default")
	}

	require.Equal(t, managed.Name, setHomeTableGroup(t, s, managed.ID))
	for name, mode := range modes {
		t.Run("home moved, "+name, func(t *testing.T) {
			requireServedBy(t, longLived[name], "managed")
			// A login after the move works, and routes the same way.
			requireServedBy(t, connect(t, mode), "managed")
		})
	}

	// Session state lives on the home tablegroup, so the statements that act
	// on it, none of which names a table, must reach the home too.
	t.Run("home moved, session statements", func(t *testing.T) {
		conn := connect(t, pgx.QueryExecModeSimpleProtocol)
		qctx := utils.WithTimeout(t, 60*time.Second)
		exec := func(stmts ...string) {
			t.Helper()
			for _, stmt := range stmts {
				_, err := conn.Exec(qctx, stmt)
				require.NoError(t, err, stmt)
			}
		}
		requireFails := func(code, stmt string) {
			t.Helper()
			_, err := conn.Exec(qctx, stmt)
			_ = requireSQLState(t, err, code)
		}

		// A WITH HOLD cursor is pinned on the home's shard, where CLOSE and
		// CLOSE ALL must find it.
		for _, closeStmt := range []string{"CLOSE tghome_c", "CLOSE ALL"} {
			exec("BEGIN", "DECLARE tghome_c CURSOR WITH HOLD FOR SELECT public.tghome_served_by()", "COMMIT")
			assert.Equal(t, "managed", servedBy(t, conn, "FETCH NEXT FROM tghome_c"))
			exec(closeStmt)
			requireFails("34000", "FETCH NEXT FROM tghome_c") // invalid_cursor_name
		}

		// A statement that names no table opens a deferred transaction on the
		// home, so the unplaced table read after it is in the same
		// transaction.
		for _, first := range []string{"SET LOCAL work_mem = '1234kB'", "SAVEPOINT tghome_s", "SHOW work_mem"} {
			exec("BEGIN", first)
			assert.Equal(t, "managed", servedBy(t, conn, "SELECT served_by FROM tghome_unplaced WHERE id = 1"), first)
			exec("ROLLBACK")
		}
		exec("BEGIN", "SET LOCAL work_mem = '1234kB'")
		assert.Equal(t, "1234kB", servedBy(t, conn, "SHOW work_mem"), "SET LOCAL and SHOW ran in the same transaction")
		exec("ROLLBACK")

		// A session SET is validated on the home and survives there.
		exec("SET work_mem = '2345kB'")
		assert.Equal(t, "2345kB", servedBy(t, conn, "SHOW work_mem"))
		assert.Equal(t, "2345kB", servedBy(t, conn, "SELECT current_setting('work_mem') FROM tghome_unplaced WHERE id = 1"))
		exec("RESET work_mem")

		// A transaction on the home cannot be prepared: prepared transactions
		// are concluded on default. The refusal ends the transaction, as a
		// failed PREPARE TRANSACTION does in PostgreSQL.
		exec("BEGIN", "UPDATE tghome_unplaced SET served_by = 'changed' WHERE id = 1")
		requireFails(mterrors.PgSSFeatureNotSupported, "PREPARE TRANSACTION 'tghome_gid'")
		assert.Equal(t, "managed", servedBy(t, conn, "SELECT served_by FROM tghome_unplaced WHERE id = 1"),
			"the refused PREPARE TRANSACTION rolled the transaction back and left the session idle")

		// A temporary table is created on the home, where DISCARD TEMP drops
		// it.
		exec("CREATE TEMP TABLE tghome_scratch (v text)", "INSERT INTO tghome_scratch VALUES ('kept')")
		assert.Equal(t, "kept", servedBy(t, conn, "SELECT v FROM tghome_scratch"))
		exec("DISCARD TEMP")
		requireFails(mterrors.PgSSUndefinedTable, "SELECT v FROM tghome_scratch")
	})

	require.Equal(t, constants.DefaultTableGroup, setHomeTableGroup(t, s, 0))
	for name, mode := range modes {
		t.Run("home moved back, "+name, func(t *testing.T) {
			requireServedBy(t, longLived[name], "default")
			requireServedBy(t, connect(t, mode), "default")
		})
	}
}
