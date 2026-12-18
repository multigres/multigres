// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package migrator

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/mterrors"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestImportCopiesWholeSchemas covers the schema copy of an import: each
// schema it copies must be absent on the target or empty there, and the roles
// and extensions it uses present; CREATE MIGRATION tries the copy and rolls it
// back; the copy creates the absent
// schemas with every object in them, and DROP MIGRATION ... FORCE drops those
// schemas again.
func TestImportCopiesWholeSchemas(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Multigres Migrator e2e in short mode")
	}
	if !utils.HasPostgreSQLBinaries() {
		t.Skip("PostgreSQL client/server binaries not on PATH")
	}
	ctx := t.Context()

	setup, cleanup := shardsetup.NewIsolated(t, shardsetup.WithMultipoolerCount(2))
	defer cleanup()
	primary := setup.GetPrimary(t)
	shardsetup.WaitForManagerReady(t, primary.Multipooler)
	targetDB := waitForPrimaryDB(t, ctx, setup)

	srcPort := startStandaloneSource(t)
	seedSource(t, ctx, srcPort) // public.orders, 3 rows
	src := dialSource(t, ctx, srcPort)
	defer src.Close()
	for _, stmt := range []string{
		"CREATE SCHEMA app",
		"COMMENT ON SCHEMA app IS 'the app'",
		"CREATE TYPE app.mood AS ENUM ('ok', 'sad')",
		"CREATE TABLE app.items (id bigint PRIMARY KEY, m app.mood NOT NULL)",
		"INSERT INTO app.items VALUES (1, 'ok'), (2, 'sad')",
		"CREATE FUNCTION app.twice(x int) RETURNS int LANGUAGE sql IMMUTABLE BEGIN ATOMIC SELECT x * 2; END",
		"CREATE VIEW app.sad AS SELECT id FROM app.items WHERE m = 'sad'",
	} {
		_, err := src.Query(ctx, stmt)
		require.NoError(t, err, stmt)
	}

	mt, mtClose := migrationClient(t, primary)
	defer mtClose()
	admin := setup.ConnectPrimaryAdmin(t)
	source := createTestSource(t, ctx, setup, mt, sourceDSN(srcPort))
	pc := setup.NewPrimaryClient(t)
	defer pc.Close()
	_, err := pc.Manager.AlterForeignTableGroupTables(ctx, &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{
		Name:     source,
		Action:   multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_ADD,
		Schemata: []string{"app"},
	})
	require.NoError(t, err)

	create := func() (*migratorpb.CreateMigrationResponse, error) {
		return mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
			Migration: &migratorpb.MigrationRecord{Target: importTarget(targetDB), SourceTablegroup: source, Objects: sel("*")},
		})
	}
	refused := func(err error) *mterrors.PgDiagnostic {
		t.Helper()
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
		var diag *mterrors.PgDiagnostic
		require.ErrorAs(t, mterrors.FromGRPC(err), &diag)
		list, err := mt.ListMigrations(ctx, &migratorpb.ListMigrationsRequest{})
		require.NoError(t, err)
		require.Empty(t, list.GetIds(), "a refused CREATE MIGRATION records nothing")
		return diag
	}
	exec := func(conn *pgx.Conn, sql string) {
		t.Helper()
		_, err := conn.Exec(ctx, sql)
		require.NoError(t, err, sql)
	}

	t.Run("a schema with objects on the target is refused", func(t *testing.T) {
		exec(admin, "CREATE TABLE public.orders (id bigint PRIMARY KEY, junk integer NOT NULL)")
		defer exec(admin, "DROP TABLE public.orders")
		_, err := create()
		diag := refused(err)
		require.Equal(t, "public holds table public.orders.", diag.Detail)
	})

	t.Run("roles and extensions missing on the target are refused", func(t *testing.T) {
		for _, stmt := range []string{
			"CREATE ROLE only_on_source",
			"GRANT SELECT ON app.items TO only_on_source",
			"CREATE EXTENSION citext SCHEMA public",
		} {
			_, err := src.Query(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		defer func() {
			for _, stmt := range []string{
				"DROP EXTENSION citext",
				"REVOKE SELECT ON app.items FROM only_on_source",
				"DROP ROLE only_on_source",
			} {
				_, err := src.Query(ctx, stmt)
				require.NoError(t, err, stmt)
			}
		}()
		_, err := create()
		diag := refused(err)
		require.Equal(t, mterrors.PgSSUndefinedObject, diag.Code)
		require.Equal(t, "Roles: only_on_source. Extensions: citext.", diag.Detail)
	})

	t.Run("an owner with more rights on the target is refused", func(t *testing.T) {
		for _, stmt := range []string{
			"CREATE ROLE app_owner",
			"CREATE FUNCTION app.owned() RETURNS int LANGUAGE sql RETURN 1",
			"ALTER FUNCTION app.owned() OWNER TO app_owner",
		} {
			_, err := src.Query(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		exec(admin, "CREATE ROLE app_owner SUPERUSER")
		defer func() {
			for _, stmt := range []string{"DROP FUNCTION app.owned()", "DROP ROLE app_owner"} {
				_, err := src.Query(ctx, stmt)
				require.NoError(t, err, stmt)
			}
			exec(admin, "DROP ROLE app_owner")
		}()
		_, err := create()
		diag := refused(err)
		require.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code)
		require.Equal(t, "app_owner has SUPERUSER in the default tablegroup and not on the source.", diag.Detail)
	})

	t.Run("a login role with another verifier on the target is refused", func(t *testing.T) {
		_, err := src.Query(ctx, "CREATE ROLE app_login LOGIN PASSWORD 'on-the-source'")
		require.NoError(t, err)
		exec(admin, "CREATE ROLE app_login LOGIN PASSWORD 'on-the-target'")
		defer func() {
			_, err := src.Query(ctx, "DROP ROLE app_login")
			require.NoError(t, err)
			exec(admin, "DROP ROLE app_login")
		}()
		_, err = create()
		diag := refused(err)
		require.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code)
		require.Equal(t, "A different SCRAM verifier in the default tablegroup: app_login.", diag.Detail)
	})

	t.Run("a reference outside the schemas needs the object on the target", func(t *testing.T) {
		for _, stmt := range []string{
			"CREATE SCHEMA auth",
			"CREATE TYPE auth.level AS ENUM ('member', 'admin')",
			"CREATE FUNCTION app.is_admin(l auth.level) RETURNS boolean LANGUAGE sql IMMUTABLE RETURN l = 'admin'",
		} {
			_, err := src.Query(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		defer func() {
			_, err := src.Query(ctx, "DROP SCHEMA auth CASCADE")
			require.NoError(t, err)
		}()
		_, err := create()
		diag := refused(err)
		require.Equal(t, "function app.is_admin(auth.level) references type auth.level.", diag.Detail)

		// With the type on the target, the import may go ahead.
		exec(admin, "CREATE SCHEMA auth")
		exec(admin, "CREATE TYPE auth.level AS ENUM ('member', 'admin')")
		defer exec(admin, "DROP SCHEMA auth CASCADE")
		resp, err := create()
		require.NoError(t, err)
		_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(resp.GetMigration().GetId()), Force: true})
		require.NoError(t, err)
	})

	t.Run("a dump the target cannot apply is refused, and rolled back", func(t *testing.T) {
		// A tablespace exists only where it was created: the index's
		// definition names one the target does not have.
		_, err := src.Query(ctx, "CREATE TABLESPACE only_on_source LOCATION '"+t.TempDir()+"'")
		require.NoError(t, err)
		_, err = src.Query(ctx, "CREATE INDEX items_m ON app.items (m) TABLESPACE only_on_source")
		require.NoError(t, err)
		defer func() {
			_, err := src.Query(ctx, "DROP INDEX app.items_m")
			require.NoError(t, err)
			_, err = src.Query(ctx, "DROP TABLESPACE only_on_source")
			require.NoError(t, err)
		}()
		_, err = create()
		diag := refused(err)
		require.Contains(t, diag.Message, "cannot create the definitions of the schemas")
		require.Equal(t, `22023: invalid value for parameter "default_tablespace": "only_on_source"`, diag.Detail)
		require.False(t, schemaExists(t, ctx, admin, "app"), "the trial run is rolled back")
	})

	t.Run("a table created on the source after CREATE MIGRATION fails the first PHASE IMPORT", func(t *testing.T) {
		resp, err := create()
		require.NoError(t, err)
		id := resp.GetMigration().GetId()
		_, err = src.Query(ctx, "CREATE TABLE app.late (id bigint PRIMARY KEY)")
		require.NoError(t, err)
		defer func() {
			_, err := src.Query(ctx, "DROP TABLE app.late")
			require.NoError(t, err)
		}()
		_, err = mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{
			Ref: idRef(id), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_IMPORT,
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
		var diag *mterrors.PgDiagnostic
		require.ErrorAs(t, mterrors.FromGRPC(err), &diag)
		require.Equal(t, "Not in the migration: app.late.", diag.Detail)
		require.Contains(t, diag.Hint, "DROP MIGRATION ... FORCE cancels it")
		require.False(t, schemaExists(t, ctx, admin, "app"), "nothing is copied")
		_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(id), Force: true})
		require.NoError(t, err)
	})

	// A slot the migration does not own is named in a notice, and left alone.
	_, err = src.Query(ctx, "SELECT pg_create_physical_replication_slot('standby_slot')")
	require.NoError(t, err)
	defer func() {
		_, err := src.Query(ctx, "SELECT pg_drop_replication_slot('standby_slot')")
		require.NoError(t, err)
	}()
	resp, err := create()
	require.NoError(t, err)
	require.Len(t, resp.GetNotices(), 1)
	require.Contains(t, resp.GetNotices()[0], "standby_slot (physical)")
	id := resp.GetMigration().GetId()
	start, err := mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{
		Ref: idRef(id), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_IMPORT,
	})
	require.NoError(t, err, "last_error=%s", start.GetStatus().GetLastError())
	require.Eventually(t, func() bool {
		got, err := mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
		if err != nil {
			return false
		}
		require.Empty(t, got.GetStatus().GetLastError())
		return got.GetStatus().GetCaughtUp()
	}, 60*time.Second, 500*time.Millisecond, "the import must catch up")

	var created []string
	require.NoError(t, admin.QueryRow(ctx,
		`SELECT array(SELECT jsonb_array_elements_text(created_schemas::jsonb)) FROM multigres.migration WHERE migration_id = $1`, id).Scan(&created))
	require.Equal(t, []string{"app"}, created, "the absent schema is recorded as created; public existed")

	var comment string
	var twice, items, sad, orders int
	require.NoError(t, admin.QueryRow(ctx, `SELECT obj_description('app'::regnamespace, 'pg_namespace'),
		app.twice(21), (SELECT count(*) FROM app.items), (SELECT count(*) FROM app.sad),
		(SELECT count(*) FROM public.orders)`).Scan(&comment, &twice, &items, &sad, &orders))
	require.Equal(t, "the app", comment, "the schema's own definition is copied")
	require.Equal(t, 42, twice, "functions are copied")
	require.Equal(t, 2, items, "rows stream into the copied tables")
	require.Equal(t, 1, sad, "views are copied")
	require.Equal(t, 3, orders)

	// FORCE drops the schemas the import created. A schema that existed is
	// left, with what the copy put in it.
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(id), Force: true})
	require.NoError(t, err)
	require.False(t, schemaExists(t, ctx, admin, "app"), "FORCE drops the schema the import created")
	require.True(t, schemaExists(t, ctx, admin, "public"))

	// The copy left public.orders, so the import is refused until public is
	// empty again; then it runs from the start.
	_, err = create()
	require.Equal(t, "public holds table public.orders.", refused(err).Detail)
	exec(admin, "DROP TABLE public.orders")
	resp, err = create()
	require.NoError(t, err)
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(resp.GetMigration().GetId()), Force: true})
	require.NoError(t, err)
}

func schemaExists(t *testing.T, ctx context.Context, conn *pgx.Conn, schema string) bool {
	t.Helper()
	var exists bool
	require.NoError(t, conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)`, schema).Scan(&exists))
	return exists
}
