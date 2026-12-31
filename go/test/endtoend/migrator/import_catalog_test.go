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

package migrator

import (
	"context"
	"strconv"
	"testing"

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

// importCatalogRow is what the catalog holds for an import operation.
type importCatalogRow struct {
	kind, state, lastError, migrationID, source string
}

func readImportCatalog(t *testing.T, ctx context.Context, admin *pgx.Conn, operationID string) importCatalogRow {
	t.Helper()
	var row importCatalogRow
	require.NoError(t, admin.QueryRow(ctx, `SELECT kind, state, coalesce(last_error, ''),
		request->>'migration_id', request->>'name'
		FROM multigres.operation WHERE operation_id = $1::uuid`, operationID).
		Scan(&row.kind, &row.state, &row.lastError, &row.migrationID, &row.source))
	return row
}

// tablegroupMembers returns the member tables of tablegroup, each
// "schema.table" with its catalog table id.
func tablegroupMembers(t *testing.T, ctx context.Context, admin *pgx.Conn, tablegroup string) map[string]int64 {
	t.Helper()
	rows, err := admin.Query(ctx, `SELECT t.schema_name || '.' || t.table_name, t.table_id
		FROM multigres.tablegroup_table t JOIN multigres.tablegroup g USING (tablegroup_id)
		WHERE g.name = $1`, tablegroup)
	require.NoError(t, err)
	members, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (struct {
		name string
		id   int64
	}, error,
	) {
		var m struct {
			name string
			id   int64
		}
		return m, row.Scan(&m.name, &m.id)
	})
	require.NoError(t, err)
	out := map[string]int64{}
	for _, m := range members {
		out[m.name] = m.id
	}
	return out
}

// homeTableGroup returns the name of the database's home tablegroup.
func homeTableGroup(t *testing.T, ctx context.Context, admin *pgx.Conn) string {
	t.Helper()
	var name string
	require.NoError(t, admin.QueryRow(ctx, `SELECT coalesce(g.name, 'default') FROM multigres.catalog_state s
		LEFT JOIN multigres.tablegroup g ON g.tablegroup_id = s.home_tablegroup_id`).Scan(&name))
	return name
}

func routingVersion(t *testing.T, ctx context.Context, admin *pgx.Conn) int64 {
	t.Helper()
	var v int64
	require.NoError(t, admin.QueryRow(ctx, `SELECT routing_version FROM multigres.catalog_state`).Scan(&v))
	return v
}

// TestImportCatalogOperation checks the catalog side of an import: the
// migration and its import operation are created together, and the tables
// stay members of the source; an import is refused what it cannot do yet,
// and tables that no longer match the external database; DROP ... FORCE
// cancels the operation with the migration, moves no table and leaves the
// source the home, from where it can be imported again; and the source is
// dropped only after ALTER FOREIGN TABLEGROUP ... DROP ALL TABLES deregisters
// its tables, which makes default the home.
func TestImportCatalogOperation(t *testing.T) {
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
	seedSource(t, ctx, srcPort)
	srcConn := dialSource(t, ctx, srcPort)
	defer srcConn.Close()
	for _, stmt := range []string{
		"CREATE TABLE public.items (id bigint PRIMARY KEY)",
		"CREATE TABLE public.extra (id bigint PRIMARY KEY)",
	} {
		_, err := srcConn.Query(ctx, stmt)
		require.NoError(t, err, stmt)
	}

	mt, mtClose := migrationClient(t, primary)
	defer mtClose()
	admin := setup.ConnectPrimaryAdmin(t)

	source := createTestSource(t, ctx, setup, mt, sourceDSN(srcPort))

	t.Run("refusals create nothing", func(t *testing.T) {
		before := routingVersion(t, ctx, admin)
		for _, tt := range []struct {
			source string
			code   codes.Code
		}{
			{"nope", codes.NotFound},         // undefined_object
			{"default", codes.Unimplemented}, // a managed tablegroup: feature_not_supported
			{"", codes.InvalidArgument},      // no source
		} {
			_, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
				Migration: &migratorpb.MigrationRecord{
					Target: importTarget(targetDB), SourceTablegroup: tt.source, Objects: sel("*"),
				},
			})
			require.Error(t, err, tt.source)
			require.Equal(t, tt.code, status.Code(err), "%s: %v", tt.source, err)
		}
		_, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
			Migration: &migratorpb.MigrationRecord{Target: importTarget(targetDB), ConnectionName: "src", Objects: sel("*")},
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "a connection is not a source: %v", err)
		_, err = mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
			Migration: &migratorpb.MigrationRecord{Target: importTarget(targetDB), SourceTablegroup: source, Objects: sel("public.orders")},
		})
		require.Equal(t, codes.Unimplemented, status.Code(err), "a migration takes all the tablegroup's tables: %v", err)

		list, err := mt.ListMigrations(ctx, &migratorpb.ListMigrationsRequest{})
		require.NoError(t, err)
		require.Empty(t, list.GetIds())
		require.Equal(t, before, routingVersion(t, ctx, admin), "nothing was written to the catalog")
	})

	createResp, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{
			Name: "v2_in", Target: importTarget(targetDB), SourceTablegroup: source, Objects: sel("*"),
		},
	})
	require.NoError(t, err)
	mig := createResp.GetMigration()
	require.Equal(t, source, mig.GetSourceTablegroup())
	require.NotEmpty(t, mig.GetConnectionName(), "the connection that serves the source is reported")
	opID := mig.GetOperationId()
	require.NotEmpty(t, opID)

	require.Equal(t, importCatalogRow{
		kind: "import", state: "preparing", migrationID: strconv.FormatInt(mig.GetId(), 10), source: source,
	}, readImportCatalog(t, ctx, admin, opID), "the operation is created with the migration")
	var stored string
	require.NoError(t, admin.QueryRow(ctx, `SELECT operation_id::text FROM multigres.migration WHERE migration_id = $1`, mig.GetId()).Scan(&stored))
	require.Equal(t, opID, stored, "the migration row names its operation")
	members := tablegroupMembers(t, ctx, admin, source)
	require.ElementsMatch(t, []string{"public.extra", "public.items", "public.orders"}, keys(members),
		"the tables stay members of the source until the cutover")
	require.Empty(t, tablegroupMembers(t, ctx, admin, "default"))
	require.Equal(t, source, homeTableGroup(t, ctx, admin), "the source serves while the import runs")
	var listed []string
	require.NoError(t, admin.QueryRow(ctx, `SELECT array_agg(schema_name || '.' || table_name ORDER BY 1)
		FROM multigres.migration_tables WHERE migration_id = $1`, mig.GetId()).Scan(&listed))
	require.ElementsMatch(t, keys(members), listed, "the migration stores the source's tables")

	// An import does not switch or complete yet.
	_, err = mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{
		Ref: nameRef("v2_in"), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_EXPORT,
	})
	require.Equal(t, codes.Unimplemented, status.Code(err), "%v", err)
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: nameRef("v2_in")})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.Equal(t, "preparing", readImportCatalog(t, ctx, admin, opID).state, "a refused drop keeps the operation")

	// FORCE cancels it: the row and the operation go together.
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: nameRef("v2_in"), Force: true})
	require.NoError(t, err)
	_, err = mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: nameRef("v2_in")})
	require.Equal(t, codes.NotFound, status.Code(err))
	got := readImportCatalog(t, ctx, admin, opID)
	require.Equal(t, "failed", got.state)
	require.NotEmpty(t, got.lastError)
	require.Equal(t, members, tablegroupMembers(t, ctx, admin, source), "cancelling moves no table")
	require.Equal(t, source, homeTableGroup(t, ctx, admin), "the source keeps serving")

	// The source can be imported again once the first import is cancelled.
	again, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{Target: importTarget(targetDB), SourceTablegroup: source, Objects: sel("*")},
	})
	require.NoError(t, err)
	require.NotEqual(t, opID, again.GetMigration().GetOperationId())
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(again.GetMigration().GetId()), Force: true})
	require.NoError(t, err)
	require.Equal(t, members, tablegroupMembers(t, ctx, admin, source))
	require.Equal(t, source, homeTableGroup(t, ctx, admin))

	// The tables must still match the external database: a table created or
	// dropped there since ADD TABLES IN SCHEMA refuses the import, naming it,
	// and the hint names the schemas to register again.
	_, err = srcConn.Query(ctx, "CREATE TABLE public.late (id bigint PRIMARY KEY)")
	require.NoError(t, err)
	before := routingVersion(t, ctx, admin)
	_, err = mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{Target: importTarget(targetDB), SourceTablegroup: source, Objects: sel("*")},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.ErrorContains(t, err, "no longer match its external database")
	var diag *mterrors.PgDiagnostic
	require.ErrorAs(t, mterrors.FromGRPC(err), &diag)
	require.Equal(t, "Not in the tablegroup: public.late.", diag.Detail)
	require.Contains(t, diag.Hint, "ADD TABLES IN SCHEMA public,")
	require.Equal(t, before, routingVersion(t, ctx, admin), "nothing was written to the catalog")
	require.Equal(t, members, tablegroupMembers(t, ctx, admin, source))
	_, err = srcConn.Query(ctx, "DROP TABLE public.late")
	require.NoError(t, err)

	// The source holds the tables, so it is dropped only once DROP ALL TABLES
	// deregisters them.
	pc := setup.NewPrimaryClient(t)
	defer pc.Close()
	_, err = pc.Manager.DropForeignTableGroup(ctx, &multipoolermanagerdatapb.DropForeignTableGroupRequest{Name: source})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	diag = nil
	require.ErrorAs(t, mterrors.FromGRPC(err), &diag)
	require.Contains(t, diag.Hint, "DROP ALL TABLES")
	require.Len(t, tablegroupMembers(t, ctx, admin, source), len(members))
	_, err = pc.Manager.AlterForeignTableGroupTables(ctx, &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{
		Name:      source,
		Action:    multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_DROP,
		AllTables: true,
	})
	require.NoError(t, err)
	require.Empty(t, tablegroupMembers(t, ctx, admin, source), "DROP ALL TABLES deregisters the source's tables")

	// A tablegroup without tables has nothing to import.
	_, err = mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{Target: importTarget(targetDB), SourceTablegroup: source, Objects: sel("*")},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.ErrorContains(t, err, "has no tables")
	_, err = pc.Manager.DropForeignTableGroup(ctx, &multipoolermanagerdatapb.DropForeignTableGroupRequest{Name: source})
	require.NoError(t, err)
	var state string
	require.NoError(t, admin.QueryRow(ctx, `SELECT state FROM multigres.tablegroup WHERE name = $1`, source).Scan(&state))
	require.Equal(t, "dropping", state)
	require.Equal(t, "default", homeTableGroup(t, ctx, admin), "dropping the home makes default the home")
}

func keys(m map[string]int64) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
