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
	"strconv"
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

// TestImportServesTheSourceThroughTheGateway checks what a client of the
// gateway sees of an import: from CREATE MIGRATION the source serves every
// statement of every session, opened before the import or during it, while the
// default tablegroup, fenced, copies it. The source keeps serving once the
// import is cancelled, with role changes still refused, until the source's
// tablegroup is dropped: then the default tablegroup serves. The system
// identifier says which PostgreSQL ran a statement.
func TestImportServesTheSourceThroughTheGateway(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Multigres Migrator e2e in short mode")
	}
	if !utils.HasPostgreSQLBinaries() {
		t.Skip("PostgreSQL client/server binaries not on PATH")
	}
	ctx := t.Context()

	setup, cleanup := shardsetup.NewIsolated(t, shardsetup.WithMultipoolerCount(2), shardsetup.WithMultigateway())
	defer cleanup()
	primary := setup.GetPrimary(t)
	shardsetup.WaitForManagerReady(t, primary.Multipooler)
	targetDB := waitForPrimaryDB(t, ctx, setup)
	setup.WaitForMultigatewayQueryServing(t)

	srcPort := startStandaloneSource(t)
	seedSource(t, ctx, srcPort)
	mt, mtClose := migrationClient(t, primary)
	defer mtClose()
	source := createTestSource(t, ctx, setup, mt, sourceDSN(srcPort))

	src, err := pgx.Connect(ctx, sourceDSN(srcPort))
	require.NoError(t, err)
	defer func() { _ = src.Close(context.Background()) }()
	admin := setup.ConnectPrimaryAdmin(t)
	const systemID = "SELECT system_identifier::text FROM pg_control_system()"
	text := func(conn *pgx.Conn, query string) string {
		t.Helper()
		var v string
		require.NoError(t, conn.QueryRow(utils.WithTimeout(t, 30*time.Second), query).Scan(&v), query)
		return v
	}
	sourceID, defaultID := text(src, systemID), text(admin, systemID)
	require.NotEqual(t, sourceID, defaultID)

	login := func() *pgx.Conn {
		t.Helper()
		conn, err := pgx.Connect(ctx, shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
		require.NoError(t, err, "log in through the gateway")
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}
	create := func() (*migratorpb.CreateMigrationResponse, error) {
		return mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
			Migration: &migratorpb.MigrationRecord{Target: importTarget(targetDB), SourceTablegroup: source, Objects: sel("*")},
		})
	}
	waitForGateway := func() {
		t.Helper()
		setup.WaitForGatewayRoutingVersion(t, routingVersion(t, ctx, admin))
	}

	gw, fresh := login(), login()
	require.Equal(t, defaultID, text(gw, systemID), "default serves before the import")

	// A table of the default tablegroup's own could not be reached while the
	// source serves, so it refuses the import, and the home stays.
	_, err = admin.Exec(ctx, "CREATE SCHEMA kept; CREATE TABLE kept.notes (id int)")
	require.NoError(t, err)
	_, err = create()
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	var diag *mterrors.PgDiagnostic
	require.ErrorAs(t, mterrors.FromGRPC(err), &diag)
	require.Equal(t, "the default tablegroup already has tables", diag.Message)
	require.Contains(t, diag.Detail, "Tables: kept.notes.")
	require.Equal(t, defaultID, text(gw, systemID), "a refused import leaves the home")
	require.Empty(t, targetFence(t, setup), "a refused import fences nothing")
	_, err = admin.Exec(ctx, "DROP SCHEMA kept CASCADE")
	require.NoError(t, err)

	created, err := create()
	require.NoError(t, err)
	id := created.GetMigration().GetId()
	waitForGateway()

	require.NotEmpty(t, targetFence(t, setup), "the import fences the default tablegroup")

	// Two sessions open since before the import, and one that logs in during it.
	for name, conn := range map[string]*pgx.Conn{"used session": gw, "fresh session": fresh, "new session": login()} {
		require.Equal(t, sourceID, text(conn, systemID), "%s: the source serves", name)
		_, err = conn.Exec(ctx, "SET statement_timeout = '25s'")
		require.NoError(t, err, name)
		require.Equal(t, "25s", text(conn, "SHOW statement_timeout"), name)
		tx, err := conn.Begin(ctx)
		require.NoError(t, err, name)
		_, err = tx.Exec(ctx, "INSERT INTO orders (v) VALUES ('gateway')")
		require.NoError(t, err, name)
		require.NoError(t, tx.Commit(ctx), name)
	}
	require.Equal(t, "6", text(src, "SELECT count(*)::text FROM public.orders"), "writes through the gateway reach the source")

	// The copy runs while the source serves, and carries what the gateway
	// writes meanwhile.
	started, err := mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{
		Ref: idRef(id), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_IMPORT,
	})
	require.NoError(t, err, "last_error=%s", started.GetStatus().GetLastError())
	require.Equal(t, "FENCED", targetFence(t, setup), "the copy starts once the default tablegroup is fenced")
	_, err = gw.Exec(ctx, "INSERT INTO orders (v) VALUES ('during the copy')")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var n int
		return admin.QueryRow(ctx, "SELECT count(*) FROM public.orders").Scan(&n) == nil && n == 7
	}, 60*time.Second, 250*time.Millisecond, "the default tablegroup receives every row")
	require.Equal(t, sourceID, text(gw, systemID), "the source still serves")
	require.Equal(t, sourceID, text(login(), systemID), "a session opened during the copy reaches the source")
	require.NotEmpty(t, text(gw, "SELECT migration_phase FROM multigres.stat_migration WHERE migration_id = "+strconv.FormatInt(id, 10)),
		"the fence does not keep the migration's status from the gateway")

	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(id), Force: true})
	require.NoError(t, err)
	waitForGateway()
	require.Empty(t, targetFence(t, setup), "cancelling lifts the fence")
	require.Equal(t, sourceID, text(gw, systemID), "the source still serves once the import is cancelled")
	require.Equal(t, sourceID, text(login(), systemID), "a new session too")

	// Schema changes reach the source again. A role change would too, but
	// logins are checked on the default tablegroup, so it is refused.
	_, err = gw.Exec(ctx, "CREATE TABLE public.after_cancel (id int)")
	require.NoError(t, err)
	require.Equal(t, "true", text(src, "SELECT (to_regclass('public.after_cancel') IS NOT NULL)::text"))
	_, err = gw.Exec(ctx, "CREATE ROLE after_cancel")
	require.ErrorContains(t, err, "role changes are not allowed while tablegroup")

	// Dropping the source makes the default tablegroup the home.
	pc := setup.NewPrimaryClient(t)
	defer pc.Close()
	_, err = pc.Manager.AlterForeignTableGroupTables(ctx, &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{
		Name:      source,
		Action:    multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_DROP,
		AllTables: true,
	})
	require.NoError(t, err)
	waitForGateway()
	require.Equal(t, sourceID, text(gw, systemID), "the source serves without registered tables")
	_, err = pc.Manager.DropForeignTableGroup(ctx, &multipoolermanagerdatapb.DropForeignTableGroupRequest{Name: source})
	require.NoError(t, err)
	waitForGateway()
	require.Equal(t, defaultID, text(gw, systemID), "default serves once the source is dropped")
	require.Equal(t, defaultID, text(login(), systemID), "a new session too")
	_, err = gw.Exec(ctx, "CREATE ROLE after_cancel")
	require.NoError(t, err, "role changes are allowed again")
}
