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

// Package Multigres Migrator holds end-to-end tests for the Multigres Migrator table-migration
// coordinator, which is hosted inside multipooler and serves the Migrator gRPC
// service on the shard primary. The tests drive that service directly.
package migrator

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/test/endtoend/pgbuilder"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
)

// sourcePassword is the standalone source's postgres password. It is the
// default tablegroup's, so the two can store the same SCRAM verifier for
// postgres (see matchLoginVerifiers).
const sourcePassword = shardsetup.TestPostgresPassword

// idRef and nameRef build a MigrationRef addressed by id or name, for the
// Start/Activate/Deactivate/Drop/GetMigration requests across this suite.
func idRef(id int64) *migratorpb.MigrationRef {
	return &migratorpb.MigrationRef{Ref: &migratorpb.MigrationRef_Id{Id: id}}
}

func nameRef(name string) *migratorpb.MigrationRef {
	return &migratorpb.MigrationRef{Ref: &migratorpb.MigrationRef_Name{Name: name}}
}

// sel converts flat markers ("*", "schema.*", "schema.table") into the single
// structured CreateMigrationRequest.objects selection, mirroring what the CLI
// and gateway send. The markers must agree on one form (a migration selects a
// table list, a schema list, or all — never a mix); mixing is a test bug, so
// sel panics rather than silently picking one.
func sel(markers ...string) *migratorpb.SelectionObject {
	var all bool
	var tables, schemas []string
	for _, m := range markers {
		switch {
		case m == "*":
			all = true
		case strings.HasSuffix(m, ".*"):
			schemas = append(schemas, strings.TrimSuffix(m, ".*"))
		default:
			tables = append(tables, m)
		}
	}
	kinds := 0
	for _, present := range []bool{all, len(tables) > 0, len(schemas) > 0} {
		if present {
			kinds++
		}
	}
	if kinds > 1 {
		panic("sel: markers mix '*', 'schema.*', and 'schema.table' forms, which a single migration can no longer combine")
	}
	switch {
	case all:
		return &migratorpb.SelectionObject{Object: &migratorpb.SelectionObject_All{All: true}}
	case len(tables) > 0:
		return &migratorpb.SelectionObject{Object: &migratorpb.SelectionObject_Table{
			Table: &migratorpb.TableSpec{QualifiedNames: tables},
		}}
	case len(schemas) > 0:
		return &migratorpb.SelectionObject{Object: &migratorpb.SelectionObject_Schema{
			Schema: &migratorpb.SchemaSpec{Schemata: schemas},
		}}
	default:
		return nil
	}
}

func TestMain(m *testing.M) {
	os.Exit(shardsetup.RunTestMain(m)) //nolint:forbidigo // TestMain is allowed to call os.Exit
}

// migrationClient dials the given pooler's Migrator gRPC service (insecure, as
// shardsetup runs). The returned close func releases the connection.
func migrationClient(t *testing.T, pooler *shardsetup.MultipoolerInstance) (migratorpb.MigratorClient, func()) {
	t.Helper()
	addr := fmt.Sprintf("localhost:%d", pooler.Multipooler.GrpcPort)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	return migratorpb.NewMigratorClient(conn), func() { _ = conn.Close() }
}

// waitForPrimaryDB waits for a pooler's routing_state to reach PRIMARY in topo
// and returns the target database name.
func waitForPrimaryDB(t *testing.T, ctx context.Context, setup *shardsetup.ShardSetup) string {
	t.Helper()
	var db string
	require.Eventually(t, func() bool {
		infos, err := setup.TopoServer.GetMultipoolersByCell(ctx, setup.CellName, &topoclient.GetMultipoolersByCellOptions{})
		if err != nil {
			return false
		}
		for _, info := range infos {
			if info.Multipooler.GetRoutingState().GetRole() == clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY {
				db = info.Multipooler.GetShardRef().GetDatabase()
				return true
			}
		}
		return false
	}, 30*time.Second, 250*time.Millisecond, "primary routing_state must reach topo")
	require.NotEmpty(t, db, "target database")
	return db
}

// targetConn opens a pgprotocol connection to a pooler's postgres.
func targetConn(t *testing.T, ctx context.Context, pooler *shardsetup.MultipoolerInstance, db string) *client.Conn {
	t.Helper()
	conn, err := client.Connect(ctx, ctx, &client.Config{
		Host:        "localhost",
		Port:        pooler.Pgctld.PgPort,
		User:        constants.DefaultPostgresUser,
		Password:    shardsetup.TestPostgresPassword,
		Database:    db,
		SSLMode:     client.SSLModeDisable,
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	return conn
}

// countRows returns the row count of a table via a pgprotocol connection.
func countRows(t *testing.T, ctx context.Context, conn *client.Conn, table string) (int, bool) {
	t.Helper()
	res, err := conn.Query(ctx, "SELECT count(*) FROM "+table)
	if err != nil || len(res) == 0 || len(res[0].Rows) == 0 {
		return 0, false
	}
	n, err := strconv.Atoi(string(res[0].Rows[0].Values[0]))
	if err != nil {
		return 0, false
	}
	return n, true
}

func requireSynchronousSubscription(t *testing.T, ctx context.Context, conn *client.Conn, id int64) {
	t.Helper()
	res, err := conn.Query(ctx, fmt.Sprintf("SELECT subsynccommit FROM pg_subscription WHERE subname = 'mt_sub_%d'", id))
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.Len(t, res[0].Rows, 1)
	require.Len(t, res[0].Rows[0].Values, 1)
	require.Equal(t, "on", string(res[0].Rows[0].Values[0]), "migration subscription must honor synchronous commit policy")
}

// startStandaloneSource launches a throwaway postgres with wal_level=logical
// on a free port, returning that port. Torn down via cleanup.
func startStandaloneSource(t *testing.T) int {
	t.Helper()
	server, err := pgbuilder.StartInstalledStandalone(t, t.Context(), sourcePassword, pgbuilder.StandaloneOptions{
		Settings: append(slices.Clone(pgbuilder.LogicalReplicationSettings),
			"log_line_prefix=%m [%p] %a %u ",
			"log_statement=mod",
			"log_connections=on",
			"log_disconnections=on",
			"log_replication_commands=on",
		),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Stop() })
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		logSourceLogTail(t, server.LogPath, sourceLogTailLines)
	})
	return server.Port
}

// sourceLogTailLines bounds how much of the standalone source's Postgres log a
// failing test prints; the log lives in t.TempDir and is gone afterwards.
const sourceLogTailLines = 400

// logSourceLogTail logs the last n lines of the source Postgres log.
func logSourceLogTail(t *testing.T, path string, n int) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Logf("source postgres log unreadable: %v", err)
		return
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	t.Logf("source postgres log (last %d lines):\n%s", len(lines), strings.Join(lines, "\n"))
}

// sourceDSN returns a libpq conninfo (scram) for the standalone source.
func sourceDSN(port int) string {
	return fmt.Sprintf("host=127.0.0.1 port=%d user=postgres password=%s dbname=postgres sslmode=disable", port, sourcePassword)
}

// createTestConnection stores dsn as a named Connection (every migration now
// requires one — see migration.Connection) and returns its name. The name is
// derived from the test name so parallel/sequential tests sharing one shard
// never collide; t.Name() includes slashes for subtests, which CREATE
// CONNECTION's grammar would reject as an identifier, so they are flattened.
// Idempotent (get-or-create): a test that needs more than one migration from
// the same source calls this once per migration, and each call after the
// first just reuses the connection already created under that name.
func createTestConnection(t *testing.T, ctx context.Context, mt migratorpb.MigratorClient, dsn string) string {
	t.Helper()
	name := "conn_" + strings.ReplaceAll(strings.ReplaceAll(t.Name(), "/", "_"), " ", "_")
	if _, err := mt.GetConnection(ctx, &migratorpb.GetConnectionRequest{
		Ref: &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Name{Name: name}},
	}); err == nil {
		return name
	}
	_, err := mt.CreateConnection(ctx, &migratorpb.CreateConnectionRequest{
		Connection: &migratorpb.Connection{Name: name, Dsn: dsn},
	})
	require.NoError(t, err)
	return name
}

// testSourceTableGroup is the foreign tablegroup each test imports from. Every
// test runs on its own cohort, so the name never collides.
const testSourceTableGroup = "v2"

// createTestSource wraps the source at dsn as the foreign tablegroup
// testSourceTableGroup, the way CREATE CONNECTION and CREATE FOREIGN TABLEGROUP
// do, serves it with an unmanaged pooler, registers the source's tables with
// ALTER FOREIGN TABLEGROUP ... ADD TABLES IN SCHEMA public, and returns its name, for a
// migration's source_tablegroup. A migration takes the tablegroup's tables, so
// a test seeds the source first. Idempotent, like createTestConnection: a test
// that creates more than one migration from its source calls it once per
// migration, and only the first call registers the tables.
func createTestSource(t *testing.T, ctx context.Context, setup *shardsetup.ShardSetup, mt migratorpb.MigratorClient, dsn string) string {
	t.Helper()
	connection := createTestConnection(t, ctx, mt, dsn)
	admin := setup.ConnectPrimaryAdmin(t)
	matchLoginVerifiers(t, ctx, admin, dsn)
	var exists bool
	require.NoError(t, admin.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM multigres.tablegroup WHERE name = $1)`, testSourceTableGroup).Scan(&exists))
	if !exists {
		setup.CreateServedForeignTableGroup(t, testSourceTableGroup, connection)
		pc := setup.NewPrimaryClient(t)
		defer pc.Close()
		_, err := pc.Manager.AlterForeignTableGroupTables(ctx, &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{
			Name:     testSourceTableGroup,
			Action:   multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_ADD,
			Schemata: []string{"public"},
		})
		require.NoError(t, err, "register the source's tables")
	}
	return testSourceTableGroup
}

// matchLoginVerifiers gives every login role on the source at dsn the same
// SCRAM verifier in the default tablegroup, which admin is connected to, as
// the platform does before CREATE MIGRATION. A role the default tablegroup
// lacks is created there with the source's verifier. postgres runs the
// cluster, so its default-tablegroup verifier is copied to the source
// instead; both are for sourcePassword.
func matchLoginVerifiers(t *testing.T, ctx context.Context, admin *pgx.Conn, dsn string) {
	t.Helper()
	src, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer func() { _ = src.Close(ctx) }()
	readVerifiers := func(conn *pgx.Conn) map[string]string {
		rows, err := conn.Query(ctx, `SELECT rolname::text, COALESCE(rolpassword, '') FROM pg_catalog.pg_authid WHERE rolcanlogin`)
		require.NoError(t, err)
		out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) ([2]string, error) {
			var r [2]string
			return r, row.Scan(&r[0], &r[1])
		})
		require.NoError(t, err)
		m := make(map[string]string, len(out))
		for _, r := range out {
			m[r[0]] = r[1]
		}
		return m
	}
	setPassword := func(conn *pgx.Conn, verb, role, verifier string) {
		_, err := conn.Exec(ctx, fmt.Sprintf("%s ROLE %s LOGIN PASSWORD '%s'", verb,
			pgx.Identifier{role}.Sanitize(), strings.ReplaceAll(verifier, "'", "''")))
		require.NoError(t, err, "%s ROLE %s", verb, role)
	}
	onTarget := readVerifiers(admin)
	for role, verifier := range readVerifiers(src) {
		switch existing, ok := onTarget[role]; {
		case role == constants.DefaultPostgresUser:
			setPassword(src, "ALTER", role, existing)
		case !ok:
			setPassword(admin, "CREATE", role, verifier)
		case existing != verifier:
			setPassword(admin, "ALTER", role, verifier)
		}
	}
}

// importTarget is the target of every migration: an import is into the default
// tablegroup, whose shard the migration takes from the catalog.
func importTarget(db string) *clustermetadatapb.ShardRef {
	return &clustermetadatapb.ShardRef{Database: db, TableGroup: constants.DefaultTableGroup}
}

// skipUntilImportsSwitch skips a test that switches a migration to EXPORT or
// completes it with a graceful DROP MIGRATION. Every migration is an import
// from a foreign tablegroup, and an import does not switch yet: until it
// does, the migrator refuses PHASE EXPORT and a graceful drop of an import.
func skipUntilImportsSwitch(t *testing.T) {
	t.Helper()
	t.Skip("an import does not switch to its target or complete yet; this test returns with the import's cutover")
}

// dialSource opens a pgprotocol connection to the standalone source.
func dialSource(t *testing.T, ctx context.Context, port int) *client.Conn {
	t.Helper()
	conn, err := client.Connect(ctx, ctx, &client.Config{
		Host:        "127.0.0.1",
		Port:        port,
		User:        "postgres",
		Password:    sourcePassword,
		Database:    "postgres",
		SSLMode:     client.SSLModeDisable,
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	return conn
}

// seedSource creates public.orders with a BY DEFAULT identity primary key (so
// its sequence is exercised by AdvanceSequences at teardown) and three rows.
func seedSource(t *testing.T, ctx context.Context, port int) {
	t.Helper()
	conn := dialSource(t, ctx, port)
	defer conn.Close()
	for _, stmt := range []string{
		"CREATE TABLE public.orders (id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v text)",
		"INSERT INTO public.orders (v) VALUES ('a'), ('b'), ('c')",
	} {
		_, err := conn.Query(ctx, stmt)
		require.NoError(t, err, "seed: %s", stmt)
	}
}
