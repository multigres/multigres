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

package multipooler

import (
	"database/sql"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"

	migratorpb "github.com/multigres/multigres/go/pb/migrator"
)

// migrationUpgradeColumns are the multigres.migration columns that shards
// bootstrapped before the fence-and-quiesce change, or before migrations ran
// as operations, lack.
var migrationUpgradeColumns = []string{
	"owner_role", "quiesce_roles", "public_had_connect",
	"quiesce_applied", "quiesce_role_conn_limits", "quiesce_roles_had_connect",
	"operation_id", "source_tablegroup", "source_shard",
}

func migrationColumns(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query(`SELECT attname FROM pg_attribute
		WHERE attrelid = 'multigres.migration'::regclass AND attnum > 0 AND NOT attisdropped`)
	require.NoError(t, err)
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var c string
		require.NoError(t, rows.Scan(&c))
		cols = append(cols, c)
	}
	require.NoError(t, rows.Err())
	sort.Strings(cols)
	return cols
}

func countMigrationUpgradeColumns(cols []string) (present int) {
	for _, c := range migrationUpgradeColumns {
		if slices.Contains(cols, c) {
			present++
		}
	}
	return present
}

func listMigrations(t *testing.T, grpcPort int) error {
	t.Helper()
	conn, err := grpc.NewClient(fmt.Sprintf("localhost:%d", grpcPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	_, err = migratorpb.NewMigratorClient(conn).ListMigrations(utils.WithShortDeadline(t), &migratorpb.ListMigrationsRequest{})
	return err
}

// TestMigrationTable_UpgradeFromBeforeQuiesceColumns verifies that a shard whose
// multigres.migration predates the owner_role and quiesce_* columns gets them
// when the primary pooler next opens, so the migration store's queries stop
// failing with "column m.quiesce_roles does not exist", and that the upgrade
// replicates to the standby.
//
// Uses an isolated shard: it alters the multigres schema and restarts the
// primary pooler.
func TestMigrationTable_UpgradeFromBeforeQuiesceColumns(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t, shardsetup.WithMultipoolerCount(2))
	defer cleanup()

	primary := setup.GetPrimary(t)
	standbys := setup.GetStandbys()
	require.Len(t, standbys, 1)
	standby := standbys[0]

	primaryDB := connectToPostgresViaSocket(t,
		getPostgresSocketPath(primary.Pgctld.PoolerDir), primary.Pgctld.PgPort)
	defer primaryDB.Close()
	standbyDB := connectToPostgresViaSocket(t,
		getPostgresSocketPath(standby.Pgctld.PoolerDir), standby.Pgctld.PgPort)
	defer standbyDB.Close()

	ensureMigrationStoreSchema(t, primary.Multipooler.GrpcPort)
	require.Equal(t, len(migrationUpgradeColumns), countMigrationUpgradeColumns(migrationColumns(t, primaryDB)),
		"a fresh shard has every column")

	// Recreate the table as an older release created it.
	drops := make([]string, len(migrationUpgradeColumns))
	for i, c := range migrationUpgradeColumns {
		drops[i] = "DROP COLUMN " + c
	}
	_, err := primaryDB.Exec(`ALTER TABLE multigres.migration ` + strings.Join(drops, ", "))
	require.NoError(t, err, "recreate the table without the upgrade columns")
	forgetCatalogDefinition(t, primaryDB)
	require.Zero(t, countMigrationUpgradeColumns(migrationColumns(t, primaryDB)))

	// Reopening the primary pooler runs ensureSidecarSchemas, whose migration
	// store ensure adds the missing columns.
	restartMultipooler(t, primary)
	require.Eventually(t, func() bool {
		return countMigrationUpgradeColumns(migrationColumns(t, primaryDB)) == len(migrationUpgradeColumns)
	}, 30*time.Second, 200*time.Millisecond, "open should add the missing columns")
	require.NoError(t, listMigrations(t, primary.Multipooler.GrpcPort),
		"the migration store reads the upgraded table")

	require.Eventually(t, func() bool {
		return countMigrationUpgradeColumns(migrationColumns(t, standbyDB)) == len(migrationUpgradeColumns)
	}, 30*time.Second, 200*time.Millisecond, "standby should get the columns through replication")
}
