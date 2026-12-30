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
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestDropOfImportingMigration covers DROP MIGRATION of an import that is not
// on its target: before the first switch, and after a switch to the target
// and back. A graceful drop would complete the import, which only an import
// on its target can do, so it is refused; DROP ... FORCE cancels the import.
// The cancellation ends the import's operation failed, lifts its fences,
// tears down the import link, and leaves the source the home, with the tables.
func TestDropOfImportingMigration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Multigres Migrator drop e2e in short mode")
	}
	if !utils.HasPostgreSQLBinaries() {
		t.Skip("PostgreSQL client/server binaries not on PATH")
	}
	ctx := t.Context()

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithMultipoolerExtraArgs("--enable-slot-based-replication=true"),
	)
	defer cleanup()
	primary := setup.GetPrimary(t)
	shardsetup.WaitForManagerReady(t, primary.Multipooler)
	targetDB := waitForPrimaryDB(t, ctx, setup)
	grpcPort := primary.Multipooler.GrpcPort

	srcPort := startStandaloneSource(t)
	seedSource(t, ctx, srcPort)

	mt, mtClose := migrationClient(t, primary)
	defer mtClose()
	srcTG := createTestSource(t, ctx, setup, mt, sourceDSN(srcPort))

	createResp, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{
			Target:           importTarget(targetDB),
			SourceTablegroup: srcTG,
			Objects:          sel("*"),
		},
	})
	require.NoError(t, err)
	id := createResp.GetMigration().GetId()

	setDirection := func(dir migratorpb.MigrationDirection) {
		t.Helper()
		_, err := mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{Ref: idRef(id), Direction: dir})
		require.NoError(t, err)
	}
	requireGracefulRefused := func(msg string) {
		t.Helper()
		_, err := mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(id)})
		require.Error(t, err, msg)
		require.Contains(t, err.Error(), "has not switched to its target", msg)
		_, err = mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
		require.NoError(t, err, "a refused drop keeps the migration")
	}

	setDirection(migratorpb.MigrationDirection_MIGRATION_DIRECTION_IMPORT)
	require.Eventually(t, func() bool {
		resp, err := mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
		return err == nil && resp.GetStatus().GetCaughtUp()
	}, 60*time.Second, 500*time.Millisecond, "IMPORT must catch up")
	requireGracefulRefused("before the switch")

	setDirection(migratorpb.MigrationDirection_MIGRATION_DIRECTION_EXPORT)
	setDirection(migratorpb.MigrationDirection_MIGRATION_DIRECTION_IMPORT)
	require.Eventually(t, func() bool {
		resp, err := mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
		return err == nil && resp.GetStatus().GetCaughtUp()
	}, 60*time.Second, 500*time.Millisecond, "IMPORT must catch up after the switch back")
	requireGracefulRefused("after the switch back")
	requireTargetFence(t, setup, "FENCED", "an IMPORTING target is fenced")

	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(id), Force: true})
	require.NoError(t, err, "DROP ... FORCE cancels the import")

	_, err = mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
	require.Error(t, err, "the dropped migration must no longer resolve")
	admin := setup.ConnectPrimaryAdmin(t)
	var failed, fences int
	require.NoError(t, admin.QueryRow(ctx, `SELECT count(*) FILTER (WHERE state = 'failed') FROM multigres.operation WHERE kind = 'import'`).Scan(&failed))
	require.Equal(t, 1, failed, "the import's operation ends failed")
	require.NoError(t, admin.QueryRow(ctx, `SELECT count(*) FROM multigres.admission_fence`).Scan(&fences))
	require.Zero(t, fences, "a cancelled import leaves no fence")
	require.Equal(t, srcTG, homeTableGroup(t, ctx, admin), "the source stays the home")
	require.Contains(t, tablegroupMembers(t, ctx, admin, srcTG), "public.orders", "the tables stay in the source")
	requireServingStatus(t, ctx, grpcPort, clustermetadatapb.PoolerServingStatus_SERVING, "the shard serves")

	tc := targetConn(t, ctx, primary, targetDB)
	defer tc.Close()
	require.Eventually(t, func() bool {
		return scalarInt(t, ctx, tc,
			"SELECT count(*) FROM pg_subscription WHERE subname = 'mt_sub_"+strconv.FormatInt(id, 10)+"'") == 0
	}, 30*time.Second, 500*time.Millisecond, "the import link is torn down")
}
