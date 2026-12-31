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

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	multipoolerservicepb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestImportFence follows the admission fence of the default tablegroup, the
// target, across the full workflow from the design document: the target takes
// no application work until it is activated (switched to EXPORT), and going
// back to IMPORT closes it again. The pooler itself keeps serving throughout,
// so logins still work.
//
//	CREATED (migration exists) -> fenced (FENCING, or FENCED)
//	IMPORTING -> FENCED
//	activate (EXPORT) -> no fence
//	deactivate (IMPORT) -> FENCED
//	drop -> no fence (standalone)
//
// The source is fenced the other way round, and the home and the tables move
// with each switch.
func TestImportFence(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Multigres Migrator import-fence e2e in short mode")
	}
	if !utils.HasPostgreSQLBinaries() {
		t.Skip("PostgreSQL client/server binaries not on PATH")
	}
	ctx := t.Context()

	setup, cleanup := shardsetup.NewIsolated(
		t,
		shardsetup.WithMultipoolerCount(2),
		// EXPORT makes the Multigres target the logical publisher, which needs
		// slot-based replication (matching targetConnInfo's guardrail).
		shardsetup.WithMultipoolerExtraArgs("--enable-slot-based-replication=true"),
	)
	defer cleanup()
	primary := setup.GetPrimary(t)
	shardsetup.WaitForManagerReady(t, primary.Multipooler)
	targetDB := waitForPrimaryDB(t, ctx, setup)
	grpcPort := primary.Multipooler.GrpcPort

	// Baseline: with no migration, the shard serves.
	requireServingStatus(t, ctx, grpcPort, clustermetadatapb.PoolerServingStatus_SERVING,
		"shard should serve before any migration")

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
	admin := setup.ConnectPrimaryAdmin(t)
	// requireSide checks the fences and the home: the side that serves is
	// the home, holds the tables, and has no fence.
	requireSide := func(serving, msg string) {
		t.Helper()
		fenced := srcTG
		if serving == srcTG {
			fenced = "default"
		}
		require.Equal(t, serving, homeTableGroup(t, ctx, admin), msg+": the home")
		require.Contains(t, tablegroupMembers(t, ctx, admin, serving), "public.orders", msg+": the tables")
		require.Empty(t, tablegroupFence(t, setup, serving), msg+": the serving side's fence")
		require.Equal(t, "FENCED", tablegroupFence(t, setup, fenced), msg+": the other side's fence")
	}

	// As soon as a migration exists on the shard — even CREATED, before it is
	// started — the target is fenced, so clients cannot change the database
	// while a migration is staged against it.
	require.NotEmpty(t, targetFence(t, setup), "a CREATED migration must fence the target")

	_, err = mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{Ref: idRef(id), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_IMPORT})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		resp, err := mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
		return err == nil && resp.GetStatus().GetCaughtUp()
	}, 60*time.Second, 500*time.Millisecond, "IMPORT must catch up")

	// IMPORTING: the target stays fenced, even once caught up.
	requireTargetFence(t, setup, "FENCED", "an IMPORTING target must stay fenced even when caught up")
	requireServingStatus(t, ctx, grpcPort, clustermetadatapb.PoolerServingStatus_SERVING,
		"the fence leaves the pooler serving")

	// activate -> EXPORTING: the target goes live.
	_, err = mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{Ref: idRef(id), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_EXPORT})
	require.NoError(t, err)
	requireTargetFence(t, setup, "", "activate (EXPORT) must lift the fence")
	requireSide("default", "after PHASE EXPORT")

	// deactivate -> IMPORTING: fenced again.
	_, err = mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{Ref: idRef(id), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_IMPORT})
	require.NoError(t, err)
	requireTargetFence(t, setup, "FENCED", "deactivate (IMPORT) must fence the target again")
	requireSide(srcTG, "after PHASE IMPORT")

	// drop -> the migration is gone, so the fence is lifted and the shard serves as
	// a standalone shard. Force tears down immediately (skipping the caught-up/drain
	// barrier) — this test only cares that the fence is gone after the drop.
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(id), Force: true})
	require.NoError(t, err)
	requireTargetFence(t, setup, "", "the drop must lift the fence")
	require.Empty(t, tablegroupFence(t, setup, srcTG), "the drop leaves the source unfenced")
	require.Equal(t, srcTG, homeTableGroup(t, ctx, admin), "a cancelled import leaves its source the home")
}

// targetFence returns the state of the admission fence on the default
// tablegroup, the target of every import; empty when it has none.
func targetFence(t *testing.T, setup *shardsetup.ShardSetup) string {
	t.Helper()
	return tablegroupFence(t, setup, "default")
}

// tablegroupFence returns the state of the admission fences on tablegroup;
// empty when it has none.
func tablegroupFence(t *testing.T, setup *shardsetup.ShardSetup, tablegroup string) string {
	t.Helper()
	var state string
	require.NoError(t, setup.ConnectPrimaryAdmin(t).QueryRow(t.Context(),
		`SELECT coalesce(string_agg(f.state, ','), '') FROM multigres.admission_fence f
JOIN multigres.tablegroup t USING (tablegroup_id) WHERE t.name = $1`, tablegroup).Scan(&state))
	return state
}

// requireTargetFence checks targetFence.
func requireTargetFence(t *testing.T, setup *shardsetup.ShardSetup, want, msg string) {
	t.Helper()
	require.Equal(t, want, targetFence(t, setup), msg)
}

// requireServingStatus polls the pooler's health stream until its advertised
// serving status equals want. The status follows the postgres monitor's tick,
// so allow a generous window.
func requireServingStatus(t *testing.T, ctx context.Context, grpcPort int, want clustermetadatapb.PoolerServingStatus, msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		got, ok := poolerServingStatus(ctx, grpcPort)
		if ok {
			t.Logf("pooler serving_status=%s want=%s", got, want)
		}
		return ok && got == want
	}, 30*time.Second, 500*time.Millisecond, msg)
}

// poolerServingStatus reads the current serving status from the pooler's health
// stream (StreamPoolerHealth sends the current state immediately on connect).
func poolerServingStatus(ctx context.Context, grpcPort int) (clustermetadatapb.PoolerServingStatus, bool) {
	conn, err := grpc.NewClient(
		"passthrough:///localhost:"+strconv.Itoa(grpcPort),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return 0, false
	}
	defer conn.Close()

	sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	stream, err := multipoolerservicepb.NewMultipoolerServiceClient(conn).
		StreamPoolerHealth(sctx, &multipoolerservicepb.StreamPoolerHealthRequest{})
	if err != nil {
		return 0, false
	}
	resp, err := stream.Recv()
	if err != nil {
		return 0, false
	}
	return resp.GetServingStatus(), true
}
