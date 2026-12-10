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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestImportHappyPathAndDrop drives an IMPORT through the multipooler-hosted
// Migrator service: create -> start -> catch up -> stream -> drop, verifying
// rows land, streaming works, and teardown removes the subscription. An import
// cannot complete before it switches to its target, so the drop is a FORCE
// cancellation.
func TestImportHappyPathAndDrop(t *testing.T) {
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

	mt, mtClose := migrationClient(t, primary)
	defer mtClose()

	createResp, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{
			Target:           importTarget(targetDB),
			SourceTablegroup: createTestSource(t, ctx, setup, mt, sourceDSN(srcPort)),
			Objects:          sel("*"),
		},
	})
	require.NoError(t, err)
	id := createResp.GetMigration().GetId()
	require.NotEmpty(t, id)
	require.Equal(t, migratorpb.MigrationPhase_MIGRATION_PHASE_CREATED, createResp.GetStatus().GetPhase())

	startResp, err := mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{Ref: idRef(id), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_IMPORT})
	require.NoError(t, err, "start; last_error=%s", startResp.GetStatus().GetLastError())

	require.Eventually(t, func() bool {
		resp, err := mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
		if err != nil {
			return false
		}
		st := resp.GetStatus()
		t.Logf("phase=%s ready=%d/%d caught_up=%v err=%q",
			st.GetPhase(), st.GetReadyRelations(), st.GetTotalRelations(), st.GetCaughtUp(), st.GetLastError())
		return st.GetCaughtUp()
	}, 60*time.Second, 500*time.Millisecond, "migration must catch up")

	tc := targetConn(t, ctx, primary, targetDB)
	defer tc.Close()
	require.Eventually(t, func() bool {
		n, ok := countRows(t, ctx, tc, "public.orders")
		return ok && n == 3
	}, 30*time.Second, 500*time.Millisecond, "initial 3 rows must land on the target")

	// Ongoing streaming: a new row on the source reaches the target.
	sc := dialSource(t, ctx, srcPort)
	_, err = sc.Query(ctx, "INSERT INTO public.orders (v) VALUES ('d')")
	require.NoError(t, err)
	_ = sc.Close()
	require.Eventually(t, func() bool {
		n, ok := countRows(t, ctx, tc, "public.orders")
		return ok && n == 4
	}, 30*time.Second, 500*time.Millisecond, "streamed insert must reach the target")

	// An import completes by switching to its target first, which is still to
	// come, so it cannot be dropped gracefully yet. FORCE cancels it and tears
	// the link down.
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(id)})
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.Contains(t, err.Error(), "has not switched to its target")
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(id), Force: true})
	require.NoError(t, err)

	// The subscription must be gone on the target.
	require.Eventually(t, func() bool {
		res, err := tc.Query(ctx, "SELECT count(*) FROM pg_subscription WHERE subname = 'mt_sub_"+strconv.FormatInt(id, 10)+"'")
		if err != nil || len(res) == 0 || len(res[0].Rows) == 0 {
			return false
		}
		return string(res[0].Rows[0].Values[0]) == "0"
	}, 30*time.Second, 500*time.Millisecond, "subscription must be dropped")
}

// TestDropForceVsDefault verifies drop's guardrails: the default refuses a
// not-started migration, while --force removes it.
func TestDropForceVsDefault(t *testing.T) {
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

	mt, mtClose := migrationClient(t, primary)
	defer mtClose()

	createResp, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{
			Target:           importTarget(targetDB),
			SourceTablegroup: createTestSource(t, ctx, setup, mt, sourceDSN(srcPort)),
			Objects:          sel("*"),
		},
	})
	require.NoError(t, err)
	id := createResp.GetMigration().GetId()

	// Default drop on a CREATED (not started) migration is refused.
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(id)})
	require.Error(t, err)

	// --force removes it regardless of phase.
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(id), Force: true})
	require.NoError(t, err)

	// It is gone.
	_, err = mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
	require.Error(t, err)
	require.Equal(t, codes.NotFound, status.Code(err))
}
