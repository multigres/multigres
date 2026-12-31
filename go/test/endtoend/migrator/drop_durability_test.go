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
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/pgprotocol/client"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestDropWithoutStandbysLeavesTheSourceAlone checks that the coordinator does
// not change the source on a migration state its standbys do not hold.
//
// A migration is EXPORTING: the source subscribes to the target and its app
// role has lost CONNECT. The standbys are stopped, and a graceful drop fails.
// Should its COMPLETING commit be visible on the primary, through a cancelled
// wait for the standbys, a reconcile tick that acted on it would drop the
// source's reverse subscription and give CONNECT back. A failover then brings
// the migration back as EXPORTING on a source that is no longer fenced. So the
// source must keep both past a tick, and the new leader must find the
// migration EXPORTING on a source that still matches it.
//
// No multiorch runs until the failover, so nothing fails the primary over
// while the standbys are down.
func TestDropWithoutStandbysLeavesTheSourceAlone(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Multigres Migrator drop durability e2e in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("no postgres binaries")
	}
	ctx := t.Context()

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithMultipoolerExtraArgs("--enable-slot-based-replication=true"),
	)
	defer cleanup()
	primary := setup.GetPrimary(t)
	shardsetup.WaitForManagerReady(t, primary.Multipooler)
	targetDB := waitForPrimaryDB(t, ctx, setup)

	srcPort := startStandaloneSource(t)
	seedSource(t, ctx, srcPort)
	// The app role gets CONNECT only through PUBLIC, so the cutover's revoke
	// fences it, and the drop's restore gives it back.
	const appRole = "appwriter"
	sc := dialSource(t, ctx, srcPort)
	_, err := sc.Query(ctx, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD 'apppass'", appRole))
	require.NoError(t, err)
	_ = sc.Close()

	mt, mtClose := migrationClient(t, primary)
	defer mtClose()
	createResp, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{
			Target:         &clustermetadatapb.ShardRef{Database: targetDB},
			ConnectionName: createTestConnection(t, ctx, mt, sourceDSN(srcPort)),
			Objects:        objs("public.orders"),
		},
		QuiesceRoles: []string{appRole},
	})
	require.NoError(t, err)
	id := createResp.GetMigration().GetId()
	_, err = mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{Ref: idRef(id), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_IMPORT})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		resp, err := mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
		return err == nil && resp.GetStatus().GetCaughtUp()
	}, utils.ScaleTimeout(60*time.Second), 500*time.Millisecond, "IMPORT must catch up")
	_, err = mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{Ref: idRef(id), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_EXPORT})
	require.NoError(t, err)
	requireSourceExporting(t, ctx, srcPort, id, appRole, "after the cutover")

	// Every standby holds everything the primary has before any is stopped, so
	// the failover below cannot pick one that holds less.
	tc := targetConn(t, ctx, primary, targetDB)
	defer tc.Close()
	// The source's reverse subscription streams from the primary too, so only
	// the standbys are counted.
	reached := queryValue(t, ctx, tc, "SELECT pg_current_wal_lsn()::text")
	caughtUp := fmt.Sprintf(`SELECT count(*) FROM pg_stat_replication
		WHERE application_name <> 'mt_sub_%d' AND state = 'streaming' AND flush_lsn >= '%s' AND replay_lsn >= '%s'`, id, reached, reached)
	require.Eventually(t, func() bool {
		res, err := tc.Query(ctx, caughtUp)
		return err == nil && len(res) == 1 && len(res[0].Rows) == 1 &&
			string(res[0].Rows[0].Values[0]) == strconv.Itoa(len(setup.GetStandbys()))
	}, utils.ScaleTimeout(60*time.Second), 200*time.Millisecond, "the standbys never caught up with the primary")
	var resume []func()
	for _, standby := range setup.GetStandbys() {
		resume = append(resume, setup.StopPostgres(t, standby.Name, "fast"))
	}
	resumeStandbys := func() {
		for _, r := range resume {
			r()
		}
		resume = nil
	}
	defer resumeStandbys()

	// The graceful drop fails: nothing it could commit is acknowledged.
	dropCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	_, dropErr := mt.DropMigration(dropCtx, &migratorpb.DropMigrationRequest{Ref: idRef(id)})
	cancel()
	require.Error(t, dropErr, "a drop the standbys cannot hold must fail")
	t.Logf("DropMigration returned: %v", dropErr)

	// A commit of the drop that still waits for the standbys becomes visible on
	// the primary, as it does when its wait is cancelled.
	cancelled := queryValue(t, ctx, tc, "SELECT count(pg_cancel_backend(pid)) FROM pg_stat_activity WHERE wait_event = 'SyncRep'")
	t.Logf("commits made visible without the standbys: %s", cancelled)
	t.Logf("migration phase on the primary: %s",
		queryValue(t, ctx, tc, fmt.Sprintf("SELECT coalesce((SELECT migration_phase::text FROM multigres.migration WHERE migration_id = %d), 'none')", id)))

	// Past two reconcile ticks the source is still fenced and subscribed.
	time.Sleep(25 * time.Second)
	requireSourceExporting(t, ctx, srcPort, id, appRole, "past a reconcile tick without the standbys")

	// The primary goes away; one of the standbys is made leader.
	oldPrimary := setup.PrimaryName
	restartOldPrimary := setup.StopPostgres(t, oldPrimary, "immediate")
	defer restartOldPrimary()
	resumeStandbys()
	setup.StartMultiorchs(ctx, t)
	newPrimaryName := shardsetup.WaitForNewPrimary(t, setup, oldPrimary, utils.ScaleTimeout(120*time.Second))
	newPrimary := setup.GetMultipoolerInstance(newPrimaryName)
	require.NotNil(t, newPrimary)
	shardsetup.WaitForManagerReady(t, newPrimary.Multipooler)

	mt2, mt2Close := migrationClient(t, newPrimary)
	defer mt2Close()
	var phase migratorpb.MigrationPhase
	require.Eventually(t, func() bool {
		resp, err := mt2.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
		if err != nil {
			t.Logf("waiting for the migration on the new primary: %v", err)
			return false
		}
		phase = resp.GetStatus().GetPhase()
		return true
	}, utils.ScaleTimeout(60*time.Second), 500*time.Millisecond, "the migration must be visible on the new primary")
	require.Equal(t, migratorpb.MigrationPhase_MIGRATION_PHASE_EXPORTING, phase)

	// Past a reconcile tick of the new primary the source still matches it.
	time.Sleep(15 * time.Second)
	resp, err := mt2.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
	require.NoError(t, err)
	t.Logf("on the new primary: phase=%s last_error=%q reverse_link_error=%q", resp.GetStatus().GetPhase(),
		resp.GetStatus().GetLastError(), resp.GetStatus().GetReverseLinkError())
	require.Equal(t, migratorpb.MigrationPhase_MIGRATION_PHASE_EXPORTING, resp.GetStatus().GetPhase())
	requireSourceExporting(t, ctx, srcPort, id, appRole, "on the new leader")

	assert.Equal(t, codes.Unavailable, status.Code(dropErr), "the drop is refused before it changes anything")
}

// requireSourceExporting checks that the source is as an EXPORTING migration
// leaves it: it subscribes to the target, and the app role cannot connect.
func requireSourceExporting(t *testing.T, ctx context.Context, srcPort int, id int64, appRole, when string) {
	t.Helper()
	// The cutover ends every client session on the source, so each check opens
	// its own.
	sc := dialSource(t, ctx, srcPort)
	defer sc.Close()
	subs := queryValue(t, ctx, sc, fmt.Sprintf("SELECT count(*) FROM pg_subscription WHERE subname = 'mt_sub_%d'", id))
	assert.Equal(t, "1", subs, "%s: the source must keep its reverse subscription", when)
	connect := queryValue(t, ctx, sc, fmt.Sprintf("SELECT has_database_privilege('%s', 'postgres', 'CONNECT')::text", appRole))
	assert.Equal(t, "false", connect, "%s: the app role must stay fenced", when)
	if t.Failed() {
		t.FailNow()
	}
}

// queryValue returns the single value a query returns.
func queryValue(t *testing.T, ctx context.Context, conn *client.Conn, query string) string {
	t.Helper()
	res, err := conn.Query(ctx, query)
	require.NoError(t, err, query)
	require.Len(t, res, 1, query)
	require.Len(t, res[0].Rows, 1, query)
	return string(res[0].Rows[0].Values[0])
}
