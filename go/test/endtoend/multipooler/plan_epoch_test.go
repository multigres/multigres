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

package multipooler

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	querypb "github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// planEpochWindow is the gateway's --buffer-window, which bounds how long a
// statement refused with MTF03 waits for the gateway's snapshot to catch up.
const planEpochWindow = 10 * time.Second

// fenceRetriesServed is the gateway's count of refused statements (MTF02 or
// MTF03) that a retry then ran, 0 before the first.
func fenceRetriesServed(t *testing.T, port int) float64 {
	t.Helper()
	v, _ := utils.FindMetric(utils.ParseMetrics(utils.ScrapeMetrics(t, port)),
		"mg_executor_fence_wait_duration_seconds_count", map[string]string{"outcome": "served"})
	return v
}

// executeWithPlanEpoch runs query on the pooler at grpcPort with a target that
// claims planEpoch, in mode.
func executeWithPlanEpoch(t *testing.T, grpcPort int, mode querypb.Mode, planEpoch int64, query string) error {
	t.Helper()
	conn, err := grpc.NewClient(fmt.Sprintf("localhost:%d", grpcPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	_, err = multipoolerpb.NewMultipoolerServiceClient(conn).ExecuteQuery(t.Context(), &multipoolerpb.ExecuteQueryRequest{
		Query:    query,
		Target:   &querypb.Target{ShardRef: &clustermetadatapb.ShardRef{Database: routingE2EDatabase}, Mode: mode, PlanEpoch: planEpoch},
		CallerId: &mtrpcpb.CallerID{Principal: "test-user", Component: "endtoend-test"},
	})
	return mterrors.FromGRPC(err)
}

// TestPlanEpoch drives the plan_epoch check end to end. A plan_epoch change
// is written straight into multigres.catalog_state, as no production writer
// but a routing-rule write advances it yet, and the pooler is refreshed so it
// reads it. The catalog primary publishes such a direct write only at its
// next periodic catalog_state reread, and the gateway's own poll is off, so
// the gateway keeps planning under the old plan_epoch: its pooler refuses its
// next statement with MTF03, and the gateway fetches the newer snapshot,
// plans again and runs the statement, well within its window.
//
// Uses an isolated shard: it writes the catalog's versions directly.
func TestPlanEpoch(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase(routingE2EDatabase),
		shardsetup.WithCellName("test-cell"),
		shardsetup.WithMetricsExport(),
		shardsetup.WithMultigatewayExtraArgs(
			"--buffer-window="+planEpochWindow.String(),
			"--sharding-catalog-poll-interval=0",
		),
	)
	defer cleanup()
	setup.StartMultiorchs(t.Context(), t)
	setup.WaitForMultigatewayQueryServing(t)

	ctx := t.Context()
	gwMetrics, ok := setup.MetricsPorts["multigateway"]
	require.True(t, ok, "no metrics port for the gateway")
	primary := setup.GetPrimary(t)
	var replica *shardsetup.MultipoolerInstance
	for _, inst := range setup.Multipoolers {
		if inst.Name != primary.Name {
			replica = inst
		}
	}
	require.NotNil(t, replica)
	pc := newRoutingClients(t, primary.Multipooler.GrpcPort)
	rc := newRoutingClients(t, replica.Multipooler.GrpcPort)
	direct := connectToPostgresViaSocket(t, getPostgresSocketPath(primary.Pgctld.PoolerDir), primary.Pgctld.PgPort)
	defer direct.Close()

	gw, err := sql.Open("postgres", shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	defer gw.Close()
	_, err = gw.ExecContext(ctx, `CREATE TABLE plan_epoch_t (id serial PRIMARY KEY, v text)`)
	require.NoError(t, err)
	write := func() error {
		_, err := gw.ExecContext(ctx, `INSERT INTO plan_epoch_t (v) VALUES ('x')`)
		return err
	}
	require.NoError(t, write())

	gatewayPlanEpoch := func() int64 {
		t.Helper()
		var cat shardsetup.GatewayCatalog
		require.Eventually(t, func() bool {
			var ok bool
			cat, ok = setup.ReadGatewayCatalog(t, setup.Multigateway)
			return ok
		}, 30*time.Second, 100*time.Millisecond, "the gateway never installed a catalog snapshot")
		return cat.PlanEpoch
	}
	// bump advances plan_epoch and routing_version as a plan-invalidating
	// catalog write would, refreshes both poolers so they read it, and
	// returns the new plan_epoch.
	bump := func(t *testing.T) int64 {
		t.Helper()
		var epoch int64
		require.NoError(t, direct.QueryRowContext(ctx,
			`UPDATE multigres.catalog_state SET routing_version = routing_version + 1, plan_epoch = plan_epoch + 1 RETURNING plan_epoch`).Scan(&epoch))
		pc.refresh(t, 0, 10*time.Second)
		rc.refresh(t, 0, 10*time.Second)
		return epoch
	}

	t.Run("a pooler refuses a request planned under an older plan_epoch", func(t *testing.T) {
		old := gatewayPlanEpoch()
		epoch := bump(t)
		require.Greater(t, epoch, old)
		for name, c := range map[string]struct {
			port int
			mode querypb.Mode
		}{
			"primary": {primary.Multipooler.GrpcPort, querypb.Mode_MODE_WRITABLE},
			"replica": {replica.Multipooler.GrpcPort, querypb.Mode_MODE_INCONSISTENT},
		} {
			err := executeWithPlanEpoch(t, c.port, c.mode, old, "SELECT 1")
			require.True(t, mterrors.IsErrorCode(err, mterrors.MTF03.ID), "%s: want MTF03, got %v", name, err)
			assert.ErrorContains(t, err, mterrors.MTF03.New(epoch).Message, "%s: MTF03 names the pooler's plan_epoch", name)
			assert.NoError(t, executeWithPlanEpoch(t, c.port, c.mode, epoch, "SELECT 1"), "%s: the same plan_epoch", name)
			assert.NoError(t, executeWithPlanEpoch(t, c.port, c.mode, epoch+5, "SELECT 1"), "%s: a gateway ahead of the pooler", name)
		}
	})

	t.Run("the gateway plans again under the new plan_epoch and runs the statement", func(t *testing.T) {
		// The catalog primary's periodic catalog_state reread can publish the
		// bump to the gateway before the statement runs; then nothing is
		// refused, so the attempt proves nothing and is made again.
		for attempt := 1; attempt <= 5; attempt++ {
			old := gatewayPlanEpoch()
			epoch := bump(t)
			if gatewayPlanEpoch() != old {
				t.Logf("attempt %d: the gateway learned plan_epoch %d before the statement ran; again", attempt, epoch)
				continue
			}
			served := fenceRetriesServed(t, gwMetrics)
			start := time.Now()
			require.NoError(t, write(), "the statement runs once the gateway catches up")
			elapsed := time.Since(start)
			assert.Less(t, elapsed, planEpochWindow/2, "it ran well within the window")
			assert.GreaterOrEqual(t, gatewayPlanEpoch(), epoch, "the refusal made the gateway fetch the newer snapshot")
			if fenceRetriesServed(t, gwMetrics) > served {
				t.Logf("attempt %d: refused with MTF03 at plan_epoch %d and run again after %v", attempt, old, elapsed)
				return
			}
			t.Logf("attempt %d: the statement was not refused; again", attempt)
		}
		t.Fatal("no attempt saw the gateway refused with MTF03 and retried")
	})
}
