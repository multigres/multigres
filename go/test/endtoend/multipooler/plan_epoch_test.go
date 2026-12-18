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
	"context"
	"database/sql"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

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
// is written straight into multigres.catalog_state, since no catalog write
// advances it at runtime (only a catalog migration that invalidates plans
// does, once, at upgrade), and the pooler is refreshed so it reads it. The catalog primary publishes such a direct write only at its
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

	// The first statement of a transaction carries its deferred BEGIN and
	// opens the transaction's reservation. Refused with MTF03, it ran nothing,
	// so its retry must start the transaction with the same BEGIN, and leave
	// it open: not aborted (25P02), and committed by COMMIT. Each kind of
	// first request that opens a reservation is driven through a refusal: a
	// simple query, a portal, COPY FROM and COPY TO.
	t.Run("a transaction's refused first statement keeps its BEGIN and leaves the transaction open", func(t *testing.T) {
		const insertSQL = `INSERT INTO plan_epoch_t (v) VALUES ($1)`
		kinds := []struct {
			name string
			// prepare runs before the transaction. A Parse inside a
			// transaction reaches a pooler on its own, claiming no plan, and
			// opens the reservation itself; so the portal's statement is
			// parsed, and cached by pgx, before the transaction, and the
			// transaction sends only its Bind and Execute.
			prepare func(t *testing.T, c *pgx.Conn)
			first   func(c *pgx.Conn) error
		}{{
			name: "simple query",
			first: func(c *pgx.Conn) error {
				_, err := c.PgConn().Exec(ctx, `INSERT INTO plan_epoch_t (v) VALUES ('first')`).ReadAll()
				return err
			},
		}, {
			name: "portal",
			prepare: func(t *testing.T, c *pgx.Conn) {
				_, err := c.Exec(ctx, insertSQL, "prepared")
				require.NoError(t, err)
			},
			first: func(c *pgx.Conn) error {
				_, err := c.Exec(ctx, insertSQL, "first")
				return err
			},
		}, {
			name: "COPY FROM",
			first: func(c *pgx.Conn) error {
				_, err := c.PgConn().CopyFrom(ctx, strings.NewReader("first\n"), `COPY plan_epoch_t (v) FROM STDIN`)
				return err
			},
		}, {
			name: "COPY TO",
			first: func(c *pgx.Conn) error {
				_, err := c.PgConn().CopyTo(ctx, io.Discard, `COPY plan_epoch_t TO STDOUT`)
				return err
			},
		}}
		for _, k := range kinds {
			t.Run(k.name, func(t *testing.T) {
				c, err := pgx.Connect(ctx, shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
				require.NoError(t, err)
				defer c.Close(context.Background())
				if k.prepare != nil {
					k.prepare(t, c)
				}
				simple := func(sql string) ([]*pgconn.Result, error) {
					return c.PgConn().Exec(ctx, sql).ReadAll()
				}

				// The catalog primary's periodic catalog_state reread can
				// publish the bump to the gateway before the first statement
				// runs; then nothing is refused, and the attempt is made again.
				for attempt := 1; attempt <= 5; attempt++ {
					_, err := simple("BEGIN ISOLATION LEVEL SERIALIZABLE")
					require.NoError(t, err)
					old := gatewayPlanEpoch()
					bump(t)
					if gatewayPlanEpoch() != old {
						_, err := simple("ROLLBACK")
						require.NoError(t, err)
						t.Logf("attempt %d: the gateway learned the bump before the statement ran; again", attempt)
						continue
					}
					served := fenceRetriesServed(t, gwMetrics)
					require.NoError(t, k.first(c), "the refused first statement runs once the gateway catches up")
					refused := fenceRetriesServed(t, gwMetrics) > served

					res, err := simple("SHOW transaction_isolation")
					require.NoError(t, err, "the transaction must not be aborted")
					assert.Equal(t, "serializable", string(res[0].Rows[0][0]), "the transaction was started by its own BEGIN")
					marker := fmt.Sprintf("%s %d", k.name, attempt)
					_, err = simple(fmt.Sprintf(`INSERT INTO plan_epoch_t (v) VALUES ('%s')`, marker))
					require.NoError(t, err)
					res, err = simple("COMMIT")
					require.NoError(t, err)
					assert.Equal(t, "COMMIT", res[0].CommandTag.String(), "COMMIT must not turn into ROLLBACK")
					var n int
					require.NoError(t, direct.QueryRowContext(ctx, `SELECT count(*) FROM plan_epoch_t WHERE v = $1`, marker).Scan(&n))
					assert.Equal(t, 1, n, "the transaction committed")

					if refused {
						t.Logf("attempt %d: the first statement was refused with MTF03 and run again", attempt)
						return
					}
					t.Logf("attempt %d: the first statement was not refused; again", attempt)
				}
				t.Fatal("no attempt saw the first statement refused with MTF03 and retried")
			})
		}
	})
}
