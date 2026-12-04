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

package tablegroup

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// schemaCatalogTokenInterval is how often the poolers of these tests
// recompute their schema token: short, so a schema change reaches the gateway
// quickly and "nothing changed" can be asserted over several intervals.
const schemaCatalogTokenInterval = 200 * time.Millisecond

// schemaCatalogPickupTimeout bounds how long the gateway takes to show a
// schema change: a token interval, the health stream, and a load.
var schemaCatalogPickupTimeout = utils.ScaleTimeout(30 * time.Second)

// gatewaySchemaCatalog is the part of the gateway's /debug/schema-catalog
// response the tests read.
type gatewaySchemaCatalog struct {
	TableGroups []gatewaySchemaTableGroup `json:"tablegroups"`
}

type gatewaySchemaTableGroup struct {
	Database     string `json:"database"`
	TableGroup   string `json:"tablegroup"`
	Installed    bool   `json:"installed"`
	SourceShard  string `json:"source_shard"`
	SourcePooler string `json:"source_pooler"`
	Token        string `json:"token"`
	// Generation is the generation of the tablegroup's database.
	Generation uint64 `json:"database_generation"`
	Relations  []struct {
		Schema  string `json:"schema"`
		Name    string `json:"name"`
		Kind    string `json:"kind"`
		Columns int    `json:"columns"`
		Indexes int    `json:"indexes"`
	} `json:"relations"`
}

// relation returns the columns and indexes of a relation of the public
// schema, and whether the catalog has it.
func (g gatewaySchemaTableGroup) relation(name string) (columns, indexes int, ok bool) {
	for _, rel := range g.Relations {
		if rel.Schema == "public" && rel.Name == name {
			return rel.Columns, rel.Indexes, true
		}
	}
	return 0, 0, false
}

// getSchemaCatalogEndpoint requests the gateway's /debug/schema-catalog.
func getSchemaCatalogEndpoint(t *testing.T, setup *shardsetup.ShardSetup) (*http.Response, error) {
	t.Helper()
	url := fmt.Sprintf("http://localhost:%d/debug/schema-catalog", setup.Multigateway.HttpPort)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	require.NoError(t, err)
	return http.DefaultClient.Do(req)
}

// readGatewaySchemaCatalog returns the gateway's catalog of the default
// tablegroup of postgres. ok is false until one is installed.
func readGatewaySchemaCatalog(t *testing.T, setup *shardsetup.ShardSetup) (gatewaySchemaTableGroup, bool) {
	t.Helper()
	resp, err := getSchemaCatalogEndpoint(t, setup)
	if err != nil {
		return gatewaySchemaTableGroup{}, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return gatewaySchemaTableGroup{}, false
	}
	var got gatewaySchemaCatalog
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&got))
	for _, tg := range got.TableGroups {
		if tg.Database == "postgres" && tg.TableGroup == "default" && tg.Installed {
			return tg, true
		}
	}
	return gatewaySchemaTableGroup{}, false
}

// settledSchemaCatalog returns the gateway's catalog once it has stayed at
// one generation for several token intervals: every schema change committed
// before the call is then in it.
func settledSchemaCatalog(t *testing.T, setup *shardsetup.ShardSetup) gatewaySchemaTableGroup {
	t.Helper()
	deadline := time.Now().Add(schemaCatalogPickupTimeout)
	var last gatewaySchemaTableGroup
	var lastOK bool
	for time.Now().Before(deadline) {
		time.Sleep(5 * schemaCatalogTokenInterval)
		cur, ok := readGatewaySchemaCatalog(t, setup)
		if ok && lastOK && cur.Generation == last.Generation {
			return cur
		}
		last, lastOK = cur, ok
	}
	require.FailNow(t, "the gateway's schema catalog did not settle")
	return gatewaySchemaTableGroup{}
}

// execThroughGateway runs a statement through the gateway, which sends it to
// the primary.
func execThroughGateway(t *testing.T, setup *shardsetup.ShardSetup, stmt string) {
	t.Helper()
	db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), utils.ScaleTimeout(30*time.Second))
	defer cancel()
	_, err = db.ExecContext(ctx, stmt)
	require.NoError(t, err, stmt)
}

// TestSchemaCatalogCache follows the gateway's schema catalog cache, through
// /debug/schema-catalog, across schema changes on the primary, a restart of
// the primary's pooler, and a failover.
func TestSchemaCatalogCache(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end schema catalog cache test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithMultipoolerExtraArgs("--schema-token-interval="+schemaCatalogTokenInterval.String()),
		shardsetup.WithMultigatewayExtraArgs("--enable-schema-catalog"),
		shardsetup.WithMetricsExport(),
	)
	defer cleanup()
	setup.StartMultiorchs(t.Context(), t)
	setup.WaitForMultigatewayQueryServing(t)
	oldPrimaryName := setup.PrimaryName
	// The restarted pooler and the statements after the failover must
	// outlive the subtests that start them.
	ctx := t.Context()

	// waitFor polls the gateway until its catalog satisfies cond, and returns
	// that catalog.
	waitFor := func(t *testing.T, msg string, cond func(gatewaySchemaTableGroup) bool) gatewaySchemaTableGroup {
		t.Helper()
		var got gatewaySchemaTableGroup
		require.Eventually(t, func() bool {
			cur, ok := readGatewaySchemaCatalog(t, setup)
			got = cur
			return ok && cond(cur)
		}, schemaCatalogPickupTimeout, schemaCatalogTokenInterval/2, msg)
		return got
	}

	var installed gatewaySchemaTableGroup
	t.Run("the catalog is loaded from the primary", func(t *testing.T) {
		waitFor(t, "the gateway never loaded a catalog", func(gatewaySchemaTableGroup) bool { return true })
		installed = settledSchemaCatalog(t, setup)
		assert.Equal(t, "0-inf", installed.SourceShard)
		assert.Contains(t, installed.SourcePooler, oldPrimaryName)
		assert.NotEmpty(t, installed.Token)
		assert.Positive(t, installed.Generation)

		metrics := utils.ScrapeMetrics(t, setup.MetricsPorts[oldPrimaryName])
		assert.Contains(t, metrics, "GetSchemaCatalog", "the pooler's RPC metrics count the gateway's loads")
	})

	t.Run("schema changes appear, each at a later generation", func(t *testing.T) {
		require.NotZero(t, installed.Generation)

		execThroughGateway(t, setup, "CREATE TABLE sc_cache_t (id int PRIMARY KEY)")
		created := waitFor(t, "the gateway never saw the new table", func(g gatewaySchemaTableGroup) bool {
			_, _, ok := g.relation("sc_cache_t")
			return ok
		})
		columns, indexes, _ := created.relation("sc_cache_t")
		assert.Equal(t, 1, columns)
		assert.Equal(t, 1, indexes)
		assert.Greater(t, created.Generation, installed.Generation)
		assert.NotEqual(t, installed.Token, created.Token)

		execThroughGateway(t, setup, "ALTER TABLE sc_cache_t ADD COLUMN v text")
		altered := waitFor(t, "the gateway never saw the new column", func(g gatewaySchemaTableGroup) bool {
			columns, _, _ := g.relation("sc_cache_t")
			return columns == 2
		})
		assert.Greater(t, altered.Generation, created.Generation)

		execThroughGateway(t, setup, "CREATE UNIQUE INDEX sc_cache_t_v_key ON sc_cache_t (v)")
		indexed := waitFor(t, "the gateway never saw the new index", func(g gatewaySchemaTableGroup) bool {
			_, indexes, _ := g.relation("sc_cache_t")
			return indexes == 2
		})
		assert.Greater(t, indexed.Generation, altered.Generation)

		installed = settledSchemaCatalog(t, setup)
		assert.Equal(t, indexed.Generation, installed.Generation, "one schema change installs one catalog")
	})

	t.Run("restarting the primary's pooler installs nothing", func(t *testing.T) {
		primary := setup.GetMultipoolerInstance(oldPrimaryName)
		require.NotNil(t, primary)
		killCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, stopped := primary.Multipooler.Process.Kill(killCtx)
		cancel()
		require.True(t, stopped, "multipooler %s should exit after SIGKILL", oldPrimaryName)
		require.NoError(t, primary.Multipooler.Start(ctx, t))
		shardsetup.WaitForManagerReady(t, primary.Multipooler)

		// The restarted pooler reports its token again once it serves as the
		// primary, the same token for the same schema, which is the installed
		// one.
		after := settledSchemaCatalog(t, setup)
		assert.Equal(t, installed.Generation, after.Generation)
		assert.Equal(t, installed.Token, after.Token)
		assert.Equal(t, installed.SourcePooler, after.SourcePooler)
	})

	t.Run("a failover reloads from the new primary", func(t *testing.T) {
		before := settledSchemaCatalog(t, setup)
		if before.SourcePooler != installed.SourcePooler {
			t.Skipf("the pooler restart already moved the primary to %s", before.SourcePooler)
		}
		setup.KillPostgres(t, oldPrimaryName)
		newPrimaryName := shardsetup.WaitForNewPrimary(t, setup, oldPrimaryName, utils.ScaleTimeout(60*time.Second))

		reloaded := waitFor(t, "the gateway never loaded the catalog from the new primary", func(g gatewaySchemaTableGroup) bool {
			return g.SourcePooler != before.SourcePooler
		})
		assert.Contains(t, reloaded.SourcePooler, newPrimaryName)
		assert.Greater(t, reloaded.Generation, before.Generation, "another pooler's token is another token")
		columns, indexes, ok := reloaded.relation("sc_cache_t")
		require.True(t, ok, "the table survived the failover")
		assert.Equal(t, 2, columns)
		assert.Equal(t, 2, indexes)

		// The gateway follows the new primary's token from here on.
		require.Eventually(t, func() bool {
			db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
			if err != nil {
				return false
			}
			defer db.Close()
			_, err = db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS sc_cache_after_failover (id int)")
			return err == nil
		}, utils.ScaleTimeout(60*time.Second), 500*time.Millisecond, "the gateway never served DDL after the failover")
		waitFor(t, "the gateway never saw a table created on the new primary", func(g gatewaySchemaTableGroup) bool {
			_, _, ok := g.relation("sc_cache_after_failover")
			return ok && g.SourcePooler == reloaded.SourcePooler
		})
	})
}

// TestSchemaCatalogCacheDisabled: without --enable-schema-catalog the gateway
// registers no /debug/schema-catalog and never calls GetSchemaCatalog, whatever
// the poolers' schema tokens do.
func TestSchemaCatalogCacheDisabled(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end schema catalog cache test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithMultipoolerExtraArgs("--schema-token-interval="+schemaCatalogTokenInterval.String()),
		shardsetup.WithMetricsExport(),
	)
	defer cleanup()
	setup.WaitForMultigatewayQueryServing(t)

	// A schema change moves the primary's token, which is what would make a
	// gateway with the cache load.
	execThroughGateway(t, setup, "CREATE TABLE sc_cache_disabled (id int)")

	// The gateway's sharding catalog fetch shows in the same metrics a
	// GetSchemaCatalog call would show in, so its absence below means no
	// call, not no metrics.
	var metrics string
	require.Eventually(t, func() bool {
		metrics = utils.ScrapeMetrics(t, setup.MetricsPorts[setup.PrimaryName])
		_, _, ok := readGatewayCatalog(t, setup)
		return ok && strings.Contains(metrics, "GetRoutingSnapshot")
	}, catalogPickupTimeout, 200*time.Millisecond, "the pooler's metrics never showed the gateway's GetRoutingSnapshot")

	time.Sleep(10 * schemaCatalogTokenInterval)
	metrics = utils.ScrapeMetrics(t, setup.MetricsPorts[setup.PrimaryName])
	assert.Contains(t, metrics, "GetRoutingSnapshot")
	assert.NotContains(t, metrics, "GetSchemaCatalog", "the gateway called GetSchemaCatalog with the cache disabled")

	resp, err := getSchemaCatalogEndpoint(t, setup)
	require.NoError(t, err)
	defer resp.Body.Close()
	// The path is not registered, so the gateway's catch-all status page
	// answers it, not the endpoint's JSON.
	assert.NotEqual(t, "application/json", resp.Header.Get("Content-Type"))
}
