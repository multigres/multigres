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

package shardedsetup

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/shardindex"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// routingIDSQL computes the hash shard index's routing identifier of id in
// SQL, as docs/sharding/shard-indexes.md gives it. The literal is
// shardindex.HashSeed as an int8 (checked by TestRoutingIDSQLUsesHashSeed).
const routingIDSQL = "int8send(hashint8extended(id, 8816678312871386365))"

func skipUnlessIntegration(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping sharded cluster test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}
}

func TestRoutingIDSQLUsesHashSeed(t *testing.T) {
	assert.Contains(t, routingIDSQL, strconv.FormatInt(int64(shardindex.HashSeed), 10))
}

func TestProvisionedTableGroupsAreActive(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)

	want := map[string][]string{
		"commerce": {"0-80", "80-inf"},
		"customer": {"0-40", "40-80", "80-inf"},
	}

	snap, err := shardingcatalog.New(setup.CatalogSnapshot(t.Context(), t))
	require.NoError(t, err)
	for name, shards := range want {
		g, ok := snap.TableGroupByName(name)
		require.True(t, ok, "the catalog has no tablegroup %s", name)
		assert.Equal(t, setup.TableGroup(t, name).ID, g.ID())
		assert.Equal(t, shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE, g.State())
		var got []string
		for _, sh := range g.ActiveShards() {
			got = append(got, sh.Name())
			assert.Equal(t, shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE, sh.State())
		}
		assert.Equal(t, shards, got, "active shards of %s", name)

		// ShardForKey agrees with the catalog's own placement.
		for key := range int64(64) {
			owner, ok := g.ShardFor(shardsetup.HashRoutingID(t, key))
			require.True(t, ok)
			assert.Equal(t, owner.Name(), setup.ShardForKey(t, name, key).Name, "key %d of %s", key, name)
		}
	}

	// A previous test's cleanup may have just advanced routing_version, which
	// the gateway installs within the catalog primary's 5s reread.
	setup.WaitForGatewayRoutingVersion(t, snap.RoutingVersion())
	gw, ok := setup.ReadGatewayCatalog(t, setup.Multigateway)
	require.True(t, ok, "the gateway has no catalog installed")
	assert.Equal(t, snap.RoutingVersion(), gw.RoutingVersion)
	gotGateway := map[string][]string{}
	for _, tg := range gw.TableGroups {
		if _, ok := want[tg.Name]; !ok {
			continue
		}
		assert.Equal(t, shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE.String(), tg.State, "tablegroup %s", tg.Name)
		for _, sh := range tg.Shards {
			assert.Equal(t, shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE.String(), sh.State, "shard %s/%s", tg.Name, sh.Name)
			gotGateway[tg.Name] = append(gotGateway[tg.Name], sh.Name)
		}
	}
	assert.Equal(t, want, gotGateway)
}

func TestShardedTableRowsLandOnTheirShards(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)

	tbl := setup.RegisterShardedTable(t, "commerce", "public", "orders",
		`CREATE TABLE public.orders (id bigint PRIMARY KEY, note text NOT NULL)`,
		[]string{"id"}, "orders_hash")

	var rows [][]any
	for id := int64(1); id <= 40; id++ {
		rows = append(rows, []any{id, fmt.Sprintf("order %d", id)})
	}
	perShard := setup.InsertShardedRows(t, tbl, []string{"id", "note"}, rows...)
	require.Len(t, perShard, 2, "40 keys spread over both shards")

	snap, err := shardingcatalog.New(setup.CatalogSnapshot(t.Context(), t))
	require.NoError(t, err)
	commerce, ok := snap.TableGroupByName("commerce")
	require.True(t, ok)

	total := 0
	for _, sh := range setup.TableGroup(t, "commerce").Shards {
		// Every row on a shard's primary belongs there: postgres computes
		// the same routing identifier as shardindex, and the catalog places
		// it on this shard.
		got := readRoutingIDs(t, sh.PrimaryDB(t))
		assert.Len(t, got, perShard[sh.Name], "rows on the primary of %s", sh)
		for id, rid := range got {
			assert.Equal(t, shardsetup.HashRoutingID(t, id), rid, "routing identifier of %d", id)
			owner, ok := commerce.ShardFor(rid)
			require.True(t, ok)
			assert.Equal(t, sh.Name, owner.Name(), "row %d is on %s", id, sh)
		}
		total += len(got)

		sh.WaitForReplicasCaughtUp(t)
		for _, replica := range sh.Replicas() {
			assert.Len(t, readRoutingIDs(t, sh.ConnectPostgres(t, replica.Name)), perShard[sh.Name], "rows on replica %s of %s", replica.Name, sh)
		}
	}
	assert.Equal(t, len(rows), total)

	// The gateway installs the registration. Sharded routing is not built
	// yet: the gateway sends every statement to the default tablegroup, so
	// orders cannot be read or written through it.
	setup.WaitForGatewayRoutingVersion(t, tbl.RoutingVersion)
}

func TestGatewayServesTheDefaultTableGroup(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)

	// Only the default tablegroup is reachable through the gateway: it routes
	// nothing to provisioned tablegroups yet.
	db, err := sql.Open("postgres", shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	defer db.Close()
	ctx := t.Context()
	_, err = db.ExecContext(ctx, "CREATE TABLE smoke_default (id int PRIMARY KEY, v text)")
	require.NoError(t, err)
	defer func() {
		_, err := db.ExecContext(context.Background(), "DROP TABLE IF EXISTS smoke_default")
		assert.NoError(t, err)
	}()
	_, err = db.ExecContext(ctx, "INSERT INTO smoke_default VALUES (1, 'one'), (2, 'two')")
	require.NoError(t, err)
	var n int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM smoke_default").Scan(&n))
	assert.Equal(t, 2, n)

	// The table lives on the catalog shard's primary.
	primary, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%d user=postgres dbname=postgres sslmode=disable password=%s",
		setup.PostgresSocketDir(t), setup.PostgresPort(t), shardsetup.TestPostgresPassword))
	require.NoError(t, err)
	defer primary.Close()
	require.NoError(t, primary.QueryRowContext(ctx, "SELECT count(*) FROM smoke_default").Scan(&n))
	assert.Equal(t, 2, n)
}

func TestProvisionedShardFailover(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)

	sh := setup.Shard(t, "commerce", "80-inf")
	oldPrimary := sh.RefreshPrimary(t).Name
	tbl := setup.RegisterShardedTable(t, "commerce", "public", "failover_rows",
		`CREATE TABLE public.failover_rows (id bigint PRIMARY KEY)`, []string{"id"}, "failover_rows_hash")
	key := keyOn(t, setup, sh)
	require.Equal(t, map[string]int{sh.Name: 1}, setup.InsertShardedRows(t, tbl, []string{"id"}, []any{key}))

	sh.KillPostgres(t, oldPrimary)
	newPrimary := sh.WaitForNewPrimary(t, oldPrimary, 60*time.Second)
	require.NotEqual(t, oldPrimary, newPrimary)
	assert.Equal(t, newPrimary, sh.RefreshPrimary(t).Name, "the per-shard view finds the new primary")

	// The shard serves again: the new primary has the row written before the
	// failover and takes writes once a standby acknowledges them.
	db := sh.PrimaryDB(t)
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT count(*) FROM public.failover_rows WHERE id = $1", key).Scan(&n))
	assert.Equal(t, 1, n, "the row written before the failover survived")
	next := keyOn(t, setup, sh, key)
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err := db.ExecContext(ctx, "INSERT INTO public.failover_rows VALUES ($1) ON CONFLICT DO NOTHING", next)
		return err == nil
	}, utils.ScaleTimeout(60*time.Second), time.Second, "the new primary of %s never took a write", sh)

	// Leave the shard clean for the next test: the old primary rejoins as a
	// replica.
	sh.WaitForServing(t, utils.ScaleTimeout(2*time.Minute))
}

// readRoutingIDs returns the routing identifier of each row of public.orders,
// computed by postgres, by id.
func readRoutingIDs(t *testing.T, db *sql.DB) map[int64][]byte {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), "SELECT id, "+routingIDSQL+" FROM public.orders")
	require.NoError(t, err)
	defer rows.Close()
	out := map[int64][]byte{}
	for rows.Next() {
		var id int64
		var rid []byte
		require.NoError(t, rows.Scan(&id, &rid))
		out[id] = rid
	}
	require.NoError(t, rows.Err())
	return out
}

// keyOn returns the smallest positive key that belongs to sh and is not in
// skip.
func keyOn(t *testing.T, setup *shardsetup.ShardSetup, sh *shardsetup.ProvisionedShard, skip ...int64) int64 {
	t.Helper()
	for key := int64(1); key < 1000; key++ {
		if !slices.Contains(skip, key) && setup.ShardForKey(t, sh.TableGroup, key) == sh {
			return key
		}
	}
	t.Fatalf("no key below 1000 belongs to %s", sh)
	return 0
}
