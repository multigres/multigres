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
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// catalogPickupTimeout bounds how long the gateway takes to show a catalog
// change. The gateway's poll is disabled in this test, so the change can only
// arrive through the catalog primary's health stream: at once for its own
// writes, and within its periodic catalog_state reread after a failover.
var catalogPickupTimeout = utils.ScaleTimeout(30 * time.Second)

// gatewayCatalog is the part of the gateway's /debug/sharding-catalog
// response the test reads.
type gatewayCatalog struct {
	Databases []struct {
		Database       string `json:"database"`
		Installed      bool   `json:"installed"`
		RoutingVersion int64  `json:"routing_version"`
		ConsensusRule  string `json:"consensus_rule"`
		TableGroups    []struct {
			ID     int64  `json:"id"`
			Name   string `json:"name"`
			State  string `json:"state"`
			Shards []struct {
				Name  string `json:"name"`
				State string `json:"state"`
			} `json:"shards"`
		} `json:"tablegroups"`
	} `json:"databases"`
}

// readGatewayCatalog returns the gateway's installed snapshot of postgres:
// its routing_version and each tablegroup's shard names by tablegroup name.
// ok is false until a snapshot is installed.
func readGatewayCatalog(t *testing.T, setup *shardsetup.ShardSetup) (version int64, tableGroups map[string][]string, ok bool) {
	t.Helper()
	version, _, tableGroups, ok = readGatewayCatalogAt(t, setup)
	return version, tableGroups, ok
}

// readGatewayCatalogAt is readGatewayCatalog that also returns the consensus
// rule the installed snapshot was served under, as "term.subterm".
func readGatewayCatalogAt(t *testing.T, setup *shardsetup.ShardSetup) (version int64, rule string, tableGroups map[string][]string, ok bool) {
	t.Helper()
	url := fmt.Sprintf("http://localhost:%d/debug/sharding-catalog", setup.Multigateway.HttpPort)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, "", nil, false
	}
	var got gatewayCatalog
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&got))
	for _, db := range got.Databases {
		if db.Database != "postgres" || !db.Installed {
			continue
		}
		tableGroups = map[string][]string{}
		for _, tg := range db.TableGroups {
			names := []string{}
			for _, sh := range tg.Shards {
				names = append(names, sh.Name)
			}
			tableGroups[tg.Name] = names
		}
		return db.RoutingVersion, db.ConsensusRule, tableGroups, true
	}
	return 0, "", nil, false
}

func getShardingCatalog(t *testing.T, manager multipoolermanagerpb.MultipoolerManagerClient, since *int64, sinceRule *clustermetadatapb.RuleNumber) *multipoolermanagerdatapb.GetShardingCatalogResponse {
	t.Helper()
	resp, err := manager.GetShardingCatalog(t.Context(), &multipoolermanagerdatapb.GetShardingCatalogRequest{SinceVersion: since, SinceConsensusRule: sinceRule})
	require.NoError(t, err)
	return resp
}

func TestRoutingSnapshot(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end routing snapshot test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithMultigatewayExtraArgs("--enable-tablegroup-ddl", "--sharding-catalog-poll-interval=0"),
	)
	defer cleanup()
	setup.StartMultiorchs(t.Context(), t)
	setup.WaitForMultigatewayQueryServing(t)

	primary := setup.NewPrimaryClient(t)
	defer primary.Close()
	oldPrimaryName := setup.PrimaryName

	var freshVersion int64
	var firstRule *clustermetadatapb.RuleNumber
	t.Run("a fresh catalog is the default tablegroup", func(t *testing.T) {
		resp := getShardingCatalog(t, primary.Manager, nil, nil)
		require.False(t, resp.GetUnchanged())
		firstRule = resp.GetConsensusRule()
		require.NotNil(t, firstRule, "the snapshot is stamped with the primary's consensus rule")
		snap := resp.GetSnapshot()
		require.NotNil(t, snap)
		freshVersion = snap.GetRoutingVersion()
		assert.Equal(t, resp.GetRoutingVersion(), freshVersion)
		require.Len(t, snap.GetTablegroups(), 1)
		assert.Equal(t, "default", snap.GetTablegroups()[0].GetName())
		assert.Equal(t, shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE, snap.GetTablegroups()[0].GetState())
		require.Len(t, snap.GetShards(), 1)
		assert.Equal(t, "0-inf", snap.GetShards()[0].GetName())
		assert.Equal(t, shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE, snap.GetShards()[0].GetState())
		_, err := shardingcatalog.New(snap)
		require.NoError(t, err, "the served snapshot validates")

		again := getShardingCatalog(t, primary.Manager, &freshVersion, firstRule)
		assert.True(t, again.GetUnchanged())
		assert.Nil(t, again.GetSnapshot())

		replica := setup.NewClient(t, replicaName(t, setup))
		defer replica.Close()
		_, err = replica.Manager.GetShardingCatalog(t.Context(), &multipoolermanagerdatapb.GetShardingCatalogRequest{})
		requireCode(t, err, codes.Unavailable)

		require.Eventually(t, func() bool {
			v, groups, ok := readGatewayCatalog(t, setup)
			return ok && v == freshVersion && len(groups) == 1
		}, catalogPickupTimeout, 200*time.Millisecond, "the gateway never installed the fresh catalog")
	})

	var createdVersion int64
	t.Run("the gateway sees CREATE TABLEGROUP without a restart", func(t *testing.T) {
		createThroughGateway(t, setup, "CREATE TABLEGROUP commerce SHARDS ('0-80', '80-inf')")

		var groups map[string][]string
		require.Eventually(t, func() bool {
			var ok bool
			createdVersion, groups, ok = readGatewayCatalog(t, setup)
			return ok && groups["commerce"] != nil
		}, catalogPickupTimeout, 200*time.Millisecond, "the gateway never saw the new tablegroup")
		assert.Equal(t, []string{"0-80", "80-inf"}, groups["commerce"])
		assert.Equal(t, []string{"0-inf"}, groups["default"])
		assert.Equal(t, freshVersion+1, createdVersion, "one creation advances routing_version once")
	})

	// A transaction that is creating a sharded table has an intent in the
	// table's tablegroup until it ends. DROP TABLEGROUP does not wait for it,
	// and says why it is refused. The tablegroup here is a fixture, active
	// without shards of its own to provision, and so is the intent: no
	// transaction runs, and no pooler serves the shard for the catalog
	// primary to ask about it, so the intent stays until the test removes it.
	// Nothing else in the test knows either.
	t.Run("DROP TABLEGROUP is refused while a transaction is creating a table in the tablegroup", func(t *testing.T) {
		catalog := connectToCatalog(t, setup)
		defer catalog.Close()
		_, err := catalog.ExecContext(t.Context(), `WITH tg AS (
				INSERT INTO multigres.tablegroup (name, state) VALUES ('held', 'active') RETURNING tablegroup_id),
			sh AS (
				INSERT INTO multigres.shard (tablegroup_id, shard_name, state) SELECT tablegroup_id, '0-inf', 'active' FROM tg
				RETURNING tablegroup_id, shard_id)
			INSERT INTO multigres.table_intent (kind, schema_name, table_name, tablegroup_id, shard_index_id,
				shard_key_name, shard_key_columns, shard_id, xact_id, xact_start_usec, coordinator_term, leader_subterm)
			SELECT 'create', 'public', 'held_events', sh.tablegroup_id, i.shard_index_id,
				'held_events_shard_key', '["id"]', sh.shard_id, 1000, 1700000000000000, 1, 0
			FROM sh, multigres.shard_index i WHERE i.name = 'hash'`)
		require.NoError(t, err)
		defer func() {
			_, err := catalog.ExecContext(t.Context(), `WITH held AS (
					SELECT tablegroup_id FROM multigres.tablegroup WHERE name = 'held'),
				intents AS (
					DELETE FROM multigres.table_intent WHERE tablegroup_id IN (SELECT tablegroup_id FROM held) RETURNING 1),
				gone AS (
					DELETE FROM multigres.shard WHERE tablegroup_id IN (SELECT tablegroup_id FROM held) RETURNING tablegroup_id)
				DELETE FROM multigres.tablegroup WHERE tablegroup_id IN (SELECT tablegroup_id FROM gone)`)
			assert.NoError(t, err, "the fixture tablegroup is removed")
		}()

		began := time.Now()
		_, err = gatewayConn(t, setup).ExecContext(t.Context(), `DROP TABLEGROUP held`)
		var pqErr *pq.Error
		require.ErrorAs(t, err, &pqErr)
		assert.Equal(t, "55006", string(pqErr.Code), "object_in_use: %v", err)
		assert.Equal(t, `tablegroup "held" is being used by a table change that has not finished`, pqErr.Message)
		assert.Contains(t, pqErr.Hint, "Retry once that transaction has committed or rolled back")
		assert.Less(t, time.Since(began), 5*time.Second, "the statement waited for the transaction")

		var state string
		require.NoError(t, catalog.QueryRowContext(t.Context(), `SELECT state FROM multigres.tablegroup WHERE name = 'held'`).Scan(&state))
		assert.Equal(t, "active", state, "the refused drop changed nothing")
	})

	// CREATE FOREIGN TABLEGROUP waits for its creation to end, as CREATE
	// TABLEGROUP does. Nothing serves the external database here, so the test
	// ends the creation with DROP FOREIGN TABLEGROUP from another session.
	t.Run("CREATE FOREIGN TABLEGROUP waits for the creation to end", func(t *testing.T) {
		catalog := connectToCatalog(t, setup)
		defer catalog.Close()
		_, err := catalog.ExecContext(t.Context(), `INSERT INTO multigres.connections (name, dsn, conninfo) VALUES
			('ext-gw', 'not read', '{"host":["db.example.com"],"port":[5432],"dbname":"postgres","user":"app","password":"secret","sslmode":"require"}')`)
		require.NoError(t, err)

		creator := gatewayConn(t, setup)
		created := make(chan error, 1)
		go func() {
			_, err := creator.ExecContext(t.Context(), `CREATE FOREIGN TABLEGROUP external CONNECTION "ext-gw"`)
			created <- err
		}()

		// The creation is recorded, on the connection, and the statement
		// is still waiting for it.
		require.Eventually(t, func() bool {
			var state, connection string
			err := catalog.QueryRowContext(t.Context(), `SELECT t.state, c.name FROM multigres.tablegroup t
				JOIN multigres.foreign_tablegroup f USING (tablegroup_id)
				JOIN multigres.connections c ON c.connection_id = f.connection_id
				WHERE t.name = 'external'`).Scan(&state, &connection)
			return err == nil && state == "creating" && connection == "ext-gw"
		}, catalogPickupTimeout, 200*time.Millisecond, "the creation was never recorded")
		select {
		case err := <-created:
			require.FailNow(t, "CREATE FOREIGN TABLEGROUP returned before its creation ended", "%v", err)
		case <-time.After(2 * time.Second):
		}

		// While an import from the foreign tablegroup is unfinished, CREATE
		// TABLEGROUP is refused with a hint. The connection is ext-gw's.
		_, err = catalog.ExecContext(t.Context(), `INSERT INTO multigres.migration (migration_id, migration_name, migration_phase, migration_target, connection_id)
			SELECT 9101, 'gw import', 'EXPORTING', ROW('postgres', 'default', '0-inf')::multigres.shard_ref, connection_id
			FROM multigres.connections WHERE name = 'ext-gw'`)
		require.NoError(t, err)
		_, err = gatewayConn(t, setup).ExecContext(t.Context(), `CREATE TABLEGROUP imported`)
		var pqErr *pq.Error
		require.True(t, errors.As(err, &pqErr), "%v", err)
		assert.Equal(t, "55000", string(pqErr.Code), "object_not_in_prerequisite_state")
		assert.Equal(t, `cannot create tablegroup "imported" while import "gw import" is unfinished`, pqErr.Message)
		assert.Equal(t, `Finish the import with DROP MIGRATION "gw import", or cancel it with DROP MIGRATION "gw import" FORCE, then create the tablegroup.`, pqErr.Hint)
		_, err = catalog.ExecContext(t.Context(), `DELETE FROM multigres.migration WHERE migration_id = 9101`)
		require.NoError(t, err)

		// The drop cancels the creation, which ends the wait with the
		// creation's failure, and the drop succeeds once the name is free.
		_, err = gatewayConn(t, setup).ExecContext(t.Context(), `DROP FOREIGN TABLEGROUP external`)
		require.NoError(t, err)
		select {
		case err := <-created:
			require.Error(t, err)
			assert.Contains(t, err.Error(), `tablegroup "external" was not created: cancelled`)
		case <-time.After(catalogPickupTimeout):
			require.FailNow(t, "CREATE FOREIGN TABLEGROUP kept waiting after its creation was cancelled")
		}
		_, err = catalog.ExecContext(t.Context(), `DELETE FROM multigres.connections WHERE name = 'ext-gw'`)
		require.NoError(t, err, "the dropped tablegroup no longer holds the connection")
	})

	t.Run("a new catalog primary serves a version no lower than before", func(t *testing.T) {
		require.NotZero(t, createdVersion)
		setup.KillPostgres(t, oldPrimaryName)
		newPrimaryName := shardsetup.WaitForNewPrimary(t, setup, oldPrimaryName, utils.ScaleTimeout(60*time.Second))
		newPrimary := setup.GetMultipoolerInstance(newPrimaryName)
		require.NotNil(t, newPrimary)
		shardsetup.WaitForManagerReady(t, newPrimary.Multipooler)
		client := setup.NewClient(t, newPrimaryName)
		defer client.Close()

		var resp *multipoolermanagerdatapb.GetShardingCatalogResponse
		require.Eventually(t, func() bool {
			var err error
			resp, err = client.Manager.GetShardingCatalog(t.Context(), &multipoolermanagerdatapb.GetShardingCatalogRequest{})
			return err == nil
		}, utils.ScaleTimeout(60*time.Second), 500*time.Millisecond, "the new primary never served a snapshot")
		assert.GreaterOrEqual(t, resp.GetRoutingVersion(), createdVersion)
		assert.Positive(t, commonconsensus.CompareRuleNumbers(resp.GetConsensusRule(), firstRule),
			"the new primary serves under a higher rule (%s after %s)",
			commonconsensus.FormatRuleNumber(resp.GetConsensusRule()), commonconsensus.FormatRuleNumber(firstRule))
		names := []string{}
		for _, tg := range resp.GetSnapshot().GetTablegroups() {
			names = append(names, tg.GetName())
		}
		assert.Contains(t, names, "commerce", "the creation survived the failover")

		// The gateway follows the new primary: a change written there shows up
		// through its health stream.
		createThroughGateway(t, setup, "CREATE TABLEGROUP analytics")
		require.Eventually(t, func() bool {
			v, rule, groups, ok := readGatewayCatalogAt(t, setup)
			return ok && v > resp.GetRoutingVersion() && rule != commonconsensus.FormatRuleNumber(firstRule) &&
				groups["analytics"] != nil && groups["commerce"] != nil
		}, catalogPickupTimeout, 200*time.Millisecond, "the gateway never installed a snapshot from the new primary")
	})
}

// connectToCatalog opens a superuser connection to the catalog primary's
// postgres over its Unix socket.
func connectToCatalog(t *testing.T, setup *shardsetup.ShardSetup) *sql.DB {
	t.Helper()
	db, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%d user=postgres dbname=postgres sslmode=disable password=%s",
		setup.PostgresSocketDir(t), setup.PostgresPort(t), shardsetup.TestPostgresPassword))
	require.NoError(t, err)
	require.NoError(t, db.PingContext(t.Context()))
	return db
}

// gatewayConn opens a session on the gateway as the test user, closed when
// the test ends.
func gatewayConn(t *testing.T, setup *shardsetup.ShardSetup) *sql.Conn {
	t.Helper()
	db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// createThroughGateway runs a CREATE TABLEGROUP through the gateway. Nothing
// provisions the shards here, so the statement waits until statement_timeout
// ends the wait; the creation is recorded anyway.
func createThroughGateway(t *testing.T, setup *shardsetup.ShardSetup, stmt string) {
	t.Helper()
	db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(t.Context(), "SET statement_timeout = '2s'")
	require.NoError(t, err)
	_, err = conn.ExecContext(t.Context(), stmt)
	require.Error(t, err, "the creation cannot complete without a provisioner")
}
