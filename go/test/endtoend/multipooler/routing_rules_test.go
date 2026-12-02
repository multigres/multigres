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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	mdpb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

const (
	routingE2EDatabase     = "postgres"
	routingImportOp        = "aaaaaaaa-0000-0000-0000-000000000001"
	routingSecondImportOp  = "aaaaaaaa-0000-0000-0000-000000000002"
	routingEnsuredImportOp = "aaaaaaaa-0000-0000-0000-000000000003"
	routingSplitOpA        = "aaaaaaaa-0000-0000-0000-00000000000a"
	routingSplitOpB        = "aaaaaaaa-0000-0000-0000-00000000000b"
	routingCreateOp        = "aaaaaaaa-0000-0000-0000-00000000000c"
)

// routingClients are the routing RPC clients of one pooler.
type routingClients struct {
	manager multipoolermanagerpb.MultipoolerManagerClient
}

func newRoutingClients(t *testing.T, grpcPort int) routingClients {
	t.Helper()
	conn, err := grpc.NewClient(fmt.Sprintf("localhost:%d", grpcPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return routingClients{manager: multipoolermanagerpb.NewMultipoolerManagerClient(conn)}
}

// snapshot reads the pooler's sharding catalog snapshot and returns its
// versions and routing rules, with each rule's tablegroups and shard named
// and an unbounded end of a range nil, as multiadmin's GetRoutingRules does.
func (c routingClients) snapshot(t *testing.T) *multiadminpb.GetRoutingRulesResponse {
	t.Helper()
	resp, err := c.manager.GetRoutingSnapshot(t.Context(), &mdpb.GetRoutingSnapshotRequest{})
	require.NoError(t, err)
	snap := resp.GetSnapshot()
	require.NotNil(t, snap)
	tablegroups := map[int64]string{}
	for _, tg := range snap.GetTablegroups() {
		tablegroups[tg.GetTablegroupId()] = tg.GetName()
	}
	shards := map[int64]*shardingcatalogpb.Shard{}
	for _, sh := range snap.GetShards() {
		shards[sh.GetShardId()] = sh
	}
	nilIfEmpty := func(b []byte) []byte {
		if len(b) == 0 {
			return nil
		}
		return b
	}
	out := &multiadminpb.GetRoutingRulesResponse{RoutingVersion: snap.GetRoutingVersion(), PlanEpoch: snap.GetPlanEpoch()}
	for _, r := range snap.GetRoutingRules() {
		sh := shards[r.GetToShardId()]
		out.Rules = append(out.Rules, &multiadminpb.RoutingRule{
			RuleId: r.GetRuleId(), OperationId: r.GetOperationId(), Scope: r.GetScope(),
			FromTablegroup: tablegroups[r.GetFromTablegroupId()], ToTablegroup: tablegroups[r.GetToTablegroupId()],
			ToShard:        sh.GetName(),
			ToKeyRange:     &clustermetadatapb.KeyRange{Start: nilIfEmpty(sh.GetKeyRange().GetStart()), End: nilIfEmpty(sh.GetKeyRange().GetEnd())},
			CreatedVersion: r.GetCreatedVersion(),
		})
	}
	return out
}

// fence raises op's fences on scopes in one call at expected, and returns
// the routing version it leaves.
func (c routingClients) fence(t *testing.T, op string, expected int64, scopes ...*mdpb.FenceScopeSpec) int64 {
	t.Helper()
	resp, err := c.manager.FenceScopes(t.Context(), &mdpb.FenceScopesRequest{
		Database: routingE2EDatabase, OperationId: op, ExpectedRoutingVersion: expected, Scopes: scopes,
	})
	require.NoError(t, err, "fence %v for %s", scopes, op)
	return resp.GetRoutingVersion()
}

// unfence lifts op's fences on scopes in one call at expected, and returns
// the routing version it leaves.
func (c routingClients) unfence(t *testing.T, op string, expected int64, scopes ...*mdpb.FenceScopeSpec) int64 {
	t.Helper()
	resp, err := c.manager.UnfenceScopes(t.Context(), &mdpb.UnfenceScopesRequest{
		Database: routingE2EDatabase, OperationId: op, ExpectedRoutingVersion: expected, Scopes: scopes,
	})
	require.NoError(t, err, "unfence %v for %s", scopes, op)
	return resp.GetRoutingVersion()
}

// fenceSpec names shard of tablegroup, or the whole tablegroup when shard is
// empty.
func fenceSpec(tablegroup, shard string) *mdpb.FenceScopeSpec {
	return &mdpb.FenceScopeSpec{Tablegroup: tablegroup, Shard: shard}
}

func shardSpec(from, to, shard string) *mdpb.ShardRoutingRuleSpec {
	return &mdpb.ShardRoutingRuleSpec{FromTablegroup: from, ToTablegroup: to, ToShard: shard}
}

// importFixture adds an import operation and the tablegroup srctg it imports
// from, as CREATE FOREIGN TABLEGROUP srctg CONNECTION leaves it: an active
// foreign tablegroup with its 0-inf shard.
const importFixture = `
INSERT INTO multigres.connections (name, dsn) VALUES ('importsrc', 'host=127.0.0.1 port=1 dbname=postgres user=postgres');
INSERT INTO multigres.tablegroup (name, state) VALUES ('srctg', 'active');
INSERT INTO multigres.shard (tablegroup_id, shard_name, state)
SELECT tablegroup_id, '0-inf', 'active' FROM multigres.tablegroup WHERE name = 'srctg';
INSERT INTO multigres.foreign_tablegroup (tablegroup_id, connection_id)
SELECT tablegroup_id, (SELECT connection_id FROM multigres.connections WHERE name = 'importsrc')
FROM multigres.tablegroup WHERE name = 'srctg';
INSERT INTO multigres.operation (operation_id, kind, state, request)
SELECT '` + routingImportOp + `', 'import', 'preparing', jsonb_build_object('tablegroup_id', tablegroup_id, 'name', name)
FROM multigres.tablegroup WHERE name = 'srctg'`

// splitFixture adds two operations and two two-shard tablegroups, each with a
// split of its first shard in preparation, so two independent rule changes
// can race on the routing version. Shard ranges are non-NULL bytea.
const splitFixture = `
INSERT INTO multigres.operation (operation_id, kind, state) VALUES
	('` + routingSplitOpA + `', 'reshard', 'preparing'),
	('` + routingSplitOpB + `', 'reshard', 'preparing');
INSERT INTO multigres.tablegroup (name, state) VALUES ('commerce', 'active'), ('orders', 'active');
INSERT INTO multigres.shard (tablegroup_id, shard_name, range_start, range_end, state)
SELECT tg.tablegroup_id, s.name, s.range_start, s.range_end, s.state
FROM multigres.tablegroup tg CROSS JOIN (VALUES
	('0-80',   NULL,          '\x80'::bytea, 'active'),
	('80-inf', '\x80'::bytea, NULL,          'active'),
	('0-40',   NULL,          '\x40'::bytea, 'preparing'),
	('40-80',  '\x40'::bytea, '\x80'::bytea, 'preparing')
) AS s (name, range_start, range_end, state)
WHERE tg.name IN ('commerce', 'orders')`

// TestRoutingRules_RPCs drives the routing RPCs against a real catalog: which
// poolers serve them, setting, retrying and deleting rules, a race of two
// writers on the routing version, shard ranges in the snapshot, an unfinished
// operation blocking a tablegroup's routing, the default tablegroup guard, and
// EnsureImportTarget's refusal of a source that is not a foreign tablegroup.
// Every operation fences the tablegroups it routes before changing rules.
//
// Uses an isolated shard: it writes catalog rows.
func TestRoutingRules_RPCs(t *testing.T) {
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
	pc := newRoutingClients(t, primary.Multipooler.GrpcPort)
	sc := newRoutingClients(t, standbys[0].Multipooler.GrpcPort)
	db := connectToPostgresViaSocket(t, getPostgresSocketPath(primary.Pgctld.PoolerDir), primary.Pgctld.PgPort)
	defer db.Close()
	ctx := t.Context()

	t.Run("empty routing", func(t *testing.T) {
		snap := pc.snapshot(t)
		assert.Zero(t, snap.GetRoutingVersion())
		assert.Empty(t, snap.GetRules())
	})

	t.Run("only the catalog primary serves routing", func(t *testing.T) {
		_, err := sc.manager.GetRoutingSnapshot(ctx, &mdpb.GetRoutingSnapshotRequest{})
		assert.Equal(t, codes.Unavailable, status.Code(err), "standby snapshot: %v", err)
		_, err = sc.manager.SetRoutingRules(ctx, &mdpb.SetRoutingRulesRequest{
			Database: routingE2EDatabase, OperationId: routingImportOp, Rules: []*mdpb.ShardRoutingRuleSpec{shardSpec("default", "srctg", "0-inf")},
		})
		assert.Equal(t, codes.Unavailable, status.Code(err), "standby set: %v", err)
		_, err = sc.manager.FenceScopes(ctx, &mdpb.FenceScopesRequest{
			Database: routingE2EDatabase, OperationId: routingImportOp, Scopes: []*mdpb.FenceScopeSpec{fenceSpec("default", "")},
		})
		assert.Equal(t, codes.Unavailable, status.Code(err), "standby fence: %v", err)
		_, err = sc.manager.EnsureImportTarget(ctx, &mdpb.EnsureImportTargetRequest{
			Database: routingE2EDatabase, OperationId: routingImportOp, Tablegroup: "srctg",
		})
		assert.Equal(t, codes.Unavailable, status.Code(err), "standby ensure: %v", err)
		_, err = pc.manager.SetRoutingRules(ctx, &mdpb.SetRoutingRulesRequest{
			Database: "otherdb", OperationId: routingImportOp, Rules: []*mdpb.ShardRoutingRuleSpec{shardSpec("default", "srctg", "0-inf")},
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "another database: %v", err)
	})

	t.Run("operation id must be a uuid", func(t *testing.T) {
		_, err := pc.manager.SetRoutingRules(ctx, &mdpb.SetRoutingRulesRequest{
			Database: routingE2EDatabase, OperationId: "not-a-uuid", Rules: []*mdpb.ShardRoutingRuleSpec{shardSpec("default", "srctg", "0-inf")},
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "set: %v", err)
		_, err = pc.manager.EnsureImportTarget(ctx, &mdpb.EnsureImportTargetRequest{
			Database: routingE2EDatabase, OperationId: "not-a-uuid", Tablegroup: "srctg",
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "ensure: %v", err)
	})

	t.Run("set, retry and snapshot the import rule", func(t *testing.T) {
		_, err := db.ExecContext(ctx, importFixture)
		require.NoError(t, err)

		req := &mdpb.SetRoutingRulesRequest{
			Database: routingE2EDatabase, OperationId: routingImportOp,
			Rules: []*mdpb.ShardRoutingRuleSpec{shardSpec("default", "srctg", "0-inf")}, ExpectedRoutingVersion: 0,
		}
		// Neither side is fenced yet.
		_, err = pc.manager.SetRoutingRules(ctx, req)
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Contains(t, err.Error(), `shard "0-inf" of tablegroup "default" is not fenced by operation `+routingImportOp)

		version := pc.fence(t, routingImportOp, 0, fenceSpec("default", ""), fenceSpec("srctg", ""))
		require.Equal(t, int64(1), version, "one call fences both sides at one version")
		req.ExpectedRoutingVersion = version
		resp, err := pc.manager.SetRoutingRules(ctx, req)
		require.NoError(t, err)
		assert.Equal(t, int64(2), resp.GetRoutingVersion())

		// A retry with the same, now stale, expected version succeeds and
		// changes nothing.
		resp, err = pc.manager.SetRoutingRules(ctx, req)
		require.NoError(t, err)
		assert.Equal(t, int64(2), resp.GetRoutingVersion())

		snap := pc.snapshot(t)
		assert.Equal(t, int64(2), snap.GetRoutingVersion())
		assert.Zero(t, snap.GetPlanEpoch(), "a rule from one shard to one shard keeps plans valid")
		require.Len(t, snap.GetRules(), 1)
		rule := snap.GetRules()[0]
		assert.Equal(t, routingImportOp, rule.GetOperationId())
		assert.Equal(t, shardingcatalogpb.RoutingRuleScope_ROUTING_RULE_SCOPE_TABLEGROUP, rule.GetScope())
		assert.Equal(t, "default", rule.GetFromTablegroup())
		assert.Equal(t, "srctg", rule.GetToTablegroup())
		assert.Equal(t, "0-inf", rule.GetToShard())
		assert.Empty(t, rule.GetToKeyRange().GetStart())
		assert.Empty(t, rule.GetToKeyRange().GetEnd())
		assert.Equal(t, int64(2), rule.GetCreatedVersion())
	})

	t.Run("two writers race on the routing version", func(t *testing.T) {
		_, err := db.ExecContext(ctx, splitFixture)
		require.NoError(t, err)
		// Each split fences the shard it splits and the two halves, in one
		// call.
		version := pc.snapshot(t).GetRoutingVersion()
		for _, tc := range []struct{ op, tg string }{{routingSplitOpA, "commerce"}, {routingSplitOpB, "orders"}} {
			version = pc.fence(t, tc.op, version, fenceSpec(tc.tg, "0-80"), fenceSpec(tc.tg, "0-40"), fenceSpec(tc.tg, "40-80"))
		}
		require.Equal(t, int64(4), version)

		// Hold the catalog_state lock so both writers block on it, then let
		// them go: the first to get it commits version 5, the second then
		// reads version 5 and must fail its expected version of 4.
		lockTx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = lockTx.Rollback() }()
		_, err = lockTx.ExecContext(ctx, `SELECT 1 FROM multigres.catalog_state FOR UPDATE`)
		require.NoError(t, err)

		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, tc := range []struct{ op, tg string }{{routingSplitOpA, "commerce"}, {routingSplitOpB, "orders"}} {
			wg.Go(func() {
				_, errs[i] = pc.manager.SetRoutingRules(ctx, &mdpb.SetRoutingRulesRequest{
					Database: routingE2EDatabase, OperationId: tc.op, ExpectedRoutingVersion: version,
					Rules: []*mdpb.ShardRoutingRuleSpec{shardSpec(tc.tg, tc.tg, "0-40"), shardSpec(tc.tg, tc.tg, "40-80")},
				})
			})
		}
		waitForCatalogStateWaiters(t, db, 2)
		require.NoError(t, lockTx.Rollback())
		wg.Wait()

		var won, lost int
		for _, err := range errs {
			if err == nil {
				won++
				continue
			}
			lost++
			assert.Equal(t, codes.FailedPrecondition, status.Code(err))
			assert.Contains(t, err.Error(), "routing version is 5, expected 4")
		}
		assert.Equal(t, 1, won, "exactly one writer commits: %v", errs)
		assert.Equal(t, 1, lost)

		snap := pc.snapshot(t)
		assert.Equal(t, int64(5), snap.GetRoutingVersion())
		require.Len(t, snap.GetRules(), 3)
		ranges := map[string][2][]byte{}
		for _, r := range snap.GetRules()[1:] {
			ranges[r.GetToShard()] = [2][]byte{r.GetToKeyRange().GetStart(), r.GetToKeyRange().GetEnd()}
		}
		assert.Equal(t, map[string][2][]byte{
			"0-40":  {nil, {0x40}},
			"40-80": {{0x40}, {0x80}},
		}, ranges, "shard ranges round-trip through the snapshot")
	})

	t.Run("delete rules", func(t *testing.T) {
		version := pc.snapshot(t).GetRoutingVersion()
		for _, op := range []string{routingSplitOpA, routingSplitOpB, routingImportOp} {
			resp, err := pc.manager.DeleteRoutingRules(ctx, &mdpb.DeleteRoutingRulesRequest{
				Database: routingE2EDatabase, OperationId: op, ExpectedRoutingVersion: version,
			})
			require.NoError(t, err, "delete %s", op)
			version = resp.GetRoutingVersion()
		}
		snap := pc.snapshot(t)
		assert.Empty(t, snap.GetRules())
		assert.Equal(t, int64(7), snap.GetRoutingVersion(), "two deletes changed routing; the losing writer's had nothing to delete")
	})

	t.Run("an unfinished operation on a tablegroup blocks routing it", func(t *testing.T) {
		// Another operation on srctg, such as its creation, is still running.
		_, err := db.ExecContext(ctx, `INSERT INTO multigres.operation (operation_id, kind, state, request)
			SELECT $1::uuid, 'create_tablegroup', 'creating',
				jsonb_build_object('tablegroup_id', tablegroup_id, 'name', name, 'shards', jsonb_build_array('0-inf'))
			FROM multigres.tablegroup WHERE name = 'srctg'`, routingCreateOp)
		require.NoError(t, err)

		version := pc.snapshot(t).GetRoutingVersion()
		req := &mdpb.SetRoutingRulesRequest{
			Database: routingE2EDatabase, OperationId: routingImportOp, ExpectedRoutingVersion: version,
			Rules: []*mdpb.ShardRoutingRuleSpec{shardSpec("default", "srctg", "0-inf")},
		}
		_, err = pc.manager.SetRoutingRules(ctx, req)
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Contains(t, err.Error(), `tablegroup "srctg" is the subject of operation `+routingCreateOp)

		// Once that operation is done, the import, which still holds its
		// fences, may route the tablegroup.
		_, err = db.ExecContext(ctx, `UPDATE multigres.operation SET state = 'done' WHERE operation_id = $1::uuid`, routingCreateOp)
		require.NoError(t, err)
		resp, err := pc.manager.SetRoutingRules(ctx, req)
		require.NoError(t, err)
		resp2, err := pc.manager.DeleteRoutingRules(ctx, &mdpb.DeleteRoutingRulesRequest{
			Database: routingE2EDatabase, OperationId: routingImportOp, ExpectedRoutingVersion: resp.GetRoutingVersion(),
		})
		require.NoError(t, err)
		assert.Equal(t, version+2, resp2.GetRoutingVersion())
	})

	t.Run("default tablegroup with a table cannot be routed", func(t *testing.T) {
		_, err := db.ExecContext(ctx, `INSERT INTO multigres.tablegroup_table (schema_name, table_name, tablegroup_id)
			SELECT 'public', 'routing_e2e', tablegroup_id FROM multigres.tablegroup WHERE name = 'default'`)
		require.NoError(t, err)
		_, err = pc.manager.SetRoutingRules(ctx, &mdpb.SetRoutingRulesRequest{
			Database: routingE2EDatabase, OperationId: routingImportOp, ExpectedRoutingVersion: pc.snapshot(t).GetRoutingVersion(),
			Rules: []*mdpb.ShardRoutingRuleSpec{shardSpec("default", "srctg", "0-inf")},
		})
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Contains(t, err.Error(), "registered tables")
	})

	t.Run("an import source must be a foreign tablegroup", func(t *testing.T) {
		ensure := func(op, tablegroup string) error {
			_, err := pc.manager.EnsureImportTarget(ctx, &mdpb.EnsureImportTargetRequest{
				Database: routingE2EDatabase, OperationId: op, Tablegroup: tablegroup,
			})
			return err
		}
		countOperations := func(op string) (n int) {
			require.NoError(t, db.QueryRow(`SELECT count(*) FROM multigres.operation WHERE operation_id = $1::uuid`, op).Scan(&n))
			return n
		}
		tablegroups := func() (n int) {
			require.NoError(t, db.QueryRow(`SELECT count(*) FROM multigres.tablegroup`).Scan(&n))
			return n
		}
		// Tablegroups that are not served from an external database, as the
		// ways a catalog can have one: a managed tablegroup, a tablegroup
		// still being created, a shard that was retired, a sharded layout,
		// and one that is foreign and active (foreigntg). Each foreign one has
		// a connection of its own, as a connection serves one tablegroup.
		_, err := db.ExecContext(ctx, `
INSERT INTO multigres.tablegroup (name, state) VALUES
	('foreigntg', 'active'), ('managedtg', 'active'), ('creatingtg', 'creating'), ('retiredtg', 'active'), ('shardedtg', 'active');
INSERT INTO multigres.connections (name, dsn)
SELECT name || '-src', 'host=127.0.0.1 port=1 dbname=postgres user=postgres'
FROM multigres.tablegroup WHERE name IN ('foreigntg', 'creatingtg', 'retiredtg', 'shardedtg');
INSERT INTO multigres.foreign_tablegroup (tablegroup_id, connection_id)
SELECT tg.tablegroup_id, c.connection_id
FROM multigres.tablegroup tg JOIN multigres.connections c ON c.name = tg.name || '-src'
WHERE tg.name IN ('foreigntg', 'creatingtg', 'retiredtg', 'shardedtg');
INSERT INTO multigres.shard (tablegroup_id, shard_name, range_start, range_end, state)
SELECT tg.tablegroup_id, s.name, s.range_start, s.range_end, s.state
FROM multigres.tablegroup tg JOIN (VALUES
	('foreigntg',  '0-inf', NULL,          NULL,          'active'),
	('managedtg',  '0-inf', NULL,          NULL,          'active'),
	('creatingtg', '0-inf', NULL,          NULL,          'preparing'),
	('retiredtg',  '0-inf', NULL,          NULL,          'retired'),
	('shardedtg',  '0-80',  NULL,          '\x80'::bytea, 'active'),
	('shardedtg',  '80-inf', '\x80'::bytea, NULL,          'active')
) AS s (tg, name, range_start, range_end, state) ON s.tg = tg.name`)
		require.NoError(t, err)
		before := tablegroups()

		for _, tc := range []struct {
			tablegroup string
			code       codes.Code
			contains   string
		}{
			{"nosuchtg", codes.NotFound, "CREATE FOREIGN TABLEGROUP nosuchtg CONNECTION"},
			{"managedtg", codes.FailedPrecondition, "is not a foreign tablegroup"},
			{"creatingtg", codes.FailedPrecondition, "is creating, not active"},
			{"retiredtg", codes.FailedPrecondition, "is retired, not active"},
			{"shardedtg", codes.FailedPrecondition, "has 2 shards"},
			{"default", codes.InvalidArgument, "cannot target the default tablegroup"},
		} {
			err := ensure(routingEnsuredImportOp, tc.tablegroup)
			require.Error(t, err, tc.tablegroup)
			assert.Equal(t, tc.code, status.Code(err), "%s: %v", tc.tablegroup, err)
			assert.Contains(t, err.Error(), tc.contains, tc.tablegroup)
			assert.Zero(t, countOperations(routingEnsuredImportOp), "%s: a refused import must not leave an operation", tc.tablegroup)
		}
		assert.Equal(t, before, tablegroups(), "EnsureImportTarget must not create a tablegroup")

		// An import of a foreign tablegroup creates its operation once and
		// writes nothing else, so it advances no version.
		version := pc.snapshot(t).GetRoutingVersion()
		for range 2 {
			require.NoError(t, ensure(routingEnsuredImportOp, "foreigntg"))
		}
		var kind, opState, name string
		require.NoError(t, db.QueryRow(`SELECT kind, state, request->>'name' FROM multigres.operation WHERE operation_id = $1::uuid`,
			routingEnsuredImportOp).Scan(&kind, &opState, &name))
		assert.Equal(t, "import", kind)
		assert.Equal(t, "preparing", opState)
		assert.Equal(t, "foreigntg", name)
		assert.Equal(t, 1, countOperations(routingEnsuredImportOp))
		assert.Equal(t, version, pc.snapshot(t).GetRoutingVersion(), "an operation row is not in the routing snapshot")

		// The import the fixture made exists: ensuring it again changes
		// nothing, and a second import into its tablegroup is refused.
		require.NoError(t, ensure(routingImportOp, "srctg"))
		err = ensure(routingSecondImportOp, "srctg")
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Contains(t, err.Error(), "is already the target of operation "+routingImportOp)
		assert.Zero(t, countOperations(routingSecondImportOp))
	})
}

// waitForCatalogStateWaiters waits until n sessions are blocked taking the
// catalog_state row lock of a routing rule write.
func waitForCatalogStateWaiters(t *testing.T, db *sql.DB, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting int
		err := db.QueryRow(`SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query LIKE '%FROM multigres.catalog_state FOR UPDATE%'`).Scan(&waiting)
		return err == nil && waiting >= n
	}, 10*time.Second, 50*time.Millisecond, "both writers should wait for the catalog_state lock")
}
