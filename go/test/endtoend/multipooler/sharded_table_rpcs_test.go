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
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mdpb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// shardedTableFixture adds the two-shard tablegroup commerce and the
// one-shard tablegroup staging, as a finished CREATE TABLEGROUP leaves them,
// a tablegroup that is still being created, and a foreign tablegroup. None
// has a pooler: nothing here reaches a shard.
const shardedTableFixture = `
INSERT INTO multigres.tablegroup (name, state) VALUES ('commerce', 'active'), ('staging', 'active'), ('pending', 'creating'), ('external', 'active');
INSERT INTO multigres.connections (name, dsn, conninfo) VALUES
	('ext', 'not read', '{"host":["db.example.com"],"port":[5432],"dbname":"postgres","user":"app","password":"secret","sslmode":"require"}');
INSERT INTO multigres.foreign_tablegroup (tablegroup_id, connection_id)
SELECT tg.tablegroup_id, c.connection_id FROM multigres.tablegroup tg, multigres.connections c WHERE tg.name = 'external' AND c.name = 'ext';
INSERT INTO multigres.shard (tablegroup_id, shard_name, range_start, range_end, state)
SELECT tg.tablegroup_id, s.name, s.range_start, s.range_end, s.state
FROM multigres.tablegroup tg JOIN (VALUES
	('commerce', '0-80',   NULL,          '\x80'::bytea, 'active'),
	('commerce', '80-inf', '\x80'::bytea, NULL,          'active'),
	('commerce', '0-inf',  NULL,          NULL,          'retired'),
	('staging',  '0-inf',  NULL,          NULL,          'active'),
	('pending',  '0-inf',  NULL,          NULL,          'preparing'),
	('external', '0-inf',  NULL,          NULL,          'active')
) AS s (tablegroup, name, range_start, range_end, state) ON s.tablegroup = tg.name`

var commerceShards = []string{"0-80", "80-inf"}

// catalog reads the pooler's snapshot, after checking it validates as a
// gateway would.
func (c routingClients) catalog(t *testing.T) *shardingcatalog.Snapshot {
	t.Helper()
	resp, err := c.manager.GetShardingCatalog(t.Context(), &mdpb.GetShardingCatalogRequest{})
	require.NoError(t, err)
	s, err := shardingcatalog.New(resp.GetSnapshot())
	require.NoError(t, err, "the served snapshot validates")
	return s
}

// clientTransaction is the identity of a client transaction on the first
// shard of a tablegroup, as a gateway would read it there. No such
// transaction runs: the shards of this test have no pooler, so the catalog
// primary cannot ask what became of it and leaves its intents alone.
func clientTransaction(tablegroup, shard string, xactID int64) *mdpb.ShardTransaction {
	return &mdpb.ShardTransaction{
		Tablegroup: tablegroup, Shard: shard, XactId: xactID, XactStartUsec: 1_700_000_000_000_000 + xactID,
		ConsensusRule: &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
	}
}

// commerceTransaction is a client transaction on commerce's first shard.
func commerceTransaction(xactID int64) *mdpb.ShardTransaction {
	return clientTransaction("commerce", "0-80", xactID)
}

// begin records the intent of a registration or a removal in txn, and
// returns its id.
func (c routingClients) begin(ctx context.Context, txn *mdpb.ShardTransaction, change any) (int64, error) {
	req := &mdpb.BeginShardedTableChangeRequest{Transaction: txn}
	switch change := change.(type) {
	case *mdpb.ShardedTableRegistration:
		req.Change = &mdpb.BeginShardedTableChangeRequest_Register{Register: change}
	case *mdpb.ShardedTableRemoval:
		req.Change = &mdpb.BeginShardedTableChangeRequest_Unregister{Unregister: change}
	default:
		panic("begin takes a registration or a removal")
	}
	resp, err := c.manager.BeginShardedTableChange(ctx, req)
	return resp.GetIntentId(), err
}

func (c routingClients) commitIntents(ctx context.Context, ids ...int64) (*mdpb.CommitShardedTableChangesResponse, error) {
	return c.manager.CommitShardedTableChanges(ctx, &mdpb.CommitShardedTableChangesRequest{IntentIds: ids})
}

func (c routingClients) abortIntents(ctx context.Context, ids ...int64) error {
	_, err := c.manager.AbortShardedTableChanges(ctx, &mdpb.AbortShardedTableChangesRequest{IntentIds: ids})
	return err
}

// registerTable registers public.<table> in commerce, keyed by customer_id
// through the built-in hash index, as created on commerce's active shards.
func registerTable(table string) *mdpb.ShardedTableRegistration {
	return &mdpb.ShardedTableRegistration{
		Tablegroup: "commerce", SchemaName: "public", TableName: table,
		ShardKeyColumns: []string{"customer_id"}, ShardIndex: "hash", Shards: commerceShards,
	}
}

// unregisterTable removes public.<table>, as dropped on commerce's active
// shards by a gateway that planned the drop on the current snapshot: it
// names the table by the id the snapshot has for it. A table the snapshot
// does not have gets an id no table has.
func (c routingClients) unregisterTable(t *testing.T, table string) *mdpb.ShardedTableRemoval {
	t.Helper()
	id := int64(1 << 40)
	if registered, ok := c.catalog(t).Table("public", table); ok {
		id = registered.ID()
	}
	return &mdpb.ShardedTableRemoval{SchemaName: "public", TableName: table, TableId: id, Shards: commerceShards}
}

// intentIDs returns the ids of the recorded intents, in order.
func intentIDs(t *testing.T, db *sql.DB) []int64 {
	t.Helper()
	var ids []int64
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT coalesce(array_agg(intent_id ORDER BY intent_id), '{}') FROM multigres.table_intent`).Scan(pq.Array(&ids)))
	return ids
}

// requireObjectInUse requires err to be the refusal of something a
// transaction that has not ended is using: FAILED_PRECONDITION, with the
// SQLSTATE a client sees.
func requireObjectInUse(t *testing.T, err error, text string) {
	t.Helper()
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	assert.Equal(t, mterrors.PgSSObjectInUse, mterrors.ExtractSQLSTATE(mterrors.FromGRPC(err)), "%v", err)
	assert.Contains(t, err.Error(), text)
}

// TestShardedTable_RPCs drives BeginShardedTableChange,
// CommitShardedTableChanges and AbortShardedTableChanges against a real
// catalog: that an intent reserves a table's name and its tablegroup without
// changing what gateways route by, that committing the intents of a
// transaction registers its tables together or not at all, what the catalog
// refuses, and what is left when a transaction gives an intent up.
//
// Uses an isolated shard: it writes catalog rows.
func TestShardedTable_RPCs(t *testing.T) {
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

	_, err := db.ExecContext(ctx, shardedTableFixture)
	require.NoError(t, err)

	start := pc.catalog(t)
	base, baseEpoch := start.RoutingVersion(), start.PlanEpoch()

	t.Run("a catalog has the hash shard index", func(t *testing.T) {
		resp, err := pc.manager.GetShardingCatalog(ctx, &mdpb.GetShardingCatalogRequest{})
		require.NoError(t, err)
		indexes := resp.GetSnapshot().GetShardIndices()
		require.Len(t, indexes, 1, "the snapshot lists the built-in hash shard index and no other")
		assert.Equal(t, "hash", indexes[0].GetName())
		assert.Equal(t, "hash", indexes[0].GetType())
		assert.Equal(t, shardingcatalogpb.ShardIndexState_SHARD_INDEX_STATE_ACTIVE, indexes[0].GetState())
		assert.Empty(t, resp.GetSnapshot().GetTables())
	})

	t.Run("only the catalog primary changes sharded tables", func(t *testing.T) {
		// A standby refuses the writes as it refuses CREATE TABLEGROUP.
		_, err := sc.begin(ctx, commerceTransaction(100), registerTable("orders"))
		assert.Equal(t, codes.FailedPrecondition, status.Code(err), "begin on the standby: %v", err)
		_, err = sc.commitIntents(ctx, 1)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err), "commit on the standby: %v", err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(sc.abortIntents(ctx, 1)), "abort on the standby")
	})

	t.Run("what the catalog refuses", func(t *testing.T) {
		for name, tc := range map[string]struct {
			change func(*mdpb.ShardedTableRegistration)
			code   codes.Code
			text   string
		}{
			"an unknown tablegroup": {
				func(r *mdpb.ShardedTableRegistration) { r.Tablegroup = "nowhere" },
				codes.NotFound, `tablegroup "nowhere" does not exist`,
			},
			"a tablegroup that is still being created": {
				func(r *mdpb.ShardedTableRegistration) { r.Tablegroup = "pending" },
				codes.FailedPrecondition, `tablegroup "pending" is creating, not active`,
			},
			"the default tablegroup": {
				func(r *mdpb.ShardedTableRegistration) { r.Tablegroup = "default" },
				codes.InvalidArgument, "cannot have a shard key",
			},
			"a foreign tablegroup": {
				func(r *mdpb.ShardedTableRegistration) { r.Tablegroup = "external"; r.Shards = []string{"0-inf"} },
				codes.FailedPrecondition, `tablegroup "external" is a foreign tablegroup`,
			},
			"an unknown shard index": {
				func(r *mdpb.ShardedTableRegistration) { r.ShardIndex = "nothing" },
				codes.NotFound, `shard index "nothing" does not exist`,
			},
			"more columns than the shard index takes": {
				func(r *mdpb.ShardedTableRegistration) { r.ShardKeyColumns = []string{"customer_id", "id"} },
				codes.FailedPrecondition, `shard index "hash" takes one column, not 2`,
			},
			"a key column named twice": {
				func(r *mdpb.ShardedTableRegistration) { r.ShardKeyColumns = []string{"id", "id"} },
				codes.InvalidArgument, `column "id" appears twice`,
			},
			"a statement that runs on shards that are not the active ones": {
				// The retired 0-inf shard is not one of them.
				func(r *mdpb.ShardedTableRegistration) { r.Shards = []string{"0-inf"} },
				codes.Aborted, `the active shards of tablegroup "commerce" are [0-80 80-inf], and the statement runs on [0-inf]`,
			},
			"a statement that runs on one shard of two": {
				func(r *mdpb.ShardedTableRegistration) { r.Shards = []string{"0-80"} },
				codes.Aborted, `the statement runs on [0-80]`,
			},
		} {
			t.Run(name, func(t *testing.T) {
				r := registerTable("orders")
				tc.change(r)
				// The gateway's transaction is on the first of the shards
				// it runs the statement on.
				_, err := pc.begin(ctx, clientTransaction(r.Tablegroup, r.Shards[0], 100), r)
				require.Error(t, err)
				assert.Equal(t, tc.code, status.Code(err), "%v", err)
				assert.Contains(t, err.Error(), tc.text)
			})
		}
		_, err := pc.manager.BeginShardedTableChange(ctx, &mdpb.BeginShardedTableChangeRequest{})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "no transaction: %v", err)
		_, err = pc.begin(ctx, commerceTransaction(100), &mdpb.ShardedTableRegistration{
			Tablegroup: "staging", SchemaName: "public", TableName: "orders",
			ShardKeyColumns: []string{"customer_id"}, ShardIndex: "hash", Shards: []string{"0-inf"},
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "a transaction on another tablegroup's shard: %v", err)
		_, err = pc.commitIntents(ctx)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "nothing to commit: %v", err)
		assert.Equal(t, codes.InvalidArgument, status.Code(pc.abortIntents(ctx)), "nothing to abort")

		assert.Empty(t, intentIDs(t, db), "a refused call records nothing")
		assert.Equal(t, base, pc.catalog(t).RoutingVersion(), "and advances nothing")
	})

	var orders, invoices int64
	t.Run("an intent reserves the table's name and changes no snapshot", func(t *testing.T) {
		txn := commerceTransaction(100)
		first, err := pc.begin(ctx, txn, registerTable("orders"))
		require.NoError(t, err)
		require.Positive(t, first)

		// What the catalog keeps of the statement and of its transaction.
		var kind, schema, table, tablegroup, shard, keyName, columns string
		var xactID, xactStart, term, subterm int64
		require.NoError(t, db.QueryRowContext(ctx, `SELECT i.kind, i.schema_name, i.table_name, tg.name, s.shard_name,
				i.shard_key_name, i.shard_key_columns::text, i.xact_id, i.xact_start_usec, i.coordinator_term, i.leader_subterm
			FROM multigres.table_intent i
			JOIN multigres.tablegroup tg ON tg.tablegroup_id = i.tablegroup_id
			JOIN multigres.shard s ON s.shard_id = i.shard_id
			WHERE i.intent_id = $1`, first).Scan(&kind, &schema, &table, &tablegroup, &shard, &keyName, &columns, &xactID, &xactStart, &term, &subterm))
		assert.Equal(t, []string{"create", "public", "orders", "commerce", "0-80", "orders_shard_key", `["customer_id"]`},
			[]string{kind, schema, table, tablegroup, shard, keyName, columns}, "an unnamed key is named after its table")
		assert.Equal(t, []int64{txn.XactId, txn.XactStartUsec, 1, 0}, []int64{xactID, xactStart, term, subterm})

		// Gateways route by the snapshot, which has no table the client may
		// still roll back.
		snap := pc.catalog(t)
		assert.Equal(t, base, snap.RoutingVersion(), "an intent advances no version")
		_, registered := snap.Table("public", "orders")
		assert.False(t, registered)

		// Another transaction is refused the name, at once.
		began := time.Now()
		_, err = pc.begin(ctx, commerceTransaction(200), registerTable("orders"))
		requireObjectInUse(t, err, `table "public"."orders" is being created by another transaction`)
		assert.Less(t, time.Since(began), 3*time.Second, "the call waited for the other transaction")
		ifNotExists := registerTable("orders")
		ifNotExists.IfNotExists = true
		_, err = pc.begin(ctx, commerceTransaction(200), ifNotExists)
		requireObjectInUse(t, err, "is being created by another transaction")

		// The transaction itself is not: a call it repeats, after a lost
		// answer or a rollback to a savepoint, takes the place of its own
		// intent.
		orders, err = pc.begin(ctx, txn, registerTable("orders"))
		require.NoError(t, err)
		assert.NotEqual(t, first, orders)
		assert.Equal(t, []int64{orders}, intentIDs(t, db), "one intent holds the name")

		// The shard of commerce the intent names has no pooler to ask about
		// the transaction: the catalog primary leaves an intent it cannot
		// check where it is.
		for deadline := time.Now().Add(8 * time.Second); time.Now().Before(deadline); time.Sleep(time.Second) {
			require.Equal(t, []int64{orders}, intentIDs(t, db), "an intent whose shard cannot be asked was deleted")
		}
	})

	t.Run("committing a transaction's intents registers its tables together", func(t *testing.T) {
		named := registerTable("invoices")
		named.ShardKeyName = "by_customer"
		var err error
		invoices, err = pc.begin(ctx, commerceTransaction(100), named)
		require.NoError(t, err)

		// One of the two is not recorded: neither table is registered.
		_, err = pc.commitIntents(ctx, orders, invoices, invoices+1000)
		assert.Equal(t, codes.NotFound, status.Code(err), "%v", err)
		assert.Equal(t, []int64{orders, invoices}, intentIDs(t, db), "a refused commit leaves the intents")
		assert.Equal(t, base, pc.catalog(t).RoutingVersion())

		resp, err := pc.commitIntents(ctx, orders, invoices)
		require.NoError(t, err)
		assert.Equal(t, base+1, resp.GetRoutingVersion(), "one call advances the version once")
		assert.Equal(t, baseEpoch+1, resp.GetPlanEpoch(), "a new sharded table invalidates plans")
		assert.Empty(t, intentIDs(t, db), "the intents are gone with the commit")

		snap := pc.catalog(t)
		assert.Equal(t, base+1, snap.RoutingVersion())
		assert.Equal(t, baseEpoch+1, snap.PlanEpoch())
		got, ok := snap.Table("public", "orders")
		require.True(t, ok)
		assert.Equal(t, "commerce", got.TableGroup().Name())
		key := got.PrimaryShardKey()
		require.NotNil(t, key)
		assert.Equal(t, "orders_shard_key", key.Name())
		assert.Equal(t, []string{"customer_id"}, key.Columns())
		assert.Equal(t, "hash", key.ShardIndex().Name())
		assert.Equal(t, shardingcatalogpb.ShardKeyState_SHARD_KEY_STATE_ACTIVE, key.State())
		got, ok = snap.Table("public", "invoices")
		require.True(t, ok)
		assert.Equal(t, "by_customer", got.PrimaryShardKey().Name())

		// The gateway's call cannot be applied twice.
		_, err = pc.commitIntents(ctx, orders, invoices)
		assert.Equal(t, codes.NotFound, status.Code(err), "%v", err)
		assert.Equal(t, base+1, pc.catalog(t).RoutingVersion())
	})

	t.Run("a registered name is taken", func(t *testing.T) {
		again := registerTable("orders")
		again.ShardKeyColumns = []string{"region"}
		_, err := pc.begin(ctx, commerceTransaction(300), again)
		assert.Equal(t, codes.AlreadyExists, status.Code(err), "%v", err)
		assert.Contains(t, err.Error(), `relation "orders" already exists`)

		// IF NOT EXISTS of a table the tablegroup has is a no-op on the
		// shards, whatever key the statement names: nothing to record.
		again.IfNotExists = true
		id, err := pc.begin(ctx, commerceTransaction(300), again)
		require.NoError(t, err)
		assert.Zero(t, id)
		assert.Empty(t, intentIDs(t, db))
	})

	t.Run("a removal is an intent until its transaction commits", func(t *testing.T) {
		txn := commerceTransaction(400)
		partly := pc.unregisterTable(t, "orders")
		partly.Shards = []string{"0-80"}
		_, err := pc.begin(ctx, txn, partly)
		assert.Equal(t, codes.Aborted, status.Code(err), "one shard of two: %v", err)
		unnamed := pc.unregisterTable(t, "orders")
		unnamed.TableId = 0
		_, err = pc.begin(ctx, txn, unnamed)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "no table id: %v", err)
		_, err = pc.begin(ctx, txn, pc.unregisterTable(t, "never_created"))
		assert.Equal(t, codes.Aborted, status.Code(err), "a table the catalog does not have: %v", err)
		stale := pc.unregisterTable(t, "orders")
		stale.TableId++
		_, err = pc.begin(ctx, txn, stale)
		assert.Equal(t, codes.Aborted, status.Code(err), "a table the catalog has under another id: %v", err)

		id, err := pc.begin(ctx, txn, pc.unregisterTable(t, "orders"))
		require.NoError(t, err)
		require.Positive(t, id)
		snap := pc.catalog(t)
		assert.Equal(t, base+1, snap.RoutingVersion())
		_, registered := snap.Table("public", "orders")
		assert.True(t, registered, "the table stays registered until the client commits")

		_, err = pc.begin(ctx, commerceTransaction(500), pc.unregisterTable(t, "orders"))
		requireObjectInUse(t, err, `table "public"."orders" is being dropped by another transaction`)
		repeated, err := pc.begin(ctx, txn, pc.unregisterTable(t, "orders"))
		require.NoError(t, err)
		assert.Equal(t, id, repeated, "the transaction's own removal stands")

		// CREATE TABLE IF NOT EXISTS is not answered as a no-op while the
		// table is being dropped: once the drop commits, the shards create
		// the table, and the statement would have left no intent for it.
		skipped := registerTable("orders")
		skipped.IfNotExists = true
		_, err = pc.begin(ctx, commerceTransaction(500), skipped)
		requireObjectInUse(t, err, `table "public"."orders" is being dropped by another transaction`)
		// The transaction that dropped it creates the table by its
		// statement, and so registers it in place of the removal.
		_, err = pc.begin(ctx, txn, skipped)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		require.ErrorContains(t, err, "of the same transaction")
		assert.Equal(t, []int64{id}, intentIDs(t, db), "a refusal records nothing")

		// The client rolls back: the table is as it was. A second abort
		// finds nothing to do.
		require.NoError(t, pc.abortIntents(ctx, id))
		require.NoError(t, pc.abortIntents(ctx, id))
		assert.Empty(t, intentIDs(t, db))
		_, registered = pc.catalog(t).Table("public", "orders")
		assert.True(t, registered)
		assert.Equal(t, base+1, pc.catalog(t).RoutingVersion(), "an abort advances nothing")
	})

	t.Run("a transaction drops a table and creates it again", func(t *testing.T) {
		// DROP TABLE invoices; CREATE TABLE invoices with another key, in one
		// client transaction.
		txn := commerceTransaction(600)
		before, ok := pc.catalog(t).Table("public", "invoices")
		require.True(t, ok)
		dropped, err := pc.begin(ctx, txn, pc.unregisterTable(t, "invoices"))
		require.NoError(t, err)

		// The name is the registered table's until the removal is named.
		again := registerTable("invoices")
		again.ShardKeyColumns = []string{"account_id"}
		_, err = pc.begin(ctx, txn, again)
		assert.Equal(t, codes.AlreadyExists, status.Code(err), "%v", err)
		again.ReplacesIntentId = dropped + 1000
		_, err = pc.begin(ctx, txn, again)
		assert.Equal(t, codes.NotFound, status.Code(err), "a removal that is not recorded: %v", err)
		again.ReplacesIntentId = dropped
		created, err := pc.begin(ctx, txn, again)
		require.NoError(t, err)

		// The name is free only once the removal is applied.
		_, err = pc.commitIntents(ctx, created)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "the registration alone: %v", err)
		_, err = pc.commitIntents(ctx, created, dropped)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "the registration first: %v", err)
		resp, err := pc.commitIntents(ctx, dropped, created)
		require.NoError(t, err)
		assert.Equal(t, base+2, resp.GetRoutingVersion())

		recreated, ok := pc.catalog(t).Table("public", "invoices")
		require.True(t, ok)
		assert.Equal(t, "invoices_shard_key", recreated.PrimaryShardKey().Name())
		assert.Equal(t, []string{"account_id"}, recreated.PrimaryShardKey().Columns())
		assert.NotEqual(t, before.ID(), recreated.ID(), "the table created again is a new table")

		var tables, keys, columns int
		require.NoError(t, db.QueryRowContext(ctx, `SELECT
			(SELECT count(*) FROM multigres.tablegroup_table),
			(SELECT count(*) FROM multigres.shard_key),
			(SELECT count(*) FROM multigres.shard_key_column)`).Scan(&tables, &keys, &columns))
		assert.Equal(t, []int{2, 2, 2}, []int{tables, keys, columns}, "the removal left no row of the first invoices behind")
		assert.Empty(t, intentIDs(t, db))

		// A registration cannot outlive the removal it depends on: rolling
		// back to before the DROP takes both.
		dropped, err = pc.begin(ctx, txn, pc.unregisterTable(t, "orders"))
		require.NoError(t, err)
		replacement := registerTable("orders")
		replacement.ReplacesIntentId = dropped
		_, err = pc.begin(ctx, txn, replacement)
		require.NoError(t, err)
		require.Len(t, intentIDs(t, db), 2)
		require.NoError(t, pc.abortIntents(ctx, dropped))
		assert.Empty(t, intentIDs(t, db))
	})

	t.Run("what a transaction gave up goes when it ends", func(t *testing.T) {
		// A commit takes with it every other intent of its transaction: the
		// statements the client rolled back to a savepoint, whose removal
		// may have failed.
		txn := commerceTransaction(700)
		payments, err := pc.begin(ctx, txn, registerTable("payments"))
		require.NoError(t, err)
		_, err = pc.begin(ctx, txn, registerTable("refunds"))
		require.NoError(t, err)
		// Another transaction's intent is not this one's to give up.
		other, err := pc.begin(ctx, commerceTransaction(800), registerTable("carts"))
		require.NoError(t, err)

		resp, err := pc.commitIntents(ctx, payments)
		require.NoError(t, err)
		assert.Equal(t, base+3, resp.GetRoutingVersion())
		assert.Equal(t, []int64{other}, intentIDs(t, db))
		snap := pc.catalog(t)
		_, registered := snap.Table("public", "payments")
		assert.True(t, registered)
		_, registered = snap.Table("public", "refunds")
		assert.False(t, registered, "an intent that was not committed registers nothing")

		// A commit that has only leftovers to delete changes no snapshot.
		_, err = pc.begin(ctx, txn, registerTable("refunds"))
		require.NoError(t, err)
		resp, err = pc.manager.CommitShardedTableChanges(ctx, &mdpb.CommitShardedTableChangesRequest{
			Transactions: []*mdpb.ShardTransaction{txn},
		})
		require.NoError(t, err)
		assert.Equal(t, base+3, resp.GetRoutingVersion(), "the version the catalog already had")
		assert.Equal(t, []int64{other}, intentIDs(t, db))

		// A rollback names the transaction, and every intent it has goes.
		_, err = pc.begin(ctx, commerceTransaction(800), registerTable("baskets"))
		require.NoError(t, err)
		_, err = pc.manager.AbortShardedTableChanges(ctx, &mdpb.AbortShardedTableChangesRequest{
			Transactions: []*mdpb.ShardTransaction{commerceTransaction(800), clientTransaction("commerce", "no-such-shard", 800)},
		})
		require.NoError(t, err)
		assert.Empty(t, intentIDs(t, db))
		assert.Equal(t, base+3, pc.catalog(t).RoutingVersion())
	})

	t.Run("a tablegroup with an intent is not dropped", func(t *testing.T) {
		// staging has no table yet: only the intent says a transaction is
		// creating one in it.
		txn := clientTransaction("staging", "0-inf", 900)
		creating := &mdpb.ShardedTableRegistration{
			Tablegroup: "staging", SchemaName: "public", TableName: "events",
			ShardKeyColumns: []string{"id"}, ShardIndex: "hash", Shards: []string{"0-inf"},
		}
		id, err := pc.begin(ctx, txn, creating)
		require.NoError(t, err)

		// The drop is refused at once: it does not wait for the transaction
		// with the catalog lock in hand.
		began := time.Now()
		_, err = pc.manager.DropTableGroup(ctx, &mdpb.DropTableGroupRequest{Name: "staging"})
		requireObjectInUse(t, err, `tablegroup "staging" is being used by a table change that has not finished`)
		assert.Less(t, time.Since(began), 3*time.Second, "the drop waited for the transaction")

		// CREATE TABLEGROUP of the same name answers at once too.
		_, err = pc.manager.CreateTableGroup(ctx, &mdpb.CreateTableGroupRequest{Name: "staging", Shards: []string{"0-inf"}})
		assert.Equal(t, codes.AlreadyExists, status.Code(err), "%v", err)

		// A tablegroup that has tables is refused for them first.
		_, err = pc.manager.DropTableGroup(ctx, &mdpb.DropTableGroupRequest{Name: "commerce"})
		assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
		require.ErrorContains(t, err, `tablegroup "commerce" contains 3 table(s)`)

		// The client rolls back, and the drop goes ahead.
		require.NoError(t, pc.abortIntents(ctx, id))
		resp, err := pc.manager.DropTableGroup(ctx, &mdpb.DropTableGroupRequest{Name: "staging"})
		require.NoError(t, err)
		assert.NotEmpty(t, resp.GetOperationId())

		// The tablegroup is dropping, or already gone: either way a
		// statement is told before it creates a table on its shards.
		_, err = pc.begin(ctx, txn, creating)
		require.Error(t, err)
		assert.Contains(t, []codes.Code{codes.FailedPrecondition, codes.NotFound}, status.Code(err), "%v", err)
		assert.Empty(t, intentIDs(t, db))
	})
}
