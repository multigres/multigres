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
	mdpb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// shardedTableFixture adds the two-shard tablegroup commerce, as a finished
// CREATE TABLEGROUP leaves it, a tablegroup that is still being created, a
// foreign tablegroup, and a role that owns nothing, to call
// multigres.lock_tablegroup as an application would.
const shardedTableFixture = `
INSERT INTO multigres.tablegroup (name, state) VALUES ('commerce', 'active'), ('pending', 'creating'), ('external', 'active');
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
	('pending',  '0-inf',  NULL,          NULL,          'preparing'),
	('external', '0-inf',  NULL,          NULL,          'active')
) AS s (tablegroup, name, range_start, range_end, state) ON s.tablegroup = tg.name;
CREATE ROLE sharded_table_app NOLOGIN`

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

// changeTables sends registrations and removals, in order, as one call.
func (c routingClients) changeTables(ctx context.Context, items ...any) (*mdpb.ChangeShardedTablesResponse, error) {
	req := &mdpb.ChangeShardedTablesRequest{}
	for _, item := range items {
		switch change := item.(type) {
		case *mdpb.ShardedTableRegistration:
			req.Changes = append(req.Changes, &mdpb.ShardedTableChange{Change: &mdpb.ShardedTableChange_Register{Register: change}})
		case *mdpb.ShardedTableRemoval:
			req.Changes = append(req.Changes, &mdpb.ShardedTableChange{Change: &mdpb.ShardedTableChange_Unregister{Unregister: change}})
		default:
			panic("changeTables takes registrations and removals")
		}
	}
	return c.manager.ChangeShardedTables(ctx, req)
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

// holdTableGroup opens a transaction as the application role and holds
// tablegroup in it with multigres.lock_tablegroup, as the gateway does for a
// client transaction that creates or drops a sharded table. It returns the
// transaction and the shards the function returned.
func holdTableGroup(t *testing.T, db *sql.DB, tablegroup string) (*sql.Tx, []string, error) {
	t.Helper()
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	_, err = tx.ExecContext(t.Context(), `SET LOCAL ROLE sharded_table_app`)
	require.NoError(t, err)
	var shards []string
	err = tx.QueryRowContext(t.Context(), `SELECT multigres.lock_tablegroup($1)`, tablegroup).Scan(pq.Array(&shards))
	return tx, shards, err
}

// TestShardedTable_RPCs drives ChangeShardedTables and
// multigres.lock_tablegroup against a real catalog: what a change writes,
// that the changes of a call commit together or not at all, what the catalog
// refuses, and that a transaction holding a tablegroup keeps it from being
// dropped without getting in the way of other transactions or of the catalog
// write its own commit makes.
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
		// A standby refuses the write as it refuses CREATE TABLEGROUP.
		_, err := sc.changeTables(ctx, registerTable("orders"))
		assert.Equal(t, codes.FailedPrecondition, status.Code(err), "standby: %v", err)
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
			"a table created on shards that are not the active ones": {
				// The retired 0-inf shard is not one of them.
				func(r *mdpb.ShardedTableRegistration) { r.Shards = []string{"0-inf"} },
				codes.Aborted, `the active shards of tablegroup "commerce" are [0-80 80-inf], and the statement ran on [0-inf]`,
			},
			"a table created on one shard of two": {
				func(r *mdpb.ShardedTableRegistration) { r.Shards = []string{"0-80"} },
				codes.Aborted, `the statement ran on [0-80]`,
			},
		} {
			t.Run(name, func(t *testing.T) {
				r := registerTable("orders")
				tc.change(r)
				_, err := pc.changeTables(ctx, r)
				require.Error(t, err)
				assert.Equal(t, tc.code, status.Code(err), "%v", err)
				assert.Contains(t, err.Error(), tc.text)
			})
		}
		_, err := pc.manager.ChangeShardedTables(ctx, &mdpb.ChangeShardedTablesRequest{})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "no changes: %v", err)

		refused := pc.catalog(t)
		assert.Equal(t, base, refused.RoutingVersion(), "a refused call advances nothing")
		_, registered := refused.Table("public", "orders")
		assert.False(t, registered)
	})

	t.Run("a call registers its tables together", func(t *testing.T) {
		invoices := registerTable("invoices")
		invoices.ShardKeyName = "by_customer"
		resp, err := pc.changeTables(ctx, registerTable("orders"), invoices)
		require.NoError(t, err)
		assert.Equal(t, base+1, resp.GetRoutingVersion(), "one call advances the version once")
		assert.Equal(t, baseEpoch+1, resp.GetPlanEpoch(), "a new sharded table invalidates plans")

		snap := pc.catalog(t)
		assert.Equal(t, base+1, snap.RoutingVersion())
		assert.Equal(t, baseEpoch+1, snap.PlanEpoch())
		orders, ok := snap.Table("public", "orders")
		require.True(t, ok)
		assert.Equal(t, "commerce", orders.TableGroup().Name())
		key := orders.PrimaryShardKey()
		require.NotNil(t, key)
		assert.Equal(t, "orders_shard_key", key.Name(), "an unnamed key is named after its table")
		assert.Equal(t, []string{"customer_id"}, key.Columns())
		assert.Equal(t, "hash", key.ShardIndex().Name())
		assert.Equal(t, shardingcatalogpb.ShardKeyState_SHARD_KEY_STATE_ACTIVE, key.State())
		invoices2, ok := snap.Table("public", "invoices")
		require.True(t, ok)
		assert.Equal(t, "by_customer", invoices2.PrimaryShardKey().Name())
	})

	t.Run("a refused change takes the rest of its call with it", func(t *testing.T) {
		// payments is fine; orders is already registered, with another key.
		orders := registerTable("orders")
		orders.ShardKeyColumns = []string{"region"}
		_, err := pc.changeTables(ctx, registerTable("payments"), orders)
		assert.Equal(t, codes.AlreadyExists, status.Code(err), "%v", err)
		assert.Contains(t, err.Error(), `relation "orders" already exists`)

		snap := pc.catalog(t)
		assert.Equal(t, base+1, snap.RoutingVersion())
		_, registered := snap.Table("public", "payments")
		assert.False(t, registered, "the registration before the refused one did not commit")
	})

	t.Run("a change that finds its work done writes nothing", func(t *testing.T) {
		// A call whose answer was lost is repeated as it was sent: the
		// tables are registered exactly as it describes them.
		invoices := registerTable("invoices")
		invoices.ShardKeyName = "by_customer"
		reversed := registerTable("orders")
		reversed.Shards = []string{"80-inf", "0-80"}
		resp, err := pc.changeTables(ctx, reversed, invoices)
		require.NoError(t, err)
		assert.Equal(t, base+1, resp.GetRoutingVersion(), "the version the catalog already had")

		again := registerTable("orders")
		again.ShardKeyColumns = []string{"region"}
		again.IfNotExists = true
		resp, err = pc.changeTables(ctx, again, pc.unregisterTable(t, "never_created"))
		require.NoError(t, err)
		assert.Equal(t, base+1, resp.GetRoutingVersion(), "the version the catalog already had")
		assert.Equal(t, baseEpoch+1, resp.GetPlanEpoch())
		assert.Equal(t, base+1, pc.catalog(t).RoutingVersion(), "gateways are not told to refetch an unchanged snapshot")
	})

	t.Run("a removal names the shards the table was dropped on", func(t *testing.T) {
		partly := pc.unregisterTable(t, "orders")
		partly.Shards = []string{"0-80"}
		_, err := pc.changeTables(ctx, partly)
		assert.Equal(t, codes.Aborted, status.Code(err), "one shard of two: %v", err)

		unnamed := pc.unregisterTable(t, "orders")
		unnamed.TableId = 0
		_, err = pc.changeTables(ctx, unnamed)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "no table id: %v", err)

		_, registered := pc.catalog(t).Table("public", "orders")
		assert.True(t, registered, "a refused removal leaves the table")
	})

	t.Run("the changes of a call are applied in order", func(t *testing.T) {
		// DROP TABLE invoices; CREATE TABLE invoices with another key, in one
		// client transaction.
		invoices := registerTable("invoices")
		invoices.ShardKeyColumns = []string{"account_id"}
		dropped := pc.unregisterTable(t, "invoices")
		resp, err := pc.changeTables(ctx, dropped, invoices)
		require.NoError(t, err)
		assert.Equal(t, base+2, resp.GetRoutingVersion())

		// The answer to a removal is lost, another transaction creates the
		// table again, and the gateway repeats the removal: it named the
		// table it dropped by id, so the new table stays.
		resp, err = pc.changeTables(ctx, dropped)
		require.NoError(t, err)
		assert.Equal(t, base+2, resp.GetRoutingVersion(), "the repeat changed nothing")

		recreated, ok := pc.catalog(t).Table("public", "invoices")
		require.True(t, ok)
		assert.Equal(t, "invoices_shard_key", recreated.PrimaryShardKey().Name())
		assert.Equal(t, []string{"account_id"}, recreated.PrimaryShardKey().Columns())
		assert.NotEqual(t, dropped.GetTableId(), recreated.ID(), "the table created again is a new table")

		var tables, keys, columns int
		require.NoError(t, db.QueryRowContext(ctx, `SELECT
			(SELECT count(*) FROM multigres.tablegroup_table),
			(SELECT count(*) FROM multigres.shard_key),
			(SELECT count(*) FROM multigres.shard_key_column)`).Scan(&tables, &keys, &columns))
		assert.Equal(t, []int{2, 2, 2}, []int{tables, keys, columns}, "the removal left no row of the first invoices behind")
	})

	t.Run("an application role holds a tablegroup and reads nothing else", func(t *testing.T) {
		tx, shards, err := holdTableGroup(t, db, "commerce")
		require.NoError(t, err)
		assert.Equal(t, commerceShards, shards, "the active shards, in range order, without the retired one")

		// The function is the role's whole access to the catalog.
		_, err = tx.ExecContext(ctx, `SAVEPOINT before_read`)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, `SELECT 1 FROM multigres.tablegroup`)
		assert.Equal(t, mterrors.PgSSInsufficientPrivilege, sqlState(err), "a direct read: %v", err)
		_, err = tx.ExecContext(ctx, `ROLLBACK TO before_read`)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, `SELECT 1 FROM multigres.tablegroup WHERE name = 'commerce' FOR SHARE`)
		assert.Equal(t, mterrors.PgSSInsufficientPrivilege, sqlState(err), "a direct lock: %v", err)
		require.NoError(t, tx.Rollback())

		_, _, err = holdTableGroup(t, db, "nowhere")
		assert.Equal(t, mterrors.PgSSUndefinedObject, sqlState(err), "an unknown tablegroup: %v", err)
		_, _, err = holdTableGroup(t, db, "pending")
		assert.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, sqlState(err), "a tablegroup being created: %v", err)
		require.ErrorContains(t, err, `tablegroup "pending" is creating, not active`)
		// A foreign tablegroup holds no sharded tables, so there is nothing
		// to hold it for, and a hold would only keep it from being dropped.
		_, _, err = holdTableGroup(t, db, "external")
		assert.Equal(t, mterrors.PgSSWrongObjectType, sqlState(err), "a foreign tablegroup: %v", err)

		// A refused call leaves no lock behind.
		var held int
		require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
			WHERE c.relname = 'tablegroup' AND l.pid <> pg_backend_pid()`).Scan(&held))
		assert.Zero(t, held, "no transaction holds a lock on multigres.tablegroup")
	})

	t.Run("a hold covers the tablegroup's active shards", func(t *testing.T) {
		tx, _, err := holdTableGroup(t, db, "commerce")
		require.NoError(t, err)

		// Whatever changes which shards are active updates or deletes one of
		// their rows, and cannot while a transaction holds the tablegroup.
		for _, shard := range commerceShards {
			_, err = db.ExecContext(ctx, `SELECT 1 FROM multigres.shard s JOIN multigres.tablegroup tg USING (tablegroup_id)
				WHERE tg.name = 'commerce' AND s.shard_name = $1 FOR UPDATE OF s NOWAIT`, shard)
			assert.Equal(t, mterrors.PgSSLockNotAvailable, sqlState(err), "shard %s: %v", shard, err)
		}
		// The retired shard is not part of the hold, nor is another
		// tablegroup's.
		_, err = db.ExecContext(ctx, `SELECT 1 FROM multigres.shard s JOIN multigres.tablegroup tg USING (tablegroup_id)
			WHERE tg.name IN ('commerce', 'pending') AND s.shard_name = '0-inf' FOR UPDATE OF s NOWAIT`)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())

		_, err = db.ExecContext(ctx, `SELECT 1 FROM multigres.shard s JOIN multigres.tablegroup tg USING (tablegroup_id)
			WHERE tg.name = 'commerce' FOR UPDATE OF s NOWAIT`)
		require.NoError(t, err, "the hold ended with its transaction")
	})

	// Under REPEATABLE READ a plain read returns the catalog as it was when
	// the transaction took its snapshot. The function's reads are locking
	// ones, so a transaction that began before the shards changed is told to
	// retry instead of being given the shards of its snapshot.
	t.Run("a snapshot from before the shards changed is not given the old shards", func(t *testing.T) {
		stale, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		require.NoError(t, err)
		defer func() { _ = stale.Rollback() }()
		_, err = stale.ExecContext(ctx, `SET LOCAL ROLE sharded_table_app`)
		require.NoError(t, err)
		// The first query takes the snapshot.
		var one int
		require.NoError(t, stale.QueryRowContext(ctx, `SELECT 1`).Scan(&one))

		// Another transaction changes a shard's row and commits, as the
		// cutover of a reshard would. The tablegroup's row is not touched,
		// and the shard ends as it began, so only its having changed counts.
		_, err = db.ExecContext(ctx, `UPDATE multigres.shard s SET state = 'retired' FROM multigres.tablegroup tg
			WHERE tg.tablegroup_id = s.tablegroup_id AND tg.name = 'commerce' AND s.shard_name = '80-inf'`)
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, `UPDATE multigres.shard s SET state = 'active' FROM multigres.tablegroup tg
			WHERE tg.tablegroup_id = s.tablegroup_id AND tg.name = 'commerce' AND s.shard_name = '80-inf'`)
		require.NoError(t, err)

		var shards []string
		err = stale.QueryRowContext(ctx, `SELECT multigres.lock_tablegroup('commerce')`).Scan(pq.Array(&shards))
		assert.Equal(t, mterrors.PgSSSerializationFailure, sqlState(err), "%v", err)
		require.NoError(t, stale.Rollback())

		// A transaction that begins now holds the tablegroup as before.
		fresh, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		require.NoError(t, err)
		defer func() { _ = fresh.Rollback() }()
		require.NoError(t, fresh.QueryRowContext(ctx, `SELECT multigres.lock_tablegroup('commerce')`).Scan(pq.Array(&shards)))
		assert.Equal(t, commerceShards, shards)
		require.NoError(t, fresh.Rollback())
	})

	t.Run("a held tablegroup is not dropped, and nothing waits for the hold", func(t *testing.T) {
		// Two client transactions are creating tables in commerce.
		first, _, err := holdTableGroup(t, db, "commerce")
		require.NoError(t, err)
		second, _, err := holdTableGroup(t, db, "commerce")
		require.NoError(t, err, "a second transaction holds the tablegroup too")

		// The drop is refused at once: it does not wait for them with the
		// catalog lock in hand.
		began := time.Now()
		_, err = pc.manager.DropTableGroup(ctx, &mdpb.DropTableGroupRequest{Name: "commerce"})
		assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
		require.ErrorContains(t, err, `tablegroup "commerce" is being used by an open transaction`)
		assert.Less(t, time.Since(began), 3*time.Second, "the drop waited for the transactions")

		// CREATE TABLEGROUP of the same name answers at once too.
		began = time.Now()
		_, err = pc.manager.CreateTableGroup(ctx, &mdpb.CreateTableGroupRequest{Name: "commerce", Shards: commerceShards})
		assert.Equal(t, codes.AlreadyExists, status.Code(err), "%v", err)
		assert.Less(t, time.Since(began), 3*time.Second, "the creation waited for the transactions")

		// The first transaction commits: its catalog write runs while both
		// still hold the tablegroup.
		began = time.Now()
		resp, err := pc.changeTables(ctx, registerTable("payments"), pc.unregisterTable(t, "orders"))
		require.NoError(t, err, "the write a commit makes must not wait for the hold of its own transaction")
		assert.Less(t, time.Since(began), 3*time.Second)
		assert.Equal(t, base+3, resp.GetRoutingVersion())
		require.NoError(t, first.Commit())

		var waiting int
		require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND backend_type = 'client backend' AND datname = current_database()`).Scan(&waiting))
		assert.Zero(t, waiting, "no backend is left waiting for a lock")

		// One transaction still holds it.
		_, err = pc.manager.DropTableGroup(ctx, &mdpb.DropTableGroupRequest{Name: "commerce"})
		require.ErrorContains(t, err, "is being used by an open transaction")
		require.NoError(t, second.Rollback())

		// Nobody holds it now, and the drop gets as far as its own rule.
		_, err = pc.manager.DropTableGroup(ctx, &mdpb.DropTableGroupRequest{Name: "commerce"})
		assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
		require.ErrorContains(t, err, `tablegroup "commerce" contains 2 table(s)`)
	})

	t.Run("an empty tablegroup that nobody holds is dropped, and can no longer be held", func(t *testing.T) {
		_, err := pc.changeTables(ctx, pc.unregisterTable(t, "payments"), pc.unregisterTable(t, "invoices"))
		require.NoError(t, err)
		snap, err := pc.manager.GetShardingCatalog(ctx, &mdpb.GetShardingCatalogRequest{})
		require.NoError(t, err)
		assert.Empty(t, snap.GetSnapshot().GetTables(), "no sharded table is left")

		resp, err := pc.manager.DropTableGroup(ctx, &mdpb.DropTableGroupRequest{Name: "commerce"})
		require.NoError(t, err)
		assert.NotEmpty(t, resp.GetOperationId())

		// The tablegroup is dropping, or already gone: either way a client
		// transaction is told before it creates a table on its shards.
		_, _, err = holdTableGroup(t, db, "commerce")
		require.Error(t, err)
		assert.Contains(t, []string{mterrors.PgSSObjectNotInPrerequisiteState, mterrors.PgSSUndefinedObject}, sqlState(err), "%v", err)
	})
}
