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

package manager

import (
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
)

const (
	testTableID    = int64(11)
	testShardKeyID = int64(32)
	testIndexID    = int64(21)
	// The catalog ids of commerce's shards 0-80 and 80-inf.
	testShardLow  = int64(71)
	testShardHigh = int64(72)
	// The id the catalog gives the intent a test's call writes.
	testIntentID = int64(41)
	// The client transaction of a test, on commerce's shard 0-80.
	testXactID    = int64(900)
	testXactStart = int64(1_700_000_000_000_000)
	// Another transaction on the same shard.
	otherXactID = int64(905)
)

// shardedTableCatalog is what the sharded table calls read from the catalog
// in a test. The zero value is a catalog that accepts the registration of
// public.orders in commerce: the table is not registered and has no intent,
// commerce is an active managed tablegroup with two active shards, and the
// hash shard index is active.
type shardedTableCatalog struct {
	registeredIn string   // the tablegroup the table already has a row in, if any
	tableGroup   [][]any  // the tablegroup lookup's rows; nil is active commerce
	connection   string   // the connection serving the tablegroup, if foreign
	shards       []string // the tablegroup's active shards; nil is 0-80 and 80-inf
	index        [][]any  // the shard index lookup's rows; nil is the active hash index
	// creating and dropping are the intent that is creating a table of the
	// name and the one that is dropping the table: its id and transaction.
	creating []any
	dropping []any
	// intents are the recorded intents a call can read by id.
	intents map[int64][]any
	// givenUp are the intents a transaction still has when the ones a call
	// names are gone.
	givenUp []int64
}

var noRows = [][]any{}

var intentColumns = []string{
	"intent_id", "kind", "schema_name", "table_name", "tablegroup_id", "table_id", "shard_index_id",
	"shard_key_name", "shard_key_columns", "replaces_intent_id", "shard_id", "xact_id", "xact_start_usec",
}

// createIntentRow is the intent of the test transaction to create
// public.orders in commerce, in place of the table replaces removes if set.
func createIntentRow(id, replaces int64) []any {
	return []any{
		id, tableIntentCreate, "public", "orders", testTableGroupID, int64(0), testIndexID,
		"orders_shard_key", `["customer_id"]`, replaces, testShardLow, testXactID, testXactStart,
	}
}

// dropIntentRow is the intent of the test transaction to drop public.orders.
func dropIntentRow(id int64) []any {
	return []any{
		id, tableIntentDrop, "public", "orders", testTableGroupID, testTableID, int64(0),
		"", "[]", int64(0), testShardLow, testXactID, testXactStart,
	}
}

// heldByTransaction is what the lookup of a table's pending intent returns
// for one of a transaction on commerce's shard 0-80.
func heldByTransaction(id, xactID int64) []any {
	return []any{id, testShardLow, xactID, testXactStart}
}

// expectAnswer registers a pattern whose result is computed from the query's
// arguments, and whose match is appended to env.queries like expect's.
func (env *tableGroupTestEnv) expectAnswer(pattern string, columns []string, rows func(args []any) [][]any) {
	env.qs.AddQueryPatternWithAnswer(pattern, func(q string, args []any) (*sqltypes.Result, error) {
		env.queries = append(env.queries, q)
		env.args = append(env.args, args)
		return mock.MakeQueryResult(columns, rows(args)), nil
	})
}

// expectShardedTables registers every read and write the sharded table calls
// can make, with the catalog_state lock, the primary checks and the commit.
// Patterns are not consumed, so the catalog answers the same throughout a
// call.
func (env *tableGroupTestEnv) expectShardedTables(c shardedTableCatalog) {
	env.expectLock()
	var registered [][]any
	if c.registeredIn != "" {
		registered = [][]any{{testTableID, testTableGroupID, c.registeredIn}}
	}
	env.expect(exactly(selectRegisteredTableSQL), []string{"table_id", "tablegroup_id", "name"}, registered)
	env.expectAnswer(exactly(selectTableIntentSQL), intentColumns, func(args []any) [][]any {
		if row, ok := c.intents[args[0].(int64)]; ok {
			return [][]any{row}
		}
		return nil
	})
	held := func(row []any) [][]any {
		if row == nil {
			return nil
		}
		return [][]any{row}
	}
	holderColumns := []string{"intent_id", "shard_id", "xact_id", "xact_start_usec"}
	env.expect(exactly(selectCreateIntentSQL), holderColumns, held(c.creating))
	env.expect(exactly(selectDropIntentSQL), holderColumns, held(c.dropping))
	if c.tableGroup == nil {
		c.tableGroup = [][]any{{testTableGroupID, tableGroupStateActive}}
	}
	env.expect(exactly(selectTableGroupSQL), []string{"tablegroup_id", "state"}, c.tableGroup)
	var served [][]any
	if c.connection != "" {
		served = [][]any{{c.connection}}
	}
	env.expect(regexp.QuoteMeta(selectTableGroupConnectionSQL), []string{"name"}, served)
	if c.shards == nil {
		c.shards = []string{"0-80", "80-inf"}
	}
	shardIDs := map[string]int64{"0-80": testShardLow, "80-inf": testShardHigh}
	shardRows := make([][]any, len(c.shards))
	for i, name := range c.shards {
		shardRows[i] = []any{shardIDs[name], name}
	}
	env.expect(exactly(selectActiveShardsSQL), []string{"shard_id", "shard_name"}, shardRows)
	if c.index == nil {
		c.index = [][]any{{testIndexID, "hash", "{}", shardStateActive}}
	}
	env.expect(exactly(selectShardIndexSQL), []string{"shard_index_id", "type", "params", "state"}, c.index)
	env.expect("^INSERT INTO multigres.table_intent", []string{"intent_id"}, [][]any{{testIntentID}})
	env.expect("^INSERT INTO multigres.tablegroup_table", []string{"table_id"}, [][]any{{testTableID}})
	env.expect("^INSERT INTO multigres.shard_key \\(", []string{"shard_key_id"}, [][]any{{testShardKeyID}})
	env.expect("^INSERT INTO multigres.shard_key_column", nil, nil)
	env.expectAnswer(exactly(deleteTableIntentSQL), []string{"intent_id"}, func(args []any) [][]any {
		if _, ok := c.intents[args[0].(int64)]; ok {
			return [][]any{{args[0]}}
		}
		return nil
	})
	givenUp := make([][]any, len(c.givenUp))
	for i, id := range c.givenUp {
		givenUp[i] = []any{id}
	}
	env.expect(exactly(deleteTransactionIntentsSQL), []string{"intent_id"}, givenUp)
	env.expectAnswer(exactly(selectTransactionShardSQL), []string{"shard_id"}, func(args []any) [][]any {
		if id, ok := shardIDs[args[1].(string)]; ok && args[0] == "commerce" {
			return [][]any{{id}}
		}
		return nil
	})
	env.expect("^DELETE FROM multigres\\.", nil, nil)
	env.expectCatalogRows()
	env.expectAdvance(5)
	env.expectCommit()
	env.expect("^ROLLBACK$", nil, nil)
}

// testTransaction is the client transaction of a test: one on commerce's
// shard 0-80, which the gateway knew to be served under rule 3.1.
func testTransaction() *multipoolermanagerdatapb.ShardTransaction {
	return &multipoolermanagerdatapb.ShardTransaction{
		Tablegroup: "commerce", Shard: "0-80", XactId: testXactID, XactStartUsec: testXactStart,
		ConsensusRule: ruleOf(3, 1),
	}
}

func registerOrders() *multipoolermanagerdatapb.ShardedTableRegistration {
	return &multipoolermanagerdatapb.ShardedTableRegistration{
		Tablegroup:      "commerce",
		SchemaName:      "public",
		TableName:       "orders",
		ShardKeyColumns: []string{"customer_id"},
		ShardIndex:      "hash",
		Shards:          []string{"0-80", "80-inf"},
	}
}

func unregisterOrders() *multipoolermanagerdatapb.ShardedTableRemoval {
	return &multipoolermanagerdatapb.ShardedTableRemoval{
		SchemaName: "public",
		TableName:  "orders",
		TableId:    testTableID,
		Shards:     []string{"0-80", "80-inf"},
	}
}

// begin builds the request of the test transaction for a registration or a
// removal.
func begin(change any) *multipoolermanagerdatapb.BeginShardedTableChangeRequest {
	req := &multipoolermanagerdatapb.BeginShardedTableChangeRequest{Transaction: testTransaction()}
	switch c := change.(type) {
	case *multipoolermanagerdatapb.ShardedTableRegistration:
		req.Change = &multipoolermanagerdatapb.BeginShardedTableChangeRequest_Register{Register: c}
	case *multipoolermanagerdatapb.ShardedTableRemoval:
		req.Change = &multipoolermanagerdatapb.BeginShardedTableChangeRequest_Unregister{Unregister: c}
	default:
		panic("begin takes a registration or a removal")
	}
	return req
}

func commitIntents(ids ...int64) *multipoolermanagerdatapb.CommitShardedTableChangesRequest {
	return &multipoolermanagerdatapb.CommitShardedTableChangesRequest{IntentIds: ids}
}

// snapshotQueries are the reads of validateCatalogWrite, which checks the
// snapshot a change would leave.
var snapshotQueries = []string{
	snapshotTableGroupsQuery, snapshotShardsQuery, snapshotTablesQuery,
	snapshotShardIndicesQuery, snapshotShardKeysQuery, snapshotShardKeyColumnsQuery, selectFencesSQL,
}

// lockQueries are what every catalog write begins with: the two primary
// checks and the catalog_state lock.
var lockQueries = []string{
	"SELECT pg_is_in_recovery()",
	"SELECT pg_is_in_recovery()",
	"SELECT routing_version, plan_epoch FROM multigres.catalog_state FOR UPDATE",
}

const advancePlansSQL = "UPDATE multigres.catalog_state SET routing_version = routing_version + 1, plan_epoch = plan_epoch + 1 RETURNING routing_version, plan_epoch"

func queriesOf(parts ...[]string) []string {
	var out []string
	for _, part := range parts {
		out = append(out, part...)
	}
	return out
}

func TestBeginShardedTableChange_Register(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{})

	resp, err := env.pm.BeginShardedTableChange(t.Context(), begin(registerOrders()))
	require.NoError(t, err)
	assert.Equal(t, testIntentID, resp.IntentId)

	// One catalog write: the catalog_state lock first, then the checks and
	// the intent. An intent is not in the snapshot, so nothing is validated
	// and no version advances.
	assert.Equal(t, queriesOf(lockQueries, []string{
		selectRegisteredTableSQL,
		selectTableGroupSQL,
		selectTableGroupConnectionSQL,
		selectActiveShardsSQL,
		selectCreateIntentSQL,
		selectShardIndexSQL,
		insertCreateIntentSQL,
		"COMMIT",
	}), env.queries)
	assert.Equal(t, [][]any{{
		"public", "orders", testTableGroupID, testIndexID, "orders_shard_key", `["customer_id"]`, int64(0),
		testShardLow, testXactID, testXactStart, int64(3), int64(1),
	}}, env.argsOf("INSERT INTO multigres.table_intent"),
		"an unnamed key is named after its table, and the intent names the transaction and the rule its shard was served under")
	assert.Equal(t, [][]any{{testTableGroupID, "active"}}, env.argsOf("FROM multigres.shard WHERE"), "only active shards hold the table")
	assert.Empty(t, env.queriesMatching("INSERT INTO multigres.tablegroup_table"), "the table is not registered until the client commits")
}

// The shards are a set: the order the gateway lists them in is its own.
func TestBeginShardedTableChange_ShardsInAnyOrder(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{})
	r := registerOrders()
	r.Shards = []string{"80-inf", "0-80"}

	_, err := env.pm.BeginShardedTableChange(t.Context(), begin(r))
	require.NoError(t, err)
	assert.Len(t, env.queriesMatching("INSERT INTO multigres.table_intent"), 1)
}

func TestBeginShardedTableChange_NamedKey(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{})
	r := registerOrders()
	r.ShardKeyName = "by_customer"

	_, err := env.pm.BeginShardedTableChange(t.Context(), begin(r))
	require.NoError(t, err)
	assert.Equal(t, "by_customer", env.argsOf("INSERT INTO multigres.table_intent")[0][4])
}

func TestBeginShardedTableChange_Unregister(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{registeredIn: "commerce"})

	resp, err := env.pm.BeginShardedTableChange(t.Context(), begin(unregisterOrders()))
	require.NoError(t, err)
	assert.Equal(t, testIntentID, resp.IntentId)

	assert.Equal(t, queriesOf(lockQueries, []string{
		selectRegisteredTableSQL,
		selectActiveShardsSQL,
		selectDropIntentSQL,
		insertDropIntentSQL,
		"COMMIT",
	}), env.queries)
	assert.Equal(t, [][]any{{
		"public", "orders", testTableGroupID, testTableID,
		testShardLow, testXactID, testXactStart, int64(3), int64(1),
	}}, env.argsOf("INSERT INTO multigres.table_intent"))
	assert.Empty(t, env.queriesMatching("DELETE"), "the table stays registered until the client commits")
}

// CREATE TABLE IF NOT EXISTS of a table the tablegroup has is a no-op on the
// shards, so the catalog has nothing to record for it.
func TestBeginShardedTableChange_IfNotExistsOnARegisteredTableNeedsNoIntent(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{registeredIn: "commerce"})
	r := registerOrders()
	r.IfNotExists = true

	resp, err := env.pm.BeginShardedTableChange(t.Context(), begin(r))
	require.NoError(t, err)
	assert.Zero(t, resp.IntentId)
	assert.Empty(t, env.queriesMatching("INSERT"), "nothing is written")
	assert.Equal(t, [][]any{{testTableID}}, env.argsOf("kind = 'drop'"), "a table that is being dropped is not one to skip")
	assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
}

// A transaction that dropped a sharded table may create one of its name: the
// registration names the removal that frees the name.
func TestBeginShardedTableChange_ReplacesTheTableTheTransactionDropped(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{
		registeredIn: "commerce",
		intents:      map[int64][]any{40: dropIntentRow(40)},
		dropping:     heldByTransaction(40, testXactID),
	})
	r := registerOrders()
	r.ReplacesIntentId = 40

	resp, err := env.pm.BeginShardedTableChange(t.Context(), begin(r))
	require.NoError(t, err)
	assert.Equal(t, testIntentID, resp.IntentId)
	assert.Equal(t, int64(40), env.argsOf("INSERT INTO multigres.table_intent")[0][6], "the intent records the removal it depends on")
}

// A call that is repeated, because its answer was lost or because the client
// rolled back to a savepoint and the removal of the intent failed, finds the
// transaction's own intent. It does not refuse itself.
func TestBeginShardedTableChange_TakesThePlaceOfTheTransactionsOwnIntent(t *testing.T) {
	t.Run("a registration replaces it", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectShardedTables(shardedTableCatalog{
			creating: heldByTransaction(39, testXactID),
			intents:  map[int64][]any{39: createIntentRow(39, 0)},
		})

		resp, err := env.pm.BeginShardedTableChange(t.Context(), begin(registerOrders()))
		require.NoError(t, err)
		assert.Equal(t, testIntentID, resp.IntentId, "the new intent")
		assert.Equal(t, [][]any{{int64(39)}}, env.argsOf("DELETE FROM multigres.table_intent"), "the earlier one is gone")
		assert.Len(t, env.queriesMatching("INSERT INTO multigres.table_intent"), 1)
	})
	t.Run("a removal keeps it", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectShardedTables(shardedTableCatalog{
			registeredIn: "commerce",
			dropping:     heldByTransaction(39, testXactID),
		})

		resp, err := env.pm.BeginShardedTableChange(t.Context(), begin(unregisterOrders()))
		require.NoError(t, err)
		assert.Equal(t, int64(39), resp.IntentId, "a removal says nothing but which table")
		assert.Empty(t, env.queriesMatching("INSERT"), "nothing is written")
	})
}

func TestBeginShardedTableChange_RefusedByTheCatalog(t *testing.T) {
	ifNotExists := registerOrders()
	ifNotExists.IfNotExists = true
	replacing := func(id int64) *multipoolermanagerdatapb.ShardedTableRegistration {
		r := registerOrders()
		r.ReplacesIntentId = id
		return r
	}
	twoColumns := registerOrders()
	twoColumns.ShardKeyColumns = []string{"customer_id", "region"}
	tests := []struct {
		name     string
		catalog  shardedTableCatalog
		change   any
		code     mtrpcpb.Code
		sqlstate string
		contains string
	}{
		{
			name: "the table is already registered", catalog: shardedTableCatalog{registeredIn: "analytics"},
			change: registerOrders(),
			code:   mtrpcpb.Code_ALREADY_EXISTS, sqlstate: mterrors.PgSSDuplicateTable, contains: `relation "orders" already exists`,
		},
		{
			// The statement would create the table on commerce's shards:
			// the catalog has the name in analytics, on other shards.
			name: "IF NOT EXISTS on a table registered in another tablegroup", catalog: shardedTableCatalog{registeredIn: "analytics"},
			change: ifNotExists,
			code:   mtrpcpb.Code_ALREADY_EXISTS, sqlstate: mterrors.PgSSDuplicateTable, contains: `relation "orders" already exists`,
		},
		{
			name: "another transaction is creating the table", catalog: shardedTableCatalog{creating: heldByTransaction(39, otherXactID)},
			change: registerOrders(),
			code:   mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSObjectInUse, contains: `table "public"."orders" is being created by another transaction`,
		},
		{
			// Once that transaction commits, the shards no longer have the
			// table for the statement to skip, and create it.
			name:    "IF NOT EXISTS on a table another transaction is dropping",
			catalog: shardedTableCatalog{registeredIn: "commerce", dropping: heldByTransaction(39, otherXactID)},
			change:  ifNotExists,
			code:    mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSObjectInUse, contains: `table "public"."orders" is being dropped by another transaction`,
		},
		{
			// The statement follows the transaction's own DROP TABLE, so it
			// creates the table: the gateway registers it in place of the
			// removal, and did not.
			name:    "IF NOT EXISTS on a table the transaction dropped, without the removal it replaces",
			catalog: shardedTableCatalog{registeredIn: "commerce", dropping: heldByTransaction(39, testXactID)},
			change:  ifNotExists,
			code:    mtrpcpb.Code_INVALID_ARGUMENT, contains: `table "public"."orders" is dropped by sharded table intent 39 of the same transaction`,
		},
		{
			name:    "the removal a registration replaces is not recorded",
			catalog: shardedTableCatalog{registeredIn: "commerce"},
			change:  replacing(40),
			code:    mtrpcpb.Code_NOT_FOUND, contains: "sharded table intent 40 is not recorded",
		},
		{
			name:    "the intent a registration replaces is not a removal",
			catalog: shardedTableCatalog{registeredIn: "commerce", intents: map[int64][]any{40: createIntentRow(40, 0)}},
			change:  replacing(40),
			code:    mtrpcpb.Code_INVALID_ARGUMENT, contains: `sharded table intent 40 does not remove table "public"."orders"`,
		},
		{
			name:    "the removal a registration replaces is of a table that is gone",
			catalog: shardedTableCatalog{intents: map[int64][]any{40: dropIntentRow(40)}},
			change:  replacing(40),
			code:    mtrpcpb.Code_INVALID_ARGUMENT, contains: `sharded table intent 40 does not remove table "public"."orders"`,
		},
		{
			name: "the removal a registration replaces is another transaction's",
			catalog: shardedTableCatalog{registeredIn: "commerce", intents: map[int64][]any{40: func() []any {
				row := dropIntentRow(40)
				row[11] = otherXactID
				return row
			}()}},
			change: replacing(40),
			code:   mtrpcpb.Code_INVALID_ARGUMENT, contains: `sharded table intent 40, which removes table "public"."orders", is another transaction's`,
		},
		{
			name: "the tablegroup does not exist", catalog: shardedTableCatalog{tableGroup: noRows},
			change: registerOrders(),
			code:   mtrpcpb.Code_NOT_FOUND, sqlstate: mterrors.PgSSUndefinedObject, contains: `tablegroup "commerce" does not exist`,
		},
		{
			name: "the tablegroup is being dropped", catalog: shardedTableCatalog{tableGroup: [][]any{{testTableGroupID, tableGroupStateDropping}}},
			change: registerOrders(),
			code:   mtrpcpb.Code_FAILED_PRECONDITION, contains: `tablegroup "commerce" is dropping, not active`,
		},
		{
			name: "the tablegroup is foreign", catalog: shardedTableCatalog{connection: "src"},
			change: registerOrders(),
			code:   mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSWrongObjectType, contains: `tablegroup "commerce" is a foreign tablegroup`,
		},
		{
			name: "the statement leaves an active shard out", catalog: shardedTableCatalog{shards: []string{"0-80", "80-c0", "c0-inf"}},
			change: registerOrders(),
			code:   mtrpcpb.Code_ABORTED, contains: `the active shards of tablegroup "commerce" are [0-80 80-c0 c0-inf], and the statement runs on [0-80 80-inf]`,
		},
		{
			name: "the statement runs on a shard that is not active", catalog: shardedTableCatalog{shards: []string{"0-80"}},
			change: registerOrders(),
			code:   mtrpcpb.Code_ABORTED, contains: `the active shards of tablegroup "commerce" are [0-80]`,
		},
		{
			name: "the shard index does not exist", catalog: shardedTableCatalog{index: noRows},
			change: registerOrders(),
			code:   mtrpcpb.Code_NOT_FOUND, sqlstate: mterrors.PgSSUndefinedObject, contains: `shard index "hash" does not exist`,
		},
		{
			name: "the shard index is not active", catalog: shardedTableCatalog{index: [][]any{{testIndexID, "hash", "{}", "dropping"}}},
			change: registerOrders(),
			code:   mtrpcpb.Code_FAILED_PRECONDITION, contains: `shard index "hash" is dropping, not active`,
		},
		{
			name: "the shard index takes fewer columns than the key has", catalog: shardedTableCatalog{},
			change: twoColumns,
			code:   mtrpcpb.Code_FAILED_PRECONDITION, contains: "hash",
		},
		{
			name: "a removal of a table that is not registered", catalog: shardedTableCatalog{},
			change: unregisterOrders(),
			code:   mtrpcpb.Code_ABORTED, contains: `table "public"."orders" is not registered under id 11`,
		},
		{
			name: "a removal by a transaction on another tablegroup's shard", catalog: shardedTableCatalog{registeredIn: "analytics"},
			change: unregisterOrders(),
			code:   mtrpcpb.Code_INVALID_ARGUMENT, contains: `the transaction is on a shard of tablegroup "commerce", and table "public"."orders" is in "analytics"`,
		},
		{
			name:    "another transaction is dropping the table",
			catalog: shardedTableCatalog{registeredIn: "commerce", dropping: heldByTransaction(39, otherXactID)},
			change:  unregisterOrders(),
			code:    mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSObjectInUse, contains: `table "public"."orders" is being dropped by another transaction`,
		},
		{
			name: "a removal that runs on shards that are not the active ones", catalog: shardedTableCatalog{registeredIn: "commerce", shards: []string{"0-80"}},
			change: unregisterOrders(),
			code:   mtrpcpb.Code_ABORTED, contains: `the active shards of tablegroup "commerce" are [0-80]`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectShardedTables(tt.catalog)

			_, err := env.pm.BeginShardedTableChange(t.Context(), begin(tt.change))
			require.Error(t, err)
			assert.Equal(t, tt.code, mterrors.Code(err), "%v", err)
			assert.Contains(t, err.Error(), tt.contains)
			if tt.sqlstate != "" {
				assert.Equal(t, tt.sqlstate, mterrors.ExtractSQLSTATE(err))
			}
			assert.Empty(t, env.queriesMatching("INSERT"), "nothing is written")
			assert.Empty(t, env.queriesMatching("DELETE"), "nothing is deleted")
			assert.Empty(t, env.queriesMatching("COMMIT"), "nothing is committed")
			assert.Equal(t, "ROLLBACK", env.queries[len(env.queries)-1])
		})
	}
}

func TestBeginShardedTableChange_RejectsBeforeAnyCatalogAccess(t *testing.T) {
	tooLong := strings.Repeat("n", maxIdentifierBytes+1)
	register := func(edit func(*multipoolermanagerdatapb.ShardedTableRegistration)) *multipoolermanagerdatapb.BeginShardedTableChangeRequest {
		r := registerOrders()
		edit(r)
		return begin(r)
	}
	unregister := func(edit func(*multipoolermanagerdatapb.ShardedTableRemoval)) *multipoolermanagerdatapb.BeginShardedTableChangeRequest {
		u := unregisterOrders()
		edit(u)
		return begin(u)
	}
	inTransaction := func(edit func(*multipoolermanagerdatapb.ShardTransaction)) *multipoolermanagerdatapb.BeginShardedTableChangeRequest {
		req := begin(registerOrders())
		edit(req.Transaction)
		return req
	}
	tests := []struct {
		name     string
		request  *multipoolermanagerdatapb.BeginShardedTableChangeRequest
		contains string
	}{
		{"no transaction", &multipoolermanagerdatapb.BeginShardedTableChangeRequest{}, "names its transaction"},
		{"a transaction without a tablegroup", inTransaction(func(x *multipoolermanagerdatapb.ShardTransaction) { x.Tablegroup = "" }), "names the tablegroup and the shard"},
		{"a transaction without a shard", inTransaction(func(x *multipoolermanagerdatapb.ShardTransaction) { x.Shard = "" }), "names the tablegroup and the shard"},
		{"a transaction without an id", inTransaction(func(x *multipoolermanagerdatapb.ShardTransaction) { x.XactId = 0 }), "names its xact_id"},
		{"a transaction without a start time", inTransaction(func(x *multipoolermanagerdatapb.ShardTransaction) { x.XactStartUsec = 0 }), "names its xact_start_usec"},
		{"a transaction without a rule", inTransaction(func(x *multipoolermanagerdatapb.ShardTransaction) { x.ConsensusRule = nil }), "names the consensus_rule"},
		{"a transaction on another tablegroup's shard", inTransaction(func(x *multipoolermanagerdatapb.ShardTransaction) { x.Tablegroup = "analytics" }), `and the table is created in "commerce"`},
		{"a transaction on a shard the statement does not run on", inTransaction(func(x *multipoolermanagerdatapb.ShardTransaction) { x.Shard = "0-40" }), `which is not among the shards the statement runs on`},
		{"a change that is neither kind", &multipoolermanagerdatapb.BeginShardedTableChangeRequest{Transaction: testTransaction()}, "registers or unregisters a table"},
		{"no tablegroup", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.Tablegroup = "" }), "needs a tablegroup"},
		{"no schema", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.SchemaName = "" }), "needs a schema and a table name"},
		{"no table", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.TableName = "" }), "needs a schema and a table name"},
		{"no shard index", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.ShardIndex = "" }), "needs a shard index"},
		{"no key column", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.ShardKeyColumns = nil }), "at least one column"},
		{"no shards", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.Shards = nil }), "names the shards the table is created on"},
		{"a negative intent to replace", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.ReplacesIntentId = -1 }), "replaces_intent_id is the id of an intent"},
		{"an unnamed key column", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.ShardKeyColumns = []string{""} }), "a shard key column needs a name"},
		{
			"a key column named twice",
			register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) {
				r.ShardKeyColumns = []string{"customer_id", "customer_id"}
			}),
			`column "customer_id" appears twice`,
		},
		{"a schema name PostgreSQL would cut", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.SchemaName = tooLong }), "is longer than 63 bytes"},
		{"a table name PostgreSQL would cut", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.TableName = tooLong }), "is longer than 63 bytes"},
		{"a key name PostgreSQL would cut", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.ShardKeyName = tooLong }), "is longer than 63 bytes"},
		{"a column name PostgreSQL would cut", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.ShardKeyColumns = []string{tooLong} }), "is longer than 63 bytes"},
		{
			"the default tablegroup",
			func() *multipoolermanagerdatapb.BeginShardedTableChangeRequest {
				req := register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.Tablegroup = "default" })
				req.Transaction.Tablegroup = "default"
				return req
			}(),
			"cannot have a shard key",
		},
		{"a removal without a table", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.TableName = "" }), "needs a schema and a table name"},
		{"a removal without a table id", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.TableId = 0 }), "names the catalog id of the table that is dropped"},
		{"a removal with a negative table id", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.TableId = -4 }), "names the catalog id of the table that is dropped"},
		{"a removal with a schema name too long", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.SchemaName = tooLong }), "is longer than 63 bytes"},
		{"a removal with a table name too long", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.TableName = tooLong }), "is longer than 63 bytes"},
		{"a removal without shards", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.Shards = nil }), "names the shards the table is dropped on"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectPrimary()

			_, err := env.pm.BeginShardedTableChange(t.Context(), tt.request)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err), "%v", err)
			assert.Contains(t, err.Error(), tt.contains)
			assert.Empty(t, env.queriesMatching("multigres."), "the catalog was not read")
		})
	}
}

// notTheElectedPrimary makes env's pooler one whose postgres is a primary
// and that consensus has not elected.
func (env *tableGroupTestEnv) notTheElectedPrimary() {
	env.pm.stateManager = NewStateManager(env.pm.logger, env.pm.record, nilConsensusStatus)
	env.pm.stateManager.pgMode = pgmode.Primary
	env.expectPrimary()
}

func TestShardedTableChanges_RequireTheElectedPrimary(t *testing.T) {
	calls := map[string]func(*tableGroupTestEnv) error{
		"begin": func(env *tableGroupTestEnv) error {
			_, err := env.pm.BeginShardedTableChange(t.Context(), begin(registerOrders()))
			return err
		},
		"commit": func(env *tableGroupTestEnv) error {
			_, err := env.pm.CommitShardedTableChanges(t.Context(), commitIntents(testIntentID))
			return err
		},
		"abort": func(env *tableGroupTestEnv) error {
			_, err := env.pm.AbortShardedTableChanges(t.Context(), &multipoolermanagerdatapb.AbortShardedTableChangesRequest{IntentIds: []int64{testIntentID}})
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.notTheElectedPrimary()

			err := call(env)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
			assert.Empty(t, env.queriesMatching("multigres."), "the catalog was not read")
		})
	}
}

func TestCommitShardedTableChanges_Register(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{intents: map[int64][]any{testIntentID: createIntentRow(testIntentID, 0)}})

	resp, err := env.pm.CommitShardedTableChanges(t.Context(), commitIntents(testIntentID))
	require.NoError(t, err)
	assert.Equal(t, int64(5), resp.RoutingVersion, "the version the write committed at")

	// One catalog write: the intent is read and deleted, its table written
	// from what it recorded, and then what every snapshot change does before
	// it commits. A table that becomes sharded is planned differently, so
	// the plan epoch advances too.
	assert.Equal(t, queriesOf(lockQueries, []string{
		selectTableIntentSQL,
		deleteTableIntentSQL,
		insertTableSQL,
		insertShardKeySQL,
		insertShardKeyColumnSQL,
		deleteTransactionIntentsSQL,
	}, snapshotQueries, []string{advancePlansSQL, "COMMIT"}), env.queries)
	assert.Equal(t, [][]any{{"public", "orders", testTableGroupID}}, env.argsOf("INSERT INTO multigres.tablegroup_table"))
	assert.Equal(t, [][]any{{testTableID, testIndexID, "orders_shard_key", "primary", "active"}}, env.argsOf("INSERT INTO multigres.shard_key ("))
	assert.Equal(t, [][]any{{testShardKeyID, 1, "customer_id"}}, env.argsOf("INSERT INTO multigres.shard_key_column"))
	assert.Equal(t, [][]any{{testShardLow, testXactID, testXactStart}}, env.argsOf("WHERE shard_id = $1 AND xact_id = $2"),
		"whatever else the transaction recorded goes with it")
}

func TestCommitShardedTableChanges_Unregister(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{registeredIn: "commerce", intents: map[int64][]any{testIntentID: dropIntentRow(testIntentID)}})

	resp, err := env.pm.CommitShardedTableChanges(t.Context(), commitIntents(testIntentID))
	require.NoError(t, err)
	assert.Equal(t, int64(5), resp.RoutingVersion)

	// The intent goes before the table it references, and the table's rows
	// in the order their foreign keys allow.
	assert.Equal(t, queriesOf(lockQueries, []string{
		selectTableIntentSQL,
		deleteTableIntentSQL,
		deleteShardKeyColumnsSQL,
		deleteShardKeysSQL,
		deleteTableSQL,
		deleteTransactionIntentsSQL,
	}, snapshotQueries, []string{advancePlansSQL, "COMMIT"}), env.queries)
	assert.Equal(t, [][]any{{testTableID}}, env.argsOf("DELETE FROM multigres.tablegroup_table"))
}

// A transaction that drops a table and creates it again commits the removal
// first: the name is free once it is applied.
func TestCommitShardedTableChanges_DropThenCreate(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{
		registeredIn: "commerce",
		intents:      map[int64][]any{40: dropIntentRow(40), testIntentID: createIntentRow(testIntentID, 40)},
	})

	_, err := env.pm.CommitShardedTableChanges(t.Context(), commitIntents(40, testIntentID))
	require.NoError(t, err)

	assert.Equal(t, queriesOf(lockQueries, []string{
		selectTableIntentSQL,
		selectTableIntentSQL,
		deleteTableIntentSQL,
		deleteTableIntentSQL,
		deleteShardKeyColumnsSQL,
		deleteShardKeysSQL,
		deleteTableSQL,
		insertTableSQL,
		insertShardKeySQL,
		insertShardKeyColumnSQL,
		deleteTransactionIntentsSQL,
	}, snapshotQueries, []string{advancePlansSQL, "COMMIT"}), env.queries)
	assert.Len(t, env.argsOf("WHERE shard_id = $1 AND xact_id = $2"), 1, "both intents are of one transaction")
}

func TestCommitShardedTableChanges_RefusedByTheCatalog(t *testing.T) {
	both := map[int64][]any{40: dropIntentRow(40), testIntentID: createIntentRow(testIntentID, 40)}
	tests := []struct {
		name     string
		intents  map[int64][]any
		ids      []int64
		code     mtrpcpb.Code
		contains string
	}{
		{
			// The catalog primary deleted it, or an earlier call ended it:
			// the gateway must not be told its tables are registered.
			name: "an intent is not recorded", intents: map[int64][]any{testIntentID: createIntentRow(testIntentID, 0)},
			ids:  []int64{testIntentID, 99},
			code: mtrpcpb.Code_NOT_FOUND, contains: "sharded table intent 99 is not recorded",
		},
		{
			name: "a replacement without its removal", intents: both,
			ids:  []int64{testIntentID},
			code: mtrpcpb.Code_INVALID_ARGUMENT, contains: "creates a table in place of the one intent 40 removes",
		},
		{
			name: "a replacement before its removal", intents: both,
			ids:  []int64{testIntentID, 40},
			code: mtrpcpb.Code_INVALID_ARGUMENT, contains: "which must be committed before it in the same call",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectShardedTables(shardedTableCatalog{registeredIn: "commerce", intents: tt.intents})

			_, err := env.pm.CommitShardedTableChanges(t.Context(), commitIntents(tt.ids...))
			require.Error(t, err)
			assert.Equal(t, tt.code, mterrors.Code(err), "%v", err)
			assert.Contains(t, err.Error(), tt.contains)
			assert.Empty(t, env.queriesMatching("INSERT"), "nothing is written")
			assert.Empty(t, env.queriesMatching("DELETE"), "nothing is deleted")
			assert.Empty(t, env.queriesMatching("COMMIT"), "nothing is committed")
			assert.Equal(t, "ROLLBACK", env.queries[len(env.queries)-1])
		})
	}
}

// A transaction that commits may have recorded intents it then gave up, for
// statements it rolled back to a savepoint: they are deleted with the commit,
// and a commit that has nothing else to do changes no snapshot.
func TestCommitShardedTableChanges_DeletesWhatTheTransactionGaveUp(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{givenUp: []int64{38, 39}})
	high := testTransaction()
	high.Shard = "80-inf"
	gone := testTransaction()
	gone.Shard = "0-40"

	resp, err := env.pm.CommitShardedTableChanges(t.Context(), &multipoolermanagerdatapb.CommitShardedTableChangesRequest{
		Transactions: []*multipoolermanagerdatapb.ShardTransaction{testTransaction(), high, testTransaction(), gone},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(4), resp.RoutingVersion, "the version the catalog already had")

	assert.Equal(t, [][]any{
		{testShardLow, testXactID, testXactStart},
		{testShardHigh, testXactID, testXactStart},
	}, env.argsOf("WHERE shard_id = $1 AND xact_id = $2"), "each transaction once, and none for a shard the catalog does not have")
	assert.Empty(t, env.queriesMatching("routing_version + 1"), "no table changed: no version advance")
	assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
}

func TestCommitAndAbortShardedTableChanges_RejectBeforeAnyCatalogAccess(t *testing.T) {
	noID := testTransaction()
	noID.XactId = 0
	tests := []struct {
		name     string
		ids      []int64
		txns     []*multipoolermanagerdatapb.ShardTransaction
		contains string
	}{
		{"nothing named", nil, nil, "no sharded table intents or transactions given"},
		{"an id that is not one", []int64{0}, nil, "0 is not the id of a sharded table intent"},
		{"an intent named twice", []int64{41, 41}, nil, "sharded table intent 41 is given twice"},
		{"a transaction without an id", nil, []*multipoolermanagerdatapb.ShardTransaction{noID}, "names its xact_id"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectPrimary()

			_, err := env.pm.CommitShardedTableChanges(t.Context(), &multipoolermanagerdatapb.CommitShardedTableChangesRequest{IntentIds: tt.ids, Transactions: tt.txns})
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err), "%v", err)
			assert.Contains(t, err.Error(), tt.contains)

			_, err = env.pm.AbortShardedTableChanges(t.Context(), &multipoolermanagerdatapb.AbortShardedTableChangesRequest{IntentIds: tt.ids, Transactions: tt.txns})
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err), "%v", err)
			assert.Contains(t, err.Error(), tt.contains)
			assert.Empty(t, env.queriesMatching("multigres."), "the catalog was not read")
		})
	}
}

// The gateway calls once it has committed the shards, so a caller that stops
// waiting does not stop the write.
func TestCommitShardedTableChanges_OutlivesItsCaller(t *testing.T) {
	env := newCatalogTestEnv(t)
	ctx, cancel := context.WithCancel(t.Context())
	// The caller gives up while the write is under way, at its first read.
	// These two patterns are registered first, so they answer.
	env.qs.AddQueryPatternWithCallback(exactly(selectTableIntentSQL),
		mock.MakeQueryResult(intentColumns, [][]any{createIntentRow(testIntentID, 0)}), func(string) { cancel() })
	var writeErr error
	wrote := false
	env.qs.AddQueryPatternWithContextCallback("^INSERT INTO multigres.tablegroup_table",
		mock.MakeQueryResult([]string{"table_id"}, [][]any{{testTableID}}), func(ctx context.Context, _ string) {
			wrote, writeErr = true, ctx.Err()
		})
	env.expectShardedTables(shardedTableCatalog{})

	_, err := env.pm.CommitShardedTableChanges(ctx, commitIntents(testIntentID))
	require.NoError(t, err)
	require.ErrorIs(t, ctx.Err(), context.Canceled, "the caller did go away")
	require.True(t, wrote)
	require.NoError(t, writeErr, "the write ran on a context its caller cannot end")
	assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
}

// Nor does a caller that goes away before the write has begun: the check that
// this pooler is the catalog primary comes first, and queries postgres.
func TestCommitShardedTableChanges_OutlivesACallerThatLeavesDuringThePrimaryCheck(t *testing.T) {
	env := newCatalogTestEnv(t)
	ctx, cancel := context.WithCancel(t.Context())
	// The caller gives up while the first recovery-mode query is running. A
	// real connection fails a query whose context has ended; the mock answers
	// it anyway, so the test reads what the query's context says. Registered
	// first, so it answers.
	var checkErrs []error
	env.qs.AddQueryPatternWithContextCallback("SELECT pg_is_in_recovery",
		mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"f"}}), func(queryCtx context.Context, _ string) {
			cancel()
			checkErrs = append(checkErrs, queryCtx.Err())
		})
	env.expectShardedTables(shardedTableCatalog{intents: map[int64][]any{testIntentID: createIntentRow(testIntentID, 0)}})

	_, err := env.pm.CommitShardedTableChanges(ctx, commitIntents(testIntentID))
	require.NoError(t, err)
	require.ErrorIs(t, ctx.Err(), context.Canceled, "the caller did go away")
	require.NotEmpty(t, checkErrs, "the primary check queried postgres")
	for _, checkErr := range checkErrs {
		require.NoError(t, checkErr, "the primary check ran on a context its caller cannot end")
	}
	assert.Len(t, env.queriesMatching("INSERT INTO multigres.tablegroup_table"), 1)
	assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
}

// A rollback deletes the intents it names, by id and by transaction. One that
// is already gone is skipped, so the call can be repeated.
func TestAbortShardedTableChanges(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{
		intents: map[int64][]any{testIntentID: createIntentRow(testIntentID, 0)},
		givenUp: []int64{38},
	})

	_, err := env.pm.AbortShardedTableChanges(t.Context(), &multipoolermanagerdatapb.AbortShardedTableChangesRequest{
		IntentIds:    []int64{testIntentID, 99},
		Transactions: []*multipoolermanagerdatapb.ShardTransaction{testTransaction()},
	})
	require.NoError(t, err)

	assert.Equal(t, queriesOf(lockQueries, []string{
		deleteTableIntentSQL,
		deleteTableIntentSQL,
		selectTransactionShardSQL,
		deleteTransactionIntentsSQL,
		"COMMIT",
	}), env.queries)
	assert.Equal(t, [][]any{{testIntentID}, {int64(99)}}, env.argsOf("DELETE FROM multigres.table_intent WHERE intent_id"))
	assert.Equal(t, [][]any{{testShardLow, testXactID, testXactStart}}, env.argsOf("WHERE shard_id = $1 AND xact_id = $2"))
	assert.Empty(t, env.queriesMatching("routing_version + 1"), "an intent is not in the snapshot: no version advance")
}

func TestGeneratedShardKeyName(t *testing.T) {
	tests := []struct {
		name  string
		table string
		want  string
	}{
		{"a short name", "orders", "orders_shard_key"},
		{"a name that leaves no room for the suffix is cut", strings.Repeat("a", 63), strings.Repeat("a", 53) + "_shard_key"},
		{"a name that just fits", strings.Repeat("a", 53), strings.Repeat("a", 53) + "_shard_key"},
		// "é" is two bytes: 27 of them are 54 bytes, one more than fits, and
		// the cut must not split the last one.
		{"a multibyte name is cut at a character", strings.Repeat("é", 27), strings.Repeat("é", 26) + "_shard_key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := generatedShardKeyName(tt.table)
			assert.Equal(t, tt.want, got)
			assert.LessOrEqual(t, len(got), maxIdentifierBytes)
		})
	}
}
