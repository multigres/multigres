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
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
)

const (
	testTableID    = int64(11)
	testShardKeyID = int64(32)
	testIndexID    = int64(21)
)

// shardedTableCatalog is what ChangeShardedTables reads from the catalog in a
// test. The zero value is a catalog that accepts the registration of
// public.orders in commerce: the table is not registered, commerce is an
// active managed tablegroup with two active shards, and the hash shard index
// is active.
type shardedTableCatalog struct {
	registeredIn string   // the tablegroup the table already has a row in, if any
	primaryKey   [][]any  // the registered table's primary shard key; nil is orders_shard_key on customer_id through hash
	tableGroup   [][]any  // the tablegroup lookup's rows; nil is active commerce
	connection   string   // the connection serving the tablegroup, if foreign
	shards       []string // nil is 0-80 and 80-inf
	index        [][]any  // the shard index lookup's rows; nil is the active hash index
}

var noRows = [][]any{}

// expectShardedTables registers every read and write a change can make, with
// the catalog_state lock, the primary checks and the commit. Patterns are not
// consumed, so a table is registered throughout a call or not at all.
func (env *tableGroupTestEnv) expectShardedTables(c shardedTableCatalog) {
	env.expectLock()
	var registered [][]any
	if c.registeredIn != "" {
		registered = [][]any{{testTableID, testTableGroupID, c.registeredIn}}
	}
	env.expect("^"+regexp.QuoteMeta(selectRegisteredTableSQL)+"$", []string{"table_id", "tablegroup_id", "name"}, registered)
	if c.primaryKey == nil {
		c.primaryKey = [][]any{{"orders_shard_key", "hash", `["customer_id"]`}}
	}
	env.expect("^"+regexp.QuoteMeta(selectPrimaryShardKeySQL)+"$", []string{"name", "index", "columns"}, c.primaryKey)
	if c.tableGroup == nil {
		c.tableGroup = [][]any{{testTableGroupID, tableGroupStateActive}}
	}
	env.expect("^"+regexp.QuoteMeta(selectTableGroupForShareSQL)+"$", []string{"tablegroup_id", "state"}, c.tableGroup)
	var served [][]any
	if c.connection != "" {
		served = [][]any{{c.connection}}
	}
	env.expect(regexp.QuoteMeta(selectTableGroupConnectionSQL), []string{"name"}, served)
	if c.shards == nil {
		c.shards = []string{"0-80", "80-inf"}
	}
	shardRows := make([][]any, len(c.shards))
	for i, name := range c.shards {
		shardRows[i] = []any{name}
	}
	env.expect("^"+regexp.QuoteMeta(selectActiveShardNamesSQL)+"$", []string{"shard_name"}, shardRows)
	if c.index == nil {
		c.index = [][]any{{testIndexID, "hash", "{}", shardStateActive}}
	}
	env.expect("^"+regexp.QuoteMeta(selectShardIndexSQL)+"$", []string{"shard_index_id", "type", "params", "state"}, c.index)
	env.expect("^INSERT INTO multigres.tablegroup_table", []string{"table_id"}, [][]any{{testTableID}})
	env.expect("^INSERT INTO multigres.shard_key \\(", []string{"shard_key_id"}, [][]any{{testShardKeyID}})
	env.expect("^INSERT INTO multigres.shard_key_column", nil, nil)
	env.expect("^DELETE FROM multigres\\.", nil, nil)
	env.expectCatalogRows()
	env.expectAdvance(5)
	env.expectCommit()
	env.expect("^ROLLBACK$", nil, nil)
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

// changes builds a request from registrations and removals, in order.
func changes(items ...any) *multipoolermanagerdatapb.ChangeShardedTablesRequest {
	req := &multipoolermanagerdatapb.ChangeShardedTablesRequest{}
	for _, item := range items {
		switch c := item.(type) {
		case *multipoolermanagerdatapb.ShardedTableRegistration:
			req.Changes = append(req.Changes, &multipoolermanagerdatapb.ShardedTableChange{
				Change: &multipoolermanagerdatapb.ShardedTableChange_Register{Register: c},
			})
		case *multipoolermanagerdatapb.ShardedTableRemoval:
			req.Changes = append(req.Changes, &multipoolermanagerdatapb.ShardedTableChange{
				Change: &multipoolermanagerdatapb.ShardedTableChange_Unregister{Unregister: c},
			})
		default:
			panic("changes takes registrations and removals")
		}
	}
	return req
}

// snapshotQueries are the reads of validateCatalogWrite, which checks the
// snapshot a change would leave.
var snapshotQueries = []string{
	snapshotTableGroupsQuery, snapshotShardsQuery, snapshotTablesQuery,
	snapshotShardIndicesQuery, snapshotShardKeysQuery, snapshotShardKeyColumnsQuery, selectFencesSQL,
}

func TestChangeShardedTables_Register(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{})

	resp, err := env.pm.ChangeShardedTables(t.Context(), changes(registerOrders()))
	require.NoError(t, err)
	assert.Equal(t, int64(5), resp.RoutingVersion, "the version the write committed at")

	// One catalog write: the catalog_state lock first, then the checks and
	// the rows, then what every snapshot change does before it commits.
	want := []string{
		"SELECT pg_is_in_recovery()",
		"SELECT pg_is_in_recovery()",
		"SELECT routing_version, plan_epoch FROM multigres.catalog_state FOR UPDATE",
		selectRegisteredTableSQL,
		"SELECT tablegroup_id, state FROM multigres.tablegroup WHERE name = $1 FOR SHARE",
		selectTableGroupConnectionSQL,
		selectActiveShardNamesSQL,
		selectShardIndexSQL,
		insertTableSQL,
		insertShardKeySQL,
		insertShardKeyColumnSQL,
	}
	want = append(want, snapshotQueries...)
	want = append(want,
		"UPDATE multigres.catalog_state SET routing_version = routing_version + 1, plan_epoch = plan_epoch + 1 RETURNING routing_version, plan_epoch",
		"COMMIT")
	assert.Equal(t, want, env.queries)
	assert.Equal(t, [][]any{{"public", "orders", testTableGroupID}}, env.argsOf("INSERT INTO multigres.tablegroup_table"))
	assert.Equal(t, [][]any{{testTableID, testIndexID, "orders_shard_key", "primary", "active"}}, env.argsOf("INSERT INTO multigres.shard_key ("),
		"an unnamed key is named after its table")
	assert.Equal(t, [][]any{{testShardKeyID, 1, "customer_id"}}, env.argsOf("INSERT INTO multigres.shard_key_column"))
	assert.Equal(t, [][]any{{testTableGroupID, "active"}}, env.argsOf("FROM multigres.shard WHERE"), "only active shards hold the table")
}

// The shards are a set: the order the gateway lists them in is its own.
func TestChangeShardedTables_ShardsInAnyOrder(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{})
	r := registerOrders()
	r.Shards = []string{"80-inf", "0-80"}

	_, err := env.pm.ChangeShardedTables(t.Context(), changes(r))
	require.NoError(t, err)
	assert.Len(t, env.queriesMatching("INSERT INTO multigres.tablegroup_table"), 1)
}

func TestChangeShardedTables_NamedKey(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{})
	r := registerOrders()
	r.ShardKeyName = "by_customer"

	_, err := env.pm.ChangeShardedTables(t.Context(), changes(r))
	require.NoError(t, err)
	assert.Equal(t, [][]any{{testTableID, testIndexID, "by_customer", "primary", "active"}}, env.argsOf("INSERT INTO multigres.shard_key ("))
}

func TestChangeShardedTables_Unregister(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{registeredIn: "commerce"})

	resp, err := env.pm.ChangeShardedTables(t.Context(), changes(unregisterOrders()))
	require.NoError(t, err)
	assert.Equal(t, int64(5), resp.RoutingVersion)

	want := []string{
		"SELECT pg_is_in_recovery()",
		"SELECT pg_is_in_recovery()",
		"SELECT routing_version, plan_epoch FROM multigres.catalog_state FOR UPDATE",
		selectRegisteredTableSQL,
		selectActiveShardNamesSQL,
		deleteShardKeyColumnsSQL,
		deleteShardKeysSQL,
		deleteTableSQL,
	}
	want = append(want, snapshotQueries...)
	want = append(want,
		"UPDATE multigres.catalog_state SET routing_version = routing_version + 1, plan_epoch = plan_epoch + 1 RETURNING routing_version, plan_epoch",
		"COMMIT")
	assert.Equal(t, want, env.queries, "the rows go in the order their foreign keys allow")
	for _, args := range env.argsOf("DELETE FROM multigres.") {
		assert.Equal(t, []any{testTableID}, args)
	}
}

// What a change finds already done writes nothing, and a call that writes
// nothing advances no version: gateways do not refetch a snapshot that has
// not changed.
func TestChangeShardedTables_NothingToWrite(t *testing.T) {
	tests := []struct {
		name    string
		catalog shardedTableCatalog
		request *multipoolermanagerdatapb.ChangeShardedTablesRequest
	}{
		{
			name:    "IF NOT EXISTS on a registered table",
			catalog: shardedTableCatalog{registeredIn: "commerce"},
			request: func() *multipoolermanagerdatapb.ChangeShardedTablesRequest {
				r := registerOrders()
				r.IfNotExists = true
				return changes(r)
			}(),
		},
		{
			// The shards skipped the CREATE TABLE, whatever key it named.
			name:    "IF NOT EXISTS on a table registered in the same tablegroup with another key",
			catalog: shardedTableCatalog{registeredIn: "commerce", primaryKey: [][]any{{"by_region", "hash", `["region"]`}}},
			request: func() *multipoolermanagerdatapb.ChangeShardedTablesRequest {
				r := registerOrders()
				r.IfNotExists = true
				return changes(r)
			}(),
		},
		{
			name:    "the removal of a table that is not registered",
			request: changes(unregisterOrders()),
		},
		{
			// The gateway's removal went through, its answer was lost, and
			// another transaction created the table again before the repeat:
			// the new table is not the one the gateway dropped.
			name:    "the removal of a name that is registered under another id",
			catalog: shardedTableCatalog{registeredIn: "commerce"},
			request: func() *multipoolermanagerdatapb.ChangeShardedTablesRequest {
				u := unregisterOrders()
				u.TableId = testTableID - 1
				return changes(u)
			}(),
		},
		{
			// The gateway repeats a call whose answer it lost.
			name:    "a registration the catalog already has, exactly",
			catalog: shardedTableCatalog{registeredIn: "commerce"},
			request: changes(registerOrders()),
		},
		{
			name:    "a registration the catalog already has, under the key name it would generate",
			catalog: shardedTableCatalog{registeredIn: "commerce"},
			request: func() *multipoolermanagerdatapb.ChangeShardedTablesRequest {
				r := registerOrders()
				r.ShardKeyName = "orders_shard_key"
				return changes(r)
			}(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectShardedTables(tt.catalog)

			resp, err := env.pm.ChangeShardedTables(t.Context(), tt.request)
			require.NoError(t, err)
			assert.Equal(t, int64(4), resp.RoutingVersion, "the version the catalog already had")
			assert.Equal(t, int64(2), resp.PlanEpoch)
			assert.Empty(t, env.queriesMatching("INSERT"))
			assert.Empty(t, env.queriesMatching("DELETE"))
			assert.Empty(t, env.queriesMatching("routing_version + 1"))
			assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
		})
	}
}

func TestChangeShardedTables_RefusedByTheCatalog(t *testing.T) {
	tests := []struct {
		name     string
		catalog  shardedTableCatalog
		request  *multipoolermanagerdatapb.ChangeShardedTablesRequest
		code     mtrpcpb.Code
		sqlstate string
		contains string
	}{
		{
			name: "the table is already registered", catalog: shardedTableCatalog{registeredIn: "analytics"},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_ALREADY_EXISTS, sqlstate: mterrors.PgSSDuplicateTable, contains: `relation "orders" already exists`,
		},
		{
			// The statement created the table on commerce's shards: the
			// catalog has the name in analytics, on other shards.
			name: "IF NOT EXISTS on a table registered in another tablegroup", catalog: shardedTableCatalog{registeredIn: "analytics"},
			request: func() *multipoolermanagerdatapb.ChangeShardedTablesRequest {
				r := registerOrders()
				r.IfNotExists = true
				return changes(r)
			}(),
			code: mtrpcpb.Code_ALREADY_EXISTS, sqlstate: mterrors.PgSSDuplicateTable, contains: `relation "orders" already exists`,
		},
		{
			name: "the table is registered with another key column", catalog: shardedTableCatalog{registeredIn: "commerce", primaryKey: [][]any{{"orders_shard_key", "hash", `["region"]`}}},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_ALREADY_EXISTS, sqlstate: mterrors.PgSSDuplicateTable, contains: `relation "orders" already exists`,
		},
		{
			name: "the table is registered with more key columns", catalog: shardedTableCatalog{registeredIn: "commerce", primaryKey: [][]any{{"orders_shard_key", "hash", `["customer_id", "region"]`}}},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_ALREADY_EXISTS, contains: `relation "orders" already exists`,
		},
		{
			name: "the table is registered through another shard index", catalog: shardedTableCatalog{registeredIn: "commerce", primaryKey: [][]any{{"orders_shard_key", "hash_xx", `["customer_id"]`}}},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_ALREADY_EXISTS, contains: `relation "orders" already exists`,
		},
		{
			name: "the table is registered under another key name", catalog: shardedTableCatalog{registeredIn: "commerce", primaryKey: [][]any{{"by_customer", "hash", `["customer_id"]`}}},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_ALREADY_EXISTS, contains: `relation "orders" already exists`,
		},
		{
			name: "the table is registered without an active primary shard key", catalog: shardedTableCatalog{registeredIn: "commerce", primaryKey: noRows},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_ALREADY_EXISTS, contains: `relation "orders" already exists`,
		},
		{
			name: "the tablegroup does not exist", catalog: shardedTableCatalog{tableGroup: noRows},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_NOT_FOUND, sqlstate: mterrors.PgSSUndefinedObject, contains: `tablegroup "commerce" does not exist`,
		},
		{
			name: "the tablegroup is still being created", catalog: shardedTableCatalog{tableGroup: [][]any{{testTableGroupID, tableGroupStateCreating}}},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_FAILED_PRECONDITION, contains: `tablegroup "commerce" is creating, not active`,
		},
		{
			name: "the tablegroup is being dropped", catalog: shardedTableCatalog{tableGroup: [][]any{{testTableGroupID, tableGroupStateDropping}}},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_FAILED_PRECONDITION, contains: `tablegroup "commerce" is dropping, not active`,
		},
		{
			name: "the tablegroup is foreign", catalog: shardedTableCatalog{connection: "warehouse"},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSWrongObjectType, contains: `tablegroup "commerce" is a foreign tablegroup`,
		},
		{
			name: "the table was created on other shards than the active ones", catalog: shardedTableCatalog{shards: []string{"0-40", "40-80", "80-inf"}},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_ABORTED, contains: `the active shards of tablegroup "commerce" are [0-40 40-80 80-inf], and the statement ran on [0-80 80-inf]`,
		},
		{
			name: "the tablegroup has no active shard", catalog: shardedTableCatalog{shards: []string{}},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_ABORTED, contains: `the active shards of tablegroup "commerce" are []`,
		},
		{
			name: "the shard index does not exist", catalog: shardedTableCatalog{index: noRows},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_NOT_FOUND, sqlstate: mterrors.PgSSUndefinedObject, contains: `shard index "hash" does not exist`,
		},
		{
			name: "the shard index is not active", catalog: shardedTableCatalog{index: [][]any{{testIndexID, "hash", "{}", "preparing"}}},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_FAILED_PRECONDITION, contains: `shard index "hash" is preparing, not active`,
		},
		{
			name: "the shard index is of a type this binary lacks", catalog: shardedTableCatalog{index: [][]any{{testIndexID, "geo", "{}", shardStateActive}}},
			request: changes(registerOrders()),
			code:    mtrpcpb.Code_FAILED_PRECONDITION, contains: "geo",
		},
		{
			name: "the shard index takes one column",
			request: func() *multipoolermanagerdatapb.ChangeShardedTablesRequest {
				r := registerOrders()
				r.ShardKeyColumns = []string{"customer_id", "region"}
				return changes(r)
			}(),
			code: mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSFeatureNotSupported, contains: `shard index "hash" takes one column, not 2`,
		},
		{
			name: "the table was dropped on other shards than the active ones", catalog: shardedTableCatalog{registeredIn: "commerce", shards: []string{"0-inf"}},
			request: changes(unregisterOrders()),
			code:    mtrpcpb.Code_ABORTED, contains: `the active shards of tablegroup "commerce" are [0-inf], and the statement ran on [0-80 80-inf]`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectShardedTables(tt.catalog)

			_, err := env.pm.ChangeShardedTables(t.Context(), tt.request)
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

// The changes of a call are one transaction: one that the catalog refuses
// takes the ones before it with it.
func TestChangeShardedTables_AllOrNothing(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectShardedTables(shardedTableCatalog{})
	payments := registerOrders()
	payments.TableName = "payments"
	refunds := registerOrders()
	refunds.TableName = "refunds"
	refunds.ShardKeyColumns = []string{"order_id", "region"} // one more than hash takes

	_, err := env.pm.ChangeShardedTables(t.Context(), changes(payments, refunds))
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	assert.Equal(t, [][]any{{"public", "payments", testTableGroupID}}, env.argsOf("INSERT INTO multigres.tablegroup_table"),
		"the first table's rows were written")
	assert.Empty(t, env.queriesMatching("COMMIT"), "and are not committed")
	assert.Equal(t, "ROLLBACK", env.queries[len(env.queries)-1])
}

// A transaction that drops a table and creates it again sends the removal
// first, and both are applied.
func TestChangeShardedTables_AppliesTheChangesInOrder(t *testing.T) {
	env := newCatalogTestEnv(t)
	// The table is registered when the removal looks it up, and gone when the
	// registration does.
	env.qs.AddQueryPatternOnce("^"+regexp.QuoteMeta(selectRegisteredTableSQL)+"$",
		mock.MakeQueryResult([]string{"table_id", "tablegroup_id", "name"}, [][]any{{testTableID - 1, testTableGroupID, "commerce"}}))
	env.expectShardedTables(shardedTableCatalog{})

	dropped := unregisterOrders()
	dropped.TableId = testTableID - 1
	_, err := env.pm.ChangeShardedTables(t.Context(), changes(dropped, registerOrders()))
	require.NoError(t, err)
	var writes []string
	for _, q := range env.queries {
		if strings.HasPrefix(q, "DELETE") || strings.HasPrefix(q, "INSERT") {
			writes = append(writes, q)
		}
	}
	assert.Equal(t, []string{
		deleteShardKeyColumnsSQL, deleteShardKeysSQL, deleteTableSQL,
		insertTableSQL, insertShardKeySQL, insertShardKeyColumnSQL,
	}, writes)
	assert.Len(t, env.queriesMatching("routing_version + 1"), 1, "the versions advance once for the call")
}

func TestChangeShardedTables_RejectsBeforeAnyCatalogAccess(t *testing.T) {
	tooLong := strings.Repeat("n", maxIdentifierBytes+1)
	register := func(edit func(*multipoolermanagerdatapb.ShardedTableRegistration)) *multipoolermanagerdatapb.ChangeShardedTablesRequest {
		r := registerOrders()
		edit(r)
		return changes(r)
	}
	unregister := func(edit func(*multipoolermanagerdatapb.ShardedTableRemoval)) *multipoolermanagerdatapb.ChangeShardedTablesRequest {
		u := unregisterOrders()
		edit(u)
		return changes(u)
	}
	tests := []struct {
		name     string
		request  *multipoolermanagerdatapb.ChangeShardedTablesRequest
		contains string
	}{
		{"no changes", &multipoolermanagerdatapb.ChangeShardedTablesRequest{}, "no sharded table changes given"},
		{
			"a change that is neither kind",
			&multipoolermanagerdatapb.ChangeShardedTablesRequest{Changes: []*multipoolermanagerdatapb.ShardedTableChange{{}}},
			"sharded table change 1: it neither registers nor unregisters a table",
		},
		{"no tablegroup", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.Tablegroup = "" }), "needs a tablegroup"},
		{"no schema", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.SchemaName = "" }), "needs a schema and a table name"},
		{"no table", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.TableName = "" }), "needs a schema and a table name"},
		{"no shard index", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.ShardIndex = "" }), "needs a shard index"},
		{"no key column", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.ShardKeyColumns = nil }), "at least one column"},
		{"no shards", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.Shards = nil }), "names the shards the table was created on"},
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
		{"the default tablegroup", register(func(r *multipoolermanagerdatapb.ShardedTableRegistration) { r.Tablegroup = "default" }), "cannot have a shard key"},
		{"a removal without a table", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.TableName = "" }), "needs a schema and a table name"},
		{"a removal without a table id", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.TableId = 0 }), "names the catalog id of the table that was dropped"},
		{"a removal with a negative table id", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.TableId = -4 }), "names the catalog id of the table that was dropped"},
		{"a removal with a schema name too long", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.SchemaName = tooLong }), "is longer than 63 bytes"},
		{"a removal with a table name too long", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.TableName = tooLong }), "is longer than 63 bytes"},
		{"a removal without shards", unregister(func(u *multipoolermanagerdatapb.ShardedTableRemoval) { u.Shards = nil }), "names the shards the table was dropped on"},
		{
			"a malformed change after a good one",
			changes(registerOrders(), &multipoolermanagerdatapb.ShardedTableRemoval{SchemaName: "public"}),
			"sharded table change 2: a sharded table needs a schema and a table name",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectPrimary()

			_, err := env.pm.ChangeShardedTables(t.Context(), tt.request)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err), "%v", err)
			assert.Contains(t, err.Error(), tt.contains)
			assert.Empty(t, env.queriesMatching("multigres."), "the catalog was not read")
		})
	}
}

func TestChangeShardedTables_RequiresTheElectedPrimary(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.pm.stateManager = NewStateManager(env.pm.logger, env.pm.record, nilConsensusStatus)
	env.pm.stateManager.pgMode = pgmode.Primary
	env.expectPrimary()

	_, err := env.pm.ChangeShardedTables(t.Context(), changes(registerOrders()))
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	assert.Empty(t, env.queriesMatching("multigres."), "the catalog was not read")
}

// The gateway calls once it has committed the shards, so a caller that stops
// waiting does not stop the write.
func TestChangeShardedTables_OutlivesItsCaller(t *testing.T) {
	env := newCatalogTestEnv(t)
	ctx, cancel := context.WithCancel(t.Context())
	// The caller gives up while the write is under way, at its first read.
	// These two patterns are registered first, so they answer.
	env.qs.AddQueryPatternWithCallback("^"+regexp.QuoteMeta(selectRegisteredTableSQL)+"$",
		mock.MakeQueryResult([]string{"table_id", "tablegroup_id", "name"}, nil), func(string) { cancel() })
	var writeErr error
	wrote := false
	env.qs.AddQueryPatternWithContextCallback("^INSERT INTO multigres.tablegroup_table",
		mock.MakeQueryResult([]string{"table_id"}, [][]any{{testTableID}}), func(ctx context.Context, _ string) {
			wrote, writeErr = true, ctx.Err()
		})
	env.expectShardedTables(shardedTableCatalog{})

	_, err := env.pm.ChangeShardedTables(ctx, changes(registerOrders()))
	require.NoError(t, err)
	require.ErrorIs(t, ctx.Err(), context.Canceled, "the caller did go away")
	require.True(t, wrote)
	require.NoError(t, writeErr, "the write ran on a context its caller cannot end")
	assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
}

// Nor does a caller that goes away before the write has begun: the check that
// this pooler is the catalog primary comes first, and queries postgres.
func TestChangeShardedTables_OutlivesACallerThatLeavesDuringThePrimaryCheck(t *testing.T) {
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
	env.expectShardedTables(shardedTableCatalog{})

	_, err := env.pm.ChangeShardedTables(ctx, changes(registerOrders()))
	require.NoError(t, err)
	require.ErrorIs(t, ctx.Err(), context.Canceled, "the caller did go away")
	require.NotEmpty(t, checkErrs, "the primary check queried postgres")
	for _, checkErr := range checkErrs {
		require.NoError(t, checkErr, "the primary check ran on a context its caller cannot end")
	}
	assert.Len(t, env.queriesMatching("INSERT INTO multigres.tablegroup_table"), 1)
	assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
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
