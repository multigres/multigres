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
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

const (
	testTableID    = int64(11)
	testShardKeyID = int64(32)
	testIndexID    = int64(21)
)

// registerCatalog is what RegisterShardedTable reads from the catalog in a
// test. The zero value is a catalog that accepts the registration of
// public.orders in commerce: the table is not registered, commerce is an
// active managed tablegroup with two active shards and no routing rules, and
// the hash shard index is active.
type registerCatalog struct {
	registeredIn string  // the tablegroup the table already has a row in, if any
	tableGroup   [][]any // the tablegroup lookup's rows; nil is active commerce
	connection   string  // the connection serving the tablegroup, if foreign
	rules        int64
	shards       []string // nil is 0-80 and 80-inf
	index        [][]any  // the shard index lookup's rows; nil is the active hash index
}

var noRows = [][]any{}

// expectRegister registers every read and write of a registration. The
// catalog_state lock and the primary check are registered too.
func (env *tableGroupTestEnv) expectRegister(c registerCatalog) {
	env.expectLock()
	var registered [][]any
	if c.registeredIn != "" {
		registered = [][]any{{testTableID - 1, testTableGroupID, c.registeredIn}}
	}
	env.expect("^"+regexp.QuoteMeta(selectRegisteredTableSQL)+"$", []string{"table_id", "tablegroup_id", "name"}, registered)
	if c.tableGroup == nil {
		c.tableGroup = [][]any{{testTableGroupID, tableGroupStateActive}}
	}
	env.dropLookupOn(c.connection, c.tableGroup...)
	env.expect("^"+regexp.QuoteMeta(countTableGroupRulesSQL)+"$", []string{"count"}, [][]any{{c.rules}})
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
	env.expect("^ROLLBACK$", nil, nil)
}

func registerOrders() *multipoolermanagerdatapb.RegisterShardedTableRequest {
	return &multipoolermanagerdatapb.RegisterShardedTableRequest{
		Tablegroup:      "commerce",
		SchemaName:      "public",
		TableName:       "orders",
		ShardKeyColumns: []string{"customer_id"},
		ShardIndex:      "hash",
	}
}

func TestRegisterShardedTable_WritesTheRowsAndHoldsTheTransaction(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectRegister(registerCatalog{})
	env.expectCommit()

	resp, err := env.pm.RegisterShardedTable(t.Context(), registerOrders())
	require.NoError(t, err)
	assert.NotEmpty(t, resp.CatalogTransactionId)
	assert.False(t, resp.AlreadyExists)
	assert.Equal(t, []string{"0-80", "80-inf"}, resp.Shards)
	assert.Equal(t, testTableID, resp.TableId)
	assert.Equal(t, "orders_shard_key", resp.ShardKeyName, "an unnamed key is named after its table")
	assert.Equal(t, "hash", resp.ShardIndexType, "the gateway checks the key column's type against the index")
	assert.Equal(t, "{}", resp.ShardIndexParams)

	assert.Equal(t, []string{
		"SELECT pg_is_in_recovery()",
		"SELECT pg_is_in_recovery()",
		"SELECT routing_version, plan_epoch FROM multigres.catalog_state FOR UPDATE",
		selectRegisteredTableSQL,
		"SELECT tablegroup_id, state FROM multigres.tablegroup WHERE name = $1 FOR UPDATE",
		selectTableGroupConnectionSQL,
		countTableGroupRulesSQL,
		selectActiveShardNamesSQL,
		selectShardIndexSQL,
		insertTableSQL,
		insertShardKeySQL,
		insertShardKeyColumnSQL,
	}, env.queries, "the catalog_state lock comes first, and nothing commits")
	assert.Equal(t, [][]any{{"public", "orders", testTableGroupID}}, env.argsOf("INSERT INTO multigres.tablegroup_table"))
	assert.Equal(t, [][]any{{testTableID, testIndexID, "orders_shard_key", "primary", "active"}}, env.argsOf("INSERT INTO multigres.shard_key ("))
	assert.Equal(t, [][]any{{testShardKeyID, 1, "customer_id"}}, env.argsOf("INSERT INTO multigres.shard_key_column"))
	assert.Equal(t, [][]any{{testTableGroupID, "active"}}, env.argsOf("FROM multigres.shard WHERE"), "only active shards hold the table")
	require.NotNil(t, env.pm.heldCatalog.find(resp.CatalogTransactionId), "the transaction stays open")
}

func TestRegisterShardedTable_NamedKey(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectRegister(registerCatalog{})
	req := registerOrders()
	req.ShardKeyName = "by_customer"

	resp, err := env.pm.RegisterShardedTable(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, "by_customer", resp.ShardKeyName)
	assert.Equal(t, "by_customer", env.argsOf("INSERT INTO multigres.shard_key (")[0][2])
}

func TestRegisterShardedTable_SecondStatementUsesTheOpenTransaction(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectRegister(registerCatalog{})

	first, err := env.pm.RegisterShardedTable(t.Context(), registerOrders())
	require.NoError(t, err)
	req := registerOrders()
	req.TableName = "invoices"
	req.CatalogTransactionId = first.CatalogTransactionId
	second, err := env.pm.RegisterShardedTable(t.Context(), req)
	require.NoError(t, err)

	assert.Equal(t, first.CatalogTransactionId, second.CatalogTransactionId)
	assert.Len(t, env.queriesMatching("FOR UPDATE"), 3, "one catalog_state lock, and the tablegroup lock of each statement")
	assert.Len(t, env.queriesMatching("catalog_state FOR UPDATE"), 1)
	assert.Equal(t, "invoices_shard_key", second.ShardKeyName)
}

func TestRegisterShardedTable_AlreadyRegistered(t *testing.T) {
	t.Run("IF NOT EXISTS reports it and keeps the transaction usable", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectRegister(registerCatalog{registeredIn: "commerce"})
		env.expectCommit()
		req := registerOrders()
		req.IfNotExists = true

		resp, err := env.pm.RegisterShardedTable(t.Context(), req)
		require.NoError(t, err)
		assert.True(t, resp.AlreadyExists)
		assert.Empty(t, resp.Shards)
		assert.Empty(t, env.queriesMatching("INSERT INTO"))
		require.NotNil(t, env.pm.heldCatalog.find(resp.CatalogTransactionId))

		// Nothing in the snapshot changed, so committing advances nothing.
		concluded, err := env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(resp.CatalogTransactionId, actionCommit))
		require.NoError(t, err)
		assert.Equal(t, int64(4), concluded.RoutingVersion)
		assert.Empty(t, env.queriesMatching("UPDATE multigres.catalog_state"))
		assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
	})
	t.Run("otherwise it is a duplicate table, and the transaction ends", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectRegister(registerCatalog{registeredIn: "billing"})

		_, err := env.pm.RegisterShardedTable(t.Context(), registerOrders())
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_ALREADY_EXISTS, mterrors.Code(err))
		var diag *mterrors.PgDiagnostic
		require.ErrorAs(t, err, &diag)
		assert.Equal(t, mterrors.PgSSDuplicateTable, diag.Code)
		assert.Equal(t, `relation "orders" already exists`, diag.Message)
		assert.Contains(t, diag.Detail, `tablegroup "billing"`)
		assert.Empty(t, env.queriesMatching("INSERT INTO"))
		assert.Equal(t, "ROLLBACK", env.queries[len(env.queries)-1], "a failed statement rolls the catalog transaction back")
		assert.Nil(t, env.pm.heldCatalog.held, "and frees the slot")
	})
}

func TestRegisterShardedTable_RefusedByTheCatalog(t *testing.T) {
	cases := []struct {
		name     string
		catalog  registerCatalog
		columns  []string
		code     mtrpcpb.Code
		sqlstate string // of the diagnostic the error carries, if any
		contains string
	}{
		{
			name:    "the tablegroup does not exist",
			catalog: registerCatalog{tableGroup: noRows},
			code:    mtrpcpb.Code_NOT_FOUND, sqlstate: mterrors.PgSSUndefinedObject,
			contains: `tablegroup "commerce" does not exist`,
		},
		{
			name:    "the tablegroup is still being created",
			catalog: registerCatalog{tableGroup: [][]any{{testTableGroupID, tableGroupStateCreating}}},
			code:    mtrpcpb.Code_FAILED_PRECONDITION, contains: "is creating, not active",
		},
		{
			name:    "the tablegroup is being dropped",
			catalog: registerCatalog{tableGroup: [][]any{{testTableGroupID, tableGroupStateDropping}}},
			code:    mtrpcpb.Code_FAILED_PRECONDITION, contains: "is dropping, not active",
		},
		{
			name:    "the tablegroup is foreign",
			catalog: registerCatalog{connection: "legacy"},
			code:    mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSWrongObjectType,
			contains: "is a foreign tablegroup",
		},
		{
			name:    "an operation is moving the tablegroup",
			catalog: registerCatalog{rules: 2},
			code:    mtrpcpb.Code_FAILED_PRECONDITION, contains: "source or target of 2 routing rule(s)",
		},
		{
			name:    "the tablegroup has no active shard",
			catalog: registerCatalog{shards: []string{}},
			code:    mtrpcpb.Code_FAILED_PRECONDITION, contains: "has no active shards",
		},
		{
			name:    "the shard index does not exist",
			catalog: registerCatalog{index: noRows},
			code:    mtrpcpb.Code_NOT_FOUND, sqlstate: mterrors.PgSSUndefinedObject,
			contains: `shard index "hash" does not exist`,
		},
		{
			name:    "the shard index is retired",
			catalog: registerCatalog{index: [][]any{{testIndexID, "hash", "{}", "retired"}}},
			code:    mtrpcpb.Code_FAILED_PRECONDITION, contains: "is retired, not active",
		},
		{
			name:    "the shard index is of a type this binary does not have",
			catalog: registerCatalog{index: [][]any{{testIndexID, "acme.region", "{}", shardStateActive}}},
			code:    mtrpcpb.Code_FAILED_PRECONDITION, contains: "acme.region",
		},
		{
			name:    "a hash index takes one column",
			columns: []string{"customer_id", "region"},
			code:    mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSFeatureNotSupported,
			contains: `shard index "hash" takes one column, not 2`,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectRegister(c.catalog)
			req := registerOrders()
			if c.columns != nil {
				req.ShardKeyColumns = c.columns
			}

			_, err := env.pm.RegisterShardedTable(t.Context(), req)
			require.Error(t, err)
			assert.Equal(t, c.code, mterrors.Code(err))
			assert.Contains(t, err.Error(), c.contains)
			var diag *mterrors.PgDiagnostic
			if c.sqlstate != "" {
				require.ErrorAs(t, err, &diag)
				assert.Equal(t, c.sqlstate, diag.Code)
			}
			assert.Empty(t, env.queriesMatching("INSERT INTO"), "nothing is written")
			assert.Equal(t, "ROLLBACK", env.queries[len(env.queries)-1])
			assert.Nil(t, env.pm.heldCatalog.held)
		})
	}
}

func TestRegisterShardedTable_RejectsBeforeAnyCatalogAccess(t *testing.T) {
	cases := []struct {
		name     string
		edit     func(*multipoolermanagerdatapb.RegisterShardedTableRequest)
		contains string
	}{
		{"no tablegroup", func(r *multipoolermanagerdatapb.RegisterShardedTableRequest) { r.Tablegroup = "" }, "needs a tablegroup"},
		{"no schema", func(r *multipoolermanagerdatapb.RegisterShardedTableRequest) { r.SchemaName = "" }, "needs a schema and a table name"},
		{"no table", func(r *multipoolermanagerdatapb.RegisterShardedTableRequest) { r.TableName = "" }, "needs a schema and a table name"},
		{"no shard index", func(r *multipoolermanagerdatapb.RegisterShardedTableRequest) { r.ShardIndex = "" }, "needs a shard index"},
		{"no columns", func(r *multipoolermanagerdatapb.RegisterShardedTableRequest) { r.ShardKeyColumns = nil }, "at least one column"},
		{"an unnamed column", func(r *multipoolermanagerdatapb.RegisterShardedTableRequest) { r.ShardKeyColumns = []string{""} }, "column needs a name"},
		{"a column twice", func(r *multipoolermanagerdatapb.RegisterShardedTableRequest) { r.ShardKeyColumns = []string{"a", "a"} }, `column "a" appears twice`},
		{"a key name too long to write back", func(r *multipoolermanagerdatapb.RegisterShardedTableRequest) {
			r.ShardKeyName = strings.Repeat("k", maxIdentifierBytes+1)
		}, "longer than 63 bytes"},
		{"the default tablegroup", func(r *multipoolermanagerdatapb.RegisterShardedTableRequest) { r.Tablegroup = "default" }, "cannot have a shard key"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			req := registerOrders()
			c.edit(req)
			_, err := env.pm.RegisterShardedTable(t.Context(), req)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
			assert.Contains(t, err.Error(), c.contains)
			assert.Empty(t, env.queries)
		})
	}
	t.Run("not the catalog shard", func(t *testing.T) {
		env := newTableGroupTestEnv(t, "commerce", "0-80")
		_, err := env.pm.RegisterShardedTable(t.Context(), registerOrders())
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		assert.Nil(t, env.pm.heldCatalog.held)
	})
}

func TestRegisterShardedTable_AStatementErrorEndsTheTransaction(t *testing.T) {
	for _, failing := range []string{
		"^" + regexp.QuoteMeta(selectRegisteredTableSQL) + "$",
		"FROM multigres.tablegroup WHERE name",
		"^" + regexp.QuoteMeta(countTableGroupRulesSQL) + "$",
		"^" + regexp.QuoteMeta(selectActiveShardNamesSQL) + "$",
		"^" + regexp.QuoteMeta(selectShardIndexSQL) + "$",
		"^INSERT INTO multigres.tablegroup_table",
		"^INSERT INTO multigres.shard_key \\(",
		"^INSERT INTO multigres.shard_key_column",
	} {
		t.Run(failing, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.qs.AddQueryPatternWithError(failing, errors.New("connection reset"))
			env.expectRegister(registerCatalog{})

			_, err := env.pm.RegisterShardedTable(t.Context(), registerOrders())
			require.Error(t, err)
			assert.Contains(t, err.Error(), "connection reset")
			assert.Equal(t, "ROLLBACK", env.queries[len(env.queries)-1])
			assert.Nil(t, env.pm.heldCatalog.held)
		})
	}
}

func TestGeneratedShardKeyName(t *testing.T) {
	assert.Equal(t, "orders_shard_key", generatedShardKeyName("orders"))

	long := strings.Repeat("t", 80)
	got := generatedShardKeyName(long)
	assert.Len(t, got, maxIdentifierBytes)
	assert.True(t, strings.HasSuffix(got, shardKeyNameSuffix))

	// The cut never splits a character: é is two bytes, and 53 bytes would
	// end in the middle of one.
	multibyte := strings.Repeat("é", 40)
	got = generatedShardKeyName(multibyte)
	assert.Equal(t, strings.Repeat("é", 26)+shardKeyNameSuffix, got)
	assert.LessOrEqual(t, len(got), maxIdentifierBytes)
}

// unregisterCatalog is what UnregisterShardedTable reads from the catalog in
// a test. The zero value is a catalog where public.orders is registered in
// commerce, whose active shards are 0-80 and 80-inf, with no routing rule on
// the table.
type unregisterCatalog struct {
	missing bool
	shards  []string
	rules   int64
}

func (env *tableGroupTestEnv) expectUnregister(c unregisterCatalog) {
	env.expectLock()
	registered := [][]any{{testTableID, testTableGroupID, "commerce"}}
	if c.missing {
		registered = nil
	}
	env.expect("^"+regexp.QuoteMeta(selectRegisteredTableSQL)+"$", []string{"table_id", "tablegroup_id", "name"}, registered)
	if c.shards == nil {
		c.shards = []string{"0-80", "80-inf"}
	}
	shardRows := make([][]any, len(c.shards))
	for i, name := range c.shards {
		shardRows[i] = []any{name}
	}
	env.expect("^"+regexp.QuoteMeta(selectActiveShardNamesSQL)+"$", []string{"shard_name"}, shardRows)
	env.expect("^"+regexp.QuoteMeta(countTableRulesSQL)+"$", []string{"count"}, [][]any{{c.rules}})
	env.expect("^DELETE FROM multigres\\.", nil, nil)
	env.expect("^ROLLBACK$", nil, nil)
}

func unregisterOrders() *multipoolermanagerdatapb.UnregisterShardedTableRequest {
	return &multipoolermanagerdatapb.UnregisterShardedTableRequest{
		SchemaName: "public",
		TableName:  "orders",
		Tablegroup: "commerce",
		Shards:     []string{"0-80", "80-inf"},
	}
}

func TestUnregisterShardedTable_DeletesTheRowsAndHoldsTheTransaction(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectUnregister(unregisterCatalog{})

	resp, err := env.pm.UnregisterShardedTable(t.Context(), unregisterOrders())
	require.NoError(t, err)
	require.NotNil(t, env.pm.heldCatalog.find(resp.CatalogTransactionId), "the transaction stays open")
	assert.Equal(t, []string{
		"SELECT pg_is_in_recovery()",
		"SELECT pg_is_in_recovery()",
		"SELECT routing_version, plan_epoch FROM multigres.catalog_state FOR UPDATE",
		selectRegisteredTableSQL,
		selectActiveShardNamesSQL,
		countTableRulesSQL,
		deleteShardKeyColumnsSQL,
		deleteShardKeysSQL,
		deleteTableSQL,
	}, env.queries, "children are deleted before the rows they reference")
	for _, args := range env.argsOf("DELETE FROM") {
		assert.Equal(t, []any{testTableID}, args)
	}
}

func TestUnregisterShardedTable_WithoutExpectationsSkipsTheChecks(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectUnregister(unregisterCatalog{shards: []string{"0-inf"}})
	req := unregisterOrders()
	req.Tablegroup, req.Shards = "", nil

	_, err := env.pm.UnregisterShardedTable(t.Context(), req)
	require.NoError(t, err)
	assert.Empty(t, env.queriesMatching("FROM multigres.shard WHERE"))
	assert.Len(t, env.queriesMatching("DELETE FROM"), 3)
}

func TestUnregisterShardedTable_Refused(t *testing.T) {
	cases := []struct {
		name     string
		catalog  unregisterCatalog
		edit     func(*multipoolermanagerdatapb.UnregisterShardedTableRequest)
		code     mtrpcpb.Code
		contains string
	}{
		{
			name: "the table is not sharded", catalog: unregisterCatalog{missing: true},
			code: mtrpcpb.Code_NOT_FOUND, contains: `table "public"."orders" is not a sharded table`,
		},
		{
			name: "the table is in another tablegroup than the gateway dropped it in",
			edit: func(r *multipoolermanagerdatapb.UnregisterShardedTableRequest) { r.Tablegroup = "billing" },
			code: mtrpcpb.Code_ABORTED, contains: `is in tablegroup "commerce", not "billing"`,
		},
		{
			name: "the tablegroup's shards changed under the drop", catalog: unregisterCatalog{shards: []string{"0-40", "40-80", "80-inf"}},
			code: mtrpcpb.Code_ABORTED, contains: "changed to [0-40 40-80 80-inf]",
		},
		{
			name: "a routing rule names the table", catalog: unregisterCatalog{rules: 1},
			code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "is named by 1 routing rule(s)",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectUnregister(c.catalog)
			req := unregisterOrders()
			if c.edit != nil {
				c.edit(req)
			}

			_, err := env.pm.UnregisterShardedTable(t.Context(), req)
			require.Error(t, err)
			assert.Equal(t, c.code, mterrors.Code(err))
			assert.Contains(t, err.Error(), c.contains)
			assert.Empty(t, env.queriesMatching("DELETE FROM"), "nothing is deleted")
			assert.Equal(t, "ROLLBACK", env.queries[len(env.queries)-1])
			assert.Nil(t, env.pm.heldCatalog.held)
		})
	}
	t.Run("without a table name, before any catalog access", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		_, err := env.pm.UnregisterShardedTable(t.Context(), &multipoolermanagerdatapb.UnregisterShardedTableRequest{SchemaName: "public"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
		assert.Empty(t, env.queries)
	})
}

// A table created and dropped in one client transaction: both statements
// write in the same catalog transaction.
func TestRegisterThenUnregisterInOneTransaction(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectRegister(registerCatalog{})
	env.expect("^"+regexp.QuoteMeta(countTableRulesSQL)+"$", []string{"count"}, [][]any{{int64(0)}})
	env.expect("^DELETE FROM multigres\\.", nil, nil)

	created, err := env.pm.RegisterShardedTable(t.Context(), registerOrders())
	require.NoError(t, err)
	// The lookup now finds the row the registration wrote.
	env.qs.PrependQueryPatternOnce("^"+regexp.QuoteMeta(selectRegisteredTableSQL)+"$",
		mock.MakeQueryResult([]string{"table_id", "tablegroup_id", "name"}, [][]any{{testTableID, testTableGroupID, "commerce"}}))
	req := unregisterOrders()
	req.CatalogTransactionId = created.CatalogTransactionId
	dropped, err := env.pm.UnregisterShardedTable(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, created.CatalogTransactionId, dropped.CatalogTransactionId)
	assert.Len(t, env.queriesMatching("catalog_state FOR UPDATE"), 1)
	assert.Len(t, env.queriesMatching("DELETE FROM"), 3)
}
