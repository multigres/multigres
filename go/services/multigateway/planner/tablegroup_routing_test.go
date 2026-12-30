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

package planner

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/pb/query"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// routingSnapshot is a catalog with four tablegroups: default, the unsharded
// "billing" and "legacy" (a foreign tablegroup looks the same to the planner:
// one shard), and "events" with two active shards.
//
//	public.settings   default (placed)      billing.invoices  billing
//	public.invoices   billing               archive.orders    legacy
//	public.orders     legacy                app.orders        billing
//	public.clicks     events                multigres.placed  billing
func routingSnapshot(t *testing.T) *shardingcatalog.Snapshot {
	t.Helper()
	return routingSnapshotWithHome(t, 0)
}

// routingSnapshotWithHome is routingSnapshot with the tablegroup of catalog
// id home as the home tablegroup; 0 is default.
func routingSnapshotWithHome(t *testing.T, home int64) *shardingcatalog.Snapshot {
	t.Helper()
	active := shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE
	shard := func(id, group int64, name string, start, end []byte) *shardingcatalogpb.Shard {
		s := &shardingcatalogpb.Shard{ShardId: id, TablegroupId: group, Name: name, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE}
		if start != nil || end != nil {
			s.KeyRange = &clustermetadatapb.KeyRange{Start: start, End: end}
		}
		return s
	}
	snap, err := shardingcatalog.New(&shardingcatalogpb.Snapshot{
		RoutingVersion:   7,
		PlanEpoch:        3,
		HomeTablegroupId: home,
		Tablegroups: []*shardingcatalogpb.TableGroup{
			{TablegroupId: 1, Name: "default", State: active},
			{TablegroupId: 2, Name: "billing", State: active},
			{TablegroupId: 3, Name: "legacy", State: active},
			{TablegroupId: 4, Name: "events", State: active},
		},
		Shards: []*shardingcatalogpb.Shard{
			shard(1, 1, "0-inf", nil, nil),
			shard(2, 2, "0-inf", nil, nil),
			shard(3, 3, "0-inf", nil, nil),
			shard(4, 4, "0-80", nil, []byte{0x80}),
			shard(5, 4, "80-inf", []byte{0x80}, nil),
		},
		Tables: []*shardingcatalogpb.Table{
			{TableId: 1, SchemaName: "public", TableName: "settings", TablegroupId: 1},
			{TableId: 2, SchemaName: "public", TableName: "invoices", TablegroupId: 2},
			{TableId: 3, SchemaName: "public", TableName: "orders", TablegroupId: 3},
			{TableId: 4, SchemaName: "public", TableName: "clicks", TablegroupId: 4},
			{TableId: 5, SchemaName: "billing", TableName: "invoices", TablegroupId: 2},
			{TableId: 6, SchemaName: "archive", TableName: "orders", TablegroupId: 3},
			{TableId: 7, SchemaName: "app", TableName: "orders", TablegroupId: 2},
			{TableId: 8, SchemaName: "multigres", TableName: "placed", TablegroupId: 2},
		},
	})
	require.NoError(t, err)
	return snap
}

// oddSchemaSnapshot places a table in each of the schemas public, app and odd,
// outside the default tablegroup.
func oddSchemaSnapshot(odd string) *shardingcatalogpb.Snapshot {
	active := shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE
	shardActive := shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE
	return &shardingcatalogpb.Snapshot{
		PlanEpoch: 1,
		Tablegroups: []*shardingcatalogpb.TableGroup{
			{TablegroupId: 1, Name: "default", State: active},
			{TablegroupId: 2, Name: "billing", State: active},
		},
		Shards: []*shardingcatalogpb.Shard{
			{ShardId: 1, TablegroupId: 1, Name: "0-inf", State: shardActive},
			{ShardId: 2, TablegroupId: 2, Name: "0-inf", State: shardActive},
		},
		Tables: []*shardingcatalogpb.Table{
			{TableId: 1, SchemaName: "public", TableName: "t", TablegroupId: 2},
			{TableId: 2, SchemaName: "app", TableName: "t", TablegroupId: 2},
			{TableId: 3, SchemaName: odd, TableName: "t", TablegroupId: 2},
		},
	}
}

func routingPlanner() *Planner {
	return NewPlanner("default", slog.New(slog.NewTextHandler(bytes.NewBuffer(nil), nil)), nil)
}

func publicPath() SearchPath { return SearchPath{Schemas: []string{"alice", "public"}} }

func TestCollectTableNames(t *testing.T) {
	tests := []struct {
		sql  string
		want []string
	}{
		{"SELECT 1", nil},
		{"SELECT * FROM a", []string{"a"}},
		{"SELECT * FROM s.a JOIN b ON true LEFT JOIN c USING (id)", []string{"s.a", "b", "c"}},
		{"SELECT * FROM db.s.a", []string{"s.a"}},
		{"SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b) AND id IN (SELECT id FROM c)", []string{"a", "b", "c"}},
		{"SELECT (SELECT max(id) FROM b) FROM (SELECT * FROM a) x", []string{"b", "a"}},
		{"SELECT * FROM a UNION ALL SELECT * FROM b", []string{"a", "b"}},
		{`SELECT * FROM "Mixed"."Case"`, []string{`"Mixed"."Case"`}},

		{"INSERT INTO a SELECT * FROM b", []string{"a", "b"}},
		{"INSERT INTO a VALUES (1) ON CONFLICT DO NOTHING RETURNING id", []string{"a"}},
		{"UPDATE a SET x = b.x FROM b WHERE a.id = b.id", []string{"a", "b"}},
		{"DELETE FROM a USING b WHERE a.id = b.id", []string{"a", "b"}},
		{"MERGE INTO a USING b ON a.id = b.id WHEN MATCHED THEN DELETE", []string{"a", "b"}},

		// A CTE is not a table; the tables its body names are.
		{"WITH c AS (SELECT * FROM a) SELECT * FROM c", []string{"a"}},
		{"WITH c AS (SELECT * FROM a) SELECT * FROM c JOIN b ON true", []string{"a", "b"}},
		// A qualified name is never a CTE.
		{"WITH c AS (SELECT 1) SELECT * FROM s.c", []string{"s.c"}},
		// A CTE's own name inside its body is the table, unless WITH RECURSIVE.
		{"WITH a AS (SELECT * FROM a) SELECT * FROM a", []string{"a"}},
		{"WITH RECURSIVE a AS (SELECT 1 UNION ALL SELECT * FROM a) SELECT * FROM a", nil},
		// A CTE sees the CTEs before it, not the ones after it.
		{"WITH x AS (SELECT * FROM y), y AS (SELECT 1) SELECT * FROM x, y", []string{"y"}},
		{"WITH y AS (SELECT 1), x AS (SELECT * FROM y) SELECT * FROM x, y", nil},
		// A CTE is visible in subqueries of its statement, and not outside it.
		{"WITH c AS (SELECT 1) SELECT * FROM a WHERE EXISTS (SELECT 1 FROM c)", []string{"a"}},
		{"SELECT * FROM (WITH c AS (SELECT 1) SELECT * FROM c) x, c", []string{"c"}},
		// The target of DML is a table even when a CTE has its name.
		{"WITH a AS (SELECT 1) INSERT INTO a SELECT * FROM a", []string{"a"}},
		{"WITH a AS (SELECT 1) UPDATE a SET x = 1", []string{"a"}},
		{"WITH a AS (SELECT 1) DELETE FROM a", []string{"a"}},
		{"WITH d AS (DELETE FROM a RETURNING *) INSERT INTO b SELECT * FROM d", []string{"a", "b"}},
		{"WITH c AS (SELECT 1) SELECT * INTO c FROM c", []string{"c"}},

		{"COPY a FROM STDIN", []string{"a"}},
		{"COPY s.a (x, y) TO STDOUT", []string{"s.a"}},
		{"COPY (SELECT * FROM a JOIN b ON true) TO STDOUT", []string{"a", "b"}},

		{"EXPLAIN SELECT * FROM a", []string{"a"}},
		{"EXPLAIN ANALYZE UPDATE a SET x = 1", []string{"a"}},
		{"PREPARE p AS SELECT * FROM a WHERE id = $1", []string{"a"}},
		{"CREATE TABLE n AS SELECT * FROM a", []string{"a", "n"}},
		{"CREATE TEMP TABLE n AS SELECT * FROM a", []string{"a"}},
		{"DECLARE c CURSOR FOR SELECT * FROM a", []string{"a"}},
		{"CREATE VIEW v AS SELECT * FROM a", []string{"v", "a"}},

		{"ALTER TABLE a ADD COLUMN x int", []string{"a"}},
		{"CREATE INDEX i ON s.a (x)", []string{"s.a"}},
		{"TRUNCATE a, s.b", []string{"a", "s.b"}},
		{"DROP TABLE a, s.b", []string{"a", "s.b"}},
		{"DROP FUNCTION f(int)", nil},
		{"LOCK TABLE a", []string{"a"}},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			var got []string
			for _, name := range collectTableNames(parseOne(t, tt.sql), nil) {
				got = append(got, tableLabel(name))
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCollectTableNames_ExecuteNamesThePreparedBody(t *testing.T) {
	prepared := func(name string) ast.Stmt {
		if name == "p" {
			return parseOne(t, "SELECT * FROM a WHERE id = $1")
		}
		return nil
	}
	labels := func(tables []*ast.RangeVar) []string {
		var out []string
		for _, table := range tables {
			out = append(out, tableLabel(table))
		}
		return out
	}
	for sql, want := range map[string][]string{
		"EXECUTE p(1)":                   {"a"},
		"EXPLAIN EXECUTE p(1)":           {"a"},
		"CREATE TABLE n AS EXECUTE p(1)": {"a", "n"},
		"EXECUTE missing":                nil,
	} {
		assert.Equal(t, want, labels(collectTableNames(parseOne(t, sql), prepared)), sql)
	}
	assert.Empty(t, collectTableNames(parseOne(t, "EXECUTE p(1)"), nil))
}

// A statement prepared through the protocol can EXECUTE itself, or one that
// EXECUTEs it. Each prepared statement is walked once, so the walk ends.
func TestCollectTableNames_ExecuteCycleEnds(t *testing.T) {
	bodies := map[string]string{
		"self": "EXECUTE self",
		"a":    "EXECUTE b",
		"b":    "EXPLAIN EXECUTE c",
		"c":    "EXECUTE a",
		"loop": "EXECUTE back",
		"back": "EXECUTE loop",
	}
	prepared := func(name string) ast.Stmt {
		if sql, ok := bodies[name]; ok {
			return parseOne(t, sql)
		}
		return nil
	}
	for _, sql := range []string{"EXECUTE self", "EXECUTE a", "EXPLAIN EXECUTE loop"} {
		assert.Empty(t, collectTableNames(parseOne(t, sql), prepared), sql)
	}
}

func TestSplitSearchPath(t *testing.T) {
	tests := []struct {
		value string
		want  []string
		ok    bool
	}{
		{`"$user", public`, []string{"$user", "public"}, true},
		{`Public,APP`, []string{"public", "app"}, true},
		{`"My Schema" , "a""b"`, []string{"My Schema", `a"b`}, true},
		{``, nil, true},
		{`  `, nil, true},
		{`a,`, nil, false},
		{`a b`, nil, false},
		{`"unterminated`, nil, false},
		{`,a`, nil, false},
		// Only ASCII letters are folded, as the parser folds an identifier.
		{`ÜNITS, "Ünits"`, []string{"Ünits", "Ünits"}, true},
		// Names are truncated to 63 bytes, quoted or not.
		{strings.Repeat("X", 70) + `, "` + strings.Repeat("Y", 70) + `"`, []string{strings.Repeat("x", 63), strings.Repeat("Y", 63)}, true},
	}
	for _, tt := range tests {
		got, ok := splitSearchPath(tt.value)
		assert.Equal(t, tt.ok, ok, tt.value)
		assert.Equal(t, tt.want, got, tt.value)
	}
}

func TestEffectiveSearchPath(t *testing.T) {
	t.Run("the built-in default without a session", func(t *testing.T) {
		assert.Equal(t, SearchPath{Schemas: []string{"alice", "public"}}, EffectiveSearchPath("alice", nil))
		assert.Equal(t, SearchPath{Schemas: []string{"alice", "public"}}, EffectiveSearchPath("alice", handler.NewMultigatewayConnectionState()))
	})
	t.Run("a startup parameter", func(t *testing.T) {
		state := handler.NewMultigatewayConnectionState()
		state.StartupParams = map[string]string{"Search_Path": "app"}
		assert.Equal(t, SearchPath{Schemas: []string{"app"}}, EffectiveSearchPath("alice", state))
	})
	t.Run("a session SET wins over the startup parameter, and RESET restores it", func(t *testing.T) {
		state := handler.NewMultigatewayConnectionState()
		state.StartupParams = map[string]string{"search_path": "app"}
		state.SetSessionVariable("search_path", `archive, "$user"`)
		assert.Equal(t, SearchPath{Schemas: []string{"archive", "alice"}}, EffectiveSearchPath("alice", state))
		state.ResetSessionVariable("search_path")
		assert.Equal(t, SearchPath{Schemas: []string{"app"}}, EffectiveSearchPath("alice", state))
	})
	t.Run("a SET inside a transaction is rolled back with it", func(t *testing.T) {
		state := handler.NewMultigatewayConnectionState()
		state.BeginTransaction()
		state.SetSessionVariable("search_path", "archive")
		assert.Equal(t, SearchPath{Schemas: []string{"archive"}}, EffectiveSearchPath("alice", state))
		state.RollbackTransaction()
		assert.Equal(t, SearchPath{Schemas: []string{"alice", "public"}}, EffectiveSearchPath("alice", state))
	})
	t.Run("unknown after a local set, until the transaction ends", func(t *testing.T) {
		state := handler.NewMultigatewayConnectionState()
		state.BeginTransaction()
		state.MarkSearchPathSetLocally()
		assert.Equal(t, SearchPath{Unknown: true}, EffectiveSearchPath("alice", state))
		state.CommitTransaction()
		assert.Equal(t, SearchPath{Schemas: []string{"alice", "public"}}, EffectiveSearchPath("alice", state))

		state.BeginTransaction()
		state.MarkSearchPathSetLocally()
		state.RollbackTransaction()
		assert.False(t, EffectiveSearchPath("alice", state).Unknown)
	})
	t.Run("unknown when the startup options set it", func(t *testing.T) {
		state := handler.NewMultigatewayConnectionState()
		state.StartupParams = map[string]string{"options": "-c search_path=app"}
		assert.Equal(t, SearchPath{Unknown: true}, EffectiveSearchPath("alice", state))
	})
	t.Run("unknown when the value does not parse", func(t *testing.T) {
		state := handler.NewMultigatewayConnectionState()
		state.SetSessionVariable("search_path", `"oops`)
		assert.Equal(t, SearchPath{Unknown: true}, EffectiveSearchPath("alice", state))
	})
}

func TestRouteTarget(t *testing.T) {
	snap := routingSnapshot(t)
	tests := []struct {
		name string
		sql  string
		path SearchPath

		tableGroup  string
		namesTables bool
		err         string
	}{
		{name: "no tables", sql: "SELECT 1", path: publicPath(), tableGroup: "default"},
		{name: "a function only", sql: "SELECT now()", path: publicPath(), tableGroup: "default"},
		{name: "one non-default tablegroup", sql: "SELECT * FROM public.invoices", path: publicPath(), tableGroup: "billing", namesTables: true},
		{name: "two tables of one tablegroup", sql: "SELECT * FROM public.invoices i JOIN billing.invoices b ON true", path: publicPath(), tableGroup: "billing", namesTables: true},
		{name: "a second unsharded tablegroup", sql: "UPDATE archive.orders SET x = 1", path: publicPath(), tableGroup: "legacy", namesTables: true},
		{name: "a table placed in default", sql: "SELECT * FROM public.settings", path: publicPath(), tableGroup: "default", namesTables: true},
		{name: "the multigres schema is default", sql: "SELECT * FROM multigres.tablegroup", path: publicPath(), tableGroup: "default", namesTables: true},
		{name: "the multigres schema is default even when the catalog places the table", sql: "SELECT * FROM multigres.placed", path: publicPath(), tableGroup: "default", namesTables: true},
		{name: "an unplaced table is default", sql: "SELECT * FROM public.nowhere", path: publicPath(), tableGroup: "default", namesTables: true},
		{name: "an unplaced schema is default", sql: "SELECT * FROM pg_catalog.pg_class", path: publicPath(), tableGroup: "default", namesTables: true},
		{name: "a temporary schema is default", sql: "SELECT * FROM pg_temp.invoices", path: publicPath(), tableGroup: "default", namesTables: true},

		{
			name: "mixed tablegroups are refused", sql: "SELECT * FROM public.invoices JOIN public.orders ON true", path: publicPath(),
			err: `statement names tables of more than one tablegroup: "billing" (table public.invoices), "legacy" (table public.orders)`,
		},
		{
			name: "a placed and an unplaced table are refused", sql: "INSERT INTO public.invoices SELECT * FROM public.nowhere", path: publicPath(),
			err: `statement names tables of more than one tablegroup: "billing" (table public.invoices), "default" (table public.nowhere)`,
		},
		{
			name: "a tablegroup with several shards is refused", sql: "SELECT * FROM public.clicks", path: publicPath(),
			err: `table public.clicks is in tablegroup "events", which has 2 active shards: only a tablegroup with exactly one active shard can be queried`,
		},

		{name: "an unqualified name under public", sql: "SELECT * FROM orders", path: SearchPath{Schemas: []string{"alice", "public"}}, tableGroup: "legacy", namesTables: true},
		{name: "the same name under another path", sql: "SELECT * FROM orders", path: SearchPath{Schemas: []string{"app", "public"}}, tableGroup: "billing", namesTables: true},
		{name: "the first schema that places the name decides", sql: "SELECT * FROM orders", path: SearchPath{Schemas: []string{"nothing_here", "archive", "app"}}, tableGroup: "legacy", namesTables: true},
		{name: "a name no schema of the path places is default", sql: "SELECT * FROM orders", path: SearchPath{Schemas: []string{"other"}}, tableGroup: "default", namesTables: true},
		{name: "an empty path places nothing", sql: "SELECT * FROM orders", path: SearchPath{}, tableGroup: "default", namesTables: true},
		{name: "multigres in the path places nothing", sql: "SELECT * FROM placed", path: SearchPath{Schemas: []string{"multigres"}}, tableGroup: "default", namesTables: true},
		{name: "a qualified name ignores the path", sql: "SELECT * FROM app.orders", path: SearchPath{Schemas: []string{"public"}}, tableGroup: "billing", namesTables: true},
		{name: "a CTE name is not looked up", sql: "WITH orders AS (SELECT 1) SELECT * FROM orders", path: publicPath(), tableGroup: "default"},

		{name: "unknown path: a name placed nowhere outside default", sql: "SELECT * FROM settings JOIN nowhere ON true", path: SearchPath{Unknown: true}, tableGroup: "default", namesTables: true},
		{
			name: "unknown path: a name some schema places elsewhere is refused", sql: "SELECT * FROM orders", path: SearchPath{Unknown: true},
			err: `cannot route unqualified table name "orders"`,
		},
		{name: "unknown path: qualified names still route", sql: "SELECT * FROM public.orders", path: SearchPath{Unknown: true}, tableGroup: "legacy", namesTables: true},

		{name: "COPY FROM", sql: "COPY public.invoices FROM STDIN", path: publicPath(), tableGroup: "billing", namesTables: true},
		{name: "COPY a query", sql: "COPY (SELECT * FROM orders) TO STDOUT", path: publicPath(), tableGroup: "legacy", namesTables: true},
		{name: "EXPLAIN", sql: "EXPLAIN SELECT * FROM invoices", path: publicPath(), tableGroup: "billing", namesTables: true},
		{name: "PREPARE", sql: "PREPARE p AS SELECT * FROM invoices WHERE id = $1", path: publicPath(), tableGroup: "billing", namesTables: true},

		// Statements that keep their own path never look at the tables they name.
		{name: "SET", sql: "SET search_path = app", path: publicPath(), tableGroup: "default"},
		{name: "SHOW", sql: "SHOW search_path", path: publicPath(), tableGroup: "default"},
		{name: "BEGIN", sql: "BEGIN", path: publicPath(), tableGroup: "default"},
		{name: "SAVEPOINT", sql: "SAVEPOINT s", path: publicPath(), tableGroup: "default"},
		{name: "LISTEN", sql: "LISTEN orders", path: publicPath(), tableGroup: "default"},
		{name: "NOTIFY", sql: "NOTIFY orders", path: publicPath(), tableGroup: "default"},
		{name: "DISCARD", sql: "DISCARD ALL", path: publicPath(), tableGroup: "default"},
		{name: "DEALLOCATE", sql: "DEALLOCATE ALL", path: publicPath(), tableGroup: "default"},
		{name: "CLOSE", sql: "CLOSE ALL", path: publicPath(), tableGroup: "default"},
		{name: "CREATE TABLEGROUP", sql: "CREATE TABLEGROUP orders", path: publicPath(), tableGroup: "default"},
		{name: "DROP TABLEGROUP", sql: "DROP TABLEGROUP billing", path: publicPath(), tableGroup: "default"},
	}
	p := routingPlanner()
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tableGroup, shard, namesTables, err := p.RouteTarget(parseOne(t, tt.sql), conn, Routing{Snapshot: snap, SearchPath: tt.path})
			if tt.err != "" {
				require.ErrorContains(t, err, tt.err)
				assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSFeatureNotSupported), "want SQLSTATE 0A000, got %v", err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.tableGroup, tableGroup)
			assert.Equal(t, "0-inf", shard)
			assert.Equal(t, tt.namesTables, namesTables)
		})
	}
}

// Without a snapshot, or with one that places no table outside the default
// tablegroup, every statement goes to default and nothing is refused.
func TestRouteTarget_EverythingToDefault(t *testing.T) {
	onlyDefault, err := shardingcatalog.New(&shardingcatalogpb.Snapshot{
		PlanEpoch:   1,
		Tablegroups: []*shardingcatalogpb.TableGroup{{TablegroupId: 1, Name: "default", State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE}},
		Shards:      []*shardingcatalogpb.Shard{{ShardId: 1, TablegroupId: 1, Name: "0-inf", State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE}},
		Tables:      []*shardingcatalogpb.Table{{TableId: 1, SchemaName: "public", TableName: "settings", TablegroupId: 1}},
	})
	require.NoError(t, err)

	p := routingPlanner()
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	for name, routing := range map[string]Routing{
		"no snapshot":                    {},
		"nothing placed outside default": {Snapshot: onlyDefault},
		"unknown search path":            {Snapshot: onlyDefault, SearchPath: SearchPath{Unknown: true}},
	} {
		for _, sql := range []string{
			"SELECT 1",
			"SELECT * FROM public.invoices JOIN public.orders ON true",
			"SELECT * FROM clicks",
			"COPY orders FROM STDIN",
		} {
			tableGroup, shard, _, err := p.RouteTarget(parseOne(t, sql), conn, routing)
			require.NoError(t, err, "%s: %s", name, sql)
			assert.Equal(t, "default", tableGroup, "%s: %s", name, sql)
			assert.Equal(t, "0-inf", shard, "%s: %s", name, sql)
		}
		assert.Empty(t, routing.CacheKey(), name)
	}
}

func TestRouting_CacheKey(t *testing.T) {
	snap := routingSnapshot(t)
	key := func(path SearchPath) string { return Routing{Snapshot: snap, SearchPath: path}.CacheKey() }

	assert.NotEqual(t, key(SearchPath{Schemas: []string{"public"}}), key(SearchPath{Schemas: []string{"app", "public"}}))
	assert.NotEqual(t, key(SearchPath{Schemas: []string{"public", "app"}}), key(SearchPath{Schemas: []string{"app", "public"}}))
	assert.NotEqual(t, key(SearchPath{Schemas: []string{"public"}}), key(SearchPath{Unknown: true}))
	assert.NotEqual(t, key(SearchPath{}), key(SearchPath{Unknown: true}))
	// A schema name may hold any byte but NUL, so names are written with
	// their lengths: no one name reads as two.
	for _, odd := range []string{"public\x01app", "public6:app", "6:public3:app"} {
		withOdd, err := shardingcatalog.New(oddSchemaSnapshot(odd))
		require.NoError(t, err)
		one := Routing{Snapshot: withOdd, SearchPath: SearchPath{Schemas: []string{odd}}}.CacheKey()
		two := Routing{Snapshot: withOdd, SearchPath: SearchPath{Schemas: []string{"public", "app"}}}.CacheKey()
		assert.NotEqual(t, one, two, "%q", odd)
	}
	// Schemas that place no table resolve no name, so they are not in the key:
	// users whose paths differ only in their own schema share plans.
	assert.Equal(t, key(SearchPath{Schemas: []string{"alice", "public"}}), key(SearchPath{Schemas: []string{"bob", "public"}}))
	assert.Equal(t, int64(3), Routing{Snapshot: snap}.PlanEpoch())
	assert.Zero(t, Routing{}.PlanEpoch())
}

// planRouted plans sql against the routing snapshot, under the public path
// unless opts says otherwise.
func planRouted(t *testing.T, p *Planner, conn *server.Conn, sql string, opts PlanOptions) (*engine.Plan, error) {
	t.Helper()
	if opts.Routing.Snapshot == nil {
		opts.Routing = Routing{Snapshot: routingSnapshot(t), SearchPath: publicPath()}
	}
	return p.Plan(sql, parseOne(t, sql), conn, opts)
}

func TestPlan_RoutesToTheTablegroupOfTheTables(t *testing.T) {
	p := routingPlanner()
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	tests := []struct {
		sql        string
		tableGroup string
		bound      bool
	}{
		{"SELECT 1", "default", false},
		{"SELECT * FROM invoices WHERE id = 1", "billing", true},
		{"INSERT INTO orders VALUES (1)", "legacy", true},
		{"UPDATE public.invoices SET x = 1", "billing", true},
		{"DELETE FROM archive.orders", "legacy", true},
		{"SELECT * FROM nowhere", "default", true},
		{"SELECT * FROM multigres.tablegroup", "default", true},
		{"EXPLAIN SELECT * FROM invoices", "billing", true},
		{"COPY invoices FROM STDIN", "billing", true},
		{"COPY (SELECT * FROM orders) TO STDOUT", "legacy", true},
		{"COPY orders TO '/tmp/x'", "legacy", true},
		{"ALTER TABLE orders ADD COLUMN x int", "legacy", true},
		{"DROP TABLE public.invoices", "billing", true},
		{"SELECT set_config('app.x', 'y', false) FROM invoices", "billing", true},
		{"SELECT current_setting('statement_timeout') FROM orders", "legacy", true},
		{"DECLARE c CURSOR FOR SELECT * FROM invoices", "billing", true},
		{"SELECT pg_advisory_lock(1)", "default", true},
		{"CREATE TEMP TABLE scratch (a int)", "default", true},
		{"NOTIFY ch", "default", true},
		{"SAVEPOINT s", "default", false},
		{"SET LOCAL work_mem = '1MB'", "default", false},
		{"SHOW work_mem", "default", false},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			plan, err := planRouted(t, p, conn, tt.sql, PlanOptions{State: handler.NewMultigatewayConnectionState()})
			require.NoError(t, err)
			assert.Equal(t, tt.tableGroup, plan.GetTableGroup())
			assert.Equal(t, tt.bound, plan.ExecInfo.BoundTarget, "BoundTarget")
		})
	}
}

// With the home on another tablegroup, every statement that names no table
// goes there, and so does every statement that acts on session state, which
// lives there. What is tied to the default tablegroup stays on it.
func TestPlan_FollowsTheHomeTablegroup(t *testing.T) {
	p := routingPlanner()
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	routing := Routing{Snapshot: routingSnapshotWithHome(t, 2), SearchPath: publicPath()}
	tests := []struct {
		sql        string
		tableGroup string
	}{
		// No table, and tables the catalog does not place.
		{"SELECT 1", "billing"},
		{"SELECT * FROM nowhere", "billing"},
		// Session state is created on the home.
		{"CREATE TEMP TABLE scratch (a int)", "billing"},
		{"DECLARE c CURSOR WITH HOLD FOR SELECT 1", "billing"},
		{"SELECT pg_advisory_lock(1)", "billing"},
		// And the statements that act on it follow it there.
		{"CLOSE c", "billing"},
		{"CLOSE ALL", "billing"},
		{"DISCARD TEMP", "billing"},
		{"DISCARD PLANS", "billing"},
		{"DEALLOCATE ALL", "billing"},
		{"SET work_mem = '1MB'", "billing"},
		{"RESET work_mem", "billing"},
		{"SET LOCAL work_mem = '1MB'", "billing"},
		{"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", "billing"},
		{"SHOW work_mem", "billing"},
		{"SAVEPOINT s", "billing"},
		// Placed tables stay where they are placed, the catalog's own tables
		// on default, NOTIFY where the gateway listens, and prepared
		// transactions where they are concluded.
		{"PREPARE TRANSACTION 'gid'", "default"},
		{"COMMIT PREPARED 'gid'", "default"},
		{"ROLLBACK PREPARED 'gid'", "default"},
		{"SELECT * FROM settings", "default"},
		{"SELECT * FROM orders", "legacy"},
		{"SELECT * FROM multigres.tablegroup", "default"},
		{"NOTIFY ch", "default"},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			plan, err := planRouted(t, p, conn, tt.sql, PlanOptions{State: handler.NewMultigatewayConnectionState(), Routing: routing})
			require.NoError(t, err)
			assert.Equal(t, tt.tableGroup, plan.GetTableGroup())
		})
	}
}

func TestPlan_RefusesWhatCannotBeRouted(t *testing.T) {
	p := routingPlanner()
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	for sql, want := range map[string]string{
		"SELECT * FROM invoices JOIN orders ON true":                 "more than one tablegroup",
		"INSERT INTO settings SELECT * FROM invoices":                "more than one tablegroup",
		"WITH x AS (SELECT * FROM orders) SELECT * FROM invoices, x": "more than one tablegroup",
		"COPY (SELECT * FROM invoices, orders) TO STDOUT":            "more than one tablegroup",
		"EXPLAIN SELECT * FROM invoices, orders":                     "more than one tablegroup",
		"PREPARE p AS SELECT * FROM invoices, orders":                "more than one tablegroup",
		"SELECT * FROM clicks":                                       "which has 2 active shards",
		"COPY clicks FROM STDIN":                                     "which has 2 active shards",
		// Session state the gateway keeps on default cannot be made from
		// another tablegroup's tables.
		"SELECT * INTO TEMP scratch FROM billing.invoices":      `a temporary table cannot be created from tables of tablegroup "billing"`,
		"DECLARE c CURSOR WITH HOLD FOR SELECT * FROM invoices": `a WITH HOLD cursor cannot read tables of tablegroup "billing"`,
	} {
		_, err := planRouted(t, p, conn, sql, PlanOptions{})
		require.ErrorContains(t, err, want, sql)
		assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSFeatureNotSupported), "%s: want SQLSTATE 0A000, got %v", sql, err)
	}
}

// A statement planned with zero PlanOptions, as before tables were routed,
// goes to default whatever it names.
func TestPlan_WithoutRoutingEverythingGoesToDefault(t *testing.T) {
	p := routingPlanner()
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	for _, sql := range []string{"SELECT * FROM invoices JOIN orders ON true", "SELECT * FROM clicks", "COPY clicks FROM STDIN", "SELECT 1"} {
		plan, err := p.Plan(sql, parseOne(t, sql), conn, PlanOptions{})
		require.NoError(t, err, sql)
		assert.Equal(t, "default", plan.GetTableGroup(), sql)
	}
}

// SQL PREPARE describes, and EXECUTE runs, on the tablegroup of the tables the
// prepared body names; so do EXPLAIN EXECUTE and CREATE TABLE AS EXECUTE.
func TestPlan_PreparedStatementsFollowTheirBody(t *testing.T) {
	s := newTestSetup(t)
	routing := Routing{Snapshot: routingSnapshot(t), SearchPath: publicPath()}
	state := handler.NewMultigatewayConnectionState()
	s.conn.Conn.SetConnectionState(state)

	plan, err := s.p.Plan("PREPARE inv AS SELECT * FROM invoices", parseOne(t, "PREPARE inv AS SELECT * FROM invoices"), s.conn.Conn, PlanOptions{State: state, Routing: routing})
	require.NoError(t, err)
	assert.Equal(t, "billing", plan.GetTableGroup())
	require.NoError(t, plan.StreamExecute(context.Background(), s.exec, s.conn.Conn, state, nil, func(context.Context, *sqltypes.Result) error { return nil }))

	for sql, want := range map[string]string{
		"EXECUTE inv":         "billing",
		"EXPLAIN EXECUTE inv": "billing",
	} {
		plan, err := s.p.Plan(sql, parseOne(t, sql), s.conn.Conn, PlanOptions{State: state, Routing: routing})
		require.NoError(t, err, sql)
		assert.Equal(t, want, plan.GetTableGroup(), sql)
		assert.True(t, plan.ExecInfo.BoundTarget, sql)
	}

	// The wrapper's own table is unplaced, so default, and the body's is not.
	_, err = s.p.Plan("CREATE TABLE copy AS EXECUTE inv", parseOne(t, "CREATE TABLE copy AS EXECUTE inv"), s.conn.Conn, PlanOptions{State: state, Routing: routing})
	require.ErrorContains(t, err, "more than one tablegroup")
	_, err = s.p.Plan("CREATE TEMP TABLE copy AS EXECUTE inv", parseOne(t, "CREATE TEMP TABLE copy AS EXECUTE inv"), s.conn.Conn, PlanOptions{State: state, Routing: routing})
	require.Error(t, err)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSFeatureNotSupported))
}

// SET LOCAL search_path inside a transaction leaves the gateway not knowing
// the path until the transaction ends.
func TestPlan_SetLocalSearchPathMakesThePathUnknown(t *testing.T) {
	p := routingPlanner()
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	state := handler.NewMultigatewayConnectionState()

	// Outside a transaction SET LOCAL has no lasting effect.
	_, err := planRouted(t, p, conn, "SET LOCAL search_path = app", PlanOptions{State: state})
	require.NoError(t, err)
	assert.False(t, EffectiveSearchPath("alice", state).Unknown)

	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	state.BeginTransaction()
	_, err = planRouted(t, p, conn, "SET LOCAL work_mem = '1MB'", PlanOptions{State: state})
	require.NoError(t, err)
	assert.False(t, EffectiveSearchPath("alice", state).Unknown)
	_, err = planRouted(t, p, conn, "SET LOCAL search_path = app", PlanOptions{State: state})
	require.NoError(t, err)
	assert.True(t, EffectiveSearchPath("alice", state).Unknown)
}

// Inside a transaction, SQL PREPARE describes its statement where the
// transaction runs when the statement names no table, and is refused when its
// tables are elsewhere, as its EXECUTE would be.
func TestPlan_PrepareInsideATransactionFollowsIt(t *testing.T) {
	s := newTestSetup(t)
	routing := Routing{Snapshot: routingSnapshot(t), SearchPath: publicPath()}
	state := handler.NewMultigatewayConnectionState()
	s.conn.Conn.SetConnectionState(state)
	s.conn.Conn.SetTxnStatus(protocol.TxnStatusInBlock)
	state.SetReservedConnection(
		&query.Target{ShardRef: &clustermetadatapb.ShardRef{TableGroup: "billing", Shard: "0-inf"}, Mode: query.Mode_MODE_WRITABLE},
		&query.ReservedState{ReservedConnectionId: 7, ReservationReasons: protoutil.ReasonTransaction})

	prepare := func(sql string) error {
		plan, err := s.p.Plan(sql, parseOne(t, sql), s.conn.Conn, PlanOptions{State: state, Routing: routing})
		require.NoError(t, err, sql)
		return plan.StreamExecute(context.Background(), s.exec, s.conn.Conn, state, nil, func(context.Context, *sqltypes.Result) error { return nil })
	}
	require.NoError(t, prepare("PREPARE nothing AS SELECT 1"))
	require.NoError(t, prepare("PREPARE inv AS SELECT * FROM invoices"))
	assert.Equal(t, []string{"billing", "billing"}, s.exec.describeTargets)

	err := prepare("PREPARE ord AS SELECT * FROM orders")
	require.ErrorContains(t, err, "a transaction cannot span tablegroups")
	assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSFeatureNotSupported))
	assert.Len(t, s.exec.describeTargets, 2, "a refused PREPARE describes nothing")
	assert.Nil(t, s.psc.GetPreparedStatementInfo(s.conn.Conn.ConnectionID(), "ord"), "a refused PREPARE leaves no statement")
}
