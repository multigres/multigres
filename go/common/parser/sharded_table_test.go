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

package parser

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/parser/ast"
)

func parseCreateTable(t *testing.T, sql string) *ast.CreateStmt {
	t.Helper()
	stmts, err := ParseSQL(sql)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	create, ok := stmts[0].(*ast.CreateStmt)
	require.True(t, ok, "%T", stmts[0])
	return create
}

// Parsing and deparsing of the sharding clauses is covered by
// testdata/sharding_cases.json. This covers what the gateway does with the
// parsed statement: it reads the clauses, and sends the shards the statement
// without them.
func TestCreateTableShardingClauses(t *testing.T) {
	t.Run("the clauses are read off the statement", func(t *testing.T) {
		create := parseCreateTable(t, `CREATE TABLE s.orders (id bigint NOT NULL, PRIMARY SHARD KEY "By Id" (id) USING xx, note text) TABLEGROUP "Commerce"`)
		assert.True(t, create.HasShardingClause())
		assert.Equal(t, "Commerce", create.TableGroup)
		keys := ast.PrimaryShardKeys(create.TableElts)
		require.Len(t, keys, 1)
		assert.Equal(t, "By Id", keys[0].Name)
		assert.Equal(t, []string{"id"}, keys[0].ColumnNames())
		assert.Equal(t, "xx", keys[0].Index)
	})
	t.Run("an unnamed key on several columns with the default index", func(t *testing.T) {
		create := parseCreateTable(t, `CREATE TABLE t (a int, b int, PRIMARY SHARD KEY (b, a)) TABLEGROUP g`)
		keys := ast.PrimaryShardKeys(create.TableElts)
		require.Len(t, keys, 1)
		assert.Empty(t, keys[0].Name)
		assert.Empty(t, keys[0].Index)
		assert.Equal(t, []string{"b", "a"}, keys[0].ColumnNames(), "in the order written")
	})
	t.Run("every key element is reported, for the planner to refuse a second", func(t *testing.T) {
		create := parseCreateTable(t, `CREATE TABLE t (a int, PRIMARY SHARD KEY (a), PRIMARY SHARD KEY k2 (a)) TABLEGROUP g`)
		assert.Len(t, ast.PrimaryShardKeys(create.TableElts), 2)
	})
	t.Run("either clause alone counts", func(t *testing.T) {
		assert.True(t, parseCreateTable(t, `CREATE TABLE t (a int) TABLEGROUP g`).HasShardingClause())
		assert.True(t, parseCreateTable(t, `CREATE TABLE t (a int, PRIMARY SHARD KEY (a))`).HasShardingClause())
		assert.False(t, parseCreateTable(t, `CREATE TABLE t (a int PRIMARY KEY)`).HasShardingClause())
		assert.False(t, parseCreateTable(t, `CREATE TABLE t ()`).HasShardingClause())
	})
}

// The grammar takes TABLEGROUP only on the form with a column list. A
// statement of another form prints without it even when the field is set, so
// what is printed always parses.
func TestCreateTableGroupIsPrintedOnlyWhereItParses(t *testing.T) {
	for _, sql := range []string{
		`CREATE TABLE orders_1 PARTITION OF orders FOR VALUES IN (1)`,
		`CREATE TABLE orders_d PARTITION OF orders DEFAULT`,
		`CREATE TABLE orders OF order_type`,
		`CREATE TABLE orders OF order_type (PRIMARY KEY (id))`,
	} {
		t.Run(sql, func(t *testing.T) {
			create := parseCreateTable(t, sql)
			create.TableGroup = "commerce"
			printed := create.SqlString()
			assert.NotContains(t, printed, "TABLEGROUP")
			_, err := ParseSQL(printed)
			assert.NoError(t, err, printed)
		})
	}

	create := parseCreateTable(t, `CREATE TABLE orders (id bigint)`)
	create.TableGroup = "commerce"
	assert.Equal(t, `CREATE TABLE orders (id BIGINT) TABLEGROUP commerce`, create.SqlString())
}

func TestCreateTableWithoutSharding(t *testing.T) {
	cases := []struct {
		name, sql, want string
	}{
		{
			"both clauses are removed and everything else kept",
			`CREATE TABLE IF NOT EXISTS s.orders (id bigint NOT NULL, PRIMARY SHARD KEY by_id (id) USING hash, total numeric(10,2) DEFAULT 0, PRIMARY KEY (id)) WITH (fillfactor=70) TABLEGROUP commerce`,
			`CREATE TABLE IF NOT EXISTS s.orders (id BIGINT NOT NULL, total NUMERIC(10, 2) DEFAULT 0, PRIMARY KEY (id)) WITH (fillfactor = 70)`,
		},
		{
			"a key that is the only element leaves an empty list",
			`CREATE TABLE t (PRIMARY SHARD KEY (a)) TABLEGROUP g`,
			`CREATE TABLE t ()`,
		},
		{
			"a statement with neither clause is unchanged",
			`CREATE TABLE t (a int)`,
			`CREATE TABLE t (a INT)`,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			create := parseCreateTable(t, c.sql)
			before := create.SqlString()
			plain := create.WithoutSharding()
			assert.Equal(t, c.want, plain.SqlString())
			assert.False(t, plain.HasShardingClause())
			assert.Equal(t, before, create.SqlString(), "the parsed statement is not changed")

			// What a shard receives must be PostgreSQL the parser accepts.
			again := parseCreateTable(t, plain.SqlString())
			assert.Equal(t, plain.SqlString(), again.SqlString())
		})
	}
}

func TestIsShardedCreateTable(t *testing.T) {
	for sql, want := range map[string]bool{
		"CREATE TABLE t (id bigint, PRIMARY SHARD KEY (id)) TABLEGROUP commerce": true,
		"CREATE TABLE t (id bigint, PRIMARY SHARD KEY (id))":                     true,
		`CREATE TABLE t (id bigint) TABLEGROUP "default"`:                        true,
		"CREATE TABLE t (id bigint PRIMARY KEY)":                                 false,
		"CREATE TABLE shard (tablegroup text)":                                   false,
		"CREATE TABLEGROUP commerce":                                             false,
		"DROP TABLE t":                                                           false,
	} {
		stmts, err := ParseSQL(sql)
		require.NoError(t, err, sql)
		require.Len(t, stmts, 1, sql)
		assert.Equal(t, want, ast.IsShardedCreateTable(stmts[0]), sql)
	}
}
