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

// parseOne parses a single statement and returns it, failing the test on error
// or on a statement count other than one.
func parseOne(t *testing.T, sql string) ast.Stmt {
	t.Helper()
	stmts, err := ParseSQL(sql)
	require.NoError(t, err, "parse %q", sql)
	require.Len(t, stmts, 1, "one statement for %q", sql)
	return stmts[0]
}

// condFieldOp extracts the field name and operator string from a WHEN
// clause's *ast.A_Expr (migration_cond's grammar action: ColId
// migration_cond_op def_arg), failing the test if cond isn't that exact
// shape.
func condFieldOp(t *testing.T, cond *ast.A_Expr) (field, op string) {
	t.Helper()
	require.NotNil(t, cond)
	cr, ok := cond.Lexpr.(*ast.ColumnRef)
	require.True(t, ok, "WHEN clause field is a ColumnRef")
	require.Len(t, cr.Fields.Items, 1)
	name, ok := cr.Fields.Items[0].(*ast.String)
	require.True(t, ok)
	require.NotNil(t, cond.Name)
	require.Len(t, cond.Name.Items, 1)
	opName, ok := cond.Name.Items[0].(*ast.String)
	require.True(t, ok)
	return name.SVal, opName.SVal
}

func TestParseConnectionStatements(t *testing.T) {
	create := parseOne(t, "CREATE CONNECTION onprem OPTIONS (host 'db.example.com', dbname 'app')")
	cc, ok := create.(*ast.CreateConnectionStmt)
	require.True(t, ok, "got %T", create)
	assert.Equal(t, "onprem", cc.Name)
	assert.False(t, cc.IfNotExists)
	require.NotNil(t, cc.Options)
	assert.Len(t, cc.Options.Items, 2)
	assert.Equal(t, "CREATE", cc.StatementType())
	// Round-trips through SqlString and re-parses to the same shape.
	reparsedCC := parseOne(t, cc.SqlString()).(*ast.CreateConnectionStmt)
	assert.Equal(t, "onprem", reparsedCC.Name)
	require.NotNil(t, reparsedCC.Options)
	assert.Len(t, reparsedCC.Options.Items, 2)

	createINE := parseOne(t, "CREATE CONNECTION IF NOT EXISTS onprem OPTIONS (host 'h')")
	ccINE := createINE.(*ast.CreateConnectionStmt)
	assert.True(t, ccINE.IfNotExists)
	assert.Contains(t, ccINE.SqlString(), "IF NOT EXISTS")

	drop := parseOne(t, "DROP CONNECTION onprem")
	dc, ok := drop.(*ast.DropConnectionStmt)
	require.True(t, ok, "got %T", drop)
	assert.False(t, dc.IfExists)
	assert.Len(t, dc.Names.Items, 1)
	assert.Equal(t, "DROP", dc.StatementType())
	assert.Equal(t, "DROP CONNECTION onprem", dc.SqlString())

	dropIE := parseOne(t, "DROP CONNECTION IF EXISTS a, b")
	dc2 := dropIE.(*ast.DropConnectionStmt)
	assert.True(t, dc2.IfExists)
	assert.Len(t, dc2.Names.Items, 2)
	assert.Equal(t, "DROP CONNECTION IF EXISTS a, b", dc2.SqlString())

	show := parseOne(t, "SHOW CONNECTION onprem")
	sc, ok := show.(*ast.ShowConnectionsStmt)
	require.True(t, ok, "got %T", show)
	assert.Equal(t, "onprem", sc.Name)
	assert.Equal(t, "SHOW", sc.StatementType())
	assert.Equal(t, "SHOW CONNECTION onprem", sc.SqlString())

	// The bare plural "SHOW CONNECTIONS" has no dedicated grammar production —
	// it parses as an ordinary SHOW <guc-name> (see
	// docs/migration/migrator_sql_interface.md) — so the no-name branch of
	// ShowConnectionsStmt.SqlString is only reachable via direct construction.
	showAll := ast.NewShowConnectionsStmt("")
	assert.Equal(t, "SHOW CONNECTIONS", showAll.SqlString())
}

// TestParseAlterConnectionIsGone is the regression test for the removal of
// ALTER CONNECTION and UpdateConnection: connections are immutable once
// created (update is DROP + CREATE), so the statement must be a syntax error,
// not merely unimplemented.
func TestParseAlterConnectionIsGone(t *testing.T) {
	_, err := ParseSQL("ALTER CONNECTION onprem OPTIONS (SET host 'db2.example.com')")
	require.Error(t, err)
}

func TestParseCreateMigration(t *testing.T) {
	shards := func(l *ast.NodeList) []string {
		if l == nil {
			return nil
		}
		var out []string
		for _, it := range l.Items {
			out = append(out, it.(*ast.String).SVal)
		}
		return out
	}

	// The V1 form: FOR defaults to ALL TABLES.
	cm := parseOne(t, "CREATE MIGRATION v2_in FROM v2 INTO default").(*ast.CreateMigrationStmt)
	assert.Equal(t, "v2_in", cm.Name)
	assert.Equal(t, "v2", cm.Source)
	assert.Equal(t, "default", cm.Target)
	assert.Nil(t, cm.SourceShards)
	assert.Nil(t, cm.TargetShards)
	assert.True(t, cm.ForAllTables)
	assert.Nil(t, cm.Objects)
	assert.False(t, cm.IfNotExists)

	cm = parseOne(t, "CREATE MIGRATION IF NOT EXISTS v2_in FROM v2 INTO default FOR ALL TABLES WITH (copy_data = true)").(*ast.CreateMigrationStmt)
	assert.True(t, cm.IfNotExists)
	assert.True(t, cm.ForAllTables)
	require.NotNil(t, cm.Options)
	assert.Len(t, cm.Options.Items, 1)

	// A move of some tables.
	cm = parseOne(t, "CREATE MIGRATION tpcc_out FROM default INTO tpcc FOR TABLES IN SCHEMA tpcc").(*ast.CreateMigrationStmt)
	assert.Equal(t, "default", cm.Source)
	assert.Equal(t, "tpcc", cm.Target)
	assert.False(t, cm.ForAllTables)
	require.NotNil(t, cm.Objects)
	assert.Len(t, cm.Objects.Items, 1)

	cm = parseOne(t, "CREATE MIGRATION m FROM a INTO b FOR TABLE orders, customers WITH (copy_data = true, sequence_margin = 1000)").(*ast.CreateMigrationStmt)
	require.NotNil(t, cm.Objects)
	assert.Len(t, cm.Objects.Items, 2)
	assert.Len(t, cm.Options.Items, 2)

	cm = parseOne(t, "CREATE MIGRATION m FROM a INTO b FOR TABLE sales.orders (id, total) WHERE (total > 0)").(*ast.CreateMigrationStmt)
	assert.Len(t, cm.Objects.Items, 1)

	// Reshards: new shards of the source, with or without the source's
	// shards named.
	cm = parseOne(t, "CREATE MIGRATION tpcc_split FROM tpcc INTO SHARDS ('0-80', '80-inf')").(*ast.CreateMigrationStmt)
	assert.Equal(t, "tpcc", cm.Source)
	assert.Empty(t, cm.Target)
	assert.Equal(t, []string{"0-80", "80-inf"}, shards(cm.TargetShards))

	cm = parseOne(t, "CREATE MIGRATION s FROM tpcc SHARDS ('0-80') INTO SHARDS ('0-40', '40-80')").(*ast.CreateMigrationStmt)
	assert.Equal(t, []string{"0-80"}, shards(cm.SourceShards))
	assert.Equal(t, []string{"0-40", "40-80"}, shards(cm.TargetShards))

	// Shards on both sides of a move.
	cm = parseOne(t, "CREATE MIGRATION m FROM ext SHARDS ('0-inf') INTO app SHARDS ('0-80', '80-inf') FOR TABLE t").(*ast.CreateMigrationStmt)
	assert.Equal(t, "ext", cm.Source)
	assert.Equal(t, []string{"0-inf"}, shards(cm.SourceShards))
	assert.Equal(t, "app", cm.Target)
	assert.Equal(t, []string{"0-80", "80-inf"}, shards(cm.TargetShards))

	// "shards" is an unreserved keyword, so it still names a tablegroup.
	cm = parseOne(t, "CREATE MIGRATION m FROM shards INTO shards SHARDS ('0-inf')").(*ast.CreateMigrationStmt)
	assert.Equal(t, "shards", cm.Source)
	assert.Equal(t, "shards", cm.Target)
	assert.Equal(t, []string{"0-inf"}, shards(cm.TargetShards))
}

// TestParseCreateMigrationConnection covers the deprecated CONNECTION form,
// which names a connection instead of the tablegroups.
func TestParseCreateMigrationConnection(t *testing.T) {
	cm := parseOne(t, "CREATE MIGRATION m CONNECTION onprem FOR ALL TABLES").(*ast.CreateMigrationStmt)
	assert.Equal(t, "m", cm.Name)
	assert.Equal(t, "onprem", cm.Connection)
	assert.Empty(t, cm.Source)
	assert.Empty(t, cm.Target)
	assert.True(t, cm.ForAllTables)
	assert.False(t, cm.IfNotExists)

	cm = parseOne(t, "CREATE MIGRATION IF NOT EXISTS m CONNECTION onprem FOR TABLE public.orders WITH (copy_data = false)").(*ast.CreateMigrationStmt)
	assert.True(t, cm.IfNotExists)
	assert.Equal(t, "onprem", cm.Connection)
	assert.False(t, cm.ForAllTables)
	require.NotNil(t, cm.Objects)
	assert.Len(t, cm.Objects.Items, 1)
	require.NotNil(t, cm.Options)
	assert.Len(t, cm.Options.Items, 1)
}

// TestParseCreateMigrationRejects covers forms the grammar refuses.
func TestParseCreateMigrationRejects(t *testing.T) {
	for _, sql := range []string{
		"CREATE MIGRATION m CONNECTION onprem",
		"CREATE MIGRATION m CONNECTION onprem FROM v2 INTO default",
		"CREATE MIGRATION m FROM v2",
		"CREATE MIGRATION m INTO default",
		"CREATE MIGRATION m FROM v2 INTO",
		"CREATE MIGRATION m FROM v2 INTO default FOR",
		"CREATE MIGRATION m FROM v2 SHARDS () INTO default",
		"CREATE MIGRATION m FROM v2 INTO default SHARDS ('0-inf') SHARDS ('0-inf')",
	} {
		_, err := ParseSQL(sql)
		assert.Error(t, err, sql)
	}
}

// TestCreateMigrationRoundTrip checks that SqlString re-parses to the same
// statement for every form.
func TestCreateMigrationRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"CREATE MIGRATION v2_in FROM v2 INTO default",
		"CREATE MIGRATION IF NOT EXISTS v2_in FROM v2 INTO default WITH (copy_data = false)",
		"CREATE MIGRATION m FROM default INTO tpcc FOR TABLES IN SCHEMA tpcc",
		"CREATE MIGRATION m FROM a INTO b FOR TABLE sales.orders, public.items",
		"CREATE MIGRATION s FROM tpcc SHARDS ('0-80') INTO SHARDS ('0-40', '40-80')",
		"CREATE MIGRATION m FROM ext SHARDS ('0-inf') INTO app SHARDS ('0-80', '80-inf')",
		"CREATE MIGRATION m CONNECTION onprem FOR ALL TABLES",
		"CREATE MIGRATION IF NOT EXISTS m CONNECTION onprem FOR TABLE public.orders WITH (copy_data = false)",
	} {
		first := parseOne(t, sql).(*ast.CreateMigrationStmt)
		rendered := first.SqlString()
		second := parseOne(t, rendered).(*ast.CreateMigrationStmt)
		assert.Equal(t, rendered, second.SqlString(), "%s renders stably", sql)
		assert.Equal(t, first.Connection, second.Connection, sql)
		assert.Equal(t, first.Source, second.Source, sql)
		assert.Equal(t, first.Target, second.Target, sql)
		assert.Equal(t, first.ForAllTables, second.ForAllTables, sql)
	}
	assert.Equal(t, "CREATE MIGRATION v2_in FROM v2 INTO default FOR ALL TABLES",
		parseOne(t, "CREATE MIGRATION v2_in FROM v2 INTO default").SqlString())
	assert.Equal(t, "CREATE MIGRATION m CONNECTION onprem FOR ALL TABLES",
		parseOne(t, "CREATE MIGRATION m CONNECTION onprem FOR ALL TABLES").SqlString())
}

func TestParseAlterMigration(t *testing.T) {
	cases := []struct {
		sql string
		dir ast.MigrationDirection
	}{
		{"ALTER MIGRATION m PHASE IMPORT", ast.MigrationDirectionImport},
		{"ALTER MIGRATION m PHASE EXPORT", ast.MigrationDirectionExport},
	}
	for _, c := range cases {
		stmt := parseOne(t, c.sql)
		am, ok := stmt.(*ast.AlterMigrationStmt)
		require.True(t, ok, "got %T for %q", stmt, c.sql)
		assert.Equal(t, "m", am.Name)
		assert.Equal(t, c.dir, am.Direction, c.sql)
	}

	ie := parseOne(t, "ALTER MIGRATION IF EXISTS m PHASE IMPORT")
	assert.True(t, ie.(*ast.AlterMigrationStmt).IfExists)
}

// TestParseAlterMigrationSetConnectionIsGone is the regression test for the
// removal of UpdateMigration: ALTER MIGRATION's CONNECTION/SET subcommands
// (re-pointing the source connection, or changing sequence_margin/objects in
// place) are a candidate for future reintroduction (see the
// migration-foundation RFC) but are not currently implemented, so both must
// be syntax errors, not merely unimplemented — PHASE is the only
// ALTER MIGRATION action today.
func TestParseAlterMigrationSetConnectionIsGone(t *testing.T) {
	_, err := ParseSQL("ALTER MIGRATION m CONNECTION other")
	require.Error(t, err)

	_, err = ParseSQL("ALTER MIGRATION m SET (sequence_margin = 10)")
	require.Error(t, err)
}

// TestParseAlterMigrationPhaseCondOptions covers PHASE EXPORT's WHEN (cond)
// readiness gate and WITH (...) options (wait_timeout), and their SqlString
// round-trip.
func TestParseAlterMigrationPhaseCondOptions(t *testing.T) {
	// Bare PHASE EXPORT still parses with no condition or options.
	bare := parseOne(t, "ALTER MIGRATION m PHASE EXPORT").(*ast.AlterMigrationStmt)
	assert.Equal(t, ast.MigrationDirectionExport, bare.Direction)
	assert.Nil(t, bare.When)
	assert.Nil(t, bare.Options)
	assert.Equal(t, "ALTER MIGRATION m PHASE EXPORT", bare.SqlString())

	withCond := parseOne(t, "ALTER MIGRATION m PHASE EXPORT WHEN (lag_bytes < 8388608) WITH (wait_timeout = '30s')").(*ast.AlterMigrationStmt)
	field, op := condFieldOp(t, withCond.When)
	assert.Equal(t, "lag_bytes", field)
	assert.Equal(t, "<", op)
	require.NotNil(t, withCond.Options)
	assert.Len(t, withCond.Options.Items, 1)
	// Round-trips through SqlString and re-parses to the same shape.
	rt := withCond.SqlString()
	reparsed := parseOne(t, rt).(*ast.AlterMigrationStmt)
	field, op = condFieldOp(t, reparsed.When)
	assert.Equal(t, "lag_bytes", field)
	assert.Equal(t, "<", op)
	require.NotNil(t, reparsed.Options)
	assert.Len(t, reparsed.Options.Items, 1)

	// A not-yet-backed field/operator combination still parses (the gateway
	// rejects it at runtime with a typed feature_not_supported error, not the
	// parser).
	otherField := parseOne(t, "ALTER MIGRATION m PHASE EXPORT WHEN (total_relations >= 10)").(*ast.AlterMigrationStmt)
	field, op = condFieldOp(t, otherField.When)
	assert.Equal(t, "total_relations", field)
	assert.Equal(t, ">=", op)
}

// TestParseAlterMigrationWhenAcceptsFullExpression documents the chosen
// design: opt_when_clause's cond is a full a_expr, not a grammar restricted
// to "field OP constant". Shapes outside the backed "ColumnRef OP constant"
// form still parse successfully — the gateway validates field, operator, and
// expression shape entirely at runtime (the same way it already validates the
// stat_migration view's WHERE clause), not the parser.
func TestParseAlterMigrationWhenAcceptsFullExpression(t *testing.T) {
	// "+" parses as an ordinary a_expr, not a comparison the gateway backs —
	// the parser doesn't reject it; the operator name is simply not one of
	// the six comparison operators the gateway's runtime check looks for.
	notAComparison := parseOne(t, "ALTER MIGRATION m PHASE EXPORT WHEN (lag_bytes + 5)").(*ast.AlterMigrationStmt)
	require.NotNil(t, notAComparison.When)
	require.Len(t, notAComparison.When.Name.Items, 1)
	opName, ok := notAComparison.When.Name.Items[0].(*ast.String)
	require.True(t, ok)
	assert.Equal(t, "+", opName.SVal)

	// A literal-vs-literal comparison also parses: there's no field on the
	// left for the gateway's runtime check to resolve against
	// multigres.stat_migration's columns.
	notAColumn := parseOne(t, "ALTER MIGRATION m PHASE EXPORT WHEN (1 = 2)").(*ast.AlterMigrationStmt)
	require.NotNil(t, notAColumn.When)
	_, isColumnRef := notAColumn.When.Lexpr.(*ast.ColumnRef)
	assert.False(t, isColumnRef, "a literal-vs-literal comparison has no field to check")
}

func TestParseDropMigration(t *testing.T) {
	plain := parseOne(t, "DROP MIGRATION m").(*ast.DropMigrationStmt)
	assert.False(t, plain.Force)
	assert.Nil(t, plain.When)
	assert.Len(t, plain.Names.Items, 1)

	force := parseOne(t, "DROP MIGRATION m FORCE").(*ast.DropMigrationStmt)
	assert.True(t, force.Force)

	when := parseOne(t, "DROP MIGRATION m WHEN (lag_bytes = 0)").(*ast.DropMigrationStmt)
	field, op := condFieldOp(t, when.When)
	assert.Equal(t, "lag_bytes", field)
	assert.Equal(t, "=", op)
	assert.Nil(t, when.Options)

	whenWithTimeout := parseOne(t, "DROP MIGRATION m WHEN (lag_bytes = 0) WITH (wait_timeout = 30)").(*ast.DropMigrationStmt)
	require.NotNil(t, whenWithTimeout.When)
	require.NotNil(t, whenWithTimeout.Options)
	assert.Len(t, whenWithTimeout.Options.Items, 1)

	ie := parseOne(t, "DROP MIGRATION IF EXISTS a, b").(*ast.DropMigrationStmt)
	assert.True(t, ie.IfExists)
	assert.Len(t, ie.Names.Items, 2)
}

// TestParseMigrationFactoredForms exercises the factored grammar nonterminals
// (migration_tables, migration_action, migration_drop_behavior) across both the
// plain and IF [NOT] EXISTS productions, plus a mixed FOR object list.
func TestParseMigrationFactoredForms(t *testing.T) {
	// Mixed FOR list: tables and a schema interleaved (pub_obj_list with
	// CONTINUATION resolution).
	mixed := parseOne(t, "CREATE MIGRATION m FROM c INTO default FOR TABLE a, TABLES IN SCHEMA s, TABLE b").(*ast.CreateMigrationStmt)
	assert.False(t, mixed.ForAllTables)
	require.NotNil(t, mixed.Objects)
	assert.Len(t, mixed.Objects.Items, 3)

	// ALTER MIGRATION IF EXISTS on the shared migration_action nonterminal
	// (see TestParseAlterMigration's "ie" case for the non-IF-EXISTS form).
	altPhase := parseOne(t, "ALTER MIGRATION IF EXISTS m PHASE EXPORT WITH (wait_timeout = 5)").(*ast.AlterMigrationStmt)
	assert.True(t, altPhase.IfExists)
	assert.Equal(t, ast.MigrationDirectionExport, altPhase.Direction)
	require.NotNil(t, altPhase.Options)

	// DROP MIGRATION IF EXISTS with each behavior (shared
	// migration_drop_behavior nonterminal on the IF EXISTS production).
	dropForce := parseOne(t, "DROP MIGRATION IF EXISTS m FORCE").(*ast.DropMigrationStmt)
	assert.True(t, dropForce.IfExists)
	assert.True(t, dropForce.Force)

	dropWhen := parseOne(t, "DROP MIGRATION IF EXISTS m WHEN (lag_bytes = 0) WITH (wait_timeout = 5)").(*ast.DropMigrationStmt)
	assert.True(t, dropWhen.IfExists)
	require.NotNil(t, dropWhen.When)
	require.NotNil(t, dropWhen.Options)
	assert.Len(t, dropWhen.Options.Items, 1)
}

// TestMigrationsIdentifierStillWorks makes sure "migrations"/"connections" are
// still usable as ordinary identifiers (they are NOT keywords).
func TestMigrationsIdentifierStillWorks(t *testing.T) {
	for _, sql := range []string{
		"SELECT * FROM migrations",
		"SELECT * FROM connections",
		"SELECT migration, connection FROM t",
	} {
		_, err := ParseSQL(sql)
		assert.NoError(t, err, sql)
	}
}
