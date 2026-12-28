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

package analyze_test

import (
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/parser/datum"
	"github.com/multigres/multigres/go/common/parser/pgoid"
	"github.com/multigres/multigres/go/common/pgeval/analyze"
	_ "github.com/multigres/multigres/go/common/pgeval/funcs"
)

func parseStmt(t *testing.T, sql string) ast.Stmt {
	t.Helper()
	stmts, err := parser.ParseSQL(sql)
	require.NoError(t, err, sql)
	require.Len(t, stmts, 1, sql)
	return stmts[0]
}

// analyzeStmt runs parse_analyze_fixedparams with no parameters.
func analyzeStmt(t *testing.T, sql string) *ast.Query {
	t.Helper()
	qry, err := analyze.ParseAnalyzeFixedparams(parseStmt(t, sql), nil)
	require.NoError(t, err, sql)
	require.NotNil(t, qry, sql)
	return qry
}

func diagnostic(t *testing.T, sql string, err error) *mterrors.PgDiagnostic {
	t.Helper()
	require.Error(t, err, sql)
	var diag *mterrors.PgDiagnostic
	require.True(t, errors.As(err, &diag), "%s: %v", sql, err)
	return diag
}

func analyzeStmtErr(t *testing.T, sql string) *mterrors.PgDiagnostic {
	t.Helper()
	qry, err := analyze.ParseAnalyzeFixedparams(parseStmt(t, sql), nil)
	assert.Nil(t, qry, sql)
	return diagnostic(t, sql, err)
}

func TestAnalyzeSelectWithoutFrom(t *testing.T) {
	t.Parallel()
	qry := analyzeStmt(t, "SELECT 1 + 1 AS two, 'x', true, NULL")

	assert.Equal(t, ast.CMD_SELECT, qry.CommandType)
	assert.Equal(t, ast.QSRC_ORIGINAL, qry.QuerySource)
	assert.True(t, qry.CanSetTag)
	assert.Nil(t, qry.UtilityStmt)
	assert.Empty(t, qry.Rtable)
	assert.Nil(t, qry.RtePermInfos)
	require.NotNil(t, qry.Jointree)
	assert.Nil(t, qry.Jointree.Fromlist)
	assert.Nil(t, qry.Jointree.Quals)
	assert.False(t, qry.HasAggs || qry.HasWindowFuncs || qry.HasTargetSRFs || qry.HasSubLinks)

	require.Len(t, qry.TargetList, 4)
	for i, want := range []struct {
		name string
		typ  pgoid.Oid
	}{{"two", pgoid.INT4OID}, {"?column?", pgoid.TEXTOID}, {"?column?", pgoid.BOOLOID}, {"?column?", pgoid.TEXTOID}} {
		tle := qry.TargetList[i]
		assert.Equal(t, ast.AttrNumber(i+1), tle.Resno, "target %d", i)
		assert.Equal(t, want.name, tle.Resname, "target %d", i)
		assert.Equal(t, want.typ, analyze.ExprType(tle.Expr), "target %d", i)
		assert.False(t, tle.Resjunk, "target %d", i)
		assert.Zero(t, tle.Resorigtbl, "target %d", i)
		assert.Zero(t, tle.Resorigcol, "target %d", i)
	}

	// Unknown-type output columns resolve to text by running textin on the
	// literal at analysis time, leaving a text Const rather than a cast.
	lit, ok := qry.TargetList[1].Expr.(*ast.Const)
	require.True(t, ok, "%T", qry.TargetList[1].Expr)
	assert.Equal(t, pgoid.TEXTOID, lit.Consttype)
	assert.Equal(t, "x", string(datum.DatumGetBytes(lit.Constvalue)))
	null, ok := qry.TargetList[3].Expr.(*ast.Const)
	require.True(t, ok, "%T", qry.TargetList[3].Expr)
	assert.Equal(t, pgoid.TEXTOID, null.Consttype)
	assert.True(t, null.Constisnull)
}

func TestAnalyzeEmptyTargetList(t *testing.T) {
	t.Parallel()
	qry := analyzeStmt(t, "SELECT")
	assert.Equal(t, ast.CMD_SELECT, qry.CommandType)
	assert.Empty(t, qry.TargetList)
}

func TestAnalyzeWhereClause(t *testing.T) {
	t.Parallel()

	t.Run("boolean qual", func(t *testing.T) {
		qry := analyzeStmt(t, "SELECT 1 WHERE 1 < 2")
		require.NotNil(t, qry.Jointree.Quals)
		assert.Equal(t, pgoid.BOOLOID, analyze.ExprType(qry.Jointree.Quals))
		assert.Nil(t, qry.Jointree.Fromlist)
	})

	t.Run("unknown literal coerces to boolean", func(t *testing.T) {
		qry := analyzeStmt(t, "SELECT 1 WHERE 't'")
		qual, ok := qry.Jointree.Quals.(*ast.Const)
		require.True(t, ok, "%T", qry.Jointree.Quals)
		assert.Equal(t, pgoid.BOOLOID, qual.Consttype)
		assert.True(t, datum.DatumGetBool(qual.Constvalue))
	})

	t.Run("non-boolean qual", func(t *testing.T) {
		diag := analyzeStmtErr(t, "SELECT 1 WHERE 1")
		assert.Equal(t, mterrors.PgSSDatatypeMismatch, diag.Code)
		assert.Equal(t, "argument of WHERE must be type boolean, not type integer", diag.Message)
	})

	t.Run("reported before a later unsupported clause", func(t *testing.T) {
		// Clauses are visited in upstream's order, so the WHERE error wins
		// over the ORDER BY that follows it.
		diag := analyzeStmtErr(t, "SELECT 1 WHERE 1 ORDER BY 1")
		assert.Equal(t, mterrors.PgSSDatatypeMismatch, diag.Code)
	})
}

func TestAnalyzeParameters(t *testing.T) {
	t.Parallel()

	t.Run("fixed", func(t *testing.T) {
		qry, err := analyze.ParseAnalyzeFixedparams(parseStmt(t, "SELECT $1"), []pgoid.Oid{pgoid.INT8OID})
		require.NoError(t, err)
		param, ok := qry.TargetList[0].Expr.(*ast.Param)
		require.True(t, ok, "%T", qry.TargetList[0].Expr)
		assert.Equal(t, pgoid.INT8OID, param.Paramtype)
		assert.Equal(t, "?column?", qry.TargetList[0].Resname)
	})

	t.Run("fixed parameter beyond the declared ones", func(t *testing.T) {
		qry, err := analyze.ParseAnalyzeFixedparams(parseStmt(t, "SELECT $2"), []pgoid.Oid{pgoid.INT8OID})
		assert.Nil(t, qry)
		diag := diagnostic(t, "SELECT $2", err)
		assert.Equal(t, mterrors.PgSSUndefinedParameter, diag.Code)
		assert.Equal(t, "there is no parameter $2", diag.Message)
	})

	t.Run("bare variable parameter resolves to text", func(t *testing.T) {
		qry, paramTypes, err := analyze.ParseAnalyzeVarparams(parseStmt(t, "SELECT $1"), nil)
		require.NoError(t, err)
		assert.Equal(t, []pgoid.Oid{pgoid.TEXTOID}, paramTypes)
		assert.Equal(t, pgoid.TEXTOID, analyze.ExprType(qry.TargetList[0].Expr))
	})

	t.Run("deduced from the WHERE clause", func(t *testing.T) {
		_, paramTypes, err := analyze.ParseAnalyzeVarparams(parseStmt(t, "SELECT 1 WHERE $1"), nil)
		require.NoError(t, err)
		assert.Equal(t, []pgoid.Oid{pgoid.BOOLOID}, paramTypes)
	})

	t.Run("declared variable parameter types are kept", func(t *testing.T) {
		_, paramTypes, err := analyze.ParseAnalyzeVarparams(parseStmt(t, "SELECT $1, $2 + 1"),
			[]pgoid.Oid{pgoid.INT8OID})
		require.NoError(t, err)
		assert.Equal(t, []pgoid.Oid{pgoid.INT8OID, pgoid.INT4OID}, paramTypes)
	})

	t.Run("text resolution conflicts with an earlier deduction", func(t *testing.T) {
		// "$1 + 1" deduces int4; resolving the bare "$1" column to text
		// afterwards then disagrees.
		qry, paramTypes, err := analyze.ParseAnalyzeVarparams(parseStmt(t, "SELECT $1, $1 + 1"), nil)
		assert.Nil(t, qry)
		assert.Nil(t, paramTypes)
		diag := diagnostic(t, "SELECT $1, $1 + 1", err)
		assert.Equal(t, mterrors.PgSSAmbiguousParameter, diag.Code)
		assert.Equal(t, "inconsistent types deduced for parameter $1", diag.Message)
	})

	t.Run("an instance left unknown is caught across the query", func(t *testing.T) {
		// IS NULL does not coerce its argument, so its $1 stays unknown
		// while the WHERE clause deduces boolean: check_variable_parameters
		// walks the whole Query, target list and qual alike.
		_, _, err := analyze.ParseAnalyzeVarparams(parseStmt(t, "SELECT $1 IS NULL WHERE $1"), nil)
		diag := diagnostic(t, "SELECT $1 IS NULL WHERE $1", err)
		assert.Equal(t, mterrors.PgSSAmbiguousParameter, diag.Code)
		assert.Equal(t, "could not determine data type of parameter $1", diag.Message)
	})
}

// TestPgAnalyzeAndRewriteVarparams covers the check after analysis that
// every parameter type got determined (postgres.c:714).
func TestPgAnalyzeAndRewriteVarparams(t *testing.T) {
	t.Parallel()

	t.Run("determined parameter", func(t *testing.T) {
		qry, paramTypes, err := analyze.PgAnalyzeAndRewriteVarparams(parseStmt(t, "SELECT $1 + 1"), nil)
		require.NoError(t, err)
		assert.Equal(t, []pgoid.Oid{pgoid.INT4OID}, paramTypes)
		assert.Equal(t, pgoid.INT4OID, analyze.ExprType(qry.TargetList[0].Expr))
	})

	for _, tc := range []struct{ name, sql string }{
		// $2 extends the parameter list, leaving $1 never referenced.
		{"unreferenced parameter", "SELECT $2::int4"},
		// IS NULL does not coerce its argument, so $1 stays unknown.
		{"parameter left unknown", "SELECT $1 IS NULL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qry, paramTypes, err := analyze.PgAnalyzeAndRewriteVarparams(parseStmt(t, tc.sql), nil)
			assert.Nil(t, qry)
			assert.Nil(t, paramTypes)
			diag := diagnostic(t, tc.sql, err)
			assert.Equal(t, mterrors.PgSSIndeterminateDatatype, diag.Code)
			assert.Equal(t, "could not determine data type of parameter $1", diag.Message)
		})
	}
}

// TestAnalyzeModifiesItsInput pins upstream's contract that analysis
// scribbles on the raw tree, so a caller analyzing a shared tree copies it
// first (plancache.c:709).
func TestAnalyzeModifiesItsInput(t *testing.T) {
	t.Parallel()
	stmt := parseStmt(t, "SELECT 1 INTO t").(*ast.SelectStmt)
	require.NotNil(t, stmt.IntoClause)
	clean := ast.CloneRefOfSelectStmt(stmt)

	// SELECT INTO becomes CREATE TABLE AS, which is not supported, but the
	// INTO clause is cleared from the raw tree on the way.
	_, err := analyze.ParseAnalyzeFixedparams(stmt, nil)
	diag := diagnostic(t, "SELECT 1 INTO t", err)
	assert.Equal(t, mterrors.PgSSFeatureNotSupported, diag.Code)
	assert.Nil(t, stmt.IntoClause)

	// Analyzing a copy leaves the original intact.
	_, err = analyze.ParseAnalyzeFixedparams(ast.CloneRefOfSelectStmt(clean), nil)
	assert.Equal(t, mterrors.PgSSFeatureNotSupported, diagnostic(t, "SELECT 1 INTO t", err).Code)
	assert.NotNil(t, clean.IntoClause)
}

func TestAnalyzeUtilityStatement(t *testing.T) {
	t.Parallel()
	stmt := parseStmt(t, "CREATE TABLE t (a int)")
	qry, err := analyze.ParseAnalyzeFixedparams(stmt, nil)
	require.NoError(t, err)
	assert.Equal(t, ast.CMD_UTILITY, qry.CommandType)
	assert.Same(t, stmt, qry.UtilityStmt)
	assert.Equal(t, ast.QSRC_ORIGINAL, qry.QuerySource)
	assert.True(t, qry.CanSetTag)
}

func TestAnalyzeUnsupported(t *testing.T) {
	t.Parallel()
	const suffix = " not supported by the gateway evaluation engine"
	for _, tc := range []struct{ sql, message string }{
		{"SELECT 1 INTO t", "CREATE TABLE AS statements are" + suffix},
		{"INSERT INTO t VALUES (1)", "INSERT statements are" + suffix},
		{"UPDATE t SET a = 1", "UPDATE statements are" + suffix},
		{"DELETE FROM t", "DELETE statements are" + suffix},
		{"EXPLAIN SELECT 1", "EXPLAIN statements are" + suffix},
		{"VALUES (1)", "VALUES lists are" + suffix},
		{"SELECT 1 UNION SELECT 2", "set operations are" + suffix},
		{"WITH c AS (SELECT 1) SELECT 2", "WITH clauses are" + suffix},
		{"SELECT 1 FROM t", "FROM clauses are" + suffix},
		{"SELECT 1 HAVING true", "HAVING clauses are" + suffix},
		{"SELECT 1 ORDER BY 1", "ORDER BY clauses are" + suffix},
		{"SELECT 1 GROUP BY 1", "GROUP BY clauses are" + suffix},
		{"SELECT DISTINCT 1", "DISTINCT clauses are" + suffix},
		{"SELECT DISTINCT ON (1) 1", "DISTINCT clauses are" + suffix},
		{"SELECT 1 OFFSET 1", "OFFSET clauses are" + suffix},
		{"SELECT 1 LIMIT 1", "LIMIT clauses are" + suffix},
		{"SELECT 1 WINDOW w AS ()", "WINDOW clauses are" + suffix},
		{"SELECT 1 FOR UPDATE", "row-locking clauses are" + suffix},
		{"SELECT a", "ColumnRef expressions are" + suffix},
		{"SELECT *", "ColumnRef expressions are" + suffix},
		{"SELECT (ROW(1)).*", "A_Indirection expressions are" + suffix},
	} {
		diag := analyzeStmtErr(t, tc.sql)
		assert.Equal(t, mterrors.PgSSFeatureNotSupported, diag.Code, tc.sql)
		assert.Equal(t, tc.message, diag.Message, tc.sql)
	}
}

func TestAnalyzeTargetListLimit(t *testing.T) {
	t.Parallel()
	selectN := func(n int) string {
		items := make([]string, n)
		for i := range items {
			items[i] = strconv.Itoa(i)
		}
		return "SELECT " + strings.Join(items, ", ")
	}

	qry := analyzeStmt(t, selectN(1664))
	assert.Len(t, qry.TargetList, 1664)

	diag := analyzeStmtErr(t, selectN(1665))
	assert.Equal(t, mterrors.PgSSTooManyColumns, diag.Code)
	assert.Equal(t, "target lists can have at most 1664 entries", diag.Message)
}

func TestAnalyzedQuerySurvivesClone(t *testing.T) {
	t.Parallel()
	qry := analyzeStmt(t, "SELECT 1 + 2 AS three WHERE true")
	clone := ast.CloneRefOfQuery(qry)
	assert.Equal(t, qry, clone)
	assert.NotSame(t, qry.TargetList[0], clone.TargetList[0])
}
