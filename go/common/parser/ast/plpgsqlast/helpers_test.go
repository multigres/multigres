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

package plpgsqlast

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/parser/ast"
)

// CloneNode deep-copies PL/pgSQL nodes but shares the embedded SQL at the
// boundary: PLpgSQL_expr.Parsed (an ast.Stmt) is shallow-copied, not deep
// cloned into this hierarchy.
func TestCloneSharesParsedBoundary(t *testing.T) {
	inner := ast.NewSelectStmt() // some ast.Stmt from the other hierarchy
	e := NewPLpgSQL_expr("SELECT 1")
	e.Parsed = inner

	cloned := CloneRefOfPLpgSQL_expr(e)
	assert.NotSame(t, e, cloned, "the expr node itself is deep-copied")
	assert.Equal(t, e.Query, cloned.Query)
	assert.True(t, e.Parsed == cloned.Parsed, "Parsed is shared (shallow boundary), not deep cloned")
}

// EqualsNode compares PLpgSQL_expr.Parsed with the SQL hierarchy's own
// ast.EqualsStmt, so the embedded SQL counts even though it is another
// package's tree.
func TestEqualsComparesParsedAcrossBoundary(t *testing.T) {
	withParsed := func(parsed ast.Stmt) *PLpgSQL_expr {
		e := NewPLpgSQL_expr("SELECT 1")
		e.Parsed = parsed
		return e
	}
	distinctSelect := ast.NewSelectStmt()
	distinctSelect.DistinctClause = ast.NewNodeList()

	assert.True(t, EqualsNode(withParsed(nil), withParsed(nil)))
	assert.True(t, EqualsNode(withParsed(ast.NewSelectStmt()), withParsed(ast.NewSelectStmt())),
		"separately built but equal SQL trees compare equal")
	assert.False(t, EqualsNode(withParsed(ast.NewSelectStmt()), withParsed(nil)))
	assert.False(t, EqualsNode(withParsed(ast.NewSelectStmt()), withParsed(distinctSelect)))
}

// Owned PL/pgSQL nodes are genuinely deep-cloned.
func TestCloneFunctionIsDeep(t *testing.T) {
	fn := NewPLpgSQL_function()
	fn.Action = NewPLpgSQL_stmt_block()
	fn.Action.Label = "outer"

	cloned := CloneRefOfPLpgSQL_function(fn)
	require.NotNil(t, cloned.Action)
	assert.NotSame(t, fn.Action, cloned.Action, "the body block is a distinct copy")
	assert.Equal(t, "outer", cloned.Action.Label)
}

// collectTags walks a tree with Rewrite and records each visited node's tag.
func collectTags(node Node) []NodeTag {
	var tags []NodeTag
	Rewrite(node, func(c *Cursor) bool {
		tags = append(tags, c.Node().NodeTag())
		return true
	}, nil)
	return tags
}

// Rewrite descends through owned PL/pgSQL nodes.
func TestRewriteVisitsOwnedNodes(t *testing.T) {
	fn := NewPLpgSQL_function()
	fn.Action = NewPLpgSQL_stmt_block()

	assert.Equal(t,
		[]NodeTag{T_PLpgSQL_function, T_PLpgSQL_stmt_block},
		collectTags(fn),
	)
}

// Rewrite descends through the control-flow nodes and their helper arms,
// including the []*PLpgSQL_if_elsif slice (a generated slice-of-pointer walk).
func TestRewriteVisitsControlFlow(t *testing.T) {
	ifst := NewPLpgSQL_stmt_if()
	ifst.Cond = NewPLpgSQL_expr("x > 0")
	ei := NewPLpgSQL_if_elsif()
	ei.Cond = NewPLpgSQL_expr("x < 0")
	ifst.ElsifList = []*PLpgSQL_if_elsif{ei}

	// Pre-order: the IF, its condition, then each ELSIF arm and its condition.
	assert.Equal(t,
		[]NodeTag{T_PLpgSQL_stmt_if, T_PLpgSQL_expr, T_PLpgSQL_if_elsif, T_PLpgSQL_expr},
		collectTags(ifst),
	)
}

// Rewrite descends through a CASE statement and its WHEN arms, including the
// []*PLpgSQL_case_when slice (a generated slice-of-pointer walk).
func TestRewriteVisitsCase(t *testing.T) {
	cs := NewPLpgSQL_stmt_case()
	cs.TestExpr = NewPLpgSQL_expr("x")
	cw := NewPLpgSQL_case_when()
	cw.Expr = NewPLpgSQL_expr("1")
	cs.WhenList = []*PLpgSQL_case_when{cw}

	// Pre-order: the CASE, its test expr, then each WHEN arm and its expr.
	assert.Equal(t,
		[]NodeTag{T_PLpgSQL_stmt_case, T_PLpgSQL_expr, T_PLpgSQL_case_when, T_PLpgSQL_expr},
		collectTags(cs),
	)
}

// Rewrite descends through an integer FOR loop's bound expressions.
func TestRewriteVisitsFori(t *testing.T) {
	f := NewPLpgSQL_stmt_fori()
	f.Lower = NewPLpgSQL_expr("1")
	f.Upper = NewPLpgSQL_expr("10")

	assert.Equal(t,
		[]NodeTag{T_PLpgSQL_stmt_fori, T_PLpgSQL_expr, T_PLpgSQL_expr},
		collectTags(f),
	)
}

// Rewrite descends into an execsql statement's embedded SQL-fragment node (but
// stops at the ast.Stmt boundary — covered separately).
func TestRewriteVisitsExecsql(t *testing.T) {
	e := NewPLpgSQL_stmt_execsql()
	e.Sqlstmt = NewPLpgSQL_expr("SELECT 1")

	assert.Equal(t,
		[]NodeTag{T_PLpgSQL_stmt_execsql, T_PLpgSQL_expr},
		collectTags(e),
	)
}

// Rewrite stops at the boundary: it never descends into PLpgSQL_expr.Parsed,
// because an ast.Stmt is not a plpgsqlast.Node. The embedded SQL is analyzed
// separately by the SQL-side walker.
func TestRewriteDoesNotCrossBoundary(t *testing.T) {
	e := NewPLpgSQL_expr("SELECT 1")
	e.Parsed = ast.NewSelectStmt()

	assert.Equal(t, []NodeTag{T_PLpgSQL_expr}, collectTags(e),
		"only the expr is visited; the embedded ast.Stmt is not")
}
