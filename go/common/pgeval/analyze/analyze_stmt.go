// PostgreSQL Database Management System
// (also known as Postgres, formerly known as Postgres95)
//
//	Portions Copyright (c) 2026, Supabase, Inc
//
//	Portions Copyright (c) 1996-2025, PostgreSQL Global Development Group
//
//	Portions Copyright (c) 1994, The Regents of the University of California
//
// Permission to use, copy, modify, and distribute this software and its
// documentation for any purpose, without fee, and without a written agreement
// is hereby granted, provided that the above copyright notice and this
// paragraph and the following two paragraphs appear in all copies.
//
// IN NO EVENT SHALL THE UNIVERSITY OF CALIFORNIA BE LIABLE TO ANY PARTY FOR
// DIRECT, INDIRECT, SPECIAL, INCIDENTAL, OR CONSEQUENTIAL DAMAGES, INCLUDING
// LOST PROFITS, ARISING OUT OF THE USE OF THIS SOFTWARE AND ITS
// DOCUMENTATION, EVEN IF THE UNIVERSITY OF CALIFORNIA HAS BEEN ADVISED OF THE
// POSSIBILITY OF SUCH DAMAGE.
//
// THE UNIVERSITY OF CALIFORNIA SPECIFICALLY DISCLAIMS ANY WARRANTIES,
// INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY
// AND FITNESS FOR A PARTICULAR PURPOSE.  THE SOFTWARE PROVIDED HEREUNDER IS
// ON AN "AS IS" BASIS, AND THE UNIVERSITY OF CALIFORNIA HAS NO OBLIGATIONS TO
// PROVIDE MAINTENANCE, SUPPORT, UPDATES, ENHANCEMENTS, OR MODIFICATIONS.

package analyze

import (
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgeval/pgerror"
)

// This file ports the statement-level entry points of analyze.c. Only a
// SELECT without FROM is transformed: its target list and WHERE clause.
// Every other statement kind and clause upstream transforms raises
// feature_not_supported; a utility statement is hung off a CMD_UTILITY
// Query exactly as upstream does.
//
// Upstream's entry points also take the source text (used only for error
// cursor positions, which the Go grammar does not record) and a query
// environment (ephemeral named relations), compute the query id and call
// post_parse_analyze_hook. None of those exist here.
//
// As upstream, analysis scribbles on the raw parse tree it is given:
// transformOptionalSelectInto clears a SELECT's INTO clause, and the
// transforms of NamedArgExpr, NullTest and BooleanTest store their analyzed
// arguments in the raw node. Upstream's plan cache therefore analyzes a
// copy of the tree it keeps (plancache.c:709). A caller analyzing a tree it
// shares, such as a PreparedStatementInfo's, copies it first the same way;
// a tree parsed for one analysis, as exec_simple_query's, needs no copy.

// ParseAnalyzeFixedparams analyzes a raw parse tree and transforms it to
// Query form - analyze.c:104 (parse_analyze_fixedparams). Optionally,
// information about $n parameter types can be supplied. References to $n
// indexes not defined by paramTypes are disallowed. parseTree is modified;
// see the file comment.
func ParseAnalyzeFixedparams(parseTree ast.Stmt, paramTypes []Oid) (*ast.Query, error) {
	pstate := NewParseState()
	var query *ast.Query
	err := recoverErr(func() {
		if len(paramTypes) > 0 {
			pstate.SetFixedParameters(paramTypes)
		}

		query = pstate.transformTopLevelStmt(parseTree)

		pstate.freeParsestate()
	})
	if err != nil {
		return nil, err
	}
	return query, nil
}

// ParseAnalyzeVarparams analyzes a raw parse tree and transforms it to
// Query form - analyze.c:144 (parse_analyze_varparams). This variant is
// used when it's okay to deduce information about $n symbol datatypes:
// paramTypes may be extended and completed, and the result holds the final
// parameter types. parseTree is modified; see the file comment. A type can
// still be undetermined afterwards (a $1 used only under IS NULL);
// [PgAnalyzeAndRewriteVarparams] rejects that, as upstream's caller does.
func ParseAnalyzeVarparams(parseTree ast.Stmt, paramTypes []Oid) (*ast.Query, []Oid, error) {
	pstate := NewParseState()
	var query *ast.Query
	err := recoverErr(func() {
		pstate.SetVariableParameters(paramTypes)

		query = pstate.transformTopLevelStmt(parseTree)

		// make sure all is well with parameter types
		pstate.checkVariableParameters(query)

		pstate.freeParsestate()
	})
	if err != nil {
		return nil, nil, err
	}
	return query, pstate.ParamTypes(), nil
}

// transformTopLevelStmt transforms a Parse tree into a Query tree -
// analyze.c:248. Upstream takes a RawStmt and copies its location and
// length into the Query; the Go grammar returns bare statements, so both
// are left unset.
func (p *ParseState) transformTopLevelStmt(parseTree ast.Stmt) *ast.Query {
	// We're at top level, so allow SELECT INTO
	return p.transformOptionalSelectInto(parseTree)
}

// transformOptionalSelectInto converts a SELECT with INTO to CREATE TABLE
// AS - analyze.c:272.
//
// The only thing we do here that we don't do in transformStmt() is to
// convert SELECT ... INTO into CREATE TABLE AS. Since utility statements
// aren't allowed within larger statements, this is only allowed at the top
// of the parse tree, and so we only try it before entering the recursive
// transformStmt() processing.
func (p *ParseState) transformOptionalSelectInto(parseTree ast.Stmt) *ast.Query {
	if sel, ok := parseTree.(*ast.SelectStmt); ok {
		stmt := sel

		// If it's a set-operation tree, drill down to leftmost SelectStmt
		for stmt != nil && stmt.Op != ast.SETOP_NONE {
			stmt = stmt.Larg
		}
		if stmt == nil || stmt.Larg != nil {
			pgerror.Elogf("leftmost SELECT of a set-operation tree is malformed")
		}

		if stmt.IntoClause != nil {
			ctas := &ast.CreateTableAsStmt{
				BaseNode:     ast.BaseNode{Tag: ast.T_CreateTableAsStmt},
				Query:        sel,
				Into:         stmt.IntoClause,
				ObjType:      ast.OBJECT_TABLE,
				IsSelectInto: true,
			}

			// Remove the intoClause from the SelectStmt. This makes it safe
			// for transformSelectStmt to complain if it finds intoClause set
			// (implying that the INTO appeared in a disallowed place).
			stmt.IntoClause = nil

			parseTree = ctas
		}
	}

	return p.transformStmt(parseTree)
}

// transformStmt recursively transforms a Parse tree into a Query tree -
// analyze.c:311. Every statement kind upstream transforms other than a
// plain SELECT raises feature_not_supported.
func (p *ParseState) transformStmt(parseTree ast.Stmt) *ast.Query {
	var result *ast.Query

	switch n := parseTree.(type) {
	// Optimizable statements
	case *ast.InsertStmt, *ast.DeleteStmt, *ast.UpdateStmt, *ast.MergeStmt:
		unsupported("%s statements are not supported by the gateway evaluation engine", n.StatementType())

	case *ast.SelectStmt:
		if n.ValuesLists != nil {
			unsupported("VALUES lists are not supported by the gateway evaluation engine")
		} else if n.Op == ast.SETOP_NONE {
			result = p.transformSelectStmt(n)
		} else {
			unsupported("set operations are not supported by the gateway evaluation engine")
		}

	case *ast.ReturnStmt, *ast.PLAssignStmt:
		unsupported("%s statements are not supported by the gateway evaluation engine", n.StatementType())

	// Special cases
	case *ast.DeclareCursorStmt, *ast.ExplainStmt, *ast.CreateTableAsStmt, *ast.CallStmt:
		unsupported("%s statements are not supported by the gateway evaluation engine", n.StatementType())

	default:
		// other statements don't require any transformation; just return
		// the original parsetree with a Query node plastered on top.
		result = ast.NewQuery(ast.CMD_UTILITY)
		result.UtilityStmt = parseTree
	}

	// Mark as original query until we learn differently
	result.QuerySource = ast.QSRC_ORIGINAL
	result.CanSetTag = true

	return result
}

// transformSelectStmt transforms a Select Statement - analyze.c:1337.
// Clauses upstream transforms here that are not ported raise
// feature_not_supported at the point upstream transforms them, so an
// error in an earlier clause is reported first, as upstream does. The
// grammar leaves an absent clause nil (a plain DISTINCT is an empty list),
// so any non-nil clause is present.
func (p *ParseState) transformSelectStmt(stmt *ast.SelectStmt) *ast.Query {
	qry := ast.NewQuery(ast.CMD_SELECT)

	// process the WITH clause independently of all else
	if stmt.WithClause != nil {
		unsupported("WITH clauses are not supported by the gateway evaluation engine")
	}

	// Complain if we get called from someplace where INTO is not allowed
	if stmt.IntoClause != nil {
		ereport(mterrors.PgSSSyntaxError, "SELECT ... INTO is not allowed here")
	}

	// Upstream makes FOR UPDATE/FOR SHARE info available to
	// addRangeTableEntry and WINDOW info available for window functions
	// here; both clauses are rejected where upstream transforms them, below.

	// process the FROM clause
	if stmt.FromClause != nil {
		unsupported("FROM clauses are not supported by the gateway evaluation engine")
	}

	// transform targetlist
	qry.TargetList = p.transformTargetList(stmt.TargetList, EXPR_KIND_SELECT_TARGET)

	// mark column origins: markTargetListOrigins is not ported, and has
	// nothing to mark, since without a FROM clause no target is a Var.

	// transform WHERE
	qual := p.transformWhereClause(stmt.WhereClause, EXPR_KIND_WHERE, "WHERE")

	// initial processing of HAVING clause is much like WHERE clause
	if stmt.HavingClause != nil {
		unsupported("HAVING clauses are not supported by the gateway evaluation engine")
	}

	// Transform sorting/grouping stuff. Do ORDER BY first because both
	// transformGroupClause and transformDistinctClause need the results.
	if stmt.SortClause != nil {
		unsupported("ORDER BY clauses are not supported by the gateway evaluation engine")
	}

	if stmt.GroupClause != nil {
		unsupported("GROUP BY clauses are not supported by the gateway evaluation engine")
	}
	qry.GroupDistinct = stmt.GroupDistinct

	if stmt.DistinctClause != nil {
		unsupported("DISTINCT clauses are not supported by the gateway evaluation engine")
	}

	// transform LIMIT
	if stmt.LimitOffset != nil {
		unsupported("OFFSET clauses are not supported by the gateway evaluation engine")
	}
	if stmt.LimitCount != nil {
		unsupported("LIMIT clauses are not supported by the gateway evaluation engine")
	}
	qry.LimitOption = stmt.LimitOption

	// transform window clauses after we have seen all window functions
	if stmt.WindowClause != nil {
		unsupported("WINDOW clauses are not supported by the gateway evaluation engine")
	}

	// resolve any still-unresolved output columns as being type text
	if p.resolveUnknowns {
		p.resolveTargetListUnknowns(qry.TargetList)
	}

	// The range table, its permission infos and the join list stay empty
	// without a FROM clause, and hasSubLinks, hasWindowFuncs, hasTargetSRFs
	// and hasAggs stay false: analysis rejects each of those constructs.
	qry.Jointree = makeFromExpr(nil, qual)

	if stmt.LockingClause != nil {
		unsupported("row-locking clauses are not supported by the gateway evaluation engine")
	}

	// assign_query_collations is not ported (see the package comment), and
	// parseCheckAggregates has nothing to check without aggregates,
	// grouping or HAVING.

	return qry
}
