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
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/parser/pgoid"
	"github.com/multigres/multigres/go/common/pgeval/pgerror"
)

// transformTargetEntry transforms any ordinary "expression-type" node into
// a targetlist entry - parse_target.c:75. This is exported upstream so that
// parse_clause.c can generate targetlist entries for ORDER/GROUP BY items
// that are not already in the targetlist.
//
// node is the (untransformed) parse tree for the value expression; expr is
// the transformed expression, or nil if the caller didn't do it yet;
// colname is the column name to be assigned, or "" if none yet set (the
// grammar rejects a zero-length identifier, so "" stands in for upstream's
// NULL); resjunk is true if the target should be marked resjunk, ie, it is
// not wanted in the final projected tuple.
func (p *ParseState) transformTargetEntry(node, expr ast.Node, exprKind ParseExprKind,
	colname string, resjunk bool,
) *ast.TargetEntry {
	// Transform the node if caller didn't do it already
	if expr == nil {
		// If it's a SetToDefault node and we should allow that, pass it
		// through unmodified. (transformExpr will throw the appropriate
		// error if we're disallowing it.)
		if _, ok := node.(*ast.SetToDefault); ok && exprKind == EXPR_KIND_UPDATE_SOURCE {
			expr = node
		} else {
			expr = p.transformExpr(node, exprKind)
		}
	}

	if colname == "" && !resjunk {
		// Generate a suitable column name for a column without any explicit
		// 'AS ColumnName' clause.
		colname = FigureColname(node)
	}

	resno := ast.AttrNumber(p.nextResno)
	p.nextResno++
	return makeTargetEntry(expr, resno, colname, resjunk)
}

// transformTargetList turns a list of ResTarget's into a list of
// TargetEntry's - parse_target.c:121.
//
// This code acts mostly the same for SELECT, UPDATE, or RETURNING lists;
// the main thing is to transform the given expressions (the "val" fields).
// The exprKind parameter distinguishes these cases when necessary.
// (Upstream also attaches the resjunk items of an UPDATE multiassignment,
// p_multiassign_exprs; UPDATE is not ported.)
func (p *ParseState) transformTargetList(targetlist *ast.NodeList, exprKind ParseExprKind) []*ast.TargetEntry {
	var pTarget []*ast.TargetEntry

	// Expand "something.*" in SELECT and RETURNING, but not UPDATE
	expandStar := exprKind != EXPR_KIND_UPDATE_SOURCE

	if targetlist == nil {
		return pTarget
	}
	for _, item := range targetlist.Items {
		res, ok := item.(*ast.ResTarget)
		if !ok {
			pgerror.Elogf("unrecognized node type: %s", nodeTypeName(item))
		}

		// Check for "something.*". Depending on the complexity of the
		// "something", the star could appear as the last field in
		// ColumnRef, or as the last indirection item in A_Indirection.
		if expandStar {
			switch val := res.Val.(type) {
			case *ast.ColumnRef:
				if _, star := llast(val.Fields).(*ast.A_Star); star {
					// It is something.*, expand into multiple items
					pTarget = append(pTarget, p.expandColumnRefStar(val, true)...)
					continue
				}
			case *ast.A_Indirection:
				if _, star := llast(val.Indirection).(*ast.A_Star); star {
					// It is something.*, expand into multiple items
					pTarget = append(pTarget, p.expandIndirectionStar(val, true, exprKind)...)
					continue
				}
			}
		}

		// Not "something.*", or we want to treat that as a plain whole-row
		// variable, so transform as a single expression
		pTarget = append(pTarget, p.transformTargetEntry(res.Val, nil, exprKind, res.Name, false))
	}

	return pTarget
}

// expandColumnRefStar transforms foo.* into a list of expressions or
// targetlist entries - parse_target.c:1120 (ExpandColumnRefStar). Not
// ported: expansion needs a range table. A star is a column reference, and
// is rejected as column references are.
func (p *ParseState) expandColumnRefStar(_ *ast.ColumnRef, _ bool) []*ast.TargetEntry {
	unsupported("ColumnRef expressions are not supported by the gateway evaluation engine")
	return nil
}

// expandIndirectionStar transforms foo.* into a list of expressions or
// targetlist entries - parse_target.c:1345 (ExpandIndirectionStar). Not
// ported: the indirection it expands is rejected as A_Indirection
// expressions are.
func (p *ParseState) expandIndirectionStar(_ *ast.A_Indirection, _ bool, _ ParseExprKind) []*ast.TargetEntry {
	unsupported("A_Indirection expressions are not supported by the gateway evaluation engine")
	return nil
}

// resolveTargetListUnknowns converts any unknown-type targetlist entries
// to type text - parse_target.c:288. We do this after we've exhausted all
// other ways of identifying the output column types of a query.
func (p *ParseState) resolveTargetListUnknowns(targetlist []*ast.TargetEntry) {
	for _, tle := range targetlist {
		restype := exprType(tle.Expr)
		if restype == pgoid.UNKNOWNOID {
			tle.Expr = expression(p.coerceType(tle.Expr, restype, pgoid.TEXTOID, -1,
				ast.COERCION_IMPLICIT, ast.COERCE_IMPLICIT_CAST, -1))
		}
	}
}

// FigureColname chooses the output column name for an unaliased target
// list expression - parse_target.c:1704. It inspects the raw (unanalyzed)
// expression. transformTargetEntry calls it after transforming that
// expression, as upstream does: analysis rewrites raw nodes in place only
// for the arguments of NamedArgExpr, NullTest and BooleanTest, and
// FigureColname reads none of those nodes.
func FigureColname(node ast.Node) string {
	name := ""
	figureColnameInternal(node, &name)
	if name != "" {
		return name
	}
	// default result if we can't guess anything
	return "?column?"
}

// figureColnameInternal returns how strongly it could name the node -
// parse_target.c:1743: 0 means no name, 1 a weak guess (a cast's type
// name, CASE) that a stronger one from an inner node overrides, 2 a
// definite name.
func figureColnameInternal(node ast.Node, name *string) int {
	strength := 0

	switch n := node.(type) {
	case nil:
		return strength
	case *ast.ParenExpr:
		// The Go grammar keeps parentheses as a node; upstream's drops them.
		return figureColnameInternal(n.Expr, name)
	case *ast.ColumnRef:
		// find last field name, if any, ignoring "*"
		if fname := lastStringField(n.Fields); fname != "" {
			*name = fname
			return 2
		}
	case *ast.A_Indirection:
		// find last field name, if any, ignoring "*" and subscripts
		if fname := lastStringField(n.Indirection); fname != "" {
			*name = fname
			return 2
		}
		return figureColnameInternal(n.Arg, name)
	case *ast.FuncCall:
		*name = lastString(n.Funcname)
		return 2
	case *ast.A_Expr:
		if n.Kind == ast.AEXPR_NULLIF {
			// make nullif() act like a regular function
			*name = "nullif"
			return 2
		}
	case *ast.TypeCast:
		strength = figureColnameInternal(n.Arg, name)
		if strength <= 1 {
			if n.TypeName != nil {
				*name = lastString(n.TypeName.Names)
				return 1
			}
		}
	case *ast.CollateClause:
		return figureColnameInternal(n.Arg, name)
	case *ast.GroupingFunc:
		// make GROUPING() act like a regular function
		*name = "grouping"
		return 2
	case *ast.MergeSupportFunc:
		// make MERGE_ACTION() act like a regular function
		*name = "merge_action"
		return 2
	case *ast.SubLink:
		switch n.SubLinkType {
		case ast.EXISTS_SUBLINK:
			*name = "exists"
			return 2
		case ast.ARRAY_SUBLINK:
			*name = "array"
			return 2
		case ast.EXPR_SUBLINK:
			// Get column name of the subquery's single target. Upstream reads
			// the first resname of the already transformed subquery; this
			// port sees the raw SelectStmt and reproduces what the transform
			// would have named it:
			//   - a set operation takes its names from the leftmost leaf
			//     (analyze.c transformSetOperationStmt);
			//   - a VALUES list is named column1, column2, ...
			//     (parse_relation.c addRangeTableEntryForValues);
			//   - a plain SELECT uses the target's alias, else its figured
			//     name, where the "?column?" fallback is still a name and so
			//     wins over an outer cast or CASE, as upstream's does.
			// Not reproduced: `*` and `t.*`, whose names come from the range
			// table (a table's columns need the catalog); they fall through
			// to the raw ColumnRef's figured name. The gateway never serves a
			// SubLink, so nothing a client sees depends on this.
			if sel, ok := n.Subselect.(*ast.SelectStmt); ok {
				for sel.Op != ast.SETOP_NONE && sel.Larg != nil {
					sel = sel.Larg
				}
				if sel.ValuesLists != nil && sel.ValuesLists.Len() > 0 {
					*name = "column1"
					return 2
				}
				if sel.TargetList != nil && sel.TargetList.Len() > 0 {
					if rt, ok := sel.TargetList.Items[0].(*ast.ResTarget); ok {
						if rt.Name != "" {
							*name = rt.Name
							return 2
						}
						*name = FigureColname(rt.Val)
						return 2
					}
				}
			}
		}
		// As with other operator-like nodes, these have no names
	case *ast.CaseExpr:
		strength = figureColnameInternal(n.Defresult, name)
		if strength <= 1 {
			*name = "case"
			return 1
		}
	case *ast.A_ArrayExpr, *ast.ArrayExpr:
		// make ARRAY[] act like a function
		*name = "array"
		return 2
	case *ast.RowExpr:
		// make ROW() act like a function
		*name = "row"
		return 2
	case *ast.CoalesceExpr:
		// make coalesce() act like a regular function
		*name = "coalesce"
		return 2
	case *ast.MinMaxExpr:
		// make greatest/least act like a regular function
		switch n.Op {
		case ast.IS_GREATEST:
			*name = "greatest"
			return 2
		case ast.IS_LEAST:
			*name = "least"
			return 2
		}
	case *ast.SQLValueFunction:
		// make these act like a function or variable
		switch n.Op {
		case ast.SVFOP_CURRENT_DATE:
			*name = "current_date"
			return 2
		case ast.SVFOP_CURRENT_TIME, ast.SVFOP_CURRENT_TIME_N:
			*name = "current_time"
			return 2
		case ast.SVFOP_CURRENT_TIMESTAMP, ast.SVFOP_CURRENT_TIMESTAMP_N:
			*name = "current_timestamp"
			return 2
		case ast.SVFOP_LOCALTIME, ast.SVFOP_LOCALTIME_N:
			*name = "localtime"
			return 2
		case ast.SVFOP_LOCALTIMESTAMP, ast.SVFOP_LOCALTIMESTAMP_N:
			*name = "localtimestamp"
			return 2
		case ast.SVFOP_CURRENT_ROLE:
			*name = "current_role"
			return 2
		case ast.SVFOP_CURRENT_USER:
			*name = "current_user"
			return 2
		case ast.SVFOP_USER:
			*name = "user"
			return 2
		case ast.SVFOP_SESSION_USER:
			*name = "session_user"
			return 2
		case ast.SVFOP_CURRENT_CATALOG:
			*name = "current_catalog"
			return 2
		case ast.SVFOP_CURRENT_SCHEMA:
			*name = "current_schema"
			return 2
		}
	case *ast.XmlExpr:
		// make SQL/XML functions act like a regular function
		switch n.Op {
		case ast.IS_XMLCONCAT:
			*name = "xmlconcat"
			return 2
		case ast.IS_XMLELEMENT:
			*name = "xmlelement"
			return 2
		case ast.IS_XMLFOREST:
			*name = "xmlforest"
			return 2
		case ast.IS_XMLPARSE:
			*name = "xmlparse"
			return 2
		case ast.IS_XMLPI:
			*name = "xmlpi"
			return 2
		case ast.IS_XMLROOT:
			*name = "xmlroot"
			return 2
		case ast.IS_XMLSERIALIZE:
			*name = "xmlserialize"
			return 2
		case ast.IS_DOCUMENT:
			// nothing
		}
	case *ast.XmlSerialize:
		// make XMLSERIALIZE act like a regular function
		*name = "xmlserialize"
		return 2
	case *ast.JsonParseExpr:
		// make JSON act like a regular function
		*name = "json"
		return 2
	case *ast.JsonScalarExpr:
		// make JSON_SCALAR act like a regular function
		*name = "json_scalar"
		return 2
	case *ast.JsonSerializeExpr:
		// make JSON_SERIALIZE act like a regular function
		*name = "json_serialize"
		return 2
	case *ast.JsonObjectConstructor:
		// make JSON_OBJECT act like a regular function
		*name = "json_object"
		return 2
	case *ast.JsonArrayConstructor, *ast.JsonArrayQueryConstructor:
		// make JSON_ARRAY act like a regular function
		*name = "json_array"
		return 2
	case *ast.JsonObjectAgg:
		// make JSON_OBJECTAGG act like a regular function
		*name = "json_objectagg"
		return 2
	case *ast.JsonArrayAgg:
		// make JSON_ARRAYAGG act like a regular function
		*name = "json_arrayagg"
		return 2
	case *ast.JsonFuncExpr:
		// make SQL/JSON functions act like a regular function
		switch n.Op {
		case ast.JSON_EXISTS_OP:
			*name = "json_exists"
			return 2
		case ast.JSON_QUERY_OP:
			*name = "json_query"
			return 2
		case ast.JSON_VALUE_OP:
			*name = "json_value"
			return 2
		}
		// JSON_TABLE_OP can't happen here.
	}

	return strength
}

// lastStringField returns the last String item of a name list, or "" when
// there is none (a bare "*" or subscripts only).
func lastStringField(fields *ast.NodeList) string {
	fname := ""
	if fields == nil {
		return fname
	}
	for _, i := range fields.Items {
		if s, ok := i.(*ast.String); ok {
			fname = s.SVal
		}
	}
	return fname
}

// lastString is llast(list) for a qualified name, "" for an empty list.
func lastString(names *ast.NodeList) string {
	if names == nil || names.Len() == 0 {
		return ""
	}
	if s, ok := names.Items[names.Len()-1].(*ast.String); ok {
		return s.SVal
	}
	return ""
}
