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

package schemadiff

import (
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser"
	"github.com/multigres/multigres/go/common/parser/ast"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// Requalify returns the statements of script, a SQL script, each with every
// name qualified with schema from qualified with schema to instead: the names
// of tables, views, indexes and sequences (as in CREATE TABLE, REFERENCES,
// CREATE INDEX ... ON, FROM, or a column reference table.column), of
// functions (as called, created, named by GRANT or REVOKE, or as a SUPPORT
// function or TABLESAMPLE method), of types, of collations, of operator
// classes, and of operators (OPERATOR(schema.op), in an expression, ORDER BY
// ... USING or an exclusion constraint). It parses and deparses the script, so each
// statement is equivalent to its source, not a copy of its text, and the
// script's comments are dropped.
//
// It is how declared DDL for one schema is run into a scratch schema to be
// introspected. A name inside a string literal keeps from, which includes the
// body of a function written as a string (LANGUAGE plpgsql, or LANGUAGE sql
// with AS): that body is the same text in both schemas, as Introspect reads
// it. A BEGIN ATOMIC body is parsed, so its names are requalified.
//
// It takes only the statements whose every name it rewrites: CREATE TABLE,
// CREATE INDEX, CREATE VIEW, CREATE FUNCTION or PROCEDURE, CREATE TYPE ... AS
// (...) of a composite type, ALTER TABLE whose every action is ADD
// CONSTRAINT, and GRANT or REVOKE on tables, sequences, functions and
// procedures. Any other statement fails, rather than keep a name in from that
// it does not know about, such as that of another CREATE TYPE or the function
// a CREATE TRIGGER executes.
//
// ALTER TABLE ... ADD CONSTRAINT is how a script declares what CREATE TABLE
// cannot: a NOT VALID constraint, and a foreign key to a table the script
// creates after the one that holds the key.
func Requalify(script, from, to string) ([]string, error) {
	stmts, err := parser.ParseSQL(script)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to parse the script to requalify")
	}
	out := make([]string, 0, len(stmts))
	for _, stmt := range stmts {
		if !requalifies(stmt) {
			return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
				"requalify does not support %s statements", stmt.StatementType())
		}
		node := ast.Rewrite(stmt, func(c *ast.Cursor) bool {
			switch n := c.Node().(type) {
			case *ast.RangeVar:
				if n.SchemaName == from {
					n.SchemaName = to
				}
			case *ast.ColumnRef:
				// schema.table.column, or catalog.schema.table.column; a
				// shorter reference has no schema.
				if f := n.Fields; f != nil && len(f.Items) >= 3 {
					requalifyPart(f.Items[len(f.Items)-3], from, to)
				}
			case *ast.FuncCall:
				requalifyName(n.Funcname, from, to)
			case *ast.TypeName:
				requalifyName(n.Names, from, to)
			case *ast.ObjectWithArgs:
				requalifyName(n.Objname, from, to)
			case *ast.CreateFunctionStmt:
				requalifyName(n.FuncName, from, to)
				if n.Options != nil {
					for _, o := range n.Options.Items {
						if d, ok := o.(*ast.DefElem); ok && d.Defname == "support" {
							name, _ := d.Arg.(*ast.NodeList)
							requalifyName(name, from, to)
						}
					}
				}
			case *ast.CollateClause:
				requalifyName(n.Collname, from, to)
			case *ast.IndexElem:
				requalifyName(n.Collation, from, to)
				requalifyName(n.Opclass, from, to)
			case *ast.PartitionElem:
				requalifyName(n.Collation, from, to)
				requalifyName(n.Opclass, from, to)
			case *ast.A_Expr:
				requalifyName(n.Name, from, to)
			case *ast.SubLink:
				requalifyName(n.OperName, from, to)
			case *ast.SortBy:
				requalifyName(n.UseOp, from, to)
			case *ast.RangeTableSample:
				requalifyName(n.Method, from, to)
			case *ast.Constraint:
				// An exclusion is a list of an index element and an
				// operator name.
				if n.Exclusions != nil {
					for _, e := range n.Exclusions.Items {
						if pair, ok := e.(*ast.NodeList); ok && len(pair.Items) == 2 {
							op, _ := pair.Items[1].(*ast.NodeList)
							requalifyName(op, from, to)
						}
					}
				}
			}
			return true
		}, nil)
		out = append(out, node.SqlString())
	}
	return out, nil
}

// requalifies reports whether Requalify rewrites every name of stmt.
func requalifies(stmt ast.Stmt) bool {
	switch n := stmt.(type) {
	case *ast.CreateStmt, *ast.IndexStmt, *ast.ViewStmt, *ast.CreateFunctionStmt, *ast.CompositeTypeStmt:
		return true
	case *ast.AlterTableStmt:
		// A constraint's names are those of a CREATE TABLE's. Another
		// action can carry a name of another kind, such as SET SCHEMA.
		if n.Objtype != ast.OBJECT_TABLE || n.Cmds == nil || len(n.Cmds.Items) == 0 {
			return false
		}
		for _, item := range n.Cmds.Items {
			cmd, ok := item.(*ast.AlterTableCmd)
			if !ok || cmd.Subtype != ast.AT_AddConstraint {
				return false
			}
			if _, ok := cmd.Def.(*ast.Constraint); !ok {
				return false
			}
		}
		return true
	case *ast.GrantStmt:
		// Objects are RangeVars or ObjectWithArgs for these; for a schema, a
		// type or ALL ... IN SCHEMA they are bare names.
		switch n.Objtype {
		case ast.OBJECT_TABLE, ast.OBJECT_SEQUENCE, ast.OBJECT_FUNCTION, ast.OBJECT_PROCEDURE, ast.OBJECT_ROUTINE:
			return n.Targtype == ast.ACL_TARGET_OBJECT
		}
	}
	return false
}

// requalifyName changes the schema of name, a qualified name as a list of
// strings (schema.object or catalog.schema.object), from from to to. A name
// of one part has no schema.
func requalifyName(name *ast.NodeList, from, to string) {
	if name == nil || len(name.Items) < 2 {
		return
	}
	requalifyPart(name.Items[len(name.Items)-2], from, to)
}

// requalifyPart changes part, the schema part of a qualified name, from from
// to to.
func requalifyPart(part ast.Node, from, to string) {
	if s, ok := part.(*ast.String); ok && s.SVal == from {
		s.SVal = to
	}
}
