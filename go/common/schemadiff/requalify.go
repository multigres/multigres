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
)

// Requalify returns the statements of script, a SQL script, each with every
// name qualified with schema from qualified with schema to instead: the names
// of tables, views, indexes and sequences (as in CREATE TABLE, REFERENCES,
// CREATE INDEX ... ON, FROM), of functions (as called, created, or named by
// GRANT or REVOKE), and of types. It parses and deparses the script, so each
// statement is equivalent to its source, not a copy of its text, and the
// script's comments are dropped.
//
// It is how declared DDL for one schema is run into a scratch schema to be
// introspected. A name inside a string literal keeps from, which includes the
// body of a function written as a string (LANGUAGE plpgsql, or LANGUAGE sql
// with AS): that body is the same text in both schemas, as Introspect reads
// it. A BEGIN ATOMIC body is parsed, so its names are requalified.
func Requalify(script, from, to string) ([]string, error) {
	stmts, err := parser.ParseSQL(script)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to parse the script to requalify")
	}
	out := make([]string, 0, len(stmts))
	for _, stmt := range stmts {
		node := ast.Rewrite(stmt, func(c *ast.Cursor) bool {
			switch n := c.Node().(type) {
			case *ast.RangeVar:
				if n.SchemaName == from {
					n.SchemaName = to
				}
			case *ast.FuncCall:
				requalifyName(n.Funcname, from, to)
			case *ast.TypeName:
				requalifyName(n.Names, from, to)
			case *ast.ObjectWithArgs:
				requalifyName(n.Objname, from, to)
			case *ast.CreateFunctionStmt:
				requalifyName(n.FuncName, from, to)
			}
			return true
		}, nil)
		out = append(out, node.SqlString())
	}
	return out, nil
}

// requalifyName changes the schema of name, a qualified name as a list of
// strings, from from to to. A name of one part has no schema.
func requalifyName(name *ast.NodeList, from, to string) {
	if name == nil || len(name.Items) < 2 {
		return
	}
	if s, ok := name.Items[0].(*ast.String); ok && s.SVal == from {
		s.SVal = to
	}
}
