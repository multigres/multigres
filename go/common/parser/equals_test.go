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

package parser

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/parser/datum"
)

// locationFields names the ast.ParseLoc fields. ParseLoc is an alias of int, so
// reflection cannot tell these fields apart from other ints by type.
var locationFields = map[string]bool{"Loc": true, "StmtLocation": true, "StmtLen": true, "NameLocation": true}

// normalizeForEquals returns a copy of n with every field that EqualsNode
// ignores reset: source positions, CoercionForm fields, and the value of a NULL
// Const or A_Const. reflect.DeepEqual over normalized trees is then an
// independent oracle for EqualsNode.
func normalizeForEquals(n ast.Node) ast.Node {
	n = ast.CloneNode(n)
	zeroEqualIgnored(reflect.ValueOf(n))
	return n
}

func zeroEqualIgnored(v reflect.Value) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			zeroEqualIgnored(v.Elem())
		}
	case reflect.Slice:
		for i := range v.Len() {
			zeroEqualIgnored(v.Index(i))
		}
	case reflect.Struct:
		if v.CanAddr() {
			switch c := v.Addr().Interface().(type) {
			case *ast.Const:
				if c.Constisnull {
					c.Constvalue = ast.Datum{}
				}
			case *ast.A_Const:
				if c.Isnull {
					c.Val = nil
				}
			}
		}
		for i := range v.NumField() {
			f := v.Type().Field(i)
			if !f.IsExported() {
				continue
			}
			fv := v.Field(i)
			if f.Type == reflect.TypeFor[ast.CoercionForm]() || (locationFields[f.Name] && f.Type.Kind() == reflect.Int) {
				if fv.CanSet() {
					fv.SetZero()
				}
				continue
			}
			zeroEqualIgnored(fv)
		}
	}
}

// TestEqualsNodeMatchesDeepEqual checks the generated ast.EqualsNode against
// reflect.DeepEqual of normalized trees over the parser corpora. Every query is
// parsed twice, so equality is decided over two independently built trees
// rather than one pointer compared with itself. Each statement is also compared
// with the statement of the previous case, which in these files is usually a
// close variant, so the unequal branch is exercised too.
func TestEqualsNodeMatchesDeepEqual(t *testing.T) {
	files := []string{
		"select_cases.json",
		"misc_cases.json",
		"ddl_cases.json",
		"dml_cases.json",
		"set_cases.json",
		"sharding_cases.json",
	}
	for _, file := range files {
		t.Run(file, func(t *testing.T) {
			var prev ast.Stmt
			for _, tcase := range readJSONTests(file) {
				if tcase.Query == "" {
					continue
				}
				first, err := ParseSQL(tcase.Query)
				if err != nil {
					continue
				}
				second, err := ParseSQL(tcase.Query)
				require.NoError(t, err)
				require.Len(t, second, len(first))

				for i, stmt := range first {
					assert.Truef(t, ast.EqualsNode(stmt, second[i]),
						"two parses of the same query are not equal\nquery: %s", tcase.Query)
					assert.Truef(t, ast.EqualsNode(stmt, ast.CloneNode(stmt)),
						"a statement is not equal to its clone\nquery: %s", tcase.Query)
					assert.Truef(t, ast.EqualsNode(stmt, normalizeForEquals(stmt)),
						"a statement is not equal to its normalized copy\nquery: %s", tcase.Query)

					if prev != nil {
						assert.Equalf(t, reflect.DeepEqual(normalizeForEquals(prev), normalizeForEquals(stmt)), ast.EqualsNode(prev, stmt),
							"EqualsNode disagrees with reflect.DeepEqual\nprevious: %s\nquery:    %s",
							prev.SqlString(), tcase.Query)
					}
					prev = stmt
				}
			}
		})
	}
}

// TestEqualsNodeDetectsChanges checks that a change anywhere in the tree,
// including a nested list element, makes trees unequal.
func TestEqualsNodeDetectsChanges(t *testing.T) {
	parseOne := func(sql string) ast.Stmt {
		stmts, err := ParseSQL(sql)
		require.NoError(t, err)
		require.Len(t, stmts, 1)
		return stmts[0]
	}

	base := parseOne("CREATE TABLE t (a int PRIMARY KEY, b text NOT NULL DEFAULT 'x')")

	tests := []struct {
		name  string
		other ast.Stmt
	}{
		{"different column name", parseOne("CREATE TABLE t (a int PRIMARY KEY, c text NOT NULL DEFAULT 'x')")},
		{"different column type", parseOne("CREATE TABLE t (a bigint PRIMARY KEY, b text NOT NULL DEFAULT 'x')")},
		{"different default", parseOne("CREATE TABLE t (a int PRIMARY KEY, b text NOT NULL DEFAULT 'y')")},
		{"missing constraint", parseOne("CREATE TABLE t (a int PRIMARY KEY, b text DEFAULT 'x')")},
		{"extra column", parseOne("CREATE TABLE t (a int PRIMARY KEY, b text NOT NULL DEFAULT 'x', c int)")},
		{"different statement type", parseOne("DROP TABLE t")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.False(t, ast.EqualsNode(base, tt.other))
			assert.False(t, ast.EqualsNode(tt.other, base))
		})
	}

	t.Run("nil handling", func(t *testing.T) {
		assert.True(t, ast.EqualsNode(nil, nil))
		assert.False(t, ast.EqualsNode(base, nil))
		assert.False(t, ast.EqualsNode(nil, base))
	})
}

// TestEqualsNodeIgnoresFields checks the fields PostgreSQL's equal() ignores:
// source positions, CoercionForm fields, and the value of a NULL constant.
func TestEqualsNodeIgnoresFields(t *testing.T) {
	parseOne := func(sql string) ast.Stmt {
		stmts, err := ParseSQL(sql)
		require.NoError(t, err)
		require.Len(t, stmts, 1)
		return stmts[0]
	}

	t.Run("source positions", func(t *testing.T) {
		a := parseOne("SELECT f(1)")
		b := ast.CloneNode(a).(*ast.SelectStmt)
		b.Loc = 7
		rt := b.TargetList.Items[0].(*ast.ResTarget)
		rt.Loc = 9
		rt.Val.(*ast.FuncCall).Loc = 11
		require.False(t, reflect.DeepEqual(a, b))
		assert.True(t, ast.EqualsNode(a, b))
	})

	t.Run("CoercionForm", func(t *testing.T) {
		a := parseOne("SELECT f(1)")
		b := ast.CloneNode(a).(*ast.SelectStmt)
		fc := b.TargetList.Items[0].(*ast.ResTarget).Val.(*ast.FuncCall)
		fc.Funcformat = ast.COERCE_EXPLICIT_CAST
		assert.True(t, ast.EqualsNode(a, b))
	})

	t.Run("NULL Const ignores its value", func(t *testing.T) {
		a := ast.NewConst(ast.INT4OID, datum.Int32GetDatum(1), true)
		b := ast.NewConst(ast.INT4OID, datum.Int32GetDatum(2), true)
		assert.True(t, ast.EqualsNode(a, b))

		b.Consttype = ast.INT8OID
		assert.False(t, ast.EqualsNode(a, b), "the type still has to match")

		a.Constisnull, b.Constisnull = false, false
		b.Consttype = ast.INT4OID
		assert.False(t, ast.EqualsNode(a, b), "a non-NULL value is compared")
	})

	t.Run("NULL A_Const ignores its value", func(t *testing.T) {
		a := ast.NewA_ConstNull(0)
		b := ast.NewA_ConstNull(0)
		b.Val = ast.NewInteger(1)
		assert.True(t, ast.EqualsNode(a, b))

		a.Isnull, b.Isnull = false, false
		assert.False(t, ast.EqualsNode(a, b), "a non-NULL value is compared")
	})
}
