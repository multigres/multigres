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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

func TestSetSearchPath(t *testing.T) {
	q := newFakeQuerier(fault{})
	restore, err := setSearchPath(t.Context(), q, "app")
	require.NoError(t, err)
	assert.Equal(t, "app", q.searchPath)
	require.NoError(t, restore())
	assert.Equal(t, `"$user", public`, q.searchPath)
}

func TestSetSearchPath_Fails(t *testing.T) {
	for _, tt := range []struct {
		name  string
		fault fault
		want  string
		// restored reports that a failure after the set restored the
		// search_path.
		restored bool
	}{
		{"reading it", fault{query: readSearchPathSQL, err: errFake}, "failed to read search_path", false},
		{"reading no row", fault{query: readSearchPathSQL}, "failed to read search_path", false},
		{"setting it", fault{query: setSearchPathSQL, err: errFake}, "failed to set search_path", false},
		{"setting it returns no row", fault{query: setSearchPathSQL}, "failed to set search_path", false},
		{"checking it", fault{query: readSearchPathSQL, at: 2, err: errFake}, "failed to check search_path", true},
		{"checking it returns no row", fault{query: readSearchPathSQL, at: 2}, "failed to check search_path", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			q := newFakeQuerier(tt.fault)
			restore, err := setSearchPath(t.Context(), q, "app")
			assert.Nil(t, restore)
			assert.ErrorContains(t, err, tt.want)
			assert.Equal(t, tt.restored, q.ran(restoreSearchPathSQL))
			assert.Equal(t, `"$user", public`, q.searchPath)
		})
	}

	t.Run("it does not hold", func(t *testing.T) {
		q := newFakeQuerier(fault{})
		q.noHold = true
		restore, err := setSearchPath(t.Context(), q, "app")
		assert.Nil(t, restore)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		assert.ErrorContains(t, err, "schemadiff must run inside a transaction")
		assert.True(t, q.ran(restoreSearchPathSQL))
	})
}

func TestIntrospect_SearchPath(t *testing.T) {
	t.Run("setting it fails", func(t *testing.T) {
		q := newFakeQuerier(fault{query: setSearchPathSQL, err: errFake})
		_, err := Introspect(t.Context(), q, "app")
		assert.ErrorContains(t, err, "failed to set search_path")
		assert.False(t, q.ran(selectSchemaSQL))
	})

	t.Run("restoring it fails", func(t *testing.T) {
		q := newFakeQuerier(fault{query: restoreSearchPathSQL, err: errFake})
		_, err := Introspect(t.Context(), q, "app")
		assert.ErrorContains(t, err, "failed to restore search_path")
	})
}

// schemaRows returns a fakeQuerier that answers selectSchemaSQL for schema s
// with rows.
func schemaRows(rows [][]string) *fakeQuerier {
	q := newFakeQuerier(fault{})
	q.schemas["s"] = [][][]string{rows}
	return q
}

// catalogRow returns a row of selectSchemaSQL: kind, table, ordinal and
// name, then v1..v6, the missing ones empty.
func catalogRow(kind, table, name string, v ...string) []string {
	return append([]string{kind, table, "0", name}, append(v, make([]string, 6-len(v))...)...)
}

// TestIntrospect_RowsOutOfOrder checks the rows Introspect refuses because
// they name an object that no earlier row created, which the sort of a single
// snapshot rules out.
func TestIntrospect_RowsOutOfOrder(t *testing.T) {
	for _, tt := range []struct {
		name string
		rows [][]string
		err  string
	}{
		{"attribute of an unknown type", [][]string{catalogRow(rowAttribute, "r", "a", "text")}, "schema s: attribute a of unknown type r"},
		{"use by an unknown type", [][]string{catalogRow(rowUse, "y:r", "y:other")}, "schema s: use by unknown y:r"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Introspect(t.Context(), schemaRows(tt.rows), "s")
			require.ErrorContains(t, err, tt.err)
			assert.Equal(t, mtrpcpb.Code_INTERNAL, mterrors.Code(err))
		})
	}
}

// TestIntrospect_TypeRows checks how Introspect reads the rows of a
// composite type, its attributes, and its uses.
func TestIntrospect_TypeRows(t *testing.T) {
	s, err := Introspect(t.Context(), schemaRows([][]string{
		catalogRow(rowTable, "t", "", "r", "u", "SELECT,INSERT,SELECT", "false", `["fillfactor=70","autovacuum_enabled=false","note=a=b\nc"]`),
		catalogRow(rowType, "pair", ""),
		catalogRow(rowType, "r", ""),
		catalogRow(rowAttribute, "pair", "a", "r"),
		catalogRow(rowAttribute, "r", "x", "text"),
		catalogRow(rowAttribute, "r", "y", `text COLLATE "C"`),
		catalogRow(rowUse, "t:t", "y:pair"),
		catalogRow(rowUse, "y:pair", "y:r"),
	}), "s")
	require.NoError(t, err)
	assert.Equal(t, map[string]*Type{
		"pair": {Name: "pair", Attributes: []*Attribute{{Name: "a", Type: "r"}}, Uses: []Use{{Kind: UseType, Name: "r"}}},
		"r":    {Name: "r", Attributes: []*Attribute{{Name: "x", Type: "text"}, {Name: "y", Type: `text COLLATE "C"`}}},
	}, s.Types)
	assert.True(t, s.Tables["t"].Unlogged)
	assert.Equal(t, []string{"INSERT", "SELECT"}, s.Tables["t"].PublicPrivileges)
	assert.Equal(t, map[string]string{"fillfactor": "70", "autovacuum_enabled": "false", "note": "a=b\nc"}, s.Tables["t"].Options)
	assert.Equal(t, []Use{{Kind: UseType, Name: "pair"}}, s.Tables["t"].Uses)
}

// TestIntrospect_TypeDependingOnAConstraint checks that a use of a constraint
// names its user by kind, a type as one.
func TestIntrospect_TypeDependingOnAConstraint(t *testing.T) {
	_, err := Introspect(t.Context(), schemaRows([][]string{
		catalogRow(rowType, "r", ""),
		catalogRow(rowUse, "y:r", "k:t_pkey", "t"),
	}), "s")
	require.ErrorContains(t, err, "type s.r depends on constraint t_pkey of table t")
	assert.Equal(t, mtrpcpb.Code_UNIMPLEMENTED, mterrors.Code(err))
}

// TestIntrospect_RefusesTypedTables checks that Introspect refuses a table
// created OF a composite type: appending an attribute to the type would take
// ALTER TYPE ... CASCADE and change the table's columns with it.
func TestIntrospect_RefusesTypedTables(t *testing.T) {
	_, err := Introspect(t.Context(), schemaRows([][]string{
		catalogRow(rowTable, "t", "", "r", "p", "", "true"),
	}), "s")
	require.ErrorContains(t, err, "table s.t is a typed table")
	assert.Equal(t, mtrpcpb.Code_UNIMPLEMENTED, mterrors.Code(err))
}

// TestIntrospect_TypeUsingARowType checks that a type's use of a table's or
// view's row type is recorded, so that Diff can refuse it.
func TestIntrospect_TypeUsingARowType(t *testing.T) {
	s, err := Introspect(t.Context(), schemaRows([][]string{
		catalogRow(rowTable, "t", "", "r", "p", "", "false"),
		catalogRow(rowType, "holder", ""),
		catalogRow(rowUse, "y:holder", "t:t"),
		catalogRow(rowUse, "y:holder", "v:v"),
	}), "s")
	require.NoError(t, err)
	assert.Equal(t, []Use{{Kind: UseTable, Name: "t"}, {Kind: UseView, Name: "v"}}, s.Types["holder"].Uses)
}
