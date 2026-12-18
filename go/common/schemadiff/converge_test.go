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

// convergeScript declares one table, t, in schema app, and createT is the
// statement Diff creates it with.
const (
	convergeScript = "CREATE TABLE app.t ()"
	createT        = "CREATE TABLE t (\n\n)"
)

// The fake answers every query of these tests: the real ones, against
// PostgreSQL, are in go/test/endtoend/schemadiff.

func TestIntrospectDeclared_Fails(t *testing.T) {
	for _, tt := range []struct {
		name   string
		script string
		fault  fault
		want   string
		// rolledBack reports that the savepoint was rolled back to.
		rolledBack bool
	}{
		{"the script does not requalify", "CREATE TYPE app.e AS ENUM ('x')", fault{}, "", false},
		{"the savepoint", convergeScript, fault{query: "SAVEPOINT " + declaredSavepoint, err: errFake}, "failed to set a savepoint for the declared schema", false},
		{"the scratch schema", convergeScript, fault{query: "CREATE SCHEMA", err: errFake}, "failed to create schema scratch for the declared schema", true},
		{"a statement", convergeScript, fault{query: "CREATE TABLE", err: errFake}, "failed to run statement 1 of the declared schema", true},
		{"the introspection", convergeScript, fault{query: readSearchPathSQL, err: errFake}, "failed to read search_path", true},
		{"the rollback", convergeScript, fault{query: "ROLLBACK TO SAVEPOINT", err: errFake}, "failed to roll back the declared schema", true},
		{"the release", convergeScript, fault{query: "RELEASE SAVEPOINT", err: errFake}, "failed to roll back the declared schema", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			q := newFakeQuerier(tt.fault)
			_, err := IntrospectDeclared(t.Context(), q, tt.script, "app", "scratch")
			require.Error(t, err)
			assert.ErrorContains(t, err, tt.want)
			assert.Equal(t, tt.rolledBack, q.ran("ROLLBACK TO SAVEPOINT "+declaredSavepoint))
		})
	}
}

func TestIntrospectDeclared(t *testing.T) {
	q := newFakeQuerier(fault{})
	q.schemas["scratch"] = [][][]string{{tableRow("t")}}
	declared, err := IntrospectDeclared(t.Context(), q, convergeScript, "app", "scratch")
	require.NoError(t, err)
	assert.Contains(t, declared.Tables, "t")
	assert.True(t, q.ran(`CREATE TABLE scratch.t`), "the script runs requalified into scratch: %q", q.queries)
	assert.True(t, q.ran("RELEASE SAVEPOINT "+declaredSavepoint))
}

func TestConverge(t *testing.T) {
	t.Run("nothing to change", func(t *testing.T) {
		q := newFakeQuerier(fault{})
		q.schemas["scratch"] = [][][]string{{tableRow("t")}}
		q.schemas["app"] = [][][]string{{tableRow("t")}}
		changes, err := Converge(t.Context(), q, "app", convergeScript, "scratch")
		require.NoError(t, err)
		assert.Empty(t, changes)
		assert.False(t, q.ran(createT), "nothing applied")
	})

	t.Run("applies the diff", func(t *testing.T) {
		q := newFakeQuerier(fault{})
		q.schemas["scratch"] = [][][]string{{tableRow("t")}}
		// Before the diff applies, app has nothing; after, it has t.
		q.schemas["app"] = [][][]string{{}, {tableRow("t")}}
		changes, err := Converge(t.Context(), q, "app", convergeScript, "scratch")
		require.NoError(t, err)
		require.Len(t, changes, 1)
		assert.Equal(t, createT, changes[0].SQL)
		assert.True(t, q.ran(createT))
		assert.Equal(t, `"$user", public`, q.searchPath, "the search_path is set back")
	})

	t.Run("the schema does not match after the diff", func(t *testing.T) {
		q := newFakeQuerier(fault{})
		q.schemas["scratch"] = [][][]string{{tableRow("t")}}
		// app still lacks t after the diff applies.
		changes, err := Converge(t.Context(), q, "app", convergeScript, "scratch")
		require.Error(t, err)
		assert.Nil(t, changes)
		assert.Equal(t, mtrpcpb.Code_INTERNAL, mterrors.Code(err))
		assert.ErrorContains(t, err, "schema app does not match its declaration after the diff was applied; 1 statements remain, the first: "+createT)
	})

	for _, tt := range []struct {
		name  string
		fault fault
		// declared is the declaration's rows, when not just table t.
		declared [][]string
		want     string
	}{
		{name: "the declaration", fault: fault{query: "CREATE SCHEMA", err: errFake}, want: "failed to create schema scratch"},
		{name: "the live schema", fault: fault{query: selectSchemaSQL, at: 2, err: errFake}, want: "failed to read schema app"},
		{
			name:     "the diff",
			declared: [][]string{tableRow("t"), serialColumnRow("t", "id")},
			want:     "column t.id is a serial column whose default nextval('ids'::regclass)",
		},
		{name: "applying the diff", fault: fault{query: createT, err: errFake}, want: "failed to apply a change to t"},
		{name: "the introspection after the diff", fault: fault{query: selectSchemaSQL, at: 3, err: errFake}, want: "failed to read schema app"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			q := newFakeQuerier(tt.fault)
			declared := tt.declared
			if declared == nil {
				declared = [][]string{tableRow("t")}
			}
			q.schemas["scratch"] = [][][]string{declared}
			changes, err := Converge(t.Context(), q, "app", convergeScript, "scratch")
			assert.Nil(t, changes)
			assert.ErrorContains(t, err, tt.want)
		})
	}
}

func TestApply(t *testing.T) {
	changes := []Change{{Object: "t", SQL: "CREATE TABLE t ()"}}
	for _, tt := range []struct {
		name  string
		fault fault
		want  string
		// ran reports that the change was run.
		ran bool
	}{
		{"setting the search_path", fault{query: readSearchPathSQL, err: errFake}, "failed to read search_path", false},
		{"a change", fault{query: "CREATE TABLE", err: errFake}, "failed to apply a change to t", true},
		{"restoring the search_path", fault{query: restoreSearchPathSQL, err: errFake}, "failed to restore search_path", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			q := newFakeQuerier(tt.fault)
			err := apply(t.Context(), q, "app", changes)
			assert.ErrorContains(t, err, tt.want)
			assert.Equal(t, tt.ran, q.ran("CREATE TABLE t ()"))
		})
	}
}
