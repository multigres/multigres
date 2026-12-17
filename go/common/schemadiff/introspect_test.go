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
