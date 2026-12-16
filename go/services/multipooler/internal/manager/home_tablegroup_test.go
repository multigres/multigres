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

package manager

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

func TestReadHome(t *testing.T) {
	tx := &fakeRoutingTx{results: map[string]*sqltypes.Result{}}
	h, err := readHome(context.Background(), tx)
	require.NoError(t, err)
	assert.True(t, h.isDefault())
	assert.Equal(t, "default", h.name)

	tx.results[selectHomeSQL] = homeResult(2, "v2")
	h, err = readHome(context.Background(), tx)
	require.NoError(t, err)
	assert.False(t, h.isDefault())
	assert.Equal(t, homeTableGroup{id: 2, name: "v2", defaultID: 1}, h)
}

func TestWriteHome(t *testing.T) {
	// The update returns a row only when it changed the home.
	tx := &fakeRoutingTx{results: map[string]*sqltypes.Result{
		setHomeSQL: mock.MakeQueryResult([]string{"?column?"}, [][]any{{1}}),
	}}
	change, err := writeHome(context.Background(), tx, 2)
	require.NoError(t, err)
	assert.Equal(t, catalogInvalidatesPlans, change, "a new home changes how every cached plan routes")
	assert.Equal(t, []fakeRoutingCall{{sql: setHomeSQL, args: []any{int64(2)}}}, tx.writes())

	tx = &fakeRoutingTx{results: map[string]*sqltypes.Result{}}
	change, err = writeHome(context.Background(), tx, 2)
	require.NoError(t, err)
	assert.Equal(t, catalogNoSnapshotChange, change, "the home already was the tablegroup")
}
