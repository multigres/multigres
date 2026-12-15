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

package handler

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCatalogTransactionState(t *testing.T) {
	state := NewMultigatewayConnectionState()
	assert.Empty(t, state.CatalogTransactionID())
	assert.Empty(t, state.PendingShardedTables())
	assert.Empty(t, state.ClearCatalogTransaction(), "nothing to clear")

	state.SetCatalogTransactionID("tx-1")
	shards := []string{"0-80", "80-inf"}
	state.RecordShardedTableCreated("public", "orders", "commerce", shards)
	state.RecordShardedTableCreated("public", "items", "commerce", shards)
	shards[0] = "changed"
	assert.Equal(t, "tx-1", state.CatalogTransactionID())
	assert.Equal(t, []PendingShardedTable{
		{Schema: "public", Name: "orders", TableGroup: "commerce", Shards: []string{"0-80", "80-inf"}},
		{Schema: "public", Name: "items", TableGroup: "commerce", Shards: []string{"0-80", "80-inf"}},
	}, state.PendingShardedTables(), "in the order touched, and not aliasing the caller's slice")

	// The latest change to a table replaces the earlier one, in place.
	state.RecordShardedTableDropped("public", "orders")
	state.RecordShardedTableDropped("crm", "orders")
	assert.Equal(t, []PendingShardedTable{
		{Schema: "public", Name: "orders", Dropped: true},
		{Schema: "public", Name: "items", TableGroup: "commerce", Shards: []string{"0-80", "80-inf"}},
		{Schema: "crm", Name: "orders", Dropped: true},
	}, state.PendingShardedTables())
	state.RecordShardedTableCreated("public", "orders", "customer", []string{"0-inf"})
	assert.Equal(t, PendingShardedTable{Schema: "public", Name: "orders", TableGroup: "customer", Shards: []string{"0-inf"}},
		state.PendingShardedTables()[0], "dropped and created again reads as created")

	// What is returned is a copy.
	got := state.PendingShardedTables()
	got[0].Name = "mutated"
	assert.Equal(t, "orders", state.PendingShardedTables()[0].Name)

	assert.Equal(t, "tx-1", state.ClearCatalogTransaction())
	assert.Empty(t, state.CatalogTransactionID())
	assert.Empty(t, state.PendingShardedTables())
}

func TestHasActiveSavepoint(t *testing.T) {
	state := NewMultigatewayConnectionState()
	assert.False(t, state.HasActiveSavepoint(), "outside a transaction")
	state.BeginTransaction()
	assert.False(t, state.HasActiveSavepoint(), "the BEGIN-level frame is not a savepoint")
	state.PushSavepoint("s1")
	assert.True(t, state.HasActiveSavepoint())
	state.ReleaseSavepoint("s1")
	assert.False(t, state.HasActiveSavepoint())
	state.PushSavepoint("s2")
	state.CommitTransaction()
	assert.False(t, state.HasActiveSavepoint())
}
