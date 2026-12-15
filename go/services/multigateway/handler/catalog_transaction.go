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

import "slices"

// A sharded CREATE TABLE or DROP TABLE writes the sharding catalog in a
// transaction the catalog primary holds open until the client's transaction
// ends (see the multipooler's catalog_transaction.go). The session keeps the
// id of that transaction, to send the later writes and the conclusion to, and
// what the transaction has done to which tables: the gateway's catalog
// snapshot shows committed state only, so a later statement of the same
// transaction has to ask here whether a table it names was created or dropped
// earlier in it.

// PendingShardedTable is what the session's open transaction has done to one
// sharded table.
type PendingShardedTable struct {
	Schema string
	Name   string
	// Dropped is true when the transaction dropped the table, and false when
	// it created it. A table dropped and created again reads as created.
	Dropped bool
	// TableGroup and Shards are where a created table lives. Unset for a
	// dropped one.
	TableGroup string
	Shards     []string
}

// catalogTransaction is the open catalog transaction of a session. The zero
// value is none.
type catalogTransaction struct {
	id     string
	tables []PendingShardedTable
}

// CatalogTransactionID returns the id of the catalog transaction the
// session's transaction holds open on the catalog primary, or "" when it
// holds none.
func (m *MultigatewayConnectionState) CatalogTransactionID() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.catalogTx.id
}

// SetCatalogTransactionID records the catalog transaction the session's
// transaction opened.
func (m *MultigatewayConnectionState) SetCatalogTransactionID(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.catalogTx.id = id
}

// ClearCatalogTransaction forgets the catalog transaction and what it did,
// once it has been committed or rolled back, and returns its id.
func (m *MultigatewayConnectionState) ClearCatalogTransaction() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.catalogTx.id
	m.catalogTx = catalogTransaction{}
	return id
}

// RecordShardedTableCreated notes that the open transaction created the
// sharded table schema.name on shards of tableGroup.
func (m *MultigatewayConnectionState) RecordShardedTableCreated(schema, name, tableGroup string, shards []string) {
	m.recordPendingShardedTable(PendingShardedTable{
		Schema: schema, Name: name, TableGroup: tableGroup, Shards: slices.Clone(shards),
	})
}

// RecordShardedTableDropped notes that the open transaction dropped the
// sharded table schema.name.
func (m *MultigatewayConnectionState) RecordShardedTableDropped(schema, name string) {
	m.recordPendingShardedTable(PendingShardedTable{Schema: schema, Name: name, Dropped: true})
}

func (m *MultigatewayConnectionState) recordPendingShardedTable(t PendingShardedTable) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.catalogTx.tables {
		if m.catalogTx.tables[i].Schema == t.Schema && m.catalogTx.tables[i].Name == t.Name {
			m.catalogTx.tables[i] = t
			return
		}
	}
	m.catalogTx.tables = append(m.catalogTx.tables, t)
}

// PendingShardedTables returns what the open transaction has done to sharded
// tables, in the order it first touched each. Empty outside such a
// transaction.
func (m *MultigatewayConnectionState) PendingShardedTables() []PendingShardedTable {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.catalogTx.tables)
}
