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

package planner

import (
	"strings"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/shardingcatalog"
)

// The home tablegroup
//
// A database's home is the tablegroup that serves the statements no table
// places (shardingcatalog.Snapshot.Home). The planner places no statement by
// its tables yet, so every statement it routes goes to the home, with one
// exception: the catalog lives on the default tablegroup whatever the home is,
// so a statement that reads only the multigres schema goes there. Control
// statements (tablegroup and migration DDL, authentication) never reach the
// planner's routes: they go to the default tablegroup on their own paths.
//
// The home is read from the cached snapshot when a statement is planned, and a
// plan keeps the tablegroup it was planned on. A change of home advances
// plan_epoch, which the plan cache is keyed by (see PlanEpoch), so a cached
// plan never outlives the home it was planned on.

// CatalogSource gives the current sharding catalog snapshot of a database: the
// gateway's sharding catalog cache.
type CatalogSource interface {
	// Snapshot returns the database's current snapshot, or nil when none has
	// been fetched yet.
	Snapshot(database string) *shardingcatalog.Snapshot
}

// SetShardingCatalog sets the snapshots that name each database's home. Must
// be called before connections are accepted.
func (p *Planner) SetShardingCatalog(catalog CatalogSource) {
	p.catalog = catalog
}

// HomeTableGroup returns the home of database: the tablegroup a statement
// that names no table is sent to. It is the default tablegroup when the
// planner has no catalog (a single pooler) or no snapshot of database yet.
func (p *Planner) HomeTableGroup(database string) string {
	if p.catalog == nil {
		return p.defaultTableGroup
	}
	snap := p.catalog.Snapshot(database)
	if snap == nil {
		return p.defaultTableGroup
	}
	return snap.Home().Name()
}

// PlanEpoch returns the plan_epoch of database's snapshot, 0 when there is
// none. A plan cached under one epoch is not served under another. Read it
// before planning: the snapshot only moves forward, so a plan is never cached
// under an epoch newer than the snapshot it was planned on.
func (p *Planner) PlanEpoch(database string) int64 {
	if p.catalog == nil {
		return 0
	}
	snap := p.catalog.Snapshot(database)
	if snap == nil {
		return 0
	}
	return snap.PlanEpoch()
}

// onTableGroup returns the planner that plans on tableGroup: p itself when it
// already does, otherwise a copy. The copy shares everything else.
func (p *Planner) onTableGroup(tableGroup string) *Planner {
	if tableGroup == p.defaultTableGroup {
		return p
	}
	cp := *p
	cp.defaultTableGroup = tableGroup
	return &cp
}

// planningTableGroup returns the tablegroup stmt is planned on in database:
// the default tablegroup for a statement that reads only the catalog,
// otherwise the home.
func (p *Planner) planningTableGroup(stmt ast.Stmt, database string) string {
	if readsOnlyCatalog(stmt) {
		return constants.DefaultTableGroup
	}
	return p.HomeTableGroup(database)
}

// readsOnlyCatalog reports whether stmt names at least one table and every
// table it names is in the multigres schema, which holds the catalog.
func readsOnlyCatalog(stmt ast.Stmt) bool {
	tables := ast.ExtractTablesUsed(stmt)
	if len(tables) == 0 {
		return false
	}
	for _, t := range tables {
		if !strings.HasPrefix(t, constants.MultigresSchema+".") {
			return false
		}
	}
	return true
}
