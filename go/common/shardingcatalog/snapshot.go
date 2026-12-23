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

// Package shardingcatalog is the read model of a database's sharding catalog:
// a validated, indexed, immutable view of a shardingcatalogpb.Snapshot, which
// the catalog shard's primary produces and every gateway caches.
//
// A Snapshot is built once by New and never changes afterward, so any number
// of goroutines may read it without locking. Everything it returns, including
// slices and protos, is shared and must not be modified.
package shardingcatalog

import (
	"bytes"
	"cmp"
	"slices"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
)

// Snapshot is a validated sharding catalog of one database.
type Snapshot struct {
	routingVersion int64
	planEpoch      int64

	// tableGroups is every tablegroup, ordered by id.
	tableGroups       []*TableGroup
	tableGroupsByID   map[int64]*TableGroup
	tableGroupsByName map[string]*TableGroup
	tables            map[tableName]*Table
	// tablesByName is every table by its unqualified name, each list ordered
	// by table id.
	tablesByName map[string][]*Table
	// tableSchemas is the schemas that hold at least one table.
	tableSchemas map[string]struct{}
	// home is the home tablegroup (see Home), and catalog the tablegroup
	// that hosts the catalog itself, which is the default one.
	home, catalog *TableGroup
	// singleDestination is whether every table is served by the home
	// tablegroup (see SingleDestination).
	singleDestination bool
	// fences is every admission fence, ordered by id.
	fences     []*Fence
	fencesByID map[int64]*Fence
	// operations is every unfinished import, ordered by operation id.
	operations []*Operation
}

// tableName keys Snapshot.tables. It is unexported on purpose: callers look a
// table up with Table(schema, name), so nothing outside the package needs the
// type, and exporting it would commit the package to a second qualified-name
// type next to the one the planner gets from the parser. Export it (or use the
// parser's) once a caller needs to pass a qualified name around as one value.
type tableName struct {
	schema, name string
}

// TableGroup is a tablegroup and its shards.
type TableGroup struct {
	id    int64
	name  string
	state shardingcatalogpb.TableGroupState
	// shards is every shard of the tablegroup, in any state, ordered by id.
	shards []*Shard
	// activeShards is the active shards in range order. When there are any,
	// they cover the whole keyspace without gaps or overlaps.
	activeShards []*Shard
	// fence is the fence on the whole tablegroup, nil when there is none.
	fence *Fence
}

// Shard is one key range of a tablegroup.
type Shard struct {
	id         int64
	tableGroup *TableGroup
	name       string
	keyRange   *clustermetadatapb.KeyRange
	state      shardingcatalogpb.ShardState
	// fence is the fence on the shard, nil when there is none.
	fence *Fence
}

// Table is a table placed in a tablegroup.
type Table struct {
	id         int64
	schema     string
	name       string
	tableGroup *TableGroup
	// primaryKey is the active primary shard key, nil when there is none.
	primaryKey *ShardKey
}

// ShardIndex is a named way to compute a routing identifier.
type ShardIndex struct {
	id     int64
	name   string
	typ    string
	params string
	state  shardingcatalogpb.ShardIndexState
}

// ShardKey binds a table's columns to a shard index.
type ShardKey struct {
	id         int64
	name       string
	role       shardingcatalogpb.ShardKeyRole
	state      shardingcatalogpb.ShardKeyState
	columns    []string
	shardIndex *ShardIndex
}

// Fence is an admission fence: a whole tablegroup, or one shard of it, that
// the owning operation closes to application work while it changes routing.
type Fence struct {
	id          int64
	operationID string
	tableGroup  *TableGroup
	// shard is the fenced shard, nil for a fence on the whole tablegroup.
	shard   *Shard
	state   shardingcatalogpb.FenceState
	version int64
}

// Operation is an unfinished operation that moves data into the database's
// tablegroups: an import.
type Operation struct {
	id   string
	kind string
}

// New validates pb and builds a Snapshot from it. It rejects a snapshot in
// which:
//
//   - an id is repeated, or a reference to a tablegroup, table or shard index
//     does not resolve;
//   - a name is repeated where the catalog makes it unique;
//   - a shard's name is not the canonical name of its key range;
//   - a tablegroup's active shards do not cover the keyspace exactly once, or
//     an active tablegroup has no active shards;
//   - the default tablegroup is missing, not active, or has any active shard
//     other than the single shard 0-inf;
//   - the home tablegroup does not exist, is not active, or does not have
//     exactly one active shard;
//   - a table has more than one active primary shard key;
//   - a fence's id is repeated, a reference does not resolve, its shard is not
//     in its tablegroup, its state is unknown, or two fences have the same
//     scope (the same tablegroup, and the same shard or both none);
//   - an operation's id is empty or repeated.
//
// pb is not retained, except for the key ranges of its shards, which must not
// be modified afterward.
func New(pb *shardingcatalogpb.Snapshot) (*Snapshot, error) {
	if pb == nil {
		return nil, mterrors.NewInvalidShardingCatalogSnapshot("snapshot is nil")
	}
	s := &Snapshot{
		routingVersion:    pb.GetRoutingVersion(),
		planEpoch:         pb.GetPlanEpoch(),
		tableGroupsByID:   make(map[int64]*TableGroup, len(pb.GetTablegroups())),
		tableGroupsByName: make(map[string]*TableGroup, len(pb.GetTablegroups())),
		tables:            make(map[tableName]*Table, len(pb.GetTables())),
		tablesByName:      make(map[string][]*Table, len(pb.GetTables())),
		tableSchemas:      make(map[string]struct{}),
	}

	for _, tg := range pb.GetTablegroups() {
		if _, dup := s.tableGroupsByID[tg.GetTablegroupId()]; dup {
			return nil, mterrors.NewInvalidShardingCatalogSnapshot("tablegroup id %d is repeated", tg.GetTablegroupId())
		}
		if _, dup := s.tableGroupsByName[tg.GetName()]; dup {
			return nil, mterrors.NewInvalidShardingCatalogSnapshot("tablegroup name %q is repeated", tg.GetName())
		}
		g := &TableGroup{id: tg.GetTablegroupId(), name: tg.GetName(), state: tg.GetState()}
		s.tableGroupsByID[g.id] = g
		s.tableGroupsByName[g.name] = g
		s.tableGroups = append(s.tableGroups, g)
	}
	slices.SortFunc(s.tableGroups, func(a, b *TableGroup) int { return cmp.Compare(a.id, b.id) })

	if err := s.addShards(pb.GetShards()); err != nil {
		return nil, err
	}
	for _, g := range s.tableGroups {
		if err := g.validateLayout(); err != nil {
			return nil, err
		}
	}
	if err := s.validateDefault(); err != nil {
		return nil, err
	}

	// This is the one place that decides the home tablegroup: every reader
	// takes it from Home. A home other than the tablegroup that hosts the
	// catalog makes two destinations, since the catalog's own tables stay
	// where they are.
	s.catalog = s.tableGroupsByName[constants.DefaultTableGroup]
	home, err := s.resolveHome(pb.GetHomeTablegroupId())
	if err != nil {
		return nil, err
	}
	s.home = home
	s.singleDestination = s.home == s.catalog

	tablesByID := make(map[int64]*Table, len(pb.GetTables()))
	for _, t := range pb.GetTables() {
		if _, dup := tablesByID[t.GetTableId()]; dup {
			return nil, mterrors.NewInvalidShardingCatalogSnapshot("table id %d is repeated", t.GetTableId())
		}
		g, ok := s.tableGroupsByID[t.GetTablegroupId()]
		if !ok {
			return nil, mterrors.NewInvalidShardingCatalogSnapshot("table %d refers to tablegroup %d, which does not exist", t.GetTableId(), t.GetTablegroupId())
		}
		key := tableName{schema: t.GetSchemaName(), name: t.GetTableName()}
		if _, dup := s.tables[key]; dup {
			return nil, mterrors.NewInvalidShardingCatalogSnapshot("table %q.%q is repeated", key.schema, key.name)
		}
		table := &Table{id: t.GetTableId(), schema: key.schema, name: key.name, tableGroup: g}
		tablesByID[table.id] = table
		s.tables[key] = table
		s.tablesByName[key.name] = append(s.tablesByName[key.name], table)
		s.tableSchemas[key.schema] = struct{}{}
		if g != s.home {
			s.singleDestination = false
		}
	}
	for _, named := range s.tablesByName {
		slices.SortFunc(named, func(a, b *Table) int { return cmp.Compare(a.id, b.id) })
	}

	indexes := make(map[int64]*ShardIndex, len(pb.GetShardIndices()))
	indexNames := make(map[string]struct{}, len(pb.GetShardIndices()))
	for _, si := range pb.GetShardIndices() {
		if _, dup := indexes[si.GetShardIndexId()]; dup {
			return nil, mterrors.NewInvalidShardingCatalogSnapshot("shard index id %d is repeated", si.GetShardIndexId())
		}
		if _, dup := indexNames[si.GetName()]; dup {
			return nil, mterrors.NewInvalidShardingCatalogSnapshot("shard index name %q is repeated", si.GetName())
		}
		indexNames[si.GetName()] = struct{}{}
		indexes[si.GetShardIndexId()] = &ShardIndex{
			id: si.GetShardIndexId(), name: si.GetName(), typ: si.GetType(), params: si.GetParams(), state: si.GetState(),
		}
	}

	// keys is every shard key, in any role and state, by id.
	keys := make(map[int64]*ShardKey, len(pb.GetShardKeys()))
	for _, k := range pb.GetShardKeys() {
		if _, dup := keys[k.GetShardKeyId()]; dup {
			return nil, mterrors.NewInvalidShardingCatalogSnapshot("shard key id %d is repeated", k.GetShardKeyId())
		}
		table, ok := tablesByID[k.GetTableId()]
		if !ok {
			return nil, mterrors.NewInvalidShardingCatalogSnapshot("shard key %d refers to table %d, which does not exist", k.GetShardKeyId(), k.GetTableId())
		}
		index, ok := indexes[k.GetShardIndexId()]
		if !ok {
			return nil, mterrors.NewInvalidShardingCatalogSnapshot("shard key %d refers to shard index %d, which does not exist", k.GetShardKeyId(), k.GetShardIndexId())
		}
		key := &ShardKey{
			id:         k.GetShardKeyId(),
			name:       k.GetName(),
			role:       k.GetRole(),
			state:      k.GetState(),
			columns:    slices.Clone(k.GetColumns()),
			shardIndex: index,
		}
		keys[key.id] = key
		if key.role != shardingcatalogpb.ShardKeyRole_SHARD_KEY_ROLE_PRIMARY || key.state != shardingcatalogpb.ShardKeyState_SHARD_KEY_STATE_ACTIVE {
			continue
		}
		if table.primaryKey != nil {
			return nil, mterrors.NewInvalidShardingCatalogSnapshot("table %q.%q has two active primary shard keys, %d and %d",
				table.schema, table.name, table.primaryKey.id, key.id)
		}
		table.primaryKey = key
	}

	if err := s.addFences(pb.GetFences()); err != nil {
		return nil, err
	}
	if err := s.addOperations(pb.GetOperations()); err != nil {
		return nil, err
	}
	return s, nil
}

// addOperations records every operation, checking that ids are set and
// unique.
func (s *Snapshot) addOperations(ops []*shardingcatalogpb.Operation) error {
	seen := make(map[string]struct{}, len(ops))
	for _, op := range ops {
		id := op.GetOperationId()
		if id == "" {
			return mterrors.NewInvalidShardingCatalogSnapshot("an operation has no id")
		}
		if _, dup := seen[id]; dup {
			return mterrors.NewInvalidShardingCatalogSnapshot("operation id %s is repeated", id)
		}
		seen[id] = struct{}{}
		s.operations = append(s.operations, &Operation{id: id, kind: op.GetKind()})
	}
	slices.SortFunc(s.operations, func(a, b *Operation) int { return cmp.Compare(a.id, b.id) })
	return nil
}

// addFences attaches every fence to its scope, checking ids, references,
// states and that no two fences share a scope.
func (s *Snapshot) addFences(fences []*shardingcatalogpb.Fence) error {
	shardsByID := make(map[int64]*Shard)
	for _, g := range s.tableGroups {
		for _, sh := range g.shards {
			shardsByID[sh.id] = sh
		}
	}
	s.fencesByID = make(map[int64]*Fence, len(fences))
	for _, f := range fences {
		id := f.GetFenceId()
		if _, dup := s.fencesByID[id]; dup {
			return mterrors.NewInvalidShardingCatalogSnapshot("fence id %d is repeated", id)
		}
		g, ok := s.tableGroupsByID[f.GetTablegroupId()]
		if !ok {
			return mterrors.NewInvalidShardingCatalogSnapshot("fence %d refers to tablegroup %d, which does not exist", id, f.GetTablegroupId())
		}
		switch f.GetState() {
		case shardingcatalogpb.FenceState_FENCE_STATE_FENCING,
			shardingcatalogpb.FenceState_FENCE_STATE_FENCED:
		default:
			return mterrors.NewInvalidShardingCatalogSnapshot("fence %d has unknown state %s", id, f.GetState())
		}
		fence := &Fence{id: id, operationID: f.GetOperationId(), tableGroup: g, state: f.GetState(), version: f.GetVersion()}
		if f.ShardId != nil {
			sh, ok := shardsByID[f.GetShardId()]
			if !ok {
				return mterrors.NewInvalidShardingCatalogSnapshot("fence %d refers to shard %d, which does not exist", id, f.GetShardId())
			}
			if sh.tableGroup != g {
				return mterrors.NewInvalidShardingCatalogSnapshot("fence %d fences shard %d of tablegroup %q, not of its tablegroup %q",
					id, sh.id, sh.tableGroup.name, g.name)
			}
			if sh.fence != nil {
				return mterrors.NewInvalidShardingCatalogSnapshot("fences %d and %d have the same scope", sh.fence.id, id)
			}
			fence.shard = sh
			sh.fence = fence
		} else {
			if g.fence != nil {
				return mterrors.NewInvalidShardingCatalogSnapshot("fences %d and %d have the same scope", g.fence.id, id)
			}
			g.fence = fence
		}
		s.fences = append(s.fences, fence)
		s.fencesByID[id] = fence
	}
	slices.SortFunc(s.fences, func(a, b *Fence) int { return cmp.Compare(a.id, b.id) })
	return nil
}

// addShards attaches every shard to its tablegroup, checking ids, references
// and names.
func (s *Snapshot) addShards(shards []*shardingcatalogpb.Shard) error {
	ids := make(map[int64]struct{}, len(shards))
	for _, sh := range shards {
		if _, dup := ids[sh.GetShardId()]; dup {
			return mterrors.NewInvalidShardingCatalogSnapshot("shard id %d is repeated", sh.GetShardId())
		}
		ids[sh.GetShardId()] = struct{}{}
		g, ok := s.tableGroupsByID[sh.GetTablegroupId()]
		if !ok {
			return mterrors.NewInvalidShardingCatalogSnapshot("shard %d refers to tablegroup %d, which does not exist", sh.GetShardId(), sh.GetTablegroupId())
		}
		kr := sh.GetKeyRange()
		if kr == nil {
			kr = &clustermetadatapb.KeyRange{}
		}
		canonical := keyrange.ShardName(kr)
		if sh.GetName() != canonical {
			return mterrors.NewInvalidShardingCatalogSnapshot("shard %d of tablegroup %q is named %q, but its key range is %q", sh.GetShardId(), g.name, sh.GetName(), canonical)
		}
		// A range whose bounds are not canonical (a trailing zero byte, or a
		// start not below its end) still renders to a name, but not to one
		// that parses back to it.
		if _, err := keyrange.ParseShardName(canonical); err != nil {
			return mterrors.NewInvalidShardingCatalogSnapshot("shard %d of tablegroup %q has an invalid key range: %v", sh.GetShardId(), g.name, err)
		}
		for _, other := range g.shards {
			if other.name == sh.GetName() {
				return mterrors.NewInvalidShardingCatalogSnapshot("tablegroup %q has two shards named %q", g.name, sh.GetName())
			}
		}
		shard := &Shard{id: sh.GetShardId(), tableGroup: g, name: sh.GetName(), keyRange: kr, state: sh.GetState()}
		g.shards = append(g.shards, shard)
		if shard.state == shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE {
			g.activeShards = append(g.activeShards, shard)
		}
	}
	for _, g := range s.tableGroups {
		slices.SortFunc(g.shards, func(a, b *Shard) int { return cmp.Compare(a.id, b.id) })
		slices.SortFunc(g.activeShards, func(a, b *Shard) int {
			return bytes.Compare(a.keyRange.GetStart(), b.keyRange.GetStart())
		})
	}
	return nil
}

// validateLayout checks that the tablegroup's active shards partition the
// keyspace. A tablegroup that is not active may have no active shards: one
// being created has only preparing shards.
func (g *TableGroup) validateLayout() error {
	if len(g.activeShards) == 0 {
		if g.state == shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE {
			return mterrors.NewInvalidShardingCatalogSnapshot("active tablegroup %q has no active shards", g.name)
		}
		return nil
	}
	names := make([]string, len(g.activeShards))
	for i, sh := range g.activeShards {
		names[i] = sh.name
	}
	if _, err := keyrange.ValidateShardLayout(names); err != nil {
		return mterrors.NewInvalidShardingCatalogSnapshot("active shards of tablegroup %q: %v", g.name, err)
	}
	return nil
}

// validateDefault checks that the default tablegroup, which hosts the catalog
// itself, exists, is active, and has exactly the active shard 0-inf.
func (s *Snapshot) validateDefault() error {
	g, ok := s.tableGroupsByName[constants.DefaultTableGroup]
	if !ok {
		return mterrors.NewInvalidShardingCatalogSnapshot("the %s tablegroup is missing", constants.DefaultTableGroup)
	}
	if g.state != shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE {
		return mterrors.NewInvalidShardingCatalogSnapshot("the %s tablegroup is %s, not active", constants.DefaultTableGroup, g.state)
	}
	if len(g.activeShards) != 1 || g.activeShards[0].name != constants.DefaultShard {
		return mterrors.NewInvalidShardingCatalogSnapshot("the %s tablegroup must have the single active shard %s", constants.DefaultTableGroup, constants.DefaultShard)
	}
	return nil
}

// resolveHome returns the home tablegroup the snapshot names by catalog id,
// where 0 is the default tablegroup. Every statement sent to the home goes to
// one shard, so the home must be active and have exactly one active shard.
// It runs after validateDefault, which has checked that of the default
// tablegroup.
func (s *Snapshot) resolveHome(id int64) (*TableGroup, error) {
	if id == 0 {
		return s.catalog, nil
	}
	g, ok := s.tableGroupsByID[id]
	if !ok {
		return nil, mterrors.NewInvalidShardingCatalogSnapshot("the home tablegroup %d does not exist", id)
	}
	if g.state != shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE {
		return nil, mterrors.NewInvalidShardingCatalogSnapshot("the home tablegroup %q is %s, not active", g.name, g.state)
	}
	if len(g.activeShards) != 1 {
		return nil, mterrors.NewInvalidShardingCatalogSnapshot("the home tablegroup %q has %d active shards, not exactly one", g.name, len(g.activeShards))
	}
	return g, nil
}

// RoutingVersion is the catalog's routing_version when the snapshot was read.
func (s *Snapshot) RoutingVersion() int64 { return s.routingVersion }

// PlanEpoch is the catalog's plan_epoch when the snapshot was read.
func (s *Snapshot) PlanEpoch() int64 { return s.planEpoch }

// TableGroups returns every tablegroup, in any state, ordered by id.
func (s *Snapshot) TableGroups() []*TableGroup { return s.tableGroups }

// Fences returns every admission fence, in any state and of any scope,
// ordered by id.
func (s *Snapshot) Fences() []*Fence { return s.fences }

// Operations returns every unfinished import, ordered by operation id.
func (s *Snapshot) Operations() []*Operation { return s.operations }

// FenceByID returns the fence with catalog id id.
func (s *Snapshot) FenceByID(id int64) (*Fence, bool) {
	f, ok := s.fencesByID[id]
	return f, ok
}

// TableGroupByName returns the tablegroup with the given name, in any state.
func (s *Snapshot) TableGroupByName(name string) (*TableGroup, bool) {
	g, ok := s.tableGroupsByName[name]
	return g, ok
}

// TableGroupByID returns the tablegroup with the given catalog id, in any
// state.
func (s *Snapshot) TableGroupByID(id int64) (*TableGroup, bool) {
	g, ok := s.tableGroupsByID[id]
	return g, ok
}

// Table returns the table with the given schema and name. Names are matched
// exactly, as stored in the catalog.
func (s *Snapshot) Table(schema, name string) (*Table, bool) {
	t, ok := s.tables[tableName{schema: schema, name: name}]
	return t, ok
}

// TablesNamed returns the tables with the given name, in every schema, ordered
// by table id. Names are matched exactly, as stored in the catalog.
func (s *Snapshot) TablesNamed(name string) []*Table { return s.tablesByName[name] }

// HasTablesInSchema reports whether the catalog places at least one table of
// the given schema. Names are matched exactly, as stored in the catalog.
func (s *Snapshot) HasTablesInSchema(schema string) bool {
	_, ok := s.tableSchemas[schema]
	return ok
}

// Home returns the home tablegroup: the one that serves every statement
// nothing sends elsewhere, which is a statement that names no table, and a
// table the catalog does not place. It is the tablegroup the catalog names as
// the home (Snapshot.home_tablegroup_id), which is the default tablegroup
// when it names none. It is active and has exactly one active shard.
func (s *Snapshot) Home() *TableGroup { return s.home }

// TableGroupOf returns the tablegroup that serves the table with the given
// schema and name: the default tablegroup for a table in the multigres schema,
// where the catalog itself lives, whatever the catalog says of it; else the
// tablegroup the catalog places the table in; else the home tablegroup. Names
// are matched exactly, as stored in the catalog.
func (s *Snapshot) TableGroupOf(schema, name string) *TableGroup {
	if schema == constants.MultigresSchema {
		return s.catalog
	}
	if t, ok := s.tables[tableName{schema: schema, name: name}]; ok {
		return t.tableGroup
	}
	return s.home
}

// SingleDestination reports whether every statement is served by the home
// tablegroup, whatever it names: the catalog places no table outside it, and
// it hosts the catalog. A reader then has no table to look up.
func (s *Snapshot) SingleDestination() bool { return s.singleDestination }

// ID is the tablegroup's catalog id.
func (g *TableGroup) ID() int64 { return g.id }

// Name is the tablegroup's name.
func (g *TableGroup) Name() string { return g.name }

// State is the tablegroup's lifecycle state.
func (g *TableGroup) State() shardingcatalogpb.TableGroupState { return g.state }

// Shards returns every shard of the tablegroup, in any state, ordered by id.
func (g *TableGroup) Shards() []*Shard { return g.shards }

// ActiveShards returns the tablegroup's active shards in range order. When
// there are any, they cover the whole keyspace exactly once.
func (g *TableGroup) ActiveShards() []*Shard { return g.activeShards }

// FencesFor returns the fences, in any state, that apply to shard sh of the
// tablegroup: the fence on the whole tablegroup, then the fence on sh, each
// when there is one. A nil sh, or a shard of another tablegroup, returns only
// the whole-tablegroup fence.
func (g *TableGroup) FencesFor(sh *Shard) []*Fence {
	var out []*Fence
	if g.fence != nil {
		out = append(out, g.fence)
	}
	if sh != nil && sh.tableGroup == g && sh.fence != nil {
		out = append(out, sh.fence)
	}
	return out
}

// Fenced reports whether an admission fence applies to the shard of the
// tablegroup named shard: a fence on the whole tablegroup, or one on that
// shard, in either state (FENCING or FENCED). A fence row exists only while
// its operation holds the scope, so this is the one definition of "fenced"
// every reader uses: the pooler admits no new application work on a fenced
// shard, and the gateway waits for a snapshot in which a shard that refused
// it is no longer fenced.
func (g *TableGroup) Fenced(shard string) bool {
	if g.fence != nil {
		return true
	}
	for _, sh := range g.shards {
		if sh.name == shard {
			return sh.fence != nil
		}
	}
	return false
}

// IsSharded reports whether the tablegroup has more than one active shard.
// A tablegroup with no active shards yet (one being created) is not sharded.
func (g *TableGroup) IsSharded() bool { return len(g.activeShards) > 1 }

// ShardFor returns the active shard whose key range contains the routing
// identifier id: start <= id < end, comparing bytewise, with an empty start or
// end unbounded. It returns false only when the tablegroup has no active
// shards, since active shards cover the whole keyspace.
func (g *TableGroup) ShardFor(id []byte) (*Shard, bool) {
	// The first shard whose start is above id; the one before it is the
	// last whose start is at or below id. The first active shard starts at
	// the start of the keyspace, so for a non-empty layout that shard exists.
	i, _ := slices.BinarySearchFunc(g.activeShards, id, func(sh *Shard, id []byte) int {
		if bytes.Compare(sh.keyRange.GetStart(), id) <= 0 {
			return -1
		}
		return 1
	})
	if i == 0 {
		return nil, false
	}
	return g.activeShards[i-1], true
}

// ID is the shard's catalog id.
func (sh *Shard) ID() int64 { return sh.id }

// TableGroup is the tablegroup the shard belongs to.
func (sh *Shard) TableGroup() *TableGroup { return sh.tableGroup }

// Name is the shard's canonical name, e.g. "0-80".
func (sh *Shard) Name() string { return sh.name }

// KeyRange is the range of routing identifiers the shard owns.
func (sh *Shard) KeyRange() *clustermetadatapb.KeyRange { return sh.keyRange }

// State is the shard's lifecycle state.
func (sh *Shard) State() shardingcatalogpb.ShardState { return sh.state }

// ID is the table's catalog id.
func (t *Table) ID() int64 { return t.id }

// Schema is the table's schema name.
func (t *Table) Schema() string { return t.schema }

// Name is the table's name.
func (t *Table) Name() string { return t.name }

// TableGroup is the tablegroup the table is placed in.
func (t *Table) TableGroup() *TableGroup { return t.tableGroup }

// PrimaryShardKey returns the table's active primary shard key, or nil when
// it has none.
func (t *Table) PrimaryShardKey() *ShardKey { return t.primaryKey }

// ID is the shard key's catalog id.
func (k *ShardKey) ID() int64 { return k.id }

// Name is the shard key's name, unique within its table.
func (k *ShardKey) Name() string { return k.name }

// Role is the shard key's role.
func (k *ShardKey) Role() shardingcatalogpb.ShardKeyRole { return k.role }

// State is the shard key's lifecycle state.
func (k *ShardKey) State() shardingcatalogpb.ShardKeyState { return k.state }

// Columns returns the key's column names in key order.
func (k *ShardKey) Columns() []string { return k.columns }

// ShardIndex is the shard index the key computes its routing identifier with.
func (k *ShardKey) ShardIndex() *ShardIndex { return k.shardIndex }

// ID is the shard index's catalog id.
func (si *ShardIndex) ID() int64 { return si.id }

// Name is the shard index's name, unique within the database.
func (si *ShardIndex) Name() string { return si.name }

// Type is the shard index type, e.g. "hash".
func (si *ShardIndex) Type() string { return si.typ }

// Params is the type's settings as a JSON object.
func (si *ShardIndex) Params() string { return si.params }

// State is the shard index's lifecycle state.
func (si *ShardIndex) State() shardingcatalogpb.ShardIndexState { return si.state }

// ID is the fence's catalog id.
func (f *Fence) ID() int64 { return f.id }

// ID is the operation's uuid.
func (op *Operation) ID() string { return op.id }

// Kind is the operation's kind: "import".
func (op *Operation) Kind() string { return op.kind }

// OperationID is the uuid of the operation that owns the fence.
func (f *Fence) OperationID() string { return f.operationID }

// TableGroup is the fenced tablegroup.
func (f *Fence) TableGroup() *TableGroup { return f.tableGroup }

// Shard is the fenced shard, nil for a fence on the whole tablegroup.
func (f *Fence) Shard() *Shard { return f.shard }

// Shards returns the shards the fence covers, in any state: its shard, or
// every shard of its tablegroup, ordered by id.
func (f *Fence) Shards() []*Shard {
	if f.shard != nil {
		return []*Shard{f.shard}
	}
	return f.tableGroup.shards
}

// State is the fence's state.
func (f *Fence) State() shardingcatalogpb.FenceState { return f.state }

// Version is the routing_version the fence was set at.
func (f *Fence) Version() int64 { return f.version }
