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

package schemacache

import (
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// StaticSchemaInformation is a SchemaInformation over databases written by
// hand, by name, for the tests of its consumers.
type StaticSchemaInformation map[string]*DatabaseSchema

var _ SchemaInformation = StaticSchemaInformation(nil)

// Database implements SchemaInformation.
func (s StaticSchemaInformation) Database(name string) (*DatabaseSchema, error) {
	if d, ok := s[name]; ok {
		return d, nil
	}
	return nil, mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "the sharding catalog of database %q is not loaded yet", name)
}

// NewDatabaseSchema returns the schema of a database from relations written
// by hand, placed as the cache places them: each in the tablegroup the
// snapshot registers it under, or the default tablegroup, with TableGroup,
// Sharding and the Global flags set from the snapshot. generation is its
// Version's Schema. It takes ownership of the relations and gives each its
// id. It fails when two relations of a tablegroup have the same schema and
// name.
func NewDatabaseSchema(name string, snapshot *shardingcatalog.Snapshot, generation uint64, relations ...*Relation) (*DatabaseSchema, error) {
	byTableGroup := make(map[string][]*Relation)
	for _, rel := range relations {
		tableGroup := tableGroupOf(snapshot, rel.Schema, rel.Name)
		byTableGroup[tableGroup] = append(byTableGroup[tableGroup], rel)
	}
	d := &DatabaseSchema{
		name:        name,
		sharding:    snapshot,
		generation:  generation,
		tableGroups: make(map[string]*loadedCatalog, len(byTableGroup)),
	}
	for tableGroup, rels := range byTableGroup {
		cat, err := newCatalog(rels)
		if err != nil {
			return nil, err
		}
		applyPlacement(cat.relations, snapshot, tableGroup)
		d.tableGroups[tableGroup] = &loadedCatalog{catalog: cat}
	}
	return d, nil
}
