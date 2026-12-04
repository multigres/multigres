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
	"cmp"
	"fmt"
	"slices"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/pgoid"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	schemacatalogpb "github.com/multigres/multigres/go/pb/schemacatalog"
)

// RelationID identifies a relation within one load of its tablegroup's
// catalog. It is assigned by the gateway when the catalog is built. It is not
// a PostgreSQL OID and is never sent to a shard: a relation has a different
// OID on each shard, and another load, on this gateway or any other, may give
// the same relation another id. Zero is no relation.
type RelationID uint32

// Relation is a table, view or other relation: its schema, as loaded from a
// shard, and where the sharding catalog places it. It never changes: a change
// of the schema or of the sharding catalog produces a new Relation. It is
// shared and must not be modified.
type Relation struct {
	ID RelationID
	// TableGroup is the tablegroup the relation's rows are in, with its
	// shards, from the sharding catalog.
	TableGroup *shardingcatalog.TableGroup
	// Sharding is the sharding catalog's entry for the relation, with its
	// shard keys and routing rule. It is nil for a relation the sharding
	// catalog does not register, which is in the default tablegroup.
	Sharding         *shardingcatalog.Table
	Schema           string
	Name             string
	Kind             schemacatalogpb.RelationKind
	Persistence      schemacatalogpb.RelationPersistence
	RowSecurity      bool
	ForceRowSecurity bool
	// Columns is the columns in attribute number order, without dropped ones.
	Columns []*Column
	// Indexes is the indexes, ordered by name.
	Indexes []*Index
	// Constraints is the constraints, ordered by name.
	Constraints []*Constraint
	// ViewDefinition is the query of a view or materialized view, as
	// pg_get_viewdef prints it, and empty for any other kind.
	ViewDefinition string

	columnsByName map[string]*Column
}

// Column returns the column with the given name.
func (r *Relation) Column(name string) (*Column, bool) {
	c, ok := r.columnsByName[name]
	return c, ok
}

// Column is a column of a relation.
type Column struct {
	// Number is the attribute number on the shard the catalog was loaded
	// from; another shard may number the column differently. Numbers increase
	// along Relation.Columns but skip dropped columns.
	Number int32
	Name   string
	// TypeOID and TypeModifier are the column's type as the shard the catalog
	// was loaded from knows it. TypeOID means the same on every shard, and to
	// the gateway's builtin catalog, only when TypeIsBuiltin is set.
	TypeOID      pgoid.Oid
	TypeModifier int32
	// TypeName is format_type of the type, e.g. "numeric(10,2)".
	TypeName string
	// TypeIsBuiltin is false for a type created after initdb: an enum, a
	// domain, a composite, an extension's type, or an array of one.
	TypeIsBuiltin bool
	// CollationOID is zero for a type that is not collatable.
	CollationOID pgoid.Oid
	NotNull      bool
	// DefaultExpression is the DEFAULT expression, empty when there is none.
	DefaultExpression string
	Generated         schemacatalogpb.ColumnGenerated
	// GenerationExpression is the expression of a generated column.
	GenerationExpression string
	Identity             schemacatalogpb.ColumnIdentity
}

// Index is an index of a relation.
type Index struct {
	Name             string
	Unique           bool
	Primary          bool
	Immediate        bool
	NullsNotDistinct bool
	Valid            bool
	// KeyColumns is the key in index order: a column's attribute number, or
	// zero for an expression.
	KeyColumns []int32
	// IncludedColumns is the attribute numbers of the INCLUDE columns.
	IncludedColumns []int32
	// Expressions is the text of the key's expressions, one for each zero in
	// KeyColumns.
	Expressions []string
	// Predicate is the WHERE clause of a partial index, empty otherwise.
	Predicate string
	// Definition is pg_get_indexdef.
	Definition string
	// Global is whether what the index enforces holds over the whole table
	// and not only within each shard. See the package comment.
	Global bool
}

// Constraint is a constraint of a relation.
type Constraint struct {
	Name string
	Type schemacatalogpb.ConstraintType
	// Columns is the constrained columns' names, in constraint order.
	Columns           []string
	Deferrable        bool
	InitiallyDeferred bool
	// Definition is pg_get_constraintdef.
	Definition string
	// IndexName is the index enforcing a primary key, unique or exclusion
	// constraint.
	IndexName string
	// ReferencedSchema, ReferencedName and ReferencedColumns are the relation
	// and columns a foreign key references.
	ReferencedSchema  string
	ReferencedName    string
	ReferencedColumns []string
	// Global is whether the constraint holds over the whole table and not
	// only within each shard. See the package comment.
	Global bool
}

type relationName struct {
	schema, name string
}

// catalog is the user relations of one tablegroup of a database, as loaded
// from a shard of that tablegroup. It never changes: a schema change produces
// a new catalog.
type catalog struct {
	// relations is every relation, ordered by schema and then name.
	relations []*Relation
	byName    map[relationName]*Relation
}

// newCatalog indexes relations, which it takes ownership of: it sorts them,
// gives every relation its id (its position in the sorted order, from one) and
// indexes each relation's columns. It rejects two relations with one name.
func newCatalog(relations []*Relation) (*catalog, error) {
	slices.SortFunc(relations, func(a, b *Relation) int {
		return cmp.Or(cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Name, b.Name))
	})
	for i, rel := range relations {
		// Sorted, so two relations with one name are neighbours.
		if i > 0 && relations[i-1].Schema == rel.Schema && relations[i-1].Name == rel.Name {
			return nil, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "relation %q.%q is repeated", rel.Schema, rel.Name)
		}
		rel.ID = RelationID(i + 1)
		rel.columnsByName = make(map[string]*Column, len(rel.Columns))
		for _, col := range rel.Columns {
			rel.columnsByName[col.Name] = col
		}
	}
	return indexRelations(relations), nil
}

// indexRelations returns the catalog of relations, which are ordered by
// schema and then name and have no two with one name.
func indexRelations(relations []*Relation) *catalog {
	c := &catalog{
		relations: relations,
		byName:    make(map[relationName]*Relation, len(relations)),
	}
	for _, rel := range relations {
		c.byName[relationName{schema: rel.Schema, name: rel.Name}] = rel
	}
	return c
}

// relation returns the relation with the given schema and name. Names are
// matched exactly, as PostgreSQL stores them.
func (c *catalog) relation(schema, name string) (*Relation, bool) {
	rel, ok := c.byName[relationName{schema: schema, name: name}]
	return rel, ok
}

// relationsFromProto converts the relations of a GetSchemaCatalog response.
// applyPlacement sets what comes from the sharding catalog: TableGroup,
// Sharding and the Global flags.
func relationsFromProto(pbs []*schemacatalogpb.Relation) []*Relation {
	relations := make([]*Relation, 0, len(pbs))
	for _, pb := range pbs {
		rel := &Relation{
			Schema:           pb.GetSchemaName(),
			Name:             pb.GetName(),
			Kind:             pb.GetKind(),
			Persistence:      pb.GetPersistence(),
			RowSecurity:      pb.GetRowSecurity(),
			ForceRowSecurity: pb.GetForceRowSecurity(),
			ViewDefinition:   pb.GetViewDefinition(),
			Columns:          make([]*Column, 0, len(pb.GetColumns())),
			Indexes:          make([]*Index, 0, len(pb.GetIndices())),
			Constraints:      make([]*Constraint, 0, len(pb.GetConstraints())),
		}
		for _, c := range pb.GetColumns() {
			rel.Columns = append(rel.Columns, &Column{
				Number:               c.GetAttributeNumber(),
				Name:                 c.GetName(),
				TypeOID:              pgoid.Oid(c.GetTypeOid()),
				TypeModifier:         c.GetTypeModifier(),
				TypeName:             c.GetTypeName(),
				TypeIsBuiltin:        c.GetTypeIsBuiltin(),
				CollationOID:         pgoid.Oid(c.GetCollationOid()),
				NotNull:              c.GetNotNull(),
				DefaultExpression:    c.GetDefaultExpression(),
				Generated:            c.GetGenerated(),
				GenerationExpression: c.GetGenerationExpression(),
				Identity:             c.GetIdentity(),
			})
		}
		for _, i := range pb.GetIndices() {
			rel.Indexes = append(rel.Indexes, &Index{
				Name:             i.GetName(),
				Unique:           i.GetUnique(),
				Primary:          i.GetPrimary(),
				Immediate:        i.GetImmediate(),
				NullsNotDistinct: i.GetNullsNotDistinct(),
				Valid:            i.GetValid(),
				KeyColumns:       i.GetKeyAttributeNumbers(),
				IncludedColumns:  i.GetIncludedAttributeNumbers(),
				Expressions:      i.GetExpressions(),
				Predicate:        i.GetPredicate(),
				Definition:       i.GetDefinition(),
			})
		}
		for _, k := range pb.GetConstraints() {
			rel.Constraints = append(rel.Constraints, &Constraint{
				Name:              k.GetName(),
				Type:              k.GetType(),
				Columns:           k.GetColumns(),
				Deferrable:        k.GetDeferrable(),
				InitiallyDeferred: k.GetInitiallyDeferred(),
				Definition:        k.GetDefinition(),
				IndexName:         k.GetIndexName(),
				ReferencedSchema:  k.GetReferencedSchemaName(),
				ReferencedName:    k.GetReferencedName(),
				ReferencedColumns: k.GetReferencedColumns(),
			})
		}
		relations = append(relations, rel)
	}
	return relations
}

// tableGroupOf returns the name of the tablegroup a relation is in: the one
// the sharding catalog registers it under, and the default tablegroup when it
// registers it under none.
func tableGroupOf(snapshot *shardingcatalog.Snapshot, schema, name string) string {
	if table, ok := snapshot.Table(schema, name); ok {
		return table.TableGroup().Name()
	}
	return constants.DefaultTableGroup
}

// shardKeyColumns returns the columns of the relation's primary shard key. ok
// is false when the sharding catalog has no such key for the relation: it is
// not registered, or has no primary shard key.
func shardKeyColumns(rel *Relation) (columns []string, ok bool) {
	if rel.Sharding == nil {
		return nil, false
	}
	key := rel.Sharding.PrimaryShardKey()
	if key == nil || len(key.Columns()) == 0 {
		return nil, false
	}
	return key.Columns(), true
}

// applyPlacement sets, in place, what each of relations, which were loaded
// from tableGroup, takes from the sharding catalog snapshot: TableGroup,
// Sharding, and Global on every index and constraint. The rules for Global
// are the package comment's.
func applyPlacement(relations []*Relation, snapshot *shardingcatalog.Snapshot, tableGroup string) {
	// group is nil for a tablegroup the snapshot does not know, which is
	// treated as sharded: the case in which nothing is assumed to hold
	// globally.
	group, _ := snapshot.TableGroupByName(tableGroup)
	sharded := group == nil || group.IsSharded()
	for _, rel := range relations {
		rel.TableGroup = group
		// A table of the same name registered under another tablegroup is
		// another table.
		rel.Sharding = nil
		if t, ok := snapshot.Table(rel.Schema, rel.Name); ok && t.TableGroup() == group {
			rel.Sharding = t
		}
		if !sharded {
			for _, idx := range rel.Indexes {
				idx.Global = true
			}
			for _, con := range rel.Constraints {
				con.Global = true
			}
			continue
		}
		shardKey, hasShardKey := shardKeyColumns(rel)
		for _, idx := range rel.Indexes {
			// An index that is not unique enforces nothing, so there is
			// nothing that could hold on one shard and fail across shards.
			idx.Global = !idx.Unique || (hasShardKey && containsAll(indexKeyColumnNames(rel, idx), shardKey))
		}
		for _, con := range rel.Constraints {
			switch con.Type {
			case schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_CHECK,
				schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_NOT_NULL:
				// A condition on one row holds for the table when it holds
				// for every row of every shard.
				con.Global = true
			case schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_PRIMARY_KEY,
				schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_UNIQUE:
				con.Global = hasShardKey && containsAll(con.Columns, shardKey)
			case schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_FOREIGN_KEY:
				// TODO: a foreign key is global only when the shards enforce
				// it for every row: the referenced table is a reference table
				// (present in full on every shard), or the two tables are
				// co-located on the foreign key's columns, so a row and the
				// row it references are always on the same shard. Until the
				// sharding catalog can answer that, it is shard-local.
				con.Global = false
			default:
				// An exclusion constraint compares rows, which each shard
				// does only among its own, and a constraint trigger runs
				// arbitrary code on one shard. A type this gateway does not
				// know is not assumed to hold either.
				con.Global = false
			}
		}
	}
}

// indexKeyColumnNames returns the names of the plain columns in the index's
// key. Expressions and INCLUDE columns are left out: neither makes two rows
// with different values of a column distinct to the index.
func indexKeyColumnNames(rel *Relation, idx *Index) []string {
	names := make([]string, 0, len(idx.KeyColumns))
	for _, attnum := range idx.KeyColumns {
		if attnum == 0 {
			continue
		}
		for _, col := range rel.Columns {
			if col.Number == attnum {
				names = append(names, col.Name)
				break
			}
		}
	}
	return names
}

// containsAll reports whether every name in want is in have.
func containsAll(have, want []string) bool {
	for _, w := range want {
		if !slices.Contains(have, w) {
			return false
		}
	}
	return true
}

// withPlacement returns a copy of the catalog, which was loaded from
// tableGroup, whose relations take TableGroup, Sharding and the Global flags
// from snapshot. Relation ids and everything else are
// unchanged; columns and the slices that
// do not carry a flag are shared with the receiver.
func (c *catalog) withPlacement(snapshot *shardingcatalog.Snapshot, tableGroup string) *catalog {
	relations := make([]*Relation, len(c.relations))
	for i, rel := range c.relations {
		cp := *rel
		cp.Indexes = make([]*Index, len(rel.Indexes))
		for j, idx := range rel.Indexes {
			idxCopy := *idx
			cp.Indexes[j] = &idxCopy
		}
		cp.Constraints = make([]*Constraint, len(rel.Constraints))
		for j, con := range rel.Constraints {
			conCopy := *con
			cp.Constraints[j] = &conCopy
		}
		relations[i] = &cp
	}
	applyPlacement(relations, snapshot, tableGroup)
	return indexRelations(relations)
}

// undefinedRelation is the error for a relation that is not in the schema,
// with the SQLSTATE and message PostgreSQL gives.
func undefinedRelation(schema, name string) error {
	return mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedTable, fmt.Sprintf("relation \"%s.%s\" does not exist", schema, name), "")
}
