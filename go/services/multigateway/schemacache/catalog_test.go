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
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/pgoid"
	schemacatalogpb "github.com/multigres/multigres/go/pb/schemacatalog"
)

// ordersFixture is a GetSchemaCatalog response's relations: a table with
// every kind of index and constraint the Global rules tell apart, the table
// its foreign key references, and a view. They are listed out of order.
func ordersFixture() []*schemacatalogpb.Relation {
	return []*schemacatalogpb.Relation{
		{
			SchemaName: "public", Name: "orders",
			Kind:        schemacatalogpb.RelationKind_RELATION_KIND_ORDINARY_TABLE,
			Persistence: schemacatalogpb.RelationPersistence_RELATION_PERSISTENCE_PERMANENT,
			RowSecurity: true,
			Columns: []*schemacatalogpb.Column{
				{AttributeNumber: 1, Name: "id", TypeOid: 20, TypeModifier: -1, TypeName: "bigint", TypeIsBuiltin: true, NotNull: true, Identity: schemacatalogpb.ColumnIdentity_COLUMN_IDENTITY_ALWAYS},
				{AttributeNumber: 2, Name: "customer_id", TypeOid: 20, TypeModifier: -1, TypeName: "bigint", TypeIsBuiltin: true, NotNull: true},
				// Attribute 3 was dropped.
				{AttributeNumber: 4, Name: "status", TypeOid: 16500, TypeModifier: -1, TypeName: "public.order_status", DefaultExpression: "'new'::public.order_status"},
				{AttributeNumber: 5, Name: "note", TypeOid: 25, TypeModifier: -1, TypeName: "text", TypeIsBuiltin: true, CollationOid: 100},
				{AttributeNumber: 6, Name: "note_len", TypeOid: 23, TypeModifier: -1, TypeName: "integer", TypeIsBuiltin: true, Generated: schemacatalogpb.ColumnGenerated_COLUMN_GENERATED_STORED, GenerationExpression: "length(note)"},
			},
			Indices: []*schemacatalogpb.Index{
				{Name: "orders_customer_idx", Immediate: true, Valid: true, KeyAttributeNumbers: []int32{2}},
				{Name: "orders_customer_note_key", Unique: true, Immediate: true, Valid: true, KeyAttributeNumbers: []int32{5, 2}},
				{Name: "orders_id_incl_customer_key", Unique: true, Immediate: true, Valid: true, KeyAttributeNumbers: []int32{1}, IncludedAttributeNumbers: []int32{2}},
				{Name: "orders_lower_note_key", Unique: true, Immediate: true, Valid: true, KeyAttributeNumbers: []int32{0, 1}, Expressions: []string{"lower(note)"}, Predicate: "(status IS NOT NULL)"},
				{Name: "orders_pkey", Unique: true, Primary: true, Immediate: true, Valid: true, KeyAttributeNumbers: []int32{2, 1}},
			},
			Constraints: []*schemacatalogpb.Constraint{
				{Name: "orders_customer_fkey", Type: schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_FOREIGN_KEY, Columns: []string{"customer_id"}, ReferencedSchemaName: "public", ReferencedName: "customers", ReferencedColumns: []string{"id"}},
				{Name: "orders_customer_note_key", Type: schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_UNIQUE, Columns: []string{"note", "customer_id"}, IndexName: "orders_customer_note_key"},
				{Name: "orders_id_excl", Type: schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_EXCLUSION, Columns: []string{"customer_id", "id"}},
				{Name: "orders_id_key", Type: schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_UNIQUE, Columns: []string{"id"}},
				{Name: "orders_note_check", Type: schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_CHECK, Columns: []string{"note"}, Definition: "CHECK ((note <> ''::text))"},
				{Name: "orders_note_not_null", Type: schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_NOT_NULL, Columns: []string{"note"}},
				{Name: "orders_pkey", Type: schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_PRIMARY_KEY, Columns: []string{"customer_id", "id"}, IndexName: "orders_pkey"},
				{Name: "orders_trigger", Type: schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_TRIGGER},
				{Name: "orders_unknown", Type: schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_UNSPECIFIED},
			},
		},
		{
			SchemaName: "reporting", Name: "open_orders",
			Kind:           schemacatalogpb.RelationKind_RELATION_KIND_VIEW,
			Columns:        []*schemacatalogpb.Column{{AttributeNumber: 1, Name: "id", TypeOid: 20, TypeModifier: -1, TypeName: "bigint", TypeIsBuiltin: true}},
			ViewDefinition: " SELECT id FROM public.orders;",
		},
		{
			SchemaName: "public", Name: "customers",
			Kind: schemacatalogpb.RelationKind_RELATION_KIND_ORDINARY_TABLE,
			Columns: []*schemacatalogpb.Column{
				{AttributeNumber: 1, Name: "id", TypeOid: 20, TypeModifier: -1, TypeName: "bigint", TypeIsBuiltin: true, NotNull: true},
			},
			Indices:     []*schemacatalogpb.Index{{Name: "customers_pkey", Unique: true, Primary: true, Immediate: true, Valid: true, KeyAttributeNumbers: []int32{1}}},
			Constraints: []*schemacatalogpb.Constraint{{Name: "customers_pkey", Type: schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_PRIMARY_KEY, Columns: []string{"id"}, IndexName: "customers_pkey"}},
		},
	}
}

// globalFlags returns Global of every index and constraint of rel, by name.
func globalFlags(rel *Relation) (indexes, constraints map[string]bool) {
	indexes, constraints = map[string]bool{}, map[string]bool{}
	for _, idx := range rel.Indexes {
		indexes[idx.Name] = idx.Global
	}
	for _, con := range rel.Constraints {
		constraints[con.Name] = con.Global
	}
	return indexes, constraints
}

// unshardedCatalog builds a catalog from the relations of a response as the
// cache does for a tablegroup that is not sharded.
func unshardedCatalog(t *testing.T, pbs []*schemacatalogpb.Relation) (*catalog, error) {
	relations := relationsFromProto(pbs)
	applyPlacement(relations, shardingSnapshot(t, shardingFixture{}), salesTG)
	return newCatalog(relations)
}

// TestCatalog_FromResponse reads a catalog built from a response.
func TestCatalog_FromResponse(t *testing.T) {
	cat, err := unshardedCatalog(t, ordersFixture())
	require.NoError(t, err)

	require.Len(t, cat.relations, 3)
	public := cat.relations[:2]
	assert.Equal(t, "customers", public[0].Name, "ordered by schema, then name")
	assert.Equal(t, "orders", public[1].Name)
	assert.Equal(t, "reporting", cat.relations[2].Schema)

	// Ids are the relations' positions by schema and name, from one.
	assert.Equal(t, RelationID(1), public[0].ID)
	assert.Equal(t, RelationID(2), public[1].ID)
	view, ok := cat.relation("reporting", "open_orders")
	require.True(t, ok)
	assert.Equal(t, RelationID(3), view.ID)
	assert.Equal(t, schemacatalogpb.RelationKind_RELATION_KIND_VIEW, view.Kind)
	assert.Equal(t, " SELECT id FROM public.orders;", view.ViewDefinition)

	_, ok = cat.relation("public", "Orders")
	assert.False(t, ok, "names are matched exactly")
	_, ok = cat.relation("reporting", "orders")
	assert.False(t, ok)

	orders, ok := cat.relation("public", "orders")
	require.True(t, ok)
	assert.Same(t, public[1], orders)
	assert.True(t, orders.RowSecurity)
	assert.False(t, orders.ForceRowSecurity)
	assert.Equal(t, schemacatalogpb.RelationPersistence_RELATION_PERSISTENCE_PERMANENT, orders.Persistence)

	require.Len(t, orders.Columns, 5)
	assert.Equal(t, []int32{1, 2, 4, 5, 6}, []int32{orders.Columns[0].Number, orders.Columns[1].Number, orders.Columns[2].Number, orders.Columns[3].Number, orders.Columns[4].Number})
	id, ok := orders.Column("id")
	require.True(t, ok)
	assert.Equal(t, pgoid.Oid(20), id.TypeOID)
	assert.Equal(t, "bigint", id.TypeName)
	assert.True(t, id.NotNull)
	assert.Equal(t, schemacatalogpb.ColumnIdentity_COLUMN_IDENTITY_ALWAYS, id.Identity)
	status, ok := orders.Column("status")
	require.True(t, ok)
	assert.False(t, status.TypeIsBuiltin, "an enum is not a builtin type")
	assert.Equal(t, "'new'::public.order_status", status.DefaultExpression)
	note, _ := orders.Column("note")
	assert.Equal(t, pgoid.Oid(100), note.CollationOID)
	noteLen, _ := orders.Column("note_len")
	assert.Equal(t, schemacatalogpb.ColumnGenerated_COLUMN_GENERATED_STORED, noteLen.Generated)
	assert.Equal(t, "length(note)", noteLen.GenerationExpression)
	_, ok = orders.Column("dropped")
	assert.False(t, ok)

	require.Len(t, orders.Indexes, 5)
	expr := orders.Indexes[3]
	assert.Equal(t, "orders_lower_note_key", expr.Name)
	assert.Equal(t, []int32{0, 1}, expr.KeyColumns)
	assert.Equal(t, []string{"lower(note)"}, expr.Expressions)
	assert.Equal(t, "(status IS NOT NULL)", expr.Predicate)
	assert.Equal(t, []int32{2}, orders.Indexes[2].IncludedColumns)
	assert.True(t, orders.Indexes[4].Primary)

	fk := orders.Constraints[0]
	assert.Equal(t, schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_FOREIGN_KEY, fk.Type)
	assert.Equal(t, []string{"customer_id"}, fk.Columns)
	assert.Equal(t, "public", fk.ReferencedSchema)
	assert.Equal(t, "customers", fk.ReferencedName)
	assert.Equal(t, []string{"id"}, fk.ReferencedColumns)
	assert.Equal(t, "orders_pkey", orders.Constraints[6].IndexName)

	// Not sharded: everything is global.
	indexes, constraints := globalFlags(orders)
	for name, global := range indexes {
		assert.True(t, global, "index %s", name)
	}
	for name, global := range constraints {
		assert.True(t, global, "constraint %s", name)
	}

	_, err = unshardedCatalog(t, append(ordersFixture(), ordersFixture()[0]))
	assert.ErrorContains(t, err, `relation "public"."orders" is repeated`)
}

// TestGlobalFlags checks the Global rules against each shape of tablegroup
// and shard key.
func TestGlobalFlags(t *testing.T) {
	everyIndex := []string{"orders_customer_idx", "orders_customer_note_key", "orders_id_incl_customer_key", "orders_lower_note_key", "orders_pkey"}
	everyConstraint := []string{
		"orders_customer_fkey", "orders_customer_note_key", "orders_id_excl", "orders_id_key", "orders_note_check",
		"orders_note_not_null", "orders_pkey", "orders_trigger", "orders_unknown",
	}
	// What a sharded tablegroup leaves global whatever the shard key: an
	// index that is not unique, and the constraints on single rows.
	alwaysGlobalIndexes := []string{"orders_customer_idx"}
	alwaysGlobalConstraints := []string{"orders_note_check", "orders_note_not_null"}

	for name, tc := range map[string]struct {
		sharding        shardingFixture
		wantIndexes     []string
		wantConstraints []string
	}{
		"not sharded": {
			sharding:        shardingFixture{shardKeys: map[string][]string{"orders": {"customer_id"}}},
			wantIndexes:     everyIndex,
			wantConstraints: everyConstraint,
		},
		"sharded by a column": {
			sharding: shardingFixture{sharded: true, shardKeys: map[string][]string{"orders": {"customer_id"}}},
			// The key of orders_id_incl_customer_key is (id): customer_id is
			// only an INCLUDE column. orders_lower_note_key has no
			// customer_id at all.
			wantIndexes:     append([]string{"orders_customer_note_key", "orders_pkey"}, alwaysGlobalIndexes...),
			wantConstraints: append([]string{"orders_customer_note_key", "orders_pkey"}, alwaysGlobalConstraints...),
		},
		"sharded by two columns": {
			sharding:        shardingFixture{sharded: true, shardKeys: map[string][]string{"orders": {"id", "customer_id"}}},
			wantIndexes:     append([]string{"orders_pkey"}, alwaysGlobalIndexes...),
			wantConstraints: append([]string{"orders_pkey"}, alwaysGlobalConstraints...),
		},
		"sharded by a column only an expression uses": {
			// An expression over the shard key column is not the column.
			sharding:        shardingFixture{sharded: true, shardKeys: map[string][]string{"orders": {"note"}}},
			wantIndexes:     append([]string{"orders_customer_note_key"}, alwaysGlobalIndexes...),
			wantConstraints: append([]string{"orders_customer_note_key"}, alwaysGlobalConstraints...),
		},
		"sharded, table has no primary shard key": {
			sharding:        shardingFixture{sharded: true, shardKeys: map[string][]string{"orders": nil}},
			wantIndexes:     alwaysGlobalIndexes,
			wantConstraints: alwaysGlobalConstraints,
		},
		"sharded, table not in the sharding catalog": {
			sharding:        shardingFixture{sharded: true},
			wantIndexes:     alwaysGlobalIndexes,
			wantConstraints: alwaysGlobalConstraints,
		},
	} {
		t.Run(name, func(t *testing.T) {
			snapshot := shardingSnapshot(t, tc.sharding)
			relations := relationsFromProto(ordersFixture())
			applyPlacement(relations, snapshot, salesTG)
			cat, err := newCatalog(relations)
			require.NoError(t, err)
			orders, _ := cat.relation("public", "orders")

			indexes, constraints := globalFlags(orders)
			var gotIndexes, gotConstraints []string
			for _, n := range everyIndex {
				if indexes[n] {
					gotIndexes = append(gotIndexes, n)
				}
			}
			for _, n := range everyConstraint {
				if constraints[n] {
					gotConstraints = append(gotConstraints, n)
				}
			}
			assert.ElementsMatch(t, tc.wantIndexes, gotIndexes, "global indexes")
			assert.ElementsMatch(t, tc.wantConstraints, gotConstraints, "global constraints")

			// The same flags come out of recomputing them on a catalog that
			// was flagged for another placement.
			other := cat.withPlacement(shardingSnapshot(t, shardingFixture{}), salesTG).withPlacement(snapshot, salesTG)
			reflagged, _ := other.relation("public", "orders")
			reIndexes, reConstraints := globalFlags(reflagged)
			assert.Equal(t, indexes, reIndexes)
			assert.Equal(t, constraints, reConstraints)
			assert.Equal(t, orders.ID, reflagged.ID)
		})
	}

	t.Run("a table registered under another tablegroup has no shard key here", func(t *testing.T) {
		snapshot := shardingSnapshot(t, shardingFixture{sharded: true, shardKeys: map[string][]string{"orders": {"customer_id"}}})
		relations := relationsFromProto(ordersFixture())
		applyPlacement(relations, snapshot, "elsewhere")
		indexes, _ := globalFlags(relations[0])
		assert.False(t, indexes["orders_pkey"])
	})
}

// TestCache_RecomputesGlobalOnNewShardingSnapshot: the flags of an installed
// catalog follow the sharding catalog snapshot the cache is given, without a
// load and without advancing the generation.
func TestCache_RecomputesGlobalOnNewShardingSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries

		p.set("p1", "t1", ordersFixture()...)
		c.Observe(shardOf(salesTG, "0-inf"), "p1", true, nil, "t1")
		synctest.Wait()
		unsharded, ok := catalogOf(c, testDB, salesTG)
		require.True(t, ok)
		orders, _ := unsharded.relation("public", "orders")
		indexes, _ := globalFlags(orders)
		assert.True(t, indexes["orders_id_incl_customer_key"])
		again, _ := catalogOf(c, testDB, salesTG)
		assert.Same(t, unsharded, again)

		// The tablegroup is split and the table gets a shard key.
		c.SetShardingSnapshot(testDB, shardingSnapshot(t, shardingFixture{sharded: true, shardKeys: map[string][]string{"orders": {"customer_id"}}}))
		sharded, ok := catalogOf(c, testDB, salesTG)
		require.True(t, ok)
		assert.NotSame(t, unsharded, sharded)
		shardedOrders, _ := sharded.relation("public", "orders")
		indexes, constraints := globalFlags(shardedOrders)
		assert.False(t, indexes["orders_id_incl_customer_key"])
		assert.True(t, indexes["orders_pkey"])
		assert.False(t, constraints["orders_id_key"])
		assert.False(t, constraints["orders_customer_fkey"])
		assert.Equal(t, orders.ID, shardedOrders.ID, "ids are kept: it is the same load")

		// The catalog a reader already holds is not modified.
		indexes, _ = globalFlags(orders)
		assert.True(t, indexes["orders_id_incl_customer_key"])

		synctest.Wait()
		assert.Equal(t, 1, p.calls())
		assert.Equal(t, uint64(1), generationOf(c, testDB))
		st := h.status(t)
		assert.Equal(t, uint64(1), st.DatabaseGeneration)
		assert.Equal(t, "t1", st.Token)
		require.Len(t, st.Relations, 3)
		assert.Equal(t, RelationStatus{Schema: "public", Name: "orders", Kind: "RELATION_KIND_ORDINARY_TABLE", Columns: 5, Indexes: 5, Constraints: 9}, st.Relations[1])
	})
}

// TestNewDatabaseSchema: a schema written by hand places its relations as the
// cache does.
func TestNewDatabaseSchema(t *testing.T) {
	snapshot := shardingSnapshot(t, shardingFixture{shardKeys: map[string][]string{"orders": {"customer_id"}}})
	d, err := NewDatabaseSchema("db", snapshot, 3,
		&Relation{Schema: "public", Name: "orders", Indexes: []*Index{{Name: "orders_pkey", Unique: true, KeyColumns: []int32{1}}}, Columns: []*Column{{Number: 1, Name: "id"}}},
		&Relation{Schema: "public", Name: "audit", Columns: []*Column{{Number: 1, Name: "x", TypeOID: 23, TypeIsBuiltin: true}}},
	)
	require.NoError(t, err)
	assert.Equal(t, Version{Schema: 3, PlanEpoch: snapshot.PlanEpoch()}, d.Version())
	assert.Same(t, snapshot, d.Sharding())

	orders, err := d.FindRelation("public", "orders")
	require.NoError(t, err)
	assert.Equal(t, RelationID(1), orders.ID)
	assert.Equal(t, salesTG, orders.TableGroup.Name())
	require.NotNil(t, orders.Sharding)
	assert.Equal(t, []string{"customer_id"}, orders.Sharding.PrimaryShardKey().Columns())
	assert.True(t, orders.Indexes[0].Global, "the tablegroup is not sharded")
	audit, err := d.FindRelation("public", "audit")
	require.NoError(t, err)
	assert.Equal(t, "default", audit.TableGroup.Name())
	assert.Nil(t, audit.Sharding)
	x, ok := audit.Column("x")
	require.True(t, ok)
	assert.Equal(t, int32(1), x.Number)
	_, err = d.FindRelation("public", "missing")
	assert.Equal(t, mterrors.PgSSUndefinedTable, mterrors.ExtractSQLSTATE(err))

	_, err = NewDatabaseSchema("db", snapshot, 1, &Relation{Schema: "s", Name: "a"}, &Relation{Schema: "s", Name: "a"})
	assert.Error(t, err)

	info := StaticSchemaInformation{"db": d}
	got, err := info.Database("db")
	require.NoError(t, err)
	assert.Same(t, d, got)
	_, err = info.Database("other")
	assert.Error(t, err)
}

// TestCache_FindRelation: a relation is looked up in the tablegroup the
// sharding catalog registers its table under, and in the default tablegroup
// when it registers it under none.
func TestCache_FindRelation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{shardKeys: map[string][]string{"orders": {"customer_id"}}})
		c, p := h.cache, h.primaries

		_, err := findRelation(c, testDB, "public", "orders")
		assert.ErrorContains(t, err, `the schema of tablegroup "sales" of database "postgres" is not loaded yet`)
		_, err = findRelation(c, testDB, "public", "audit")
		assert.ErrorContains(t, err, `the schema of tablegroup "default" of database "postgres" is not loaded yet`)

		// Both tablegroups have a table named orders; only the one in sales
		// is registered there.
		p.set("p1", "t1", table("orders"))
		c.Observe(shardOf(salesTG, "0-inf"), "p1", true, nil, "t1")
		synctest.Wait()
		p.set("p2", "t1", table("orders"), table("audit"))
		c.Observe(shardOf("default", "0-inf"), "p2", true, nil, "t1")
		synctest.Wait()

		orders, err := findRelation(c, testDB, "public", "orders")
		require.NoError(t, err)
		assert.Equal(t, salesTG, orders.TableGroup.Name())
		require.NotNil(t, orders.Sharding)
		assert.Equal(t, []string{"customer_id"}, orders.Sharding.PrimaryShardKey().Columns())
		audit, err := findRelation(c, testDB, "public", "audit")
		require.NoError(t, err)
		assert.Equal(t, "default", audit.TableGroup.Name())
		assert.Nil(t, audit.Sharding, "a table the sharding catalog does not register")
		d, err := c.Database(testDB)
		require.NoError(t, err)
		assert.Equal(t, Version{Schema: 2, PlanEpoch: d.Sharding().PlanEpoch()}, d.Version())
		// One DatabaseSchema answers every lookup of a statement.
		fromOne, err := d.FindRelation("public", "orders")
		require.NoError(t, err)
		assert.Same(t, orders, fromOne)

		_, err = findRelation(c, testDB, "public", "missing")
		assert.Equal(t, mterrors.PgSSUndefinedTable, mterrors.ExtractSQLSTATE(err))
		assert.ErrorContains(t, err, `relation "public.missing" does not exist`)
		_, err = findRelation(c, testDB, "public", "Orders")
		assert.Error(t, err, "names are matched exactly")
	})
}
