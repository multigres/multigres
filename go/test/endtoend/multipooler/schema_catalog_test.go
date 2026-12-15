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

package multipooler

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/test/utils"

	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	schemacatalogpb "github.com/multigres/multigres/go/pb/schemacatalog"
)

// TestGetSchemaCatalog creates one of each kind of object directly on the
// primary's postgres and checks what the primary's GetSchemaCatalog returns.
func TestGetSchemaCatalog(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}
	setup := newMultipoolerTestSetup(schemaTokenSetupManager.Get(t))
	primary := createBackupClient(t, setup.PrimaryMultipooler.GrpcPort)
	standby := createBackupClient(t, setup.StandbyMultipooler.GrpcPort)

	exec := func(sql string) {
		t.Helper()
		ctx := utils.WithTimeout(t, 10*time.Second)
		_, err := dialNormalConn(t, setup).Query(ctx, sql)
		require.NoError(t, err, sql)
	}
	t.Cleanup(func() {
		conn, ctx, done := cleanupConn(t, setup, 10*time.Second)
		defer done()
		if conn != nil {
			_, _ = conn.Query(ctx, "DROP SCHEMA IF EXISTS sc_e2e CASCADE")
		}
	})
	for _, stmt := range []string{
		"DROP SCHEMA IF EXISTS sc_e2e CASCADE",
		"CREATE SCHEMA sc_e2e",
		"CREATE TYPE sc_e2e.mood AS ENUM ('sad', 'ok')",
		"CREATE TABLE sc_e2e.parent (id int PRIMARY KEY)",
		`CREATE TABLE sc_e2e.child (
			id bigint GENERATED ALWAYS AS IDENTITY,
			parent_id int NOT NULL REFERENCES sc_e2e.parent (id) DEFERRABLE INITIALLY DEFERRED,
			name text NOT NULL DEFAULT 'anon',
			qty int DEFAULT 1 CHECK (qty > 0),
			doubled int GENERATED ALWAYS AS (qty * 2) STORED,
			dropped_soon int,
			feeling sc_e2e.mood,
			PRIMARY KEY (id)
		)`,
		"ALTER TABLE sc_e2e.child DROP COLUMN dropped_soon",
		"CREATE UNIQUE INDEX child_name_active_key ON sc_e2e.child (name) INCLUDE (qty) WHERE qty > 1",
		"CREATE INDEX child_lower_name_idx ON sc_e2e.child (lower(name), parent_id)",
		"CREATE VIEW sc_e2e.child_names AS SELECT id, name FROM sc_e2e.child",
		"ALTER TABLE sc_e2e.child ENABLE ROW LEVEL SECURITY",
	} {
		exec(stmt)
	}

	get := func() *multipoolermanagerdatapb.GetSchemaCatalogResponse {
		t.Helper()
		ctx := utils.WithTimeout(t, 30*time.Second)
		resp, err := primary.GetSchemaCatalog(ctx, &multipoolermanagerdatapb.GetSchemaCatalogRequest{})
		require.NoError(t, err)
		return resp
	}

	t.Run("the token is the tracker's token for the same schema", func(t *testing.T) {
		// The tracker recomputes every interval, so once the schema is at
		// rest the token it publishes and the token of a read agree.
		var rpcToken, healthToken string
		require.Eventually(t, func() bool {
			var err error
			healthToken, err = readSchemaToken(t.Context(), setup.PrimaryMultipooler.GrpcPort)
			if err != nil {
				return false
			}
			rpcToken = get().GetSchemaToken()
			return rpcToken != "" && rpcToken == healthToken
		}, 10*time.Second, schemaTokenInterval/2, "the read's token never matched the health stream's")

		// A schema change moves both, to the same token again.
		exec("CREATE TABLE sc_e2e.token_probe (id int)")
		require.Eventually(t, func() bool {
			health, err := readSchemaToken(t.Context(), setup.PrimaryMultipooler.GrpcPort)
			if err != nil {
				return false
			}
			rpc := get().GetSchemaToken()
			return rpc != rpcToken && rpc == health
		}, 10*time.Second, schemaTokenInterval/2, "the tokens never agreed after a schema change")
		exec("DROP TABLE sc_e2e.token_probe")
	})

	t.Run("a read is deterministic", func(t *testing.T) {
		first, second := get(), get()
		assert.True(t, proto.Equal(first, second), "two reads of the same schema differ")
		assert.True(t, slices.IsSortedFunc(first.GetRelations(), func(a, b *schemacatalogpb.Relation) int {
			if c := strings.Compare(a.GetSchemaName(), b.GetSchemaName()); c != 0 {
				return c
			}
			return strings.Compare(a.GetName(), b.GetName())
		}), "relations are ordered by schema and name")
	})

	t.Run("schemas the token leaves out never appear", func(t *testing.T) {
		resp := get()
		require.NotEmpty(t, resp.GetRelations())
		for _, rel := range resp.GetRelations() {
			schema := rel.GetSchemaName()
			assert.False(t, strings.HasPrefix(schema, "pg_"), "relation %s.%s", schema, rel.GetName())
			assert.NotEqual(t, "information_schema", schema)
			assert.NotEqual(t, "multigres", schema)
		}
	})

	t.Run("the rows describe the objects", func(t *testing.T) {
		relations := map[string]*schemacatalogpb.Relation{}
		for _, rel := range get().GetRelations() {
			if rel.GetSchemaName() == "sc_e2e" {
				relations[rel.GetName()] = rel
			}
		}
		require.Len(t, relations, 3, "parent, child and the view; the enum is not a relation")

		child := relations["child"]
		require.NotNil(t, child)
		assert.Equal(t, schemacatalogpb.RelationKind_RELATION_KIND_ORDINARY_TABLE, child.GetKind())
		assert.Equal(t, schemacatalogpb.RelationPersistence_RELATION_PERSISTENCE_PERMANENT, child.GetPersistence())
		assert.True(t, child.GetRowSecurity())
		assert.False(t, child.GetForceRowSecurity())
		assert.Empty(t, child.GetViewDefinition())

		columns := map[string]*schemacatalogpb.Column{}
		var names []string
		var numbers []int32
		for _, col := range child.GetColumns() {
			columns[col.GetName()] = col
			names = append(names, col.GetName())
			numbers = append(numbers, col.GetAttributeNumber())
		}
		assert.Equal(t, []string{"id", "parent_id", "name", "qty", "doubled", "feeling"}, names)
		assert.Equal(t, []int32{1, 2, 3, 4, 5, 7}, numbers, "the dropped column's number is skipped")

		id := columns["id"]
		assert.Equal(t, uint32(20), id.GetTypeOid())
		assert.Equal(t, "bigint", id.GetTypeName())
		assert.Equal(t, int32(-1), id.GetTypeModifier())
		assert.True(t, id.GetTypeIsBuiltin())
		assert.True(t, id.GetNotNull())
		assert.Equal(t, schemacatalogpb.ColumnIdentity_COLUMN_IDENTITY_ALWAYS, id.GetIdentity())
		assert.Equal(t, schemacatalogpb.ColumnGenerated_COLUMN_GENERATED_NONE, id.GetGenerated())
		assert.Zero(t, id.GetCollationOid())

		name := columns["name"]
		assert.Equal(t, "'anon'::text", name.GetDefaultExpression())
		assert.NotZero(t, name.GetCollationOid(), "text is collatable")
		assert.Equal(t, schemacatalogpb.ColumnIdentity_COLUMN_IDENTITY_NONE, name.GetIdentity())

		assert.Equal(t, "1", columns["qty"].GetDefaultExpression())
		assert.False(t, columns["qty"].GetNotNull())

		doubled := columns["doubled"]
		assert.Equal(t, schemacatalogpb.ColumnGenerated_COLUMN_GENERATED_STORED, doubled.GetGenerated())
		assert.Equal(t, "(qty * 2)", doubled.GetGenerationExpression())
		assert.Empty(t, doubled.GetDefaultExpression())

		feeling := columns["feeling"]
		assert.False(t, feeling.GetTypeIsBuiltin(), "an enum is a user-defined type")
		assert.GreaterOrEqual(t, feeling.GetTypeOid(), uint32(16384))
		assert.Equal(t, "sc_e2e.mood", feeling.GetTypeName(), "user types are schema-qualified under the pinned search_path")

		indexes := map[string]*schemacatalogpb.Index{}
		for _, idx := range child.GetIndices() {
			indexes[idx.GetName()] = idx
		}
		require.Len(t, indexes, 3)
		partial := indexes["child_name_active_key"]
		require.NotNil(t, partial)
		assert.True(t, partial.GetUnique())
		assert.False(t, partial.GetPrimary())
		assert.True(t, partial.GetImmediate())
		assert.True(t, partial.GetValid())
		assert.False(t, partial.GetNullsNotDistinct())
		assert.Equal(t, []int32{3}, partial.GetKeyAttributeNumbers())
		assert.Equal(t, []int32{4}, partial.GetIncludedAttributeNumbers())
		assert.Empty(t, partial.GetExpressions())
		assert.Equal(t, "(qty > 1)", partial.GetPredicate())
		assert.Contains(t, partial.GetDefinition(), "CREATE UNIQUE INDEX child_name_active_key ON sc_e2e.child")

		expression := indexes["child_lower_name_idx"]
		require.NotNil(t, expression)
		assert.False(t, expression.GetUnique())
		assert.Equal(t, []int32{0, 2}, expression.GetKeyAttributeNumbers())
		assert.Equal(t, []string{"lower(name)"}, expression.GetExpressions())
		assert.Empty(t, expression.GetPredicate())

		pkey := indexes["child_pkey"]
		require.NotNil(t, pkey)
		assert.True(t, pkey.GetUnique())
		assert.True(t, pkey.GetPrimary())
		assert.Equal(t, []int32{1}, pkey.GetKeyAttributeNumbers())

		constraints := map[string]*schemacatalogpb.Constraint{}
		for _, con := range child.GetConstraints() {
			constraints[con.GetName()] = con
		}
		check := constraints["child_qty_check"]
		require.NotNil(t, check)
		assert.Equal(t, schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_CHECK, check.GetType())
		assert.Equal(t, []string{"qty"}, check.GetColumns())
		assert.Equal(t, "CHECK ((qty > 0))", check.GetDefinition())

		fk := constraints["child_parent_id_fkey"]
		require.NotNil(t, fk)
		assert.Equal(t, schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_FOREIGN_KEY, fk.GetType())
		assert.Equal(t, []string{"parent_id"}, fk.GetColumns())
		assert.True(t, fk.GetDeferrable())
		assert.True(t, fk.GetInitiallyDeferred())
		assert.Equal(t, "sc_e2e", fk.GetReferencedSchemaName())
		assert.Equal(t, "parent", fk.GetReferencedName())
		assert.Equal(t, []string{"id"}, fk.GetReferencedColumns())
		assert.Empty(t, fk.GetIndexName())
		assert.Contains(t, fk.GetDefinition(), "REFERENCES sc_e2e.parent(id)")

		pk := constraints["child_pkey"]
		require.NotNil(t, pk)
		assert.Equal(t, schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_PRIMARY_KEY, pk.GetType())
		assert.Equal(t, []string{"id"}, pk.GetColumns())
		assert.Equal(t, "child_pkey", pk.GetIndexName())
		assert.False(t, pk.GetDeferrable())
		assert.Empty(t, pk.GetReferencedName())

		view := relations["child_names"]
		require.NotNil(t, view)
		assert.Equal(t, schemacatalogpb.RelationKind_RELATION_KIND_VIEW, view.GetKind())
		assert.Contains(t, view.GetViewDefinition(), "FROM sc_e2e.child")
		assert.Len(t, view.GetColumns(), 2)
		assert.Empty(t, view.GetIndices())
	})

	t.Run("a pooler that is not the primary refuses", func(t *testing.T) {
		ctx := utils.WithTimeout(t, 30*time.Second)
		_, err := standby.GetSchemaCatalog(ctx, &multipoolermanagerdatapb.GetSchemaCatalogRequest{})
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err), "got %v", err)
	})
}
