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

package manager

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	schemacatalogpb "github.com/multigres/multigres/go/pb/schemacatalog"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

// expectSchemaCatalogRead registers the statements of one schema catalog
// read. The token statement is registered first: it mentions the catalogs the
// other statements are matched by.
func (env *tableGroupTestEnv) expectSchemaCatalogRead() {
	env.expect("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY", nil, nil)
	env.expect("set_config\\('search_path'", []string{"set_config"}, [][]any{{"pg_catalog, pg_temp"}})
	env.expect("sha256", []string{"encode"}, [][]any{{"abc123"}})
	env.expect("pg_get_viewdef", nil, [][]any{
		{"public", "t", "r", "p", "f", "f", ""},
		{"public", "v", "v", "p", "t", "t", " SELECT 1;"},
	})
	env.expect("FROM pg_catalog.pg_attribute a", nil, [][]any{
		{"public", "t", 1, "id", 23, -1, "integer", 0, "t", "", "d", ""},
		{"public", "t", 3, "kind", 16400, -1, "public.kind", 0, "f", "", "", "'a'::public.kind"},
		{"public", "t", 4, "twice", 23, -1, "integer", 0, "f", "s", "", "(id * 2)"},
	})
	env.expect("FROM pg_catalog.pg_index i", nil, [][]any{
		{"public", "t", "t_expr_key", "t", "f", "t", "f", "t", 2, "[0,1,3]", `["lower((kind)::text)"]`, "(id > 0)", "CREATE UNIQUE INDEX ..."},
	})
	env.expect("FROM pg_catalog.pg_constraint k", nil, [][]any{
		{"public", "t", "t_fk", "f", "t", "f", "FOREIGN KEY ...", `["id"]`, "", "public", "other", `["other_id"]`},
		{"public", "t", "t_pkey", "p", "f", "f", "PRIMARY KEY (id)", `["id"]`, "t_pkey", "", "", "[]"},
	})
}

// TestGetSchemaCatalog_Primary: the elected primary of any shard, not only
// the catalog shard, answers with the token and the relations of one
// transaction.
func TestGetSchemaCatalog_Primary(t *testing.T) {
	env := newTableGroupTestEnv(t, "sales", "0-80")
	t.Cleanup(func() { require.NoError(t, env.ts.Close()) })
	env.expectPrimary()
	env.expectSchemaCatalogRead()

	resp, err := env.pm.GetSchemaCatalog(t.Context(), &multipoolermanagerdatapb.GetSchemaCatalogRequest{})
	require.NoError(t, err)
	assert.Equal(t, "abc123", resp.GetSchemaToken())
	assert.Equal(t, env.pm.stateManager.RoutingState().GetRule(), resp.GetConsensusRule(), "the rule this pooler is the primary under")
	assert.NotNil(t, resp.GetConsensusRule())

	// The isolation level comes first, then the pins, the token and the
	// rows, so all of them read one snapshot under the pinned settings.
	marks := []string{"SET TRANSACTION", "set_config", "sha256", "pg_get_viewdef", "FROM pg_catalog.pg_attribute a", "FROM pg_catalog.pg_index i", "FROM pg_catalog.pg_constraint k"}
	var order []string
	for _, q := range env.queries {
		for _, mark := range marks {
			if strings.Contains(q, mark) {
				order = append(order, mark)
				break
			}
		}
	}
	assert.Equal(t, marks, order)

	require.Len(t, resp.GetRelations(), 2)
	table, view := resp.GetRelations()[0], resp.GetRelations()[1]
	assert.Equal(t, schemacatalogpb.RelationKind_RELATION_KIND_ORDINARY_TABLE, table.GetKind())
	assert.Equal(t, schemacatalogpb.RelationPersistence_RELATION_PERSISTENCE_PERMANENT, table.GetPersistence())
	assert.Equal(t, schemacatalogpb.RelationKind_RELATION_KIND_VIEW, view.GetKind())
	assert.True(t, view.GetRowSecurity())
	assert.True(t, view.GetForceRowSecurity())
	assert.Equal(t, " SELECT 1;", view.GetViewDefinition())

	require.Len(t, table.GetColumns(), 3)
	id, kind, twice := table.GetColumns()[0], table.GetColumns()[1], table.GetColumns()[2]
	assert.True(t, id.GetTypeIsBuiltin())
	assert.True(t, id.GetNotNull())
	assert.Equal(t, schemacatalogpb.ColumnIdentity_COLUMN_IDENTITY_BY_DEFAULT, id.GetIdentity())
	assert.Equal(t, schemacatalogpb.ColumnGenerated_COLUMN_GENERATED_NONE, id.GetGenerated())
	assert.Equal(t, int32(3), kind.GetAttributeNumber())
	assert.Equal(t, uint32(16400), kind.GetTypeOid())
	assert.False(t, kind.GetTypeIsBuiltin(), "an OID from 16384 on is not a builtin type")
	assert.Equal(t, "'a'::public.kind", kind.GetDefaultExpression())
	assert.Empty(t, kind.GetGenerationExpression())
	assert.Equal(t, schemacatalogpb.ColumnGenerated_COLUMN_GENERATED_STORED, twice.GetGenerated())
	assert.Equal(t, "(id * 2)", twice.GetGenerationExpression())
	assert.Empty(t, twice.GetDefaultExpression(), "a generated column's expression is not a default")

	require.Len(t, table.GetIndices(), 1)
	idx := table.GetIndices()[0]
	assert.Equal(t, []int32{0, 1}, idx.GetKeyAttributeNumbers())
	assert.Equal(t, []int32{3}, idx.GetIncludedAttributeNumbers())
	assert.Equal(t, []string{"lower((kind)::text)"}, idx.GetExpressions())
	assert.Equal(t, "(id > 0)", idx.GetPredicate())
	assert.True(t, idx.GetUnique())
	assert.False(t, idx.GetPrimary())
	assert.True(t, idx.GetImmediate())
	assert.True(t, idx.GetValid())

	require.Len(t, table.GetConstraints(), 2)
	fk, pk := table.GetConstraints()[0], table.GetConstraints()[1]
	assert.Equal(t, schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_FOREIGN_KEY, fk.GetType())
	assert.True(t, fk.GetDeferrable())
	assert.Equal(t, "public", fk.GetReferencedSchemaName())
	assert.Equal(t, "other", fk.GetReferencedName())
	assert.Equal(t, []string{"other_id"}, fk.GetReferencedColumns())
	assert.Equal(t, schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_PRIMARY_KEY, pk.GetType())
	assert.Equal(t, "t_pkey", pk.GetIndexName())
	assert.Equal(t, []string{"id"}, pk.GetColumns())
}

// TestGetSchemaCatalog_NotPrimary: a pooler whose postgres is in recovery
// answers FAILED_PRECONDITION and reads nothing; a failed recovery probe says
// nothing about the role and is UNAVAILABLE.
func TestGetSchemaCatalog_NotPrimary(t *testing.T) {
	t.Run("standby", func(t *testing.T) {
		env := newTableGroupTestEnv(t, "sales", "0-80")
		t.Cleanup(func() { require.NoError(t, env.ts.Close()) })
		env.qs.AddQueryPattern("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{true}}))

		resp, err := env.pm.GetSchemaCatalog(t.Context(), &multipoolermanagerdatapb.GetSchemaCatalogRequest{})
		require.Error(t, err)
		assert.Nil(t, resp)
		assert.True(t, isRoleMismatch(err))
		assert.Equal(t, codes.FailedPrecondition, status.Code(mterrors.ToGRPC(err)))
		assert.Empty(t, env.queries, "nothing is read")
	})
	t.Run("recovery state unknown", func(t *testing.T) {
		env := newTableGroupTestEnv(t, "sales", "0-80")
		t.Cleanup(func() { require.NoError(t, env.ts.Close()) })
		env.qs.AddQueryPatternWithError("SELECT pg_is_in_recovery", errors.New("connection refused"))

		_, err := env.pm.GetSchemaCatalog(t.Context(), &multipoolermanagerdatapb.GetSchemaCatalogRequest{})
		require.Error(t, err)
		assert.False(t, isRoleMismatch(err))
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
	})
}
