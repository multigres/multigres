// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package migration

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
)

func TestDiffTables(t *testing.T) {
	found := []SourceTable{{Schema: "public", Name: "orders"}, {Schema: "app", Name: "items"}, {Schema: "public", Name: "users"}}

	missing, extra := diffTables(found, []string{"public.users", "public.orders", "app.items"})
	assert.Empty(t, missing, "the members are the tables found, in any order")
	assert.Empty(t, extra)

	missing, extra = diffTables(found, []string{"public.orders", "public.gone", "public.gone", "app.archived"})
	assert.Equal(t, []string{"app.items", "public.users"}, missing, "tables found that are not members")
	assert.Equal(t, []string{"app.archived", "public.gone"}, extra, "members not found, once each")

	missing, extra = diffTables(nil, nil)
	assert.Empty(t, missing)
	assert.Empty(t, extra)
}

func TestSourceTable_QualifiedName(t *testing.T) {
	assert.Equal(t, "app.items", SourceTable{Schema: "app", Name: "items"}.QualifiedName())
}

func TestTableSelector_Validate(t *testing.T) {
	for _, s := range []TableSelector{
		{Kind: SelectorAllTables},
		{Kind: SelectorSchema, Schema: "app"},
		{Kind: SelectorTable, Schema: "app", Table: "items"},
	} {
		assert.NoError(t, s.Validate(), "%+v", s)
	}
	for _, s := range []TableSelector{
		{Kind: SelectorAllTables, Schema: "app"},
		{Kind: SelectorSchema},
		{Kind: SelectorSchema, Schema: "app", Table: "items"},
		{Kind: SelectorTable, Schema: "app"},
		{Kind: SelectorTable, Table: "items"},
		{Kind: "sequence", Schema: "app"},
	} {
		assert.Error(t, s.Validate(), "%+v", s)
	}
}

func TestSelectorSchemas(t *testing.T) {
	schemas, err := selectorSchemas(SchemaSelectors([]string{"public", "app", "public"}))
	require.NoError(t, err)
	assert.Equal(t, []string{"public", "app"}, schemas, "in order, once each")

	_, err = selectorSchemas(nil)
	assert.Error(t, err)
	_, err = selectorSchemas([]TableSelector{{Kind: SelectorSchema}})
	assert.ErrorContains(t, err, "names a schema")

	_, err = selectorSchemas([]TableSelector{{Kind: SelectorSchema, Schema: "app"}, {Kind: SelectorAllTables}})
	var diag *mterrors.PgDiagnostic
	require.ErrorAs(t, err, &diag, "only schemas are resolved")
	assert.Equal(t, mterrors.PgSSFeatureNotSupported, diag.Code)

	for _, schema := range []string{"pg_catalog", "information_schema", "pg_toast", "pg_temp_3", "pg_toast_temp_3", "multigres"} {
		_, err = selectorSchemas(SchemaSelectors([]string{"app", schema}))
		assert.ErrorContains(t, err, fmt.Sprintf("schema %q", schema), "a reserved schema is never resolved")
	}
}

func TestReservedSchemaDetail(t *testing.T) {
	for schema, detail := range map[string]string{
		"pg_catalog":         "This operation is not supported for system schemas.",
		"information_schema": "This operation is not supported for system schemas.",
		"pg_toast":           "This operation is not supported for system schemas.",
		"pg_temp_3":          "Temporary schemas cannot be replicated.",
		"pg_toast_temp_3":    "Temporary schemas cannot be replicated.",
		"multigres":          "The multigres schema holds the Multigres catalog.",
		"public":             "",
		"app":                "",
		"PG_CATALOG":         "",
		"pgx":                "",
	} {
		assert.Equal(t, detail, ReservedSchemaDetail(schema), schema)
	}
}

func TestSourceTables_EmptySchemas(t *testing.T) {
	r := &SourceTables{
		Schemas:        []string{"public", "app", "billing", "gone"},
		MissingSchemas: []string{"gone"},
		Tables:         []SourceTable{{Schema: "public", Name: "orders"}, {Schema: "public", Name: "users"}},
	}
	assert.Equal(t, []string{"app", "billing"}, r.EmptySchemas(), "a missing schema is not also empty")
	r.Tables = append(r.Tables, SourceTable{Schema: "app", Name: "items"}, SourceTable{Schema: "billing", Name: "invoices"})
	assert.Empty(t, r.EmptySchemas())
}
