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
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
)

// TestResolveSourceTables_RealPostgres resolves a schema on a real server as a
// role whose own settings put a schema of its own ahead of pg_catalog in the
// search_path. That schema has tables named pg_class and pg_namespace that
// describe a table the database does not have. The resolution must read the
// real catalog.
func TestResolveSourceTables_RealPostgres(t *testing.T) {
	port := startTestPostgres(t)
	ctx := context.Background()

	admin, err := pgx.Connect(ctx, pgDSN(port, "postgres", "postgres"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(ctx) })
	for _, stmt := range []string{
		`CREATE ROLE ext LOGIN`,
		`CREATE SCHEMA app AUTHORIZATION ext`,
		`CREATE SCHEMA app_empty AUTHORIZATION ext`,
		`CREATE SCHEMA shadow AUTHORIZATION ext`,
		`CREATE SCHEMA odd AUTHORIZATION ext`,
		`CREATE TABLE app.audit (id int)`, // owned by postgres, not ext
		`SET ROLE ext`,
		`CREATE TABLE app.orders (id int PRIMARY KEY)`,
		`CREATE TABLE app.items (id int PRIMARY KEY)`,
		`CREATE UNLOGGED TABLE app.scratch (id int)`,
		`CREATE TABLE app.events (id int, at date) PARTITION BY RANGE (at)`,
		`CREATE TABLE app.events_2026 PARTITION OF app.events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')`,
		`CREATE TABLE app.ext_tab (id int)`,
		`CREATE TABLE odd."a.b" (id int)`,
		`CREATE TABLE shadow.pg_namespace (oid oid, nspname name)`,
		`CREATE TABLE shadow.pg_class (oid oid, relname name, relnamespace oid, relkind "char", relowner oid,
			relispartition bool, relpersistence "char")`,
		`INSERT INTO shadow.pg_namespace VALUES (1, 'app')`,
		`INSERT INTO shadow.pg_class VALUES (2, 'victim', 1, 'r', (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = 'ext'), false, 'p')`,
		`RESET ROLE`,
		// Any extension's table is left out; plpgsql is always installed.
		`ALTER EXTENSION plpgsql ADD TABLE app.ext_tab`,
		`ALTER ROLE ext SET search_path = shadow, pg_catalog`,
	} {
		_, err := admin.Exec(ctx, stmt)
		require.NoError(t, err, stmt)
	}

	resolved, err := ResolveSourceTables(ctx, infoOf(pgDSN(port, "ext", "postgres")),
		SchemaSelectors([]string{"app", "app_empty", "nope", "app"}))
	require.NoError(t, err)
	assert.Equal(t, []string{"app", "app_empty", "nope"}, resolved.Schemas)
	assert.Equal(t, []string{"nope"}, resolved.MissingSchemas)
	assert.Equal(t, []SourceTable{
		{Schema: "app", Name: "events", Partitioned: true},
		{Schema: "app", Name: "items"},
		{Schema: "app", Name: "orders"},
		{Schema: "app", Name: "scratch"},
	}, resolved.Tables, "the role's tables in the real catalog, not the ones its search_path shows")
	assert.Equal(t, []SourcePartition{{Name: "app.events_2026", Parent: "app.events"}}, resolved.Partitions)
	assert.Equal(t, []string{"app.audit"}, resolved.NotOwned)
	assert.Equal(t, []string{"app.scratch"}, resolved.Unlogged)
	assert.Equal(t, []string{"app.ext_tab"}, resolved.ExtensionOwned, "the role's table that is an extension's")
	assert.Equal(t, []string{"app_empty"}, resolved.EmptySchemas())

	diff, err := DiffSourceTables(ctx, infoOf(pgDSN(port, "ext", "postgres")),
		SchemaSelectors([]string{"app"}), []string{"app.orders", "app.items", "app.gone"})
	require.NoError(t, err)
	assert.Equal(t, []string{"app.events", "app.scratch"}, diff.Missing)
	assert.Equal(t, []string{"app.gone"}, diff.Extra)
	assert.Equal(t, []string{"app.audit"}, diff.NotOwned)
	assert.Equal(t, []string{"app.scratch"}, diff.Unlogged)

	_, err = ResolveSourceTables(ctx, infoOf(pgDSN(port, "ext", "postgres")), SchemaSelectors([]string{"odd"}))
	var diag *mterrors.PgDiagnostic
	require.ErrorAs(t, err, &diag, "a table whose name has a dot cannot be carried")
	assert.Equal(t, mterrors.PgSSFeatureNotSupported, diag.Code)
	assert.Contains(t, diag.Message, `"odd.a.b"`)
}
