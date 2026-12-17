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
)

// The resolution and the diff read pg_class as the connection's role, so
// what counts as owned, a partition, unlogged or an extension member only
// shows against a real server.
func TestResolveSourceTables_RealPostgres(t *testing.T) {
	port := startTestPostgres(t)
	ctx := context.Background()

	admin, err := pgx.Connect(ctx, pgDSN(port, "postgres", "postgres"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	for _, stmt := range []string{
		`CREATE ROLE app_owner LOGIN`,
		`CREATE ROLE someone_else`,
		`CREATE SCHEMA app AUTHORIZATION app_owner`,
		`CREATE SCHEMA billing AUTHORIZATION app_owner`,
		`SET ROLE app_owner`,
		`CREATE TABLE app.items (id int PRIMARY KEY)`,
		`CREATE TABLE app.orders (id int, at date) PARTITION BY RANGE (at)`,
		`CREATE TABLE app.orders_2026 PARTITION OF app.orders FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')`,
		`CREATE UNLOGGED TABLE app.scratch (id int)`,
		`CREATE TABLE app.ext_data (id int)`,
		`CREATE TABLE app.theirs (id int)`,
		`RESET ROLE`,
		`ALTER TABLE app.theirs OWNER TO someone_else`,
		// Make app.ext_data a member of an extension, as if CREATE EXTENSION
		// had made it.
		`ALTER EXTENSION plpgsql ADD TABLE app.ext_data`,
	} {
		_, err := admin.Exec(ctx, stmt)
		require.NoError(t, err, stmt)
	}

	conn := infoOf(pgDSN(port, "app_owner", "postgres"))
	selectors := SchemaSelectors([]string{"app", "billing", "gone"})

	got, err := ResolveSourceTables(ctx, conn, selectors)
	require.NoError(t, err)
	assert.Equal(t, []string{"app", "billing", "gone"}, got.Schemas)
	assert.Equal(t, []string{"gone"}, got.MissingSchemas)
	assert.Equal(t, []SourceTable{
		{Schema: "app", Name: "items"},
		{Schema: "app", Name: "orders", Partitioned: true},
		{Schema: "app", Name: "scratch"},
	}, got.Tables, "owned tables, without the partition and the extension member")
	assert.Equal(t, []SourcePartition{{Name: "app.orders_2026", Parent: "app.orders"}}, got.Partitions)
	assert.Equal(t, []string{"app.ext_data"}, got.ExtensionOwned)
	assert.Equal(t, []string{"app.scratch"}, got.Unlogged)
	assert.Equal(t, []string{"app.theirs"}, got.NotOwned)
	assert.Equal(t, []string{"billing"}, got.EmptySchemas())

	missing, extra, err := DiffSourceTables(ctx, conn, selectors, []string{"app.items", "app.dropped"})
	require.NoError(t, err)
	assert.Equal(t, []string{"app.orders", "app.scratch"}, missing)
	assert.Equal(t, []string{"app.dropped"}, extra)

	_, _, err = DiffSourceTables(ctx, conn, []TableSelector{{Kind: SelectorAllTables}}, nil)
	assert.Error(t, err, "only schema selectors are resolved")

	_, err = ResolveSourceTables(ctx, infoOf(pgDSN(port, "no_such_role", "postgres")), selectors)
	assert.Error(t, err, "a role that cannot connect")
}
