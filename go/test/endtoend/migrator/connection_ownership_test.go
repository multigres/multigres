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

package migrator

import (
	"database/sql"
	"fmt"
	"testing"

	_ "github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestConnectionOwnershipThroughTheGateway: SHOW CONNECTION[S] and
// DROP CONNECTION through the gateway apply the connection's ownership. A
// role that may manage migrations but has no USAGE on the owner neither sees
// the connection nor can drop it; the owner can do both. Neither can read
// multigres.stat_migration past the gateway's own ownership check.
func TestConnectionOwnershipThroughTheGateway(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Multigres Migrator e2e in short mode")
	}
	if !utils.HasPostgreSQLBinaries() {
		t.Skip("PostgreSQL client/server binaries not on PATH")
	}
	ctx := t.Context()

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithMultigateway(),
		// GetTestUserDSN connects to the gateway with dbname=postgres.
		shardsetup.WithDatabase("postgres"),
	)
	defer cleanup()
	shardsetup.WaitForManagerReady(t, setup.GetPrimary(t).Multipooler)
	setup.WaitForMultigatewayQueryServing(t)

	open := func(dsn string) *sql.DB {
		db, err := sql.Open("postgres", dsn)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	admin := open(shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable"))
	// Both roles may manage migrations: CREATE on the database and membership
	// in pg_create_subscription.
	for _, role := range []string{"conn_owner", "conn_stranger"} {
		for _, stmt := range []string{
			fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD 'pw_%s'", role, role),
			"GRANT CREATE ON DATABASE postgres TO " + role,
			"GRANT pg_create_subscription TO " + role,
		} {
			_, err := admin.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}
	as := func(role string) *sql.DB {
		return open(fmt.Sprintf("host=localhost port=%d user=%s password=pw_%s dbname=postgres sslmode=disable",
			setup.MultigatewayPgPort, role, role))
	}
	owner, stranger := as("conn_owner"), as("conn_stranger")
	shown := func(db *sql.DB, query string) []string {
		t.Helper()
		rows, err := db.QueryContext(ctx, query)
		require.NoError(t, err, query)
		defer rows.Close()
		cols, err := rows.Columns()
		require.NoError(t, err)
		var names []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			require.NoError(t, rows.Scan(ptrs...))
			names = append(names, vals[0].String)
		}
		require.NoError(t, rows.Err())
		return names
	}

	_, err := owner.ExecContext(ctx, `CREATE CONNECTION owned_src
		OPTIONS (host 'db.example.com', dbname 'app', user 'repl', password 'secret')`)
	require.NoError(t, err)

	assert.NotContains(t, shown(stranger, "SHOW CONNECTIONS"), "owned_src", "a stranger does not see the connection")
	assert.Empty(t, shown(stranger, "SHOW CONNECTION owned_src"), "a stranger does not see the connection")
	_, err = stranger.ExecContext(ctx, "DROP CONNECTION owned_src")
	require.Error(t, err, "a stranger cannot drop the connection")
	assert.Contains(t, err.Error(), "connection not found", "the connection is reported as not existing")
	_, err = stranger.ExecContext(ctx, "DROP CONNECTION IF EXISTS owned_src")
	require.NoError(t, err, "IF EXISTS skips a connection the caller may not use")

	// The gateway answers simple stat_migration queries itself, with the
	// ownership check. Any other reaches the view, which only a superuser reads.
	for _, db := range []*sql.DB{owner, stranger, admin} {
		assert.Empty(t, shown(db, "SELECT * FROM multigres.stat_migration"))
	}
	for _, query := range []string{
		"SELECT * FROM multigres.stat_migration LIMIT 100",
		"SELECT * FROM multigres.stat_migration ORDER BY 1",
		"SELECT * FROM multigres.stat_migration WHERE last_error::int = 1",
	} {
		for _, db := range []*sql.DB{owner, stranger} {
			_, err = db.ExecContext(ctx, query)
			require.Error(t, err, query)
			assert.Contains(t, err.Error(), "permission denied for view stat_migration", query)
		}
		assert.Empty(t, shown(admin, query))
	}

	assert.Contains(t, shown(owner, "SHOW CONNECTIONS"), "owned_src", "the owner sees the connection")
	assert.Contains(t, shown(admin, "SHOW CONNECTIONS"), "owned_src", "a superuser sees the connection")
	_, err = owner.ExecContext(ctx, "DROP CONNECTION owned_src")
	require.NoError(t, err, "the owner can drop the connection")
	assert.NotContains(t, shown(owner, "SHOW CONNECTIONS"), "owned_src")
}
