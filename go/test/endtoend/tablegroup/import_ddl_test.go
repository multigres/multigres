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

package tablegroup

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestSchemaChangesRefusedDuringImport checks that the gateway refuses schema
// and role changes while the catalog has an unfinished import, lets everything else
// through, and allows both again once the import ends. The import
// is a catalog fixture: its operation row and an advanced routing_version,
// what creating an import and ending it write.
func TestSchemaChangesRefusedDuringImport(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end import DDL test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithMultigatewayExtraArgs("--enable-tablegroup-ddl"),
	)
	defer cleanup()
	setup.WaitForMultigatewayQueryServing(t)

	catalog := connectToCatalog(t, setup)
	defer catalog.Close()
	gw := newNoticeConn(t, setup)
	require.NoError(t, gw.exec(t, "CREATE TABLE orders (id int PRIMARY KEY)"))

	const operation = "5b0f3c2a-7d1e-4c8a-9f00-000000000001"
	execCatalogTx(t, catalog,
		fmt.Sprintf(`INSERT INTO multigres.operation (operation_id, kind, state) VALUES ('%s', 'import', 'preparing')`, operation),
		`UPDATE multigres.catalog_state SET routing_version = routing_version + 1`)

	refused := func(err error) bool {
		var pgErr *pgconn.PgError
		return errors.As(err, &pgErr) && pgErr.Code == "55000"
	}
	require.Eventually(t, func() bool {
		return refused(gw.exec(t, "ALTER TABLE orders ADD COLUMN v text"))
	}, 30*time.Second, 250*time.Millisecond, "the gateway refuses schema changes once its snapshot has the import")
	pgErr := requirePgCode(t, gw.exec(t, "CREATE TABLE items (id int PRIMARY KEY)"), "55000")
	assert.Equal(t, "schema changes are not allowed while a migration imports into this database", pgErr.Message)
	assert.Contains(t, pgErr.Detail, operation)
	assert.Contains(t, pgErr.Hint, "DROP MIGRATION ... FORCE")

	pgErr = requirePgCode(t, gw.exec(t, "CREATE ROLE import_ddl_app LOGIN"), "55000")
	assert.Equal(t, "role changes are not allowed while a migration imports into this database", pgErr.Message)
	assert.Contains(t, pgErr.Detail, operation)

	require.NoError(t, gw.exec(t, "INSERT INTO orders VALUES (1)"), "data changes go on")
	_ = requirePgCode(t, gw.exec(t, "DROP TABLE orders"), "55000")
	require.NoError(t, gw.exec(t, "CREATE TEMP TABLE scratch (id int)"), "temporary objects last only for the session")
	require.NoError(t, gw.exec(t, "DROP TABLE scratch"), "and can be dropped")
	require.NoError(t, gw.exec(t, "CREATE TEMP TABLE scratch (id int)"))
	require.NoError(t, gw.conn.PgConn().ExecParams(t.Context(), "DROP TABLE scratch", nil, nil, nil, nil).Read().Err, "in the extended protocol too")
	require.NoError(t, gw.exec(t, "CREATE TEMP TABLE scratch (id int)"))
	_ = requirePgCode(t, gw.exec(t, "DROP TABLE orders"), "42P01")
	pgErr = requirePgCode(t, gw.exec(t, "DROP TABLE IF EXISTS scratch"), "55000")
	assert.Contains(t, pgErr.Hint, "pg_temp")
	require.NoError(t, gw.exec(t, "DROP TABLE IF EXISTS pg_temp.scratch"))
	require.NoError(t, gw.exec(t, "SELECT count(*) FROM orders"), "a permanent table is not dropped")

	execCatalogTx(t, catalog,
		fmt.Sprintf(`UPDATE multigres.operation SET state = 'failed' WHERE operation_id = '%s'`, operation),
		`UPDATE multigres.catalog_state SET routing_version = routing_version + 1`)
	require.Eventually(t, func() bool {
		return gw.exec(t, "CREATE TABLE items (id int PRIMARY KEY)") == nil
	}, 30*time.Second, 250*time.Millisecond, "schema changes are allowed again once the import ends")
	require.NoError(t, gw.exec(t, "CREATE ROLE import_ddl_app LOGIN"), "and so are role changes")
}
