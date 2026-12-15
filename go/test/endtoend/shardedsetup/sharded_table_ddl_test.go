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

package shardedsetup

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// These tests create and drop sharded tables through the gateway, as a client
// does: CREATE TABLE ... PRIMARY SHARD KEY ... TABLEGROUP and DROP TABLE. Each
// uses table names of its own (ddl_*), and drops what it creates.

// gatewayDB opens a connection pool to the setup's gateway as the test user.
func gatewayDB(t *testing.T, setup *shardsetup.ShardSetup) *sql.DB {
	t.Helper()
	db, err := sql.Open("postgres", shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}

// dropAtCleanup drops the sharded or regular tables public.names when the
// test ends, whatever state it left them in.
func dropAtCleanup(t *testing.T, db *sql.DB, names ...string) {
	t.Helper()
	t.Cleanup(func() {
		for _, name := range names {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			_, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS public."+pq.QuoteIdentifier(name))
			cancel()
			assert.NoError(t, err, "drop %s at cleanup", name)
		}
	})
}

// onShards reports, for each shard of tableGroup, whether its primary has a
// table public.name.
func onShards(t *testing.T, setup *shardsetup.ShardSetup, tableGroup, name string) map[string]bool {
	t.Helper()
	got := map[string]bool{}
	for _, sh := range setup.TableGroup(t, tableGroup).Shards {
		var exists bool
		require.NoError(t, sh.PrimaryDB(t).QueryRowContext(t.Context(),
			"SELECT to_regclass($1) IS NOT NULL", "public."+pq.QuoteIdentifier(name)).Scan(&exists), "shard %s", sh)
		got[sh.Name] = exists
	}
	return got
}

var (
	onBothCommerceShards = map[string]bool{"0-80": true, "80-inf": true}
	onNoCommerceShard    = map[string]bool{"0-80": false, "80-inf": false}
)

// inCatalog returns the catalog primary's row for public.name.
func inCatalog(t *testing.T, setup *shardsetup.ShardSetup, name string) (*shardingcatalog.Table, bool) {
	t.Helper()
	snap, err := shardingcatalog.New(setup.CatalogSnapshot(t.Context(), t))
	require.NoError(t, err)
	return snap.Table("public", name)
}

// requireGone checks that public.name is on no shard of commerce and not in
// the catalog.
func requireGone(t *testing.T, setup *shardsetup.ShardSetup, name string) {
	t.Helper()
	assert.Equal(t, onNoCommerceShard, onShards(t, setup, "commerce", name), "%s on the shards", name)
	_, ok := inCatalog(t, setup, name)
	assert.False(t, ok, "%s is in the catalog", name)
}

// requireSharded checks that public.name is on every shard of commerce and in
// the catalog.
func requireSharded(t *testing.T, setup *shardsetup.ShardSetup, name string) {
	t.Helper()
	assert.Equal(t, onBothCommerceShards, onShards(t, setup, "commerce", name), "%s on the shards", name)
	tbl, ok := inCatalog(t, setup, name)
	require.True(t, ok, "%s is not in the catalog", name)
	assert.Equal(t, "commerce", tbl.TableGroup().Name())
	assert.NotNil(t, tbl.PrimaryShardKey(), "%s has no primary shard key", name)
}

// requireSQLState checks that err is a PostgreSQL error with the SQLSTATE
// code, and returns it.
func requireSQLState(t *testing.T, err error, code string) *pq.Error {
	t.Helper()
	require.Error(t, err)
	var pqErr *pq.Error
	require.True(t, errors.As(err, &pqErr), "not a PostgreSQL error: %T %v", err, err)
	require.Equal(t, code, string(pqErr.Code), "message: %s", pqErr.Message)
	return pqErr
}

func TestCreateAndDropShardedTable(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	db := gatewayDB(t, setup)
	ctx := t.Context()
	dropAtCleanup(t, db, "ddl_orders")

	_, err := db.ExecContext(ctx, `CREATE TABLE ddl_orders (id bigint NOT NULL, note text, PRIMARY KEY (id), PRIMARY SHARD KEY (id)) TABLEGROUP commerce`)
	require.NoError(t, err)

	requireSharded(t, setup, "ddl_orders")
	tbl, _ := inCatalog(t, setup, "ddl_orders")
	key := tbl.PrimaryShardKey()
	assert.Equal(t, "ddl_orders_shard_key", key.Name(), "an unnamed key is named after its table")
	assert.Equal(t, []string{"id"}, key.Columns())
	assert.Equal(t, "hash", key.ShardIndex().Name())
	// The table is not on the catalog shard, where the gateway sends queries
	// until it routes them.
	var onDefault bool
	require.NoError(t, db.QueryRowContext(ctx, "SELECT to_regclass('public.ddl_orders') IS NOT NULL").Scan(&onDefault))
	assert.False(t, onDefault)
	// The shards got the table as written, without the sharding clauses.
	for _, sh := range setup.TableGroup(t, "commerce").Shards {
		var columns int
		require.NoError(t, sh.PrimaryDB(t).QueryRowContext(ctx,
			"SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'ddl_orders'").Scan(&columns))
		assert.Equal(t, 2, columns, "shard %s", sh)
	}

	// Again: refused, or skipped with IF NOT EXISTS.
	_, err = db.ExecContext(ctx, `CREATE TABLE ddl_orders (id bigint NOT NULL, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`)
	assert.Equal(t, `relation "ddl_orders" already exists`, requireSQLState(t, err, mterrors.PgSSDuplicateTable).Message)
	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS ddl_orders (id bigint NOT NULL, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`)
	require.NoError(t, err)
	requireSharded(t, setup, "ddl_orders")

	_, err = db.ExecContext(ctx, `DROP TABLE ddl_orders`)
	require.NoError(t, err)
	requireGone(t, setup, "ddl_orders")

	// Dropped, the name is an ordinary missing table again.
	_, err = db.ExecContext(ctx, `DROP TABLE ddl_orders`)
	_ = requireSQLState(t, err, mterrors.PgSSUndefinedTable)
	_, err = db.ExecContext(ctx, `DROP TABLE IF EXISTS ddl_orders`)
	require.NoError(t, err)
}

// A sharded table follows the transaction that creates or drops it.
func TestShardedTableDDLIsTransactional(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	db := gatewayDB(t, setup)
	ctx := t.Context()
	dropAtCleanup(t, db, "ddl_tx_a", "ddl_tx_b", "ddl_tx_c")
	create := func(name string) string {
		return "CREATE TABLE " + name + " (id bigint PRIMARY KEY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce"
	}

	// Rolled back: nothing is left anywhere.
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, create("ddl_tx_a"))
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, create("ddl_tx_b"))
	require.NoError(t, err)
	// Until the transaction commits nobody else sees the tables.
	requireGone(t, setup, "ddl_tx_a")
	require.NoError(t, tx.Rollback())
	requireGone(t, setup, "ddl_tx_a")
	requireGone(t, setup, "ddl_tx_b")

	// Committed: both tables exist, on the shards and in the catalog.
	tx, err = db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, create("ddl_tx_a"))
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, create("ddl_tx_b"))
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	requireSharded(t, setup, "ddl_tx_a")
	requireSharded(t, setup, "ddl_tx_b")

	// A drop is rolled back the same way.
	tx, err = db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "DROP TABLE ddl_tx_a, public.ddl_tx_b")
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())
	requireSharded(t, setup, "ddl_tx_a")
	requireSharded(t, setup, "ddl_tx_b")

	// One transaction can drop tables, create one, and drop what it created.
	tx, err = db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "DROP TABLE ddl_tx_a, public.ddl_tx_b")
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, create("ddl_tx_c"))
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "DROP TABLE ddl_tx_c")
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, create("ddl_tx_c"))
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	requireGone(t, setup, "ddl_tx_a")
	requireGone(t, setup, "ddl_tx_b")
	requireSharded(t, setup, "ddl_tx_c")

	// A statement that fails in the transaction takes the table with it,
	// even though the client then sends COMMIT.
	tx, err = db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, create("ddl_tx_a"))
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "SELECT 1/0")
	require.Error(t, err)
	_ = tx.Commit()
	requireGone(t, setup, "ddl_tx_a")
}

// Several statements in one simple-protocol message are one implicit
// transaction: they take effect together, or not at all.
func TestShardedTableDDLInAMultiStatementQuery(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	db := gatewayDB(t, setup)
	ctx := t.Context()
	dropAtCleanup(t, db, "ddl_multi_a", "ddl_multi_b")
	const (
		createA = `CREATE TABLE ddl_multi_a (id bigint PRIMARY KEY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`
		createB = `CREATE TABLE ddl_multi_b (id bigint PRIMARY KEY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`
	)

	_, err := db.ExecContext(ctx, createA+"; SELECT 1/0; "+createB)
	require.Error(t, err)
	requireGone(t, setup, "ddl_multi_a")
	requireGone(t, setup, "ddl_multi_b")

	_, err = db.ExecContext(ctx, createA+"; "+createB)
	require.NoError(t, err)
	requireSharded(t, setup, "ddl_multi_a")
	requireSharded(t, setup, "ddl_multi_b")

	_, err = db.ExecContext(ctx, "DROP TABLE ddl_multi_a; DROP TABLE ddl_multi_b")
	require.NoError(t, err)
	requireGone(t, setup, "ddl_multi_a")
	requireGone(t, setup, "ddl_multi_b")
}

// Parse, Describe, Bind and Execute as separate messages: the gateway answers
// the Describe itself, since PostgreSQL cannot parse the statement.
func TestShardedTableDDLOverTheExtendedProtocol(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	db := gatewayDB(t, setup)
	ctx := t.Context()
	dropAtCleanup(t, db, "ddl_prepared")

	create, err := db.PrepareContext(ctx, `CREATE TABLE ddl_prepared (id uuid NOT NULL, PRIMARY SHARD KEY by_id (id) USING hash) TABLEGROUP commerce`)
	require.NoError(t, err)
	defer create.Close()
	_, err = create.ExecContext(ctx)
	require.NoError(t, err)
	requireSharded(t, setup, "ddl_prepared")
	tbl, _ := inCatalog(t, setup, "ddl_prepared")
	assert.Equal(t, "by_id", tbl.PrimaryShardKey().Name())

	drop, err := db.PrepareContext(ctx, `DROP TABLE ddl_prepared`)
	require.NoError(t, err)
	defer drop.Close()
	_, err = drop.ExecContext(ctx)
	require.NoError(t, err)
	requireGone(t, setup, "ddl_prepared")
}

// TABLEGROUP "default" without a key is a regular table: it lives on the
// catalog shard and has no catalog row.
func TestCreateTableInTheDefaultTableGroup(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	db := gatewayDB(t, setup)
	ctx := t.Context()
	dropAtCleanup(t, db, "ddl_plain")

	_, err := db.ExecContext(ctx, `CREATE TABLE ddl_plain (id int PRIMARY KEY, v text) TABLEGROUP "default"`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "INSERT INTO ddl_plain VALUES (1, 'one')")
	require.NoError(t, err)
	var n int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM ddl_plain").Scan(&n))
	assert.Equal(t, 1, n)
	assert.Equal(t, onNoCommerceShard, onShards(t, setup, "commerce", "ddl_plain"))
	_, ok := inCatalog(t, setup, "ddl_plain")
	assert.False(t, ok, "a regular table has no catalog row")
}

// What a sharded table cannot be, and what else cannot be done to one, is
// refused with nothing left behind.
func TestShardedTableDDLRefusals(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	db := gatewayDB(t, setup)
	ctx := t.Context()
	dropAtCleanup(t, db, "ddl_ref_orders", "ddl_ref_new", "ddl_ref_plain")

	_, err := db.ExecContext(ctx, `CREATE TABLE ddl_ref_orders (id bigint PRIMARY KEY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `CREATE TABLE ddl_ref_plain (id bigint PRIMARY KEY)`)
	require.NoError(t, err)

	tests := []struct {
		name, sql, code, message string
	}{
		{"a key without a tablegroup", `CREATE TABLE ddl_ref_new (id bigint NOT NULL, PRIMARY SHARD KEY (id))`, mterrors.PgSSInvalidTableDefinition, `table "ddl_ref_new" has a PRIMARY SHARD KEY but no TABLEGROUP`},
		{"a tablegroup without a key", `CREATE TABLE ddl_ref_new (id bigint NOT NULL) TABLEGROUP commerce`, mterrors.PgSSInvalidTableDefinition, `table "ddl_ref_new" in tablegroup "commerce" must have a PRIMARY SHARD KEY`},
		{"an unknown tablegroup", `CREATE TABLE ddl_ref_new (id bigint NOT NULL, PRIMARY SHARD KEY (id)) TABLEGROUP ddl_nosuch`, mterrors.PgSSUndefinedObject, `tablegroup "ddl_nosuch" does not exist`},
		{"an unknown shard index", `CREATE TABLE ddl_ref_new (id bigint NOT NULL, PRIMARY SHARD KEY (id) USING ddl_nosuch) TABLEGROUP commerce`, mterrors.PgSSUndefinedObject, `shard index "ddl_nosuch" does not exist`},
		{"two key columns for the hash index", `CREATE TABLE ddl_ref_new (a bigint NOT NULL, b bigint NOT NULL, PRIMARY SHARD KEY (a, b)) TABLEGROUP commerce`, mterrors.PgSSFeatureNotSupported, `shard index "hash" takes one column, not 2`},
		{"a serial column", `CREATE TABLE ddl_ref_new (id bigserial, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`, mterrors.PgSSFeatureNotSupported, `column "id" of a sharded table cannot be a serial column: each shard would number its rows on its own`},
		{"a nullable key column", `CREATE TABLE ddl_ref_new (id bigint, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`, mterrors.PgSSInvalidTableDefinition, `column "id" of the primary shard key must be NOT NULL`},
		{"a key column type the index cannot map", `CREATE TABLE ddl_ref_new (id numeric(10,2) NOT NULL, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`, mterrors.PgSSFeatureNotSupported, `shard index "hash" does not support column "id" of type numeric(10,2)`},
		{"a statement PostgreSQL refuses on the shards", `CREATE TABLE ddl_ref_new (id bigint NOT NULL, v ddl_nosuch_type, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`, mterrors.PgSSUndefinedObject, `type "ddl_nosuch_type" does not exist`},
		{"the name of a regular table", `CREATE TABLE ddl_ref_plain (id bigint NOT NULL, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`, mterrors.PgSSDuplicateTable, `relation "ddl_ref_plain" already exists`},
		{"a regular table of a sharded table's name", `CREATE TABLE ddl_ref_orders (id bigint)`, mterrors.PgSSDuplicateTable, `relation "ddl_ref_orders" already exists`},
		{"the same with its schema", `CREATE TABLE public.ddl_ref_orders (id bigint)`, mterrors.PgSSDuplicateTable, `relation "ddl_ref_orders" already exists`},
		{"SELECT INTO a sharded table's name", `SELECT 1 AS id INTO ddl_ref_orders`, mterrors.PgSSDuplicateTable, `relation "ddl_ref_orders" already exists`},
		{"a view of a sharded table's name", `CREATE VIEW ddl_ref_orders AS SELECT 1 AS id`, mterrors.PgSSDuplicateTable, `relation "ddl_ref_orders" already exists`},
		{"renaming a table to a sharded table's name", `ALTER TABLE ddl_ref_plain RENAME TO ddl_ref_orders`, mterrors.PgSSDuplicateTable, `relation "ddl_ref_orders" already exists`},
		{"ALTER TABLE of a sharded table", `ALTER TABLE ddl_ref_orders ADD COLUMN note text`, mterrors.PgSSFeatureNotSupported, `ALTER TABLE is not supported on sharded table "public.ddl_ref_orders" yet`},
		{"the same with its schema", `ALTER TABLE public.ddl_ref_orders ADD COLUMN note text`, mterrors.PgSSFeatureNotSupported, `ALTER TABLE is not supported on sharded table "public.ddl_ref_orders" yet`},
		{"CREATE INDEX on a sharded table", `CREATE INDEX ON ddl_ref_orders (id)`, mterrors.PgSSFeatureNotSupported, `CREATE INDEX is not supported on sharded table "public.ddl_ref_orders" yet`},
		{"TRUNCATE of a sharded table", `TRUNCATE ddl_ref_plain, ddl_ref_orders`, mterrors.PgSSFeatureNotSupported, `TRUNCATE is not supported on sharded table "public.ddl_ref_orders" yet`},
		{"DROP VIEW of a sharded table", `DROP VIEW ddl_ref_orders`, mterrors.PgSSFeatureNotSupported, `DROP VIEW is not supported on sharded table "public.ddl_ref_orders" yet`},
		{"EXPLAIN ANALYZE of CREATE TABLE AS", `EXPLAIN ANALYZE CREATE TABLE ddl_ref_orders AS SELECT 1 AS id`, mterrors.PgSSDuplicateTable, `relation "ddl_ref_orders" already exists`},
		{"dropping a sharded table with a regular one", `DROP TABLE ddl_ref_orders, ddl_ref_plain`, mterrors.PgSSFeatureNotSupported, `DROP TABLE cannot drop a sharded table and another table in one statement: "public.ddl_ref_orders" is sharded and "public.ddl_ref_plain" is not`},
		{"dropping the schema of a sharded table", `DROP SCHEMA public CASCADE`, mterrors.PgSSFeatureNotSupported, `DROP SCHEMA is not supported on schema "public" while it has sharded tables: drop sharded table "public.ddl_ref_orders" first`},
		{"in a function body", `DO $$ BEGIN CREATE TABLE ddl_ref_new (id bigint NOT NULL, PRIMARY SHARD KEY (id)) TABLEGROUP commerce; END $$`, mterrors.PgSSFeatureNotSupported, `PRIMARY SHARD KEY and TABLEGROUP are not supported in a CREATE TABLE inside a function body`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := db.ExecContext(ctx, tt.sql)
			assert.Equal(t, tt.message, requireSQLState(t, err, tt.code).Message)
		})
	}
	// None of them left anything behind, and none of them harmed the tables
	// that were there.
	requireGone(t, setup, "ddl_ref_new")
	requireSharded(t, setup, "ddl_ref_orders")
	var n int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM ddl_ref_plain").Scan(&n))

	// A regular CREATE TABLE IF NOT EXISTS finds the sharded table's name
	// taken and is skipped, as for any other relation: nothing is created on
	// the catalog shard.
	for _, sql := range []string{
		`CREATE TABLE IF NOT EXISTS ddl_ref_orders (id bigint)`,
		`CREATE TABLE IF NOT EXISTS public.ddl_ref_orders (id bigint)`,
	} {
		_, err = db.ExecContext(ctx, sql)
		require.NoError(t, err, sql)
	}
	var onDefault bool
	require.NoError(t, db.QueryRowContext(ctx, "SELECT to_regclass('public.ddl_ref_orders') IS NOT NULL").Scan(&onDefault))
	assert.False(t, onDefault, "a skipped CREATE TABLE created a table")

	// The gateway is still free to take sharded DDL: no refusal above left
	// the catalog locked.
	_, err = db.ExecContext(ctx, `CREATE TABLE ddl_ref_new (id bigint NOT NULL, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`)
	require.NoError(t, err)
	requireSharded(t, setup, "ddl_ref_new")
}

// A temporary table hides a sharded table of its name from its session, as it
// hides any other table: statements that name it reach the temporary table.
func TestTemporaryTableHidesAShardedTable(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	db := gatewayDB(t, setup)
	ctx := t.Context()
	dropAtCleanup(t, db, "ddl_shadow")

	// One session throughout: a temporary table belongs to its session.
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	_, err = conn.ExecContext(ctx, `CREATE TABLE ddl_shadow (id bigint PRIMARY KEY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `CREATE TEMP TABLE ddl_shadow (v text)`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `ALTER TABLE ddl_shadow ADD COLUMN note text`)
	require.NoError(t, err, "the temporary table, not the sharded one")
	_, err = conn.ExecContext(ctx, `INSERT INTO ddl_shadow (v, note) VALUES ('a', 'b')`)
	require.NoError(t, err)

	_, err = conn.ExecContext(ctx, `DROP TABLE ddl_shadow`)
	require.NoError(t, err)
	requireSharded(t, setup, "ddl_shadow")

	// With the temporary table gone the name is the sharded table's again.
	_, err = conn.ExecContext(ctx, `ALTER TABLE ddl_shadow ADD COLUMN note text`)
	assert.Equal(t, `ALTER TABLE is not supported on sharded table "public.ddl_shadow" yet`,
		requireSQLState(t, err, mterrors.PgSSFeatureNotSupported).Message)
	_, err = conn.ExecContext(ctx, `DROP TABLE ddl_shadow`)
	require.NoError(t, err)
	requireGone(t, setup, "ddl_shadow")
}

// What a transaction that changes sharded tables cannot do yet.
func TestShardedTableDDLTransactionLimits(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	db := gatewayDB(t, setup)
	ctx := t.Context()
	dropAtCleanup(t, db, "ddl_lim")
	const create = `CREATE TABLE ddl_lim (id bigint PRIMARY KEY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`

	t.Run("a read-only transaction", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		_, err = tx.ExecContext(ctx, create)
		assert.Equal(t, "cannot execute CREATE TABLE in a read-only transaction", requireSQLState(t, err, mterrors.PgSSReadOnlyTransaction).Message)
	})

	t.Run("after a savepoint", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		_, err = tx.ExecContext(ctx, "SAVEPOINT s1")
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, create)
		assert.Equal(t, "CREATE TABLE with a PRIMARY SHARD KEY is not supported in a transaction with a savepoint",
			requireSQLState(t, err, mterrors.PgSSFeatureNotSupported).Message)
	})

	t.Run("a savepoint after it", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		_, err = tx.ExecContext(ctx, create)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, "SAVEPOINT s1")
		assert.Equal(t, "SAVEPOINT is not supported in a transaction that created or dropped a sharded table",
			requireSQLState(t, err, mterrors.PgSSFeatureNotSupported).Message)
	})

	t.Run("PREPARE TRANSACTION", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		_, err = tx.ExecContext(ctx, create)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, "PREPARE TRANSACTION 'ddl_lim'")
		assert.Equal(t, "PREPARE TRANSACTION is not supported in a transaction that created or dropped a sharded table",
			requireSQLState(t, err, mterrors.PgSSFeatureNotSupported).Message)
	})

	requireGone(t, setup, "ddl_lim")
	_, err := db.ExecContext(ctx, create)
	require.NoError(t, err, "none of the transactions above left the catalog locked")
	requireSharded(t, setup, "ddl_lim")
}

// A session that goes away in the middle of a transaction takes its sharded
// tables with it, and releases the catalog for the next statement.
func TestShardedTableDDLEndsWithItsConnection(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	db := gatewayDB(t, setup)
	ctx := t.Context()
	dropAtCleanup(t, db, "ddl_gone", "ddl_after")

	// The session's connection is closed under its open transaction. Closing
	// a sql.DB or a sql.Conn would not do: both leave a connection that is in
	// a transaction to end it first.
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "BEGIN")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `CREATE TABLE ddl_gone (id bigint PRIMARY KEY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`)
	require.NoError(t, err)
	require.NoError(t, conn.Raw(func(driverConn any) error {
		return driverConn.(io.Closer).Close()
	}))
	_ = conn.Close()

	// The catalog is held by one transaction at a time. Had the session's
	// catalog transaction stayed open, this statement would wait for it.
	start := time.Now()
	_, err = db.ExecContext(ctx, `CREATE TABLE ddl_after (id bigint PRIMARY KEY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce`)
	require.NoError(t, err)
	assert.Less(t, time.Since(start), utils.ScaleTimeout(15*time.Second), "the closed session still held the catalog")
	requireSharded(t, setup, "ddl_after")
	requireGone(t, setup, "ddl_gone")
}

// DROP TABLEGROUP cannot overtake a table being created in the tablegroup: it
// waits behind the open transaction, and finds the table once that commits.
func TestDropTableGroupWaitsForAnOpenCreateTable(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	db := gatewayDB(t, setup)
	ctx := t.Context()
	dropAtCleanup(t, db, "ddl_held")

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, `CREATE TABLE ddl_held (id bigint PRIMARY KEY, PRIMARY SHARD KEY (id)) TABLEGROUP customer`)
	require.NoError(t, err)

	// The transaction holds the catalog. The drop waits for it and gives up.
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	_, err = db.ExecContext(waitCtx, "DROP TABLEGROUP customer")
	cancel()
	require.Error(t, err, "DROP TABLEGROUP went ahead while a table was being created in the tablegroup")

	// Committed, never rolled back: should the drop above still be waiting
	// for the catalog, it finds the table and is refused like the next one.
	require.NoError(t, tx.Commit())
	_, err = db.ExecContext(ctx, "DROP TABLEGROUP customer")
	require.Error(t, err)
	assert.Contains(t, err.Error(), `tablegroup "customer" contains 1 table(s)`)

	snap, err := shardingcatalog.New(setup.CatalogSnapshot(ctx, t))
	require.NoError(t, err)
	customer, ok := snap.TableGroupByName("customer")
	require.True(t, ok)
	assert.Len(t, customer.ActiveShards(), 3, "the tablegroup is untouched")
	tbl, ok := snap.Table("public", "ddl_held")
	require.True(t, ok)
	assert.Equal(t, "customer", tbl.TableGroup().Name())
	assert.Equal(t, map[string]bool{"0-40": true, "40-80": true, "80-inf": true}, onShards(t, setup, "customer", "ddl_held"))
}
