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

package shardsetup

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/utils"
)

// TestForeignTablegroupThroughSQL takes a foreign tablegroup through its life
// with SQL on the gateway alone: create the connection and the tablegroup,
// register the external database's tables, use them as an application role,
// and remove them again. Only the pooler is started by the test, in place of
// the provisioner.
//
// The application role has the same SCRAM verifier on the cluster and on the
// external database: the pooler logs in to the external database as the
// client, with keys that only work against that verifier.
func TestForeignTablegroupThroughSQL(t *testing.T) {
	if testing.Short() {
		t.Skip("requires built binaries, etcd and PostgreSQL")
	}
	s, cleanup := NewIsolated(t, WithDatabase("postgres"), WithMultigatewayExtraArgs("--enable-tablegroup-ddl"))
	defer cleanup()
	s.WaitForMultigatewayQueryServing(t)
	ctx := utils.WithTimeout(t, 3*time.Minute)

	// The external database: two tables of one schema.
	ext := startStoppableExternalPostgres(t)
	extConn, err := pgx.Connect(ctx, externalDSN(ext.port))
	require.NoError(t, err)
	defer extConn.Close(context.Background())
	execOn := func(conn *pgx.Conn, stmts ...string) {
		t.Helper()
		for _, stmt := range stmts {
			_, err := conn.Exec(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}
	execOn(
		extConn,
		`CREATE SCHEMA app`,
		`CREATE TABLE app.orders (id int PRIMARY KEY, served_by text)`,
		`CREATE TABLE app.items (id int PRIMARY KEY, order_id int REFERENCES app.orders)`,
		`INSERT INTO app.orders VALUES (1, 'foreign')`,
		`INSERT INTO app.items VALUES (10, 1)`,
		`GRANT USAGE ON SCHEMA app TO PUBLIC`,
		`GRANT ALL ON ALL TABLES IN SCHEMA app TO PUBLIC`,
	)

	// app_user has its verifier copied to the external database. app_resalted
	// has the same password on both, but a verifier with a salt of its own.
	admin := s.ConnectPrimaryAdmin(t)
	const appPassword = "app-secret"
	execOn(
		admin,
		`CREATE ROLE app_user LOGIN PASSWORD '`+appPassword+`'`,
		`CREATE ROLE app_resalted LOGIN PASSWORD '`+appPassword+`'`,
	)
	var verifier string
	require.NoError(t, admin.QueryRow(ctx, `SELECT rolpassword FROM pg_authid WHERE rolname = 'app_user'`).Scan(&verifier))
	execOn(
		extConn,
		fmt.Sprintf(`CREATE ROLE app_user LOGIN PASSWORD '%s'`, verifier),
		`CREATE ROLE app_resalted LOGIN PASSWORD '`+appPassword+`'`,
	)

	connect := func(dsn string) *pgx.Conn {
		t.Helper()
		conn, err := pgx.Connect(ctx, dsn)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}
	superuserDSN := GetTestUserDSN("localhost", s.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5")
	appDSN := func(user string) string {
		return fmt.Sprintf("host=localhost port=%d user=%s password=%s dbname=postgres sslmode=disable connect_timeout=5",
			s.MultigatewayPgPort, user, appPassword)
	}
	super, app := connect(superuserDSN), connect(appDSN("app_user"))
	scanText := func(conn *pgx.Conn, query string, args ...any) (string, error) {
		var v string
		err := conn.QueryRow(ctx, query, args...).Scan(&v)
		return v, err
	}
	requireText := func(want string, query string, args ...any) {
		t.Helper()
		got, err := scanText(app, query, args...)
		require.NoError(t, err, query)
		require.Equal(t, want, got, query)
	}
	requireExternalOrders := func(want int, msg string) {
		t.Helper()
		var n int
		require.NoError(t, extConn.QueryRow(ctx, `SELECT count(*) FROM app.orders`).Scan(&n))
		require.Equal(t, want, n, msg)
	}
	requireSQLState := func(err error, code string) {
		t.Helper()
		var pgErr *pgconn.PgError
		require.True(t, errors.As(err, &pgErr), "want a PostgreSQL error %s, got %v", code, err)
		require.Equal(t, code, pgErr.Code, pgErr.Message)
	}

	execOn(
		super,
		`CREATE TABLE public.local_only (id int PRIMARY KEY, served_by text)`,
		`INSERT INTO public.local_only VALUES (1, 'default')`,
		`GRANT ALL ON public.local_only TO PUBLIC`,
		fmt.Sprintf(`CREATE CONNECTION src_conn OPTIONS (host '127.0.0.1', port '%d', dbname 'postgres', user 'postgres', password '%s', sslmode 'disable')`,
			ext.port, externalPostgresPassword),
	)

	// CREATE FOREIGN TABLEGROUP returns once the tablegroup's pooler serves,
	// so it runs on the side while the test starts that pooler.
	ddl := connect(superuserDSN)
	created := make(chan error, 1)
	go func() {
		_, err := ddl.Exec(ctx, `CREATE FOREIGN TABLEGROUP src CONNECTION src_conn`)
		created <- err
	}()
	var id int64
	require.Eventually(t, func() bool {
		return admin.QueryRow(ctx, `SELECT tablegroup_id FROM multigres.tablegroup WHERE name = 'src'`).Scan(&id) == nil
	}, 30*time.Second, 100*time.Millisecond, "the tablegroup was never recorded")
	startUnmanagedPooler(t, s, "src-pooler", "src", id)
	require.NoError(t, <-created)

	// Until its tables are registered, a statement on them goes to default,
	// which has no such table.
	const readOrder = `SELECT served_by FROM app.orders WHERE id = 1`
	_, err = scanText(app, readOrder)
	requireSQLState(err, "42P01")

	// Registering them routes them, in a session that is already open.
	execOn(super, `ALTER FOREIGN TABLEGROUP src ADD TABLES IN SCHEMA app`)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got, err := scanText(app, readOrder)
		assert.NoError(c, err)
		assert.Equal(c, "foreign", got)
	}, 30*time.Second, 50*time.Millisecond, "the registered table never routed to the foreign tablegroup")

	// Reads: a join inside the tablegroup, and a table that is still default's.
	requireText("foreign", `SELECT o.served_by FROM app.orders o JOIN app.items i ON i.order_id = o.id WHERE i.id = $1`, 10)
	requireText("default", `SELECT served_by FROM local_only WHERE id = $1`, 1)

	// Writes: a transaction commits, and another rolls back, on the external
	// database.
	require.NoError(t, pgx.BeginFunc(ctx, app, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO app.orders VALUES ($1, 'committed')`, 2); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO app.items VALUES ($1, $2)`, 20, 2)
		return err
	}))
	requireExternalOrders(2, "the committed order is on the external database")
	tx, err := app.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `INSERT INTO app.orders VALUES (3, 'rolled back')`)
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(ctx))
	requireExternalOrders(2, "the rolled back order is not")

	// A statement across tablegroups is refused.
	_, err = app.Exec(ctx, `SELECT 1 FROM app.orders JOIN local_only USING (id)`)
	requireFeatureNotSupported(t, err, "more than one tablegroup")

	// The same password under another verifier logs in to the gateway but not
	// to the external database.
	_, err = scanText(connect(appDSN("app_resalted")), readOrder)
	requireSQLState(err, "28P01")

	// Removing the tables stops the routing and leaves their rows.
	execOn(super, `ALTER FOREIGN TABLEGROUP src DROP ALL TABLES`)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := scanText(app, readOrder)
		var pgErr *pgconn.PgError
		if assert.ErrorAs(c, err, &pgErr) {
			assert.Equal(c, "42P01", pgErr.Code)
		}
	}, 30*time.Second, 50*time.Millisecond, "the table still routed after DROP ALL TABLES")
	requireExternalOrders(2, "the external rows stay")
}
