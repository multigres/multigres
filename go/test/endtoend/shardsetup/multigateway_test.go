// Copyright 2025 Supabase, Inc.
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
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestMultigatewaySetup verifies that multigateway can be started and can execute queries.
// This test validates the shardsetup multigateway infrastructure before migrating full e2e tests.
func TestMultigatewaySetup(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multigateway setup test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	// Use shared setup with multigateway
	setup := getSharedSetup(t)

	// Verify multigateway instance exists
	require.NotNil(t, setup.Multigateway, "multigateway instance should be created")
	require.True(t, setup.Multigateway.IsRunningOrZombie(), "multigateway should be running")
	require.Greater(t, setup.MultigatewayPgPort, 0, "multigateway PG port should be allocated")

	// Connect to multigateway
	connStr := GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5")
	db, err := sql.Open("postgres", connStr)
	require.NoError(t, err, "failed to open database connection")
	defer db.Close()

	ctx := utils.WithTimeout(t, 10*time.Second)

	// Test 1: Basic connectivity
	err = db.PingContext(ctx)
	require.NoError(t, err, "failed to ping multigateway")

	// Test 2: Simple query execution
	var result int
	err = db.QueryRowContext(ctx, "SELECT 1").Scan(&result)
	require.NoError(t, err, "failed to execute SELECT 1")
	assert.Equal(t, 1, result, "unexpected query result")

	// Test 3: Query routed through multigateway to primary
	var num int
	var greeting string
	err = db.QueryRowContext(ctx, "SELECT 42 as num, 'hello' as greeting").Scan(&num, &greeting)
	require.NoError(t, err, "failed to execute parameterized query")
	assert.Equal(t, 42, num)
	assert.Equal(t, "hello", greeting)

	// Test 4: Verify multigateway can route DDL/DML
	tableName := fmt.Sprintf("mg_test_%d", time.Now().UnixNano())
	_, err = db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, value TEXT)", tableName))
	require.NoError(t, err, "failed to create table via multigateway")

	_, err = db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, value) VALUES (1, 'test')", tableName))
	require.NoError(t, err, "failed to insert via multigateway")

	var value string
	err = db.QueryRowContext(ctx, fmt.Sprintf("SELECT value FROM %s WHERE id = 1", tableName)).Scan(&value)
	require.NoError(t, err, "failed to select via multigateway")
	assert.Equal(t, "test", value)

	_, err = db.ExecContext(ctx, "DROP TABLE "+tableName)
	require.NoError(t, err, "failed to drop table via multigateway")

	t.Log("Multigateway setup test passed - infrastructure is ready")
}

// TestMultigateway_ShutdownUnderLoad sends SIGTERM to the multigateway while
// clients run queries through it, and checks that it shuts down cleanly for
// them: until it exits, their queries succeed or their connections end. The
// poolers keep running, so the gateway has every reason to keep routing while
// its client connections drain.
func TestMultigateway_ShutdownUnderLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multigateway shutdown test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}
	setup, cleanup := NewIsolated(t, WithMultigateway())
	defer cleanup()

	dsn := GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5")
	refused := clustersetup.QueriesRefusedDuringShutdown(t, dsn, 4, func() {
		exitErr, stopped := setup.Multigateway.Process.Terminate(utils.WithTimeout(t, 60*time.Second))
		require.True(t, stopped, "multigateway must exit after SIGTERM")
		assert.NoError(t, exitErr, "multigateway must exit cleanly")
	})
	if len(refused) > 0 {
		t.Errorf("%d queries were refused on an open connection during shutdown; first: %v", len(refused), refused[0])
	}
}

// TestMultigateway_ShutdownTellsClients sends SIGTERM to the multigateway with
// one session of each kind open, and checks what each client receives. The
// idle one is told at once, a query and a transaction that end in time
// complete, and a query or a prepare that doesn't is told before the gateway
// exits.
func TestMultigateway_ShutdownTellsClients(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multigateway shutdown test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}
	setup, cleanup := NewIsolated(t, WithMultigateway())
	defer cleanup()

	ctx := utils.WithTimeout(t, 60*time.Second)
	dsn := GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5")
	connect := func() *pgx.Conn {
		conn, err := pgx.Connect(ctx, dsn)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close(t.Context()) })
		return conn
	}
	assertAdminShutdown := func(err error, session string) {
		t.Helper()
		var pgErr *pgconn.PgError
		if assert.ErrorAs(t, err, &pgErr, session) {
			assert.Equal(t, mterrors.PgSSAdminShutdown, pgErr.Code, session)
			assert.Equal(t, "FATAL", pgErr.Severity, session)
		}
	}

	idle, short, long, inTxn, preparing := connect(), connect(), connect(), connect(), connect()
	_, err := idle.Exec(ctx, "CREATE TABLE shutdown_check (v int)")
	require.NoError(t, err)
	_, err = idle.Exec(ctx, "CREATE TABLE shutdown_locked (v int)")
	require.NoError(t, err)
	tx, err := inTxn.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "INSERT INTO shutdown_check VALUES (1)")
	require.NoError(t, err)

	run := func(conn *pgx.Conn, query string) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := conn.Exec(ctx, query)
			done <- err
		}()
		return done
	}
	const shortQuery, longQuery = "SELECT pg_sleep(3)", "SELECT pg_sleep(25)"
	shortDone, longDone := run(short, shortQuery), run(long, longQuery)
	require.Eventually(t, func() bool {
		var running int
		err := idle.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query IN ($1, $2)", shortQuery, longQuery).Scan(&running)
		return err == nil && running == 2
	}, 10*time.Second, 50*time.Millisecond, "both queries must be running before SIGTERM")

	// Prepare a statement on a table that stays locked until the gateway is
	// gone. The lock is taken directly on PostgreSQL, so the shutdown doesn't
	// release it.
	locker := setup.ConnectPrimaryAdmin(t)
	lockTx, err := locker.Begin(ctx)
	require.NoError(t, err)
	_, err = lockTx.Exec(ctx, "LOCK TABLE shutdown_locked IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	prepareDone := make(chan error, 1)
	go func() {
		_, err := preparing.Prepare(ctx, "locked", "SELECT v FROM shutdown_locked")
		prepareDone <- err
	}()
	lockWaiters := func() int {
		var n int
		err := lockTx.QueryRow(ctx, "SELECT count(*) FROM pg_locks WHERE relation = 'shutdown_locked'::regclass AND NOT granted").Scan(&n)
		require.NoError(t, err)
		return n
	}
	require.Eventually(t, func() bool { return lockWaiters() == 1 }, 10*time.Second, 50*time.Millisecond,
		"the prepare must be waiting for the lock before SIGTERM")

	exited := make(chan struct{})
	start := time.Now()
	go func() {
		defer close(exited)
		exitErr, stopped := setup.Multigateway.Process.Terminate(ctx)
		assert.True(t, stopped, "multigateway must exit after SIGTERM")
		assert.NoError(t, exitErr, "multigateway must exit cleanly")
	}()

	_, err = idle.WaitForNotification(ctx)
	assertAdminShutdown(err, "idle session")
	assert.Less(t, time.Since(start), 2*time.Second, "the idle session is told at once")

	_, err = tx.Exec(ctx, "INSERT INTO shutdown_check VALUES (2)")
	require.NoError(t, err, "an open transaction keeps working")
	require.NoError(t, tx.Commit(ctx), "an open transaction can commit")
	_, err = inTxn.WaitForNotification(ctx)
	assertAdminShutdown(err, "session whose transaction ended")

	assert.NoError(t, <-shortDone, "a query that ends in time completes")
	assertAdminShutdown(<-longDone, "query still running at the deadline")
	assertAdminShutdown(<-prepareDone, "prepare still waiting for a lock at the deadline")
	<-exited
	assert.Less(t, time.Since(start), 10*time.Second, "the gateway exits within --onclose-timeout")
	assert.Zero(t, lockWaiters(), "the prepare is canceled on PostgreSQL too")
}
