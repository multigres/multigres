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

package tablegroup

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestForeignTableGroupMembers registers and deregisters a foreign
// tablegroup's tables through the gateway. The external database is the
// cluster's own postgres, reached over TCP as a role of its own whose
// search_path is one schema, so ADD ALL TABLES resolves exactly that role's
// tables there.
func TestForeignTableGroupMembers(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end foreign tablegroup test in short mode")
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
	primary := setup.NewPrimaryClient(t)
	defer primary.Close()

	catalog := connectToCatalog(t, setup)
	defer catalog.Close()
	execCatalogTx(t, catalog,
		`CREATE ROLE ext_app LOGIN PASSWORD 'ext-secret'`,
		`CREATE SCHEMA ext AUTHORIZATION ext_app`,
		`ALTER ROLE ext_app SET search_path = ext`,
		`CREATE TABLE ext.orders (id int PRIMARY KEY)`,
		`CREATE TABLE ext.items (id int PRIMARY KEY)`,
		`ALTER TABLE ext.orders OWNER TO ext_app`,
		`ALTER TABLE ext.items OWNER TO ext_app`,
		// In the role's schema, but not the role's: left out, with a notice.
		`CREATE TABLE ext.audit (id int PRIMARY KEY)`,
		// The role's, but not in its search_path: not considered.
		`CREATE TABLE public.elsewhere (id int PRIMARY KEY)`,
		`ALTER TABLE public.elsewhere OWNER TO ext_app`,
		fmt.Sprintf(`INSERT INTO multigres.connections (name, dsn, conninfo) VALUES ('ext-src', 'not read',
			'{"host":["127.0.0.1"],"port":[%d],"dbname":"postgres","user":"ext_app","password":"ext-secret","sslmode":"disable"}')`,
			setup.PostgresPort(t)),
	)

	// Nothing provisions a pooler for the external database here, so the
	// fixture completes the creation itself; membership only needs the
	// tablegroup active.
	resp, err := primary.Manager.CreateForeignTableGroup(t.Context(), &multipoolermanagerdatapb.CreateForeignTableGroupRequest{Name: "src", Connection: "ext-src"})
	require.NoError(t, err)
	execCatalogTx(t, catalog,
		fmt.Sprintf(`UPDATE multigres.tablegroup SET state = 'active' WHERE tablegroup_id = %d`, resp.GetTablegroupId()),
		fmt.Sprintf(`UPDATE multigres.shard SET state = 'active' WHERE tablegroup_id = %d`, resp.GetTablegroupId()),
		fmt.Sprintf(`UPDATE multigres.operation SET state = 'done' WHERE operation_id = '%s'`, resp.GetOperationId()),
	)

	gw := newNoticeConn(t, setup)
	members := func() []string {
		t.Helper()
		rows, err := catalog.QueryContext(t.Context(), `SELECT m.schema_name || '.' || m.table_name FROM multigres.tablegroup_table m
			JOIN multigres.tablegroup tg USING (tablegroup_id) WHERE tg.name = 'src' ORDER BY 1`)
		require.NoError(t, err)
		defer rows.Close()
		var out []string
		for rows.Next() {
			var name string
			require.NoError(t, rows.Scan(&name))
			out = append(out, name)
		}
		require.NoError(t, rows.Err())
		return out
	}
	catalogVersions := func() (routing, plans int64) {
		t.Helper()
		require.NoError(t, catalog.QueryRowContext(t.Context(), `SELECT routing_version, plan_epoch FROM multigres.catalog_state`).Scan(&routing, &plans))
		return routing, plans
	}

	t.Run("only ALL TABLES is supported", func(t *testing.T) {
		_ = requirePgCode(t, gw.exec(t, `ALTER FOREIGN TABLEGROUP src ADD TABLE ext.orders`), "0A000")
		_ = requirePgCode(t, gw.exec(t, `ALTER FOREIGN TABLEGROUP src DROP TABLES IN SCHEMA ext`), "0A000")
		assert.Empty(t, members())
	})

	t.Run("not in a transaction block", func(t *testing.T) {
		tx, err := gw.conn.Begin(t.Context())
		require.NoError(t, err)
		_, err = tx.Exec(t.Context(), `ALTER FOREIGN TABLEGROUP src ADD ALL TABLES`)
		_ = requirePgCode(t, err, "25001")
		_ = tx.Rollback(t.Context())
		assert.Empty(t, members())
	})

	t.Run("a partitioned table refuses the whole set", func(t *testing.T) {
		execCatalogTx(t, catalog,
			`CREATE TABLE ext.events (id int, at date) PARTITION BY RANGE (at)`,
			`CREATE TABLE ext.events_2025 PARTITION OF ext.events FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')`,
			`ALTER TABLE ext.events OWNER TO ext_app`,
			`ALTER TABLE ext.events_2025 OWNER TO ext_app`)
		err := gw.exec(t, `ALTER FOREIGN TABLEGROUP src ADD ALL TABLES`)
		pgErr := requirePgCode(t, err, "0A000")
		assert.Equal(t, `foreign tablegroup "src" cannot have partitioned tables: ext.events`, pgErr.Message,
			"the parent is refused, and the plain tables beside it are not registered either")
		assert.Empty(t, members(), "nothing is registered")
		execCatalogTx(t, catalog, `DROP TABLE ext.events`)
	})

	t.Run("a partition without its parent refuses the whole set", func(t *testing.T) {
		// The role owns a partition in its schema, but not the parent, which
		// is not even in its search_path: registering the partition alone
		// would leave the parent's other rows behind.
		execCatalogTx(t, catalog,
			`CREATE TABLE public.ledger (id int, at date) PARTITION BY RANGE (at)`,
			`CREATE TABLE ext.ledger_2025 PARTITION OF public.ledger FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')`,
			`ALTER TABLE ext.ledger_2025 OWNER TO ext_app`)
		err := gw.exec(t, `ALTER FOREIGN TABLEGROUP src ADD ALL TABLES`)
		pgErr := requirePgCode(t, err, "0A000")
		assert.Equal(t, `foreign tablegroup "src" cannot have partitioned tables: the connection's role owns partitions of public.ledger`, pgErr.Message)
		assert.Equal(t, "Partitions: ext.ledger_2025 (of public.ledger).", pgErr.Detail)
		assert.Empty(t, members(), "nothing is registered")
		execCatalogTx(t, catalog, `DROP TABLE public.ledger`)
	})

	t.Run("ADD ALL TABLES registers the role's tables in its search_path", func(t *testing.T) {
		routing, plans := catalogVersions()
		require.NoError(t, gw.exec(t, `ALTER FOREIGN TABLEGROUP src ADD ALL TABLES`))
		assert.Equal(t, []string{"ext.items", "ext.orders"}, members())
		assert.Equal(t, []string{
			`resolved the tables of connection "ext-src" in schemas ext`,
			`skipped 1 table(s) the connection's role does not own: ext.audit`,
			`added 2 table(s) to foreign tablegroup "src"`,
		}, gw.takeNotices())
		newRouting, newPlans := catalogVersions()
		assert.Greater(t, newRouting, routing, "the routing version advances")
		assert.Greater(t, newPlans, plans, "cached plans are invalidated")
	})

	t.Run("membership is all or nothing", func(t *testing.T) {
		pgErr := requirePgCode(t, gw.exec(t, `ALTER FOREIGN TABLEGROUP src ADD ALL TABLES`), "55000")
		assert.Equal(t, `foreign tablegroup "src" already has 2 table(s)`, pgErr.Message)
		assert.Contains(t, pgErr.Hint, "DROP ALL TABLES, then ADD ALL TABLES")
	})

	t.Run("DROP FOREIGN TABLEGROUP says how to remove the members", func(t *testing.T) {
		pgErr := requirePgCode(t, gw.exec(t, `DROP FOREIGN TABLEGROUP src`), "55000")
		assert.Equal(t, `tablegroup "src" contains 2 table(s)`, pgErr.Message)
		assert.Equal(t, `Run ALTER FOREIGN TABLEGROUP src DROP ALL TABLES first; the external database's tables are not touched.`, pgErr.Hint)
		pgErr = requirePgCode(t, gw.exec(t, `DROP FOREIGN TABLEGROUP src CASCADE`), "0A000")
		assert.Contains(t, pgErr.Hint, "DROP ALL TABLES")
	})

	t.Run("DROP ALL TABLES deregisters them and leaves the tables", func(t *testing.T) {
		require.NoError(t, gw.exec(t, `ALTER FOREIGN TABLEGROUP src DROP ALL TABLES`))
		assert.Empty(t, members())
		assert.Equal(t, []string{`removed 2 table(s) from foreign tablegroup "src"`}, gw.takeNotices())
		var tables int
		require.NoError(t, catalog.QueryRowContext(t.Context(),
			`SELECT count(*) FROM pg_tables WHERE schemaname = 'ext' AND tablename IN ('orders', 'items')`).Scan(&tables))
		assert.Equal(t, 2, tables, "the external tables are untouched")

		// And the set can be registered again.
		require.NoError(t, gw.exec(t, `ALTER FOREIGN TABLEGROUP src ADD ALL TABLES`))
		assert.Equal(t, []string{"ext.items", "ext.orders"}, members())
	})

	t.Run("the caller must be able to use the connection", func(t *testing.T) {
		// The gateway's callers are superusers, who may use any connection,
		// so this calls the catalog primary directly, as a role that is not.
		execCatalogTx(t, catalog,
			`CREATE ROLE ext_conn_owner NOLOGIN`,
			`UPDATE multigres.connections SET owner_role = 'ext_conn_owner' WHERE name = 'ext-src'`)
		alter := func(action multipoolermanagerdatapb.ForeignTableGroupTablesAction, caller string) error {
			_, err := primary.Manager.AlterForeignTableGroupTables(t.Context(), &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{
				Name: "src", Action: action, AllTables: true, CallerRole: caller,
			})
			return err
		}
		drop := multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_DROP
		add := multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_ADD

		err := alter(drop, "ext_app")
		assert.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)
		assert.Contains(t, status.Convert(err).Message(), `permission denied for foreign tablegroup "src"`)
		assert.Equal(t, []string{"ext.items", "ext.orders"}, members(), "nothing is deregistered")

		err = alter(add, "ext_app")
		assert.Equal(t, codes.PermissionDenied, status.Code(err), "refused before the member count, %v", err)

		require.NoError(t, alter(drop, "ext_conn_owner"))
		assert.Empty(t, members())
		require.NoError(t, alter(add, "ext_conn_owner"))
		assert.Equal(t, []string{"ext.items", "ext.orders"}, members())
	})

	t.Run("a managed tablegroup has no foreign members", func(t *testing.T) {
		_ = requirePgCode(t, gw.exec(t, `ALTER FOREIGN TABLEGROUP "default" ADD ALL TABLES`), "42809")
	})
}

// noticeConn is a pgx connection to the gateway that keeps the notices it
// receives.
type noticeConn struct {
	conn    *pgx.Conn
	mu      sync.Mutex
	notices []string
}

func newNoticeConn(t *testing.T, setup *shardsetup.ShardSetup) *noticeConn {
	t.Helper()
	cfg, err := pgx.ParseConfig(clustersetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	nc := &noticeConn{}
	cfg.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) {
		nc.mu.Lock()
		defer nc.mu.Unlock()
		nc.notices = append(nc.notices, n.Message)
	}
	nc.conn, err = pgx.ConnectConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = nc.conn.Close(context.Background()) })
	return nc
}

// exec runs a statement, dropping the notices of earlier ones.
func (nc *noticeConn) exec(t *testing.T, sql string) error {
	t.Helper()
	nc.takeNotices()
	_, err := nc.conn.Exec(t.Context(), sql)
	return err
}

// takeNotices returns the notices received since the last call.
func (nc *noticeConn) takeNotices() []string {
	nc.mu.Lock()
	defer nc.mu.Unlock()
	out := nc.notices
	nc.notices = nil
	return out
}

func requirePgCode(t *testing.T, err error, code string) *pgconn.PgError {
	t.Helper()
	var pgErr *pgconn.PgError
	require.True(t, errors.As(err, &pgErr), "want a postgres error %s, got %v", code, err)
	assert.Equal(t, code, pgErr.Code, pgErr.Message)
	return pgErr
}
