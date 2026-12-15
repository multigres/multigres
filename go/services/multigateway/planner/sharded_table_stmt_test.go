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

package planner

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// planningCatalog satisfies engine.ShardedTableCatalog for planning tests,
// which never execute the plan: only its snapshot is read.
type planningCatalog struct {
	snapshot *shardingcatalog.Snapshot
}

func (planningCatalog) RegisterShardedTable(context.Context, string, *multipoolermanagerdatapb.RegisterShardedTableRequest) (*multipoolermanagerdatapb.RegisterShardedTableResponse, error) {
	return nil, nil
}

func (planningCatalog) UnregisterShardedTable(context.Context, string, *multipoolermanagerdatapb.UnregisterShardedTableRequest) (*multipoolermanagerdatapb.UnregisterShardedTableResponse, error) {
	return nil, nil
}

func (planningCatalog) ConcludeCatalogTransaction(context.Context, string, *multipoolermanagerdatapb.ConcludeCatalogTransactionRequest) (*multipoolermanagerdatapb.ConcludeCatalogTransactionResponse, error) {
	return nil, nil
}

func (c planningCatalog) Snapshot(string) *shardingcatalog.Snapshot { return c.snapshot }

func (planningCatalog) WaitForSnapshot(context.Context, string, shardingcatalog.Position) error {
	return nil
}

// catalogWithOrders is a catalog whose tablegroup commerce (0-80, 80-inf)
// holds the sharded tables public.orders and crm.accounts.
func catalogWithOrders(t *testing.T) planningCatalog {
	t.Helper()
	shard := func(id, tableGroupID int64, name string) *shardingcatalogpb.Shard {
		kr, err := keyrange.ParseShardName(name)
		require.NoError(t, err)
		return &shardingcatalogpb.Shard{ShardId: id, TablegroupId: tableGroupID, Name: name, KeyRange: kr, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE}
	}
	key := func(id, tableID int64) *shardingcatalogpb.ShardKey {
		return &shardingcatalogpb.ShardKey{
			ShardKeyId: id, TableId: tableID, ShardIndexId: 20, Name: "k",
			Role:  shardingcatalogpb.ShardKeyRole_SHARD_KEY_ROLE_PRIMARY,
			State: shardingcatalogpb.ShardKeyState_SHARD_KEY_STATE_ACTIVE, Columns: []string{"id"},
		}
	}
	active := shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE
	snap, err := shardingcatalog.New(&shardingcatalogpb.Snapshot{
		RoutingVersion: 7,
		Tablegroups: []*shardingcatalogpb.TableGroup{
			{TablegroupId: 1, Name: "default", State: active},
			{TablegroupId: 2, Name: "commerce", State: active},
		},
		Shards: []*shardingcatalogpb.Shard{shard(1, 1, "0-inf"), shard(2, 2, "0-80"), shard(3, 2, "80-inf")},
		Tables: []*shardingcatalogpb.Table{
			{TableId: 10, SchemaName: "public", TableName: "orders", TablegroupId: 2},
			{TableId: 11, SchemaName: "crm", TableName: "accounts", TablegroupId: 2},
		},
		ShardIndices: []*shardingcatalogpb.ShardIndex{
			{ShardIndexId: 20, Name: "hash", Type: "hash", Params: "{}", State: shardingcatalogpb.ShardIndexState_SHARD_INDEX_STATE_ACTIVE},
		},
		ShardKeys: []*shardingcatalogpb.ShardKey{key(30, 10), key(31, 11)},
	})
	require.NoError(t, err)
	return planningCatalog{snapshot: snap}
}

// planSharded plans sql on a gateway with sharded table DDL enabled over
// catalog, for a session in state.
func planSharded(t *testing.T, catalog engine.ShardedTableCatalog, state *handler.MultigatewayConnectionState, sql string) (*engine.Plan, error) {
	t.Helper()
	p := NewPlanner("default", slog.New(slog.DiscardHandler), nil)
	if catalog != nil {
		p.SetShardedTableCatalog(catalog)
	}
	return p.Plan(sql, parseOne(t, sql), server.NewTestConn(&bytes.Buffer{}).Conn, PlanOptions{State: state})
}

func requireDiagnostic(t *testing.T, err error, code, message string) {
	t.Helper()
	require.Error(t, err)
	var diag *mterrors.PgDiagnostic
	require.True(t, errors.As(err, &diag), "want a PgDiagnostic, got %T: %v", err, err)
	assert.Equal(t, code, diag.Code, "message: %s", diag.Message)
	assert.Equal(t, message, diag.Message)
}

func TestPlanCreateShardedTable(t *testing.T) {
	for sql, want := range map[string]string{
		"CREATE TABLE orders (id bigint, PRIMARY SHARD KEY (id)) TABLEGROUP commerce":                                                             "CreateShardedTable(orders tablegroup=commerce key=[id] index=hash if_not_exists=false)",
		"CREATE TABLE IF NOT EXISTS sales.orders (id bigint, region text, PRIMARY SHARD KEY by_region (region) USING lookup) TABLEGROUP commerce": "CreateShardedTable(sales.orders tablegroup=commerce key=[region] index=lookup if_not_exists=true)",
		// Whether the tablegroup and the index exist is the catalog's to say.
		"CREATE TABLE t (id bigint, PRIMARY SHARD KEY (id)) TABLEGROUP nosuch": "CreateShardedTable(t tablegroup=nosuch key=[id] index=hash if_not_exists=false)",
		// The index decides how many columns it takes.
		"CREATE TABLE t (a int, b int, PRIMARY SHARD KEY (a, b)) TABLEGROUP commerce": "CreateShardedTable(t tablegroup=commerce key=[a b] index=hash if_not_exists=false)",
		// A sharded table may refer to another one of its tablegroup.
		"CREATE TABLE items (id bigint, order_id bigint REFERENCES public.orders, PRIMARY SHARD KEY (id)) TABLEGROUP commerce": "CreateShardedTable(items tablegroup=commerce key=[id] index=hash if_not_exists=false)",
	} {
		t.Run(sql, func(t *testing.T) {
			plan, err := planSharded(t, catalogWithOrders(t), nil, sql)
			require.NoError(t, err)
			assert.Equal(t, want, plan.Primitive.String())
			assert.Equal(t, engine.PlanTypeCreateShardedTable, plan.Type)
			assert.Equal(t, sql, plan.Primitive.GetQuery())
		})
	}
}

func TestPlanCreateTable_ShardingClausesNeedTheFeature(t *testing.T) {
	for _, sql := range []string{
		"CREATE TABLE orders (id bigint, PRIMARY SHARD KEY (id)) TABLEGROUP commerce",
		`CREATE TABLE notes (id bigint) TABLEGROUP "default"`,
		"CREATE TABLE notes (id bigint, PRIMARY SHARD KEY (id))",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := planSharded(t, nil, nil, sql)
			requireDiagnostic(t, err, mterrors.PgSSFeatureNotSupported, "sharded tables are not enabled on this cluster")
		})
	}
	// A plain CREATE TABLE is not affected.
	plan, err := planSharded(t, nil, nil, "CREATE TABLE notes (id bigint)")
	require.NoError(t, err)
	assert.Equal(t, engine.PlanTypeRoute, plan.Type)
}

func TestPlanCreateTable_InTheDefaultTableGroup(t *testing.T) {
	plan, err := planSharded(t, catalogWithOrders(t), nil, `CREATE TABLE notes (id bigint PRIMARY KEY) TABLEGROUP "default"`)
	require.NoError(t, err)
	assert.Equal(t, engine.PlanTypeRoute, plan.Type)
	assert.Equal(t, "CREATE TABLE notes (id BIGINT PRIMARY KEY)", plan.Primitive.GetQuery(),
		"PostgreSQL gets the statement without the clause")
	assert.Equal(t, "default", plan.Primitive.GetTableGroup())

	_, err = planSharded(t, catalogWithOrders(t), nil, `CREATE TEMP TABLE notes (id bigint) TABLEGROUP "default"`)
	requireDiagnostic(t, err, mterrors.PgSSFeatureNotSupported, "a temporary table cannot be in a tablegroup")
}

func TestPlanCreateShardedTable_Refusals(t *testing.T) {
	tests := []struct {
		sql, code, message string
	}{
		{"CREATE TABLE t (id bigint) TABLEGROUP commerce", mterrors.PgSSInvalidTableDefinition, `table "t" in tablegroup "commerce" must have a PRIMARY SHARD KEY`},
		{"CREATE TABLE t (id bigint, PRIMARY SHARD KEY (id))", mterrors.PgSSInvalidTableDefinition, `table "t" has a PRIMARY SHARD KEY but no TABLEGROUP`},
		{`CREATE TABLE t (id bigint, PRIMARY SHARD KEY (id)) TABLEGROUP "default"`, mterrors.PgSSInvalidTableDefinition, `table "t" in tablegroup "default" cannot have a PRIMARY SHARD KEY`},
		{"CREATE TABLE t (id bigint, PRIMARY SHARD KEY (id), PRIMARY SHARD KEY (id)) TABLEGROUP commerce", mterrors.PgSSInvalidTableDefinition, `multiple primary shard keys for table "t" are not allowed`},
		{"CREATE TABLE t (id bigint, PRIMARY SHARD KEY (nosuch)) TABLEGROUP commerce", mterrors.PgSSUndefinedColumn, `column "nosuch" named in the primary shard key does not exist`},
		{"CREATE TABLE t (id bigint, PRIMARY SHARD KEY (id, id)) TABLEGROUP commerce", mterrors.PgSSDuplicateColumn, `column "id" appears twice in the primary shard key`},
		{"CREATE TEMP TABLE t (id bigint, PRIMARY SHARD KEY (id)) TABLEGROUP commerce", mterrors.PgSSFeatureNotSupported, "TEMPORARY is not supported for a sharded table"},
		{"CREATE UNLOGGED TABLE t (id bigint, PRIMARY SHARD KEY (id)) TABLEGROUP commerce", mterrors.PgSSFeatureNotSupported, "UNLOGGED is not supported for a sharded table"},
		{"CREATE TABLE t (id bigint, PRIMARY SHARD KEY (id)) PARTITION BY RANGE (id) TABLEGROUP commerce", mterrors.PgSSFeatureNotSupported, "PARTITION BY is not supported for a sharded table"},
		{"CREATE TABLE t (id bigint, PRIMARY SHARD KEY (id)) INHERITS (base) TABLEGROUP commerce", mterrors.PgSSFeatureNotSupported, "INHERITS is not supported for a sharded table"},
		{"CREATE TABLE t (LIKE base, PRIMARY SHARD KEY (id)) TABLEGROUP commerce", mterrors.PgSSFeatureNotSupported, "LIKE is not supported for a sharded table"},
		{"CREATE TABLE t (id bigserial, PRIMARY SHARD KEY (id)) TABLEGROUP commerce", mterrors.PgSSFeatureNotSupported, `column "id" of a sharded table cannot be a serial column: each shard would number its rows on its own`},
		{"CREATE TABLE t (id bigint, n pg_catalog.serial4, PRIMARY SHARD KEY (id)) TABLEGROUP commerce", mterrors.PgSSFeatureNotSupported, `column "n" of a sharded table cannot be a serial column: each shard would number its rows on its own`},
		{"CREATE TABLE t (id bigint GENERATED ALWAYS AS IDENTITY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce", mterrors.PgSSFeatureNotSupported, `column "id" of a sharded table cannot be an identity column: each shard would number its rows on its own`},
		{"CREATE TABLE t (id bigint, n int GENERATED BY DEFAULT AS IDENTITY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce", mterrors.PgSSFeatureNotSupported, `column "n" of a sharded table cannot be an identity column: each shard would number its rows on its own`},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			_, err := planSharded(t, catalogWithOrders(t), nil, tt.sql)
			requireDiagnostic(t, err, tt.code, tt.message)
		})
	}

	// A column whose type merely has serial in its name is a column like any
	// other, and so is a generated (stored) one.
	for _, sql := range []string{
		"CREATE TABLE t (id bigint, s myschema.serial, PRIMARY SHARD KEY (id)) TABLEGROUP commerce",
		"CREATE TABLE t (id bigint, twice bigint GENERATED ALWAYS AS (id * 2) STORED, PRIMARY SHARD KEY (id)) TABLEGROUP commerce",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := planSharded(t, catalogWithOrders(t), nil, sql)
			require.NoError(t, err)
		})
	}
}

func TestPlan_ShardingClausesWhereTheyDoNotBelong(t *testing.T) {
	for sql, want := range map[string]string{
		"CREATE FOREIGN TABLE ft (id bigint, PRIMARY SHARD KEY (id)) SERVER s":                            "a foreign table cannot have a PRIMARY SHARD KEY or a TABLEGROUP",
		"CREATE SCHEMA s CREATE TABLE t (id bigint, PRIMARY SHARD KEY (id)) TABLEGROUP commerce":          "PRIMARY SHARD KEY and TABLEGROUP are not supported in a CREATE TABLE inside CREATE SCHEMA",
		"DO $$ BEGIN CREATE TABLE t (id bigint, PRIMARY SHARD KEY (id)) TABLEGROUP commerce; END $$":      "PRIMARY SHARD KEY and TABLEGROUP are not supported in a CREATE TABLE inside a function body",
		`CREATE FUNCTION f() RETURNS void LANGUAGE sql AS 'CREATE TABLE t (id int) TABLEGROUP "default"'`: "PRIMARY SHARD KEY and TABLEGROUP are not supported in a CREATE TABLE inside a function body",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := planSharded(t, catalogWithOrders(t), nil, sql)
			requireDiagnostic(t, err, mterrors.PgSSFeatureNotSupported, want)
		})
	}
}

func TestPlanDropTable(t *testing.T) {
	for sql, want := range map[string]string{
		"DROP TABLE public.orders":                 "DropShardedTable([public.orders] if_exists=false cascade=false)",
		"DROP TABLE IF EXISTS orders, notes":       "DropShardedTable([orders notes] if_exists=true cascade=false)",
		"DROP TABLE crm.accounts CASCADE":          "DropShardedTable([crm.accounts] if_exists=false cascade=true)",
		"DROP TABLE postgres.public.orders":        "DropShardedTable([public.orders] if_exists=false cascade=false)",
		"DROP TABLE staging.orders, public.orders": "DropShardedTable([staging.orders public.orders] if_exists=false cascade=false)",
	} {
		t.Run(sql, func(t *testing.T) {
			plan, err := planSharded(t, catalogWithOrders(t), nil, sql)
			require.NoError(t, err)
			assert.Equal(t, want, plan.Primitive.String())
			assert.Equal(t, engine.PlanTypeDropShardedTable, plan.Type)
		})
	}

	// A statement that cannot name a sharded table keeps its plan.
	for _, sql := range []string{
		"DROP TABLE notes",
		"DROP TABLE staging.orders",
		"DROP TABLE public.accounts",
		"DROP VIEW recent",
		"DROP FUNCTION orders()",
	} {
		t.Run(sql, func(t *testing.T) {
			plan, err := planSharded(t, catalogWithOrders(t), nil, sql)
			require.NoError(t, err)
			assert.Equal(t, engine.PlanTypeRoute, plan.Type)
		})
	}

	t.Run("no sharded table anywhere", func(t *testing.T) {
		for _, catalog := range []engine.ShardedTableCatalog{nil, planningCatalog{}} {
			plan, err := planSharded(t, catalog, nil, "DROP TABLE public.orders")
			require.NoError(t, err)
			assert.Equal(t, engine.PlanTypeRoute, plan.Type)
		}
	})

	t.Run("a table the session's transaction created", func(t *testing.T) {
		state := handler.NewMultigatewayConnectionState()
		state.RecordShardedTableCreated("public", "items", "commerce", []string{"0-80", "80-inf"})
		plan, err := planSharded(t, planningCatalog{}, state, "DROP TABLE items")
		require.NoError(t, err)
		assert.Equal(t, engine.PlanTypeDropShardedTable, plan.Type)
	})
}

func TestPlan_GuardsShardedTablesAgainstOtherDDL(t *testing.T) {
	notSupported := func(statement, table string) [2]string {
		return [2]string{mterrors.PgSSFeatureNotSupported, statement + ` is not supported on sharded table "` + table + `" yet`}
	}
	exists := func(name string) [2]string {
		return [2]string{mterrors.PgSSDuplicateTable, `relation "` + name + `" already exists`}
	}
	// A name with its schema is settled here.
	for sql, want := range map[string][2]string{
		"ALTER TABLE public.orders ADD COLUMN note text":                      notSupported("ALTER TABLE", "public.orders"),
		"CREATE INDEX ON public.orders (id)":                                  notSupported("CREATE INDEX", "public.orders"),
		"TRUNCATE notes, public.orders":                                       notSupported("TRUNCATE", "public.orders"),
		"ALTER TABLE public.orders RENAME TO purchases":                       notSupported("ALTER TABLE", "public.orders"),
		"ALTER TABLE crm.accounts SET SCHEMA public":                          notSupported("ALTER TABLE", "crm.accounts"),
		"LOCK TABLE public.orders":                                            notSupported("LOCK TABLE", "public.orders"),
		"CREATE TABLE notes (id bigint, o bigint REFERENCES public.orders)":   notSupported("CREATE TABLE", "public.orders"),
		"ALTER TABLE notes ADD FOREIGN KEY (o) REFERENCES public.orders (id)": notSupported("ALTER TABLE", "public.orders"),
		"CREATE TABLE public.orders (id bigint)":                              exists("orders"),
		"CREATE TABLE public.orders AS SELECT 1 AS id":                        exists("orders"),
		"CREATE VIEW public.orders AS SELECT 1 AS id":                         exists("orders"),
		"CREATE SEQUENCE crm.accounts":                                        exists("accounts"),
		"SELECT 1 AS id INTO public.orders":                                   exists("orders"),
		"EXPLAIN ANALYZE CREATE TABLE public.orders AS SELECT 1 AS id":        exists("orders"),
		"EXPLAIN CREATE TABLE IF NOT EXISTS public.orders AS SELECT 1 AS id":  exists("orders"),
		"DROP TRIGGER audit ON public.orders":                                 notSupported("DROP TRIGGER", "public.orders"),
		"DROP POLICY p ON crm.accounts":                                       notSupported("DROP POLICY", "crm.accounts"),
		"DROP VIEW public.orders":                                             notSupported("DROP VIEW", "public.orders"),
		"CREATE MATERIALIZED VIEW public.orders AS SELECT 1 AS id":            exists("orders"),
		"ALTER TABLE public.notes RENAME TO orders":                           exists("orders"),
		"ALTER TABLE staging.orders SET SCHEMA public":                        exists("orders"),
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := planSharded(t, catalogWithOrders(t), nil, sql)
			requireDiagnostic(t, err, want[0], want[1])
		})
	}

	// A name without one is settled when the statement runs.
	for sql, want := range map[string]string{
		"ALTER TABLE orders ADD COLUMN note text":          "ShardedTableGuard(creates=[] references=[orders] ",
		"CREATE TABLE orders (id bigint)":                  "ShardedTableGuard(creates=[orders] references=[] ",
		"CREATE TABLE notes (id bigint REFERENCES orders)": "ShardedTableGuard(creates=[] references=[orders] ",
		"ALTER TABLE notes RENAME TO orders":               "ShardedTableGuard(creates=[orders] references=[] ",
		"TRUNCATE notes, orders, accounts":                 "ShardedTableGuard(creates=[] references=[orders accounts] ",
		"CREATE VIEW accounts AS SELECT 1 AS id":           "ShardedTableGuard(creates=[accounts] references=[] ",
		"SELECT 1 AS id INTO orders":                       "ShardedTableGuard(creates=[orders] references=[] ",
		"DROP VIEW notes, orders":                          "ShardedTableGuard(creates=[] references=[orders] ",
		"DROP RULE r ON accounts":                          "ShardedTableGuard(creates=[] references=[accounts] ",
		"DROP INDEX IF EXISTS orders":                      "ShardedTableGuard(creates=[] references=[orders] ",
		// IF NOT EXISTS skips the statement when it runs, whatever it names.
		"CREATE TABLE IF NOT EXISTS public.orders (id bigint)":                         "ShardedTableGuard(creates=[public.orders] references=[] ",
		"CREATE TABLE IF NOT EXISTS public.orders (id bigint REFERENCES crm.accounts)": "ShardedTableGuard(creates=[public.orders] references=[crm.accounts] ",
		"CREATE SEQUENCE IF NOT EXISTS orders":                                         "ShardedTableGuard(creates=[orders] references=[] ",
		"CREATE MATERIALIZED VIEW IF NOT EXISTS crm.accounts AS SELECT 1 AS id":        "ShardedTableGuard(creates=[crm.accounts] references=[] ",
	} {
		t.Run(sql, func(t *testing.T) {
			plan, err := planSharded(t, catalogWithOrders(t), nil, sql)
			require.NoError(t, err)
			assert.Contains(t, plan.Primitive.String(), want)
			assert.Equal(t, engine.PlanTypeShardedTableGuard, plan.Type)
		})
	}

	// Statements that reach no sharded table keep their plan, and so do
	// queries and data changes, which PostgreSQL answers.
	for _, sql := range []string{
		"ALTER TABLE notes ADD COLUMN note text",
		"ALTER TABLE staging.orders ADD COLUMN note text",
		"CREATE TABLE staging.orders (id bigint)",
		"CREATE VIEW recent AS SELECT * FROM public.orders",
		"CREATE TABLE recent AS SELECT * FROM public.orders",
		"SELECT * FROM public.orders",
		"INSERT INTO orders VALUES (1)",
		"DELETE FROM public.orders",
		"DROP SCHEMA staging",
		"ALTER SCHEMA staging RENAME TO old",
		"DROP VIEW notes, staging.orders",
		"DROP TRIGGER audit ON notes",
		"DROP FUNCTION orders()",
		"EXPLAIN SELECT * FROM public.orders",
		"EXPLAIN ANALYZE CREATE TABLE recent AS SELECT * FROM public.orders",
	} {
		t.Run(sql, func(t *testing.T) {
			plan, err := planSharded(t, catalogWithOrders(t), nil, sql)
			require.NoError(t, err)
			assert.Equal(t, engine.PlanTypeRoute, plan.Type)
		})
	}

	// A temporary relation is in the session's temporary schema: it may have
	// a sharded table's name, as it may have any other table's.
	for _, sql := range []string{
		"CREATE TEMP TABLE orders (id bigint)",
		"CREATE TEMP TABLE orders AS SELECT 1 AS id",
		"SELECT 1 AS id INTO TEMP orders",
	} {
		t.Run(sql, func(t *testing.T) {
			plan, err := planSharded(t, catalogWithOrders(t), nil, sql)
			require.NoError(t, err)
			assert.NotEqual(t, engine.PlanTypeShardedTableGuard, plan.Type)
		})
	}

	t.Run("without sharded tables nothing is guarded", func(t *testing.T) {
		for _, catalog := range []engine.ShardedTableCatalog{nil, planningCatalog{}} {
			plan, err := planSharded(t, catalog, nil, "ALTER TABLE public.orders ADD COLUMN note text")
			require.NoError(t, err)
			assert.Equal(t, engine.PlanTypeRoute, plan.Type)
		}
	})

	t.Run("the session's transaction changes what is sharded", func(t *testing.T) {
		state := handler.NewMultigatewayConnectionState()
		state.RecordShardedTableCreated("public", "items", "commerce", []string{"0-80", "80-inf"})
		state.RecordShardedTableDropped("public", "orders")
		_, err := planSharded(t, catalogWithOrders(t), state, "ALTER TABLE public.items ADD COLUMN note text")
		requireDiagnostic(t, err, mterrors.PgSSFeatureNotSupported, `ALTER TABLE is not supported on sharded table "public.items" yet`)
		plan, err := planSharded(t, catalogWithOrders(t), state, "CREATE TABLE public.orders (id bigint)")
		require.NoError(t, err, "dropped in this transaction, the name is free")
		assert.Equal(t, engine.PlanTypeRoute, plan.Type)
	})
}

func TestPlan_SchemasWithShardedTablesStay(t *testing.T) {
	for sql, want := range map[string]string{
		"DROP SCHEMA crm": `DROP SCHEMA is not supported on schema "crm" while it has sharded tables: drop sharded table "crm.accounts" first`,
		"DROP SCHEMA IF EXISTS staging, public CASCADE": `DROP SCHEMA is not supported on schema "public" while it has sharded tables: drop sharded table "public.orders" first`,
		"ALTER SCHEMA crm RENAME TO sales":              `ALTER SCHEMA is not supported on schema "crm" while it has sharded tables: drop sharded table "crm.accounts" first`,
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := planSharded(t, catalogWithOrders(t), nil, sql)
			requireDiagnostic(t, err, mterrors.PgSSFeatureNotSupported, want)
		})
	}
}

// The statement that ends a transaction carries the catalog, to end the
// transaction's catalog transaction with it.
func TestPlanTransactionStmt_CarriesTheShardedTableCatalog(t *testing.T) {
	for _, sql := range []string{"BEGIN", "COMMIT", "ROLLBACK"} {
		plan, err := planSharded(t, catalogWithOrders(t), nil, sql)
		require.NoError(t, err)
		assert.Equal(t, engine.PlanTypeTransaction, plan.Type)
	}
}
