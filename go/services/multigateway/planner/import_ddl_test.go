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

package planner

import (
	"bytes"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	querypb "github.com/multigres/multigres/go/pb/query"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

const testImportOperation = "6f1c2a4e-0000-4000-8000-000000000001"

// fakeCatalog serves one snapshot per database.
type fakeCatalog map[string]*shardingcatalog.Snapshot

func (f fakeCatalog) Snapshot(database string) *shardingcatalog.Snapshot { return f[database] }

// testSnapshot is a snapshot with only the default tablegroup, and the given
// unfinished imports.
func testSnapshot(t *testing.T, operations ...string) *shardingcatalog.Snapshot {
	t.Helper()
	pb := &shardingcatalogpb.Snapshot{
		RoutingVersion: 1,
		Tablegroups: []*shardingcatalogpb.TableGroup{
			{TablegroupId: 1, Name: "default", State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE},
		},
		Shards: []*shardingcatalogpb.Shard{{
			ShardId: 1, TablegroupId: 1, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{},
			State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE,
		}},
	}
	for _, id := range operations {
		pb.Operations = append(pb.Operations, &shardingcatalogpb.Operation{OperationId: id, Kind: "import"})
	}
	snap, err := shardingcatalog.New(pb)
	require.NoError(t, err)
	return snap
}

func TestChangesSchema(t *testing.T) {
	for _, sql := range []string{
		"CREATE TABLE t (id int)",
		"CREATE UNLOGGED TABLE t (id int)",
		"ALTER TABLE t ADD COLUMN v text",
		"DROP TABLE t",
		"DROP TABLE IF EXISTS tmp_t",
		"CREATE INDEX ON t (id)",
		"CREATE VIEW v AS SELECT 1",
		"CREATE MATERIALIZED VIEW mv AS SELECT 1",
		"CREATE TABLE t2 AS SELECT 1",
		"SELECT 1 INTO t2",
		"EXPLAIN ANALYZE CREATE TABLE t2 AS SELECT 1",
		"CREATE SEQUENCE s",
		"ALTER SEQUENCE s RESTART",
		"CREATE SCHEMA app",
		"CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'",
		"CREATE TYPE mood AS ENUM ('ok')",
		"CREATE EXTENSION pg_trgm",
		"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()",
		"ALTER TABLE t RENAME TO u",
		"COMMENT ON TABLE t IS 'x'",
		"GRANT SELECT ON t TO app",
		"REVOKE SELECT ON t FROM app",
		"CREATE POLICY p ON t USING (true)",
	} {
		assert.True(t, changesSchema(parseOne(t, sql)), sql)
	}
	for _, sql := range []string{
		"SELECT 1",
		"SELECT 1 UNION SELECT 2",
		"INSERT INTO t VALUES (1)",
		"UPDATE t SET v = 1",
		"DELETE FROM t",
		"TRUNCATE t",
		"COPY t FROM STDIN",
		"BEGIN",
		"COMMIT",
		"SET search_path = app",
		"SHOW search_path",
		"EXPLAIN SELECT 1",
		"EXPLAIN ANALYZE INSERT INTO t VALUES (1)",
		"PREPARE p AS SELECT 1",
		"EXECUTE p",
		"DEALLOCATE p",
		"LOCK TABLE t",
		"VACUUM t",
		"ANALYZE t",
		"REINDEX TABLE t",
		"REFRESH MATERIALIZED VIEW mv",
		"CALL p()",
		"DO $$ BEGIN END $$",
		"CREATE TEMP TABLE tmp_t (id int)",
		"CREATE TEMP TABLE tmp_t AS SELECT 1",
		"SELECT 1 INTO TEMP tmp_t",
		"CREATE TEMP VIEW tmp_v AS SELECT 1",
		"CREATE TEMP SEQUENCE tmp_s",
		"CREATE ROLE app",
		"ALTER ROLE app LOGIN",
		"DROP ROLE app",
		"GRANT app TO other",
		"CREATE CONNECTION onprem OPTIONS (host 'h')",
		"CREATE MIGRATION v2_in FROM v2 INTO default",
		"DROP MIGRATION v2_in FORCE",
		"CREATE FOREIGN TABLEGROUP v2 CONNECTION onprem",
		"ALTER FOREIGN TABLEGROUP v2 ADD TABLES IN SCHEMA public",
		"DROP FOREIGN TABLEGROUP v2",
	} {
		assert.False(t, changesSchema(parseOne(t, sql)), sql)
	}
}

func TestChangesRoles(t *testing.T) {
	for _, sql := range []string{
		"CREATE ROLE app",
		"CREATE USER app PASSWORD 'secret'",
		"ALTER ROLE app LOGIN",
		"ALTER USER app PASSWORD 'secret'",
		"ALTER ROLE app SET search_path = app",
		"ALTER ROLE ALL SET work_mem = '64MB'",
		"ALTER ROLE app RENAME TO app2",
		"DROP ROLE app",
		"DROP USER IF EXISTS app",
		"GRANT app TO other",
		"REVOKE app FROM other",
	} {
		assert.True(t, changesRoles(parseOne(t, sql)), sql)
	}
	for _, sql := range []string{
		"SET ROLE app",
		"RESET ROLE",
		"SET SESSION AUTHORIZATION app",
		"GRANT SELECT ON t TO app",
		"ALTER TABLE t RENAME TO u",
		"SELECT 1",
	} {
		assert.False(t, changesRoles(parseOne(t, sql)), sql)
	}
}

func TestPlan_RefusesRoleChangesWhileImporting(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(bytes.NewBuffer(nil), nil))
	p := NewPlanner("default", logger, nil)
	p.SetShardingCatalog(fakeCatalog{
		"app":   testSnapshot(t, testImportOperation),
		"other": testSnapshot(t),
	})
	conn := func(db string) *server.Conn {
		return server.NewTestConn(&bytes.Buffer{}, server.WithTestDatabase(db)).Conn
	}

	for _, sql := range []string{"CREATE ROLE app LOGIN", "ALTER ROLE app RENAME TO app2"} {
		_, err := p.Plan(sql, parseOne(t, sql), conn("app"), PlanOptions{})
		require.Error(t, err, sql)
		var diag *mterrors.PgDiagnostic
		require.True(t, errors.As(err, &diag), "%T: %v", err, err)
		assert.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code)
		assert.Equal(t, "role changes are not allowed while a migration imports into this database", diag.Message, sql)
		assert.Contains(t, diag.Detail, testImportOperation)
		assert.Contains(t, diag.Hint, "switched to its target")
	}

	sql := "SET ROLE app"
	_, err := p.Plan(sql, parseOne(t, sql), conn("app"), PlanOptions{})
	assert.NoError(t, err, "SET ROLE changes only the session")

	sql = "CREATE ROLE app LOGIN"
	_, err = p.Plan(sql, parseOne(t, sql), conn("other"), PlanOptions{})
	assert.NoError(t, err, "no import into other")
}

// A cancelled import leaves its source the home. Logins still check the default
// tablegroup, so role changes stay refused; schema changes go to the source.
func TestPlan_RefusesRoleChangesWhileAForeignTablegroupIsTheHome(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(bytes.NewBuffer(nil), nil))
	snap, err := shardingcatalog.New(&shardingcatalogpb.Snapshot{
		RoutingVersion:   1,
		HomeTablegroupId: 2,
		Tablegroups: []*shardingcatalogpb.TableGroup{
			{TablegroupId: 1, Name: "default", State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE},
			{TablegroupId: 2, Name: "v2-src", State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE},
		},
		Shards: []*shardingcatalogpb.Shard{
			{ShardId: 1, TablegroupId: 1, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE},
			{ShardId: 2, TablegroupId: 2, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE},
		},
	})
	require.NoError(t, err)
	p := NewPlanner("default", logger, nil)
	p.SetShardingCatalog(fakeCatalog{"app": snap})
	conn := server.NewTestConn(&bytes.Buffer{}, server.WithTestDatabase("app")).Conn

	for _, sql := range []string{"CREATE ROLE app LOGIN", "ALTER ROLE app PASSWORD 'x'", "GRANT app TO other"} {
		_, err := p.Plan(sql, parseOne(t, sql), conn, PlanOptions{})
		require.Error(t, err, sql)
		var diag *mterrors.PgDiagnostic
		require.True(t, errors.As(err, &diag), "%T: %v", err, err)
		assert.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code)
		assert.Equal(t, `role changes are not allowed while tablegroup "v2-src" serves this database`, diag.Message, sql)
		assert.Contains(t, diag.Hint, `DROP FOREIGN TABLEGROUP "v2-src"`)
	}
	for _, sql := range []string{"SET ROLE app", "CREATE TABLE t (id int)"} {
		_, err := p.Plan(sql, parseOne(t, sql), conn, PlanOptions{})
		assert.NoError(t, err, sql)
	}
}

// During an import a DROP runs only when it can drop nothing but the session's
// temporary objects.
func TestPlan_DropsTemporaryObjectsWhileImporting(t *testing.T) {
	p := NewPlanner("default", slog.New(slog.DiscardHandler), nil)
	p.SetShardingCatalog(fakeCatalog{"app": testSnapshot(t, testImportOperation), "other": testSnapshot(t)})
	conn := func(db string) *server.Conn {
		return server.NewTestConn(&bytes.Buffer{}, server.WithTestDatabase(db)).Conn
	}
	withTemp := handler.NewMultigatewayConnectionState()
	withTemp.SetReservedConnection(protoutil.NewTarget("", "default", "0-inf", querypb.Mode_MODE_WRITABLE), &querypb.ReservedState{
		ReservedConnectionId: 1,
		ReservationReasons:   protoutil.ReasonTempTable,
	})

	for _, tc := range []struct {
		sql   string
		state *handler.MultigatewayConnectionState
		want  string // the statement that runs, "" when refused
	}{
		{"DROP TABLE a, b CASCADE", withTemp, "DROP TABLE pg_temp.a, pg_temp.b CASCADE"},
		{"DROP VIEW v", withTemp, "DROP VIEW pg_temp.v"},
		{"DROP SEQUENCE s", withTemp, "DROP SEQUENCE pg_temp.s"},
		{"DROP TABLE a, pg_temp.b", withTemp, "DROP TABLE pg_temp.a, pg_temp.b"},
		{"DROP TABLE IF EXISTS pg_temp.a", nil, "DROP TABLE IF EXISTS pg_temp.a"},
		{"DROP TABLE a", nil, ""},
		{"DROP TABLE IF EXISTS a", withTemp, ""},
		{"DROP TABLE a, public.b", withTemp, ""},
		{"DROP TABLE app.pg_temp.a", withTemp, ""},
		{"DROP INDEX i", withTemp, ""},
		{"DROP SCHEMA pg_temp", withTemp, ""},
	} {
		plan, err := p.Plan(tc.sql, parseOne(t, tc.sql), conn("app"), PlanOptions{State: tc.state})
		if tc.want == "" {
			var diag *mterrors.PgDiagnostic
			require.True(t, errors.As(err, &diag), "%s: %v", tc.sql, err)
			assert.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code, tc.sql)
			continue
		}
		require.NoError(t, err, tc.sql)
		assert.Equal(t, tc.want, plan.Primitive.GetQuery(), tc.sql)
	}

	sql := "DROP TABLE a"
	plan, err := p.Plan(sql, parseOne(t, sql), conn("other"), PlanOptions{State: withTemp})
	require.NoError(t, err)
	assert.Equal(t, sql, plan.Primitive.GetQuery(), "without an import a DROP is not changed")
}

func TestPlan_RefusesSchemaChangesWhileImporting(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(bytes.NewBuffer(nil), nil))
	p := NewPlanner("default", logger, nil)
	p.SetShardingCatalog(fakeCatalog{
		"app":   testSnapshot(t, testImportOperation),
		"other": testSnapshot(t),
	})
	conn := func(db string) *server.Conn {
		return server.NewTestConn(&bytes.Buffer{}, server.WithTestDatabase(db)).Conn
	}

	ddl := "CREATE TABLE t (id int)"
	_, err := p.Plan(ddl, parseOne(t, ddl), conn("app"), PlanOptions{})
	require.Error(t, err)
	var diag *mterrors.PgDiagnostic
	require.True(t, errors.As(err, &diag), "%T: %v", err, err)
	assert.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code)
	assert.Equal(t, "schema changes are not allowed while a migration imports into this database", diag.Message)
	assert.Contains(t, diag.Detail, testImportOperation)
	assert.Contains(t, diag.Hint, "DROP MIGRATION ... FORCE")

	for _, sql := range []string{"INSERT INTO t VALUES (1)", "CREATE TEMP TABLE tmp_t (id int)", "DROP MIGRATION v2_in FORCE"} {
		_, err := p.Plan(sql, parseOne(t, sql), conn("app"), PlanOptions{})
		assert.NoError(t, err, "%s is not a schema change", sql)
	}
	for _, db := range []string{"other", "unknown"} {
		_, err := p.Plan(ddl, parseOne(t, ddl), conn(db), PlanOptions{})
		assert.NoError(t, err, "%s has no import, or no snapshot yet", db)
	}

	// Without a catalog (a single pooler) nothing is refused.
	q := NewPlanner("default", logger, nil)
	_, err = q.Plan(ddl, parseOne(t, ddl), conn("app"), PlanOptions{})
	assert.NoError(t, err)
}
