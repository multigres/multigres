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

package manager

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
)

const (
	testTableGroupDB = "testdb"
	testOpID         = "6b9c6d1e-9c4e-4f2d-8c0a-1d2e3f4a5b6c"
	testTableGroupID = int64(7)
	testCreatedAt    = int64(1793268000000000) // 2026-10-29 10:00:00 UTC, in microseconds since the epoch
)

// tableGroupTestEnv is a manager on the catalog shard with a mock query
// service and an in-memory topology, plus the SQL it ran in order.
type tableGroupTestEnv struct {
	pm      *MultipoolerManager
	qs      *mock.QueryService
	ts      topoclient.Store
	topo    *memorytopo.Factory // SetError makes every topology read fail
	queries []string
	args    [][]any // the arguments of each of queries, in order
}

// newTableGroupTestEnv builds a ready manager serving the given shard of the
// given tablegroup in testdb, as its elected primary: the state manager sees
// postgres out of recovery and this pooler as the active consensus leader.
func newTableGroupTestEnv(t *testing.T, tableGroup, shard string) *tableGroupTestEnv {
	t.Helper()
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "cell1", "cell2")
	env := &tableGroupTestEnv{qs: mock.NewQueryService(), ts: ts, topo: factory}
	logger := slog.New(slog.DiscardHandler)
	record := newRecordFromProto(&clustermetadatapb.Multipooler{
		ShardRef: &clustermetadatapb.ShardRef{Database: testTableGroupDB, TableGroup: tableGroup, Shard: shard},
	})
	env.pm = &MultipoolerManager{
		logger:       logger,
		serviceID:    testPoolerID,
		qsc:          &mockPoolerController{queryService: env.qs},
		topoClient:   env.ts,
		config:       &Config{},
		state:        ManagerStateReady,
		record:       record,
		stateManager: NewStateManager(logger, record, selfLeaderConsensusStatus),
		shutdownCtx:  t.Context(),
	}
	env.pm.stateManager.pgMode = pgmode.Primary
	holdOwnCatalogDurably(env.pm)
	// Every snapshot read ends with the home tablegroup, and every drop checks
	// that its tablegroup is not the home. Here the home is the default
	// tablegroup. Neither read is recorded in env.queries; a test about the
	// home answers them itself first (expectHome, expectIsHome).
	env.qs.AddQueryPattern("^"+regexp.QuoteMeta(snapshotHomeQuery)+"$",
		mock.MakeQueryResult([]string{"home_tablegroup_id"}, [][]any{{int64(0)}}))
	env.qs.AddQueryPattern("^"+regexp.QuoteMeta(selectIsHomeTableGroupSQL)+"$",
		mock.MakeQueryResult([]string{"?column?"}, nil))
	return env
}

func newCatalogTestEnv(t *testing.T) *tableGroupTestEnv {
	t.Helper()
	return newTableGroupTestEnv(t, constants.DefaultTableGroup, constants.DefaultShard)
}

// expect registers a pattern whose match is appended to env.queries. Patterns
// are not consumed: a query is answered by the first registered pattern it
// matches, for as long as the environment lives.
func (env *tableGroupTestEnv) expect(pattern string, columns []string, rows [][]any) {
	env.qs.AddQueryPatternWithArgsCallback(pattern, mock.MakeQueryResult(columns, rows), func(q string, args []any) {
		env.queries = append(env.queries, q)
		env.args = append(env.args, args)
	})
}

// argsOf returns the arguments of each recorded query that contains substr.
func (env *tableGroupTestEnv) argsOf(substr string) [][]any {
	var out [][]any
	for i, q := range env.queries {
		if strings.Contains(q, substr) {
			out = append(out, env.args[i])
		}
	}
	return out
}

// nameTaken registers the claim of a name that already has a row: the insert
// conflicts and returns nothing, and the lookup returns the existing row.
func (env *tableGroupTestEnv) nameTaken(id int64, state string) {
	env.nameTakenBy(id, state, "")
}

// nameTakenBy is nameTaken for a foreign tablegroup served by the named
// connection; empty is a managed tablegroup.
func (env *tableGroupTestEnv) nameTakenBy(id int64, state, connection string) {
	env.expect("ON CONFLICT \\(name\\) DO NOTHING", []string{"tablegroup_id"}, nil)
	env.expect("FROM multigres.tablegroup WHERE name = \\$1 FOR UPDATE", []string{"tablegroup_id", "state"}, [][]any{{id, state}})
	var served [][]any
	if connection != "" {
		served = [][]any{{connection}}
	}
	env.expect(regexp.QuoteMeta(selectTableGroupConnectionSQL), []string{"name"}, served)
}

// expectNoImport registers the import check of a new managed tablegroup when
// no foreign tablegroup exists: the lock of their connections finds none, so
// no migration is read.
func (env *tableGroupTestEnv) expectNoImport() {
	env.expect("^"+regexp.QuoteMeta(lockForeignTableGroupConnectionsSQL)+"$", []string{"connection_id"}, nil)
}

// expectImports registers the import check when a foreign tablegroup exists,
// answering the read of unfinished imports with rows of (name, id, count).
func (env *tableGroupTestEnv) expectImports(rows [][]any) {
	env.expect("^"+regexp.QuoteMeta(lockForeignTableGroupConnectionsSQL)+"$", []string{"connection_id"}, [][]any{{int64(11)}})
	env.expect("^"+regexp.QuoteMeta(selectUnfinishedImportSQL)+"$", []string{"coalesce", "migration_id", "count"}, rows)
}

// expectLock registers what catalogStore.write does before its writer runs: the
// catalog primary check and the catalog_state lock.
func (env *tableGroupTestEnv) expectLock() {
	env.expectPrimary()
	env.expect("FROM multigres.catalog_state FOR UPDATE", []string{"routing_version", "plan_epoch"}, [][]any{{int64(4), int64(2)}})
}

// expectAdvance registers the routing_version increment, returning version.
func (env *tableGroupTestEnv) expectAdvance(version int64) {
	env.expect("UPDATE multigres.catalog_state SET routing_version", []string{"routing_version", "plan_epoch"}, [][]any{{version, int64(0)}})
}

// expectAdvanceBoth registers the increment of routing_version and plan_epoch
// together, returning the versions 5 and 3.
func (env *tableGroupTestEnv) expectAdvanceBoth() {
	env.expect("SET routing_version = routing_version \\+ 1, plan_epoch = plan_epoch \\+ 1",
		[]string{"routing_version", "plan_epoch"}, [][]any{{int64(5), int64(3)}})
}

// expectCommit registers COMMIT, so it shows in env.queries.
func (env *tableGroupTestEnv) expectCommit() {
	env.expect("^COMMIT$", nil, nil)
}

// queriesMatching returns the recorded queries that contain substr.
func (env *tableGroupTestEnv) queriesMatching(substr string) []string {
	var out []string
	for _, q := range env.queries {
		if strings.Contains(q, substr) {
			out = append(out, q)
		}
	}
	return out
}

// foreignDSN is a usable dsn for the catalog database of these tests.
const foreignDSN = "host=db.example.com port=5432 dbname=" + testTableGroupDB + " user=app password=secret"

// expectConnection registers the lookup of a connection by name: the connection a libpq string
// names, completed, as CREATE CONNECTION stores it, with no owner.
func (env *tableGroupTestEnv) expectConnection(id int64, dsn string) {
	env.expectConnectionOwnedBy(id, "", dsn)
}

// expectConnectionOwnedBy is expectConnection for a connection that records its owner role.
func (env *tableGroupTestEnv) expectConnectionOwnedBy(id int64, owner, dsn string) {
	conn, err := backingconn.ParseDSN(dsn)
	if err != nil {
		panic(err)
	}
	conn.Complete()
	data, err := json.Marshal(conn)
	if err != nil {
		panic(err)
	}
	env.expect(connectionLookupPattern, []string{"connection_id", "owner_role", "conninfo"}, [][]any{{id, owner, string(data)}})
	env.expectConnectionServes("", "")
}

// expectConnectionServes registers the read of the other foreign tablegroup a
// connection serves: the named one in state, or none when name is empty. The
// first registration wins, so one made before expectConnection overrides it.
func (env *tableGroupTestEnv) expectConnectionServes(name, state string) {
	var rows [][]any
	if name != "" {
		rows = [][]any{{name, state}}
	}
	env.expect(connectionTableGroupPattern, []string{"name", "state"}, rows)
}

// connectionTableGroupPattern matches the read of the tablegroup a connection serves.
var connectionTableGroupPattern = "^" + regexp.QuoteMeta(selectConnectionTableGroupSQL) + "$"

// connectionLookupPattern matches the read of a connection by name.
var connectionLookupPattern = "^" + regexp.QuoteMeta(selectForeignConnectionSQL) + "$"

func (env *tableGroupTestEnv) expectPrimary() {
	env.expect("SELECT pg_is_in_recovery", []string{"pg_is_in_recovery"}, [][]any{{"f"}})
}

// addPooler registers a pooler record in topology.
func (env *tableGroupTestEnv) addPooler(t *testing.T, cell, name, tableGroup, shard string, tableGroupID int64, role clustermetadatapb.RoutingRole, serving clustermetadatapb.PoolerServingStatus, lifecycle clustermetadatapb.PoolerLifecycleStatus) {
	t.Helper()
	mp := &clustermetadatapb.Multipooler{
		Id:              &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: cell, Name: name},
		ShardRef:        &clustermetadatapb.ShardRef{Database: testTableGroupDB, TableGroup: tableGroup, Shard: shard},
		TablegroupId:    tableGroupID,
		ServingStatus:   serving,
		LifecycleStatus: &clustermetadatapb.PoolerLifecycle{Status: lifecycle},
	}
	if role != clustermetadatapb.RoutingRole_ROUTING_ROLE_UNKNOWN {
		mp.RoutingState = &clustermetadatapb.RoutingState{Role: role}
	}
	require.NoError(t, env.ts.CreateMultipooler(t.Context(), mp))
}

// addServingPrimary registers a serving primary for one shard of a tablegroup.
func (env *tableGroupTestEnv) addServingPrimary(t *testing.T, cell, tableGroup, shard string, tableGroupID int64) {
	t.Helper()
	env.addPooler(t, cell, tableGroup+"-"+shard, tableGroup, shard, tableGroupID,
		clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY, clustermetadatapb.PoolerServingStatus_SERVING, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE)
}

func operationColumnsList() []string {
	return []string{"operation_id", "kind", "state", "request", "cancel_requested", "last_error", "created_at", "updated_at"}
}

func creatingOperationRow(createdAt int64, cancelRequested bool) []any {
	return []any{
		testOpID, operationKindCreateTableGroup, operationStateCreating,
		`{"tablegroup_id":7,"name":"commerce","shards":["0-80","80-inf"]}`, cancelRequested, "", createdAt, createdAt,
	}
}

func TestValidateTableGroupName(t *testing.T) {
	for _, name := range []string{"a", "commerce", "shop-2", "a1", "abcdefghijklmnopqrstuvwxy"} {
		assert.NoError(t, validateTableGroupName(name), name)
	}
	for _, name := range []string{"", "Commerce", "commerce_1", "-shop", "shop-", "abcdefghijklmnopqrstuvwxyz", "a b", "défaut"} {
		err := validateTableGroupName(name)
		require.Error(t, err, name)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err), name)
	}
}

func TestCreateTableGroup_RecordsIntent(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectPrimary()
	env.expectLock()
	env.expect("INSERT INTO multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
	env.expectNoImport()
	env.expect("INSERT INTO multigres.shard", nil, nil)
	env.expect("INSERT INTO multigres.operation", nil, nil)
	env.expectCatalogRows()
	env.expectAdvance(5)
	env.expectCommit()

	// Shards are given out of order; the catalog gets them in canonical order.
	resp, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{
		Name: "commerce", Shards: []string{"80-inf", "0-80"},
	})
	require.NoError(t, err)
	assert.Equal(t, testTableGroupID, resp.TablegroupId)
	assert.False(t, resp.AlreadyExists)
	_, err = uuid.Parse(resp.OperationId)
	require.NoError(t, err, "operation id is a UUID")

	// The RPC checks for the catalog primary and catalogStore.write checks again;
	// the catalog_state lock comes before any other catalog row, the snapshot
	// the write would commit is checked, and the version advances once,
	// inside the transaction.
	want := []string{
		"SELECT pg_is_in_recovery()",
		"SELECT pg_is_in_recovery()",
		"SELECT routing_version, plan_epoch FROM multigres.catalog_state FOR UPDATE",
		"INSERT INTO multigres.tablegroup (name, state) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING RETURNING tablegroup_id",
		lockForeignTableGroupConnectionsSQL,
		"INSERT INTO multigres.shard (tablegroup_id, shard_name, range_start, range_end, state) VALUES ($1, $2, decode($3, 'hex'), decode($4, 'hex'), $5)",
		"INSERT INTO multigres.shard (tablegroup_id, shard_name, range_start, range_end, state) VALUES ($1, $2, decode($3, 'hex'), decode($4, 'hex'), $5)",
		"INSERT INTO multigres.operation (operation_id, kind, state, request) VALUES ($1, $2, $3, $4::jsonb)",
		snapshotTableGroupsQuery, snapshotShardsQuery, snapshotTablesQuery,
		snapshotShardIndicesQuery, snapshotShardKeysQuery, snapshotShardKeyColumnsQuery, selectFencesSQL, snapshotOperationsQuery,
		"UPDATE multigres.catalog_state SET routing_version = routing_version + 1 RETURNING routing_version, plan_epoch",
		"COMMIT",
	}
	assert.Equal(t, want, env.queries)
}

func TestCreateTableGroup_DefaultsToSingleShard(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectPrimary()
	env.expectLock()
	env.expect("INSERT INTO multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
	env.expectNoImport()
	env.expect("INSERT INTO multigres.shard", nil, nil)
	env.expect("INSERT INTO multigres.operation", nil, nil)
	env.expectCatalogRows()
	env.expectAdvance(5)

	_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
	require.NoError(t, err)
	shardInserts := 0
	for _, q := range env.queries {
		if strings.HasPrefix(q, "INSERT INTO multigres.shard") {
			shardInserts++
		}
	}
	assert.Equal(t, 1, shardInserts)
}

// An import copies the source's schemas into default only, so a managed
// tablegroup created during one would hold none of them.
func TestCreateTableGroup_RefusedDuringImport(t *testing.T) {
	newEnv := func(t *testing.T) *tableGroupTestEnv {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.expect("INSERT INTO multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
		env.expect("INSERT INTO multigres.shard", nil, nil)
		env.expect("INSERT INTO multigres.operation", nil, nil)
		env.expectCatalogRows()
		env.expectAdvance(5)
		env.expectCommit()
		return env
	}
	create := func(env *tableGroupTestEnv) error {
		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
		return err
	}
	diagOf := func(t *testing.T, err error) *mterrors.PgDiagnostic {
		t.Helper()
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		var diag *mterrors.PgDiagnostic
		require.ErrorAs(t, err, &diag)
		assert.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code)
		assert.Equal(t, "An import copies the source's schemas into the default tablegroup only.", diag.Detail)
		return diag
	}
	wroteNothing := func(t *testing.T, env *tableGroupTestEnv) {
		t.Helper()
		assert.Empty(t, env.queriesMatching("INSERT INTO multigres.shard"))
		assert.Empty(t, env.queriesMatching("INSERT INTO multigres.operation"))
		assert.Empty(t, env.queriesMatching("COMMIT"), "the claimed name rolls back")
	}

	t.Run("one named import", func(t *testing.T) {
		env := newEnv(t)
		env.expectImports([][]any{{"Shop Import", int64(9001), int64(1)}})

		diag := diagOf(t, create(env))
		assert.Equal(t, `cannot create tablegroup "commerce" while import "Shop Import" is unfinished`, diag.Message)
		assert.Equal(t, `Finish the import with DROP MIGRATION "Shop Import", or cancel it with DROP MIGRATION "Shop Import" FORCE, then create the tablegroup.`, diag.Hint)
		wroteNothing(t, env)
		// The connections are locked after the name is claimed, then the imports are read.
		assert.Equal(t, []string{lockForeignTableGroupConnectionsSQL, selectUnfinishedImportSQL},
			append(env.queriesMatching("FOR UPDATE OF c"), env.queriesMatching("FROM multigres.migration")...))
	})
	t.Run("an import without a name", func(t *testing.T) {
		env := newEnv(t)
		env.expectImports([][]any{{"", int64(9001), int64(1)}})

		diag := diagOf(t, create(env))
		assert.Equal(t, `cannot create tablegroup "commerce" while import 9001 is unfinished`, diag.Message)
		assert.Equal(t, "Finish or cancel the import, then create the tablegroup.", diag.Hint)
		wroteNothing(t, env)
	})
	t.Run("several imports", func(t *testing.T) {
		env := newEnv(t)
		env.expectImports([][]any{{"shop", int64(9001), int64(3)}})

		diag := diagOf(t, create(env))
		assert.Equal(t, `cannot create tablegroup "commerce" while import "shop" and 2 other import(s) are unfinished`, diag.Message)
		assert.Equal(t, "Finish or cancel every import, then create the tablegroup.", diag.Hint)
		wroteNothing(t, env)
	})
	t.Run("a foreign tablegroup with no import", func(t *testing.T) {
		env := newEnv(t)
		env.expectImports(nil)

		require.NoError(t, create(env))
		assert.Len(t, env.queriesMatching("FROM multigres.migration"), 1)
		assert.Len(t, env.queriesMatching("COMMIT"), 1)
	})
	t.Run("no foreign tablegroup reads no migration", func(t *testing.T) {
		env := newEnv(t)
		env.expectNoImport()

		require.NoError(t, create(env))
		assert.Empty(t, env.queriesMatching("FROM multigres.migration"))
	})
	t.Run("a failed read commits nothing", func(t *testing.T) {
		for name, failing := range map[string]string{
			"lock":    lockForeignTableGroupConnectionsSQL,
			"imports": selectUnfinishedImportSQL,
		} {
			t.Run(name, func(t *testing.T) {
				env := newCatalogTestEnv(t)
				env.qs.AddQueryPatternWithError("^"+regexp.QuoteMeta(failing)+"$", errors.New("boom"))
				env.expectPrimary()
				env.expectLock()
				env.expect("INSERT INTO multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
				env.expectImports(nil)
				env.expectCommit()

				err := create(env)
				require.Error(t, err)
				assert.Contains(t, err.Error(), "boom")
				assert.Empty(t, env.queriesMatching("COMMIT"))
			})
		}
	})
	// Neither creates a managed tablegroup now, so neither is checked: an
	// unregistered check query would fail them.
	t.Run("IF NOT EXISTS of an existing tablegroup skips the check", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.nameTaken(testTableGroupID, tableGroupStateActive)

		resp, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce", IfNotExists: true})
		require.NoError(t, err)
		assert.True(t, resp.AlreadyExists)
		assert.Empty(t, env.queriesMatching("FOR UPDATE OF c"))
	})
	t.Run("a foreign tablegroup skips the check", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.expectConnection(11, foreignDSN)
		env.expect("INSERT INTO multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
		env.expect("INSERT INTO multigres.shard", nil, nil)
		env.expect("INSERT INTO multigres.foreign_tablegroup", nil, nil)
		env.expect("INSERT INTO multigres.operation", nil, nil)
		env.expectCatalogRows()
		env.expectAdvance(5)

		_, err := env.pm.CreateForeignTableGroup(t.Context(), &multipoolermanagerdatapb.CreateForeignTableGroupRequest{Name: "external", Connection: "src"})
		require.NoError(t, err)
		assert.Empty(t, env.queriesMatching("FOR UPDATE OF c"))
	})
}

func TestCreateTableGroup_ExistingActive(t *testing.T) {
	t.Run("without IF NOT EXISTS is an error", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.nameTaken(testTableGroupID, tableGroupStateActive)

		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_ALREADY_EXISTS, mterrors.Code(err))
	})
	t.Run("with IF NOT EXISTS is a no-op", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.nameTaken(testTableGroupID, tableGroupStateActive)

		resp, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce", IfNotExists: true})
		require.NoError(t, err)
		assert.True(t, resp.AlreadyExists)
		assert.Equal(t, testTableGroupID, resp.TablegroupId)
		assert.Empty(t, resp.OperationId)
		assert.Len(t, env.queries, 6, "nothing written after the claim conflicts and the kind is read")
		assert.Empty(t, env.queriesMatching("routing_version + 1"), "an unchanged catalog keeps its version")
	})
	t.Run("with IF NOT EXISTS and another kind or connection is an error", func(t *testing.T) {
		for name, tc := range map[string]struct{ existing, requested, wantErr string }{
			"foreign, asked on another connection": {"src", "other", `already exists as a foreign tablegroup on connection "src", not as a foreign tablegroup on connection "other"`},
			"foreign, asked as managed":            {"src", "", `already exists as a foreign tablegroup on connection "src", not as a managed tablegroup`},
			"managed, asked as foreign":            {"", "src", `already exists as a managed tablegroup, not as a foreign tablegroup on connection "src"`},
		} {
			t.Run(name, func(t *testing.T) {
				env := newCatalogTestEnv(t)
				env.expectPrimary()
				env.expectLock()
				if tc.requested != "" {
					env.expectConnection(11, foreignDSN)
				}
				env.nameTakenBy(testTableGroupID, tableGroupStateActive, tc.existing)

				_, _, err := env.createAs(t, "external", tc.requested, true)
				require.Error(t, err)
				assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
				assert.Contains(t, err.Error(), tc.wantErr)
			})
		}
	})
	t.Run("with IF NOT EXISTS and the same connection is a no-op", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.expectConnection(11, foreignDSN)
		env.nameTakenBy(testTableGroupID, tableGroupStateActive, "src")

		_, alreadyExists, err := env.createAs(t, "external", "src", true)
		require.NoError(t, err)
		assert.True(t, alreadyExists)
	})
	t.Run("the default tablegroup is always active", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.nameTaken(int64(1), tableGroupStateActive)

		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "default"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_ALREADY_EXISTS, mterrors.Code(err))
	})
}

func TestCreateTableGroup_ExistingCreating(t *testing.T) {
	t.Run("same layout joins the in-flight operation", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.nameTaken(testTableGroupID, tableGroupStateCreating)
		env.expect("SELECT shard_name FROM multigres.shard", []string{"shard_name"}, [][]any{{"0-80"}, {"80-inf"}})
		env.expect("SELECT operation_id FROM multigres.operation", []string{"operation_id"}, [][]any{{testOpID}})

		resp, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{
			Name: "commerce", Shards: []string{"80-inf", "0-80"},
		})
		require.NoError(t, err)
		assert.Equal(t, testOpID, resp.OperationId)
		assert.Equal(t, testTableGroupID, resp.TablegroupId)
		assert.Empty(t, env.queriesMatching("routing_version + 1"), "joining a creation writes nothing")
	})
	t.Run("different layout is a conflict", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.nameTaken(testTableGroupID, tableGroupStateCreating)
		env.expect("SELECT shard_name FROM multigres.shard", []string{"shard_name"}, [][]any{{"0-80"}, {"80-inf"}})

		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{
			Name: "commerce", Shards: []string{"0-inf"},
		})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		assert.Contains(t, err.Error(), "already being created with shards [0-80 80-inf]")
	})
	t.Run("IF NOT EXISTS joins whatever the layout", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.nameTaken(testTableGroupID, tableGroupStateCreating)
		env.expect("SELECT operation_id FROM multigres.operation", []string{"operation_id"}, [][]any{{testOpID}})

		resp, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{
			Name: "commerce", Shards: []string{"0-inf"}, IfNotExists: true,
		})
		require.NoError(t, err)
		assert.Equal(t, testOpID, resp.OperationId)
		assert.False(t, resp.AlreadyExists)
	})
	t.Run("a creating tablegroup with more than one pending operation is internal", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.nameTaken(testTableGroupID, tableGroupStateCreating)
		env.expect("SELECT shard_name FROM multigres.shard", []string{"shard_name"}, [][]any{{"0-inf"}})
		env.expect("SELECT operation_id FROM multigres.operation", []string{"operation_id"}, [][]any{{testOpID}, {uuid.NewString()}})

		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_INTERNAL, mterrors.Code(err))
		assert.Contains(t, err.Error(), "with 2 pending operations, want 1")
	})
	t.Run("a conflicting row deleted before the lookup asks for a retry", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.expect("ON CONFLICT \\(name\\) DO NOTHING", []string{"tablegroup_id"}, nil)
		env.expect("FROM multigres.tablegroup WHERE name = \\$1 FOR UPDATE", []string{"tablegroup_id", "state"}, nil)

		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_ABORTED, mterrors.Code(err))
	})
	t.Run("dropping is a conflict", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.nameTaken(testTableGroupID, tableGroupStateDropping)

		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	})
}

func TestTableGroupWrites_RejectedOnAStaticLeader(t *testing.T) {
	// A static leader (Minigres) has one shard and no provisioner, so every
	// tablegroup write is refused before it reads anything.
	calls := map[string]func(pm *MultipoolerManager) error{
		"CreateTableGroup": func(pm *MultipoolerManager) error {
			_, err := pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
			return err
		},
		"CreateForeignTableGroup": func(pm *MultipoolerManager) error {
			_, err := pm.CreateForeignTableGroup(t.Context(), &multipoolermanagerdatapb.CreateForeignTableGroupRequest{Name: "commerce", Connection: "conn"})
			return err
		},
		"DropTableGroup": func(pm *MultipoolerManager) error {
			_, err := pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
			return err
		},
		"DropForeignTableGroup": func(pm *MultipoolerManager) error {
			_, err := pm.DropForeignTableGroup(t.Context(), &multipoolermanagerdatapb.DropForeignTableGroupRequest{Name: "commerce"})
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.pm.config.StaticLeader = true
			env.expectPrimary()
			err := call(env.pm)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_UNIMPLEMENTED, mterrors.Code(err))
			assert.Empty(t, env.queries)
		})
	}
}

func TestCreateTableGroup_Rejects(t *testing.T) {
	t.Run("invalid name before any catalog access", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "Commerce"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
		assert.Equal(t, []string{"SELECT pg_is_in_recovery()"}, env.queries)
	})
	t.Run("invalid layout before any catalog access", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce", Shards: []string{"0-80"}})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
		assert.Contains(t, err.Error(), "end of the keyspace")
		assert.Equal(t, []string{"SELECT pg_is_in_recovery()"}, env.queries)
	})
	t.Run("not the catalog shard", func(t *testing.T) {
		env := newTableGroupTestEnv(t, "commerce", "0-80")
		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "other"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		assert.Empty(t, env.queries)
	})
	t.Run("standby", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expect("SELECT pg_is_in_recovery", []string{"pg_is_in_recovery"}, [][]any{{"t"}})
		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	})
	t.Run("not ready", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.pm.state = ManagerStateStarting
		_, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
		require.Error(t, err)
	})
}

// TestTableGroupOps_RequireTheElectedPrimary covers a pooler whose postgres is
// out of recovery but which is not the active consensus leader: a standby
// promoted before its rule is committed, or a former primary not yet demoted.
// Every catalog RPC refuses it, ListTableGroups included.
func TestTableGroupOps_RequireTheElectedPrimary(t *testing.T) {
	calls := map[string]func(pm *MultipoolerManager) error{
		"CreateTableGroup": func(pm *MultipoolerManager) error {
			_, err := pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
			return err
		},
		"GetOperation": func(pm *MultipoolerManager) error {
			_, err := pm.GetOperation(t.Context(), testOpID)
			return err
		},
		"ListTableGroups": func(pm *MultipoolerManager) error {
			_, err := pm.ListTableGroups(t.Context())
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.pm.stateManager = NewStateManager(env.pm.logger, env.pm.record, nilConsensusStatus)
			env.pm.stateManager.pgMode = pgmode.Primary
			env.expectPrimary()
			err := call(env.pm)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
			assert.Contains(t, err.Error(), "not the elected primary of the catalog shard")
			assert.Equal(t, []string{"SELECT pg_is_in_recovery()"}, env.queries, "nothing reads the catalog")
		})
	}
}

// createAs creates the tablegroup as a foreign tablegroup on connection, or as
// a managed one when connection is empty, and returns the operation and
// whether the tablegroup already existed.
func (env *tableGroupTestEnv) createAs(t *testing.T, name, connection string, ifNotExists bool) (string, bool, error) {
	t.Helper()
	if connection == "" {
		resp, err := env.pm.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: name, IfNotExists: ifNotExists})
		return resp.GetOperationId(), resp.GetAlreadyExists(), err
	}
	resp, err := env.pm.CreateForeignTableGroup(t.Context(), &multipoolermanagerdatapb.CreateForeignTableGroupRequest{
		Name: name, Connection: connection, IfNotExists: ifNotExists,
	})
	return resp.GetOperationId(), resp.GetAlreadyExists(), err
}

func TestCreateForeignTableGroup(t *testing.T) {
	foreign := func() *multipoolermanagerdatapb.CreateForeignTableGroupRequest {
		return &multipoolermanagerdatapb.CreateForeignTableGroupRequest{Name: "external", Connection: "src"}
	}

	t.Run("records one 0-inf shard on the connection", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.expectConnection(11, foreignDSN)
		env.expect("INSERT INTO multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
		env.expect("INSERT INTO multigres.shard", nil, nil)
		env.expect("INSERT INTO multigres.foreign_tablegroup", nil, nil)
		env.expect("INSERT INTO multigres.operation", nil, nil)
		env.expectCatalogRows()
		env.expectAdvance(5)
		env.expectCommit()

		resp, err := env.pm.CreateForeignTableGroup(t.Context(), foreign())
		require.NoError(t, err)
		assert.Equal(t, testTableGroupID, resp.TablegroupId)
		assert.False(t, resp.AlreadyExists)
		// The connection is read inside the catalog write, under the catalog_state lock, and
		// locked against a concurrent delete until the foreign_tablegroup row that references
		// it is written.
		assert.Contains(t, env.queries[2], "FROM multigres.catalog_state FOR UPDATE")
		assert.Equal(t, selectForeignConnectionSQL, env.queries[3])
		assert.True(t, strings.HasSuffix(env.queries[3], "FOR KEY SHARE"))
		assert.Equal(t, []any{"src"}, env.args[3])
		// No other tablegroup is on the connection.
		assert.Equal(t, selectConnectionTableGroupSQL, env.queries[4])
		assert.Equal(t, []any{int64(11), "external"}, env.args[4])
		assert.Contains(t, env.queries[5], "INSERT INTO multigres.tablegroup (name, state)")
		assert.Contains(t, env.queries[6], "INSERT INTO multigres.shard (tablegroup_id, shard_name, range_start, range_end, state)")
		assert.Len(t, env.queriesMatching("INSERT INTO multigres.shard"), 1, "one shard")
		// The tablegroup is recorded as foreign, on the connection's id.
		assert.Equal(t, insertForeignTableGroupSQL, env.queries[7])
		assert.Equal(t, []any{testTableGroupID, int64(11)}, env.args[7])
	})
	// A connection serves one foreign tablegroup, so one database has one
	// pooler in front of it.
	t.Run("a connection that serves another tablegroup", func(t *testing.T) {
		for state, msg := range map[string]string{
			tableGroupStateActive:   `connection "src" already serves foreign tablegroup "other"`,
			tableGroupStateCreating: `connection "src" already serves foreign tablegroup "other"`,
			tableGroupStateDropping: `connection "src" still serves foreign tablegroup "other", which is being dropped`,
		} {
			t.Run(state, func(t *testing.T) {
				env := newCatalogTestEnv(t)
				env.expectPrimary()
				env.expectLock()
				env.expectConnectionServes("other", state)
				env.expectConnection(11, foreignDSN)
				_, err := env.pm.CreateForeignTableGroup(t.Context(), &multipoolermanagerdatapb.CreateForeignTableGroupRequest{
					Name: "external", Connection: "src", IfNotExists: true,
				})
				require.Error(t, err)
				assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
				assert.Contains(t, err.Error(), msg)
				assert.Empty(t, env.queriesMatching("INSERT"), "nothing is written")
			})
		}
		for name, register := range map[string]func(env *tableGroupTestEnv){
			"the read fails": func(env *tableGroupTestEnv) {
				env.qs.AddQueryPatternWithError(connectionTableGroupPattern, errors.New("read failed"))
			},
			"the row cannot be scanned": func(env *tableGroupTestEnv) {
				env.expect(connectionTableGroupPattern, []string{}, [][]any{{}})
			},
		} {
			t.Run(name, func(t *testing.T) {
				env := newCatalogTestEnv(t)
				env.expectPrimary()
				env.expectLock()
				register(env)
				env.expectConnection(11, foreignDSN)
				_, err := env.pm.CreateForeignTableGroup(t.Context(), foreign())
				require.Error(t, err)
				assert.Contains(t, err.Error(), "the connection's tablegroup")
				assert.Empty(t, env.queriesMatching("INSERT"), "nothing is written")
			})
		}
	})
	for name, tc := range map[string]struct {
		req  *multipoolermanagerdatapb.CreateForeignTableGroupRequest
		code mtrpcpb.Code
		msg  string
	}{
		"the default tablegroup": {
			&multipoolermanagerdatapb.CreateForeignTableGroupRequest{Name: constants.DefaultTableGroup, Connection: "src"},
			mtrpcpb.Code_INVALID_ARGUMENT, "the default tablegroup cannot be a foreign tablegroup",
		},
		"no connection": {
			&multipoolermanagerdatapb.CreateForeignTableGroupRequest{Name: "external"},
			mtrpcpb.Code_INVALID_ARGUMENT, "a foreign tablegroup needs a connection",
		},
		"an invalid name": {
			&multipoolermanagerdatapb.CreateForeignTableGroupRequest{Name: "Bad_Name", Connection: "src"},
			mtrpcpb.Code_INVALID_ARGUMENT, "",
		},
	} {
		t.Run(name+" is refused before any catalog access", func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectPrimary()
			_, err := env.pm.CreateForeignTableGroup(t.Context(), tc.req)
			require.Error(t, err)
			assert.Equal(t, tc.code, mterrors.Code(err))
			assert.Contains(t, err.Error(), tc.msg)
			assert.Equal(t, []string{"SELECT pg_is_in_recovery()"}, env.queries)
		})
	}

	t.Run("a connection that does not exist", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.expect(connectionLookupPattern, []string{"connection_id", "owner_role", "conninfo"}, nil)
		_, err := env.pm.CreateForeignTableGroup(t.Context(), foreign())
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_NOT_FOUND, mterrors.Code(err))
		assert.Contains(t, err.Error(), `connection "src" does not exist`)
		assert.Empty(t, env.queriesMatching("INSERT"), "nothing is written")
	})
	// How a stored connection is decoded and refused is tested in connection_store_test.go; here
	// only that a refusal reaches the caller and writes nothing.
	t.Run("a connection the pooler would refuse", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.expectConnection(11, "host=a.example.com,b.example.com port=5432 dbname="+testTableGroupDB+" user=app password=secret")
		_, err := env.pm.CreateForeignTableGroup(t.Context(), foreign())
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		assert.Contains(t, err.Error(), "more than one server")
		assert.Empty(t, env.queriesMatching("INSERT"), "nothing is written")
	})
	t.Run("a connection to another database than the cluster's", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.expectConnection(11, "host=db.example.com port=5432 dbname=other user=app password=secret")
		_, err := env.pm.CreateForeignTableGroup(t.Context(), foreign())
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		assert.Contains(t, err.Error(), `serves database "other", which does not match the cluster's database "`+testTableGroupDB+`"`)
		assert.NotContains(t, err.Error(), "secret", "the dsn is never echoed")
	})

	t.Run("a connection whose conninfo cannot be read", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expectLock()
		env.expect(connectionLookupPattern, []string{"connection_id", "owner_role", "conninfo"}, [][]any{{int64(11), "", ""}})
		_, err := env.pm.CreateForeignTableGroup(t.Context(), foreign())
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		assert.Contains(t, err.Error(), "stored connection cannot be read")
		assert.Equal(t, 1, strings.Count(err.Error(), `connection "src"`), "%v", err)
		assert.Empty(t, env.queriesMatching("INSERT"), "nothing is written")
	})
	t.Run("a failed read of the connection writes nothing", func(t *testing.T) {
		for name, register := range map[string]func(env *tableGroupTestEnv){
			"the lookup fails": func(env *tableGroupTestEnv) {
				env.qs.AddQueryPatternWithError(connectionLookupPattern, errors.New("lookup failed"))
			},
			"the row cannot be scanned": func(env *tableGroupTestEnv) {
				env.expect(connectionLookupPattern, []string{"connection_id", "owner_role", "conninfo"}, [][]any{{"not a number", "", ""}})
			},
			"the ownership check fails": func(env *tableGroupTestEnv) {
				env.expectConnectionOwnedBy(11, "owner", foreignDSN)
				env.qs.AddQueryPatternWithError(regexp.QuoteMeta(migration.ConnectionUseDeniedSQL), errors.New("pg_has_role failed"))
			},
		} {
			t.Run(name, func(t *testing.T) {
				env := newCatalogTestEnv(t)
				env.expectPrimary()
				env.expectLock()
				register(env)
				req := foreign()
				req.CallerRole = "mallory"
				_, err := env.pm.CreateForeignTableGroup(t.Context(), req)
				require.Error(t, err)
				assert.NotEqual(t, mtrpcpb.Code_NOT_FOUND, mterrors.Code(err), "a failure is not reported as a missing connection")
				assert.Empty(t, env.queriesMatching("INSERT"), "nothing is written")
			})
		}
	})
	// The kind of an existing tablegroup is read from its shards that are not
	// retired; a failure of that read ends the creation without a write.
	t.Run("an existing tablegroup's connection", func(t *testing.T) {
		t.Run("is read from its foreign_tablegroup row", func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectPrimary()
			env.expectLock()
			env.expectConnection(11, foreignDSN)
			env.nameTakenBy(testTableGroupID, tableGroupStateActive, "src")
			_, err := env.pm.CreateForeignTableGroup(t.Context(), &multipoolermanagerdatapb.CreateForeignTableGroupRequest{
				Name: "external", Connection: "src", IfNotExists: true,
			})
			require.NoError(t, err)
			assert.Equal(t, [][]any{{testTableGroupID}}, env.argsOf("WHERE f.tablegroup_id = $1"))
		})
		for name, register := range map[string]func(env *tableGroupTestEnv){
			"the read fails": func(env *tableGroupTestEnv) {
				env.qs.AddQueryPatternWithError(regexp.QuoteMeta(selectTableGroupConnectionSQL), errors.New("read failed"))
			},
			"the row cannot be scanned": func(env *tableGroupTestEnv) {
				env.expect(regexp.QuoteMeta(selectTableGroupConnectionSQL), []string{}, [][]any{{}})
			},
		} {
			t.Run(name, func(t *testing.T) {
				env := newCatalogTestEnv(t)
				env.expectPrimary()
				env.expectLock()
				env.expectConnection(11, foreignDSN)
				register(env)
				env.nameTakenBy(testTableGroupID, tableGroupStateCreating, "src")
				_, err := env.pm.CreateForeignTableGroup(t.Context(), foreign())
				require.Error(t, err)
				assert.Contains(t, err.Error(), "failed to read the tablegroup's connection")
				assert.Empty(t, env.queriesMatching("INSERT INTO multigres.shard"), "nothing is written")
				assert.Empty(t, env.queriesMatching("INSERT INTO multigres.foreign_tablegroup"))
			})
		}
	})

	// The caller's role must be able to use the connection, as for the
	// migrator's connection operations; a connection it may not use reads as
	// missing, and is refused before anything about it is checked.
	t.Run("the caller's role", func(t *testing.T) {
		owned := func(callerRole string) *multipoolermanagerdatapb.CreateForeignTableGroupRequest {
			req := foreign()
			req.CallerRole = callerRole
			return req
		}
		t.Run("a connection the caller may not use reads as missing", func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectPrimary()
			env.expectLock()
			// Another database's connection, which would otherwise be refused for that.
			env.expectConnectionOwnedBy(11, "owner", "host=db.example.com port=5432 dbname=other user=app password=secret")
			env.expect(regexp.QuoteMeta(migration.ConnectionUseDeniedSQL), []string{"?column?"}, [][]any{{int64(1)}})
			_, err := env.pm.CreateForeignTableGroup(t.Context(), owned("mallory"))
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_NOT_FOUND, mterrors.Code(err))
			assert.Contains(t, err.Error(), `connection "src" does not exist`)
			assert.NotContains(t, err.Error(), "other", "nothing about the connection is revealed")
			assert.Len(t, env.queriesMatching("pg_has_role"), 1, "the ownership is checked")
			assert.Empty(t, env.queriesMatching("INSERT"), "nothing is written")
		})
		t.Run("a connection the caller may use serves the tablegroup", func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectPrimary()
			env.expectLock()
			env.expectConnectionOwnedBy(11, "owner", foreignDSN)
			env.expect(regexp.QuoteMeta(migration.ConnectionUseDeniedSQL), []string{"?column?"}, nil)
			env.expect("INSERT INTO multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
			env.expect("INSERT INTO multigres.shard", nil, nil)
			env.expect("INSERT INTO multigres.foreign_tablegroup", nil, nil)
			env.expect("INSERT INTO multigres.operation", nil, nil)
			env.expectCatalogRows()
			env.expectAdvance(5)
			env.expectCommit()
			_, err := env.pm.CreateForeignTableGroup(t.Context(), owned("owner"))
			require.NoError(t, err)
			assert.Len(t, env.queriesMatching("pg_has_role"), 1)
		})
		for name, tc := range map[string]struct{ caller, owner string }{
			"no caller role (not the SQL path)":  {"", "owner"},
			"a connection that records no owner": {"mallory", ""},
		} {
			t.Run(name+" skips the check", func(t *testing.T) {
				env := newCatalogTestEnv(t)
				env.expectPrimary()
				env.expectLock()
				env.expectConnectionOwnedBy(11, tc.owner, foreignDSN)
				env.expect("INSERT INTO multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
				env.expect("INSERT INTO multigres.shard", nil, nil)
				env.expect("INSERT INTO multigres.foreign_tablegroup", nil, nil)
				env.expect("INSERT INTO multigres.operation", nil, nil)
				env.expectCatalogRows()
				env.expectAdvance(5)
				env.expectCommit()
				_, err := env.pm.CreateForeignTableGroup(t.Context(), owned(tc.caller))
				require.NoError(t, err)
				assert.Empty(t, env.queriesMatching("pg_has_role"))
			})
		}
	})

	// A retry must ask for the kind and connection the tablegroup has, with or
	// without IF NOT EXISTS, which ignores a different shard layout but not a
	// different kind or connection.
	t.Run("the kind and connection are part of what a retry must match", func(t *testing.T) {
		for name, tc := range map[string]struct {
			existing, requested string
			wantErr             string
		}{
			"same connection joins":        {"src", "src", ""},
			"managed row, managed request": {"", "", ""},
			"another connection conflicts": {"src", "other", `as a foreign tablegroup on connection "src", not as a foreign tablegroup on connection "other"`},
			"managed row, foreign request": {"", "src", `as a managed tablegroup, not as a foreign tablegroup on connection "src"`},
			"foreign row, managed request": {"src", "", `as a foreign tablegroup on connection "src", not as a managed tablegroup`},
		} {
			for _, ifNotExists := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, IfNotExists=%v", name, ifNotExists), func(t *testing.T) {
					env := newCatalogTestEnv(t)
					env.expectPrimary()
					env.expectLock()
					if tc.requested != "" {
						env.expectConnection(11, foreignDSN)
					}
					env.nameTakenBy(testTableGroupID, tableGroupStateCreating, tc.existing)
					env.expect("SELECT shard_name FROM multigres.shard", []string{"shard_name"}, [][]any{{"0-inf"}})
					env.expect("SELECT operation_id FROM multigres.operation", []string{"operation_id"}, [][]any{{testOpID}})

					opID, _, err := env.createAs(t, "external", tc.requested, ifNotExists)
					if tc.wantErr != "" {
						require.Error(t, err)
						assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
						assert.Contains(t, err.Error(), "is already being created "+tc.wantErr)
						return
					}
					require.NoError(t, err)
					assert.Equal(t, testOpID, opID)
				})
			}
		}
	})
}

func TestGetOperation(t *testing.T) {
	t.Run("creating reports progress from topology", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expect("FROM multigres.operation WHERE operation_id", operationColumnsList(), [][]any{creatingOperationRow(testCreatedAt, false)})
		env.addServingPrimary(t, "cell1", "commerce", "0-80", testTableGroupID)
		// The other shard has only a replica so far.
		env.addPooler(t, "cell2", "commerce-80-inf", "commerce", "80-inf", testTableGroupID,
			clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA, clustermetadatapb.PoolerServingStatus_SERVING, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE)

		op, err := env.pm.GetOperation(t.Context(), testOpID)
		require.NoError(t, err)
		assert.Equal(t, testOpID, op.OperationId)
		assert.Equal(t, multipoolermanagerdatapb.OperationKind_OPERATION_KIND_CREATE_TABLEGROUP, op.Kind)
		assert.Equal(t, multipoolermanagerdatapb.OperationState_OPERATION_STATE_CREATING, op.State)
		assert.Equal(t, testTableGroupID, op.TablegroupId)
		assert.Equal(t, "commerce", op.TablegroupName)
		assert.Equal(t, int32(2), op.ShardsDesired)
		assert.Equal(t, int32(1), op.ShardsServing)
		assert.False(t, op.CancelRequested)
		assert.Equal(t, time.Date(2026, 10, 29, 10, 0, 0, 0, time.UTC), op.CreatedAt.AsTime())
	})
	t.Run("done reports every shard serving", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		row := creatingOperationRow(testCreatedAt, false)
		row[2] = operationStateDone
		env.expect("FROM multigres.operation WHERE operation_id", operationColumnsList(), [][]any{row})

		op, err := env.pm.GetOperation(t.Context(), testOpID)
		require.NoError(t, err)
		assert.Equal(t, multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE, op.State)
		assert.Equal(t, int32(2), op.ShardsServing)
	})
	t.Run("failed keeps the reason", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		row := creatingOperationRow(testCreatedAt, true)
		row[2] = operationStateFailed
		row[5] = "cancelled"
		env.expect("FROM multigres.operation WHERE operation_id", operationColumnsList(), [][]any{row})

		op, err := env.pm.GetOperation(t.Context(), testOpID)
		require.NoError(t, err)
		assert.Equal(t, multipoolermanagerdatapb.OperationState_OPERATION_STATE_FAILED, op.State)
		assert.Equal(t, "cancelled", op.LastError)
		assert.True(t, op.CancelRequested)
		assert.Equal(t, int32(0), op.ShardsServing)
	})
	t.Run("not found", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expect("FROM multigres.operation WHERE operation_id", operationColumnsList(), nil)
		_, err := env.pm.GetOperation(t.Context(), testOpID)
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_NOT_FOUND, mterrors.Code(err))
	})
	t.Run("a replica refuses", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expect("SELECT pg_is_in_recovery", []string{"pg_is_in_recovery"}, [][]any{{"t"}})
		_, err := env.pm.GetOperation(t.Context(), testOpID)
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	})
	t.Run("not a uuid", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		_, err := env.pm.GetOperation(t.Context(), "nope")
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
		assert.Empty(t, env.queries)
	})
}

func TestListTableGroups(t *testing.T) {
	t.Run("groups shards under their tablegroup, dropping ones included", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expect("FROM multigres.tablegroup t JOIN multigres.shard s", []string{"tablegroup_id", "name", "state", "shard_name", "name"},
			[][]any{
				{int64(7), "commerce", tableGroupStateActive, "0-80", ""},
				{int64(7), "commerce", tableGroupStateActive, "80-inf", ""},
				{int64(9), "analytics", tableGroupStateCreating, "0-inf", "src"},
				{int64(10), "old", tableGroupStateDropping, "0-inf", ""},
			})

		groups, err := env.pm.ListTableGroups(t.Context())
		require.NoError(t, err)
		require.Len(t, groups, 3)
		assert.Equal(t, int64(10), groups[2].TablegroupId)
		assert.Equal(t, shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_DROPPING, groups[2].State, "a dropping tablegroup is the removal signal")
		assert.Equal(t, []string{"0-inf"}, groups[2].Shards)
		assert.Equal(t, int64(7), groups[0].TablegroupId)
		assert.Equal(t, "commerce", groups[0].Name)
		assert.Equal(t, shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE, groups[0].State)
		assert.Equal(t, []string{"0-80", "80-inf"}, groups[0].Shards)
		assert.Equal(t, int64(9), groups[1].TablegroupId)
		assert.Equal(t, "analytics", groups[1].Name)
		assert.Equal(t, shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_CREATING, groups[1].State)
		assert.Equal(t, []string{"0-inf"}, groups[1].Shards)
		assert.Empty(t, groups[0].Connection, "a managed tablegroup has no connection")
		assert.Equal(t, "src", groups[1].Connection)
		// The primary check, the read, and the primary check again once the
		// read is known durable.
		require.Len(t, env.queries, 3)
		assert.Contains(t, env.queries[1], "WHERE t.name <> $1 ORDER BY", "every state is listed")
		// A retired shard is not listed; a foreign tablegroup's connection comes from its
		// foreign_tablegroup row.
		assert.Contains(t, env.queries[1], "JOIN multigres.shard s ON s.tablegroup_id = t.tablegroup_id AND s.state <> $2")
		assert.Contains(t, env.queries[1], "LEFT JOIN multigres.foreign_tablegroup f ON f.tablegroup_id = t.tablegroup_id")
		assert.Equal(t, []any{constants.DefaultTableGroup, shardStateRetired}, env.args[1])
		for _, state := range []string{tableGroupStateCreating, tableGroupStateActive, tableGroupStateDropping} {
			assert.NotEqual(t, shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_UNSPECIFIED, tableGroupStates[state], state)
		}
	})
	t.Run("empty catalog is an empty list, not nil", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expect("FROM multigres.tablegroup t JOIN multigres.shard s", []string{"tablegroup_id", "name", "state", "shard_name", "name"}, nil)
		groups, err := env.pm.ListTableGroups(t.Context())
		require.NoError(t, err)
		assert.NotNil(t, groups)
		assert.Empty(t, groups)
	})
	t.Run("a replica refuses", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expect("SELECT pg_is_in_recovery", []string{"pg_is_in_recovery"}, [][]any{{"t"}})
		_, err := env.pm.ListTableGroups(t.Context())
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	})
	t.Run("not the catalog shard", func(t *testing.T) {
		env := newTableGroupTestEnv(t, "commerce", "0-inf")
		_, err := env.pm.ListTableGroups(t.Context())
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	})
}

func TestPoolerIsServingPrimaryOf(t *testing.T) {
	base := func() *clustermetadatapb.Multipooler {
		return &clustermetadatapb.Multipooler{
			TablegroupId:    testTableGroupID,
			RoutingState:    &clustermetadatapb.RoutingState{Role: clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY},
			ServingStatus:   clustermetadatapb.PoolerServingStatus_SERVING,
			LifecycleStatus: &clustermetadatapb.PoolerLifecycle{Status: clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE},
		}
	}
	assert.True(t, poolerIsServingPrimaryOf(base(), testTableGroupID))

	older := base()
	older.LifecycleStatus = nil
	assert.True(t, poolerIsServingPrimaryOf(older, testTableGroupID), "a record without a lifecycle is accepted")

	stale := base()
	stale.TablegroupId = 3
	assert.False(t, poolerIsServingPrimaryOf(stale, testTableGroupID), "a pooler of another incarnation")

	unknownID := base()
	unknownID.TablegroupId = 0
	assert.False(t, poolerIsServingPrimaryOf(unknownID, testTableGroupID), "a pooler started without the id")

	replica := base()
	replica.RoutingState.Role = clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA
	assert.False(t, poolerIsServingPrimaryOf(replica, testTableGroupID))

	noRole := base()
	noRole.RoutingState = nil
	assert.False(t, poolerIsServingPrimaryOf(noRole, testTableGroupID))

	disabled := base()
	disabled.ServingStatus = clustermetadatapb.PoolerServingStatus_DISABLED
	assert.False(t, poolerIsServingPrimaryOf(disabled, testTableGroupID))

	stopping := base()
	stopping.LifecycleStatus.Status = clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_STOPPING
	assert.False(t, poolerIsServingPrimaryOf(stopping, testTableGroupID))

	starting := base()
	starting.LifecycleStatus.Status = clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_STARTING
	assert.False(t, poolerIsServingPrimaryOf(starting, testTableGroupID))
}
