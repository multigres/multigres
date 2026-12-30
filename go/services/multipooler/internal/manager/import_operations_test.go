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

package manager

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// testImportConnectionID is the connection that serves srctg in the import
// tests.
const testImportConnectionID = int64(40)

// importSourceResults returns the reads of an import from srctg (catalog id 2)
// as an active foreign tablegroup served by connection 40, with its one active
// shard 0-inf and its one table public.orders, into the default tablegroup
// (catalog id 1). No operation uses either tablegroup.
func importSourceResults() map[string]*sqltypes.Result {
	return map[string]*sqltypes.Result{
		selectImportSourceSQL: mock.MakeQueryResult([]string{"tablegroup_id", "state", "connection_id", "name"},
			[][]any{{2, "active", testImportConnectionID, "v2conn"}}),
		selectImportSourceShardsSQL: mock.MakeQueryResult([]string{"shard_name", "state"},
			[][]any{{"0-inf", "active"}}),
		selectTableGroupIDSQL:             mock.MakeQueryResult([]string{"tablegroup_id"}, [][]any{{1}}),
		selectImportSourceTablesSQL:       importSourceTablesResult("public.orders"),
		selectDefaultApplicationTablesSQL: mock.MakeQueryResult([]string{"format"}, nil),
		selectTableGroupNameSQL:           mock.MakeQueryResult([]string{"name"}, [][]any{{"srctg"}}),
		setHomeTableGroupSQL:              mock.MakeQueryResult([]string{"?column?"}, [][]any{{1}}),
	}
}

// importOperationsResult is snapshotOperationsQuery's read of the unfinished
// imports ids.
func importOperationsResult(ids ...string) *sqltypes.Result {
	rows := make([][]any, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, []any{id, importOperationKind})
	}
	return mock.MakeQueryResult([]string{"operation_id", "kind"}, rows)
}

// importSourceTablesResult is selectImportSourceTablesSQL's read of tables
// ("schema.table").
func importSourceTablesResult(tables ...string) *sqltypes.Result {
	rows := make([][]any, 0, len(tables))
	for _, t := range tables {
		schema, name, _ := strings.Cut(t, ".")
		rows = append(rows, []any{schema, name})
	}
	return mock.MakeQueryResult([]string{"schema_name", "table_name"}, rows)
}

// importReads are the statements an import creation reads with.
var importReads = []string{selectImportSourceSQL, selectImportSourceShardsSQL, selectTableGroupIDSQL, selectTableGroupOperationSQL, selectImportSourceTablesSQL, selectTableGroupNameSQL, snapshotHomeQuery, selectDefaultApplicationTablesSQL}

// importWrites returns the statements tx recorded, without the reads.
func importWrites(tx *fakeCatalogTx) []fakeCatalogCall {
	var out []fakeCatalogCall
	for _, c := range tx.calls {
		if !slices.Contains(importReads, c.sql) && c.sql != selectImportOperationSourceSQL {
			out = append(out, c)
		}
	}
	return out
}

func testImportCreation() importCreation {
	return importCreation{operationID: importOp, source: "srctg", connectionID: testImportConnectionID, migrationID: 77, tables: []string{"public.orders"}}
}

func TestCreateImportOperation(t *testing.T) {
	tx := &fakeCatalogTx{results: importSourceResults()}
	change, err := createImportOperation(context.Background(), tx, 6, testImportCreation())
	require.NoError(t, err)
	assert.Equal(t, catalogInvalidatesPlans, change, "the home moved, so cached plans are stale")

	writes := importWrites(tx)
	require.Len(t, writes, 3, "the tables stay members of the source")
	assert.Equal(t, fakeCatalogCall{sql: insertFenceSQL, args: []any{importOp, int64(1), (*int64)(nil), fenceStateFencing, int64(6)}}, writes[1],
		"the operation fences the default tablegroup")
	assert.Equal(t, fakeCatalogCall{sql: setHomeTableGroupSQL, args: []any{int64(2)}}, writes[2], "the source becomes the home")
	assert.Equal(t, insertImportOperationSQL, writes[0].sql)
	assert.Equal(t, []any{importOp, importOperationKind, importStatePreparing}, writes[0].args[:3])
	var request importOperationRequest
	require.NoError(t, json.Unmarshal([]byte(writes[0].args[3].(string)), &request))
	assert.Equal(t, importOperationRequest{TableGroupID: 2, Name: "srctg", Target: "default", MigrationID: 77}, request,
		"the operation acts on the source and names the migration that drives it")

	var checked []any
	for _, c := range tx.calls {
		if c.sql == selectTableGroupOperationSQL {
			checked = append(checked, c.args[0])
		}
	}
	assert.Equal(t, []any{int64(2), int64(1)}, checked, "no other operation may use the source or default")
}

// A cancelled import leaves its source the home, and the source can be
// imported again: the home is where it must be, so no cached plan is stale.
func TestCreateImportOperation_TheSourceIsAlreadyTheHome(t *testing.T) {
	results := importSourceResults()
	results[snapshotHomeQuery] = mock.MakeQueryResult([]string{"home_tablegroup_id"}, [][]any{{2}})
	results[setHomeTableGroupSQL] = mock.MakeQueryResult([]string{"?column?"}, nil)
	tx := &fakeCatalogTx{results: results}
	change, err := createImportOperation(context.Background(), tx, 6, testImportCreation())
	require.NoError(t, err)
	assert.Equal(t, catalogRoutingChange, change)
	assert.Contains(t, importWrites(tx), fakeCatalogCall{sql: insertFenceSQL, args: []any{importOp, int64(1), (*int64)(nil), fenceStateFencing, int64(6)}},
		"the default tablegroup is fenced again")
}

func TestCreateImportOperation_RefusesChangedTables(t *testing.T) {
	for _, tt := range []struct {
		name    string
		members []string
		tables  []string
	}{
		{name: "a table added", members: []string{"public.items", "public.orders"}, tables: []string{"public.orders"}},
		{name: "a table removed", members: []string{"public.orders"}, tables: []string{"public.items", "public.orders"}},
		{name: "all tables removed", tables: []string{"public.orders"}},
		{name: "a table replaced", members: []string{"public.items"}, tables: []string{"public.orders"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			results := importSourceResults()
			results[selectImportSourceTablesSQL] = importSourceTablesResult(tt.members...)
			tx := &fakeCatalogTx{results: results}
			c := testImportCreation()
			c.tables = tt.tables
			_, err := createImportOperation(context.Background(), tx, 6, c)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
			var diag *mterrors.PgDiagnostic
			require.ErrorAs(t, err, &diag)
			assert.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code)
			assert.Equal(t, `the tables of foreign tablegroup "srctg" changed while the migration was being created`, diag.Message)
			assert.Equal(t, "Run CREATE MIGRATION again.", diag.Hint)
			assert.Empty(t, importWrites(tx), "nothing is written")
		})
	}
}

func TestCreateImportOperation_CanonicalOperationID(t *testing.T) {
	tx := &fakeCatalogTx{results: importSourceResults()}
	c := testImportCreation()
	c.operationID = "urn:uuid:" + importOp
	_, err := createImportOperation(context.Background(), tx, 6, c)
	require.NoError(t, err)
	for _, w := range importWrites(tx) {
		if w.sql == insertImportOperationSQL {
			assert.Equal(t, importOp, w.args[0])
		}
	}
}

// operationUsing answers selectTableGroupOperationSQL with an unfinished
// operation for the tablegroup id, and nothing for any other.
type operationUsing struct {
	*fakeCatalogTx
	id int64
}

func (o operationUsing) QueryArgs(ctx context.Context, sql string, args ...any) (*sqltypes.Result, error) {
	if sql == selectTableGroupOperationSQL && args[0] == o.id {
		o.calls = append(o.calls, fakeCatalogCall{sql: sql, args: args})
		return mock.MakeQueryResult([]string{"operation_id", "kind"}, [][]any{{otherOp, "drop_tablegroup"}}), nil
	}
	return o.fakeCatalogTx.QueryArgs(ctx, sql, args...)
}

func TestCreateImportOperation_Refused(t *testing.T) {
	sourceRow := func(rows ...[]any) *sqltypes.Result {
		return mock.MakeQueryResult([]string{"tablegroup_id", "state", "connection_id", "name"}, rows)
	}
	shardRows := func(rows ...[]any) *sqltypes.Result {
		return mock.MakeQueryResult([]string{"shard_name", "state"}, rows)
	}
	tests := []struct {
		name     string
		mutate   func(map[string]*sqltypes.Result, *importCreation)
		usedBy   int64
		code     mtrpcpb.Code
		sqlstate string
		contains string
	}{
		{
			name:     "missing source",
			mutate:   func(r map[string]*sqltypes.Result, _ *importCreation) { r[selectImportSourceSQL] = sourceRow() },
			code:     mtrpcpb.Code_NOT_FOUND,
			sqlstate: mterrors.PgSSUndefinedObject,
			contains: `tablegroup "srctg" does not exist`,
		},
		{
			name: "managed source",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectImportSourceSQL] = sourceRow([]any{2, "active", nil, nil})
			},
			code:     mtrpcpb.Code_UNIMPLEMENTED,
			sqlstate: mterrors.PgSSFeatureNotSupported,
			contains: "not a foreign tablegroup",
		},
		{
			name: "source still being created",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectImportSourceSQL] = sourceRow([]any{2, "creating", testImportConnectionID, "v2conn"})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: "is creating, not active",
		},
		{
			name: "source with two shards",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectImportSourceShardsSQL] = shardRows([]any{"0-80", "active"}, []any{"80-inf", "active"})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: "has 2 shards",
		},
		{
			name: "source shard not 0-inf",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectImportSourceShardsSQL] = shardRows([]any{"0-80", "active"})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: "has the shard 0-80",
		},
		{
			name: "source shard not active",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectImportSourceShardsSQL] = shardRows([]any{"0-inf", "preparing"})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: "is preparing, not active",
		},
		{
			name:     "source rebound to another connection",
			mutate:   func(_ map[string]*sqltypes.Result, c *importCreation) { c.connectionID = 41 },
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: `now served by connection "v2conn"`,
		},
		{
			name:     "operation id not a uuid",
			mutate:   func(_ map[string]*sqltypes.Result, c *importCreation) { c.operationID = "nope" },
			code:     mtrpcpb.Code_INVALID_ARGUMENT,
			contains: "invalid operation id",
		},
		{
			name:     "another operation acts on the source",
			usedBy:   2,
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectInUse,
			contains: `foreign tablegroup "srctg" is in use by unfinished drop_tablegroup operation ` + otherOp,
		},
		{
			name:     "another operation acts on default",
			usedBy:   1,
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectInUse,
			contains: "the default tablegroup is in use by unfinished drop_tablegroup operation " + otherOp,
		},
		{
			name: "another tablegroup is the home",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[snapshotHomeQuery] = mock.MakeQueryResult([]string{"home_tablegroup_id"}, [][]any{{3}})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: "another tablegroup is the database's home tablegroup",
		},
		{
			name: "default has tables",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectDefaultApplicationTablesSQL] = mock.MakeQueryResult([]string{"format"}, [][]any{{"app.a"}, {"app.b"}})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: "the default tablegroup already has tables",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			results := importSourceResults()
			c := testImportCreation()
			if tt.mutate != nil {
				tt.mutate(results, &c)
			}
			fake := &fakeCatalogTx{results: results}
			var tx executor.InternalTx = fake
			if tt.usedBy != 0 {
				tx = operationUsing{fakeCatalogTx: fake, id: tt.usedBy}
			}
			_, err := createImportOperation(context.Background(), tx, 6, c)
			require.Error(t, err)
			assert.Equal(t, tt.code, mterrors.Code(err), "error: %v", err)
			assert.Contains(t, err.Error(), tt.contains)
			if tt.sqlstate != "" {
				var diag *mterrors.PgDiagnostic
				require.True(t, errors.As(err, &diag), "error carries a SQLSTATE: %v", err)
				assert.Equal(t, tt.sqlstate, diag.Code)
			}
			assert.Empty(t, importWrites(fake), "nothing is written")
		})
	}
}

// importOperationResult is selectImportOperationSourceSQL's read of importOp,
// of kind and in state, importing from srctg (catalog id 2).
func importOperationResult(kind, state string) *sqltypes.Result {
	return mock.MakeQueryResult([]string{"kind", "state", "tablegroup_id", "name"}, [][]any{{kind, state, 2, "srctg"}})
}

// cancelResults returns the reads a cancellation of importOp, of kind and in
// state, makes while srctg (catalog id 2) is the home.
func cancelResults(kind, state string) map[string]*sqltypes.Result {
	return map[string]*sqltypes.Result{
		selectImportOperationSourceSQL: importOperationResult(kind, state),
		selectTableGroupIDSQL:          mock.MakeQueryResult([]string{"tablegroup_id"}, [][]any{{1}}),
		snapshotHomeQuery:              mock.MakeQueryResult([]string{"home_tablegroup_id"}, [][]any{{2}}),
	}
}

func TestCancelImportOperation(t *testing.T) {
	tx := &fakeCatalogTx{results: cancelResults(importOperationKind, importStatePreparing)}
	change, err := cancelImportOperation(context.Background(), tx, importOp, "cancelled by DROP MIGRATION FORCE")
	require.NoError(t, err)
	assert.Equal(t, catalogRoutingChange, change, "the home does not move, so no cached plan is stale")
	assert.Equal(t, []fakeCatalogCall{
		{sql: deleteOperationFencesSQL, args: []any{importOp}},
		{sql: failImportOperationSQL, args: []any{importOp, opStateFailed, "cancelled by DROP MIGRATION FORCE"}},
	}, importWrites(tx), "the fences go, the operation ends failed, and the source stays the home")
}

func TestCancelImportOperation_States(t *testing.T) {
	tests := []struct {
		name     string
		kind     string
		state    string
		missing  bool
		switched bool
		code     mtrpcpb.Code
		contains string
	}{
		{name: "already cancelled", kind: importOperationKind, state: opStateFailed},
		{name: "done", kind: importOperationKind, state: opStateDone, code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "is done"},
		{name: "not an import", kind: operationKindCreateTableGroup, state: operationStateCreating, code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "not an import"},
		{name: "missing", missing: true, code: mtrpcpb.Code_NOT_FOUND, contains: "does not exist"},
		{name: "switched", kind: importOperationKind, state: importStatePreparing, switched: true, code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "has switched to its target"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			results := cancelResults(tt.kind, tt.state)
			if tt.missing {
				results[selectImportOperationSourceSQL] = mock.MakeQueryResult([]string{"kind", "state", "tablegroup_id", "name"}, nil)
			}
			if tt.switched {
				// The default tablegroup is the home: the import switched.
				results[snapshotHomeQuery] = mock.MakeQueryResult([]string{"home_tablegroup_id"}, [][]any{{0}})
			}
			tx := &fakeCatalogTx{results: results}
			change, err := cancelImportOperation(context.Background(), tx, importOp, "x")
			if tt.code == mtrpcpb.Code_OK {
				require.NoError(t, err)
				assert.Equal(t, catalogNoSnapshotChange, change)
			} else {
				require.Error(t, err)
				assert.Equal(t, tt.code, mterrors.Code(err), "error: %v", err)
				assert.Contains(t, err.Error(), tt.contains)
			}
			assert.Empty(t, importWrites(tx), "nothing is written")
		})
	}
}

// CreateImport and CancelImport run the caller's write inside the catalog
// write: it commits with the operation, and its failure rolls the operation
// back.
func TestCreateImport_RunsTheCallersWriteInTheCatalogWrite(t *testing.T) {
	expectImport := func(env *tableGroupTestEnv) {
		results := importSourceResults()
		results[selectFencesSQL] = fenceResult()
		results[snapshotOperationsQuery] = importOperationsResult(importOp)
		env.expectCatalogWrite(results)
		env.expect("^"+regexp.QuoteMeta(selectTableGroupOperationSQL)+"$", []string{"operation_id", "kind"}, nil)
		env.expect("^"+regexp.QuoteMeta(insertImportOperationSQL)+"$", nil, nil)
		env.expect("^"+regexp.QuoteMeta(advanceBothVersionsSQL)+"$", []string{"routing_version", "plan_epoch"}, [][]any{{int64(6), int64(3)}})
	}

	t.Run("commits together", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		expectImport(env)
		var ran bool
		err := env.pm.CreateImport(t.Context(), importOp, "srctg", testImportConnectionID, 77, []string{"public.orders"}, func(ctx context.Context, tx executor.InternalTx) error {
			ran = true
			assert.NotEmpty(t, env.queriesMatching("INSERT INTO multigres.operation"), "the operation is written first")
			return nil
		})
		require.NoError(t, err)
		assert.True(t, ran)
		assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
		assert.NotEmpty(t, env.queriesMatching("SET routing_version = routing_version"),
			"the versions advance: a snapshot holds the unfinished imports and the home")
		assert.Len(t, env.queriesMatching("INSERT INTO multigres.admission_fence "), 1, "the default tablegroup is fenced in the same write")
	})
	t.Run("the caller's failure rolls back", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		expectImport(env)
		err := env.pm.CreateImport(t.Context(), importOp, "srctg", testImportConnectionID, 77, []string{"public.orders"}, func(context.Context, executor.InternalTx) error {
			return errors.New("insert migration failed")
		})
		require.ErrorContains(t, err, "insert migration failed")
		assert.Empty(t, env.queriesMatching("COMMIT"))
	})
	t.Run("a refused import never runs the caller's write", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		results := importSourceResults()
		results[selectImportSourceSQL] = mock.MakeQueryResult([]string{"tablegroup_id", "state", "connection_id", "name"}, nil)
		env.expectCatalogWrite(results)
		err := env.pm.CreateImport(t.Context(), importOp, "srctg", testImportConnectionID, 77, []string{"public.orders"}, func(context.Context, executor.InternalTx) error {
			t.Fatal("the caller's write ran")
			return nil
		})
		require.Error(t, err)
		assert.Empty(t, env.queriesMatching("COMMIT"))
	})
}

// Once the import's fence is FENCED, its target is closed: nothing is written
// or waited for, whatever version the fence was raised at.
func TestFenceImport_AlreadyFenced(t *testing.T) {
	env := newCatalogTestEnv(t)
	results := shardingCatalogResults()
	results[selectFencesSQL] = fenceResult([]any{int64(9), importOp, int64(1), nil, fenceStateFenced, int64(4)})
	env.expectCatalogWrite(results)

	require.NoError(t, env.pm.FenceImport(t.Context(), importOp, migration.ImportSideTarget, 0))
	assert.Empty(t, env.queriesMatching("INSERT INTO multigres.admission_fence "))
	assert.Empty(t, env.queriesMatching("SET routing_version = routing_version"))
}

func TestCancelImport_RunsTheCallersWriteInTheCatalogWrite(t *testing.T) {
	env := newCatalogTestEnv(t)
	results := cancelResults(importOperationKind, importStatePreparing)
	results[selectFencesSQL] = fenceResult()
	results[snapshotOperationsQuery] = importOperationsResult()
	// The environment answers the home with default: the cancellation's
	// own read sees the source.
	delete(results, snapshotHomeQuery)
	env.expectHome(2)
	env.expectCatalogWrite(results)
	env.expect("^"+regexp.QuoteMeta(deleteOperationFencesSQL)+"$", nil, nil)
	env.expect("^"+regexp.QuoteMeta(failImportOperationSQL)+"$", nil, nil)
	env.expectAdvance(6)

	var ran bool
	err := env.pm.CancelImport(t.Context(), importOp, "cancelled", func(context.Context, executor.InternalTx) error {
		ran = true
		assert.NotEmpty(t, env.queriesMatching("UPDATE multigres.operation SET state"), "the operation is finished first")
		return nil
	})
	require.NoError(t, err)
	assert.True(t, ran)
	assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
}

// The catalog lists a tablegroup's tables in the database collation's order,
// which can differ from Go's byte order: with a linguistic collation,
// public.accounts sorts before public.Users.
func TestCheckImportTablesUnchanged_IgnoresTheCollationOrder(t *testing.T) {
	src := importSource{name: "v2"}
	tables := []string{"public.Users", "public.accounts"}
	require.NoError(t, checkImportTablesUnchanged(src, tables, []string{"public.accounts", "public.Users"}))
	require.NoError(t, checkImportTablesUnchanged(src, tables, []string{"public.Users", "public.accounts"}))

	err := checkImportTablesUnchanged(src, tables, []string{"public.accounts"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "changed while the migration was being created")
}

// The migrator connects to the source because of this answer, so it is refused
// until the cohort holds what the read saw.
func TestResolveImportSource_AnswersOnlyWithDurableState(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.env.expectPrimary()
	st.env.expectPrimary()
	expect := func(sql string, columns []string, row ...any) {
		st.env.expect("^"+regexp.QuoteMeta(sql)+"$", columns, [][]any{row})
	}
	expect(selectImportSourceSQL, []string{"tablegroup_id", "state", "connection_id", "name"}, int64(7), "active", int64(3), "src")
	expect(selectImportSourceShardsSQL, []string{"shard_name", "state"}, "0-inf", "active")
	expect(selectImportSourceTablesSQL, []string{"schema_name", "table_name"}, "public", "orders")
	expect(selectImportSourceSelectorsSQL, []string{"kind", "schema_name", "table_name"}, "schema", "public", "")
	st.set("0/100", "0/50")

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := st.env.pm.ResolveImportSource(ctx, "legacy")
	require.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err), "%v", err)

	st.set("0/100", "0/100")
	src, err := st.env.pm.ResolveImportSource(t.Context(), "legacy")
	require.NoError(t, err)
	require.Equal(t, []string{"public.orders"}, src.Tables)
}
