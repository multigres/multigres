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
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
)

// dropLookup answers DropTableGroup's name lookup with one row, or none, the
// read of the tablegroup's kind with a managed tablegroup, and the row lock
// an active tablegroup's drop takes with nobody holding the tablegroup.
func (env *tableGroupTestEnv) dropLookup(rows ...[]any) {
	env.dropLookupOn("", rows...)
}

// dropLookupOn is dropLookup for a tablegroup served by the named connection:
// a foreign tablegroup, or a managed one when empty.
func (env *tableGroupTestEnv) dropLookupOn(connection string, rows ...[]any) {
	env.expect("^"+regexp.QuoteMeta(selectTableGroupForDropSQL)+"$", []string{"tablegroup_id", "state"}, rows)
	env.expect("^"+regexp.QuoteMeta(lockTableGroupForDropSQL)+"$", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
	var served [][]any
	if connection != "" {
		served = [][]any{{connection}}
	}
	env.expect(regexp.QuoteMeta(selectTableGroupConnectionSQL), []string{"name"}, served)
}

// expectTableCount answers the check DropTableGroup makes of an active
// tablegroup: how many tables it contains.
func (env *tableGroupTestEnv) expectTableCount(tables int64) {
	env.expect("SELECT count\\(\\*\\) FROM multigres.tablegroup_table", []string{"count"}, [][]any{{tables}})
}

func TestDropTableGroup_ActiveRecordsADrop(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.dropLookup([]any{testTableGroupID, tableGroupStateActive})
	env.expectTableCount(0)
	env.expect("UPDATE multigres.tablegroup SET state", nil, nil)
	env.expect("INSERT INTO multigres.operation", nil, nil)
	env.expectCatalogRows()
	env.expectAdvance(5)
	env.expectCommit()

	resp, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
	require.NoError(t, err)
	assert.Equal(t, testTableGroupID, resp.TablegroupId)
	assert.False(t, resp.NotFound)
	assert.False(t, resp.CancelledCreation)
	_, err = uuid.Parse(resp.OperationId)
	require.NoError(t, err, "operation id is a UUID")
	// Moving the tablegroup to dropping changes the snapshot, so the write is
	// checked and the routing version advances, as for a creation.
	assert.Equal(t, []string{
		"SELECT pg_is_in_recovery()",
		"SELECT pg_is_in_recovery()",
		"SELECT routing_version, plan_epoch FROM multigres.catalog_state FOR UPDATE",
		"SELECT tablegroup_id, state FROM multigres.tablegroup WHERE name = $1",
		selectTableGroupConnectionSQL,
		"SELECT tablegroup_id FROM multigres.tablegroup WHERE tablegroup_id = $1 FOR UPDATE NOWAIT",
		"SELECT count(*) FROM multigres.tablegroup_table WHERE tablegroup_id = $1",
		"UPDATE multigres.tablegroup SET state = $2 WHERE tablegroup_id = $1 AND state = $3",
		"INSERT INTO multigres.operation (operation_id, kind, state, request) VALUES ($1, $2, $3, $4::jsonb)",
		snapshotTableGroupsQuery, snapshotShardsQuery, snapshotTablesQuery,
		snapshotShardIndicesQuery, snapshotShardKeysQuery, snapshotShardKeyColumnsQuery, selectFencesSQL,
		"UPDATE multigres.catalog_state SET routing_version = routing_version + 1 RETURNING routing_version, plan_epoch",
		"COMMIT",
	}, env.queries)
}

func TestDropTableGroup_ActiveWithTablesIsRefused(t *testing.T) {
	// A tablegroup holding tables stays active: dropping it would tear down
	// shards in use, and the rows referencing it would keep the drop from
	// ever finishing.
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.dropLookup([]any{testTableGroupID, tableGroupStateActive})
	env.expectTableCount(3)

	_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	assert.Contains(t, err.Error(), "contains 3 table(s)")
	assert.Empty(t, env.queriesMatching("UPDATE multigres"), "nothing is changed")
	assert.Empty(t, env.queriesMatching("COMMIT"), "nothing is committed")
}

// A transaction that is creating or dropping a table in the tablegroup holds
// its row until it ends. The drop holds the catalog_state lock, so it does
// not wait for that transaction: it is refused at once.
func TestDropTableGroup_HeldByAnOpenTransactionIsRefused(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.holdTableGroup()
	env.dropLookup([]any{testTableGroupID, tableGroupStateActive})

	_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	assert.Equal(t, mterrors.PgSSObjectInUse, mterrors.ExtractSQLSTATE(err))
	assert.Contains(t, err.Error(), `tablegroup "commerce" is being used by an open transaction`)
	assert.Empty(t, env.queriesMatching("UPDATE multigres"), "nothing is changed")
	assert.Empty(t, env.queriesMatching("COMMIT"), "nothing is committed")
}

// holdTableGroup makes the row lock of an active tablegroup's drop fail as it
// does while a transaction holds the tablegroup. It goes before dropLookup,
// whose answer to the same statement the mock would otherwise give.
func (env *tableGroupTestEnv) holdTableGroup() {
	env.qs.AddQueryPatternWithError("^"+regexp.QuoteMeta(lockTableGroupForDropSQL)+"$",
		mterrors.NewPgError("ERROR", mterrors.PgSSLockNotAvailable, `could not obtain lock on row in relation "tablegroup"`, ""))
}

// A drop that is refused, or does something else than drop an active
// tablegroup, is answered the same whether or not a transaction holds the
// tablegroup: only the drop of an active tablegroup asks for the row lock.
func TestDropTableGroup_HeldChangesNoOtherAnswer(t *testing.T) {
	t.Run("the wrong kind of tablegroup", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.holdTableGroup()
		env.dropLookupOn("src", []any{testTableGroupID, tableGroupStateActive})

		_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
		require.Error(t, err)
		assert.Equal(t, mterrors.PgSSWrongObjectType, mterrors.ExtractSQLSTATE(err))
	})
	t.Run("another incarnation than the one the caller pinned", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.holdTableGroup()
		env.dropLookup([]any{testTableGroupID + 1, tableGroupStateActive})

		resp, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{
			Name: "commerce", IfExists: true, TablegroupId: testTableGroupID,
		})
		require.NoError(t, err)
		assert.True(t, resp.NotFound)
	})
	t.Run("a tablegroup that is already dropping", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.holdTableGroup()
		env.dropLookup([]any{testTableGroupID, tableGroupStateDropping})
		env.expect("SELECT operation_id FROM multigres.operation", []string{"operation_id"}, [][]any{{testOpID}})

		_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
		require.NoError(t, err)
		assert.Empty(t, env.queriesMatching("FOR UPDATE NOWAIT"))
	})
}

// Any other failure of the lookup, or of the lock, is not mistaken for a held
// tablegroup.
func TestDropTableGroup_LookupFailure(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.qs.AddQueryPatternWithError("^"+regexp.QuoteMeta(selectTableGroupForDropSQL)+"$", errors.New("connection reset"))

	_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
	require.Error(t, err)
	assert.NotEqual(t, mterrors.PgSSObjectInUse, mterrors.ExtractSQLSTATE(err))
	assert.Contains(t, err.Error(), "failed to look up tablegroup")
}

func TestDropTableGroup_LockFailure(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.qs.AddQueryPatternWithError("^"+regexp.QuoteMeta(lockTableGroupForDropSQL)+"$", errors.New("connection reset"))
	env.dropLookup([]any{testTableGroupID, tableGroupStateActive})

	_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
	require.Error(t, err)
	assert.NotEqual(t, mterrors.PgSSObjectInUse, mterrors.ExtractSQLSTATE(err))
	assert.Contains(t, err.Error(), "failed to lock tablegroup")
	assert.Empty(t, env.queriesMatching("UPDATE multigres"), "nothing is changed")
}

func TestDropTableGroup_CreatingCancelsTheCreation(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.dropLookup([]any{testTableGroupID, tableGroupStateCreating})
	env.expect("UPDATE multigres.operation SET cancel_requested = true", []string{"operation_id"}, [][]any{{testOpID}})

	resp, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
	require.NoError(t, err)
	assert.True(t, resp.CancelledCreation)
	assert.Equal(t, testOpID, resp.OperationId, "the caller follows the creation")
	assert.Equal(t, testTableGroupID, resp.TablegroupId)
	assert.Empty(t, env.queriesMatching("INSERT"), "no drop operation is recorded")
	assert.Empty(t, env.queriesMatching("routing_version + 1"), "only operation rows change: no version advance")
}

func TestDropTableGroup_DroppingReturnsTheExistingOperation(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.dropLookup([]any{testTableGroupID, tableGroupStateDropping})
	env.expect("SELECT operation_id FROM multigres.operation", []string{"operation_id"}, [][]any{{testOpID}})

	resp, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
	require.NoError(t, err)
	assert.Equal(t, testOpID, resp.OperationId)
	assert.Empty(t, env.queriesMatching("INSERT"))
}

func TestDropTableGroup_DroppingAfterAFailedCreationRecordsOne(t *testing.T) {
	// A failed creation leaves a dropping tablegroup with no drop operation.
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.dropLookup([]any{testTableGroupID, tableGroupStateDropping})
	env.expect("SELECT operation_id FROM multigres.operation", []string{"operation_id"}, nil)
	env.expect("INSERT INTO multigres.operation", nil, nil)

	resp, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
	require.NoError(t, err)
	_, err = uuid.Parse(resp.OperationId)
	require.NoError(t, err)
	assert.Len(t, env.queriesMatching("INSERT"), 1, "a drop operation is recorded for the caller to wait on")
	assert.Empty(t, env.queriesMatching("routing_version + 1"), "the tablegroup was already dropping: no version advance")
}

func TestDropTableGroup_Missing(t *testing.T) {
	t.Run("is not found", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.dropLookup()
		_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_NOT_FOUND, mterrors.Code(err))
	})
	t.Run("is a no-op with IF EXISTS", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.dropLookup()
		resp, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce", IfExists: true})
		require.NoError(t, err)
		assert.True(t, resp.NotFound)
		assert.Empty(t, resp.OperationId)
	})
	t.Run("a pinned drop treats another incarnation of the name as missing", func(t *testing.T) {
		// The name was recreated by someone else since the caller's first
		// drop: the pinned drop leaves the new tablegroup alone.
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.dropLookup([]any{testTableGroupID + 1, tableGroupStateCreating})
		_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce", TablegroupId: testTableGroupID})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_NOT_FOUND, mterrors.Code(err))
		assert.Empty(t, env.queriesMatching("UPDATE multigres"), "the other incarnation's creation is not cancelled")

		resp, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce", IfExists: true, TablegroupId: testTableGroupID})
		require.NoError(t, err)
		assert.True(t, resp.NotFound)
	})
	t.Run("a pinned drop of the right incarnation proceeds", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.dropLookup([]any{testTableGroupID, tableGroupStateCreating})
		env.expect("UPDATE multigres.operation SET cancel_requested = true", []string{"operation_id"}, [][]any{{testOpID}})
		resp, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce", TablegroupId: testTableGroupID})
		require.NoError(t, err)
		assert.True(t, resp.CancelledCreation)
		assert.Equal(t, testOpID, resp.OperationId)
	})
}

func TestDropTableGroup_Rejects(t *testing.T) {
	t.Run("the default tablegroup, before any catalog access", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "default"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		assert.Equal(t, []string{"SELECT pg_is_in_recovery()"}, env.queries, "no catalog transaction is opened")
	})
	t.Run("not the catalog shard", func(t *testing.T) {
		env := newTableGroupTestEnv(t, "commerce", "0-80")
		_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "other"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	})
	t.Run("not the elected primary", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.pm.stateManager = NewStateManager(env.pm.logger, env.pm.record, nilConsensusStatus)
		env.pm.stateManager.pgMode = pgmode.Primary
		env.expectPrimary()
		_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	})
}

func droppingOperationRow(state string) []any {
	return []any{
		testOpID, operationKindDropTableGroup, state,
		`{"tablegroup_id":7,"name":"commerce"}`, false, "", testCreatedAt, testCreatedAt,
	}
}

func TestGetOperation_Drop(t *testing.T) {
	t.Run("reports the poolers still registered and the claim", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expect("FROM multigres.operation WHERE operation_id", operationColumnsList(), [][]any{droppingOperationRow(operationStateDropping)})
		// A shut-down record of this incarnation still counts; another incarnation's does not.
		env.addPooler(t, "cell1", "commerce-0-inf-old", "commerce", "0-inf", testTableGroupID,
			clustermetadatapb.RoutingRole_ROUTING_ROLE_UNKNOWN, clustermetadatapb.PoolerServingStatus_DISABLED, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_SHUTDOWN)
		env.addServingPrimary(t, "cell2", "commerce", "0-inf", testTableGroupID+1)
		require.NoError(t, env.ts.ClaimTableGroupProvisioning(t.Context(), testTableGroupDB,
			&clustermetadatapb.TableGroupProvisionClaim{Provisioner: "operator", TablegroupId: testTableGroupID, TablegroupName: "commerce"}))

		op, err := env.pm.GetOperation(t.Context(), testOpID)
		require.NoError(t, err)
		assert.Equal(t, multipoolermanagerdatapb.OperationKind_OPERATION_KIND_DROP_TABLEGROUP, op.Kind)
		assert.Equal(t, multipoolermanagerdatapb.OperationState_OPERATION_STATE_DROPPING, op.State)
		assert.Equal(t, testTableGroupID, op.TablegroupId)
		assert.Equal(t, "commerce", op.TablegroupName)
		assert.Equal(t, int32(1), op.PoolersRegistered)
		assert.True(t, op.ClaimHeld)
		assert.Zero(t, op.ShardsDesired)
	})
	t.Run("done reads nothing from topology", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expect("FROM multigres.operation WHERE operation_id", operationColumnsList(), [][]any{droppingOperationRow(operationStateDone)})
		op, err := env.pm.GetOperation(t.Context(), testOpID)
		require.NoError(t, err)
		assert.Equal(t, multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE, op.State)
		assert.Zero(t, op.PoolersRegistered)
		assert.False(t, op.ClaimHeld)
	})
}

func TestCatalogObjects_OperationsViewAndCancel(t *testing.T) {
	// declared returns the statement of catalogDeclaration that starts with
	// prefix. Statements end with a semicolon and a blank line.
	declared := func(prefix string) string {
		t.Helper()
		i := strings.Index(catalogDeclaration, prefix)
		require.GreaterOrEqual(t, i, 0, "catalogDeclaration has no %q", prefix)
		stmt, _, ok := strings.Cut(catalogDeclaration[i:], ";\n\n")
		require.True(t, ok)
		return stmt
	}
	view := declared("CREATE VIEW multigres.operations")
	fn := declared("CREATE FUNCTION multigres.cancel_operation")
	assert.Contains(t, catalogDeclaration, "\nREVOKE EXECUTE ON FUNCTION multigres.cancel_operation(uuid) FROM PUBLIC;\n", "functions are executable by PUBLIC by default")
	for _, col := range []string{"tablegroup_id", "tablegroup_name", "shards", "cancel_requested", "last_error"} {
		assert.Contains(t, view, col)
	}
	assert.NotContains(t, catalogDeclaration, "GRANT", "superusers only, like the statements")
	assert.Contains(t, fn, "SET cancel_requested = true")
	assert.Contains(t, fn, "kind = 'create_tablegroup' AND state = 'creating'", "only a pending creation can be cancelled")
	assert.Contains(t, fn, "RETURNS boolean")
}

func TestDropTableGroup_EveryStatementIsChecked(t *testing.T) {
	// Each statement of the drop transaction can fail; the failure is
	// returned and nothing commits.
	cases := []struct {
		name, state, failing string
	}{
		{"lookup", tableGroupStateActive, "FROM multigres.tablegroup WHERE name"},
		{"table count", tableGroupStateActive, "FROM multigres.tablegroup_table"},
		{"marking dropping", tableGroupStateActive, "UPDATE multigres.tablegroup SET state"},
		{"recording the drop", tableGroupStateActive, "INSERT INTO multigres.operation"},
		{"cancelling the creation", tableGroupStateCreating, "SET cancel_requested = true"},
		{"finding the drop operation", tableGroupStateDropping, "SELECT operation_id FROM multigres.operation"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectLock()
			env.qs.AddQueryPatternWithError(c.failing, errors.New("lock timeout"))
			env.dropLookup([]any{testTableGroupID, c.state})
			env.expectTableCount(0)
			env.expect("UPDATE multigres.tablegroup SET state", nil, nil)
			env.expect("INSERT INTO multigres.operation", nil, nil)
			_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
			require.ErrorContains(t, err, "lock timeout")
			assert.Empty(t, env.queriesMatching("COMMIT"))
		})
	}
}

func TestDropTableGroup_ACorruptCatalogIsAnInternalError(t *testing.T) {
	t.Run("a creating tablegroup without its creation", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.dropLookup([]any{testTableGroupID, tableGroupStateCreating})
		env.expect("UPDATE multigres.operation SET cancel_requested = true", []string{"operation_id"}, nil)
		_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
		assert.Equal(t, mtrpcpb.Code_INTERNAL, mterrors.Code(err))
	})
	t.Run("a dropping tablegroup with two drops", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.dropLookup([]any{testTableGroupID, tableGroupStateDropping})
		env.expect("SELECT operation_id FROM multigres.operation", []string{"operation_id"}, [][]any{{testOpID}, {testDropOpID}})
		_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
		assert.Equal(t, mtrpcpb.Code_INTERNAL, mterrors.Code(err))
	})
	t.Run("an unknown state", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.dropLookup([]any{testTableGroupID, "hibernating"})
		_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
		assert.Equal(t, mtrpcpb.Code_INTERNAL, mterrors.Code(err))
	})
}

// DROP TABLEGROUP refuses a foreign tablegroup and DROP FOREIGN TABLEGROUP a
// managed one, as PostgreSQL's DROP TABLE refuses a foreign table, before
// anything is changed. The diagnostic carries the SQLSTATE and the statement
// to use instead.
func TestDropTableGroup_WrongKindIsRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		connection string
		foreign    bool
		message    string
		hint       string
	}{
		"DROP TABLEGROUP of a foreign tablegroup": {
			"src", false, `tablegroup "commerce" is a foreign tablegroup`, "Use DROP FOREIGN TABLEGROUP to remove a foreign tablegroup.",
		},
		"DROP FOREIGN TABLEGROUP of a managed tablegroup": {
			"", true, `tablegroup "commerce" is not a foreign tablegroup`, "Use DROP TABLEGROUP to remove a tablegroup.",
		},
	} {
		t.Run(name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectLock()
			env.dropLookupOn(tc.connection, []any{testTableGroupID, tableGroupStateActive})

			var err error
			if tc.foreign {
				_, err = env.pm.DropForeignTableGroup(t.Context(), &multipoolermanagerdatapb.DropForeignTableGroupRequest{Name: "commerce"})
			} else {
				_, err = env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
			}
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
			var d *mterrors.PgDiagnostic
			require.ErrorAs(t, err, &d)
			assert.Equal(t, mterrors.PgSSWrongObjectType, d.Code)
			assert.Equal(t, tc.message, d.Message)
			assert.Equal(t, tc.hint, d.Hint)
			assert.Empty(t, env.queriesMatching("UPDATE multigres"), "nothing is changed")
		})
	}
}

// DropForeignTableGroup of a foreign tablegroup records the drop as
// DropTableGroup does for a managed one, and answers with its response.
func TestDropForeignTableGroup(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.dropLookupOn("src", []any{testTableGroupID, tableGroupStateActive})
	env.expectTableCount(0)
	env.expect("UPDATE multigres.tablegroup SET state", nil, nil)
	env.expect("INSERT INTO multigres.operation", nil, nil)
	env.expectCatalogRows()
	env.expectAdvance(5)
	env.expectCommit()

	resp, err := env.pm.DropForeignTableGroup(t.Context(), &multipoolermanagerdatapb.DropForeignTableGroupRequest{Name: "commerce"})
	require.NoError(t, err)
	assert.Equal(t, testTableGroupID, resp.TablegroupId)
	assert.NotEmpty(t, resp.OperationId)
	assert.False(t, resp.NotFound)
	assert.False(t, resp.CancelledCreation)
}
