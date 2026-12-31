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
	"context"
	"errors"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

// dropCols is the column list of the loop's dropping-tablegroups query: the
// tablegroup and its drop operation's id and last_error, both "" without one.
var dropCols = []string{"tablegroup_id", "name", "operation_id", "last_error"}

// testDropOpID is the drop operation of a tablegroup dropped by DropTableGroup.
const testDropOpID = "0f7d2a3e-5b6c-4d8e-9f0a-1b2c3d4e5f60"

// droppingRow is a dropping-tablegroups row for a tablegroup without a drop
// operation, as a failed creation leaves it.
func droppingRow(id int64, name string) []any {
	return []any{id, name, "", ""}
}

// droppedRow is a dropping-tablegroups row for a tablegroup dropped by
// DropTableGroup, with its drop operation and that operation's last_error.
func droppedRow(id int64, name, lastError string) []any {
	return []any{id, name, testDropOpID, lastError}
}

// expectCreations answers the loop's pending-creations query with rows.
func (env *tableGroupTestEnv) expectCreations(rows ...[]any) {
	env.expect("FROM multigres.operation WHERE kind = \\$1 AND state = \\$2 ORDER BY created_at", operationColumnsList(), rows)
}

// expectDroppings answers the loop's dropping-tablegroups query with rows.
func (env *tableGroupTestEnv) expectDroppings(rows ...[]any) {
	env.expect("FROM multigres.tablegroup t LEFT JOIN multigres.operation o", dropCols, rows)
}

// expectShardNames answers finishDropTableGroup's read of the shard names.
func (env *tableGroupTestEnv) expectShardNames(names ...string) {
	rows := make([][]any, len(names))
	for i, n := range names {
		rows[i] = []any{n}
	}
	env.expect("SELECT shard_name FROM multigres.shard WHERE tablegroup_id", []string{"shard_name"}, rows)
}

// commerceShard is the ref of a shard of the commerce test tablegroup.
func commerceShard(shard string) *clustermetadatapb.ShardRef {
	return &clustermetadatapb.ShardRef{Database: testTableGroupDB, TableGroup: "commerce", Shard: shard}
}

// expectRoutingChange registers what catalogStore.write does around a writer that
// reports a routing change: the primary check and catalog_state lock before,
// the snapshot validation read and the version advance after.
func (env *tableGroupTestEnv) expectRoutingChange() {
	env.expectLock()
	env.expectCatalogRows()
	env.expectAdvance(5)
}

// expectDropFences answers the drop's admission fence read: holders are the
// operations still fencing the tablegroup (none by default).
func (env *tableGroupTestEnv) expectDropFences(holders ...string) {
	var rows [][]any
	for _, h := range holders {
		rows = append(rows, []any{h})
	}
	env.expect("^"+regexp.QuoteMeta(droppingTableGroupFenceHolderSQL)+"$", []string{"operation_id"}, rows)
}

// expectOperationFencesDeleted answers the delete of a finishing operation's
// admission fences.
func (env *tableGroupTestEnv) expectOperationFencesDeleted() {
	env.expect("^"+regexp.QuoteMeta(deleteOperationFencesSQL)+"$", nil, nil)
}

const advanceRoutingVersionSQL = "UPDATE multigres.catalog_state SET routing_version = routing_version + 1 RETURNING routing_version, plan_epoch"

func TestReconcileTableGroups_CompletesACreation(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectCreations(creatingOperationRow(time.Now().UnixMicro(), false))
	env.addServingPrimary(t, "cell1", "commerce", "0-80", testTableGroupID)
	env.addServingPrimary(t, "cell2", "commerce", "80-inf", testTableGroupID)
	env.expectRoutingChange()
	env.expect("UPDATE multigres.operation SET state", []string{"operation_id"}, [][]any{{testOpID}})
	env.expectOperationFencesDeleted()
	env.expect("UPDATE multigres.shard SET state", nil, nil)
	env.expect("UPDATE multigres.tablegroup SET state", nil, nil)
	env.expectCommit()
	env.expectDroppings()

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Zero(t, pending)
	// The write runs under catalogStore.write: the catalog_state lock first, then the
	// rows, then the snapshot check and one version advance, in one commit.
	// The finished operation's fences are deleted in the same transaction,
	// which therefore advances routing_version.
	assert.Equal(t, []string{deleteOperationFencesSQL}, env.queriesMatching("DELETE FROM multigres.admission_fence"))
	assert.Equal(t, []string{
		"SELECT routing_version, plan_epoch FROM multigres.catalog_state FOR UPDATE",
		"UPDATE multigres.operation SET state = $2, last_error = NULL, updated_at = now() WHERE operation_id = $1 AND state = $3 AND NOT cancel_requested RETURNING operation_id",
		"UPDATE multigres.shard SET state = $2 WHERE tablegroup_id = $1 AND state = $3",
		"UPDATE multigres.tablegroup SET state = $2 WHERE tablegroup_id = $1 AND state = $3",
		advanceRoutingVersionSQL,
		"COMMIT",
	}, append(env.queriesMatching("FOR UPDATE"), append(env.queriesMatching("UPDATE multigres."), env.queriesMatching("COMMIT")...)...))
}

func TestReconcileTableGroups_WaitsForEveryShard(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectCreations(creatingOperationRow(time.Now().UnixMicro(), false))
	env.addServingPrimary(t, "cell1", "commerce", "0-80", testTableGroupID)
	// The other shard has a replica only, and a primary of another incarnation.
	env.addPooler(t, "cell2", "commerce-80-inf-replica", "commerce", "80-inf", testTableGroupID,
		clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA, clustermetadatapb.PoolerServingStatus_SERVING, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE)
	env.addPooler(t, "cell2", "commerce-80-inf-stale", "commerce", "80-inf", testTableGroupID+1,
		clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY, clustermetadatapb.PoolerServingStatus_SERVING, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE)
	env.expectDroppings()

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, pending)
	assert.Empty(t, env.queriesMatching("UPDATE"), "nothing is written while a shard is missing")
}

func TestReconcileTableGroups_ACompletedOperationIsLeftAlone(t *testing.T) {
	// The compare-and-set finds the operation already done or failed by
	// another pass, or cancelled since this pass read it: no further write,
	// no error. A cancelled one is failed by the next pass.
	env := newCatalogTestEnv(t)
	env.expectCreations(creatingOperationRow(time.Now().UnixMicro(), false))
	env.addServingPrimary(t, "cell1", "commerce", "0-80", testTableGroupID)
	env.addServingPrimary(t, "cell1", "commerce", "80-inf", testTableGroupID)
	env.expectLock()
	env.expect("UPDATE multigres.operation SET state", []string{"operation_id"}, nil)
	env.expectDroppings()

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Zero(t, pending)
	assert.Len(t, env.queriesMatching("UPDATE multigres."), 1)
	assert.Empty(t, env.queriesMatching("routing_version + 1"), "no change, no version advance")
}

func TestReconcileTableGroups_FailsACancelledCreationAndDropsIt(t *testing.T) {
	// A cancelled creation fails and its tablegroup moves to dropping. A pass
	// that lists it dropping (the next one, in practice) deletes it once no
	// pooler record and no claim hold it. No drop operation exists for it.
	env := newCatalogTestEnv(t)
	env.expectCreations(creatingOperationRow(time.Now().UnixMicro(), true))
	env.expectRoutingChange()
	env.expect("UPDATE multigres.operation SET state", []string{"operation_id"}, [][]any{{testOpID}})
	env.expectOperationFencesDeleted()
	env.expect("UPDATE multigres.tablegroup SET state", nil, nil)
	env.expectDroppings(droppingRow(testTableGroupID, "commerce"))
	env.expectDropFences()
	env.expectShardNames()
	env.expect("DELETE FROM multigres.shard", nil, nil)
	env.expect("DELETE FROM multigres.foreign_tablegroup", nil, nil)
	env.expect("DELETE FROM multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
	env.expect("UPDATE multigres.operation SET state = \\$3", nil, nil)

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Zero(t, pending)
	writes := env.queriesMatching("UPDATE multigres.")
	assert.Contains(t, writes[0], "state = $2, last_error = $3", "the operation fails with a reason")
	assert.Contains(t, writes[1], "UPDATE multigres.tablegroup SET state", "the tablegroup moves to dropping")
	assert.Contains(t, env.queries, "DELETE FROM multigres.tablegroup WHERE tablegroup_id = $1 AND state = $2 RETURNING tablegroup_id")
	assert.Len(t, env.queriesMatching("routing_version + 1"), 2, "the failure and the deletion each advance the version")
}

func TestReconcileTableGroups_ATimedOutCreationThatServesCompletes(t *testing.T) {
	// The serving check comes before the timeout: a slow creation whose last
	// shard came up is activated, not torn down.
	env := newCatalogTestEnv(t)
	old := time.Now().Add(-createTableGroupTimeout - time.Minute).UnixMicro()
	env.expectCreations(creatingOperationRow(old, false))
	env.addServingPrimary(t, "cell1", "commerce", "0-80", testTableGroupID)
	env.addServingPrimary(t, "cell2", "commerce", "80-inf", testTableGroupID)
	env.expectRoutingChange()
	env.expect("UPDATE multigres.operation SET state", []string{"operation_id"}, [][]any{{testOpID}})
	env.expectOperationFencesDeleted()
	env.expect("UPDATE multigres.shard SET state", nil, nil)
	env.expect("UPDATE multigres.tablegroup SET state", nil, nil)
	env.expectDroppings()

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Zero(t, pending)
	ops := env.queriesMatching("UPDATE multigres.operation")
	require.Len(t, ops, 1)
	assert.Contains(t, ops[0], "last_error = NULL", "completed, not failed")
}

func TestReconcileTableGroups_ATopologyErrorIsRecordedThenCleared(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.topo.SetError(errors.New("etcd unreachable"))
	env.expectCreations(creatingOperationRow(time.Now().UnixMicro(), false))
	env.expectLock()
	env.expect("UPDATE multigres.operation SET last_error = \\$2", nil, nil)
	// Two dropping tablegroups: one dropped by DropTableGroup, with a drop
	// operation to record on, and one left by a failed creation, without.
	env.expectDroppings(droppedRow(testTableGroupID+1, "old", ""), droppingRow(testTableGroupID+2, "failed"))

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.ErrorContains(t, err, "etcd unreachable", "the pass reports the outage, so the loop logs it once")
	assert.Equal(t, 3, pending, "nothing completes or is deleted on a failed topology read")
	assert.Len(t, env.queriesMatching("SET last_error ="), 2, "the error is recorded on the creation and on the drop operation; a failed creation has none")
	assert.Empty(t, env.queriesMatching("DELETE"))
	assert.Empty(t, env.queriesMatching("routing_version + 1"), "operation rows are outside the snapshot")

	// The outage goes on: the error is already recorded, so nothing is written
	// and the catalog_state lock is not taken.
	env = newCatalogTestEnv(t)
	env.topo.SetError(errors.New("etcd unreachable"))
	row := creatingOperationRow(time.Now().UnixMicro(), false)
	row[5] = "list cells: etcd unreachable"
	env.expectCreations(row)
	env.expectDroppings(droppedRow(testTableGroupID+1, "old", "list cells: etcd unreachable"))
	pending, err = env.pm.reconcileTableGroups(t.Context())
	require.ErrorContains(t, err, "etcd unreachable")
	assert.Equal(t, 2, pending)
	assert.Len(t, env.queries, 2, "only the two listings ran")

	// Topology is back, the shards are still not all serving: the recorded
	// error is cleared and the creation stays pending. (A fresh environment:
	// the mock answers a query with the first pattern registered for it.)
	env = newCatalogTestEnv(t)
	row = creatingOperationRow(time.Now().UnixMicro(), false)
	row[5] = "list cells: etcd unreachable"
	env.expectCreations(row)
	env.expectLock()
	env.expect("UPDATE multigres.operation SET last_error = NULL", nil, nil)
	env.expectDroppings()
	pending, err = env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, pending)
	assert.Contains(t, env.queries, "UPDATE multigres.operation SET last_error = NULL, updated_at = now() WHERE operation_id = $1 AND state = $2 AND last_error IS NOT NULL")
}

func TestReconcileTableGroups_FailsATimedOutCreation(t *testing.T) {
	env := newCatalogTestEnv(t)
	old := time.Now().Add(-createTableGroupTimeout - time.Minute).UnixMicro()
	env.expectCreations(creatingOperationRow(old, false))
	env.expectRoutingChange()
	env.expect("UPDATE multigres.operation SET state", []string{"operation_id"}, [][]any{{testOpID}})
	env.expectOperationFencesDeleted()
	env.expect("UPDATE multigres.tablegroup SET state", nil, nil)
	env.expectDroppings()

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Zero(t, pending)
	require.Len(t, env.queriesMatching("UPDATE multigres.operation"), 1)
	assert.Equal(t, []string{deleteOperationFencesSQL}, env.queriesMatching("DELETE FROM multigres.admission_fence"), "the failed operation's fences go with it")
	assert.Less(t, slices.Index(env.queries, deleteOperationFencesSQL), slices.Index(env.queries, advanceRoutingVersionSQL), "in the transaction that advances the version")
}

func TestReconcileTableGroups_ADroppingTableGroupWaitsForItsPoolers(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectCreations()
	env.expectDroppings(droppingRow(testTableGroupID, "commerce"))
	// A record of this incarnation, even shut down, still holds it; a record of
	// another incarnation of the name does not count.
	env.addPooler(t, "cell1", "commerce-old", "commerce", "0-inf", testTableGroupID,
		clustermetadatapb.RoutingRole_ROUTING_ROLE_UNKNOWN, clustermetadatapb.PoolerServingStatus_DISABLED, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_SHUTDOWN)

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, pending)
	assert.Empty(t, env.queriesMatching("DELETE"))
}

func TestReconcileTableGroups_ADroppingTableGroupWaitsForTheClaim(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectCreations()
	env.expectDroppings(droppingRow(testTableGroupID, "commerce"))
	require.NoError(t, env.ts.ClaimTableGroupProvisioning(t.Context(), testTableGroupDB,
		&clustermetadatapb.TableGroupProvisionClaim{Provisioner: "operator", TablegroupId: testTableGroupID, TablegroupName: "commerce"}))

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, pending, "the provisioner still holds the tablegroup")
	assert.Empty(t, env.queriesMatching("DELETE"))

	// Once released, the next pass deletes it and completes its drop operation.
	// The listing patterns from above still answer, which is what we want.
	require.NoError(t, env.ts.ReleaseTableGroupProvisioning(t.Context(), testTableGroupDB, testTableGroupID))
	// The shards bootstrapped, so each has an initialization claim, keyed by
	// name, that would stop the next tablegroup of the name bootstrapping.
	claimer := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIORCH, Cell: "cell1", Name: "orch"}
	for _, shard := range []string{"0-80", "80-inf"} {
		won, _, err := env.ts.ClaimShardInitialization(t.Context(), commerceShard(shard), claimer, nil)
		require.NoError(t, err)
		require.True(t, won)
	}
	env.expectRoutingChange()
	env.expectDropFences()
	env.expectShardNames("0-80", "80-inf")
	env.expect("DELETE FROM multigres.shard", nil, nil)
	env.expect("DELETE FROM multigres.foreign_tablegroup", nil, nil)
	env.expect("DELETE FROM multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
	env.expect("UPDATE multigres.operation SET state = \\$3", []string{"operation_id"}, [][]any{{testDropOpID}})
	env.expectOperationFencesDeleted()
	pending, err = env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Zero(t, pending)
	assert.Len(t, env.queriesMatching("DELETE"), 4, "its shards, its foreign_tablegroup row (none here), its row and its drop operation's fences")
	assert.Contains(t, env.queries, "UPDATE multigres.operation SET state = $3, last_error = NULL, updated_at = now() WHERE kind = $1 AND state = $2 AND (request->>'tablegroup_id')::bigint = $4 RETURNING operation_id::text")
	assert.Contains(t, env.queries, deleteOperationFencesSQL, "the finished drop operation's fences go with it")
	assert.Contains(t, env.queries, advanceRoutingVersionSQL)
	other := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIORCH, Cell: "cell2", Name: "next"}
	for _, shard := range []string{"0-80", "80-inf"} {
		won, _, err := env.ts.ClaimShardInitialization(t.Context(), commerceShard(shard), other, nil)
		require.NoError(t, err)
		assert.True(t, won, "the initialization claim of %s is deleted after the commit", shard)
	}
}

func TestReconcileTableGroups_ADroppingTableGroupChecksItsFences(t *testing.T) {
	// The fence check comes first, in the same transaction: an unfenced
	// tablegroup has no fence row referencing it or its shards.
	env := newCatalogTestEnv(t)
	env.expectCreations()
	env.expectDroppings(droppedRow(testTableGroupID, "commerce", ""))
	env.expectRoutingChange()
	env.expectDropFences()
	env.expectShardNames()
	env.expect("DELETE FROM multigres.shard", nil, nil)
	env.expect("DELETE FROM multigres.foreign_tablegroup", nil, nil)
	env.expect("DELETE FROM multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
	env.expect("UPDATE multigres.operation SET state = \\$3", nil, nil)
	env.expectCommit()

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Zero(t, pending)
	assert.Equal(t, []string{
		droppingTableGroupFenceHolderSQL,
		"DELETE FROM multigres.shard WHERE tablegroup_id = $1 AND EXISTS (SELECT 1 FROM multigres.tablegroup WHERE tablegroup_id = $1 AND state = $2)",
		"DELETE FROM multigres.foreign_tablegroup WHERE tablegroup_id = $1 AND EXISTS (SELECT 1 FROM multigres.tablegroup WHERE tablegroup_id = $1 AND state = $2)",
		"DELETE FROM multigres.tablegroup WHERE tablegroup_id = $1 AND state = $2 RETURNING tablegroup_id",
	}, append(env.queriesMatching("admission_fence f\n"), env.queriesMatching("DELETE")...))
}

func TestReconcileTableGroups_AFenceOfAnUnfinishedOperationKeepsTheTableGroup(t *testing.T) {
	// An operation still changing the tablegroup's routing holds it: nothing
	// is deleted, the transaction rolls back, and the drop stays pending with
	// the reason recorded on its operation.
	env := newCatalogTestEnv(t)
	env.expectCreations()
	env.expectDroppings(droppedRow(testTableGroupID, "commerce", ""))
	env.expectLock()
	env.expectDropFences(importOp)
	env.expect("ROLLBACK", nil, nil)
	env.expect("UPDATE multigres.operation SET last_error = \\$2", nil, nil)
	env.expect("^COMMIT$", nil, nil)

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, pending)
	assert.Empty(t, env.queriesMatching("DELETE"))
	assert.Len(t, env.queriesMatching("ROLLBACK"), 1)
	assert.Len(t, env.queriesMatching("SET last_error = $2"), 1, "the fence holding the drop is recorded on the drop operation")
}

func TestReconcileTableGroups_ADeletedTableGroupIsLeftAlone(t *testing.T) {
	// Another pass deleted the tablegroup between the listing and the delete:
	// the conditional delete removes nothing and nothing else is written.
	env := newCatalogTestEnv(t)
	env.expectCreations()
	env.expectDroppings(droppingRow(testTableGroupID, "commerce"))
	env.expectLock()
	env.expectDropFences()
	env.expectShardNames("0-inf")
	env.expect("DELETE FROM multigres.shard", nil, nil)
	env.expect("DELETE FROM multigres.foreign_tablegroup", nil, nil)
	env.expect("DELETE FROM multigres.tablegroup", []string{"tablegroup_id"}, nil)
	claimer := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIORCH, Cell: "cell1", Name: "orch"}
	won, _, err := env.ts.ClaimShardInitialization(t.Context(), commerceShard("0-inf"), claimer, nil)
	require.NoError(t, err)
	require.True(t, won)

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Zero(t, pending)
	assert.Empty(t, env.queriesMatching("routing_version + 1"))
	won, _, err = env.ts.ClaimShardInitialization(t.Context(), commerceShard("0-inf"),
		&clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIORCH, Cell: "cell2", Name: "other"}, nil)
	require.NoError(t, err)
	assert.False(t, won, "a pass that deleted nothing leaves the claims alone")
}

// failingClaimDelete is a topology store whose DeleteShardInitClaim fails.
type failingClaimDelete struct {
	topoclient.Store
}

func (failingClaimDelete) DeleteShardInitClaim(context.Context, *clustermetadatapb.ShardRef) error {
	return errors.New("etcd timeout")
}

func TestReconcileTableGroups_AClaimThatCannotBeDeletedKeepsTheDropPending(t *testing.T) {
	// The claims are deleted inside the catalog write, so a failure rolls the
	// deletion back and the next pass retries it; after a commit there would
	// be nothing left to retry from.
	env := newCatalogTestEnv(t)
	env.pm.topoClient = failingClaimDelete{env.pm.topoClient}
	env.expectCreations()
	env.expectDroppings(droppedRow(testTableGroupID, "commerce", ""))
	env.expectLock()
	env.expectDropFences()
	env.expectShardNames("0-inf")
	env.expect("DELETE FROM multigres.shard", nil, nil)
	env.expect("DELETE FROM multigres.foreign_tablegroup", nil, nil)
	env.expect("DELETE FROM multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
	env.expect("UPDATE multigres.operation SET state = \\$3", nil, nil)
	env.expect("UPDATE multigres.operation SET last_error = \\$2", nil, nil)
	env.expect("ROLLBACK", nil, nil)
	env.expectCommit()

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, pending, "the tablegroup stays dropping")
	assert.Empty(t, env.queriesMatching("routing_version + 1"), "nothing advances")
	assert.Len(t, env.queriesMatching("ROLLBACK"), 1, "the row deletion is rolled back")
	assert.Len(t, env.queriesMatching("SET last_error = $2"), 1, "why is recorded on the drop operation")
}

// recordingClaimDelete is a topology store that records the shards whose
// initialization claim is deleted.
type recordingClaimDelete struct {
	topoclient.Store
	deleted *[]string
}

func (r recordingClaimDelete) DeleteShardInitClaim(ctx context.Context, ref *clustermetadatapb.ShardRef) error {
	*r.deleted = append(*r.deleted, ref.GetShard())
	return r.Store.DeleteShardInitClaim(ctx, ref)
}

func TestReconcileTableGroups_ADropRolledBackAfterItsClaimsAreDeletedIsRetried(t *testing.T) {
	// Topology is outside the catalog transaction: a commit that fails after
	// the claims are deleted rolls the rows back but not the claims. The
	// tablegroup is left dropping without them, and the next pass, on this
	// primary or on the one elected after it, finishes from there.
	env := newCatalogTestEnv(t)
	won, _, err := env.ts.ClaimShardInitialization(t.Context(), commerceShard("0-inf"),
		&clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIORCH, Cell: "cell1", Name: "orch"}, nil)
	require.NoError(t, err)
	require.True(t, won)
	var deleted []string
	expectDrop := func(env *tableGroupTestEnv) {
		env.pm.topoClient = recordingClaimDelete{env.ts, &deleted}
		env.expectCreations()
		env.expectDroppings(droppedRow(testTableGroupID, "commerce", ""))
		env.expectRoutingChange()
		env.expectDropFences()
		env.expectShardNames("0-inf")
		env.expect("DELETE FROM multigres.shard", nil, nil)
		env.expect("DELETE FROM multigres.foreign_tablegroup", nil, nil)
		env.expect("DELETE FROM multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
		env.expect("UPDATE multigres.operation SET state = \\$3", nil, nil)
	}
	expectDrop(env)
	env.qs.AddQueryPatternWithError("^COMMIT$", errors.New("connection lost"))
	env.expect("ROLLBACK", nil, nil)
	env.expect("UPDATE multigres.operation SET last_error = \\$2", nil, nil)

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, pending, "the tablegroup stays dropping")
	assert.Equal(t, []string{"0-inf"}, deleted, "the claim was deleted before the commit failed")

	// The retry runs against the same topology, where the claim is now gone.
	next := newCatalogTestEnv(t)
	next.ts = env.ts
	expectDrop(next)
	next.expectCommit()
	pending, err = next.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Zero(t, pending, "a claim that is already gone does not fail the retry")
	assert.Equal(t, []string{"0-inf", "0-inf"}, deleted)
	assert.Len(t, next.queriesMatching("COMMIT"), 1)
	assert.Contains(t, next.queries, advanceRoutingVersionSQL)
}

func TestReconcileTableGroups_ADropErrorIsRecordedThenCleared(t *testing.T) {
	// A drop that cannot finish records why on its operation; once a later
	// pass finds it merely waiting, the error is cleared.
	env := newCatalogTestEnv(t)
	env.expectCreations()
	env.expectDroppings(droppedRow(testTableGroupID, "commerce", ""))
	env.expectLock()
	env.expectDropFences()
	env.expectShardNames("0-inf")
	env.qs.AddQueryPatternWithError("DELETE FROM multigres.shard", errors.New("violates foreign key constraint"))
	env.expect("ROLLBACK", nil, nil)
	env.expect("UPDATE multigres.operation SET last_error = \\$2", nil, nil)
	env.expect("^COMMIT$", nil, nil)

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, pending)
	assert.Len(t, env.queriesMatching("SET last_error = $2"), 1, "the failure is recorded on the drop operation")

	env2 := newCatalogTestEnv(t)
	env2.expectCreations()
	env2.expectDroppings(droppedRow(testTableGroupID, "commerce", "violates foreign key constraint"))
	env2.addPooler(t, "cell1", "commerce-old", "commerce", "0-inf", testTableGroupID,
		clustermetadatapb.RoutingRole_ROUTING_ROLE_UNKNOWN, clustermetadatapb.PoolerServingStatus_DISABLED, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_SHUTDOWN)
	env2.expectLock()
	env2.expect("UPDATE multigres.operation SET last_error = NULL", nil, nil)
	env2.expectCommit()
	pending, err = env2.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, pending)
	assert.Len(t, env2.queriesMatching("SET last_error = NULL"), 1, "a drop now only waiting has its error cleared")
}

func TestStartTableGroupOperations_NotOnAStaticLeader(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.pm.config.StaticLeader = true
	// A cancelled context, so a loop started by mistake exits at once.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	env.pm.ctx = ctx
	env.pm.StartTableGroupOperations()
	env.pm.mu.Lock()
	defer env.pm.mu.Unlock()
	assert.False(t, env.pm.tableGroupOpsEnabled, "a static leader never runs the completion loop")
}

func TestTableGroupOperationsPass_OnlyTheElectedPrimaryRuns(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.pm.stateManager = NewStateManager(env.pm.logger, env.pm.record, nilConsensusStatus)
	require.NoError(t, env.pm.tableGroupOperationsPass(t.Context()))
	assert.Empty(t, env.queries, "a non-primary reads nothing")
}

func TestRunTableGroupOperations_KeepsGoingPastAFailedPass(t *testing.T) {
	// The catalog is unreachable: every pass fails and the loop keeps trying
	// at its interval until it is cancelled.
	env := newCatalogTestEnv(t)
	env.qs.AddQueryPatternWithError("FROM multigres.operation WHERE kind", errors.New("catalog unavailable"))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		env.pm.runTableGroupOperations(ctx)
	}()
	require.Eventually(t, func() bool { return env.qs.AdminQueryCount() >= 1 }, 5*time.Second, 10*time.Millisecond)
	cancel()
	<-done
}

func TestReconcileTableGroups_IdlePassReadsNoTopology(t *testing.T) {
	// With nothing pending the pass is the two listings and nothing else:
	// topology is not read, so a broken topology costs an idle catalog nothing.
	env := newCatalogTestEnv(t)
	env.topo.SetError(errors.New("etcd unreachable"))
	env.expectCreations()
	env.expectDroppings()

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Zero(t, pending)
	assert.Len(t, env.queries, 2)
}

func TestReconcileTableGroups_UnreadableRowsAreSkipped(t *testing.T) {
	// A row the loop cannot read is logged and left out, not counted as
	// pending and not acted on; the readable rows still are.
	env := newCatalogTestEnv(t)
	bad := creatingOperationRow(time.Now().UnixMicro(), false)
	bad[3] = "{not json"
	env.expectCreations(bad)
	env.expectDroppings([]any{"not-a-number", "commerce", "", ""})

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err)
	assert.Zero(t, pending)
	assert.Len(t, env.queries, 2, "nothing written for rows that cannot be read")
}

func TestReconcileTableGroups_AListingFailureEndsThePass(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.qs.AddQueryPatternWithError("FROM multigres.operation WHERE kind", errors.New("catalog unavailable"))
	env.expectDroppings(droppingRow(testTableGroupID, "commerce"))

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.ErrorContains(t, err, "failed to list pending tablegroup creations")
	assert.Zero(t, pending)
	assert.Empty(t, env.queriesMatching("DELETE"), "a pass that cannot see the whole catalog deletes nothing")
}

func TestReconcileTableGroups_ACommitFailureKeepsTheCreationPending(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectCreations(creatingOperationRow(time.Now().UnixMicro(), false))
	env.addServingPrimary(t, "cell1", "commerce", "0-80", testTableGroupID)
	env.addServingPrimary(t, "cell2", "commerce", "80-inf", testTableGroupID)
	env.expectRoutingChange()
	env.expect("UPDATE multigres.operation SET state", []string{"operation_id"}, [][]any{{testOpID}})
	env.expectOperationFencesDeleted()
	env.expect("UPDATE multigres.shard SET state", nil, nil)
	env.expect("UPDATE multigres.tablegroup SET state", nil, nil)
	env.qs.AddQueryPatternWithError("COMMIT", errors.New("connection lost"))
	env.expectDroppings()

	pending, err := env.pm.reconcileTableGroups(t.Context())
	require.NoError(t, err, "one creation's failure does not fail the pass")
	assert.Equal(t, 1, pending, "the creation is retried next pass")
}

func TestReconcileTableGroups_AStatementFailureRollsBackAndRetries(t *testing.T) {
	t.Run("creation", func(t *testing.T) {
		// The operation flipped but the shard update fails: the transaction
		// rolls back, nothing after it runs, and the creation stays pending.
		env := newCatalogTestEnv(t)
		env.expectCreations(creatingOperationRow(time.Now().UnixMicro(), false))
		env.addServingPrimary(t, "cell1", "commerce", "0-80", testTableGroupID)
		env.addServingPrimary(t, "cell2", "commerce", "80-inf", testTableGroupID)
		env.expectLock()
		env.expect("UPDATE multigres.operation SET state", []string{"operation_id"}, [][]any{{testOpID}})
		env.expectOperationFencesDeleted()
		env.expectOperationFencesDeleted()
		env.qs.AddQueryPatternWithError("UPDATE multigres.shard SET state", errors.New("lock timeout"))
		env.expect("ROLLBACK", nil, nil)
		env.expectDroppings()

		pending, err := env.pm.reconcileTableGroups(t.Context())
		require.NoError(t, err)
		assert.Equal(t, 1, pending)
		assert.Empty(t, env.queriesMatching("routing_version + 1"), "nothing past the failed statement ran")
		assert.Len(t, env.queriesMatching("ROLLBACK"), 1)
	})
	t.Run("deletion", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectCreations()
		env.expectDroppings(droppingRow(testTableGroupID, "commerce"))
		env.expectLock()
		env.expectDropFences()
		env.qs.AddQueryPatternWithError("DELETE FROM multigres.shard", errors.New("lock timeout"))
		env.expect("ROLLBACK", nil, nil)

		pending, err := env.pm.reconcileTableGroups(t.Context())
		require.NoError(t, err)
		assert.Equal(t, 1, pending)
		assert.Empty(t, env.queriesMatching("DELETE FROM multigres.tablegroup"))
	})
}

func TestReconcileTableGroups_BestEffortWritesFailSoftly(t *testing.T) {
	// Recording or clearing a transient error on an operation is best effort:
	// a failure there is logged, the item stays pending, and the pass goes on.
	t.Run("recording a topology error", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.topo.SetError(errors.New("etcd unreachable"))
		env.expectCreations(creatingOperationRow(time.Now().UnixMicro(), false))
		env.expectDroppings(droppedRow(testTableGroupID+1, "old", ""))
		env.expectLock()
		env.qs.AddQueryPatternWithError("UPDATE multigres.operation SET last_error", errors.New("catalog read-only"))

		pending, err := env.pm.reconcileTableGroups(t.Context())
		require.ErrorContains(t, err, "etcd unreachable")
		assert.Equal(t, 2, pending)
	})
	t.Run("clearing a recorded error", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		row := creatingOperationRow(time.Now().UnixMicro(), false)
		row[5] = "list cells: etcd unreachable"
		env.expectCreations(row)
		env.expectDroppings()
		env.expectLock()
		env.qs.AddQueryPatternWithError("UPDATE multigres.operation SET last_error = NULL", errors.New("catalog read-only"))

		pending, err := env.pm.reconcileTableGroups(t.Context())
		require.NoError(t, err)
		assert.Equal(t, 1, pending)
	})
}

func TestReconcileTableGroups_EveryStatementOfATransactionIsChecked(t *testing.T) {
	// Each write in the three transactions can fail; each failure rolls back
	// and leaves the item pending for the next pass.
	creation := func(t *testing.T, failing string) {
		env := newCatalogTestEnv(t)
		env.expectCreations(creatingOperationRow(time.Now().UnixMicro(), false))
		env.addServingPrimary(t, "cell1", "commerce", "0-80", testTableGroupID)
		env.addServingPrimary(t, "cell2", "commerce", "80-inf", testTableGroupID)
		env.expectLock()
		env.qs.AddQueryPatternWithError(failing, errors.New("lock timeout"))
		env.expect("UPDATE multigres.operation SET state", []string{"operation_id"}, [][]any{{testOpID}})
		env.expectOperationFencesDeleted()
		env.expectOperationFencesDeleted()
		env.expect("UPDATE multigres.shard SET state", nil, nil)
		env.expect("UPDATE multigres.tablegroup SET state", nil, nil)
		env.expectCatalogRows()
		env.expectAdvance(5)
		env.expect("ROLLBACK", nil, nil)
		env.expectDroppings()
		pending, err := env.pm.reconcileTableGroups(t.Context())
		require.NoError(t, err)
		assert.Equal(t, 1, pending, failing)
	}
	for _, failing := range []string{
		"UPDATE multigres.operation SET state",
		"DELETE FROM multigres.admission_fence WHERE operation_id",
		"UPDATE multigres.tablegroup SET state",
		"UPDATE multigres.catalog_state SET routing_version",
	} {
		t.Run("completion: "+failing, func(t *testing.T) { creation(t, failing) })
	}

	t.Run("failure: marking the tablegroup dropping", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectCreations(creatingOperationRow(time.Now().UnixMicro(), true))
		env.expectLock()
		env.expect("UPDATE multigres.operation SET state", []string{"operation_id"}, [][]any{{testOpID}})
		env.expectOperationFencesDeleted()
		env.expectOperationFencesDeleted()
		env.qs.AddQueryPatternWithError("UPDATE multigres.tablegroup SET state", errors.New("lock timeout"))
		env.expect("ROLLBACK", nil, nil)
		env.expectDroppings()
		pending, err := env.pm.reconcileTableGroups(t.Context())
		require.NoError(t, err)
		assert.Equal(t, 1, pending)
	})

	drop := func(t *testing.T, failing string) {
		env := newCatalogTestEnv(t)
		env.expectCreations()
		env.expectDroppings(droppingRow(testTableGroupID, "commerce"))
		env.expectLock()
		env.qs.AddQueryPatternWithError(failing, errors.New("lock timeout"))
		env.expectDropFences()
		env.expectShardNames()
		env.expect("DELETE FROM multigres.shard", nil, nil)
		env.expect("DELETE FROM multigres.foreign_tablegroup", nil, nil)
		env.expect("DELETE FROM multigres.tablegroup", []string{"tablegroup_id"}, [][]any{{testTableGroupID}})
		env.expect("UPDATE multigres.operation SET state = \\$3", []string{"operation_id"}, [][]any{{testDropOpID}})
		env.expectOperationFencesDeleted()
		env.expectCatalogRows()
		env.expectAdvance(5)
		env.expect("ROLLBACK", nil, nil)
		pending, err := env.pm.reconcileTableGroups(t.Context())
		require.NoError(t, err)
		assert.Equal(t, 1, pending, failing)
	}
	for _, failing := range []string{
		"FROM multigres.admission_fence f\nJOIN",
		"DELETE FROM multigres.admission_fence",
		"SELECT shard_name FROM multigres.shard",
		"DELETE FROM multigres.foreign_tablegroup",
		"DELETE FROM multigres.tablegroup",
		"UPDATE multigres.operation SET state = \\$3",
		"UPDATE multigres.catalog_state SET routing_version",
	} {
		t.Run("deletion: "+failing, func(t *testing.T) { drop(t, failing) })
	}
}

func TestRunTableGroupOperations_PassesUntilCancelled(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectCreations()
	env.expectDroppings()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		env.pm.runTableGroupOperations(ctx)
	}()
	// The first pass runs immediately: both listings, nothing else.
	require.Eventually(t, func() bool { return env.qs.AdminQueryCount() >= 2 }, 5*time.Second, 10*time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the loop did not stop on cancel")
	}
}

func TestStartTableGroupOperations(t *testing.T) {
	t.Run("the catalog shard runs a pass", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectCreations()
		env.expectDroppings()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		env.pm.ctx = ctx
		env.pm.StartTableGroupOperations()
		env.pm.StartTableGroupOperations() // idempotent
		assert.True(t, env.pm.tableGroupOpsEnabled)
		require.Eventually(t, func() bool { return env.qs.AdminQueryCount() >= 2 }, 5*time.Second, 10*time.Millisecond)
	})
	t.Run("another shard has no catalog to run against", func(t *testing.T) {
		env := newTableGroupTestEnv(t, "commerce", "0-80")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		env.pm.ctx = ctx
		env.pm.StartTableGroupOperations()
		assert.True(t, env.pm.tableGroupOpsEnabled, "the opt-in is remembered for a later open")
		time.Sleep(50 * time.Millisecond)
		assert.Zero(t, env.qs.AdminQueryCount(), "no pass ran")
	})
}
