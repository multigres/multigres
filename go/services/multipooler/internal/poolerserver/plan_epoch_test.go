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

package poolerserver

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"
)

// planned is a target claiming plan_epoch epoch.
func planned(epoch int64) *query.Target {
	return &query.Target{PlanEpoch: epoch}
}

// applyPlanEpoch applies an unfenced read at pos with plan_epoch epoch, taken
// at the current gate epoch.
func applyPlanEpoch(t *testing.T, s *QueryPoolerServer, pos shardingcatalog.Position, epoch int64) error {
	t.Helper()
	return s.ApplyCatalogRead(t.Context(), CatalogRead{Epoch: s.FenceEpoch(), Position: pos, PlanEpoch: epoch}, time.Second)
}

// requireMTF03 asserts that err is MTF03 naming the pooler's plan_epoch.
func requireMTF03(t *testing.T, err error, poolerEpoch int64, msgAndArgs ...any) {
	t.Helper()
	require.Error(t, err, msgAndArgs...)
	require.True(t, mterrors.IsErrorCode(err, mterrors.MTF03.ID), "expected MTF03, got: %v", err)
	assert.ErrorContains(t, err, mterrors.MTF03.New(poolerEpoch).Message, msgAndArgs...)
}

// A pooler refuses a new request planned under a plan_epoch lower than the
// one it read, with MTF03 naming its own, on a primary and a replica alike.
// It admits an equal or higher plan_epoch, 0 (no claim), and existing
// reserved connections whatever they claim.
func TestPlanEpoch_StartRequest(t *testing.T) {
	for _, role := range []servingstate.RoutingRole{servingstate.RoutingRolePrimary, servingstate.RoutingRoleReplica} {
		t.Run(role.String(), func(t *testing.T) {
			s := newFencedTestPooler(t, newDrainMockPoolManager(), role)
			require.NoError(t, applyPlanEpoch(t, s, at(1, 4), 5))

			for _, kind := range []RequestKind{RequestSingleQuery, RequestNewReservation} {
				requireMTF03(t, admit(s.StartRequest(planned(4), kind)), 5, "a lower plan_epoch")
				require.NoError(t, admit(s.StartRequest(planned(5), kind)), "the same plan_epoch")
				require.NoError(t, admit(s.StartRequest(planned(6), kind)), "a gateway ahead of the pooler")
				require.NoError(t, admit(s.StartRequest(&query.Target{}, kind)), "plan_epoch 0 makes no claim")
				require.NoError(t, admit(s.StartRequest(nil, kind)), "no target")
			}
			require.NoError(t, admit(s.StartRequest(planned(1), RequestExistingReserved)), "an existing reserved connection is exempt")
		})
	}
}

// Until it has applied a read, a pooler knows no plan_epoch, and refuses
// nothing for it; a read of a database with no catalog keeps it so.
func TestPlanEpoch_AdmitsEverythingBeforeAnEpochIsLearned(t *testing.T) {
	s := newFencedTestPooler(t, newDrainMockPoolManager(), servingstate.RoutingRoleReplica)
	require.NoError(t, admit(s.StartRequest(planned(1), RequestSingleQuery)))
	require.NoError(t, applyPlanEpoch(t, s, shardingcatalog.Position{}, 0))
	require.NoError(t, admit(s.StartRequest(planned(1), RequestNewReservation)))
}

// The known plan_epoch follows the fence gate's floor order: a read the gate
// refuses, as begun before a promotion or as older than the floor, changes
// nothing, and an applied read sets it to the read's. A successor catalog
// primary that lost the last plan_epoch bump in a failover serves a lower one
// under a higher rule; the pooler takes it, as gateways do, rather than
// refuse every gateway until a later bump passes the lost one.
func TestPlanEpoch_FollowsTheFloorOrder(t *testing.T) {
	s := newFencedTestPooler(t, newDrainMockPoolManager(), servingstate.RoutingRolePrimary)
	require.NoError(t, applyPlanEpoch(t, s, at(2, 10), 3))

	// Older than the floor: refused, plan_epoch unchanged (higher or lower).
	err := applyPlanEpoch(t, s, at(1, 20), 9)
	assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err), "%v", err)
	require.NoError(t, admit(s.StartRequest(planned(3), RequestSingleQuery)), "the refused read did not raise it")

	// Begun before a promotion: refused, unchanged.
	stale := s.FenceEpoch()
	require.NoError(t, s.OnStateChange(t.Context(), servingState(servingstate.RoutingRoleReplica)))
	require.NoError(t, s.OnStateChange(t.Context(), servingState(servingstate.RoutingRolePrimary)))
	err = s.ApplyCatalogRead(t.Context(), CatalogRead{Epoch: stale, Position: at(2, 11), PlanEpoch: 9}, time.Second)
	assert.Equal(t, mtrpcpb.Code_ABORTED, mterrors.Code(err), "%v", err)
	require.NoError(t, applyPlanEpoch(t, s, at(2, 11), 3)) // open the gate the promotion reset
	require.NoError(t, admit(s.StartRequest(planned(3), RequestSingleQuery)), "the refused read did not raise it")

	// A successor catalog primary that lost the bump to 3: its snapshot,
	// under a higher rule, is applied, and with it its plan_epoch.
	require.NoError(t, applyPlanEpoch(t, s, at(3, 1), 2))
	require.NoError(t, admit(s.StartRequest(planned(2), RequestSingleQuery)), "a gateway at the successor's plan_epoch is admitted")
	requireMTF03(t, admit(s.StartRequest(planned(1), RequestSingleQuery)), 2)

	// A newer one raises it, also through a read that fences.
	require.NoError(t, s.ApplyCatalogRead(t.Context(), CatalogRead{Epoch: s.FenceEpoch(), Position: at(3, 2), Fenced: true, PlanEpoch: 4}, time.Second))
	require.NoError(t, applyPlanEpoch(t, s, at(3, 3), 4))
	requireMTF03(t, admit(s.StartRequest(planned(3), RequestSingleQuery)), 4)
}

// A replica learns the plan_epoch from the reads it applies (RefreshCatalog),
// whose gate it does not enforce.
func TestPlanEpoch_ReplicaLearnsFromItsReads(t *testing.T) {
	s := newFencedTestPooler(t, newDrainMockPoolManager(), servingstate.RoutingRoleReplica)
	require.NoError(t, s.ApplyCatalogRead(t.Context(), CatalogRead{Epoch: s.FenceEpoch(), Position: at(1, 2), Fenced: true, PlanEpoch: 2}, time.Second))
	require.NoError(t, admit(s.StartRequest(nil, RequestSingleQuery)), "a replica is not fenced")
	requireMTF03(t, admit(s.StartRequest(planned(1), RequestSingleQuery)), 2)
}

// With the fence gate off (minigres), reads apply nothing and no plan_epoch
// is ever refused.
func TestPlanEpoch_GateOff(t *testing.T) {
	s := newTestPoolerWithDrain(newDrainMockPoolManager())
	require.NoError(t, s.OnStateChange(t.Context(), servingState(servingstate.RoutingRolePrimary)))
	require.NoError(t, s.ApplyCatalogRead(t.Context(), CatalogRead{Position: at(1, 1), PlanEpoch: 7}, time.Second))
	require.NoError(t, admit(s.StartRequest(planned(1), RequestSingleQuery)))
}
