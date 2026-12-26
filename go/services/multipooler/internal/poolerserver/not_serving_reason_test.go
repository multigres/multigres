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

package poolerserver

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"
)

// refusalMessage returns the client-facing message of a refused request.
func refusalMessage(t *testing.T, err error) string {
	t.Helper()
	require.Error(t, err)
	var diag *mterrors.PgDiagnostic
	require.ErrorAs(t, err, &diag, "a refusal must carry a diagnostic")
	return diag.Message
}

// TestNotServingRefusalNamesTheHold is the regression guard for a message that
// claimed a cause it could not know. The gate refuses for any non-serving
// status, but its message used to say "planned failover in progress" whatever
// held the pooler back. A standby held by suspected divergence reported a
// failover that never happened, which cost one investigation its first fix.
//
// Each case drives the state the manager would fan out and asserts the refusal
// names that hold, not a failover.
func TestNotServingRefusalNamesTheHold(t *testing.T) {
	tests := []struct {
		name   string
		status clustermetadatapb.PoolerServingStatus
		hold   servingstate.ServingHold
		want   string
	}{
		{
			name:   "divergence hold names the rewind it waits for",
			status: clustermetadatapb.PoolerServingStatus_DRAINING,
			hold:   servingstate.HoldSuspectedDivergence,
			want:   servingstate.HoldSuspectedDivergence.Reason(),
		},
		{
			name:   "import hold names the migration",
			status: clustermetadatapb.PoolerServingStatus_DRAINING,
			hold:   servingstate.HoldMigrationImport,
			want:   servingstate.HoldMigrationImport.Reason(),
		},
		{
			name:   "restart hold names postgres",
			status: clustermetadatapb.PoolerServingStatus_DRAINING,
			hold:   servingstate.HoldPostgresRestart,
			want:   servingstate.HoldPostgresRestart.Reason(),
		},
		{
			name:   "the planned path is the one that may name a failover",
			status: clustermetadatapb.PoolerServingStatus_DRAINING,
			hold:   servingstate.HoldPlannedFailover,
			want:   servingstate.HoldPlannedFailover.Reason(),
		},
		{
			name:   "draining with no hold claims no cause it was not given",
			status: clustermetadatapb.PoolerServingStatus_DRAINING,
			hold:   servingstate.HoldNone,
			want:   "the pooler is draining",
		},
		{
			name:   "disabled says so instead of inventing a failover",
			status: clustermetadatapb.PoolerServingStatus_DISABLED,
			hold:   servingstate.HoldNone,
			want:   "the pooler is disabled",
		},
		{
			// The close path sets DISABLED and carries the previous hold
			// forward, so the hold outlives what it held. Reopening the pooler
			// is what restores serving, whatever drained it first.
			name:   "disabled outranks a hold left over from before the close",
			status: clustermetadatapb.PoolerServingStatus_DISABLED,
			hold:   servingstate.HoldMigrationImport,
			want:   "the pooler is disabled",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pooler := newStartRequestTestServer()
			pooler.mu.Lock()
			pooler.servingStatus = tt.status
			pooler.hold = tt.hold
			pooler.mu.Unlock()

			err := admit(pooler.StartRequest(nil, RequestSingleQuery))
			requireMTF01(t, err)
			assert.Contains(t, refusalMessage(t, err), tt.want)
		})
	}
}

// TestNotServingRefusalKeepsTheCode pins the half that must not move. The
// gateway buffers and retries on the MTF01 code alone, so a refusal that now
// carries a different message must still carry the same code — whichever hold
// produced it.
func TestNotServingRefusalKeepsTheCode(t *testing.T) {
	for _, hold := range []servingstate.ServingHold{
		servingstate.HoldNone,
		servingstate.HoldSuspectedDivergence,
		servingstate.HoldMigrationImport,
		servingstate.HoldPostgresRestart,
		servingstate.HoldPlannedFailover,
	} {
		t.Run(hold.String(), func(t *testing.T) {
			pooler := newStartRequestTestServer()
			pooler.mu.Lock()
			pooler.servingStatus = clustermetadatapb.PoolerServingStatus_DRAINING
			pooler.hold = hold
			pooler.mu.Unlock()

			requireMTF01(t, admit(pooler.StartRequest(nil, RequestSingleQuery)))
		})
	}
}

// TestWritableOnReplicaDoesNotClaimFailover covers the other MTF01 site: a
// write aimed at a pooler that is not the writable primary. It is refused while
// the pooler is perfectly healthy and serving, so a failover message was wrong
// there too.
func TestWritableOnReplicaDoesNotClaimFailover(t *testing.T) {
	pooler := newStartRequestTestServer()
	pooler.mu.Lock()
	pooler.servingStatus = clustermetadatapb.PoolerServingStatus_SERVING
	pooler.routingRole = servingstate.RoutingRoleReplica
	pooler.mu.Unlock()

	err := admit(pooler.StartRequest(&query.Target{Mode: query.Mode_MODE_WRITABLE}, RequestSingleQuery))
	requireMTF01(t, err)

	msg := refusalMessage(t, err)
	assert.Contains(t, msg, "not the writable primary")
	assert.NotContains(t, strings.ToLower(msg), "planned failover",
		"a serving replica is not mid-failover")
}

// TestOnStateChangeCarriesTheHoldToRefusals is the end of the plumbing: the
// hold the manager fans out is what a refused client is told. Driving it
// through OnStateChange rather than setting the field keeps the two in step —
// a hold recorded nowhere, or recorded after the drain, would leave the gate
// naming the previous transition's cause.
func TestOnStateChangeCarriesTheHoldToRefusals(t *testing.T) {
	mock := newDrainMockPoolManager()
	pooler := newTestPoolerWithDrain(mock)
	pooler.gracePeriod = time.Second
	ctx := t.Context()

	require.NoError(t, pooler.OnStateChange(ctx, servingstate.State{
		Routing:       servingstate.RoutingState{Role: servingstate.RoutingRolePrimary},
		ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING,
	}))
	require.NoError(t, admit(pooler.StartRequest(nil, RequestSingleQuery)), "a serving pooler admits")

	require.NoError(t, pooler.OnStateChange(ctx, servingstate.State{
		Routing:       servingstate.RoutingState{Role: servingstate.RoutingRoleReplica},
		ServingStatus: clustermetadatapb.PoolerServingStatus_DRAINING,
		Hold:          servingstate.HoldSuspectedDivergence,
	}))

	err := admit(pooler.StartRequest(nil, RequestSingleQuery))
	requireMTF01(t, err)
	assert.Contains(t, refusalMessage(t, err), servingstate.HoldSuspectedDivergence.Reason())

	// Lifting the hold must take the reason with it, rather than leaving the
	// last hold to explain a later, unrelated refusal.
	require.NoError(t, pooler.OnStateChange(ctx, servingstate.State{
		Routing:       servingstate.RoutingState{Role: servingstate.RoutingRoleReplica},
		ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING,
	}))
	require.NoError(t, pooler.OnStateChange(ctx, servingstate.State{
		Routing:       servingstate.RoutingState{Role: servingstate.RoutingRoleReplica},
		ServingStatus: clustermetadatapb.PoolerServingStatus_DISABLED,
	}))

	err = admit(pooler.StartRequest(nil, RequestSingleQuery))
	requireMTF01(t, err)
	msg := refusalMessage(t, err)
	assert.Contains(t, msg, "the pooler is disabled")
	assert.NotContains(t, msg, servingstate.HoldSuspectedDivergence.Reason(),
		"a lifted hold must not keep explaining refusals")
}

// TestHoldChangeUpdatesTheReasonInPlace guards the cost of carrying the hold in
// the fanned-out state: the state manager compares it, so a pooler that stays
// DRAINING while the reason changes reaches the gate again. That must update
// the reason, not re-run the drain — a second drain can spend another grace
// period under the action lock, and the first one may not have finished its
// work.
func TestHoldChangeUpdatesTheReasonInPlace(t *testing.T) {
	mock := newDrainMockPoolManager()
	pooler := newTestPoolerWithDrain(mock)
	ctx := t.Context()

	require.NoError(t, pooler.OnStateChange(ctx, servingstate.State{
		Routing:       servingstate.RoutingState{Role: servingstate.RoutingRoleReplica},
		ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING,
	}))
	require.NoError(t, pooler.OnStateChange(ctx, servingstate.State{
		Routing:       servingstate.RoutingState{Role: servingstate.RoutingRoleReplica},
		ServingStatus: clustermetadatapb.PoolerServingStatus_DRAINING,
		Hold:          servingstate.HoldMigrationImport,
	}))
	drained := mock.drainWaitCount()
	require.Positive(t, drained, "the transition into DRAINING must drain")

	// Same status, same routing role, a different hold.
	require.NoError(t, pooler.OnStateChange(ctx, servingstate.State{
		Routing:       servingstate.RoutingState{Role: servingstate.RoutingRoleReplica},
		ServingStatus: clustermetadatapb.PoolerServingStatus_DRAINING,
		Hold:          servingstate.HoldSuspectedDivergence,
	}))
	assert.Equal(t, drained, mock.drainWaitCount(),
		"a hold-only change must not drain the pooler a second time")

	err := admit(pooler.StartRequest(nil, RequestSingleQuery))
	requireMTF01(t, err)
	msg := refusalMessage(t, err)
	assert.Contains(t, msg, servingstate.HoldSuspectedDivergence.Reason(),
		"the new hold must still reach a refused client")
	assert.NotContains(t, msg, servingstate.HoldMigrationImport.Reason(),
		"the replaced hold must stop explaining refusals")
}

// TestRefusalDuringTheDrainNamesTheHold covers the window the flake fell into:
// requests refused while the not-serving drain is still running, before the
// serving status has flipped. The hold is recorded before the drain starts, so
// these refusals name it too — a drain that only learned the reason afterwards
// would spend its whole grace period blaming a failover.
func TestRefusalDuringTheDrainNamesTheHold(t *testing.T) {
	mock := newDrainMockPoolManager()
	pooler := newTestPoolerWithDrain(mock)
	pooler.gracePeriod = 5 * time.Second
	ctx := t.Context()

	require.NoError(t, pooler.OnStateChange(ctx, servingstate.State{
		Routing:       servingstate.RoutingState{Role: servingstate.RoutingRoleReplica},
		ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING,
	}))

	// One in-flight transaction keeps the drain parked in stage 1.
	mock.reservedAdd(1)
	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		_ = pooler.OnStateChange(ctx, servingstate.State{
			Routing:       servingstate.RoutingState{Role: servingstate.RoutingRoleReplica},
			ServingStatus: clustermetadatapb.PoolerServingStatus_DRAINING,
			Hold:          servingstate.HoldSuspectedDivergence,
		})
	}()
	waitForDrainPhase(t, pooler, drainReserved)

	err := admit(pooler.StartRequest(nil, RequestNewReservation))
	requireMTF01(t, err)
	assert.Contains(t, refusalMessage(t, err), servingstate.HoldSuspectedDivergence.Reason(),
		"a refusal mid-drain must already name the hold the drain is for")

	mock.reservedAdd(-1)
	select {
	case <-drainDone:
	case <-time.After(2 * time.Second):
		t.Fatal("drain did not complete after in-flight work returned")
	}
}
