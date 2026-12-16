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

package scatterconn

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	querypb "github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// Every request that runs or starts a plan's statement carries the plan's
// plan_epoch: StreamExecute and PortalStreamExecute from its PlanExecInfo,
// CopyInitiate and CopyOutInitiate from their argument.
func TestTargetsCarryThePlansPlanEpoch(t *testing.T) {
	reserved := func() *querypb.ReservedState {
		return &querypb.ReservedState{ReservedConnectionId: 7, PoolerId: &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}}
	}
	gw := &mockGateway{copyReadyReturnState: reserved(), copyOutReadyReturnState: reserved()}
	sc := NewScatterConn(gw, slog.Default())
	noop := func(context.Context, *sqltypes.Result) error { return nil }
	info := engine.PlanExecInfo{PlanEpoch: 4}

	require.NoError(t, sc.StreamExecute(t.Context(), newTestConn(), "tg1", "", "SELECT 1", nil,
		handler.NewMultigatewayConnectionState(), info, false, noop))
	require.NoError(t, sc.PortalStreamExecute(t.Context(), "tg1", "", newTestConn(),
		handler.NewMultigatewayConnectionState(), testPortalInfo(), 0, false, info, false, noop))
	_, _, err := sc.CopyInitiate(t.Context(), newTestConn(), "tg1", "", "COPY t FROM STDIN", 5,
		handler.NewMultigatewayConnectionState(), noop)
	require.NoError(t, err)
	_, _, _, err = sc.CopyOutInitiate(t.Context(), newTestConn(), "tg1", "", "COPY t TO STDOUT", 6,
		handler.NewMultigatewayConnectionState())
	require.NoError(t, err)

	var got []int64
	for _, target := range gw.targets {
		got = append(got, target.GetPlanEpoch())
	}
	assert.Equal(t, []int64{4, 4, 5, 6}, got)
}

// A reservation's stored target drops the plan_epoch of the request that
// made it, so calls later made from it claim no plan, and it still matches
// targets of any plan_epoch.
func TestShardStateTargetDropsThePlanEpoch(t *testing.T) {
	state := handler.NewMultigatewayConnectionState()
	reserving := &querypb.Target{ShardRef: &clustermetadatapb.ShardRef{Database: "db", TableGroup: "tg", Shard: "0-inf"}, Mode: querypb.Mode_MODE_WRITABLE, PlanEpoch: 4}
	state.SetReservedConnection(reserving, nil)

	later := &querypb.Target{ShardRef: &clustermetadatapb.ShardRef{Database: "db", TableGroup: "tg", Shard: "0-inf"}, Mode: querypb.Mode_MODE_WRITABLE, PlanEpoch: 9}
	ss := state.GetMatchingShardState(later)
	if assert.NotNil(t, ss) {
		assert.Zero(t, ss.Target.GetPlanEpoch())
	}
	assert.Equal(t, int64(4), reserving.GetPlanEpoch(), "the caller's target is not changed")
}
