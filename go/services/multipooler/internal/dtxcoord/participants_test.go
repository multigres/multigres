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

package dtxcoord

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
)

func TestParticipants(t *testing.T) {
	ts, _ := memorytopo.NewServerAndFactory(t.Context(), "cell1")
	primaryID := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell1", Name: "other-primary"}
	require.NoError(t, ts.CreateMultipooler(t.Context(), &clustermetadatapb.Multipooler{
		Id:              primaryID,
		ShardRef:        other,
		LifecycleStatus: &clustermetadatapb.PoolerLifecycle{Status: clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE},
		RoutingState: &clustermetadatapb.RoutingState{
			Role: clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY,
			Rule: &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
		},
	}))

	var localCalls []string
	local := func(_ context.Context, gid string, conclusion multipoolerpb.TransactionConclusion) error {
		localCalls = append(localCalls, gid+":"+conclusion.String())
		return nil
	}

	t.Run("its own shard is concluded locally", func(t *testing.T) {
		client := rpcclient.NewFakeClient()
		p := NewParticipants(self, local, ts, client)
		require.NoError(t, p.Conclude(t.Context(), self, "g1", concludeCommit))
		assert.Equal(t, []string{"g1:" + concludeCommit.String()}, localCalls)
		assert.Empty(t, client.GetCallLog())
	})

	t.Run("another shard is concluded on its primary", func(t *testing.T) {
		client := rpcclient.NewFakeClient()
		p := NewParticipants(self, local, ts, client)
		require.NoError(t, p.Conclude(t.Context(), other, "g2", concludeRollback))
		assert.Equal(t, []string{"ConcludePrepared(" + string(topoclient.ComponentIDString(primaryID)) + ")"}, client.GetCallLog())
	})

	t.Run("a shard without a primary is UNAVAILABLE", func(t *testing.T) {
		p := NewParticipants(self, local, ts, rpcclient.NewFakeClient())
		err := p.Conclude(t.Context(), &clustermetadatapb.ShardRef{Database: "db", TableGroup: "tg", Shard: "nowhere"}, "g3", concludeCommit)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
	})

	t.Run("the primary's error is returned", func(t *testing.T) {
		client := rpcclient.NewFakeClient()
		client.SetError(topoclient.ComponentIDString(primaryID), mterrors.ToGRPC(mterrors.New(mtrpcpb.Code_UNAVAILABLE, "busy")))
		p := NewParticipants(self, local, ts, client)
		err := p.Conclude(t.Context(), other, "g4", concludeCommit)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		assert.Contains(t, err.Error(), "busy")
	})

	t.Run("without a client, other shards are UNAVAILABLE", func(t *testing.T) {
		p := NewParticipants(self, local, nil, nil)
		err := p.Conclude(t.Context(), other, "g5", concludeCommit)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
	})
}
