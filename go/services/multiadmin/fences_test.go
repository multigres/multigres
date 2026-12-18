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
package multiadmin

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
)

// newFenceTestServer returns a server whose db1 catalog primary is "leader"
// (port 9000), next to a replica of the same shard and the primary of another
// tablegroup, so the forwarders must pick the catalog primary.
func newFenceTestServer(t *testing.T) (*MultiadminServer, *rpcclient.FakeClient) {
	t.Helper()
	s := newTestServer(t, "cell1")
	leader := makeRoutedPooler("cell1", "leader", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	replica := makeRoutedPooler("cell1", "replica", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	replica.PortMap = map[string]int32{"grpc": 9001}
	other := makeRoutedPooler("cell1", "source-leader", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	other.ShardRef.TableGroup = "srctg"
	other.PortMap = map[string]int32{"grpc": 9002}
	for _, p := range []*clustermetadatapb.Multipooler{leader, replica, other} {
		require.NoError(t, s.ts.CreateMultipooler(t.Context(), p))
	}
	fake := rpcclient.NewFakeClient()
	s.rpcClient = fake
	return s, fake
}

func TestMultiadminFenceForwarders(t *testing.T) {
	ctx := t.Context()
	s, fake := newFenceTestServer(t)
	leader := topoclient.ComponentIDString(poolerID("cell1", "leader"))

	t.Run("FenceScopes", func(t *testing.T) {
		fake.FenceScopesResponses[leader] = &multipoolermanagerdatapb.FenceScopesResponse{RoutingVersion: 8}
		resp, err := s.FenceScopes(ctx, &multipoolermanagerdatapb.FenceScopesRequest{Database: "db1", OperationId: "op"})
		require.NoError(t, err)
		assert.Equal(t, int64(8), resp.GetRoutingVersion())
	})
	t.Run("UnfenceScopes", func(t *testing.T) {
		fake.UnfenceScopesResponses[leader] = &multipoolermanagerdatapb.UnfenceScopesResponse{RoutingVersion: 9}
		resp, err := s.UnfenceScopes(ctx, &multipoolermanagerdatapb.UnfenceScopesRequest{Database: "db1", OperationId: "op"})
		require.NoError(t, err)
		assert.Equal(t, int64(9), resp.GetRoutingVersion())
	})
	assert.Equal(t, []string{
		"FenceScopes(" + string(leader) + ")",
		"UnfenceScopes(" + string(leader) + ")",
	}, fake.GetCallLog(), "every call goes to the catalog primary")
}

func TestMultiadminFenceForwarders_PoolerErrorPassesThrough(t *testing.T) {
	s, fake := newFenceTestServer(t)
	leader := topoclient.ComponentIDString(poolerID("cell1", "leader"))
	fake.Errors[leader] = status.Error(codes.FailedPrecondition, "routing version is 5, expected 4")

	_, err := s.FenceScopes(t.Context(), &multipoolermanagerdatapb.FenceScopesRequest{Database: "db1", OperationId: "op"})
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestMultiadminFenceForwarders_NoCatalogPrimary(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")
	s.rpcClient = rpcclient.NewFakeClient()

	_, err := s.FenceScopes(ctx, &multipoolermanagerdatapb.FenceScopesRequest{Database: "db1"})
	assert.Equal(t, codes.Unavailable, status.Code(err), "no pooler: %v", err)

	_, err = s.UnfenceScopes(ctx, &multipoolermanagerdatapb.UnfenceScopesRequest{})
	assert.Equal(t, codes.InvalidArgument, status.Code(err), "no database: %v", err)
}

func TestMultiadminGetShardingCatalog(t *testing.T) {
	ctx := t.Context()
	s, fake := newFenceTestServer(t)
	leader := topoclient.ComponentIDString(poolerID("cell1", "leader"))

	snap := &shardingcatalogpb.Snapshot{
		RoutingVersion: 7, PlanEpoch: 2,
		Tablegroups: []*shardingcatalogpb.TableGroup{{TablegroupId: 1, Name: "default", State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE}},
		Fences:      []*shardingcatalogpb.Fence{{FenceId: 3, OperationId: "op", TablegroupId: 1, State: shardingcatalogpb.FenceState_FENCE_STATE_FENCED, Version: 6}},
	}
	fake.GetRoutingSnapshotResponses[leader] = &multipoolermanagerdatapb.GetRoutingSnapshotResponse{
		RoutingVersion: 7, PlanEpoch: 2, Snapshot: snap,
	}
	got, err := s.GetShardingCatalog(ctx, &multiadminpb.GetShardingCatalogRequest{Database: "db1"})
	require.NoError(t, err)
	assert.True(t, proto.Equal(snap, got), "the catalog primary's snapshot, as it served it: %v", got)
	assert.Equal(t, []string{"GetRoutingSnapshot(" + string(leader) + ")"}, fake.GetCallLog(), "read from the catalog primary")

	t.Run("a primary that returns no snapshot", func(t *testing.T) {
		fake.GetRoutingSnapshotResponses[leader] = &multipoolermanagerdatapb.GetRoutingSnapshotResponse{Unchanged: true}
		_, err := s.GetShardingCatalog(ctx, &multiadminpb.GetShardingCatalogRequest{Database: "db1"})
		assert.Equal(t, codes.Internal, status.Code(err), "error: %v", err)
	})
	t.Run("no database", func(t *testing.T) {
		_, err := s.GetShardingCatalog(ctx, &multiadminpb.GetShardingCatalogRequest{})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "error: %v", err)
	})
}
