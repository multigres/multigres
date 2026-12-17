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

package multipooler

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	mdpb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
)

const (
	routingE2EDatabase = "postgres"
	routingImportOp    = "aaaaaaaa-0000-0000-0000-000000000001"
)

// routingClients are the catalog RPC clients of one pooler.
type routingClients struct {
	manager multipoolermanagerpb.MultipoolerManagerClient
}

func newRoutingClients(t *testing.T, grpcPort int) routingClients {
	t.Helper()
	conn, err := grpc.NewClient(fmt.Sprintf("localhost:%d", grpcPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return routingClients{manager: multipoolermanagerpb.NewMultipoolerManagerClient(conn)}
}

// routingVersion reads the pooler's sharding catalog snapshot and returns its
// routing version.
func (c routingClients) routingVersion(t *testing.T) int64 {
	t.Helper()
	resp, err := c.manager.GetRoutingSnapshot(t.Context(), &mdpb.GetRoutingSnapshotRequest{})
	require.NoError(t, err)
	require.NotNil(t, resp.GetSnapshot())
	return resp.GetSnapshot().GetRoutingVersion()
}

// fence raises op's fences on scopes in one call at expected, and returns
// the routing version at which they are FENCED.
//
// FenceScopes waits for the primary of every shard in scope to acknowledge.
// The tests' fixture tablegroups (every tablegroup but default) have no
// poolers, so while the call runs the test stands in for theirs: it
// acknowledges each of op's FENCING fences on them for every shard that
// needs it, as a drained primary would. default's primary acknowledges for
// itself.
func (c routingClients) fence(t *testing.T, op string, expected int64, scopes ...*mdpb.FenceScopeSpec) int64 {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go c.standInAcks(ctx, op)
	resp, err := c.manager.FenceScopes(ctx, &mdpb.FenceScopesRequest{
		Database: routingE2EDatabase, OperationId: op, ExpectedRoutingVersion: expected, Scopes: scopes,
	})
	require.NoError(t, err, "fence %v for %s", scopes, op)
	return resp.GetRoutingVersion()
}

// standInAcks acknowledges, until ctx ends, op's FENCING fences on every
// tablegroup but default, for each of their shards that is not retired.
func (c routingClients) standInAcks(ctx context.Context, op string) {
	for {
		resp, err := c.manager.GetRoutingSnapshot(ctx, &mdpb.GetRoutingSnapshotRequest{})
		if err == nil {
			if s, err := shardingcatalog.New(resp.GetSnapshot()); err == nil {
				var acks []*mdpb.FenceAck
				for _, f := range s.Fences() {
					if f.OperationID() != op || f.State() != shardingcatalogpb.FenceState_FENCE_STATE_FENCING ||
						f.TableGroup().Name() == constants.DefaultTableGroup {
						continue
					}
					for _, sh := range f.Shards() {
						if sh.State() != shardingcatalogpb.ShardState_SHARD_STATE_RETIRED {
							acks = append(acks, &mdpb.FenceAck{FenceId: f.ID(), ShardId: sh.ID(), PoolerId: "test-stand-in"})
						}
					}
				}
				if len(acks) > 0 {
					_, _ = c.manager.AckFences(ctx, &mdpb.AckFencesRequest{Acks: acks})
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// unfence lifts op's fences on scopes in one call at expected, and returns
// the routing version it leaves.
func (c routingClients) unfence(t *testing.T, op string, expected int64, scopes ...*mdpb.FenceScopeSpec) int64 {
	t.Helper()
	resp, err := c.manager.UnfenceScopes(t.Context(), &mdpb.UnfenceScopesRequest{
		Database: routingE2EDatabase, OperationId: op, ExpectedRoutingVersion: expected, Scopes: scopes,
	})
	require.NoError(t, err, "unfence %v for %s", scopes, op)
	return resp.GetRoutingVersion()
}

// fenceSpec names shard of tablegroup, or the whole tablegroup when shard is
// empty.
func fenceSpec(tablegroup, shard string) *mdpb.FenceScopeSpec {
	return &mdpb.FenceScopeSpec{Tablegroup: tablegroup, Shard: shard}
}

// importFixture adds an import operation, the tablegroup srctg it imports
// into and that tablegroup's 0-inf shard, as an import creates them.
const importFixture = `
INSERT INTO multigres.tablegroup (name, state) VALUES ('srctg', 'active');
INSERT INTO multigres.shard (tablegroup_id, shard_name, state)
SELECT tablegroup_id, '0-inf', 'active' FROM multigres.tablegroup WHERE name = 'srctg';
INSERT INTO multigres.operation (operation_id, kind, state, request)
SELECT '` + routingImportOp + `', 'import', 'preparing', jsonb_build_object('tablegroup_id', tablegroup_id, 'name', name)
FROM multigres.tablegroup WHERE name = 'srctg'`
