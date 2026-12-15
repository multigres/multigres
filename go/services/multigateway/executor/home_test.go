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

package executor

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/parser"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
)

// swappableCatalog serves one snapshot for every database, replaceable.
type swappableCatalog struct {
	snap atomic.Pointer[shardingcatalog.Snapshot]
}

func (c *swappableCatalog) Snapshot(string) *shardingcatalog.Snapshot { return c.snap.Load() }

// homeSnapshot is a snapshot with default and v2, whose home is home, at
// planEpoch.
func homeSnapshot(t *testing.T, home int64, planEpoch int64) *shardingcatalog.Snapshot {
	t.Helper()
	active := shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE
	snap, err := shardingcatalog.New(&shardingcatalogpb.Snapshot{
		RoutingVersion: planEpoch,
		PlanEpoch:      planEpoch,
		Tablegroups: []*shardingcatalogpb.TableGroup{
			{TablegroupId: 1, Name: "default", State: active},
			{TablegroupId: 2, Name: "v2", State: active},
		},
		Shards: []*shardingcatalogpb.Shard{
			{ShardId: 1, TablegroupId: 1, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE},
			{ShardId: 2, TablegroupId: 2, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE},
		},
		HomeTablegroupId: home,
	})
	require.NoError(t, err)
	return snap
}

// A cached plan is not served once the home moves: the move advances
// plan_epoch, which the cache key holds.
func TestResolvePlan_FollowsTheHome(t *testing.T) {
	exec := newTestExecutor(&mockExec{})
	defer exec.planCache.Close()
	catalog := &swappableCatalog{}
	catalog.snap.Store(homeSnapshot(t, 2, 4))
	exec.SetShardingCatalog(catalog)
	ctx := context.Background()
	conn := testConnWithDB("app")
	stmts, err := parser.ParseSQL("SELECT * FROM orders WHERE id = 1")
	require.NoError(t, err)

	plan, _, _, _, _, err := exec.resolvePlan(ctx, "SELECT * FROM orders WHERE id = 1", stmts[0], conn, nil)
	require.NoError(t, err)
	assert.Equal(t, "v2", plan.GetTableGroup())
	require.Eventually(t, func() bool {
		_, _, hit, _, _, err := exec.resolvePlan(ctx, "SELECT * FROM orders WHERE id = 1", stmts[0], conn, nil)
		return err == nil && hit
	}, time.Second, time.Millisecond, "the plan is cached")

	catalog.snap.Store(homeSnapshot(t, 0, 5))
	plan, _, hit, _, _, err := exec.resolvePlan(ctx, "SELECT * FROM orders WHERE id = 1", stmts[0], conn, nil)
	require.NoError(t, err)
	assert.False(t, hit, "a plan made on the old home is not served")
	assert.Equal(t, "default", plan.GetTableGroup())
}
