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

package schemacache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multigateway/shardingcatalogcache"
)

// epochSnapshotPB is a valid sharding catalog snapshot, with only the default
// tablegroup, at routingVersion and planEpoch.
func epochSnapshotPB(routingVersion, planEpoch int64) *shardingcatalogpb.Snapshot {
	return &shardingcatalogpb.Snapshot{
		RoutingVersion: routingVersion,
		PlanEpoch:      planEpoch,
		Tablegroups:    []*shardingcatalogpb.TableGroup{{TablegroupId: 1, Name: "default", State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE}},
		Shards: []*shardingcatalogpb.Shard{{
			ShardId: 1, TablegroupId: 1, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE,
		}},
	}
}

func epochSnapshot(t *testing.T, routingVersion, planEpoch int64) *shardingcatalog.Snapshot {
	t.Helper()
	snap, err := shardingcatalog.New(epochSnapshotPB(routingVersion, planEpoch))
	require.NoError(t, err)
	return snap
}

func noSchemaFetch(context.Context, *clustermetadatapb.ShardRef) (Fetched, error) {
	return Fetched{}, errors.New("no schema catalog")
}

// noShardingFetch is the sharding catalog fetch of a cache whose test gives
// it snapshots itself (SetShardingSnapshot): its sharding catalog cache
// starts no fetch loop until a database is observed or waited on.
func noShardingFetch(context.Context, string, *shardingcatalogcache.Position) (*multipoolermanagerdatapb.GetRoutingSnapshotResponse, error) {
	return nil, errors.New("no sharding catalog")
}

// The OnPlanEpochChange hook is called when a pushed snapshot changes the
// database's plan_epoch, lower or higher, and for the database's first, and
// only once the database's DatabaseSchema is the new one; a snapshot that
// changes only the routing keeps the plan cache. Snapshots pushed before the
// hook is registered call nothing.
func TestCache_OnPlanEpochChange(t *testing.T) {
	c := New(t.Context(), Options{Fetch: noSchemaFetch, ShardingFetch: noShardingFetch})
	c.SetShardingSnapshot(testDB, epochSnapshot(t, 1, 1)) // before the hook

	// seen is testDB's plan_epoch at each call of the hook.
	var mu sync.Mutex
	var seen []int64
	c.OnPlanEpochChange(func() {
		d, err := c.Database(testDB)
		require.NoError(t, err)
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, d.Version().PlanEpoch)
	})
	calls := func() []int64 {
		mu.Lock()
		defer mu.Unlock()
		return append([]int64(nil), seen...)
	}

	c.SetShardingSnapshot(testDB, epochSnapshot(t, 2, 1))
	assert.Empty(t, calls(), "the same plan_epoch at a newer routing version")

	c.SetShardingSnapshot(testDB, epochSnapshot(t, 3, 2))
	assert.Equal(t, []int64{2}, calls(), "a new plan_epoch, current when the hook runs")

	c.SetShardingSnapshot("other", epochSnapshot(t, 1, 1))
	assert.Equal(t, []int64{2, 2}, calls(), "another database's first snapshot")

	c.SetShardingSnapshot(testDB, epochSnapshot(t, 4, 1))
	assert.Equal(t, []int64{2, 2, 1}, calls(), "a lower plan_epoch changes it too")
}

// The cache owns the sharding catalog cache, which pushes each snapshot it
// installs to it. WaitForPlanEpoch returns only once the snapshot with the
// plan_epoch is the database's DatabaseSchema and the OnPlanEpochChange hook
// has returned for it: a statement that waited plans again against an
// invalidated plan cache.
func TestCache_WaitForPlanEpochWaitsForTheHook(t *testing.T) {
	var catalog atomic.Pointer[shardingcatalogpb.Snapshot]
	catalog.Store(epochSnapshotPB(1, 1))
	c := New(t.Context(), Options{
		Fetch: noSchemaFetch,
		ShardingFetch: func(context.Context, string, *shardingcatalogcache.Position) (*multipoolermanagerdatapb.GetRoutingSnapshotResponse, error) {
			snap := catalog.Load()
			return &multipoolermanagerdatapb.GetRoutingSnapshotResponse{RoutingVersion: snap.GetRoutingVersion(), Snapshot: snap}, nil
		},
	})
	release := make(chan struct{})
	c.OnPlanEpochChange(func() {
		if d, err := c.Database(testDB); err == nil && d.Version().PlanEpoch == 2 {
			<-release
		}
	})

	c.Sharding().ObserveCatalogShard(testDB, true, nil, 1)
	require.NoError(t, c.WaitForPlanEpoch(t.Context(), testDB, 1))

	catalog.Store(epochSnapshotPB(2, 2))
	c.Sharding().ObserveCatalogShard(testDB, true, nil, 2)
	require.Eventually(t, func() bool {
		d, err := c.Database(testDB)
		return err == nil && d.Version().PlanEpoch == 2
	}, 5*time.Second, time.Millisecond, "the snapshot is pushed; its hook blocks")

	done := make(chan error, 1)
	go func() { done <- c.WaitForPlanEpoch(t.Context(), testDB, 2) }()
	select {
	case err := <-done:
		t.Fatalf("the wait returned before the hook did: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the wait did not return after the hook did")
	}
}
