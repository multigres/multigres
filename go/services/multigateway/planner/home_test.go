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

package planner

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
)

// fakeCatalog is a CatalogSource that serves fixed snapshots by database.
type fakeCatalog map[string]*shardingcatalog.Snapshot

func (f fakeCatalog) Snapshot(database string) *shardingcatalog.Snapshot { return f[database] }

// testSnapshot is a snapshot with only the default tablegroup, which is the
// home.
func testSnapshot(t *testing.T) *shardingcatalog.Snapshot {
	t.Helper()
	snap, err := shardingcatalog.New(&shardingcatalogpb.Snapshot{
		RoutingVersion: 1,
		Tablegroups: []*shardingcatalogpb.TableGroup{
			{TablegroupId: 1, Name: "default", State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE},
		},
		Shards: []*shardingcatalogpb.Shard{{
			ShardId: 1, TablegroupId: 1, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{},
			State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE,
		}},
	})
	require.NoError(t, err)
	return snap
}

// homeSnapshot is a snapshot with the default tablegroup and the foreign
// tablegroup v2, which is the home, at plan_epoch 4.
func homeSnapshot(t *testing.T) *shardingcatalog.Snapshot {
	t.Helper()
	active := shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE
	pb := &shardingcatalogpb.Snapshot{
		RoutingVersion: 9,
		PlanEpoch:      4,
		Tablegroups: []*shardingcatalogpb.TableGroup{
			{TablegroupId: 1, Name: "default", State: active},
			{TablegroupId: 2, Name: "v2", State: active},
		},
		Shards: []*shardingcatalogpb.Shard{
			{ShardId: 1, TablegroupId: 1, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE},
			{ShardId: 2, TablegroupId: 2, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE},
		},
		HomeTablegroupId: 2,
	}
	snap, err := shardingcatalog.New(pb)
	require.NoError(t, err)
	return snap
}

func TestPlan_RoutesToTheHome(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	p := NewPlanner("default", logger, nil)
	p.SetShardingCatalog(fakeCatalog{"app": homeSnapshot(t), "other": testSnapshot(t)})
	conn := func(db string) *server.Conn {
		return server.NewTestConn(&bytes.Buffer{}, server.WithTestDatabase(db)).Conn
	}

	assert.Equal(t, "v2", p.HomeTableGroup("app"))
	assert.Equal(t, int64(4), p.PlanEpoch("app"))
	assert.Equal(t, "default", p.HomeTableGroup("other"), "an unset home is the default tablegroup")
	assert.Equal(t, "default", p.HomeTableGroup("unknown"), "no snapshot yet")
	assert.Equal(t, int64(0), p.PlanEpoch("unknown"))

	for _, tc := range []struct {
		sql, db, want string
	}{
		{"SELECT 1", "app", "v2"},
		{"SELECT * FROM public.orders", "app", "v2"},
		{"INSERT INTO orders VALUES (1)", "app", "v2"},
		{"BEGIN", "app", "v2"},
		{"NOTIFY ch", "app", "v2"},
		{"CREATE TEMP TABLE t (id int)", "app", "v2"},
		// The catalog stays on the default tablegroup.
		{"SELECT * FROM multigres.operations", "app", "default"},
		{"SELECT * FROM multigres.tablegroup t JOIN multigres.shard s USING (tablegroup_id)", "app", "default"},
		// A statement that also names another table goes to the home.
		{"SELECT * FROM multigres.tablegroup, public.orders", "app", "v2"},
		{"SELECT 1", "other", "default"},
	} {
		plan, err := p.Plan(tc.sql, parseOne(t, tc.sql), conn(tc.db), PlanOptions{})
		require.NoError(t, err, tc.sql)
		assert.Equal(t, tc.want, plan.GetTableGroup(), "%s on %s", tc.sql, tc.db)
	}
	assert.Equal(t, "default", p.GetDefaultTableGroup(), "planning on the home leaves the planner as it was")
}
