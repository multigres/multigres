// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shardsetup

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mdpb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
)

// unmanagedFenceEnv is a foreign tablegroup served by an unmanaged pooler,
// and an unfinished operation that fences it.
type unmanagedFenceEnv struct {
	s          *ShardSetup
	ext        *externalPostgres
	tablegroup string
	id         int64
	name       string
	pooler     *unmanagedPooler
	client     *MultipoolerClient
	catalog    *MultipoolerClient
	op         string
}

func newUnmanagedFenceEnv(t *testing.T, tablegroup, name string) *unmanagedFenceEnv {
	t.Helper()
	env := &unmanagedFenceEnv{s: getSharedSetup(t), ext: startStoppableExternalPostgres(t), tablegroup: tablegroup, name: name}
	env.id, _ = seedExternalTablegroup(t, env.s, tablegroup, tablegroup+"-conn", &backingconn.Conn{
		Hosts: []string{"127.0.0.1"}, Ports: []int{env.ext.port}, Database: "postgres", User: "postgres",
		Password: externalPostgresPassword, SSLMode: "disable",
	})
	env.catalog = env.s.NewPrimaryClient(t)
	t.Cleanup(func() { env.catalog.Close() })
	env.startPooler(t)
	requireServesQueries(t, env.client, "the unmanaged pooler never served a query")

	env.op = uuid.NewString()
	admin := env.s.ConnectPrimaryAdmin(t)
	_, err := admin.Exec(t.Context(), `INSERT INTO multigres.operation (operation_id, kind, state) VALUES ($1::uuid, 'reshard', 'preparing')`, env.op)
	require.NoError(t, err)
	// Registered after the tablegroup's cleanup, so it runs first: the fence
	// goes before the tablegroup it names.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if len(env.fences(ctx, t)) > 0 {
			_, err := env.catalog.Manager.UnfenceScopes(ctx, &mdpb.UnfenceScopesRequest{
				Database: "postgres", OperationId: env.op, ExpectedRoutingVersion: env.snapshot(ctx, t).RoutingVersion(),
				Scopes: []*mdpb.FenceScopeSpec{{Tablegroup: tablegroup}},
			})
			assert.NoError(t, err, "cleanup: unfence")
		}
		_, err := admin.Exec(ctx, `UPDATE multigres.operation SET state = 'failed' WHERE operation_id = $1::uuid`, env.op)
		assert.NoError(t, err, "cleanup: finish the operation")
	})
	return env
}

// startPooler starts the unmanaged pooler under its name, again after a stop.
func (env *unmanagedFenceEnv) startPooler(t *testing.T) {
	t.Helper()
	env.pooler = startUnmanagedPooler(t, env.s, env.name, env.tablegroup, env.id)
	client, err := NewMultipoolerClient(env.pooler.grpcPort)
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	env.client = client
}

func (env *unmanagedFenceEnv) snapshot(ctx context.Context, t *testing.T) *shardingcatalog.Snapshot {
	t.Helper()
	resp, err := env.catalog.Manager.GetRoutingSnapshot(ctx, &mdpb.GetRoutingSnapshotRequest{})
	require.NoError(t, err)
	snap, err := shardingcatalog.New(resp.GetSnapshot())
	require.NoError(t, err)
	return snap
}

func (env *unmanagedFenceEnv) fences(ctx context.Context, t *testing.T) []*shardingcatalog.Fence {
	t.Helper()
	var out []*shardingcatalog.Fence
	for _, f := range env.snapshot(ctx, t).Fences() {
		if f.OperationID() == env.op {
			out = append(out, f)
		}
	}
	return out
}

// fence fences the foreign tablegroup and requires it FENCED.
func (env *unmanagedFenceEnv) fence(t *testing.T) {
	t.Helper()
	_, err := env.catalog.Manager.FenceScopes(t.Context(), &mdpb.FenceScopesRequest{
		Database: "postgres", OperationId: env.op, Scopes: []*mdpb.FenceScopeSpec{{Tablegroup: env.tablegroup}},
		ExpectedRoutingVersion: env.snapshot(t.Context(), t).RoutingVersion(), DrainTimeout: durationpb.New(5 * time.Second),
	})
	require.NoError(t, err)
	env.requireFenced(t)
}

func (env *unmanagedFenceEnv) requireFenced(t *testing.T) {
	t.Helper()
	fences := env.fences(t.Context(), t)
	require.Len(t, fences, 1)
	require.Equal(t, shardingcatalogpb.FenceState_FENCE_STATE_FENCED, fences[0].State())
}

func (env *unmanagedFenceEnv) unfence(t *testing.T) {
	t.Helper()
	_, err := env.catalog.Manager.UnfenceScopes(t.Context(), &mdpb.UnfenceScopesRequest{
		Database: "postgres", OperationId: env.op, ExpectedRoutingVersion: env.snapshot(t.Context(), t).RoutingVersion(),
		Scopes: []*mdpb.FenceScopeSpec{{Tablegroup: env.tablegroup}},
	})
	require.NoError(t, err)
	require.Empty(t, env.fences(t.Context(), t))
}

// acks returns the poolers that acknowledged the operation's fences.
func (env *unmanagedFenceEnv) acks(t *testing.T) []string {
	t.Helper()
	admin := env.s.ConnectPrimaryAdmin(t)
	defer admin.Close(context.Background())
	rows, err := admin.Query(t.Context(), `SELECT a.pooler_id FROM multigres.admission_fence_ack a
JOIN multigres.admission_fence f USING (fence_id) WHERE f.operation_id = $1::uuid`, env.op)
	require.NoError(t, err)
	poolers, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return poolers
}

// requireRefused requires a query through the unmanaged pooler to be
// refused by the fence (MTF02) for a little while: a pooler that has not read
// the fence would let one through.
func (env *unmanagedFenceEnv) requireRefused(t *testing.T, msg string) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		_, err := env.client.Pooler.ExecuteQuery(ctx, "SELECT 1", 1)
		cancel()
		require.Error(t, err, msg)
		require.ErrorContains(t, err, mterrors.MTF02.Format, "%s: refused for another reason", msg)
	}
}

// requireRoutingPrimary requires the unmanaged pooler's topology record to
// keep it its shard's routing primary.
func (env *unmanagedFenceEnv) requireRoutingPrimary(t *testing.T) {
	t.Helper()
	id := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: env.s.CellName, Name: env.name}
	rec, err := env.s.TopoServer.GetMultipooler(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY, rec.GetRoutingState().GetRole())
}

// A foreign tablegroup is fenced like any other: its unmanaged pooler is
// refreshed, drains and acknowledges, and the fence is FENCED. The fence
// outlives a restart of the pooler, which comes up refusing work and needs
// no new ack, and an outage of the external database, through which the
// pooler stays routing primary. An unfence reopens it once the database is
// back.
func TestUnmanagedPoolerFenceScopes(t *testing.T) {
	if testing.Short() {
		t.Skip("requires built binaries, etcd and PostgreSQL")
	}
	env := newUnmanagedFenceEnv(t, "fencedtg", "unmanaged-fenced")

	env.fence(t)
	acks := env.acks(t)
	require.Len(t, acks, 1, "the unmanaged pooler acknowledged")
	require.Contains(t, acks[0], env.name)
	env.requireRefused(t, "a fenced unmanaged pooler admits no new work")

	// Restarted while fenced: it reads the fence before it admits anything,
	// and the fence stays FENCED on the ack it already has.
	env.pooler.stop()
	env.startPooler(t)
	require.Eventually(t, func() bool {
		_, err := env.pooler.firstHealth(t.Context())
		return err == nil
	}, 60*time.Second, 200*time.Millisecond, "the restarted pooler never answered")
	env.requireRefused(t, "a restarted pooler stays fenced")
	env.requireFenced(t)
	require.Equal(t, acks, env.acks(t), "no new ack is needed")

	// The external database goes down: the pooler stays routing primary and
	// the fence holds.
	env.ext.stop()
	time.Sleep(3 * time.Second)
	env.requireRoutingPrimary(t)
	env.requireFenced(t)
	// It no longer serves, but the fence refuses first (MTF02), so a gateway
	// waits for the fence to lift rather than buffer for a failover that an
	// external database never gets.
	env.requireRefused(t, "a fenced pooler with its database down refuses with the fence")

	env.ext.start(t)
	env.unfence(t)
	requireServesQueries(t, env.client, "the unfenced pooler never served again")
}

// A foreign tablegroup whose external database is down is fenced all the
// same: its unmanaged pooler stays routing primary, has nothing to drain,
// and acknowledges.
func TestUnmanagedPoolerFenceScopesWithItsDatabaseDown(t *testing.T) {
	if testing.Short() {
		t.Skip("requires built binaries, etcd and PostgreSQL")
	}
	env := newUnmanagedFenceEnv(t, "fenceddowntg", "unmanaged-fenced-down")

	env.ext.stop()
	require.Eventually(t, func() bool {
		h, err := env.pooler.firstHealth(t.Context())
		return err == nil && h.GetServingStatus() != clustermetadatapb.PoolerServingStatus_SERVING
	}, 60*time.Second, 200*time.Millisecond, "the pooler never noticed its database was down")
	env.requireRoutingPrimary(t)

	env.fence(t)
	require.Len(t, env.acks(t), 1, "the unmanaged pooler acknowledged with its database down")

	env.ext.start(t)
	env.unfence(t)
	requireServesQueries(t, env.client, "the pooler never served again")
}
