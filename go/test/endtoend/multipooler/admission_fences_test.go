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
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/shardingcatalog"
	mdpb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/testpoll"
)

const routingFenceOtherOp = "aaaaaaaa-0000-0000-0000-0000000000f0"

// fenceState is a fence as the test compares it: its scope by name, its
// operation, state and version.
type fenceState struct {
	tablegroup, shard string
	operationID       string
	state             shardingcatalogpb.FenceState
	version           int64
}

// fences reads the pooler's snapshot and returns its routing version and
// fences, after checking the snapshot validates as a gateway would.
func (c routingClients) fences(t *testing.T) (int64, []fenceState) {
	t.Helper()
	resp, err := c.manager.GetShardingCatalog(t.Context(), &mdpb.GetShardingCatalogRequest{})
	require.NoError(t, err)
	s, err := shardingcatalog.New(resp.GetSnapshot())
	require.NoError(t, err, "the served snapshot validates")
	var out []fenceState
	for _, f := range s.Fences() {
		fs := fenceState{tablegroup: f.TableGroup().Name(), operationID: f.OperationID(), state: f.State(), version: f.Version()}
		if f.Shard() != nil {
			fs.shard = f.Shard().Name()
		}
		out = append(out, fs)
	}
	return s.RoutingVersion(), out
}

// TestAdmissionFences_RPCs drives FenceScopes and UnfenceScopes against a
// real catalog: an import fences both sides and unfences them, with the
// snapshot showing the fences at each step; retries,
// malformed lists, all-or-nothing refusals and overlapping fences of another
// operation are checked on the way.
//
// Uses an isolated shard: it writes catalog rows.
func TestAdmissionFences_RPCs(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t, shardsetup.WithMultipoolerCount(2))
	defer cleanup()

	primary := setup.GetPrimary(t)
	pc := newRoutingClients(t, primary.Multipooler.GrpcPort)
	db := connectToPostgresViaSocket(t, getPostgresSocketPath(primary.Pgctld.PoolerDir), primary.Pgctld.PgPort)
	defer db.Close()
	ctx := t.Context()

	_, err := db.ExecContext(ctx, importFixture)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `INSERT INTO multigres.operation (operation_id, kind, state) VALUES ($1::uuid, 'reshard', 'preparing')`, routingFenceOtherOp)
	require.NoError(t, err)

	// base is the routing version the catalog starts at: 0 on a fresh
	// catalog, and higher on one that an upgrade's catalog migration
	// advanced. The versions below are counted from it.
	base, fences := pc.fences(t)
	require.Empty(t, fences)
	version := base

	t.Run("fence the source", func(t *testing.T) {
		// FENCING at base+1, then FENCED at base+2 once default's primary
		// acknowledged.
		version = pc.fence(t, routingImportOp, version, fenceSpec("default", ""))
		assert.Equal(t, base+2, version)
		// A retry with the now stale version is a no-op.
		assert.Equal(t, version, pc.fence(t, routingImportOp, 0, fenceSpec("default", "")))

		v, fences := pc.fences(t)
		assert.Equal(t, version, v)
		assert.Equal(t, []fenceState{
			{tablegroup: "default", operationID: routingImportOp, state: shardingcatalogpb.FenceState_FENCE_STATE_FENCED, version: base + 2},
		}, fences)
	})

	t.Run("refused fences", func(t *testing.T) {
		// Another unfinished operation cannot fence a scope that overlaps
		// the import's whole-tablegroup fence, and one such scope refuses
		// the whole list: srctg is not fenced either.
		_, err := pc.manager.FenceScopes(ctx, &mdpb.FenceScopesRequest{
			Database: routingE2EDatabase, OperationId: routingFenceOtherOp, ExpectedRoutingVersion: version,
			Scopes: []*mdpb.FenceScopeSpec{fenceSpec("srctg", "0-inf"), fenceSpec("default", "0-inf")},
		})
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Contains(t, err.Error(), `tablegroup "default" is fenced by operation `+routingImportOp)

		_, err = pc.manager.FenceScopes(ctx, &mdpb.FenceScopesRequest{
			Database: routingE2EDatabase, OperationId: routingImportOp, ExpectedRoutingVersion: version - 1,
			Scopes: []*mdpb.FenceScopeSpec{fenceSpec("srctg", "")},
		})
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Contains(t, err.Error(), fmt.Sprintf("routing version is %d, expected %d", base+2, base+1))

		// Two scopes of one list that overlap each other are malformed.
		_, err = pc.manager.FenceScopes(ctx, &mdpb.FenceScopesRequest{
			Database: routingE2EDatabase, OperationId: routingImportOp, ExpectedRoutingVersion: version,
			Scopes: []*mdpb.FenceScopeSpec{fenceSpec("srctg", ""), fenceSpec("srctg", "0-inf")},
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "overlapping list: %v", err)

		v, fences := pc.fences(t)
		assert.Equal(t, version, v, "a refused fence changes nothing")
		assert.Len(t, fences, 1)
	})

	t.Run("fence the target", func(t *testing.T) {
		version = pc.fence(t, routingImportOp, version, fenceSpec("srctg", "0-inf"))
		assert.Equal(t, base+4, version)

		_, fences := pc.fences(t)
		assert.Equal(t, []fenceState{
			{tablegroup: "default", operationID: routingImportOp, state: shardingcatalogpb.FenceState_FENCE_STATE_FENCED, version: base + 2},
			{tablegroup: "srctg", shard: "0-inf", operationID: routingImportOp, state: shardingcatalogpb.FenceState_FENCE_STATE_FENCED, version: base + 4},
		}, fences)
	})

	t.Run("unfence a side and fence it again", func(t *testing.T) {
		version = pc.unfence(t, routingImportOp, version, fenceSpec("srctg", "0-inf"))
		_, fences := pc.fences(t)
		require.Len(t, fences, 1, "lifting a fence deletes its row")
		assert.Equal(t, "default", fences[0].tablegroup)

		// Fencing again writes a new row at a new version.
		version = pc.fence(t, routingImportOp, version, fenceSpec("srctg", "0-inf"))
		_, fences = pc.fences(t)
		require.Len(t, fences, 2)
		assert.Equal(t, fenceState{
			tablegroup: "srctg", shard: "0-inf", operationID: routingImportOp, state: shardingcatalogpb.FenceState_FENCE_STATE_FENCED, version: version,
		}, fences[1])

		// A delayed unfence, based on a version from before the fence was
		// raised again, does not lift it.
		_, err := pc.manager.UnfenceScopes(ctx, &mdpb.UnfenceScopesRequest{
			Database: routingE2EDatabase, OperationId: routingImportOp, ExpectedRoutingVersion: version - 1,
			Scopes: []*mdpb.FenceScopeSpec{fenceSpec("srctg", "0-inf")},
		})
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Contains(t, err.Error(), `the fence on shard "0-inf" of tablegroup "srctg" was set at routing version`)
	})

	t.Run("unfence both sides", func(t *testing.T) {
		// Both sides are lifted in one call, at one version.
		fenced := version
		both := []*mdpb.FenceScopeSpec{fenceSpec("default", ""), fenceSpec("srctg", "0-inf")}
		version = pc.unfence(t, routingImportOp, fenced, both...)
		assert.Equal(t, fenced+1, version)
		// Unfencing again, or a scope never fenced, is a no-op.
		assert.Equal(t, version, pc.unfence(t, routingImportOp, 0, both...))
		assert.Equal(t, version, pc.unfence(t, routingImportOp, 0, fenceSpec("srctg", "")))

		v, fences := pc.fences(t)
		assert.Equal(t, version, v)
		assert.Empty(t, fences, "lifting a fence deletes its row")
	})

	t.Run("another operation may fence once the import's fences are lifted", func(t *testing.T) {
		version = pc.fence(t, routingFenceOtherOp, version, fenceSpec("default", "0-inf"))
		_, fences := pc.fences(t)
		assert.Equal(t, []fenceState{
			{tablegroup: "default", shard: "0-inf", operationID: routingFenceOtherOp, state: shardingcatalogpb.FenceState_FENCE_STATE_FENCED, version: version},
		}, fences)
	})

	t.Run("dropping a tablegroup waits for its fences to lift, then deletes it", func(t *testing.T) {
		// srctg has no poolers and no provisioner claim, so once it is
		// dropping the tablegroup loop deletes it, unless a fence still
		// holds it.
		fencedAt := pc.fence(t, routingFenceOtherOp, pc.routingVersion(t), fenceSpec("srctg", "0-inf"))
		_, err := db.ExecContext(ctx, `UPDATE multigres.tablegroup SET state = 'dropping' WHERE name = 'srctg'`)
		require.NoError(t, err)
		tablegroupGone := func() bool {
			var n int
			require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*) FROM multigres.tablegroup WHERE name = 'srctg'`).Scan(&n))
			return n == 0
		}
		// The loop passes every few seconds; give it a few passes.
		testpoll.Never(t, tablegroupGone, 10*time.Second, 500*time.Millisecond, "a fence keeps the tablegroup")

		pc.unfence(t, routingFenceOtherOp, fencedAt, fenceSpec("srctg", "0-inf"))
		require.Eventually(t, tablegroupGone, utils.ScaleTimeout(30*time.Second), 500*time.Millisecond, "the drop never completed")
		var left int
		require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*) FROM multigres.admission_fence f
			WHERE NOT EXISTS (SELECT 1 FROM multigres.tablegroup t WHERE t.tablegroup_id = f.tablegroup_id)`).Scan(&left))
		assert.Zero(t, left)
		_, fences := pc.fences(t)
		assert.Equal(t, []fenceState{
			{tablegroup: "default", shard: "0-inf", operationID: routingFenceOtherOp, state: shardingcatalogpb.FenceState_FENCE_STATE_FENCED, version: version},
		}, fences, "the fence on default is untouched")
	})
}

// TestAdmissionFences_WritersSerialize races two catalog writers on the
// routing version against a real catalog: two operations raise fences on
// disjoint scopes, both based on the same routing version. catalogStore.write
// takes the catalog_state row lock first, so they run one after the other:
// exactly one commits, and the other then finds the version it advanced and
// fails, writing nothing.
//
// Uses an isolated shard: it writes catalog rows.
func TestAdmissionFences_WritersSerialize(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t, shardsetup.WithMultipoolerCount(2))
	defer cleanup()

	primary := setup.GetPrimary(t)
	pc := newRoutingClients(t, primary.Multipooler.GrpcPort)
	db := connectToPostgresViaSocket(t, getPostgresSocketPath(primary.Pgctld.PoolerDir), primary.Pgctld.PgPort)
	defer db.Close()
	ctx := t.Context()

	// Two operations, each with a tablegroup of one shard to fence. Neither
	// tablegroup has poolers, so standInAcks acknowledges for them.
	writers := []struct{ op, tg string }{
		{"aaaaaaaa-0000-0000-0000-0000000000a1", "race_a"},
		{"aaaaaaaa-0000-0000-0000-0000000000a2", "race_b"},
	}
	for _, w := range writers {
		for _, stmt := range []string{
			`INSERT INTO multigres.operation (operation_id, kind, state) VALUES ('` + w.op + `', 'reshard', 'preparing')`,
			`INSERT INTO multigres.tablegroup (name, state) VALUES ('` + w.tg + `', 'active')`,
			`INSERT INTO multigres.shard (tablegroup_id, shard_name, state)
SELECT tablegroup_id, '0-inf', 'active' FROM multigres.tablegroup WHERE name = '` + w.tg + `'`,
		} {
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}
	base := pc.routingVersion(t)

	// Hold the catalog_state lock so both writers block on it, then let them
	// go: the first to get it commits its FENCING fence at base+1, and the
	// second then reads base+1 and must fail its expected version of base.
	lockTx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = lockTx.Rollback() }()
	_, err = lockTx.ExecContext(ctx, `SELECT 1 FROM multigres.catalog_state FOR UPDATE`)
	require.NoError(t, err)

	ackCtx, stopAcks := context.WithCancel(ctx)
	defer stopAcks()
	var wg sync.WaitGroup
	errs := make([]error, len(writers))
	for i, w := range writers {
		go pc.standInAcks(ackCtx, w.op)
		wg.Go(func() {
			_, errs[i] = pc.manager.FenceScopes(ctx, &mdpb.FenceScopesRequest{
				Database: routingE2EDatabase, OperationId: w.op, ExpectedRoutingVersion: base,
				Scopes: []*mdpb.FenceScopeSpec{fenceSpec(w.tg, "")},
			})
		})
	}
	waitForCatalogStateWaiters(t, db, 2)
	require.NoError(t, lockTx.Rollback())
	wg.Wait()

	var winner string
	for i, err := range errs {
		if err == nil {
			require.Empty(t, winner, "exactly one writer commits: %v", errs)
			winner = writers[i].tg
			continue
		}
		assert.Equal(t, codes.FailedPrecondition, status.Code(err), "error: %v", err)
		assert.Contains(t, err.Error(), fmt.Sprintf("routing version is %d, expected %d", base+1, base))
	}
	require.NotEmpty(t, winner, "exactly one writer commits: %v", errs)

	v, fences := pc.fences(t)
	assert.Equal(t, base+2, v, "the winner's FENCING and FENCED writes; the loser wrote nothing")
	require.Len(t, fences, 1)
	assert.Equal(t, winner, fences[0].tablegroup)
	assert.Equal(t, shardingcatalogpb.FenceState_FENCE_STATE_FENCED, fences[0].state)
}

// waitForCatalogStateWaiters waits until n sessions are blocked taking the
// catalog_state row lock of a catalog write.
func waitForCatalogStateWaiters(t *testing.T, db *sql.DB, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting int
		err := db.QueryRow(`SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query LIKE '%FROM multigres.catalog_state FOR UPDATE%'`).Scan(&waiting)
		return err == nil && waiting >= n
	}, 10*time.Second, 50*time.Millisecond, "both writers should wait for the catalog_state lock")
}
