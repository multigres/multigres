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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	querypb "github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

const epochDB = "db1"

func runSelectOn(ctx context.Context, t *testing.T, e *Executor, conn *server.Conn) (*handler.ExecuteResult, error) {
	t.Helper()
	return e.StreamExecute(ctx, conn, handler.NewMultigatewayConnectionState(), "SELECT 1", parseOne(t, "SELECT 1"), noopCallback)
}

// Every pooler call of a plan carries the plan_epoch of the database's
// installed snapshot, on the simple and the extended protocol, cacheable or
// not.
func TestPlanEpoch_SentOnEveryCallOfAPlan(t *testing.T) {
	exec := newFencedExec()
	snapshots := newFakeCatalog(false)
	snapshots.setPlanEpoch(epochDB, 5)
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)
	conn := testConnWithDB(epochDB)
	state := handler.NewMultigatewayConnectionState()

	_, err := runSelectOn(t.Context(), t, e, conn)
	require.NoError(t, err)
	_, err = runSelectOn(t.Context(), t, e, conn) // a cache hit
	require.NoError(t, err)
	_, err = e.StreamExecute(t.Context(), conn, state, "CREATE TABLE t (a int)", parseOne(t, "CREATE TABLE t (a int)"), noopCallback)
	require.NoError(t, err)
	_, err = e.PortalStreamExecute(t.Context(), conn, state, makePortalInfo(t, "SELECT * FROM users WHERE id = $1"), 0, false, noopCallback)
	require.NoError(t, err)
	_, err = e.PortalStreamExecute(t.Context(), conn, state, makePortalInfo(t, "CREATE TABLE t (a int)"), 0, false, noopCallback)
	require.NoError(t, err)

	assert.Equal(t, []int64{5, 5, 5, 5, 5}, exec.sentPlanEpochs())
}

// With no catalog at all (minigres), a plan records plan_epoch 0, which
// claims nothing.
func TestPlanEpoch_NothingSentWithoutACatalog(t *testing.T) {
	exec := newFencedExec()
	e := newFenceTestExecutor(t, exec, nil, 0)
	_, err := runSelectOn(t.Context(), t, e, testConnWithDB(epochDB))
	require.NoError(t, err)
	assert.Equal(t, []int64{0}, exec.sentPlanEpochs())
}

// A gateway with a catalog runs no statement of a database before it has the
// database's first snapshot: the statement waits for it, and is refused with
// MTF04 when the wait window ends first.
func TestPlanEpoch_WaitsForTheFirstSnapshot(t *testing.T) {
	t.Run("refused when it does not arrive", func(t *testing.T) {
		exec := newFencedExec()
		catalog := newFakeCatalog(false)
		catalog.setPlanEpoch("other", 5)
		e := newFenceTestExecutor(t, exec, catalog, 50*time.Millisecond)
		_, err := runSelectOn(t.Context(), t, e, testConnWithDB(epochDB))
		require.True(t, mterrors.IsErrorCode(err, mterrors.MTF04.ID), "%v", err)
		assert.Zero(t, exec.calls(), "nothing reaches a pooler")
		assert.Equal(t, []int64{1}, catalog.planEpochWaits(), "it waited for the first snapshot")
	})

	t.Run("refused at once without a window", func(t *testing.T) {
		exec := newFencedExec()
		catalog := newFakeCatalog(false)
		e := newFenceTestExecutor(t, exec, catalog, 0)
		_, err := runSelectOn(t.Context(), t, e, testConnWithDB(epochDB))
		require.True(t, mterrors.IsErrorCode(err, mterrors.MTF04.ID), "%v", err)
		assert.Empty(t, catalog.planEpochWaits())
	})

	t.Run("runs once it arrives", func(t *testing.T) {
		exec := newFencedExec()
		catalog := newFakeCatalog(false)
		e := newFenceTestExecutor(t, exec, catalog, 10*time.Second)
		done := make(chan error, 1)
		go func() {
			_, err := runSelectOn(t.Context(), t, e, testConnWithDB(epochDB))
			done <- err
		}()
		require.Eventually(t, func() bool { return len(catalog.planEpochWaits()) == 1 }, 5*time.Second, time.Millisecond)
		assert.Zero(t, exec.calls())
		catalog.setPlanEpoch(epochDB, 3)
		require.NoError(t, <-done)
		assert.Equal(t, []int64{3}, exec.sentPlanEpochs())
	})

	t.Run("the statement's context ends the wait", func(t *testing.T) {
		catalog := newFakeCatalog(false)
		e := newFenceTestExecutor(t, newFencedExec(), catalog, 10*time.Second)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()
		_, err := runSelectOn(ctx, t, e, testConnWithDB(epochDB))
		require.Error(t, err)
		assert.False(t, mterrors.IsErrorCode(err, mterrors.MTF04.ID), "%v", err)
	})
}

// A plan_epoch change in any database invalidates the whole plan cache.
func TestPlanEpoch_ABumpInvalidatesThePlanCache(t *testing.T) {
	snapshots := newFakeCatalog(false)
	snapshots.setPlanEpoch("a", 1)
	snapshots.setPlanEpoch("b", 1)
	e := newFenceTestExecutor(t, newFencedExec(), snapshots, 10*time.Second)
	connA, connB := testConnWithDB("a"), testConnWithDB("b")

	for _, conn := range []*server.Conn{connA, connB} {
		res, err := runSelectOn(t.Context(), t, e, conn)
		require.NoError(t, err)
		require.False(t, res.CacheHit)
		require.Eventually(t, func() bool {
			res, err := runSelectOn(t.Context(), t, e, conn)
			return err == nil && res.CacheHit
		}, 5*time.Second, 10*time.Millisecond, "the plan is cached")
	}

	snapshots.setPlanEpoch("a", 2)
	res, err := runSelectOn(t.Context(), t, e, connA)
	require.NoError(t, err)
	assert.False(t, res.CacheHit, "a's plan from plan_epoch 1 is a miss at 2")
	res, err = runSelectOn(t.Context(), t, e, connB)
	require.NoError(t, err)
	assert.False(t, res.CacheHit, "b's plan goes too")

	require.Eventually(t, func() bool {
		res, err := runSelectOn(t.Context(), t, e, connA)
		return err == nil && res.CacheHit
	}, 5*time.Second, 10*time.Millisecond, "a's re-plan is cached under plan_epoch 2")
}

// A plan records the plan_epoch read before planning. When it changes while
// the statement is planned, the plan is not served from the cache as fresh,
// and its calls carry the older plan_epoch, for the pooler to refuse.
func TestPlanEpoch_ABumpDuringPlanningIsNotCachedAsFresh(t *testing.T) {
	exec := newFencedExec()
	snapshots := newFakeCatalog(false)
	snapshots.setPlanEpoch(epochDB, 1)
	bumped := false
	snapshots.afterDatabase = func() {
		if !bumped {
			bumped = true
			snapshots.setPlanEpoch(epochDB, 2)
		}
	}
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)
	conn := testConnWithDB(epochDB)

	res, err := runSelectOn(t.Context(), t, e, conn)
	require.NoError(t, err)
	require.False(t, res.CacheHit)
	time.Sleep(50 * time.Millisecond) // let the cache admit the write

	res, err = runSelectOn(t.Context(), t, e, conn)
	require.NoError(t, err)
	assert.False(t, res.CacheHit, "the plan stamped with plan_epoch 1 is a miss at 2")
	assert.Equal(t, []int64{1, 2}, exec.sentPlanEpochs())
}

// A prepared statement planned before a plan_epoch change is planned again
// when it executes: the gateway keeps no plan on the session, and resolves a
// portal's plan through the cache on every Execute.
func TestPlanEpoch_APreparedStatementIsReplannedAfterABump(t *testing.T) {
	exec := newFencedExec()
	snapshots := newFakeCatalog(false)
	snapshots.setPlanEpoch(epochDB, 1)
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)
	conn := testConnWithDB(epochDB)
	portal := makePortalInfo(t, "SELECT * FROM users WHERE id = $1")

	plan, _, _, _, err := e.resolvePortalPlan(t.Context(), portal, conn, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), plan.ExecInfo.PlanEpoch)
	require.Eventually(t, func() bool {
		_, hit, _, _, err := e.resolvePortalPlan(t.Context(), portal, conn, nil)
		return err == nil && hit
	}, 5*time.Second, 10*time.Millisecond, "the plan is cached")

	snapshots.setPlanEpoch(epochDB, 2)
	plan, hit, _, _, err := e.resolvePortalPlan(t.Context(), portal, conn, nil)
	require.NoError(t, err)
	assert.False(t, hit)
	assert.Equal(t, int64(2), plan.ExecInfo.PlanEpoch)

	res, err := e.PortalStreamExecute(t.Context(), conn, handler.NewMultigatewayConnectionState(), portal, 0, false, noopCallback)
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, []int64{2}, exec.sentPlanEpochs())
}

// A statement refused with MTF03 waits until the installed snapshot is past
// the plan_epoch it claimed, then is planned again, not served from the cache,
// and runs with the new plan_epoch. A snapshot that catches up only part of
// the way to the pooler's is refused again, and the next wait is for one past
// it.
func TestPlanEpoch_MTF03IsRetriedOnceTheSnapshotCatchesUp(t *testing.T) {
	exec := newFencedExec(mterrors.MTF03.New(7), mterrors.MTF03.New(7))
	snapshots := newFakeCatalog(false)
	snapshots.setPlanEpoch(epochDB, 5)
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)
	conn := testConnWithDB(epochDB)

	done := make(chan *handler.ExecuteResult, 1)
	errc := make(chan error, 1)
	go func() {
		res, err := runSelectOn(t.Context(), t, e, conn)
		done <- res
		errc <- err
	}()

	require.Eventually(t, func() bool { return len(snapshots.planEpochWaits()) == 1 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, []int64{6}, snapshots.planEpochWaits(), "waits for a plan_epoch past the claimed one")
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, 1, exec.calls(), "not retried while the snapshot is at the claimed plan_epoch")

	snapshots.setPlanEpoch(epochDB, 6)
	require.Eventually(t, func() bool { return len(snapshots.planEpochWaits()) == 2 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, []int64{6, 7}, snapshots.planEpochWaits(), "refused again at 6, waits past it")
	assert.Equal(t, 2, exec.calls())

	snapshots.setPlanEpoch(epochDB, 7)
	res := <-done
	require.NoError(t, <-errc)
	assert.False(t, res.CacheHit, "the retry is planned again")
	assert.Equal(t, []int64{5, 6, 7}, exec.sentPlanEpochs())
	assert.Zero(t, snapshots.waits(), "no fence wait")
}

// MTF03 and MTF02 share one wait window: a statement refused as fenced and
// then as stale waits under the same deadline, and when it runs out the
// client gets the last refusal.
func TestPlanEpoch_SharesTheWindowWithMTF02(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New(), mterrors.MTF03.New(9))
	snapshots := newFakeCatalog(true)
	snapshots.setPlanEpoch(epochDB, 5)
	exec.onCall = func(i int) {
		if i == 0 {
			snapshots.lift()
		}
	}
	e := newFenceTestExecutor(t, exec, snapshots, 200*time.Millisecond)

	start := time.Now()
	_, err := runSelectOn(t.Context(), t, e, testConnWithDB(epochDB))
	elapsed := time.Since(start)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF03.ID), "got %v", err)
	assert.Equal(t, 2, exec.calls())
	assert.Equal(t, 1, snapshots.waits())
	assert.Equal(t, []int64{6}, snapshots.planEpochWaits(), "past the claimed plan_epoch 5")
	deadlines := snapshots.waitDeadlines()
	require.Len(t, deadlines, 2)
	assert.Equal(t, deadlines[0], deadlines[1], "one window for both waits")
	assert.Less(t, elapsed, 2*time.Second)
}

// When the window runs out before the snapshot is past the claimed plan_epoch,
// the client gets the pooler's MTF03 as it was.
func TestPlanEpoch_MTF03ReachesTheClientWhenTheWindowRunsOut(t *testing.T) {
	exec := newFencedExec(mterrors.MTF03.New(9))
	snapshots := newFakeCatalog(false)
	snapshots.setPlanEpoch(epochDB, 5)
	e := newFenceTestExecutor(t, exec, snapshots, 50*time.Millisecond)

	_, err := runSelectOn(t.Context(), t, e, testConnWithDB(epochDB))
	require.True(t, mterrors.IsErrorCode(err, mterrors.MTF03.ID), "got %v", err)
	assert.ErrorContains(t, err, mterrors.MTF03.New(9).Message)
	assert.Equal(t, 1, exec.calls())
}

// A statement in a transaction that already reached a pooler is not run
// again after MTF03 either: the client gets it.
func TestPlanEpoch_MTF03NotRetriedInATransactionThatReachedAPooler(t *testing.T) {
	exec := newFencedExec(mterrors.MTF03.New(9))
	snapshots := newFakeCatalog(false)
	snapshots.setPlanEpoch(epochDB, 9)
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)
	conn := testConnWithDB(epochDB)
	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	state := handler.NewMultigatewayConnectionState()
	state.SetReservedConnection(&querypb.Target{ShardRef: &clustermetadatapb.ShardRef{TableGroup: "other", Shard: "0-inf"}},
		&querypb.ReservedState{ReservedConnectionId: 7})

	_, err := e.StreamExecute(t.Context(), conn, state, "SELECT 1", parseOne(t, "SELECT 1"), noopCallback)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF03.ID), "got %v", err)
	assert.Equal(t, 1, exec.calls())
	assert.Empty(t, snapshots.planEpochWaits())
}
