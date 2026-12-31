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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	querypb "github.com/multigres/multigres/go/pb/query"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
	"github.com/multigres/multigres/go/services/multigateway/schemacache"
)

// fencedExec fails the i-th Route execution with errs[i] (nil or past the end
// succeeds). When streamFirst is set, a failing execution streams a result to
// the callback before it fails, as an earlier Route of a plan would have.
type fencedExec struct {
	*mockExec

	mu          sync.Mutex
	errs        []error
	executions  int
	streamFirst bool
	// onCall, when set, runs at the start of the i-th execution.
	onCall func(i int)
	// onReturn, when set, runs when an execution returns.
	onReturn func()
	// planEpochs records, per execution, the plan_epoch its PlanExecInfo
	// carried for the pooler's target (0 for none).
	planEpochs []int64
}

func newFencedExec(errs ...error) *fencedExec {
	return &fencedExec{mockExec: &mockExec{}, errs: errs}
}

func (f *fencedExec) run(ctx context.Context, planEpoch int64, callback func(context.Context, *sqltypes.Result) error) error {
	f.mu.Lock()
	i := f.executions
	f.executions++
	f.planEpochs = append(f.planEpochs, planEpoch)
	var err error
	if i < len(f.errs) {
		err = f.errs[i]
	}
	onCall, onReturn, streamFirst := f.onCall, f.onReturn, f.streamFirst
	f.mu.Unlock()
	if onReturn != nil {
		defer onReturn()
	}
	if onCall != nil {
		onCall(i)
	}
	if err != nil {
		if streamFirst {
			if cbErr := callback(ctx, &sqltypes.Result{}); cbErr != nil {
				return cbErr
			}
		}
		return err
	}
	return callback(ctx, &sqltypes.Result{})
}

// sentPlanEpochs returns the plan_epoch each execution carried, 0 for none.
func (f *fencedExec) sentPlanEpochs() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.planEpochs...)
}

func (f *fencedExec) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.executions
}

func (f *fencedExec) StreamExecute(
	ctx context.Context, _ *server.Conn, _, _ string, _ string,
	_ *querypb.PreparedStatement,
	_ *handler.MultigatewayConnectionState,
	info engine.PlanExecInfo,
	_ bool,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	return f.run(ctx, info.PlanEpoch, callback)
}

func (f *fencedExec) PortalStreamExecute(
	ctx context.Context, _, _ string, _ *server.Conn,
	_ *handler.MultigatewayConnectionState,
	_ *preparedstatement.PortalInfo, _ int32, _ bool,
	info engine.PlanExecInfo,
	_ bool,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	return f.run(ctx, info.PlanEpoch, callback)
}

// fakeCatalog is a Catalog over whether the installed snapshot
// fences the target, and over each database's installed plan_epoch.
type fakeCatalog struct {
	mu      sync.Mutex
	fenced  bool
	changed chan struct{}
	targets []string

	// planEpochs is each database's installed plan_epoch; a database
	// missing from it has no snapshot.
	planEpochs map[string]int64
	// catalogs is, for each database setCatalog was called for, what its
	// snapshots hold besides the default tablegroup (id 1, shard id 1).
	catalogs map[string]*shardingcatalogpb.Snapshot
	// epochWaits records the plan_epoch of each WaitForPlanEpoch call.
	epochWaits []int64
	// plannedEpochs records the plannedEpoch of each WaitForUnfenced call.
	plannedEpochs []int64
	// deadlines records the deadline of every wait's context.
	deadlines []time.Time
	// afterDatabase, when set, runs after each Database read.
	afterDatabase func()
	// onPlanEpochChange is the hook OnPlanEpochChange registered, which
	// setPlanEpoch calls when it changes a database's plan_epoch, or installs
	// its first, after it is installed and before waiters wake, as the schema
	// catalog cache calls it.
	onPlanEpochChange func()
}

// newFakeCatalog returns a catalog that has loaded a snapshot, at plan_epoch
// 1, of the database of testConn (the empty name), and of no other.
func newFakeCatalog(fenced bool) *fakeCatalog {
	return &fakeCatalog{fenced: fenced, changed: make(chan struct{}), planEpochs: map[string]int64{"": 1}}
}

// setPlanEpoch installs a snapshot of database with plan_epoch epoch.
func (r *fakeCatalog) setPlanEpoch(database string, epoch int64) {
	r.mu.Lock()
	prev, seen := r.planEpochs[database]
	r.planEpochs[database] = epoch
	onChange := r.onPlanEpochChange
	r.mu.Unlock()
	if onChange != nil && (!seen || prev != epoch) {
		onChange()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	close(r.changed)
	r.changed = make(chan struct{})
}

// setCatalog sets what database's snapshots hold besides the default
// tablegroup, and installs one at plan_epoch epoch.
func (r *fakeCatalog) setCatalog(database string, epoch int64, pb *shardingcatalogpb.Snapshot) {
	r.mu.Lock()
	if r.catalogs == nil {
		r.catalogs = map[string]*shardingcatalogpb.Snapshot{}
	}
	r.catalogs[database] = pb
	r.mu.Unlock()
	r.setPlanEpoch(database, epoch)
}

func (r *fakeCatalog) OnPlanEpochChange(f func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onPlanEpochChange = f
}

func (r *fakeCatalog) Database(name string) (*schemacache.DatabaseSchema, error) {
	r.mu.Lock()
	epoch, ok := r.planEpochs[name]
	pb := proto.CloneOf(r.catalogs[name])
	after := r.afterDatabase
	r.mu.Unlock()
	if after != nil {
		after()
	}
	if !ok {
		return nil, mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "the sharding catalog of database %q is not loaded yet", name)
	}
	if pb == nil {
		pb = &shardingcatalogpb.Snapshot{}
	}
	pb.PlanEpoch = epoch
	pb.Tablegroups = append(pb.Tablegroups, &shardingcatalogpb.TableGroup{
		TablegroupId: 1, Name: "default", State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE,
	})
	pb.Shards = append(pb.Shards, &shardingcatalogpb.Shard{
		ShardId: 1, TablegroupId: 1, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE,
	})
	snap, err := shardingcatalog.New(pb)
	if err != nil {
		return nil, err
	}
	return schemacache.NewDatabaseSchema(name, snap, 0)
}

func (r *fakeCatalog) WaitForPlanEpoch(ctx context.Context, database string, planEpoch int64) error {
	r.mu.Lock()
	r.epochWaits = append(r.epochWaits, planEpoch)
	deadline, _ := ctx.Deadline()
	r.deadlines = append(r.deadlines, deadline)
	r.mu.Unlock()
	for {
		r.mu.Lock()
		epoch, ok := r.planEpochs[database]
		changed := r.changed
		r.mu.Unlock()
		if ok && epoch >= planEpoch {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (r *fakeCatalog) planEpochWaits() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64(nil), r.epochWaits...)
}

func (r *fakeCatalog) waitDeadlines() []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]time.Time(nil), r.deadlines...)
}

// lift installs a snapshot that no longer fences the target.
func (r *fakeCatalog) lift() { r.set(false) }

// fence installs a snapshot that fences the target.
func (r *fakeCatalog) fence() { r.set(true) }

func (r *fakeCatalog) set(fenced bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fenced = fenced
	close(r.changed)
	r.changed = make(chan struct{})
}

// WaitForUnfenced waits as the sharding catalog cache does: for a snapshot
// that does not fence the target, or, when plannedEpoch is not 0, for one of
// the database with a plan_epoch past it.
func (r *fakeCatalog) WaitForUnfenced(ctx context.Context, database, tableGroup, shard string, plannedEpoch int64) error {
	r.mu.Lock()
	r.targets = append(r.targets, tableGroup+"/"+shard)
	r.plannedEpochs = append(r.plannedEpochs, plannedEpoch)
	deadline, _ := ctx.Deadline()
	r.deadlines = append(r.deadlines, deadline)
	r.mu.Unlock()
	for {
		r.mu.Lock()
		fenced, changed := r.fenced, r.changed
		epoch := r.planEpochs[database]
		r.mu.Unlock()
		if !fenced || (plannedEpoch != 0 && epoch > plannedEpoch) {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (r *fakeCatalog) waitTargets() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.targets...)
}

// waitedFrom returns the plannedEpoch of each WaitForUnfenced call.
func (r *fakeCatalog) waitedFrom() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64(nil), r.plannedEpochs...)
}

// waits counts the waits the statement made.
func (r *fakeCatalog) waits() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.targets)
}

func newFenceTestExecutor(t *testing.T, exec *fencedExec, catalog Catalog, window time.Duration) *Executor {
	t.Helper()
	e := newTestExecutor(exec.mockExec)
	e.exec = exec
	t.Cleanup(e.planCache.Close)
	if catalog != nil {
		e.SetCatalog(catalog, window)
	}
	return e
}

func runSelect(ctx context.Context, t *testing.T, e *Executor, conn *server.Conn, callback func(context.Context, *sqltypes.Result) error) error {
	_, err := e.StreamExecute(ctx, conn, handler.NewMultigatewayConnectionState(), "SELECT 1", parseOne(t, "SELECT 1"), callback)
	return err
}

// The statement runs again only once the snapshot no longer fences the
// target, and at once then.
func TestFence_RunsAgainOnceTheFenceLifts(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	snapshots := newFakeCatalog(true)
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)

	done := make(chan error, 1)
	go func() { done <- runSelect(t.Context(), t, e, testConn(), noopCallback) }()

	require.Eventually(t, func() bool { return snapshots.waits() == 1 }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, 1, exec.calls(), "no retry while the snapshot fences the target")

	snapshots.lift()
	require.NoError(t, <-done)
	assert.Equal(t, 2, exec.calls())
}

// A pooler can refuse a statement whose snapshot already shows the target
// unfenced: one that has not read its fences since it started, or that has
// not been refreshed since the unfence. The statement runs again with a
// growing backoff until the pooler catches up, without waiting for any newer
// routing version.
func TestFence_RetriesAPoolerBehindTheSnapshotWithBackoff(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New(), mterrors.MTF02.New(), mterrors.MTF02.New())
	snapshots := newFakeCatalog(false)
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)

	start := time.Now()
	require.NoError(t, runSelect(t.Context(), t, e, testConn(), noopCallback))
	assert.Equal(t, 4, exec.calls())
	// The first retry runs at once, the next two after 10ms and 20ms.
	assert.GreaterOrEqual(t, time.Since(start), fenceRetryBaseDelay*3)
	assert.Equal(t, 3, snapshots.waits(), "each retry checks the snapshot first")
}

// A pooler that stays behind is retried until the window runs out; the
// statement then fails with the MTF02, and the backoff keeps the retries few.
func TestFence_APoolerBehindTheSnapshotStopsAtTheWindow(t *testing.T) {
	errs := make([]error, 100)
	for i := range errs {
		errs[i] = mterrors.MTF02.New()
	}
	exec := newFencedExec(errs...)
	e := newFenceTestExecutor(t, exec, newFakeCatalog(false), 300*time.Millisecond)

	err := runSelect(t.Context(), t, e, testConn(), noopCallback)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "got %v", err)
	// 0 + 10 + 20 + 40 + 80 + 160ms fits in 300ms; the next waits 250ms.
	assert.LessOrEqual(t, exec.calls(), 8)
	assert.GreaterOrEqual(t, exec.calls(), 5)
}

// With a window that is not positive, a statement is retried once, and only
// when the snapshot already shows its fence lifted.
func TestFence_NoWindowRetriesOnceIfAlreadyLifted(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New(), mterrors.MTF02.New())
	e := newFenceTestExecutor(t, exec, newFakeCatalog(false), 0)
	err := runSelect(t.Context(), t, e, testConn(), noopCallback)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "got %v", err)
	assert.Equal(t, 2, exec.calls())

	exec = newFencedExec(mterrors.MTF02.New())
	e = newFenceTestExecutor(t, exec, newFakeCatalog(true), 0)
	err = runSelect(t.Context(), t, e, testConn(), noopCallback)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "got %v", err)
	assert.Equal(t, 1, exec.calls(), "not retried while fenced")
}

// The portal path retries the same way.
func TestFence_PortalRunsAgain(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	snapshots := newFakeCatalog(true)
	exec.onCall = func(int) { snapshots.lift() }
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)

	res, err := e.PortalStreamExecute(t.Context(), testConn(), handler.NewMultigatewayConnectionState(),
		makePortalInfo(t, "SELECT * FROM users WHERE id = $1"), 0, false, noopCallback)
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, 2, exec.calls())
	assert.Equal(t, 1, snapshots.waits())
}

// The statement waits on the fence of the target that refused it, and runs
// again only on a snapshot that lifts it: a gateway behind the fence first
// learns of it from a newer snapshot that still fences the target, and that
// one is not worth a retry.
func TestFence_WaitsForTheRefusingTargetsFenceToLift(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	snapshots := newFakeCatalog(false)
	exec.onCall = func(i int) {
		if i == 0 {
			snapshots.fence() // the gateway learns of the fence from the refusal's fetch
		}
	}
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)

	done := make(chan error, 1)
	go func() { done <- runSelect(t.Context(), t, e, testConn(), noopCallback) }()
	require.Eventually(t, func() bool { return snapshots.waits() == 1 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, []string{DefaultTableGroup + "/" + constants.DefaultShard}, snapshots.waitTargets(), "waits on the target that refused it")

	snapshots.fence() // a newer snapshot that still fences it
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, 1, exec.calls(), "not run again while the snapshot still fences the target")

	snapshots.lift()
	require.NoError(t, <-done)
	assert.Equal(t, 2, exec.calls())
}

// newFencedRoutedExecutor is newRoutedExecutor with legacy fenced: the
// snapshot fences it and its primary refuses every call. public.orders is in
// legacy, at plan_epoch 5.
func newFencedRoutedExecutor(t *testing.T, window time.Duration) (*Executor, *routedExec, *fakeCatalog) {
	t.Helper()
	e, exec, snapshots := newRoutedExecutor(t)
	e.fenceWaitWindow = window
	exec.fenced = "legacy"
	snapshots.fence()
	return e, exec, snapshots
}

func runOrdersSelect(ctx context.Context, t *testing.T, e *Executor) error {
	const sql = "SELECT * FROM orders WHERE id = 1"
	_, err := e.StreamExecute(ctx, testConnWithDB(routedDB), handler.NewMultigatewayConnectionState(), sql, parseOne(t, sql), noopCallback)
	return err
}

// A snapshot with a plan_epoch past the one the statement was planned under
// ends the wait while the target stays fenced: the shard an operation moved
// the rows away from stays fenced, and the statement, planned again on the
// snapshot that moved them, is served by the target they moved to.
func TestFence_RunsAgainOnANewerPlanEpochWhileTheTargetStaysFenced(t *testing.T) {
	e, exec, snapshots := newFencedRoutedExecutor(t, 10*time.Second)

	done := make(chan error, 1)
	go func() { done <- runOrdersSelect(t.Context(), t, e) }()
	require.Eventually(t, func() bool { return snapshots.waits() == 1 }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, []string{"execute legacy/0-inf@5"}, exec.sent(), "no retry on the snapshot it was planned on")

	// public.orders moves to billing; legacy stays fenced.
	snapshots.setCatalog(routedDB, 6, routedCatalog(2))
	require.NoError(t, <-done)
	assert.Equal(t, []string{"execute legacy/0-inf@5", "execute billing/0-inf@6"}, exec.take())
	assert.Equal(t, []string{"legacy/0-inf"}, snapshots.waitTargets())
	assert.Equal(t, []int64{5}, snapshots.waitedFrom(), "the wait is from the plan_epoch the refused call claimed")
}

// The portal path wakes the same way.
func TestFence_PortalRunsAgainOnANewerPlanEpoch(t *testing.T) {
	e, exec, snapshots := newFencedRoutedExecutor(t, 10*time.Second)

	done := make(chan error, 1)
	go func() {
		_, err := e.PortalStreamExecute(t.Context(), testConnWithDB(routedDB), handler.NewMultigatewayConnectionState(),
			makePortalInfo(t, "SELECT * FROM orders WHERE id = $1"), 0, false, noopCallback)
		done <- err
	}()
	require.Eventually(t, func() bool { return snapshots.waits() == 1 }, 5*time.Second, time.Millisecond)
	snapshots.setCatalog(routedDB, 6, routedCatalog(2))
	require.NoError(t, <-done)
	assert.Equal(t, []string{"portal legacy/0-inf@5", "portal billing/0-inf@6"}, exec.take())
}

// A snapshot that is not of a newer plan_epoch does not end the wait: the
// statement would be planned the same way. The window still bounds the wait.
func TestFence_ASnapshotOfTheSamePlanEpochDoesNotEndTheWait(t *testing.T) {
	e, exec, snapshots := newFencedRoutedExecutor(t, 300*time.Millisecond)

	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- runOrdersSelect(t.Context(), t, e) }()
	require.Eventually(t, func() bool { return snapshots.waits() == 1 }, 5*time.Second, time.Millisecond)
	snapshots.fence()                   // a newer snapshot that changes no plan-time input
	snapshots.setPlanEpoch(routedDB, 5) // and another
	snapshots.setPlanEpoch("other", 99) // a newer plan_epoch of another database

	err := <-done
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "got %v", err)
	assert.GreaterOrEqual(t, time.Since(start), 300*time.Millisecond, "waited out the window")
	assert.Equal(t, []string{"execute legacy/0-inf@5"}, exec.take())
}

// A call that claims no plan_epoch (one made outside a plan) waits for the
// fence to lift only: with no claim, no plan_epoch is newer.
func TestFence_NoPlanEpochClaimedWaitsForTheFenceToLift(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	snapshots := newFakeCatalog(true)
	snapshots.setPlanEpoch(epochDB, 5)
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)
	conn := testConnWithDB(epochDB)

	done := make(chan error, 1)
	go func() {
		done <- e.runFenced(t.Context(), conn, handler.NewMultigatewayConnectionState(), noopCallback,
			func(exec engine.IExecute, callback func(context.Context, *sqltypes.Result) error) error {
				return exec.StreamExecute(t.Context(), conn, "tg", "", "SELECT 1", nil, nil, engine.PlanExecInfo{}, false, callback)
			})
	}()
	require.Eventually(t, func() bool { return snapshots.waits() == 1 }, 5*time.Second, time.Millisecond)
	snapshots.setPlanEpoch(epochDB, 7)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, 1, exec.calls(), "not run again while fenced")
	assert.Equal(t, []int64{0}, snapshots.waitedFrom())

	snapshots.lift()
	require.NoError(t, <-done)
	assert.Equal(t, 2, exec.calls())
}

// The window still bounds a statement that every newer plan_epoch sends to
// the fenced target again: each retry is planned on the newest snapshot,
// waits from its plan_epoch, and backs off, and the statement fails with the
// MTF02 when the window runs out.
func TestFence_NewerPlanEpochsStopAtTheWaitWindow(t *testing.T) {
	e, exec, snapshots := newFencedRoutedExecutor(t, 300*time.Millisecond)
	epoch := int64(5)
	exec.onRefuse = func() {
		epoch++
		snapshots.setCatalog(routedDB, epoch, routedCatalog(3)) // orders stays in legacy
	}

	start := time.Now()
	err := runOrdersSelect(t.Context(), t, e)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "got %v", err)
	assert.GreaterOrEqual(t, time.Since(start), 300*time.Millisecond)
	calls := exec.take()
	// 0 + 10 + 20 + 40 + 80 + 160ms fits in 300ms; the next waits 250ms.
	assert.LessOrEqual(t, len(calls), 8)
	assert.GreaterOrEqual(t, len(calls), 5)
	from := snapshots.waitedFrom()
	require.Len(t, from, len(calls))
	for i, c := range calls {
		assert.Equal(t, fmt.Sprintf("execute legacy/0-inf@%d", 5+i), c)
		assert.Equal(t, int64(5+i), from[i], "each wait is from the plan_epoch its attempt was planned under")
	}
	for _, deadline := range snapshots.waitDeadlines()[1:] {
		assert.Equal(t, snapshots.waitDeadlines()[0], deadline, "every wait shares the one window")
	}
}

// The total wait is bounded by the window; the statement then fails with the
// MTF02, which tells the client to retry.
func TestFence_StopsAtTheWaitWindow(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	e := newFenceTestExecutor(t, exec, newFakeCatalog(true), 50*time.Millisecond)

	start := time.Now()
	err := runSelect(t.Context(), t, e, testConn(), noopCallback)
	assert.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "got %v", err)
	assert.Equal(t, 1, exec.calls())
}

// Only the window bounds the retries: a statement refused again and again
// keeps running again while the snapshot keeps lifting its fence.
func TestFence_OnlyTheWindowBoundsRetries(t *testing.T) {
	errs := make([]error, 5)
	for i := range errs {
		errs[i] = mterrors.MTF02.New()
	}
	exec := newFencedExec(errs...)
	snapshots := newFakeCatalog(true)
	exec.onCall = func(int) { snapshots.lift() }
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)

	require.NoError(t, runSelect(t.Context(), t, e, testConn(), noopCallback))
	assert.Equal(t, len(errs)+1, exec.calls())
}

// Without routing snapshots (minigres, which has nothing to fence, never calls
// SetCatalog) a statement runs once, whatever it fails with.
func TestFence_NotRetriedWithoutSnapshots(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	e := newFenceTestExecutor(t, exec, nil, 0)
	err := runSelect(t.Context(), t, e, testConn(), noopCallback)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "got %v", err)
	assert.Equal(t, 1, exec.calls())
}

// The statement's own context ending stops the wait with the error the client
// expects for it.
func TestFence_HonoursTheStatementContext(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	snapshots := newFakeCatalog(true)
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- runSelect(ctx, t, e, testConn(), noopCallback) }()
	require.Eventually(t, func() bool { return snapshots.waits() == 1 }, 5*time.Second, time.Millisecond)
	cancel()
	err := <-done
	assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSQueryCanceled), "got %v", err)
	assert.Equal(t, 1, exec.calls())
}

// A cancel request ends the wait even when the refused attempt routed cancels
// to a reserved connection, as an attempt of a session holding one outside a
// transaction does. The execution layer routes a cancel for the length of its
// request only (ScatterConn.routeCancel): nothing of the statement runs on
// that backend during the wait, so a cancel forwarded to it would be lost.
func TestFence_ACancelRequestEndsTheWait(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	snapshots := newFakeCatalog(true)
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)

	conn := testConn()
	ctx := conn.BeginQueryCancel()
	defer conn.EndQueryCancel()
	var forwarded atomic.Int32
	exec.onCall = func(int) {
		conn.ForwardQueryCancel(func() bool {
			forwarded.Add(1)
			return true
		})
	}
	exec.onReturn = func() { conn.ForwardQueryCancel(nil) }

	done := make(chan error, 1)
	go func() { done <- runSelect(ctx, t, e, conn, noopCallback) }()
	require.Eventually(t, func() bool { return snapshots.waits() == 1 }, 5*time.Second, time.Millisecond)
	require.True(t, conn.CancelQuery())

	select {
	case err := <-done:
		assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSQueryCanceled), "got %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the cancel request did not end the wait for the fence")
	}
	assert.Zero(t, forwarded.Load(), "the cancel must not go to a backend the statement is not running on")
	assert.Equal(t, 1, exec.calls())
}

// A statement in a transaction that already reached a pooler is not run
// again: the transaction's earlier work is on a backend the retry cannot
// replay. The client gets the MTF02.
func TestFence_NotRetriedInATransactionThatReachedAPooler(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	snapshots := newFakeCatalog(true)
	exec.onCall = func(int) { snapshots.lift() }
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)
	conn := testConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	state := handler.NewMultigatewayConnectionState()
	state.SetReservedConnection(&querypb.Target{ShardRef: &clustermetadatapb.ShardRef{TableGroup: "other", Shard: "0-inf"}},
		&querypb.ReservedState{ReservedConnectionId: 7})

	_, err := e.StreamExecute(t.Context(), conn, state, "SELECT 1", parseOne(t, "SELECT 1"), noopCallback)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "got %v", err)
	assert.Equal(t, 1, exec.calls())
	assert.Zero(t, snapshots.waits())
}

// A transaction holds no reserved connection until its first statement
// reaches a pooler (BEGIN is deferred), so that statement, refused as fenced,
// ran nothing anywhere and is retried like one outside a transaction: a new
// primary that has not read its fences yet does not fail a transaction the
// failover buffer released to it.
func TestFence_RetriedInATransactionThatReachedNoPooler(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	e := newFenceTestExecutor(t, exec, newFakeCatalog(false), 10*time.Second)
	conn := testConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	_, err := e.StreamExecute(t.Context(), conn, handler.NewMultigatewayConnectionState(), "SELECT 1", parseOne(t, "SELECT 1"), noopCallback)
	require.NoError(t, err)
	assert.Equal(t, 2, exec.calls())
}

// A statement that already sent output to the client is not run again: an
// earlier Route of its plan may have streamed rows before a later one was
// refused.
func TestFence_NotRetriedAfterOutputReachedTheClient(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	exec.streamFirst = true
	snapshots := newFakeCatalog(true)
	exec.onCall = func(int) { snapshots.lift() }
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)

	var sent int
	err := runSelect(t.Context(), t, e, testConn(), func(context.Context, *sqltypes.Result) error {
		sent++
		return nil
	})
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "got %v", err)
	assert.Equal(t, 1, exec.calls())
	assert.Equal(t, 1, sent)
	assert.Zero(t, snapshots.waits())
}

// Errors other than MTF02 are returned at once, MTF01 included: failover
// buffering is the pooler gateway's, not this retry's.
func TestFence_OtherErrorsAreNotRetried(t *testing.T) {
	for name, failure := range map[string]error{
		"MTF01":       mterrors.MTF01.New(),
		"plain error": errors.New("boom"),
		"deadlock":    mterrors.NewPgError("ERROR", "40P01", "deadlock detected", ""),
	} {
		t.Run(name, func(t *testing.T) {
			exec := newFencedExec(failure)
			snapshots := newFakeCatalog(true)
			e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)
			err := runSelect(t.Context(), t, e, testConn(), noopCallback)
			require.Error(t, err)
			assert.False(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID))
			assert.Equal(t, 1, exec.calls())
			assert.Zero(t, snapshots.waits())
		})
	}
}

// A statement whose earlier step already ran on a pooler is not run again,
// even though nothing reached the client: resolve_set_config runs the user's
// query through its own callback before its apply step, and running the
// statement again would run that query twice.
func TestFence_NotRetriedAfterAnEarlierStepRan(t *testing.T) {
	exec := newFencedExec(nil, mterrors.MTF02.New())
	snapshots := newFakeCatalog(true)
	exec.onCall = func(int) { snapshots.lift() }
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)
	conn := testConn()
	capture := func(context.Context, *sqltypes.Result) error { return nil }

	var sent int
	err := e.runFenced(t.Context(), conn, handler.NewMultigatewayConnectionState(), func(context.Context, *sqltypes.Result) error {
		sent++
		return nil
	}, func(exec engine.IExecute, callback func(context.Context, *sqltypes.Result) error) error {
		if err := exec.StreamExecute(t.Context(), conn, "tg", "", "SELECT resolve()", nil, nil, engine.PlanExecInfo{}, true, capture); err != nil {
			return err
		}
		return exec.StreamExecute(t.Context(), conn, "tg", "", "SELECT apply()", nil, nil, engine.PlanExecInfo{}, false, callback)
	})
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "got %v", err)
	assert.Equal(t, 2, exec.calls(), "the resolve step is not run again")
	assert.Zero(t, sent)
	assert.Zero(t, snapshots.waits())
}

// A statement in an extended-protocol pipeline after an earlier Execute runs
// in the pipeline's implicit transaction, and is not run again.
func TestFence_NotRetriedInAPipeline(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	snapshots := newFakeCatalog(true)
	exec.onCall = func(int) { snapshots.lift() }
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)
	state := handler.NewMultigatewayConnectionState()
	state.SetPipelining(true)

	_, err := e.PortalStreamExecute(t.Context(), testConn(), state,
		makePortalInfo(t, "SELECT * FROM users WHERE id = $1"), 0, false, noopCallback)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "got %v", err)
	assert.Equal(t, 1, exec.calls())
	assert.Zero(t, snapshots.waits())
}

// In a transaction, the Parse that opens it on a pooler is retried when the
// pooler refuses it as fenced: nothing of the transaction has run yet.
func TestFence_PrepareInTransactionRunsAgain(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	e := newFenceTestExecutor(t, exec, newFakeCatalog(false), 10*time.Second)
	conn := testConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	require.NoError(t, e.PrepareInTransaction(t.Context(), conn, handler.NewMultigatewayConnectionState(), "SELECT $1", []uint32{23}))
	assert.Equal(t, 2, exec.calls())
}

// A Parse in a transaction claims its snapshot's plan_epoch also when the
// snapshot has one destination, so one refused as fenced is retried on a
// snapshot of a newer plan_epoch, which may send it elsewhere, while the
// target stays fenced.
func TestFence_PrepareInTransactionRunsAgainOnANewerPlanEpoch(t *testing.T) {
	exec := newFencedExec(mterrors.MTF02.New())
	snapshots := newFakeCatalog(true)
	snapshots.setPlanEpoch(epochDB, 5) // only the default tablegroup: one destination
	e := newFenceTestExecutor(t, exec, snapshots, 10*time.Second)
	conn := testConnWithDB(epochDB)
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	done := make(chan error, 1)
	go func() {
		done <- e.PrepareInTransaction(t.Context(), conn, handler.NewMultigatewayConnectionState(), "SELECT $1", []uint32{23})
	}()
	require.Eventually(t, func() bool { return snapshots.waits() == 1 }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, 1, exec.calls(), "no retry on the snapshot it was routed on")
	assert.Equal(t, []int64{5}, snapshots.waitedFrom(), "the Parse claimed its snapshot's plan_epoch")

	snapshots.setPlanEpoch(epochDB, 6) // still fenced
	require.NoError(t, <-done)
	assert.Equal(t, []int64{5, 6}, exec.sentPlanEpochs())
}
