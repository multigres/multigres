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

package migration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// readyToExport returns a coordinator whose seeded import is caught up and
// ready to switch to its target.
func readyToExport(t *testing.T) (*testCoord, *Migration) {
	tc := newTestCoord(t)
	tc.c.now = time.Now
	m := tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
	tc.src.lagPresent = true
	tc.src.lag = 0
	tc.tgt.subExists = true
	tc.tgt.slotReady = true
	return tc, m
}

func exportOpts() ActivateOptions {
	return ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second}
}

// requireOrder fails unless log holds entries in the order given, each found
// after the one before it.
func requireOrder(t *testing.T, log []string, entries ...string) {
	t.Helper()
	next := 0
	for _, e := range entries {
		i := logIndex(log[next:], e)
		require.NotEqual(t, -1, i, "%s is missing after position %d in %v", e, next, log)
		next += i + 1
	}
}

// PHASE EXPORT fences the source before it cuts its writes, drops the import
// link only after the barrier, and opens the target in the catalog write that
// moves the home.
func TestSwitchToExport_Order(t *testing.T) {
	tc, m := readyToExport(t)

	proj, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, exportOpts())
	require.NoError(t, err)
	require.Equal(t, PhaseExporting, proj.Phase)

	requireOrder(t, tc.log,
		"catalog.FenceImport(source)",
		"source.RevokeConnect",
		"source.SetReadOnly(true)",
		"source.TerminateClientBackends",
		"target.AdvanceSequences",
		"target.DetachSubscription",
		"target.DropSubscription",
		"target.CreatePublication",
		"target.CreateLogicalSlot",
		"catalog.SwitchImport(target)",
		"source.DropReplicationSlot("+m.SubscriptionName()+")",
		"source.CreateSubscription",
	)
	assert.Equal(t, ImportSideTarget, tc.catalog.home, "the target is the home")
	assert.Equal(t, map[ImportSide]bool{ImportSideSource: true}, tc.catalog.fenced, "only the source is fenced")
	assert.Equal(t, PhaseExporting, tc.store.migs[m.ID].Phase)
	assert.Empty(t, tc.catalog.completed, "the import is not complete until it is dropped")
	assert.Equal(t, []time.Duration{switchFenceDrainTimeout}, tc.catalog.drainTimeouts,
		"the switch drains within its own bound, inside the gateway's buffer window")
}

// The switch's fence ends well inside the gateway's buffer window (10s by
// default), whatever the shards do: a fence that is not FENCED in time is
// given up, and the switch undoes itself before buffered statements fail.
func TestSwitchToExport_FenceIsBoundedInsideTheBufferWindow(t *testing.T) {
	require.Less(t, switchFenceDrainTimeout, switchFenceTimeout)
	require.LessOrEqual(t, switchFenceTimeout, 5*time.Second, "leaves the rest of a 10s window to the switch")

	tc, m := readyToExport(t)
	var deadline time.Time
	tc.catalog.fenceSourceCtx = func(ctx context.Context) error {
		deadline, _ = ctx.Deadline()
		return ctx.Err()
	}
	start := time.Now()
	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, exportOpts())
	require.NoError(t, err)
	require.False(t, deadline.IsZero(), "the fence runs under a deadline")
	assert.WithinDuration(t, start.Add(switchFenceTimeout), deadline, time.Second)
}

// A source that cannot be fenced is never quiesced: the switch is undone and
// the source serves.
func TestSwitchToExport_SourceFenceFailureUndoes(t *testing.T) {
	tc, m := readyToExport(t)
	tc.catalog.fenceSource = func() error { return errors.New("drain timed out") }

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, exportOpts())
	require.ErrorContains(t, err, "drain timed out")
	require.ErrorContains(t, err, "was undone")

	assert.Equal(t, PhaseImporting, tc.store.migs[m.ID].Phase)
	assert.NotContains(t, tc.log, "source.RevokeConnect")
	assert.NotContains(t, tc.log, "source.SetReadOnly(true)")
	assert.Contains(t, tc.log, "catalog.UnfenceImport(source)")
	assert.Equal(t, ImportSideSource, tc.catalog.home)
	assert.Equal(t, map[ImportSide]bool{ImportSideTarget: true}, tc.catalog.fenced, "only the target is fenced")
	assert.Contains(t, tc.store.journalEvents(m.ID), JournalEventPhase)
}

// An undo that fails leaves the switch recorded: the reconcile loop undoes it
// later.
func TestSwitchToExport_FailedUndoIsRetried(t *testing.T) {
	tc, m := readyToExport(t)
	tc.src.waitSlotErr = errors.New("slot never confirmed")
	tc.catalog.unfenceErr = errors.New("catalog primary unavailable")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, exportOpts())
	require.ErrorContains(t, err, "slot never confirmed")
	require.ErrorContains(t, err, "retried in the background")
	assert.Equal(t, PhaseSwitchingToExport, tc.store.migs[m.ID].Phase)

	tc.catalog.unfenceErr = nil
	_, err = tc.c.Reconcile(context.Background())
	require.NoError(t, err)
	assert.Equal(t, PhaseImporting, tc.store.migs[m.ID].Phase)
	assert.False(t, tc.catalog.fenced[ImportSideSource])
	assert.NotContains(t, tc.log, "target.DropSubscription")
}

// An undo that cannot reach the source still completes, so the import can be
// dropped, and the reconcile loop puts the source back once it answers.
func TestSwitchToExport_UnreachableSourceIsUnquiescedLater(t *testing.T) {
	for _, tt := range []struct {
		name string
		fail func(tc *testCoord, err error)
	}{
		{"unreachable", func(tc *testCoord, err error) { tc.srcErr = err }},
		{"still read-only", func(tc *testCoord, err error) { tc.src.setROErr = err }},
		{"CONNECT still revoked", func(tc *testCoord, err error) { tc.src.grantConnectErr = err }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tc, m := readyToExport(t)
			boom := errors.New("connection reset")
			tc.src.rolesHadConnect = map[string]bool{"app": true}
			tc.src.terminateErr = errors.New("source went away")
			tc.src.onTerminate = func() { tt.fail(tc, boom) }

			_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, exportOpts())
			require.ErrorContains(t, err, "was undone")
			assert.Equal(t, PhaseImporting, tc.store.migs[m.ID].Phase)
			assert.True(t, tc.store.migs[m.ID].QuiesceApplied, "the source is still quiesced")
			assert.Contains(t, tc.store.journalEvents(m.ID), JournalEventQuiesceRestoreFailed)

			// While the source stays away, each pass reports it.
			results, err := tc.c.Reconcile(context.Background())
			require.NoError(t, err)
			require.ErrorIs(t, results[m.ID].Err, boom)
			assert.True(t, tc.store.migs[m.ID].QuiesceApplied)

			tt.fail(tc, nil)
			tc.log = nil
			results, err = tc.c.Reconcile(context.Background())
			require.NoError(t, err)
			require.NoError(t, results[m.ID].Err)
			assert.Contains(t, tc.log, "source.GrantConnect")
			assert.Contains(t, tc.log, "source.SetReadOnly(false)")
			assert.False(t, tc.store.migs[m.ID].QuiesceApplied)
			assert.Equal(t, PhaseImporting, tc.store.migs[m.ID].Phase)

			// Nothing is left to retry.
			tc.log = nil
			_, err = tc.c.Reconcile(context.Background())
			require.NoError(t, err)
			assert.NotContains(t, tc.log, "source.SetReadOnly(false)")
		})
	}
}

// A failure after the import link was dropped rolls forward: the source
// stays fenced, and the reconcile loop finishes the switch.
func TestSwitchToExport_FailureAfterTheDropRollsForward(t *testing.T) {
	tc, m := readyToExport(t)
	tc.catalog.switchErr = errors.New("catalog primary unavailable")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, exportOpts())
	require.ErrorContains(t, err, "catalog primary unavailable")
	assert.Equal(t, PhaseSwitchingToExport, tc.store.migs[m.ID].Phase, "the switch stays recorded")
	assert.True(t, tc.catalog.fenced[ImportSideSource], "the source stays fenced")
	assert.NotContains(t, tc.log, "catalog.UnfenceImport(source)", "no undo after the point of no return")
	assert.Contains(t, tc.log, "target.DropSubscription")

	tc.catalog.switchErr = nil
	tc.tgt.subExists = false // the fake does not track the drop
	_, err = tc.c.Reconcile(context.Background())
	require.NoError(t, err)
	assert.Equal(t, PhaseExporting, tc.store.migs[m.ID].Phase)
	assert.Equal(t, ImportSideTarget, tc.catalog.home)
	assert.False(t, tc.catalog.fenced[ImportSideTarget])
}

// The switch back fences the target before it drains the reverse link, drops
// the reverse subscription only after the barrier, and opens the source in
// the catalog write that moves the home back.
func TestSwitchToImport_Order(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, QuiesceApplied: true, QuiesceRoles: []string{"app"}, QuiesceRolesHadConnect: map[string]bool{"app": true}})
	tc.src.subExists = true

	proj, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err)
	require.Equal(t, PhaseImporting, proj.Phase)

	requireOrder(t, tc.log,
		"catalog.FenceImport(target)",
		"source.AdvanceSequences",
		"source.DropSubscription",
		"source.DropReplicationSlot("+m.SubscriptionName()+")",
		"target.CreateSubscription",
		"source.GrantConnect",
		"catalog.SwitchImport(source)",
	)
	assert.Equal(t, ImportSideSource, tc.catalog.home, "the source is the home again")
	assert.Equal(t, map[ImportSide]bool{ImportSideTarget: true}, tc.catalog.fenced, "only the target is fenced")
}

// The switch back needs the source's login verifiers: the source serves
// again, and logins through Multigres use them.
func TestSwitchToImport_RefusedWithoutSourceVerifiers(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = true
	tc.src.loginsErr = errors.New(`role "app" has no SCRAM verifier`)

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.ErrorContains(t, err, "SCRAM verifier")
	assert.Equal(t, PhaseExporting, tc.store.migs[m.ID].Phase)
	assert.NotContains(t, tc.log, "catalog.FenceImport(target)", "nothing ran")
}

// A row of the removed CONNECTION form has no catalog operation, so it has no
// home to switch: once it streams, it cannot switch.
func TestSwitch_RefusedWithoutAnOperation(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = time.Now
	m := tc.seedLegacy(&Migration{Phase: PhaseImporting})
	tc.src.lagPresent = true
	tc.tgt.subExists = true

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, exportOpts())
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_UNIMPLEMENTED, mterrors.Code(err), "error: %v", err)
	assert.Equal(t, PhaseImporting, tc.store.migs[m.ID].Phase)
}

// The point of no return is the DROP of a subscription already detached from
// its slot, which changes only the subscriber's catalog. A switch that stops
// between the detach and the drop finds the subscription, and its slot is
// still on the publisher: the undo attaches it again, and the old link
// resumes where it stopped.
func TestSwitchToExport_StopBetweenDetachAndDropUndoes(t *testing.T) {
	tc, m := readyToExport(t)
	tc.tgt.dropSubErr = errors.New("connection to the target lost")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, exportOpts())
	require.ErrorContains(t, err, "was undone")

	requireOrder(t, tc.log, "target.DetachSubscription", "target.DropSubscription", "target.ReattachSubscription", "catalog.UnfenceImport(source)")
	assert.False(t, tc.tgt.detached, "the import link streams again")
	assert.Equal(t, PhaseImporting, tc.store.migs[m.ID].Phase)
	assert.Equal(t, ImportSideSource, tc.catalog.home)
}

// After a crash between the detach and the drop, the reconcile loop finds the
// subscription detached and undoes the switch onto it.
func TestReconcile_DetachedSubscriptionIsReattached(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseSwitchingToExport})
	tc.tgt.subExists = true
	tc.tgt.detached = true
	tc.catalog.fenced = map[ImportSide]bool{ImportSideSource: true, ImportSideTarget: true}

	_, err := tc.c.Reconcile(context.Background())
	require.NoError(t, err)
	assert.Equal(t, PhaseImporting, tc.store.migs[testMigID].Phase)
	assert.False(t, tc.tgt.detached)
	requireOrder(t, tc.log, "target.ReattachSubscription", "catalog.UnfenceImport(source)")
}

// A switch retried after it stopped between the detach and the drop attaches
// the link again before its barrier, which waits for the link to confirm.
func TestSwitchToExport_RetryReattachesBeforeTheBarrier(t *testing.T) {
	tc, m := readyToExport(t)
	m.Phase = PhaseSwitchingToExport
	tc.tgt.detached = true

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, exportOpts())
	require.NoError(t, err)
	requireOrder(t, tc.log, "target.ReattachSubscription", "source.BarrierLSN", "target.DetachSubscription", "target.DropSubscription")
	assert.Equal(t, PhaseExporting, tc.store.migs[m.ID].Phase)
}

// The switch back's point of no return is the same: the reverse subscription
// is detached before it is dropped, and a stop in between is undone onto it.
func TestSwitchToImport_StopBetweenDetachAndDropUndoes(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = true
	tc.src.dropSubErr = errors.New("connection to the source lost")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.ErrorContains(t, err, "was undone")
	requireOrder(t, tc.log, "source.DropSubscription", "source.ReattachSubscription", "catalog.UnfenceImport(target)")
	assert.False(t, tc.src.detached, "the reverse link streams again")
	assert.Equal(t, PhaseExporting, tc.store.migs[m.ID].Phase)
	assert.Equal(t, ImportSideTarget, tc.catalog.home)
	assert.NotContains(t, tc.log, "target.DropLogicalSlot", "the reverse slot is kept")
}

// A slot the switch could not drop on the source is dropped on a later
// reconcile tick: it holds the source's WAL.
func TestReconcile_ExportingDropsTheImportSlot(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = true
	tc.tgt.slotReady = true

	_, err := tc.c.Reconcile(context.Background())
	require.NoError(t, err)
	assert.Contains(t, tc.log, "source.DropReplicationSlot("+m.SubscriptionName()+")")
}
