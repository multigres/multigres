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

package migration

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backingconn"
)

// Defaults keep unrelated orchestration tests independent of table recovery.
func (*fakeTarget) CopySnapshot(context.Context, string) (*CopySnapshot, error)           { return nil, nil }
func (*fakeTarget) WithCopyLock(context.Context, string, func(*CopySnapshot) error) error { return nil }
func (*fakeTarget) SetSubscriptionPublications(context.Context, string, string, *CopyRecovery) error {
	return nil
}
func (*fakeTarget) TruncateCopyTables(context.Context, string, *CopyRecovery) error { return nil }
func (*fakeSource) ReadCopySlots(string, []string) (map[string]bool, error)         { return nil, nil }
func (*fakeSource) ValidateCopyPublication(string, []string) error                  { return nil }
func (*fakeSource) EnsureCopyPublication(string, []string) error                    { return nil }

type recoveryTarget struct {
	*fakeTarget
	snapshot    *CopySnapshot
	locked      *CopySnapshot
	lockErr     error
	snapshotErr error
	setErr      error
	truncateErr error
	actions     []string
	onAction    func(string)
}

func (t *recoveryTarget) action(s string) {
	t.actions = append(t.actions, s)
	if t.onAction != nil {
		t.onAction(s)
	}
}

func (t *recoveryTarget) CopySnapshot(context.Context, string) (*CopySnapshot, error) {
	if t.snapshotErr != nil {
		return nil, t.snapshotErr
	}
	return t.snapshot, nil
}

func (t *recoveryTarget) WithCopyLock(_ context.Context, _ string, fn func(*CopySnapshot) error) error {
	t.action("lock")
	if t.lockErr != nil {
		return t.lockErr
	}
	if t.locked != nil {
		return fn(t.locked)
	}
	return fn(t.snapshot)
}

func (t *recoveryTarget) SetSubscriptionPublications(_ context.Context, _, pub string, r *CopyRecovery) error {
	t.action("publication:" + pub)
	if t.setErr != nil {
		return t.setErr
	}
	t.snapshot.Publications = []string{pub}
	if r.Stage == CopyRecoveryDetach {
		t.snapshot.Relations = slices.DeleteFunc(t.snapshot.Relations, func(rel CopyRelation) bool {
			return slices.ContainsFunc(r.Tables, func(table CopyRecoveryTable) bool { return table.Name == rel.Name })
		})
	} else {
		for _, table := range r.Tables {
			if !slices.ContainsFunc(t.snapshot.Relations, func(rel CopyRelation) bool { return rel.Name == table.Name }) {
				t.snapshot.Relations = append(t.snapshot.Relations, CopyRelation{Name: table.Name, OID: table.OID, State: "i", Ordinary: true})
			}
		}
	}
	return nil
}

func (t *recoveryTarget) TruncateCopyTables(context.Context, string, *CopyRecovery) error {
	t.action("truncate")
	return t.truncateErr
}

type recoverySource struct {
	*fakeSource
	present  map[string]bool
	slotsErr error
	pubErr   error
	actions  []string
}

func (s *recoverySource) ReadCopySlots(_ string, names []string) (map[string]bool, error) {
	s.actions = append(s.actions, fmt.Sprintf("slots:%v", names))
	return s.present, s.slotsErr
}
func (s *recoverySource) ValidateCopyPublication(string, []string) error { return s.pubErr }
func (s *recoverySource) EnsureCopyPublication(name string, _ []string) error {
	s.actions = append(s.actions, "ensure:"+name)
	return s.pubErr
}

func (s *recoverySource) DropPublication(name string) error {
	s.actions = append(s.actions, "drop:"+name)
	return s.dropPubErr
}

func newRecoveryCoord(t *testing.T) (*testCoord, *Migration, *recoveryTarget, *recoverySource) {
	t.Helper()
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseCopying, CopyData: true, Tables: []string{"public.healthy", "public.stuck"}})
	tgt := &recoveryTarget{fakeTarget: tc.tgt, snapshot: &CopySnapshot{
		SubscriptionOID: 123, SystemID: "18446744073709551600", SlotName: m.SubscriptionName(), Enabled: true,
		Publications: []string{m.PublicationName()},
		Relations: []CopyRelation{
			{Name: "public.healthy", OID: 10, State: "r", Ordinary: true},
			{Name: "public.stuck", OID: 20, State: "f", Ordinary: true},
		},
	}}
	tgt.status = &SubscriptionStatus{TotalRelations: 2, ReadyRelations: 1}
	src := &recoverySource{fakeSource: tc.src, present: map[string]bool{}}
	tc.c.target = tgt
	tc.c.newSource = func(context.Context, *backingconn.Conn) (migrationSource, error) { return src, nil }
	return tc, m, tgt, src
}

func TestCopyRecoveryPreservesHealthyTable(t *testing.T) {
	tc, m, tgt, src := newRecoveryCoord(t)
	ctx := context.Background()
	require.NoError(t, tc.c.reconcileLocked(ctx, m))
	require.Equal(t, CopyRecoveryDetach, m.CopyRecovery.Stage)
	require.Equal(t, []CopyRecoveryTable{{Name: "public.stuck", OID: 20}}, m.CopyRecovery.Tables)
	require.Contains(t, src.actions, "slots:[pg_123_sync_20_18446744073709551600]")
	tgt.onAction = func(s string) { require.NotNil(t, tc.store.migs[m.ID].CopyRecovery, s) }
	require.NoError(t, tc.c.reconcileLocked(ctx, m))
	require.Equal(t, CopyRecoveryAttach, m.CopyRecovery.Stage)
	require.Len(t, tgt.snapshot.Relations, 1)
	require.Equal(t, "public.healthy", tgt.snapshot.Relations[0].Name)
	require.NoError(t, tc.c.reconcileLocked(ctx, m))
	require.Equal(t, CopyRecoveryWait, m.CopyRecovery.Stage)
	require.Equal(t, PhaseCopying, m.Phase)
	require.NoError(t, tc.c.reconcileLocked(ctx, m)) // the new copy is still INIT
	require.NotNil(t, m.CopyRecovery)
	tgt.snapshot.Relations[1].State = "r"
	require.NoError(t, tc.c.reconcileLocked(ctx, m))
	require.Nil(t, m.CopyRecovery)
	require.Contains(t, src.actions, "drop:"+copyRecoveryPublication(m))
	require.Equal(t, []string{"lock", "publication:" + copyRecoveryPublication(m), "truncate", "publication:" + m.PublicationName()}, tgt.actions)
	tgt.status.ReadyRelations = 2
	require.NoError(t, tc.c.reconcileLocked(ctx, m))
	require.Equal(t, PhaseImporting, m.Phase)
}

func TestCopyRecoveryDiagnosis(t *testing.T) {
	for _, scenario := range []string{"live_handoff", "state_changed_after_lock", "slot_exists", "copy_data_false", "another_copy", "source_error", "preexisting_schema", "publication_changed", "partition", "missing_table", "persist_error", "multiple_broken"} {
		t.Run(scenario, func(t *testing.T) {
			tc, m, tgt, src := newRecoveryCoord(t)
			var wantErr bool
			switch scenario {
			case "live_handoff":
				tgt.lockErr = ErrCopyLockBusy
			case "state_changed_after_lock":
				cp := *tgt.snapshot
				cp.Relations = append([]CopyRelation(nil), cp.Relations...)
				cp.Relations[1].State = "s"
				tgt.locked = &cp
			case "slot_exists":
				src.present[copySyncSlot(tgt.snapshot, tgt.snapshot.Relations[1])] = true
			case "copy_data_false":
				m.CopyData = false
			case "another_copy":
				tgt.snapshot.Relations[0].State = "d"
			case "preexisting_schema":
				m.SkipSchemaCopy = true
				wantErr = true
			case "source_error":
				src.slotsErr = errors.New("unreachable")
				wantErr = true
			case "publication_changed":
				tgt.snapshot.Publications = []string{"different"}
				wantErr = true
			case "partition":
				tgt.snapshot.Relations[1].Ordinary = false
				wantErr = true
			case "missing_table":
				tgt.snapshot.Relations = tgt.snapshot.Relations[1:]
				wantErr = true
			case "persist_error":
				tc.store.updateErr = errors.New("disk full")
				wantErr = true
			case "multiple_broken":
				tgt.snapshot.Relations[0].State = "f"
			}
			err := tc.c.startCopyRecovery(context.Background(), m)
			if wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			if scenario == "multiple_broken" {
				require.Len(t, m.CopyRecovery.Tables, 2)
			} else {
				require.Nil(t, m.CopyRecovery)
			}
			for _, action := range tgt.actions {
				require.Equal(t, "lock", action, "diagnosis must not change table data")
			}
		})
	}
}

func TestCopyRecoveryResumeAfterFailure(t *testing.T) {
	for _, failure := range []string{"detach", "truncate", "save_attach", "attach", "save_wait", "cleanup", "save_clear"} {
		t.Run(failure, func(t *testing.T) {
			tc, m, tgt, src := newRecoveryCoord(t)
			ctx := context.Background()
			require.NoError(t, tc.c.startCopyRecovery(ctx, m))
			if failure == "detach" {
				tgt.setErr = errors.New("connection lost")
			}
			if failure == "truncate" {
				tgt.truncateErr = errors.New("foreign key")
			}
			if failure == "save_attach" {
				tc.store.updateErr = errors.New("commit lost")
			}
			if failure == "detach" || failure == "truncate" || failure == "save_attach" {
				require.Error(t, tc.c.reconcileLocked(ctx, m))
				require.Equal(t, CopyRecoveryDetach, m.CopyRecovery.Stage)
				tgt.setErr, tgt.truncateErr, tc.store.updateErr = nil, nil, nil
			}
			require.NoError(t, tc.c.reconcileLocked(ctx, m))
			require.Equal(t, CopyRecoveryAttach, m.CopyRecovery.Stage)
			truncates := slices.Clone(tgt.actions)
			if failure == "attach" {
				tgt.setErr = errors.New("refresh failed")
			}
			if failure == "save_wait" {
				tc.store.updateErr = errors.New("commit lost")
			}
			if failure == "attach" || failure == "save_wait" {
				require.Error(t, tc.c.reconcileLocked(ctx, m))
				require.Equal(t, CopyRecoveryAttach, m.CopyRecovery.Stage)
				tgt.setErr, tc.store.updateErr = nil, nil
			}
			require.NoError(t, tc.c.reconcileLocked(ctx, m))
			require.Equal(t, CopyRecoveryWait, m.CopyRecovery.Stage)
			for i := range tgt.snapshot.Relations {
				tgt.snapshot.Relations[i].State = "r"
			}
			if failure == "cleanup" {
				src.dropPubErr = errors.New("unreachable")
			}
			if failure == "save_clear" {
				tc.store.updateErr = errors.New("commit lost")
			}
			if failure == "cleanup" || failure == "save_clear" {
				require.Error(t, tc.c.reconcileLocked(ctx, m))
				require.Equal(t, CopyRecoveryWait, m.CopyRecovery.Stage)
				src.dropPubErr, tc.store.updateErr = nil, nil
			}
			require.NoError(t, tc.c.reconcileLocked(ctx, m))
			require.Nil(t, m.CopyRecovery)
			count := func(actions []string) int {
				n := 0
				for _, a := range actions {
					if a == "truncate" {
						n++
					}
				}
				return n
			}
			require.Equal(t, count(truncates), count(tgt.actions), "ATTACH and WAIT must never truncate")
		})
	}
}

func TestCopyRecoveryRefusesIdentityDrift(t *testing.T) {
	for _, drift := range []string{"subscription", "system", "relation", "other_table", "publication"} {
		t.Run(drift, func(t *testing.T) {
			tc, m, tgt, _ := newRecoveryCoord(t)
			require.NoError(t, tc.c.startCopyRecovery(context.Background(), m))
			switch drift {
			case "subscription":
				tgt.snapshot.SubscriptionOID++
			case "system":
				tgt.snapshot.SystemID = "different"
			case "relation":
				tgt.snapshot.Relations[1].OID++
			case "other_table":
				tgt.snapshot.Relations[0].State = "d"
			case "publication":
				tgt.snapshot.Publications = []string{"other"}
			}
			require.Error(t, tc.c.reconcileLocked(context.Background(), m))
			require.Equal(t, []string{"lock"}, tgt.actions)
		})
	}
}

func TestCopyRecoveryCannotAppearCaughtUp(t *testing.T) {
	tc, m, tgt, _ := newRecoveryCoord(t)
	require.NoError(t, tc.c.startCopyRecovery(context.Background(), m))
	// Detaching a broken table leaves only READY entries in pg_subscription_rel.
	st := &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 1, CaughtUp: true}
	p := tc.c.project(context.Background(), m, st)
	require.False(t, p.CaughtUp)
	tgt.status = st
	require.NoError(t, tc.c.reconcileLocked(context.Background(), m))
	require.Equal(t, PhaseCopying, m.Phase)
}

func TestCopyRecoveryCanRetryAfterSecondFailover(t *testing.T) {
	tc, m, tgt, src := newRecoveryCoord(t)
	ctx := context.Background()
	require.NoError(t, tc.c.startCopyRecovery(ctx, m))
	require.NoError(t, tc.c.reconcileLocked(ctx, m))
	require.NoError(t, tc.c.reconcileLocked(ctx, m))
	require.Equal(t, CopyRecoveryWait, m.CopyRecovery.Stage)
	// A fresh tablesync loses SYNCDONE after another crash, just like the first.
	tgt.snapshot.Relations[1].State = "f"
	require.NoError(t, tc.c.reconcileLocked(ctx, m))
	require.Equal(t, CopyRecoveryDetach, m.CopyRecovery.Stage)
	require.Contains(t, src.actions, "drop:"+copyRecoveryPublication(m))
	require.NoError(t, tc.c.reconcileLocked(ctx, m))
	require.Equal(t, CopyRecoveryAttach, m.CopyRecovery.Stage)
}

func TestCheckCopySnapshot(t *testing.T) {
	m := &Migration{ID: 1, Tables: []string{"public.a", "public.b"}}
	snapshot := func(edit func(*CopySnapshot)) *CopySnapshot {
		s := &CopySnapshot{
			SubscriptionOID: 5, SystemID: "9", SlotName: m.SubscriptionName(), Enabled: true,
			Relations: []CopyRelation{
				{Name: "public.a", OID: 10, State: "r", Ordinary: true},
				{Name: "public.b", OID: 20, State: "f", Ordinary: true},
			},
		}
		if edit != nil {
			edit(s)
		}
		return s
	}
	recovery := func(stage string, edit func(*CopyRecovery)) *CopyRecovery {
		r := &CopyRecovery{Stage: stage, SubscriptionOID: 5, SystemID: "9", Tables: []CopyRecoveryTable{{Name: "public.b", OID: 20}}}
		if edit != nil {
			edit(r)
		}
		return r
	}
	for _, tc := range []struct {
		name     string
		snapshot *CopySnapshot
		recovery *CopyRecovery
		want     string
	}{
		{name: "diagnosis", snapshot: snapshot(nil)},
		{name: "detach", snapshot: snapshot(nil), recovery: recovery(CopyRecoveryDetach, nil)},
		{name: "no snapshot", want: "identity or configuration changed"},
		{name: "disabled", snapshot: snapshot(func(s *CopySnapshot) { s.Enabled = false }), want: "identity or configuration changed"},
		{name: "other slot", snapshot: snapshot(func(s *CopySnapshot) { s.SlotName = "other" }), want: "identity or configuration changed"},
		{name: "subscription recreated", snapshot: snapshot(func(s *CopySnapshot) { s.SubscriptionOID = 6 }), recovery: recovery(CopyRecoveryDetach, nil), want: "subscription identity changed"},
		{name: "foreign selected table", snapshot: snapshot(nil), recovery: recovery(CopyRecoveryDetach, func(r *CopyRecovery) { r.Tables[0].Name = "public.other" }), want: "invalid selected relation"},
		{name: "selected twice", snapshot: snapshot(nil), recovery: recovery(CopyRecoveryDetach, func(r *CopyRecovery) { r.Tables = append(r.Tables, r.Tables[0]) }), want: "invalid selected relation"},
		{name: "selected without identity", snapshot: snapshot(nil), recovery: recovery(CopyRecoveryDetach, func(r *CopyRecovery) { r.Tables[0].OID = 0 }), want: "invalid selected relation"},
		{name: "unexpected relation", snapshot: snapshot(func(s *CopySnapshot) { s.Relations[0].Name = "public.other" }), want: "unexpected or unsupported relation"},
		{name: "duplicate relation", snapshot: snapshot(func(s *CopySnapshot) { s.Relations[1].Name = "public.a" }), want: "unexpected or unsupported relation"},
		{name: "partitioned relation", snapshot: snapshot(func(s *CopySnapshot) { s.Relations[1].Ordinary = false }), want: "unexpected or unsupported relation"},
		{name: "left FINISHEDCOPY", snapshot: snapshot(func(s *CopySnapshot) { s.Relations[1].State = "s" }), recovery: recovery(CopyRecoveryDetach, nil), want: "left FINISHEDCOPY"},
		{name: "relation replaced", snapshot: snapshot(func(s *CopySnapshot) { s.Relations[1].OID = 21 }), recovery: recovery(CopyRecoveryAttach, nil), want: "was replaced"},
		{name: "another table copying", snapshot: snapshot(func(s *CopySnapshot) { s.Relations[0].State = "d" }), recovery: recovery(CopyRecoveryAttach, nil), want: "another table is still copying"},
		{name: "missing in diagnosis", snapshot: snapshot(func(s *CopySnapshot) { s.Relations = s.Relations[:1] }), want: `relation "public.b" is missing`},
		{name: "detached table is expected missing", snapshot: snapshot(func(s *CopySnapshot) { s.Relations = s.Relations[:1] }), recovery: recovery(CopyRecoveryAttach, nil)},
		{name: "missing while waiting", snapshot: snapshot(func(s *CopySnapshot) { s.Relations = s.Relations[:1] }), recovery: recovery(CopyRecoveryWait, nil), want: `relation "public.b" is missing`},
		{name: "unselected table missing", snapshot: snapshot(func(s *CopySnapshot) { s.Relations = s.Relations[1:] }), recovery: recovery(CopyRecoveryAttach, nil), want: `relation "public.a" is missing`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkCopySnapshot(m, tc.snapshot, tc.recovery)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// recoveryAtStage runs a repair to the given stage so a failure can be injected
// into the step that follows.
func recoveryAtStage(t *testing.T, stage string) (*testCoord, *Migration, *recoveryTarget, *recoverySource) {
	t.Helper()
	tc, m, tgt, src := newRecoveryCoord(t)
	ctx := context.Background()
	require.NoError(t, tc.c.startCopyRecovery(ctx, m))
	for m.CopyRecovery.Stage != stage {
		require.NoError(t, tc.c.reconcileCopyRecovery(ctx, m))
	}
	src.actions, tgt.actions = nil, nil
	return tc, m, tgt, src
}

func TestCopyRecoveryReconcileReportsFailures(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		name   string
		stage  string
		inject func(*testCoord, *Migration, *recoveryTarget, *recoverySource)
		want   string
	}{
		{"outside initial copy", CopyRecoveryDetach, func(_ *testCoord, m *Migration, _ *recoveryTarget, _ *recoverySource) { m.Phase = PhaseImporting }, "outside an initial data copy"},
		{"snapshot", CopyRecoveryDetach, func(_ *testCoord, _ *Migration, t *recoveryTarget, _ *recoverySource) { t.snapshotErr = boom }, "boom"},
		{"identity drift", CopyRecoveryDetach, func(_ *testCoord, _ *Migration, t *recoveryTarget, _ *recoverySource) { t.snapshot.SlotName = "other" }, "identity or configuration changed"},
		{"publications changed", CopyRecoveryDetach, func(_ *testCoord, _ *Migration, t *recoveryTarget, _ *recoverySource) {
			t.snapshot.Publications = []string{"x"}
		}, "publications changed"},
		{"source unreachable", CopyRecoveryDetach, func(tc *testCoord, _ *Migration, _ *recoveryTarget, _ *recoverySource) {
			tc.c.newSource = func(context.Context, *backingconn.Conn) (migrationSource, error) { return nil, boom }
		}, "boom"},
		{"publication invalid", CopyRecoveryDetach, func(_ *testCoord, _ *Migration, _ *recoveryTarget, s *recoverySource) { s.pubErr = boom }, "boom"},
		{"main slot lost", CopyRecoveryDetach, func(_ *testCoord, _ *Migration, _ *recoveryTarget, s *recoverySource) { s.slotsErr = boom }, "boom"},
		{"detach: publication switch", CopyRecoveryDetach, func(_ *testCoord, _ *Migration, t *recoveryTarget, _ *recoverySource) { t.setErr = boom }, "boom"},
		{"detach: truncate", CopyRecoveryDetach, func(_ *testCoord, _ *Migration, t *recoveryTarget, _ *recoverySource) { t.truncateErr = boom }, "boom"},
		{"detach: save", CopyRecoveryDetach, func(tc *testCoord, _ *Migration, _ *recoveryTarget, _ *recoverySource) { tc.store.updateErr = boom }, "save table copy recovery"},
		{"attach: publication switch", CopyRecoveryAttach, func(_ *testCoord, _ *Migration, t *recoveryTarget, _ *recoverySource) { t.setErr = boom }, "boom"},
		{"attach: save", CopyRecoveryAttach, func(tc *testCoord, _ *Migration, _ *recoveryTarget, _ *recoverySource) { tc.store.updateErr = boom }, "save table copy recovery"},
		{"wait: original publication not attached", CopyRecoveryWait, func(_ *testCoord, m *Migration, t *recoveryTarget, _ *recoverySource) {
			t.snapshot.Publications = []string{copyRecoveryPublication(m)}
		}, "original publication is not attached"},
		{"wait: cleanup", CopyRecoveryWait, func(_ *testCoord, _ *Migration, t *recoveryTarget, s *recoverySource) {
			for i := range t.snapshot.Relations {
				t.snapshot.Relations[i].State = "r"
			}
			s.dropPubErr = boom
		}, "boom"},
		{"wait: save", CopyRecoveryWait, func(tc *testCoord, _ *Migration, t *recoveryTarget, _ *recoverySource) {
			for i := range t.snapshot.Relations {
				t.snapshot.Relations[i].State = "r"
			}
			tc.store.updateErr = boom
		}, "save table copy recovery"},
		{"unknown stage", CopyRecoveryWait, func(_ *testCoord, m *Migration, _ *recoveryTarget, _ *recoverySource) { m.CopyRecovery.Stage = "bogus" }, "unknown table copy recovery stage"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coord, m, tgt, src := recoveryAtStage(t, tc.stage)
			tc.inject(coord, m, tgt, src)
			err := coord.c.reconcileCopyRecovery(context.Background(), m)
			require.ErrorContains(t, err, tc.want)
		})
	}

	t.Run("nothing to reconcile", func(t *testing.T) {
		coord, m, _, _ := newRecoveryCoord(t)
		require.NoError(t, coord.c.reconcileCopyRecovery(context.Background(), m))
	})
}

func TestCopyRecoveryDiagnosisReportsFailures(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		name   string
		inject func(*testCoord, *Migration, *recoveryTarget, *recoverySource)
		want   string
	}{
		{"snapshot", func(_ *testCoord, _ *Migration, t *recoveryTarget, _ *recoverySource) { t.snapshotErr = boom }, "boom"},
		{"source unreachable", func(tc *testCoord, _ *Migration, _ *recoveryTarget, _ *recoverySource) {
			tc.c.newSource = func(context.Context, *backingconn.Conn) (migrationSource, error) { return nil, boom }
		}, "boom"},
		{"identity drift after lock", func(_ *testCoord, _ *Migration, t *recoveryTarget, _ *recoverySource) {
			cp := *t.snapshot
			cp.SlotName = "other"
			t.locked = &cp
		}, "identity or configuration changed"},
		{"publication invalid", func(_ *testCoord, _ *Migration, _ *recoveryTarget, s *recoverySource) { s.pubErr = boom }, "boom"},
		{"lock failure", func(_ *testCoord, _ *Migration, t *recoveryTarget, _ *recoverySource) { t.lockErr = boom }, "boom"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coord, m, tgt, src := newRecoveryCoord(t)
			tc.inject(coord, m, tgt, src)
			err := coord.c.startCopyRecovery(context.Background(), m)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, m.CopyRecovery)
		})
	}

	t.Run("replacing an earlier repair's publication fails", func(t *testing.T) {
		coord, m, tgt, src := recoveryAtStage(t, CopyRecoveryWait)
		for i := range tgt.snapshot.Relations {
			if tgt.snapshot.Relations[i].Name == "public.stuck" {
				tgt.snapshot.Relations[i].State = "f"
			}
		}
		src.dropPubErr = boom
		src.present = map[string]bool{}
		err := coord.c.reconcileCopyRecovery(context.Background(), m)
		require.ErrorIs(t, err, boom)
		require.Equal(t, CopyRecoveryWait, m.CopyRecovery.Stage, "the repair intent is kept")
	})
}
