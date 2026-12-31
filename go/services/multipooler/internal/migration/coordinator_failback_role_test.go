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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The reverse subscription goes to the fail-back apply role before
// PostgreSQL 16, on both paths that create it, and stays with the DSN role
// from 16 on.
func TestReverseSubscription_ApplyRoleByServerVersion(t *testing.T) {
	create := map[string]func(tc *testCoord, m *Migration) error{
		"reattach": func(tc *testCoord, m *Migration) error {
			tc.src.subExists = false
			return tc.c.ensureReverseExportLink(context.Background(), m)
		},
		"reseed": func(tc *testCoord, m *Migration) error {
			tc.src.subExists = true
			tc.tgt.slotReady = false
			_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})
			return err
		},
	}
	for path, run := range create {
		t.Run(path+" before PostgreSQL 16", func(t *testing.T) {
			tc := newTestCoord(t)
			tc.src.info = &SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}
			m := tc.seed(&Migration{Phase: PhaseExporting, Tables: []string{"public.orders"}})

			require.NoError(t, run(tc, m))

			ensure := logIndex(tc.log, "source.EnsureFailbackApplyRole")
			subscribe := logIndex(tc.log, "source.CreateSubscription")
			require.NotEqual(t, -1, ensure, "the apply role must exist before the subscription is handed to it")
			require.Less(t, ensure, subscribe)
			require.Equal(t, "mt_failback_1", tc.src.createSubApplyRole)
		})
		t.Run(path+" before PostgreSQL 16, superuser-owned tables", func(t *testing.T) {
			tc := newTestCoord(t)
			tc.src.info = &SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}
			tc.src.failbackOwnerSuper = true
			m := tc.seed(&Migration{Phase: PhaseExporting, Tables: []string{"public.orders"}})

			require.NoError(t, run(tc, m))

			require.Contains(t, tc.log, "source.CreateSubscription")
			require.NotContains(t, tc.log, "source.EnsureFailbackApplyRole", "code on superuser-owned tables already runs as a superuser")
			require.Empty(t, tc.src.createSubApplyRole)
		})
		t.Run(path+" on PostgreSQL 16", func(t *testing.T) {
			tc := newTestCoord(t)
			tc.src.info = &SourceInfo{ServerVersionNum: 160000, CanCreateSubscription: true}
			m := tc.seed(&Migration{Phase: PhaseExporting, Tables: []string{"public.orders"}})

			require.NoError(t, run(tc, m))

			require.Contains(t, tc.log, "source.CreateSubscription")
			require.NotContains(t, tc.log, "source.EnsureFailbackApplyRole", "16 applies as the table owner, so no apply role is needed")
			require.Empty(t, tc.src.createSubApplyRole)
		})
	}
}

func TestReverseSubscription_ApplyRoleRefusedCreatesNoSubscription(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.info = &SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}
	tc.src.ensureRoleErr = errors.New("needs every migrated table to have one owner")
	m := tc.seed(&Migration{Phase: PhaseExporting, Tables: []string{"public.orders"}})
	tc.src.subExists = false

	err := tc.c.ensureReverseExportLink(context.Background(), m)

	require.ErrorContains(t, err, "one owner")
	require.NotContains(t, tc.log, "source.CreateSubscription", "never fall back to a subscription a superuser owns")
}

// A failed CreateSubscription leaves the apply role for the retry, which
// resets it.
func TestReverseSubscription_CreateFailureSurfacesAndKeepsTheRole(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.info = &SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}
	tc.src.createSubErr = errors.New("could not connect to the publisher")
	m := tc.seed(&Migration{Phase: PhaseExporting, Tables: []string{"public.orders"}})
	tc.src.subExists = false

	err := tc.c.ensureReverseExportLink(context.Background(), m)

	require.ErrorContains(t, err, "could not connect to the publisher")
	require.Less(t, logIndex(tc.log, "source.EnsureFailbackApplyRole"), logIndex(tc.log, "source.CreateSubscription"))
	require.NotContains(t, tc.log, "source.DropFailbackApplyRole")
}

func TestReverseSubscription_VersionReadErrorCreatesNoSubscription(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.infoErr = errors.New("connection reset")
	m := tc.seed(&Migration{Phase: PhaseExporting, Tables: []string{"public.orders"}})
	tc.src.subExists = false

	require.ErrorContains(t, tc.c.ensureReverseExportLink(context.Background(), m), "connection reset")
	require.NotContains(t, tc.log, "source.CreateSubscription")
}

func TestTeardown_DropsFailbackApplyRole(t *testing.T) {
	for _, dir := range []Direction{DirectionExport, DirectionImport} {
		t.Run(string(dir), func(t *testing.T) {
			tc := newTestCoord(t)
			m := tc.seed(&Migration{Phase: PhaseCompleting, Direction: dir})

			tc.c.teardown(context.Background(), m, dir)

			drop := logIndex(tc.log, "source.DropFailbackApplyRole")
			require.NotEqual(t, -1, drop)
			if dir == DirectionExport {
				require.Less(t, logIndex(tc.log, "source.DropSubscription"), drop, "the role cannot be dropped while it owns the subscription")
			}
		})
	}
}

// A failed role drop is logged, and the rest of the teardown still runs.
func TestTeardown_ContinuesPastAFailedRoleDrop(t *testing.T) {
	for _, tt := range []struct {
		dir   Direction
		after []string
	}{
		{DirectionExport, []string{"source.GrantConnect", "target.DropPublication", "target.DropLogicalSlot"}},
		{DirectionImport, []string{"source.GrantConnect", "source.DropPublication"}},
	} {
		t.Run(string(tt.dir), func(t *testing.T) {
			tc := newTestCoord(t)
			tc.src.dropRoleErr = errors.New("role owns objects in another database")
			m := tc.seed(&Migration{Phase: PhaseCompleting, Direction: tt.dir, QuiesceApplied: true, PublicHadConnect: true})

			tc.c.teardown(context.Background(), m, tt.dir)

			require.Contains(t, tc.log, "source.DropFailbackApplyRole")
			for _, step := range tt.after {
				require.Contains(t, tc.log, step)
			}
		})
	}
}

// The role cannot be dropped while it owns the subscription, so a switch back
// to IMPORT that fails to drop the subscription leaves the role alone.
func TestDeactivate_KeepsTheRoleWhenTheSubscriptionDropFails(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.drainForImport = func(context.Context) error { return nil }
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = true
	tc.src.dropSubErr = errors.New("connection reset")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})

	require.ErrorContains(t, err, "connection reset")
	require.NotContains(t, tc.log, "source.DropFailbackApplyRole")
}

// Dropping the apply role is cleanup: a failure must not hold up handing
// writes back to the source.
func TestDeactivate_DropsFailbackApplyRoleBestEffort(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.drainForImport = func(context.Context) error { return nil }
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = true
	tc.src.dropRoleErr = errors.New("role owns objects in another database")

	proj, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})

	require.NoError(t, err)
	require.Equal(t, PhaseImporting, proj.Phase)
	require.Less(t, logIndex(tc.log, "source.DropSubscription"), logIndex(tc.log, "source.DropFailbackApplyRole"))
}

// Before PostgreSQL 16 a switch to EXPORT refuses tables the apply role cannot
// apply to before it quiesces the source, so a refused switch leaves IMPORT
// serving.
func TestSetDirection_ExportRefusesTablesTheApplyRoleCannotApplyTo(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.info = &SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}
	tc.src.failbackOwnerErr = errors.New("needs every migrated table to have one owner, found a, b")
	m := tc.seed(&Migration{Phase: PhaseImporting})

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{})

	require.ErrorContains(t, err, "cannot switch to EXPORT: needs every migrated table to have one owner")
	require.NotContains(t, tc.log, "source.SetReadOnly(true)")
	require.Equal(t, PhaseImporting, tc.store.migs[m.ID].Phase)
}

func TestSetDirection_ExportChecksTableOwnersOnlyBeforePostgres16(t *testing.T) {
	for _, tt := range []struct {
		version int
		checked bool
	}{{150008, true}, {160000, false}} {
		tc := newTestCoord(t)
		tc.src.info = &SourceInfo{ServerVersionNum: tt.version, CanCreateSubscription: true}
		m := tc.seed(&Migration{Phase: PhaseImporting})

		require.NoError(t, tc.c.checkExportPreconditions(context.Background(), m))
		require.Equal(t, tt.checked, logIndex(tc.log, "source.FailbackTableOwner") != -1, "server_version_num %d", tt.version)
	}
}

// A reseed drops the old link before it creates the new one, so it refuses
// tables the apply role cannot apply to before dropping anything.
func TestReseedReverseLink_RefusesTablesBeforeDroppingTheLink(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.info = &SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}
	tc.src.failbackOwnerErr = errors.New("cannot apply to tables owned by a superuser")
	tc.src.subExists = true
	tc.tgt.slotReady = false
	m := tc.seed(&Migration{Phase: PhaseExporting})

	_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})

	require.ErrorContains(t, err, "cannot reseed the reverse export link: cannot apply to tables owned by a superuser")
	require.NotContains(t, tc.log, "source.DropSubscription")
	require.NotContains(t, tc.log, "target.DropLogicalSlot")
	require.Empty(t, tc.store.migs[m.ID].ReverseLinkError, "nothing was started, so no reseed is recorded")
}

func TestReseedReverseLink_VersionReadFailureDropsNothing(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.infoErr = errors.New("connection reset")
	tc.src.subExists = true
	tc.tgt.slotReady = false
	m := tc.seed(&Migration{Phase: PhaseExporting})

	_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})

	require.ErrorContains(t, err, "connection reset")
	require.NotContains(t, tc.log, "source.DropSubscription")
	require.NotContains(t, tc.log, "target.DropLogicalSlot")
	require.Empty(t, tc.store.migs[m.ID].ReverseLinkError)
}

func TestReseedReverseLink_ChecksTableOwnersOnlyBeforePostgres16(t *testing.T) {
	for _, tt := range []struct {
		version int
		checked bool
	}{{150008, true}, {160000, false}} {
		tc := newTestCoord(t)
		tc.src.info = &SourceInfo{ServerVersionNum: tt.version, CanCreateSubscription: true}
		tc.src.subExists = true
		tc.tgt.slotReady = false
		m := tc.seed(&Migration{Phase: PhaseExporting})

		_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})

		require.NoError(t, err)
		require.Equal(t, tt.checked, logIndex(tc.log, "source.FailbackTableOwner") != -1, "server_version_num %d", tt.version)
	}
}

// A reverse subscription created before the apply role existed is owned by a
// superuser. The link still works, so this only warns, once.
func TestEnsureReverseExportLink_WarnsOnceAboutASuperuserOwnedSubscription(t *testing.T) {
	tc := newTestCoord(t)
	logs := captureLogs(tc)
	tc.src.info = &SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}
	tc.src.subExists = true
	tc.src.subOwner, tc.src.subOwnerSuper = "postgres", true
	m := tc.seed(&Migration{Phase: PhaseExporting})

	require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))
	require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))

	require.Equal(t, 1, strings.Count(logs.String(), "applies changes as a superuser"))
	require.Contains(t, logs.String(), "owner=postgres")
	require.Equal(t, 1, strings.Count(strings.Join(tc.log, ","), "source.SubscriptionOwner"), "the owner is read once per migration")
}

// A failed read is not a check: the next tick reads again.
func TestEnsureReverseExportLink_OwnerCheckRetriesAFailedRead(t *testing.T) {
	for name, fail := range map[string]func(s *fakeSource, err error){
		"owner read":       func(s *fakeSource, err error) { s.subOwnerErr = err },
		"table owner read": func(s *fakeSource, err error) { s.failbackOwnerErr = err },
	} {
		t.Run(name, func(t *testing.T) {
			tc := newTestCoord(t)
			logs := captureLogs(tc)
			tc.src.info = &SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}
			tc.src.subExists = true
			tc.src.subOwner, tc.src.subOwnerSuper = "postgres", true
			m := tc.seed(&Migration{Phase: PhaseExporting})

			fail(tc.src, errors.New("connection reset"))
			require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))
			require.NotContains(t, logs.String(), "applies changes as a superuser")

			fail(tc.src, nil)
			require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))
			require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))
			require.Equal(t, 1, strings.Count(logs.String(), "applies changes as a superuser"))
			require.Equal(t, 2, strings.Count(strings.Join(tc.log, ","), "source.SubscriptionOwner"), "read again after the failure, then not again")
		})
	}
}

// Tables the apply role could not take over still get the warning, with what
// to fix before the switch that recreates the subscription.
func TestEnsureReverseExportLink_WarnsWithTheTablesRefusal(t *testing.T) {
	tc := newTestCoord(t)
	logs := captureLogs(tc)
	tc.src.info = &SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}
	tc.src.subExists = true
	tc.src.subOwner, tc.src.subOwnerSuper = "postgres", true
	tc.src.failbackOwnerErr = &failbackTablesRefusedError{msg: "needs every migrated table to have one owner"}
	m := tc.seed(&Migration{Phase: PhaseExporting})

	require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))

	require.Contains(t, logs.String(), "applies changes as a superuser")
	require.Contains(t, logs.String(), `tables_error="needs every migrated table to have one owner"`)
}

func TestEnsureReverseExportLink_OwnerCheckIsQuietWhenNotNeeded(t *testing.T) {
	for name, setup := range map[string]func(*fakeSource){
		"demoted owner": func(s *fakeSource) { s.subOwner = "mt_failback_1" },
		"superuser-owned tables": func(s *fakeSource) {
			s.subOwner, s.subOwnerSuper, s.failbackOwnerSuper = "postgres", true, true
		},
		"PostgreSQL 16":      func(s *fakeSource) { s.info.ServerVersionNum = 160000; s.subOwner, s.subOwnerSuper = "postgres", true },
		"owner read fails":   func(s *fakeSource) { s.subOwnerErr = errors.New("connection reset") },
		"version read fails": func(s *fakeSource) { s.infoErr = errors.New("connection reset") },
	} {
		t.Run(name, func(t *testing.T) {
			tc := newTestCoord(t)
			logs := captureLogs(tc)
			tc.src.info = &SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}
			tc.src.subExists = true
			setup(tc.src)
			m := tc.seed(&Migration{Phase: PhaseExporting})

			require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m), "the link works, so the check never fails it")
			require.NotContains(t, logs.String(), "applies changes as a superuser")
		})
	}
}

// With the slot not ready the link is degraded, and only that is reported.
func TestEnsureReverseExportLink_DegradedLinkSkipsTheOwnerCheck(t *testing.T) {
	tc := newTestCoord(t)
	logs := captureLogs(tc)
	tc.src.info = &SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}
	tc.src.subExists = true
	tc.src.subOwner, tc.src.subOwnerSuper = "postgres", true
	tc.tgt.slotReady = false
	m := tc.seed(&Migration{Phase: PhaseExporting})

	_ = tc.c.ensureReverseExportLink(context.Background(), m)

	require.NotContains(t, tc.log, "source.SubscriptionOwner")
	require.NotContains(t, logs.String(), "applies changes as a superuser")
}

// Creating a migration warns about tables the switch to EXPORT will refuse,
// which can be long after the IMPORT has finished.
func TestCreateMigration_WarnsAboutTablesExportWillRefuse(t *testing.T) {
	for _, tt := range []struct {
		name string
		info SourceInfo
		warn bool
	}{
		{"PostgreSQL 15", SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: true}, true},
		{"PostgreSQL 16", SourceInfo{ServerVersionNum: 160000, CanCreateSubscription: true}, false},
		{"no EXPORT at all", SourceInfo{ServerVersionNum: 150008, CanCreateSubscription: false}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tc := newTestCoord(t)
			logs := captureLogs(tc)
			tc.src.validateInfo = &tt.info
			tc.src.failbackOwnerErr = &failbackTablesRefusedError{msg: "cannot apply to tables that force row-level security: public.orders"}

			_, err := tc.c.CreateMigration(context.Background(), CreateParams{
				SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"},
			})

			require.NoError(t, err, "a warning, not a refusal")
			require.Equal(t, tt.warn, strings.Contains(logs.String(), "EXPORT (fail-back) will be refused for these tables"), logs.String())
			if tt.warn {
				require.Contains(t, logs.String(), "force row-level security: public.orders")
			}
		})
	}
}
