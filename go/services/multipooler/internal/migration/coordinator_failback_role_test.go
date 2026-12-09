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
	tc.src.info = &SourceInfo{ServerVersionNum: 140000, CanCreateSubscription: true}
	tc.src.ensureRoleErr = errors.New("needs every migrated table to have one owner")
	m := tc.seed(&Migration{Phase: PhaseExporting, Tables: []string{"public.orders"}})
	tc.src.subExists = false

	err := tc.c.ensureReverseExportLink(context.Background(), m)

	require.ErrorContains(t, err, "one owner")
	require.NotContains(t, tc.log, "source.CreateSubscription", "never fall back to a subscription a superuser owns")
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
