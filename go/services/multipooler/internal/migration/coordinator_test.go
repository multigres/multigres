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
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backingconn"
)

const testDSN = "host=src.example.com port=5432 user=repl password=s3cr3t dbname=appdb sslmode=disable"

// TestNewCoordinator covers the finding this guards against: NewCoordinator's
// wiring (store/target/newSource/now) had no test at all — a typo dropping one
// of its constructor args (e.g. forgetting to wire targetConnInfo through)
// would only surface much later, as a nil-dereference deep in a live call.
func TestNewCoordinator(t *testing.T) {
	tableGroupShards := func(context.Context, string) ([]string, error) { return []string{"0-inf"}, nil }
	targetConnInfo := func(string) (string, error) { return "host=target", nil }
	drainForImport := func(context.Context) error { return nil }
	releaseForExport := func(context.Context) error { return nil }
	awaitDurable := func(_ context.Context, read func() error) error { return read() }

	c := NewCoordinator(nil, slog.New(slog.DiscardHandler), tableGroupShards, targetConnInfo, awaitDurable, drainForImport, releaseForExport)

	require.NotNil(t, c.store)
	require.NotNil(t, c.target)
	require.NotNil(t, c.newSource)
	require.NotNil(t, c.now)
	require.NotNil(t, c.tableGroupShards)
	require.NotNil(t, c.targetConnInfo)
	require.NotNil(t, c.awaitDurable)
	require.NotNil(t, c.drainForImport)
	require.NotNil(t, c.releaseForExport)

	info, err := c.targetConnInfo("appdb")
	require.NoError(t, err)
	require.Equal(t, "host=target", info)
}

func TestActivateOptionsResolve(t *testing.T) {
	// Zero value fills in the server defaults.
	lag, wait := ActivateOptions{}.resolve()
	require.Equal(t, DefaultActivateMaxLagBytes, lag)
	require.Equal(t, DefaultActivateWaitTimeout, wait)

	// Explicit values are honored as-is.
	lag, wait = ActivateOptions{MaxLagBytes: 1 << 20, WaitTimeout: 5 * time.Second}.resolve()
	require.Equal(t, uint64(1<<20), lag)
	require.Equal(t, 5*time.Second, wait)

	// A value above the recommended ceiling is NOT refused — the ceiling is advisory
	// only (see the note on ActivateOptions.resolve), so it passes through unchanged.
	lag, _ = ActivateOptions{MaxLagBytes: MaxActivateMaxLagBytes + 1}.resolve()
	require.Equal(t, MaxActivateMaxLagBytes+1, lag)
}

func TestRedactConn(t *testing.T) {
	got := redactConn(&Connection{Name: "src", ConnInfo: infoOf(testDSN)})
	require.Equal(t, "src.example.com:5432/appdb", got)
	require.NotContains(t, got, "s3cr3t", "redaction must drop the password")
	require.NotContains(t, got, "repl", "redaction must drop the user")

	// A connection that is not valid yields empty.
	require.Equal(t, "", redactConn(&Connection{Name: "bad", ConnInfo: &backingconn.Conn{Hosts: []string{"h"}}}))
}

func TestPhaseRank(t *testing.T) {
	// Setup phases sort in linear order so resume can compare progress.
	require.Less(t, phaseRank(PhaseCreated), phaseRank(PhaseValidating))
	require.Less(t, phaseRank(PhaseValidating), phaseRank(PhaseSchemaCopy))
	require.Less(t, phaseRank(PhaseSchemaCopy), phaseRank(PhaseCreatePublication))
	require.Less(t, phaseRank(PhaseCreatePublication), phaseRank(PhaseCopying))
	require.Less(t, phaseRank(PhaseCopying), phaseRank(PhaseImporting))
	// Both steady streaming states share the same (highest linear) rank.
	require.Equal(t, phaseRank(PhaseImporting), phaseRank(PhaseExporting))
	// Non-linear phases sort high so they never re-run setup.
	require.Equal(t, 100, phaseRank(PhaseSwitchingToExport))
	require.Equal(t, 100, phaseRank(PhaseSwitchingToImport))
	require.Equal(t, 100, phaseRank(PhaseFailed))
}

func TestDirectionHelpers(t *testing.T) {
	// directionOf gives the current publisher; during a switch it is the side
	// still being drained (SWITCHING_TO_EXPORT is still importing).
	require.Equal(t, DirectionImport, directionOf(PhaseImporting))
	require.Equal(t, DirectionImport, directionOf(PhaseCopying))
	require.Equal(t, DirectionImport, directionOf(PhaseSwitchingToExport))
	require.Equal(t, DirectionExport, directionOf(PhaseExporting))
	require.Equal(t, DirectionExport, directionOf(PhaseSwitchingToImport))

	require.True(t, isStreaming(PhaseImporting))
	require.True(t, isStreaming(PhaseExporting))
	require.False(t, isStreaming(PhaseCopying))
	require.False(t, isStreaming(PhaseSwitchingToExport))

	require.Equal(t, PhaseSwitchingToExport, switchingPhase(DirectionExport))
	require.Equal(t, PhaseSwitchingToImport, switchingPhase(DirectionImport))
	require.Equal(t, PhaseExporting, streamingPhase(DirectionExport))
	require.Equal(t, PhaseImporting, streamingPhase(DirectionImport))
	require.Equal(t, DirectionExport, switchTarget(PhaseSwitchingToExport))
	require.Equal(t, DirectionImport, switchTarget(PhaseSwitchingToImport))
}

func TestEffectiveDirection(t *testing.T) {
	// PhaseCompleting carries no direction of its own: directionOf falls through to
	// the IMPORT default. That is the trap DropMigration hit — it overwrote the
	// phase to COMPLETING before draining/tearing down, so an EXPORT drop was
	// misrouted as an IMPORT one. effectiveDirection guards against it by reading
	// the direction persisted on the row.
	require.Equal(t, DirectionImport, directionOf(PhaseCompleting),
		"directionOf(COMPLETING) is the lossy default that the persisted Direction exists to override")

	// A completing migration reports its persisted direction, not the phase default.
	require.Equal(t, DirectionExport,
		(&Migration{Phase: PhaseCompleting, Direction: DirectionExport}).effectiveDirection())
	require.Equal(t, DirectionImport,
		(&Migration{Phase: PhaseCompleting, Direction: DirectionImport}).effectiveDirection())

	// With no persisted direction (a row written before the column existed), fall
	// back to the phase — authoritative for every non-completing phase.
	require.Equal(t, DirectionExport, (&Migration{Phase: PhaseExporting}).effectiveDirection())
	require.Equal(t, DirectionImport, (&Migration{Phase: PhaseImporting}).effectiveDirection())
}

func TestProject(t *testing.T) {
	store := newFakeStore()
	store.conns[1] = &Connection{ID: 1, Name: "src", ConnInfo: infoOf(testDSN)}
	c := &Coordinator{store: store}
	ctx := context.Background()
	now := time.Now()
	m := &Migration{
		ID:             123,
		Name:           "nightly",
		ConnectionID:   1,
		TargetDatabase: "appdb",
		TargetShard:    "0",
		Phase:          PhaseImporting,
		Tables:         []string{"public.orders"},
		LastError:      "",
		CreatedAt:      now,
	}

	// Without live status.
	p := c.project(ctx, m, nil)
	require.Equal(t, int64(123), p.ID)
	require.Equal(t, "nightly", p.Name)
	require.Equal(t, "src", p.ConnectionName)
	require.Equal(t, "src.example.com:5432/appdb", p.Source)
	require.NotContains(t, p.Source, "s3cr3t", "projection must never carry the password")
	require.Equal(t, "mt_pub_123", p.PublicationName)
	require.Equal(t, "mt_sub_123", p.SubscriptionName)
	require.Equal(t, PhaseImporting, p.Phase)
	require.Equal(t, DirectionImport, p.ActiveDirection, "active_direction is derived from the phase")
	require.False(t, p.CaughtUp)

	// With live status merged in.
	p = c.project(ctx, m, &SubscriptionStatus{
		TotalRelations: 3, ReadyRelations: 3, CaughtUp: true,
		ReceivedLSN: "0/16B3D80", LatestEndLSN: "0/16B3D80",
	})
	require.EqualValues(t, 3, p.TotalRelations)
	require.EqualValues(t, 3, p.ReadyRelations)
	require.True(t, p.CaughtUp)
	require.Equal(t, "0/16B3D80", p.ReceivedLSN)
}
