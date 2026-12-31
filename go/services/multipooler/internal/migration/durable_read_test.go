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

package migration

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// errNotDurable is what the manager's wait returns when the standbys are not
// seen to hold what was read.
var errNotDurable = mterrors.New(mtrpcpb.Code_UNAVAILABLE, "the read is not known to be durable")

// refuseUnlessDurable makes the coordinator's wait succeed only while *durable
// is true. It runs the read first, as the manager's wait does.
func refuseUnlessDurable(durable *bool) func(context.Context, func() error) error {
	return func(_ context.Context, read func() error) error {
		if err := read(); err != nil {
			return err
		}
		if !*durable {
			return errNotDurable
		}
		return nil
	}
}

// sourceSteps returns the source-side steps in the call log.
func sourceSteps(log []string) []string {
	var out []string
	for _, step := range log {
		if strings.HasPrefix(step, "source.") {
			out = append(out, step)
		}
	}
	return out
}

// Every call that can change the source reads through the wait, and changes
// nothing when the wait fails.
func TestCoordinator_RefusesToActWithoutDurableState(t *testing.T) {
	for _, tc := range []struct {
		name  string
		phase Phase
		call  func(c *Coordinator) error
	}{
		{"reconcile", PhaseCompleting, func(c *Coordinator) error {
			_, err := c.Reconcile(context.Background())
			return err
		}},
		{"graceful drop", PhaseExporting, func(c *Coordinator) error {
			_, err := c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{})
			return err
		}},
		{"forced drop", PhaseExporting, func(c *Coordinator) error {
			_, err := c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{Force: true})
			return err
		}},
		{"start", PhaseCreated, func(c *Coordinator) error {
			_, err := c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionImport, ActivateOptions{})
			return err
		}},
		{"switch to import", PhaseExporting, func(c *Coordinator) error {
			_, err := c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionImport, ActivateOptions{})
			return err
		}},
		{"reseed", PhaseExporting, func(c *Coordinator) error {
			_, err := c.ReseedReverseLink(context.Background(), Ref{ID: testMigID})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCoord(t)
			c.seed(&Migration{Phase: tc.phase, Direction: directionOf(tc.phase), QuiesceApplied: true, PublicHadConnect: true})
			durable := false
			c.c.awaitDurable = refuseUnlessDurable(&durable)

			err := tc.call(c.c)
			require.ErrorIs(t, err, errNotDurable)
			require.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
			require.Empty(t, c.log, "nothing is changed on either side")
			require.Empty(t, c.dialed, "the source is not even opened")
			require.Zero(t, c.store.updates)
			require.Empty(t, c.store.deletes)
		})
	}
}

// A tick that finds no migration has nothing to act on, and does not wait.
func TestReconcile_WithoutMigrationsDoesNotWait(t *testing.T) {
	c := newTestCoord(t)
	waited := false
	c.c.awaitDurable = func(_ context.Context, read func() error) error {
		if err := read(); err != nil {
			return err
		}
		waited = true
		return errNotDurable
	}
	results, err := c.c.Reconcile(context.Background())
	require.NoError(t, err)
	require.Empty(t, results)
	require.False(t, waited)
}

// A graceful drop whose COMPLETING write fails at its commit: the commit may be
// visible on this primary without the standbys holding it. The next tick reads
// COMPLETING, and must not tear the source down on it while the standbys do not
// hold it. A failover to a standby would bring the migration back as
// EXPORTING, with its reverse subscription dropped on the source and CONNECT
// restored.
func TestDrop_FailedCompletingWriteLeavesTheSourceAlone(t *testing.T) {
	for _, tc := range []struct {
		name string
		wait bool
	}{
		{"with the wait", true},
		{"without the wait", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCoord(t)
			c.seed(&Migration{Phase: PhaseExporting, Direction: DirectionExport, QuiesceApplied: true, PublicHadConnect: true})
			c.src.subExists = true
			durable := true
			if tc.wait {
				c.c.awaitDurable = refuseUnlessDurable(&durable)
			}

			// The standbys stop acknowledging while the COMPLETING commit waits.
			c.store.updateErr = errors.New("context deadline exceeded")
			_, err := c.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{})
			require.ErrorContains(t, err, "context deadline exceeded")
			durable = false
			// The commit is then visible here: the fake store keeps the entry
			// DropMigration changed, as postgres does once the wait is cut short.
			c.store.updateErr = nil
			require.Equal(t, PhaseCompleting, c.store.migs[testMigID].Phase)

			_, err = c.c.Reconcile(context.Background())
			if !tc.wait {
				require.NoError(t, err)
				require.Contains(t, c.log, "source.DropSubscription", "without the wait the tick tears the source down")
				require.Contains(t, c.log, "source.GrantConnect")
				return
			}
			require.ErrorIs(t, err, errNotDurable)
			require.NotContains(t, sourceSteps(c.log), "source.DropSubscription")
			require.NotContains(t, sourceSteps(c.log), "source.GrantConnect")
			require.Empty(t, c.store.deletes)

			// Once the standbys hold it, the drop finishes.
			durable = true
			_, err = c.c.Reconcile(context.Background())
			require.NoError(t, err)
			require.Contains(t, c.log, "source.DropSubscription")
			require.Contains(t, c.log, "source.GrantConnect")
			require.Equal(t, []int64{testMigID}, c.store.deletes)
		})
	}
}

// commitLandsLaterQS is a fakeQS whose migration row changes phase when the
// test says a timed-out commit has landed.
type commitLandsLaterQS struct {
	fakeQS
}

func (q *commitLandsLaterQS) setPhase(phase Phase) {
	row := selectRow(1, "m", "2026-01-01T00:00:00Z")
	row.Values[1] = sqltypes.Value(phase)
	q.selectResult = &sqltypes.Result{Rows: []*sqltypes.Row{row}}
}

// A save that timed out can land after the reload that followed it: the backend
// keeps waiting for the standbys after the pooler gave up on it. A coordinator
// that read the old phase into its cache would keep acting on it. The reads it
// acts on go to postgres, so the next one sees the save.
func TestCoordinator_ASaveThatLandsAfterTheReloadIsSeen(t *testing.T) {
	qs := &commitLandsLaterQS{}
	qs.setPhase(PhaseExporting)
	qs.tx = &fakeTx{commitErr: errors.New("context deadline exceeded")}
	durable := true
	c := &Coordinator{store: NewStore(qs), awaitDurable: refuseUnlessDurable(&durable)}
	ctx := context.Background()

	m, err := c.getDurable(ctx, Ref{ID: 1})
	require.NoError(t, err)
	m.Phase = PhaseCompleting
	require.Error(t, c.store.Update(ctx, m))

	m, err = c.getDurable(ctx, Ref{ID: 1})
	require.NoError(t, err)
	require.Equal(t, PhaseExporting, m.Phase, "the commit has not landed yet")

	qs.setPhase(PhaseCompleting) // it lands
	m, err = c.getDurable(ctx, Ref{ID: 1})
	require.NoError(t, err)
	require.Equal(t, PhaseCompleting, m.Phase)

	// Display reads keep the cache.
	before := countQueries(&qs.fakeQS, selectMigrationSQL)
	_, err = c.store.GetByRef(ctx, Ref{ID: 1})
	require.NoError(t, err)
	require.Equal(t, before, countQueries(&qs.fakeQS, selectMigrationSQL))
}
