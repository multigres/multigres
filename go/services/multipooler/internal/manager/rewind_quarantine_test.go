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

package manager

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

// statefulPgctldClient is mockPgctldClient with Start and Stop changing what
// Status reports, so consecutive monitor ticks see the effect of earlier ones.
type statefulPgctldClient struct {
	*mockPgctldClient
	stopError error
}

func (c statefulPgctldClient) Start(context.Context, *pgctldpb.StartRequest, ...grpc.CallOption) (*pgctldpb.StartResponse, error) {
	c.statusResponse.Status = pgctldpb.ServerStatus_RUNNING
	return &pgctldpb.StartResponse{}, nil
}

func (c statefulPgctldClient) Stop(context.Context, *pgctldpb.StopRequest, ...grpc.CallOption) (*pgctldpb.StopResponse, error) {
	if c.stopError != nil {
		return nil, c.stopError
	}
	c.statusResponse.Status = pgctldpb.ServerStatus_STOPPED
	return &pgctldpb.StopResponse{}, nil
}

// newDivergedStandby returns a manager for a running standby that suspects its
// WAL diverged and whose leader is rewind-ready.
func newDivergedStandby(t *testing.T) (*MultipoolerManager, *mockPgctldClient, *fakeClock) {
	t.Helper()
	db := mock.NewQueryService()
	// A config reload waits for the load time to advance, so hand out an
	// increasing value on each read.
	for i := range 200 {
		db.AddQueryPatternOnce("pg_conf_load_time",
			mock.MakeQueryResult([]string{"date_part"}, [][]any{{strconv.Itoa(i)}}))
	}
	db.AddQueryPattern("SELECT pg_reload_conf", mock.MakeQueryResult([]string{"pg_reload_conf"}, [][]any{{true}}))
	expectRewindPositionFloorMocks(db)
	pm, _, source := newRewindFloorManager(t, db)
	client := &mockPgctldClient{
		statusResponse: &pgctldpb.StatusResponse{Status: pgctldpb.ServerStatus_RUNNING, WalWrapperVersion: 1},
	}
	pm.pgctldClient = statefulPgctldClient{mockPgctldClient: client}
	clock := newFakeClock()
	pm.nowFn = clock.now
	pm.unrecoverableTimeout = 5 * time.Minute

	withLock(t, pm, func(ctx context.Context) {
		require.NoError(t, pm.consensusMgr.RecordTermPrimary(ctx, &clustermetadatapb.ReplicationPrimary{
			Position: &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{
				RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
				LeaderId:   source.Id,
			}},
			Primary:     &clustermetadatapb.PoolerAddress{Id: source.Id, Host: source.Hostname, PostgresPort: 5433},
			RewindReady: true,
		}))
		_, err := pm.consensusMgr.SetSuspectedDivergence(ctx, true)
		require.NoError(t, err)
	})
	return pm, client, clock
}

// attemptRewind runs one rewind attempt followed by the idle ticks while it
// backs off, then advances the clock a minute.
func attemptRewind(t *testing.T, pm *MultipoolerManager, clock *fakeClock) {
	t.Helper()
	pm.consensusMgr.ResetRewindBackoff()
	for range 3 {
		_, err := pm.monitorPostgresIteration(t.Context())
		require.NoError(t, err)
	}
	clock.advance(time.Minute)
}

// A rewind that keeps failing must quarantine the pooler, although postgres is
// running again between the attempts.
func TestMonitor_FailingRewindQuarantines(t *testing.T) {
	tests := []struct {
		name        string
		stopError   error
		rewindError error
	}{
		{name: "pg_rewind fails", rewindError: errors.New("could not find previous WAL record")},
		// Fails before the rewind sentinel is written.
		{name: "stopping postgres fails", stopError: errors.New("stop failed")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pm, client, clock := newDivergedStandby(t)
			client.pgRewindError = tc.rewindError
			pm.pgctldClient = statefulPgctldClient{mockPgctldClient: client, stopError: tc.stopError}

			// One rewind attempt a minute, with idle ticks while it backs off.
			for range 10 {
				attemptRewind(t, pm, clock)
			}

			assert.Equal(t, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_QUARANTINED,
				pm.record.Snapshot().GetLifecycleStatus().GetStatus())
		})
	}
}

// An admin who stopped replication must not get the standby quarantined: the
// rewind cannot complete until replication is started again.
func TestMonitor_PausedReplicationDoesNotQuarantine(t *testing.T) {
	pm, client, clock := newDivergedStandby(t)
	client.pgRewindError = errors.New("could not connect to source")
	attemptRewind(t, pm, clock)
	attemptRewind(t, pm, clock)
	attempted := len(client.pgRewindReqs)
	require.Positive(t, pm.unrecoverableFailedAttempts)

	pm.walReceiverManuallyStopped.Store(true)
	for range 10 {
		attemptRewind(t, pm, clock)
	}

	assert.Len(t, client.pgRewindReqs, attempted, "no rewind while replication is stopped")
	assert.Zero(t, pm.unrecoverableFailedAttempts, "the pause ends the failure streak")
	assert.NotEqual(t, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_QUARANTINED,
		pm.record.Snapshot().GetLifecycleStatus().GetStatus())
}

// A successful rewind ends the failure streak at once, so that a later failure
// is not added to the earlier ones.
func TestMonitor_SuccessfulRewindResetsFailureStreak(t *testing.T) {
	pm, client, clock := newDivergedStandby(t)
	client.pgRewindError = errors.New("could not connect to source")
	attemptRewind(t, pm, clock)
	attemptRewind(t, pm, clock)
	require.Positive(t, pm.unrecoverableFailedAttempts)

	client.pgRewindError = nil
	pm.consensusMgr.ResetRewindBackoff()
	// A tick may be spent reconciling serving state before the one that rewinds.
	for range 3 {
		_, err := pm.monitorPostgresIteration(t.Context())
		require.NoError(t, err)
		if !pm.consensusMgr.SuspectedDivergence() {
			break
		}
	}

	require.False(t, pm.consensusMgr.SuspectedDivergence(), "the rewind must have succeeded")
	assert.Zero(t, pm.unrecoverableFailedAttempts)
}
