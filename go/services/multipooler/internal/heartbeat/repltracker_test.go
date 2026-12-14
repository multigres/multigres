// Copyright 2025 Supabase, Inc.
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

package heartbeat

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReplTrackerStartWriting(t *testing.T) {
	queryService := mock.NewQueryService()

	queryService.AddQueryPattern("INSERT INTO multigres", mock.MakeQueryResult([]string{}, [][]any{}))

	logger := slog.Default()
	shardID := []byte("test-shard")
	poolerID := "test-pooler"

	rt := NewReplTracker(queryService, logger, shardID, poolerID, 250)
	defer rt.Close()

	assert.False(t, rt.isWritingHeartbeats())
	assert.False(t, rt.hw.IsOpen())

	require.NoError(t, rt.OnStateChange(t.Context(),
		servingstate.State{Routing: servingstate.RoutingState{Role: servingstate.RoutingRolePrimary}}))
	assert.True(t, rt.isWritingHeartbeats())
	assert.True(t, rt.hw.IsOpen())

	// Wait for some heartbeats to be written
	time.Sleep(1 * time.Second)

	assert.Greater(t, rt.Writes(), int64(0))
	assert.EqualValues(t, 0, rt.WriteErrors())
}

func TestReplTrackerStopWriting(t *testing.T) {
	queryService := mock.NewQueryService()

	queryService.AddQueryPattern("INSERT INTO multigres", mock.MakeQueryResult([]string{}, [][]any{}))
	queryService.AddQueryPattern("SELECT ts, pg_last_wal_receive_lsn.*FROM multigres", mock.MakeQueryResult(
		[]string{"ts", "receive_lsn"},
		[][]any{{time.Now().Add(-5 * time.Second).UnixNano(), "0/16E5D38"}},
	))

	logger := slog.Default()
	shardID := []byte("test-shard")
	poolerID := "test-pooler"

	rt := NewReplTracker(queryService, logger, shardID, poolerID, 250)
	defer rt.Close()

	require.NoError(t, rt.OnStateChange(t.Context(),
		servingstate.State{Routing: servingstate.RoutingState{Role: servingstate.RoutingRolePrimary}}))
	assert.True(t, rt.isWritingHeartbeats())
	assert.True(t, rt.hw.IsOpen())

	// Wait for some heartbeats
	time.Sleep(1 * time.Second)
	assert.Greater(t, rt.Writes(), int64(0))

	require.NoError(t, rt.OnStateChange(t.Context(),
		servingstate.State{Routing: servingstate.RoutingState{Role: servingstate.RoutingRoleReplica}}))
	assert.False(t, rt.isWritingHeartbeats())
	assert.False(t, rt.hw.IsOpen())

	// Capture writes count immediately after stopping to avoid race
	lastWrites := rt.Writes()

	// Wait and verify no more writes happen
	time.Sleep(1 * time.Second)
	assert.EqualValues(t, lastWrites, rt.Writes())
}

func TestReplTrackerEnableHeartbeat(t *testing.T) {
	queryService := mock.NewQueryService()

	queryService.AddQueryPattern("INSERT INTO multigres", mock.MakeQueryResult([]string{}, [][]any{}))

	logger := slog.Default()
	shardID := []byte("test-shard")
	poolerID := "test-pooler"

	rt := NewReplTracker(queryService, logger, shardID, poolerID, 250)
	defer rt.Close()

	rt.hw.Open()
	defer rt.hw.Close()

	// Manually enable writes
	rt.EnableHeartbeat(true)

	// Wait for heartbeats
	time.Sleep(1 * time.Second)
	assert.Greater(t, rt.Writes(), int64(0))

	// Disable writes
	rt.EnableHeartbeat(false)

	// Capture writes count immediately after stopping to avoid race
	lastWrites := rt.Writes()

	// Wait and verify no more writes
	time.Sleep(1 * time.Second)
	assert.EqualValues(t, lastWrites, rt.Writes())

	// Re-enable writes
	rt.EnableHeartbeat(true)

	// Wait and verify writes resume
	time.Sleep(1 * time.Second)
	assert.Greater(t, rt.Writes(), lastWrites)
}

// TestReplTrackerOnStateChangeGating verifies the writer runs exactly when this
// pooler is the writable leader (RoutingRolePrimary) — independent of serving
// status. The routing role folds in both the consensus-leader and out-of-recovery
// facts, so a non-writable pooler must NOT run the writer (writes would fail on a
// read-only standby). Serving status is deliberately ignored: heartbeats are an
// internal signal (write-path proof + replica lag), so they keep flowing on a
// writable primary even while user serving is paused (DRAINING/DISABLED).
func TestReplTrackerOnStateChangeGating(t *testing.T) {
	tests := []struct {
		name          string
		routingRole   servingstate.RoutingRole
		servingStatus clustermetadatapb.PoolerServingStatus
		wantWriting   bool
	}{
		{
			name:          "writable leader, serving -> writer runs",
			routingRole:   servingstate.RoutingRolePrimary,
			servingStatus: clustermetadatapb.PoolerServingStatus_SERVING,
			wantWriting:   true,
		},
		{
			name:          "not the writable leader, serving -> writer stays off",
			routingRole:   servingstate.RoutingRoleReplica,
			servingStatus: clustermetadatapb.PoolerServingStatus_SERVING,
			wantWriting:   false,
		},
		{
			name:          "writable leader but draining -> writer still runs (heartbeats are serving-independent)",
			routingRole:   servingstate.RoutingRolePrimary,
			servingStatus: clustermetadatapb.PoolerServingStatus_DRAINING,
			wantWriting:   true,
		},
		{
			name:          "writable leader but disabled -> writer still runs (heartbeats are serving-independent)",
			routingRole:   servingstate.RoutingRolePrimary,
			servingStatus: clustermetadatapb.PoolerServingStatus_DISABLED,
			wantWriting:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queryService := mock.NewQueryService()
			queryService.AddQueryPattern("INSERT INTO multigres", mock.MakeQueryResult([]string{}, [][]any{}))
			queryService.AddQueryPattern("SELECT ts, pg_last_wal_receive_lsn.*FROM multigres", mock.MakeQueryResult(
				[]string{"ts", "receive_lsn"},
				[][]any{{time.Now().Add(-5 * time.Second).UnixNano(), "0/16E5D38"}},
			))

			rt := NewReplTracker(queryService, slog.Default(), []byte("test-shard"), "test-pooler", 250)
			defer rt.Close()

			err := rt.OnStateChange(context.Background(), servingstate.State{Routing: servingstate.RoutingState{Role: tt.routingRole}, ServingStatus: tt.servingStatus})
			assert.NoError(t, err)
			assert.Equal(t, tt.wantWriting, rt.isWritingHeartbeats())
			assert.Equal(t, tt.wantWriting, rt.hw.IsOpen(), "writer is open iff this tracker is writing heartbeats")
			assert.Equal(t, !tt.wantWriting, rt.hr.IsOpen(), "reader runs whenever the writer does not")
		})
	}
}

// TestReplTrackerOnStateChangeIdempotent verifies repeated OnStateChange
// notifications with the same writability don't needlessly close and reopen
// the running component. The state manager re-notifies on every fanout
// (including rule-only bumps that don't change writability), so without this
// the reader/writer would flap on every reconciliation tick.
func TestReplTrackerOnStateChangeIdempotent(t *testing.T) {
	queryService := mock.NewQueryService()
	queryService.AddQueryPattern("INSERT INTO multigres", mock.MakeQueryResult([]string{}, [][]any{}))
	queryService.AddQueryPattern("SELECT ts, pg_last_wal_receive_lsn.*FROM multigres", mock.MakeQueryResult(
		[]string{"ts", "receive_lsn"},
		[][]any{{time.Now().Add(-5 * time.Second).UnixNano(), "0/16E5D38"}},
	))

	rt := NewReplTracker(queryService, slog.Default(), []byte("test-shard"), "test-pooler", 250)
	defer rt.Close()

	replicaState := servingstate.State{Routing: servingstate.RoutingState{Role: servingstate.RoutingRoleReplica}, ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING}
	primaryState := servingstate.State{Routing: servingstate.RoutingState{Role: servingstate.RoutingRolePrimary}, ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING}

	require.NoError(t, rt.OnStateChange(context.Background(), replicaState))
	assert.True(t, rt.hr.IsOpen())
	reader := rt.hr

	// Repeating the same (non-writable) state should not tear down and
	// recreate the reader's running state.
	require.NoError(t, rt.OnStateChange(context.Background(), replicaState))
	assert.True(t, rt.hr.IsOpen())
	assert.Same(t, reader, rt.hr, "reader instance is not replaced")

	require.NoError(t, rt.OnStateChange(context.Background(), primaryState))
	assert.True(t, rt.hw.IsOpen())
	assert.False(t, rt.hr.IsOpen())

	// Repeating the same (writable) state should not flap the writer either.
	require.NoError(t, rt.OnStateChange(context.Background(), primaryState))
	assert.True(t, rt.hw.IsOpen())
}

// TestReplTrackerWriteOnce verifies that a write-once tracker writes the
// heartbeat once each time it becomes the writable leader, and runs the reader
// otherwise.
func TestReplTrackerWriteOnce(t *testing.T) {
	queryService := mock.NewQueryService()
	var writes atomic.Int64
	queryService.AddQueryPatternWithCallback("INSERT INTO multigres", mock.MakeQueryResult([]string{}, [][]any{}),
		func(string) { writes.Add(1) })
	queryService.AddQueryPattern("SELECT ts, pg_last_wal_receive_lsn.*FROM multigres", mock.MakeQueryResult(
		[]string{"ts", "receive_lsn"},
		[][]any{{time.Now().Add(-5 * time.Second).UnixNano(), "0/16E5D38"}},
	))

	rt := NewReplTrackerWriteOnce(queryService, slog.Default(), []byte("test-shard"), "test-pooler", 50)
	defer rt.Close()

	primaryState := servingstate.State{Routing: servingstate.RoutingState{Role: servingstate.RoutingRolePrimary}, ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING}
	replicaState := servingstate.State{Routing: servingstate.RoutingState{Role: servingstate.RoutingRoleReplica}, ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING}

	require.NoError(t, rt.OnStateChange(context.Background(), primaryState))
	assert.True(t, rt.hw.IsOpen())
	assert.False(t, rt.hr.IsOpen(), "the reader does not run on the writable leader")
	require.Eventually(t, func() bool { return writes.Load() == 1 }, 2*time.Second, 5*time.Millisecond)

	// Several writer intervals pass without another write.
	time.Sleep(300 * time.Millisecond)
	assert.EqualValues(t, 1, writes.Load(), "the heartbeat is written once")

	require.NoError(t, rt.OnStateChange(context.Background(), replicaState))
	assert.True(t, rt.hr.IsOpen(), "the reader runs when not the writable leader")
	assert.False(t, rt.hw.IsOpen())

	// Becoming the writable leader again writes again.
	require.NoError(t, rt.OnStateChange(context.Background(), primaryState))
	require.Eventually(t, func() bool { return writes.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
}

func TestReplTrackerStartAndStopWriting(t *testing.T) {
	queryService := mock.NewQueryService()

	// Setup queries for both writer and reader
	queryService.AddQueryPattern("INSERT INTO multigres", mock.MakeQueryResult([]string{}, [][]any{}))
	queryService.AddQueryPattern("SELECT ts, pg_last_wal_receive_lsn.*FROM multigres", mock.MakeQueryResult(
		[]string{"ts", "receive_lsn"},
		[][]any{{time.Now().Add(-5 * time.Second).UnixNano(), "0/16E5D38"}},
	))

	logger := slog.Default()
	shardID := []byte("test-shard")
	poolerID := "test-pooler"

	rt := newReplTrackerWithReaderInterval(queryService, logger, shardID, poolerID, 250, 250*time.Millisecond)
	defer rt.Close()

	// Start writing (writable leader + serving)
	require.NoError(t, rt.OnStateChange(t.Context(),
		servingstate.State{Routing: servingstate.RoutingState{Role: servingstate.RoutingRolePrimary}}))
	assert.True(t, rt.isWritingHeartbeats())
	assert.True(t, rt.hw.IsOpen())
	assert.False(t, rt.hr.IsOpen())

	// Wait for some writes
	time.Sleep(1 * time.Second)
	assert.Greater(t, rt.Writes(), int64(0))
	assert.EqualValues(t, 0, rt.hr.Reads())

	// Switch to reader mode
	require.NoError(t, rt.OnStateChange(t.Context(),
		servingstate.State{Routing: servingstate.RoutingState{Role: servingstate.RoutingRoleReplica}}))
	assert.False(t, rt.isWritingHeartbeats())
	assert.False(t, rt.hw.IsOpen())
	assert.True(t, rt.hr.IsOpen())

	// Wait for some reads
	time.Sleep(1 * time.Second)
	assert.Greater(t, rt.hr.Reads(), int64(0))
}
