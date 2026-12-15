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
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/tools/pgutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWriteHeartbeat(t *testing.T) {
	queryService := mock.NewQueryService()
	now := time.Now()
	tw := newTestWriter(t, queryService, &now)

	// Add expected heartbeat query (must match with whitespace)
	queryService.AddQueryPattern("\\s*INSERT INTO multigres\\.heartbeat.*", mock.MakeQueryResult([]string{}, [][]any{}))

	tw.Open()
	defer tw.Close()

	// Write a single heartbeat
	tw.writeHeartbeat(t.Context())
	lastWrites := tw.Writes()
	assert.GreaterOrEqual(t, lastWrites, int64(1))
	assert.EqualValues(t, 0, tw.WriteErrors())
}

// TestWriteHeartbeatOpen tests that the heartbeat writer writes heartbeats when the writer is open.
func TestWriteHeartbeatOpen(t *testing.T) {
	queryService := mock.NewQueryService()
	tw := newTestWriter(t, queryService, nil)

	// Add expected heartbeat query pattern
	queryService.AddQueryPattern("\\s*INSERT INTO multigres\\.heartbeat.*", mock.MakeQueryResult([]string{}, [][]any{}))

	// Writes should happen even when not started via Open() (direct call)
	tw.writeHeartbeat(t.Context())
	assert.EqualValues(t, 1, tw.Writes(), "direct call should write")

	tw.Open()
	defer tw.Close()

	lastWrites := tw.Writes()

	t.Run("open, heartbeats", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				assert.EqualValues(t, 0, tw.WriteErrors())
				currentWrites := tw.Writes()
				assert.Greater(t, currentWrites, lastWrites)
				lastWrites = currentWrites
			}
		}
	})
}

// TestWriteQuorumCommitLSNDeferredByOneTick verifies the deferred-write
// invariant: lastProven only ever advances to the value captured (via
// RETURNING) by the write that just succeeded, never the write's own not-yet-
// committed candidate. It also carries the ts captured on that same tick.
func TestWriteQuorumCommitLSNDeferredByOneTick(t *testing.T) {
	queryService := mock.NewQueryService()
	clock := time.Now()
	tw := newTestWriter(t, queryService, nil)
	tw.now = func() time.Time { return clock }

	_, _, have := tw.LastProven()
	assert.False(t, have, "no proven value before the first write")

	queryService.AddQueryPatternOnce("\\s*INSERT INTO multigres\\.heartbeat.*", mock.MakeQueryResult(
		[]string{"pg_current_wal_lsn"},
		[][]any{{"0/100"}},
	))
	require.NoError(t, tw.write(t.Context(), true))
	lsn, ts, have := tw.LastProven()
	require.True(t, have, "first write's RETURNING value becomes the candidate")
	assert.Equal(t, "0/100", lsn.String())
	assert.Equal(t, clock, ts, "paired ts is this tick's own capture time")

	clock = clock.Add(1 * time.Second)
	queryService.AddQueryPatternOnce("\\s*INSERT INTO multigres\\.heartbeat.*", mock.MakeQueryResult(
		[]string{"pg_current_wal_lsn"},
		[][]any{{"0/200"}},
	))
	require.NoError(t, tw.write(t.Context(), true))
	lsn, ts, have = tw.LastProven()
	require.True(t, have)
	assert.Equal(t, "0/200", lsn.String(), "second write's own RETURNING value replaces the candidate")
	assert.Equal(t, clock, ts, "paired ts advances to the second tick's capture time")
}

// TestRaiseProvenNeverMovesBackwards: a seeded proof is reported as the leader's own
// proven watermark right away, and an older one never replaces a newer one, whether
// the newer came from a seed or from the writer's own write.
func TestRaiseProvenNeverMovesBackwards(t *testing.T) {
	tw := newTestWriter(t, mock.NewQueryService(), nil)
	lsn := func(s string) pgutil.LSN {
		l, err := pgutil.ParseLSN(s)
		require.NoError(t, err)
		return l
	}
	t0 := time.Now()

	_, _, have := tw.LastProven()
	require.False(t, have)

	tw.raiseProven(lsn("0/100"), t0)
	got, ts, have := tw.LastProven()
	require.True(t, have, "a seed is visible immediately, before the writer's first write")
	assert.Equal(t, "0/100", got.String())
	assert.Equal(t, t0, ts)

	tw.raiseProven(lsn("0/50"), t0.Add(-time.Second))
	got, ts, _ = tw.LastProven()
	assert.Equal(t, "0/100", got.String(), "an older seed must not replace a newer proof")
	assert.Equal(t, t0, ts)

	tw.raiseProven(lsn("0/200"), t0.Add(time.Second))
	got, ts, _ = tw.LastProven()
	assert.Equal(t, "0/200", got.String(), "a newer seed replaces it")
	assert.Equal(t, t0.Add(time.Second), ts)
}

// TestWriteProvenSkipsTheQuorumWaitAndKeepsTheProof: the forced write carries the
// proven watermark and skips the synchronous-commit wait, and its own RETURNING
// LSN (not quorum-acked) must not replace the proof.
func TestWriteProvenSkipsTheQuorumWaitAndKeepsTheProof(t *testing.T) {
	queryService := mock.NewQueryService()
	tw := newTestWriter(t, queryService, nil)
	at := time.Now()

	queryService.AddQueryPatternOnce("(?s).*set_config\\('synchronous_commit', 'off', true\\).*INSERT INTO multigres\\.heartbeat.*", mock.MakeQueryResult(
		[]string{"pg_current_wal_lsn"},
		[][]any{{"0/900"}},
	))
	proven, err := pgutil.ParseLSN("0/100")
	require.NoError(t, err)
	require.NoError(t, tw.WriteProven(t.Context(), proven, at))

	lsn, ts, have := tw.LastProven()
	require.True(t, have)
	assert.Equal(t, "0/100", lsn.String())
	assert.Equal(t, at, ts)
}

// TestOnlyTheForcedWriteChangesTheCommitMode: a normal tick must leave the
// configured synchronous_commit alone; only WriteProven turns it off.
func TestOnlyTheForcedWriteChangesTheCommitMode(t *testing.T) {
	queryService := mock.NewQueryService()
	tw := newTestWriter(t, queryService, nil)
	var queries []string
	queryService.AddQueryPatternWithCallback("(?s)INSERT INTO multigres\\.heartbeat.*", mock.MakeQueryResult(
		[]string{"pg_current_wal_lsn"}, [][]any{{"0/900"}},
	), func(q string) { queries = append(queries, q) })

	require.NoError(t, tw.write(t.Context(), true))
	proven, err := pgutil.ParseLSN("0/100")
	require.NoError(t, err)
	require.NoError(t, tw.WriteProven(t.Context(), proven, time.Now()))

	require.Len(t, queries, 2)
	assert.NotContains(t, queries[0], "synchronous_commit", "normal tick")
	assert.Contains(t, queries[1], "set_config('synchronous_commit', 'off', true)", "forced write")
}

// TestWriteKeepsPreviousCandidateOnUnparsableReturning covers the best-effort
// path: if RETURNING can't be parsed, the previous proven candidate must
// survive untouched rather than being cleared or replaced by garbage.
func TestWriteKeepsPreviousCandidateOnUnparsableReturning(t *testing.T) {
	queryService := mock.NewQueryService()
	tw := newTestWriter(t, queryService, nil)

	queryService.AddQueryPatternOnce("\\s*INSERT INTO multigres\\.heartbeat.*", mock.MakeQueryResult(
		[]string{"pg_current_wal_lsn"},
		[][]any{{"0/100"}},
	))
	require.NoError(t, tw.write(t.Context(), true))
	lsn, _, have := tw.LastProven()
	require.True(t, have)
	assert.Equal(t, "0/100", lsn.String())

	// A write can still succeed (INSERT committed) even if RETURNING comes back
	// garbage or empty -- that must not clobber the existing candidate.
	queryService.AddQueryPatternOnce("\\s*INSERT INTO multigres\\.heartbeat.*", mock.MakeQueryResult(
		[]string{"pg_current_wal_lsn"},
		[][]any{{"garbage"}},
	))
	require.NoError(t, tw.write(t.Context(), true))
	lsn, _, _ = tw.LastProven()
	assert.Equal(t, "0/100", lsn.String(), "unparsable RETURNING keeps the previous candidate")

	queryService.AddQueryPatternOnce("\\s*INSERT INTO multigres\\.heartbeat.*", mock.MakeQueryResult([]string{}, [][]any{}))
	require.NoError(t, tw.write(t.Context(), true))
	lsn, _, _ = tw.LastProven()
	assert.Equal(t, "0/100", lsn.String(), "empty RETURNING result keeps the previous candidate")
}

// TestWriteHeartbeatError tests that write errors are logged but don't crash the writer.
func TestWriteHeartbeatError(t *testing.T) {
	queryService := mock.NewQueryService()
	tw := newTestWriter(t, queryService, nil)

	tw.Open()
	defer tw.Close()

	// Don't add any expected queries - this will cause an error
	tw.writeHeartbeat(t.Context())
	assert.EqualValues(t, 0, tw.Writes())
	assert.EqualValues(t, 1, tw.WriteErrors())
}

// TestOpenClose tests the basic open/close lifecycle.
func TestOpenClose(t *testing.T) {
	queryService := mock.NewQueryService()
	tw := newTestWriter(t, queryService, nil)

	queryService.AddQueryPattern("\\s*INSERT INTO multigres\\.heartbeat.*", mock.MakeQueryResult([]string{}, [][]any{}))

	assert.False(t, tw.IsOpen())

	tw.Open()
	assert.True(t, tw.IsOpen())

	// Open should be idempotent
	tw.Open()
	assert.True(t, tw.IsOpen())

	tw.Close()
	assert.False(t, tw.IsOpen())

	// Close should be idempotent
	tw.Close()
	assert.False(t, tw.IsOpen())
}

// TestMultipleWriters tests that multiple writers can run concurrently.
func TestMultipleWriters(t *testing.T) {
	queryService := mock.NewQueryService()

	queryService.AddQueryPattern("\\s*INSERT INTO multigres\\.heartbeat.*", mock.MakeQueryResult([]string{}, [][]any{}))

	tw1 := newTestWriter(t, queryService, nil)
	tw2 := newTestWriter(t, queryService, nil)

	tw1.Open()
	tw2.Open()

	defer tw1.Close()
	defer tw2.Close()

	// Let them write for a bit
	time.Sleep(3 * time.Second)

	// Both should have written heartbeats
	assert.Greater(t, tw1.Writes(), int64(0))
	assert.Greater(t, tw2.Writes(), int64(0))
	assert.EqualValues(t, 0, tw1.WriteErrors())
	assert.EqualValues(t, 0, tw2.WriteErrors())
}

// TestCloseWhileStuckWriting tests that Close() properly cancels an in-progress write
// and waits for it to complete.
func TestCloseWhileStuckWriting(t *testing.T) {
	queryService := mock.NewQueryService()
	tw := newTestWriter(t, queryService, nil)

	writeStarted := make(chan struct{})
	writeUnblocked := make(chan struct{})

	// Add a query pattern that blocks until context is canceled
	queryService.AddQueryPatternWithContextCallback(
		"\\s*INSERT INTO multigres\\.heartbeat.*",
		mock.MakeQueryResult([]string{}, [][]any{}),
		func(ctx context.Context, _ string) {
			close(writeStarted)
			// Block until context is canceled
			<-ctx.Done()
			close(writeUnblocked)
		},
	)

	tw.Open()

	// Wait for the first write to start
	<-writeStarted

	// Close should cancel the context and wait for the write to complete
	closeDone := make(chan struct{})
	go func() {
		tw.Close()
		close(closeDone)
	}()

	// Verify write was unblocked by context cancellation
	select {
	case <-writeUnblocked:
		// Good - context was canceled
	case <-time.After(2 * time.Second):
		t.Fatal("write was not unblocked by context cancellation")
	}

	// Verify Close() completed
	select {
	case <-closeDone:
		// Good - Close completed
	case <-time.After(2 * time.Second):
		t.Fatal("Close() did not complete in time")
	}

	assert.False(t, tw.IsOpen())
}

// countInserts makes every heartbeat write succeed and counts the attempts.
func countInserts(queryService *mock.QueryService) *atomic.Int64 {
	var n atomic.Int64
	queryService.AddQueryPatternWithCallback("\\s*INSERT INTO multigres\\.heartbeat.*",
		mock.MakeQueryResult([]string{}, [][]any{}), func(string) { n.Add(1) })
	return &n
}

// TestWriteOnceWriterWritesOncePerOpen verifies that a write-once writer writes
// as soon as it opens, makes no further writes while open, and writes again
// after it is closed and opened.
func TestWriteOnceWriterWritesOncePerOpen(t *testing.T) {
	queryService := mock.NewQueryService()
	inserts := countInserts(queryService)
	tw := NewWriteOnceWriter(queryService, slog.Default(), []byte("test-shard"), "test-pooler", 50)
	defer tw.Close()

	tw.Open()
	require.Eventually(t, func() bool { return inserts.Load() == 1 }, 2*time.Second, 5*time.Millisecond)

	// Several intervals pass, and a repeated Open doesn't count as a new start.
	tw.Open()
	time.Sleep(300 * time.Millisecond)
	assert.EqualValues(t, 1, inserts.Load(), "no write after the first success")
	assert.True(t, tw.IsOpen())

	tw.Close()
	tw.Open()
	require.Eventually(t, func() bool { return inserts.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
	time.Sleep(300 * time.Millisecond)
	assert.EqualValues(t, 2, inserts.Load(), "one write per open")
	assert.EqualValues(t, 2, tw.Writes())
	assert.EqualValues(t, 0, tw.WriteErrors())
}

// TestWriteOnceWriterRetriesUntilSuccess verifies that a write-once writer
// retries every interval until a write succeeds, then stops.
func TestWriteOnceWriterRetriesUntilSuccess(t *testing.T) {
	queryService := mock.NewQueryService()
	queryService.AddQueryPatternOnceWithError("\\s*INSERT INTO multigres\\.heartbeat.*", errors.New("connection refused"))
	queryService.AddQueryPatternOnceWithError("\\s*INSERT INTO multigres\\.heartbeat.*", errors.New("connection refused"))
	inserts := countInserts(queryService)
	tw := NewWriteOnceWriter(queryService, slog.Default(), []byte("test-shard"), "test-pooler", 50)
	defer tw.Close()

	tw.Open()
	require.Eventually(t, func() bool { return tw.Writes() == 1 }, 2*time.Second, 5*time.Millisecond)
	time.Sleep(300 * time.Millisecond)
	assert.EqualValues(t, 2, tw.WriteErrors(), "both failed writes were retried")
	assert.EqualValues(t, 1, inserts.Load(), "no write after the first success")
	assert.EqualValues(t, 1, tw.Writes())
}

// newTestWriter creates a new heartbeat writer for testing.
func newTestWriter(_ *testing.T, queryService *mock.QueryService, frozenTime *time.Time) *Writer {
	logger := slog.Default()
	shardID := []byte("test-shard")
	poolerID := "test-pooler"

	// Use 250ms interval for tests to oversample our 1s test ticker
	tw := NewWriter(queryService, logger, shardID, poolerID, 250)

	if frozenTime != nil {
		tw.now = func() time.Time {
			return *frozenTime
		}
	}

	return tw
}
