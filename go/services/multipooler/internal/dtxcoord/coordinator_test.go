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

package dtxcoord

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/dtx"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/services/multipooler/internal/dtxstore"
)

const ownShardID = 7

var (
	self  = &clustermetadatapb.ShardRef{Database: "db", TableGroup: "tg", Shard: "0-80"}
	other = &clustermetadatapb.ShardRef{Database: "db", TableGroup: "tg", Shard: "80-inf"}

	commit    = multipoolerpb.DtxDecision_DTX_DECISION_COMMIT
	abort     = multipoolerpb.DtxDecision_DTX_DECISION_ABORT
	unknown   = multipoolerpb.DtxOutcome_DTX_OUTCOME_UNKNOWN
	committed = multipoolerpb.DtxOutcome_DTX_OUTCOME_COMMITTED
	aborted   = multipoolerpb.DtxOutcome_DTX_OUTCOME_ABORTED

	concludeCommit   = multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT
	concludeRollback = multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK
)

func newGID(t *testing.T, shardID int64) dtx.GID {
	t.Helper()
	return dtx.GID{CoordinatorShardID: shardID, TxnID: uuid.New()}
}

// fakeStore is an in-memory dtxstore with the same compare-and-set rules.
type fakeStore struct {
	mu        sync.Mutex
	records   map[dtx.GID]*dtxstore.Record
	decides   int
	decideErr error
	getErr    error
}

func newFakeStore() *fakeStore {
	return &fakeStore{records: make(map[dtx.GID]*dtxstore.Record)}
}

func (s *fakeStore) put(gid dtx.GID, state dtxstore.State, createdAt time.Time, participants ...*clustermetadatapb.ShardRef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[gid] = &dtxstore.Record{GID: gid, State: state, CreatedAt: createdAt, Participants: participants}
}

func (s *fakeStore) state(gid dtx.GID) (dtxstore.State, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[gid]
	if !ok {
		return "", false
	}
	return r.State, true
}

func (s *fakeStore) Insert(_ context.Context, gid dtx.GID, participants []*clustermetadatapb.ShardRef) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.records[gid]; ok {
		return errors.New("duplicate key")
	}
	s.records[gid] = &dtxstore.Record{GID: gid, State: dtxstore.Preparing, CreatedAt: time.Now(), Participants: participants}
	return nil
}

func (s *fakeStore) Decide(_ context.Context, gid dtx.GID, to dtxstore.State) (dtxstore.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.decides++
	if s.decideErr != nil {
		return "", s.decideErr
	}
	r, ok := s.records[gid]
	if !ok {
		return "", dtxstore.ErrNotFound
	}
	if r.State == dtxstore.Preparing {
		r.State = to
	}
	return r.State, nil
}

func (s *fakeStore) Get(_ context.Context, gid dtx.GID) (*dtxstore.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.getErr != nil {
		return nil, s.getErr
	}
	r, ok := s.records[gid]
	if !ok {
		return nil, dtxstore.ErrNotFound
	}
	cp := *r
	return &cp, nil
}

func (s *fakeStore) Delete(_ context.Context, gid dtx.GID, expected dtxstore.State) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.records[gid]; ok && r.State == expected {
		delete(s.records, gid)
		return true, nil
	}
	return false, nil
}

// fakeConcluder records conclusions. fail makes a shard fail that many times
// (-1: always), with the code in code for that shard (UNAVAILABLE if unset);
// block, when set, holds every call until it is closed.
type fakeConcluder struct {
	mu    sync.Mutex
	calls []string
	fail  map[string]int
	code  map[string]mtrpcpb.Code
	block chan struct{}
}

func (f *fakeConcluder) Conclude(ctx context.Context, shard *clustermetadatapb.ShardRef, gid string, conclusion multipoolerpb.TransactionConclusion) error {
	if f.block != nil {
		select {
		case <-f.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, shard.GetShard()+":"+conclusion.String())
	if n := f.fail[shard.GetShard()]; n != 0 {
		if n > 0 {
			f.fail[shard.GetShard()] = n - 1
		}
		if code, ok := f.code[shard.GetShard()]; ok {
			return mterrors.New(code, "participant failed")
		}
		return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "participant unavailable")
	}
	return nil
}

func (f *fakeConcluder) recorded() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func newCoordinator(store Store, participants Concluder) *Coordinator {
	return New(Config{
		Logger:        slog.New(slog.DiscardHandler),
		Store:         store,
		Participants:  participants,
		Self:          self,
		ShardID:       func(context.Context) (int64, error) { return ownShardID, nil },
		CommitTimeout: 300 * time.Millisecond,
	})
}

func TestBeginDtx(t *testing.T) {
	gid := newGID(t, ownShardID)

	t.Run("records the transaction as PREPARING", func(t *testing.T) {
		store := newFakeStore()
		c := newCoordinator(store, &fakeConcluder{})
		require.NoError(t, c.BeginDtx(t.Context(), gid.String(), []*clustermetadatapb.ShardRef{self, other}))
		state, ok := store.state(gid)
		require.True(t, ok)
		assert.Equal(t, dtxstore.Preparing, state)
	})

	for _, tt := range []struct {
		name         string
		gid          string
		participants []*clustermetadatapb.ShardRef
		code         mtrpcpb.Code
	}{
		{name: "malformed GID", gid: "app-txn", participants: []*clustermetadatapb.ShardRef{self}, code: mtrpcpb.Code_INVALID_ARGUMENT},
		{name: "GID of another coordinator shard", gid: newGID(t, ownShardID+1).String(), participants: []*clustermetadatapb.ShardRef{self}, code: mtrpcpb.Code_UNAVAILABLE},
		{name: "no participants", gid: gid.String(), code: mtrpcpb.Code_INVALID_ARGUMENT},
		{name: "incomplete participant", gid: gid.String(), participants: []*clustermetadatapb.ShardRef{self, {Database: "db", Shard: "x"}}, code: mtrpcpb.Code_INVALID_ARGUMENT},
		{name: "duplicate participant", gid: gid.String(), participants: []*clustermetadatapb.ShardRef{self, other, other}, code: mtrpcpb.Code_INVALID_ARGUMENT},
		{name: "coordinator shard missing", gid: gid.String(), participants: []*clustermetadatapb.ShardRef{other}, code: mtrpcpb.Code_INVALID_ARGUMENT},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := newFakeStore()
			err := newCoordinator(store, &fakeConcluder{}).BeginDtx(t.Context(), tt.gid, tt.participants)
			assert.Equal(t, tt.code, mterrors.Code(err), "%v", err)
			assert.Empty(t, store.records)
		})
	}

	t.Run("unknown shard id is UNAVAILABLE", func(t *testing.T) {
		c := newCoordinator(newFakeStore(), &fakeConcluder{})
		c.shardID = func(context.Context) (int64, error) { return 0, errors.New("catalog unreachable") }
		err := c.BeginDtx(t.Context(), gid.String(), []*clustermetadatapb.ShardRef{self})
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
	})
}

func TestDecideDtx_Commit(t *testing.T) {
	t.Run("commits every participant, then deletes the record", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Preparing, time.Now(), self, other)
		parts := &fakeConcluder{}
		c := newCoordinator(store, parts)

		outcome, err := c.DecideDtx(t.Context(), gid.String(), commit)
		require.NoError(t, err)
		assert.Equal(t, committed, outcome)
		assert.ElementsMatch(t, []string{"0-80:" + concludeCommit.String(), "80-inf:" + concludeCommit.String()}, parts.recorded())
		require.Eventually(t, func() bool { _, ok := store.state(gid); return !ok && !c.isInflight(gid) },
			time.Second, 5*time.Millisecond)
	})

	t.Run("retries a participant until it commits", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Preparing, time.Now(), self, other)
		parts := &fakeConcluder{fail: map[string]int{"80-inf": 2}}

		outcome, err := newCoordinator(store, parts).DecideDtx(t.Context(), gid.String(), commit)
		require.NoError(t, err)
		assert.Equal(t, committed, outcome)
		assert.Len(t, parts.recorded(), 4)
	})

	t.Run("a participant that never commits is UNKNOWN and keeps the record", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Preparing, time.Now(), self, other)
		c := newCoordinator(store, &fakeConcluder{fail: map[string]int{"80-inf": -1}})

		outcome, err := c.DecideDtx(t.Context(), gid.String(), commit)
		require.NoError(t, err)
		assert.Equal(t, unknown, outcome)
		state, ok := store.state(gid)
		require.True(t, ok)
		assert.Equal(t, dtxstore.Committed, state)
		require.Eventually(t, func() bool { return !c.isInflight(gid) }, time.Second, 5*time.Millisecond)
	})

	t.Run("a permanent error stops the retries early", func(t *testing.T) {
		for _, code := range []mtrpcpb.Code{mtrpcpb.Code_INVALID_ARGUMENT, mtrpcpb.Code_UNIMPLEMENTED} {
			t.Run(code.String(), func(t *testing.T) {
				gid := newGID(t, ownShardID)
				store := newFakeStore()
				store.put(gid, dtxstore.Preparing, time.Now(), self, other)
				parts := &fakeConcluder{fail: map[string]int{"80-inf": -1}, code: map[string]mtrpcpb.Code{"80-inf": code}}
				c := New(Config{
					Logger:        slog.New(slog.DiscardHandler),
					Store:         store,
					Participants:  parts,
					Self:          self,
					ShardID:       func(context.Context) (int64, error) { return ownShardID, nil },
					CommitTimeout: time.Minute, // long enough that only stopping early can reply in time
				})

				outcome, err := c.DecideDtx(t.Context(), gid.String(), commit)
				require.NoError(t, err)
				assert.Equal(t, unknown, outcome)
				assert.Equal(t, 1, strings.Count(strings.Join(parts.recorded(), ","), "80-inf:"), "the participant was retried")
				state, ok := store.state(gid)
				require.True(t, ok, "the record is kept for recovery")
				assert.Equal(t, dtxstore.Committed, state)
			})
		}
	})

	t.Run("recovery aborted it first", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Aborted, time.Now(), self, other)
		parts := &fakeConcluder{}

		outcome, err := newCoordinator(store, parts).DecideDtx(t.Context(), gid.String(), commit)
		require.NoError(t, err)
		assert.Equal(t, aborted, outcome)
		assert.Empty(t, parts.recorded())
	})

	t.Run("a COMMITTED record continues the commit", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Committed, time.Now(), self, other)

		outcome, err := newCoordinator(store, &fakeConcluder{}).DecideDtx(t.Context(), gid.String(), commit)
		require.NoError(t, err)
		assert.Equal(t, committed, outcome)
	})

	t.Run("no record is UNKNOWN", func(t *testing.T) {
		outcome, err := newCoordinator(newFakeStore(), &fakeConcluder{}).DecideDtx(t.Context(), newGID(t, ownShardID).String(), commit)
		require.NoError(t, err)
		assert.Equal(t, unknown, outcome)
	})

	t.Run("a decision write that fails is UNKNOWN", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Preparing, time.Now(), self)
		store.decideErr = errors.New("connection reset")
		parts := &fakeConcluder{}

		outcome, err := newCoordinator(store, parts).DecideDtx(t.Context(), gid.String(), commit)
		require.NoError(t, err)
		assert.Equal(t, unknown, outcome)
		assert.Empty(t, parts.recorded())
	})
}

func TestDecideDtx_Abort(t *testing.T) {
	t.Run("replies ABORTED, then rolls back and deletes", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Preparing, time.Now(), self, other)
		parts := &fakeConcluder{block: make(chan struct{})}
		c := newCoordinator(store, parts)

		outcome, err := c.DecideDtx(t.Context(), gid.String(), abort)
		require.NoError(t, err)
		assert.Equal(t, aborted, outcome, "the reply does not wait for the rollbacks")
		assert.True(t, c.isInflight(gid), "the rollbacks are still running")

		close(parts.block)
		require.Eventually(t, func() bool { _, ok := store.state(gid); return !ok && !c.isInflight(gid) },
			time.Second, 5*time.Millisecond)
		assert.ElementsMatch(t, []string{"0-80:" + concludeRollback.String(), "80-inf:" + concludeRollback.String()}, parts.recorded())
	})

	t.Run("a committed transaction can't be aborted", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Committed, time.Now(), self)
		_, err := newCoordinator(store, &fakeConcluder{}).DecideDtx(t.Context(), gid.String(), abort)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	})

	t.Run("no record is already aborted", func(t *testing.T) {
		outcome, err := newCoordinator(newFakeStore(), &fakeConcluder{}).DecideDtx(t.Context(), newGID(t, ownShardID).String(), abort)
		require.NoError(t, err)
		assert.Equal(t, aborted, outcome)
	})
}

func TestDecideDtx_InFlight(t *testing.T) {
	t.Run("a duplicate joins the running decision", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Preparing, time.Now(), self, other)
		parts := &fakeConcluder{block: make(chan struct{})}
		c := newCoordinator(store, parts)

		first := make(chan multipoolerpb.DtxOutcome, 1)
		go func() {
			outcome, err := c.DecideDtx(context.Background(), gid.String(), commit)
			assert.NoError(t, err)
			first <- outcome
		}()
		require.Eventually(t, func() bool { return c.isInflight(gid) }, time.Second, time.Millisecond)

		// The second caller joins while the first is held in the commit phase.
		c.mu.Lock()
		running := c.inflight[gid]
		c.mu.Unlock()
		joined, err := c.startDecision(t.Context(), gid, dtxstore.Committed)
		require.NoError(t, err)
		assert.Same(t, running, joined, "the duplicate joins the running decision")

		close(parts.block)
		assert.Equal(t, committed, <-first)
		<-joined.replied
		assert.Equal(t, committed, joined.outcome)
		store.mu.Lock()
		defer store.mu.Unlock()
		assert.Equal(t, 1, store.decides, "the decision is recorded once")
	})

	t.Run("a different decision while one runs is refused", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Preparing, time.Now(), self)
		parts := &fakeConcluder{block: make(chan struct{})}
		defer close(parts.block)
		c := newCoordinator(store, parts)

		go func() { _, _ = c.DecideDtx(context.Background(), gid.String(), commit) }()
		require.Eventually(t, func() bool { return c.isInflight(gid) }, time.Second, time.Millisecond)
		_, err := c.DecideDtx(t.Context(), gid.String(), abort)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	})

	t.Run("the decision continues after the caller gives up", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Preparing, time.Now(), self)
		parts := &fakeConcluder{block: make(chan struct{})}
		c := newCoordinator(store, parts)

		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		_, err := c.DecideDtx(ctx, gid.String(), commit)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))

		close(parts.block)
		require.Eventually(t, func() bool { _, ok := store.state(gid); return !ok }, time.Second, 5*time.Millisecond)
	})

	t.Run("an invalid decision", func(t *testing.T) {
		_, err := newCoordinator(newFakeStore(), &fakeConcluder{}).DecideDtx(t.Context(), newGID(t, ownShardID).String(),
			multipoolerpb.DtxDecision_DTX_DECISION_UNSPECIFIED)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
	})
}

func TestResolveDtx(t *testing.T) {
	now := time.Now()
	old := now.Add(-2 * DefaultPreparingThreshold)
	for _, tt := range []struct {
		name      string
		state     dtxstore.State // empty: no record
		createdAt time.Time
		want      multipoolerpb.DtxResolution
		wantState dtxstore.State
	}{
		{name: "no record", want: multipoolerpb.DtxResolution_DTX_RESOLUTION_ABORTED},
		{name: "committed", state: dtxstore.Committed, createdAt: old, want: multipoolerpb.DtxResolution_DTX_RESOLUTION_COMMITTED, wantState: dtxstore.Committed},
		{name: "aborted", state: dtxstore.Aborted, createdAt: old, want: multipoolerpb.DtxResolution_DTX_RESOLUTION_ABORTED, wantState: dtxstore.Aborted},
		{name: "young PREPARING is pending", state: dtxstore.Preparing, createdAt: now, want: multipoolerpb.DtxResolution_DTX_RESOLUTION_PENDING, wantState: dtxstore.Preparing},
		{name: "old PREPARING is aborted", state: dtxstore.Preparing, createdAt: old, want: multipoolerpb.DtxResolution_DTX_RESOLUTION_ABORTED, wantState: dtxstore.Aborted},
	} {
		t.Run(tt.name, func(t *testing.T) {
			gid := newGID(t, ownShardID)
			store := newFakeStore()
			if tt.state != "" {
				store.put(gid, tt.state, tt.createdAt, self)
			}
			c := newCoordinator(store, &fakeConcluder{})
			c.now = func() time.Time { return now }

			got, err := c.ResolveDtx(t.Context(), gid.String())
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			if tt.wantState != "" {
				state, _ := store.state(gid)
				assert.Equal(t, tt.wantState, state)
			}
		})
	}

	t.Run("old PREPARING in flight is pending", func(t *testing.T) {
		gid := newGID(t, ownShardID)
		store := newFakeStore()
		store.put(gid, dtxstore.Preparing, old, self)
		c := newCoordinator(store, &fakeConcluder{})
		c.now = func() time.Time { return now }
		c.inflight[gid] = &decision{to: dtxstore.Committed, replied: make(chan struct{})}

		got, err := c.ResolveDtx(t.Context(), gid.String())
		require.NoError(t, err)
		assert.Equal(t, multipoolerpb.DtxResolution_DTX_RESOLUTION_PENDING, got)
		state, _ := store.state(gid)
		assert.Equal(t, dtxstore.Preparing, state)
	})

	t.Run("an unreadable record is UNAVAILABLE", func(t *testing.T) {
		store := newFakeStore()
		store.getErr = errors.New("connection reset")
		_, err := newCoordinator(store, &fakeConcluder{}).ResolveDtx(t.Context(), newGID(t, ownShardID).String())
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
	})
}
