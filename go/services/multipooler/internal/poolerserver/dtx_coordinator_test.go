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

package poolerserver

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/dtx"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/dtxcoord"
	"github.com/multigres/multigres/go/services/multipooler/internal/dtxstore"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"
)

// countingStore is a dtxcoord.Store that holds no records and counts calls, so
// a test can see whether a request got past admission.
type countingStore struct{ calls atomic.Int32 }

func (s *countingStore) Insert(context.Context, dtx.GID, []*clustermetadatapb.ShardRef) error {
	s.calls.Add(1)
	return nil
}

func (s *countingStore) Decide(context.Context, dtx.GID, dtxstore.State) (dtxstore.State, error) {
	s.calls.Add(1)
	return "", dtxstore.ErrNotFound
}

func (s *countingStore) Get(context.Context, dtx.GID) (*dtxstore.Record, error) {
	s.calls.Add(1)
	return nil, dtxstore.ErrNotFound
}

func (s *countingStore) Delete(context.Context, dtx.GID, dtxstore.State) (bool, error) {
	s.calls.Add(1)
	return false, nil
}

func TestQueryPoolerServerDtx_Admission(t *testing.T) {
	self := &clustermetadatapb.ShardRef{Database: "db", TableGroup: "tg", Shard: "0-inf"}
	participants := []*clustermetadatapb.ShardRef{self}

	newServer := func(t *testing.T, role servingstate.RoutingRole, enable bool) (*QueryPoolerServer, *drainMockPoolManager, *countingStore) {
		mock := newDrainMockPoolManager()
		s := newTestPoolerWithDrain(mock)
		require.NoError(t, s.OnStateChange(t.Context(), servingState(role)))
		store := &countingStore{}
		if enable {
			s.EnableDtx(DtxDeps{Config: dtxcoord.Config{
				Logger:  slog.New(slog.DiscardHandler),
				Store:   store,
				Self:    self,
				ShardID: func(context.Context) (int64, error) { return 42, nil },
			}})
		}
		return s, mock, store
	}

	t.Run("a primary serves every coordinator RPC", func(t *testing.T) {
		s, mock, store := newServer(t, servingstate.RoutingRolePrimary, true)
		require.NoError(t, s.BeginDtx(t.Context(), writableTarget(), testDtxGID, participants))

		outcome, err := s.DecideDtx(t.Context(), writableTarget(), testDtxGID, multipoolerpb.DtxDecision_DTX_DECISION_ABORT)
		require.NoError(t, err)
		assert.Equal(t, multipoolerpb.DtxOutcome_DTX_OUTCOME_ABORTED, outcome, "no record means already aborted")

		resolution, err := s.ResolveDtx(t.Context(), writableTarget(), testDtxGID)
		require.NoError(t, err)
		assert.Equal(t, multipoolerpb.DtxResolution_DTX_RESOLUTION_ABORTED, resolution)

		assert.Equal(t, int32(3), store.calls.Load())
		mock.mu.Lock()
		defer mock.mu.Unlock()
		assert.Zero(t, mock.regularCount, "every admission ended")
	})

	t.Run("a replica refuses them", func(t *testing.T) {
		s, _, store := newServer(t, servingstate.RoutingRoleReplica, true)
		err := s.BeginDtx(t.Context(), writableTarget(), testDtxGID, participants)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		_, err = s.ResolveDtx(t.Context(), writableTarget(), testDtxGID)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		assert.Zero(t, store.calls.Load())
	})

	t.Run("a pooler without the coordinator refuses them", func(t *testing.T) {
		s, _, _ := newServer(t, servingstate.RoutingRolePrimary, false)
		_, err := s.DecideDtx(t.Context(), writableTarget(), testDtxGID, multipoolerpb.DtxDecision_DTX_DECISION_COMMIT)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
	})

	t.Run("a target that is not WRITABLE is invalid", func(t *testing.T) {
		s, _, store := newServer(t, servingstate.RoutingRolePrimary, true)
		err := s.BeginDtx(t.Context(), nil, testDtxGID, participants)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
		err = s.BeginDtx(t.Context(), &query.Target{Mode: query.Mode_MODE_INCONSISTENT}, testDtxGID, participants)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
		assert.Zero(t, store.calls.Load())
	})
}
