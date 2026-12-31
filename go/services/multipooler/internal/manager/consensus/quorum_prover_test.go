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

package consensus

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/tools/pgutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPositionPastProposal: a proposal keeps the first position, unless the server's WAL now
// ends before it. Another proposal gets its own.
func TestPositionPastProposal(t *testing.T) {
	m := mock.NewQueryService()
	q := newQuorumProver(slog.New(slog.DiscardHandler), m, noopSyncStandbyManager{})
	for _, step := range []struct {
		proposal      *clustermetadatapb.RuleNumber
		flushed, want string
	}{
		{testRuleNumber(5, 1), "0/200", "0/200"},
		{testRuleNumber(5, 1), "0/300", "0/200"},
		{testRuleNumber(5, 1), "0/150", "0/150"}, // rewound
		{testRuleNumber(5, 1), "0/300", "0/150"},
		{testRuleNumber(5, 2), "0/400", "0/400"}, // same term, next rule
		{testRuleNumber(6, 2), "0/500", "0/500"}, // next term, same subterm
	} {
		m.AddQueryPatternOnce(flushedPattern, mock.MakeQueryResult([]string{"lsn"}, [][]any{{step.flushed}}))
		got, err := q.positionPastProposal(t.Context(), step.proposal)
		require.NoError(t, err)
		assert.Equal(t, step.want, got.lsn.String())
	}
}

// TestAwaitProof_SaysWhatWasMissing: time can run out during a query, whose own
// error would hide why the proposal was still waiting.
func TestAwaitProof_SaysWhatWasMissing(t *testing.T) {
	behind := mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "standby is behind")
	for _, tt := range []struct {
		name    string
		timeout time.Duration
		check   func(ctx context.Context, look int) error
		want    string
	}{
		{"time runs out between looks", 50 * time.Millisecond, func(context.Context, int) error { return behind }, "standby is behind"},
		{"time runs out during a look", 50 * time.Millisecond, func(ctx context.Context, look int) error {
			if look == 1 {
				return behind
			}
			<-ctx.Done()
			return ctx.Err()
		}, "standby is behind"},
		{"a look fails", time.Minute, func(_ context.Context, look int) error {
			if look == 1 {
				return behind
			}
			return errors.New("connection reset")
		}, "connection reset"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			looks := 0
			m := mock.NewQueryService()
			m.AddQueryPatternOnce(flushedPattern, mock.MakeQueryResult([]string{"lsn"}, [][]any{{"0/100"}}))
			q := newQuorumProver(slog.New(slog.DiscardHandler), m, flushCheckSSM{check: func(ctx context.Context, _ pgutil.LSN) error {
				looks++
				return tt.check(ctx, looks)
			}})
			q.waitTimeout = tt.timeout
			_, err := q.awaitProof(t.Context(), commonconsensus.PolicyWithCohort{}, testRuleNumber(5, 1))
			require.ErrorContains(t, err, tt.want)
		})
	}
}

// TestAwaitProof_KeepsTheOlderProofIfTheRefreshFails: a quorum still holds the proposal, so failing to
// read a newer position must not stop the decision.
func TestAwaitProof_KeepsTheOlderProofIfTheRefreshFails(t *testing.T) {
	m := mock.NewQueryService()
	m.AddQueryPatternOnce(flushedPattern, mock.MakeQueryResult([]string{"lsn"}, [][]any{{"0/100"}}))
	m.AddQueryPatternOnceWithError(flushedPattern, errors.New("connection reset"))
	q := newQuorumProver(slog.New(slog.DiscardHandler), m, noopSyncStandbyManager{})
	q.refreshAfter = 0 // every proof is old enough to refresh
	proof, err := q.awaitProof(t.Context(), commonconsensus.PolicyWithCohort{}, testRuleNumber(5, 1))
	require.NoError(t, err)
	assert.Equal(t, "0/100", proof.lsn.String())
	assert.NoError(t, m.ExpectationsWereMet())
}

// TestPositionPastProposal_FailedReadKeepsNothing: a failed read must not be remembered.
func TestPositionPastProposal_FailedReadKeepsNothing(t *testing.T) {
	m := mock.NewQueryService()
	q := newQuorumProver(slog.New(slog.DiscardHandler), m, noopSyncStandbyManager{})
	m.AddQueryPatternOnceWithError(flushedPattern, errors.New("connection reset"))
	_, err := q.positionPastProposal(t.Context(), testRuleNumber(5, 1))
	require.Error(t, err)
	m.AddQueryPatternOnce(flushedPattern, mock.MakeQueryResult([]string{"lsn"}, [][]any{{"0/300"}}))
	got, err := q.positionPastProposal(t.Context(), testRuleNumber(5, 1))
	require.NoError(t, err)
	assert.Equal(t, "0/300", got.lsn.String())
}
