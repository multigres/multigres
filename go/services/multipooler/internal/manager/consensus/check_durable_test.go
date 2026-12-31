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

package consensus

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/tools/pgutil"
)

// flushedRuleStore is a RuleStorer whose primary's WAL is held by holders, up to flushed.
type flushedRuleStore struct {
	fakeCohortRuleStore
	observeErr error
	holders    []*clustermetadatapb.ID
	flushed    pgutil.LSN
}

func (f *flushedRuleStore) ObservePosition(context.Context) (*clustermetadatapb.PoolerPosition, error) {
	return f.pos, f.observeErr
}

func (f *flushedRuleStore) CheckQuorumFlushed(_ context.Context, policy commonconsensus.PolicyWithCohort, lsn pgutil.LSN) error {
	if lsn > f.flushed {
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "not flushed")
	}
	if err := policy.SatisfiedBy(f.holders); err != nil {
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, err.Error())
	}
	return nil
}

func TestConsensusManager_CheckDurable(t *testing.T) {
	const lsn = pgutil.LSN(0x200)
	rule := func(subterm int64, leader string, members ...string) *clustermetadatapb.ShardRule {
		r := ruleWithCohort(1, members...)
		r.RuleNumber = &clustermetadatapb.RuleNumber{CoordinatorTerm: 1, LeaderSubterm: subterm}
		r.LeaderId = idAt(leader)
		r.DurabilityPolicy = &clustermetadatapb.DurabilityPolicy{
			QuorumType: clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N, RequiredCount: 2,
		}
		return r
	}
	decided := rule(1, "me", "me", "old")
	adding := rule(2, "me", "me", "old", "new")
	laterTerm := rule(0, "me", "me", "old")
	laterTerm.RuleNumber.CoordinatorTerm = 2
	noPolicy := rule(1, "me", "me", "old")
	noPolicy.DurabilityPolicy = nil

	for _, tt := range []struct {
		name       string
		position   *clustermetadatapb.RulePosition
		holders    []string
		flushed    pgutil.LSN
		observeErr error
		static     bool
		promised   int64                        // a later term this pooler has promised, 0 for none
		replicates *clustermetadatapb.ShardRule // a rule it was told to follow
		want       mtrpcpb.Code
	}{
		{name: "a quorum holds it", position: &clustermetadatapb.RulePosition{Decision: decided}, holders: []string{"me", "old"}, flushed: lsn},
		{name: "the quorum holds less", position: &clustermetadatapb.RulePosition{Decision: decided}, holders: []string{"me", "old"}, flushed: lsn - 1, want: mtrpcpb.Code_UNAVAILABLE},
		{name: "no quorum", position: &clustermetadatapb.RulePosition{Decision: decided}, holders: []string{"me"}, flushed: lsn, want: mtrpcpb.Code_UNAVAILABLE},
		{
			name:     "a later rule's cohort holds it",
			position: &clustermetadatapb.RulePosition{Decision: rule(2, "me", "me", "new")}, holders: []string{"me", "new"}, flushed: lsn,
		},
		{
			name:     "while a member is being added it alone is not enough",
			position: &clustermetadatapb.RulePosition{Decision: decided, Proposal: adding}, holders: []string{"me", "new"}, flushed: lsn,
			want: mtrpcpb.Code_UNAVAILABLE,
		},
		{
			name:     "while a member is being added the old cohort's quorum is",
			position: &clustermetadatapb.RulePosition{Decision: decided, Proposal: adding}, holders: []string{"me", "old"}, flushed: lsn,
		},
		{
			name:     "another pooler leads",
			position: &clustermetadatapb.RulePosition{Decision: rule(1, "old", "me", "old")}, holders: []string{"me", "old"}, flushed: lsn,
			want: mtrpcpb.Code_FAILED_PRECONDITION,
		},
		{
			name:     "its promotion is not decided yet",
			position: &clustermetadatapb.RulePosition{Decision: rule(1, "old", "me", "old"), Proposal: laterTerm}, holders: []string{"me", "old"}, flushed: lsn,
			want: mtrpcpb.Code_FAILED_PRECONDITION,
		},
		{
			name:     "it promised a later term",
			position: &clustermetadatapb.RulePosition{Decision: decided}, holders: []string{"me", "old"}, flushed: lsn, promised: 2,
			want: mtrpcpb.Code_FAILED_PRECONDITION,
		},
		{
			name:     "it is taking over from itself, and has only proposed the later term's rule",
			position: &clustermetadatapb.RulePosition{Decision: decided, Proposal: laterTerm}, holders: []string{"me", "old"}, flushed: lsn, promised: 2,
			want: mtrpcpb.Code_UNAVAILABLE,
		},
		{
			name:     "it was told of a later leader",
			position: &clustermetadatapb.RulePosition{Decision: decided}, holders: []string{"me", "old"}, flushed: lsn, replicates: rule(2, "old", "me", "old"),
			want: mtrpcpb.Code_FAILED_PRECONDITION,
		},
		{name: "a rule without a policy", position: &clustermetadatapb.RulePosition{Decision: noPolicy}, flushed: lsn, want: mtrpcpb.Code_UNAVAILABLE},
		{name: "postgres is unreachable", observeErr: errors.New("down"), want: mtrpcpb.Code_UNAVAILABLE},
		{name: "a static leader has no standbys", observeErr: errors.New("not asked"), static: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rules := &flushedRuleStore{flushed: tt.flushed, observeErr: tt.observeErr}
			rules.pos = &clustermetadatapb.PoolerPosition{Position: tt.position}
			for _, name := range tt.holders {
				rules.holders = append(rules.holders, idAt(name))
			}
			promises := NewConsensusPromises(t.TempDir(), idAt("me"))
			if tt.promised != 0 {
				promises.revocation = &clustermetadatapb.TermRevocation{RevokedBelowTerm: tt.promised, OutgoingRule: tt.position.GetDecision().GetRuleNumber()}
			}
			cm := newConsensusManager(idAt("me"), promises, rules, nil)
			if tt.replicates != nil {
				cm.replicationPrimary = &clustermetadatapb.ReplicationPrimary{Position: &clustermetadatapb.RulePosition{Decision: tt.replicates}}
			}
			cm.staticLeader = tt.static

			err := cm.CheckDurable(t.Context(), lsn)
			if tt.want == mtrpcpb.Code_OK {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Equal(t, tt.want, mterrors.Code(err))
		})
	}
}
