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
	"testing"

	"github.com/multigres/multigres/go/common/topoclient"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

func invariantRule(term, subterm int64, leader *clustermetadatapb.ID, members ...*clustermetadatapb.ID) *clustermetadatapb.ShardRule {
	return &clustermetadatapb.ShardRule{
		RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: term, LeaderSubterm: subterm},
		LeaderId:      leader,
		CohortMembers: members,
		DurabilityPolicy: &clustermetadatapb.DurabilityPolicy{
			QuorumType:    clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N,
			RequiredCount: 2,
		},
	}
}

func statusWith(holder *clustermetadatapb.ID, pos *clustermetadatapb.RulePosition) *clustermetadatapb.ConsensusStatus {
	return &clustermetadatapb.ConsensusStatus{Id: holder, CurrentPosition: &clustermetadatapb.PoolerPosition{Position: pos}}
}

func TestValidateShardRule(t *testing.T) {
	a, b, c := id("a", "z1"), id("b", "z1"), id("c", "z1")
	tests := []struct {
		name    string
		rule    *clustermetadatapb.ShardRule
		wantErr string
	}{
		{name: "valid", rule: invariantRule(5, 0, a, a, b, c)},
		{name: "no rule", rule: nil},
		{name: "the seed rule", rule: invariantRule(0, 1, nil)},
		{name: "the seed rule with a cohort", rule: invariantRule(0, 1, nil, a, b, c), wantErr: "seed rule 0.1 has a cohort or leader"},
		{name: "another rule without a cohort", rule: invariantRule(5, 0, nil), wantErr: "rule 5.0 has no cohort"},
		{name: "cohort but no leader", rule: invariantRule(5, 0, nil, a, b, c)},
		{name: "member twice", rule: invariantRule(5, 0, a, a, b, b), wantErr: "rule 5.0 lists b in its cohort twice"},
		{name: "leader outside cohort", rule: invariantRule(5, 0, a, b, c), wantErr: "rule 5.0 names a as leader, outside its cohort"},
		{
			name: "policy can't be read",
			rule: func() *clustermetadatapb.ShardRule {
				r := invariantRule(5, 0, a, a, b, c)
				r.DurabilityPolicy.QuorumType = clustermetadatapb.QuorumType_QUORUM_TYPE_UNKNOWN
				return r
			}(),
			wantErr: "rule 5.0 has a durability policy that can't be read",
		},
		{
			name: "policy the cohort can't satisfy",
			rule: func() *clustermetadatapb.ShardRule {
				r := invariantRule(5, 0, a, a, b, c)
				r.DurabilityPolicy.RequiredCount = 4
				return r
			}(),
			wantErr: "rule 5.0 can never confirm a write",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateShardRule(tt.rule)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestCheckRulesConsistent(t *testing.T) {
	a, b, c := id("a", "z1"), id("b", "z1"), id("c", "z1")
	decided := func(r *clustermetadatapb.ShardRule) *clustermetadatapb.RulePosition {
		return &clustermetadatapb.RulePosition{Decision: r}
	}
	tests := []struct {
		name     string
		statuses []*clustermetadatapb.ConsensusStatus
		wantErr  string
	}{
		{
			name: "everyone holds the same rule",
			statuses: []*clustermetadatapb.ConsensusStatus{
				statusWith(a, decided(invariantRule(5, 0, a, a, b, c))),
				statusWith(b, decided(invariantRule(5, 0, a, a, b, c))),
			},
		},
		{
			name: "different terms name different leaders",
			statuses: []*clustermetadatapb.ConsensusStatus{
				statusWith(a, decided(invariantRule(5, 0, a, a, b, c))),
				statusWith(b, decided(invariantRule(6, 0, b, a, b, c))),
			},
		},
		{
			name: "the leader's later rule in its term changes the cohort",
			statuses: []*clustermetadatapb.ConsensusStatus{
				statusWith(a, decided(invariantRule(5, 1, a, a, b))),
				statusWith(b, decided(invariantRule(5, 0, a, a, b, c))),
			},
		},
		{
			name: "each pooler's own seed rule",
			statuses: []*clustermetadatapb.ConsensusStatus{
				statusWith(a, decided(invariantRule(0, 1, nil))),
				statusWith(b, decided(func() *clustermetadatapb.ShardRule {
					r := invariantRule(0, 1, nil)
					r.DurabilityPolicy.RequiredCount = 3
					return r
				}())),
			},
		},
		{
			// multiorch's copy carries a description the pooler doesn't store.
			name: "a told rule and the stored copy of it",
			statuses: []*clustermetadatapb.ConsensusStatus{{
				Id:              a,
				CurrentPosition: &clustermetadatapb.PoolerPosition{Position: decided(invariantRule(1, 0, a, a, b, c))},
				ReplicationPrimary: &clustermetadatapb.ReplicationPrimary{Position: decided(func() *clustermetadatapb.ShardRule {
					r := invariantRule(1, 0, a, a, b, c)
					r.DurabilityPolicy = topoclient.AtLeastN(2)
					return r
				}())},
			}},
		},
		{
			name: "an outstanding proposal ahead of its decision",
			statuses: []*clustermetadatapb.ConsensusStatus{
				statusWith(a, &clustermetadatapb.RulePosition{Decision: invariantRule(5, 0, a, a, b, c), Proposal: invariantRule(5, 1, a, a, b)}),
			},
		},
		{
			name: "same number, different leader",
			statuses: []*clustermetadatapb.ConsensusStatus{
				statusWith(a, decided(invariantRule(5, 0, a, a, b, c))),
				statusWith(b, decided(invariantRule(5, 0, b, a, b, c))),
			},
			wantErr: "a and b report different rules numbered 5.0",
		},
		{
			name: "a later rule in the term names a new leader",
			statuses: []*clustermetadatapb.ConsensusStatus{
				statusWith(a, decided(invariantRule(5, 0, a, a, b, c))),
				statusWith(b, decided(invariantRule(5, 1, b, a, b, c))),
			},
		},
		{
			name: "same number, different cohort",
			statuses: []*clustermetadatapb.ConsensusStatus{
				statusWith(a, decided(invariantRule(5, 0, a, a, b, c))),
				statusWith(b, decided(invariantRule(5, 0, a, a, b))),
			},
			wantErr: "a and b report different rules numbered 5.0",
		},
		{
			name: "a told rule contradicts a held one",
			statuses: []*clustermetadatapb.ConsensusStatus{
				statusWith(a, decided(invariantRule(6, 0, a, a, b, c))),
				{
					Id:                 b,
					CurrentPosition:    &clustermetadatapb.PoolerPosition{Position: decided(invariantRule(5, 0, a, a, b, c))},
					ReplicationPrimary: &clustermetadatapb.ReplicationPrimary{Position: decided(invariantRule(6, 0, c, a, b, c))},
				},
			},
			wantErr: "a and b report different rules numbered 6.0",
		},
		{
			name: "an outstanding proposal older than its decision",
			statuses: []*clustermetadatapb.ConsensusStatus{
				statusWith(a, &clustermetadatapb.RulePosition{Decision: invariantRule(5, 0, a, a, b, c), Proposal: invariantRule(4, 0, a, a, b, c)}),
			},
			wantErr: "a has proposal 4.0 outstanding but has already decided 5.0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := CheckRulesConsistent(tt.statuses)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}
