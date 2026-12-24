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

	"github.com/stretchr/testify/require"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

func TestDurableLSN(t *testing.T) {
	id := func(name string) *clustermetadatapb.ID {
		return &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell1", Name: name}
	}
	ruleAt := func(term int64) *clustermetadatapb.ShardRule {
		return &clustermetadatapb.ShardRule{
			RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: term},
			LeaderId:      id("a"),
			CohortMembers: []*clustermetadatapb.ID{id("a"), id("b"), id("c")},
			DurabilityPolicy: &clustermetadatapb.DurabilityPolicy{
				QuorumType: clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N, RequiredCount: 2,
			},
		}
	}
	rule := ruleAt(5)
	at := func(r *clustermetadatapb.ShardRule, lsn string) *clustermetadatapb.PoolerPosition {
		return &clustermetadatapb.PoolerPosition{Position: &clustermetadatapb.RulePosition{Decision: r}, Lsn: lsn}
	}
	status := func(name string, pos *clustermetadatapb.PoolerPosition) *clustermetadatapb.ConsensusStatus {
		return &clustermetadatapb.ConsensusStatus{Id: id(name), CurrentPosition: pos}
	}
	// recruited is a status whose pooler accepted a revocation of rule 5 for term 6.
	recruited := func(name string, pos *clustermetadatapb.PoolerPosition) *clustermetadatapb.ConsensusStatus {
		cs := status(name, pos)
		cs.TermRevocation = &clustermetadatapb.TermRevocation{
			RevokedBelowTerm: 6,
			OutgoingRule:     rule.GetRuleNumber(),
		}
		return cs
	}
	leader := status("a", at(rule, "0/500"))

	tests := []struct {
		name     string
		statuses []*clustermetadatapb.ConsensusStatus
		// want is the durable LSN, "" when none is.
		want string
	}{
		{
			name:     "the leader alone does not satisfy the policy",
			statuses: []*clustermetadatapb.ConsensusStatus{leader},
		},
		{
			name:     "a standby at the leader's position",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, status("b", at(rule, "0/500"))}, want: "0/500",
		},
		{
			name:     "a standby behind the leader bounds it",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, status("b", at(rule, "0/400"))}, want: "0/400",
		},
		{
			name:     "the more advanced standby sets it",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, status("b", at(rule, "0/300")), status("c", at(rule, "0/400"))}, want: "0/400",
		},
		{
			name:     "two standbys hold it without the leader",
			statuses: []*clustermetadatapb.ConsensusStatus{status("b", at(rule, "0/300")), status("c", at(rule, "0/400"))}, want: "0/300",
		},
		{
			name:     "a standby still on an older rule is on another timeline",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, status("b", at(ruleAt(4), "0/900"))},
		},
		{
			name:     "a standby on a newer rule is on another timeline",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, status("b", at(ruleAt(6), "0/900"))},
		},
		{
			name:     "a standby recruited away from the rule does not count",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, recruited("b", at(rule, "0/500")), status("c", at(rule, "0/200"))}, want: "0/200",
		},
		{
			name:     "a pooler outside the cohort does not count",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, status("observer", at(rule, "0/500"))},
		},
		{
			name:     "the same pooler twice counts once",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, leader},
		},
		{
			name:     "a status with no readable LSN does not count",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, status("b", at(rule, ""))},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DurableLSN(rule, tt.statuses)
			if tt.want == "" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got.String())
		})
	}

	t.Run("no decided rule", func(t *testing.T) {
		_, err := DurableLSN(nil, nil)
		require.Error(t, err)
	})
}
