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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

// durabilityTest builds rules and statuses of a cohort {a, b, c} led by a,
// two of whom must hold a write.
type durabilityTest struct{}

func (durabilityTest) id(name string) *clustermetadatapb.ID {
	return &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell1", Name: name}
}

// rule is rule term.subterm led by leader over members, needing required of them.
func (d durabilityTest) rule(term, subterm int64, leader string, required int32, members ...string) *clustermetadatapb.ShardRule {
	cohort := make([]*clustermetadatapb.ID, 0, len(members))
	for _, m := range members {
		cohort = append(cohort, d.id(m))
	}
	return &clustermetadatapb.ShardRule{
		RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: term, LeaderSubterm: subterm},
		LeaderId:      d.id(leader),
		CohortMembers: cohort,
		DurabilityPolicy: &clustermetadatapb.DurabilityPolicy{
			QuorumType: clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N, RequiredCount: required,
		},
	}
}

// at is a position whose WAL records decision, then proposal if not nil, at lsn.
func (durabilityTest) at(decision, proposal *clustermetadatapb.ShardRule, lsn string) *clustermetadatapb.PoolerPosition {
	return &clustermetadatapb.PoolerPosition{Position: &clustermetadatapb.RulePosition{Decision: decision, Proposal: proposal}, Lsn: lsn}
}

func (d durabilityTest) status(name string, pos *clustermetadatapb.PoolerPosition) *clustermetadatapb.ConsensusStatus {
	return &clustermetadatapb.ConsensusStatus{Id: d.id(name), CurrentPosition: pos}
}

// promised is status with a promise to a coordinator of term, made while from
// was the pooler's rule.
func (d durabilityTest) promised(term int64, from *clustermetadatapb.ShardRule, cs *clustermetadatapb.ConsensusStatus) *clustermetadatapb.ConsensusStatus {
	cs.TermRevocation = &clustermetadatapb.TermRevocation{RevokedBelowTerm: term, OutgoingRule: from.GetRuleNumber()}
	return cs
}

func TestMinDurablePosition(t *testing.T) {
	d := durabilityTest{}
	r5 := d.rule(5, 0, "a", 2, "a", "b", "c")
	r4 := d.rule(4, 0, "a", 2, "a", "b", "c")
	// A leader-led change of rule 5.0 that drops c from the cohort.
	r51 := d.rule(5, 1, "a", 2, "a", "b")
	// The rule of a takeover by b.
	r6 := d.rule(6, 0, "b", 2, "a", "b", "c")
	leader := d.status("a", d.at(r5, nil, "0/500"))

	tests := []struct {
		name     string
		statuses []*clustermetadatapb.ConsensusStatus
		// wantRule and wantLSN are the latest WAL rule and the LSN of the
		// result; a nil wantRule means no position can be shown at all.
		wantRule *clustermetadatapb.ShardRule
		wantLSN  string
	}{
		{
			name:     "the leader alone shows only its decided rule",
			statuses: []*clustermetadatapb.ConsensusStatus{leader},
			wantRule: r5, wantLSN: "0/0",
		},
		{
			name:     "a standby at the leader's position",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, d.status("b", d.at(r5, nil, "0/500"))},
			wantRule: r5, wantLSN: "0/500",
		},
		{
			name:     "a standby behind the leader bounds it",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, d.status("b", d.at(r5, nil, "0/400"))},
			wantRule: r5, wantLSN: "0/400",
		},
		{
			name:     "the more advanced standby sets it",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, d.status("b", d.at(r5, nil, "0/300")), d.status("c", d.at(r5, nil, "0/400"))},
			wantRule: r5, wantLSN: "0/400",
		},
		{
			name:     "two standbys with the leader behind them",
			statuses: []*clustermetadatapb.ConsensusStatus{d.status("a", d.at(r5, nil, "0/100")), d.status("b", d.at(r5, nil, "0/300")), d.status("c", d.at(r5, nil, "0/400"))},
			wantRule: r5, wantLSN: "0/300",
		},
		{
			name:     "nothing can be shown without the leader's status",
			statuses: []*clustermetadatapb.ConsensusStatus{d.status("b", d.at(r5, nil, "0/300")), d.status("c", d.at(r5, nil, "0/400"))},
		},
		{
			name:     "a standby whose WAL ends in an older rule is not counted",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, d.status("b", d.at(r4, nil, "0/900"))},
			wantRule: r5, wantLSN: "0/0",
		},
		{
			name: "a standby that promised a later term is not counted",
			statuses: []*clustermetadatapb.ConsensusStatus{
				leader, d.promised(6, r5, d.status("b", d.at(r5, nil, "0/500"))), d.status("c", d.at(r5, nil, "0/200")),
			},
			wantRule: r5, wantLSN: "0/200",
		},
		{
			// A recruit of term 6 follows the new leader and records its
			// undecided rule. Its LSN is on term 6's timeline and says nothing
			// about the term-5 leader's WAL.
			name: "a recruit that records the next term's undecided rule proves nothing about the old term",
			statuses: []*clustermetadatapb.ConsensusStatus{
				d.status("a", d.at(r5, nil, "0/100")),
				d.promised(6, r5, d.status("c", d.at(r5, r6, "0/400"))),
			},
		},
		{
			// A takeover decided the old leader's stuck proposal 5.1 on its
			// own timeline before writing its rule, and a pooler following
			// it reports 5.1 as decided. The old leader, which still has 5.1
			// as a proposal, did not decide it.
			name: "a decision the leader does not know was made on another timeline",
			statuses: []*clustermetadatapb.ConsensusStatus{
				d.status("a", d.at(r5, r51, "0/500")),
				d.status("b", d.at(r51, nil, "0/900")),
			},
		},
		{
			name: "nothing is durable under a takeover's rule until it is decided",
			statuses: []*clustermetadatapb.ConsensusStatus{
				d.promised(6, r5, d.status("b", d.at(r5, r6, "0/400"))),
				d.promised(6, r5, d.status("c", d.at(r5, r6, "0/400"))),
			},
			wantRule: r5, wantLSN: "0/0",
		},
		{
			name: "a decided takeover rule is durable where its holders are",
			statuses: []*clustermetadatapb.ConsensusStatus{
				d.status("a", d.at(r5, nil, "0/900")), // the deposed leader
				d.promised(6, r5, d.status("b", d.at(r6, nil, "0/450"))),
				d.promised(6, r5, d.status("c", d.at(r5, r6, "0/420"))), // has not replayed the decision
			},
			wantRule: r6, wantLSN: "0/420",
		},
		{
			// While 5.1 is undecided a write must satisfy both rules, and only
			// poolers that record 5.1 count.
			name: "a rule change in flight needs holders of the proposal that satisfy both rules",
			statuses: []*clustermetadatapb.ConsensusStatus{
				d.status("a", d.at(r5, r51, "0/500")),
				d.status("b", d.at(r5, r51, "0/450")),
				d.status("c", d.at(r5, nil, "0/500")), // has not received 5.1
			},
			wantRule: r51, wantLSN: "0/450",
		},
		{
			name: "a rule change in flight that only the leader records shows only the decided rule",
			statuses: []*clustermetadatapb.ConsensusStatus{
				d.status("a", d.at(r5, r51, "0/500")),
				d.status("b", d.at(r5, nil, "0/500")),
				d.status("c", d.at(r5, nil, "0/500")),
			},
			wantRule: r5, wantLSN: "0/0",
		},
		{
			name:     "a pooler outside the cohort is not counted",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, d.status("observer", d.at(r5, nil, "0/500"))},
			wantRule: r5, wantLSN: "0/0",
		},
		{
			name:     "the same pooler twice counts once",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, leader},
			wantRule: r5, wantLSN: "0/0",
		},
		{
			name:     "a status with no readable LSN is not counted",
			statuses: []*clustermetadatapb.ConsensusStatus{leader, d.status("b", d.at(r5, nil, ""))},
			wantRule: r5, wantLSN: "0/0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := MinDurablePosition(tt.statuses)
			if tt.wantRule == nil {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantLSN, got.GetLsn())
			assert.Zero(t, CompareRuleNumbers(tt.wantRule.GetRuleNumber(), RuleNumberPositionOf(got.GetPosition()).LatestWALRule()),
				"latest rule %s", FormatRulePosition(got.GetPosition()))
		})
	}

	t.Run("no statuses", func(t *testing.T) {
		_, err := MinDurablePosition(nil)
		require.Error(t, err)
	})
	t.Run("no decided rule", func(t *testing.T) {
		_, err := MinDurablePosition([]*clustermetadatapb.ConsensusStatus{d.status("a", d.at(nil, nil, "0/500"))})
		require.Error(t, err)
	})
	t.Run("statuses that disagree on a rule's content", func(t *testing.T) {
		other := d.rule(5, 0, "b", 2, "a", "b", "c")
		_, err := MinDurablePosition([]*clustermetadatapb.ConsensusStatus{leader, d.status("b", d.at(other, nil, "0/500"))})
		require.Error(t, err)
	})
}

func TestHoldsWAL(t *testing.T) {
	d := durabilityTest{}
	r5 := d.rule(5, 0, "a", 2, "a", "b", "c")
	r51 := d.rule(5, 1, "a", 2, "a", "b")
	r6 := d.rule(6, 0, "b", 2, "a", "b", "c")

	assert.True(t, HoldsWAL(d.at(r5, nil, "0/500"), d.at(r5, nil, "0/500")))
	assert.True(t, HoldsWAL(d.at(r5, nil, "0/600"), d.at(r5, nil, "0/500")))
	assert.False(t, HoldsWAL(d.at(r5, nil, "0/400"), d.at(r5, nil, "0/500")))
	assert.True(t, HoldsWAL(d.at(r5, r51, "0/600"), d.at(r5, nil, "0/500")), "a later rule of the same term is the same timeline")
	assert.False(t, HoldsWAL(d.at(r5, nil, "0/600"), d.at(r5, r51, "0/500")), "a position under an earlier rule says nothing of WAL written under a later one")
	assert.False(t, HoldsWAL(d.at(r6, nil, "0/900"), d.at(r5, nil, "0/500")), "a later term's WAL does not hold an earlier term's")
	assert.False(t, HoldsWAL(d.at(r5, r6, "0/900"), d.at(r5, nil, "0/500")), "nor does WAL that ends in a later term's proposal")
	assert.False(t, HoldsWAL(d.at(r5, nil, "0/900"), d.at(r6, nil, "0/500")))
	assert.False(t, HoldsWAL(nil, d.at(r5, nil, "0/500")))
	assert.False(t, HoldsWAL(d.at(r5, nil, "0/500"), nil))
	assert.False(t, HoldsWAL(d.at(r5, nil, ""), d.at(r5, nil, "0/500")))
}
