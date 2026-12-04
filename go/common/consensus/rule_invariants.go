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
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// Rules that no correct run of the protocol produces. Finding one means state
// was corrupted or a component has a bug, so a human should look before
// anything acts on it.

// isSeedRule reports whether rn is 0.1, the placeholder rule each pooler writes
// for itself when it creates its schema, before the shard is bootstrapped.
func isSeedRule(rn *clustermetadatapb.RuleNumber) bool {
	return rn.GetCoordinatorTerm() == 0 && rn.GetLeaderSubterm() == 1
}

// ValidateShardRule returns an error if rule can't be a rule the protocol
// produces: the seed rule 0.1 with a cohort or leader, any other rule without
// a cohort, a member listed twice, a leader outside the cohort, or a
// durability policy that can't be read or that the cohort can never satisfy.
func ValidateShardRule(rule *clustermetadatapb.ShardRule) error {
	if rule == nil {
		return nil
	}
	members := rule.GetCohortMembers()
	number := FormatRuleNumber(rule.GetRuleNumber())
	if isSeedRule(rule.GetRuleNumber()) {
		if len(members) > 0 || rule.GetLeaderId() != nil {
			return invalidRule("seed rule %s has a cohort or leader", number)
		}
		return nil
	}
	if len(members) == 0 {
		return invalidRule("rule %s has no cohort", number)
	}
	keys := make(map[string]bool, len(members))
	for _, id := range members {
		key := topoclient.ClusterIDString(id)
		if keys[key] {
			return invalidRule("rule %s lists %s in its cohort twice", number, id.GetName())
		}
		keys[key] = true
	}
	if leader := rule.GetLeaderId(); leader != nil && !keys[topoclient.ClusterIDString(leader)] {
		return invalidRule("rule %s names %s as leader, outside its cohort", number, leader.GetName())
	}
	policy, err := NewPolicyFromProto(rule.GetDurabilityPolicy())
	if err != nil {
		return invalidRule("rule %s has a durability policy that can't be read: %v", number, err)
	}
	if err := policy.SatisfiedBy(members); err != nil {
		return invalidRule("rule %s can never confirm a write: its cohort can't satisfy its durability policy: %v", number, err)
	}
	return nil
}

// CheckRulesConsistent returns an error if the rules in statuses contradict
// each other: two different rules with one number, which has a single writer,
// or an outstanding proposal not numbered above its pooler's decision. It
// ignores the seed rule 0.1, which each pooler writes for itself. The returned
// ID is the pooler whose report shows the contradiction.
func CheckRulesConsistent(statuses []*clustermetadatapb.ConsensusStatus) (*clustermetadatapb.ID, error) {
	type seen struct {
		rule     *clustermetadatapb.ShardRule
		reporter string
	}
	byNumber := map[string]seen{}
	for _, cs := range statuses {
		reporter := cs.GetId().GetName()
		if err := checkProposalAheadOfDecision(reporter, cs.GetCurrentPosition().GetPosition()); err != nil {
			return cs.GetId(), err
		}
		for _, pos := range []*clustermetadatapb.RulePosition{
			cs.GetCurrentPosition().GetPosition(),
			ReplicationPrimaryOrNil(cs).GetPosition(),
		} {
			for _, rule := range []*clustermetadatapb.ShardRule{pos.GetDecision(), pos.GetProposal()} {
				if ruleNumberIsUnset(rule.GetRuleNumber()) || isSeedRule(rule.GetRuleNumber()) {
					continue
				}
				number := FormatRuleNumber(rule.GetRuleNumber())
				if first, ok := byNumber[number]; !ok {
					byNumber[number] = seen{rule, reporter}
				} else if !sameRuleContent(first.rule, rule) {
					return cs.GetId(), invalidRule("%s and %s report different rules numbered %s", first.reporter, reporter, number)
				}
			}
		}
	}
	return nil, nil
}

// checkProposalAheadOfDecision returns an error if pos has an outstanding
// proposal not numbered above its decision: a proposal is written before its
// decision, and a later one has a higher number.
func checkProposalAheadOfDecision(reporter string, pos *clustermetadatapb.RulePosition) error {
	if IsRuleDecided(pos) || pos.GetDecision() == nil {
		return nil
	}
	proposal, decision := pos.GetProposal().GetRuleNumber(), pos.GetDecision().GetRuleNumber()
	if CompareRuleNumbers(proposal, decision) <= 0 {
		return invalidRule("%s has proposal %s outstanding but has already decided %s",
			reporter, FormatRuleNumber(proposal), FormatRuleNumber(decision))
	}
	return nil
}

func invalidRule(format string, args ...any) error {
	return mterrors.Errorf(mtrpcpb.Code_INTERNAL, format, args...)
}
