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
	"errors"
	"fmt"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

// RuleTransition is a RulePosition read as a transition: a settled decision and,
// while a rule change is in flight, the proposal that will replace it. Its methods
// make the caller say which half it means instead of reaching into the proto;
// mixing up Decision() and PossiblyUndecidedRule() is how a leader gets named
// before it has been installed.
//
// Build one from an intended-level source such as HighestIntendedRule. Wrapping a
// pooler's own recorded position states that it is being used as an intended rule.
//
// The zero value is an empty transition; every method is nil-safe.
type RuleTransition struct {
	pos *clustermetadatapb.RulePosition
}

// NewRuleTransition wraps pos. pos may be nil.
func NewRuleTransition(pos *clustermetadatapb.RulePosition) RuleTransition {
	return RuleTransition{pos: pos}
}

// IsEmpty reports whether no rule has been established: neither the decision nor
// the proposal carries a real rule number. Rule numbers start above {0,0}, which
// is the sentinel for "none yet" (see ruleNumberIsUnset), so a position holding
// only that is empty, just as a nil one is. The rule accessors still return
// whatever such a placeholder holds (it can carry the initial cohort), so callers
// that need an established rule check IsEmpty first.
func (t RuleTransition) IsEmpty() bool {
	return ruleNumberIsUnset(t.pos.GetDecision().GetRuleNumber()) &&
		ruleNumberIsUnset(t.pos.GetProposal().GetRuleNumber())
}

// Position unwraps the underlying RulePosition, for proto fields and
// compare-and-swap anchors that take one.
func (t RuleTransition) Position() *clustermetadatapb.RulePosition {
	return t.pos
}

// IsDecided reports whether there is no outstanding proposal: the decision is
// already the most advanced rule known.
func (t RuleTransition) IsDecided() bool {
	return IsRuleDecided(t.pos)
}

// Decision is the last settled rule.
func (t RuleTransition) Decision() *clustermetadatapb.ShardRule {
	return t.pos.GetDecision()
}

// Proposal is the outstanding undecided rule, or nil.
func (t RuleTransition) Proposal() *clustermetadatapb.ShardRule {
	return t.pos.GetProposal()
}

// PossiblyUndecidedRule is the proposal if one is outstanding, otherwise the
// decision. It is the rule the shard is heading to, which may not have been
// confirmed decided yet.
func (t RuleTransition) PossiblyUndecidedRule() *clustermetadatapb.ShardRule {
	return PossiblyUndecidedRule(t.pos)
}

// WritePolicy is the policy, with its cohort, that a write made under this
// transition must satisfy to be acknowledged: the decision's alone when no
// proposal is outstanding, or the one that satisfies both the decision's and
// the proposal's (PolicyTransition.Both) while a rule change is in flight. It
// fails when the decision carries no policy, when an outstanding proposal
// carries none (a well-formed proposal always has full ShardRule content, so
// that is corrupt state rather than "no proposal"), or when the change from
// one to the other is not one BuildPolicyTransition supports.
func (t RuleTransition) WritePolicy() (PolicyWithCohort, error) {
	decision := t.Decision()
	if decision.GetDurabilityPolicy() == nil {
		return PolicyWithCohort{}, errors.New("no decision durability policy")
	}
	outgoing, err := NewPolicyWithCohort(decision.GetCohortMembers(), decision.GetDurabilityPolicy())
	if err != nil {
		return PolicyWithCohort{}, fmt.Errorf("invalid decision durability policy: %w", err)
	}
	if t.IsDecided() {
		return outgoing, nil
	}
	proposal := t.Proposal()
	if proposal.GetDurabilityPolicy() == nil {
		return PolicyWithCohort{}, errors.New("no proposal durability policy")
	}
	incoming, err := NewPolicyWithCohort(proposal.GetCohortMembers(), proposal.GetDurabilityPolicy())
	if err != nil {
		return PolicyWithCohort{}, fmt.Errorf("invalid proposal durability policy: %w", err)
	}
	transition, err := BuildPolicyTransition(outgoing, incoming)
	if err != nil {
		return PolicyWithCohort{}, fmt.Errorf("computing decision->proposal transition: %w", err)
	}
	return transition.Both, nil
}

// IntendedLeaderID is the leader the shard is heading to: the one the proposal
// names if one is outstanding, otherwise the decision's. Nil if there is no rule.
func (t RuleTransition) IntendedLeaderID() *clustermetadatapb.ID {
	return t.PossiblyUndecidedRule().GetLeaderId()
}

// CompareAuthority returns negative, zero or positive as t carries less, the same, or
// more authority than other. See the CompareAuthority function for the ordering.
func (t RuleTransition) CompareAuthority(other RuleTransition) int {
	return CompareAuthority(t.pos, other.pos)
}

// IsRevokedBy reports whether revocation revokes this transition's rule. See
// IsRuleRevoked.
func (t RuleTransition) IsRevokedBy(revocation *clustermetadatapb.TermRevocation) bool {
	return IsRuleRevoked(t.pos, revocation)
}

// String renders the transition for logs, e.g. "5.0" or "5.0 proposal=6.0".
func (t RuleTransition) String() string {
	return FormatRulePosition(t.pos)
}
