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
	"sort"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/tools/pgutil"
)

// MinDurablePosition returns a position that statuses prove durable: every
// leader a later rule can appoint holds the WAL up to it. It is a lower bound.
// A pooler that sent no status is taken to hold nothing, so more statuses can
// only raise the result. (Discovery during a failover asks the opposite
// question, what may be durable, and takes a pooler it did not hear from to
// hold anything.)
//
// The statuses are joined as discovery joins them (discoverOutgoing): base is
// the highest rule any status knows to be decided, and latest is the newest
// rule any status records in its WAL, an undecided proposal on top of base or
// base itself.
//
// The join is only trusted when latest's leader says the same. Its status
// must be among statuses, and must itself know base as decided and record
// latest. A rule is decided by its leader, so a status that knows a decision
// the leader does not shows that another pooler has decided it, on a timeline
// of its own (a takeover decides a stuck proposal before it writes its own
// rule), and the leader's WAL can no longer be reasoned about from these
// statuses. The same holds when the leader's status is simply older than the
// others; asking again resolves that.
//
// A status counts toward an LSN under latest when all of these hold:
//
//   - its WAL ends in latest, so it is on the timeline the LSN is measured on;
//   - it has promised no term after latest's (its revocation). A pooler
//     recruited for a later term has stopped following latest's leader, and
//     what it stores afterwards belongs to the later term;
//   - it is a member of the cohort that a write under the transition must
//     reach (RuleTransition.WritePolicy): the decision's, or while a rule
//     change is in flight the cohort of the policy satisfying both rules.
//
// The result is the highest LSN that the statuses that count, and have
// reached it, satisfy that policy at (DurabilityPolicy.SatisfiedBy, which must
// accept every superset of a set it accepts), with base and latest as its
// rule position.
//
// When no LSN can be shown, the result is base at LSN 0/0: a decided rule is
// durable, and nothing more is known. That is the answer when the statuses
// that count do not satisfy the policy, and whenever latest is a rule of a
// later term than base that is not yet decided: nothing written since a
// revocation is durable before the new term's rule is.
//
// It fails when there are no statuses, when none knows a decided rule, when
// two statuses disagree on the content of a rule, when the status of latest's
// leader is missing or does not agree with the join, and when the policy a
// write must satisfy cannot be worked out.
//
// A position is only comparable with another of the same term, and only
// covers WAL written under rules up to its own: use HoldsWAL, not the LSNs, to
// ask whether the result covers a position.
//
// The proof does not cover a rule revoked by certificate rather than by
// recruitment (proveRevokedByCert), whose outgoing cohort is not recruited.
func MinDurablePosition(statuses []*clustermetadatapb.ConsensusStatus) (*clustermetadatapb.PoolerPosition, error) {
	if len(statuses) == 0 {
		return nil, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "no consensus statuses to find a durable position in")
	}
	view, err := discoverOutgoing(statuses)
	if err != nil {
		return nil, mterrors.Wrap(err, "the consensus statuses are inconsistent")
	}
	if ruleNumberIsUnset(view.base.GetRuleNumber()) {
		return nil, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "no consensus status knows a decided rule")
	}
	transition := view.transition()
	if err := checkLeaderAgrees(view, statuses); err != nil {
		return nil, err
	}
	base := &clustermetadatapb.PoolerPosition{
		Position: &clustermetadatapb.RulePosition{Decision: view.base},
		Lsn:      pgutil.LSN(0).String(),
	}
	latestTerm := view.latest.GetRuleNumber().GetCoordinatorTerm()
	if !transition.IsDecided() && latestTerm > view.base.GetRuleNumber().GetCoordinatorTerm() {
		return base, nil
	}
	policy, err := transition.WritePolicy()
	if err != nil {
		return nil, mterrors.Wrap(err, "cannot tell which policy a write must satisfy")
	}

	type holder struct {
		id  *clustermetadatapb.ID
		lsn pgutil.LSN
	}
	var holders []holder
	for _, cs := range filterCohortStatuses(policy.Cohort, view.holders) {
		if cs.GetTermRevocation().GetRevokedBelowTerm() > latestTerm {
			continue
		}
		lsn, err := pgutil.ParseLSN(cs.GetCurrentPosition().GetLsn())
		if err != nil {
			continue
		}
		holders = append(holders, holder{id: cs.GetId(), lsn: lsn})
	}
	// Most advanced first: the statuses that have reached holders[i].lsn are
	// holders[:i+1], so the first prefix that satisfies the policy gives the
	// highest durable LSN.
	sort.Slice(holders, func(i, j int) bool { return holders[i].lsn > holders[j].lsn })
	ids := make([]*clustermetadatapb.ID, 0, len(holders))
	for _, h := range holders {
		ids = append(ids, h.id)
		if policy.Policy.SatisfiedBy(ids) == nil {
			return &clustermetadatapb.PoolerPosition{Position: transition.Position(), Lsn: h.lsn.String()}, nil
		}
	}
	return base, nil
}

// checkLeaderAgrees returns nil if the status of view.latest's leader is among
// statuses and shows what view shows: base as its decision and latest as the
// newest rule in its WAL. See MinDurablePosition for why the join needs it.
func checkLeaderAgrees(view outgoingView, statuses []*clustermetadatapb.ConsensusStatus) error {
	for _, cs := range statuses {
		if !RuleNamesLeader(view.latest, cs.GetId()) {
			continue
		}
		position := cs.GetCurrentPosition().GetPosition()
		own := RuleNumberPositionOf(position)
		if CompareRuleNumbers(own.Decision, view.base.GetRuleNumber()) != 0 ||
			CompareRuleNumbers(own.LatestWALRule(), view.latest.GetRuleNumber()) != 0 {
			return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE,
				"leader %s records %s, but the statuses together show %s: its WAL cannot be reasoned about from them",
				topoclient.ClusterIDString(cs.GetId()), FormatRulePosition(position), view.transition())
		}
		return nil
	}
	return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "no status from the leader of rule %s",
		FormatRuleNumber(view.latest.GetRuleNumber()))
}

// HoldsWAL reports whether a pooler at have holds the WAL up to want: both end
// in a rule of the same term, the rule of have is the rule of want or a later
// one, and the LSN of have has reached the LSN of want.
//
// LSNs of different terms are on different timelines and say nothing about
// each other, so a position of a later term does not hold one of an earlier
// term. Within a term, a position that ends in an earlier rule than want was
// worked out under that earlier rule's policy, which says nothing about WAL
// written under the rule of want. A missing position, or an LSN that cannot be
// parsed, holds nothing and is held by nothing.
//
// An equal term is taken to mean the same timeline. Two poolers can for a
// moment both end in a rule of one term on different timelines: a takeover
// decides the old leader's stuck proposal on its own timeline before it
// writes its own rule. MinDurablePosition never returns a position from such a
// moment, because the leader then does not agree with the join
// (checkLeaderAgrees) and the poolers of the takeover have promised a later
// term. So have must be a result of MinDurablePosition, and want a position of
// the leader whose statuses it was given.
func HoldsWAL(have, want *clustermetadatapb.PoolerPosition) bool {
	if have == nil || want == nil {
		return false
	}
	haveRule := RuleNumberPositionOf(have.GetPosition()).LatestWALRule()
	wantRule := RuleNumberPositionOf(want.GetPosition()).LatestWALRule()
	// The same term, and within it the rule of have is not behind that of want.
	if haveRule.GetCoordinatorTerm() != wantRule.GetCoordinatorTerm() || haveRule.GetLeaderSubterm() < wantRule.GetLeaderSubterm() {
		return false
	}
	haveLSN, err := pgutil.ParseLSN(have.GetLsn())
	if err != nil {
		return false
	}
	wantLSN, err := pgutil.ParseLSN(want.GetLsn())
	if err != nil {
		return false
	}
	return haveLSN >= wantLSN
}
