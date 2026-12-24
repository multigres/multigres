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

// DurableLSN returns the highest LSN that statuses show to be durable under
// rule: every leader a later rule can appoint holds the WAL up to it.
//
// rule must be decided. statuses are consensus statuses of poolers; those of
// poolers outside rule's cohort are ignored.
//
// A cohort member counts when its status shows both of:
//
//   - its latest decided rule is rule, so its WAL is on rule's timeline;
//   - no revocation it accepted revokes rule (IsRuleRevoked). A member recruited
//     away from rule has stopped following its leader, and the WAL it reports
//     may already have been counted by the coordinator that recruited it.
//
// An LSN is durable when the members that count and have reached it satisfy
// rule's durability policy (DurabilityPolicy.SatisfiedBy). This is the same
// question CheckSufficientRecruitment asks, from the other side: a coordinator
// may appoint a leader only once the members it did not recruit cannot satisfy
// the policy, so it recruited at least one member of every set that can, the
// members holding the LSN included. That member reports a position at or after
// the LSN when it is recruited, and the new leader is chosen at or after the
// most advanced recruit (minimumLeaderPosition). No policy-specific code is
// needed here: a policy defines durability through SatisfiedBy alone, which
// must accept every superset of a set it accepts.
//
// The proof does not cover a rule revoked by certificate rather than by
// recruitment (proveRevokedByCert).
//
// It fails with UNAVAILABLE when the members that count do not satisfy the
// policy at any LSN.
func DurableLSN(rule *clustermetadatapb.ShardRule, statuses []*clustermetadatapb.ConsensusStatus) (pgutil.LSN, error) {
	if rule == nil || ruleNumberIsUnset(rule.GetRuleNumber()) {
		return 0, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "no decided rule to hold WAL under")
	}
	policy, err := NewPolicyFromProto(rule.GetDurabilityPolicy())
	if err != nil {
		return 0, mterrors.Wrap(err, "the rule's durability policy is invalid")
	}
	type holder struct {
		id  *clustermetadatapb.ID
		lsn pgutil.LSN
	}
	cohort := poolerKeysOf(rule.GetCohortMembers())
	var holders []holder
	for _, cs := range statuses {
		if _, member := cohort[topoclient.ClusterIDString(cs.GetId())]; !member {
			continue
		}
		held := cs.GetCurrentPosition()
		if CompareRuleNumbers(held.GetPosition().GetDecision().GetRuleNumber(), rule.GetRuleNumber()) != 0 {
			continue
		}
		if IsRuleRevoked(held.GetPosition(), cs.GetTermRevocation()) {
			continue
		}
		lsn, err := pgutil.ParseLSN(held.GetLsn())
		if err != nil {
			continue
		}
		holders = append(holders, holder{id: cs.GetId(), lsn: lsn})
	}
	// Most advanced first: the members that have reached holders[i].lsn are
	// holders[:i+1], so the first prefix that satisfies the policy gives the
	// highest durable LSN.
	sort.Slice(holders, func(i, j int) bool { return holders[i].lsn > holders[j].lsn })
	ids := make([]*clustermetadatapb.ID, 0, len(holders))
	for _, h := range holders {
		ids = append(ids, h.id)
		if policy.SatisfiedBy(ids) == nil {
			return h.lsn, nil
		}
	}
	return 0, mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE,
		"no WAL is durable under rule %s: its members %s that follow it do not satisfy %s",
		FormatRuleNumber(rule.GetRuleNumber()), formatIDs(ids), policy.Description())
}
