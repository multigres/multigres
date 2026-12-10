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

package decisiontable

import (
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multiorch/internal/snapshot"
)

// The golden file shows each case as what the analyzer is given: the shard's
// rule and what each pooler reported, in plain phrases. A change to how a
// report is encoded should only change this file.

// describeShard renders sa, one line for the shard's rule and one per pooler.
func describeShard(sa *snapshot.Shard) string {
	var b strings.Builder
	if r := sa.HighestIntendedRule().PossiblyUndecidedRule(); r != nil {
		fmt.Fprintf(&b, "%-11s %s\n", "shard", describeRule(sa, r, true))
	} else {
		bp := sa.BootstrapDurabilityPolicy
		fmt.Fprintf(&b, "%-11s no pooler holds a rule yet; bootstrap needs any %d to confirm writes\n", "shard", bp.GetRequiredCount())
	}
	for _, p := range sa.Poolers {
		fmt.Fprintf(&b, "%-11s %s\n", poolerName(p.GetMultipooler().GetId()), describePooler(sa, p))
	}
	return b.String()
}

// poolerName is the pooler's name, with its cell when that isn't zone1.
func poolerName(id *clustermetadatapb.ID) string {
	if id.GetCell() != "zone1" {
		return id.GetName() + "@" + id.GetCell()
	}
	return id.GetName()
}

// ago renders how long before sa.Now ts was.
func ago(sa *snapshot.Shard, ts *timestamppb.Timestamp) string {
	return shortDuration(sa.Now.Sub(ts.AsTime())) + " ago"
}

// describeRule renders a rule: its number, leader and, for the shard's rule,
// its cohort, policy and age.
func describeRule(sa *snapshot.Shard, r *clustermetadatapb.ShardRule, full bool) string {
	n := r.GetRuleNumber()
	leader := "names no leader"
	if r.GetLeaderId() != nil {
		leader = "names " + r.GetLeaderId().GetName() + " as leader"
	}
	s := fmt.Sprintf("rule %d.%d %s", n.GetCoordinatorTerm(), n.GetLeaderSubterm(), leader)
	shardRule := sa.HighestIntendedRule().PossiblyUndecidedRule()
	if !full {
		// A pooler's rule shows its cohort only where it differs from the shard's.
		if !sameMembers(r.GetCohortMembers(), shardRule.GetCohortMembers()) {
			s += " over " + memberNames(r.GetCohortMembers())
		}
		return s
	}
	s += " over " + memberNames(r.GetCohortMembers())
	cohort := len(r.GetCohortMembers())
	policy := r.GetDurabilityPolicy()
	var acks string
	switch policy.GetQuorumType() {
	case clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N:
		acks = fmt.Sprintf("any %d of %d must confirm writes", policy.GetRequiredCount(), cohort)
	case clustermetadatapb.QuorumType_QUORUM_TYPE_MULTI_CELL_AT_LEAST_N:
		acks = fmt.Sprintf("confirmations from %d cells needed, of %d members", policy.GetRequiredCount(), cohort)
	default:
		acks = fmt.Sprintf("durability policy of unknown type %s, %d members", policy.GetQuorumType(), cohort)
	}
	return fmt.Sprintf("%s; %s; written %s", s, acks, ago(sa, r.GetCreationTime()))
}

// describePosition renders a WAL position: its decided rule and any proposal.
func describePosition(sa *snapshot.Shard, pos *clustermetadatapb.RulePosition) string {
	s := describeRule(sa, pos.GetDecision(), false) + " (decided)"
	if !commonconsensus.IsRuleDecided(pos) {
		s += ", then " + describeRule(sa, pos.GetProposal(), false) + " (proposed)"
	}
	return s
}

// describePooler renders what p reported, leaving out what it didn't.
func describePooler(sa *snapshot.Shard, p *multiorchdatapb.PoolerHealthState) string {
	if p.GetLastSeen() == nil {
		return "never reported"
	}
	parts := []string{"reported " + ago(sa, p.GetLastSeen())}
	if _, ok := sa.TombstoneIDs[topoclient.ComponentIDString(p.GetMultipooler().GetId())]; ok {
		parts = append(parts, "shut down")
	}
	st := p.GetStatus()
	if pg := describePostgres(sa, p); pg != "" {
		parts = append(parts, pg)
	}
	if rs := st.GetReplicationStatus(); rs != nil {
		parts = append(parts, describeReplication(sa, rs))
	}
	if ts := st.GetPrimaryStatus().GetQuorumCommitTs(); ts != nil {
		parts = append(parts, "last quorum commit "+ago(sa, ts))
	}
	cs := p.GetConsensusStatus()
	pos := cs.GetCurrentPosition().GetPosition()
	if pos != nil {
		parts = append(parts, "WAL: "+describePosition(sa, pos))
	}
	if told := cs.GetReplicationPrimary().GetPosition(); told != nil {
		if t := describePosition(sa, told); t != describePosition(sa, pos) {
			parts = append(parts, "told: "+t)
		}
	}
	if rev := cs.GetTermRevocation(); rev != nil {
		r := fmt.Sprintf("accepted a recruit for term %d", rev.GetRevokedBelowTerm())
		if ts := rev.GetCoordinatorInitiatedAt(); ts != nil {
			r += " " + ago(sa, ts)
		}
		parts = append(parts, r)
	}
	av := p.GetAvailabilityStatus()
	if av.GetCohortEligibilityStatus().GetSignal() == clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE {
		parts = append(parts, "says it is leaving the cohort")
	}
	if ls := av.GetLeadershipStatus(); ls.GetSignal() == clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION {
		parts = append(parts, fmt.Sprintf("asks to step down as leader of term %d", ls.GetLeaderTerm()))
	}
	return strings.Join(parts, "; ")
}

// describePostgres renders a pooler's postgres, or "" if it reported none.
func describePostgres(sa *snapshot.Shard, p *multiorchdatapb.PoolerHealthState) string {
	st := p.GetStatus()
	if st.GetPostgresStatus() == multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_UNKNOWN && p.GetLastPostgresReadyTime() == nil {
		return ""
	}
	if !st.GetPostgresRunning() {
		return "postgres not running, last answered " + ago(sa, p.GetLastPostgresReadyTime())
	}
	state := map[multipoolermanagerdatapb.PostgresStatus]string{
		multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY:   "postgres is a primary",
		multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY:   "postgres is a standby",
		multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PROMOTING: "postgres is promoting",
	}[st.GetPostgresStatus()]
	if state == "" {
		state = "postgres running"
	}
	if st.GetPostgresReady() {
		return state
	}
	return fmt.Sprintf("%s, last answered %s", state, ago(sa, p.GetLastPostgresReadyTime()))
}

// describeReplication renders a follower's replication.
func describeReplication(sa *snapshot.Shard, rs *multipoolermanagerdatapb.StandbyReplicationStatus) string {
	from := "the leader"
	switch rs.GetPrimaryConnInfo().GetHost() {
	case "":
		return "no primary configured"
	case dtLeaderHost:
	default:
		from = "another primary"
	}
	if rs.GetWalReceiverStatus() != "streaming" {
		return "configured for " + from + ", not streaming"
	}
	s := "streaming from " + from
	if ts := rs.GetLastMsgReceiveTime(); ts != nil {
		s += ", last message " + ago(sa, ts)
	}
	if ts := rs.GetLastReceiveLsnAdvanceTime(); ts != nil {
		s += ", new WAL " + ago(sa, ts)
	}
	if ts := rs.GetQuorumCommitTs(); ts != nil {
		s += ", last quorum commit " + ago(sa, ts)
	}
	return s
}

// shortDuration prints d without zero trailing units: 1h, not 1h0m0s.
func shortDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

// memberNames lists a cohort's members.
func memberNames(ids []*clustermetadatapb.ID) string {
	if len(ids) == 0 {
		return "no cohort"
	}
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = poolerName(id)
	}
	return strings.Join(names, ", ")
}

// sameMembers reports whether a and b list the same members in the same order.
func sameMembers(a, b []*clustermetadatapb.ID) bool {
	return memberNames(a) == memberNames(b)
}
