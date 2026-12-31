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

package analysis

import (
	"errors"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multiorch/consensus"
	"github.com/multigres/multigres/go/services/multiorch/internal/snapshot"
)

// CheckDisruption evaluates one temporary outage against a fresh shard snapshot.
// The target remains in the committed cohort. The caller must serialize
// disruptions and refresh the snapshot before each one. No slot is reserved.
// For a primary, the check only evaluates failover feasibility. A planned
// restart still needs a switchover and a new check on the former primary.
func CheckDisruption(sa *snapshot.Shard, target *clustermetadatapb.ID) error {
	if sa == nil || target.GetName() == "" || sa.PoolerHealth(target) == nil {
		return errors.New("unknown disruption target")
	}
	if _, shutdown := sa.TombstoneIDs[topoclient.ComponentIDString(target)]; shutdown {
		return errors.New("disruption target is already shut down")
	}
	transition := sa.HighestIntendedRule()
	if transition.IsEmpty() || !transition.IsDecided() {
		return errors.New("shard has no settled rule")
	}
	rule := transition.Decision()
	leader := sa.PoolerHealth(rule.GetLeaderId())
	if !intendedLeaderServing(sa) ||
		!snapshot.LeaderWritesProgressing(leader, transition, sa.Now, sa.AvailabilityPolicy.LeaderChangeFreshness) ||
		!leader.GetStatus().GetPrimaryStatus().GetReady() || !commonconsensus.IsActiveLeader(leader.GetConsensusStatus()) {
		return errors.New("committed leader is not serving")
	}

	if err := checkDisruptionObservations(sa, rule); err != nil {
		return err
	}

	cohort := rule.GetCohortMembers()
	if !containsPooler(cohort, rule.GetLeaderId()) {
		return errors.New("leader is outside the committed cohort")
	}
	// Check the leader even if it is the target. An unhealthy replica can
	// itself be restarted, but may never vouch for another member's restart.
	var survivors []*multiorchdatapb.PoolerHealthState
	for _, id := range cohort {
		isTarget := proto.Equal(id, target)
		if isTarget && !proto.Equal(id, rule.GetLeaderId()) {
			continue
		}
		p := sa.PoolerHealth(id)
		if _, shutdown := sa.TombstoneIDs[topoclient.ComponentIDString(id)]; shutdown || p == nil {
			return fmt.Errorf("cohort member %s is absent or shut down", topoclient.ClusterIDString(id))
		}
		if err := checkRecoveredMember(sa, p, leader, transition); err != nil {
			return fmt.Errorf("cohort member %s: %w", topoclient.ClusterIDString(id), err)
		}
		if !isTarget {
			survivors = append(survivors, p)
		}
	}

	policy, err := commonconsensus.NewPolicyFromProto(rule.GetDurabilityPolicy())
	if err != nil {
		return err
	}
	remaining := cohortWithout(cohort, target)
	if err := policy.SatisfiedBy(remaining); err != nil {
		return fmt.Errorf("survivors cannot satisfy durability: %w", err)
	}
	if err := commonconsensus.CheckSufficientRecruitment(policy, cohort, remaining); err != nil {
		return fmt.Errorf("survivors cannot recruit: %w", err)
	}
	if proto.Equal(target, rule.GetLeaderId()) {
		// The hypothetical term exceeds every observed promise. The last
		// coordinator's ID suffices for this local pre-vote.
		coordinator := leader.GetConsensusStatus().GetCurrentPosition().GetPosition().GetDecision().GetCoordinatorId()
		if err := consensus.CheckFailoverPossible(survivors, coordinator, sa.Now); err != nil {
			return fmt.Errorf("no viable failover proposal: %w", err)
		}
	}
	return nil
}

func checkDisruptionObservations(sa *snapshot.Shard, rule *clustermetadatapb.ShardRule) error {
	// HighestIntendedRule ranks positions by authority. A tie can hide
	// conflicting content, including on the pooler about to be stopped.
	for _, p := range sa.Poolers {
		id := poolerID(p)
		if p.GetStatus().GetPostgresStatus() == multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY && !proto.Equal(id, rule.GetLeaderId()) {
			return fmt.Errorf("unexpected primary %s", topoclient.ClusterIDString(id))
		}
		cs := p.GetConsensusStatus()
		if cs != nil && !proto.Equal(id, cs.GetId()) {
			return fmt.Errorf("consensus identity mismatch for %s", topoclient.ClusterIDString(id))
		}
		pos := cs.GetCurrentPosition().GetPosition()
		if !commonconsensus.IsRuleDecided(pos) {
			return fmt.Errorf("pooler %s has a pending proposal", topoclient.ClusterIDString(id))
		}
		advertised := commonconsensus.ReplicationPrimaryOrNil(cs).GetPosition().GetDecision()
		for _, known := range []*clustermetadatapb.ShardRule{pos.GetDecision(), advertised} {
			if commonconsensus.CompareRuleNumbers(known.GetRuleNumber(), rule.GetRuleNumber()) == 0 && !commonconsensus.SameRecordedRule(known, rule) {
				return fmt.Errorf("pooler %s reports a conflicting rule", topoclient.ClusterIDString(id))
			}
		}
	}
	return nil
}

func checkRecoveredMember(sa *snapshot.Shard, p, leader *multiorchdatapb.PoolerHealthState, transition commonconsensus.RuleTransition) error {
	eligibility := p.GetAvailabilityStatus().GetCohortEligibilityStatus().GetSignal()
	if !recruitable(p, sa.Now, sa.AvailabilityPolicy.ObservationFreshness) || !p.GetStatus().GetPostgresReady() ||
		eligibility != clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_ELIGIBLE {
		return errors.New("stale, unready or ineligible")
	}
	cs := p.GetConsensusStatus()
	rule := transition.Decision()
	if !commonconsensus.SameRecordedRule(cs.GetCurrentPosition().GetPosition().GetDecision(), rule) {
		return errors.New("has not installed the committed rule")
	}
	// This is the same rule test as revocationStrandsFollower. With the
	// committed rule installed it also checks self-revocation. The grace
	// period applies only to repair, never to relying on this member.
	if transition.IsRevokedBy(cs.GetTermRevocation()) {
		return errors.New("has revoked the committed rule")
	}
	if proto.Equal(poolerID(p), rule.GetLeaderId()) {
		return nil
	}
	host, port := leaderEndpoint(leader)
	if p.GetStatus().GetPostgresStatus() != multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY ||
		!walReplayNotPaused(p) || !followerStreamingFromLeader(sa, p, host, port) {
		return errors.New("not streaming from the committed leader")
	}
	if !containsPooler(leader.GetStatus().GetPrimaryStatus().GetConnectedFollowers(), poolerID(p)) {
		return errors.New("leader does not report a connection")
	}
	return nil
}

func containsPooler(ids []*clustermetadatapb.ID, id *clustermetadatapb.ID) bool {
	return slices.ContainsFunc(ids, func(other *clustermetadatapb.ID) bool { return proto.Equal(other, id) })
}
