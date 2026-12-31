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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multiorch/internal/snapshot"
	"github.com/multigres/multigres/go/services/multiorch/recovery/analysis/internal/analysistest"
)

func TestCheckDisruption(t *testing.T) {
	id := func(name string) *clustermetadatapb.ID {
		return &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell", Name: name}
	}
	a, b, c := id("a"), id("b"), id("c")
	healthy := func() *snapshot.Shard {
		sa := &snapshot.Shard{Now: time.Now(), AvailabilityPolicy: DefaultAvailabilityPolicy()}
		rule := &clustermetadatapb.ShardRule{
			RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
			CoordinatorId:    &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIORCH, Cell: "cell", Name: "orch"},
			LeaderId:         c,
			CohortMembers:    []*clustermetadatapb.ID{a, b, c},
			DurabilityPolicy: &clustermetadatapb.DurabilityPolicy{QuorumType: clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N, RequiredCount: 2},
		}
		for _, member := range rule.CohortMembers {
			h := &multiorchdatapb.PoolerHealthState{
				Multipooler: &clustermetadatapb.Multipooler{Id: member, Hostname: member.Name, PortMap: map[string]int32{"postgres": 5432}},
				LastSeen:    timestamppb.New(sa.Now),
				Status:      &multipoolermanagerdatapb.Status{IsInitialized: true, PostgresReady: true},
				AvailabilityStatus: &clustermetadatapb.AvailabilityStatus{CohortEligibilityStatus: &clustermetadatapb.CohortEligibilityStatus{
					Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_ELIGIBLE,
				}},
				ConsensusStatus: &clustermetadatapb.ConsensusStatus{Id: member, CurrentPosition: &clustermetadatapb.PoolerPosition{
					Lsn:      "0/100",
					Position: &clustermetadatapb.RulePosition{Decision: proto.CloneOf(rule)},
				}},
			}
			if member == c {
				h.Status.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY
				h.Status.PrimaryStatus = &multipoolermanagerdatapb.PrimaryStatus{Ready: true, ConnectedFollowers: []*clustermetadatapb.ID{a, b}}
			} else {
				h.Status.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY
				h.Status.ReplicationStatus = &multipoolermanagerdatapb.StandbyReplicationStatus{
					PrimaryConnInfo:   &multipoolermanagerdatapb.PrimaryConnInfo{Host: c.Name, Port: 5432},
					LastReceiveLsn:    "0/100",
					WalReceiverStatus: "streaming",
				}
			}
			sa.Poolers = append(sa.Poolers, h)
		}
		return sa
	}

	t.Run("healthy cohort permits one restart without changing membership", func(t *testing.T) {
		sa := healthy()
		for _, target := range []*clustermetadatapb.ID{a, b, c} {
			require.NoError(t, CheckDisruption(sa, target))
			require.Len(t, sa.HighestIntendedRule().Decision().GetCohortMembers(), 3)
		}
		require.Error(t, CheckDisruption(sa, id("unknown")))
	})
	t.Run("primary loss requires a viable failover proposal", func(t *testing.T) {
		sa := healthy()
		// A and B have enough votes by count, but consensus cannot use
		// A's position without an LSN.
		sa.PoolerHealth(a).ConsensusStatus.CurrentPosition.Lsn = ""
		require.ErrorContains(t, CheckDisruption(sa, c), "no viable failover proposal")
	})
	t.Run("the advertised policy can carry a description missing from WAL", func(t *testing.T) {
		sa := healthy()
		cs := sa.PoolerHealth(a).ConsensusStatus
		advertised := proto.CloneOf(cs.CurrentPosition.Position)
		cs.ReplicationPrimary = &clustermetadatapb.ReplicationPrimary{Position: advertised}
		advertised.Decision.DurabilityPolicy.Description = "At least 2 nodes must acknowledge"
		require.NoError(t, CheckDisruption(sa, b))
		advertised.Decision.DurabilityPolicy.RequiredCount = 3
		require.ErrorContains(t, CheckDisruption(sa, b), "conflicting rule")
	})
	t.Run("over-recruitment blocks the other replica until recovery", func(t *testing.T) {
		sa := healthy()
		sa.PoolerHealth(a).ConsensusStatus.TermRevocation = &clustermetadatapb.TermRevocation{
			RevokedBelowTerm:       2,
			OutgoingRule:           sa.HighestIntendedRule().Decision().GetRuleNumber(),
			CoordinatorInitiatedAt: timestamppb.New(sa.Now),
		}
		// Revocation alone is enough, even before streaming observations change.
		require.ErrorContains(t, CheckDisruption(sa, b), "revoked")
		require.NoError(t, CheckDisruption(sa, a))

		// C can still commit with B. Repair waits for a possible election
		// to finish, but a restart of B would leave C without a replica.
		sa.PoolerHealth(a).Status.ReplicationStatus.WalReceiverStatus = ""
		sa.PoolerHealth(c).Status.PrimaryStatus.ConnectedFollowers = []*clustermetadatapb.ID{b}
		analyzer := &RecruitAbandonedAnalyzer{factory: analysistest.ActionFactory{}}
		problems, err := analyzer.Analyze(sa)
		require.NoError(t, err)
		require.Empty(t, problems)
		require.ErrorContains(t, CheckDisruption(sa, b), "revoked")

		// Expiring the repair grace period does not itself restore A.
		sa.Now = sa.Now.Add(sa.AvailabilityPolicy.RecruitAbandonedAfter)
		for _, p := range sa.Poolers {
			p.LastSeen = timestamppb.New(sa.Now)
		}
		problems, err = analyzer.Analyze(sa)
		require.NoError(t, err)
		require.Len(t, problems, 1)
		require.ErrorContains(t, CheckDisruption(sa, b), "revoked")

		// The leader advances the rule to 1.1. A retains its old promise
		// but can now follow C again.
		for _, p := range sa.Poolers {
			p.ConsensusStatus.CurrentPosition.Position.Decision.RuleNumber = &clustermetadatapb.RuleNumber{CoordinatorTerm: 1, LeaderSubterm: 1}
		}
		require.ErrorContains(t, CheckDisruption(sa, b), "not streaming")
		sa.PoolerHealth(a).Status.ReplicationStatus.WalReceiverStatus = "streaming"
		sa.PoolerHealth(c).Status.PrimaryStatus.ConnectedFollowers = []*clustermetadatapb.ID{a, b}
		require.NoError(t, CheckDisruption(sa, b))
	})
	t.Run("each end must confirm replication", func(t *testing.T) {
		sa := healthy()
		sa.PoolerHealth(a).Status.ReplicationStatus.WalReceiverStatus = ""
		require.ErrorContains(t, CheckDisruption(sa, b), "not streaming")
		sa = healthy()
		sa.PoolerHealth(c).Status.PrimaryStatus.ConnectedFollowers = []*clustermetadatapb.ID{b}
		require.ErrorContains(t, CheckDisruption(sa, b), "connection")
	})
	t.Run("missing stale and shutdown survivors", func(t *testing.T) {
		sa := healthy()
		sa.TombstoneIDs = map[topoclient.ComponentID]struct{}{topoclient.ComponentIDString(a): {}}
		require.Error(t, CheckDisruption(sa, b))
		sa = healthy()
		sa.PoolerHealth(a).LastSeen = timestamppb.New(sa.Now.Add(-time.Minute))
		require.Error(t, CheckDisruption(sa, b))
		sa.Poolers = sa.Poolers[1:]
		require.Error(t, CheckDisruption(sa, b))
	})
	t.Run("a second primary or mismatched identity blocks disruption", func(t *testing.T) {
		sa := healthy()
		sa.PoolerHealth(b).Status.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY
		require.ErrorContains(t, CheckDisruption(sa, b), "unexpected primary")
		sa = healthy()
		sa.PoolerHealth(b).ConsensusStatus.Id = a
		require.ErrorContains(t, CheckDisruption(sa, b), "identity mismatch")
	})
	t.Run("unsettled or conflicting rule on the target", func(t *testing.T) {
		sa := healthy()
		pos := sa.PoolerHealth(b).ConsensusStatus.CurrentPosition.Position
		pos.Proposal = &clustermetadatapb.ShardRule{RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 2}}
		require.Error(t, CheckDisruption(sa, b))
		pos.Proposal = nil
		pos.Decision.LeaderId = b
		require.Error(t, CheckDisruption(sa, b))
	})
	t.Run("durability and recruitment are separate requirements", func(t *testing.T) {
		sa := healthy()
		setPolicy := func(n int32) {
			for _, p := range sa.Poolers {
				p.ConsensusStatus.CurrentPosition.Position.Decision.DurabilityPolicy.RequiredCount = n
			}
		}
		setPolicy(3)
		require.ErrorContains(t, CheckDisruption(sa, b), "durability")
		// With AT_LEAST_1 the omitted member could commit alone.
		setPolicy(1)
		require.ErrorContains(t, CheckDisruption(sa, b), "cannot recruit")
	})
}
