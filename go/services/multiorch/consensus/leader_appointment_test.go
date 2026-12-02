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
	"context"
	"log/slog"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	consensusdatapb "github.com/multigres/multigres/go/pb/consensusdata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

// createMockNode creates a mock pooler for testing using FakeClient.
// rule is the current shard rule shared by all nodes in the cluster (nil if no leader exists).
func createMockNode(fakeClient *rpcclient.FakeClient, name string, term int64, walPosition string, healthy bool, rule *clustermetadatapb.ShardRule) *multiorchdatapb.PoolerHealthState {
	poolerID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      name,
	}

	pooler := &clustermetadatapb.Multipooler{
		Id:       poolerID,
		Hostname: "localhost",
		PortMap: map[string]int32{
			"grpc": 9000,
		},
	}

	poolerKey := topoclient.ComponentIDString(poolerID)

	fakeClient.SetStatusResponse(poolerKey, &multipoolermanagerdatapb.StatusResponse{
		ConsensusStatus: &clustermetadatapb.ConsensusStatus{
			Id: poolerID,
			TermRevocation: &clustermetadatapb.TermRevocation{
				RevokedBelowTerm: term,
			},
			CurrentPosition: &clustermetadatapb.PoolerPosition{
				Lsn:      walPosition,
				Position: &clustermetadatapb.RulePosition{Decision: rule},
			},
		},
	})

	var consensusTerm *clustermetadatapb.TermRevocation
	if term > 0 {
		consensusTerm = &clustermetadatapb.TermRevocation{
			RevokedBelowTerm: term,
		}
	}

	healthState := &multiorchdatapb.PoolerHealthState{
		Multipooler:     pooler,
		ConsensusStatus: &clustermetadatapb.ConsensusStatus{TermRevocation: consensusTerm},
		Status: &multipoolermanagerdatapb.Status{
			IsInitialized:   term > 0,
			PostgresRunning: healthy,
		},
	}
	if healthy {
		healthState.LastSeen = timestamppb.Now()
	}
	return healthState
}

func TestAppointLeader(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	coordID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIORCH,
		Cell:      "test-cell",
		Name:      "test-coordinator",
	}

	fakeClient := rpcclient.NewFakeClient()
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	c := NewCoordinator(coordID, ts, fakeClient, logger)

	// Build the committed rule shared by all nodes. Coordinator term 5 means
	// the new revocation will be at term 6.
	cohortIDs := []*clustermetadatapb.ID{
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "mp1"},
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "mp2"},
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "mp3"},
	}
	// AT_LEAST_3 forces tryBuildProposal to wait for all three recruits before
	// forming quorum, making leader selection deterministic regardless of
	// recruit-RPC completion order.
	outgoingRule := &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
		LeaderId:         cohortIDs[0],
		CohortMembers:    cohortIDs,
		DurabilityPolicy: topoclient.AtLeastN(3),
	}

	// mp1 has the highest LSN, so failover should pick it as leader.
	walPositions := []string{"0/3000000", "0/2000000", "0/1000000"}
	cohort := make([]*multiorchdatapb.PoolerHealthState, 0, len(cohortIDs))
	for i, id := range cohortIDs {
		mp := createMockNode(fakeClient, id.Name, 5, walPositions[i], true, outgoingRule)
		// Pre-vote runs over cached cohort statuses (not Recruit responses), so
		// we need an Id and a populated CurrentPosition with the committed rule
		// here too. createMockNode leaves these fields zero on the cached status.
		mp.ConsensusStatus.Id = id
		mp.ConsensusStatus.CurrentPosition = &clustermetadatapb.PoolerPosition{
			Lsn:      walPositions[i],
			Position: &clustermetadatapb.RulePosition{Decision: outgoingRule},
		}
		key := topoclient.ComponentIDString(id)
		fakeClient.RecruitResponses[key] = &consensusdatapb.RecruitResponse{
			ConsensusStatus: &clustermetadatapb.ConsensusStatus{
				Id: id,
				CurrentPosition: &clustermetadatapb.PoolerPosition{
					Lsn:      walPositions[i],
					Position: &clustermetadatapb.RulePosition{Decision: outgoingRule},
				},
			},
		}
		require.NoError(t, ts.CreateMultipooler(ctx, mp.Multipooler))
		cohort = append(cohort, mp)
	}

	shardRef := &clustermetadatapb.ShardRef{Database: "testdb", TableGroup: "default", Shard: "shard0"}
	require.NoError(t, c.AppointLeader(ctx, shardRef, cohort, "test_failover"))

	// The designated leader (mp1) should receive a Promote with the full
	// CoordinatorProposal.
	leaderKey := topoclient.ComponentIDString(cohortIDs[0])
	propReq, ok := fakeClient.PromoteRequests[leaderKey]
	require.True(t, ok, "Promote should be sent to designated leader %s", cohortIDs[0].Name)
	require.NotNil(t, propReq.GetProposal())
	require.Equal(t, "test_failover", propReq.GetReason())
	require.Equal(t, "mp1", propReq.GetProposal().GetProposalLeader().GetId().GetName(),
		"failover should pick mp1 (highest LSN) as leader")
	require.Equal(t, int64(6), propReq.GetProposal().GetTermRevocation().GetRevokedBelowTerm(),
		"revocation term should be max prior term (5) + 1")

	// Followers should receive SetPrimary carrying the same leader + rule
	// (no Promote).
	for _, id := range cohortIDs[1:] {
		key := topoclient.ComponentIDString(id)
		_, isPromote := fakeClient.PromoteRequests[key]
		require.False(t, isPromote, "Promote should NOT be sent to follower %s", id.Name)
		stp, ok := fakeClient.SetPrimaryRequests[key]
		require.True(t, ok, "SetPrimary should be sent to %s", id.Name)
		require.Equal(t, "mp1", stp.GetReplicationPrimary().GetPrimary().GetId().GetName(),
			"follower %s should be informed of mp1 as leader", id.Name)
		require.Equal(t, int64(6), commonconsensus.PossiblyUndecidedRule(stp.GetReplicationPrimary().GetPosition()).GetRuleNumber().GetCoordinatorTerm())
	}
}

// TestAppointLeader_PropagatesUndecidedMostAdvancedWALPosition confirms that
// normal failover (requireOutgoingQuorum) trusts the cohort's most-advanced
// position as the outgoing baseline even when it's an undecided proposal —
// no separate quorum-verification step is needed, since the fresh write
// this promotion performs can't get its own synchronous ack unless the
// position it supersedes was already durable. mp1 is both the only cohort
// member and the only node reporting the undecided proposal, so recruitment
// trivially succeeds; the resulting rule keeps mp1 as leader (propagation
// never changes cohort or durability policy — see validateProposal).
func TestAppointLeader_PropagatesUndecidedMostAdvancedWALPosition(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	coordID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIORCH,
		Cell:      "test-cell",
		Name:      "test-coordinator",
	}

	fakeClient := rpcclient.NewFakeClient()
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	c := NewCoordinator(coordID, ts, fakeClient, logger)

	mpID := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "mp1"}
	oldRule := &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 3},
		LeaderId:         mpID,
		CohortMembers:    []*clustermetadatapb.ID{mpID},
		DurabilityPolicy: topoclient.AtLeastN(1),
	}
	undecidedProposal := &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 4},
		LeaderId:         mpID,
		CohortMembers:    []*clustermetadatapb.ID{mpID},
		DurabilityPolicy: topoclient.AtLeastN(1),
	}

	mp := createMockNode(fakeClient, "mp1", 3, "0/1000000", true, oldRule)
	mp.ConsensusStatus.Id = mpID
	mp.ConsensusStatus.CurrentPosition = &clustermetadatapb.PoolerPosition{
		Lsn:      "0/1000000",
		Position: &clustermetadatapb.RulePosition{Decision: oldRule, Proposal: undecidedProposal},
	}
	require.NoError(t, ts.CreateMultipooler(ctx, mp.Multipooler))

	fakeClient.RecruitResponses[topoclient.ComponentIDString(mpID)] = &consensusdatapb.RecruitResponse{
		ConsensusStatus: &clustermetadatapb.ConsensusStatus{
			Id: mpID,
			CurrentPosition: &clustermetadatapb.PoolerPosition{
				Lsn:      "0/1000000",
				Position: &clustermetadatapb.RulePosition{Decision: oldRule, Proposal: undecidedProposal},
			},
		},
	}

	shardRef := &clustermetadatapb.ShardRef{Database: "testdb", TableGroup: "default", Shard: "shard0"}
	require.NoError(t, c.AppointLeader(ctx, shardRef, []*multiorchdatapb.PoolerHealthState{mp}, "test_failover"))

	leaderKey := topoclient.ComponentIDString(mpID)
	propReq, ok := fakeClient.PromoteRequests[leaderKey]
	require.True(t, ok, "Promote should be sent to mp1")
	require.NotNil(t, propReq.GetProposal())
	require.Equal(t, "mp1", propReq.GetProposal().GetProposalLeader().GetId().GetName())
	require.Equal(t, int64(5), propReq.GetProposal().GetTermRevocation().GetRevokedBelowTerm(),
		"revocation term should exceed the undecided proposal's term (4) by one")
	proposedTransition := propReq.GetProposal().GetProposedTransition()
	require.Equal(t, int64(4), proposedTransition.GetDecision().GetRuleNumber().GetCoordinatorTerm(),
		"the undecided proposal is trusted as the outgoing decision")
	require.ElementsMatch(t, []*clustermetadatapb.ID{mpID}, proposedTransition.GetProposal().GetCohortMembers(),
		"propagation preserves the outgoing cohort — only the leader is re-proposed")
}

func TestAppointInitialLeader(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	coordID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIORCH,
		Cell:      "test-cell",
		Name:      "test-coordinator",
	}

	fakeClient := rpcclient.NewFakeClient()
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	require.NoError(t, ts.CreateDatabase(ctx, "testdb", &clustermetadatapb.Database{
		Name:                      "testdb",
		BootstrapDurabilityPolicy: topoclient.AtLeastN(3),
	}))

	c := NewCoordinator(coordID, ts, fakeClient, logger)

	// AT_LEAST_3 forces tryBuild to wait for all three recruits before
	// quorum forms, making leader selection deterministic regardless of
	// recruit-RPC completion order.
	cohortIDs := []*clustermetadatapb.ID{
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "mp1"},
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "mp2"},
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "mp3"},
	}
	// mp1 has the highest LSN; bootstrap should pick it as leader. Each node
	// carries the sentinel rule that createSidecarSchema writes during db
	// init: term 0 / subterm 1, empty cohort, but a real durability policy.
	// {0,0} is reserved codebase-wide as the "no rule recorded" sentinel, so
	// the initial row is never actually zero. AppointInitialLeader requires
	// a rule to derive the cert from.
	sentinelRule := &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{LeaderSubterm: 1},
		DurabilityPolicy: topoclient.AtLeastN(3),
	}
	walPositions := []string{"0/2000000", "0/1500000", "0/1000000"}
	cohort := make([]*multiorchdatapb.PoolerHealthState, 0, len(cohortIDs))
	for i, id := range cohortIDs {
		mp := createMockNode(fakeClient, id.Name, 0, walPositions[i], true, sentinelRule)
		mp.Status.IsInitialized = true
		mp.Status.PostgresReady = true
		mp.Status.PostgresRunning = true
		// Cached cohort statuses populate Id and CurrentPosition (with sentinel
		// rule) so MostAdvancedWALPosition can derive the cert and pre-vote can
		// run on real positions. Fresh nodes carry no prior term revocation.
		mp.ConsensusStatus = &clustermetadatapb.ConsensusStatus{
			Id: id,
			CurrentPosition: &clustermetadatapb.PoolerPosition{
				Lsn:      walPositions[i],
				Position: &clustermetadatapb.RulePosition{Decision: sentinelRule},
			},
		}
		key := topoclient.ComponentIDString(id)
		fakeClient.RecruitResponses[key] = &consensusdatapb.RecruitResponse{
			ConsensusStatus: &clustermetadatapb.ConsensusStatus{
				Id: id,
				CurrentPosition: &clustermetadatapb.PoolerPosition{
					Lsn:      walPositions[i],
					Position: &clustermetadatapb.RulePosition{Decision: sentinelRule},
				},
			},
		}
		require.NoError(t, ts.CreateMultipooler(ctx, mp.Multipooler))
		cohort = append(cohort, mp)
	}

	shardRef := &clustermetadatapb.ShardRef{Database: "testdb", TableGroup: "default", Shard: "shard0"}
	require.NoError(t, c.AppointInitialLeader(ctx, shardRef, cohort))

	// The designated leader (mp1) should receive a Promote carrying the
	// bootstrap proposal.
	leaderKey := topoclient.ComponentIDString(cohortIDs[0])
	propReq, ok := fakeClient.PromoteRequests[leaderKey]
	require.True(t, ok, "Promote should be sent to designated leader %s", cohortIDs[0].Name)
	require.NotNil(t, propReq.GetProposal())
	require.Equal(t, "ShardInit", propReq.GetReason())
	require.Equal(t, "mp1", propReq.GetProposal().GetProposalLeader().GetId().GetName(),
		"bootstrap should pick mp1 (highest LSN) as leader")
	// Fresh cluster: max prior term is 0, so the new revocation is term 1.
	require.Equal(t, int64(1), propReq.GetProposal().GetTermRevocation().GetRevokedBelowTerm(),
		"bootstrap revocation term should be 1")
	// Proposed rule carries the bootstrap policy and the full cohort.
	propRule := propReq.GetProposal().GetProposedTransition().GetProposal()
	require.Equal(t, int64(1), propRule.GetRuleNumber().GetCoordinatorTerm())
	require.Equal(t, int32(3), propRule.GetDurabilityPolicy().GetRequiredCount())
	require.Len(t, propRule.GetCohortMembers(), 3)

	// Followers should receive SetPrimary carrying the same leader + rule.
	for _, id := range cohortIDs[1:] {
		key := topoclient.ComponentIDString(id)
		_, isPromote := fakeClient.PromoteRequests[key]
		require.False(t, isPromote, "Promote should NOT be sent to follower %s", id.Name)
		stp, ok := fakeClient.SetPrimaryRequests[key]
		require.True(t, ok, "SetPrimary should be sent to %s", id.Name)
		require.Equal(t, "mp1", stp.GetReplicationPrimary().GetPrimary().GetId().GetName(),
			"follower %s should be informed of mp1 as leader", id.Name)
		require.Equal(t, int64(1), commonconsensus.PossiblyUndecidedRule(stp.GetReplicationPrimary().GetPosition()).GetRuleNumber().GetCoordinatorTerm())
	}
}

// TestAppointLeader_TiebreaksByResignation verifies that poolerHealthStateLess
// deprioritises nodes signalling REQUESTING_DEMOTION when LSNs are tied.
//
// Under synchronous replication all standbys ACK every write, so they routinely
// reach the same WAL position as the primary at shutdown. When SwitchPrimary
// quiesces the primary and multiorch triggers a new election, the resigned
// primary and each standby may be tied at the same flush LSN. Without the
// tiebreaker the resigned primary could be re-elected immediately, defeating
// the purpose of the switchover.
func TestAppointLeader_TiebreaksByResignation(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	coordID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIORCH,
		Cell:      "test-cell",
		Name:      "test-coordinator",
	}

	fakeClient := rpcclient.NewFakeClient()
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	c := NewCoordinator(coordID, ts, fakeClient, logger)

	cohortIDs := []*clustermetadatapb.ID{
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "resigned"},
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "standby"},
	}
	outgoingRule := &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
		LeaderId:         cohortIDs[0],
		CohortMembers:    cohortIDs,
		DurabilityPolicy: topoclient.AtLeastN(2),
	}

	// Both nodes share the same flush LSN — the common outcome after a clean
	// switchover where the primary quiesced before the standby caught up.
	const flushLSN = "0/2000000"

	resigned := createMockNode(fakeClient, "resigned", 5, flushLSN, true, outgoingRule)
	standby := createMockNode(fakeClient, "standby", 5, flushLSN, true, outgoingRule)

	// Mark the resigned node as REQUESTING_DEMOTION in its AvailabilityStatus.
	resigned.AvailabilityStatus = &clustermetadatapb.AvailabilityStatus{
		LeadershipStatus: &clustermetadatapb.LeadershipStatus{
			LeaderTerm: 5,
			Signal:     clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION,
		},
	}

	for i, mp := range []*multiorchdatapb.PoolerHealthState{resigned, standby} {
		id := cohortIDs[i]
		mp.ConsensusStatus.Id = id
		mp.ConsensusStatus.CurrentPosition = &clustermetadatapb.PoolerPosition{
			Lsn:      flushLSN,
			Position: &clustermetadatapb.RulePosition{Decision: outgoingRule},
		}
		fakeClient.RecruitResponses[topoclient.ComponentIDString(id)] = &consensusdatapb.RecruitResponse{
			ConsensusStatus: &clustermetadatapb.ConsensusStatus{
				Id: id,
				CurrentPosition: &clustermetadatapb.PoolerPosition{
					Lsn:      flushLSN,
					Position: &clustermetadatapb.RulePosition{Decision: outgoingRule},
				},
			},
		}
		require.NoError(t, ts.CreateMultipooler(ctx, mp.Multipooler))
	}

	cohort := []*multiorchdatapb.PoolerHealthState{resigned, standby}
	shardRef := &clustermetadatapb.ShardRef{Database: "postgres", TableGroup: "default", Shard: "0-inf"}

	require.NoError(t, c.AppointLeader(ctx, shardRef, cohort, "test_resignation_tiebreak"))

	// The standby (non-resigning) should have been promoted, not the resigned primary.
	standbyKey := topoclient.ComponentIDString(cohortIDs[1])
	_, promoted := fakeClient.PromoteRequests[standbyKey]
	require.True(t, promoted, "standby should be elected, not the resigning primary")

	resignedKey := topoclient.ComponentIDString(cohortIDs[0])
	_, promotedResigned := fakeClient.PromoteRequests[resignedKey]
	require.False(t, promotedResigned, "resigned primary should NOT be re-elected when a standby is available")
}

// TestAppointLeader_IneligibleMemberExcludedFromOutgoingRule confirms an
// INELIGIBLE member's decided rule does NOT influence outgoing_rule or the
// new revocation's term (see runFailover's pre-vote-check rationale) — it's
// excluded from that computation the same way it's excluded from recruiting.
func TestAppointLeader_IneligibleMemberExcludedFromOutgoingRule(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	coordID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIORCH,
		Cell:      "test-cell",
		Name:      "test-coordinator",
	}

	fakeClient := rpcclient.NewFakeClient()
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	c := NewCoordinator(coordID, ts, fakeClient, logger)

	cohortIDs := []*clustermetadatapb.ID{
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "departing"},
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "mp2"},
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "mp3"},
	}

	// "departing" committed a new decision (term 7) as leader and then began
	// graceful shutdown (INELIGIBLE) before mp2/mp3 replayed it — they're
	// still decided at term 4.
	higherRule := &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 7},
		LeaderId:         cohortIDs[0],
		CohortMembers:    cohortIDs,
		DurabilityPolicy: topoclient.AtLeastN(2),
	}
	lowerRule := &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 4},
		LeaderId:         cohortIDs[0],
		CohortMembers:    cohortIDs,
		DurabilityPolicy: topoclient.AtLeastN(2),
	}

	departing := createMockNode(fakeClient, "departing", 7, "0/1000000", true, higherRule)
	departing.AvailabilityStatus = &clustermetadatapb.AvailabilityStatus{
		CohortEligibilityStatus: &clustermetadatapb.CohortEligibilityStatus{
			Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE,
		},
	}
	departing.ConsensusStatus.Id = cohortIDs[0]
	departing.ConsensusStatus.CurrentPosition = &clustermetadatapb.PoolerPosition{
		Lsn:      "0/1000000",
		Position: &clustermetadatapb.RulePosition{Decision: higherRule},
	}
	require.NoError(t, ts.CreateMultipooler(ctx, departing.Multipooler))

	walPositions := []string{"0/2000000", "0/3000000"}
	cohort := []*multiorchdatapb.PoolerHealthState{departing}
	for i, id := range cohortIDs[1:] {
		mp := createMockNode(fakeClient, id.Name, 4, walPositions[i], true, lowerRule)
		mp.ConsensusStatus.Id = id
		mp.ConsensusStatus.CurrentPosition = &clustermetadatapb.PoolerPosition{
			Lsn:      walPositions[i],
			Position: &clustermetadatapb.RulePosition{Decision: lowerRule},
		}
		key := topoclient.ComponentIDString(id)
		fakeClient.RecruitResponses[key] = &consensusdatapb.RecruitResponse{
			ConsensusStatus: &clustermetadatapb.ConsensusStatus{
				Id: id,
				CurrentPosition: &clustermetadatapb.PoolerPosition{
					Lsn:      walPositions[i],
					Position: &clustermetadatapb.RulePosition{Decision: lowerRule},
				},
			},
		}
		require.NoError(t, ts.CreateMultipooler(ctx, mp.Multipooler))
		cohort = append(cohort, mp)
	}

	shardRef := &clustermetadatapb.ShardRef{Database: "testdb", TableGroup: "default", Shard: "shard0"}
	require.NoError(t, c.AppointLeader(ctx, shardRef, cohort, "test_ineligible_outgoing_rule"))

	// mp3 (highest LSN among the eligible pair) should be elected.
	leaderKey := topoclient.ComponentIDString(cohortIDs[2])
	propReq, ok := fakeClient.PromoteRequests[leaderKey]
	require.True(t, ok, "mp3 should be elected leader")
	require.Equal(t, int64(4), propReq.GetProposal().GetTermRevocation().GetOutgoingRule().GetCoordinatorTerm(),
		"outgoing_rule must reflect the eligible pair's decision, not departing's unreachable one")
	require.Equal(t, int64(5), propReq.GetProposal().GetTermRevocation().GetRevokedBelowTerm(),
		"revocation term should be max prior term among the eligible pair (4) + 1, not departing's (7) + 1")

	// The departing node must not have been contacted at all.
	departingKey := topoclient.ComponentIDString(cohortIDs[0])
	_, gotPromote := fakeClient.PromoteRequests[departingKey]
	_, gotSetPrimary := fakeClient.SetPrimaryRequests[departingKey]
	require.False(t, gotPromote || gotSetPrimary, "the departing INELIGIBLE node should not be contacted by the recruit round")
}

// TestAppointLeader_TiebreaksBySlotReadiness verifies that poolerHealthStateLess
// prefers the candidate with more failover-ready logical slots when candidates
// are otherwise tied (same WAL position, neither resigning). Promoting the
// slot-ready node keeps subscribers resumable across the failover instead of
// forcing a re-seed.
func TestAppointLeader_TiebreaksBySlotReadiness(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	coordID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIORCH,
		Cell:      "test-cell",
		Name:      "test-coordinator",
	}

	fakeClient := rpcclient.NewFakeClient()
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	c := NewCoordinator(coordID, ts, fakeClient, logger)

	cohortIDs := []*clustermetadatapb.ID{
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "slot_empty"},
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "slot_ready"},
	}
	outgoingRule := &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
		LeaderId:         cohortIDs[0],
		CohortMembers:    cohortIDs,
		DurabilityPolicy: topoclient.AtLeastN(2),
	}

	const flushLSN = "0/2000000"
	slotEmpty := createMockNode(fakeClient, "slot_empty", 5, flushLSN, true, outgoingRule)
	slotReady := createMockNode(fakeClient, "slot_ready", 5, flushLSN, true, outgoingRule)

	// Neither node is resigning and both are at the same WAL position — the only
	// difference is failover-slot readiness. slot_empty is listed first, so
	// without the slot tiebreak it would win on stable ordering.
	slotEmpty.Status.FailoverSlotsReady = 0
	slotReady.Status.FailoverSlotsReady = 2

	for i, mp := range []*multiorchdatapb.PoolerHealthState{slotEmpty, slotReady} {
		id := cohortIDs[i]
		mp.ConsensusStatus.Id = id
		mp.ConsensusStatus.CurrentPosition = &clustermetadatapb.PoolerPosition{
			Lsn:      flushLSN,
			Position: &clustermetadatapb.RulePosition{Decision: outgoingRule},
		}
		fakeClient.RecruitResponses[topoclient.ComponentIDString(id)] = &consensusdatapb.RecruitResponse{
			ConsensusStatus: &clustermetadatapb.ConsensusStatus{
				Id: id,
				CurrentPosition: &clustermetadatapb.PoolerPosition{
					Lsn:      flushLSN,
					Position: &clustermetadatapb.RulePosition{Decision: outgoingRule},
				},
			},
		}
		require.NoError(t, ts.CreateMultipooler(ctx, mp.Multipooler))
	}

	cohort := []*multiorchdatapb.PoolerHealthState{slotEmpty, slotReady}
	shardRef := &clustermetadatapb.ShardRef{Database: "postgres", TableGroup: "default", Shard: "0-inf"}

	require.NoError(t, c.AppointLeader(ctx, shardRef, cohort, "test_slot_readiness_tiebreak"))

	readyKey := topoclient.ComponentIDString(cohortIDs[1])
	_, promoted := fakeClient.PromoteRequests[readyKey]
	require.True(t, promoted, "the slot-ready node should be elected")

	emptyKey := topoclient.ComponentIDString(cohortIDs[0])
	_, promotedEmpty := fakeClient.PromoteRequests[emptyKey]
	require.False(t, promotedEmpty, "the slot-empty node should NOT be elected when a slot-ready peer is available")
}

// TestPoolerHealthStateLess pins the comparator's ordering contract directly:
// the leadership signal is the primary key (non-resigning before resigning) and
// failover-slot readiness only breaks a tie between equal signals. The
// end-to-end TiebreaksBy* tests each pin one dimension; this covers the
// precedence between them and the fully-tied case.
func TestPoolerHealthStateLess(t *testing.T) {
	const (
		active = clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_ACTIVE
		resign = clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION
	)

	// node builds a ConsensusStatus and its matching PoolerHealthState carrying
	// the given leadership signal and failover-slot-ready count.
	node := func(name string, signal clustermetadatapb.LeadershipSignal, slotsReady int32) (*clustermetadatapb.ConsensusStatus, *multiorchdatapb.PoolerHealthState) {
		id := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: name}
		cs := &clustermetadatapb.ConsensusStatus{Id: id}
		h := &multiorchdatapb.PoolerHealthState{
			AvailabilityStatus: &clustermetadatapb.AvailabilityStatus{
				LeadershipStatus: &clustermetadatapb.LeadershipStatus{Signal: signal},
			},
			Status: &multipoolermanagerdatapb.Status{FailoverSlotsReady: slotsReady},
		}
		return cs, h
	}
	lessFor := func(aCS, bCS *clustermetadatapb.ConsensusStatus, aH, bH *multiorchdatapb.PoolerHealthState) func(a, b *clustermetadatapb.ConsensusStatus) bool {
		return poolerHealthStateLess(map[string]*multiorchdatapb.PoolerHealthState{
			topoclient.ClusterIDString(aCS.GetId()): aH,
			topoclient.ClusterIDString(bCS.GetId()): bH,
		})
	}

	t.Run("non-resigning sorts before resigning regardless of slot readiness", func(t *testing.T) {
		// The resigning node is slot-ready and the active node is slot-empty:
		// the signal must still dominate so the resign intent is honored.
		a, aH := node("active_empty", active, 0)
		b, bH := node("resign_ready", resign, 5)
		less := lessFor(a, b, aH, bH)
		assert.True(t, less(a, b), "active (slot-empty) must sort before resigning (slot-ready)")
		assert.False(t, less(b, a))
	})

	t.Run("same signal: more failover-ready slots sorts first", func(t *testing.T) {
		a, aH := node("ready2", active, 2)
		b, bH := node("ready0", active, 0)
		less := lessFor(a, b, aH, bH)
		assert.True(t, less(a, b))
		assert.False(t, less(b, a))
	})

	t.Run("fully tied is not less in either direction", func(t *testing.T) {
		a, aH := node("t1", active, 1)
		b, bH := node("t2", active, 1)
		less := lessFor(a, b, aH, bH)
		assert.False(t, less(a, b))
		assert.False(t, less(b, a))
	})
}

// TestAppointLeader_TiebreaksByPostgresReadiness verifies that postgresReadyLess
// breaks tied-LSN elections in favour of postgres-ready nodes over not-yet-ready
// nodes.
//
// Under synchronous replication both standbys ACK every write, so they routinely
// reach the same WAL position. When the primary fails the two standbys are tied
// candidates. A freshly restarted standby whose postgres is still in crash
// recovery reports PostgresReady=false; postgresReadyLess must put the ready
// standby first in the eligible-leaders list so it is proposed as the new leader.
func TestAppointLeader_TiebreaksByPostgresReadiness(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	coordID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIORCH,
		Cell:      "test-cell",
		Name:      "test-coordinator",
	}

	fakeClient := rpcclient.NewFakeClient()
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	c := NewCoordinator(coordID, ts, fakeClient, logger)

	cohortIDs := []*clustermetadatapb.ID{
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "primary"},
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "ready"},
		{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "starting"},
	}
	// AT_LEAST_3 forces tryBuildProposal to wait for all three Recruit responses
	// before forming a proposal, so the tie between "ready" and "starting" is
	// always observed — the outcome cannot depend on which Recruit completes first.
	outgoingRule := &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
		LeaderId:         cohortIDs[0],
		CohortMembers:    cohortIDs,
		DurabilityPolicy: topoclient.AtLeastN(3),
	}

	// "primary" has the lower LSN; "ready" and "starting" are tied at the higher
	// position — the common outcome after sync-replicated writes.
	walPositions := map[string]string{
		"primary":  "0/1000000",
		"ready":    "0/2000000",
		"starting": "0/2000000",
	}

	cohort := make([]*multiorchdatapb.PoolerHealthState, 0, len(cohortIDs))
	for _, id := range cohortIDs {
		lsn := walPositions[id.Name]
		mp := createMockNode(fakeClient, id.Name, 5, lsn, true, outgoingRule)
		mp.ConsensusStatus.Id = id
		mp.ConsensusStatus.CurrentPosition = &clustermetadatapb.PoolerPosition{
			Lsn:      lsn,
			Position: &clustermetadatapb.RulePosition{Decision: outgoingRule},
		}
		// postgresReadyLess reads Status.PostgresReady from the cohort health
		// snapshot (not the Recruit response) — this is the health stream
		// value that multiorch's applySnapshot cached before the election.
		// "starting" is left at its zero value (false, i.e. not ready).
		if id.Name == "ready" {
			mp.Status.PostgresReady = true
		}
		key := topoclient.ComponentIDString(id)
		fakeClient.RecruitResponses[key] = &consensusdatapb.RecruitResponse{
			ConsensusStatus: &clustermetadatapb.ConsensusStatus{
				Id: id,
				CurrentPosition: &clustermetadatapb.PoolerPosition{
					Lsn:      lsn,
					Position: &clustermetadatapb.RulePosition{Decision: outgoingRule},
				},
			},
		}
		require.NoError(t, ts.CreateMultipooler(ctx, mp.Multipooler))
		cohort = append(cohort, mp)
	}

	shardRef := &clustermetadatapb.ShardRef{Database: "testdb", TableGroup: "default", Shard: "shard0"}
	require.NoError(t, c.AppointLeader(ctx, shardRef, cohort, "tiebreak_test"))

	// "ready" must be elected: both standbys are tied on LSN, but postgresReadyLess
	// sorts the ready node before the not-yet-ready one in the eligible-leaders slice.
	readyKey := topoclient.ComponentIDString(cohortIDs[1])
	propReq, ok := fakeClient.PromoteRequests[readyKey]
	require.True(t, ok, "Promote must be sent to the ready standby")
	require.Equal(t, "ready", propReq.GetProposal().GetProposalLeader().GetId().GetName(),
		"postgresReadyLess must prefer the ready node over the starting one when LSNs are tied")

	// "starting" must receive SetPrimary as a follower, not Promote.
	startingKey := topoclient.ComponentIDString(cohortIDs[2])
	_, isPromoted := fakeClient.PromoteRequests[startingKey]
	require.False(t, isPromoted, "not-yet-ready node must not be elected when a ready node is tied on LSN")
	stp, ok := fakeClient.SetPrimaryRequests[startingKey]
	require.True(t, ok, "SetPrimary must be sent to the not-yet-ready node as a follower")
	require.Equal(t, "ready", stp.GetReplicationPrimary().GetPrimary().GetId().GetName(),
		"not-yet-ready follower must be directed toward the ready leader")
}

// TestAppointLeader_ResigningLeaderLosesTieFromRecruitResponse covers a planned
// failover that starts before the resigning leader publishes REQUESTING_DEMOTION:
// the cohort snapshot the failover starts from has no signal for either pooler,
// and both recruit at the same WAL position. The leader's Recruit response
// carries the signal, so the standby is appointed every time rather than the
// choice being a coin flip.
func TestAppointLeader_ResigningLeaderLosesTieFromRecruitResponse(t *testing.T) {
	old := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "old"}
	standby := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "standby"}
	rule := &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
		LeaderId:         old,
		CohortMembers:    []*clustermetadatapb.ID{old, standby},
		DurabilityPolicy: topoclient.AtLeastN(2),
	}
	const lsn = "0/2000000"

	run := func(t *testing.T) *rpcclient.FakeClient {
		ctx := context.Background()
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
		fakeClient := rpcclient.NewFakeClient()
		ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
		t.Cleanup(func() { _ = ts.Close() })
		c := NewCoordinator(&clustermetadatapb.ID{
			Component: clustermetadatapb.ID_MULTIORCH, Cell: "zone1", Name: "test-coordinator",
		}, ts, fakeClient, logger)

		var shard []*multiorchdatapb.PoolerHealthState
		for _, id := range []*clustermetadatapb.ID{old, standby} {
			mp := createMockNode(fakeClient, id.Name, 5, lsn, true, rule)
			position := &clustermetadatapb.PoolerPosition{
				Lsn:      lsn,
				Position: &clustermetadatapb.RulePosition{Decision: rule},
			}
			mp.ConsensusStatus.Id = id
			mp.ConsensusStatus.CurrentPosition = position
			resp := &consensusdatapb.RecruitResponse{
				ConsensusStatus: &clustermetadatapb.ConsensusStatus{Id: id, CurrentPosition: position},
			}
			if id == old {
				resp.AvailabilityStatus = resigningStatus
			}
			fakeClient.RecruitResponses[topoclient.ComponentIDString(id)] = resp
			require.NoError(t, ts.CreateMultipooler(ctx, mp.Multipooler))
			shard = append(shard, mp)
		}
		shardRef := &clustermetadatapb.ShardRef{Database: "postgres", TableGroup: "default", Shard: "0-inf"}
		require.NoError(t, c.AppointLeader(ctx, shardRef, shard, "LeaderUnhealthy"))
		return fakeClient
	}

	// With the signal missing from the choice, the old leader wins about half
	// the time, so this many rounds make a pass by luck vanishingly unlikely.
	for i := range 30 {
		fakeClient := run(t)
		_, oldPromoted := fakeClient.PromoteRequests[topoclient.ComponentIDString(old)]
		require.False(t, oldPromoted, "round %d: the resigning leader was appointed again", i)
		_, standbyPromoted := fakeClient.PromoteRequests[topoclient.ComponentIDString(standby)]
		require.True(t, standbyPromoted, "round %d: the standby is appointed", i)
	}
}
