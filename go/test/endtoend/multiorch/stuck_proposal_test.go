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

// Package multiorch contains end-to-end tests for multiorch behavior.
//
// These tests exercise how a stuck (undecided) proposal — left behind by a
// coordinator that crashed between UpdateRule's two write phases, see
// rule_store.go's two-phase write — interacts with the ways a rule can
// change:
//
//   - TestCohortChangeRejectedWithStuckProposal: an ordinary rule change
//     that also changes cohort or durability policy has no way to know
//     whether the stuck proposal reflects durable, quorum-verified work,
//     so it fails closed rather than risk silently discarding it.
//   - TestApplyCertifiedRuleChange_FromStuckProposal: an externally-certified
//     rule change (multiadmin.ApplyCertifiedRuleChange) can supersede it,
//     because the caller's cert — not quorum verification of the stored
//     decision — is what establishes safety here.
//   - TestStuckProposalAutoRecovers: ordinary automatic failover (no cert)
//     also recovers it, as long as the failover doesn't also change cohort
//     or durability policy — see buildProposalCore/validateProposal. The
//     fresh write the new leader performs can't get its own synchronous ack
//     unless the stuck proposal it supersedes was already durable, so no
//     separate quorum-verification step is needed.
package multiorch

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	adminserver "github.com/multigres/multigres/go/services/multiadmin"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"

	"github.com/multigres/multigres/go/common/faultinject"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	consensusdatapb "github.com/multigres/multigres/go/pb/consensusdata"
	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/tools/testpoll"
)

func TestCohortChangeRejectedWithStuckProposal(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping TestCohortChangeRejectedWithStuckProposal test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end stuck proposal test (short mode or no postgres binaries)")
	}

	// 3 nodes so there's a standby left after removing one from the cohort.
	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithCellName("test-cell"),
	)
	defer cleanup()

	t.Logf("Test cluster ready in directory: %s", setup.TempDir)
	t.Logf("Identified primary: %s", setup.PrimaryName)

	var replicaName string
	for name := range setup.Multipoolers {
		if name != setup.PrimaryName {
			replicaName = name
			break
		}
	}
	require.NotEmpty(t, replicaName, "should have a replica")

	primaryClient := setup.NewPrimaryClient(t)
	defer primaryClient.Close()

	ctx := context.Background()

	statusResp, err := primaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err, "Status should succeed")
	decision := statusResp.GetConsensusStatus().GetCurrentPosition().GetPosition().GetDecision()
	currentRule := decision.GetRuleNumber()
	require.NotNil(t, currentRule, "primary must have a current rule number")
	require.Nil(t, statusResp.GetConsensusStatus().GetCurrentPosition().GetPosition().GetProposal(),
		"sanity check: no proposal exists yet")

	// Seed a stuck proposal directly via raw SQL, bypassing UpdateRule entirely —
	// there is no write path that leaves one behind on demand, so this simulates
	// the crash-between-phases scenario the two-phase write is meant to survive.
	// Reuses the current decision's own leader/cohort/policy content; only the
	// rule number needs to be new to make it a distinct, observable proposal.
	proposedTerm := currentRule.GetCoordinatorTerm() + 1
	cohortNames := make([]string, len(decision.GetCohortMembers()))
	for i, m := range decision.GetCohortMembers() {
		cohortNames[i] = m.GetCell() + "_" + m.GetName()
	}
	cohortLiteral := "{" + strings.Join(cohortNames, ",") + "}"
	_, err = primaryClient.Pooler.ExecuteQuery(ctx, fmt.Sprintf(`
		UPDATE multigres.current_rule
		SET proposal_coordinator_term = %d,
		    proposal_leader_subterm = 0,
		    proposal_leader_id = '%s_%s',
		    proposal_cohort_members = '%s',
		    proposal_durability_policy_name = '%s',
		    proposal_durability_quorum_type = '%s',
		    proposal_durability_required_count = %d,
		    proposal_created_at = now()
		WHERE shard_id = '0'::bytea`,
		proposedTerm,
		decision.GetLeaderId().GetCell(), decision.GetLeaderId().GetName(),
		cohortLiteral,
		decision.GetDurabilityPolicy().GetPolicyName(),
		decision.GetDurabilityPolicy().GetQuorumType().String(),
		decision.GetDurabilityPolicy().GetRequiredCount(),
	), 0)
	require.NoError(t, err, "seeding the stuck proposal should succeed")

	// The stuck proposal must now be observable.
	statusResp, err = primaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err, "Status should succeed")
	proposal := statusResp.GetConsensusStatus().GetCurrentPosition().GetPosition().GetProposal()
	require.NotNil(t, proposal, "the seeded proposal must be observable")
	assert.Equal(t, proposedTerm, proposal.GetRuleNumber().GetCoordinatorTerm())

	// An ordinary cohort change must refuse to proceed while that proposal is
	// undecided: it has no independent safety backing (no cert, no verified
	// quorum) to know whether overwriting it would discard durable work.
	_, err = primaryClient.Consensus.UpdateConsensusRule(ctx, &multipoolermanagerdatapb.UpdateConsensusRuleRequest{
		Operation: multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_COHORT_REMOVE,
		StandbyIds: []*clustermetadatapb.ID{{
			Component: clustermetadatapb.ID_MULTIPOOLER,
			Cell:      "test-cell",
			Name:      replicaName,
		}},
		ExpectedOutgoingRule: currentRule,
	})
	require.Error(t, err, "cohort change must be rejected while a proposal is stuck")
	assert.ErrorContains(t, err, "undecided proposal")

	// The decision must be untouched — the rejected write must not have
	// partially applied.
	statusResp, err = primaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err, "Status should succeed")
	assert.Equal(t, currentRule.GetCoordinatorTerm(),
		statusResp.GetConsensusStatus().GetCurrentPosition().GetPosition().GetDecision().GetRuleNumber().GetCoordinatorTerm(),
		"decision must be unchanged by the rejected cohort change")
}

func TestApplyCertifiedRuleChange_FromStuckProposal(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping TestApplyCertifiedRuleChange_FromStuckProposal test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end stuck proposal test (short mode or no postgres binaries)")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithCellName("test-cell"),
	)
	defer cleanup()

	t.Logf("Test cluster ready in directory: %s", setup.TempDir)
	t.Logf("Identified primary: %s", setup.PrimaryName)
	oldPrimaryName := setup.PrimaryName

	var newLeaderName string
	for name := range setup.Multipoolers {
		if name != oldPrimaryName {
			newLeaderName = name
			break
		}
	}
	require.NotEmpty(t, newLeaderName, "should have a standby to promote")

	primaryClient := setup.NewPrimaryClient(t)
	defer primaryClient.Close()

	ctx := t.Context()

	statusResp, err := primaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err, "Status should succeed")
	decision := statusResp.GetConsensusStatus().GetCurrentPosition().GetPosition().GetDecision()
	currentTerm := decision.GetRuleNumber().GetCoordinatorTerm()

	var poolerIDs []*clustermetadatapb.ID
	for _, name := range []string{"pooler-1", "pooler-2", "pooler-3"} {
		poolerIDs = append(poolerIDs, &clustermetadatapb.ID{
			Component: clustermetadatapb.ID_MULTIPOOLER,
			Cell:      setup.CellName,
			Name:      name,
		})
	}

	// Restart multiorch (NewIsolated stops the bootstrap multiorch once the
	// shard is up) and pause its automatic recovery: ApplyCertifiedRuleChange
	// needs a live multiorch to dispatch to, and disabling recovery keeps this
	// test deterministic (it's exercising the manual/CLI path specifically).
	setup.StartMultiorchs(t.Context(), t)
	defer setup.DisableRecovery(t, "multiorch")()

	// Seed a stuck proposal directly via raw SQL on the current primary,
	// bypassing UpdateRule entirely — there is no write path that leaves one
	// behind on demand, so this simulates a coordinator that crashed between
	// UpdateRule's two write phases (see rule_store.go). The seeded proposal
	// keeps the same leader/cohort/policy as the current decision; only the
	// rule number is new, since it's simulating an in-flight cohort or policy
	// change, not a leader change.
	stuckTerm := currentTerm + 1
	seedStuckProposal(ctx, t, primaryClient, stuckTerm)

	statusResp, err = primaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err)
	// The primary's monitor may already have decided it.
	seeded := commonconsensus.PossiblyUndecidedRule(statusResp.GetConsensusStatus().GetCurrentPosition().GetPosition())
	require.Equal(t, stuckTerm, seeded.GetRuleNumber().GetCoordinatorTerm(),
		"the seeded proposal must be observable before we try to recover from it")

	// Kill the old primary now, matching the scenario this whole feature is
	// about: a leader that crashed leaving a stuck proposal behind, not one
	// that's still alive and needs a graceful demotion. This also sidesteps
	// pg_rewind entirely — a live old primary that kept running would need it
	// to rejoin (its WAL diverges from the new leader's timeline the moment
	// a different node is promoted), which is an orthogonal concern to what
	// this test is exercising.
	oldPrimaryInst := setup.GetMultipoolerInstance(oldPrimaryName)
	require.NotNil(t, oldPrimaryInst)
	killMultipooler(t, oldPrimaryInst)

	// Build an externally-certified rule change whose outgoing rule is the
	// stuck proposal itself (not the last marked decision): the caller
	// (a human/CLI operator, standing in for future automated propagation)
	// has independently determined it's safe to treat the stuck proposal as
	// the true baseline, and attests to that via the cert rather than
	// relying on this multipooler ever having marked it decided.
	orchProtoID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIORCH,
		Cell:      setup.CellName,
		Name:      "multiorch",
	}
	newLeaderID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      setup.CellName,
		Name:      newLeaderName,
	}
	now := timestamppb.New(time.Now().UTC().Truncate(time.Microsecond))
	newTerm := stuckTerm + 1

	req := &multiadminpb.ApplyCertifiedRuleChangeRequest{
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   "postgres",
			TableGroup: "default",
			Shard:      "0-inf",
		},
		ProposedTransition: &clustermetadatapb.RulePosition{
			Decision: &clustermetadatapb.ShardRule{
				RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: stuckTerm},
			},
			Proposal: &clustermetadatapb.ShardRule{
				RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: newTerm},
				LeaderId:         newLeaderID,
				CohortMembers:    poolerIDs,
				DurabilityPolicy: decision.GetDurabilityPolicy(),
				CoordinatorId:    orchProtoID,
				CreationTime:     now,
			},
		},
		CertSource: &multiadminpb.ApplyCertifiedRuleChangeRequest_Cert{
			Cert: &clustermetadatapb.ExternallyCertifiedRevocation{
				// Permissive: this test is exercising that the stuck proposal
				// is accepted as the outgoing baseline, not re-deriving a real
				// quorum-verified WAL floor.
				FrozenLsn: "0/0",
				TermRevocation: &clustermetadatapb.TermRevocation{
					RevokedBelowTerm:       newTerm,
					AcceptedCoordinatorId:  orchProtoID,
					CoordinatorInitiatedAt: now,
					OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: stuckTerm, LeaderSubterm: 0},
				},
			},
		},
		Reason: "test-recover-stuck-proposal",
	}

	logger := slog.Default()
	adminServer := adminserver.NewMultiadminServer(
		setup.TopoServer, logger, grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	defer adminServer.Stop()

	// The cohort still carries a recent term-acceptance record from the
	// bootstrap multiorch's own recruitment a moment ago; recruiting again
	// within that backoff window is deliberately rejected to avoid two
	// coordinators racing (see checkRecentAcceptance). Retry past it.
	var resp *multiadminpb.ApplyCertifiedRuleChangeResponse
	require.Eventually(t, func() bool {
		var applyErr error
		applyCtx := utils.WithTimeout(t, 15*time.Second)
		resp, applyErr = adminServer.ApplyCertifiedRuleChange(applyCtx, req)
		if applyErr != nil {
			t.Logf("ApplyCertifiedRuleChange not ready yet: %v", applyErr)
			return false
		}
		return true
	}, utils.ScaleTimeout(10*time.Second), 500*time.Millisecond, "ApplyCertifiedRuleChange should succeed starting from a stuck proposal")
	require.NotNil(t, resp.InstalledRule)
	assert.Equal(t, newTerm, resp.InstalledRule.GetRuleNumber().GetCoordinatorTerm())
	assert.Equal(t, newLeaderName, resp.InstalledRule.GetLeaderId().GetName())

	// The new leader must be a decided (not stuck) rule at the new term.
	// Only 1 standby is expected: the old primary is dead (killed above,
	// simulating the crash this scenario is about) and stays out of the
	// picture — recovering a live diverged node is a separate concern
	// (pg_rewind), not what this test exercises.
	setup.PrimaryName = newLeaderName
	primaryName := waitForShardReady(t, setup, 1 /* expectedStandbyCount */, 15*time.Second)
	require.Equal(t, newLeaderName, primaryName, "the promoted node should become primary")

	newPrimaryClient := setup.NewPrimaryClient(t)
	defer newPrimaryClient.Close()
	statusResp, err = newPrimaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err)
	newPos := statusResp.GetConsensusStatus().GetCurrentPosition().GetPosition()
	assert.Equal(t, newTerm, newPos.GetDecision().GetRuleNumber().GetCoordinatorTerm(),
		"the stuck proposal is superseded by a fresh decided rule, exactly like any other promotion")
	assert.Nil(t, newPos.GetProposal(), "the new leader's own write is fully decided, not stuck")
}

// TestStuckProposalAutoRecovers shows that ordinary automatic failover — no
// cert, no manual CLI/admin intervention — also recovers a stuck proposal on
// its own, as long as the failover doesn't also change cohort or durability
// policy. Complements TestApplyCertifiedRuleChange_FromStuckProposal, which
// needs a cert specifically because multiadmin's flow allows changing
// cohort/policy in the same step; ordinary failover here keeps them
// unchanged, so no cert is needed at all.
func TestStuckProposalAutoRecovers(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping TestStuckProposalAutoRecovers test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end stuck proposal test (short mode or no postgres binaries)")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithCellName("test-cell"),
	)
	defer cleanup()

	t.Logf("Test cluster ready in directory: %s", setup.TempDir)
	t.Logf("Identified primary: %s", setup.PrimaryName)
	oldPrimaryName := setup.PrimaryName

	primaryClient := setup.NewPrimaryClient(t)
	defer primaryClient.Close()

	ctx := t.Context()

	statusResp, err := primaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err, "Status should succeed")
	decision := statusResp.GetConsensusStatus().GetCurrentPosition().GetPosition().GetDecision()
	currentTerm := decision.GetRuleNumber().GetCoordinatorTerm()

	// Restart multiorch (NewIsolated stops the bootstrap multiorch once the
	// shard is up) and pause its automatic recovery while we set up the
	// stuck-proposal scenario, so it doesn't race the seeding below.
	setup.StartMultiorchs(t.Context(), t)
	resumeRecovery := setup.DisableRecovery(t, "multiorch")

	// Seed a stuck proposal directly via raw SQL on the current primary,
	// bypassing UpdateRule entirely — see the sibling tests in this file for
	// why. Same leader/cohort/policy as the current decision: the whole
	// point of this test is that ordinary failover can recover it without a
	// cert precisely because nothing but the leader is changing.
	stuckTerm := currentTerm + 1
	seedStuckProposal(ctx, t, primaryClient, stuckTerm)

	statusResp, err = primaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err)
	// The primary's monitor may already have decided it.
	seeded := commonconsensus.PossiblyUndecidedRule(statusResp.GetConsensusStatus().GetCurrentPosition().GetPosition())
	require.Equal(t, stuckTerm, seeded.GetRuleNumber().GetCoordinatorTerm(),
		"the seeded proposal must be observable before we try to recover from it")

	// Kill postgres (not the multipooler process) on the old primary: the
	// scenario this whole feature is about is a leader that crashed leaving
	// a stuck proposal behind, not one that's still alive. Keeping
	// multipooler running lets it report "postgres not running" to
	// multiorch's health poller, which is what actually drives automatic
	// failover here — a dead multipooler process would only be detected as
	// unreachable, a slower and different signal. Disable restarts first so
	// the monitor doesn't bring postgres back up before failover runs. The
	// two surviving standbys already replicated the same stuck proposal
	// (current_rule is an ordinary replicated table), so either is eligible
	// to propagate it.
	oldPrimaryInst := setup.GetMultipoolerInstance(oldPrimaryName)
	require.NotNil(t, oldPrimaryInst)
	oldPrimaryManagerClient, err := shardsetup.NewMultipoolerClient(oldPrimaryInst.Multipooler.GrpcPort)
	require.NoError(t, err)
	defer oldPrimaryManagerClient.Close()
	_, err = oldPrimaryManagerClient.Manager.SetPostgresRestartsEnabled(utils.WithShortDeadline(t),
		&multipoolermanagerdatapb.SetPostgresRestartsEnabledRequest{Enabled: false})
	require.NoError(t, err)

	setup.KillPostgres(t, oldPrimaryName)

	// Let multiorch auto-recover: no cert, no manual RPC, just ordinary
	// automatic failover trusting the undecided proposal as its outgoing
	// baseline (see NewTermRevocation/buildProposalCore).
	resumeRecovery()
	shardsetup.WaitForNewPrimary(t, setup, oldPrimaryName, 30*time.Second)

	// Re-enable restarts on the old primary now that a new leader is in
	// place: it comes back as a stale primary, and RequireRecovery's
	// problem-free bar can't be met while it stays permanently down.
	_, err = oldPrimaryManagerClient.Manager.SetPostgresRestartsEnabled(utils.WithShortDeadline(t),
		&multipoolermanagerdatapb.SetPostgresRestartsEnabledRequest{Enabled: true})
	require.NoError(t, err)

	setup.RequireRecovery(t, "multiorch", shardsetup.RecoveryScenarioStalePrimaryDemote)

	newPrimary := setup.RefreshPrimary(t)
	require.NotNil(t, newPrimary)
	require.NotEqual(t, oldPrimaryName, newPrimary.Name, "a surviving standby should have been promoted")
	setup.PrimaryName = newPrimary.Name

	newPrimaryClient := setup.NewPrimaryClient(t)
	defer newPrimaryClient.Close()
	statusResp, err = newPrimaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err)
	newPos := statusResp.GetConsensusStatus().GetCurrentPosition().GetPosition()
	assert.Greater(t, newPos.GetDecision().GetRuleNumber().GetCoordinatorTerm(), stuckTerm,
		"the stuck proposal is superseded by a fresh decided rule at a higher term")
	assert.Nil(t, newPos.GetProposal(), "the new leader's own write is fully decided, not stuck")
}

// TestStuckProposalDecidedByItsLeader: a live leader decides its own stuck proposal
// once a quorum holds it, with no coordinator running and no change of leader.
func TestStuckProposalDecidedByItsLeader(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping TestStuckProposalDecidedByItsLeader test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end stuck proposal test (short mode or no postgres binaries)")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithCellName("test-cell"),
	)
	defer cleanup()

	client := setup.NewPrimaryClient(t)
	defer client.Close()
	ctx := t.Context()
	position := func() *clustermetadatapb.RulePosition {
		resp, err := client.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
		require.NoError(t, err)
		return resp.GetConsensusStatus().GetCurrentPosition().GetPosition()
	}

	before := position().GetDecision()
	stuckTerm := before.GetRuleNumber().GetCoordinatorTerm() + 1
	seedStuckProposal(ctx, t, client, stuckTerm)

	require.Eventually(t, func() bool {
		pos := position()
		return commonconsensus.IsRuleDecided(pos) && pos.GetDecision().GetRuleNumber().GetCoordinatorTerm() == stuckTerm
	}, utils.ScaleTimeout(20*time.Second), 200*time.Millisecond, "the leader's monitor should decide the proposal")
	assert.Equal(t, before.GetLeaderId().GetName(), position().GetDecision().GetLeaderId().GetName())
}

// TestTimedOutPromotionFinishedByItsLeader: a standby is promoted, but no other pooler
// streams from it yet, so its rule write times out. Once one does, the new leader decides
// the rule and starts serving as primary, with no coordinator running.
func TestTimedOutPromotionFinishedByItsLeader(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping TestTimedOutPromotionFinishedByItsLeader test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end stuck proposal test (short mode or no postgres binaries)")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithCellName("test-cell"),
	)
	defer cleanup()
	ctx := t.Context()

	standbys := setup.GetStandbys()
	require.Len(t, standbys, 2)
	leader := setup.NewClient(t, standbys[0].Name)
	defer leader.Close()
	follower := setup.NewClient(t, standbys[1].Name)
	defer follower.Close()

	oldPrimary := setup.NewPrimaryClient(t)
	defer oldPrimary.Close()
	status, err := oldPrimary.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err)
	outgoing := status.GetConsensusStatus().GetCurrentPosition().GetPosition().GetDecision()
	require.NotNil(t, outgoing)
	setup.StopPostgres(t, setup.PrimaryName, "fast")

	// Recruit both standbys, as a coordinator would. This stops their replication.
	term := status.GetConsensusStatus().GetTermRevocation().GetRevokedBelowTerm() + 1
	revocation := &clustermetadatapb.TermRevocation{
		RevokedBelowTerm: term,
		AcceptedCoordinatorId: &clustermetadatapb.ID{
			Component: clustermetadatapb.ID_MULTIORCH, Cell: setup.CellName, Name: "test-coordinator",
		},
		CoordinatorInitiatedAt: timestamppb.Now(),
		OutgoingRule:           outgoing.GetRuleNumber(),
	}
	var recruited []*clustermetadatapb.ID
	for _, client := range []*shardsetup.MultipoolerClient{leader, follower} {
		resp, err := client.Consensus.Recruit(utils.WithTimeout(t, 30*time.Second), &consensusdatapb.RecruitRequest{TermRevocation: revocation})
		require.NoError(t, err)
		recruited = append(recruited, resp.GetConsensusStatus().GetId())
	}

	rule := proto.CloneOf(outgoing)
	rule.RuleNumber = &clustermetadatapb.RuleNumber{CoordinatorTerm: term}
	rule.LeaderId = recruited[0]
	rule.CoordinatorId = revocation.GetAcceptedCoordinatorId()
	rule.CreationTime = timestamppb.Now()
	proposal := &consensusdatapb.CoordinatorProposal{
		TermRevocation: revocation,
		ProposalLeader: &clustermetadatapb.PoolerAddress{
			Id: recruited[0], Host: "localhost", PostgresPort: int32(standbys[0].Pgctld.PgPort),
		},
		ProposedTransition: &clustermetadatapb.RulePosition{Decision: outgoing, Proposal: rule},
	}

	_, err = leader.Consensus.Promote(utils.WithTimeout(t, 10*time.Second), &consensusdatapb.PromoteRequest{
		Proposal: proposal, Reason: "test", AcceptedNodeIds: recruited,
	})
	require.Error(t, err, "no other pooler holds the rule, so the promotion must not succeed")

	leaderStatus := func() *multipoolermanagerdatapb.StatusResponse {
		resp, err := leader.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
		require.NoError(t, err)
		return resp
	}
	require.NotEqual(t, clustermetadatapb.PoolerType_PRIMARY, leaderStatus().GetStatus().GetPoolerType(),
		"an undecided leader must not serve as primary")

	// The follower starts streaming. Nothing tells the leader to try again.
	_, err = follower.Consensus.SetPrimary(utils.WithTimeout(t, 30*time.Second), &consensusdatapb.SetPrimaryRequest{
		ReplicationPrimary: commonconsensus.ReplicationPrimaryFromProposal(proposal, false),
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		resp := leaderStatus()
		pos := resp.GetConsensusStatus().GetCurrentPosition().GetPosition()
		return commonconsensus.IsRuleDecided(pos) &&
			pos.GetDecision().GetRuleNumber().GetCoordinatorTerm() == term &&
			resp.GetStatus().GetPoolerType() == clustermetadatapb.PoolerType_PRIMARY
	}, utils.ScaleTimeout(60*time.Second), 200*time.Millisecond, "the promoted leader should decide its rule and serve as primary")
	_, err = leader.Pooler.ExecuteQuery(utils.WithTimeout(t, 10*time.Second), "CREATE TABLE written_after_promotion (id int)", 0)
	require.NoError(t, err, "the new primary should accept writes")
}

// TestTimedOutCohortRemovalUpdatesSlots: the leader removes a standby from the cohort, but
// the other standby doesn't acknowledge it in time, so the change fails before it updates
// synchronized_standby_slots. Once the leader decides the rule itself, that setting must no
// longer name the removed standby, or logical decoding would wait for it.
func TestTimedOutCohortRemovalUpdatesSlots(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping TestTimedOutCohortRemovalUpdatesSlots test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end stuck proposal test (short mode or no postgres binaries)")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithCellName("test-cell"),
		shardsetup.WithMultipoolerExtraArgs("--enable-slot-based-replication=true"),
	)
	defer cleanup()
	ctx := t.Context()

	leader := setup.NewPrimaryClient(t)
	defer leader.Close()
	position := func() *clustermetadatapb.RulePosition {
		resp, err := leader.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
		require.NoError(t, err)
		return resp.GetConsensusStatus().GetCurrentPosition().GetPosition()
	}
	queryText := func(client *shardsetup.MultipoolerClient, sql string) string {
		resp, err := client.Pooler.ExecuteQuery(ctx, sql, 1)
		require.NoError(t, err)
		require.Len(t, resp.Rows, 1)
		return string(resp.Rows[0].Values[0])
	}
	slotOf := func(pooler *shardsetup.MultipoolerInstance) string {
		return "mg_" + strings.ReplaceAll(pooler.Name, "-", "_")
	}
	const showSlots = "SHOW synchronized_standby_slots"

	standbys := setup.GetStandbys()
	require.Len(t, standbys, 2)
	kept, removed := standbys[0], standbys[1]
	before := position().GetDecision()
	require.Len(t, before.GetCohortMembers(), 3)
	require.Contains(t, queryText(leader, showSlots), slotOf(kept))
	require.Contains(t, queryText(leader, showSlots), slotOf(removed))

	// Without the removed standby, the new cohort needs the kept one. Stop it from
	// acknowledging WAL by pausing its WAL receiver.
	keptClient := setup.NewClient(t, kept.Name)
	defer keptClient.Close()
	walReceiver, err := strconv.Atoi(queryText(keptClient, "SELECT pid::text FROM pg_stat_wal_receiver"))
	require.NoError(t, err)
	require.NoError(t, syscall.Kill(walReceiver, syscall.SIGSTOP))
	resume := sync.OnceFunc(func() { _ = syscall.Kill(walReceiver, syscall.SIGCONT) })
	defer resume()

	_, err = leader.Consensus.UpdateConsensusRule(utils.WithTimeout(t, 3*time.Second), &multipoolermanagerdatapb.UpdateConsensusRuleRequest{
		Operation: multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_COHORT_REMOVE,
		StandbyIds: []*clustermetadatapb.ID{{
			Component: clustermetadatapb.ID_MULTIPOOLER, Cell: setup.CellName, Name: removed.Name,
		}},
		ExpectedOutgoingRule: before.GetRuleNumber(),
	})
	require.Error(t, err, "the kept standby can't acknowledge the change, so it must time out")
	// Wait for the leader to give up too, or the change could still succeed the normal way.
	// The proposal can't be seen yet: its backend is still waiting for the standby.
	require.Eventually(t, func() bool {
		log, err := os.ReadFile(setup.GetPrimary(t).Multipooler.LogFile)
		require.NoError(t, err)
		return strings.Contains(string(log), `"event_type":"consensus.rule_propose","outcome":"failed"`)
	}, utils.ScaleTimeout(10*time.Second), 100*time.Millisecond, "the leader should report that the change failed")
	require.Equal(t, before.GetRuleNumber().GetLeaderSubterm(), position().GetDecision().GetRuleNumber().GetLeaderSubterm())

	resume()
	require.Eventually(t, func() bool {
		return commonconsensus.IsRuleDecided(position()) && len(position().GetDecision().GetCohortMembers()) == 2
	}, utils.ScaleTimeout(60*time.Second), 200*time.Millisecond, "the leader should decide the removal itself")
	require.Eventually(t, func() bool { return queryText(leader, showSlots) == slotOf(kept) },
		utils.ScaleTimeout(10*time.Second), 200*time.Millisecond,
		"synchronized_standby_slots should name only the kept standby")
}

// TestTimedOutCohortRemovalFinishedByItsLeader holds a leader's own rule change
// (removing a cohort member) after its proposal is written, until the RPC
// gives up, as when the write times out waiting on followers. The leader's WAL
// is left holding an undecided proposal naming itself at its current term.
// Heartbeats keep committing, so the leader's postgres monitor decides the
// proposal itself, and multiorch must not replace the healthy primary meanwhile.
func TestTimedOutCohortRemovalFinishedByItsLeader(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping TestTimedOutCohortRemovalFinishedByItsLeader in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: no real postgres binaries available")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
	)
	defer cleanup()
	setup.StartMultiorchs(t.Context(), t)

	leaderName := setup.PrimaryName
	leader := setup.GetPrimary(t)
	require.NotNil(t, leader)
	client, err := shardsetup.NewMultipoolerClient(leader.Multipooler.GrpcPort)
	require.NoError(t, err)
	defer client.Close()

	resp, err := client.Manager.Status(utils.WithShortDeadline(t), &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err)
	decided := resp.GetConsensusStatus().GetCurrentPosition().GetPosition().GetDecision().GetRuleNumber()
	term := decided.GetCoordinatorTerm()

	var standbyName string
	for name := range setup.Multipoolers {
		if name != leaderName {
			standbyName = name
			break
		}
	}

	setup.SetFaults(t, leaderName, fmt.Sprintf("%s delay=10m", faultinject.RuleBeforeDecide))
	t.Cleanup(func() { setup.SetFaults(t, leaderName, "") })

	// The fault holds the rule change until this deadline, then it fails.
	_, err = client.Consensus.UpdateConsensusRule(utils.WithTimeout(t, 5*time.Second), &multipoolermanagerdatapb.UpdateConsensusRuleRequest{
		Operation: multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_COHORT_REMOVE,
		StandbyIds: []*clustermetadatapb.ID{{
			Component: clustermetadatapb.ID_MULTIPOOLER,
			Cell:      setup.CellName,
			Name:      standbyName,
		}},
		ExpectedOutgoingRule: decided,
	})
	require.Equal(t, codes.DeadlineExceeded, status.Code(err), "the held rule change should time out: %v", err)

	// The proposal the held write left behind is the next rule in this term.
	proposed := &clustermetadatapb.RuleNumber{CoordinatorTerm: term, LeaderSubterm: decided.GetLeaderSubterm() + 1}
	position := func() *clustermetadatapb.RulePosition {
		resp, err := client.Manager.Status(utils.WithShortDeadline(t), &multipoolermanagerdatapb.StatusRequest{})
		if err != nil {
			return nil
		}
		return resp.GetConsensusStatus().GetCurrentPosition().GetPosition()
	}
	// Release later writes: multiorch re-adds the removed standby once the
	// change is decided, and that write must not be held too.
	setup.SetFaults(t, leaderName, "")

	require.Eventually(t, func() bool {
		pos := position()
		return commonconsensus.IsRuleDecided(pos) &&
			commonconsensus.CompareRuleNumbers(pos.GetDecision().GetRuleNumber(), proposed) >= 0
	}, utils.ScaleTimeout(30*time.Second), 500*time.Millisecond, "the leader should decide its own stuck rule change")

	// Several multiorch cycles: the leader must keep its term.
	testpoll.Never(t, func() bool {
		pos := position()
		return pos != nil && commonconsensus.PossiblyUndecidedRule(pos).GetRuleNumber().GetCoordinatorTerm() != term
	}, 30*time.Second, time.Second, "multiorch replaced a primary whose own rule change was waiting on followers")
}

// seedStuckProposal writes a stuck proposal at stuckTerm with raw SQL, as a
// coordinator that crashed between UpdateRule's two write phases would leave it:
// the proposal on current_rule and its undecided rule_history row, which
// finishing the proposal (decideProposalOnceDurable) requires. It reuses the
// decision's leader, cohort and policy; only the rule number is new.
func seedStuckProposal(ctx context.Context, t *testing.T, client *shardsetup.MultipoolerClient, stuckTerm int64) {
	t.Helper()
	_, err := client.Pooler.ExecuteQuery(ctx, fmt.Sprintf(`
		UPDATE multigres.current_rule
		SET proposal_coordinator_term = %d,
		    proposal_leader_subterm = 0,
		    proposal_leader_id = leader_id,
		    proposal_cohort_members = cohort_members,
		    proposal_durability_policy_name = durability_policy_name,
		    proposal_durability_quorum_type = durability_quorum_type,
		    proposal_durability_required_count = durability_required_count,
		    proposal_created_at = now()
		WHERE shard_id = '0'::bytea`, stuckTerm), 0)
	require.NoError(t, err, "seeding the stuck proposal should succeed")

	_, err = client.Pooler.ExecuteQuery(ctx, fmt.Sprintf(`
		INSERT INTO multigres.rule_history
		  (coordinator_term, leader_subterm, event_type, leader_id, coordinator_id,
		   wal_position, operation, reason, cohort_members, accepted_members,
		   durability_policy_name, durability_quorum_type, durability_required_count,
		   decided, created_at)
		SELECT %d, 0, 'promotion', leader_id, coordinator_id, '0/0', 'promotion',
		       'seeded stuck proposal', cohort_members, cohort_members,
		       durability_policy_name, durability_quorum_type, durability_required_count,
		       false, now()
		FROM multigres.current_rule
		WHERE shard_id = '0'::bytea`, stuckTerm), 0)
	require.NoError(t, err, "seeding the stuck proposal's rule_history row should succeed")
}
