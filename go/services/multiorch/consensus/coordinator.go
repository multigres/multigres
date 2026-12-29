// Copyright 2025 Supabase, Inc.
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
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/ha"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	consensusdatapb "github.com/multigres/multigres/go/pb/consensusdata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
)

// Coordinator orchestrates consensus-based leader election for shards.
//
// TODO: PoolerStore should be reorganized to be shard-centric rather than pooler-centric.
type Coordinator struct {
	coordinatorID *clustermetadatapb.ID
	topoStore     topoclient.Store
	rpcClient     rpcclient.MultipoolerClient
	logger        *slog.Logger

	// TODO: policyCache will go away when we start reading the policy from nodes instead of etcd.
	// This cache is a temporary way to avoid making failover depend on etcd.
	policyCache sync.Map // database name → *clustermetadatapb.DurabilityPolicy
}

// NewCoordinator creates a new coordinator instance.
func NewCoordinator(coordinatorID *clustermetadatapb.ID, topoStore topoclient.Store, rpcClient rpcclient.MultipoolerClient, logger *slog.Logger) *Coordinator {
	return &Coordinator{
		coordinatorID: coordinatorID,
		topoStore:     topoStore,
		rpcClient:     rpcClient,
		logger:        logger,
	}
}

// AppointLeader orchestrates the full consensus protocol to appoint a new leader
// for the given shard. It operates on a cohort of nodes (all nodes in the shard).
//
// Returns an error if any stage fails. The operation is idempotent and can be
// retried safely.
func (c *Coordinator) AppointLeader(ctx context.Context, shardRef *clustermetadatapb.ShardRef, cohort []*multiorchdatapb.PoolerHealthState, reason string) error {
	c.logger.InfoContext(ctx, "starting leader appointment",
		"database", shardRef.GetDatabase(),
		"tablegroup", shardRef.GetTableGroup(),
		"shard", shardRef.GetShard(),
		"cohort_size", len(cohort))

	if len(cohort) == 0 {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "cohort is empty for shard %s", shardRef.GetShard())
	}

	return c.runFailover(ctx, cohort, reason)
}

// runFailover wires the failover callbacks for a coordinatorLedRuleChange and
// runs it. All poolers in the cohort are recruited regardless of their current
// health state: a pooler that looks unreachable at recruit-start may become
// reachable during the fan-out, and the most-advanced pooler (highest WAL
// position) may be one whose heartbeat happens to be stale. Recruit RPCs to
// unresponsive poolers return nil status and are skipped by the
// proposal-building loop; the non-blocking Phase 2 drain in rule_change.go
// ensures slow Recruit RPCs do not stall Run() after quorum is reached.
//
// A leader that signaled REQUESTING_DEMOTION stays in the recruitment cohort
// and may be re-promoted at the new term if it remains the best candidate —
// the signal is "please replace me if you can," not "remove me." Excluding it
// dropped a 2-pooler AT_LEAST_2 cohort below quorum after a Recruit fan-out
// emergency-demoted the primary.
//
// TODO: during a rule change, if some recruitable replicas would not require
// a pg_rewind to follow the chosen leader, prefer them over candidates that
// would. Picking a rewind-free replica makes failover faster; picking one
// that needs rewinding is not fatal — the SetPrimary path runs pg_rewind
// before the node serves writes or replicates.
func (c *Coordinator) runFailover(ctx context.Context, cohort []*multiorchdatapb.PoolerHealthState, reason string) error {
	// Drop INELIGIBLE members (raised only on a deliberate exit: graceful
	// shutdown or admin-stopped WAL receiver) from both the recruit round and
	// the outgoing-decision/term-safety-floor computation below — a position or
	// term only an excluded member holds isn't achievable this round anyway
	// (BuildSafeProposal's pre-vote check would refuse it). No fallback; a
	// demote-but-still-ELIGIBLE node is a different signal and stays.
	//
	// TODO: ineligibility is a preference, not a trust judgment — consider
	// falling back to recruiting an ineligible member (rather than leaving the
	// shard unwritable) when it's the only way to reach quorum, then cleaning
	// up cohort membership afterward.
	eligible, ineligible := filterCohortIneligible(cohort)
	if len(ineligible) > 0 {
		c.logger.InfoContext(ctx, "excluding ineligible poolers from failover", "excluded", ineligible)
	}
	cohort = eligible
	if len(cohort) == 0 {
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"no eligible cohort members for failover; all ineligible: %v", ineligible)
	}

	revocation, err := commonconsensus.NewTermRevocation(consensusStatusesOf(cohort), c.coordinatorID, timestamppb.Now(), ha.DefaultBackoffResetDuration())
	if err != nil {
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "%v", err)
	}

	poolerByID, healthByID := buildCohortMaps(cohort)
	rng := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	// buildProposal appoints the fittest candidate, judged by health.
	buildProposal := func(r commonconsensus.RecruitmentResult, health map[string]*multiorchdatapb.PoolerHealthState) (*consensusdatapb.CoordinatorProposal, error) {
		candidates, err := failoverCandidates(r)
		if err != nil {
			return nil, err
		}
		leader := selectFittestLeader(candidates, health, rng)
		return buildFailoverProposal(r, leader, poolerByID)
	}
	tryBuildProposal := func(rev *clustermetadatapb.TermRevocation, recruits []*consensusdatapb.RecruitResponse) (*consensusdatapb.CoordinatorProposal, error) {
		// Each recruit's availability as its Recruit response reported it.
		health := withRecruitedAvailability(healthByID, recruitedAvailability(recruits))
		return commonconsensus.BuildSafeProposal(rev, recruitedStatuses(recruits), func(r commonconsensus.RecruitmentResult) (*consensusdatapb.CoordinatorProposal, error) {
			return buildProposal(r, health)
		})
	}
	checkProposalPossible := func(rev *clustermetadatapb.TermRevocation, statuses []*clustermetadatapb.ConsensusStatus) error {
		// Before recruiting, only the cohort snapshot is known.
		return commonconsensus.CheckProposalPossible(rev, statuses, func(r commonconsensus.RecruitmentResult) (*consensusdatapb.CoordinatorProposal, error) {
			return buildProposal(r, healthByID)
		})
	}
	if err := c.newRuleChange(reason, tryBuildProposal, checkProposalPossible).Run(ctx, cohort, revocation); err != nil {
		if len(ineligible) > 0 {
			return mterrors.Wrapf(err, "failover excluded ineligible members %v", ineligible)
		}
		return err
	}
	return nil
}

// CheckFailoverPossible runs the failover pre-vote against the given eligible
// survivors without issuing a Recruit or choosing a leader for the real election.
func CheckFailoverPossible(survivors []*multiorchdatapb.PoolerHealthState, coordinatorID *clustermetadatapb.ID, now time.Time) error {
	statuses := consensusStatusesOf(survivors)
	rev, err := commonconsensus.NewTermRevocation(statuses, coordinatorID, timestamppb.New(now), ha.DefaultBackoffResetDuration())
	if err != nil {
		return err
	}
	addresses, _ := buildCohortMaps(survivors)
	return commonconsensus.CheckProposalPossible(rev, statuses, func(r commonconsensus.RecruitmentResult) (*consensusdatapb.CoordinatorProposal, error) {
		candidates, err := failoverCandidates(r)
		if err != nil {
			return nil, err
		}
		// Any eligible candidate suffices to demonstrate feasibility.
		return buildFailoverProposal(r, candidates[0], addresses)
	})
}

// failoverCandidates returns the recruits a failover may appoint: the eligible
// leaders that are members of the outgoing cohort. buildFailoverProposal keeps
// the outgoing cohort, so its leader must be in it. Recruitment covers every
// shard member, so a caught-up pooler that was never admitted, such as a
// replacement pod, can tie with the members, and appointing it would leave the
// leader outside the cohort of the rule it leads.
func failoverCandidates(r commonconsensus.RecruitmentResult) ([]*clustermetadatapb.ConsensusStatus, error) {
	if len(r.EligibleLeaders) == 0 {
		return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "no eligible leaders for failover proposal")
	}
	candidates := cohortMemberStatuses(r.EligibleLeaders, r.OutgoingRule.GetCohortMembers())
	if len(candidates) == 0 {
		return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "no eligible leader is a member of the outgoing cohort")
	}
	return candidates, nil
}

// cohortMemberStatuses returns the statuses whose pooler is in cohort, in order.
func cohortMemberStatuses(statuses []*clustermetadatapb.ConsensusStatus, cohort []*clustermetadatapb.ID) []*clustermetadatapb.ConsensusStatus {
	members := make(map[string]struct{}, len(cohort))
	for _, id := range cohort {
		members[topoclient.ClusterIDString(id)] = struct{}{}
	}
	var out []*clustermetadatapb.ConsensusStatus
	for _, cs := range statuses {
		if _, ok := members[topoclient.ClusterIDString(cs.GetId())]; ok {
			out = append(out, cs)
		}
	}
	return out
}

// AppointInitialLeader orchestrates consensus leader election for a freshly
// bootstrapped shard where all poolers start at term 0.
//
// Uses GetBootstrapPolicy (not AppointLeader's LoadQuorumRule) because freshly
// restored standbys report UNKNOWN pooler type, which causes LoadQuorumRule to
// fall back to majority quorum instead of the configured durability policy.
func (c *Coordinator) AppointInitialLeader(ctx context.Context, shardRef *clustermetadatapb.ShardRef, cohort []*multiorchdatapb.PoolerHealthState) error {
	if len(cohort) == 0 {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "cohort is empty for shard %s", shardRef.GetShard())
	}

	policy, err := c.GetBootstrapPolicy(ctx, shardRef.GetDatabase())
	if err != nil {
		return mterrors.Wrap(err, "failed to load durability policy from topology")
	}

	// Bootstrap has no outgoing cohort to recruit consent from, so we use
	// the externally-certified path. The "external" certification is the
	// most-advanced timeline observed across the cohort's cached statuses:
	// its rule number caps how far the outgoing cohort could have
	// progressed, and its LSN is the frozen point any new leader must
	// match. This handles partial bootstraps too — if any cohort member
	// already carries a rule, we surface its rule number rather than
	// falsely claiming term 0.
	var cohortStatuses []*clustermetadatapb.ConsensusStatus
	for _, p := range cohort {
		if cs := p.GetConsensusStatus(); cs != nil {
			cohortStatuses = append(cohortStatuses, cs)
		}
	}

	// This is the discovery phase of coordinator-led rule changes. For
	// externally-certified rule changes, the agent (this method) is
	// responsible for choosing the outgoing rule and authoring the
	// revocation; common/consensus consumes the cert without re-deriving.
	mostAdvanced := commonconsensus.MostAdvancedWALPosition(cohortStatuses)
	if mostAdvanced == nil {
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"cannot bootstrap shard %s: no cohort member has a known WAL position", shardRef.GetShard())
	}

	revocation, err := commonconsensus.NewTermRevocation(cohortStatuses, c.coordinatorID, timestamppb.Now(), ha.DefaultBackoffResetDuration())
	if err != nil {
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "%v", err)
	}

	cert := &clustermetadatapb.ExternallyCertifiedRevocation{
		TermRevocation: revocation,
		FrozenLsn:      mostAdvanced.GetLsn(),
	}

	poolerByID, _ := buildCohortMaps(cohort)
	cohortIDs := poolerIDs(cohort)
	buildProposalFn := func(result commonconsensus.RecruitmentResult) (*consensusdatapb.CoordinatorProposal, error) {
		return buildBootstrapProposal(result, cohortIDs, policy, poolerByID)
	}
	return c.newRuleChange(
		"ShardInit",
		func(_ *clustermetadatapb.TermRevocation, recruits []*consensusdatapb.RecruitResponse) (*consensusdatapb.CoordinatorProposal, error) {
			return commonconsensus.BuildExternallyCertifiedProposal(cert, cohortIDs, policy, recruitedStatuses(recruits), buildProposalFn)
		},
		func(_ *clustermetadatapb.TermRevocation, statuses []*clustermetadatapb.ConsensusStatus) error {
			return commonconsensus.CheckExternallyCertifiedProposalPossible(cert, cohortIDs, policy, statuses, buildProposalFn)
		},
	).Run(ctx, cohort, revocation)
}

// GetCoordinatorID returns the coordinator's ID.
func (c *Coordinator) GetCoordinatorID() *clustermetadatapb.ID {
	return c.coordinatorID
}

// GetShardNodes retrieves all multipooler nodes for a given shard from the topology.
func (c *Coordinator) GetShardNodes(ctx context.Context, cell string, database string, tablegroup string, shardID string) ([]*multiorchdatapb.PoolerHealthState, error) {
	// Get all multipoolers in the cell for this specific shard
	poolers, err := c.topoStore.GetMultipoolersByCell(ctx, cell, &topoclient.GetMultipoolersByCellOptions{
		DatabaseShard: &topoclient.DatabaseShard{
			Database:   database,
			TableGroup: tablegroup,
			Shard:      shardID,
		},
	})
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to get multipoolers from topology")
	}

	// Convert topology poolers to PoolerHealthState instances
	poolerHealths := make([]*multiorchdatapb.PoolerHealthState, 0, len(poolers))
	for _, poolerInfo := range poolers {
		if !topoclient.IsManagedPooler(poolerInfo.Multipooler) {
			continue
		}
		ph := &multiorchdatapb.PoolerHealthState{
			Multipooler: poolerInfo.Multipooler,
		}
		poolerHealths = append(poolerHealths, ph)
	}

	// Checked after filtering, so a shard whose only poolers are unmanaged
	// reads the same as a shard with no poolers.
	if len(poolerHealths) == 0 {
		return nil, mterrors.Errorf(mtrpcpb.Code_NOT_FOUND,
			"no managed multipoolers found for shard %s in cell %s", shardID, cell)
	}

	return poolerHealths, nil
}

// GetBootstrapPolicy returns the durability policy for the given database by reading
// bootstrap_durability_policy from the topology Database record. The result is cached
// in memory since the policy is assumed not to change for the lifetime of this process.
//
// TODO: Once pooler status updates carry policy information, this should be replaced
// with a live policy loaded from the shard's nodes rather than the bootstrap record.
func (c *Coordinator) GetBootstrapPolicy(ctx context.Context, database string) (*clustermetadatapb.DurabilityPolicy, error) {
	if cached, ok := c.policyCache.Load(database); ok {
		return cached.(*clustermetadatapb.DurabilityPolicy), nil
	}

	db, err := c.topoStore.GetDatabase(ctx, database)
	if err != nil {
		return nil, mterrors.Wrapf(err, "failed to get database %s from topology", database)
	}

	if db.BootstrapDurabilityPolicy == nil {
		return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"database %s has no bootstrap_durability_policy configured", database)
	}

	c.policyCache.Store(database, db.BootstrapDurabilityPolicy)
	return db.BootstrapDurabilityPolicy, nil
}

// poolerIDs extracts the clustermetadata IDs from a slice of PoolerHealthState.
// Used at the boundary where poolers cross into the durability-policy layer,
// which operates on bare *clustermetadatapb.ID values.
func poolerIDs(poolers []*multiorchdatapb.PoolerHealthState) []*clustermetadatapb.ID {
	out := make([]*clustermetadatapb.ID, len(poolers))
	for i, p := range poolers {
		out[i] = p.Multipooler.Id
	}
	return out
}
