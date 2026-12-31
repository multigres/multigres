// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package consensus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/eventlog"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/timeouts"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	"github.com/multigres/multigres/go/tools/pgutil"
)

// How a rule is stored and changed
//
// A shard's rule says who leads it, which poolers are in its cohort, and how many of them must
// hold a write before it counts as durable (the durability policy). Its number is a term and a
// subterm, and a higher number wins. The rule lives in one row of multigres.current_rule, so
// standbys receive it like any other write.
//
// A rule changes in two writes, both made by the shard's leader:
//
//   - Propose: write the new rule next to the current one. It is now undecided.
//   - Decide: once enough poolers are seen to hold the proposal (quorumProver), make it the
//     current rule.
//
// A proposal that is never decided is stuck. A quorum may already hold it, so
// it must be decided as it stands, not discarded. The leader that wrote it does that
// (DecideOwnStuckProposal), or else the next one does while it takes over (UpdateRule).
//
// Three things that sound alike are not the same:
//
//   - Held by a quorum: enough poolers are seen to have the WAL. quorumProver checks this.
//   - Durable: no later leader can be chosen without it.
//   - Decided: recorded as the current rule.
//
// Once a quorum holds a rule that a leader wrote in its own term, that rule and all WAL before
// it are durable. A takeover that finishes an earlier leader's stuck rule is different: even
// when a quorum holds the stuck rule, nothing the takeover did is durable until a quorum also
// holds the new leader's own rule. Until then, a later takeover can still choose a pooler that
// lacks the stuck rule but has another one with a higher number.
//
// The standby policy is what postgres waits for on each COMMIT: synchronous_standby_names and
// synchronous_commit. It follows the rule. During a change it covers both the old rule and the
// new one, unless the change is externally certified (WithSkipOutgoingQuorum).
//
// See docs/ha/rule-change.md for the whole protocol. The statements themselves are in
// rule_tables.go.

// RuleStorer is the interface for reading and writing the current shard rule.
// *ruleStore implements this; tests use fakeRuleStore.
type RuleStorer interface {
	// ObservePosition reads the current rule and WAL LSN from postgres.
	// Always returns a non-nil position when err is nil (the initial row guarantees a row exists).
	ObservePosition(ctx context.Context) (*clustermetadatapb.PoolerPosition, error)
	UpdateRule(ctx context.Context, update *RuleUpdateBuilder) (*clustermetadatapb.PoolerPosition, error)
	// CreateRuleTables creates multigres.current_rule and multigres.rule_history,
	// which must not exist yet, and inserts the initial row for the default
	// shard, populated with the given durability policy. bootstrapID is recorded
	// as the initial row's coordinator_id, analogous to how a pooler is the
	// coordinator for leader-led rule changes.
	CreateRuleTables(ctx context.Context, policy *clustermetadatapb.DurabilityPolicy, bootstrapID *clustermetadatapb.ID) error
	// CachedPosition returns the most recently observed or written PoolerPosition
	// from memory, without querying postgres. Returns nil if no position has been
	// cached yet (e.g. before the first ObservePosition or UpdateRule call).
	CachedPosition() *clustermetadatapb.PoolerPosition

	// StandbyPolicyNeedsUpdate reports whether postgres waits for other standbys than the
	// cached rule requires. Safe to call without the action lock.
	StandbyPolicyNeedsUpdate(ctx context.Context) bool

	// ReapplyStandbyPolicy re-reads the current rule and makes postgres wait for the standbys
	// it requires. Requires the action lock.
	ReapplyStandbyPolicy(ctx context.Context, inRecovery bool) error

	// CheckProposalHeldByQuorum returns nil if a quorum holds the WAL of the undecided
	// proposal, or if the rule is already decided, and otherwise an error saying what is
	// missing. It looks once and does not wait. The first look can fail only because the
	// standbys are a moment behind, so ask again. Only meaningful on the primary that wrote
	// the proposal. Safe to call without the action lock.
	CheckProposalHeldByQuorum(ctx context.Context) error

	// DecideOwnStuckProposal decides the current proposal exactly as it stands, once a quorum
	// holds its WAL. It waits only briefly for that. It does nothing if the rule is already
	// decided. Requires the action lock, and that this primary leads the proposed rule.
	DecideOwnStuckProposal(ctx context.Context) error

	// CheckQuorumFlushed is SyncStandbyManager.CheckQuorumFlushed. Only meaningful on a primary.
	// Safe to call without the action lock.
	CheckQuorumFlushed(ctx context.Context, policy consensus.PolicyWithCohort, lsn pgutil.LSN) error

	// ClearSyncStandby clears synchronous_standby_names via SyncStandbyManager so
	// the manager's cache stays coherent (it is the sole writer). Used when a node
	// is demoted to a read-only standby. Requires the action lock and that postgres
	// is already in recovery.
	ClearSyncStandby(ctx context.Context) error
}

// ruleStore manages the current shard rule in postgres.
//
// All DB operations that write or read the current rule go through ruleStore,
// ensuring consistent access to rule state.
type ruleStore struct {
	logger      *slog.Logger
	tables      *ruleTables
	syncStandby SyncStandbyManager
	quorum      *quorumProver

	// onProposalAcked, if set, is called just before a proposal that a quorum holds is
	// decided, with an LSN that a quorum holds and when this server read it as its
	// flushed position (see quorumProof).
	// It must be quick and must not fail the write.
	onProposalAcked func(ctx context.Context, lsn pgutil.LSN, readAt time.Time)

	mu      sync.Mutex
	lastPos *clustermetadatapb.PoolerPosition // updated on every ObservePosition / UpdateRule
}

// NewRuleStore creates a ruleStore. ssm must not be nil; tests that do not
// need a standby policy should pass noopSyncStandbyManager{}.
func NewRuleStore(
	logger *slog.Logger,
	qs executor.InternalQueryService,
	ssm SyncStandbyManager,
) *ruleStore {
	return &ruleStore{
		logger:      logger,
		tables:      &ruleTables{queryService: qs},
		syncStandby: ssm,
		quorum:      newQuorumProver(logger, qs, ssm),
	}
}

// CreateRuleTables implements RuleStorer.
func (rs *ruleStore) CreateRuleTables(ctx context.Context, policy *clustermetadatapb.DurabilityPolicy, bootstrapID *clustermetadatapb.ID) error {
	return rs.tables.create(ctx, policy, bootstrapID)
}

// UpdateRule replaces the current rule with the one that update describes: it proposes the new
// rule, then decides it once enough standbys are seen to hold it. If a promotion finds the
// current rule undecided, it decides that one first (decideStuckProposal).
//
// Until the new rule is decided, postgres waits for standbys that satisfy both the old and the
// new rule, or only the new one with skipOutgoingQuorum. A promotion happens only after that is
// set, so postgres never accepts writes under a weaker policy.
//
// Stopping partway loses no acknowledged write. Until the new rule is decided it is at most a
// proposal, which a later coordinator can find and finish. In a takeover nothing written here
// is durable before then, and a stuck rule decided along the way may not be either. So the new
// leader must not serve clients until this returns.
//
// Fields that update leaves unset (leader, cohort, durability policy) keep their current
// values. The new rule number is described at nextRuleNumber.
//
// It returns the node's position (rule + WAL LSN) at the time of the decision. It fails if too
// few standbys hold the writes in time.
//
// TODO: make it safe to retry a promotion that failed after postgres left recovery. A retry
// calls promotionHook, and so pg_promote, again. Checking here whether postgres is still in
// recovery, instead of relying on the caller, would let the retry go straight to the writes.
func (rs *ruleStore) UpdateRule(ctx context.Context, update *RuleUpdateBuilder) (*clustermetadatapb.PoolerPosition, error) {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return nil, fmt.Errorf("UpdateRule: %w", err)
	}

	if err := update.validate(); err != nil {
		return nil, err
	}

	isPromotion := update.promotionHook != nil

	// This fails if a rule write from a previous action lock holder is still running.
	current, lockedCtx, err := rs.readCurrentRuleLocked(ctx, isPromotion)
	if err != nil {
		return nil, err
	}
	stuck := !consensus.IsRuleDecided(current.GetPosition())

	// A quorum may already hold a rule that is in our WAL, so we move forward from it and
	// never discard it.
	//
	// A change by the current leader can only follow a decided rule. If the leader's proposal is
	// stuck, the postgres monitor retries that same proposal (DecideOwnStuckProposal).
	//
	// Only a promotion can follow a stuck rule: it decides that rule, then proposes its own. By
	// convention, multiorch's normal failover keeps the stuck rule's cohort and policy and only
	// picks the leader. A certified change may set new ones, and skips the old cohort's quorum.
	if stuck && !isPromotion {
		return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"current rule has an undecided proposal (rule %s), which must be decided before another change",
			consensus.FormatRuleNumber(current.GetPosition().GetProposal().GetRuleNumber()))
	}

	// This stays accurate if the rule is stuck, because deciding it keeps its number, leader, cohort and policy.
	currentRule := consensus.PossiblyUndecidedRule(current.GetPosition())
	currentNumber := currentRule.GetRuleNumber()
	newNumber, err := nextRuleNumber(currentNumber, update)
	if err != nil {
		return nil, err
	}
	values, err := resolveNewRuleValues(currentRule, update, isPromotion)
	if err != nil {
		return nil, err
	}

	promote := update.promotionHook
	if stuck {
		// First change: from the last decided rule to the stuck one. A quorum must satisfy both
		// of their policies, or only the new rule's if the change is certified.
		stuckProposal := current.GetPosition().GetProposal()
		stuckNumber := consensus.FormatRuleNumber(stuckProposal.GetRuleNumber())
		stuckRulePolicy, err := policyFromLastDecisionToStuckRule(current, update, values.policyWithCohort)
		if err != nil {
			return nil, fmt.Errorf("deciding the stuck rule %s: %w", stuckNumber, err)
		}
		if err := rs.decideStuckProposal(ctx, lockedCtx, stuckProposal, update.coordinatorID, stuckRulePolicy, promote); err != nil {
			return nil, fmt.Errorf("deciding the stuck rule %s: %w", stuckNumber, err)
		}
		promote = nil // that has already promoted it
	}

	// currentRule is now decided, even if it was stuck above. What follows is the change from
	// it to the new rule. A quorum must satisfy both of their policies, or only the new rule's
	// if the change is certified.
	newRulePolicies, err := policiesFromCurrentToNewRule(currentRule, values.policyWithCohort, update.skipOutgoingQuorum)
	if err != nil {
		return nil, err
	}
	params, err := newRuleProposalWriteParams(update, currentNumber, newNumber, values)
	if err != nil {
		return nil, err
	}

	if err := rs.setStandbyPolicyAndPromote(lockedCtx, newRulePolicies.Both, promote); err != nil {
		return nil, err
	}
	if err := rs.proposeRule(ctx, params); err != nil {
		return nil, err
	}

	// TODO: apply newRulePolicies.Incoming before deciding, not after. Once the proposal is
	// durable under the combined policy, the decision only needs the incoming cohort's acks;
	// an outgoing member that holds just the proposal makes multiorch push it forward and find
	// the decided rule on the incoming side. That would also let quorumProver.refresh wait on
	// the incoming cohort alone. Needs a safety review of how recruit and
	// propagation treat an undecided proposal on the outgoing cohort.
	pos, err := rs.decideProposalOnceQuorumHolds(ctx, newNumber, update.coordinatorID, update.createdAt, newRulePolicies.Both)
	if err != nil {
		return nil, err
	}

	if err := rs.syncStandby.SetPolicy(lockedCtx, newRulePolicies.Incoming); err != nil {
		return nil, fmt.Errorf("setting the standby policy after the change: %w", err)
	}
	return pos, nil
}

// newRuleValues is what a rule change will write, once the fields that the caller left unset
// have been taken from the current rule.
type newRuleValues struct {
	leader           *clustermetadatapb.ID
	cohort           []*clustermetadatapb.ID
	durabilityPolicy *clustermetadatapb.DurabilityPolicy
	policyWithCohort consensus.PolicyWithCohort // cohort and durabilityPolicy together
}

// resolveNewRuleValues returns the values that update asks for, with those it leaves unset
// taken from currentRule. It fails if update may not change the leader, or if the new cohort
// can't satisfy the new durability policy.
func resolveNewRuleValues(
	currentRule *clustermetadatapb.ShardRule,
	update *RuleUpdateBuilder,
	isPromotion bool,
) (newRuleValues, error) {
	// Outside of a promotion, an existing leader can't be replaced: the current leader
	// is the one issuing this write, and it has no way to instantaneously stop accepting
	// transactions the moment the row changes — only a promotion (which goes through
	// revocation/fencing on the outgoing leader first) can safely hand off leadership.
	// Establishing the very first leader (currentRule has none yet) has no such risk and
	// is allowed either way.
	newLeader := currentRule.GetLeaderId()
	if update.leaderID != nil {
		if !isPromotion && currentRule.GetLeaderId() != nil && !proto.Equal(update.leaderID, currentRule.GetLeaderId()) {
			return newRuleValues{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
				"UpdateRule cannot change leader outside of a promotion: current leader %v, requested %v",
				currentRule.GetLeaderId(), update.leaderID)
		}
		newLeader = update.leaderID
	}
	newCohort := currentRule.GetCohortMembers()
	if update.cohortMembers != nil {
		newCohort = update.cohortMembers
	}
	newDP := currentRule.GetDurabilityPolicy()
	if update.durabilityPolicy != nil {
		dp := update.durabilityPolicy
		if dp.QuorumType == clustermetadatapb.QuorumType_QUORUM_TYPE_UNKNOWN || dp.RequiredCount <= 0 {
			return newRuleValues{}, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
				"durability policy has missing or invalid fields: quorum_type=%v required_count=%d",
				dp.QuorumType, dp.RequiredCount)
		}
		newDP = dp
	}

	policyWithCohort, err := consensus.NewPolicyWithCohort(newCohort, newDP)
	if err != nil {
		return newRuleValues{}, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "%v", err)
	}
	if len(newCohort) > 0 {
		if err := policyWithCohort.SatisfiedBy(newCohort); err != nil {
			return newRuleValues{}, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "cohort cannot achieve durability policy: %v", err)
		}
	}
	return newRuleValues{leader: newLeader, cohort: newCohort, durabilityPolicy: newDP, policyWithCohort: policyWithCohort}, nil
}

// newRuleProposalWriteParams converts a rule change to SQL parameters. The write replaces the
// rule numbered current, which must still be the decision by then.
func newRuleProposalWriteParams(update *RuleUpdateBuilder, current, next *clustermetadatapb.RuleNumber, values newRuleValues) (ruleProposalWriteParams, error) {
	var leaderStr string
	if values.leader != nil {
		pid, err := NewReplicaID(values.leader)
		if err != nil {
			return ruleProposalWriteParams{}, mterrors.Wrap(err, "invalid leader ID")
		}
		leaderStr = pid.appName
	}

	cohortPIDs, err := ToReplicaIDs(values.cohort)
	if err != nil {
		return ruleProposalWriteParams{}, mterrors.Wrap(err, "invalid cohort member ID")
	}
	cohort := ReplicaIDsToAppNames(cohortPIDs)

	var accepted []string
	if len(update.acceptedMembers) > 0 {
		pids, err := ToReplicaIDs(update.acceptedMembers)
		if err != nil {
			return ruleProposalWriteParams{}, mterrors.Wrap(err, "invalid accepted member ID")
		}
		accepted = ReplicaIDsToAppNames(pids)
	}

	return ruleProposalWriteParams{
		current:          current,
		new:              next,
		newLeaderStr:     leaderStr,
		newCohort:        cohort,
		dpName:           values.durabilityPolicy.PolicyName,
		dpQuorumType:     values.durabilityPolicy.QuorumType.String(),
		dpRequiredCount:  int64(values.durabilityPolicy.RequiredCount),
		createdAt:        update.createdAt,
		eventType:        update.eventType,
		walPosition:      update.walPosition,
		operation:        update.operation,
		reason:           update.reason,
		acceptedMembers:  accepted,
		coordinatorIDStr: topoclient.ClusterIDString(update.coordinatorID),
		isPromotion:      update.promotionHook != nil,
	}, nil
}

// decideStuckProposal decides an earlier, undecided proposal exactly as it stands: same
// leader, cohort and policy, even if that leader may now be unreachable. decidedBy is recorded
// as the decision's coordinator; rule_history still names who proposed it.
//
// Its leader calls this to finish its own rule. A promotion calls it before making its own
// change, passing promote.
//
// In a promotion this may decide the rule before it is durable (see the top of this file), so a
// crash before the caller's own rule is held by a quorum can leave a decided rule that a later
// takeover drops.
//
// TODO: in a promotion, decide the stuck rule together with the caller's own, once a quorum
// holds that one. That closes this gap and needs fewer quorum commits. It needs care with
// skipOutgoingQuorum, where the stuck rule's own quorum may never have held it.
func (rs *ruleStore) decideStuckProposal(
	ctx, lockedCtx context.Context,
	proposal *clustermetadatapb.ShardRule,
	decidedBy *clustermetadatapb.ID,
	policy consensus.PolicyWithCohort,
	promote promotionFn,
) error {
	if err := rs.setStandbyPolicyAndPromote(lockedCtx, policy, promote); err != nil {
		return err
	}
	number := proposal.GetRuleNumber()
	if promote != nil {
		// Standbys reconnect only once they get SetPrimary. A write is an easy way to wait for
		// that. It isn't needed for correctness: deciding checks what the standbys hold.
		// TODO: a longer wait in that check could replace it, and save a quorum commit.
		if err := rs.tables.writeAndAwaitQuorum(lockedCtx, number); err != nil {
			return fmt.Errorf("failed to wait for the standbys: %w", err)
		}
	}
	_, err := rs.decideProposalOnceQuorumHolds(ctx, number, decidedBy, proposal.GetCreationTime().AsTime(), policy)
	return err
}

// policyFromLastDecisionToStuckRule returns the policy that a quorum must satisfy before update
// may decide the stuck rule in current. Normally that is both the last decided rule's and the
// stuck rule's own, as for any rule change. With skipOutgoingQuorum it is only incoming, the
// policy of the new rule that update will propose next: the certificate already covers the
// change from the old cohort, which may be unreachable.
func policyFromLastDecisionToStuckRule(current *clustermetadatapb.PoolerPosition, update *RuleUpdateBuilder, incoming consensus.PolicyWithCohort) (consensus.PolicyWithCohort, error) {
	if update.skipOutgoingQuorum {
		return incoming, nil
	}
	policy, err := requiredStandbyPolicy(current.GetPosition())
	if err != nil {
		return consensus.PolicyWithCohort{}, fmt.Errorf("computing decision->proposal transition: %w", err)
	}
	return policy, nil
}

// policiesFromCurrentToNewRule returns the policies for the change from currentRule, which must
// already be decided, to the new rule. Both satisfies the two rules' policies at once and applies
// until the new rule is decided; Incoming is the new rule's own and applies after. With
// skipOutgoing the outgoing cohort is empty (bootstrap) or the coordinator has already verified
// that the change is safe, so both are the new policy.
func policiesFromCurrentToNewRule(currentRule *clustermetadatapb.ShardRule, incoming consensus.PolicyWithCohort, skipOutgoing bool) (*consensus.PolicyTransition, error) {
	if skipOutgoing {
		return &consensus.PolicyTransition{Both: incoming, Incoming: incoming}, nil
	}
	outgoing, err := consensus.NewPolicyWithCohort(currentRule.GetCohortMembers(), currentRule.GetDurabilityPolicy())
	if err != nil {
		return nil, err
	}
	transition, err := consensus.BuildPolicyTransition(outgoing, incoming)
	if err != nil {
		return nil, fmt.Errorf("computing the standby policies for the change: %w", err)
	}
	return transition, nil
}

// setStandbyPolicyAndPromote makes postgres wait for standbys that satisfy policy, then promotes it
// if promote is set. In that order, postgres never accepts writes under a weaker policy.
func (rs *ruleStore) setStandbyPolicyAndPromote(lockedCtx context.Context, policy consensus.PolicyWithCohort, promote promotionFn) error {
	stage := "write"
	if promote != nil {
		stage = "promotion"
	}
	if err := rs.syncStandby.SetPolicy(lockedCtx, policy); err != nil {
		return fmt.Errorf("setting the standby policy before the %s: %w", stage, err)
	}
	if promote == nil {
		return nil
	}
	if err := promote(lockedCtx); err != nil {
		return fmt.Errorf("promotion hook: %w", err)
	}
	// A position remembered from before the promotion was read on an earlier timeline.
	rs.quorum.forget()
	return nil
}

// proposeRule writes the proposal (see ruleTables.writeProposal) and logs the attempt as an event.
func (rs *ruleStore) proposeRule(ctx context.Context, params ruleProposalWriteParams) error {
	event := eventlog.ConsensusRulePropose{
		Rule: consensus.FormatRuleNumber(params.new),
	}
	eventlog.Emit(ctx, rs.logger, eventlog.Started, event)
	// A position remembered from before this write can't be past it.
	rs.quorum.forget()
	pos, err := rs.tables.writeProposal(ctx, params)
	if err != nil {
		eventlog.Emit(ctx, rs.logger, eventlog.Failed, event, "error", err)
		return err
	}
	// Cache it now, so that readers see it even if this process never gets to decide it. It
	// may not be on a quorum yet: a COMMIT also returns if its wait for standbys is cancelled.
	rs.cacheRuleObservation(pos)
	eventlog.Emit(ctx, rs.logger, eventlog.Success, event)
	return nil
}

// decideProposalOnceQuorumHolds waits until enough standbys to satisfy policy are seen to hold
// the proposal, then decides it. It is the only caller of writeDecision, so no rule is
// decided without that proof. The proof makes the caller's own rule durable, but not always a
// stuck one that a promotion finishes (see decideStuckProposal).
//
// decidedBy is recorded as the rule's coordinator, and createdAt as its creation time.
func (rs *ruleStore) decideProposalOnceQuorumHolds(
	ctx context.Context,
	proposal *clustermetadatapb.RuleNumber,
	decidedBy *clustermetadatapb.ID,
	createdAt time.Time,
	policy consensus.PolicyWithCohort,
) (*clustermetadatapb.PoolerPosition, error) {
	proof, err := rs.quorum.awaitProof(ctx, policy, proposal)
	if err != nil {
		return nil, fmt.Errorf("rule %s stays undecided: %w", consensus.FormatRuleNumber(proposal), err)
	}
	// Tell the hook first, so anything that observes the decision also sees this proof.
	if rs.onProposalAcked != nil {
		rs.onProposalAcked(ctx, proof.lsn, proof.readAt)
	}
	pos, err := rs.tables.writeDecision(ctx, proposal, decidedBy, createdAt)
	if err != nil {
		return nil, err
	}
	rs.cacheRuleObservation(pos)
	return pos, nil
}

// DecideOwnStuckProposal implements RuleStorer.
//
// The row doesn't say whether the proposal was externally certified, so this asks for the
// combined policy, which such a proposal may never meet. It then stays undecided until a
// new externally certified change decides it, then proposes its own rule. See the TODO in
// ruleTables.create.
func (rs *ruleStore) DecideOwnStuckProposal(ctx context.Context) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return fmt.Errorf("DecideOwnStuckProposal: %w", err)
	}
	pos, lockedCtx, err := rs.readCurrentRuleLocked(ctx, false /* inRecovery */)
	if err != nil {
		return fmt.Errorf("DecideOwnStuckProposal: %w", err)
	}
	if consensus.IsRuleDecided(pos.GetPosition()) {
		return nil
	}
	policy, err := requiredStandbyPolicy(pos.GetPosition())
	if err != nil {
		return fmt.Errorf("DecideOwnStuckProposal: %w", err)
	}
	// This pooler leads the proposed rule, so it records itself as the one finishing it.
	proposal := pos.GetPosition().GetProposal()
	if err := rs.decideStuckProposal(ctx, lockedCtx, proposal, proposal.GetLeaderId(), policy, nil /* promote */); err != nil {
		return fmt.Errorf("DecideOwnStuckProposal: %w", err)
	}
	return nil
}

// CheckProposalHeldByQuorum implements RuleStorer.
func (rs *ruleStore) CheckProposalHeldByQuorum(ctx context.Context) error {
	pos, err := rs.ObservePosition(ctx)
	if err != nil {
		return err
	}
	if consensus.IsRuleDecided(pos.GetPosition()) {
		return nil
	}
	policy, err := requiredStandbyPolicy(pos.GetPosition())
	if err != nil {
		return err
	}
	return rs.quorum.check(ctx, policy, pos.GetPosition().GetProposal().GetRuleNumber())
}

// ObservePosition implements RuleStorer. It fails if postgres is unreachable, or if
// current_rule has no row because the tables are not initialized.
//
// TODO: tell the StateManager when the observed rule has moved. This is how a node first
// learns that a higher rule replaced its own, but its routing role only follows on the
// monitor's next tick. This runs without the action lock and below the StateManager, so it
// can't call Recalc itself; it would need a lock-free recalc or an observer.
func (rs *ruleStore) ObservePosition(ctx context.Context) (*clustermetadatapb.PoolerPosition, error) {
	queryCtx, cancel := context.WithTimeout(ctx, timeouts.RuleReadTimeout)
	defer cancel()
	pos, err := rs.tables.readCurrentRule(queryCtx, false)
	if err != nil {
		return nil, err
	}
	rs.cacheRuleObservation(pos)
	return pos, nil
}

// CachedPosition implements RuleStorer.
func (rs *ruleStore) CachedPosition() *clustermetadatapb.PoolerPosition {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.lastPos
}

// cacheRuleObservation updates the in-memory position cache.
func (rs *ruleStore) cacheRuleObservation(pos *clustermetadatapb.PoolerPosition) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.lastPos != nil && pos != nil && consensus.CompareAuthority(pos.GetPosition(), rs.lastPos.GetPosition()) < 0 {
		// This position observation is stale. Ignore it.
		return
	}
	rs.lastPos = pos
}

// readCurrentRuleLocked reads the current rule and checks that no earlier rule write is still
// running in postgres. The returned lockedCtx is ctx marked with that fact, which
// SyncStandbyManager.SetPolicy requires. The caller must hold the action lock.
//
// Such a write can outlast the action lock holder that started it, if that holder timed out.
// On a primary the read asks for the row lock without waiting, so it fails if a write still
// holds it, and the caller should retry. In recovery nothing can be writing.
func (rs *ruleStore) readCurrentRuleLocked(ctx context.Context, inRecovery bool) (*clustermetadatapb.PoolerPosition, context.Context, error) {
	readCtx, readCancel := context.WithTimeout(ctx, timeouts.RuleReadTimeout)
	defer readCancel()
	pos, err := rs.tables.readCurrentRule(readCtx, !inRecovery)
	if err != nil {
		return nil, nil, err
	}
	lockedCtx := withPriorRuleWritesDrained(ctx)
	return pos, lockedCtx, nil
}

// priorRuleWritesDrainedKey marks a context whose holder knows that no earlier rule write is
// still running (see readCurrentRuleLocked). The action lock keeps new ones from starting.
type priorRuleWritesDrainedKey struct{}

// withPriorRuleWritesDrained marks ctx. Only readCurrentRuleLocked and tests may call it.
func withPriorRuleWritesDrained(ctx context.Context) context.Context {
	return context.WithValue(ctx, priorRuleWritesDrainedKey{}, struct{}{})
}

// assertPriorRuleWritesDrained returns an error unless ctx came from readCurrentRuleLocked.
func assertPriorRuleWritesDrained(ctx context.Context) error {
	if _, ok := ctx.Value(priorRuleWritesDrainedKey{}).(struct{}); !ok {
		return errors.New("SetPolicy requires prior rule writes to be drained (call readCurrentRuleLocked first)")
	}
	return nil
}

// requiredStandbyPolicy returns the standby policy that a write at position must satisfy.
// While a proposal is undecided, that covers both it and the decision.
func requiredStandbyPolicy(position *clustermetadatapb.RulePosition) (consensus.PolicyWithCohort, error) {
	return consensus.NewRuleTransition(position).WritePolicy()
}

// StandbyPolicyNeedsUpdate implements RuleStorer.
func (rs *ruleStore) StandbyPolicyNeedsUpdate(ctx context.Context) bool {
	policy, err := requiredStandbyPolicy(rs.CachedPosition().GetPosition())
	if err != nil {
		return false
	}
	needs, err := rs.syncStandby.NeedsApply(ctx, policy)
	if err != nil {
		return false
	}
	return needs
}

// ReapplyStandbyPolicy implements RuleStorer.
func (rs *ruleStore) ReapplyStandbyPolicy(ctx context.Context, inRecovery bool) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return fmt.Errorf("ReapplyStandbyPolicy: %w", err)
	}
	pos, lockedCtx, err := rs.readCurrentRuleLocked(ctx, inRecovery)
	if err != nil {
		return fmt.Errorf("ReapplyStandbyPolicy: %w", err)
	}
	policy, err := requiredStandbyPolicy(pos.GetPosition())
	if err != nil {
		return fmt.Errorf("ReapplyStandbyPolicy: %w", err)
	}
	return rs.syncStandby.SetPolicy(lockedCtx, policy)
}

// CheckQuorumFlushed implements RuleStorer.
func (rs *ruleStore) CheckQuorumFlushed(ctx context.Context, policy consensus.PolicyWithCohort, lsn pgutil.LSN) error {
	return rs.syncStandby.CheckQuorumFlushed(ctx, policy, lsn)
}

// ClearSyncStandby implements RuleStorer.
func (rs *ruleStore) ClearSyncStandby(ctx context.Context) error {
	return rs.syncStandby.Clear(ctx)
}
