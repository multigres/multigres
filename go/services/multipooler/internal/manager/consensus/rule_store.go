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

// RuleStorer is the interface for reading and writing the current shard rule.
// *ruleStore implements this; tests use fakeRuleStore.
type RuleStorer interface {
	// ObservePosition reads the current rule and WAL LSN from postgres.
	// Always returns a non-nil position when err is nil (the initial row guarantees a row exists).
	ObservePosition(ctx context.Context) (*clustermetadatapb.PoolerPosition, error)
	UpdateRule(ctx context.Context, update *RuleUpdateBuilder) (*clustermetadatapb.PoolerPosition, error)
	// CreateRuleTables creates multigres.current_rule and multigres.rule_history
	// if they do not already exist, and inserts the initial row for the default
	// shard, populated with the given durability policy. bootstrapID is recorded
	// as the initial row's coordinator_id, analogous to how a pooler is the
	// coordinator for leader-led rule changes. It is idempotent and safe to
	// call multiple times.
	CreateRuleTables(ctx context.Context, policy *clustermetadatapb.DurabilityPolicy, bootstrapID *clustermetadatapb.ID) error
	// CachedPosition returns the most recently observed or written PoolerPosition
	// from memory, without querying postgres. Returns nil if no position has been
	// cached yet (e.g. before the first ObservePosition or UpdateRule call).
	CachedPosition() *clustermetadatapb.PoolerPosition

	// HasInconsistentGUC returns true if the cached rule's policy would produce
	// different GUC strings than what postgres currently has. Safe to call
	// without the action lock.
	HasInconsistentGUC(ctx context.Context) bool

	// ReconcileGUC re-reads the current rule (under SELECT FOR UPDATE when
	// inRecovery is false) and re-applies the GUC if needed. Requires the
	// action lock.
	ReconcileGUC(ctx context.Context, inRecovery bool) error

	// CheckProposalDurable returns nil if a quorum holds the WAL of the outstanding
	// proposal, or if the rule is already decided, and otherwise an error saying what is
	// missing. It looks once and does not wait. The first look can fail only because the
	// standbys are a moment behind, so ask again. Only meaningful on the primary that wrote
	// the proposal. Safe to call without the action lock.
	CheckProposalDurable(ctx context.Context) error

	// DecideStuckProposal decides the current proposal exactly as it stands, if a
	// quorum holds its WAL, waiting for one for up to proposalFlushTimeout. It does
	// nothing if the rule is already decided.
	// Requires the action lock, and that this primary leads the proposed rule.
	DecideStuckProposal(ctx context.Context) error

	// CheckFlushed is SyncStandbyManager.CheckFlushed. Only meaningful on a primary.
	// Safe to call without the action lock.
	CheckFlushed(ctx context.Context, policy consensus.PolicyWithCohort, lsn pgutil.LSN) error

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
	logger       *slog.Logger
	queryService executor.InternalQueryService
	syncStandby  SyncStandbyManager
	quorum       *quorumProver

	// onProposalAcked, if set, is called just before a quorum-acked proposal is finalized
	// as a decision, with an LSN that a quorum holds and when this server read it as its
	// flushed position (see quorumProof).
	// It must be quick and must not fail the write.
	onProposalAcked func(ctx context.Context, lsn pgutil.LSN, readAt time.Time)

	mu      sync.Mutex
	lastPos *clustermetadatapb.PoolerPosition // updated on every ObservePosition / UpdateRule
}

// NewRuleStore creates a ruleStore. ssm must not be nil; tests that do not
// need GUC verification should pass noopSyncStandbyManager{}.
func NewRuleStore(
	logger *slog.Logger,
	qs executor.InternalQueryService,
	ssm SyncStandbyManager,
) *ruleStore {
	return &ruleStore{
		logger:       logger,
		queryService: qs,
		syncStandby:  ssm,
		quorum:       newQuorumProver(logger, qs, ssm),
	}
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

// CachedPosition returns the most recently observed or written PoolerPosition
// from memory. Returns nil if no position has been cached yet.
func (rs *ruleStore) CachedPosition() *clustermetadatapb.PoolerPosition {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.lastPos
}

// expectedSyncStandbyPolicy returns the PolicyWithCohort that should currently
// be applied for position: the policy a write under it must satisfy (see
// consensus.RuleTransition.WritePolicy), which is the Both policy the
// two-phase UpdateRule write applies before its own WAL write while a
// proposal is outstanding.
func expectedSyncStandbyPolicy(position *clustermetadatapb.RulePosition) (consensus.PolicyWithCohort, error) {
	return consensus.NewRuleTransition(position).WritePolicy()
}

// HasInconsistentGUC returns true if the cached position's expected policy
// (see expectedSyncStandbyPolicy) would produce different GUC strings than
// what postgres currently has. Safe to call without the action lock.
func (rs *ruleStore) HasInconsistentGUC(ctx context.Context) bool {
	policy, err := expectedSyncStandbyPolicy(rs.CachedPosition().GetPosition())
	if err != nil || policy.Policy == nil {
		return false
	}
	needs, err := rs.syncStandby.NeedsApply(ctx, policy)
	if err != nil {
		return false
	}
	return needs
}

// ReconcileGUC re-reads the current rule under SELECT FOR UPDATE to drain prior
// writers, then re-applies the GUC if the cached values are stale. Requires the
// action lock.
func (rs *ruleStore) ReconcileGUC(ctx context.Context, inRecovery bool) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return fmt.Errorf("ReconcileGUC: %w", err)
	}
	pos, lockedCtx, err := rs.readCurrentRuleLocked(ctx, inRecovery)
	if err != nil {
		return fmt.Errorf("ReconcileGUC: %w", err)
	}
	policy, err := expectedSyncStandbyPolicy(pos.GetPosition())
	if err != nil {
		return fmt.Errorf("ReconcileGUC: %w", err)
	}
	if policy.Policy == nil {
		return nil
	}
	return rs.syncStandby.SetPolicy(lockedCtx, policy)
}

// CheckProposalDurable implements RuleStorer.
func (rs *ruleStore) CheckProposalDurable(ctx context.Context) error {
	pos, err := rs.ObservePosition(ctx)
	if err != nil {
		return err
	}
	if consensus.IsRuleDecided(pos.GetPosition()) {
		return nil
	}
	policy, err := expectedSyncStandbyPolicy(pos.GetPosition())
	if err != nil {
		return err
	}
	number := pos.GetPosition().GetProposal().GetRuleNumber()
	return rs.quorum.check(ctx, policy, ruleNumber{number.GetCoordinatorTerm(), number.GetLeaderSubterm()})
}

// DecideStuckProposal implements RuleStorer. The proposal's WAL is already written, so
// there is nothing to write again: only the decision is missing.
//
// The row doesn't say whether the proposal was externally certified, so this asks for the
// combined policy, which such a proposal may never meet. It then stays undecided until a
// new externally certified change replaces it. See the TODO in CreateRuleTables.
func (rs *ruleStore) DecideStuckProposal(ctx context.Context) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return fmt.Errorf("DecideStuckProposal: %w", err)
	}
	pos, lockedCtx, err := rs.readCurrentRuleLocked(ctx, false /* inRecovery */)
	if err != nil {
		return fmt.Errorf("DecideStuckProposal: %w", err)
	}
	if consensus.IsRuleDecided(pos.GetPosition()) {
		return nil
	}
	policy, err := expectedSyncStandbyPolicy(pos.GetPosition())
	if err != nil {
		return fmt.Errorf("DecideStuckProposal: %w", err)
	}
	// The decision's COMMIT must wait for these standbys.
	if err := rs.syncStandby.SetPolicy(lockedCtx, policy); err != nil {
		return fmt.Errorf("DecideStuckProposal: failed to set the standby policy: %w", err)
	}
	// This pooler leads the proposed rule, so it records itself as the one finishing it.
	proposal := pos.GetPosition().GetProposal()
	if _, err := rs.decideAsProposed(ctx, proposal, proposal.GetLeaderId(), policy); err != nil {
		return fmt.Errorf("DecideStuckProposal: %w", err)
	}
	return nil
}

// decideAsProposed decides a stuck proposal without changing the rule it proposes. decidedBy
// is recorded as the decision's coordinator; rule_history still names who proposed it.
func (rs *ruleStore) decideAsProposed(ctx context.Context, proposal *clustermetadatapb.ShardRule, decidedBy *clustermetadatapb.ID, policy consensus.PolicyWithCohort) (*clustermetadatapb.PoolerPosition, error) {
	return rs.decideProposalOnceDurable(ctx,
		proposal.GetRuleNumber().GetCoordinatorTerm(), proposal.GetRuleNumber().GetLeaderSubterm(),
		topoclient.ClusterIDString(decidedBy), proposal.GetCreationTime().AsTime(),
		policy)
}

// CheckFlushed implements RuleStorer.
func (rs *ruleStore) CheckFlushed(ctx context.Context, policy consensus.PolicyWithCohort, lsn pgutil.LSN) error {
	return rs.syncStandby.CheckFlushed(ctx, policy, lsn)
}

// ClearSyncStandby clears synchronous_standby_names via SyncStandbyManager so the
// manager's cache stays coherent. See SyncStandbyManager.Clear.
func (rs *ruleStore) ClearSyncStandby(ctx context.Context) error {
	return rs.syncStandby.Clear(ctx)
}

// ObservePosition reads the current rule and WAL LSN from postgres and returns
// the observed position. Always returns a non-nil position when err is nil.
//
// Returns an error if postgres is unreachable or if the current_rule sentinel
// row is missing (which indicates the tables are not initialized).
//
// TODO: a position observation is how a node first learns its committed rule was
// superseded by a higher one — a consensus change that flips the routing role
// with no revoke/promote to carry it. Ideally observing such a change would
// trigger a state recalc here too (like the revoke path does), so the routing
// role converges immediately instead of on the monitor's next drift tick. The
// obstacle is layering + locking: ObservePosition is a hot read path called
// without the action lock, and it lives below the manager's StateManager, so it
// cannot call Recalc directly. Figure out if/how to surface "the observed rule
// moved" to the StateManager (a lock-free recalc, or an observer the manager
// wires up) without coupling this layer to serving state.
func (rs *ruleStore) ObservePosition(ctx context.Context) (*clustermetadatapb.PoolerPosition, error) {
	queryCtx, cancel := context.WithTimeout(ctx, timeouts.RuleReadTimeout)
	defer cancel()
	pos, err := rs.readCurrentRule(queryCtx, false)
	if err != nil {
		return nil, err
	}
	rs.cacheRuleObservation(pos)
	return pos, nil
}

// readCurrentRuleLocked reads the current_rule row and returns a lockedCtx that
// carries proof that prior rule writes from any previous action lock holder have
// been drained (WithPriorRuleWritesDrained). The timeout is managed internally;
// lockedCtx is derived from ctx (not the internal timeout context) and remains
// valid for subsequent operations after the read completes.
//
// When inRecovery is false (primary path): uses FOR UPDATE NOWAIT, which
// succeeds immediately if no other transaction holds the row lock, or fails
// fast if the row is locked. Callers that receive an error should retry.
// When inRecovery is true (standby/promotion path): omits FOR UPDATE since the
// node is read-only and no concurrent writes to current_rule are possible.
func (rs *ruleStore) readCurrentRuleLocked(ctx context.Context, inRecovery bool) (*clustermetadatapb.PoolerPosition, context.Context, error) {
	readCtx, readCancel := context.WithTimeout(ctx, timeouts.RuleReadTimeout)
	defer readCancel()
	pos, err := rs.readCurrentRule(readCtx, !inRecovery)
	if err != nil {
		return nil, nil, err
	}
	lockedCtx := WithPriorRuleWritesDrained(ctx)
	return pos, lockedCtx, nil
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

	// Validate that the new cohort can satisfy the new durability policy.
	if len(newCohort) > 0 {
		policy, policyErr := consensus.NewPolicyFromProto(newDP)
		if policyErr != nil {
			return newRuleValues{}, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid durability policy: %v", policyErr)
		}
		if achievableErr := policy.SatisfiedBy(newCohort); achievableErr != nil {
			return newRuleValues{}, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "cohort cannot achieve durability policy: %v", achievableErr)
		}
	}

	policyWithCohort, err := consensus.NewPolicyWithCohort(newCohort, newDP)
	if err != nil {
		return newRuleValues{}, err
	}
	return newRuleValues{leader: newLeader, cohort: newCohort, durabilityPolicy: newDP, policyWithCohort: policyWithCohort}, nil
}

// finishStuckProposal decides the undecided proposal in current exactly as it stands: same
// leader, cohort and policy, even if that leader may now be unreachable. If update is a
// promotion, it promotes postgres first. The caller then makes its own change as an ordinary
// rule change, so neither write claims that a different leader wrote it.
//
// The standbys that must hold the proposal are those that satisfy:
//   - normally, both the previous decision and the proposal, as for any rule change.
//   - with skipOutgoingQuorum, only incoming, the policy of the caller's own change. The
//     certificate already covers the change from the old cohort, which may be unreachable.
func (rs *ruleStore) finishStuckProposal(
	ctx, lockedCtx context.Context,
	current *clustermetadatapb.PoolerPosition,
	update *RuleUpdateBuilder,
	incoming consensus.PolicyWithCohort,
) error {
	stuckProposal := current.GetPosition().GetProposal()
	stuckRuleNumber := stuckProposal.GetRuleNumber()

	var finalizePolicy consensus.PolicyWithCohort
	if update.skipOutgoingQuorum {
		finalizePolicy = incoming
	} else {
		var err error
		finalizePolicy, err = expectedSyncStandbyPolicy(current.GetPosition())
		if err != nil {
			return fmt.Errorf("propagation: computing decision->proposal transition: %w", err)
		}
	}
	if err := rs.syncStandby.SetPolicy(lockedCtx, finalizePolicy); err != nil {
		return fmt.Errorf("propagation: pre-promote GUC: %w", err)
	}

	if update.promotionHook != nil {
		if err := update.promotionHook(lockedCtx); err != nil {
			return fmt.Errorf("propagation: promotion hook: %w", err)
		}
		// A position kept from before the promotion was read on an earlier timeline.
		rs.quorum.forget()
	}

	// After a promotion, standbys reconnect only once they get SetPrimary. Writing a proposal
	// normally waits for them, but this one is already written, so a no-op write waits instead.
	// decideProposalOnceDurable then checks what they hold. Waiting longer in that check
	// (quorumProver.prove) might do instead, and wouldn't keep the row lock on a timeout.
	if err := rs.writeAndAwaitQuorum(lockedCtx, stuckRuleNumber.GetCoordinatorTerm(), stuckRuleNumber.GetLeaderSubterm()); err != nil {
		return fmt.Errorf("propagation: failed to wait for the standbys: %w", err)
	}

	if _, err := rs.decideAsProposed(ctx, stuckProposal, update.coordinatorID, finalizePolicy); err != nil {
		return fmt.Errorf("propagation: failed to finish deciding stuck proposal: %w", err)
	}
	return nil
}

// UpdateRule replaces the current rule with the one that update describes, in these steps:
//
//  1. Read the current rule, and check that update may replace it.
//  2. If the current rule was left undecided, decide it (finishStuckProposal).
//  3. Make postgres wait for standbys that satisfy both the old and the new rule. For a
//     promotion, then promote it.
//  4. Write the new rule as a proposal.
//  5. Once enough standbys are seen to hold the proposal, decide it.
//  6. Make postgres wait only for standbys that satisfy the new rule.
//
// Stopping partway is safe. Until step 5 the rule is at most a proposal, which a later
// coordinator can find and finish, and it is never decided before a quorum holds it.
//
// Fields that update leaves unset (leader, cohort, durability policy) keep their current
// values. The new rule number is described at nextRuleNumber.
//
// It returns the node's position (rule + WAL LSN) at the time of the decision, or nil if
// force mode skipped the write. If the standbys don't acknowledge the writes in time, it
// fails with a timeout.
//
// TODO: a promotion (propagated or not) that fails partway through — e.g. the
// caller retries after a timeout — cannot currently be retried safely if
// postgres already left recovery: isPromotion is derived from
// update.promotionHook != nil, so a retry would call promotionHook (pg_promote)
// again on a node that's no longer a standby. Making this idempotent would
// mean only invoking promotionHook when postgres is actually still in
// recovery (checked directly here, not inferred from the caller's builder),
// so a retry that finds itself already promoted but not yet at a decided
// leader can safely skip straight to finishing the write.
func (rs *ruleStore) UpdateRule(ctx context.Context, update *RuleUpdateBuilder) (*clustermetadatapb.PoolerPosition, error) {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return nil, fmt.Errorf("UpdateRule: %w", err)
	}

	if update.force {
		// Force mode skips history recording entirely. Force operations are emergency
		// operations that must configure replication GUCs regardless. The write would
		// block on sync replication with unreachable standbys, consuming the parent
		// context's deadline and causing subsequent GUC changes to fail.
		rs.logger.InfoContext(ctx, "skipping rule update in force mode",
			"coordinator_term", update.termNumber,
			"event_type", update.eventType)
		return nil, nil
	}

	if err := update.validate(); err != nil {
		return nil, err
	}

	isPromotion := update.promotionHook != nil

	// This also waits out any rule write left over from a previous action lock holder.
	current, lockedCtx, err := rs.readCurrentRuleLocked(ctx, isPromotion)
	if err != nil {
		return nil, err
	}
	stuck := !consensus.IsRuleDecided(current.GetPosition())

	// A quorum may already hold the stuck proposal, so overwriting it could lose a rule that
	// took effect. Only a promotion or an externally certified change may finish it here.
	if stuck && !update.skipOutgoingQuorum && !isPromotion {
		return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"current rule has an undecided proposal; propagation is not yet supported")
	}

	// This stays accurate if the rule is stuck, because finishing it only marks it decided.
	currentRule := consensus.PossiblyUndecidedRule(current.GetPosition())
	currentNumber := ruleNumber{currentRule.GetRuleNumber().GetCoordinatorTerm(), currentRule.GetRuleNumber().GetLeaderSubterm()}
	newNumber, err := nextRuleNumber(currentNumber, update)
	if err != nil {
		return nil, err
	}
	values, err := resolveNewRuleValues(currentRule, update, isPromotion)
	if err != nil {
		return nil, err
	}

	if stuck {
		if err := rs.finishStuckProposal(ctx, lockedCtx, current, update, values.policyWithCohort); err != nil {
			return nil, err
		}
	}

	transition, err := policyTransition(currentRule, values.policyWithCohort, update.skipOutgoingQuorum)
	if err != nil {
		return nil, err
	}
	params, err := newRuleProposalWriteParams(update, currentNumber, newNumber, values)
	if err != nil {
		return nil, err
	}

	// Before promoting, so that postgres never accepts writes under a weaker policy.
	stage := "pre-write"
	if isPromotion {
		stage = "pre-promote"
	}
	if err := rs.syncStandby.SetPolicy(lockedCtx, transition.Both); err != nil {
		return nil, fmt.Errorf("%s GUC: %w", stage, err)
	}
	if isPromotion && !stuck { // finishStuckProposal has already promoted it
		if err := update.promotionHook(lockedCtx); err != nil {
			return nil, fmt.Errorf("promotion hook: %w", err)
		}
	}

	if err := rs.proposeRule(ctx, params); err != nil {
		return nil, err
	}

	// TODO: apply transition.Incoming before deciding, not after. Once the proposal is
	// durable under the combined policy, the decision only needs the incoming cohort's acks;
	// an outgoing member that holds just the proposal makes multiorch push it forward and find
	// the decided rule on the incoming side. That would also let quorumProver.refresh wait on
	// the incoming cohort alone. Needs a safety review of how recruit and
	// propagation treat an undecided proposal on the outgoing cohort.
	pos, err := rs.decideProposalOnceDurable(ctx, newNumber.coordinatorTerm, newNumber.leaderSubterm, params.coordinatorIDStr, update.createdAt,
		transition.Both)
	if err != nil {
		return nil, err
	}

	if err := rs.syncStandby.SetPolicy(lockedCtx, transition.Incoming); err != nil {
		return nil, fmt.Errorf("post-write GUC: %w", err)
	}
	return pos, nil
}

// policyTransition returns the policies to write the new rule under. Both satisfies the old
// and new durability requirements at once and applies until the rule is decided; Incoming
// applies after. With skipOutgoing the outgoing cohort is empty (bootstrap) or the
// coordinator has already verified that the change is safe, so both are the new policy.
func policyTransition(currentRule *clustermetadatapb.ShardRule, incoming consensus.PolicyWithCohort, skipOutgoing bool) (*consensus.PolicyTransition, error) {
	if skipOutgoing {
		return &consensus.PolicyTransition{Both: incoming, Incoming: incoming}, nil
	}
	outgoing, err := consensus.NewPolicyWithCohort(currentRule.GetCohortMembers(), currentRule.GetDurabilityPolicy())
	if err != nil {
		return nil, err
	}
	transition, err := consensus.BuildPolicyTransition(outgoing, incoming)
	if err != nil {
		return nil, fmt.Errorf("compute GUC transition: %w", err)
	}
	return transition, nil
}

// proposeRule writes the proposal (see writeRuleProposal) and logs the attempt as an event.
func (rs *ruleStore) proposeRule(ctx context.Context, params ruleProposalWriteParams) error {
	event := eventlog.ConsensusRulePropose{
		Rule: consensus.FormatRuleNumber(&clustermetadatapb.RuleNumber{
			CoordinatorTerm: params.newTerm,
			LeaderSubterm:   params.newSubterm,
		}),
	}
	eventlog.Emit(ctx, rs.logger, eventlog.Started, event)
	if err := rs.writeRuleProposal(ctx, params); err != nil {
		eventlog.Emit(ctx, rs.logger, eventlog.Failed, event, "error", err)
		return err
	}
	eventlog.Emit(ctx, rs.logger, eventlog.Success, event)
	return nil
}

// decideProposalOnceDurable waits until the proposal is durable (quorumProver.prove), then
// decides it (writeRuleDecision). It is the last step of every rule write: UpdateRule calls it
// immediately after writing the matching proposal, passing coordinatorIDStr/createdAt as that
// same write's own fields. decideAsProposed also calls it, for a stuck proposal: there
// createdAt is the proposal's own, and coordinatorIDStr names whoever is now finishing it.
//
// policy is the one the proposal's WAL must satisfy. The proposal is not decided unless
// the standbys are seen to hold that WAL.
func (rs *ruleStore) decideProposalOnceDurable(
	ctx context.Context,
	expectedTerm, expectedSubterm int64,
	coordinatorIDStr string,
	createdAt time.Time,
	policy consensus.PolicyWithCohort,
) (*clustermetadatapb.PoolerPosition, error) {
	proof, err := rs.quorum.prove(ctx, policy, ruleNumber{expectedTerm, expectedSubterm})
	if err != nil {
		return nil, fmt.Errorf("rule %d.%d stays undecided: %w", expectedTerm, expectedSubterm, err)
	}
	// By now a quorum holds the proposal, so it can no longer be lost, only decided. Tell
	// the hook first, so anything that observes the decision also sees this proof.
	if rs.onProposalAcked != nil {
		rs.onProposalAcked(ctx, proof.lsn, proof.readAt)
	}

	return rs.writeRuleDecision(ctx, expectedTerm, expectedSubterm, coordinatorIDStr, createdAt)
}

// priorRuleWritesDrainedKey is a context key proving that any in-flight rule
// writes from a previous action lock holder have been resolved before
// SyncStandbyManager.SetPolicy is called. This is established in one of two ways:
//
//   - Primary path: a SELECT FOR UPDATE on current_rule blocks until any
//     in-progress transaction from the prior holder commits or rolls back, after
//     which our row lock prevents new writers from interposing.
//   - Recovery path (standby before pg_promote): the node is read-only, so no
//     concurrent writes to current_rule are possible.
//
// The action lock (checked separately via actionlock.AssertActionLockHeld) ensures no
// concurrent goroutine in this process can also hold this proof.
type priorRuleWritesDrainedKey struct{}

// WithPriorRuleWritesDrained returns a derived context carrying proof that any
// in-flight rule writes from the previous action lock holder have been resolved.
// Called by readCurrentRuleLocked; callers must not stamp the context themselves.
func WithPriorRuleWritesDrained(ctx context.Context) context.Context {
	return context.WithValue(ctx, priorRuleWritesDrainedKey{}, struct{}{})
}

// AssertPriorRuleWritesDrained returns an error if the context does not carry
// proof that prior rule writes have been drained. Called automatically via
// readCurrentRuleLocked; callers must not stamp the context themselves.
func AssertPriorRuleWritesDrained(ctx context.Context) error {
	if _, ok := ctx.Value(priorRuleWritesDrainedKey{}).(struct{}); !ok {
		return errors.New("SetPolicy requires prior rule writes to be drained (call readCurrentRuleLocked first)")
	}
	return nil
}
