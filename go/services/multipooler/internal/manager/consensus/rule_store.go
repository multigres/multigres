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

	// onProposalAcked, if set, is called just before a quorum-acked proposal is finalized
	// as a decision, with an LSN that a quorum holds and when this server read it as its
	// flushed position (see quorumProof).
	// It must be quick and must not fail the write.
	onProposalAcked func(ctx context.Context, lsn pgutil.LSN, readAt time.Time)

	// A proof older than proofRefreshAfter is refreshed, within proofRefreshTimeout,
	// before the decision. Fields so tests can shrink them.
	proofRefreshAfter   time.Duration
	proofRefreshTimeout time.Duration
	// proposalFlushTimeout bounds awaitProposalFlushed.
	proposalFlushTimeout time.Duration

	mu      sync.Mutex
	lastPos *clustermetadatapb.PoolerPosition // updated on every ObservePosition / UpdateRule

	// The first position seen past an outstanding proposal; nil if none was asked for. See
	// positionPastProposal.
	pastProposal *proposalPosition
}

// proposalPosition is a flushed WAL position past a proposal's own WAL.
type proposalPosition struct {
	proposal ruleNumber
	position quorumProof // not a proof until the standbys are checked
}

// NewRuleStore creates a ruleStore. ssm must not be nil; tests that do not
// need GUC verification should pass noopSyncStandbyManager{}.
func NewRuleStore(
	logger *slog.Logger,
	qs executor.InternalQueryService,
	ssm SyncStandbyManager,
) *ruleStore {
	return &ruleStore{
		logger:              logger,
		queryService:        qs,
		syncStandby:         ssm,
		proofRefreshAfter:   defaultProofRefreshAfter,
		proofRefreshTimeout: defaultProofRefreshTimeout,

		proposalFlushTimeout: defaultProposalFlushTimeout,
	}
}

const (
	// defaultProofRefreshAfter is how old a quorum proof may be at decision time before it
	// is refreshed: half the orchestrator's 20s staleness bound, so a decided rule doesn't
	// start out looking stalled.
	//
	// TODO: factor values like this, and the orchestrator's staleness bound it is derived
	// from, into go/common/availability, and eventually pass the availability policy into
	// Promote() so the pooler aligns itself with the orchestrator's expectations.
	defaultProofRefreshAfter = 10 * time.Second
	// defaultProofRefreshTimeout bounds the refresh, so it can't hold up the decision.
	defaultProofRefreshTimeout = 2 * time.Second
	// defaultProposalFlushTimeout bounds the wait for standbys to be seen holding a
	// proposal. Its commit has already waited for them, so they are normally there.
	defaultProposalFlushTimeout = 2 * time.Second
	proposalFlushCheckInterval  = 10 * time.Millisecond
)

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
	past, err := rs.positionPastProposal(ctx, ruleNumber{number.GetCoordinatorTerm(), number.GetLeaderSubterm()})
	if err != nil {
		return err
	}
	return rs.syncStandby.CheckFlushed(ctx, policy, past.lsn)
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

// resolveNewRuleValues resolves the leader/cohort/durability-policy values
// UpdateRule should write: caller-supplied values (via the builder) take
// priority, nil retains the existing value from currentRule. Also validates
// the resolved cohort can satisfy the resolved policy, and computes the
// incoming PolicyWithCohort used both by propagation's finalize step (see
// finalizeStuckProposal) and the GUC transition.
func resolveNewRuleValues(
	currentRule *clustermetadatapb.ShardRule,
	update *RuleUpdateBuilder,
	isPromotion bool,
) (newLeader *clustermetadatapb.ID, newCohort []*clustermetadatapb.ID, newDP *clustermetadatapb.DurabilityPolicy, incomingPWC consensus.PolicyWithCohort, err error) {
	// Outside of a promotion, an existing leader can't be replaced: the current leader
	// is the one issuing this write, and it has no way to instantaneously stop accepting
	// transactions the moment the row changes — only a promotion (which goes through
	// revocation/fencing on the outgoing leader first) can safely hand off leadership.
	// Establishing the very first leader (currentRule has none yet) has no such risk and
	// is allowed either way.
	newLeader = currentRule.GetLeaderId()
	if update.leaderID != nil {
		if !isPromotion && currentRule.GetLeaderId() != nil && !proto.Equal(update.leaderID, currentRule.GetLeaderId()) {
			return nil, nil, nil, consensus.PolicyWithCohort{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
				"UpdateRule cannot change leader outside of a promotion: current leader %v, requested %v",
				currentRule.GetLeaderId(), update.leaderID)
		}
		newLeader = update.leaderID
	}
	newCohort = currentRule.GetCohortMembers()
	if update.cohortMembers != nil {
		newCohort = update.cohortMembers
	}
	newDP = currentRule.GetDurabilityPolicy()
	if update.durabilityPolicy != nil {
		dp := update.durabilityPolicy
		if dp.QuorumType == clustermetadatapb.QuorumType_QUORUM_TYPE_UNKNOWN || dp.RequiredCount <= 0 {
			return nil, nil, nil, consensus.PolicyWithCohort{}, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
				"durability policy has missing or invalid fields: quorum_type=%v required_count=%d",
				dp.QuorumType, dp.RequiredCount)
		}
		newDP = dp
	}

	// Validate that the new cohort can satisfy the new durability policy.
	if len(newCohort) > 0 {
		policy, policyErr := consensus.NewPolicyFromProto(newDP)
		if policyErr != nil {
			return nil, nil, nil, consensus.PolicyWithCohort{}, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid durability policy: %v", policyErr)
		}
		if achievableErr := policy.SatisfiedBy(newCohort); achievableErr != nil {
			return nil, nil, nil, consensus.PolicyWithCohort{}, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "cohort cannot achieve durability policy: %v", achievableErr)
		}
	}

	incomingPWC, err = consensus.NewPolicyWithCohort(newCohort, newDP)
	if err != nil {
		return nil, nil, nil, consensus.PolicyWithCohort{}, err
	}
	return newLeader, newCohort, newDP, incomingPWC, nil
}

// maybeFinalizeStuckProposal implements propagation: when current carries an
// undecided proposal, finish deciding it exactly as it already stands — same
// leader, cohort, and policy the proposal names — before doing anything else
// with it. Returns current unchanged (and promoted=false) if current is
// already decided.
//
// Both quorum modes propagate here, differing only in which policy backs the
// finalize commit:
//
//   - requireOutgoingQuorum: the "Both" policy of the previous decision and
//     the stuck proposal. That commit's synchronous ack is the quorum
//     proof — it can't succeed unless the position it finalizes was already
//     durable.
//   - skipOutgoingQuorum: the incoming (new) policy directly, the same one
//     the ordinary (non-propagated) skipOutgoingQuorum write also uses.
//     There's no quorum to prove here — the cert is a separate, independent
//     safety mechanism that already covers an arbitrary transition — so
//     there's no reason to require an ack from the old (possibly
//     unreachable) cohort.
//
// Either way this keeps two concerns cleanly separated instead of conflating
// them into one write: "finish what the stuck write already committed to"
// (an honest historical record — decision.leader_id stays whoever the
// proposal named, even though that leader may now be unreachable) from
// "apply the caller's requested change" (an entirely ordinary write from a
// clean decided baseline, handled by the rest of UpdateRule, free to change
// leader/cohort/policy like any other rule change). Neither write ever
// claims a different leader wrote something it didn't — the exact bug this
// design avoids.
func (rs *ruleStore) maybeFinalizeStuckProposal(
	ctx, lockedCtx context.Context,
	current *clustermetadatapb.PoolerPosition,
	update *RuleUpdateBuilder,
	incomingPWC consensus.PolicyWithCohort,
) (*clustermetadatapb.PoolerPosition, bool, error) {
	if consensus.IsRuleDecided(current.GetPosition()) {
		return current, false, nil
	}

	stuckProposal := current.GetPosition().GetProposal()
	stuckRuleNumber := stuckProposal.GetRuleNumber()

	var finalizePolicy consensus.PolicyWithCohort
	if update.skipOutgoingQuorum {
		finalizePolicy = incomingPWC
	} else {
		var err error
		finalizePolicy, err = expectedSyncStandbyPolicy(current.GetPosition())
		if err != nil {
			return nil, false, fmt.Errorf("propagation: computing decision->proposal transition: %w", err)
		}
	}
	if err := rs.syncStandby.SetPolicy(lockedCtx, finalizePolicy); err != nil {
		return nil, false, fmt.Errorf("propagation: pre-promote GUC: %w", err)
	}

	promoted := false
	if update.promotionHook != nil {
		if err := update.promotionHook(lockedCtx); err != nil {
			return nil, false, fmt.Errorf("propagation: promotion hook: %w", err)
		}
		promoted = true
		// A position kept from before the promotion was read on an earlier timeline.
		rs.forgetPositionPastProposal()
	}

	// After a promotion, standbys reconnect only once they get SetPrimary. Writing a proposal
	// normally waits for them, but this one is already written, so a no-op write waits instead.
	// decideProposalOnceDurable then checks what they hold. Waiting longer in that check
	// (awaitFlushed) might do instead, and wouldn't keep the row lock on a timeout.
	if err := rs.writeAndAwaitQuorum(lockedCtx, stuckRuleNumber.GetCoordinatorTerm(), stuckRuleNumber.GetLeaderSubterm()); err != nil {
		return nil, false, fmt.Errorf("propagation: failed to wait for the standbys: %w", err)
	}

	decidedPos, err := rs.decideAsProposed(ctx, stuckProposal, update.coordinatorID, finalizePolicy)
	if err != nil {
		return nil, false, fmt.Errorf("propagation: failed to finish deciding stuck proposal: %w", err)
	}

	return decidedPos, promoted, nil
}

// UpdateRule writes a new rule to current_rule and rule_history.
//
// The leader_subterm is assigned as:
//   - 0 if termNumber is greater than the current coordinator_term (new term)
//   - current leader_subterm + 1 if termNumber equals the current coordinator_term
//
// Fields not set via the builder (leaderID, cohortMembers, durabilityPolicy) retain
// their current values from current_rule.
//
// GUC transition: the outgoing ("both") policy is applied before the WAL write so that
// writes issued during the transition satisfy both the old and new replication requirements.
// The incoming (new) policy is applied after the write commits. On a promotion the outgoing
// GUC is applied while still a standby (before pg_promote); on a primary-side rule change
// it is applied immediately before the write CTE.
//
// Returns the node's position (rule + WAL LSN) at the time of the write,
// or nil if force mode skipped the write.
//
// This operation uses the remote-operation-timeout and will fail if it cannot
// complete within that time. A timeout typically indicates that synchronous
// replication is not functioning.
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

	// Identity and timing must be supplied by the caller. ClusterIDString(nil)
	// silently returns "" and the coordinator_id column is TEXT NOT NULL (not
	// rejected by postgres because "" != NULL), so without these checks a nil
	// coordinatorID would write a corrupt row instead of failing. createdAt
	// has the same property: a zero time.Time inserts as a zero timestamp.
	// Failing fast here also avoids leaving partial work in the caller, which
	// often touches postgres GUCs around this write.
	if update.coordinatorID == nil {
		return nil, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"UpdateRule requires a non-nil coordinator_id")
	}
	if update.createdAt.IsZero() {
		return nil, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"UpdateRule requires a non-zero created_at")
	}

	isPromotion := update.promotionHook != nil

	// Read the current rule to establish the CAS baseline and drain any in-flight
	// rule writes from a previous action lock holder.
	current, lockedCtx, err := rs.readCurrentRuleLocked(ctx, isPromotion)
	if err != nil {
		return nil, err
	}

	// A write with no independent safety backing (no cert, not a promotion)
	// has no way to know whether an existing undecided proposal reflects
	// durable, quorum-verified work — silently overwriting it could discard
	// something a later coordinator needed to discover and recover from, so
	// it fails closed here. Past this guard, at least one of skipOutgoingQuorum
	// (externally-certified) or isPromotion (ordinary automatic failover) is
	// always true — see finalizeStuckProposal below.
	if !consensus.IsRuleDecided(current.GetPosition()) && !update.skipOutgoingQuorum && !isPromotion {
		return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"current rule has an undecided proposal; propagation is not yet supported")
	}

	// currentRule/currentTerm/currentSubterm reflect the position as read,
	// undecided or not: propagation below never changes a proposal's own
	// content (leader/cohort/policy/rule number), only whether it's marked
	// decided — so resolving values against the pre-finalize read here gives
	// the same answer as resolving them post-finalize would.
	currentRule := consensus.PossiblyUndecidedRule(current.GetPosition())
	currentTerm := currentRule.GetRuleNumber().GetCoordinatorTerm()
	currentSubterm := currentRule.GetRuleNumber().GetLeaderSubterm()

	// Optional explicit CAS: verify the caller's expected version matches what we read.
	if update.previousRule != nil {
		if currentTerm != update.previousRule.coordinatorTerm || currentSubterm != update.previousRule.leaderSubterm {
			return nil, errRuleConflict
		}
	}

	// Compute the next leader_subterm.
	var nextSubterm int64
	if update.termNumber > currentTerm {
		nextSubterm = 0
	} else if update.termNumber < currentTerm {
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL,
			"rule update rejected for term %d: current rule is at term %d",
			update.termNumber, currentTerm)
	} else {
		nextSubterm = currentSubterm + 1
	}

	newLeader, newCohort, newDP, incomingPWC, err := resolveNewRuleValues(currentRule, update, isPromotion)
	if err != nil {
		return nil, err
	}

	// Propagation: whenever the read position is undecided, finish deciding
	// it exactly as it already stands — same leader, cohort, and policy the
	// proposal names — before doing anything else with it. See
	// maybeFinalizeStuckProposal's doc comment for the full design rationale.
	// promoted tracks whether promotionHook already ran there, so the
	// ordinary isPromotion branch further below doesn't call it a second
	// time — pg_promote() only needs to happen once before either write.
	// The returned position isn't needed here: currentRule/currentTerm/
	// currentSubterm above already reflect it (finalize never changes a
	// proposal's own content, only whether it's marked decided).
	_, promoted, err := rs.maybeFinalizeStuckProposal(ctx, lockedCtx, current, update, incomingPWC)
	if err != nil {
		return nil, err
	}

	// Compute the GUC transition. The Both policy satisfies the old and new durability
	// requirements simultaneously and is applied before the WAL write. The Incoming
	// (new) policy is applied after the write commits.
	var transition *consensus.PolicyTransition
	if update.skipOutgoingQuorum {
		// Skip BuildPolicyTransition and apply the incoming cohort directly.
		// Used when the outgoing cohort is empty (bootstrap) or the coordinator
		// has already verified the transition is safe.
		transition = &consensus.PolicyTransition{Both: incomingPWC, Incoming: incomingPWC}
	} else {
		outgoingPWC, err := consensus.NewPolicyWithCohort(currentRule.GetCohortMembers(), currentRule.GetDurabilityPolicy())
		if err != nil {
			return nil, err
		}
		transition, err = consensus.BuildPolicyTransition(outgoingPWC, incomingPWC)
		if err != nil {
			return nil, fmt.Errorf("compute GUC transition: %w", err)
		}
	}

	// Convert values to SQL parameters.
	var newLeaderStr string
	if newLeader != nil {
		pid, err := NewReplicaID(newLeader)
		if err != nil {
			return nil, mterrors.Wrap(err, "invalid leader ID")
		}
		newLeaderStr = pid.appName
	}

	cohortPIDs, err := ToReplicaIDs(newCohort)
	if err != nil {
		return nil, mterrors.Wrap(err, "invalid cohort member ID")
	}
	newCohortParam := ReplicaIDsToAppNames(cohortPIDs)
	if newCohortParam == nil {
		newCohortParam = []string{}
	}

	var acceptedParam []string
	if len(update.acceptedMembers) > 0 {
		pids, err := ToReplicaIDs(update.acceptedMembers)
		if err != nil {
			return nil, mterrors.Wrap(err, "invalid accepted member ID")
		}
		acceptedParam = ReplicaIDsToAppNames(pids)
	}

	coordinatorIDStr := topoclient.ClusterIDString(update.coordinatorID)
	// newDP is always non-nil: UpdateRule falls back to the current rule's policy when
	// the caller omits WithDurabilityPolicy(), so these values are always present.
	dpName := newDP.PolicyName
	dpQuorumType := newDP.QuorumType.String()
	dpRequiredCount := int64(newDP.RequiredCount)

	// Apply the transition GUC before writing the rule. The transition (Both) policy
	// satisfies both old and new durability requirements simultaneously.
	// Promotion path: set GUC while still a standby, then call pg_promote().
	// Primary path: set GUC immediately before the write CTE.
	if isPromotion {
		if err := rs.syncStandby.SetPolicy(lockedCtx, transition.Both); err != nil {
			return nil, fmt.Errorf("pre-promote GUC: %w", err)
		}
		// promoted means propagation's finalize step above already ran
		// promotionHook (pg_promote only needs to happen once).
		if !promoted {
			if err := update.promotionHook(lockedCtx); err != nil {
				return nil, fmt.Errorf("promotion hook: %w", err)
			}
		}
	} else {
		if err := rs.syncStandby.SetPolicy(lockedCtx, transition.Both); err != nil {
			return nil, fmt.Errorf("pre-write GUC: %w", err)
		}
	}

	// Write the rule. This write blocks until a sync-standby WAL ack arrives.
	// For promotions the ack only arrives after the full SetPrimary round-trip
	// (Recruit clears all replication; standbys reconnect only after SetPrimary,
	// including optional pg_rewind). For primary-side cohort changes standbys are
	// already streaming and the ack is nearly immediate. RuleWriteTimeout covers
	// both cases.
	//
	// Propose: write the proposal, not the decision. Writing the proposal first
	// means a crash or a context timeout between this commit and the finalize
	// step below leaves a durably observable trace (Position.Proposal, and a
	// decided=false rule_history row) instead of the change being silently
	// lost or a fresh coordinator having no record of it to discover and
	// recover from.
	// writeRuleProposal caches the resulting position itself, so its return
	// value isn't needed here.
	proposeEvent := eventlog.ConsensusRulePropose{
		Rule: consensus.FormatRuleNumber(&clustermetadatapb.RuleNumber{
			CoordinatorTerm: update.termNumber,
			LeaderSubterm:   nextSubterm,
		}),
	}
	eventlog.Emit(ctx, rs.logger, eventlog.Started, proposeEvent)
	_, writeErr := rs.writeRuleProposal(ctx, ruleProposalWriteParams{
		casTerm:          currentTerm,
		casSubterm:       currentSubterm,
		newTerm:          update.termNumber,
		newSubterm:       nextSubterm,
		newLeaderStr:     newLeaderStr,
		newCohort:        newCohortParam,
		dpName:           dpName,
		dpQuorumType:     dpQuorumType,
		dpRequiredCount:  dpRequiredCount,
		createdAt:        update.createdAt,
		eventType:        update.eventType,
		walPosition:      update.walPosition,
		operation:        update.operation,
		reason:           update.reason,
		acceptedMembers:  acceptedParam,
		coordinatorIDStr: coordinatorIDStr,
		isPromotion:      isPromotion,
	})
	if writeErr != nil {
		eventlog.Emit(ctx, rs.logger, eventlog.Failed, proposeEvent, "error", writeErr)
		return nil, writeErr
	}
	eventlog.Emit(ctx, rs.logger, eventlog.Success, proposeEvent)

	// Finalize: promote the just-written proposal to decision.
	//
	// TODO: apply transition.Incoming before this finalize, not after. Once the proposal is
	// durable under the combined policy, the decision only needs the incoming cohort's acks;
	// an outgoing member that holds just the proposal makes multiorch push it forward and find
	// the decided rule on the incoming side. That would also let freshenQuorumProof wait on
	// the incoming cohort alone. Needs a safety review of how recruit and
	// propagation treat an undecided proposal on the outgoing cohort.
	pos, err := rs.decideProposalOnceDurable(ctx, update.termNumber, nextSubterm, coordinatorIDStr, update.createdAt,
		transition.Both)
	if err != nil {
		return nil, err
	}

	// Apply the incoming (new) GUC after the write commits.
	if err := rs.syncStandby.SetPolicy(lockedCtx, transition.Incoming); err != nil {
		return nil, fmt.Errorf("post-write GUC: %w", err)
	}

	return pos, nil
}

// decideProposalOnceDurable waits until the proposal is durable (awaitProposalFlushed),
// then promotes the current_rule row's proposal_* columns to decision_*, clears
// proposal_*, and flips the matching rule_history row (keyed by
// expectedTerm/expectedSubterm) from decided=false to decided=true. It is
// the finalize step of every rule write: UpdateRule calls it immediately
// after writing the matching proposal in the propose step, passing
// coordinatorIDStr/createdAt as that same propose write's own fields.
// decideAsProposed also calls it, for a stuck proposal: there createdAt is the
// proposal's own, and coordinatorIDStr names whoever is now finishing it.
//
// policy is the one the proposal's WAL must satisfy. The proposal is not decided unless
// the standbys are seen to hold that WAL (awaitProposalFlushed).
//
// The CAS key is the proposal itself (expectedTerm/expectedSubterm), not the
// prior decision: by the time this is called the proposal is the source of
// truth for what's being decided, and matching it also guards against a
// concurrent writer having raced in since the proposal was written.
func (rs *ruleStore) decideProposalOnceDurable(
	ctx context.Context,
	expectedTerm, expectedSubterm int64,
	coordinatorIDStr string,
	createdAt time.Time,
	policy consensus.PolicyWithCohort,
) (*clustermetadatapb.PoolerPosition, error) {
	proof, err := rs.awaitProposalFlushed(ctx, policy, ruleNumber{expectedTerm, expectedSubterm})
	if err != nil {
		return nil, fmt.Errorf("rule %d.%d stays undecided: %w", expectedTerm, expectedSubterm, err)
	}
	// By now a quorum holds the proposal, so it can no longer be lost, only decided. Tell
	// the hook first, so anything that observes the decision also sees this proof.
	proof = rs.freshenQuorumProof(ctx, proof, policy)
	if rs.onProposalAcked != nil {
		rs.onProposalAcked(ctx, proof.lsn, proof.readAt)
	}

	execCtx, cancel := context.WithTimeout(ctx, timeouts.RuleWriteTimeout)
	defer cancel()

	result, err := rs.queryService.QueryAdminArgs(execCtx, `
		WITH
		  params AS (
		    SELECT $1::bytea       AS shard_id,
		           $2::bigint      AS expected_term,
		           $3::bigint      AS expected_subterm,
		           $4::text        AS new_coordinator_id,
		           $5::timestamptz AS created_at
		  ),
		  locked AS (
		    -- NOWAIT returns an error immediately if another transaction holds the row lock
		    -- rather than blocking; callers that see an error should retry.
		    -- CAS: only proceed if the pending proposal is exactly the one we expect.
		    SELECT current_rule.shard_id
		    FROM multigres.current_rule, params
		    WHERE current_rule.shard_id     = params.shard_id
		      AND proposal_coordinator_term = params.expected_term
		      AND proposal_leader_subterm   = params.expected_subterm
		    FOR UPDATE NOWAIT
		  ),
		  updated AS (
		    UPDATE multigres.current_rule
		    SET decision_coordinator_term        = proposal_coordinator_term,
		        decision_leader_subterm          = proposal_leader_subterm,
		        leader_id                        = proposal_leader_id,
		        coordinator_id                   = params.new_coordinator_id,
		        cohort_members                   = proposal_cohort_members,
		        durability_policy_name           = proposal_durability_policy_name,
		        durability_quorum_type           = proposal_durability_quorum_type,
		        durability_required_count        = proposal_durability_required_count,
		        created_at                       = params.created_at,
		        proposal_coordinator_term          = NULL,
		        proposal_leader_subterm            = NULL,
		        proposal_leader_id                 = NULL,
		        proposal_cohort_members            = NULL,
		        proposal_durability_policy_name    = NULL,
		        proposal_durability_quorum_type    = NULL,
		        proposal_durability_required_count = NULL,
		        proposal_created_at                = NULL
		    FROM locked, params
		    WHERE current_rule.shard_id = params.shard_id
		    RETURNING decision_coordinator_term, decision_leader_subterm, leader_id, coordinator_id, cohort_members,
		              durability_policy_name, durability_quorum_type, durability_required_count,
		              params.created_at
		  ),
		  history_updated AS (
		    UPDATE multigres.rule_history
		    SET decided = true
		    FROM params
		    WHERE rule_history.coordinator_term = params.expected_term
		      AND rule_history.leader_subterm   = params.expected_subterm
		    RETURNING coordinator_term
		  )
		-- Cross-joining history_updated ensures a missing history row (a bug) also
		-- returns zero rows here, causing the caller to surface an error rather than
		-- silently succeeding.
		SELECT updated.decision_coordinator_term, updated.decision_leader_subterm,
		       updated.leader_id, updated.coordinator_id, updated.cohort_members,
		       updated.durability_policy_name, updated.durability_quorum_type,
		       updated.durability_required_count,
		       updated.created_at,
		       CASE
		         WHEN pg_is_in_recovery()
		           THEN COALESCE(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn(), '0/0'::pg_lsn)
		         ELSE pg_current_wal_lsn()
		       END::text AS current_lsn
		FROM updated, history_updated`,
		[]byte("0"), // shard_id
		expectedTerm,
		expectedSubterm,
		coordinatorIDStr,
		createdAt,
	)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to promote rule proposal to decision")
	}

	// Zero rows means either the CAS check failed (the expected proposal is no
	// longer there — a concurrent writer raced in) or the shard row is missing
	// (should never happen after initialisation).
	if len(result.StructuredRows()) == 0 {
		return nil, errRuleConflict
	}

	var decision unvalidatedRuleRow
	var coordinatorIDStrResult string
	var lsn string
	if err := executor.ScanSingleRow(result,
		&decision.coordinatorTerm,
		&decision.leaderSubterm,
		&decision.leaderIDStr,
		&coordinatorIDStrResult,
		&decision.cohortNames,
		&decision.durabilityPolicyName,
		&decision.durabilityQuorumType,
		&decision.durabilityRequiredCount,
		&decision.createdAt,
		&lsn,
	); err != nil {
		return nil, mterrors.Wrap(err, "failed to scan written rule position")
	}

	// Marking a decision always clears the proposal it came from.
	pos, err := buildPoolerPosition(decision, coordinatorIDStrResult, unvalidatedRuleRow{}, lsn)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to parse written rule position")
	}
	rs.cacheRuleObservation(pos)
	return pos, nil
}

// awaitProposalFlushed returns once enough standbys to satisfy policy have flushed the
// proposal this primary has committed. What it saw is also a quorum proof.
//
// It waits because the position it asks for can also be past other sessions' newer WAL.
// When the commit really was acknowledged, the wait lasts about as long as one more
// acknowledgement.
//
// TODO: also notice the warning PostgreSQL sends when a COMMIT's wait for the standbys was
// cancelled. It arrives after the command tag, and the client's QueryArgs drops it there.
func (rs *ruleStore) awaitProposalFlushed(ctx context.Context, policy consensus.PolicyWithCohort, proposal ruleNumber) (quorumProof, error) {
	ctx, cancel := context.WithTimeout(ctx, rs.proposalFlushTimeout)
	defer cancel()
	past, err := rs.positionPastProposal(ctx, proposal)
	if err != nil {
		return quorumProof{}, err
	}
	return past, rs.awaitFlushed(ctx, policy, past.lsn)
}

// awaitFlushed returns nil once enough standbys to satisfy policy have flushed lsn, or, when
// ctx ends, what they still lacked.
func (rs *ruleStore) awaitFlushed(ctx context.Context, policy consensus.PolicyWithCohort, lsn pgutil.LSN) error {
	var shortfall error // what the standbys last lacked
	for {
		err := rs.syncStandby.CheckFlushed(ctx, policy, lsn)
		switch {
		case err == nil:
			return nil
		case mterrors.Code(err) == mtrpcpb.Code_FAILED_PRECONDITION:
			shortfall = err
		case shortfall != nil && ctx.Err() != nil:
			return shortfall // time ran out during the query; say why it was waiting
		default:
			// Not retried, even if only the query's own limit ran out: a local query that slow
			// means postgres is in trouble, and the monitor can finish the rule later.
			return err
		}
		select {
		case <-ctx.Done():
			return shortfall
		case <-time.After(proposalFlushCheckInterval):
		}
	}
}

// positionPastProposal returns a flushed WAL position past the proposal's own WAL. The
// caller has seen the proposal's commit return or read the proposal back, so the primary's
// flushed position is past it.
//
// Later calls for the same proposal return the same position, so that lagging standbys can
// reach it. If this server was rewound and its WAL now ends earlier, that end replaces it.
func (rs *ruleStore) positionPastProposal(ctx context.Context, proposal ruleNumber) (quorumProof, error) {
	flushed, err := rs.flushedPosition(ctx)
	if err != nil {
		return quorumProof{}, err
	}
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if past := rs.pastProposal; past == nil || past.proposal != proposal || flushed.lsn < past.position.lsn {
		rs.pastProposal = &proposalPosition{proposal: proposal, position: flushed}
	}
	return rs.pastProposal.position, nil
}

// flushedPosition reads how far this server has flushed its WAL. It is a quorum proof only
// once enough standbys are seen to have flushed that far too.
func (rs *ruleStore) flushedPosition(ctx context.Context) (quorumProof, error) {
	ctx, cancel := context.WithTimeout(ctx, timeouts.RuleReadTimeout)
	defer cancel()
	readAt := time.Now()
	result, err := rs.queryService.QueryAdmin(ctx, "SELECT pg_current_wal_flush_lsn()::text")
	if err != nil {
		return quorumProof{}, mterrors.Wrap(err, "failed to read the flushed WAL position")
	}
	var raw string
	if err := executor.ScanSingleRow(result, &raw); err != nil {
		return quorumProof{}, mterrors.Wrap(err, "failed to read the flushed WAL position")
	}
	lsn, err := pgutil.ParseLSN(raw)
	if err != nil {
		return quorumProof{}, mterrors.Wrap(err, "failed to parse the flushed WAL position")
	}
	return quorumProof{lsn: lsn, readAt: readAt}, nil
}

// forgetPositionPastProposal drops the remembered position. A position from before a proposal
// is written can't be past it, even if its rule number was used before.
func (rs *ruleStore) forgetPositionPastProposal() {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.pastProposal = nil
}

// freshenQuorumProof returns proof, or, if it is old enough that the decided rule would
// start out looking stalled, a newer one. A proof is old if the proposal was stuck for a
// while, because its position is read once and kept (positionPastProposal). Best effort: if
// the standbys lag too much to reach a newer position in time, the older proof stands.
//
// It reads rather than writes. A write that times out waiting for standbys would keep the
// row lock that the decision needs.
func (rs *ruleStore) freshenQuorumProof(ctx context.Context, proof quorumProof, policy consensus.PolicyWithCohort) quorumProof {
	if time.Since(proof.readAt) < rs.proofRefreshAfter {
		return proof
	}
	refreshCtx, cancel := context.WithTimeout(ctx, rs.proofRefreshTimeout)
	defer cancel()
	newer, err := rs.flushedPosition(refreshCtx)
	if err == nil {
		err = rs.awaitFlushed(refreshCtx, policy, newer.lsn)
	}
	if err != nil {
		rs.logger.WarnContext(ctx, "could not refresh the quorum proof before deciding the rule; using the older one", "error", err)
		return proof
	}
	return newer
}

// quorumProof says that a quorum holds all WAL up to lsn, which covers everything this
// server had flushed by readAt. The quorum may have flushed it earlier and stalled since,
// but then the decision's own commit won't return.
type quorumProof struct {
	lsn    pgutil.LSN
	readAt time.Time // just before lsn was read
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
