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
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
	"github.com/multigres/multigres/go/tools/pgutil"
	"github.com/multigres/multigres/go/tools/retry"
)

// Broadcaster pushes an immediate health snapshot to subscribers. It is
// satisfied by the manager's health streamer. ConsensusManager calls it after a
// change the coordinator should see without waiting for the next heartbeat
// (e.g. a resignation or cohort-eligibility flip).
type Broadcaster interface {
	Broadcast()
}

// ConsensusManager owns the pooler's consensus state. It composes the two
// lower-level pieces in this package:
//
//   - promises: the durable term revocation (ConsensusPromises), persisted to
//     disk via pessimistic save-then-update.
//   - rules: the rule store (RuleStorer), which observes and writes the
//     current_rule row replicated through postgres WAL.
//
// and holds the in-memory, observational consensus state that is not durable:
// the recorded replication primary (what a coordinator last told this pooler
// via SetPrimary/Promote) and the time that leader was first observed. These
// live here rather than in ConsensusPromises, whose name promises durability.
//
// The promises/rules fields are unexported and reached through Promises()/Rules();
// callers build a manager with NewConsensusManager. Tests construct it the same
// way (via the manager package's test builder), so neither the fields nor a
// setter need to be exported.
//
// Concurrency — each field documents its own access rule; in summary:
//
//   - promises, rules: set once at construction, immutable thereafter. Each has
//     its own internal synchronization (ConsensusPromises wraps a disk lock;
//     RuleStorer guards its cache), so callers just use the returned value.
//   - replicationPrimary, leaderObservedAt: guarded by mu. mu is deliberately
//     NOT shared with ConsensusPromises's lock: that lock wraps disk writes, and
//     GetReplicationPrimary is read on nearly every monitor tick — sharing would
//     serialize the latency-sensitive monitor loop behind term persistence.
//   - resignedLeaderAtTerm, cohortEligibility: atomics, NOT under mu. Production
//     writes go through the manager under the action lock (so writers are
//     serialized there); the lock-free readers (Status/health snapshot, monitor
//     decision phase) load them without any lock. The atomic makes those reads
//     safe; the action lock orders the writers. They are independent scalars and
//     never need to be read consistently with each other or with mu's fields.
//
// The mutating methods assert the action lock is held (writes are serialized by
// it), with one exception documented on MarkSelfRewindReady.
// SetResignedLeaderAtTerm and SetCohortEligibility push an immediate health
// broadcast through the injected Broadcaster on a real change (the coordinator
// must see those promptly); nothing holds mu or any lock across that broadcast.
type ConsensusManager struct {
	// id is this pooler's identity, stamped into the ConsensusStatus this manager
	// builds. Immutable after construction.
	id *clustermetadatapb.ID
	// promises and rules are immutable after construction (see Concurrency above).
	promises *ConsensusPromises
	rules    RuleStorer
	// staticLeader makes this pooler its shard's leader without consensus, for a
	// shard served by a single pooler (Minigres). Immutable after construction;
	// see CachedConsensusStatus, StartsAsPrimary, RewindReadyPending,
	// LeaderInRecoveryAction and ResignGuard for the behavior it changes.
	staticLeader bool
	// broadcaster pushes an immediate health snapshot after a change the
	// coordinator should see promptly. Immutable after construction; may be nil
	// (then broadcasts are skipped — used by unit tests with no health stream).
	broadcaster Broadcaster

	// mu guards replicationPrimary and leaderObservedAt only.
	mu sync.Mutex
	// replicationPrimary is held in memory only (see the ReplicationPrimary proto
	// comment). Populated by RPCs that inform this pooler about the cluster state
	// (SetPrimary today; Promote via the same RecordTermPrimary entry point).
	// Restarts reset it to nil; coordinators re-inform the pooler. Guarded by mu.
	replicationPrimary *clustermetadatapb.ReplicationPrimary
	// leaderObservedAt is when RecordTermPrimary last saw the leader ID change (a
	// new primary was recorded). Zero until the first leader is recorded. Used to
	// measure how long a diverged follower's pg_rewind waited for that leader to
	// become rewind-ready: the delay is (rewind start) - leaderObservedAt, which
	// is ~0 when the same SetPrimary that learned the new leader could also rewind.
	// Guarded by mu.
	leaderObservedAt time.Time
	// rewindWaitEmittedFor is the leaderObservedAt value the rewind-wait metric
	// was last emitted for, so a rewind that fails and is re-attempted against the
	// same leader is counted once. Touched only on the restart-as-standby path
	// under the action lock; guarded by mu for safe publication alongside
	// leaderObservedAt.
	rewindWaitEmittedFor time.Time

	// resignedLeaderAtTerm is the consensus term at which this node voluntarily
	// resigned as primary (via emergency-demote or graceful shutdown), or 0 if it
	// has not resigned. A non-zero value tells the coordinator to trigger an
	// immediate election. Cleared when this node is elected primary again. Atomic;
	// production writes are serialized by the action lock (see Concurrency above).
	resignedLeaderAtTerm atomic.Int64
	// cohortEligibility is this node's self-reported willingness to be a member of
	// the consensus cohort, holding a clustermetadatapb.CohortEligibilitySignal.
	// Atomic; production writes are serialized by the action lock.
	cohortEligibility atomic.Int32
	// suspectedDivergence marks that this node's WAL may have diverged from the
	// cluster's chosen history, so the next restart-as-standby should run
	// pg_rewind to drop potential phantom / non-durable WAL. Set when consensus
	// ends this node's term (failover) or a replica can't replicate despite
	// connecting. Atomic; production writes happen on action-lock paths, and the
	// lock-free health-status reader loads it.
	suspectedDivergence atomic.Bool

	// rewindBackoff and rewindReadyAt rate-limit the monitor-driven divergence
	// rewinds (RecordRewindAttempt/RewindBackoffElapsed) so a node that keeps
	// failing to come up as a standby doesn't thrash disruptive restarts.
	// rewindBackoff is lazily created. Guarded by mu.
	rewindBackoff *retry.ExponentialBackoff
	rewindReadyAt time.Time
}

// Deps are the lower-level dependencies a production ConsensusManager builds its
// components from. ID is this pooler's identity (used to root the durable promise
// store and the sync-standby manager). LoadPromises asks the constructor to load
// the persisted term from disk (the consensus-enabled path). Broadcaster — the
// manager's health streamer — may be nil, in which case broadcasts are skipped.
type Deps struct {
	Logger       *slog.Logger
	QueryService executor.InternalQueryService
	PoolerDir    string
	ID           *clustermetadatapb.ID
	Broadcaster  Broadcaster
	LoadPromises bool
	// StaticLeader makes this pooler its shard's leader without consensus (see
	// ConsensusManager.staticLeader).
	StaticLeader bool
	// OnProposalAcked, if set, is called before a quorum-acked rule proposal is
	// finalized as a decision, with the acked write's LSN and when it started. See
	// ruleStore.onProposalAcked.
	OnProposalAcked func(ctx context.Context, lsn pgutil.LSN, startedAt time.Time)
}

// NewConsensusManager builds a ConsensusManager and the components it owns — the
// durable promise store and the rule store (with its sync-standby manager) — from
// deps, so the consensus package owns its own wiring. When deps.LoadPromises is
// set it loads the persisted term from disk, returning an error on a read/parse
// failure. Tests that need to inject fakes use NewManagerForTesting.
func NewConsensusManager(deps Deps) (*ConsensusManager, error) {
	promises := NewConsensusPromises(deps.PoolerDir, deps.ID)
	if deps.LoadPromises {
		if _, err := promises.Load(); err != nil {
			return nil, fmt.Errorf("failed to load consensus state from disk: %w", err)
		}
	}
	rules := NewRuleStore(deps.Logger, deps.QueryService, NewSyncStandbyManager(deps.Logger, deps.QueryService, deps.ID))
	rules.onProposalAcked = deps.OnProposalAcked
	cm := newConsensusManager(deps.ID, promises, rules, deps.Broadcaster)
	cm.staticLeader = deps.StaticLeader
	return cm, nil
}

// newConsensusManager wires a ConsensusManager over already-constructed
// components. Shared by NewConsensusManager (production) and NewManagerForTesting
// (tests, which inject fakes). broadcaster may be nil, in which case broadcasts
// are skipped.
func newConsensusManager(id *clustermetadatapb.ID, promises *ConsensusPromises, rules RuleStorer, broadcaster Broadcaster) *ConsensusManager {
	cm := &ConsensusManager{id: id, promises: promises, rules: rules, broadcaster: broadcaster}
	// Default to ELIGIBLE — a fresh node is willing to join the cohort. (The
	// atomic's zero value is the proto's UNSPECIFIED, so set it explicitly.)
	cm.cohortEligibility.Store(int32(clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_ELIGIBLE))
	return cm
}

// broadcast pushes an immediate health snapshot, if a broadcaster is wired.
// Never call while holding cm.mu: the snapshot build reads mu-guarded fields.
func (cm *ConsensusManager) broadcast() {
	if cm.broadcaster != nil {
		cm.broadcaster.Broadcast()
	}
}

// Promises returns the durable term-revocation store.
func (cm *ConsensusManager) Promises() *ConsensusPromises { return cm.promises }

// Rules returns the rule store.
func (cm *ConsensusManager) Rules() RuleStorer { return cm.rules }

// CheckDurable returns nil if this primary's WAL up to lsn is durable: enough of its
// standbys are seen holding it. Callers need not know the current rule or its policy.
// It asks once and does not wait. It uses only the local postgres, and needs no lock.
//
// Once it has returned nil for an lsn, every later leader has that WAL too, unless an
// operator certifies a recovery that loses it.
//
// It fails with UNAVAILABLE if the WAL is not known to be durable yet, so ask again. It
// fails with FAILED_PRECONDITION if this pooler is not its shard's active leader, so ask
// the leader instead.
//
// lsn must have been read since this pooler last became primary. A quorum can hold older
// WAL without the rule that made this pooler leader, and a later leader could then be
// chosen without that WAL. The leader's own rule changes since then do not matter.
func (cm *ConsensusManager) CheckDurable(ctx context.Context, lsn pgutil.LSN) error {
	if cm.staticLeader {
		return nil // it has no standbys to wait for
	}
	// The promise may be changing. Reading it without the lock is fine: WAL that a quorum
	// holds stays durable after this pooler is replaced.
	status, err := cm.InconsistentConsensusStatus(ctx)
	if err != nil {
		return mterrors.WithCode(mterrors.Wrap(err, "failed to read the current rule"), mtrpcpb.Code_UNAVAILABLE)
	}
	transition := consensus.NewRuleTransition(status.GetCurrentPosition().GetPosition())
	if !consensus.IsActiveLeader(status) {
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "this pooler is not the active leader under its rule %s", transition)
	}
	// It is taking over from itself: its earlier rule is decided, but its new term's is not. Until
	// that one is, a later leader can still lack WAL that a quorum holds.
	if transition.Decision().GetRuleNumber().GetCoordinatorTerm() != transition.PossiblyUndecidedRule().GetRuleNumber().GetCoordinatorTerm() {
		return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "this pooler's new term is not established yet: rule %s", transition)
	}
	policy, err := transition.WritePolicy()
	if err != nil {
		return mterrors.WithCode(mterrors.Wrap(err, "cannot tell which durability policy applies"), mtrpcpb.Code_UNAVAILABLE)
	}
	if err := cm.rules.CheckFlushed(ctx, policy, lsn); err != nil {
		return mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}
	return nil
}

// ConsensusStatus builds a ConsensusStatus snapshot using a consistent disk read
// of the term and a fresh postgres read of the current rule position. The caller
// must hold the action lock (GetRevocation asserts it). Returns an error if
// postgres is unreachable, since a partial status (term without position) could
// mislead callers about this pooler's rule position.
func (cm *ConsensusManager) ConsensusStatus(ctx context.Context) (*clustermetadatapb.ConsensusStatus, error) {
	revocation, err := cm.promises.GetRevocation(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read consensus term: %w", err)
	}
	pos, err := cm.rules.ObservePosition(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read current rule position: %w", err)
	}
	return cm.buildStatus(revocation, pos), nil
}

// CachedConsensusStatus builds a ConsensusStatus from the in-memory term cache and
// the rule store's cached position; it never queries postgres or disk. The action
// lock must be held by the caller (it prevents concurrent term updates). Returns
// nil if no position has been cached yet.
//
// For a static leader (see staticLeader) it instead returns a fixed status
// naming this pooler leader, regardless of the rule store: there is no
// coordinator to write a rule, and every caller of this method (routing-role
// derivation, the postgres monitor, the consensus RPCs) must agree that this
// pooler is the leader. InconsistentConsensusStatus does the same.
func (cm *ConsensusManager) CachedConsensusStatus() *clustermetadatapb.ConsensusStatus {
	if cm.staticLeader {
		return staticLeaderStatus(cm.id)
	}
	pos := cm.rules.CachedPosition()
	if pos == nil {
		return nil
	}
	return cm.buildStatus(cm.promises.GetInconsistentRevocation(), pos)
}

// StartsAsPrimary reports whether postgres should be started as a primary
// rather than a standby. True only for a static leader, which has no
// consensus to promote it.
func (cm *ConsensusManager) StartsAsPrimary() bool {
	return cm.staticLeader
}

// LeaderRecoveryAction is what a pooler should do when its role is leader but
// postgres is not out of recovery — a non-functioning primary.
type LeaderRecoveryAction int

const (
	// LeaderRecoveryActionNone means no action: either postgres's mode could
	// not be read this tick (static leader), or this node has already
	// broadcast its resignation and is waiting for a coordinator (default).
	LeaderRecoveryActionNone LeaderRecoveryAction = iota
	// LeaderRecoveryActionResign means the caller should signal resignation so
	// a coordinator re-elects.
	LeaderRecoveryActionResign
	// LeaderRecoveryActionSelfPromote means the caller should promote postgres
	// itself: there is no coordinator to ask (static leader).
	LeaderRecoveryActionSelfPromote
)

// LeaderInRecoveryAction decides what to do about a leader (mode) that is not
// out of recovery.
//
// Default: diagnosis is a non-functioning primary. We could either re-promote
// or resign leadership. For now we resign by broadcasting to multiorch that we
// are not able to fulfill the leadership role at this term, at which point it
// may choose to re-promote.
//
// TODO(leader-led-leader-changes): promote here instead of resigning (reuse
// Promote's promoteStandbyToPrimary), and disambiguate resign (we lost our
// postgres) from promote (newly elected). Embedding the leader host/port in
// the WAL rule would also let replicas reconcile without waiting for
// SetPrimary.
//
// Static leader: there is no coordinator to resign to or be re-promoted by, so
// the caller self-promotes — but only on an observed standby (mode ==
// pgmode.InRecovery); an unknown mode means the mode could not be read this
// tick.
func (cm *ConsensusManager) LeaderInRecoveryAction(mode pgmode.Mode) LeaderRecoveryAction {
	if cm.staticLeader {
		if mode == pgmode.InRecovery {
			return LeaderRecoveryActionSelfPromote
		}
		return LeaderRecoveryActionNone
	}
	if cm.ResignedLeaderAtTerm() == 0 {
		return LeaderRecoveryActionResign
	}
	return LeaderRecoveryActionNone
}

// ResignGuard returns an error if ResignLeadership must be refused outright,
// before any of its RPC-level work (draining, restart) begins. A static leader
// has no other pooler to hand writes to, and would promote itself straight
// back, so resigning would only cause an outage.
func (cm *ConsensusManager) ResignGuard() error {
	if cm.staticLeader {
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			"cannot resign leadership: this pooler is a static leader, and there is no other pooler to switch to")
	}
	return nil
}

// staticLeaderStatus returns a consensus status in which the pooler with the
// given ID is the active leader: a decided rule names it as leader and sole
// cohort member, with no pending proposal and no term revocation. The rule
// number only breaks ties between poolers claiming PRIMARY, which cannot
// happen with a single pooler, so a fixed value is enough.
func staticLeaderStatus(id *clustermetadatapb.ID) *clustermetadatapb.ConsensusStatus {
	return &clustermetadatapb.ConsensusStatus{
		Id: id,
		CurrentPosition: &clustermetadatapb.PoolerPosition{
			Position: &clustermetadatapb.RulePosition{
				Decision: &clustermetadatapb.ShardRule{
					RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
					LeaderId:      id,
					CohortMembers: []*clustermetadatapb.ID{id},
				},
			},
		},
	}
}

// InconsistentConsensusStatus builds a ConsensusStatus from a fresh postgres
// position read without holding the action lock; it may observe partially-updated
// state during a concurrent Recruit, so it is suitable for observability only.
// Returns an error if postgres is unreachable.
//
// For a static leader it returns the same fixed rule as CachedConsensusStatus,
// with the LSN from the fresh read: the rule store still holds only the
// bootstrap rule (term 0, no leader), since no coordinator writes one, and
// reporting that would show no leader while this pooler serves writes.
func (cm *ConsensusManager) InconsistentConsensusStatus(ctx context.Context) (*clustermetadatapb.ConsensusStatus, error) {
	pos, err := cm.rules.ObservePosition(ctx)
	if err != nil {
		return nil, err
	}
	if cm.staticLeader {
		status := staticLeaderStatus(cm.id)
		status.CurrentPosition.Lsn = pos.GetLsn()
		return status, nil
	}
	return cm.buildStatus(cm.promises.GetInconsistentRevocation(), pos), nil
}

// buildStatus assembles a ConsensusStatus from a pre-resolved revocation and
// position plus the recorded replication primary. Any input may be nil; the
// corresponding field is left unset. Never performs I/O.
//
// The published ReplicationPrimary reflects best knowledge from any source: the
// rule is the max of the observed position's rule and the rule from the most
// recent SetPrimary/Promote RPC, and the primary is the contact info from that
// RPC (ObservePosition cannot carry it).
func (cm *ConsensusManager) buildStatus(revocation *clustermetadatapb.TermRevocation, pos *clustermetadatapb.PoolerPosition) *clustermetadatapb.ConsensusStatus {
	status := &clustermetadatapb.ConsensusStatus{Id: cm.id}
	if revocation != nil {
		status.TermRevocation = revocation
	}
	if pos != nil {
		status.CurrentPosition = pos
	}
	if highest := statusReplicationPrimary(pos, cm.GetReplicationPrimary()); highest != nil {
		status.ReplicationPrimary = highest
	}
	if floor := cm.recruitPositionFloorIfOutstanding(pos); floor != nil {
		status.RecruitBlockedUntil = floor
	}
	return status
}

// statusReplicationPrimary returns the ReplicationPrimary to publish given the most
// recent observed position and the most recent rule+primary heard via RPC.
func statusReplicationPrimary(pos *clustermetadatapb.PoolerPosition, replicationPrimary *clustermetadatapb.ReplicationPrimary) *clustermetadatapb.ReplicationPrimary {
	// ruleStorePosition is read fresh from the rule store (the current_rule row
	// in postgres, replicated through WAL). highestKnownPosition is the
	// position last recorded via a SetPrimary/Promote RPC (possibly still
	// undecided if that promotion is still in flight), which can lead the
	// rule store before the write has been observed locally.
	ruleStorePosition := pos.GetPosition()
	highestKnownPosition := replicationPrimary.GetPosition()
	rpcPrimary := replicationPrimary.GetPrimary()
	if consensus.PossiblyUndecidedRule(ruleStorePosition) == nil && consensus.PossiblyUndecidedRule(highestKnownPosition) == nil && rpcPrimary == nil {
		return nil
	}
	// Whichever position wins is republished whole (decision and proposal
	// together), not flattened to a single merged rule.
	position := ruleStorePosition
	if consensus.CompareAuthority(highestKnownPosition, ruleStorePosition) >= 0 {
		// RPC-delivered position leads or ties the rule store — use it.
		position = highestKnownPosition
	}

	// rewind_ready is valid for the entire coordinator term. Cohort-membership
	// changes and other same-term rule advances do not start a new Postgres
	// timeline, so the leader's self-reported checkpoint readiness remains
	// accurate. Only a new coordinator term (a new promotion or a different
	// leader) invalidates it — that happens via RecordTermPrimary, which
	// resets the flag to false when it installs a fresh ReplicationPrimary.
	// On a follower, rewind_ready is the value last relayed via SetPrimary
	// about the leader; republishing it is harmless since the leader's own
	// status is what orch reads as the authority.
	rewindReady := false
	highestRule := consensus.PossiblyUndecidedRule(highestKnownPosition)
	ruleStoreRule := consensus.PossiblyUndecidedRule(ruleStorePosition)
	if highestRule != nil && highestRule.GetRuleNumber().GetCoordinatorTerm() > 0 &&
		(ruleStoreRule == nil || highestRule.GetRuleNumber().GetCoordinatorTerm() >= ruleStoreRule.GetRuleNumber().GetCoordinatorTerm()) {
		rewindReady = replicationPrimary.GetRewindReady()
	}
	return &clustermetadatapb.ReplicationPrimary{
		Position:    position,
		Primary:     rpcPrimary,
		RewindReady: rewindReady,
	}
}

// LeadershipStatus returns the LeadershipStatus for this node. Non-nil only when
// the node has resigned leadership (after a Recruit-driven emergency demotion or
// graceful shutdown of a leader). Nil means it has not recently held or resigned
// from primary leadership.
func (cm *ConsensusManager) LeadershipStatus() *clustermetadatapb.LeadershipStatus {
	resignedTerm := cm.ResignedLeaderAtTerm()
	if resignedTerm == 0 {
		return nil
	}
	return &clustermetadatapb.LeadershipStatus{
		LeaderTerm: resignedTerm,
		Signal:     clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION,
	}
}

// RecordTermPrimary folds a newly observed ReplicationPrimary into the
// highest-known one via consensus.MergeReplicationPrimary — the same helper
// orch's health-stream cache uses, so the two can't drift on what counts as
// an advance. A nil argument (or nil rule) is a no-op.
//
// Safe to call on no-op SetPrimary paths so the recorded values reflect
// everything the pooler has been told, regardless of whether postgres-side
// changes were applied.
func (cm *ConsensusManager) RecordTermPrimary(ctx context.Context, rp *clustermetadatapb.ReplicationPrimary) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return err
	}
	cm.mu.Lock()
	defer cm.mu.Unlock()

	next, changed := consensus.MergeReplicationPrimary(cm.replicationPrimary, rp)
	if !changed {
		return nil
	}
	// Stamp the time the leader identity changed, so a subsequent rewind toward
	// this leader can report how long it waited for the leader to become
	// rewind-ready (~0 when this same call already advances to a rewind-ready
	// leader).
	if !proto.Equal(cm.replicationPrimary.GetPrimary().GetId(), next.GetPrimary().GetId()) {
		cm.leaderObservedAt = time.Now()
	}
	cm.replicationPrimary = next
	return nil
}

// LeaderObservedAt returns when RecordTermPrimary last recorded a change of leader
// identity, or the zero time if no leader has been recorded yet.
func (cm *ConsensusManager) LeaderObservedAt() time.Time {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.leaderObservedAt
}

// GetReplicationPrimary returns a copy of the primary + rule this pooler has
// been told to use, or nil if it has never been informed. The returned message
// is the same one exposed in ConsensusStatus.
func (cm *ConsensusManager) GetReplicationPrimary() *clustermetadatapb.ReplicationPrimary {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.replicationPrimary == nil {
		return nil
	}
	return proto.Clone(cm.replicationPrimary).(*clustermetadatapb.ReplicationPrimary)
}

// RewindReadyPending reports whether the recorded ReplicationPrimary has not
// yet been marked rewind-ready, so the postgres monitor should try
// MarkSelfRewindReady. Always false for a static leader: it has no followers to
// rewind from it, and with no coordinator there is no ReplicationPrimary to
// mark, so MarkSelfRewindReady could never succeed and the monitor would retry
// it on every tick.
func (cm *ConsensusManager) RewindReadyPending() bool {
	if cm.staticLeader {
		return false
	}
	return !cm.GetReplicationPrimary().GetRewindReady()
}

// MarkSelfRewindReady records that this pooler is safe to pg_rewind from: it has
// checkpointed onto its current timeline. The postgres monitor calls this once it
// observes the condition (and the async post-promotion checkpoint can flip it as
// soon as it completes). It is one-way: the flag auto-clears whenever
// RecordTermPrimary installs a fresh ReplicationPrimary — a new coordinator term,
// or a SetPrimary naming a different leader (resignation / restart-as-replica) —
// since the new record defaults rewind_ready to false. Returns true if the value
// changed, so callers can broadcast the new health promptly.
//
// selfID and expectedCoordinatorTerm guard against marking the wrong record:
// only the pooler the record names as primary may declare itself rewind-ready,
// and only at the coordinator term it expects. The term check matters for the
// async post-promotion checkpoint — by the time it completes a newer term (a
// re-promotion or a different leader) may have replaced the record, and we must
// not stamp rewind_ready onto that newer term whose checkpoint hasn't completed.
// Both checks happen under the lock so the decision is atomic. (Whether this
// pooler currently holds non-resigned leadership is the caller's concern —
// resignation state lives in the manager, not here.) No-op if no
// ReplicationPrimary has been recorded yet.
// Unlike the other mutators, MarkSelfRewindReady does NOT assert the action
// lock: the async post-promotion checkpoint goroutine (see promoteStandbyToPrimary)
// calls it without holding the lock. Its safety comes from mu plus the selfID /
// expectedCoordinatorTerm guards, which ensure it only stamps the record it still
// owns. This lock-free writer is also why replicationPrimary needs mu, not just
// action-lock serialization.
func (cm *ConsensusManager) MarkSelfRewindReady(selfID *clustermetadatapb.ID, expectedPosition *clustermetadatapb.RulePosition) bool {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.replicationPrimary == nil || cm.replicationPrimary.GetRewindReady() {
		return false
	}
	if !proto.Equal(cm.replicationPrimary.GetPrimary().GetId(), selfID) {
		return false
	}
	if !proto.Equal(cm.replicationPrimary.GetPosition(), expectedPosition) {
		return false
	}
	next := proto.Clone(cm.replicationPrimary).(*clustermetadatapb.ReplicationPrimary)
	next.RewindReady = true
	cm.replicationPrimary = next
	return true
}

// ResignedLeaderAtTerm returns the term at which this node requested demotion as
// primary, or 0 if it has not resigned.
func (cm *ConsensusManager) ResignedLeaderAtTerm() int64 {
	return cm.resignedLeaderAtTerm.Load()
}

// SetResignedLeaderAtTerm records that this node is requesting demotion as
// primary at the given rule position. When the value changes it pushes an
// immediate health broadcast so the coordinator can trigger an election
// without waiting for the next heartbeat. Requires the action lock (ctx must
// be an action-lock context), which serializes writers.
//
// TODO: LeadershipStatus.leader_term on the wire is currently a bare int64;
// once it carries a full rule position, thread position's decision/proposal
// through instead of collapsing to a single term here. For now this uses the
// possibly-undecided rule so a resignation mid-promotion still correlates.
func (cm *ConsensusManager) SetResignedLeaderAtTerm(ctx context.Context, position *clustermetadatapb.RulePosition) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return err
	}
	term := consensus.PossiblyUndecidedRule(position).GetRuleNumber().GetCoordinatorTerm()
	if cm.resignedLeaderAtTerm.Swap(term) != term {
		cm.broadcast()
	}
	return nil
}

// ClearResignedLeaderAtTerm clears the leadership-demotion request (sets it to
// 0). Called when this node is appointed primary at a new term; that promotion
// flow broadcasts, so this does not. Requires the action lock.
func (cm *ConsensusManager) ClearResignedLeaderAtTerm(ctx context.Context) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return err
	}
	cm.resignedLeaderAtTerm.Store(0)
	return nil
}

// CohortEligibility returns this node's self-reported cohort eligibility.
func (cm *ConsensusManager) CohortEligibility() clustermetadatapb.CohortEligibilitySignal {
	return clustermetadatapb.CohortEligibilitySignal(cm.cohortEligibility.Load())
}

// SetCohortEligibility records this node's cohort eligibility. When the value
// changes it pushes an immediate health broadcast so the coordinator sees the
// new value without waiting for the next heartbeat. Requires the action lock
// (ctx must be an action-lock context), which serializes writers.
func (cm *ConsensusManager) SetCohortEligibility(ctx context.Context, signal clustermetadatapb.CohortEligibilitySignal) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return err
	}
	if cm.cohortEligibility.Swap(int32(signal)) != int32(signal) {
		cm.broadcast()
	}
	return nil
}

// SuspectedDivergence reports whether this node's WAL may have diverged from the
// cluster's chosen history (so the next restart-as-standby should pg_rewind).
func (cm *ConsensusManager) SuspectedDivergence() bool {
	return cm.suspectedDivergence.Load()
}

// SetSuspectedDivergence sets or clears the suspected-divergence flag, returning
// whether the value changed (so a caller clearing it can log the transition).
// Requires the action lock (ctx must be an action-lock context).
func (cm *ConsensusManager) SetSuspectedDivergence(ctx context.Context, suspected bool) (changed bool, err error) {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return false, err
	}
	return cm.suspectedDivergence.Swap(suspected) != suspected, nil
}

// rewindBackoffMin/Max bound the exponential backoff between monitor-driven
// divergence rewinds.
const (
	rewindBackoffMin = 5 * time.Second
	rewindBackoffMax = 5 * time.Minute
)

// RewindTarget returns the recorded leader (host, port) to rewind toward when a
// diverged standby cannot come up, with ok=false when no leader is known, the
// recorded leader is ourselves (nothing to diverge from), or the recorded rule
// is revoked by our term revocation.
func (cm *ConsensusManager) RewindTarget() (host string, port int32, ok bool) {
	rp := cm.GetReplicationPrimary()
	target := rp.GetPrimary()
	if target == nil || target.GetHost() == "" || target.GetPostgresPort() == 0 {
		return "", 0, false
	}
	leader := consensus.PossiblyUndecidedRule(rp.GetPosition()).GetLeaderId()
	if leader == nil {
		return "", 0, false
	}
	if cm.id != nil && leader.GetCell() == cm.id.GetCell() && leader.GetName() == cm.id.GetName() {
		return "", 0, false
	}
	if consensus.IsRuleRevoked(rp.GetPosition(), cm.promises.GetInconsistentRevocation()) {
		return "", 0, false
	}
	return target.GetHost(), target.GetPostgresPort(), true
}

// RewindBackoffElapsed reports whether enough time has passed since the last
// divergence-rewind attempt to try another (true when none has been recorded).
func (cm *ConsensusManager) RewindBackoffElapsed() bool {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.rewindReadyAt.IsZero() || !time.Now().Before(cm.rewindReadyAt)
}

// RecordRewindAttempt stamps the next time a divergence rewind may be attempted,
// advancing the exponential backoff.
func (cm *ConsensusManager) RecordRewindAttempt() {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.rewindBackoff == nil {
		cm.rewindBackoff = retry.NewExponentialBackoff(rewindBackoffMin, rewindBackoffMax)
	}
	// Floor the delay at the minimum: the backoff uses full jitter, which can
	// return a near-zero delay, but a rewind is a heavy stop+rewind+restart that
	// needs a guaranteed gap between attempts. Exponential growth still applies
	// above the floor.
	delay := max(cm.rewindBackoff.NextDelay(), rewindBackoffMin)
	cm.rewindReadyAt = time.Now().Add(delay)
}

// ResetRewindBackoff clears the backoff after a rewind succeeds.
func (cm *ConsensusManager) ResetRewindBackoff() {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.rewindBackoff != nil {
		cm.rewindBackoff.Reset()
	}
	cm.rewindReadyAt = time.Time{}
}

// IsPotentialCohortMember reports whether selfID is named in the cohort of
// either the decided rule or an outstanding (not yet decided) proposal at the
// highest intended rule.
//
// Checking only whichever of decision/proposal PossiblyUndecidedRule would
// pick is not safe here: while a newer proposal is still undecided, the
// decided rule remains the operative truth, so a currently-confirmed member
// must not read as "no longer a member" just because a newer, not-yet-decided
// proposal happens to exclude them. Conversely, a pooler named in an upcoming
// proposal should be treated as a potential member preemptively, before it's
// decided — callers of this (restore_command safety) must err conservative,
// so this checks both and returns true if either says yes.
//
// Distinct from CohortEligibility/SetCohortEligibility, which is this node's
// own self-reported willingness to serve as a cohort member, not whether a
// rule actually names it as one.
func (cm *ConsensusManager) IsPotentialCohortMember(selfID *clustermetadatapb.ID) bool {
	position := consensus.HighestIntendedRule([]*clustermetadatapb.ConsensusStatus{cm.CachedConsensusStatus()})
	return ruleNamesCohortMember(position.GetDecision(), selfID) || ruleNamesCohortMember(position.GetProposal(), selfID)
}

func ruleNamesCohortMember(rule *clustermetadatapb.ShardRule, selfID *clustermetadatapb.ID) bool {
	for _, member := range rule.GetCohortMembers() {
		if member.GetCell() == selfID.GetCell() && member.GetName() == selfID.GetName() {
			return true
		}
	}
	return false
}

// recruitPositionFloorIfOutstanding returns the recorded recruit-position
// floor (see ConsensusPromises.GetRecruitBlockedUntil) if pos hasn't caught
// up to it yet, or nil if there's no floor or it's satisfied. Ordered by
// consensus.CompareLsnPositions (latest rule, then LSN; what the node knows is
// decided plays no part); fails closed on a parse error. No explicit clearing —
// omitted from ConsensusStatus once satisfied.
func (cm *ConsensusManager) recruitPositionFloorIfOutstanding(pos *clustermetadatapb.PoolerPosition) *clustermetadatapb.LsnPosition {
	floor := cm.promises.GetRecruitBlockedUntil()
	if floor == nil {
		return nil
	}
	if cmp, err := consensus.CompareLsnPositions(consensus.LsnPositionOf(pos), floor); err != nil || cmp < 0 {
		return floor
	}
	return nil
}

// RewindWaitEmittedFor returns the leaderObservedAt value the rewind-wait metric
// was last emitted for.
func (cm *ConsensusManager) RewindWaitEmittedFor() time.Time {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.rewindWaitEmittedFor
}

// SetRewindWaitEmittedFor records the leaderObservedAt value the rewind-wait
// metric was just emitted for, so the same leader is not double-counted.
func (cm *ConsensusManager) SetRewindWaitEmittedFor(t time.Time) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.rewindWaitEmittedFor = t
}
