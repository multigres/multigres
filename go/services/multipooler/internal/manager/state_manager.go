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

package manager

import (
	"context"
	"log/slog"
	"slices"
	"sync"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"
)

// StateAware is implemented by components that need to react to serving state changes.
// Each component decides internally what action to take based on the target state.
// For example, a heartbeat component starts writing when it is the writable leader
// and serving, while a query service component adjusts which queries it accepts.
type StateAware interface {
	// OnStateChange is called when the effective serving state changes; the
	// component transitions to match it. The state carries the derived routing
	// role (writability) and the serving intent — see servingstate.State. A
	// component that needs consensus leadership reads it from the consensus
	// snapshot directly; the serving layer does not carry it.
	//
	// INVARIANT — OnStateChange must be a pure sink: it consumes the state
	// (transition, publish, project) and must NOT initiate a state change.
	// Specifically it must not call StateManager.Mutate/Recalc (they assert the
	// action lock and re-enter ssm.mu, which is held across the fan-out —
	// deadlock) nor trigger a consensus mutation that would loop back into a
	// recalc. Handlers run concurrently under ssm.mu; keep them non-blocking
	// beyond waiting on their own subsystem.
	OnStateChange(ctx context.Context, state servingstate.State) error
}

// StateManager coordinates serving state transitions across components.
//
// The current state lives in the poolerRecord (Type and ServingStatus),
// which is the source of truth for topology.
//
// On Mutate, the manager fans out OnStateChange to all registered components
// in parallel, waits for completion, then updates the record via Mutate. The
// Mutate also schedules an asynchronous publish so callers cannot forget to
// reflect the new state to etcd. A transition that makes this pooler a serving
// primary first runs the beforeServingPrimary hook, and does not happen if it
// fails.
type StateManager struct {
	mu     sync.Mutex
	logger *slog.Logger

	// Current state lives in record.Type() / .ServingStatus(). The StateManager
	// is the exclusive caller of record.Mutate for Type/ServingStatus.
	//
	// TODO: move serving status (and lifecycle status) ownership into the
	// StateManager so the poolerRecord becomes a pure reflection of effective
	// state rather than its source of truth — the record would register as a
	// StateAware sink and republish in the background, and nothing in multipooler
	// would read pm.record.* for a decision. Routing role already works this way
	// (derived here, not stored); serving/lifecycle are the remaining SoT to flip.
	record *poolerRecord

	// pgMode is the physical postgres recovery mode (see PostgresMode), fed by the
	// postgres monitor via Mutate's PostgresMode field. Guarded by mu.
	pgMode pgmode.Mode

	// hold is the serving hold last fanned out: what is keeping this pooler from
	// serving, when a hold is what produced the status. Several holds produce the
	// same DRAINING status, so the status cannot say which one; the query gate
	// needs the distinction to tell a client what refused it. Carried forward by
	// Mutate like pgMode, and re-derived from fresh observations every drift
	// tick, so a hold left behind by a path that does not set one is corrected
	// rather than sticking. Guarded by mu.
	hold servingstate.ServingHold

	// consensusStatus returns this pooler's live consensus snapshot (e.g.
	// ConsensusManager.CachedConsensusStatus). Injected — queried live, not stored —
	// so the derived routing role (write-safety) reflects a revocation or a new
	// committed/known-rule observation without any explicit set. See deriveRoutingRole.
	consensusStatus func() *clustermetadatapb.ConsensusStatus

	// lastFannedOut is the effective state most recently delivered to components,
	// or nil if none has been yet. Used to skip redundant fan-outs: a record-only
	// change (e.g. an obs rule-number bump) that leaves the {routingRole,
	// servingStatus} tuple identical must not re-notify components.
	lastFannedOut *servingstate.State

	// Registered components that react to state changes.
	components []StateAware

	// beforeServingPrimary, when set, runs in Mutate before the fan-out of
	// every transition that makes this pooler a serving primary (see
	// SetBeforeServingPrimary). Guarded by mu.
	beforeServingPrimary func(ctx context.Context, target servingstate.State) error
}

// isServingPrimary reports whether s is the writable primary, serving.
func isServingPrimary(s servingstate.State) bool {
	return s.Routing.Role == servingstate.RoutingRolePrimary &&
		s.ServingStatus == clustermetadatapb.PoolerServingStatus_SERVING
}

// deriveRoutingState computes the full routing state (role + qualifying rule)
// from the physical recovery mode and the live consensus snapshot. It is the
// low-level derivation — the full state is authoritative; extract .Role from the
// result only where the rule cannot travel (metric tags, log lines, backup
// annotations).
//
// Role is PRIMARY iff postgres is out of recovery AND this pooler is the active
// consensus leader (committed, non-revoked, not superseded by a higher known rule
// — see commonconsensus.IsActiveLeader); REPLICA otherwise. cs may be nil (treated
// as not a leader). The qualifying Rule is the *committed* rule naming this pooler
// when PRIMARY (write authority — never a not-yet-committed rule), and the
// highest rule this pooler has known when REPLICA (advisory — lets the gateway
// spot a stale routing primary). This is the single place the base facts
// (recovery, consensus) become the effective routing state components fan out on
// and the health streamer / topology record project.
func deriveRoutingState(pgMode pgmode.Mode, cs *clustermetadatapb.ConsensusStatus) servingstate.RoutingState {
	if pgMode.OutOfRecovery() && commonconsensus.IsActiveLeader(cs) {
		return servingstate.RoutingState{
			Role: servingstate.RoutingRolePrimary,
			// IsActiveLeader() returns false for undecided rules, so there's no undecided proposal to consider here.
			Rule: cs.GetCurrentPosition().GetPosition().GetDecision().GetRuleNumber(),
		}
	}
	return servingstate.RoutingState{
		Role: servingstate.RoutingRoleReplica,
		Rule: commonconsensus.PossiblyUndecidedRule(commonconsensus.HighestIntendedRule([]*clustermetadatapb.ConsensusStatus{cs})).GetRuleNumber(),
	}
}

// RoutingRole returns this pooler's current routing role, derived live from the
// physical postgres mode and the consensus snapshot. This derivation is the
// source of truth for the routing role; the record's routing_state is a
// projection of it. Internal decisions should read the role here rather than
// through the derived PoolerType label.
func (ssm *StateManager) RoutingRole() clustermetadatapb.RoutingRole {
	ssm.mu.Lock()
	defer ssm.mu.Unlock()
	return ssm.deriveRoutingState(ssm.pgMode, ssm.consensusStatus()).Role.ToProto()
}

// RoutingState returns this pooler's current routing role together with the
// rule that qualifies it, derived live like RoutingRole.
func (ssm *StateManager) RoutingState() *clustermetadatapb.RoutingState {
	ssm.mu.Lock()
	defer ssm.mu.Unlock()
	return ssm.deriveRoutingState(ssm.pgMode, ssm.consensusStatus()).ToProto()
}

// NewStateManager creates a new StateManager. consensusStatus returns the live
// consensus snapshot (e.g. ConsensusManager.CachedConsensusStatus), combined with
// the cached recovery state to derive the routing role / write-safety live.
func NewStateManager(
	logger *slog.Logger,
	record *poolerRecord,
	consensusStatus func() *clustermetadatapb.ConsensusStatus,
	components ...StateAware,
) *StateManager {
	return &StateManager{
		logger:          logger,
		record:          record,
		consensusStatus: consensusStatus,
		components:      components,
	}
}

// Register adds a component to be notified on state changes.
// This is used for components created after the manager (e.g., ReplTracker).
// Must not be called concurrently with Mutate.
func (ssm *StateManager) Register(component StateAware) {
	ssm.mu.Lock()
	defer ssm.mu.Unlock()
	ssm.components = append(ssm.components, component)
}

// RegisterAndSync adds a component and immediately syncs it to the current state.
// This is used for components created after the initial state transition (e.g.,
// ReplTracker is created after Open() has already transitioned to SERVING).
// The component is initialized from the record, which is the source of truth.
func (ssm *StateManager) RegisterAndSync(ctx context.Context, component StateAware) error {
	ssm.mu.Lock()
	defer ssm.mu.Unlock()
	ssm.components = append(ssm.components, component)
	return component.OnStateChange(ctx, servingstate.State{
		Routing:       ssm.deriveRoutingState(ssm.pgMode, ssm.consensusStatus()),
		ServingStatus: ssm.record.ServingStatus(),
		Hold:          ssm.hold,
	})
}

// SetBeforeServingPrimary sets the hook Mutate runs before every transition
// that makes this pooler a serving primary: a target of routing role PRIMARY
// and SERVING when the last fan-out was not both, or none has happened yet.
// It receives the target state, whose Routing.Rule is the consensus rule this
// pooler is about to serve as the primary under.
//
// If the hook fails, Mutate returns the error before fanning out: no component
// moves, and the last fanned-out state and the record stay as they were. The
// monitor then still sees drift (hasDrift) and retries through fixDrift on its
// next tick, until the hook succeeds. This makes the hook a step of becoming a
// serving primary that every path to it goes through.
//
// The hook runs holding the caller's action lock but not mu, so readers of the
// routing state (Status, the catalog RPCs) do not wait for it. The action lock
// keeps every other Mutate out meanwhile; only the live consensus snapshot can
// move, and Mutate re-derives the target under mu afterwards and fails the
// transition if it is no longer the one the hook prepared for, which the
// monitor's next fixDrift retries. The hook must not call Mutate or Recalc.
// RoutingRole and RoutingState still report the state before the transition,
// so it reads the rule from the target. Must not be called concurrently with
// Mutate.
func (ssm *StateManager) SetBeforeServingPrimary(fn func(ctx context.Context, target servingstate.State) error) {
	ssm.mu.Lock()
	defer ssm.mu.Unlock()
	ssm.beforeServingPrimary = fn
}

// becomesServingPrimaryLocked reports whether target makes this pooler a
// serving primary it was not at the last fan-out. Caller must hold mu.
func (ssm *StateManager) becomesServingPrimaryLocked(target servingstate.State) bool {
	return isServingPrimary(target) && (ssm.lastFannedOut == nil || !isServingPrimary(*ssm.lastFannedOut))
}

// prepareServingPrimary runs the beforeServingPrimary hook, without holding
// mu, when fn would make this pooler a serving primary, and returns the target
// it prepared for, or nil if it ran nothing.
func (ssm *StateManager) prepareServingPrimary(ctx context.Context, fn func(s *servingStateMutation)) (*servingstate.State, error) {
	ssm.mu.Lock()
	_, _, target := ssm.targetLocked(fn)
	hook := ssm.beforeServingPrimary
	needed := hook != nil && ssm.becomesServingPrimaryLocked(target)
	ssm.mu.Unlock()
	if !needed {
		return nil, nil
	}
	if err := hook(ctx, target); err != nil {
		return nil, mterrors.Wrap(err, "not serving as primary")
	}
	return &target, nil
}

// targetLocked applies fn to the current state and derives the effective
// target state from it. Caller must hold mu.
func (ssm *StateManager) targetLocked(fn func(s *servingStateMutation)) (cur, next servingStateMutation, target servingstate.State) {
	cur = servingStateMutation{
		PostgresMode:  ssm.pgMode,
		ServingStatus: ssm.record.ServingStatus(),
		Hold:          ssm.hold,
	}
	next = cur
	fn(&next)

	// The effective state components react to. routingRole is derived live from
	// recovery + the consensus snapshot, so it can change (the committed rule
	// lands, a revocation arrives) even when serving/recovery have not — comparing
	// the whole target against the last fan-out is what ensures OnStateChange fires
	// on ANY effective-state change.
	cs := ssm.consensusStatus()
	// The full routing state (role + qualifying rule) is derived here, so
	// components that advertise it (the health streamer, the record projection)
	// publish it as a pure function of the fanned state — no explicit push.
	target = servingstate.State{
		Routing:       ssm.deriveRoutingState(next.PostgresMode, cs),
		ServingStatus: next.ServingStatus,
		Hold:          next.Hold,
	}
	return cur, next, target
}

// Unregister removes a component so it receives no further state changes.
// A component that is closed must be unregistered first: otherwise the next
// fan-out calls its OnStateChange and can restart it. Holding mu also waits
// out any fan-out in flight, so once Unregister returns, nothing can reach
// the component through this manager. Unregistering a component that is not
// registered is a no-op.
func (ssm *StateManager) Unregister(component StateAware) {
	ssm.mu.Lock()
	defer ssm.mu.Unlock()
	ssm.components = slices.DeleteFunc(ssm.components, func(c StateAware) bool {
		return c == component
	})
}

// sameFanout reports whether two states are equivalent for fan-out dedup. It
// compares the full routing state (role + qualifying rule) and ServingStatus.
// The rule is included because the health stream carries the full routing state
// live: a replica's highest-intended-rule bump should reach subscribers even with
// the role unchanged (the gateway uses it to spot a stale routing primary). The
// extra etcd churn this could cause is absorbed at the publish boundary —
// routingStateForPublish drops a replica's routing_state, so successive replica
// states dedup to an identical published form. Re-notifying transition-style
// components (query server, heartbeat) on a rule-only bump is idempotent: they
// gate on role + serving.
//
// The hold is compared too, so a pooler that stays DRAINING while the reason
// changes still reaches the query gate: the status is the same but what the
// gate must tell a client is not. The gate records a hold-only change in place
// rather than draining again — see QueryPoolerServer.OnStateChange.
func sameFanout(a, b servingstate.State) bool {
	return a.ServingStatus == b.ServingStatus &&
		a.Hold == b.Hold &&
		a.Routing.Role == b.Routing.Role &&
		proto.Equal(a.Routing.Rule, b.Routing.Rule)
}

// fanOutLocked notifies every registered component of the target effective state
// in parallel and waits for them to converge. Caller must hold mu.
func (ssm *StateManager) fanOutLocked(ctx context.Context, target servingstate.State) error {
	if ssm.lastFannedOut != nil && sameFanout(*ssm.lastFannedOut, target) {
		// Components are already at this effective state; nothing to notify.
		return nil
	}
	g, ctx := errgroup.WithContext(ctx)
	for _, c := range ssm.components {
		g.Go(func() error {
			return c.OnStateChange(ctx, target)
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	// Record the delivered state only after every component converges, so a
	// partial failure re-fans-out on retry rather than being deduped away.
	saved := target
	ssm.lastFannedOut = &saved
	return nil
}

// servingStateMutation is the mutable view passed to Mutate. A callback changes
// any subset of fields and sees the previous values; fields it leaves alone are
// carried forward. These are the base facts callers poke: PostgresMode is the
// physical recovery mode (local-only); ServingStatus is the serving intent
// (topology-backed).
//
// There is deliberately no leadership or PoolerType field. The routing role, the
// record's SelfLeadership observation, and PoolerType are all *derived* from the
// live consensus snapshot plus PostgresMode — see deriveRoutingRole /
// routingLeadershipObs. Callers change consensus (via the rule store) and poke
// recovery/serving here; leadership follows.
type servingStateMutation struct {
	// PostgresMode is the physical recovery mode postgres reports
	// (pg_is_in_recovery): pgmode.Primary or pgmode.InRecovery.
	PostgresMode  pgmode.Mode
	ServingStatus clustermetadatapb.PoolerServingStatus

	// Hold is what is holding serving back, when a hold is what produced
	// ServingStatus. Set it through applyHold rather than on its own, so the
	// status and the reason for it can never disagree.
	Hold servingstate.ServingHold
}

// applyHold records hold and reconciles ServingStatus to it: a hold drains a
// serving pooler, and lifting the last one lets a drained pooler serve again.
func (s *servingStateMutation) applyHold(hold servingstate.ServingHold) {
	s.Hold = hold
	s.ServingStatus = reconciledServingStatus(s.ServingStatus, hold)
}

// Mutate applies fn to the current state, fans the resulting effective state out
// to all components, and persists any topology-backed change to the poolerRecord.
// fn may change any subset of fields and read the previous values; fields it
// leaves alone are preserved.
//
// The action lock is always required: record.Mutate asserts it for topology
// writes, and routing physical-state changes through the same gate keeps a
// recovery flip from racing a role transition. It is asserted up front, before
// fanning out, so a caller without the lock cannot half-transition the components
// and only fail later at record.Mutate.
//
// PoolerType is derived from the leadership observation, and the poolerRecord
// enforces the Type ⇔ SelfLeadership invariant.
//
// A transition that makes this pooler a serving primary first runs the
// beforeServingPrimary hook (see SetBeforeServingPrimary); if it fails, Mutate
// returns its error and changes nothing. fn then runs twice, once to find the
// target the hook prepares for and once for the transition, so it must only
// set fields.
func (ssm *StateManager) Mutate(ctx context.Context, fn func(s *servingStateMutation)) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return err
	}

	// Before anything moves, and before taking mu for the transition: a failed
	// hook leaves the components, pgMode, lastFannedOut and the record as they
	// were, so hasDrift still reports the drift and the monitor's fixDrift
	// retries the transition.
	prepared, err := ssm.prepareServingPrimary(ctx, fn)
	if err != nil {
		return err
	}

	ssm.mu.Lock()
	defer ssm.mu.Unlock()

	cur, next, target := ssm.targetLocked(fn)
	if ssm.lastFannedOut != nil && sameFanout(*ssm.lastFannedOut, target) {
		// The effective state (routing role + rule + serving) is unchanged; no
		// fan-out, no record write.
		//
		// Still refresh the cached recovery fact: postgres may have left/entered
		// recovery without flipping the derived routing role (e.g. while this
		// pooler is not the active leader, so it stays REPLICA either way). The
		// cache is a physical observation independent of the fan-out, and
		// RegisterAndSync reads it to derive the role for a late-registered
		// component — leaving it stale could hand that component the wrong role.
		ssm.pgMode = next.PostgresMode
		return nil
	}

	// The consensus snapshot may have moved while the hook ran without mu. A
	// serving primary is reached only through the target the hook prepared.
	if ssm.beforeServingPrimary != nil && ssm.becomesServingPrimaryLocked(target) &&
		(prepared == nil || !sameFanout(*prepared, target)) {
		return mterrors.New(mtrpcpb.Code_UNAVAILABLE,
			"not serving as primary: the routing state changed while preparing to serve; retrying")
	}

	// This point is only reached when the effective state actually changed (the
	// dedup above returned otherwise), so log it as a transition with prev -> new
	// for each field. prev_routing_role comes from the last fan-out; it is unknown
	// on the first transition (nil lastFannedOut).
	prevRoutingRole := servingstate.RoutingRoleUnknown
	if ssm.lastFannedOut != nil {
		prevRoutingRole = ssm.lastFannedOut.Routing.Role
	}
	ssm.logger.InfoContext(ctx, "serving state changed",
		"routing_role", target.Routing.Role.String(), "prev_routing_role", prevRoutingRole.String(),
		"status", target.ServingStatus.String(), "prev_status", cur.ServingStatus.String(),
		"postgres_mode", next.PostgresMode.String(), "prev_postgres_mode", cur.PostgresMode.String(),
		"hold", next.Hold.String(), "prev_hold", cur.Hold.String())

	// Fan out first so a failed transition leaves the record untouched.
	if err := ssm.fanOutLocked(ctx, target); err != nil {
		return err
	}
	// Components converged — keep the local physical state in step with what they
	// received before the (fallible) record write.
	ssm.pgMode = next.PostgresMode
	ssm.hold = next.Hold

	// Project the full routing state onto the topology record. The record holds
	// the whole routing state (role + rule, replicas included); PoolerType is
	// derived from it at publish and only the writable PRIMARY's routing_state
	// reaches etcd (the publisher drops it for replicas — see routingStateForPublish).
	// Write only when the routing state or serving status actually differs.
	//
	// TODO: this record projection could itself be a StateAware — give poolerRecord
	// an OnStateChange(State) that projects the routing state and register it as a
	// component, so Mutate just fans out and owns no special-case record write.
	routingProto := target.Routing.ToProto()
	if !proto.Equal(routingProto, ssm.record.RoutingState()) || next.ServingStatus != cur.ServingStatus {
		if err := ssm.record.Mutate(ctx, func(s *MutablePoolerRecordState) {
			s.RoutingState = routingProto
			s.ServingStatus = next.ServingStatus
		}); err != nil {
			return err
		}
	}
	return nil
}

// ForceMigrationHold synchronously drains this pooler to DRAINING for an
// active migration IMPORT, blocking until in-flight writes finish, so
// IMPORT setup can touch target tables without waiting for the monitor's
// next tick. It only applies the hold; releasing it is left to the
// monitor. Requires the action lock.
func (ssm *StateManager) ForceMigrationHold(ctx context.Context) error {
	return ssm.ReconcileMigrationHold(ctx, true)
}

// ReconcileMigrationHold synchronously applies or releases the migration
// serving hold: hold=true drains to DRAINING for IMPORT, hold=false
// restores SERVING for the EXPORT cutover. Used instead of waiting for the
// monitor's tick so the EXPORT release is prompt enough for the gateway's
// failover buffer to replay held queries in time. DISABLED is never
// auto-reconciled. Requires the action lock.
func (ssm *StateManager) ReconcileMigrationHold(ctx context.Context, hold bool) error {
	return ssm.Mutate(ctx, func(s *servingStateMutation) {
		s.applyHold(observedHold(false, hold))
	})
}

// hasDrift reports whether the effective state last fanned out to components is
// stale relative to freshly-observed inputs — postgres recovery (pgMode)
// and the live consensus snapshot, from which the routing role is derived, plus
// the record's serving status. When true, the monitor calls fixDrift to
// re-derive and re-fan-out under the action lock, so components (notably the
// query server's write gate) never lag a committed-rule, revocation, recovery,
// or serving change. hasDrift (detect) and fixDrift (correct) derive the routing
// role from the same inputs, so a drift can never be detected but not corrected.
//
// DRAINING normally reports drift so reconciliation completes it to SERVING.
// While a hold is active, from suspected divergence or an active IMPORT
// migration, DRAINING is the desired state and only role drift is
// reconciled. This lets the monitor proceed to rewind, or keeps the
// migration target from serving a half-copied dataset until it switches
// to EXPORT.
func (ssm *StateManager) hasDrift(pgMode pgmode.Mode, suspectedDivergence, migrationHold bool) bool {
	ssm.mu.Lock()
	defer ssm.mu.Unlock()
	if ssm.lastFannedOut == nil {
		return true
	}
	hold := observedHold(suspectedDivergence, migrationHold)
	observed := servingstate.State{
		Routing:       ssm.deriveRoutingState(pgMode, ssm.consensusStatus()),
		ServingStatus: reconciledServingStatus(ssm.record.ServingStatus(), hold),
		Hold:          hold,
	}
	// Compare with sameFanout (proto-aware), not raw struct equality: the routing
	// state carries a *RuleNumber pointer that == would compare by identity, so a
	// freshly-derived observed state would always look different and re-fan forever.
	return !sameFanout(*ssm.lastFannedOut, observed)
}

// reconciledServingStatus applies a serving hold: a suspected divergence, an
// active IMPORT migration on this shard, a restarting postgres. Any hold forces
// SERVING to DRAINING; HoldNone completes a transient DRAINING back to SERVING.
// DISABLED is sticky and never auto-reconciled here.
//
// Prefer servingStateMutation.applyHold, which also records which hold it was.
// The status cannot carry that: every hold lands on the same DRAINING.
func reconciledServingStatus(status clustermetadatapb.PoolerServingStatus, hold servingstate.ServingHold) clustermetadatapb.PoolerServingStatus {
	if hold != servingstate.HoldNone && status == clustermetadatapb.PoolerServingStatus_SERVING {
		return clustermetadatapb.PoolerServingStatus_DRAINING
	}
	if hold == servingstate.HoldNone && status == clustermetadatapb.PoolerServingStatus_DRAINING {
		return clustermetadatapb.PoolerServingStatus_SERVING
	}
	return status
}

// observedHold names the hold the monitor's fresh observations imply. Divergence
// outranks an importing migration: it is the one that needs a rewind, and the
// one whose absence from an error message has misled an investigation before.
func observedHold(suspectedDivergence, migrationHold bool) servingstate.ServingHold {
	switch {
	case suspectedDivergence:
		return servingstate.HoldSuspectedDivergence
	case migrationHold:
		return servingstate.HoldMigrationImport
	default:
		return servingstate.HoldNone
	}
}

// fixDrift re-applies the effective state from a freshly-observed recovery flag
// and live consensus snapshot. A hold, suspected divergence or an active
// IMPORT migration on this shard, forces SERVING to DRAINING; with no hold a
// transient DRAINING state completes to SERVING. DISABLED remains unchanged.
// Requires the action lock (asserted by Mutate).
func (ssm *StateManager) fixDrift(ctx context.Context, pgMode pgmode.Mode, suspectedDivergence, migrationHold bool) error {
	return ssm.Mutate(ctx, func(s *servingStateMutation) {
		s.PostgresMode = pgMode
		s.applyHold(observedHold(suspectedDivergence, migrationHold))
	})
}

// Recalc re-derives the effective state from the live consensus snapshot and the
// last-known postgres recovery mode, fanning out only if something components
// react to changed (deduped like any other Mutate). It exists for consensus-only
// transitions — a revocation, a superseding committed rule — that flip the
// routing role with no recovery or serving event to carry them, so components
// (the query gate, the health stream advertising writable) converge immediately
// instead of waiting for the monitor's next drift tick.
//
// It reuses the stored pgMode rather than taking a fresh one: a pure
// consensus change does not move postgres recovery mode, and any transition that
// does move it already flows through Mutate. Like Mutate it requires the action
// lock; today it is only called from consensus RPC handlers that already hold it.
func (ssm *StateManager) Recalc(ctx context.Context) error {
	return ssm.Mutate(ctx, func(*servingStateMutation) {})
}

// deriveRoutingState wraps the package-level derivation for the manager's
// leadership mode. An unmanaged pooler's write authority is the external
// database, so it never manufactures a consensus rule, and it is the routing
// primary of its shard for as long as it runs: whether its backend is ready is
// the serving status, not the role. A backend that is down leaves it PRIMARY
// and DISABLED, so that what depends on the role (whatever treats a pooler
// becoming PRIMARY as a new primary, or looks up the primary pooler of a
// shard) does not see a role change with every blip of the backend.
func (ssm *StateManager) deriveRoutingState(mode pgmode.Mode, cs *clustermetadatapb.ConsensusStatus) servingstate.RoutingState {
	if ssm.record.unmanaged() {
		return servingstate.RoutingState{Role: servingstate.RoutingRolePrimary}
	}
	return deriveRoutingState(mode, cs)
}
