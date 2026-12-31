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
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multiorch/consensus"
	"github.com/multigres/multigres/go/services/multiorch/internal/snapshot"
	"github.com/multigres/multigres/go/services/multiorch/recovery/types"
)

// replicationHeartbeatStalenessMultiplier is applied to wal_receiver_status_interval
// to compute the heartbeat staleness threshold. The replica sends a status message
// to the primary every wal_receiver_status_interval; the primary echoes a keepalive
// reply. Three missed intervals means the primary has gone silent well before the
// wal_receiver_timeout (60s) would disconnect the WAL receiver.
const replicationHeartbeatStalenessMultiplier = 3

// defaultReplicationHeartbeatStalenessThreshold is the fallback threshold used
// when wal_receiver_status_interval is not available in the replica's health
// state. Equals replicationHeartbeatStalenessMultiplier × the default
// wal_receiver_status_interval (10s).
const defaultReplicationHeartbeatStalenessThreshold = 30 * time.Second

// LeaderNeedsReplacementAnalyzer judges a shard's leader/durability situation and
// emits at most one shard-level problem per cycle. It reasons on two axes:
//
//   - Does the leader need replacing, and why? Either healthy (empty cause) or one
//     of LeaderResigned / LeaderUnhealthy / LeaderUnreachableByCohort / LeaderQuorumWritesStalled,
//     chosen by the first-hand vs observer-derived evidence principle (see the
//     leader problem docs in the types package). Observer-derived causes are
//     quorum-gated; first-hand ones are not. LeaderQuorumWritesStalled is the backstop, checked
//     right before either healthy verdict is returned.
//   - Could a failover succeed? Only if a durability-sufficient set of reachable,
//     initialized poolers is available to recruit a replacement.
//
// Crossing the leader verdict with failover feasibility (non-actionable outcomes are
// alert-only):
//   - replace + feasible   → the cause code (actionable → AppointLeader).
//   - replace + infeasible → ShardStuck, or NoHealthyCohortMembers when blind.
//   - healthy              → no problem, or ShardAtRisk if losing the leader would strand the shard.
//   - inconclusive         → LeaderHealthUnknown, or the infeasible codes above when we also can't recruit.
//
// "Feasible" is CheckSufficientRecruitment: a strict majority of the outgoing
// cohort reachable (unique rule number) with the remainder unable to satisfy the
// policy (revocation). For ShardAtRisk we run it excluding the current leader — the
// question is whether we could recover if the leader were lost.
//
// TODO(pooler-reported health): this analyzer reasons about postgres running/ready
// directly (intendedLeaderPostgresReady/Running). Directionally it should trust a pooler's
// self-reported fitness — the pooler knows it is e.g. mid-restart and still fit —
// with backstops for when a pooler is wrong, rather than second-guessing postgres
// state here.
type LeaderNeedsReplacementAnalyzer struct {
	factory ActionFactory
}

func (a *LeaderNeedsReplacementAnalyzer) Name() types.CheckName {
	return "LeaderNeedsReplacement"
}

func (a *LeaderNeedsReplacementAnalyzer) RecoveryAction() types.RecoveryAction {
	return a.factory.NewAppointLeaderAction()
}

// replicaConfiguredForLeader reports whether the replica's primary_conninfo targets
// this leader's postgres (host:port) — the shared "this replica is trying to follow
// THIS leader" test. Not restricted to cohort followers — any replica, including a
// non-cohort observer, can be checked. A replica pointed at a different primary (or
// none) indicates a deeper problem (misconfig/split-brain) and is neither streaming
// from nor cut off from this leader.
func replicaConfiguredForLeader(replica *multiorchdatapb.PoolerHealthState, primaryHost string, primaryPort int32) bool {
	connInfo := replica.GetStatus().GetReplicationStatus().GetPrimaryConnInfo()
	return connInfo.GetHost() != "" && connInfo.GetHost() == primaryHost && connInfo.GetPort() == primaryPort
}

// TODO: followerStreamingFromLeader/classifyFollowerToLeader should be named
// "replica" instead of "follower", since they also work for observers (non-cohort members).

// followerStreamingFromLeader reports whether a single follower is actively streaming
// from the leader's postgres: configured for this leader, has received WAL, the WAL
// receiver is in streaming state, and keepalives are fresh (within
// wal_receiver_status_interval × multiplier, falling back to the default threshold,
// and never older than wal_receiver_timeout).
func followerStreamingFromLeader(sa *snapshot.Shard, replica *multiorchdatapb.PoolerHealthState, primaryHost string, primaryPort int32) bool {
	if !replicaConfiguredForLeader(replica, primaryHost, primaryPort) {
		return false
	}
	rs := replica.GetStatus().GetReplicationStatus()
	if rs.LastReceiveLsn == "" || rs.WalReceiverStatus != "streaming" {
		return false
	}
	if ts := rs.LastMsgReceiveTime; ts != nil {
		threshold := defaultReplicationHeartbeatStalenessThreshold
		delay := sa.Now.Sub(ts.AsTime())
		if d := rs.WalReceiverTimeout; d != nil && delay > d.AsDuration() {
			return false
		}
		if d := rs.WalReceiverStatusInterval; d != nil && d.AsDuration() > 0 {
			threshold = replicationHeartbeatStalenessMultiplier * d.AsDuration()
		}
		if delay > threshold {
			return false
		}
	}
	return true
}

// intendedLeaderObservedLive reports whether the orchestrator holds a recent, valid
// observation of the leader's pooler — the freshness-aware liveness basis for
// failover detection. It deliberately keys off observation age (sa.Now vs the
// leader's last snapshot, bounded by sa.AvailabilityPolicy.LeaderLivenessFreshness) rather
// than whether a particular health stream is currently connected, so a brief
// stream interruption does not read as a dead leader while a genuinely stalled
// stream does.
func intendedLeaderObservedLive(sa *snapshot.Shard) bool {
	return observationFresh(sa.IntendedLeaderHealth(), sa.Now, sa.AvailabilityPolicy.LeaderLivenessFreshness)
}

// intendedLeaderHasResigned reports whether the leader has voluntarily signalled it
// should be replaced — cohort-eligibility INELIGIBLE or a term-matched
// REQUESTING_DEMOTION — read from its self-reported AvailabilityStatus.
func intendedLeaderHasResigned(sa *snapshot.Shard) bool {
	return types.LeaderNeedsReplacement(sa.IntendedLeaderHealth())
}

// intendedLeaderShutdownTombstoned reports whether the shard's leader has been observed in
// LIFECYCLE_SHUTDOWN. That lifecycle is written to topology at the END of a graceful
// shutdown (after the drain), so acting on it does not preempt the drain — and it is
// durable, so it still fires when the ephemeral REQUESTING_DEMOTION health broadcast is
// lost. A SHUTDOWN pooler is tombstoned and evicted from the live cache (absent from
// sa.IntendedLeaderHealth()), so we match it by ID against the cache's tombstone set; the leaderID still
// comes from the shard rule, so we can act with no cached leader. STOPPING is
// deliberately NOT consulted: it is observability-only and precedes the drain.
func intendedLeaderShutdownTombstoned(sa *snapshot.Shard, leaderID *clustermetadatapb.ID) bool {
	if leaderID == nil {
		return false
	}
	_, ok := sa.TombstoneIDs[topoclient.ComponentIDString(leaderID)]
	return ok
}

// intendedLeaderPostgresReady reports the leader's last-snapshot pg_isready result.
func intendedLeaderPostgresReady(sa *snapshot.Shard) bool {
	return sa.IntendedLeaderHealth().GetStatus().GetPostgresReady()
}

// intendedLeaderServing reports whether the leader is a healthy, currently-serving
// primary suitable to drive a leader-led change (cohort reconcile, replica
// re-pointing): a recent observation (within the policy's leader-change
// freshness), postgres accepting connections, and not resigned. This is the Q3
// gate — not latency-sensitive, so requiring freshness merely defers a
// non-urgent change when our view of the leader is stale.
//
// It does not check that the leader has installed the intended rule, so a leader
// still being appointed passes; cohort changes are re-gated by
// LeaderWritesProgressing when they execute.
//
// TODO: also require the leader's recorded position to carry the intended rule.
func intendedLeaderServing(sa *snapshot.Shard) bool {
	return observationFresh(sa.IntendedLeaderHealth(), sa.Now, sa.AvailabilityPolicy.LeaderChangeFreshness) &&
		intendedLeaderPostgresReady(sa) &&
		!intendedLeaderHasResigned(sa)
}

// intendedLeaderPostgresRunning reports whether the leader's last snapshot shows its
// postgres process alive (may be true even when pg_isready fails, e.g. SIGSTOP).
func intendedLeaderPostgresRunning(sa *snapshot.Shard) bool {
	return sa.IntendedLeaderHealth().GetStatus().GetPostgresRunning()
}

// intendedLeaderLastPostgresReadyTime returns when the leader's postgres last reported
// ready per its snapshots, or the zero time if never observed ready.
func intendedLeaderLastPostgresReadyTime(sa *snapshot.Shard) time.Time {
	if ts := sa.IntendedLeaderHealth().GetLastPostgresReadyTime(); ts != nil {
		return ts.AsTime()
	}
	return time.Time{}
}

// intendedLeaderPromoting reports whether the leader's last snapshot shows pg_promote()
// in progress (postgres in the PROMOTING state).
func intendedLeaderPromoting(sa *snapshot.Shard) bool {
	return sa.IntendedLeaderHealth().GetStatus().GetPostgresStatus() == multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PROMOTING
}

// intendedLeaderInRecovery reports whether the leader's last snapshot shows its postgres
// genuinely in recovery as a STANDBY (pg_is_in_recovery() = true) — a node the
// consensus rule names as leader but whose postgres never left recovery and so
// cannot accept writes. Mirrors snapshot.LeaderWritesProgressing's rule that recovery
// mode is what actually precludes writes.
//
// This is deliberately the STANDBY state specifically, not "anything other than
// PRIMARY": a standby answers pg_isready continuously, so it keeps postgres_ready
// (and LastPostgresReadyTime) fresh and would otherwise pass both the healthy
// fast-path and the anti-flap grace forever (see leaderReplacementCause). Transient
// non-primary states (STARTING/UNKNOWN during a restart or a wedged postgres) lose
// pg_isready, so the anti-flap timeout already fails them over — treating them as
// "in recovery" here would instead fail over every primary restart. PROMOTING is
// handled upstream by inPromotionGrace.
func intendedLeaderInRecovery(sa *snapshot.Shard) bool {
	return sa.IntendedLeaderHealth().GetStatus().GetPostgresStatus() == multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY
}

// inPromotionGrace reports whether failover should be briefly suppressed because
// the leader is mid-promotion: a freshly-created leadership rule needs a moment
// for followers to reconnect and start streaming before "are followers vouching?"
// is meaningful. The grace holds while the leader reports promoting (postgres
// still running) AND the rule is younger than ConnectReplicasToNewLeaderGrace. The
// rule-age bound is the point — a leader that claims to be promoting forever but
// never gains followers cannot make progress, so once the grace lapses we stop
// honoring the claim and let normal detection fail it over.
//
// TODO: remove the PROMOTING-status coupling entirely — have promoteLocked
// RecordTermPrimary the proposed rule *before* WAL catch-up, so orch reads the
// pooler self-asserting leadership and suppresses without a PROMOTING flag; the
// postgres monitor self-resigns if the promotion turns out unbacked/stuck (rule
// absent → resign → LeaderUnspecified → re-recruit). Event-driven; the north star.
func inPromotionGrace(sa *snapshot.Shard) bool {
	if !intendedLeaderPromoting(sa) || !intendedLeaderObservedLive(sa) || !intendedLeaderPostgresRunning(sa) {
		return false
	}
	ruleAge := sa.Now.Sub(sa.HighestIntendedRule().PossiblyUndecidedRule().GetCreationTime().AsTime())
	return ruleAge < sa.AvailabilityPolicy.ConnectReplicasToNewLeaderGrace
}

func (a *LeaderNeedsReplacementAnalyzer) Analyze(sa *snapshot.Shard) ([]types.Problem, error) {
	if a.factory == nil {
		return nil, errors.New("recovery action factory not initialized")
	}

	intendedRule := sa.HighestIntendedRule().PossiblyUndecidedRule()
	intendedLeaderID := intendedRule.GetLeaderId()
	intendedCohort := intendedRule.GetCohortMembers()

	// No rule at all yet, or a rule naming neither a leader nor a cohort — the
	// initial, unbootstrapped state. ShardNeedsInitialization owns that, so do
	// nothing here; there's no established policy to read yet either.
	if intendedLeaderID == nil && len(intendedCohort) == 0 {
		return nil, nil
	}

	policy, err := commonconsensus.NewPolicyFromProto(intendedRule.GetDurabilityPolicy())
	if err != nil {
		return nil, mterrors.Wrap(err, "leader-needs-replacement: durability policy unavailable")
	}

	// A non-empty cohort with no designated leader needs one recruited.
	if intendedLeaderID == nil {
		return a.emitFailover(sa, nil, policy, intendedCohort, types.ProblemLeaderUnspecified,
			fmt.Sprintf("Shard %s has cohort members but no designated leader", sa.ShardRef)), nil
	}

	// Suppress failover briefly while the leader is mid-promotion (see
	// inPromotionGrace), reporting the write outage as an alert-only problem.
	// TODO: known bug (leader_decisions.golden): should replace a leader that
	// steps down mid-promotion immediately, not after the hold.
	if inPromotionGrace(sa) {
		return a.promotionInProgressProblem(sa, intendedLeaderID, intendedRule.GetCreationTime().AsTime()), nil
	}

	// Judge the leader: healthy, must-replace (with a cause), or inconclusive.
	leaderLive := intendedLeaderObservedLive(sa)
	cause, description, inconclusive := a.leaderReplacementCause(sa, intendedCohort, intendedLeaderID, leaderLive, policy)

	switch {
	case inconclusive:
		// We can neither confirm the leader healthy nor conclusively convict it.
		// Never fail over; surface only a blind spot we cannot act through.
		return a.emitInconclusive(sa, intendedLeaderID, policy, intendedCohort), nil
	case cause == "":
		// Healthy leader — but warn if losing it now would strand the shard.
		return a.atRiskProblemIfDegraded(sa, policy, intendedCohort, intendedLeaderID), nil
	default:
		// Must replace: gate on whether a failover could actually succeed.
		return a.emitFailover(sa, intendedLeaderID, policy, intendedCohort, cause, description), nil
	}
}

// atRiskProblemIfDegraded returns a ShardAtRisk warning when a healthy leader
// could not be recovered from if lost BECAUSE cohort members are currently
// unreachable — a genuine degradation — and nil otherwise. It deliberately does
// NOT warn when the cohort is merely at its policy floor (e.g. 2 members under
// AtLeast(2)): that is the operator's chosen posture, not an anomaly, and would
// otherwise fire forever. The distinguisher: recovery is infeasible now but WOULD
// be feasible if every cohort member were reachable, i.e. standbys are missing.
func (a *LeaderNeedsReplacementAnalyzer) atRiskProblemIfDegraded(sa *snapshot.Shard, policy commonconsensus.DurabilityPolicy, cohort []*clustermetadatapb.ID, leaderID *clustermetadatapb.ID) []types.Problem {
	recoverableIfLeaderLost := recruitmentFeasible(policy, cohort, recruitableCohort(sa, cohort, leaderID))
	recoverableIfFullyReachable := recruitmentFeasible(policy, cohort, cohortWithout(cohort, leaderID))
	if !recoverableIfLeaderLost && recoverableIfFullyReachable {
		return a.atRiskProblem(sa, leaderID,
			fmt.Sprintf("Shard %s could not recover if its leader were lost: cohort members are unreachable", sa.ShardRef))
	}
	return nil
}

// recruitmentFeasible reports whether a failover could establish a new term from
// the reachable subset: a strict majority of the outgoing cohort reachable, with
// the unreachable remainder unable to satisfy the durability policy. Thin
// readable wrapper over CheckSufficientRecruitment's error return.
//
// TODO: this approximates the coordinator's pre-vote check (CheckProposalPossible)
// using the intended rule and recruitable(); share one check anchored on the
// recorded rule.
func recruitmentFeasible(policy commonconsensus.DurabilityPolicy, cohort, reachable []*clustermetadatapb.ID) bool {
	return commonconsensus.CheckSufficientRecruitment(policy, cohort, reachable) == nil
}

// emitFailover applies the feasibility gate to a leader that must be replaced. A
// safe failover needs *sufficient recruitment*: reach a strict majority of the
// outgoing cohort (so the new rule number is unique) and leave the un-reachable
// remainder unable to satisfy the durability policy (so the outgoing rule is
// revoked). If that is impossible the failover can't proceed, and we split on why:
//   - No fresh, usable observation of any shard pooler → NoHealthyCohortMembers: orch
//     is blind and cannot trust its (stale-derived) view of the leader, so it does
//     not convict it. Often transient; clears when fresh health returns.
//   - Some poolers are reachable but not a sufficient quorum → ShardStuck: a
//     confident verdict that progress is halted and a human must intervene.
//
// Both are alert-only. Otherwise the cause is actionable via AppointLeader. The old
// leader is not excluded from the reachable set — even an unhealthy-but-reachable
// leader can still participate in the recruit that establishes the new term.
//
// TODO: known bug (leader_decisions.golden): should alert ShardStuck, not fail
// over, when any replacement still needs a member that's gone, as under
// all-must-confirm or two-cell policies.
func (a *LeaderNeedsReplacementAnalyzer) emitFailover(sa *snapshot.Shard, leaderID *clustermetadatapb.ID, policy commonconsensus.DurabilityPolicy, cohort []*clustermetadatapb.ID, cause types.ProblemCode, description string) []types.Problem {
	if !recruitmentFeasible(policy, cohort, recruitableCohort(sa, cohort, nil)) {
		return a.blindOrStuck(sa, leaderID, cohort,
			fmt.Sprintf("Shard %s needs a new leader (%s) but cannot reach a sufficient recruitment quorum", sa.ShardRef, cause))
	}
	return a.shardProblem(sa, leaderID, cause, types.PriorityEmergency, a.factory.NewAppointLeaderAction(), description)
}

// causeIsConclusive reports whether a failover cause cannot be refuted by fresher
// health. A rule that names no leader is a durable consensus fact, and a
// resignation is the leader's own stated intent (or a durable shutdown tombstone),
// so neither depends on a possibly stale view. Every other cause is a guess from
// observed health, and the default for anything new is to verify it.
//
// TODO: a rule whose non-revoked members can no longer satisfy its durability policy is
// just as conclusive, since revocations are durable. Add it once the analyzer checks that
// from recorded revocations alone, ahead of the liveness branches, and reports it as its
// own cause. Today LeaderUnreachableByCohort mixes revocations with observed disconnects.
func causeIsConclusive(cause types.ProblemCode) bool {
	return cause == types.ProblemLeaderUnspecified || cause == types.ProblemLeaderResigned
}

// emitInconclusive handles a leader we can neither confirm healthy nor convict. It
// never fails over; it emits an alert-only problem describing why we can't tell:
// blind (no cohort health) → NoHealthyCohortMembers; a must-replace leader with no
// recruitment quorum → ShardStuck; otherwise a recoverable-but-unconfirmed cohort →
// LeaderHealthUnknown (a warning: the leader may be fine, we just lack conclusive
// evidence). Transient at cold start; persistent means orch has lost sight of the
// leader with an ambiguous cohort.
//
// TODO(propagation): the progress axis will further split LeaderHealthUnknown into
// ShardWritesBlockedOnPropagation when a quorum is catching up but not yet current.
func (a *LeaderNeedsReplacementAnalyzer) emitInconclusive(sa *snapshot.Shard, leaderID *clustermetadatapb.ID, policy commonconsensus.DurabilityPolicy, cohort []*clustermetadatapb.ID) []types.Problem {
	if recruitmentFeasible(policy, cohort, recruitableCohort(sa, cohort, nil)) {
		return a.shardProblem(sa, leaderID, types.ProblemLeaderHealthUnknown, types.PriorityNormal, a.factory.NewAlertOnlyAction(),
			fmt.Sprintf("Shard %s leader health is unknown: orch cannot confirm it is serving a quorum nor that its cohort is cut off from it", sa.ShardRef))
	}
	return a.blindOrStuck(sa, leaderID, cohort,
		fmt.Sprintf("Shard %s cannot confirm leader progress and cannot reach a sufficient recruitment quorum", sa.ShardRef))
}

// blindOrStuck returns the alert-only problem for an infeasible failover: no usable
// health of any cohort member → NoHealthyCohortMembers (blind); otherwise a sub-quorum
// cohort → ShardStuck (with stuckDescription). Shared by emitFailover/emitInconclusive.
func (a *LeaderNeedsReplacementAnalyzer) blindOrStuck(sa *snapshot.Shard, leaderID *clustermetadatapb.ID, cohort []*clustermetadatapb.ID, stuckDescription string) []types.Problem {
	if !hasUsableShardHealth(sa, cohort) {
		return a.shardProblem(sa, leaderID, types.ProblemNoHealthyCohortMembers, types.PriorityEmergency, a.factory.NewAlertOnlyAction(),
			fmt.Sprintf("Shard %s has no healthy cohort members: no initialized pooler has a fresh, valid health report, so the leader cannot be judged", sa.ShardRef))
	}
	return a.shardProblem(sa, leaderID, types.ProblemShardStuck, types.PriorityEmergency, a.factory.NewAlertOnlyAction(), stuckDescription)
}

// atRiskProblem builds the ShardAtRisk warning. It is ScopePooler (anchored to the
// healthy leader) and PriorityNormal — deliberately NOT shard-wide/emergency — so
// it does not suppress the replica recoveries (standby adds) that resolve the risk.
func (a *LeaderNeedsReplacementAnalyzer) atRiskProblem(sa *snapshot.Shard, leaderID *clustermetadatapb.ID, description string) []types.Problem {
	return []types.Problem{{
		Code:           types.ProblemShardAtRisk,
		CheckName:      a.Name(),
		PoolerID:       leaderID,
		ShardRef:       sa.ShardRef,
		Description:    description,
		Priority:       types.PriorityNormal,
		Scope:          types.ScopePooler,
		DetectedAt:     sa.Now,
		RecoveryAction: a.factory.NewAlertOnlyAction(),
	}}
}

// promotionInProgressProblem reports that the shard accepts no writes until the
// leader's promotion finishes, while failover is held off for it. It is ScopePooler
// for the same reason as atRiskProblem.
func (a *LeaderNeedsReplacementAnalyzer) promotionInProgressProblem(sa *snapshot.Shard, leaderID *clustermetadatapb.ID, ruleCreatedAt time.Time) []types.Problem {
	return []types.Problem{{
		Code:      types.ProblemLeaderPromotionInProgress,
		CheckName: a.Name(),
		PoolerID:  leaderID,
		ShardRef:  sa.ShardRef,
		Description: fmt.Sprintf("Leader %s is promoting and the shard accepts no writes until it finishes; failover suppressed (rule age %s)",
			topoclient.ComponentIDString(leaderID), sa.Now.Sub(ruleCreatedAt).Round(time.Second)),
		Priority:       types.PriorityNormal,
		Scope:          types.ScopePooler,
		DetectedAt:     sa.Now,
		RecoveryAction: a.factory.NewAlertOnlyAction(),
	}}
}

// leaderReplacementCause returns one of three verdicts: healthy (cause=="",
// inconclusive==false), replace (cause!=""), or inconclusive (cause=="",
// inconclusive==true — can neither confirm healthy nor conclusively convict; the
// caller must NOT treat it as healthy). The cause follows the first-hand vs
// observer-derived principle (see the leader problem docs in the types package).
func (a *LeaderNeedsReplacementAnalyzer) leaderReplacementCause(
	sa *snapshot.Shard,
	cohort []*clustermetadatapb.ID,
	leaderID *clustermetadatapb.ID,
	leaderLive bool,
	policy commonconsensus.DurabilityPolicy,
) (cause types.ProblemCode, description string, inconclusive bool) {
	// First-hand, authoritative intent to step down — act immediately, bypassing
	// progress/liveness signals. intendedLeaderHasResigned is the fast path (the leader's
	// REQUESTING_DEMOTION/INELIGIBLE health broadcast); the SHUTDOWN tombstone is the
	// durable fallback for when that ephemeral broadcast is lost.
	// TODO: after a failed attempt, first-hand causes wait the same recruitment backoff
	// as the rest; they could skip it (intent doesn't flap; multi-orch safety is the
	// Recruit CAS), cutting the write outage.
	if intendedLeaderHasResigned(sa) || intendedLeaderShutdownTombstoned(sa, leaderID) {
		return types.ProblemLeaderResigned,
			fmt.Sprintf("Leader for shard %s is stepping down", sa.ShardRef), false
	}

	// A live leader whose postgres is in recovery (a STANDBY) cannot accept writes:
	// the consensus rule names it leader but its postgres never left recovery. It
	// answers pg_isready continuously, so without this guard it would pass BOTH the
	// healthy fast-path below and the anti-flap grace (running + recently-ready)
	// forever — masking the absence of a writable primary and emitting only an
	// alert-only ShardAtRisk instead of routing to failover. Convict it so a real
	// primary is promoted. Placed before both healthy verdicts to guard the whole
	// live-leader path. (PROMOTING is handled upstream by inPromotionGrace; transient
	// non-ready states are handled by the anti-flap timeout — see intendedLeaderInRecovery.)
	//
	// TODO: this is a tactical guard. We are not yet verifying that the leader is
	// non-revoked on the highest intended coordinator term, so this protects against a
	// Promote() RPC that was never received. The durable fix is on the pooler side: a
	// pooler that knows it should be acting as leader would detect in its postgres
	// monitor that it is in recovery mode and publish that it needs to resign
	// leadership — replace this guard once that lands.
	if leaderLive && intendedLeaderInRecovery(sa) {
		return types.ProblemLeaderUnhealthy,
			fmt.Sprintf("Leader for shard %s is reachable but its postgres is in recovery (not a primary)", sa.ShardRef), false
	}

	// Healthy and serving as a postgres primary — but still check the
	// quorum-commit backstop before calling it healthy.
	if leaderLive && intendedLeaderPostgresReady(sa) {
		return a.quorumCommitStuckCause(sa, cohort, leaderID, policy)
	}

	if leaderLive {
		// First-hand: we observe the leader and its own postgres is not ready.
		// Anti-flap: treat as healthy while the process is alive and postgres
		// responded within the response window; once it lapses, a wedged postgres
		// must not block failover forever. (Interim guard, replaced by the LSN
		// progress signal when LeaderQuorumWritesStalled lands.)
		// TODO: known bug (leader_decisions.golden): should keep holding with an
		// alert while the promotion runs, then replace the leader once it has run
		// too long; today the alert stops after the hold, and a promoting postgres
		// keeps answering within the response window, so a hung Promote is waited
		// on with no limit.
		if intendedLeaderPostgresRunning(sa) {
			threshold := sa.AvailabilityPolicy.LeaderPostgresResponseThreshold
			lastReady := intendedLeaderLastPostgresReadyTime(sa)
			if !lastReady.IsZero() && sa.Now.Sub(lastReady) <= threshold {
				return "", "", false
			}
		}
		return types.ProblemLeaderUnhealthy,
			fmt.Sprintf("Leader for shard %s is reachable but its postgres is unhealthy", sa.ShardRef), false
	}

	// Observer-derived: we hold no fresh healthy observation of the leader, so we
	// judge it through its cohort's evidence — three outcomes:
	vouching, cutOff := a.classifyCohortReachability(sa, cohort, leaderID)

	// NEGATIVE — followers conclusively cut off are sufficient to revoke the term: the
	// members not cut off (including the leader) can no longer satisfy the policy.
	// "Cut off" is an observation, not a TermRevocation. Mirrors the recruitment-
	// feasibility gate: same conclusive revocation to detect the failure as to act.
	if revocationSufficient(policy, cohort, cutOff) {
		return types.ProblemLeaderUnreachableByCohort,
			fmt.Sprintf("Leader for shard %s is unreachable by a durability-sufficient set of its cohort", sa.ShardRef), false
	}

	// POSITIVE — a durability-sufficient set streaming from the leader proves it alive
	// (you cannot stream from a dead primary) and serving a quorum → healthy, subject
	// to the same quorum-commit backstop as the first-hand healthy branch above. One
	// streaming follower plus the leader itself can be the quorum.
	if policy.SatisfiedBy(vouching) == nil {
		return a.quorumCommitStuckCause(sa, cohort, leaderID, policy)
	}

	// NEITHER — inconclusive, NOT healthy: we may simply not have looked long enough
	// (a freshly (re)started orch, or followers mid-reconnect).
	// TODO: known bugs (leader_decisions.golden): should replace the leader
	// when no quorum of its followers can confirm its writes (for example one
	// cut off, one streaming from another primary), or when a revocation set
	// of followers has revoked its term; should alert LeaderHealthUnknown, not
	// ShardStuck, when too few followers report a problem to prove the shard
	// is stuck.
	return "", "", true
}

// revocationSufficient reports whether a set of cohort members leaving the leader is
// enough to revoke its term: the members NOT in that set can no longer independently
// satisfy the durability policy. Dual of CheckSufficientRecruitment's revocation
// check — "sufficient to revoke" means the complement cannot form a quorum, NOT that
// the set itself is a quorum (those coincide only for strict-majority policies).
func revocationSufficient(policy commonconsensus.DurabilityPolicy, cohort, cutOff []*clustermetadatapb.ID) bool {
	cutKeys := make(map[topoclient.ComponentID]struct{}, len(cutOff))
	for _, m := range cutOff {
		cutKeys[topoclient.ComponentIDString(m)] = struct{}{}
	}
	remaining := make([]*clustermetadatapb.ID, 0, len(cohort))
	for _, m := range cohort {
		if _, ok := cutKeys[topoclient.ComponentIDString(m)]; !ok {
			remaining = append(remaining, m)
		}
	}
	return policy.SatisfiedBy(remaining) != nil
}

// followerLeaderRelation answers "is this follower connected to the leader?" from a
// follower's fresh health — one of four conclusions.
type followerLeaderRelation int

const (
	// relationUnaware: we can't conclude anything. No fresh observation, the follower's
	// highest intended rule doesn't name this leader, or (past the grace) it isn't even
	// configured to follow it.
	relationUnaware followerLeaderRelation = iota
	// relationAdapting: it learned of this leader only within the connect grace, so its
	// not-yet-connected state is inconclusive — give it time.
	relationAdapting
	// relationConnected: actively streaming from the leader → proves it alive.
	relationConnected
	// relationCutOff: wants to be connected (configured, past the grace) yet is not
	// streaming → conclusive evidence it cannot reach the leader.
	relationCutOff
)

// classifyFollowerToLeader answers "is this follower connected to the leader?".
// RecruitBlockedUntil is deliberately not consulted: a blocked recruit is still
// pointed at the leader and can report it unreachable — recruitability is a
// feasibility concern (recruitableCohort), not detection.
func (a *LeaderNeedsReplacementAnalyzer) classifyFollowerToLeader(sa *snapshot.Shard, pa *multiorchdatapb.PoolerHealthState, leaderID *clustermetadatapb.ID, primaryHost string, primaryPort int32) followerLeaderRelation {
	if !observationFresh(pa, sa.Now, sa.AvailabilityPolicy.FollowerStreamFreshness) {
		return relationUnaware
	}
	if followerStreamingFromLeader(sa, pa, primaryHost, primaryPort) {
		return relationConnected
	}
	// Not streaming. Does it know it should be following THIS leader? Its highest intended
	// rule may come from its replication primary, not only its own WAL position.
	rule := commonconsensus.NewRuleTransition(
		commonconsensus.HighestIntendedRule([]*clustermetadatapb.ConsensusStatus{pa.GetConsensusStatus()})).PossiblyUndecidedRule()
	if !commonconsensus.RuleNamesLeader(rule, leaderID) {
		return relationUnaware
	}
	if created := rule.GetCreationTime(); created == nil || sa.Now.Sub(created.AsTime()) <= sa.AvailabilityPolicy.ConnectReplicasToNewLeaderGrace {
		return relationAdapting
	}
	if !replicaConfiguredForLeader(pa, primaryHost, primaryPort) {
		return relationUnaware // knows the leader, had time, but isn't pointed at it
	}
	return relationCutOff
}

// freshestQuorumCommitTs returns the most recent quorum_commit_ts known for
// this shard. quorum_commit_ts names one leader-authored fact, not
// independent per-member values, so any source that has a fresh copy is
// valid proof — including the leader's own (always >= any follower's replica,
// since replication only adds delay) and a non-cohort observer's.
//
// TODO: verify a report's heartbeat leader_id matches leaderID (fencing-gap misattribution risk).
func freshestQuorumCommitTs(sa *snapshot.Shard) *timestamppb.Timestamp {
	freshest := sa.IntendedLeaderHealth().GetStatus().GetPrimaryStatus().GetQuorumCommitTs()
	for _, pa := range sa.Poolers {
		if pa == nil {
			continue
		}
		ts := pa.GetStatus().GetReplicationStatus().GetQuorumCommitTs()
		if ts == nil {
			continue
		}
		if freshest == nil || ts.AsTime().After(freshest.AsTime()) {
			freshest = ts
		}
	}
	return freshest
}

// receiveLsnStillAdvancing reports whether a durability-sufficient set of the
// cohort has a recent last_receive_lsn_advance_time from the candidate leader
// specifically — evidence, during an undecided promotion (see
// quorumCommitStuckCause), that a quorum-commit stall is backlog-draining
// rather than a genuine halt. Unlike raw LSN, last_receive_lsn_advance_time
// only moves via live streaming (never restore_command replay), so it can't
// be spoofed by archive replay. Gated on replicaConfiguredForLeader so WAL
// advance from an unrelated primary can't stand in as evidence of this
// leader's health.
func (a *LeaderNeedsReplacementAnalyzer) receiveLsnStillAdvancing(sa *snapshot.Shard, cohort []*clustermetadatapb.ID, leaderID *clustermetadatapb.ID, policy commonconsensus.DurabilityPolicy) bool {
	leader := sa.IntendedLeaderHealth()
	if leader == nil {
		return false
	}
	primaryHost, primaryPort := leaderEndpoint(leader)

	leaderKey := topoclient.ComponentIDString(leaderID)
	var vouching []*clustermetadatapb.ID
	for _, member := range cohort {
		if topoclient.ComponentIDString(member) == leaderKey {
			continue
		}
		pa := sa.PoolerHealth(member)
		if pa == nil || !replicaConfiguredForLeader(pa, primaryHost, primaryPort) {
			continue
		}
		ts := pa.GetStatus().GetReplicationStatus().GetLastReceiveLsnAdvanceTime()
		if ts != nil && sa.Now.Sub(ts.AsTime()) <= sa.AvailabilityPolicy.FollowerStreamFreshness {
			vouching = append(vouching, member)
		}
	}
	if len(vouching) == 0 {
		return false
	}
	// A quorum-sufficient set actively receiving fresh WAL proves the leader
	// itself is generating and streaming it right now, so it vouches too —
	// same self-vouching inference as classifyCohortReachability.
	vouching = append(vouching, leaderID)
	return policy.SatisfiedBy(vouching) == nil
}

// quorumCommitStuckCause checks the LeaderQuorumWritesStalled backstop: the leader looks
// healthy but quorum commits have stalled even though replicas can still
// show raw LSN progress (they replay WAL ahead of the primary's own
// synchronous-quorum ack). Absence of evidence must not convict, so this is
// healthy (cause=="") when no pooler has reported a quorum_commit_ts yet.
//
// TODO: known bug (leader_decisions.golden): should alert LeaderHealthUnknown,
// not ShardStuck, when too few followers report a problem to prove the shard
// is stuck. Treat a stall as proven only when a freshly seen revocation set
// reports it.
func (a *LeaderNeedsReplacementAnalyzer) quorumCommitStuckCause(sa *snapshot.Shard, cohort []*clustermetadatapb.ID, leaderID *clustermetadatapb.ID, policy commonconsensus.DurabilityPolicy) (types.ProblemCode, string, bool) {
	freshest := freshestQuorumCommitTs(sa)
	if !consensus.QuorumCommitStale(freshest, sa.Now, sa.AvailabilityPolicy.QuorumCommitStaleAfter) {
		return "", "", false
	}
	// A DECIDED rule already proves a quorum-acked commit succeeded under this
	// leadership (the commit that decides it is itself quorum-gated), so the
	// backlog-draining excuse only applies while still undecided.
	// TODO: known bug (leader_decisions.golden): should replace the leader once
	// its own rule change has stayed undecided too long; today that excuses
	// stalled writes forever.
	if !sa.HighestIntendedRule().IsDecided() && a.receiveLsnStillAdvancing(sa, cohort, leaderID, policy) {
		return "", "", false
	}
	return types.ProblemLeaderQuorumWritesStalled,
		fmt.Sprintf("Leader for shard %s appears healthy but quorum commits have not advanced in over %s", sa.ShardRef, sa.AvailabilityPolicy.QuorumCommitStaleAfter), false
}

// classifyCohortReachability sorts cohort followers by their relation to the leader,
// collecting the two conclusive sets: `vouching` (connected → proves the leader alive)
// and `cutOff` (conclusively unable to reach it). Adapting/unaware followers land in
// neither — their silence is not evidence. The leader is appended to `vouching` once
// any follower streams from it (you cannot stream from a dead primary), so it counts
// toward the vouching quorum but never toward the cut-off set.
func (a *LeaderNeedsReplacementAnalyzer) classifyCohortReachability(sa *snapshot.Shard, cohort []*clustermetadatapb.ID, leaderID *clustermetadatapb.ID) (vouching, cutOff []*clustermetadatapb.ID) {
	leader := sa.IntendedLeaderHealth()
	if leader == nil {
		// No leader identity to check followers against — no evidence either way.
		return nil, nil
	}
	primaryHost, primaryPort := leaderEndpoint(leader)
	leaderKey := topoclient.ComponentIDString(leaderID)

	for _, member := range cohort {
		if topoclient.ComponentIDString(member) == leaderKey {
			// Skip the leader: a live leader would have been judged by its own health
			// above, so here we provisionally assume it alive and let the cohort's
			// evidence confirm (vouch) or revoke that. It vouches for itself below.
			continue
		}
		pa := sa.PoolerHealth(member)
		if pa == nil {
			continue
		}
		switch a.classifyFollowerToLeader(sa, pa, leaderID, primaryHost, primaryPort) {
		case relationConnected:
			vouching = append(vouching, member)
		case relationCutOff:
			cutOff = append(cutOff, member)
		case relationAdapting, relationUnaware:
			// no conclusive evidence either way
		}
	}
	if len(vouching) > 0 {
		vouching = append(vouching, leaderID)
	}
	return vouching, cutOff
}

// cohortWithout returns the cohort members other than exclude (all of them,
// regardless of reachability) — used to ask what recruitment would be possible if
// every member were reachable.
func cohortWithout(cohort []*clustermetadatapb.ID, exclude *clustermetadatapb.ID) []*clustermetadatapb.ID {
	excludeKey := topoclient.ComponentIDString(exclude)
	out := make([]*clustermetadatapb.ID, 0, len(cohort))
	for _, m := range cohort {
		if topoclient.ComponentIDString(m) != excludeKey {
			out = append(out, m)
		}
	}
	return out
}

// cohortSatisfying returns the outgoing-cohort members (minus exclude, if
// non-nil) whose rider passes pred. Shared by freshInitializedCohort and
// recruitableCohort, which differ only in which question pred asks.
func cohortSatisfying(sa *snapshot.Shard, cohort []*clustermetadatapb.ID, exclude *clustermetadatapb.ID, pred func(*multiorchdatapb.PoolerHealthState) bool) []*clustermetadatapb.ID {
	excludeKey := topoclient.ComponentIDString(exclude)
	var satisfying []*clustermetadatapb.ID
	for _, m := range cohort {
		if exclude != nil && topoclient.ComponentIDString(m) == excludeKey {
			continue
		}
		pa := sa.PoolerHealth(m)
		if pa == nil {
			continue
		}
		if pred(pa) {
			satisfying = append(satisfying, m)
		}
	}
	return satisfying
}

// freshInitializedCohort returns the outgoing-cohort members we currently
// have a fresh, initialized observation for — i.e. members whose report is
// usable evidence, regardless of whether they could actually be recruited
// (see freshAndInitialized's doc). Used only to judge "do we have any
// trustworthy signal at all," not recruitment feasibility.
func freshInitializedCohort(sa *snapshot.Shard, cohort []*clustermetadatapb.ID, exclude *clustermetadatapb.ID) []*clustermetadatapb.ID {
	return cohortSatisfying(sa, cohort, exclude, func(pa *multiorchdatapb.PoolerHealthState) bool {
		return freshAndInitialized(pa, sa.Now, sa.AvailabilityPolicy.ObservationFreshness)
	})
}

// recruitableCohort returns the outgoing-cohort members that are currently
// recruitable — the set we could use to establish a new rule. Recruitment
// forms the new term from the *outgoing cohort*, so membership is the rule's
// cohort intersected with recruitable poolers (CheckSufficientRecruitment
// also requires recruited ⊆ cohort). If exclude is non-nil that member is
// omitted — used to ask "could we recover if the leader were lost?" for the
// ShardAtRisk check.
func recruitableCohort(sa *snapshot.Shard, cohort []*clustermetadatapb.ID, exclude *clustermetadatapb.ID) []*clustermetadatapb.ID {
	return cohortSatisfying(sa, cohort, exclude, func(pa *multiorchdatapb.PoolerHealthState) bool {
		return recruitable(pa, sa.Now, sa.AvailabilityPolicy.ObservationFreshness)
	})
}

// hasUsableShardHealth reports whether orch has at least one fresh, valid,
// initialized observation of a shard pooler to reason from. Without one, orch is
// blind: its view of the rule/leader comes only from stale health, so it must not
// convict the leader (see emitFailover, which reports NoHealthyCohortMembers then).
// This asks freshness/initialization, not recruitability — a draining or
// recruit-blocked pooler's report is still real, trustworthy evidence; it just
// can't win a Recruit round (see freshAndInitialized vs recruitable).
//
// This is exactly freshInitializedCohort being non-empty: the leader is itself a
// cohort member (the rule's CohortMembers includes it, which is why emitFailover
// recruits with exclude=nil), so a fresh leader already counts here.
func hasUsableShardHealth(sa *snapshot.Shard, cohort []*clustermetadatapb.ID) bool {
	return len(freshInitializedCohort(sa, cohort, nil)) > 0
}

// shardProblem builds the single shard-scoped problem this analyzer emits.
func (a *LeaderNeedsReplacementAnalyzer) shardProblem(sa *snapshot.Shard, leaderID *clustermetadatapb.ID, code types.ProblemCode, priority types.Priority, action types.RecoveryAction, description string) []types.Problem {
	return []types.Problem{{
		Code:           code,
		CheckName:      a.Name(),
		PoolerID:       leaderID,
		ShardRef:       sa.ShardRef,
		Description:    description,
		Priority:       priority,
		Scope:          types.ScopeShard,
		DetectedAt:     sa.Now,
		RecoveryAction: action,
		// Only consulted for actions that ask for a refresh; false for every other code.
		SkipPreRecheckRefresh: causeIsConclusive(code),
	}}
}
