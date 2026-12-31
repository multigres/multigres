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
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"time"

	commonbackup "github.com/multigres/multigres/go/common/backup"
	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/services/multipooler/internal/connpoolmanager"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"
	"github.com/multigres/multigres/go/tools/telemetry"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
)

// highestIntendedRule returns the highest-numbered rule this pooler knows of,
// combining the rule it has applied into its own position with the rule it was
// most recently told to follow via SetPrimary/Promote (consensusPromises's
// recorded ReplicationPrimary). A standby told of a newer leader before its own
// position advances still reads the newer rule. Returns nil if neither source
// carries a rule.
//
// "Intended" is deliberately distinct from "committed": this ranks across both the
// committed position and the replication primary, so it can name a leader whose
// rule has not yet committed to local WAL.
//
// TODO: decisions that must be write-safe (e.g. admitting writes, advertising a
// rewind source) need the committed rule, not the highest *intended* rule — add a
// highestCommittedRule companion that reads only the committed position's rule
// so those callers don't act on not-yet-committed leadership.
//
// Both sources arrive as a single ConsensusStatus from getCachedConsensusStatus
// (in-memory only — no postgres query, so this stays side-effect free for the
// monitor's decision path; the cache is refreshed by discoverPostgresState's
// ObservePosition earlier in the same iteration). Ranking is delegated to
// commonconsensus.HighestIntendedRule — the same method the orchestrator uses to
// identify the shard leader — so the pooler and orch can never rank rules
// differently.
func (pm *MultipoolerManager) highestIntendedRule() *clustermetadatapb.RulePosition {
	return commonconsensus.HighestIntendedRule([]*clustermetadatapb.ConsensusStatus{
		pm.consensusMgr.CachedConsensusStatus(),
	})
}

// staleStandbyDemoteTarget returns the leader this pooler should restart as a
// standby of, for the case where consensus has moved on but postgres is still
// running as a primary on a deposed term. Returns nil unless there is a recorded
// primary with usable contact info, the recorded rule strictly outranks our
// applied position, the recorded leader is not us, the rule is not revoked, and
// the recorded leader has advertised that it is rewind-ready — without a target
// that is safe to rewind against we wait rather than restart blind (restarting a
// diverged primary as a standby of a not-yet-checkpointed leader would FATAL on
// our own un-replicated WAL).
func (pm *MultipoolerManager) staleStandbyDemoteTarget() *clustermetadatapb.PoolerAddress {
	rp := pm.consensusMgr.GetReplicationPrimary()
	if rp == nil {
		return nil
	}
	target := rp.GetPrimary()
	if target == nil || target.GetHost() == "" || target.GetPostgresPort() == 0 {
		return nil
	}
	// Defer the demote until the recorded leader is rewind-ready (it has
	// checkpointed onto its current timeline, relayed via SetPrimary). Leaving the
	// node running as a deposed (queryable) primary meanwhile avoids both downtime
	// and the FATAL of rewinding against a stale-timeline source.
	if !rp.GetRewindReady() {
		return nil
	}
	// The recorded leader is us: not a "superseded by another leader" case, so
	// there is nothing to demote toward.
	if leader := commonconsensus.PossiblyUndecidedRule(rp.GetPosition()).GetLeaderId(); leader != nil && pm.serviceID != nil &&
		leader.GetCell() == pm.serviceID.GetCell() && leader.GetName() == pm.serviceID.GetName() {
		return nil
	}
	// Only act when the replication primary's recorded rule position outranks
	// this pooler's own last locally-recovered position — that's the sign
	// that rewinding against it might actually help. A lower or equal
	// recorded position is stale relative to us and must not trigger a demote.
	if commonconsensus.CompareAuthority(rp.GetPosition(), pm.consensusMgr.Rules().CachedPosition().GetPosition()) <= 0 {
		return nil
	}
	// Don't race a mid-flight Recruit/Propose: skip a revoked rule.
	if commonconsensus.IsRuleRevoked(rp.GetPosition(), pm.consensusMgr.Promises().GetInconsistentRevocation()) {
		return nil
	}
	return target
}

// postgresState represents the state of PostgreSQL for monitoring.
//
// postgresReady is true when postgres is RUNNING and pg_isready passes —
// i.e. it is accepting connections. A node whose postgres is not ready has
// no replication running and cannot participate in write quorum.
type postgresState struct {
	pgctldAvailable  bool
	dirInitialized   bool
	postgresRunning  bool
	postgresReady    bool
	backupsAvailable bool
	// backupsUnusable is true when the repository holds no usable backup and must
	// not be reset: backups none of which is a complete one of this shard, a stanza
	// without an unfinished-bootstrap marker, or an archive that a live shard may use.
	backupsUnusable bool
	// connInfo is the standby's primary_conninfo (parsed + redacted), read once
	// per tick in discoverPostgresState so the monitor's decision paths can reuse
	// it without re-querying. Nil when not running as a standby or when the read
	// or parse failed this tick.
	connInfo                 *multipoolermanagerdatapb.PrimaryConnInfo
	pgMode                   pgmode.Mode
	bootstrapSentinelPresent bool
	// rewindSentinelPresent is true when a pg_rewind sentinel is on disk, meaning a
	// prior rewind did not verifiably complete (see rewind_sentinel.go). It is the
	// durable, restart-surviving signal that the data directory may be
	// half-rewound; the monitor uses it to force the rewind-repair path rather than
	// starting postgres on it, and to keep the unrecoverable classifier counting
	// even when postgres appears "running" (the false-healthy waiting-for-WAL state).
	rewindSentinelPresent bool
	// rewindAttemptPresent is true when a rewind attempt marker is on disk: a
	// mutating pg_rewind was launched and its outcome has not been settled yet. It
	// holds even when suspectedDivergence is already set, so the monitor settles the
	// attempt before it starts postgres on a directory that may have been modified.
	rewindAttemptPresent bool
	// rewindTaintedPresent is true when the rewind taint marker is on disk: a
	// pg_rewind modified the data directory and did not complete. Durable across
	// restarts; the monitor quarantines the node rather than rewinding or starting.
	rewindTaintedPresent bool
	// restoreSentinelPresent is true when a restore sentinel is on disk, meaning a
	// prior pgBackRest restore did not complete (see restore_sentinel.go). The
	// data directory may be a partial restore that already contains PG_VERSION;
	// the monitor uses the sentinel to force the restore path rather than starting
	// postgres on it.
	restoreSentinelPresent bool
	// rewindSourceReady is true when this pooler is a primary whose last completed
	// checkpoint is on its current running timeline, so it is safe to pg_rewind
	// from. False on standbys. Probed only while a rewind-ready advertisement is
	// pending (RewindReadyPending); otherwise set true without probing, so it is
	// meaningful only to shouldMarkRewindReady.
	rewindSourceReady bool
}

// postgresStateEqual reports whether two postgresState values are identical.
func postgresStateEqual(a, b postgresState) bool {
	return a.pgctldAvailable == b.pgctldAvailable &&
		a.dirInitialized == b.dirInitialized &&
		a.postgresRunning == b.postgresRunning &&
		a.postgresReady == b.postgresReady &&
		a.backupsAvailable == b.backupsAvailable &&
		a.backupsUnusable == b.backupsUnusable &&
		a.pgMode == b.pgMode &&
		a.bootstrapSentinelPresent == b.bootstrapSentinelPresent &&
		a.rewindSentinelPresent == b.rewindSentinelPresent &&
		a.rewindAttemptPresent == b.rewindAttemptPresent &&
		a.rewindTaintedPresent == b.rewindTaintedPresent &&
		a.restoreSentinelPresent == b.restoreSentinelPresent &&
		a.rewindSourceReady == b.rewindSourceReady
}

// defaultRemedialActionTimeout bounds most monitor remedial actions so a hung
// pgctld/postgres call can't hold the action lock forever, blocking every
// other actionLock consumer (GracefulShutdown, SetPrimary, Recruit, ...). The
// monitor's own per-tick ctx (from timer.PeriodicRunner) has no deadline of
// its own — it is only cancelled when the runner stops — so without this,
// a wedged call here has no ceiling at all. monitorPostgresIteration applies
// this bound (via remedialActionTimeout) before calling takeRemedialAction, so
// a new action gets it for free unless it's added to remedialActionTimeouts.
const defaultRemedialActionTimeout = 30 * time.Second

// longRemedialActionTimeout is the override in remedialActionTimeouts for
// actions where truncating early has no benefit, or could leave things worse:
//   - Demoting a stale primary: nothing else depends on this pooler's
//     timeliness here, so there's no disruption risk in letting it take a while.
//   - Restarting-as-standby when a rewind may be involved: the destructive
//     stop -> pg_rewind -> restart sequence already gets its own generous
//     backstop once it actually starts (detachRewindOpContext /
//     rewindOperationTimeout in rpc_manager.go), detached from the caller's
//     ctx specifically so an RPC-triggered call doesn't inherit it. But the
//     monitor's own ctx has no bound at all going in, so the safe-to-abort
//     measurement phase that runs before that point (see restartAsStandbyLocked)
//     needs its own bound here — rewind runtime scales with retained pg_wal,
//     so this stays generous rather than fighting the operation for time.
const longRemedialActionTimeout = 15 * time.Minute

// remedialActionTimeouts overrides defaultRemedialActionTimeout for specific
// actions. An action absent from this map gets defaultRemedialActionTimeout —
// the safe, zero-effort default for a newly added action. See
// remedialActionTimeout.
//
// Restore/first-backup use their own operation-level budgets
// (commonbackup.RestoreTimeout/BackupTimeout) rather than
// longRemedialActionTimeout: Backup()/Restore() apply that same duration via
// their own context.WithTimeout, and a context's deadline can never be later
// than its parent's, so wrapping them in a shorter, independently-chosen
// outer bound would silently truncate their documented budget. Reusing the
// same constant here means the two can't drift apart again.
var remedialActionTimeouts = map[remedialAction]time.Duration{
	remedialActionDemoteStalePrimary: longRemedialActionTimeout,
	remedialActionRewindToLeader:     longRemedialActionTimeout,
	remedialActionRestoreFromBackup:  commonbackup.RestoreTimeout,
	remedialActionCreateFirstBackup:  commonbackup.BackupTimeout,
	// Promotion waits for the end-of-recovery checkpoint, which can take a while
	// on a freshly restored node, and a static leader has no one else waiting.
	remedialActionPromoteStaticLeader: longRemedialActionTimeout,
}

// remedialActionTimeout returns the timeout budget monitorPostgresIteration
// should apply before calling takeRemedialAction for action.
func remedialActionTimeout(action remedialAction) time.Duration {
	if t, ok := remedialActionTimeouts[action]; ok {
		return t
	}
	return defaultRemedialActionTimeout
}

// remedialAction represents actions the postgres monitor can take
type remedialAction int

const (
	remedialActionNone remedialAction = iota
	remedialActionStartPostgres
	remedialActionRestoreFromBackup
	remedialActionCreateFirstBackup
	remedialActionReapplyStandbyPolicy
	// remedialActionFixPrimaryConnInfo means postgres is in recovery and the
	// topology says REPLICA, but primary_conninfo doesn't match the primary
	// recorded in consensus.ConsensusPromises.ReplicationPrimary (the most recent
	// SetPrimary/Promote). Reconciles the GUC so this replica points at the right
	// primary regardless of how it got out of sync (failed SetPrimary apply,
	// hand edit, snapshot restore, etc.).
	remedialActionFixPrimaryConnInfo
	// remedialActionDemoteStalePrimary means consensus has named another leader
	// (the recorded rule outranks our applied position) but postgres is still
	// running as a primary on the deposed term. Restart as a standby of the
	// recorded leader, running pg_rewind to recover from any timeline divergence.
	remedialActionDemoteStalePrimary
	// remedialActionReconcileState means postgres agrees with the rule but the
	// StateManager's effective state has drifted from what we've observed: either
	// the pooler's role differs from the rule-derived role (or is still UNKNOWN at
	// boot), or the observed physical primary-ness differs from what components
	// last saw (postgres entered/left recovery without a role change). Reconcile
	// both in one Mutate: it transitions the serving components (query service,
	// replication tracker) and republishes the topology label + self-leadership.
	remedialActionReconcileState
	// remedialActionResignLeadership means the rule names us leader but postgres
	// is running as a standby. We do not self-promote; signal resignation so the
	// coordinator re-elects.
	remedialActionResignLeadership
	// remedialActionPromoteStaticLeader means this pooler is a static leader
	// (Config.StaticLeader) and postgres is running as a standby, for example
	// after the bootstrap restore. There is no coordinator to promote it, so the
	// pooler promotes itself, taking the place of the coordinator's Promote.
	remedialActionPromoteStaticLeader
	// remedialActionMarkRewindReady means this pooler is the non-resigned leader,
	// postgres has checkpointed onto its current timeline (rewindSourceReady), but
	// the published ReplicationPrimary has not yet advertised rewind_ready. Mark it
	// and broadcast so a diverged follower's recovery (orch's gated pg_rewind) can
	// proceed. Purely a state-publication step — no postgres mutation.
	remedialActionMarkRewindReady
	// remedialActionRewindToLeader means postgres is up as a standby but we suspect
	// its WAL diverged from the recorded leader, and that leader is now rewind-ready
	// (has checkpointed onto its current timeline). Rewind against it before it can
	// safely follow: restartAsStandbyLocked reads the recruit-position floor from
	// the live database, stops postgres, runs pg_rewind, and restarts as a standby.
	// Only fires while postgres is up (so the floor is readable) — a down node is
	// brought up "held" first (see startPostgres). Rate-limited with exponential
	// backoff so we don't thrash disruptive restarts.
	remedialActionRewindToLeader

	// remedialActionDisableRestoreCommand means restore_command is currently
	// set on a standby that must not be relying on the archive: either it is
	// a cohort member (only ever trusted to advance via streaming — see
	// consensus.ConsensusManager.IsPotentialCohortMember), or it is actively
	// streaming successfully and so has no need for archive catch-up. Recruit
	// already clears this at the moment a pooler becomes a cohort member, but
	// this is the ongoing, locally-driven backstop for anything that slips
	// past that (e.g. a hand edit, or a race with a concurrent rule change).
	//
	// Re-enabling restore_command for a stuck, non-cohort observer is a
	// deliberate follow-up, not implemented here: the only case handled today
	// is restore-from-backup leaving it enabled for a freshly-restored
	// observer (see WrapRestoreCommand).
	remedialActionDisableRestoreCommand

	// remedialActionMarkStandbyDiverged means postgres is up as a standby whose
	// primary_conninfo already points at the correctly-recorded leader, yet it has
	// been unable to stream from that leader for longer than
	// standbyStuckDivergenceThreshold. The most likely cause is timeline
	// divergence: the WAL receiver connects, gets FATAL, and exits, leaving
	// postgres up but not streaming. We conclude the WAL diverged and set
	// suspectedDivergence, which routes the next tick through
	// remedialActionRewindToLeader (a pg_rewind dry-run — cheap when there is no
	// divergence). This replaces orch's old explicit RewindToSource RPC: the
	// standby now self-heals a stuck-replica scenario without orch in the loop.
	remedialActionMarkStandbyDiverged

	// remedialActionMarkRewindInterrupted means a rewind sentinel is on disk (a
	// prior pg_rewind did not verifiably complete — typically the pod was killed
	// mid-rewind) but suspectedDivergence is not set. That in-memory flag does not
	// survive a process restart, so the on-disk sentinel is what re-establishes it:
	// we mark divergence so the node is never started/streamed on the possibly
	// half-rewound directory but instead routed through the rewind-repair path
	// (running node) or brought up "held" then rewound (down node). Purely sets the
	// flag; the rewind itself follows on a later tick via remedialActionRewindToLeader.
	// It also runs when a rewind attempt marker is on disk with the flag already set,
	// to settle the attempt before anything starts postgres on the directory.
	remedialActionMarkRewindInterrupted

	// remedialActionQuarantineTaintedRewind means a pg_rewind modified the data
	// directory and did not complete (the rewind taint marker is on disk). The
	// directory is a mix of old and new files: it must not be rewound again or
	// started, so the pooler is quarantined to be replaced from backup. See
	// rewind_sentinel.go.
	remedialActionQuarantineTaintedRewind

	// remedialActionDecideStuckProposal means the rule this primary leads is still a
	// proposal although a quorum holds it: whoever wrote it stopped before recording
	// the decision, for instance because its commit's wait was cancelled. Until it is
	// decided, no other rule change can be made without a promotion.
	remedialActionDecideStuckProposal

	// numRemedialActions must stay last; tests use it to cover every action.
	numRemedialActions
)

// String names the action for logs (the monitor's step).
func (a remedialAction) String() string {
	switch a {
	case remedialActionNone:
		return "none"
	case remedialActionStartPostgres:
		return "start-postgres"
	case remedialActionRestoreFromBackup:
		return "restore-from-backup"
	case remedialActionCreateFirstBackup:
		return "create-first-backup"
	case remedialActionReapplyStandbyPolicy:
		return "reapply-standby-policy"
	case remedialActionFixPrimaryConnInfo:
		return "fix-primary-conninfo"
	case remedialActionDemoteStalePrimary:
		return "demote-stale-primary"
	case remedialActionReconcileState:
		return "reconcile-state"
	case remedialActionResignLeadership:
		return "resign-leadership"
	case remedialActionPromoteStaticLeader:
		return "promote-static-leader"
	case remedialActionMarkRewindReady:
		return "mark-rewind-ready"
	case remedialActionRewindToLeader:
		return "rewind-to-leader"
	case remedialActionDisableRestoreCommand:
		return "disable-restore-command"
	case remedialActionMarkStandbyDiverged:
		return "mark-standby-diverged"
	case remedialActionMarkRewindInterrupted:
		return "mark-rewind-interrupted"
	case remedialActionQuarantineTaintedRewind:
		return "quarantine-tainted-rewind"
	case remedialActionDecideStuckProposal:
		return "decide-stuck-proposal"
	default:
		return fmt.Sprintf("unknown-%d", int(a))
	}
}

// standbyStuckDivergenceThreshold is the default for how long a standby must stay
// unable to stream from its correctly-recorded (and reachable) leader before the
// monitor concludes its WAL diverged and rewinds. It debounces transient
// reconnects (a brief WAL-receiver drop, a leader still finishing its
// post-promotion checkpoint) so a needless stop+rewind does not fire on a hiccup.
// The leader-liveness gate (see standbyStuckDiverged) already excludes the
// failover case, so this threshold need only outlast a transient reconnect, not a
// whole failover. The subsequent rewind is itself gated on the leader being
// rewind-ready and rate-limited by exponential backoff. Overridable via
// Config.StandbyStuckDivergenceThreshold (see stuckDivergenceThreshold).
const standbyStuckDivergenceThreshold = 10 * time.Second

// monitorPostgresIteration performs one iteration of PostgreSQL monitoring.
// Returns the discovered postgres state on success, or an error if the state
// could not be determined. The caller is responsible for transition detection
// and broadcasting health updates.
//
// This must not run forever: pm.pgMonitor (timer.PeriodicRunner) schedules
// the next tick only after this call returns, so a hung iteration stops all
// auto-recovery for this pooler, not just one check. noTimeoutCtx has no
// deadline of its own, so every blocking step below derives its own bound —
// and should reach for one of those bounded contexts, not noTimeoutCtx
// itself, unless it specifically needs to wait longer than they allow (see
// the actionLock.Acquire call below for the one case that does).
func (pm *MultipoolerManager) monitorPostgresIteration(noTimeoutCtx context.Context) (postgresState, error) {
	const (
		reasonPgctldUnavailable = "pgctld_unavailable"
		reasonPostgresRunning   = "postgres_running"
	)

	// Wait for manager to be ready
	if err := pm.checkReady(); err != nil {
		pm.logger.InfoContext(noTimeoutCtx, "MonitorPostgres: manager not ready yet") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		return postgresState{}, err
	}

	// Discover current state and decide on an action, bounded to
	// defaultRemedialActionTimeout. Kept alive (not re-derived) across the
	// post-lock re-check below, so detection and redetection share one 30s
	// budget rather than getting 30s each.
	discoverCtx, cancel := context.WithTimeout(telemetry.WithStep(noTimeoutCtx, "determine-action"), defaultRemedialActionTimeout)
	defer cancel()
	currentState, err := pm.discoverPostgresState(discoverCtx)
	if err != nil {
		// Log and skip this tick; the next iteration will retry. A persistent
		// failure keeps the error loud rather than silently triggering the wrong
		// remediation. pgctld unavailability gets its dedicated reason code so
		// the monitor's log-dedup path behaves as before.
		if !currentState.pgctldAvailable {
			pm.logger.ErrorContext(discoverCtx, "MonitorPostgres: pgctld unavailable", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			pm.pgMonitorLastLoggedReason = reasonPgctldUnavailable
		} else {
			// TODO: If we have errors detecting postgres state for long enough, maybe try restarting postgres
			// just in case? Could have been some kind of a fluke event like failing to create a socket file
			// that might be resolved by restarting.
			pm.logger.ErrorContext(discoverCtx, "MonitorPostgres: failed to discover state; skipping tick", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}
		return postgresState{}, err
	}

	// Refresh the migration serving gate from the replicated multigres.migration
	// table before the drift check reads it, so a shard still importing does not
	// serve. Runs on primary and standbys; outside any lock. Uses the bounded
	// discover context, with a shorter read deadline to leave time for remediation.
	holdCtx, cancelHold := context.WithTimeout(discoverCtx, time.Second)
	_ = pm.refreshMigrationHold(holdCtx) // use the cached hold on read failure
	cancelHold()

	// Determine what remediation is needed
	action := pm.determineRemedialAction(discoverCtx, currentState)
	if action == remedialActionNone {
		// No action needed - just log status
		if currentState.postgresRunning {
			pm.setMonitorReason(discoverCtx, reasonPostgresRunning, "MonitorPostgres: PostgreSQL is running")
			// Postgres is up and healthy with no rewind pending: any prior
			// divergence incident is over (recovered here or via SetPrimary/orch),
			// so clear the rewind backoff. This keeps the backoff incident-scoped —
			// a future, unrelated divergence starts fresh instead of inheriting a
			// stale (long) window. Gated on suspectedDivergence so a still-pending
			// rewind keeps its backoff.
			if !pm.consensusMgr.SuspectedDivergence() {
				pm.consensusMgr.ResetRewindBackoff()
			}
			// Postgres came up: the FATAL-loop streak (if any) is broken. This is
			// the common healthy path, which returns before reaching
			// trackRecoveryOutcome, so reset the classifier here too.
			pm.resetUnrecoverableTracking()
		}
		return currentState, nil
	}

	// Acquire action lock before taking remedial action, on noTimeoutCtx
	// rather than discoverCtx: another actionLock holder (GracefulShutdown,
	// SetPrimary, Recruit, ...) may legitimately need longer than that to
	// finish, and this wait shouldn't be cut short just because it's slow.
	lockCtx, err := pm.actionLock.Acquire(noTimeoutCtx, "MonitorPostgres")
	if err != nil {
		pm.logger.InfoContext(discoverCtx, "MonitorPostgres: failed to acquire action lock", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		return postgresState{}, err
	}
	defer pm.actionLock.Release(lockCtx)

	// Re-verify state and re-decide (conditions may have changed), still on
	// discoverCtx. If the lock wait ate the whole budget this fails fast with
	// a deadline-exceeded error; the next tick retries with a fresh one.
	currentState, err = pm.discoverPostgresState(discoverCtx)
	if err != nil {
		if !currentState.pgctldAvailable {
			pm.logger.ErrorContext(discoverCtx, "MonitorPostgres: pgctld unavailable after lock acquire", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			pm.pgMonitorLastLoggedReason = reasonPgctldUnavailable
		} else {
			pm.logger.ErrorContext(discoverCtx, "MonitorPostgres: failed to re-discover state after lock acquire; skipping tick", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}
		return postgresState{}, err
	}
	action = pm.determineRemedialAction(discoverCtx, currentState)

	// Take remedial action with lock held. lockCtx itself has no deadline, so
	// bound it here before calling in — this tick cannot run forever even if
	// takeRemedialAction's implementation later forgets to. Actions needing
	// more than the default get it via remedialActionTimeout/
	// remedialActionTimeouts, not by reaching past this bound.
	stepCtx := telemetry.WithStep(lockCtx, action.String())
	actionCtx, actionCancel := context.WithTimeout(stepCtx, remedialActionTimeout(action))
	actionErr := pm.takeRemedialAction(actionCtx, action, currentState)
	actionCancel()

	// Feed the unrecoverable-FATAL-loop classifier: a postgres that keeps
	// failing to start (or rewind/restore) for long enough is quarantined so it
	// gets replaced instead of spinning forever. Runs under the same action lock
	// so the quarantine record write is serialised with the rest of the tick.
	// Bounded like the rest of this tick: its own writes (record.Mutate,
	// SetCohortEligibility) are real etcd calls with no bound of their own.
	trackCtx, trackCancel := context.WithTimeout(stepCtx, defaultRemedialActionTimeout)
	pm.trackRecoveryOutcome(trackCtx, action, currentState, actionErr)
	trackCancel()

	return currentState, nil
}

// discoverPostgresState discovers the current state of PostgreSQL. Returns an
// error only when a probe fails in a way that leaves the state genuinely
// ambiguous (e.g. a sentinel stat failing for reasons other than NotExist);
// callers must refuse to take remedial action in that case. pgctld being
// unavailable is not such a case — it is represented as pgctldAvailable=false.
func (pm *MultipoolerManager) discoverPostgresState(ctx context.Context) (postgresState, error) {
	state := postgresState{}

	// A tainted data directory is unusable and the verdict is durable, so it needs
	// no pgctld to act on: check it first, and let it decide even when pgctld is
	// down. Without the verdict we cannot tell whether the directory may be started
	// or rewound, so an unreadable marker skips the tick.
	rewindTaintedPresent, err := pm.rewindTainted().present()
	if err != nil {
		return state, fmt.Errorf("check rewind taint marker: %w", err)
	}
	if rewindTaintedPresent {
		state.rewindTaintedPresent = true
		return state, nil
	}

	// Check if pgctld client is available
	if pm.pgctldClient == nil {
		return state, nil // All fields remain false
	}
	state.pgctldAvailable = true

	// Get status from pgctld. On failure return both the state (with
	// pgctldAvailable=false) and the error so the caller can log the
	// underlying cause while still reading the unavailability flag.
	statusResp, err := pm.pgctldClient.Status(ctx, &pgctldpb.StatusRequest{})
	if err != nil {
		state.pgctldAvailable = false
		return state, fmt.Errorf("pgctld status: %w", err)
	}

	// Keep the pool-capacity fallback seed fresh from pgctld's conf-derived
	// connection budget. Refreshed on every monitor tick (not just at
	// startup) because on a fresh cluster the data dir — and therefore the
	// values — only exist after multiorch bootstraps it, well after Init.
	// The stored budget carries only concrete values: a reserved-slot GUC
	// pgctld did not report (older pgctld, or a transient probe failure)
	// keeps its last known value rather than snapping back to the PostgreSQL
	// default, and the default applies only when the value was never known.
	if mc := statusResp.GetMaxConnections(); mc > 0 && pm.config.ConnPoolConfig != nil {
		budget := connpoolmanager.SeedConnectionBudget{
			MaxConnections:               int64(mc),
			SuperuserReservedConnections: constants.PgDefaultSuperuserReservedConnections,
			ReservedConnections:          constants.PgDefaultReservedConnections,
		}
		if prev := pm.config.ConnPoolConfig.SeedConnectionBudget(); prev != nil {
			budget.SuperuserReservedConnections = prev.SuperuserReservedConnections
			budget.ReservedConnections = prev.ReservedConnections
		}
		if v := statusResp.SuperuserReservedConnections; v != nil {
			budget.SuperuserReservedConnections = int64(*v)
		}
		if v := statusResp.ReservedConnections; v != nil {
			budget.ReservedConnections = int64(*v)
		}
		pm.config.ConnPoolConfig.SetSeedConnectionBudget(budget)
	}

	// Check if directory is initialized
	state.dirInitialized = (statusResp.Status != pgctldpb.ServerStatus_NOT_INITIALIZED)

	// Check if Postgres is running and ready to accept connections.
	state.postgresRunning = (statusResp.Status == pgctldpb.ServerStatus_RUNNING)
	state.postgresReady = state.postgresRunning && statusResp.Ready
	if state.postgresRunning {
		var err error
		state.pgMode, err = pm.postgresMode(ctx)
		if err != nil {
			// Postgres is running but we can't read its recovery mode, leaving the
			// role genuinely ambiguous. Acting on a guessed value is dangerous: a
			// guessed primary would make a healthy but momentarily-unqueryable replica
			// look like a stale primary and trigger a destructive demote (pg_rewind),
			// or flip the published writable bit on a guess. The probe returns
			// pgmode.Unknown on error, which never derives a writable role;
			// surface the error so the monitor skips remediation this tick and
			// retries, matching the bootstrap-sentinel handling below.
			return state, fmt.Errorf("determine recovery mode: %w", err)
		}

		// primary_conninfo is a standby concern: only the standby checks read it
		// (determineReplicationSettingsAction, standbyStuckDiverged), so a primary
		// does not query it.
		if !state.pgMode.OutOfRecovery() {
			if connInfoStr, err := pm.readPrimaryConnInfo(ctx); err != nil {
				pm.logger.WarnContext(ctx, "failed to determine primary_conninfo", "error", err)
			} else if connInfo, err := parseAndRedactPrimaryConnInfo(connInfoStr); err != nil || connInfo == nil {
				pm.logger.WarnContext(ctx, "failed to determine parse primary_conninfo", "error", err)
			} else {
				state.connInfo = connInfo
			}
		}

		// A primary is a rewind source only once it has checkpointed onto its
		// current timeline. Cheap to skip on standbys (rewindSourceReady would
		// return false anyway). Its only reader is shouldMarkRewindReady, which
		// acts only while a rewind-ready advertisement is pending
		// (RewindReadyPending), so the probe runs only then. Otherwise this primary
		// has already advertised readiness, which stays true until a promotion
		// makes it pending again, or it is a static leader with no followers to
		// advertise to: report it ready without probing, so the state the monitor
		// compares between ticks is unchanged.
		if state.pgMode.OutOfRecovery() && !pm.consensusMgr.RewindReadyPending() {
			state.rewindSourceReady = true
		} else if state.pgMode.OutOfRecovery() {
			ready, rrErr := pm.rewindSourceReady(ctx)
			if rrErr != nil {
				// Unlike isPrimary above, this is safe to leave best-effort: a failed
				// probe leaves rewindSourceReady=false, and that error defaults in the
				// fail-safe direction. The worst case is that other poolers don't yet
				// pick us as a pg_rewind source, which only delays their recovery — it
				// never triggers an action. So we warn and continue rather than failing
				// the whole tick (which would also block unrelated remediation).
				pm.logger.WarnContext(ctx, "failed to determine rewind-source readiness", "error", rrErr)
			} else {
				state.rewindSourceReady = ready
			}
		}
		// Refresh the cached consensus position from postgres so this iteration's
		// role decisions (highestIntendedRule / SelfConsensusRole read the cache)
		// converge on current state rather than lagging the periodic Status RPC that
		// otherwise refreshes it. If the position can't be read — postgres or the
		// multischema is unreadable (readCurrentRule errors when current_rule is
		// missing) — the role would rest on stale/absent consensus state, so surface
		// the error and let the monitor skip remediation this tick, matching the
		// isPrimary probe above.
		if _, err := pm.consensusMgr.Rules().ObservePosition(ctx); err != nil {
			return state, fmt.Errorf("refresh consensus position: %w", err)
		}
	}

	restoreSentinelPresent, err := pm.restoreSentinel().present()
	if err != nil {
		// An unreadable sentinel leaves the "was a restore interrupted?" question
		// ambiguous, so skip the tick rather than risk starting postgres on a
		// possibly partial restore.
		return state, fmt.Errorf("check restore sentinel: %w", err)
	}
	state.restoreSentinelPresent = restoreSentinelPresent

	// Check if backups are available: when the directory is not initialized, or
	// when it holds an interrupted restore (restore sentinel present, postgres
	// down), which takes the restore path too. A read failure here is unknown
	// state, not "no backups" — surface it so the monitor skips this tick
	// instead of bootstrapping a fresh stanza over a repository it cannot read
	// (e.g. a cipher-key mismatch), or counting a restore that cannot reach the
	// repository as a failed recovery attempt.
	if !state.dirInitialized || (state.restoreSentinelPresent && !state.postgresRunning) {
		repoState, err := pm.repositoryBackupState(ctx)
		if err != nil {
			return state, fmt.Errorf("check for complete backups: %w", err)
		}
		state.backupsAvailable = repoState == completeBackupAvailable
		state.backupsUnusable = repoState == noUsableBackup || repoState == unmarkedStanza || repoState == archiveInUse
		if state.backupsUnusable {
			pm.setMonitorReason(ctx, reasonBackupsUnusable,
				"MonitorPostgres: repository holds no usable backup and cannot be reset, not bootstrapping")
		}
	}

	sentinelPresent, err := pm.bootstrapSentinel().present()
	if err != nil {
		// We can't tell whether a stale sentinel needs handling. Surface as an
		// error so the monitor skips this tick; the operator should investigate.
		return state, fmt.Errorf("check bootstrap sentinel: %w", err)
	}
	state.bootstrapSentinelPresent = sentinelPresent

	rewindSentinelPresent, err := pm.rewindSentinel().present()
	if err != nil {
		// Same reasoning as the bootstrap sentinel: an unreadable sentinel leaves
		// the "was a rewind interrupted?" question ambiguous, so skip the tick
		// rather than risk starting postgres on a possibly half-rewound directory.
		return state, fmt.Errorf("check rewind sentinel: %w", err)
	}
	state.rewindSentinelPresent = rewindSentinelPresent

	rewindAttemptPresent, err := pm.rewindAttempt().present()
	if err != nil {
		// Without it we cannot tell whether a launched pg_rewind is still unsettled,
		// so skip the tick rather than start postgres on a possibly modified directory.
		return state, fmt.Errorf("check rewind attempt marker: %w", err)
	}
	state.rewindAttemptPresent = rewindAttemptPresent

	return state, nil
}

// setMonitorReason sets the current monitor state reason and logs on state changes.
// This avoids log spam during repeated monitor iterations with the same state.
func (pm *MultipoolerManager) setMonitorReason(ctx context.Context, reason, message string) {
	if pm.pgMonitorLastLoggedReason != reason {
		pm.logger.InfoContext(ctx, message)
		pm.pgMonitorLastLoggedReason = reason
	}
}

// expectedPrimaryConnInfo assembles the primary_conninfo this pooler should
// have when following the recorded primary at `target`, from the single set of
// authoritative inputs. It is the value the drift check compares the live
// conninfo against.
func (pm *MultipoolerManager) expectedPrimaryConnInfo(target *clustermetadatapb.PoolerAddress) *multipoolermanagerdatapb.PrimaryConnInfo {
	return pm.expectedPrimaryConnInfoAt(target.GetHost(), target.GetPostgresPort())
}

// expectedPrimaryConnInfoAt assembles the PrimaryConnInfo this pooler should use
// to follow the primary at (host, port) from the authoritative inputs: the
// replication user (connPoolMgr.PgUser(), falling back to the default superuser
// before the pool manager exists), this pooler's application_name
// (servicePoolerID), the database (connPoolMgr.PgDatabase(), the default postgres
// database before the pool manager exists), and the pgpass path (pgpassFilePath(), the ONLY read of
// pgpassPath). Both the write path (setPrimaryConnInfoLocked) and the drift
// check assemble their value here, so there is one source of truth for what the
// conninfo should contain.
func (pm *MultipoolerManager) expectedPrimaryConnInfoAt(host string, port int32) *multipoolermanagerdatapb.PrimaryConnInfo {
	user := constants.DefaultPostgresUser
	dbname := constants.DefaultPostgresDatabase
	if pm.connPoolMgr != nil {
		user = pm.connPoolMgr.PgUser()
		if db := pm.connPoolMgr.PgDatabase(); db != "" {
			dbname = db
		}
	}
	return &multipoolermanagerdatapb.PrimaryConnInfo{
		Host:            host,
		Port:            port,
		User:            user,
		ApplicationName: pm.servicePoolerID.AppName(),
		Passfile:        pm.pgpassFilePath(),
		Dbname:          dbname,
	}
}

// connInfoPointsAt reports whether actual's host/port target (host, port).
// actual may be nil (absent/unparsable conninfo), which never matches. Shared by
// the drift comparison and standbyStuckDiverged so the host/port equality lives
// in one place.
func connInfoPointsAt(actual *multipoolermanagerdatapb.PrimaryConnInfo, host string, port int32) bool {
	return actual != nil && actual.GetHost() == host && actual.GetPort() == port
}

// connInfoDrifted reports whether the live primary_conninfo (actual) differs
// from what this pooler should have (expected) in ANY managed field: host, port,
// user, application_name, passfile, and dbname. This is the single comparison site — a
// field added to the builder (buildPrimaryConnInfo) and to expectedPrimaryConnInfo
// must be compared here too or the round-trip test fails.
//
// actual may be nil (absent/unparsable conninfo), which is always drift when
// there is an expected value to reconcile toward.
//
// The passfile comparison is asymmetric: expected.Passfile is "" until
// pgpassPath is known, and setPrimaryConnInfoLocked cannot write a passfile in
// that state. Treating "" as "expect no passfile" would flag drift we can't fix
// and reconcile in a loop that keeps producing the same passwordless conninfo,
// so an unknown expected passfile is treated as a match (nothing to reconcile
// toward yet) regardless of what actual carries. This is the "only flag drift we
// can fix" guard.
func connInfoDrifted(actual, expected *multipoolermanagerdatapb.PrimaryConnInfo) bool {
	if actual == nil {
		return true
	}
	if !connInfoPointsAt(actual, expected.GetHost(), expected.GetPort()) {
		return true
	}
	if actual.GetUser() != expected.GetUser() {
		return true
	}
	if actual.GetApplicationName() != expected.GetApplicationName() {
		return true
	}
	if expected.GetPassfile() != "" && actual.GetPassfile() != expected.GetPassfile() {
		return true
	}
	// dbname uses the same "only flag drift we can fix" guard as passfile: an
	// empty expected dbname means "nothing to reconcile toward yet".
	if expected.GetDbname() != "" && actual.GetDbname() != expected.GetDbname() {
		return true
	}
	return false
}

// connInfoReconcileAllowed reports whether this pooler may reconcile
// primary_conninfo at all this tick, and if so returns the recorded primary
// address to reconcile toward. It is the "may we touch it?" predicate — every
// early-return gate, no comparison (that is connInfoDrifted):
//
//   - manual-stop: StopReplication set the flag, so setPrimaryConnInfoLocked
//     would refuse every rewrite until StartReplication clears it. Reconciling
//     anyway would fire the action on every tick and log a noisy
//     FAILED_PRECONDITION each time.
//   - no recorded primary: nothing to compare against (SetPrimary/Promote have
//     not run, or recorded no contact info).
//   - self-is-leader: the recorded rule names this pooler — primary-side case,
//     out of scope for replica-conninfo reconciliation.
//   - revoked rule: a Recruit that already advanced revoked_below_term has
//     deliberately cleared primary_conninfo; the cached primary is stale until
//     the next SetPrimary/Promote. Restoring conninfo to it would race the
//     in-flight Recruit/Promote and make Promote refuse with
//     "primary_conninfo is set".
//   - empty target: recorded primary has no host/port to point at.
func (pm *MultipoolerManager) connInfoReconcileAllowed() (*clustermetadatapb.PoolerAddress, bool) {
	if pm.walReceiverManuallyStopped.Load() {
		return nil, false
	}
	rp := pm.consensusMgr.GetReplicationPrimary()
	if rp == nil {
		return nil, false
	}
	target := rp.GetPrimary()
	if target == nil {
		return nil, false
	}
	if leader := commonconsensus.PossiblyUndecidedRule(rp.GetPosition()).GetLeaderId(); leader != nil &&
		leader.GetCell() == pm.serviceID.GetCell() && leader.GetName() == pm.serviceID.GetName() {
		return nil, false
	}
	if commonconsensus.IsRuleRevoked(rp.GetPosition(), pm.consensusMgr.Promises().GetInconsistentRevocation()) {
		return nil, false
	}
	if target.GetHost() == "" || target.GetPostgresPort() == 0 {
		return nil, false
	}
	return target, true
}

// isRecoveryAction reports whether a remedial action is an attempt to bring
// postgres back up. Only failures of these count toward the unrecoverable
// (FATAL-loop) verdict — a benign reconcile or a rewind-ready broadcast failing
// does not mean the node can't start.
func isRecoveryAction(action remedialAction) bool {
	switch action {
	case remedialActionStartPostgres, remedialActionRewindToLeader, remedialActionRestoreFromBackup:
		return true
	default:
		return false
	}
}

// resetUnrecoverableTracking clears the consecutive-failure streak. Called
// whenever postgres is observed running — the FATAL-loop, if there was one, is
// over. Touches only monitor-goroutine-local fields.
func (pm *MultipoolerManager) resetUnrecoverableTracking() {
	pm.unrecoverableFailedAttempts = 0
	pm.unrecoverableFirstFailureAt = time.Time{}
}

// trackRecoveryOutcome is the unrecoverable-FATAL-loop classifier. It runs once
// per monitor tick, under the action lock, after takeRemedialAction. It observes
// consecutive failed postgres recovery attempts (start/rewind/restore) and, once
// postgres has been continuously failing for longer than unrecoverableTimeout
// AND at least unrecoverableMinAttempts genuine attempts have failed, quarantines
// the pooler so it is replaced rather than looping forever.
//
// The timeout is the primary gate (operator-facing, independent of the monitor
// interval and of how long individual attempts take — a fast start-FATAL and a
// slow restore-failure are judged on the same wall-clock budget). The attempts
// floor guards the degenerate cases where few real attempts happened (a single
// hung attempt, sparse ticks).
//
// It deliberately does NOT fire for a postgres that is merely down transiently:
// a running postgres resets the streak, and only genuine failed recovery
// attempts (an action that tried and errored) advance it — a skipped start
// (restarts disabled), a benign reconcile, or a legitimately in-progress restore
// do not. This is what distinguishes "postgres momentarily down" from
// "unrecoverable".
func (pm *MultipoolerManager) trackRecoveryOutcome(ctx context.Context, action remedialAction, state postgresState, actionErr error) {
	// Classifier disabled (timeout 0): keep the pre-quarantine behaviour of
	// retrying indefinitely.
	if pm.unrecoverableTimeout <= 0 {
		return
	}

	// The verdict is latched on the record and only cleared by pod replacement
	// (a fresh manager). The classifier itself has nothing more to do once
	// quarantined — but the quarantine side effects are applied across several
	// steps (record write, cohort ineligibility, restart suppression) and any of
	// them can fail on the tick we first quarantine. In particular, if the
	// lifecycle status latched but SetCohortEligibility failed, the coordinator
	// would keep trying to recruit this node and the orchestrator would never
	// elect a new primary. Re-run the idempotent side effects each tick until
	// they fully apply; once cohort eligibility is INELIGIBLE there is genuinely
	// nothing left to do.
	if lifecycle := pm.record.Snapshot().GetLifecycleStatus(); lifecycle.GetStatus() == clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_QUARANTINED {
		if pm.consensusMgr.CohortEligibility() != clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE {
			pm.markPoolerQuarantinedLocked(ctx, lifecycle.GetReason())
		}
		return
	}

	// Postgres is up: the streak (if any) is broken — UNLESS a rewind sentinel is
	// present, in which case "up" is the false-healthy state a half-rewound node
	// reaches when it starts into recovery and then waits forever for WAL it cannot
	// fetch. Resetting there would let that node spin indefinitely without ever
	// being quarantined (the exact wedge this fix targets). While the sentinel is
	// present we fall through so the failed rewind-repair attempts keep counting.
	if state.postgresRunning && !state.rewindSentinelPresent {
		pm.resetUnrecoverableTracking()
		return
	}

	// Only a failed recovery attempt counts. Anything else (benign action,
	// skipped start, or a success that nonetheless left postgres reported down
	// this tick) is not evidence the node can't recover.
	if !isRecoveryAction(action) || actionErr == nil {
		return
	}

	now := pm.now()
	if pm.unrecoverableFailedAttempts == 0 {
		pm.unrecoverableFirstFailureAt = now
	}
	pm.unrecoverableFailedAttempts++

	minAttempts := pm.unrecoverableMinAttempts
	if minAttempts <= 0 {
		minAttempts = constants.DefaultUnrecoverableMinAttempts
	}
	elapsed := now.Sub(pm.unrecoverableFirstFailureAt)
	// Both gates must hold: enough real attempts AND long enough elapsed.
	if pm.unrecoverableFailedAttempts < minAttempts || elapsed < pm.unrecoverableTimeout {
		return
	}

	reason := fmt.Sprintf(
		"postgres failed to recover for %s across %d attempts (last error: %v)",
		elapsed.Round(time.Second),
		pm.unrecoverableFailedAttempts,
		actionErr,
	)
	pm.markPoolerQuarantinedLocked(ctx, reason)
}

// primaryConnInfoDiffersFromRecorded returns true when this pooler has been
// informed about a primary (via SetPrimary or Promote) and the live
// primary_conninfo in postgres has drifted from the value this pooler should
// have. It composes the two separated concerns: connInfoReconcileAllowed (may we
// reconcile at all?) and connInfoDrifted (did the value drift?). Returns false
// when reconciliation isn't allowed or when we couldn't read the GUC.
//
// Used by the postgres monitor to decide whether to trigger
// remedialActionFixPrimaryConnInfo on each tick.
//
// connInfo is the primary_conninfo already read into postgresState this tick; when
// non-nil it is compared directly, avoiding a redundant GUC read. Callers without
// a fresh state snapshot (e.g. the SetPrimary RPC path) pass nil, in which case
// the GUC is read here as before.
func (pm *MultipoolerManager) primaryConnInfoDiffersFromRecorded(ctx context.Context, connInfo *multipoolermanagerdatapb.PrimaryConnInfo) bool {
	target, ok := pm.connInfoReconcileAllowed()
	if !ok {
		return false
	}

	if connInfo == nil {
		// No pre-read snapshot (RPC path, or the tick's read failed): read the GUC.
		// Use a short deadline so a slow query never blocks the monitor tick.
		ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()
		connInfoStr, err := pm.readPrimaryConnInfo(ctx)
		if err != nil {
			// Conservative: don't trigger reconciliation we can't verify.
			return false
		}
		parsed, err := parseAndRedactPrimaryConnInfo(connInfoStr)
		if err != nil || parsed == nil {
			// Unparsable conninfo is itself drift worth fixing. (An empty GUC
			// parses to an all-empty PrimaryConnInfo, which drifts below.)
			return true
		}
		connInfo = parsed
	}
	return connInfoDrifted(connInfo, pm.expectedPrimaryConnInfo(target))
}

// reconcilePrimaryConnInfoToRecorded re-applies primary_conninfo so it points
// at the currently-recorded ReplicationPrimary. Callers detect drift via
// primaryConnInfoDiffersFromRecorded, which guarantees GetReplicationPrimary()
// has a valid target by the time this runs. logPrefix distinguishes the two
// call sites (the periodic monitor tick vs. an in-line SetPrimary reconcile)
// in logs.
//
// TODO: when suspectedDivergence=true (an unexpected demotion happened
// without a follow-up pg_rewind), just setting primary_conninfo is not
// enough — the WAL receiver will fail to start due to timeline divergence.
// Route through demoteStalePrimaryLocked instead, which runs pg_rewind
// dry-run (cheap when there's no divergence) before re-establishing
// replication. This would let both callers self-heal a stuck-replica
// scenario without waiting for orch's FixReplicationAction to issue a
// RewindToSource RPC.
func (pm *MultipoolerManager) reconcilePrimaryConnInfoToRecorded(ctx context.Context, logPrefix string) {
	target := pm.consensusMgr.GetReplicationPrimary().GetPrimary()
	pm.logger.InfoContext(ctx, logPrefix+": primary_conninfo drift detected; rewriting to recorded primary",
		"target_primary", target.GetId().GetName(),
		"target_host", target.GetHost(),
		"target_port", target.GetPostgresPort())
	if err := pm.setPrimaryConnInfoLocked(ctx, target.GetHost(), target.GetPostgresPort(),
		true /* stopReplicationBefore */, true /* startReplicationAfter */); err != nil {
		pm.logger.ErrorContext(ctx, logPrefix+": failed to reconcile primary_conninfo", "error", err)
	}
}

// determineRoleAction returns the action needed to align this pooler's role with
// the rule-derived intended role: demote a stale primary, resign when the rule
// names us leader but postgres is a standby, etc.
func (pm *MultipoolerManager) determineRoleAction(role commonconsensus.ConsensusRole, state postgresState) remedialAction {
	// Consensus role: not leader (follower/observer)
	// Postgres: PRIMARY
	// Diagnosis: Stale primary. We should restart as a replica, but we anticipate
	// having extra / phantom transactions so don't restart until we've been informed
	// the current leader to allow rewinding.
	if role != commonconsensus.ConsensusRoleLeader && state.pgMode.OutOfRecovery() {
		if pm.staleStandbyDemoteTarget() != nil {
			return remedialActionDemoteStalePrimary
		}
		return remedialActionNone
	}

	// Rule: LEADER
	// Postgres: STANDBY / RECOVERY MODE
	// Diagnosis: non-functioning primary. What to do next differs for a static
	// leader (self-promote) vs. a coordinated one (resign); see
	// consensus.ConsensusManager.LeaderInRecoveryAction.
	if role == commonconsensus.ConsensusRoleLeader && !state.pgMode.OutOfRecovery() {
		switch pm.consensusMgr.LeaderInRecoveryAction(state.pgMode) {
		case consensus.LeaderRecoveryActionSelfPromote:
			return remedialActionPromoteStaticLeader
		case consensus.LeaderRecoveryActionResign:
			return remedialActionResignLeadership
		default:
			return remedialActionNone
		}
	}

	// Re-fan the effective state to components if the last-applied one is stale
	// vs. what we now observe (recovery + the live consensus snapshot -> routing
	// role, plus serving status). This is what propagates a routing-role flip (the
	// committed rule landing after pg_promote, or a revocation) to the query
	// server's write gate, and completes a transient DRAINING. hasDrift reads the
	// consensus snapshot itself, so it and fixDrift derive from the same inputs.
	if pm.stateManager.hasDrift(state.pgMode, pm.consensusMgr.SuspectedDivergence(), pm.migrationServingHold()) {
		return remedialActionReconcileState
	}

	return remedialActionNone
}

// shouldDisableRestoreCommand reports whether restore_command is currently
// set on this standby despite it having no legitimate need for archive
// catch-up: it is a cohort member (only ever trusted to advance via
// streaming — see consensus.ConsensusManager.IsPotentialCohortMember), or it
// is already streaming successfully. Fails closed (false) on any read error,
// so a transient query failure doesn't fire a disable action against a
// possibly-legitimate value.
func (pm *MultipoolerManager) shouldDisableRestoreCommand(ctx context.Context) bool {
	current, err := pm.readRestoreCommand(ctx)
	if err != nil || current == "" {
		return false
	}
	if pm.consensusMgr.IsPotentialCohortMember(pm.serviceID) {
		return true
	}
	status, err := pm.queryReplicationStatus(ctx)
	if err != nil {
		return false
	}
	return status.GetWalReceiverStatus() == "streaming"
}

// determineReplicationSettingsAction reconciles postgres replication settings to
// the recorded consensus state.
func (pm *MultipoolerManager) determineReplicationSettingsAction(ctx context.Context, state postgresState) remedialAction {
	// primary_conninfo is a standby concern: reconcile it to the recorded
	// ReplicationPrimary when it has drifted from what we've been told via
	// SetPrimary/Promote.
	if !state.pgMode.OutOfRecovery() {
		// A standby that suspects its WAL diverged must be rewound against the
		// recorded leader before it can safely follow it. Now that postgres is up,
		// its position is readable, so once the leader is rewind-ready we rewind
		// (restartAsStandbyLocked). Until then we stay "held": skip
		// fix-primary-conninfo so we don't re-point at and stream from a leader we
		// haven't rewound to (startPostgres cleared primary_conninfo bringing us up).
		if pm.shouldRewindForDivergence() {
			return remedialActionRewindToLeader
		}
		// When divergence is suspected we're "held": startPostgres cleared
		// primary_conninfo, so don't re-point at a leader we haven't rewound to.
		// Fall through to the restore_command backstop below (a held node must not
		// archive-replay either). Otherwise reconcile primary_conninfo drift.
		if !pm.consensusMgr.SuspectedDivergence() && pm.primaryConnInfoDiffersFromRecorded(ctx, state.connInfo) {
			return remedialActionFixPrimaryConnInfo
		}
		// Self-detect a diverged standby that was never a primary: phantom
		// transactions can leak in (e.g. a brief sync-replication ack that got
		// rolled back on the old primary), and the WAL receiver then FATALs on the
		// new leader's timeline, leaving postgres up but not streaming. The
		// drift check above already passed, so primary_conninfo points at the
		// correctly-recorded leader; if streaming stays stuck past the debounce
		// threshold we conclude the WAL diverged and mark it, routing the next tick
		// through the rewind path (a pg_rewind dry-run — cheap when there is no
		// divergence). Gated on !SuspectedDivergence so this does not re-fire once
		// the rewind path already owns the incident.
		if !pm.consensusMgr.SuspectedDivergence() && pm.standbyStuckDiverged(ctx, state) {
			return remedialActionMarkStandbyDiverged
		}
	}

	// restore_command is a standby concern: a cohort member must only ever
	// advance via streaming, never the archive, and an observer that's
	// already streaming successfully has no remaining need for archive
	// catch-up either. Recruit already clears this the moment a pooler
	// becomes a cohort member; this is the ongoing backstop for anything
	// that slips past that.
	//
	// TODO: the converse — re-enabling restore_command — isn't implemented.
	// An observer (never a cohort member) that appears unable to replicate
	// for reasons that might be due to out-of-date WAL (e.g. the timestamp
	// on this pooler's most recently received WAL entry is old enough that
	// the primary has likely since recycled the segment it needs) should be
	// allowed to fall back to archive catch-up. There's no clean SQL-queryable
	// signal for "the primary no longer has the WAL this standby needs" —
	// pg_stat_wal_receiver's row just disappears on a failed connection
	// rather than recording why, and pg_stat_activity never sees it since
	// archive-get opens no DB connection. The actual error ("requested WAL
	// segment ... has already been removed") only appears in the standby's
	// own postgresql.log, which multipooler can't read directly — pgctld
	// would need a new capability to check for it, similar in shape to
	// StopRestoreCommand.
	if !state.pgMode.OutOfRecovery() && pm.shouldDisableRestoreCommand(ctx) {
		return remedialActionDisableRestoreCommand
	}

	// synchronous_standby_names is a primary concern: it has no effect on a
	// standby, and setting it there leaks state.
	if state.pgMode.OutOfRecovery() && pm.consensusMgr.Rules().StandbyPolicyNeedsUpdate(ctx) {
		return remedialActionReapplyStandbyPolicy
	}

	return remedialActionNone
}

// determineRemedialAction decides what action to take based on discovered state.
// This is pure decision logic with no side effects.
func (pm *MultipoolerManager) determineRemedialAction(ctx context.Context, currentState postgresState) remedialAction {
	// A tainted data directory is unusable and the verdict is durable: quarantine
	// before anything that would rewind or start it. This needs no pgctld.
	if currentState.rewindTaintedPresent {
		return remedialActionQuarantineTaintedRewind
	}

	// Pgctld unavailable: No action possible
	if !currentState.pgctldAvailable {
		return remedialActionNone
	}

	// A rewind sentinel means a prior pg_rewind did not verifiably complete, so the
	// data directory may be half-rewound. suspectedDivergence gates the whole
	// rewind-repair path but is in-memory only and is lost on a process restart, so
	// re-establish it from the durable sentinel. This must run before the
	// running/not-running split so a down node is brought up "held" (rather than
	// streaming on a possibly-corrupt directory) and a running node routes through
	// the rewind path — and so trackRecoveryOutcome can quarantine if repair fails.
	// Once set, restartAsStandbyLocked clears it (and removes the sentinel) on a
	// successful rewind, so this fires at most once per incident.
	//
	// An attempt marker that has not been settled is handled here too, even when
	// suspectedDivergence is already set: a rewind that failed while the outcome
	// could not be confirmed (pgctld unreachable) leaves the flag set and the node
	// down, and without this the next tick would start postgres on a directory that
	// may have been modified.
	if currentState.rewindSentinelPresent &&
		(!pm.consensusMgr.SuspectedDivergence() || currentState.rewindAttemptPresent) {
		return remedialActionMarkRewindInterrupted
	}

	// Postgres is running: reconcile against the consensus rule. First align the
	// role (determineRoleAction), then when the role needs no action
	// reconcile the replication settings (determineReplicationSettingsAction).
	if currentState.postgresRunning {
		if pm.highestIntendedRule() == nil {
			// No rule-bearing position observed yet; wait rather than act on the
			// observed postgres state. This also defers DRAINING -> SERVING recovery:
			// a node only re-enables serving once it knows its rule-derived role,
			// matching the "healthy and role-aligned" contract on PoolerServingStatus.
			return remedialActionNone
		}
		role := commonconsensus.SelfConsensusRole(pm.consensusMgr.CachedConsensusStatus())
		if action := pm.determineRoleAction(role, currentState); action != remedialActionNone {
			return action
		}
		if action := pm.determineReplicationSettingsAction(ctx, currentState); action != remedialActionNone {
			return action
		}
		if pm.shouldDecideStuckProposal(ctx, currentState, role) {
			return remedialActionDecideStuckProposal
		}
		if pm.shouldMarkRewindReady(currentState, role) {
			return remedialActionMarkRewindReady
		}
		return remedialActionNone
	}

	// Postgres is not running: start it, rewind-then-start (on suspected
	// divergence), restore from backup, or bootstrap.
	return pm.determinePostgresNotRunningAction(currentState)
}

// shouldDecideStuckProposal reports whether this pooler leads a rule that is still a
// proposal although a quorum holds it.
func (pm *MultipoolerManager) shouldDecideStuckProposal(ctx context.Context, state postgresState, role commonconsensus.ConsensusRole) bool {
	if role != commonconsensus.ConsensusRoleLeader || !state.pgMode.OutOfRecovery() {
		return false
	}
	status := pm.consensusMgr.CachedConsensusStatus()
	position := status.GetCurrentPosition().GetPosition()
	// Nearly every tick ends here, without a query: this tick already read the position.
	if commonconsensus.IsRuleDecided(position) {
		return false
	}
	// A crash during Recruit can leave a primary that has already promised a later term.
	// It must not write under the rule it gave up.
	if commonconsensus.IsRuleRevoked(position, status.GetTermRevocation()) {
		return false
	}
	if err := pm.consensusMgr.Rules().CheckProposalHeldByQuorum(ctx); err != nil {
		pm.logger.InfoContext(ctx, "MonitorPostgres: a rule proposal is still undecided", "rule", stuckRuleNumber(position), "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		return false
	}
	return true
}

// stuckRuleNumber formats the number of position's outstanding proposal for a log line.
func stuckRuleNumber(position *clustermetadatapb.RulePosition) string {
	return commonconsensus.FormatRuleNumber(position.GetProposal().GetRuleNumber())
}

// updateSlotsForStuckCohort makes the slot updates that a timed-out cohort change skipped:
// UpdateConsensusRule makes them only after its rule write returns. Without this,
// synchronized_standby_slots would still name a removed standby, and logical decoding would
// wait for it. A stuck promotion set its slots before pg_promote, so this changes nothing
// for one. Best-effort, as in UpdateConsensusRule: it must not hold up the decision.
func (pm *MultipoolerManager) updateSlotsForStuckCohort(ctx context.Context, cohort []*clustermetadatapb.ID) {
	// The slots must exist before synchronized_standby_slots names them.
	if err := pm.ensureFollowerPhysicalSlots(ctx, cohort); err != nil {
		pm.logger.WarnContext(ctx, "failed to create physical slots for a stuck rule (non-fatal)", "error", err)
	}
	// A removed standby's own slot is left to multiorch, which drops it (ReconcileFollowers).
	if err := pm.setSynchronizedStandbySlots(ctx, cohort); err != nil {
		pm.logger.WarnContext(ctx, "failed to update synchronized_standby_slots for a stuck rule (non-fatal)", "error", err)
	}
}

// standbyStuckDiverged reports whether this up standby has been unable to stream
// from its correctly-recorded leader for longer than
// standbyStuckDivergenceThreshold — the signal that its WAL diverged and it needs
// a pg_rewind, even though it was never a primary (so no demote path flagged it).
// It is the self-heal replacement for orch's old RewindToSource RPC.
//
// The caller has already established that postgres is a standby, divergence is not
// yet suspected, and primary_conninfo is not merely drifted (that is handled by
// remedialActionFixPrimaryConnInfo first). This method independently re-confirms a
// valid, non-revoked, non-self leader with an address, that primary_conninfo
// actually points at it, that the WAL receiver is not streaming, and that the
// recorded leader is actually reachable — then debounces via standbyStuckSince so
// a transient reconnect does not trip it. It only observes/records; the
// suspectedDivergence mutation happens in takeRemedialAction under the action lock.
//
// The reachability gate is load-bearing: "not streaming" happens both when this
// node's WAL diverged (leader alive, receiver FATALs) AND when the leader is dead
// (a failover in progress). Only the first warrants a rewind. Marking divergence
// against a dead leader would be wrong twice over: there is nothing to rewind
// against, and the stale suspectedDivergence flag makes the coordinator's
// subsequent SetPrimary take the stale-primary-demote path and defer, stalling the
// election. So we mark only when the leader is confirmed reachable — mirroring the
// old orch guard that refused pg_rewind unless the primary was running.
func (pm *MultipoolerManager) standbyStuckDiverged(ctx context.Context, state postgresState) bool {
	// An admin/test that deliberately stopped replication is not "stuck".
	if pm.walReceiverManuallyStopped.Load() {
		pm.standbyStuckSince.Store(0)
		return false
	}
	// Need a valid leader to rewind toward (non-self, non-revoked, with address).
	host, port, ok := pm.consensusMgr.RewindTarget()
	if !ok {
		pm.standbyStuckSince.Store(0)
		return false
	}

	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	// Confirm primary_conninfo (read into state this tick) points at the recorded
	// leader. A nil value means the read/parse failed this tick — can't verify, so
	// don't reset the debounce timer on a blip. If it points elsewhere, this is
	// conninfo drift (handled by remedialActionFixPrimaryConnInfo), not divergence.
	if state.connInfo == nil {
		return false
	}
	if !connInfoPointsAt(state.connInfo, host, port) {
		pm.standbyStuckSince.Store(0)
		return false
	}

	// If the WAL receiver is streaming, we are not stuck.
	status, err := pm.queryReplicationStatus(ctx)
	if err != nil {
		return false // can't verify; leave the debounce timer as-is
	}
	if status.GetWalReceiverStatus() == "streaming" {
		pm.standbyStuckSince.Store(0)
		return false
	}

	// Distinguish divergence from a dead leader (failover): only a reachable
	// leader we cannot stream from indicates our WAL diverged. An unreachable
	// leader means an outage/failover — not our problem to rewind — so clear the
	// timer and wait for the coordinator to name a new leader.
	if !pm.leaderReachable(ctx, host, port) {
		pm.standbyStuckSince.Store(0)
		return false
	}

	// Not streaming from the right (reachable) leader: start (or continue) the
	// debounce timer and only conclude divergence once it has persisted past the
	// threshold.
	now := time.Now().UnixNano()
	since := pm.standbyStuckSince.Load()
	if since == 0 {
		pm.standbyStuckSince.Store(now)
		return false
	}
	return time.Duration(now-since) >= pm.stuckDivergenceThreshold()
}

// resetStandbyStuckDebounce restarts the diverged-standby debounce window.
//
// standbyStuckSince measures one continuous stretch of being unable to stream
// from the recorded leader. Replacing or restarting the postgres instance ends
// that stretch: the new instance has to find the leader from scratch, and time
// charged against the old one says nothing about whether this node's WAL
// diverged. Left running, the clock bills a restore or a restart for a wait
// that predates it, so the first tick after the node comes back can cross the
// threshold and mark divergence on a standby that was never given the chance to
// stream.
//
// Resetting never brings a verdict on, only postpones one, so every path that
// brings postgres up calls it. A node brought up again and again within the
// threshold therefore never reaches a verdict this way; the crash-recovery
// check in startPostgres is what marks divergence on that node.
func (pm *MultipoolerManager) resetStandbyStuckDebounce() {
	pm.standbyStuckSince.Store(0)
}

// stuckDivergenceThreshold returns the configured divergence-debounce window,
// falling back to the built-in default when unset.
func (pm *MultipoolerManager) stuckDivergenceThreshold() time.Duration {
	if pm.config.StandbyStuckDivergenceThreshold > 0 {
		return pm.config.StandbyStuckDivergenceThreshold
	}
	return standbyStuckDivergenceThreshold
}

// leaderReachableTimeout bounds the divergence-gate liveness dial so a black-holed
// leader is treated as unreachable promptly rather than blocking the monitor tick.
const leaderReachableTimeout = 1 * time.Second

// leaderReachable reports whether the recorded leader's postgres endpoint accepts
// a TCP connection — a liveness proxy used by standbyStuckDiverged to tell a
// diverged standby (leader alive) apart from a failover (leader dead). A killed
// postgres refuses the connection immediately; a partitioned one times out. The
// actual pg_rewind revalidates via a real libpq connection, so a false "alive"
// only costs a gated, rate-limited dry-run. Overridable via leaderReachableFn for
// tests that have no real leader to dial.
func (pm *MultipoolerManager) leaderReachable(ctx context.Context, host string, port int32) bool {
	if pm.leaderReachableFn != nil {
		return pm.leaderReachableFn(host, port)
	}
	dialer := net.Dialer{Timeout: leaderReachableTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(host, strconv.Itoa(int(port))))
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// markSuspectedDivergence prevents a node whose WAL is untrusted from serving
// reads while it waits for rewind or demotion. Callers hold the action lock.
func (pm *MultipoolerManager) markSuspectedDivergence(ctx context.Context) error {
	if _, err := pm.consensusMgr.SetSuspectedDivergence(ctx, true); err != nil {
		return err
	}
	if pm.stateManager == nil {
		return nil
	}
	return pm.stateManager.Mutate(ctx, func(s *servingStateMutation) {
		s.applyHold(servingstate.HoldSuspectedDivergence)
	})
}

// shouldRewindForDivergence reports whether an up standby should now be rewound
// to the recorded leader: we suspect our WAL diverged (suspectedDivergence), a
// different, non-revoked leader is known to rewind toward, that leader is
// rewind-ready (it has checkpointed onto its current timeline — rewinding against
// a not-yet-checkpointed leader would stamp minRecoveryPoint onto the wrong
// timeline), and the backoff between attempts has elapsed. Only consulted while
// postgres is up: the rewind (restartAsStandbyLocked) reads the recruit-position
// floor from the live database first, so a down node is brought up "held" instead
// (see determinePostgresNotRunningAction / startPostgres). The divergence/rewind
// bookkeeping all lives on the ConsensusManager.
func (pm *MultipoolerManager) shouldRewindForDivergence() bool {
	if !pm.consensusMgr.SuspectedDivergence() {
		return false
	}
	if _, _, ok := pm.consensusMgr.RewindTarget(); !ok {
		return false
	}
	if !pm.consensusMgr.GetReplicationPrimary().GetRewindReady() {
		return false
	}
	return pm.consensusMgr.RewindBackoffElapsed()
}

// shouldMarkRewindReady reports whether this pooler should advertise rewind
// readiness this tick: postgres has checkpointed onto its current timeline
// (rewindSourceReady), this pooler is the rule-named leader and has not resigned
// leadership, and the published ReplicationPrimary has not yet advertised it. The
// last check makes the resulting action a false->true edge, so its broadcast
// fires once per promotion rather than every tick. It is never true for a static
// leader (see ConsensusManager.RewindReadyPending).
func (pm *MultipoolerManager) shouldMarkRewindReady(state postgresState, role commonconsensus.ConsensusRole) bool {
	if !state.rewindSourceReady || role != commonconsensus.ConsensusRoleLeader {
		return false
	}
	if pm.consensusMgr.ResignedLeaderAtTerm() != 0 {
		return false
	}
	return pm.consensusMgr.RewindReadyPending()
}

// determinePostgresNotRunningAction decides how to bring postgres up when it is
// not running.
func (pm *MultipoolerManager) determinePostgresNotRunningAction(state postgresState) remedialAction {
	// A sentinel from a prior first-backup attempt means bootstrap crashed
	// mid-flight. Any on-disk pg_data is stale — force the create-first-backup
	// path so createFirstBackupAndInitializeLocked can clean up and retry.
	if state.bootstrapSentinelPresent {
		return remedialActionCreateFirstBackup
	}
	// A sentinel from a prior restore attempt means the restore was interrupted
	// and any on-disk pg_data is a partial restore that may already contain
	// PG_VERSION, so it would look initialized. Force the restore path so
	// restoreAndStartPostgres can remove it and restore again.
	if state.restoreSentinelPresent {
		return remedialActionRestoreFromBackup
	}
	// Postgres not running: start it (or restore/bootstrap below).
	if state.dirInitialized {
		return remedialActionStartPostgres
	}
	if state.backupsAvailable {
		return remedialActionRestoreFromBackup
	}
	// Bootstrapping would run initdb and start postgres only to refuse at the lease.
	if state.backupsUnusable {
		return remedialActionNone
	}
	// Directory not initialized and no backups: try to create the first backup.
	return remedialActionCreateFirstBackup
}

// takeRemedialAction executes the specified remedial action.
// Caller must hold the action lock.
// takeRemedialAction performs the chosen remediation. It returns the error from
// a postgres recovery attempt (start / rewind / restore) so the caller's
// unrecoverable-FATAL-loop classifier can count consecutive failures; it returns
// nil for non-recovery actions, skipped actions, and successes. The returned
// error is already logged here — the caller uses it only as a failure signal.
func (pm *MultipoolerManager) takeRemedialAction(ctx context.Context, action remedialAction, state postgresState) error {
	// Assert that the action lock is held
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		pm.logger.ErrorContext(ctx, "takeRemedialAction called without action lock", "error", err)
		return nil
	}

	const (
		reasonPostgresRunning            = "postgres_running"
		reasonStartingPostgres           = "starting_postgres"
		reasonRewindTainted              = "rewind_tainted"
		reasonRestoringFromBackup        = "restoring_from_backup"
		reasonCreatingFirstBackup        = "creating_first_backup"
		reasonWaitingForFirstBackupLease = "waiting_for_first_backup_lease"
	)

	switch action {
	case remedialActionNone:
		// No action to take
		return nil

	case remedialActionDemoteStalePrimary:
		// Re-check under the action lock: the decision was made on a lock-free
		// snapshot and may have raced a revocation or another demote path. This also
		// re-applies the rewind-ready gate (staleStandbyDemoteTarget returns nil
		// until the recorded leader has checkpointed onto its current timeline).
		target := pm.staleStandbyDemoteTarget()
		if target == nil {
			return nil
		}
		pm.setMonitorReason(ctx, reasonPostgresRunning, "MonitorPostgres: PostgreSQL is running")
		pm.logger.InfoContext(ctx, "MonitorPostgres: stale primary; consensus names another leader, restarting as standby", //nolint:sloglint // message intentionally starts with an operation name or proper noun
			"target_primary", target.GetId().GetName(),
			"target_host", target.GetHost(),
			"target_port", target.GetPostgresPort())
		// postgres is a primary on a deposed term, so its timeline has likely
		// diverged from the new leader; restartAsStandbyLocked runs pg_rewind
		// (cheap when there's no divergence). The rewind-ready gate is enforced in
		// staleStandbyDemoteTarget above, so by here it is safe to rewind.
		if err := pm.markSuspectedDivergence(ctx); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to set suspected divergence", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}
		if _, err := pm.restartAsStandbyLocked(ctx, target.GetHost(), target.GetPostgresPort()); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to restart stale primary as standby", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			return nil
		}
		// Sync the physical standby role and re-enable reads only after the rewind
		// path has cleared suspected divergence.
		if err := pm.stateManager.fixDrift(ctx, pgmode.InRecovery, pm.consensusMgr.SuspectedDivergence(), pm.migrationServingHold()); err != nil {
			pm.logger.WarnContext(ctx, "MonitorPostgres: failed to apply role after demote", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}

	case remedialActionReconcileState:
		pm.setMonitorReason(ctx, reasonPostgresRunning, "MonitorPostgres: PostgreSQL is running")
		// The StateManager's effective state has drifted (routing role and/or a
		// transient drain). fixDrift re-derives the routing role from the freshly
		// observed recovery flag and the live consensus snapshot and re-fans it out;
		// the record's PoolerType / self-leadership follow. This is the propagation
		// path for a committed-rule landing after pg_promote or a revocation reaching
		// the query server's write gate. Serving is re-enabled only out of DRAINING;
		// a DISABLED pooler is left not-serving.
		pm.logger.InfoContext(ctx, "MonitorPostgres: reconciling drifted state", "postgres_mode", state.pgMode.String()) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		if err := pm.stateManager.fixDrift(ctx, state.pgMode, pm.consensusMgr.SuspectedDivergence(), pm.migrationServingHold()); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to reconcile drifted state", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}

	case remedialActionResignLeadership:
		pm.setMonitorReason(ctx, reasonPostgresRunning, "MonitorPostgres: PostgreSQL is running")
		// The rule names us leader but postgres is running as a standby. Signal
		// voluntary resignation at the highest intended rule's term so the coordinator
		// re-elects; this branch only fires when that rule names us, so the term is
		// current. We do not self-promote.
		highestPosition := pm.highestIntendedRule()
		pm.logger.InfoContext(ctx, "MonitorPostgres: rule names us leader but postgres is a standby; resigning", //nolint:sloglint // message intentionally starts with an operation name or proper noun
			"position", commonconsensus.FormatRulePosition(highestPosition))
		if commonconsensus.PossiblyUndecidedRule(highestPosition).GetRuleNumber().GetCoordinatorTerm() != 0 {
			if err := pm.consensusMgr.SetResignedLeaderAtTerm(ctx, highestPosition); err != nil {
				pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to set resigned primary term", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			}
		}
		// This branch preempts the reconcileState drift check, so sync the
		// writable state here: postgres is a standby, so stop the heartbeat
		// writer / LISTEN even though we remain the rule's leader. Without this
		// the writer keeps issuing INSERTs against a read-only standby every
		// interval until re-election.
		if err := pm.stateManager.Mutate(ctx, func(s *servingStateMutation) {
			s.PostgresMode = pgmode.InRecovery
		}); err != nil {
			pm.logger.WarnContext(ctx, "MonitorPostgres: failed to sync postgres primary status on resign", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}

	case remedialActionPromoteStaticLeader:
		pm.setMonitorReason(ctx, reasonPostgresRunning, "MonitorPostgres: PostgreSQL is running")
		pm.logger.InfoContext(ctx, "MonitorPostgres: static leader's postgres is a standby; promoting") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		if err := pm.promoteStaticLeaderLocked(ctx); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to promote static leader, will retry", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}

	case remedialActionFixPrimaryConnInfo:
		pm.reconcilePrimaryConnInfoToRecorded(ctx, "MonitorPostgres")

	case remedialActionStartPostgres:
		// Honour the in-memory flag set by tests and demos to suppress auto-restart
		// during controlled failovers.
		if pm.postgresRestartsDisabled.Load() {
			pm.logger.InfoContext(ctx, "MonitorPostgres: skipping start, postgres restarts disabled") //nolint:sloglint // message intentionally starts with an operation name or proper noun
			return nil
		}
		pm.setMonitorReason(ctx, reasonStartingPostgres, "MonitorPostgres: PostgreSQL initialized but not running, starting PostgreSQL")
		// Retract writability and serving before the blocking restart. Otherwise a
		// successful start can be exposed before its role and WAL safety are known.
		if pm.stateManager != nil {
			if err := pm.stateManager.Mutate(ctx, func(s *servingStateMutation) {
				s.PostgresMode = pgmode.Unknown
				s.applyHold(servingstate.HoldPostgresRestart)
			}); err != nil {
				pm.logger.WarnContext(ctx, "MonitorPostgres: failed to retract writable role before restart", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			}
		}
		if err := pm.actionLock.SetAction(ctx, multipoolermanagerdatapb.PostgresAction_POSTGRES_ACTION_STARTING); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to set action", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}
		if err := pm.startPostgres(ctx); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to start Postgres, will retry", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			return err
		}

	case remedialActionRewindToLeader:
		// Honor the in-memory flag set by tests and demos to suppress auto-restart.
		if pm.postgresRestartsDisabled.Load() {
			pm.logger.InfoContext(ctx, "MonitorPostgres: skipping rewind, postgres restarts disabled") //nolint:sloglint // message intentionally starts with an operation name or proper noun
			return nil
		}
		host, port, ok := pm.consensusMgr.RewindTarget()
		if !ok {
			return nil
		}
		// Stamp the backoff before attempting, so a failed rewind is rate-limited
		// regardless of how it fails.
		pm.consensusMgr.RecordRewindAttempt()
		pm.setMonitorReason(ctx, reasonStartingPostgres, "MonitorPostgres: suspected divergence; rewinding to leader before restart")
		if err := pm.actionLock.SetAction(ctx, multipoolermanagerdatapb.PostgresAction_POSTGRES_ACTION_STARTING); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to set action", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}
		pm.logger.InfoContext(ctx, "MonitorPostgres: standby diverged and leader is rewind-ready; rewinding to recorded leader", //nolint:sloglint // message intentionally starts with an operation name or proper noun
			"target_host", host, "target_port", port)
		if _, err := pm.restartAsStandbyLocked(ctx, host, port); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: rewind to leader failed, will retry with backoff", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			return err
		}
		// Success: postgres is back as a standby (suspectedDivergence cleared in
		// restartAsStandbyLocked). The backoff is cleared on the next healthy
		// monitor tick (postgres running, no rewind pending), so it doesn't linger
		// into a future, unrelated incident.

	case remedialActionMarkStandbyDiverged:
		pm.setMonitorReason(ctx, reasonPostgresRunning, "MonitorPostgres: PostgreSQL is running")
		pm.logger.InfoContext(ctx, "MonitorPostgres: standby stuck not streaming from recorded leader past threshold; marking suspected divergence to self-heal via pg_rewind") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		// Only mark the WAL suspect; the rewind itself happens on the next tick via
		// shouldRewindForDivergence -> remedialActionRewindToLeader (gated on the
		// leader being rewind-ready and rate-limited by backoff). This replaces
		// orch's old RewindToSource RPC for a diverged-but-running standby.
		if err := pm.markSuspectedDivergence(ctx); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to mark suspected divergence for stuck standby", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			return nil
		}
		// Clear the debounce timer; the rewind path now owns the incident.
		pm.standbyStuckSince.Store(0)

	case remedialActionMarkRewindInterrupted:
		pm.setMonitorReason(ctx, reasonStartingPostgres, "MonitorPostgres: rewind sentinel present; a prior pg_rewind was interrupted")
		pm.logger.WarnContext(ctx, "MonitorPostgres: rewind sentinel on disk from an interrupted pg_rewind; marking suspected divergence so the node is repaired (re-run pg_rewind) or quarantined rather than started on a half-rewound directory") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		// First settle the interrupted run, before anything starts postgres on the
		// directory: if the run had already started modifying it the directory is
		// ruined and must be replaced, not repaired.
		tainted, err := pm.settleRewindAttempt(ctx)
		if err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to settle interrupted rewind attempt; will retry", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			return nil
		}
		if tainted {
			pm.markPoolerQuarantinedLocked(ctx, rewindTaintedReason)
			return nil
		}
		// Re-establish the suspected-divergence flag lost across the restart. The
		// rewind itself follows on a later tick via remedialActionRewindToLeader
		// (gated on a rewind-ready leader and rate-limited); repeated failures are
		// counted by trackRecoveryOutcome and eventually quarantine the node. The flag
		// may already be set when this ran only to settle the attempt.
		if !pm.consensusMgr.SuspectedDivergence() {
			if err := pm.markSuspectedDivergence(ctx); err != nil {
				pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to mark suspected divergence for interrupted rewind", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
				return nil
			}
		}

	case remedialActionQuarantineTaintedRewind:
		pm.setMonitorReason(ctx, reasonRewindTainted, "MonitorPostgres: data directory modified by a failed pg_rewind; quarantined for replacement")
		// Idempotent; retried each tick until the verdict is fully applied.
		pm.markPoolerQuarantinedLocked(ctx, rewindTaintedReason)

	case remedialActionRestoreFromBackup:
		pm.setMonitorReason(ctx, reasonRestoringFromBackup, "MonitorPostgres: directory not initialized but backups available, restoring from backup")
		if err := pm.actionLock.SetAction(ctx, multipoolermanagerdatapb.PostgresAction_POSTGRES_ACTION_RESTORING_FROM_BACKUP); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to set action", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}
		if err := pm.restoreAndStartPostgres(ctx); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to restore from backup, will retry", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			return err
		}

	case remedialActionCreateFirstBackup:
		pm.setMonitorReason(ctx, reasonCreatingFirstBackup, "MonitorPostgres: no backup found, attempting to create one")
		if err := pm.actionLock.SetAction(ctx, multipoolermanagerdatapb.PostgresAction_POSTGRES_ACTION_CREATING_FIRST_BACKUP); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to set action", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}
		busy, backupFound, err := pm.createFirstBackupAndInitializeLocked(ctx)
		if busy {
			pm.setMonitorReason(ctx, reasonWaitingForFirstBackupLease, "MonitorPostgres: backup lease held by another pooler, waiting")
		} else if err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to create first backup, will retry", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		} else if backupFound {
			// Another pooler created the backup just before we acquired the lease.
			// Restore immediately rather than waiting for the next monitor iteration.
			pm.setMonitorReason(ctx, reasonRestoringFromBackup, "MonitorPostgres: first backup found; restoring")
			if err := pm.actionLock.SetAction(ctx, multipoolermanagerdatapb.PostgresAction_POSTGRES_ACTION_RESTORING_FROM_BACKUP); err != nil {
				pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to set action", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			}
			if err := pm.restoreAndStartPostgres(ctx); err != nil {
				pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to restore from backup, will retry", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			}
		}

	case remedialActionDisableRestoreCommand:
		pm.setMonitorReason(ctx, reasonPostgresRunning, "MonitorPostgres: PostgreSQL is running")
		pm.logger.InfoContext(ctx, "MonitorPostgres: disabling restore_command") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		if err := pm.resetRestoreCommand(ctx); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to disable restore_command", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}
		if err := pm.stopRestoreCommand(ctx); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to stop in-flight restore_command", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}

	case remedialActionReapplyStandbyPolicy:
		pm.setMonitorReason(ctx, reasonPostgresRunning, "MonitorPostgres: PostgreSQL is running")
		pm.logger.InfoContext(ctx, "MonitorPostgres: re-applying the standby policy") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		if err := pm.consensusMgr.Rules().ReapplyStandbyPolicy(ctx, !state.pgMode.OutOfRecovery()); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to re-apply the standby policy", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}

	case remedialActionDecideStuckProposal:
		pm.setMonitorReason(ctx, reasonPostgresRunning, "MonitorPostgres: PostgreSQL is running")
		position := pm.consensusMgr.Rules().CachedPosition().GetPosition()
		pm.logger.InfoContext(ctx, "MonitorPostgres: deciding a stuck rule proposal that a quorum holds", "rule", stuckRuleNumber(position)) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		// Before the decision: a quorum holds the proposal, so it can only be decided. If the
		// decision's write times out here, it can still complete later, and no tick would then
		// see a stuck rule to update the slots for.
		pm.updateSlotsForStuckCohort(ctx, commonconsensus.PossiblyUndecidedRule(position).GetCohortMembers())
		if err := pm.consensusMgr.Rules().DecideOwnStuckProposal(ctx); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to decide the stuck rule proposal, will retry", "rule", stuckRuleNumber(position), "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			return nil
		}
		// Tell orchestrators now, not at their next periodic snapshot.
		pm.broadcastHealth()
		// TODO: a promotion that timed out marked this leader as resigned, and nothing here
		// clears that. It would go away if "prefers not to lead" were kept apart from "is not
		// leading".

	case remedialActionMarkRewindReady:
		pm.setMonitorReason(ctx, reasonPostgresRunning, "MonitorPostgres: PostgreSQL is running")
		// Advertise rewind-source readiness. MarkSelfRewindReady defends that the
		// record names us at the term we observed and that the flag was not already
		// set; broadcast on the false->true edge so a diverged follower's recovery
		// sees it without waiting for the next periodic snapshot.
		expectedPosition := pm.consensusMgr.GetReplicationPrimary().GetPosition()
		if pm.consensusMgr.MarkSelfRewindReady(pm.serviceID, expectedPosition) {
			pm.logger.InfoContext(ctx, "MonitorPostgres: checkpointed onto current timeline; advertising rewind-ready") //nolint:sloglint // message intentionally starts with an operation name or proper noun
			pm.broadcastHealth()
		}
	}

	return nil
}

// reasonBackupsUnusable is the monitor reason while the repository cannot be
// bootstrapped over.
const reasonBackupsUnusable = "backups_unusable"

// backupState is what the shard's backup repository holds.
type backupState int

const (
	// noStanza means the stanza was never created. Also returned with an error.
	noStanza backupState = iota
	// emptyStanza means the stanza exists but holds no backups of any shard.
	emptyStanza
	// noUsableBackup means backups exist but none is a complete backup of this
	// shard (incomplete, or another shard's).
	noUsableBackup
	// unmarkedStanza means the stanza holds no backups and no unfinished bootstrap
	// is recorded for the shard, so it is not known to be stale.
	unmarkedStanza
	// archiveInUse means the stanza holds no backups but its archive holds more
	// than a failed bootstrap leaves, so a live shard may still archive to it.
	archiveInUse
	completeBackupAvailable
)

// repositoryBackupState reports what the repository holds, from one uncached
// `pgbackrest info`.
func (pm *MultipoolerManager) repositoryBackupState(ctx context.Context) (backupState, error) {
	// An error means the repository could not be read (for example a cipher-key
	// mismatch). That is unknown state, not an absence of backups, so return it
	// rather than bootstrap over it.
	info, err := pm.backup.RepositoryInfo(ctx)

	switch {
	case err != nil:
		return noStanza, err
	case latestCompleteBackup(info.Backups) != nil:
		return completeBackupAvailable, nil
	case info.TotalBackups > 0:
		return noUsableBackup, nil
	case info.StanzaExists:
		unfinished, err := pm.topoClient.BootstrapInProgress(ctx, pm.shardRef())
		if err != nil {
			return noStanza, err
		}
		if !unfinished {
			return unmarkedStanza, nil
		}
		inUse, err := pm.backup.ArchiveInUse(ctx)
		switch {
		case err != nil:
			return noStanza, err
		case inUse:
			return archiveInUse, nil
		}
		return emptyStanza, nil
	default:
		return noStanza, err
	}
}

// startPostgres starts PostgreSQL via pgctld
//
// TODO: preemptive-rewind safety. A monitor-driven restart can't know what
// happened between the previous run and now — postgres may have crashed
// mid-write as primary, or may have been killed externally. The safe default
// is to come back as a standby with suspectedDivergence=true so that the next
// SetPrimary/Promote/standby-conninfo path routes through demoteStalePrimaryLocked
// (which runs pg_rewind dry-run; cheap when there's no divergence) before
// trusting local WAL. This bears on the broader self-rewind plan:
//   - replicas with phantom transactions: the monitor now self-detects a standby
//     stuck unable to stream from its recorded leader (standbyStuckDiverged) and
//     sets suspectedDivergence to route the rewind locally — no orch RPC needed.
//   - primaries demoted unexpectedly (crash, SIGKILL, external pg_demote):
//     the restart-as-standby helper should require callers to declare
//     "clean" vs "unexpected" so an unexpected transition can set
//     suspectedDivergence up front, increasing the odds of fast convergence once
//     a new leader is announced.
func (pm *MultipoolerManager) startPostgres(ctx context.Context) error {
	pm.logger.InfoContext(ctx, "MonitorPostgres: Attempting to restart Postgres") //nolint:sloglint // message intentionally starts with an operation name or proper noun
	if pm.pgctldClient == nil {
		return errors.New("pgctld client not available")
	}

	// If we already suspect divergence, bring postgres up "held": clear
	// primary_conninfo first so the node does not stream from a leader it hasn't
	// been rewound to, and require restore_command to be absent so it cannot replay
	// archived WAL while waiting for the rewind retry. Postgres is down, so this
	// edits postgresql.auto.conf directly rather than via ALTER SYSTEM. Clearing
	// primary_conninfo remains best-effort because restartAsStandbyLocked
	// re-establishes it before the post-rewind start; clearing restore_command is a
	// safety invariant and must succeed before postgres starts.
	if pm.consensusMgr.SuspectedDivergence() {
		if err := pm.dropRestoreCommandFromAutoConf(ctx); err != nil {
			return fmt.Errorf("MonitorPostgres: failed to clear restore_command before held start: %w", err)
		}
		if err := pm.dropAutoConfSettings(ctx, "primary_conninfo"); err != nil {
			pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to clear primary_conninfo before held start", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}
	}

	if err := pm.migrateStoppedWALCommands(ctx); err != nil {
		pm.logger.WarnContext(ctx, "could not migrate WAL commands before start; continuing with existing settings", "error", err)
	}

	// Recover and start via pgctld. AllowCrashRecovery lets pgctld recover a node
	// that was not cleanly shut down. SuspectedDivergence tells pgctld whether this
	// node may have diverged from the leader's timeline: only then does it force
	// single-user (postgres --single) recovery for a standby, to reach the clean
	// state pg_rewind needs. A clean follower (SuspectedDivergence false) is left to
	// the postmaster's own standby-mode crash recovery, which follows the timeline
	// switch — forcing single-user recovery on it would finalize it on the old
	// timeline and wedge the start on a timeline mismatch. A static leader has no
	// consensus to promote it, so it starts as a primary.
	resp, err := pm.pgctldClient.Start(ctx, &pgctldpb.StartRequest{
		AllowCrashRecovery:  true,
		SuspectedDivergence: pm.consensusMgr.SuspectedDivergence(),
		AsPrimary:           pm.consensusMgr.StartsAsPrimary(),
	})
	if err != nil {
		return fmt.Errorf("MonitorPostgres: failed to start PostgreSQL: %w", err)
	}

	// This is a different postgres instance; the stuck-standby clock starts over.
	pm.resetStandbyStuckDebounce()

	// If pgctld had to force crash recovery, this standby was not cleanly shut
	// down. When a *different* node is the known consensus leader, the recovered
	// local WAL may have diverged from the leader's timeline, so mark
	// suspectedDivergence: the next standby transition routes through pg_rewind
	// before trusting this node's WAL. If we are (or no one is) the leader, the
	// local WAL is authoritative and there is nothing to diverge from.
	//
	// TODO: this signal is lost when the start itself FATALs (e.g. a wrong-timeline
	// minRecoveryPoint from a premature rewind). pgctld computes CrashRecoveryRan
	// from pg_controldata *before* the start, but a failed Start returns (nil, err)
	// over gRPC, so resp is nil and this block never runs — a fresh crash into
	// genuine divergence (flag not already set from a prior demote/rewind) can
	// FATAL-loop without ever being marked. Fix by making Start's outcome a
	// response field rather than an error: add a `started bool` to StartResponse
	// and return (resp{started:false, crash_recovery_ran:true, ...}, nil) when the
	// postmaster fails to come up, reserving gRPC errors for exceptional failures.
	// Then this block can mark divergence even on a failed start. Callers that
	// currently treat err==nil as "started" (rpc_first_backup, provisioner/local)
	// must switch to checking `started`.
	if resp.GetCrashRecoveryRan() {
		leader := commonconsensus.PossiblyUndecidedRule(pm.consensusMgr.GetReplicationPrimary().GetPosition()).GetLeaderId()
		differentLeaderKnown := leader != nil && pm.serviceID != nil &&
			(leader.GetCell() != pm.serviceID.GetCell() || leader.GetName() != pm.serviceID.GetName())
		if differentLeaderKnown {
			pm.logger.InfoContext(ctx, "MonitorPostgres: crash recovery ran with a different known leader; marking suspected divergence", //nolint:sloglint // message intentionally starts with an operation name or proper noun
				"leader", leader.GetName())
			if err := pm.markSuspectedDivergence(ctx); err != nil {
				pm.logger.ErrorContext(ctx, "MonitorPostgres: failed to mark suspected divergence after crash recovery", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
			}
		}
	}

	pm.logger.InfoContext(ctx, "MonitorPostgres: Postgres started successfully") //nolint:sloglint // message intentionally starts with an operation name or proper noun

	// TODO: eager rewind heuristic. When this was a held start (divergence
	// suspected) and the recorded leader is already rewind-ready, we could rewind
	// immediately here — shouldRewindForDivergence() — instead of waiting for the
	// next monitor tick to pick it up via determineReplicationSettingsAction. The
	// node is up now, so its position is readable and the recruit-position floor
	// works. Deferred: it only saves one monitor interval, and doing it here would
	// duplicate the rewind gate and couple start with the stop→rewind→restart path;
	// add it only if the tick latency proves too slow in practice.

	// Reopen connections after postgres restart to replace stale socket FDs.
	// Only when connection pool is initialized (the manager may not have
	// connection infrastructure in unit tests with minimal setup).
	if pm.connPoolMgr != nil {
		pm.reopenConnections(ctx)

		// Wait for database connection to be ready.
		if err := pm.waitForDatabaseConnection(ctx); err != nil {
			return fmt.Errorf("MonitorPostgres: database not ready after restart: %w", err)
		}

		// Publish the post-restart physical role now, rather than leaving the
		// pre-crash role in StateManager until the next monitor tick.
		mode, err := pm.postgresMode(ctx)
		if err != nil {
			return fmt.Errorf("MonitorPostgres: failed to determine role after restart: %w", err)
		}
		if pm.stateManager != nil {
			if err := pm.stateManager.fixDrift(ctx, mode, pm.consensusMgr.SuspectedDivergence(), pm.migrationServingHold()); err != nil {
				return fmt.Errorf("MonitorPostgres: failed to apply role after restart: %w", err)
			}
		}
	}

	return nil
}

// latestCompleteBackup returns the most recent COMPLETE backup in backups,
// or nil if none is complete. backups must be sorted newest-first, as
// Engine.ListBackups returns them.
func latestCompleteBackup(backups []*multipoolermanagerdatapb.BackupMetadata) *multipoolermanagerdatapb.BackupMetadata {
	for _, b := range backups {
		if b.Status == multipoolermanagerdatapb.BackupMetadata_COMPLETE {
			return b
		}
	}
	return nil
}

// restoreAndStartPostgres restores from backup and starts PostgreSQL.
// This is used by MonitorPostgres for auto-restore functionality.
// Caller must hold the action lock.
func (pm *MultipoolerManager) restoreAndStartPostgres(ctx context.Context) error {
	// A restore sentinel means a prior restore was interrupted (e.g. the process
	// was killed mid-restore), so any PGDATA is a partial restore that is removed
	// below before restoring again. The sentinel itself stays until
	// restoreFromBackupLocked completes a restore.
	sentinelPresent, err := pm.restoreSentinel().present()
	if err != nil {
		return fmt.Errorf("failed to check restore sentinel: %w", err)
	}

	// Re-check status to ensure conditions haven't changed
	// (e.g., another process may have initialized or started postgres while we waited for lock)
	if pm.pgctldClient != nil {
		statusResp, err := pm.pgctldClient.Status(ctx, &pgctldpb.StatusRequest{})
		switch {
		case sentinelPresent:
			// Like hasDataDirectory(), pgctld treats PG_VERSION as "initialized",
			// and a partial restore can already contain it, so here "initialized"
			// is no reason to skip the restore. Refuse when pgctld reports postgres
			// running or its status can't be read, so the data directory is not
			// removed under a postgres that something outside pgctld started
			// (pgctld itself refuses to while the sentinel is present). The
			// postmaster.pid check below covers one that is still starting up.
			if err != nil {
				return fmt.Errorf("failed to check postgres status before removing partial data directory: %w", err)
			}
			if statusResp.Status == pgctldpb.ServerStatus_RUNNING {
				return errors.New("postgres is running on the data directory of an interrupted restore; refusing to remove it")
			}
		case err == nil && statusResp.Status != pgctldpb.ServerStatus_NOT_INITIALIZED:
			// If directory is now initialized, skip restore
			pm.logger.InfoContext(ctx, "MonitorPostgres: directory became initialized after acquiring lock, skipping restore") //nolint:sloglint // message intentionally starts with an operation name or proper noun
			return nil
		}
		// Without a sentinel, if status check fails, continue with restore attempt
	}

	// pgctld also reports STOPPED for a postmaster that is still starting up, so
	// the check above can't rule one out. pgBackRest never restores
	// postmaster.pid, so finding it in the data directory of an interrupted
	// restore means postgres was started on it.
	if sentinelPresent {
		pidFile := filepath.Join(postgresDataDir(), constants.PostmasterPIDFile)
		_, statErr := os.Stat(pidFile)
		switch {
		case statErr == nil:
			return fmt.Errorf("%s exists in the data directory of an interrupted restore; refusing to remove it", pidFile)
		case !os.IsNotExist(statErr):
			return fmt.Errorf("failed to check for %s: %w", pidFile, statErr)
		}
	}

	// Get the latest complete backup. ListBackups returns backups
	// newest-first.
	backups, err := pm.backup.ListBackups(ctx)
	if err != nil {
		return fmt.Errorf("failed to list backups: %w", err)
	}

	latestBackup := latestCompleteBackup(backups)
	if latestBackup == nil {
		return errors.New("no complete backups available")
	}

	// Remove the partial data directory only now that there is a backup to
	// restore from. If the backup repository is unreachable, the node keeps both
	// its data directory and the sentinel, and the next attempt tries again.
	if sentinelPresent {
		pm.logger.WarnContext(ctx, "MonitorPostgres: restore sentinel from an interrupted restore detected; removing partial data directory before retry") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		if err := pm.removeDataDirectory(); err != nil {
			return fmt.Errorf("failed to remove partial data directory from interrupted restore: %w", err)
		}
	}

	pm.logger.InfoContext(ctx, "MonitorPostgres: restoring from backup", //nolint:sloglint // message intentionally starts with an operation name or proper noun
		"backup_id", latestBackup.BackupId)

	// Perform the restore
	if err := telemetry.WithSpan(ctx, "monitor-postgres-restore", func(ctx context.Context) error {
		return pm.restoreFromBackupLocked(ctx, latestBackup.BackupId)
	}); err != nil {
		return fmt.Errorf("failed to restore from backup: %w", err)
	}

	pm.logger.InfoContext(ctx, "MonitorPostgres: successfully restored from backup", //nolint:sloglint // message intentionally starts with an operation name or proper noun
		"backup_id", latestBackup.BackupId,
		"shard", pm.getShardID(),
		"position", commonconsensus.FormatRulePosition(pm.consensusMgr.Rules().CachedPosition().GetPosition()))

	return nil
}
