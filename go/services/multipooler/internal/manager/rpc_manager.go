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

package manager

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
	"github.com/multigres/multigres/go/tools/fileutil"
	"github.com/multigres/multigres/go/tools/pgutil"
)

// rewindOperationTimeout bounds the detached stop -> pg_rewind ->
// restart-as-standby sequence in restartAsStandbyLocked. Once postgres is
// stopped that sequence runs to completion independent of the caller's deadline
// (see the point-of-no-return detach), so this is only a backstop against a
// genuinely hung operation holding the action lock forever. It is deliberately
// generous: pg_rewind runtime scales with retained pg_wal (gigabytes, minutes
// under IO throttling), and a rewind that merely runs long must be allowed to
// finish rather than be abandoned mid-write.
const rewindOperationTimeout = 30 * time.Minute

// detachRewindOpContext returns the context for the destructive stop -> pg_rewind
// -> restart-as-standby sequence: detached from the caller's cancellation
// (actionlock.Detach) so a started rewind is not aborted when an RPC deadline
// fires, bounded by rewindOperationTimeout as a backstop against a hung
// operation. The caller must hold the action lock and must call the returned
// cancel func.
func (pm *MultipoolerManager) detachRewindOpContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(actionlock.Detach(ctx), rewindOperationTimeout)
}

// broadcastHealth broadcasts the current health state to all subscribers.
//
// This should be called whenever there is a state change that clients should be
// aware of (e.g., PostgreSQL availability, replication status, etc.). Clients
// will receive the latest health snapshot immediately if they are connected, or
// upon their next connection if they are not currently connected.
func (pm *MultipoolerManager) broadcastHealth() {
	if pm.healthStreamer != nil {
		pm.healthStreamer.Broadcast()
	}
}

// WaitForLSN waits for PostgreSQL server to reach a specific LSN position
func (pm *MultipoolerManager) WaitForLSN(ctx context.Context, targetLsn string) error {
	if err := pm.checkReady(); err != nil {
		return err
	}

	// Check REPLICA guardrails (recovery mode)
	if err := pm.checkReplicaGuardrails(ctx); err != nil {
		return err
	}

	// Wait for the standby to replay WAL up to the target LSN
	// We use a polling approach to check if the replay LSN has reached the target
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			pm.logger.ErrorContext(ctx, "WaitForLSN context cancelled or timed out", //nolint:sloglint // message intentionally starts with an operation name or proper noun
				"target_lsn", targetLsn,
				"error", ctx.Err())
			return mterrors.Wrap(ctx.Err(), "context cancelled or timed out while waiting for LSN")

		case <-ticker.C:
			// Check if the standby has replayed up to the target LSN
			reachedTarget, err := pm.checkLSNReached(ctx, targetLsn)
			if err != nil {
				pm.logger.ErrorContext(ctx, "failed to check replay LSN", "error", err)
				return err
			}

			if reachedTarget {
				pm.logger.InfoContext(ctx, "standby reached target LSN", "target_lsn", targetLsn)
				return nil
			}
		}
	}
}

// setPrimaryConnInfoLocked sets the primary connection info for a standby server.
// This function assumes the action lock is already held by the caller.
//
// Refuses with FAILED_PRECONDITION when StopReplication previously cleared
// primary_conninfo and set the manual-stop flag — every conninfo writer
// (SetPrimary's standby branch and the postgres-monitor self-heal)
// funnels through here, so this single check is what keeps the admin pause
// honored against routine reconciliation. Use StartReplication to clear the
// flag before rewriting conninfo. demoteStalePrimaryLocked clears the flag itself before reaching
// this point — a stale-primary detection is an escalated event that
// supersedes an older admin pause.
func (pm *MultipoolerManager) setPrimaryConnInfoLocked(ctx context.Context, host string, port int32, stopReplicationBefore, startReplicationAfter bool) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return err
	}

	if err := pm.checkReady(); err != nil {
		return err
	}

	if pm.walReceiverManuallyStopped.Load() {
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			"replication manually stopped via StopReplication; call StartReplication first")
	}

	if err := pm.checkReplicaGuardrails(ctx); err != nil {
		return err
	}

	// Optionally stop replication before making changes
	if stopReplicationBefore {
		_, err := pm.pauseReplication(ctx, multipoolermanagerdatapb.ReplicationPauseMode_REPLICATION_PAUSE_MODE_REPLAY_ONLY, false)
		if err != nil {
			return err
		}
	}

	// Assemble the expected primary_conninfo from the single authoritative
	// representation and render it via the one builder. Writing the SAME value
	// the drift check (connInfoDrifted) compares against is what keeps the write
	// path and the comparator from diverging. passfile points libpq at the pgpass
	// file so the standby authenticates via SCRAM without embedding the password
	// in postgresql.auto.conf; it is empty until pgpassPath is known (early
	// startup or unit tests that bypass loadShardConfigFromGlobalTopo).
	expected := pm.expectedPrimaryConnInfoAt(host, port)
	if expected.GetPassfile() == "" {
		// Writing a conninfo with no passfile: the walreceiver will fail SCRAM
		// with "fe_sendauth: no password supplied" until pgpassPath is known and
		// the drift check self-heals it. Surface it so a stuck standby is
		// diagnosable from the pooler log rather than only the postgres log.
		pm.logger.WarnContext(ctx, "writing primary_conninfo without passfile (pgpassPath not set yet); standby cannot authenticate to primary until reconciled",
			"host", host, "port", port)
	}
	connInfo := buildPrimaryConnInfo(expected)

	// Set primary_conninfo using ALTER SYSTEM
	if err := pm.setPrimaryConnInfo(ctx, connInfo); err != nil {
		return err
	}

	// Reload PostgreSQL configuration to apply changes
	if err := pm.reloadPostgresConfig(ctx); err != nil {
		return err
	}

	// Optionally start replication after making changes.
	// Note: If replication was already running when setPrimaryConnInfoLocked was called,
	// even if we don't set startReplicationAfter to true, replication will be running.
	if startReplicationAfter {
		// Wait for database to be available after restart
		if err := pm.waitForDatabaseConnection(ctx); err != nil {
			pm.logger.ErrorContext(ctx, "failed to reconnect to database after restart", "error", err)
			return mterrors.Wrap(err, "failed to reconnect to database")
		}

		pm.logger.InfoContext(ctx, "starting replication after setting primary_conninfo")
		if err := pm.resumeWALReplay(ctx); err != nil {
			return err
		}
	}

	pm.logger.InfoContext(ctx, "setPrimaryConnInfo completed successfully",
		"host", host,
		"port", port,
		"stop_replication_before", stopReplicationBefore,
		"start_replication_after", startReplicationAfter)

	return nil
}

// StartReplication starts WAL replay on standby (calls pg_wal_replay_resume).
// As the counterpart to StopReplication, it also clears any in-memory
// "manually stopped" signal that StopReplication may have set. Clearing
// flips this pooler's published CohortEligibility back to ELIGIBLE and
// re-enables the postgres-monitor self-heal of primary_conninfo, which in
// turn lets routine reconciliation re-establish the WAL receiver.
//
// StartReplication itself does not rewrite primary_conninfo — that happens
// via the monitor's self-heal (or via orch's FixReplicationAction) once
// eligibility flips.
func (pm *MultipoolerManager) StartReplication(ctx context.Context) error {
	if err := pm.checkReady(); err != nil {
		return err
	}

	// Acquire the action lock to ensure only one mutation runs at a time
	ctx, err := pm.actionLock.Acquire(ctx, "StartReplication")
	if err != nil {
		return err
	}
	defer pm.actionLock.Release(ctx)

	started := pm.walReceiverManuallyStopped.CompareAndSwap(true, false)

	// Check REPLICA guardrails (recovery mode)
	if err = pm.checkReplicaGuardrails(ctx); err != nil {
		return err
	}

	// Resume WAL replay on the standby
	if err := pm.resumeWALReplay(ctx); err != nil {
		return err
	}

	if started {
		pm.broadcastHealth()
	}

	return nil
}

// StopReplication stops replication based on the specified mode
func (pm *MultipoolerManager) StopReplication(ctx context.Context, mode multipoolermanagerdatapb.ReplicationPauseMode, wait bool) error {
	if err := pm.checkReady(); err != nil {
		return err
	}

	// Acquire the action lock to ensure only one mutation runs at a time
	ctx, err := pm.actionLock.Acquire(ctx, "StopReplication")
	if err != nil {
		return err
	}
	defer pm.actionLock.Release(ctx)

	// Check REPLICA guardrails (recovery mode)
	if err = pm.checkReplicaGuardrails(ctx); err != nil {
		return err
	}

	_, err = pm.pauseReplication(ctx, mode, wait)
	if err != nil {
		return err
	}

	// Modes that clear primary_conninfo are an explicit admin signal that
	// replication should stay stopped. Mark this so the postgres monitor
	// does not "self-heal" the cleared conninfo back to the recorded primary,
	// and so this pooler publishes COHORT_ELIGIBILITY_INELIGIBLE while
	// stopped. Cleared the next time something re-establishes the primary
	// link (SetPrimary / setPrimaryConnInfoLocked / demoteStalePrimaryLocked).
	switch mode {
	case multipoolermanagerdatapb.ReplicationPauseMode_REPLICATION_PAUSE_MODE_RECEIVER_ONLY,
		multipoolermanagerdatapb.ReplicationPauseMode_REPLICATION_PAUSE_MODE_REPLAY_AND_RECEIVER:
		if pm.walReceiverManuallyStopped.CompareAndSwap(false, true) {
			pm.broadcastHealth()
		}
	}

	return nil
}

// StandbyReplicationStatus gets the current replication status of the standby
func (pm *MultipoolerManager) StandbyReplicationStatus(ctx context.Context) (*multipoolermanagerdatapb.StandbyReplicationStatus, error) {
	if err := pm.checkReady(); err != nil {
		return nil, err
	}

	// Check REPLICA guardrails (recovery mode)
	if err := pm.checkReplicaGuardrails(ctx); err != nil {
		return nil, err
	}

	// Query all replication status fields
	status, err := pm.queryReplicationStatus(ctx)
	if err != nil {
		pm.logger.ErrorContext(ctx, "failed to get replication status", "error", err)
		return nil, err
	}

	return status, nil
}

// Status gets unified status that works for both PRIMARY and REPLICA poolers.
// This RPC works even when the database connection is unavailable - fields that require
// database access will be nil/empty in that case. This allows callers to always get
// initialization status without needing a separate RPC.
func (pm *MultipoolerManager) Status(ctx context.Context) (*multipoolermanagerdatapb.StatusResponse, error) {
	poolerStatus := &multipoolermanagerdatapb.Status{
		PoolerType:       poolerTypeFromRoutingRole(pm.stateManager.RoutingRole()),
		IsInitialized:    pm.isInitialized(ctx),
		HasDataDirectory: pm.hasDataDirectory(),
		PostgresReady:    pm.isPostgresReady(ctx),
		PostgresRunning:  pm.isPostgresRunning(ctx),
		PostgresStatus:   pm.getServerStatus(ctx),
		ShardId:          pm.getShardID(),
	}

	if action, duration := pm.actionLock.ActiveAction(); action != multipoolermanagerdatapb.PostgresAction_POSTGRES_ACTION_UNSPECIFIED {
		poolerStatus.PostgresAction = action
		poolerStatus.PostgresActionDuration = durationpb.New(duration)
	}

	// Get WAL position (ignore errors, just return empty string)
	walPosition, _ := pm.getWALPosition(ctx)
	poolerStatus.WalPosition = walPosition

	// Failover-slot readiness feeds multiorch's slot-aware leader appointment.
	// Only meaningful with slot-based replication on; best-effort — a read
	// failure (e.g. postgres unreachable) leaves the counts zero, which safely
	// deprioritizes this node as a promotion target rather than failing Status.
	if pm.slotBasedReplicationEnabled() {
		if ready, total, err := pm.failoverSlotReadiness(ctx); err != nil {
			pm.logger.WarnContext(ctx, "failed to read failover-slot readiness for status", "error", err)
		} else {
			poolerStatus.FailoverSlotsReady = int32(ready)
			poolerStatus.FailoverSlotsTotal = int32(total)
		}
	}

	resp := &multipoolermanagerdatapb.StatusResponse{
		Status: poolerStatus,
	}

	// Best-effort status report: prefer a fresh read, fall back to the cached
	// position if postgres is unreachable.
	if cs, err := pm.consensusMgr.InconsistentConsensusStatus(ctx); err == nil {
		resp.ConsensusStatus = cs
	} else {
		resp.ConsensusStatus = pm.consensusMgr.CachedConsensusStatus()
	}
	resp.AvailabilityStatus = pm.buildAvailabilityStatus()

	// Try to get detailed status based on PostgreSQL role
	pgMode, err := pm.postgresMode(ctx)
	if err != nil {
		// Can't determine role - return what we have
		pm.logger.WarnContext(ctx, "failed to check Postgres role, returning partial status", "error", err)
		return resp, nil
	}

	// Populate role-specific status
	if pgMode.OutOfRecovery() {
		// Acting as primary - get primary status (skip guardrails since we already checked recovery mode)
		primaryStatus, err := pm.getPrimaryStatusInternal(ctx)
		if err != nil {
			pm.logger.WarnContext(ctx, "failed to get primary status", "error", err)
			// Return partial status instead of error
			return resp, nil
		}
		poolerStatus.PrimaryStatus = primaryStatus
		return resp, nil
	}
	// Acting as standby - get replication status (skip guardrails since we already checked recovery mode)
	replStatus, err := pm.queryReplicationStatus(ctx)
	if err != nil {
		pm.logger.WarnContext(ctx, "failed to get standby replication status", "error", err)
		// Return partial status instead of error
		return resp, nil
	}
	poolerStatus.ReplicationStatus = replStatus
	return resp, nil
}

// UpdateConsensusRule updates PostgreSQL synchronous_standby_names by adding
// or removing members. It is idempotent and only valid when synchronous
// replication is already configured.
//
// expectedOutgoingRule provides compare-and-swap semantics: the operation
// proceeds only if this pooler's current recorded rule matches the given
// RuleNumber. If they differ (the caller's view is stale), the operation
// fails — the caller should re-read state and retry.
func (pm *MultipoolerManager) UpdateConsensusRule(ctx context.Context, operation multipoolermanagerdatapb.RuleOperation, standbyIDs []*clustermetadatapb.ID, expectedOutgoingRule *clustermetadatapb.RuleNumber, coordinatorID *clustermetadatapb.ID) (*clustermetadatapb.PoolerPosition, error) {
	if err := pm.checkReady(); err != nil {
		return nil, err
	}

	// Validate operation
	if operation == multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_UNSPECIFIED {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "operation must be specified")
	}

	if expectedOutgoingRule == nil {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT,
			"expected_outgoing_rule is required (compare-and-swap guard)")
	}

	// Validate standby IDs using the shared validation function. ADVANCE makes no
	// cohort change and carries no standby IDs, so it skips this check.
	var (
		requestedApplicationNames []consensus.ReplicaID
		err                       error
	)
	if operation != multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_ADVANCE {
		requestedApplicationNames, err = consensus.ValidateStandbyIDs(standbyIDs)
		if err != nil {
			return nil, err
		}
	}

	// Pre-compute history fields before acquiring the lock.
	leaderID := pm.servicePoolerID

	ctx, err = pm.actionLock.Acquire(ctx, "UpdateConsensusRule")
	if err != nil {
		return nil, err
	}
	defer pm.actionLock.Release(ctx)

	// Check PRIMARY guardrails (non-recovery mode)
	if err = pm.checkPrimaryGuardrails(ctx); err != nil {
		return nil, err
	}

	// Defense in depth: a self-revoked primary should already have been demoted
	// back into recovery by Recruit's own stopReplicationForRecruit step, so
	// checkPrimaryGuardrails above should already have caught this. Check
	// explicitly anyway rather than relying solely on that indirect side effect.
	status, err := pm.consensusMgr.ConsensusStatus(ctx)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read consensus status")
	}
	if commonconsensus.IsSelfRevoked(status) {
		return nil, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			"refusing UpdateConsensusRule: this pooler's own term has been revoked")
	}

	// === Parse Current Configuration ===

	// Current cohort, from the rule position ConsensusStatus already read above
	// (the rule store, authoritative source of truth).
	pos := status.GetCurrentPosition()
	// If an attempted rule change is already in progress, we need to wait
	// for it to be decided before attempting additional rule changes.
	if !commonconsensus.IsRuleDecided(pos.GetPosition()) {
		return nil, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			"current rule has an undecided proposal")
	}
	currentCohort := pos.GetPosition().GetDecision().GetCohortMembers()

	// Check if synchronous replication is configured (i.e. the primary already
	// has a cohort recorded from a previous Promote/promotion).
	if len(currentCohort) == 0 {
		pm.logger.ErrorContext(ctx, "UpdateConsensusRule requires synchronous replication to be configured") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		return nil, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			"empty cohort -- shard bootstrap needed")
	}

	// Convert current cohort IDs to pooler IDs for set operations.
	currentApplicationNames, err := consensus.ToReplicaIDs(currentCohort)
	if err != nil {
		return nil, err
	}

	// === Apply Operation ===

	var updatedStandbys []consensus.ReplicaID
	switch operation {
	case multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_COHORT_ADD:
		updatedStandbys = consensus.ApplyAddOperation(currentApplicationNames, requestedApplicationNames)

	case multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_COHORT_REMOVE:
		updatedStandbys = consensus.ApplyRemoveOperation(currentApplicationNames, requestedApplicationNames)

	case multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_ADVANCE:
		// No cohort change: keep the current membership and let the rule store
		// assign a fresh leader_subterm below. Any standby_ids passed are ignored.
		updatedStandbys = currentApplicationNames

	default:
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT,
			"unsupported operation: "+operation.String())
	}

	// Validate that the final list is not empty
	if len(updatedStandbys) == 0 {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT,
			"resulting standby list cannot be empty after operation")
	}

	// Check if there are any changes (idempotent). ADVANCE is intentionally
	// exempt: it re-writes the rule at a fresh subterm precisely because the
	// cohort is unchanged, to move the committed decision forward.
	if operation != multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_ADVANCE &&
		poolerIDSetEqual(currentApplicationNames, updatedStandbys) {
		return pos, nil
	}

	operationName := standbyUpdateOperationName(operation)

	// Insert history before applying GUCs
	// Rationale: we want to ensure that a new cohort is advertised
	// before this primary can accept ACKs from it.
	// This is for safe replica joining of the cluster.
	// It will ensure multiorch can discover the new cohort during a failure.
	coordID := coordinatorID
	if coordID == nil {
		coordID = pm.serviceID
	}
	updatedStandbyIDs := make([]*clustermetadatapb.ID, len(updatedStandbys))
	for i, p := range updatedStandbys {
		updatedStandbyIDs[i] = p.ID()
	}
	// The new rule inherits the expected coordinator term — we're not
	// changing the leader, just amending its cohort. The rule store assigns
	// a fresh leader_subterm.
	standbyUpdate := consensus.NewRuleUpdate(
		expectedOutgoingRule.GetCoordinatorTerm(),
		coordID,
		"replication_config",
		"UpdateConsensusRule: "+operationName,
		time.Now(),
	).
		WithLeader(leaderID.ID()).
		WithCohort(updatedStandbyIDs).
		WithOperation(operationName).
		WithPreviousRule(
			expectedOutgoingRule.GetCoordinatorTerm(),
			expectedOutgoingRule.GetLeaderSubterm(),
		)
	newPos, err := pm.DoUpdateRule(ctx, standbyUpdate)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to record replication config history")
	}

	switch operation {
	case multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_COHORT_ADD:
		pm.syncCohortSlots(ctx, standbyIDs, nil, updatedStandbyIDs)
	case multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_COHORT_REMOVE:
		pm.syncCohortSlots(ctx, nil, standbyIDs, updatedStandbyIDs)
	}

	pm.logger.InfoContext(ctx, "UpdateConsensusRule completed successfully", //nolint:sloglint // message intentionally starts with an operation name or proper noun
		"operation", operation,
		"old_cohort", currentCohort,
		"new_cohort", updatedStandbyIDs,
		"expected_outgoing_rule", expectedOutgoingRule)

	// The committed rule changed, so recalc the routing role from the fresh
	// consensus snapshot. Today this is a no-op: UpdateConsensusRule only amends
	// the cohort and keeps this pooler the leader (WithLeader above), so the
	// routing role does not flip. It is here as a guard — if a rule write through
	// this path ever changes the leader, the routing role and advertised
	// observation re-derive immediately instead of waiting for the monitor's next
	// drift tick. Runs after DoUpdateRule returns (outside the rule-store lock)
	// and under the action lock, so it cannot deadlock. Precedes broadcastHealth
	// so the pushed snapshot reflects any re-derived state.
	if err := pm.stateManager.Recalc(ctx); err != nil {
		pm.logger.WarnContext(ctx, "UpdateConsensusRule: failed to recalc serving state", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
	}

	// Push an immediate health snapshot so orchestrators learn about the changed
	// synchronous standby list without waiting for the next 30-second heartbeat.
	pm.broadcastHealth()
	return newPos, nil
}

// getPrimaryStatusInternal gets primary status without guardrail checks.
// Called by Status() which has already verified the PostgreSQL role.
func (pm *MultipoolerManager) getPrimaryStatusInternal(ctx context.Context) (*multipoolermanagerdatapb.PrimaryStatus, error) {
	status := &multipoolermanagerdatapb.PrimaryStatus{}

	// Get current LSN
	lsn, err := pm.getPrimaryLSN(ctx)
	if err != nil {
		return nil, err
	}
	status.Lsn = lsn
	status.Ready = true

	// Get connected followers from pg_stat_replication
	followers, err := pm.getConnectedFollowerIDs(ctx)
	if err != nil {
		return nil, err
	}
	status.ConnectedFollowers = followers

	// Read the replication GUCs in a single query. synchronous_standby_names and
	// synchronous_commit build the synchronous replication config; max_wal_senders
	// is the server-wide WAL-sender cap, reported alongside connected followers so
	// capacity exhaustion (connected followers == max_wal_senders) is visible.
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := pm.adminQuery(queryCtx,
		"SELECT current_setting('synchronous_standby_names'), current_setting('synchronous_commit'), current_setting('max_wal_senders')")
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to query replication settings")
	}
	var (
		syncStandbyNames string
		syncCommit       string
		maxWalSenders    int32
	)
	if err := executor.ScanSingleRow(result, &syncStandbyNames, &syncCommit, &maxWalSenders); err != nil {
		return nil, mterrors.Wrap(err, "failed to scan replication settings")
	}

	syncConfig, err := parseSyncReplicationConfig(syncStandbyNames, syncCommit)
	if err != nil {
		return nil, err
	}
	status.SyncReplicationConfig = syncConfig
	status.MaxWalSenders = maxWalSenders

	// The leader's own first-hand view of its heartbeat writer's last
	// proven-quorum-acked write, available even when no follower is reachable
	// to relay the replicated row.
	if pm.replTracker != nil {
		if writer := pm.replTracker.HeartbeatWriter(); writer != nil {
			if lsn, ts, ok := writer.LastProven(); ok {
				status.QuorumCommitLsn = lsn.String()
				status.QuorumCommitTs = timestamppb.New(ts)
			}
		}
	}

	return status, nil
}

// writeHeartbeatForAckedProposal writes a heartbeat that records a quorum-acked rule
// proposal as the quorum-commit proof, so a newly promoted leader isn't judged on the
// previous leader's stale watermark. Best effort: it never fails the rule write, but a failure is logged
// as a warning because the stale watermark can then trigger a needless failover.
//
// It first upgrades a heartbeat table that an older release created, which lacks the columns
// this write names. A failed upgrade is logged and the write still runs: the transition to
// serving primary repeats the upgrade and does not serve without it.
func (pm *MultipoolerManager) writeHeartbeatForAckedProposal(ctx context.Context, lsn pgutil.LSN, startedAt time.Time) {
	if pm.replTracker == nil {
		return
	}
	if err := pm.upgradeHeartbeatTable(ctx); err != nil {
		pm.logger.WarnContext(ctx, "failed to upgrade the heartbeat table before an acked rule proposal", "error", err)
	}
	if err := pm.replTracker.HeartbeatWriter().WriteProven(ctx, lsn, startedAt); err != nil {
		pm.logger.WarnContext(ctx, "failed to write the heartbeat for an acked rule proposal", "lsn", lsn.String(), "error", err)
	}
}

// PrimaryStatus gets the status of the leader server
func (pm *MultipoolerManager) PrimaryStatus(ctx context.Context) (*multipoolermanagerdatapb.PrimaryStatus, error) {
	if err := pm.checkReady(); err != nil {
		return nil, err
	}

	// Check PRIMARY guardrails (non-recovery mode)
	if err := pm.checkPrimaryGuardrails(ctx); err != nil {
		return nil, err
	}

	status, err := pm.getPrimaryStatusInternal(ctx)
	if err != nil {
		return nil, err
	}

	return status, nil
}

// PrimaryPosition gets the current LSN position of the leader
func (pm *MultipoolerManager) PrimaryPosition(ctx context.Context) (string, error) {
	if err := pm.checkReady(); err != nil {
		return "", err
	}

	// Check PRIMARY guardrails (non-recovery mode)
	if err := pm.checkPrimaryGuardrails(ctx); err != nil {
		return "", err
	}

	// Get current primary LSN position
	return pm.getPrimaryLSN(ctx)
}

// StopReplicationAndGetStatus stops PostgreSQL replication (replay and/or receiver based on mode) and returns the status
func (pm *MultipoolerManager) StopReplicationAndGetStatus(ctx context.Context, mode multipoolermanagerdatapb.ReplicationPauseMode, wait bool) (*multipoolermanagerdatapb.StandbyReplicationStatus, error) {
	if err := pm.checkReady(); err != nil {
		return nil, err
	}

	// Acquire the action lock to ensure only one mutation runs at a time
	ctx, err := pm.actionLock.Acquire(ctx, "StopReplicationAndGetStatus")
	if err != nil {
		return nil, err
	}
	defer pm.actionLock.Release(ctx)

	// Check REPLICA guardrails (recovery mode)
	if err = pm.checkReplicaGuardrails(ctx); err != nil {
		return nil, err
	}

	status, err := pm.pauseReplication(ctx, mode, wait)
	if err != nil {
		return nil, err
	}

	pm.logger.InfoContext(ctx, "StopReplicationAndGetStatus completed", //nolint:sloglint // message intentionally starts with an operation name or proper noun
		"last_replay_lsn", status.LastReplayLsn,
		"last_receive_lsn", status.LastReceiveLsn,
		"is_paused", status.IsWalReplayPaused,
		"pause_state", status.WalReplayPauseState,
		"primary_conn_info", status.PrimaryConnInfo)

	return status, nil
}

// demoteToStandbyLocked performs the core demotion logic: it drains the pooler
// (DRAINING), captures the final LSN, signals resignation, and restarts postgres
// as a standby so the node stays in the cluster as a replication target. It does
// not perform a graceful switchover — this is the forced path used by Recruit when
// consensus has revoked this node's leadership.
//
// REQUIRES: action lock must already be held by the caller.
//
// Serving is left DRAINING (not DISABLED): once the node is back as a healthy
// standby, the postgres monitor's reconcile re-enables serving so it rejoins the
// read pool. The drain runs entirely under the action lock, so by the time the
// monitor can act, the drain has finished.
func (pm *MultipoolerManager) demoteToStandbyLocked(ctx context.Context, consensusTerm int64, drainTimeout time.Duration) error {
	// Verify action lock is held
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return err
	}

	// === Validation & State Check ===

	// Guard rail: Demote can only be called on a PRIMARY
	if err := pm.checkPrimaryGuardrails(ctx); err != nil {
		return err
	}

	// Check current demotion state
	state, err := pm.checkDemotionState(ctx)
	if err != nil {
		return err
	}

	// If everything is already complete, return early (fully idempotent): the
	// record no longer advertises PRIMARY and postgres is read-only.
	if state.routingState.GetRole() != clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY && state.isReadOnly {
		return nil
	}

	// Transition to DRAINING — rejects all queries and stops heartbeat. This
	// ensures no new writes arrive while we drain existing connections. DRAINING
	// (not DISABLED) marks this as a transient drain: if we error out before
	// re-serving below, the monitor recovers the node from DRAINING -> SERVING.
	if err := pm.stateManager.Mutate(ctx, func(s *servingStateMutation) {
		if s.ServingStatus == clustermetadatapb.PoolerServingStatus_SERVING {
			s.ServingStatus = clustermetadatapb.PoolerServingStatus_DRAINING
		}
	}); err != nil {
		return mterrors.Wrap(err, "failed to transition to DRAINING")
	}

	// Drain write connections

	if err := pm.drainWriteActivity(ctx, drainTimeout); err != nil {
		return err
	}

	// Terminate Remaining Write Connections

	connectionsTerminated, err := pm.terminateWriteConnections(ctx)
	if err != nil {
		// Log but don't fail - connections will eventually timeout
		pm.logger.WarnContext(ctx, "failed to terminate write connections", "error", err)
	}

	// Capture State & Make PostgreSQL Read-Only
	finalLSN, err := pm.getPrimaryLSN(ctx)
	if err != nil {
		pm.logger.ErrorContext(ctx, "failed to capture final LSN", "error", err)
		return err
	}

	// Signal voluntary resignation so the coordinator can trigger an immediate
	// election without waiting for a heartbeat timeout. Use this node's own
	// primary_term (not the incoming consensusTerm) so the coordinator can
	// correlate the signal with the term at which this node was elected.
	// setResignedLeaderAtTerm broadcasts internally on a change so multiorch
	// sees leadership_status.REQUESTING_DEMOTION before the next periodic
	// health stream interval fires.
	if cs := pm.consensusMgr.CachedConsensusStatus(); commonconsensus.SelfConsensusRole(cs) == commonconsensus.ConsensusRoleLeader {
		if err := pm.consensusMgr.SetResignedLeaderAtTerm(ctx, cs.GetCurrentPosition().GetPosition()); err != nil {
			return mterrors.Wrap(err, "failed to set resigned primary term")
		}
	}

	// restore_command should never be set on a cohort member in recovery mode, so make sure
	// it's cleared just in case. The reload inside resetRestoreCommand is redundant here
	// specifically — restartPostgresAsStandby below does a full restart, which re-reads
	// postgresql.auto.conf from disk regardless — but harmless, so not worth a separate
	// no-reload variant just for this one call site.
	if err := pm.resetRestoreCommand(ctx); err != nil {
		return mterrors.Wrap(err, "failed to clear restore_command before demote restart")
	}
	// NOTE: No need to explicitly kill the restore command because postgres is not in recovery
	// mode, so it should not be running the restore command.

	// Restart PostgreSQL as standby. Unlike the old stop-only path, this keeps
	// the node in the cluster as a replication target, avoiding timeline divergence
	// in most cases. The coordinator still uses pg_rewind for nodes that diverged.
	if err := pm.restartPostgresAsStandby(ctx, state); err != nil {
		return err
	}

	// Slot-based replication (flag-gated): the restart terminated this node's
	// walsenders, so its former follower physical slots are now inactive and
	// obsolete. Drop them so they don't pin WAL on a node that no longer backs
	// any followers. Best-effort — a later demote / the monitor can retry.
	if err := pm.dropManagedPhysicalSlots(ctx); err != nil {
		pm.logger.WarnContext(ctx, "failed to drop managed physical slots after demote (non-fatal)", "error", err)
	}
	// Likewise drop any logical failover slots this node still owns as un-synced
	// originals from when it was primary: slot-sync cannot replace a same-named
	// original, so it would freeze and invalidate, disqualifying this node as a
	// failover target. Dropping them lets slot-sync recreate synced copies.
	if err := pm.dropOrphanedFailoverSlots(ctx); err != nil {
		pm.logger.WarnContext(ctx, "failed to drop orphaned logical failover slots after demote (non-fatal)", "error", err)
	}

	// Mark the WAL as rewind-suspect: this node was just demoted, so the next
	// restart-as-standby (the monitor's demote path or its divergence-rewind
	// path) must run pg_rewind before trusting local WAL.
	if err := pm.markSuspectedDivergence(ctx); err != nil {
		pm.logger.ErrorContext(ctx, "failed to set suspected divergence on emergency demote", "error", err)
	}

	// Publish the physical standby role, but keep the node DRAINING while its WAL
	// remains rewind-suspect. The rewind path re-enables reads after it clears the
	// flag.
	if err := pm.stateManager.fixDrift(ctx, pgmode.InRecovery, pm.consensusMgr.SuspectedDivergence(), pm.migrationServingHold()); err != nil {
		return mterrors.Wrap(err, "failed to publish standby state after demote")
	}

	pm.logger.InfoContext(ctx, "demote completed successfully",
		"final_lsn", finalLSN,
		"consensus_term", consensusTerm,
		"connections_terminated", connectionsTerminated)

	return nil
}

// SetPostgresRestartsEnabled enables or disables automatic PostgreSQL restarts by the monitor.
// When disabled, the monitor continues to run and detect problems but will not auto-restart
// a stopped PostgreSQL instance. Used by tests and demos during controlled failovers.
func (pm *MultipoolerManager) SetPostgresRestartsEnabled(ctx context.Context, req *multipoolermanagerdatapb.SetPostgresRestartsEnabledRequest) (*multipoolermanagerdatapb.SetPostgresRestartsEnabledResponse, error) {
	pm.postgresRestartsDisabled.Store(!req.Enabled)
	pm.logger.InfoContext(ctx, "SetPostgresRestartsEnabled RPC called", "enabled", req.Enabled) //nolint:sloglint // message intentionally starts with an operation name or proper noun
	return &multipoolermanagerdatapb.SetPostgresRestartsEnabledResponse{}, nil
}

// ====================================================================================
// Helper methods for stale-primary demotion (used by SetPrimary)
// ====================================================================================

// pgctldStopWithEscalation walks pgctldStopModes calling pgctld.Stop, returning
// nil as soon as a mode succeeds or postgres is already stopped, or the last
// error if every mode fails. Caller is responsible for any Pause()/resume()
// or other lifecycle bookkeeping; this function only drives pgctld.
func (pm *MultipoolerManager) pgctldStopWithEscalation(ctx context.Context) error {
	if pm.pgctldClient == nil {
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "pgctld client not initialized")
	}

	var lastErr error
	for _, m := range pgctldStopModes {
		stepCtx, cancel := context.WithTimeout(ctx, m.timeout)
		_, err := pm.pgctldClient.Stop(stepCtx, &pgctldpb.StopRequest{
			Mode:    m.name,
			Timeout: durationpb.New(m.timeout),
		})
		cancel()
		if err == nil {
			pm.logger.InfoContext(ctx, "pgctld.Stop succeeded", "mode", m.name)
			return nil
		}
		// Treat "already stopped" as success: handles races where postgres
		// stopped between our check and the stop call, and earlier-mode
		// escalation that already brought postgres down.
		errMsg := err.Error()
		if strings.Contains(errMsg, "not running") ||
			strings.Contains(errMsg, "no child processes") ||
			strings.Contains(errMsg, "no such process") {
			pm.logger.InfoContext(ctx, "postgres already stopped, continuing",
				"mode", m.name, "error", errMsg)
			return nil
		}
		lastErr = err
		pm.logger.WarnContext(ctx, "pgctld.Stop failed; escalating",
			"mode", m.name, "timeout", m.timeout, "error", err)
	}
	return mterrors.Wrap(lastErr, "failed to stop postgres after fast/immediate escalation")
}

// restartAsStandbyLocked is the shared core of the stale-primary branch of
// SetPrimary and the monitor's divergence-rewind paths: it pauses the manager,
// stops postgres, runs pg_rewind against source iff suspectedDivergence is set
// (patching pgbackrest paths in postgresql.auto.conf after the rewind
// copies them from source), then restarts postgres as standby and
// resumes the manager.
//
// Gating on suspectedDivergence: callers raise the flag when this node's WAL may
// have diverged from the cluster's chosen history (demoteToStandbyLocked sets it
// after an emergency demote; SetPrimary's stale-primary branch sets it; the
// monitor sets it for a stale-primary demote, after crash recovery against a
// different leader, and for a standby stuck unable to stream from its recorded
// leader). When the flag is clear we
// skip even the pg_rewind dry-run — the WAL is trusted and we just need to
// come back as a standby. The flag is cleared only after postgres restarts and
// is verified in recovery mode below, NOT as soon as pg_rewind returns: an early
// rewind from a not-yet-checkpointed leader can stamp minRecoveryPoint onto the
// wrong timeline and FATAL on startup, so a doomed restart must re-run the rewind
// on retry (against the by-then-checkpointed leader) rather than skip it. pg_rewind
// is idempotent on an already-rewound target, so re-running it is safe.
//
// The manager is guaranteed to be resumed before this function returns, even
// on error paths — that's the whole reason for the Pause/defer-resume
// envelope.
//
// Caller must hold the action lock.
func (pm *MultipoolerManager) restartAsStandbyLocked(
	ctx context.Context,
	sourceHost string,
	sourcePort int32,
) (rewindPerformed bool, err error) {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return false, err
	}
	if pm.pgctldClient == nil {
		return false, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "pgctld client not initialized")
	}
	// A data directory modified by a pg_rewind that did not complete cannot be
	// rewound again or started; the node is waiting to be replaced.
	if tainted, err := pm.rewindTainted().present(); err != nil {
		return false, mterrors.Wrap(err, "failed to check rewind taint marker")
	} else if tainted {
		return false, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			"data directory was modified by a pg_rewind that did not complete; the node must be replaced")
	}

	// Callers must only reach here once the source (the new leader) is
	// rewind-ready — it has checkpointed onto its current timeline. See the
	// rewind_ready gates in setPrimaryLocked, the monitor's demote-stale-primary
	// path, and FixReplicationAction. This matters because restarting a diverged
	// node as a standby of the source without first rewinding would FATAL on the
	// node's own un-replicated WAL (it forked off the old timeline past where the
	// surviving timeline branched), so we never restart-without-rewind here; the
	// pg_rewind dry-run (cheap when there's no divergence) runs whenever divergence
	// is suspected.
	wantRewind := pm.consensusMgr.SuspectedDivergence()

	if wantRewind {
		// pg_rewind rewinds to the last shared checkpoint, not the last common
		// WAL position, so this pooler must not be trusted for quorum again
		// until it catches back up — see ConsensusPromises.EnsureRecruitBlockedUntilAtLeast.
		// Measure the position now, before Pause() below closes the connection
		// pool this needs, and while postgres is still up: pgctldStopWithEscalation
		// further down leaves nothing left to query.
		//
		// Postgres might already be in recovery mode if, for example, rewind was needed
		// but the primary hadn't taken a checkpoint yet, so we might have demoted a stale
		// primary but ended up back here trying to rewind.
		pgMode, err := pm.postgresMode(ctx)
		if err != nil {
			return false, mterrors.Wrap(err, "failed to check recovery status before rewind")
		}
		if !pgMode.OutOfRecovery() {
			if _, err := pm.pauseReplication(ctx,
				multipoolermanagerdatapb.ReplicationPauseMode_REPLICATION_PAUSE_MODE_RECEIVER_ONLY,
				true /* wait */); err != nil {
				return false, mterrors.Wrap(err, "failed to pause replication before rewind")
			}
			// Clear restore_command (and stop any in-flight archive-get) so the
			// completion measurement replays only local WAL. A rewinding node is
			// (re)joining as a cohort member, which must advance only by streaming
			// from the leader, never from the archive — and waitForReplayComplete
			// asserts this via checkNoWALSource. Resetting the GUC alone only
			// affects the next fetch decision, so an already-running restore_command
			// must be stopped too.
			if err := pm.resetRestoreCommand(ctx); err != nil {
				return false, mterrors.Wrap(err, "failed to clear restore_command before replay-completion wait")
			}
			if err := pm.stopRestoreCommand(ctx); err != nil {
				return false, mterrors.Wrap(err, "failed to stop in-flight restore_command before replay-completion wait")
			}
			if _, err := pm.waitForReplayComplete(ctx); err != nil {
				return false, mterrors.Wrap(err, "failed waiting for replay to complete before rewind")
			}
		}
		status, err := pm.consensusMgr.ConsensusStatus(ctx)
		if err != nil {
			return false, mterrors.Wrap(err, "failed to read position before rewind")
		}
		floor := commonconsensus.LsnPositionOf(status.GetCurrentPosition())
		if err := pm.consensusMgr.Promises().EnsureRecruitBlockedUntilAtLeast(ctx, floor); err != nil {
			return false, mterrors.Wrap(err, "failed to record recruit position floor")
		}
	}

	// Point of no return. The measurement above ran on the caller's ctx and is
	// safe to abort — postgres is still up and the data directory is untouched.
	// From here we stop postgres and (if diverged) pg_rewind it, which mutates the
	// data directory in place and is not transactional: abandoning midway leaves a
	// half-rewound, unstartable directory. This function is reached under an
	// incoming SetPrimary RPC whose context carries multiorch's action budget (e.g.
	// FixReplication's 45s), and a rewind can outlive that budget because its
	// runtime scales with retained pg_wal. So detach the destructive sequence from
	// the caller's cancellation (actionlock.Detach) — keeping the action lock so
	// the monitor still cannot start postgres underneath us, and preserving
	// telemetry — under our own generous timeout. If the caller's deadline
	// fires, its RPC returns while this sequence keeps running to a valid
	// standby (or a definitive failure); the caller simply retries and finds
	// the node already healed.
	opCtx, cancel := pm.detachRewindOpContext(ctx)
	defer cancel()
	ctx = opCtx

	pm.logger.InfoContext(ctx, "pausing manager and stopping Postgres to restart as standby",
		"source_host", sourceHost, "source_port", sourcePort, "rewind_pending", wantRewind)
	// Pause without stopping the monitor: every caller either runs inside the
	// monitor callback (backpressure prevents a concurrent iteration, and
	// self-stopping would deadlock) or holds the action lock (the monitor blocks on
	// it before acting), so there is nothing to stop.
	resume := pm.Pause(ctx)
	defer resume(ctx) // safety net; explicit resume() below after restart succeeds

	if err := pm.pgctldStopWithEscalation(ctx); err != nil {
		return false, mterrors.Wrap(err, "stop postgres")
	}

	if wantRewind {
		// Record how long this rewind waited for the source leader to become
		// rewind-ready, measured from when we learned of this leader
		// (RecordTermPrimary). ~0 when the leader was already rewind-ready by the
		// time we learned of it (its post-promotion checkpoint had completed);
		// seconds when we had to defer the rewind waiting for that checkpoint. Emit
		// once per leader change so a rewind that fails and is re-attempted against
		// the same leader is not double-counted.
		if observedAt := pm.consensusMgr.LeaderObservedAt(); !observedAt.IsZero() && !observedAt.Equal(pm.consensusMgr.RewindWaitEmittedFor()) {
			pm.consensusMgr.SetRewindWaitEmittedFor(observedAt)
			waited := time.Since(observedAt)
			pm.logger.InfoContext(ctx, "proceeding with pg_rewind; leader is rewind-ready",
				"waited_for_rewind_ready", waited.String(),
				"source_host", sourceHost, "source_port", sourcePort)
			pm.metrics.recordRewindCheckpointWait(ctx, waited)
		}
		rewindPerformed, err = pm.runPgRewind(ctx, sourceHost, sourcePort)
		if err != nil {
			return false, mterrors.Wrap(err, "pg_rewind")
		}
		// suspectedDivergence is intentionally NOT cleared here. It is cleared only
		// after postgres restarts and is verified in recovery mode below, because a
		// rewind that returns success can still leave an un-startable node: an early
		// rewind from a not-yet-checkpointed leader stamps minRecoveryPoint onto the
		// wrong timeline, and postgres FATALs on startup. Clearing here would let the
		// next attempt skip the rewind (wantRewind=false) and merely retry the doomed
		// start; keeping it set means the retry re-runs pg_rewind against the
		// (by-then-checkpointed) leader and actually recovers.
		//
		// pg_rewind copies postgresql.auto.conf from source, baking source's
		// own pooler paths into pgbackrest commands (restore_command,
		// archive_command). Patch them back to this pooler's paths before
		// restart so postgres reads the corrected file. Best-effort: log and
		// continue on error rather than abort the demote.
		if err := pm.fixPgBackRestPaths(ctx); err != nil {
			pm.logger.ErrorContext(ctx, "failed to fix pgbackrest paths after pg_rewind; WAL archiving may fail until next rewind", "error", err)
		}
		// pg_rewind copied the source's postgresql.auto.conf, which may carry a
		// (previously inert) restore_command. Strip it so the restarted standby
		// cannot replay from the archive — it must stream only from the leader.
		// Postgres is stopped here, so this edits the file directly rather than
		// using ALTER SYSTEM.
		if err := pm.dropRestoreCommandFromAutoConf(ctx); err != nil {
			return false, mterrors.Wrap(err, "remove restore_command after pg_rewind")
		}
	}

	// Write primary_conninfo into postgresql.auto.conf now, while postgres is
	// down, so the standby starts already able to stream from source. The SQL
	// write below (setPrimaryConnInfoLocked) provides the same value but only
	// once postgres accepts connections — and a standby that needs leader WAL
	// to reach consistency never gets there: it comes up "held" (the monitor
	// deliberately drops conninfo before a suspected-divergence start) yet can
	// only be un-held by the WAL this conninfo would let it stream. That
	// circular deadlock wedged a k3s shard for 25+ minutes on 2026-08-12 until
	// the PVC was wiped. Best-effort like the auto.conf surgery above: on
	// failure the SQL path below still covers nodes that can reach consistency.
	//
	// Skipped when replication is manually stopped — a file write here would
	// bypass the admin pause that setPrimaryConnInfoLocked enforces (it is the
	// single check keeping StopReplication honored; see its doc comment). The
	// SQL path below then refuses loudly, preserving pre-file-write behavior.
	if pm.walReceiverManuallyStopped.Load() {
		pm.logger.InfoContext(ctx, "skipping pre-start primary_conninfo file write: replication manually stopped via StopReplication")
	} else {
		// Assembled and rendered through the same single source of truth as the
		// SQL path (expectedPrimaryConnInfoAt / buildPrimaryConnInfo), so the
		// drift check compares like against like no matter which path wrote it.
		expected := pm.expectedPrimaryConnInfoAt(sourceHost, sourcePort)
		if expected.GetPassfile() == "" {
			// Same diagnosability warning as setPrimaryConnInfoLocked: without a
			// passfile the walreceiver will fail SCRAM until the drift check
			// self-heals the conninfo once pgpassPath is known.
			pm.logger.WarnContext(ctx, "writing primary_conninfo without passfile (pgpassPath not set yet); standby cannot authenticate to primary until reconciled",
				"host", sourceHost, "port", sourcePort)
		}
		if err := pm.setAutoConfSetting(ctx, "primary_conninfo", buildPrimaryConnInfo(expected)); err != nil {
			pm.logger.ErrorContext(ctx, "failed to write primary_conninfo to postgresql.auto.conf before standby start; a standby that cannot reach consistency will stay held until reconciled",
				"error", err)
		}
	}

	// Restart as standby. pgctld writes standby.signal before launching; this is
	// redundant on the divergence path (runPgRewind passes -R, which already
	// wrote it) but necessary on the no-divergence and no-rewind paths where
	// postgres was just stopped and needs to come back as a standby.
	if _, err := pm.pgctldClient.Restart(ctx, &pgctldpb.RestartRequest{
		Mode:      "fast",
		AsStandby: true,
	}); err != nil {
		return false, mterrors.Wrap(err, "restart postgres as standby")
	}

	// Resume the manager now that postgres is back up. The deferred resume()
	// remains in place as a safety net for the path below.
	resume(ctx)

	if err := pm.waitForDatabaseConnection(ctx); err != nil {
		return false, mterrors.Wrap(err, "wait for database after restart as standby")
	}

	// Sanity check: postgres must come back in recovery mode.
	pgMode, err := pm.postgresMode(ctx)
	if err != nil {
		return false, mterrors.Wrap(err, "verify standby status after restart")
	}
	if pgMode.OutOfRecovery() {
		return false, mterrors.New(mtrpcpb.Code_INTERNAL, "server not in recovery mode after restart as standby")
	}

	// Point primary_conninfo at source. The helper's contract is "postgres
	// is a working standby of source on return"; making this unconditional
	// avoids the bug class where pg_rewind copies the source's auto.conf
	// (which has no primary_conninfo, since source is a primary) and leaves
	// the WAL receiver idle. Discovered in the mg-scale12 AZ-outage test
	// (2026-05-29). Idempotent re-write when conninfo already points at
	// source.
	//
	// (false, false): postgres just restarted, so there's no in-flight
	// replication to pause, and WAL replay isn't paused — it starts
	// automatically once postgres reads the new conninfo.
	if err := pm.setPrimaryConnInfoLocked(ctx, sourceHost, sourcePort, false, false); err != nil {
		return false, mterrors.Wrap(err, "set primary_conninfo after restart as standby")
	}

	// Postgres restarted, verified in recovery mode, and primary_conninfo points at
	// the source: a working standby. Only now do we consider any suspected
	// divergence resolved (see the note on the rewind path above for why clearing
	// is deferred to here rather than right after pg_rewind returns).
	if wantRewind {
		if _, err := pm.consensusMgr.SetSuspectedDivergence(ctx, false); err != nil {
			pm.logger.ErrorContext(ctx, "failed to clear suspected divergence after restart as standby", "error", err)
		}
	}

	// The rewind recovery completed and postgres is verified back up as a standby,
	// so archive restore is disabled and the data directory is no longer
	// mid-rewind: clear the sentinel. A failure here is not fatal — the node
	// is healthy — but leaves a stale sentinel that the monitor's healthy path would
	// otherwise re-arm into a benign no-op re-rewind, so surface it as a warning.
	if err := pm.rewindSentinel().remove(); err != nil {
		pm.logger.WarnContext(ctx, "failed to remove rewind sentinel after successful restart as standby", "error", err)
	}

	return rewindPerformed, nil
}

// runPgRewind runs pg_rewind to sync with source.
// Returns true if rewind was performed, false if not needed.
func (pm *MultipoolerManager) runPgRewind(ctx context.Context, sourceHost string, sourcePort int32) (performed bool, err error) {
	if pm.pgctldClient == nil {
		return false, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "pgctld client not initialized")
	}

	// Persist the restart guard before installing restore_command. From this point
	// until restartAsStandbyLocked verifies a streaming standby, a crash must not
	// allow the monitor to start postgres without first clearing archive recovery.
	if err := pm.rewindSentinel().write(); err != nil {
		return false, mterrors.Wrap(err, "failed to write rewind sentinel before pg_rewind")
	}

	// Resolve an earlier run whose outcome was never assessed before launching
	// another: the new attempt marker would overwrite its evidence.
	if tainted, err := pm.settleRewindAttempt(ctx); err != nil {
		return false, mterrors.Wrap(err, "failed to settle earlier pg_rewind run")
	} else if tainted {
		return false, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			"an earlier pg_rewind modified the data directory and did not complete")
	}

	// Get application name for replication connection
	pid := pm.servicePoolerID

	rewindExtraArgs := pm.prepareRewindRestoreSource(ctx)
	if rewindExtraArgs != nil {
		// Always remove the temporary restore_command, even if the rewind fails.
		defer func() {
			if cleanupErr := pm.dropRestoreCommandFromAutoConf(context.WithoutCancel(ctx)); cleanupErr != nil {
				err = errors.Join(err, mterrors.Wrap(cleanupErr, "remove temporary restore_command after pg_rewind"))
			}
		}()
	}

	pm.logger.InfoContext(ctx, "running pg_rewind dry-run (may do crash recovery)",
		"source_host", sourceHost, "source_port", sourcePort)

	// Dry-run to check if rewind is needed
	dryRunReq := &pgctldpb.PgRewindRequest{
		SourceHost:      sourceHost,
		SourcePort:      sourcePort,
		DryRun:          true,
		ApplicationName: pid.AppName(),
		ExtraArgs:       rewindExtraArgs,
	}
	dryRunStart := time.Now()
	dryRunResp, err := pm.pgctldClient.PgRewind(ctx, dryRunReq)
	dryRunDuration := time.Since(dryRunStart)
	pm.metrics.recordRewindExecutionDuration(ctx, rewindPhaseDryRun, dryRunDuration)
	if err != nil {
		if dryRunResp != nil {
			pm.logger.ErrorContext(ctx, "pg_rewind dry-run failed", "error", err, "duration", dryRunDuration.String(), "output", dryRunResp.Output)
		}
		// A dry-run writes nothing, apart from the crash recovery pgctld runs first on
		// a target that was not cleanly stopped. That recovery is legitimate and leaves
		// the target cleanly stopped, so the directory is still intact and the run is
		// retryable. The attempt marker is only written before the mutating call.
		return false, mterrors.Wrap(err, "pg_rewind dry-run failed")
	}

	// Check if servers diverged
	if dryRunResp.Output != "" && strings.Contains(dryRunResp.Output, "servers diverged at") {
		pm.logger.InfoContext(ctx, "servers diverged, running pg_rewind with -R flag")

		runID := uuid.NewString()
		rewindReq := &pgctldpb.PgRewindRequest{
			SourceHost:      sourceHost,
			SourcePort:      sourcePort,
			DryRun:          false,
			ApplicationName: pid.AppName(),
			ExtraArgs:       append([]string{"-R"}, rewindExtraArgs...),
			RunId:           runID,
		}
		// The reference for telling, after a failure, whether pg_rewind modified the
		// data directory (see rewind_sentinel.go), carrying the run id that is
		// fenced before the directory is judged. It is written after the dry-run
		// so that the crash recovery done there is not mistaken for the rewind.
		if err := pm.rewindAttemptFor(runID).write(); err != nil {
			return false, mterrors.Wrap(err, "failed to write rewind attempt marker before pg_rewind")
		}
		rewindStart := time.Now()
		rewindResp, err := pm.pgctldClient.PgRewind(ctx, rewindReq)
		rewindDuration := time.Since(rewindStart)
		pm.metrics.recordRewindExecutionDuration(ctx, rewindPhaseRewind, rewindDuration)
		if err != nil {
			if rewindResp != nil {
				pm.logger.ErrorContext(ctx, "pg_rewind failed", "error", err, "duration", rewindDuration.String(), "output", rewindResp.Output)
			}
			return false, pm.failRewindRun(ctx, mterrors.Wrap(err, "pg_rewind failed"))
		}

		pm.logger.InfoContext(ctx, "pg_rewind completed", "duration", rewindDuration.String(), "dry_run_duration", dryRunDuration.String())
		pm.passRewindRun(ctx)
		return true, nil
	}

	pm.logger.InfoContext(ctx, "no divergence, skipping rewind")
	return false, nil
}

// prepareRewindRestoreSource temporarily sets restore_command in
// postgresql.auto.conf and returns the pg_rewind args that use it, so pg_rewind
// can fetch WAL already recycled from local pg_wal.
//
// This keeps the "cohort members never replay from the archive" invariant (see
// resetRestoreCommand): pg_rewind only reads WAL to find the last common
// checkpoint, and the caller removes the setting once the rewind ends.
//
// Returns nil, meaning rewind without -c, if no backup config is available or
// the setting cannot be written.
func (pm *MultipoolerManager) prepareRewindRestoreSource(ctx context.Context) []string {
	if pm.backup == nil {
		return nil
	}
	restoreCommand, err := pm.backup.RestoreCommand(pm.supportsWALWrappers(ctx), pm.record.PoolerDir())
	if err != nil {
		pm.logger.InfoContext(ctx, "no backup config; running pg_rewind without --restore-target-wal", "reason", err.Error())
		return nil
	}
	if err := pm.setAutoConfSetting(ctx, "restore_command", restoreCommand); err != nil {
		pm.logger.WarnContext(ctx, "failed to set restore_command for pg_rewind; running without --restore-target-wal", "error", err)
		return nil
	}
	return []string{"--restore-target-wal"}
}

// fixPgBackRestPaths fixes the pgbackrest paths in postgresql.auto.conf
// After pg_rewind, the restore_command and archive_command may have paths from another pooler
// This function updates them to point to the current pooler's directories
// dropRestoreCommandFromAutoConf removes any restore_command entry from
// postgresql.auto.conf by editing the file directly. Used after pg_rewind, which
// overwrites the target's postgresql.auto.conf with the source's copy — and the
// source (a primary that was once restored from a backup) may carry an inert
// restore_command. Left in place it would become active on the restarted standby,
// letting recovery pull WAL from the archive; a cohort member must advance only by
// streaming from the leader. Editing the file (rather than ALTER SYSTEM RESET) is
// required here because postgres is stopped at this point in restartAsStandbyLocked.
func (pm *MultipoolerManager) dropRestoreCommandFromAutoConf(ctx context.Context) error {
	// The standby must stream only from the leader, never replay from the archive.
	return pm.dropAutoConfSettings(ctx, "restore_command")
}

// editAutoConf reads postgresql.auto.conf, applies transform, and replaces it
// durably, preserving owner, group and mode, only when the transform reports a
// change. Call it only while postgres is stopped: unlike ALTER SYSTEM, the
// file edit is not coordinated with the running server.
func (pm *MultipoolerManager) editAutoConf(ctx context.Context, transform func(content string) (string, bool)) error {
	return pm.editAutoConfWith(ctx, fileutil.AtomicReplaceFile, transform)
}

func (pm *MultipoolerManager) editAutoConfWith(ctx context.Context, write func(string, []byte) error, transform func(content string) (string, bool)) error {
	autoConfPath := filepath.Join(postgresDataDir(), "postgresql.auto.conf")

	info, err := os.Lstat(autoConfPath)
	if err != nil {
		return mterrors.Wrap(err, "failed to stat postgresql.auto.conf")
	}
	if !info.Mode().IsRegular() {
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "postgresql.auto.conf is not a regular file")
	}
	content, err := os.ReadFile(autoConfPath)
	if err != nil {
		return mterrors.Wrap(err, "failed to read postgresql.auto.conf")
	}

	updated, changed := transform(string(content))
	if !changed {
		return nil
	}

	pm.logger.InfoContext(ctx, "rewriting postgresql.auto.conf", "file", autoConfPath)
	if err := write(autoConfPath, []byte(updated)); err != nil {
		return mterrors.Wrap(err, "failed to write postgresql.auto.conf")
	}
	return nil
}

// autoConfLineSets reports whether an auto.conf line sets the named setting,
// matching the name at a token boundary so e.g. "primary_conninfo" does not
// also match "primary_conninfo_extra".
func autoConfLineSets(line, name string) bool {
	key, _ := splitAutoConfSetting(line)
	return strings.EqualFold(key, name)
}

// PostgreSQL setting names are case-insensitive and the '=' is optional.
// Split only the name; command paths, arguments and quotes keep their case.
func splitAutoConfSetting(line string) (name, value string) {
	line = strings.TrimSpace(line)
	i := strings.IndexAny(line, " \t=")
	if i < 0 {
		return line, ""
	}
	return line[:i], strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line[i:]), "="))
}

// dropAutoConfSettings removes every postgresql.auto.conf line that sets one of
// the named settings. postgresql.auto.conf holds one "name = 'value'" ALTER
// SYSTEM entry per line, so a line-oriented filter is sufficient. No-op when none
// are present.
func (pm *MultipoolerManager) dropAutoConfSettings(ctx context.Context, names ...string) error {
	return pm.editAutoConf(ctx, func(content string) (string, bool) {
		lines := strings.Split(content, "\n")
		kept := lines[:0]
		dropped := false
		for _, line := range lines {
			match := false
			for _, name := range names {
				if autoConfLineSets(line, name) {
					match = true
					break
				}
			}
			if match {
				dropped = true
				continue
			}
			kept = append(kept, line)
		}
		return strings.Join(kept, "\n"), dropped
	})
}

// autoConfNameRe matches a valid GUC name: an identifier, optionally qualified
// with one dot (the extension/custom-GUC form). Anything else — spaces, '=',
// quotes, line breaks — would corrupt the line-oriented auto.conf format.
var autoConfNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

// setAutoConfSetting writes a "name = 'value'" entry into postgresql.auto.conf,
// replacing an existing entry for name in place (dropping any duplicates —
// postgres reads the last occurrence, so stray duplicates must not survive a
// set) or appending one when absent. Idempotent: no write when the entry
// already matches. Like dropAutoConfSettings it edits the file directly, so it
// is safe while postgres is stopped — which is its whole reason to exist:
// ALTER SYSTEM needs a postgres that can accept connections, and the paths
// that need this helper run exactly when postgres can't.
//
// An invalid name or an unquotable value (embedded line break) is rejected
// rather than written: either would indicate a bug in the caller, and writing
// it would corrupt the config file postgres reads at startup.
func (pm *MultipoolerManager) setAutoConfSetting(ctx context.Context, name, value string) error {
	if !autoConfNameRe.MatchString(name) {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT,
			fmt.Sprintf("invalid configuration parameter name %q", name))
	}
	quoted, err := ast.QuoteConfValue(value)
	if err != nil {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, err.Error())
	}
	entry := name + " = " + quoted
	return pm.editAutoConf(ctx, func(content string) (string, bool) {
		lines := strings.Split(content, "\n")
		out := make([]string, 0, len(lines)+1)
		replaced := false
		changed := false
		for _, line := range lines {
			if !autoConfLineSets(line, name) {
				out = append(out, line)
				continue
			}
			if replaced {
				// Duplicate entry: drop it (last-occurrence-wins would otherwise
				// override the entry written above).
				changed = true
				continue
			}
			replaced = true
			out = append(out, entry)
			if strings.TrimSpace(line) != strings.TrimSpace(entry) {
				changed = true
			}
		}
		if !replaced {
			// Append, keeping the file newline-terminated like ALTER SYSTEM does.
			for len(out) > 0 && out[len(out)-1] == "" {
				out = out[:len(out)-1]
			}
			out = append(out, entry, "")
			changed = true
		}
		return strings.Join(out, "\n"), changed
	})
}

func (pm *MultipoolerManager) fixPgBackRestPaths(ctx context.Context) error {
	pm.mu.Lock()
	poolerDir := pm.record.PoolerDir()
	pm.mu.Unlock()

	if poolerDir == "" {
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "pooler directory not set")
	}

	// Replace all occurrences of old pooler paths with current pooler paths.
	// pgbackrest args (--config, --lock-path, --log-path, --pg1-path) follow the
	// pattern /some/path/pooler-X/data/...; rewrite the pooler-X/data segment to
	// this pooler's own dir. poolerDir is like /tmp/test_12345/pooler-1/data, so
	// go up two levels for the base and match /base/pooler-<anything>/data.
	baseDir := filepath.Dir(filepath.Dir(poolerDir))
	re := regexp.MustCompile(regexp.QuoteMeta(baseDir) + `/pooler-[^/]+/data`)
	return pm.editAutoConf(ctx, func(content string) (string, bool) {
		updated := re.ReplaceAllString(content, poolerDir)
		return updated, updated != content
	})
}

// syncCohortSlots keeps slot-based replication (flag-gated) in step with a
// committed cohort change. Added members get physical slots, so their
// primary_slot_name resolves once multiorch re-issues SetPrimary; removed members
// lose theirs, so they stop pinning WAL; synchronized_standby_slots tracks the new
// cohort. Best-effort: the rule is already committed, so a slot hiccup must not
// fail the change, and a later lifecycle event reconciles.
func (pm *MultipoolerManager) syncCohortSlots(ctx context.Context, added, removed, cohort []*clustermetadatapb.ID) {
	if len(added) > 0 {
		if err := pm.ensureFollowerPhysicalSlots(ctx, added); err != nil {
			pm.logger.WarnContext(ctx, "failed to create physical slots for added cohort members (non-fatal)", "error", err)
		}
	}
	if len(removed) > 0 {
		if err := pm.dropFollowerPhysicalSlots(ctx, removed); err != nil {
			pm.logger.WarnContext(ctx, "failed to drop physical slots for removed cohort members (non-fatal)", "error", err)
		}
	}
	if err := pm.setSynchronizedStandbySlots(ctx, cohort); err != nil {
		pm.logger.WarnContext(ctx, "failed to update synchronized_standby_slots after cohort change (non-fatal)", "error", err)
	}
}

// cohortChange returns the members of after that are not in before, and those
// of before that are not in after.
func cohortChange(before, after []*clustermetadatapb.ID) (added, removed []*clustermetadatapb.ID) {
	in := func(ids []*clustermetadatapb.ID, id *clustermetadatapb.ID) bool {
		return slices.ContainsFunc(ids, func(x *clustermetadatapb.ID) bool { return proto.Equal(x, id) })
	}
	for _, id := range after {
		if !in(before, id) {
			added = append(added, id)
		}
	}
	for _, id := range before {
		if !in(after, id) {
			removed = append(removed, id)
		}
	}
	return added, removed
}
