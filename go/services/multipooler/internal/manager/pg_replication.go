// Copyright 2025 Supabase, Inc.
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
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/timeouts"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	backupengine "github.com/multigres/multigres/go/services/multipooler/internal/manager/backup"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
	"github.com/multigres/multigres/go/tools/pgutil"
	"github.com/multigres/multigres/go/tools/retry"
	"github.com/multigres/multigres/go/tools/telemetry"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
)

// ============================================================================
// PostgreSQL Replication Operations
//
// This file contains methods and functions for querying and configuring
// PostgreSQL replication settings. These are low-level operations that
// directly interact with the database.
//
// For high-level orchestration logic (promotion, demotion, etc.), see
// manager.go and rpc_manager.go.
// ============================================================================

// ----------------------------------------------------------------------------
// Application Name Helpers
// ----------------------------------------------------------------------------

// ----------------------------------------------------------------------------
// Replication Status Query Methods
// ----------------------------------------------------------------------------

// postgresMode reports the physical recovery mode postgres is in, querying
// pg_is_in_recovery() and converting the raw bool to a pgmode.Mode at this
// boundary so callers propagate the typed value rather than a bool. On error
// returns pgmode.Unknown so a failed probe never reads as a writable primary.
func (pm *MultipoolerManager) postgresMode(ctx context.Context) (pgmode.Mode, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := pm.adminQuery(queryCtx, "SELECT pg_is_in_recovery()")
	if err != nil {
		return pgmode.Unknown, fmt.Errorf("failed to query pg_is_in_recovery: %w", err)
	}

	var inRecovery bool
	if err := executor.ScanSingleRow(result, &inRecovery); err != nil {
		return pgmode.Unknown, fmt.Errorf("failed to scan pg_is_in_recovery result: %w", err)
	}

	if inRecovery {
		return pgmode.InRecovery, nil
	}
	return pgmode.Primary, nil
}

// archiverStats reads pg_stat_archiver for the backup-health poller. NULL
// timestamps map to zero time.Time values. It reuses the manager's query path
// (no new connection pool) and is injected into the backup engine via
// SetArchiverStatsProvider.
func (pm *MultipoolerManager) archiverStats(ctx context.Context) (backupengine.ArchiverStats, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	// pg_stat_archiver gives wall-clock recency; the archive_status backlog
	// (LATERAL over pg_ls_archive_statusdir) gives the true pending age: .ready
	// files are completed segments awaiting archive, so min(modification) is
	// when the oldest one became ready. On a caught-up (incl. idle) primary
	// there are no .ready files, so pending_count is 0 and oldest_pending NULL.
	sql := `SELECT
		COALESCE(EXTRACT(EPOCH FROM s.last_archived_time)::bigint, 0) AS last_archived,
		COALESCE(EXTRACT(EPOCH FROM s.last_failed_time)::bigint, 0)   AS last_failed,
		s.failed_count,
		COALESCE(p.pending_count, 0)                                 AS pending_count,
		COALESCE(EXTRACT(EPOCH FROM p.oldest_pending)::bigint, 0)     AS oldest_pending
	FROM pg_stat_archiver s
	LEFT JOIN LATERAL (
		SELECT count(*) AS pending_count, min(modification) AS oldest_pending
		FROM pg_ls_archive_statusdir()
		WHERE name LIKE '%.ready'
	) p ON true`
	result, err := pm.adminQuery(queryCtx, sql)
	if err != nil {
		return backupengine.ArchiverStats{}, mterrors.Wrap(err, "failed to query pg_stat_archiver")
	}

	var lastArchived, lastFailed, failedCount, pendingCount, oldestPending int64
	if err := executor.ScanSingleRow(result, &lastArchived, &lastFailed, &failedCount, &pendingCount, &oldestPending); err != nil {
		return backupengine.ArchiverStats{}, mterrors.Wrap(err, "failed to scan pg_stat_archiver result")
	}

	stats := backupengine.ArchiverStats{FailedCount: failedCount, PendingCount: pendingCount}
	if lastArchived > 0 {
		stats.LastArchived = time.Unix(lastArchived, 0)
	}
	if lastFailed > 0 {
		stats.LastFailed = time.Unix(lastFailed, 0)
	}
	if oldestPending > 0 {
		stats.OldestPending = time.Unix(oldestPending, 0)
	}
	return stats, nil
}

// backupSettings reads the backup-relevant PostgreSQL settings, used both by
// the backup-health poller and to capture server_version for the backup-time
// pg_version annotation. These are cheap pg_settings reads (no forced I/O). It
// reuses the manager's query path and is injected into the backup engine via
// SetPGSettingsProvider.
func (pm *MultipoolerManager) backupSettings(ctx context.Context) (backupengine.PGSettings, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	sql := `SELECT
		COALESCE(current_setting('archive_command', true), '') AS archive_command,
		COALESCE(current_setting('archive_mode', true), '')    AS archive_mode,
		COALESCE(current_setting('restore_command', true), '') AS restore_command,
		COALESCE(split_part(current_setting('server_version', true), ' ', 1), '') AS server_version`
	result, err := pm.adminQuery(queryCtx, sql)
	if err != nil {
		return backupengine.PGSettings{}, mterrors.Wrap(err, "failed to query backup settings")
	}

	var archiveCommand, archiveMode, restoreCommand, serverVersion string
	if err := executor.ScanSingleRow(result, &archiveCommand, &archiveMode, &restoreCommand, &serverVersion); err != nil {
		return backupengine.PGSettings{}, mterrors.Wrap(err, "failed to scan backup settings result")
	}
	return backupengine.PGSettings{
		ArchiveCommand: archiveCommand,
		ArchiveMode:    archiveMode,
		RestoreCommand: restoreCommand,
		ServerVersion:  serverVersion,
	}, nil
}

// getPrimaryLSN gets the current WAL write location (primary only)
func (pm *MultipoolerManager) getPrimaryLSN(ctx context.Context) (string, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := pm.adminQuery(queryCtx, "SELECT pg_current_wal_lsn()::text")
	if err != nil {
		return "", mterrors.Wrap(err, "failed to get current WAL LSN")
	}
	var lsn string
	if err := executor.ScanSingleRow(result, &lsn); err != nil {
		return "", mterrors.Wrap(err, "failed to scan WAL LSN result")
	}
	return lsn, nil
}

// rewindSourceReady reports whether this pooler is safe to pg_rewind from: it is
// a primary (not in recovery) AND its last completed checkpoint is on its current
// running timeline. The check matters because pg_rewind copies the source's
// checkpoint-timeline into the target's minRecoveryPoint; a freshly promoted
// primary runs on a new timeline but its lazy post-promotion checkpoint may not
// have rewritten the control file yet, so it would hand a diverged follower a
// stale timeline that FATALs on startup. Compares pg_control_checkpoint().
// timeline_id against the running timeline parsed from the current WAL filename.
//
// Returns false (not an error) on a standby: pg_current_wal_lsn() errors during
// recovery, so the CASE guards it — a standby is never a rewind source.
//
// Design assumption: the rewind source must be a writable primary. A node that is
// the rule-named leader but still in recovery (e.g. it has not yet been promoted to
// a writable primary) never advertises rewind_ready, so a diverged follower's
// rewind against it stays deferred until it becomes a writable primary. This is the
// safe behavior — you cannot rewind a target off a still-replaying source without
// risking the stale-minRecoveryPoint FATAL this gating exists to prevent. A future
// enhancement could let a standby on a matching timeline serve as a rewind source
// (using pg_last_wal_replay_lsn() instead of pg_current_wal_lsn()), but the common
// case rewinds a diverged old primary against a writable leader.
func (pm *MultipoolerManager) rewindSourceReady(ctx context.Context) (bool, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	const sql = `SELECT CASE WHEN pg_is_in_recovery() THEN false ELSE
		(SELECT timeline_id FROM pg_control_checkpoint())
		= ('x' || substring(pg_walfile_name(pg_current_wal_lsn()) from 1 for 8))::bit(32)::int
	END`
	result, err := pm.adminQuery(queryCtx, sql)
	if err != nil {
		return false, mterrors.Wrap(err, "failed to query rewind-source readiness")
	}
	var ready bool
	if err := executor.ScanSingleRow(result, &ready); err != nil {
		return false, mterrors.Wrap(err, "failed to scan rewind-source readiness result")
	}
	return ready, nil
}

// getStandbyReplayLSN gets the last replayed WAL location (standby only)
func (pm *MultipoolerManager) getStandbyReplayLSN(ctx context.Context) (string, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := pm.adminQuery(queryCtx, "SELECT pg_last_wal_replay_lsn()::text")
	if err != nil {
		return "", mterrors.Wrap(err, "failed to get replay LSN")
	}
	var lsn string
	if err := executor.ScanSingleRow(result, &lsn); err != nil {
		return "", mterrors.Wrap(err, "failed to scan replay LSN result")
	}
	return lsn, nil
}

// querySchemaExists checks if the multigres schema exists in the database
func (pm *MultipoolerManager) querySchemaExists(ctx context.Context) (bool, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	sql := "SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = 'multigres')"
	result, err := pm.adminQuery(queryCtx, sql)
	if err != nil {
		return false, mterrors.Wrap(err, "failed to check schema exists")
	}
	var exists bool
	if err := executor.ScanSingleRow(result, &exists); err != nil {
		return false, mterrors.Wrap(err, "failed to scan schema exists result")
	}
	return exists, nil
}

// checkLSNReached checks if the standby has replayed up to or past the target LSN
func (pm *MultipoolerManager) checkLSNReached(ctx context.Context, targetLsn string) (bool, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := pm.adminQueryArgs(queryCtx, "SELECT pg_last_wal_replay_lsn() >= $1::pg_lsn", targetLsn)
	if err != nil {
		return false, mterrors.Wrap(err, "failed to check if replay LSN reached target")
	}
	var reachedTarget bool
	if err := executor.ScanSingleRow(result, &reachedTarget); err != nil {
		return false, mterrors.Wrap(err, "failed to scan LSN comparison result")
	}
	return reachedTarget, nil
}

// sqlGetReplicationStatus is the SQL query to retrieve all relevant replication
// status fields from pg_stat_wal_receiver. This is used by
// queryReplicationStatus to get a comprehensive view of the replication state
// in one query. Note that some fields may be NULL depending on the state of the
// standby (e.g., if not in recovery or if no WAL has been received).
//
// Scalar subqueries are used for pg_stat_wal_receiver fields so that NULL is
// returned when the view is empty (e.g., on the primary or when the WAL
// receiver is not running), rather than returning zero rows.
const sqlGetReplicationStatus = `
SELECT	pg_last_wal_replay_lsn(),
		pg_last_wal_receive_lsn(),
		pg_is_wal_replay_paused(),
		pg_get_wal_replay_pause_state(),
		pg_last_xact_replay_timestamp(),
		current_setting('primary_conninfo'),
		(SELECT status FROM pg_stat_wal_receiver LIMIT 1),
		(SELECT last_msg_receipt_time FROM pg_stat_wal_receiver LIMIT 1),
		current_setting('wal_receiver_status_interval'),
		current_setting('wal_receiver_timeout')
`

// queryReplicationStatus queries PostgreSQL for all replication status fields.
// This method handles NULL values properly for LSN fields that may be NULL
// when not in recovery mode or when no WAL has been received/replayed.
func (pm *MultipoolerManager) queryReplicationStatus(ctx context.Context) (*multipoolermanagerdatapb.StandbyReplicationStatus, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := pm.adminQuery(queryCtx, sqlGetReplicationStatus)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to query replication status")
	}

	var replayLsn *string
	var receiveLsn *string
	var isPaused bool
	var pauseState string
	var lastXactTime *string
	var primaryConnInfo string
	var walReceiverStatus *string
	var lastMsgReceiveTime *time.Time
	var walReceiverStatusInterval *string
	var walReceiverTimeout *string

	err = executor.ScanSingleRow(result, &replayLsn, &receiveLsn, &isPaused, &pauseState, &lastXactTime, &primaryConnInfo, &walReceiverStatus, &lastMsgReceiveTime, &walReceiverStatusInterval, &walReceiverTimeout)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to query replication status")
	}
	status := &multipoolermanagerdatapb.StandbyReplicationStatus{
		IsWalReplayPaused:   isPaused,
		WalReplayPauseState: pauseState,
	}
	if replayLsn != nil {
		status.LastReplayLsn = *replayLsn
	}
	if receiveLsn != nil {
		status.LastReceiveLsn = *receiveLsn
	}
	if lastXactTime != nil {
		status.LastXactReplayTimestamp = *lastXactTime
	}
	if walReceiverStatus != nil {
		status.WalReceiverStatus = *walReceiverStatus
	}

	if lastMsgReceiveTime != nil {
		status.LastMsgReceiveTime = timestamppb.New(*lastMsgReceiveTime)
	}

	if walReceiverStatusInterval != nil {
		// We can use ParseDuration here since PostgreSQL interval settings are
		// in a format compatible with Go durations (e.g., "10s", "500ms").
		if d, err := time.ParseDuration(*walReceiverStatusInterval); err == nil {
			status.WalReceiverStatusInterval = durationpb.New(d)
		}
	}

	if walReceiverTimeout != nil {
		// We can use ParseDuration here since PostgreSQL interval settings are
		// in a format compatible with Go durations (e.g., "10s", "500ms").
		if d, err := time.ParseDuration(*walReceiverTimeout); err == nil {
			status.WalReceiverTimeout = durationpb.New(d)
		}
	}

	// Parse primary_conninfo into structured format
	parsedConnInfo, err := parseAndRedactPrimaryConnInfo(primaryConnInfo)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to parse primary_conninfo")
	}
	status.PrimaryConnInfo = parsedConnInfo

	// Stamp the WAL-receive-advance time tracked by the heartbeat reader on its
	// regular tick (not recomputed per call), so orch can distinguish "streaming
	// new WAL from the primary" from a connected-but-idle receiver. It's a
	// streaming-only signal: restore_command/archive replay does not advance
	// pg_last_wal_receive_lsn(). Left unset until the reader observes a value.
	if pm.replTracker != nil {
		if reader := pm.replTracker.HeartbeatReader(); reader != nil {
			if advanceTime, ok := reader.LastReceiveLSNAdvance(); ok {
				status.LastReceiveLsnAdvanceTime = timestamppb.New(advanceTime)
			}
			if commitTs, ok := reader.QuorumCommitTs(); ok {
				status.QuorumCommitTs = timestamppb.New(commitTs)
			}
			if lsn, ok := reader.QuorumCommitLSN(); ok {
				status.QuorumCommitLsn = lsn.String()
			}
		}
	}

	return status, nil
}

// pollForReplicationStatus polls poll on a 10s budget until it reports done,
// returning the accompanying status. The first attempt runs immediately and
// subsequent attempts back off exponentially from a small base: a state that
// settles within milliseconds (the common case for these replication waits)
// returns promptly instead of paying a fixed poll interval on the failover
// critical path, while the backoff avoids hammering postgres when it takes
// longer.
//
// poll returns (status, done, err): done==true stops the loop and returns
// status; a non-nil err aborts immediately, except that an err observed after
// the context expired mid-poll is reported as the canonical timeout. On
// budget/context exhaustion, onTimeout (if non-nil) is invoked for diagnostics
// and a canonical DEADLINE_EXCEEDED (timeoutMsg) or wrapped cancellation
// (cancelMsg) is returned.
func (pm *MultipoolerManager) pollForReplicationStatus(
	ctx context.Context,
	timeoutMsg, cancelMsg string,
	onTimeout func(cause error),
	poll func(ctx context.Context) (status *multipoolermanagerdatapb.StandbyReplicationStatus, done bool, err error),
) (*multipoolermanagerdatapb.StandbyReplicationStatus, error) {
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	fail := func(cause error) (*multipoolermanagerdatapb.StandbyReplicationStatus, error) {
		if onTimeout != nil {
			onTimeout(cause)
		}
		if errors.Is(cause, context.DeadlineExceeded) {
			return nil, mterrors.New(mtrpcpb.Code_DEADLINE_EXCEEDED, timeoutMsg)
		}
		return nil, mterrors.Wrap(cause, cancelMsg)
	}

	r := retry.New(5*time.Millisecond, 500*time.Millisecond)
	for _, err := range r.Attempts(waitCtx) {
		if err != nil {
			return fail(err)
		}
		status, done, pErr := poll(waitCtx)
		if pErr != nil {
			// Surface the cleaner timeout cause if waitCtx expired mid-poll
			// instead of an opaque "pool ctx expired" wrapper.
			if waitErr := waitCtx.Err(); waitErr != nil {
				return fail(waitErr)
			}
			return nil, pErr
		}
		if done {
			return status, nil
		}
	}

	// Attempts only stops yielding when waitCtx is done, which is handled by the
	// err branch above; this is unreachable but required for the compiler.
	return fail(waitCtx.Err())
}

// waitForReplicationPause polls until WAL replay is paused and returns the status at that moment.
// This ensures the LSN returned represents the exact point at which replication stopped.
func (pm *MultipoolerManager) waitForReplicationPause(ctx context.Context) (*multipoolermanagerdatapb.StandbyReplicationStatus, error) {
	return pm.pollForReplicationStatus(ctx,
		"timeout waiting for WAL replay to pause",
		"context cancelled while waiting for WAL replay to pause",
		func(cause error) {
			if errors.Is(cause, context.DeadlineExceeded) {
				pm.logger.ErrorContext(ctx, "timeout waiting for WAL replay to pause")
			} else {
				pm.logger.ErrorContext(ctx, "context cancelled while waiting for WAL replay to pause")
			}
		},
		func(waitCtx context.Context) (*multipoolermanagerdatapb.StandbyReplicationStatus, bool, error) {
			// pg_wal_replay_pause() is asynchronous, so poll until it takes effect.
			status, err := pm.queryReplicationStatus(waitCtx)
			if err != nil {
				pm.logger.ErrorContext(ctx, "failed to get replication status", "error", err)
				return nil, false, err
			}
			if !status.IsWalReplayPaused {
				return nil, false, nil
			}
			// Once paused, we have the exact state at the moment replication stopped.
			pm.logger.InfoContext(ctx, "WAL replay is now paused",
				"last_replay_lsn", status.LastReplayLsn,
				"last_receive_lsn", status.LastReceiveLsn,
				"pause_state", status.WalReplayPauseState)
			return status, true, nil
		})
}

// readPrimaryConnInfo returns the current primary_conninfo setting as a raw string.
// Returns an empty string if primary_conninfo is not set.
func (pm *MultipoolerManager) readPrimaryConnInfo(ctx context.Context) (string, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := pm.adminQuery(queryCtx, "SELECT current_setting('primary_conninfo', true)")
	if err != nil {
		return "", mterrors.Wrap(err, "failed to read primary_conninfo")
	}
	var connInfo *string
	if err := executor.ScanSingleRow(result, &connInfo); err != nil {
		return "", mterrors.Wrap(err, "failed to scan primary_conninfo")
	}
	if connInfo == nil {
		return "", nil
	}
	return *connInfo, nil
}

// setPrimaryConnInfo sets the primary_conninfo connection string
func (pm *MultipoolerManager) setPrimaryConnInfo(ctx context.Context, connInfo string) error {
	pm.logger.InfoContext(ctx, "setting primary_conninfo", "conninfo", connInfo)

	execCtx, execCancel := context.WithTimeout(ctx, timeouts.PostgresConfigTimeout)
	defer execCancel()
	sql := "ALTER SYSTEM SET primary_conninfo = " + ast.QuoteStringLiteral(connInfo)
	if err := pm.adminExec(execCtx, sql); err != nil {
		pm.logger.ErrorContext(ctx, "failed to set primary_conninfo", "error", err)
		return mterrors.Wrap(err, "failed to set primary_conninfo")
	}

	return nil
}

// resetPrimaryConnInfo clears primary_conninfo and reloads PostgreSQL configuration.
// This effectively disconnects the replica from the primary.
func (pm *MultipoolerManager) resetPrimaryConnInfo(ctx context.Context) error {
	// Clear primary_conninfo using ALTER SYSTEM (should be quick)
	pm.logger.InfoContext(ctx, "clearing primary_conninfo")

	execCtx, execCancel := context.WithTimeout(ctx, timeouts.PostgresConfigTimeout)
	defer execCancel()
	if err := pm.adminExec(execCtx, "ALTER SYSTEM RESET primary_conninfo"); err != nil {
		pm.logger.ErrorContext(ctx, "failed to clear primary_conninfo", "error", err)
		return mterrors.Wrap(err, "failed to clear primary_conninfo")
	}

	return pm.reloadPostgresConfig(ctx)
}

type postgresOption struct {
	name  string
	value string
}

// alterSystemSetOptions applies a list of ALTER SYSTEM SET commands. Each
// option's value is quoted as a string literal, but its name is interpolated
// verbatim — so name must be a trusted constant (a hardcoded GUC name), never
// client-derived input.
func (pm *MultipoolerManager) alterSystemSetOptions(ctx context.Context, options []postgresOption) error {
	for _, opt := range options {
		// Explicit cancel (not defer) so timeouts don't accumulate across the loop.
		execCtx, execCancel := context.WithTimeout(ctx, timeouts.PostgresConfigTimeout)
		sql := fmt.Sprintf("ALTER SYSTEM SET %s = %s", opt.name, ast.QuoteStringLiteral(opt.value))
		err := pm.adminExec(execCtx, sql)
		execCancel()
		if err != nil {
			return mterrors.Wrapf(err, "failed to set option %q", opt.name)
		}
	}
	return nil
}

// applyStandbySlotSettings configures the standby-side GUCs for slot-based
// physical replication when the flag is on: primary_slot_name (this node's own
// deterministic slot, which its primary creates for it), hot_standby_feedback,
// and sync_replication_slots. Applied via ALTER SYSTEM + reload; idempotent.
// No-op when the flag is off, so the default stays slot-less streaming.
func (pm *MultipoolerManager) applyStandbySlotSettings(ctx context.Context) error {
	if !pm.slotBasedReplicationEnabled() {
		return nil
	}
	slot, err := LogicalSlotName(pm.serviceID.GetName())
	if err != nil {
		return mterrors.Wrapf(err, "compute primary_slot_name for %q", pm.serviceID.GetName())
	}

	execCtx, execCancel := context.WithTimeout(ctx, timeouts.PostgresConfigTimeout)
	defer execCancel()
	// LogicalSlotName restricts the slot to [a-z0-9_]; quote it as a string
	// literal regardless. hot_standby_feedback + sync_replication_slots are the
	// standby half of native slot sync.
	if err := pm.alterSystemSetOptions(ctx, []postgresOption{
		{name: "primary_slot_name", value: slot},
		{name: "hot_standby_feedback", value: "on"},
		{name: "sync_replication_slots", value: "on"},
	}); err != nil {
		return err
	}
	return pm.reloadPostgresConfig(execCtx)
}

// followerPhysicalSlotNames returns the deterministic physical-slot names for
// every follower in cohort (cohort minus this pooler), sorted so the derived
// synchronized_standby_slots value is stable across calls.
func (pm *MultipoolerManager) followerPhysicalSlotNames(cohort []*clustermetadatapb.ID) ([]string, error) {
	selfName := pm.serviceID.GetName()
	slots := make([]string, 0, len(cohort))
	for _, member := range cohort {
		if member.GetName() == selfName {
			continue
		}
		slot, err := LogicalSlotName(member.GetName())
		if err != nil {
			return nil, mterrors.Wrapf(err, "compute physical slot name for follower %q", member.GetName())
		}
		slots = append(slots, slot)
	}
	sort.Strings(slots)
	return slots, nil
}

// setSynchronizedStandbySlots points synchronized_standby_slots at the cohort's
// follower physical slots so the primary's failover logical slots hold their
// restart_lsn and catalog_xmin back to what those standbys have received.
// Without it a standby's catalog horizon can outrun a freshly-created failover
// slot, and the standby's slot-sync worker refuses to persist the synced slot
// ("synchronization could lead to data loss"). An empty cohort clears it to ”
// so logical decoding is not stalled when no follower slot exists yet. Applied
// via ALTER SYSTEM + reload; no-op unless slot-based replication is enabled.
func (pm *MultipoolerManager) setSynchronizedStandbySlots(ctx context.Context, cohort []*clustermetadatapb.ID) error {
	if !pm.slotBasedReplicationEnabled() {
		return nil
	}
	slots, err := pm.followerPhysicalSlotNames(cohort)
	if err != nil {
		return err
	}
	if err := pm.alterSystemSetOptions(ctx, []postgresOption{
		{name: "synchronized_standby_slots", value: strings.Join(slots, ",")},
	}); err != nil {
		return err
	}
	execCtx, cancel := context.WithTimeout(ctx, timeouts.PostgresConfigTimeout)
	defer cancel()
	return pm.reloadPostgresConfig(execCtx)
}

// resetSynchronizedStandbySlots clears synchronized_standby_slots. A standby has
// no followers; leaving a stale list would, on a later promotion, make the node
// wait on physical slots that may no longer exist and stall logical decoding
// (§2.3). No-op unless slot-based replication is enabled.
func (pm *MultipoolerManager) resetSynchronizedStandbySlots(ctx context.Context) error {
	if !pm.slotBasedReplicationEnabled() {
		return nil
	}
	if err := pm.alterSystemSetOptions(ctx, []postgresOption{
		{name: "synchronized_standby_slots", value: ""},
	}); err != nil {
		return err
	}
	execCtx, cancel := context.WithTimeout(ctx, timeouts.PostgresConfigTimeout)
	defer cancel()
	return pm.reloadPostgresConfig(execCtx)
}

// readRestoreCommand reads the currently configured restore_command, or ""
// if unset.
func (pm *MultipoolerManager) readRestoreCommand(ctx context.Context) (string, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := pm.adminQuery(queryCtx, "SELECT current_setting('restore_command', true)")
	if err != nil {
		return "", mterrors.Wrap(err, "failed to read restore_command")
	}
	var value *string
	if err := executor.ScanSingleRow(result, &value); err != nil {
		return "", mterrors.Wrap(err, "failed to scan restore_command")
	}
	if value == nil {
		return "", nil
	}
	return *value, nil
}

// resetRestoreCommand clears restore_command and reloads PostgreSQL configuration.
//
// restore_command is written implicitly by pgbackrest's initial "restore
// --type=standby" (into postgresql.auto.conf), not set explicitly anywhere in
// this codebase, and nothing has cleared it since. A cohort member (an active
// consensus participant, as opposed to an observer) must never resume WAL
// playback from the archive: only streaming from the current leader is
// trusted. Left enabled, a subsequent restart-as-standby can resolve
// recovery_target_timeline=latest via restore_command's archive-get to a
// timeline this node's own checkpoint doesn't descend from and FATAL at
// startup — exactly the divergence suspectedDivergence exists to flag, but
// discovered by postgres itself before pg_rewind ever gets a chance to run.
//
// Call this while postgres is still reachable (e.g. still primary, before
// restarting it as standby) — once it FATALs on that startup it can no
// longer run this ALTER SYSTEM to fix itself.
func (pm *MultipoolerManager) resetRestoreCommand(ctx context.Context) error {
	pm.logger.InfoContext(ctx, "clearing restore_command")

	execCtx, execCancel := context.WithTimeout(ctx, timeouts.PostgresConfigTimeout)
	defer execCancel()
	if err := pm.adminExec(execCtx, "ALTER SYSTEM RESET restore_command"); err != nil {
		pm.logger.ErrorContext(ctx, "failed to clear restore_command", "error", err)
		return mterrors.Wrap(err, "failed to clear restore_command")
	}

	return pm.reloadPostgresConfig(ctx)
}

// clearRestoreCommandIfSet clears restore_command and stops any in-flight
// archive fetch, but only when restore_command is currently set. Reading first
// makes it a cheap no-op on hot paths that may call it repeatedly (e.g. every
// SetPrimary to a settled cohort member), avoiding a needless ALTER SYSTEM +
// config reload each time. See resetRestoreCommand for why a cohort member must
// never retain restore_command.
func (pm *MultipoolerManager) clearRestoreCommandIfSet(ctx context.Context) error {
	current, err := pm.readRestoreCommand(ctx)
	if err != nil {
		return err
	}
	if current == "" {
		return nil
	}
	if err := pm.resetRestoreCommand(ctx); err != nil {
		return err
	}
	return pm.stopRestoreCommand(ctx)
}

// stopRestoreCommand asks pgctld to stop any in-flight restore_command
// invocation (see pgctld.StopRestoreCommand) — postgres cannot cancel one on
// its own, a config change only affects the next fetch decision. Requires the
// action lock (asserted by protectedPgctldClient).
func (pm *MultipoolerManager) stopRestoreCommand(ctx context.Context) error {
	if pm.pgctldClient == nil {
		return nil
	}
	resp, err := pm.pgctldClient.StopRestoreCommand(ctx, &pgctldpb.StopRestoreCommandRequest{})
	if err != nil {
		return mterrors.Wrap(err, "failed to stop restore_command")
	}
	if resp.GetFound() {
		pm.logger.InfoContext(ctx, "stopped in-flight restore_command", "killed", resp.GetKilled(), "message", resp.GetMessage())
	}
	return nil
}

// waitForReplayComplete waits until WAL replay has applied every complete WAL
// record available to this standby and returns the replication status at that
// point. The WAL receiver is stopped before this runs (see Recruit), so the
// received LSN is frozen and completion is decided by two positive signals
// only:
//
//  1. replay_lsn >= receive_lsn — replay has applied every received byte.
//     This is not the normal case since a crash leaves an incomplete record
//     last in the WAL, but it is possible if the source primary was cleanly
//     shut down and the last record was complete.
//
//  2. The startup (recovery) process is parked in an end-of-WAL wait
//     (RecoveryRetrieveRetryInterval / RecoveryWalStream): it looked for more
//     WAL and found none, so every complete received record has been applied
//     and any trailing bytes are an incomplete record it cannot replay.
//
// This is the normal way streamed WAL ends (the tail is usually a partial
// cross-page record), so replay_lsn legitimately settling below receive_lsn is
// expected. Signal 2 is only sound if the server cannot move out of the
// end-of-WAL wait by obtaining more WAL. Two sources could do that:
//
//  1. The WAL receiver could stream more if primary_conninfo were set. Both
//     callers stop the receiver first; checkNoWALSource below verifies
//     primary_conninfo is empty and fails loudly if not.
//  2. Recovery could fetch more segments from the archive if restore_command is
//     set. This is tolerated: once the archive is exhausted recovery parks in the
//     end-of-WAL wait, which is sound as long as the archive is static — true in
//     the failover/rewind scenarios here, where the source primary is dead or
//     demoted. The rewind path legitimately catches up from the archive with
//     restore_command set, so we must not reject it. See the decision log,
//     "What can move the startup process out of RecoveryRetrieveRetryInterval".
//
// The action lock the callers hold keeps primary_conninfo static for the wait,
// so one check up front suffices.
//
// Every other observed state — replay actively applying, a stall on I/O
// (DataFileRead/WalRead/WalSync), a recovery conflict (Lock / BufferPin /
// RecoveryConflict*), an apply delay, a NULL/uninstrumented wait, or any
// unrecognized wait — is treated as "not done, keep waiting". We deliberately
// do NOT infer completion from "replay_lsn stopped advancing": a stalled I/O or
// a conflict freezes replay_lsn below receive_lsn while WAL is still pending,
// and mistaking that for completion is exactly the bug this guards against. A
// genuine stall therefore rides out the deadline and surfaces as a
// DEADLINE_EXCEEDED error rather than a premature (and unsafe) "done".
//
// See decision: 2026-02-12-wait-for-replay-stabilize-during-revoke.md.
func (pm *MultipoolerManager) waitForReplayComplete(ctx context.Context) (*multipoolermanagerdatapb.StandbyReplicationStatus, error) {
	// The caller's context (Recruit RPC, bounded by the AppointLeaderAction
	// outer timeout) is the intended deadline; no inner timeout is imposed here.
	waitCtx, completeSpan := telemetry.Tracer().Start(ctx, "consensus/replay_completion_wait")
	defer completeSpan.End()

	// The end-of-WAL completion signal is only sound if nothing can feed more
	// WAL to replay; verify that before we start trusting it.
	if err := pm.checkNoWALSource(waitCtx); err != nil {
		return nil, err
	}

	// Poll every 100ms: frequent enough to keep revoke latency low, but not so
	// tight that we hammer postgres while waiting out a slow replay.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	// The startup process passes briefly through IO/NULL while cycling WAL
	// sources before it settles into the end-of-WAL retry sleep, so we require
	// the end-of-WAL wait to persist across a couple of polls before trusting
	// it — never act on a single-sample flicker. This is not likely to be a
	// problem, so it is more of a precaution.
	const requiredEndOfWalPolls = 2
	endOfWalPolls := 0

	// Track the latest wait-event sample so a timeout carries diagnostic detail.
	var lastWaitEventType, lastWaitEvent string

	for {
		select {
		case <-waitCtx.Done():
			if waitCtx.Err() == context.DeadlineExceeded {
				pm.logger.ErrorContext(ctx, "timeout waiting for WAL replay to complete",
					"last_startup_wait_event_type", lastWaitEventType,
					"last_startup_wait_event", lastWaitEvent)
				return nil, mterrors.New(mtrpcpb.Code_DEADLINE_EXCEEDED, "timeout waiting for WAL replay to complete")
			}
			return nil, mterrors.Wrap(waitCtx.Err(), "context cancelled while waiting for replay to complete")

		case <-ticker.C:
			prog, err := pm.queryReplayProgress(waitCtx)
			if err != nil {
				return nil, err
			}
			lastWaitEventType, lastWaitEvent = prog.waitEventType, prog.waitEvent

			if prog.isPaused {
				return nil, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
					"WAL replay is paused during revoke — unexpected state")
			}

			// Signal 1: replay has applied every received byte. hasReceive guards
			// the case where the receiver never ran (receive LSN is NULL).
			if prog.hasReceive && prog.replayLSN >= prog.receiveLSN {
				pm.logger.InfoContext(ctx, "WAL replay caught up to received WAL (fully applied)",
					"replay_lsn", prog.replayLSN.String())
				return pm.queryReplicationStatus(waitCtx)
			}

			// Signal 2: startup process idle at the end of available WAL, observed
			// on consecutive polls so a single-sample flicker never trips it.
			if isNoMoreWalToReplay(prog.waitEvent) {
				endOfWalPolls++
				if endOfWalPolls >= requiredEndOfWalPolls {
					pm.logger.InfoContext(ctx, "WAL replay reached end of available WAL (fully applied; trailing bytes are an incomplete record)",
						"replay_lsn", prog.replayLSN.String(),
						"startup_wait_event", prog.waitEvent)
					return pm.queryReplicationStatus(waitCtx)
				}
			} else {
				// Applying, stalled (I/O or conflict), or unrecognized: not done.
				endOfWalPolls = 0
			}
		}
	}
}

// isNoMoreWalToReplay reports whether the given startup-process wait_event
// means the recovery process is idle waiting for WAL that will not arrive (the
// receiver is stopped), i.e. it has applied every complete record it has.
//
// These names are stable across PostgreSQL 13+ (the multigres floor is well
// above that). Before 13 the recovery wait events were renamed and the string
// "RecoveryWalStream" meant something else, so this must not be relied upon on
// older majors. See the WAL-replay-completion decision log.
func isNoMoreWalToReplay(waitEvent string) bool {
	return waitEvent == "RecoveryRetrieveRetryInterval" || waitEvent == "RecoveryWalStream"
}

// checkNoWALSource verifies the streaming precondition that makes
// waitForReplayComplete's end-of-WAL signal sound: primary_conninfo must be empty
// so the WAL receiver cannot (re)start and stream more WAL during the wait. Both
// callers stop the receiver first; this is a defensive assertion that fails loudly
// if that was not done, rather than silently mis-detecting completion.
//
// restore_command is intentionally NOT checked. The rewind path legitimately
// catches up from the archive with restore_command set, and once the archive is
// exhausted recovery parks in the end-of-WAL wait — sound as long as the archive
// is static (the source primary is dead/demoted in the scenarios this runs in).
// See the decision log, "What can move the startup process out of
// RecoveryRetrieveRetryInterval". The recruit path additionally clears
// restore_command, but for a consensus reason (a cohort member must not replay a
// possibly-foreign archive), not for signal-2 timing.
func (pm *MultipoolerManager) checkNoWALSource(ctx context.Context) error {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := pm.adminQuery(queryCtx, "SELECT current_setting('primary_conninfo', true), current_setting('restore_command', true)")
	if err != nil {
		return mterrors.Wrap(err, "failed to read WAL-source settings")
	}
	var primaryConnInfo, restoreCommand string
	if err := executor.ScanSingleRow(result, &primaryConnInfo, &restoreCommand); err != nil {
		return mterrors.Wrap(err, "failed to scan WAL-source settings")
	}
	if primaryConnInfo != "" {
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			"primary_conninfo is set: cannot determine WAL replay completion (could stream more WAL)")
	}
	if restoreCommand != "" {
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			"restore_command is set: cannot determine WAL replay completion (could read more WAL segments)")
	}
	return nil
}

// replayProgress is a single-snapshot view of standby WAL replay, read by
// queryReplayProgress and consumed by waitForReplayComplete.
type replayProgress struct {
	replayLSN  pgutil.LSN // end of the last replayed record
	receiveLSN pgutil.LSN // last received WAL byte; only valid when hasReceive
	hasReceive bool       // false when pg_last_wal_receive_lsn() is NULL
	isPaused   bool       // pg_is_wal_replay_paused()

	// Startup (recovery) process wait state from pg_stat_activity. Empty when the
	// process is not in an instrumented wait (actively running) or is not visible;
	// callers must treat empty as inconclusive, never as "done".
	waitEventType string
	waitEvent     string
}

// queryReplayProgress reads a single consistent snapshot of standby WAL replay:
// the replay and receive LSNs, the pause state, and the startup (recovery)
// process's wait state — all from one query, so the values cannot drift between
// reads. LSNs are parsed here (their text form "X/Y" hex does not sort
// lexicographically) so callers compare the numeric values directly.
//
// The query selects from pg_stat_activity restricted to the startup process, so
// it returns ZERO rows when no startup process exists — i.e. the server is not
// in recovery (it is a primary, or recovery has already ended). A standby in
// recovery always has exactly one startup process, which is the only state
// waitForReplayComplete runs in, so a zero-row result is treated as a
// FAILED_PRECONDITION rather than a valid reading.
//
// hasReceive is false when pg_last_wal_receive_lsn() is NULL (the receiver never
// ran this postmaster lifetime). wait_event_type/wait_event are NULL — scanned
// as "" — when the startup process is not in an instrumented wait.
func (pm *MultipoolerManager) queryReplayProgress(ctx context.Context) (replayProgress, error) {
	emptyProg := replayProgress{}

	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	result, err := pm.adminQuery(queryCtx, `SELECT
		pg_last_wal_replay_lsn(),
		pg_last_wal_receive_lsn(),
		pg_is_wal_replay_paused(),
		wait_event_type,
		wait_event
		FROM pg_stat_activity WHERE backend_type = 'startup' LIMIT 1`)
	if err != nil {
		return emptyProg, mterrors.Wrap(err, "failed to query replay progress")
	}
	// Zero rows means there is no startup process, i.e. the server is not in
	// recovery (see the doc comment) — unexpected on the revoke/rewind paths.
	if len(result.Rows) == 0 {
		return emptyProg, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			"no startup process found (not in recovery) — unexpected during revoke")
	}

	var replay, receive *string
	var prog replayProgress
	if err := executor.ScanSingleRow(result, &replay, &receive, &prog.isPaused, &prog.waitEventType, &prog.waitEvent); err != nil {
		return emptyProg, mterrors.Wrap(err, "failed to scan replay progress")
	}
	// Defensive: a startup row with a NULL replay LSN would mean recovery has not
	// applied anything yet. It should not happen once the standby is streaming,
	// but guard the *replay dereference below and fail cleanly if it does.
	if replay == nil {
		return emptyProg, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			"pg_last_wal_replay_lsn is NULL — replay has not started")
	}

	if prog.replayLSN, err = pgutil.ParseLSN(*replay); err != nil {
		return emptyProg, mterrors.Wrapf(err, "failed to parse replay LSN %q", *replay)
	}
	// A NULL receive LSN means the receiver never ran; leave hasReceive false so
	// the caller cannot mistake it for caught up.
	if receive != nil {
		if prog.receiveLSN, err = pgutil.ParseLSN(*receive); err != nil {
			return emptyProg, mterrors.Wrapf(err, "failed to parse receive LSN %q", *receive)
		}
		prog.hasReceive = true
	}
	return prog, nil
}

// waitForReceiverDisconnect waits for the WAL receiver to fully disconnect after clearing primary_conninfo.
// It polls pg_stat_wal_receiver to confirm the receiver has stopped. Recruit must
// not reply until this returns: the reply promises that replication has stopped.
func (pm *MultipoolerManager) waitForReceiverDisconnect(ctx context.Context) (*multipoolermanagerdatapb.StandbyReplicationStatus, error) {
	// Track the latest poll snapshot so a timeout has diagnostic detail without
	// needing another query after the ctx has already expired.
	var (
		lastCount    int64 = -1 // -1 = not yet polled
		lastStatus   string
		lastConnInfo string
	)

	return pm.pollForReplicationStatus(ctx,
		"timeout waiting for WAL receiver to disconnect",
		"context cancelled while waiting for WAL receiver to disconnect",
		func(cause error) {
			pm.logger.ErrorContext(ctx, "WAL receiver did not disconnect",
				"cause", cause,
				"last_receiver_count", lastCount,
				"last_walreceiver_status", lastStatus,
				"last_primary_conninfo", lastConnInfo)
		},
		func(waitCtx context.Context) (*multipoolermanagerdatapb.StandbyReplicationStatus, bool, error) {
			// Pull the count, the walreceiver status, and the live primary_conninfo
			// in a single query so each poll is also a diagnostic snapshot.
			result, err := pm.adminQuery(waitCtx, `SELECT
				(SELECT COUNT(*) FROM pg_stat_wal_receiver),
				coalesce((SELECT status FROM pg_stat_wal_receiver), ''),
				current_setting('primary_conninfo')`)
			if err != nil {
				pm.logger.ErrorContext(ctx, "failed to query pg_stat_wal_receiver", "error", err)
				return nil, false, mterrors.Wrap(err, "failed to query pg_stat_wal_receiver")
			}
			if err := executor.ScanSingleRow(result, &lastCount, &lastStatus, &lastConnInfo); err != nil {
				pm.logger.ErrorContext(ctx, "failed to scan pg_stat_wal_receiver row", "error", err)
				return nil, false, mterrors.Wrap(err, "failed to scan pg_stat_wal_receiver row")
			}

			// Done when either the walreceiver slot is gone, OR it's sitting
			// in WALRCV_WAITING with primary_conninfo empty. The latter is
			// safe because:
			//
			//   - We hold the action lock, so no other in-process path can
			//     write primary_conninfo during this wait.
			//   - WAITING → STREAMING requires the startup process to call
			//     RequestXLogStreaming, which only fires when primary_conninfo
			//     is non-empty.
			//   - We can't actively terminate a walreceiver from SQL —
			//     pg_terminate_backend only works on regular backends, not
			//     auxiliary processes like the walreceiver. The walreceiver
			//     only exits when its in-flight libpq call returns, which is
			//     bounded by connect_timeout (potentially tens of seconds).
			//     Treating WAITING+empty as done lets us proceed without
			//     waiting out that timeout.
			done := lastCount == 0 || (lastStatus == "waiting" && lastConnInfo == "")
			if !done {
				return nil, false, nil
			}
			pm.logger.InfoContext(ctx, "WAL receiver has disconnected",
				"last_receiver_count", lastCount,
				"last_walreceiver_status", lastStatus)

			// Get the final replication status
			status, err := pm.queryReplicationStatus(waitCtx)
			if err != nil {
				pm.logger.ErrorContext(ctx, "failed to get replication status", "error", err)
				return nil, false, err
			}
			return status, true, nil
		})
}

// pauseReplication pauses replication based on the specified mode.
// If wait is true, it waits for the pause operation to complete before returning.
// Returns the replication status after pausing (if wait is true) or nil (if wait is false).
//
// With RECEIVER_ONLY and wait=true this is the atomic stop: it returns only once
// no WAL receiver is running. Recruit relies on that, since replying makes a
// promise to stop replicating. setPrimaryConnInfoEventuallyLocked is the opposite: it
// redirects the receiver with a delayed effect and must not be used for that.
func (pm *MultipoolerManager) pauseReplication(ctx context.Context, mode multipoolermanagerdatapb.ReplicationPauseMode, wait bool) (*multipoolermanagerdatapb.StandbyReplicationStatus, error) {
	switch mode {
	case multipoolermanagerdatapb.ReplicationPauseMode_REPLICATION_PAUSE_MODE_REPLAY_ONLY:
		// Pause WAL replay on the standby
		pm.logger.InfoContext(ctx, "pausing WAL replay on standby")

		// Set tight timeout for the pause command itself (should be quick)
		execCtx, execCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer execCancel()

		if err := pm.adminExec(execCtx, "SELECT pg_wal_replay_pause()"); err != nil {
			pm.logger.ErrorContext(ctx, "failed to pause WAL replay", "error", err)
			return nil, mterrors.Wrap(err, "failed to pause WAL replay")
		}

		if wait {
			// Wait for WAL replay to actually be paused
			// pg_wal_replay_pause() is asynchronous, so we need to wait for it to complete
			pm.logger.InfoContext(ctx, "waiting for WAL replay to complete pausing")
			status, err := pm.waitForReplicationPause(ctx)
			if err != nil {
				return nil, err
			}
			return status, nil
		}

		return nil, nil

	case multipoolermanagerdatapb.ReplicationPauseMode_REPLICATION_PAUSE_MODE_RECEIVER_ONLY:
		// Stop the WAL receiver by clearing primary_conninfo
		pm.logger.InfoContext(ctx, "stopping WAL receiver")

		if err := pm.resetPrimaryConnInfo(ctx); err != nil {
			return nil, err
		}

		if wait {
			// Wait for receiver to fully disconnect
			pm.logger.InfoContext(ctx, "waiting for WAL receiver to disconnect")
			status, err := pm.waitForReceiverDisconnect(ctx)
			if err != nil {
				return nil, err
			}
			return status, nil
		}

		return nil, nil

	case multipoolermanagerdatapb.ReplicationPauseMode_REPLICATION_PAUSE_MODE_REPLAY_AND_RECEIVER:
		// IMPORTANT: Must stop receiver BEFORE pausing replay
		// Reason: When replay is paused, the WAL receiver won't disconnect even if we clear primary_conninfo
		// So we must clear primary_conninfo while replay is still running
		pm.logger.InfoContext(ctx, "pausing both WAL replay and receiver")

		// First stop receiver (while replay is still running)
		if err := pm.resetPrimaryConnInfo(ctx); err != nil {
			return nil, err
		}

		// Wait for receiver to disconnect before pausing replay
		_, err := pm.waitForReceiverDisconnect(ctx)
		if err != nil {
			return nil, err
		}

		// Now that receiver is disconnected, pause replay
		execCtx, execCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer execCancel()
		if err := pm.adminExec(execCtx, "SELECT pg_wal_replay_pause()"); err != nil {
			pm.logger.ErrorContext(ctx, "failed to pause WAL replay", "error", err)
			return nil, mterrors.Wrap(err, "failed to pause WAL replay")
		}

		if wait {
			// Wait for replay pause to complete
			pm.logger.InfoContext(ctx, "waiting for WAL replay to complete pausing")
			status, err := pm.waitForReplicationPause(ctx)
			if err != nil {
				return nil, err
			}
			return status, nil
		}

		return nil, nil

	default:
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT,
			fmt.Sprintf("invalid replication pause mode: %d", mode))
	}
}

// resumeWALReplay resumes WAL replay on a standby server
func (pm *MultipoolerManager) resumeWALReplay(ctx context.Context) error {
	pm.logger.InfoContext(ctx, "resuming WAL replay")

	execCtx, execCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer execCancel()

	if err := pm.adminExec(execCtx, "SELECT pg_wal_replay_resume()"); err != nil {
		pm.logger.ErrorContext(ctx, "failed to resume WAL replay", "error", err)
		return mterrors.Wrap(err, "failed to resume WAL replay")
	}

	return nil
}

// reloadPostgresConfig is a convenience wrapper around the package-level
// reloadPostgresConfig helper bound to this manager's query service and logger.
func (pm *MultipoolerManager) reloadPostgresConfig(ctx context.Context) error {
	return consensus.ReloadPostgresConfig(ctx, pm.logger, pm.internalQueryService())
}

// validateExpectedLSN validates that the current replay LSN matches the expected LSN
func (pm *MultipoolerManager) validateExpectedLSN(ctx context.Context, expectedLSN string) error {
	if expectedLSN == "" {
		return nil // No validation requested
	}

	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	sql := "SELECT pg_last_wal_replay_lsn()::text, pg_is_wal_replay_paused()"
	result, err := pm.adminQuery(queryCtx, sql)
	if err != nil {
		pm.logger.ErrorContext(ctx, "failed to get current replay LSN and pause state", "error", err)
		return mterrors.Wrap(err, "failed to get current replay LSN and pause state")
	}

	var currentLSN string
	var isPaused bool
	err = executor.ScanSingleRow(result, &currentLSN, &isPaused)
	if err != nil {
		return mterrors.Wrap(err, "failed to get current replay LSN")
	}

	// Best practice: WAL replay should be paused before promotion
	// The coordinator should have called StopReplication during Discovery stage
	if !isPaused {
		pm.logger.WarnContext(ctx, "WAL replay is not paused before promotion - coordinator may have skipped Discovery stage",
			"current_lsn", currentLSN,
			"expected_lsn", expectedLSN)
		// Note: We don't fail here as this is a soft check, but it indicates
		// a potential issue in the consensus flow
	}

	if currentLSN != expectedLSN {
		pm.logger.ErrorContext(ctx, "LSN mismatch - node does not have expected durable state",
			"expected_lsn", expectedLSN,
			"current_lsn", currentLSN)
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION,
			fmt.Sprintf("LSN mismatch: expected %s, current %s. "+
				"This indicates an error in an earlier consensus stage.",
				expectedLSN, currentLSN))
	}

	pm.logger.InfoContext(ctx, "LSN validation passed",
		"lsn", currentLSN,
		"wal_replay_paused", isPaused)
	return nil
}

// ----------------------------------------------------------------------------
// Synchronous Replication Configuration
// ----------------------------------------------------------------------------

// applySynchronousStandbyNames applies the synchronous_standby_names setting to PostgreSQL
func (pm *MultipoolerManager) applySynchronousStandbyNames(ctx context.Context, value string) error {
	pm.logger.InfoContext(ctx, "setting synchronous_standby_names", "value", value)

	execCtx, execCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer execCancel()

	// ALTER SYSTEM SET doesn't support parameterized queries, so we use string formatting
	sql := "ALTER SYSTEM SET synchronous_standby_names = " + ast.QuoteStringLiteral(value)
	if err := pm.adminExec(execCtx, sql); err != nil {
		pm.logger.ErrorContext(ctx, "failed to set synchronous_standby_names", "error", err)
		return mterrors.Wrap(err, "failed to set synchronous_standby_names")
	}

	return nil
}

// setSynchronousStandbyNames builds and sets the PostgreSQL synchronous_standby_names configuration
// Format: https://www.postgresql.org/docs/current/runtime-config-replication.html#GUC-SYNCHRONOUS-STANDBY-NAMES
// Examples:
//
//	FIRST 2 (standby1, standby2, standby3)
//	ANY 1 (standby1, standby2)
//
// Note: Use '*' to match all connected standbys, or specify explicit standby application_name values
// Application names are generated from multipooler IDs using the shared consensus.NewReplicaID helper
func (pm *MultipoolerManager) setSynchronousStandbyNames(ctx context.Context, synchronousMethod multipoolermanagerdatapb.SynchronousMethod, numSync int32, names []consensus.ReplicaID) error {
	// If standby list is empty, clear synchronous_standby_names
	if len(names) == 0 {
		execCtx, execCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer execCancel()

		pm.logger.InfoContext(ctx, "clearing synchronous_standby_names (empty standby list)")
		if err := pm.adminExec(execCtx, "ALTER SYSTEM RESET synchronous_standby_names"); err != nil {
			pm.logger.ErrorContext(ctx, "failed to clear synchronous_standby_names", "error", err)
			return mterrors.Wrap(err, "failed to clear synchronous_standby_names")
		}
		return nil
	}

	// If numSync was not provided, default to 1
	if numSync == 0 {
		numSync = 1
	}

	// Build the synchronous_standby_names value using the shared helper
	standbyNamesValue, err := consensus.BuildSynchronousStandbyNamesValue(synchronousMethod, numSync, names)
	if err != nil {
		return err
	}

	// Apply the setting
	return pm.applySynchronousStandbyNames(ctx, standbyNamesValue)
}

// parseSyncReplicationConfig builds the synchronous replication configuration
// from the raw synchronous_standby_names and synchronous_commit GUC values. It
// is a pure function (no query) so the parsing rules are unit-testable directly;
// the caller (getPrimaryStatusInternal) reads the GUCs.
func parseSyncReplicationConfig(syncStandbyNames, syncCommit string) (*multipoolermanagerdatapb.SynchronousReplicationConfiguration, error) {
	config := &multipoolermanagerdatapb.SynchronousReplicationConfiguration{}

	// Only parse standby names if not empty
	syncStandbyNames = strings.TrimSpace(syncStandbyNames)
	if syncStandbyNames != "" {
		syncConfig, err := parseSynchronousStandbyNames(syncStandbyNames)
		if err != nil {
			return nil, err
		}
		config.SynchronousMethod = syncConfig.Method
		config.NumSync = syncConfig.NumSync
		config.StandbyIds = syncConfig.StandbyIDs
		appNames, err := consensus.ToReplicaIDs(syncConfig.StandbyIDs)
		if err != nil {
			return nil, mterrors.Wrap(err, "failed to convert standby IDs to application names")
		}
		config.StandbyApplicationNames = consensus.ReplicaIDsToAppNames(appNames)
	}

	// Map synchronous_commit string to enum
	var syncCommitLevel multipoolermanagerdatapb.SynchronousCommitLevel
	switch strings.ToLower(syncCommit) {
	case "off":
		syncCommitLevel = multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_OFF
	case "local":
		syncCommitLevel = multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_LOCAL
	case "remote_write":
		syncCommitLevel = multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_REMOTE_WRITE
	case "on":
		syncCommitLevel = multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_ON
	case "remote_apply":
		syncCommitLevel = multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_REMOTE_APPLY
	default:
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT,
			fmt.Sprintf("unknown synchronous_commit value: %q", syncCommit))
	}
	config.SynchronousCommit = syncCommitLevel

	return config, nil
}

// clearSyncReplicationForDemotion clears synchronous replication settings at the start of demotion.
//
// When a stale primary comes back online after failover:
// 1. It still has synchronous_standby_names configured
// 2. No standbys are connected (they're all connected to the new primary)
// 3. Any writes (like heartbeat) block indefinitely waiting for sync acknowledgment
// 4. This blocks the demote flow and causes timeout
//
// ALTER SYSTEM writes to postgresql.auto.conf, not to WAL, so it doesn't need sync
// replication acknowledgment and won't block even with no standbys connected.
func (pm *MultipoolerManager) clearSyncReplicationForDemotion(ctx context.Context) error {
	pm.logger.InfoContext(ctx, "clearing synchronous replication for demotion (early)")

	// Use a short timeout - if this hangs, the demote will fail anyway
	execCtx, execCancel := context.WithTimeout(ctx, 5*time.Second)
	defer execCancel()

	// ALTER SYSTEM writes to postgresql.auto.conf (not WAL), so it doesn't require
	// sync replication acknowledgment and won't block.
	if err := pm.adminExec(execCtx, "ALTER SYSTEM RESET synchronous_standby_names"); err != nil {
		pm.logger.WarnContext(ctx, "failed to clear synchronous_standby_names for demotion", "error", err)
		return mterrors.Wrap(err, "failed to clear synchronous_standby_names for demotion")
	}

	if err := pm.reloadPostgresConfig(ctx); err != nil {
		return mterrors.Wrap(err, "failed to reload configuration for demotion")
	}

	pm.logger.InfoContext(ctx, "successfully cleared synchronous replication for demotion")
	return nil
}

// ----------------------------------------------------------------------------
// standbyUpdateOperationName maps a RuleOperation enum to a short string for logging/history.
func standbyUpdateOperationName(op multipoolermanagerdatapb.RuleOperation) string {
	switch op {
	case multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_COHORT_ADD:
		return "add"
	case multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_COHORT_REMOVE:
		return "remove"
	case multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_ADVANCE:
		return "advance"
	default:
		return "unknown"
	}
}

// Standby List Operations
// ----------------------------------------------------------------------------

// poolerIDSetEqual returns true if a and b contain the same set of pooler IDs
// (order-independent comparison using appName as the key).
func poolerIDSetEqual(a, b []consensus.ReplicaID) bool {
	if len(a) != len(b) {
		return false
	}
	m := make(map[string]struct{}, len(a))
	for _, p := range a {
		m[p.AppName()] = struct{}{}
	}
	for _, p := range b {
		if _, ok := m[p.AppName()]; !ok {
			return false
		}
	}
	return true
}

// ----------------------------------------------------------------------------
// Primary-side Replication Queries
// ----------------------------------------------------------------------------

// connectedFollowersQuery lists the application_name of every connected
// follower. pg_stat_replication also contains the logical-replication
// connections that multigateway tunnels through (replication=database); they
// are not followers and their application_name is not a cell_name ID, so they
// are excluded by their prefix.
const connectedFollowersQuery = "SELECT application_name FROM pg_stat_replication" +
	" WHERE application_name IS NOT NULL AND application_name != ''" +
	" AND application_name NOT LIKE '" + constants.LogicalReplicationConnAppNamePrefix + "%'"

// getConnectedFollowerIDs queries pg_stat_replication for connected followers and returns their IDs
func (pm *MultipoolerManager) getConnectedFollowerIDs(ctx context.Context) ([]*clustermetadatapb.ID, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	sql := connectedFollowersQuery
	result, err := pm.adminQuery(queryCtx, sql)
	if err != nil {
		pm.logger.ErrorContext(ctx, "failed to query pg_stat_replication", "error", err)
		return nil, mterrors.Wrap(err, "failed to query connected followers")
	}

	followers := []*clustermetadatapb.ID{}
	if result != nil {
		for _, row := range result.StructuredRows() {
			appName, err := executor.GetString(row, 0)
			if err != nil {
				pm.logger.ErrorContext(ctx, "failed to scan application_name", "error", err)
				return nil, mterrors.Wrap(err, "failed to scan application_name from pg_stat_replication")
			}
			// Parse application_name back to cluster ID
			followerID, err := consensus.ParseApplicationName(appName)
			if err != nil {
				pm.logger.ErrorContext(ctx, "failed to parse application_name", "application_name", appName, "error", err)
				return nil, mterrors.Wrap(err, "failed to parse application_name: "+appName)
			}
			followers = append(followers, followerID)
		}
	}

	return followers, nil
}
