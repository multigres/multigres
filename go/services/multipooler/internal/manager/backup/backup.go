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

package backup

import (
	"context"
	"fmt"
	"time"

	commonbackup "github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/eventlog"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// The pooler's routing role is persisted as a pgbackrest annotation. The key
// (pooler_type) and its PRIMARY/REPLICA string values are kept for
// backup-artifact compatibility — backups written by earlier versions remain
// readable — but the values are just a stable wire format for the routing role
// and intentionally do not depend on the deprecated PoolerType enum.
const (
	annotationRoleKey     = "pooler_type"
	annotationRolePrimary = "PRIMARY"
	annotationRoleReplica = "REPLICA"
)

// roleAnnotation serializes a routing role to its backup annotation value.
func roleAnnotation(role clustermetadatapb.RoutingRole) string {
	if role == clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY {
		return annotationRolePrimary
	}
	return annotationRoleReplica
}

// roleFromAnnotation deserializes a routing role from its backup annotation
// value, tolerating older/absent values as UNKNOWN.
func roleFromAnnotation(s string) clustermetadatapb.RoutingRole {
	switch s {
	case annotationRolePrimary:
		return clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY
	case annotationRoleReplica:
		return clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA
	default:
		return clustermetadatapb.RoutingRole_ROUTING_ROLE_UNKNOWN
	}
}

// Backup performs the backup steps inside the parent "backup" span.
// Caller must hold both the action lock and the backup lease.
func (e *Engine) Backup(ctx context.Context, pgBackRestType PgBackRestType, jobID string, pg2Args []string, routingRole clustermetadatapb.RoutingRole) (retBackupID string, retErr error) {
	defer e.listCache.Invalidate()
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return "", err
	}
	if !e.settings.NoBackupLease {
		if err := topoclient.AssertBackupLockHeld(ctx, e.id.ShardRef()); err != nil {
			return "", mterrors.Wrap(err, "backup lease not held")
		}
	}

	cfg, err := e.requireBackupConfig()
	if err != nil {
		return "", err
	}

	e.logger.InfoContext(ctx, "starting backup operation", "backup_type", cfg.Type(), "pgbackrest_type", pgBackRestType)

	tableGroup := e.id.ShardRef().GetTableGroup()
	shard := e.id.ShardRef().GetShard()
	multipoolerName := e.id.Id().Name

	// Use provided job_id or generate one (same format as multiadmin)
	effectiveJobID := jobID
	if effectiveJobID == "" {
		effectiveJobID = commonbackup.GenerateJobID(e.id.Id())
	}

	// Emit Started now that we have a correlation ID and parameters are valid.
	// BackupName uses effectiveJobID since the actual pgbackrest label isn't assigned yet.
	eventlog.Emit(ctx, e.logger, eventlog.Started, eventlog.BackupAttempt{BackupName: effectiveJobID})
	defer func() {
		if retErr == nil {
			// retBackupID is set to the actual pgbackrest label by the success return.
			eventlog.Emit(ctx, e.logger, eventlog.Success, eventlog.BackupAttempt{BackupName: retBackupID})
		} else {
			eventlog.Emit(ctx, e.logger, eventlog.Failed, eventlog.BackupAttempt{BackupName: effectiveJobID}, "error", retErr)
		}
	}()

	// Execute pgbackrest backup command
	ctx, cancel := context.WithTimeout(ctx, commonbackup.BackupTimeout)
	defer cancel()

	args := []string{
		"--type=" + string(pgBackRestType),
	}

	// pg2 args for replica backups (empty for primary) are resolved by the
	// manager (which owns role + the consensus-recorded primary) and passed in.
	args = append(args, pg2Args...)

	// Reject backups with empty table_group or shard to prevent corrupt metadata.
	// Backups missing these annotations would be silently skipped by replicas
	// during restore, causing them to fall back to older backups.
	if tableGroup == "" {
		return "", mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "table_group is missing")
	}
	if shard == "" {
		return "", mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "shard is missing")
	}
	args = append(args, "--annotation=table_group="+tableGroup)
	args = append(args, "--annotation=shard="+shard)

	// Add multipooler_id, pooler_type, and job_id annotations for unique identification.
	// TODO(component-id): the multipooler_id annotation records the bare pooler
	// name, which is not unique across cells. The job_id annotation already embeds
	// the full serialized component ID (component-cell-name); consider recording
	// that form here too (topoclient.ComponentIDString(e.id.Id())) so the
	// annotation is globally unique. Left as-is for now since restore matching
	// keys off job_id, not multipooler_id.
	args = append(args, "--annotation=multipooler_id="+multipoolerName)
	args = append(args, "--annotation="+annotationRoleKey+"="+roleAnnotation(routingRole))
	args = append(args, "--annotation=job_id="+effectiveJobID)

	// Capture the full PostgreSQL server_version and persist it as an annotation
	// so it can be surfaced in backup metadata (pgbackrest's info JSON only
	// reports the major version). Best-effort: a failure here must never fail
	// the backup.
	if settingsFn := e.settingsProvider(); settingsFn != nil {
		if pgSettings, verErr := settingsFn(ctx); verErr != nil {
			e.logger.WarnContext(ctx, "failed to read server_version for backup annotation; backup will lack pg_version", "error", verErr)
		} else if pgSettings.ServerVersion != "" {
			args = append(args, "--annotation=pg_version="+pgSettings.ServerVersion)
		}
	}

	args = append(args, "backup")

	cmd := e.command(ctx, args...)

	// Execute backup with progress logging
	var output []byte
	backupStart := time.Now()
	err = telemetry.WithSpan(ctx, "backup/pgbackrest", func(ctx context.Context) error {
		var runErr error
		output, runErr = e.execute(ctx, cmd, "pgbackrest backup")
		return runErr
	})
	e.metrics.RecordBackupDuration(ctx, time.Since(backupStart).Seconds())
	if err != nil {
		return "", mterrors.New(mtrpcpb.Code_INTERNAL,
			fmt.Sprintf("pgbackrest backup failed: %v\nOutput: %s", err, string(output)))
	}

	// Find the backup ID by querying pgbackrest info with our unique annotations
	var foundBackupID string
	err = telemetry.WithSpan(ctx, "backup/find", func(ctx context.Context) error {
		var findErr error
		foundBackupID, findErr = e.FindByJobID(ctx, effectiveJobID)
		return findErr
	})
	if err != nil {
		return "", mterrors.New(mtrpcpb.Code_INTERNAL,
			fmt.Sprintf("failed to find backup by annotations: %v\nBackup output: %s", err, string(output)))
	}

	// Verify the backup to ensure it's valid
	verifyCtx, verifyCancel := context.WithTimeout(ctx, commonbackup.VerifyTimeout)
	defer verifyCancel()

	verifyCmd := e.command(verifyCtx,

		"--set="+foundBackupID,
		"verify")

	// Execute verify with progress logging
	var verifyOutput []byte
	verifyStart := time.Now()
	verifyErr := telemetry.WithSpan(verifyCtx, "backup/verify", func(ctx context.Context) error {
		var runErr error
		verifyOutput, runErr = e.execute(ctx, verifyCmd, "pgbackrest verify backup_id="+foundBackupID)
		return runErr
	})
	e.metrics.RecordBackupVerifyDuration(ctx, time.Since(verifyStart).Seconds())
	if verifyErr != nil {
		return "", mterrors.New(mtrpcpb.Code_INTERNAL,
			fmt.Sprintf("pgbackrest verify failed for backup %s: %v\nOutput: %s", foundBackupID, verifyErr, string(verifyOutput)))
	}
	// TODO: use `pgbackrest info` to verify that the database pages from the backed up
	// Postgres cluster pass checksum validation.

	return foundBackupID, nil
}

// PgBackRestType is a validated pgBackRest backup type — the value passed to
// pgbackrest's --type flag. Construct via ValidateBackupType.
type PgBackRestType string

const (
	PgBackRestFull PgBackRestType = "full"
	PgBackRestDiff PgBackRestType = "diff"
	PgBackRestIncr PgBackRestType = "incr"
)

// ValidateBackupType validates the requested backup type and maps it to the
// pgBackRest type. The manager calls this before resolving the backup source so
// a bad type is rejected up front.
func ValidateBackupType(backupType string) (PgBackRestType, error) {
	if backupType == "" {
		return "", mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "type is required")
	}
	switch backupType {
	case "full":
		return PgBackRestFull, nil
	case "differential":
		return PgBackRestDiff, nil
	case "incremental":
		return PgBackRestIncr, nil
	default:
		return "", mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT,
			fmt.Sprintf("invalid backup type '%s': must be one of: full, differential, incremental", backupType))
	}
}
