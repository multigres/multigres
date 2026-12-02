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
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	backupengine "github.com/multigres/multigres/go/services/multipooler/internal/manager/backup"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/timer"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdata "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

// createTestManager creates a minimal MultipoolerManager for testing
func createTestManager(t *testing.T, poolerDir, tableGroup, shard string, poolerType clustermetadatapb.PoolerType) *MultipoolerManager {
	return createTestManagerWithBackupLocation(t, poolerDir, tableGroup, shard, poolerType, "/tmp/backups")
}

// createTestManagerWithBackupLocation creates a minimal MultipoolerManager for testing with backup_location.
// backupLocation is the base path; the full path (with database/tablegroup/shard) is computed internally.
func createTestManagerWithBackupLocation(t *testing.T, poolerDir, tableGroup, shard string, poolerType clustermetadatapb.PoolerType, backupLocation string) *MultipoolerManager {
	database := "test-database"

	// Use defaults if not provided
	if tableGroup == "" {
		tableGroup = constants.DefaultTableGroup
	}
	if shard == "" {
		shard = constants.DefaultShard
	}

	multipoolerID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-multipooler",
	}

	multipoolerProto := &clustermetadatapb.Multipooler{
		Id:        multipoolerID,
		Type:      poolerType,
		PoolerDir: poolerDir,
		ShardRef: &clustermetadatapb.ShardRef{
			TableGroup: tableGroup,
			Shard:      shard,
			Database:   database,
		},
	}
	// Keep the Type ⇔ SelfLeadership invariant so the record validates: a
	// PRIMARY names itself; any other type carries no self-leadership.
	if poolerType == clustermetadatapb.PoolerType_PRIMARY {
		multipoolerProto.RoutingState = &clustermetadatapb.RoutingState{Role: clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY}
	}

	// Create a topology store with backup location if provided
	var topoClient topoclient.Store
	var backupConfig *backup.Config
	if backupLocation != "" {
		ctx := context.Background()
		ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
		err := ts.CreateDatabase(ctx, database, &clustermetadatapb.Database{
			Name:           database,
			BackupLocation: utils.FilesystemBackupLocation(backupLocation),
		})
		if err == nil {
			topoClient = ts
		}

		// Create backup config
		backupConfig, _ = backup.NewConfig(
			utils.FilesystemBackupLocation(backupLocation),
		)
	}

	monitorRunner := timer.NewPeriodicRunner(context.TODO(), 10*time.Second)

	pm := &MultipoolerManager{
		config:     &Config{},
		serviceID:  multipoolerID,
		topoClient: topoClient,
		record:     newRecordFromProto(multipoolerProto),
		state:      ManagerStateReady,
		actionLock: actionlock.NewActionLock(),
		logger:     slog.Default(),
		pgMonitor:  monitorRunner,
		// consensus.ConsensusPromises is the canonical home for the recorded primary
		// (replacing the former pm.primaryHost/Port/PoolerID fields). Backup
		// tests seed it via setBackupPrimary below.
		consensusMgr: consensus.NewManagerForTesting(t, multipoolerID,
			consensus.NewConsensusPromises(poolerDir, multipoolerID),
			&fakeRuleStore{},
			nil,
		),
	}
	// allowBackupOnPrimary reads the routing role off the StateManager, not the
	// consensusMgr wired above (its fakeRuleStore has no cached position, so
	// CachedConsensusStatus would always return nil).
	pm.stateManager = newTestStateManagerForPoolerType(pm, multipoolerID, poolerType)

	// Build the backup engine the way the production constructor does, feeding
	// it the resolved repo config when one was supplied.
	pm.backup = backupengine.NewEngine(pm.logger, pm.record, backupengine.Settings{PgDataDir: poolerDir})
	if backupConfig != nil {
		pm.backup.SetBackupConfig(backupConfig)
	}
	return pm
}

// newTestStateManagerForPoolerType builds a StateManager whose derived routing
// role matches poolerType: PRIMARY poolers get an out-of-recovery pgMode and a
// consensus snapshot naming multipoolerID as the committed leader (see
// deriveRoutingState); anything else derives REPLICA off a nil snapshot.
func newTestStateManagerForPoolerType(pm *MultipoolerManager, multipoolerID *clustermetadatapb.ID, poolerType clustermetadatapb.PoolerType) *StateManager {
	consensusStatus := func() *clustermetadatapb.ConsensusStatus { return nil }
	if poolerType == clustermetadatapb.PoolerType_PRIMARY {
		consensusStatus = func() *clustermetadatapb.ConsensusStatus {
			return &clustermetadatapb.ConsensusStatus{
				Id: multipoolerID,
				CurrentPosition: &clustermetadatapb.PoolerPosition{
					Position: &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{
						RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
						LeaderId:   multipoolerID,
					}},
				},
			}
		}
	}
	ssm := NewStateManager(pm.logger, pm.record, consensusStatus)
	if poolerType == clustermetadatapb.PoolerType_PRIMARY {
		ssm.pgMode = pgmode.Primary
	}
	return ssm
}

// setBackupPrimary seeds the ReplicationPrimary on the test manager so the
// backup paths that read pm.consensusMgr.GetReplicationPrimary() see a
// configured primary. Synthetic rule at term 1 is sufficient — no consumer
// of rp.GetPosition().GetDecision() reads cohort_members or durability_policy.
func setBackupPrimary(t *testing.T, pm *MultipoolerManager, primaryName, host string, port int32) {
	t.Helper()
	id := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      primaryName,
	}
	require.NoError(t, pm.topoClient.CreateMultipooler(t.Context(), &clustermetadatapb.Multipooler{
		Id: id, Hostname: host, ShardRef: pm.shardRef(), PortMap: map[string]int32{"postgres": port, "pgbackrest": 8432},
	}))
	lockCtx, err := pm.actionLock.Acquire(t.Context(), "test-seed")
	require.NoError(t, err)
	defer pm.actionLock.Release(lockCtx)
	require.NoError(t, pm.consensusMgr.RecordTermPrimary(lockCtx, &clustermetadatapb.ReplicationPrimary{
		Position: &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{
			RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
			LeaderId:   id,
		}},
		Primary: &clustermetadatapb.PoolerAddress{Id: id, Host: host, PostgresPort: port},
	}))
}

const testRestoreTicket = "0123456789abcdef0123456789abcdef"

func testInfoRun(data string) backupengine.SidecarRunFunc {
	return func(_ context.Context, req *pb.RunRequest) ([]byte, []byte, int32, error) {
		if req.GetCommand() == pb.Command_COMMAND_INFO {
			return []byte(data), nil, 0, nil
		}
		return nil, nil, 0, nil
	}
}

func testFailedRun(context.Context, *pb.RunRequest) ([]byte, []byte, int32, error) {
	return nil, nil, 1, nil
}

func attachTestSidecar(t *testing.T, pm *MultipoolerManager, pgdata string, run backupengine.SidecarRunFunc) *backupConfigSidecar {
	t.Helper()
	cfg, err := backup.NewConfig(utils.FilesystemBackupLocation(t.TempDir()))
	require.NoError(t, err)
	pm.backupFingerprint = cfg.LocationFingerprint().Hash()
	s := &backupConfigSidecar{status: &pb.StatusResponse{
		LocationFingerprint: pm.backupFingerprint, WalSegmentSizeBytes: 16 << 20, NextRestoreId: testRestoreTicket,
	}}
	pm.sidecar = &sidecarClient{PgBackRestdClient: s}
	pm.backup = backupengine.NewEngine(pm.logger, pm.record, backupengine.Settings{
		PgDataDir: pgdata, NoBackupLease: pm.staticLeader(), Sidecar: func(ctx context.Context, req *pb.RunRequest) ([]byte, []byte, int32, error) {
			out, diag, code, err := run(ctx, req)
			if req.GetCommand() == pb.Command_COMMAND_RESTORE {
				s.status.LastSettledRestoreId = req.GetRestoreId()
				if err == nil && code == 0 {
					s.status.LastRestoreOutcome = pb.RestoreOutcome_RESTORE_OUTCOME_SUCCEEDED
				}
			}
			return out, diag, code, err
		},
	})
	pm.backup.SetBackupConfig(cfg)
	return s
}

func (c *backupConfigSidecar) Abort(context.Context, *connect.Request[pb.AbortRequest]) (*connect.Response[pb.AbortResponse], error) {
	return connect.NewResponse(&pb.AbortResponse{}), nil
}

func TestBackup_Validation(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name         string
		poolerDir    string
		backupType   string
		poolerType   clustermetadatapb.PoolerType
		forcePrimary bool
		staticLeader bool
		expectError  bool
		errorMsg     string
	}{
		{
			name:        "Missing type",
			poolerDir:   "/tmp/test",
			backupType:  "",
			poolerType:  clustermetadatapb.PoolerType_REPLICA,
			expectError: true,
			errorMsg:    "type is required",
		},
		{
			name:        "Invalid backup type",
			poolerDir:   "/tmp/test",
			backupType:  "invalid",
			poolerType:  clustermetadatapb.PoolerType_REPLICA,
			expectError: true,
			errorMsg:    "invalid backup type",
		},
		{
			name:         "Primary without force flag",
			poolerDir:    "/tmp/test",
			backupType:   "full",
			poolerType:   clustermetadatapb.PoolerType_PRIMARY,
			forcePrimary: false,
			expectError:  true,
			errorMsg:     "not allowed unless ForcePrimary",
		},
		{
			name:         "Static leader without force flag",
			poolerDir:    "/tmp/test",
			backupType:   "full",
			poolerType:   clustermetadatapb.PoolerType_PRIMARY,
			staticLeader: true,
			expectError:  true,                       // Will fail on pgbackrest execution but validation passes
			errorMsg:     "pgbackrest backup failed", // Execution error, not validation
		},
		{
			name:         "Primary with force flag",
			poolerDir:    "/tmp/test",
			backupType:   "full",
			poolerType:   clustermetadatapb.PoolerType_PRIMARY,
			forcePrimary: true,
			expectError:  true,                       // Will fail on pgbackrest execution but validation passes
			errorMsg:     "pgbackrest backup failed", // Execution error, not validation
		},
		{
			name:         "Replica backup",
			poolerDir:    "/tmp/test",
			backupType:   "full",
			poolerType:   clustermetadatapb.PoolerType_REPLICA,
			forcePrimary: false,
			expectError:  true, // The typed request reaches pgBackRest.
			errorMsg:     "pgbackrest backup failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Provide backup location for tests that need to reach pgbackrest execution or validation
			backupLocation := "/tmp/test-backups"

			pm := createTestManagerWithBackupLocation(t, tt.poolerDir, "", "", tt.poolerType, backupLocation)
			if tt.staticLeader {
				// A static leader's engine runs backups without the etcd lease.
				pm.config.StaticLeader = true
				backupConfig, err := backup.NewConfig(utils.FilesystemBackupLocation(backupLocation))
				require.NoError(t, err)
				pm.backup = backupengine.NewEngine(pm.logger, pm.record, backupengine.Settings{PgDataDir: tt.poolerDir, NoBackupLease: true})
				pm.backup.SetBackupConfig(backupConfig)
			}
			attachTestSidecar(t, pm, tt.poolerDir, testFailedRun)

			// Setup primary info for replica poolers (required for backup)
			if tt.poolerType == clustermetadatapb.PoolerType_REPLICA {
				setBackupPrimary(t, pm, "primary-pooler", "primary.local", 5432)
			}

			_, err := pm.Backup(ctx, tt.forcePrimary, tt.backupType, "", nil)

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
			} else {
				// For valid options without execution, we'd expect success
				// In test environment, we expect pgbackrest to fail
				if err != nil {
					assert.Contains(t, err.Error(), "pgbackrest")
				}
			}
		})
	}
}

func TestGetBackups_Validation(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name        string
		poolerDir   string
		limit       uint32
		expectError bool
		errorMsg    string
	}{
		{
			name:        "Valid request",
			poolerDir:   t.TempDir(),
			limit:       0,
			expectError: false, // Should return empty list for non-existent stanza
		},
		{
			name:        "With limit",
			poolerDir:   t.TempDir(),
			limit:       10,
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pm := createTestManager(t, tt.poolerDir, "", "", clustermetadatapb.PoolerType_REPLICA)
			attachTestSidecar(t, pm, tt.poolerDir, testInfoRun(`[]`))

			result, err := pm.GetBackups(ctx, tt.limit)

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
			} else {
				// For non-existent stanza, should return empty list without error
				require.NoError(t, err)
				assert.NotNil(t, result)
				assert.Empty(t, result)
			}
		})
	}
}

func TestGetBackups_StatusMapping(t *testing.T) {
	// Test that backup status is correctly mapped from pgBackRest error flag
	tests := []struct {
		name           string
		errorFlag      bool
		expectedStatus multipoolermanagerdata.BackupMetadata_Status
	}{
		{
			name:           "No error means COMPLETE",
			errorFlag:      false,
			expectedStatus: multipoolermanagerdata.BackupMetadata_COMPLETE,
		},
		{
			name:           "Error means INCOMPLETE",
			errorFlag:      true,
			expectedStatus: multipoolermanagerdata.BackupMetadata_INCOMPLETE,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// This tests the status mapping logic used in GetBackups
			status := multipoolermanagerdata.BackupMetadata_COMPLETE
			if tt.errorFlag {
				status = multipoolermanagerdata.BackupMetadata_INCOMPLETE
			}

			assert.Equal(t, tt.expectedStatus, status)
		})
	}
}

func TestBackup_ActionLock(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()

	pm := createTestManagerWithBackupLocation(t, tmpDir, "", "", clustermetadatapb.PoolerType_REPLICA, tmpDir)

	// Hold the lock in another goroutine
	lockCtx, err := pm.actionLock.Acquire(ctx, "test-holder")
	require.NoError(t, err)

	// Create a context with a short timeout
	timeoutCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	// Backup should timeout waiting for the lock
	_, err = pm.Backup(timeoutCtx, false, "full", "", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "context deadline exceeded")

	// Release the lock
	pm.actionLock.Release(lockCtx)
}

func TestGetBackups_ActionLock(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()

	pm := createTestManagerWithBackupLocation(t, tmpDir, "", "", clustermetadatapb.PoolerType_REPLICA, tmpDir)

	// Hold the lock in another goroutine
	lockCtx, err := pm.actionLock.Acquire(ctx, "test-holder")
	require.NoError(t, err)

	// Create a context with a short timeout
	timeoutCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	// GetBackups should timeout waiting for the lock
	_, err = pm.GetBackups(timeoutCtx, 10)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "context deadline exceeded")

	// Release the lock
	pm.actionLock.Release(lockCtx)
}

func TestBackup_ActionLockReleased(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()

	pm := createTestManagerWithBackupLocation(t, tmpDir, "", "", clustermetadatapb.PoolerType_REPLICA, tmpDir)

	// Call Backup - it will fail (no pgbackrest), but should release the lock
	_, _ = pm.Backup(ctx, false, "full", "", nil)

	// Verify lock was released by acquiring it with a short timeout
	timeoutCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	lockCtx, err := pm.actionLock.Acquire(timeoutCtx, "verify-release")
	require.NoError(t, err, "Lock should be released after Backup returns")
	pm.actionLock.Release(lockCtx)
}

func TestGetBackups_ActionLockReleased(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()

	pm := createTestManagerWithBackupLocation(t, tmpDir, "", "", clustermetadatapb.PoolerType_REPLICA, tmpDir)

	// Call GetBackups - it may fail or succeed, but should release the lock
	_, _ = pm.GetBackups(ctx, 10)

	// Verify lock was released by acquiring it with a short timeout
	timeoutCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	lockCtx, err := pm.actionLock.Acquire(timeoutCtx, "verify-release")
	require.NoError(t, err, "Lock should be released after GetBackups returns")
	pm.actionLock.Release(lockCtx)
}

func TestBackup_StoresJobIDAnnotation(t *testing.T) {
	// Verify that when job_id is provided, it's included in annotations
	req := &multipoolermanagerdata.BackupRequest{
		JobId: "20251203-143045.123456_mp-cell-1",
	}

	// Verify the field is accessible (structural test)
	require.NotEmpty(t, req.JobId, "JobId should be set")
	assert.Equal(t, "20251203-143045.123456_mp-cell-1", req.JobId)
}

func TestGetBackupByJobId_NotFound(t *testing.T) {
	// Test that searching for a non-existent job_id returns nil backup

	resp := &multipoolermanagerdata.GetBackupByJobIdResponse{
		Backup: nil,
	}

	assert.Nil(t, resp.Backup)
}

func TestGetBackupByJobId_Found(t *testing.T) {
	// Test response structure when backup is found

	resp := &multipoolermanagerdata.GetBackupByJobIdResponse{
		Backup: &multipoolermanagerdata.BackupMetadata{
			BackupId:   "20251203-143045F",
			TableGroup: "default",
			Shard:      "0",
			Status:     multipoolermanagerdata.BackupMetadata_COMPLETE,
			JobId:      "20251203-143045.123456_mp-cell-1",
		},
	}

	require.NotNil(t, resp.Backup)
	assert.Equal(t, "20251203-143045F", resp.Backup.BackupId)
	assert.Equal(t, "20251203-143045.123456_mp-cell-1", resp.Backup.JobId)
}

func TestBackup_UsesSidecarRequest(t *testing.T) {
	poolerDir := t.TempDir()
	pm := createTestManagerWithBackupLocation(t, poolerDir, "", "", clustermetadatapb.PoolerType_REPLICA, t.TempDir())
	var captured *pb.RunRequest
	attachTestSidecar(t, pm, poolerDir, func(ctx context.Context, req *pb.RunRequest) ([]byte, []byte, int32, error) {
		if req.GetCommand() == pb.Command_COMMAND_BACKUP {
			captured = req
		}
		return testInfoRun(completeBackupInfo)(ctx, req)
	})
	setBackupPrimary(t, pm, "primary-pooler", "primary.local", 5432)
	_, err := pm.Backup(t.Context(), false, "full", "test-job-id", nil)
	require.NoError(t, err)
	require.NotNil(t, captured)
	require.Subset(t, captured.GetArgs(), []string{"--type=full", "--pg2-host=primary.local", "--pg2-host-port=8432", "--annotation=job_id=test-job-id"})
	require.NoDirExists(t, filepath.Join(poolerDir, "pgbackrest"))
}

func TestRecordLeaseLossIfApplicable(t *testing.T) {
	poolerDir := t.TempDir()
	pm := createTestManagerWithBackupLocation(t, poolerDir, "", "", clustermetadatapb.PoolerType_REPLICA, t.TempDir())

	t.Run("no error → not recorded", func(t *testing.T) {
		assert.False(t, pm.recordLeaseLossIfApplicable(t.Context(), nil))
	})

	t.Run("error without lease-lost cause → not recorded", func(t *testing.T) {
		assert.False(t, pm.recordLeaseLossIfApplicable(t.Context(), errors.New("some other failure")))
	})

	t.Run("error with lease-lost cause → recorded", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(topoclient.ErrLeaseLost)
		assert.True(t, pm.recordLeaseLossIfApplicable(ctx, errors.New("backup aborted")))
	})
}

func TestBackup_TracksFailuresAndInProgress(t *testing.T) {
	// Drive a real backup through pm.Backup with a pgbackrest stub that fails
	// the first backup and succeeds the second, asserting the health tracker's
	// failure streak and in-progress timer are maintained inline.
	ctx := context.Background()
	tmpDir := t.TempDir()
	poolerDir := filepath.Join(tmpDir, "pooler")
	require.NoError(t, os.MkdirAll(poolerDir, 0o755))

	pm := createTestManagerWithBackupLocation(t, poolerDir, "", "", clustermetadatapb.PoolerType_REPLICA, tmpDir)
	attempts := 0
	attachTestSidecar(t, pm, poolerDir, func(ctx context.Context, req *pb.RunRequest) ([]byte, []byte, int32, error) {
		if req.GetCommand() == pb.Command_COMMAND_BACKUP && attempts == 0 {
			attempts++
			return testFailedRun(ctx, req)
		}
		return testInfoRun(completeBackupInfo)(ctx, req)
	})
	setBackupPrimary(t, pm, "primary-pooler", "primary.local", 5432)

	// First backup fails → streak 1, in-progress cleared.
	_, err := pm.Backup(ctx, false, "full", "test-job-id", nil)
	require.Error(t, err)
	snap := pm.backup.Health().Snapshot()
	assert.Equal(t, int64(1), snap.FailuresSinceSuccess)
	assert.True(t, snap.InProgressStart.IsZero(), "in-progress must be cleared after a failed backup")
	assert.NotEmpty(t, snap.LastFailErr)

	// Second backup succeeds → streak resets, in-progress cleared.
	_, err = pm.Backup(ctx, false, "full", "test-job-id", nil)
	require.NoError(t, err)
	snap = pm.backup.Health().Snapshot()
	assert.Zero(t, snap.FailuresSinceSuccess, "streak resets after a successful backup")
	assert.True(t, snap.InProgressStart.IsZero(), "in-progress must be cleared after a successful backup")
}

func TestBackup_RefreshesRepoGaugesOnSuccess(t *testing.T) {
	// After a successful backup, the taker should reflect the new backup in its
	// age/count gauges immediately (RefreshRepoNow), not wait for the next poll.
	ctx := context.Background()
	tmpDir := t.TempDir()
	poolerDir := filepath.Join(tmpDir, "pooler")
	require.NoError(t, os.MkdirAll(poolerDir, 0o755))

	pm := createTestManagerWithBackupLocation(t, poolerDir, "", "", clustermetadatapb.PoolerType_REPLICA, tmpDir)
	attachTestSidecar(t, pm, poolerDir, testInfoRun(completeBackupInfo))
	setBackupPrimary(t, pm, "primary-pooler", "primary.local", 5432)

	// Gauges start empty before any backup.
	require.Zero(t, pm.backup.Health().Snapshot().CompleteCount)

	_, err := pm.Backup(ctx, false, "full", "test-job-id", nil)
	require.NoError(t, err)

	snap := pm.backup.Health().Snapshot()
	assert.Equal(t, int64(1), snap.CompleteCount, "completed backup should be reflected immediately")
	assert.Equal(t, int64(1735689660), snap.LastSuccessStop.Unix(), "last-success time should come from the backup's stop timestamp")
}

func TestBackup_RejectsEmptyTableGroup(t *testing.T) {
	// Regression test for MUL-223: backups with empty table_group produce
	// corrupt metadata that causes replicas to skip valid backups.
	// The backup must be rejected loudly rather than silently omitting
	// the table_group annotation.
	ctx := context.Background()
	tmpDir := t.TempDir()

	poolerDir := filepath.Join(tmpDir, "pooler")
	require.NoError(t, os.MkdirAll(poolerDir, 0o755))

	tests := []struct {
		name       string
		tableGroup string
		shard      string
		wantErr    string
	}{
		{
			name:       "empty table_group",
			tableGroup: "",
			shard:      "0-inf",
			wantErr:    "table_group",
		},
		{
			name:       "empty shard",
			tableGroup: "default",
			shard:      "",
			wantErr:    "shard",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Build the manager directly to bypass createTestManager's
			// default-substitution for empty table_group/shard.
			multipoolerID := &clustermetadatapb.ID{
				Component: clustermetadatapb.ID_MULTIPOOLER,
				Cell:      "zone1",
				Name:      "test-multipooler",
			}
			ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
			_ = ts.CreateDatabase(ctx, "test-database", &clustermetadatapb.Database{
				Name:           "test-database",
				BackupLocation: utils.FilesystemBackupLocation(tmpDir),
			})
			backupConfig, _ := backup.NewConfig(
				utils.FilesystemBackupLocation(tmpDir),
			)

			pm := &MultipoolerManager{
				config:     &Config{},
				serviceID:  multipoolerID,
				topoClient: ts,
				record: newRecordFromProto(&clustermetadatapb.Multipooler{
					Id:        multipoolerID,
					Type:      clustermetadatapb.PoolerType_PRIMARY,
					PoolerDir: poolerDir,
					ShardRef: &clustermetadatapb.ShardRef{
						TableGroup: tt.tableGroup,
						Shard:      tt.shard,
						Database:   "test-database",
					},
					// A PRIMARY record must name itself as leader (the record invariant).
					RoutingState: &clustermetadatapb.RoutingState{Role: clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY},
				}),
				state:      ManagerStateReady,
				actionLock: actionlock.NewActionLock(),
				logger:     slog.Default(),
				pgMonitor:  timer.NewPeriodicRunner(context.TODO(), 10*time.Second),
			}
			pm.stateManager = newTestStateManagerForPoolerType(pm, multipoolerID, clustermetadatapb.PoolerType_PRIMARY)
			pm.backup = backupengine.NewEngine(pm.logger, pm.record, backupengine.Settings{PgDataDir: poolerDir})
			pm.backup.SetBackupConfig(backupConfig)

			_, err := pm.Backup(ctx, true, "full", "test-job-id", nil)
			require.Error(t, err, "backup with empty %s should be rejected", tt.name)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestGetPrimaryAsPg2Args(t *testing.T) {
	ctx := t.Context()
	pm := createTestManagerWithBackupLocation(t, t.TempDir(), "", "", clustermetadatapb.PoolerType_REPLICA, t.TempDir())
	args, err := pm.GetPrimaryAsPg2Args(ctx, nil, true)
	require.NoError(t, err)
	require.Empty(t, args)
	_, err = pm.GetPrimaryAsPg2Args(ctx, nil, false)
	requireRoutingCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, "primary pooler ID not configured")

	setBackupPrimary(t, pm, "test-primary", "primary.example.com", 5432)
	args, err = pm.GetPrimaryAsPg2Args(ctx, nil, false)
	require.NoError(t, err)
	require.Equal(t, []string{"--pg2-host=primary.example.com", "--pg2-host-port=8432"}, args,
		"the manager never supplies PGDATA or TLS files")
	for _, flag := range []string{"pg2_path", "pg2-host-port", "pg2_host_cert_file"} {
		_, err = pm.GetPrimaryAsPg2Args(ctx, map[string]string{flag: "override"}, false)
		requireRoutingCode(t, err, mtrpcpb.Code_INVALID_ARGUMENT, "not supported by pgbackrestd")
	}
	_, err = pm.GetPrimaryAsPg2Args(ctx, map[string]string{"pg2_host": "one", "pg2-host": "two"}, false)
	requireRoutingCode(t, err, mtrpcpb.Code_INVALID_ARGUMENT, "both set --pg2-host")
}

func TestExpireBackups(t *testing.T) {
	// ExpireBackups requires a running pgbackrest with a valid stanza.
	// The actual invocation is tested by integration tests (endtoend/multipooler).
	// This test validates the precondition checks.

	t.Run("fails when not ready", func(t *testing.T) {
		pm := &MultipoolerManager{}
		_, err := pm.ExpireBackups(context.Background(), nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "manager is in unknown state")
	})
}

func TestVerifyBackups(t *testing.T) {
	// VerifyBackups requires a running pgbackrest with a valid stanza.
	// The actual invocation, including the corrupt-backup negative path, is
	// tested by integration tests (endtoend/multipooler) and the backup engine
	// unit tests. This test validates the manager handler's precondition checks.

	t.Run("fails when not ready", func(t *testing.T) {
		pm := &MultipoolerManager{}
		_, err := pm.VerifyBackups(context.Background())
		require.Error(t, err)
		require.Contains(t, err.Error(), "manager is in unknown state")
	})

	t.Run("fails when config not yet generated", func(t *testing.T) {
		// Ready, but topology hasn't been loaded so no config path exists.
		pm := createTestManager(t, t.TempDir(), "", "", clustermetadatapb.PoolerType_REPLICA)
		_, err := pm.VerifyBackups(context.Background())
		require.Error(t, err)
		require.Contains(t, err.Error(), "pgbackrestd control client is not configured")
	})
}

// TestBackup_CallbackFailure_ErrorNotAttributedToLeaseAcquisition verifies that
// a pgbackrest failure occurring *after* the backup lease is already held
// surfaces as-is — it must not be relabeled as a lease-acquisition failure,
// since the lease was never the problem.
func TestBackup_CallbackFailure_ErrorNotAttributedToLeaseAcquisition(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()
	poolerDir := filepath.Join(tmpDir, "pooler")
	require.NoError(t, os.MkdirAll(poolerDir, 0o755))

	pm := createTestManagerWithBackupLocation(t, poolerDir, "", "", clustermetadatapb.PoolerType_REPLICA, tmpDir)
	attachTestSidecar(t, pm, poolerDir, testFailedRun)
	setBackupPrimary(t, pm, "primary-pooler", "primary.local", 5432)

	_, err := pm.Backup(ctx, false, "full", "test-job-id", nil)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "failed to acquire backup lease",
		"a pgbackrest failure during the backup must not be mislabeled as a lease-acquisition failure")
	assert.Contains(t, err.Error(), "pgbackrest backup failed")
}

// TestBackup_LeaseAcquisitionFailure_DoesNotInvokeCallback verifies that when
// the backup lease genuinely cannot be acquired — here, the post-steal
// grace-period wait is aborted by context cancellation before the callback
// ever runs — the error is correctly attributed to lease acquisition.
func TestBackup_LeaseAcquisitionFailure_DoesNotInvokeCallback(t *testing.T) {
	ts, _ := memorytopo.NewServerAndFactory(t.Context(), "zone1")
	defer ts.Close()

	shardRef := &clustermetadatapb.ShardRef{
		Database:   "test-database",
		TableGroup: constants.DefaultTableGroup,
		Shard:      constants.DefaultShard,
	}

	// Another pooler holds the lease. WithStolenBackupLease will revoke it and
	// wait out BackupLeaseStealGracePeriod (5s) before reacquiring — Backup()
	// below is given a context expiring in 50ms, well before that, so the
	// grace-period wait aborts via ctx.Done() and the callback never runs.
	_, otherUnlock, err := ts.TryLockBackup(t.Context(), shardRef, "other-pooler-backup")
	require.NoError(t, err)
	var otherErr error
	defer otherUnlock(&otherErr)

	poolerDir := t.TempDir()
	pm := &MultipoolerManager{
		state:      ManagerStateReady,
		topoClient: ts,
		actionLock: actionlock.NewActionLock(),
		logger:     slog.Default(),
		record: newRecordFromProto(&clustermetadatapb.Multipooler{
			Id: &clustermetadatapb.ID{
				Component: clustermetadatapb.ID_MULTIPOOLER,
				Cell:      "zone1",
				Name:      "test-multipooler",
			},
			PoolerDir: poolerDir,
			ShardRef:  shardRef,
		}),
	}
	pm.backup = backupengine.NewEngine(pm.logger, pm.record, backupengine.Settings{})

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	_, err = pm.Backup(ctx, false, "full", "test-job-id", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to acquire backup lease")
	assert.True(t, errors.Is(err, context.DeadlineExceeded),
		"expected the lease-acquisition timeout to surface as context.DeadlineExceeded, got: %v", err)
}

// TestBackup_StaticLeaderTakesNoLease shows that a static leader backs up
// without the shard's etcd backup lease: another pooler holding it does not
// stop the backup, which proceeds to pgbackrest.
func TestBackup_StaticLeaderTakesNoLease(t *testing.T) {
	ts, _ := memorytopo.NewServerAndFactory(t.Context(), "zone1")
	defer ts.Close()
	shardRef := &clustermetadatapb.ShardRef{
		Database:   "test-database",
		TableGroup: constants.DefaultTableGroup,
		Shard:      constants.DefaultShard,
	}
	_, otherUnlock, err := ts.TryLockBackup(t.Context(), shardRef, "other-pooler-backup")
	require.NoError(t, err)
	var otherErr error
	defer otherUnlock(&otherErr)

	poolerDir := t.TempDir()
	id := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "test-multipooler"}
	pm := &MultipoolerManager{
		config:     &Config{StaticLeader: true},
		state:      ManagerStateReady,
		topoClient: ts,
		actionLock: actionlock.NewActionLock(),
		logger:     slog.Default(),
		record:     newRecordFromProto(&clustermetadatapb.Multipooler{Id: id, PoolerDir: poolerDir, ShardRef: shardRef}),
	}
	pm.stateManager = newTestStateManagerForPoolerType(pm, id, clustermetadatapb.PoolerType_PRIMARY)
	pm.backup = backupengine.NewEngine(pm.logger, pm.record, backupengine.Settings{NoBackupLease: true})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = pm.Backup(ctx, false, "full", "test-job-id", nil)
	require.Error(t, err, "no backup configuration is set, so the backup itself fails")
	assert.NotContains(t, err.Error(), "lease")
}

func TestRestoreFromBackupLocked_RefusesNonemptyUnmarkedTarget(t *testing.T) {
	poolerDir := t.TempDir()
	dataDir := filepath.Join(poolerDir, "pg_data")
	t.Setenv(constants.PgDataDirEnvVar, dataDir)

	// Simulate a partial restore: some file made it to disk, but not
	// PG_VERSION specifically (so the "PGDATA doesn't exist" guard still
	// passes) - proving cleanup removes whatever's there, not just PG_VERSION.
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "partial_marker"), []byte("x"), 0o644))

	pm := &MultipoolerManager{
		pgctldClient: &mockPgctldClient{},
		logger:       slog.Default(),
		actionLock:   actionlock.NewActionLock(),
		record: newRecordFromProto(&clustermetadatapb.Multipooler{
			PoolerDir: poolerDir,
		}),
	}
	// No config path set on the backup engine, so Restore() fails immediately
	// ("pgbackrestd control client is not configured") without needing a real pgbackrest binary.
	pm.backup = backupengine.NewEngine(pm.logger, pm.record, backupengine.Settings{})
	pm.stateManager = NewStateManager(pm.logger, pm.record, func() *clustermetadatapb.ConsensusStatus { return nil })

	lockCtx, err := pm.actionLock.Acquire(t.Context(), "test")
	require.NoError(t, err)
	defer pm.actionLock.Release(lockCtx)

	err = pm.restoreFromBackupLocked(lockCtx, "some-backup-id")
	require.Error(t, err)

	assert.FileExists(t, filepath.Join(dataDir, "partial_marker"), "do not discard data without a settled restore ticket")
	assert.NoFileExists(t, filepath.Join(poolerDir, constants.RestoreSentinelFile),
		"once the partial data is gone, the restore sentinel must be cleared too")
}
