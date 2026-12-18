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

package manager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	commonbackup "github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	backupengine "github.com/multigres/multigres/go/services/multipooler/internal/manager/backup"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
)

// TestDiscoverPostgresState_RestoreSentinel verifies discoverPostgresState
// surfaces the on-disk restore sentinel, the durable signal the monitor gates on,
// and checks the backup repository for an interrupted restore just as it does
// for a missing data directory.
func TestDiscoverPostgresState_RestoreSentinel(t *testing.T) {
	t.Run("no sentinel", func(t *testing.T) {
		pm := NewTestMultipoolerManager(t)
		pm.pgctldClient = &mockPgctldClient{
			statusResponse: &pgctldpb.StatusResponse{Status: pgctldpb.ServerStatus_STOPPED},
		}

		state, err := pm.discoverPostgresState(t.Context())
		require.NoError(t, err)
		assert.False(t, state.restoreSentinelPresent)
	})

	t.Run("sentinel with a backup to restore from", func(t *testing.T) {
		pm, _, _ := newAutoRestoreTestManager(t, completeBackupInfo, false)

		state, err := pm.discoverPostgresState(t.Context())
		require.NoError(t, err)
		assert.False(t, state.dirInitialized, "the partial PGDATA is not considered for adoption")
		assert.True(t, state.restoreSentinelPresent)
		assert.False(t, state.backupsAvailable, "discovery must wait for restore settlement")
	})

	t.Run("sentinel with an unreachable repository skips the tick", func(t *testing.T) {
		// A skipped tick takes no action, so a backup repository outage does not
		// count toward quarantining the node as unrecoverable.
		pm, _, _ := newAutoRestoreTestManager(t, "", false)

		state, err := pm.discoverPostgresState(t.Context())
		require.NoError(t, err)
		assert.True(t, state.restoreSentinelPresent)
		assert.False(t, state.backupsAvailable)
	})

	t.Run("sentinel with postgres running does not check backups", func(t *testing.T) {
		// This manager's backup repository can't be read, so checking it would
		// fail the tick and hold up remediation of a running postgres.
		pm := newRunningStandbyManagerForTest(t, &fakeRuleStore{pos: makeRulePosition(1)})
		require.NoError(t, pm.restoreSentinel().write())

		state, err := pm.discoverPostgresState(t.Context())
		require.NoError(t, err)
		assert.True(t, state.postgresRunning)
		assert.True(t, state.restoreSentinelPresent)
		assert.False(t, state.backupsAvailable)
	})
}

// TestDiscoverPostgresState_UnreadableRestoreSentinel verifies an unreadable
// sentinel makes the monitor skip the tick rather than treating it as absent and
// possibly starting postgres on a partial restore.
func TestDiscoverPostgresState_UnreadableRestoreSentinel(t *testing.T) {
	pm := NewTestMultipoolerManager(t)
	pm.pgctldClient = &mockPgctldClient{
		statusResponse: &pgctldpb.StatusResponse{Status: pgctldpb.ServerStatus_STOPPED},
	}
	// A self-referencing symlink makes the stat fail with ELOOP, which is not a
	// not-exist error.
	require.NoError(t, os.Symlink(pm.restoreSentinel().path, pm.restoreSentinel().path))

	_, err := pm.discoverPostgresState(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "check restore sentinel")
}

// diskStatusPgctldClient reports STOPPED or NOT_INITIALIZED based on whether
// PG_VERSION is on disk, like the real pgctld (IsDataDirInitialized), so the
// status re-check in restoreAndStartPostgres sees a partial data directory as
// initialized, as it would in production.
type diskStatusPgctldClient struct {
	mockPgctldClient
}

func (c *diskStatusPgctldClient) Status(context.Context, *pgctldpb.StatusRequest, ...grpc.CallOption) (*pgctldpb.StatusResponse, error) {
	if _, err := os.Stat(filepath.Join(postgresDataDir(), "PG_VERSION")); err == nil {
		return &pgctldpb.StatusResponse{WalWrapperVersion: commonbackup.WALWrapperVersion, Status: pgctldpb.ServerStatus_STOPPED}, nil
	}
	return &pgctldpb.StatusResponse{WalWrapperVersion: commonbackup.WALWrapperVersion, Status: pgctldpb.ServerStatus_NOT_INITIALIZED}, nil
}

// plantPartialRestore creates the on-disk state an interrupted restore leaves
// behind: a PGDATA that already contains PG_VERSION (so it looks initialized)
// plus some other restored file. It returns the PGDATA path.
func plantPartialRestore(t *testing.T, pm *MultipoolerManager) string {
	t.Helper()
	dataDir := filepath.Join(pm.record.PoolerDir(), "pg_data")
	t.Setenv(constants.PgDataDirEnvVar, dataDir)
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "PG_VERSION"), []byte("17\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "partial_marker"), []byte("x"), 0o644))
	return dataDir
}

// completeBackupInfo is pgbackrest info output listing one complete backup of
// the default shard, so ListBackups finds a backup to restore from.
const completeBackupInfo = `[{"backup":[{"label":"20260101-000000F","error":false,"timestamp":{"start":1735689600,"stop":1735689660},"annotation":{"job_id":"test-job-id","multipooler_id":"test-multipooler","pooler_type":"REPLICA","table_group":"default","shard":"0-inf"}}]}]`

func newAutoRestoreTestManager(t *testing.T, info string, failRestore bool) (*MultipoolerManager, string, string) {
	t.Helper()
	poolerDir := t.TempDir()
	observed := filepath.Join(poolerDir, "observed")
	pm := createTestManagerWithBackupLocation(t, poolerDir, "", "", clustermetadatapb.PoolerType_REPLICA, t.TempDir())
	pm.pgctldClient = &diskStatusPgctldClient{}
	dataDir := plantPartialRestore(t, pm)
	attachTestSidecar(t, pm, dataDir, func(ctx context.Context, req *pb.RunRequest) ([]byte, []byte, int32, error) {
		if req.GetCommand() == pb.Command_COMMAND_RESTORE {
			require.NoFileExists(t, filepath.Join(dataDir, "partial_marker"))
			require.NoError(t, os.WriteFile(observed, []byte("ran\n"), 0o600))
			if failRestore {
				return testFailedRun(ctx, req)
			}
		}
		if req.GetCommand() == pb.Command_COMMAND_INFO && info == "" {
			return testFailedRun(ctx, req)
		}
		return testInfoRun(info)(ctx, req)
	})
	require.NoError(t, os.WriteFile(pm.restoreSentinel().path, []byte(testRestoreTicket), 0o600))
	return pm, dataDir, observed
}

// TestRestoreAndStartPostgres_RestoreSentinelRemovesPartialDataDir is the core
// of the fix: after a crash mid-restore, the restore must go ahead even though
// the partial PGDATA already contains PG_VERSION, which the pgctld status
// re-check reads as "initialized", and the partial PGDATA must be gone before
// pgbackrest restores into it.
func TestRestoreAndStartPostgres_RestoreSentinelRemovesPartialDataDir(t *testing.T) {
	// The mock restore records whether the partial data was still there, then
	// fails so the test stops before postgres would be started.
	pm, dataDir, observed := newAutoRestoreTestManager(t, completeBackupInfo, true)

	withLock(t, pm, func(ctx context.Context) {
		err := pm.restoreAndStartPostgres(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "pgbackrest restore failed",
			"the restore must run instead of being skipped by the status re-check")
	})

	data, err := os.ReadFile(observed)
	require.NoError(t, err, "pgbackrest restore must have run")
	assert.Equal(t, "ran\n", string(data), "the partial data directory must be removed before restoring into it")
	assert.NoDirExists(t, dataDir, "the failed restore is cleaned up")
}

func TestRestoreAndStartPostgres_LegacyRestoreMarkerRetries(t *testing.T) {
	const legacy = "pgbackrest restore in progress\n"
	for _, marker := range []string{legacy, strings.TrimSuffix(legacy, "\n"), legacy + "extra"} {
		t.Run(fmt.Sprintf("marker=%q", marker), func(t *testing.T) {
			pm, dataDir, observed := newAutoRestoreTestManager(t, completeBackupInfo, true)
			require.NoError(t, os.WriteFile(pm.restoreSentinel().path, []byte(marker), 0o600))
			withLock(t, pm, func(ctx context.Context) {
				err := pm.restoreAndStartPostgres(ctx)
				if marker == legacy {
					require.ErrorContains(t, err, "pgbackrest restore failed")
					require.FileExists(t, observed, "a fresh restore must run")
					return
				}
				require.ErrorContains(t, err, "restore marker has no valid ticket")
				require.NoFileExists(t, observed)
				require.FileExists(t, filepath.Join(dataDir, "partial_marker"))
			})
		})
	}
}

// TestRestoreAndStartPostgres_RestoreSentinelKeepsDataDirWithoutBackup verifies
// the partial data directory is only removed once there is a backup to restore
// from. If the repository can't be read or holds no complete backup, the node
// keeps both its data directory and the sentinel, and the next attempt retries.
func TestRestoreAndStartPostgres_RestoreSentinelKeepsDataDirWithoutBackup(t *testing.T) {
	tests := []struct {
		name       string
		infoScript string
		wantErr    string
	}{
		{
			name:       "repository unreachable",
			infoScript: "",
			wantErr:    "pgbackrest info failed",
		},
		{
			name:       "no complete backup",
			infoScript: strings.Replace(completeBackupInfo, `"error":false`, `"error":true`, 1),
			wantErr:    "no complete backups available",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pm, dataDir, observed := newAutoRestoreTestManager(t, tt.infoScript, false)

			withLock(t, pm, func(ctx context.Context) {
				err := pm.restoreAndStartPostgres(ctx)
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			})

			assert.FileExists(t, filepath.Join(dataDir, "partial_marker"),
				"the data directory must be kept while there is nothing to restore from")
			present, err := pm.restoreSentinel().present()
			require.NoError(t, err)
			assert.True(t, present, "the sentinel must stay until a restore completes")
			assert.NoFileExists(t, observed, "pgbackrest restore must not run")
		})
	}
}

// TestRestoreAndStartPostgres_RestoreSentinelKeepsDataDirUnderRunningPostgres
// verifies the partial data directory is never removed while postgres might be
// running on it: not when pgctld reports it running, not when its status can't
// be read, and not when postmaster.pid shows a postmaster that pgctld reports as
// STOPPED because it is still starting up.
func TestRestoreAndStartPostgres_RestoreSentinelKeepsDataDirUnderRunningPostgres(t *testing.T) {
	tests := []struct {
		name    string
		client  *mockPgctldClient       // nil keeps the STOPPED status of the partial restore
		pidFile func(path string) error // plants postmaster.pid
		wantErr string
	}{
		{
			name:    "postgres running",
			client:  &mockPgctldClient{statusResponse: &pgctldpb.StatusResponse{Status: pgctldpb.ServerStatus_RUNNING}},
			wantErr: "requires stopped",
		},
		{
			name:    "status unavailable",
			client:  &mockPgctldClient{statusError: errors.New("pgctld unavailable")},
			wantErr: "check PostgreSQL before restore",
		},
		{
			name:    "postmaster still starting up",
			pidFile: func(path string) error { return os.WriteFile(path, []byte("12345\n"), 0o600) },
			wantErr: "cannot establish absence of postmaster.pid",
		},
		{
			// A self-referencing symlink makes the stat fail with ELOOP, which
			// must not be mistaken for "no postmaster.pid".
			name:    "postmaster.pid unreadable",
			pidFile: func(path string) error { return os.Symlink(path, path) },
			wantErr: "cannot establish absence of postmaster.pid",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pm, dataDir, observed := newAutoRestoreTestManager(t, completeBackupInfo, false)
			if tt.client != nil {
				pm.pgctldClient = tt.client
			}
			if tt.pidFile != nil {
				require.NoError(t, tt.pidFile(filepath.Join(dataDir, constants.PostmasterPIDFile)))
			}

			withLock(t, pm, func(ctx context.Context) {
				err := pm.restoreAndStartPostgres(ctx)
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			})

			assert.FileExists(t, filepath.Join(dataDir, "partial_marker"), "the data directory must be kept")
			assert.NoFileExists(t, observed, "pgbackrest restore must not run")
		})
	}
}

// TestRestoreAndStartPostgres_NoSentinelKeepsInitializedDataDir guards the
// boundary: without a sentinel, an initialized data directory is left alone and
// the restore is skipped, as before.
func TestRestoreAndStartPostgres_NoSentinelKeepsInitializedDataDir(t *testing.T) {
	pm := newSentinelTestManager(t)
	dataDir := plantPartialRestore(t, pm)
	pm.pgctldClient = &diskStatusPgctldClient{}
	pm.backup = backupengine.NewEngine(pm.logger, pm.record, backupengine.Settings{})

	withLock(t, pm, func(ctx context.Context) {
		require.NoError(t, pm.restoreAndStartPostgres(ctx), "an initialized data directory skips the restore")
	})

	assert.FileExists(t, filepath.Join(dataDir, "PG_VERSION"), "the data directory must not be touched")
}

// TestRestoreAndStartPostgres_PartialDataDirRemovalFails verifies a partial data
// directory that cannot be removed fails the attempt instead of restoring or
// starting postgres on top of it.
func TestRestoreAndStartPostgres_PartialDataDirRemovalFails(t *testing.T) {
	pm, dataDir, observed := newAutoRestoreTestManager(t, completeBackupInfo, false)
	// removeDataDirectory refuses to delete $HOME, which makes the removal fail.
	t.Setenv("HOME", dataDir)

	withLock(t, pm, func(ctx context.Context) {
		err := pm.restoreAndStartPostgres(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "refusing to delete unsafe directory")
	})

	assert.FileExists(t, filepath.Join(dataDir, "PG_VERSION"), "the data directory removal was refused")
	assert.NoFileExists(t, observed, "pgbackrest restore must not run on top of the partial data directory")
}

// TestRestoreAndStartPostgres_UnreadableRestoreSentinel verifies an unreadable
// sentinel fails the attempt rather than being treated as absent.
func TestRestoreAndStartPostgres_UnreadableRestoreSentinel(t *testing.T) {
	notADir := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(notADir, []byte("x"), 0o644))
	pm := newTestManager(t, withRecord(newRecordFromProto(&clustermetadatapb.Multipooler{
		Type:      clustermetadatapb.PoolerType_REPLICA,
		PoolerDir: notADir,
	})))

	withLock(t, pm, func(ctx context.Context) {
		err := pm.restoreAndStartPostgres(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to check restore sentinel")
	})
}

// newRestoreTestManager builds a standby manager whose backup engine can attempt
// a restore into poolerDir/pg_data.
func newRestoreTestManager(t *testing.T, poolerDir string) *MultipoolerManager {
	t.Helper()
	pm := &MultipoolerManager{
		pgctldClient: &mockPgctldClient{},
		logger:       slog.Default(),
		actionLock:   actionlock.NewActionLock(),
		record: newRecordFromProto(&clustermetadatapb.Multipooler{
			PoolerDir: poolerDir,
		}),
	}
	pm.backup = backupengine.NewEngine(pm.logger, pm.record, backupengine.Settings{})
	pm.stateManager = NewStateManager(pm.logger, pm.record, func() *clustermetadatapb.ConsensusStatus { return nil })
	return pm
}

// TestRestoreFromBackupLocked_SentinelWriteFailureAbortsRestore verifies the
// restore never runs unprotected: if the sentinel can't be written, it aborts
// before pgbackrest touches PGDATA.
func TestRestoreFromBackupLocked_SentinelWriteFailureAbortsRestore(t *testing.T) {
	t.Setenv(constants.PgDataDirEnvVar, filepath.Join(t.TempDir(), "pg_data"))
	pm := newRestoreTestManager(t, t.TempDir())
	pm.pgctldClient = &diskStatusPgctldClient{}
	attachTestSidecar(t, pm, postgresDataDir(), func(context.Context, *pb.RunRequest) ([]byte, []byte, int32, error) {
		t.Fatal("restore must not be sent without its durable ticket")
		return nil, nil, 0, nil
	})
	// A normal restore checks directory durability before creating the ticket.
	require.NoError(t, os.Remove(pm.record.PoolerDir()))

	withLock(t, pm, func(ctx context.Context) {
		err := pm.restoreFromBackupLocked(ctx, "some-backup-id")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no such file or directory")
	})
}

const restoredArchiveConfig = `# inherited from the backup
archive_mode = 'on'
archive_command = 'source archive command'
restore_command = 'provisional restore command'
`

func newRestoreRunManager(t *testing.T, writer func(string, string) error) (*MultipoolerManager, string) {
	t.Helper()
	pooler := t.TempDir()
	data := filepath.Join(pooler, "pg_data")
	t.Setenv(constants.PgDataDirEnvVar, data)
	pm := newRestoreTestManager(t, pooler)
	pm.pgctldClient = &diskStatusPgctldClient{}
	var err error
	pm.pgpassPath, err = pm.writeReplicationPassfile()
	require.NoError(t, err)
	attachTestSidecar(t, pm, data, func(_ context.Context, req *pb.RunRequest) ([]byte, []byte, int32, error) {
		require.Equal(t, pb.Command_COMMAND_RESTORE, req.GetCommand())
		require.Equal(t, testRestoreTicket, req.GetRestoreId())
		marker := pm.restoreSentinel().path
		require.FileExists(t, marker)
		return nil, nil, 0, writer(data, marker)
	})
	return pm, data
}

func writeRestoredData(t *testing.T, data string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(data, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(data, "PG_VERSION"), []byte("17\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(data, "postgresql.auto.conf"), []byte(restoredArchiveConfig), 0o600))
}

type restoreFinalizationPgctld struct {
	mockPgctldClient
	status  func(*pgctldpb.StatusRequest) (*pgctldpb.StatusResponse, error)
	restart func(*pgctldpb.RestartRequest)
}

func (c *restoreFinalizationPgctld) Status(_ context.Context, req *pgctldpb.StatusRequest, _ ...grpc.CallOption) (*pgctldpb.StatusResponse, error) {
	return c.status(req)
}

func (c *restoreFinalizationPgctld) Restart(_ context.Context, req *pgctldpb.RestartRequest, _ ...grpc.CallOption) (*pgctldpb.RestartResponse, error) {
	c.restart(req)
	return nil, errors.New("test stops at restart")
}

func TestRestoreFromBackupLocked_FinalizesBeforeRestart(t *testing.T) {
	pm, data := newRestoreRunManager(t, func(data, _ string) error { writeRestoredData(t, data); return nil })
	pg := &diskStatusPgctldClient{}
	pm.pgctldClient = &restoreFinalizationPgctld{
		status: func(req *pgctldpb.StatusRequest) (*pgctldpb.StatusResponse, error) {
			return pg.Status(t.Context(), req)
		},
		restart: func(req *pgctldpb.RestartRequest) {
			require.True(t, req.GetAsStandby())
			require.NoFileExists(t, pm.restoreSentinel().path)
			got, err := os.ReadFile(filepath.Join(data, "postgresql.auto.conf"))
			require.NoError(t, err)
			for _, cmd := range []string{commonbackup.ArchiveWALCommand, commonbackup.RestoreWALCommand} {
				quoted, err := ast.QuoteConfValue(cmd)
				require.NoError(t, err)
				require.Contains(t, string(got), quoted)
			}
			require.NotContains(t, string(got), "source archive command")
			require.NotContains(t, string(got), "provisional restore command")
		},
	}
	withLock(t, pm, func(ctx context.Context) {
		require.ErrorContains(t, pm.restoreFromBackupLocked(ctx, "some-backup-id"), "test stops at restart")
	})
	assert.FileExists(t, filepath.Join(data, "PG_VERSION"))
}

func TestRestoreFromBackupLocked_FinalizationFailureKeepsSentinel(t *testing.T) {
	pm, data := newRestoreRunManager(t, func(data, _ string) error {
		writeRestoredData(t, data)
		conf := filepath.Join(data, "postgresql.auto.conf")
		require.NoError(t, os.Rename(conf, filepath.Join(data, "original")))
		return os.Symlink("original", conf)
	})
	withLock(t, pm, func(ctx context.Context) {
		require.ErrorContains(t, pm.restoreFromBackupLocked(ctx, "some-backup-id"), "cannot edit non-regular file")
	})
	assert.FileExists(t, pm.restoreSentinel().path)
	assert.FileExists(t, filepath.Join(data, "PG_VERSION"))
	got, err := os.ReadFile(filepath.Join(data, "original"))
	require.NoError(t, err)
	assert.Equal(t, restoredArchiveConfig, string(got))
}

func TestRestoreFromBackupLocked_SentinelUnreadableBeforeSettlement(t *testing.T) {
	for _, fail := range []bool{true, false} {
		pm, data := newRestoreRunManager(t, func(data, marker string) error {
			writeRestoredData(t, data)
			require.NoError(t, os.Remove(marker))
			require.NoError(t, os.Mkdir(marker, 0o700))
			if fail {
				return errors.New("restore failed")
			}
			return nil
		})
		withLock(t, pm, func(ctx context.Context) {
			err := pm.restoreFromBackupLocked(ctx, "some-backup-id")
			require.ErrorContains(t, err, "is a directory")
			if fail {
				require.ErrorContains(t, err, "restore failed")
			}
		})
		assert.DirExists(t, pm.restoreSentinel().path)
		assert.FileExists(t, filepath.Join(data, "PG_VERSION"))
	}
}
