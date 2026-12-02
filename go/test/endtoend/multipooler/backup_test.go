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

package multipooler

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/backup"
	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/provisioner/local"
	adminserver "github.com/multigres/multigres/go/services/multiadmin"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	consensusdatapb "github.com/multigres/multigres/go/pb/consensusdata"
	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	multipoolermanagerdata "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

// removeDataDirectory removes the pg_data directory for a given pgctld instance
func removeDataDirectory(t *testing.T, dataDir string) {
	t.Helper()
	pgDataDir := filepath.Join(dataDir, "pg_data")
	err := os.RemoveAll(pgDataDir)
	require.NoError(t, err, "Should be able to remove pg_data directory")
	t.Logf("Removed pg_data directory: %s", pgDataDir)
}

// triggerAutonomousRestoreAndConnect stops PostgreSQL on the standby and
// removes its data directory, triggering the postgres monitor's autonomous
// self-heal (there is no explicit restore RPC — see
// remedialActionRestoreFromBackup), waits for it to restore from the latest
// backup and bring PostgreSQL back up, then returns a fresh connection to
// the restored standby.
func triggerAutonomousRestoreAndConnect(t *testing.T, setup *MultipoolerTestSetup, standbyClient multipoolermanagerpb.MultipoolerManagerClient) *sql.DB {
	t.Helper()

	t.Log("Preparing standby for restore (stopping PostgreSQL and removing PGDATA)...")
	standbyInst := setup.GetStandbys()
	require.NotEmpty(t, standbyInst, "expected at least one standby")
	resumeStandby := setup.StopPostgres(t, standbyInst[0].Name, "fast")
	removeDataDirectory(t, setup.StandbyPgctld.PoolerDir)
	resumeStandby()

	require.Eventually(t, func() bool {
		statusCtx := utils.WithShortDeadline(t)
		statusResp, err := standbyClient.Status(statusCtx, &multipoolermanagerdata.StatusRequest{})
		return err == nil && statusResp.Status.PostgresReady
	}, 30*time.Second, 100*time.Millisecond, "PostgreSQL should be running after restore")

	return connectToPostgresViaSocket(t,
		getPostgresSocketPath(setup.StandbyPgctld.PoolerDir),
		setup.StandbyPgctld.PgPort)
}

// waitForJobCompletion polls GetBackupJobStatus until the job completes or fails
func waitForJobCompletion(t *testing.T, adminServer *adminserver.MultiadminServer, jobID string, timeout time.Duration) *multiadminpb.GetBackupJobStatusResponse {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			t.Fatalf("Timeout waiting for job %s to complete", jobID)
			return nil
		case <-ticker.C:
			status, err := adminServer.GetBackupJobStatus(ctx, &multiadminpb.GetBackupJobStatusRequest{JobId: jobID})
			require.NoError(t, err, "GetBackupJobStatus should succeed")

			switch status.Status {
			case multiadminpb.JobStatus_JOB_STATUS_COMPLETED:
				t.Logf("Job %s completed successfully", jobID)
				return status
			case multiadminpb.JobStatus_JOB_STATUS_FAILED:
				t.Fatalf("Job %s failed: %s", jobID, status.ErrorMessage)
				return status
			default:
				t.Logf("Job %s status: %s", jobID, status.Status)
			}
		}
	}
}

func TestBackup_CreateListAndRestore(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}

	backends := availableBackends
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			setup := getSetupForBackend(t, backend)
			setupPoolerTest(t, setup, WithDropTables("backup_restore_test"))

			// Wait for both primary and standby managers to be ready
			waitForManagerReady(t, setup, setup.PrimaryMultipooler)
			waitForManagerReady(t, setup, setup.StandbyMultipooler)

			// Create backup client connections
			backupClient := createBackupClient(t, setup.PrimaryMultipooler.GrpcPort)
			standbyBackupClient := createBackupClient(t, setup.StandbyMultipooler.GrpcPort)
			standbyConsensusClient := createConsensusClient(t, setup.StandbyMultipooler.GrpcPort)

			// Connect to primary PostgreSQL database using Unix socket
			var err error
			db := connectToPostgresViaSocket(t,
				getPostgresSocketPath(setup.PrimaryPgctld.PoolerDir),
				setup.PrimaryPgctld.PgPort)
			defer db.Close()

			t.Log("Creating test table and inserting initial data...")

			// Create a test table (WithDropTables ensures it doesn't exist from previous runs)
			_, err = db.Exec(`
		CREATE TABLE backup_restore_test (
			id SERIAL PRIMARY KEY,
			data TEXT NOT NULL,
			created_at TIMESTAMP DEFAULT NOW()
		)
	`)
			require.NoError(t, err, "Failed to create test table")

			// Insert initial rows (these should persist after restore)
			initialRows := []string{"row1_before_backup", "row2_before_backup", "row3_before_backup"}
			for _, data := range initialRows {
				_, err = db.Exec("INSERT INTO backup_restore_test (data) VALUES ($1)", data)
				require.NoError(t, err, "Failed to insert initial row: %s", data)
			}

			// Verify initial rows were inserted
			var countBefore int
			err = db.QueryRow("SELECT COUNT(*) FROM backup_restore_test").Scan(&countBefore)
			require.NoError(t, err)
			assert.Equal(t, len(initialRows), countBefore, "Initial row count should match")
			t.Logf("Inserted %d initial rows", countBefore)

			t.Run("CreateFullBackup", func(t *testing.T) {
				t.Log("Creating full backup...")
				fullBackupID := createAndVerifyBackup(t, backupClient, "full", true, 5*time.Minute, nil)

				t.Run("GetBackups_VerifyFullBackup", func(t *testing.T) {
					t.Log("Listing backups to verify full backup...")
					foundBackup := listAndFindBackup(t, backupClient, fullBackupID, 10)
					t.Logf("Backup verified in list: ID=%s, Status=%s, StopLSN=%s",
						foundBackup.BackupId, foundBackup.Status, foundBackup.StopLsn)
				})

				t.Run("RestoreAndVerify_ArchivingOff", func(t *testing.T) {
					// Break archiving on the primary before inserting the
					// post-backup rows below, so their WAL segments never
					// reach the archive. restore_command stays active on the
					// freshly-restored standby (continuous recovery via
					// standby.signal) and would otherwise pull these rows
					// back in via archive catch-up independent of
					// whether/when SetPrimary is called, defeating the
					// row-count assertion below that's meant to prove the
					// data came from the backup alone.
					// archive_command is a reloadable (sighup) GUC, so this
					// doesn't need a primary restart.
					var originalArchiveCommand string
					err = db.QueryRow("SHOW archive_command").Scan(&originalArchiveCommand)
					require.NoError(t, err, "Failed to read current archive_command")
					_, err = db.Exec("ALTER SYSTEM SET archive_command = 'exit 1'")
					require.NoError(t, err, "Failed to break archive_command")
					_, err = db.Exec("SELECT pg_reload_conf()")
					require.NoError(t, err, "Failed to reload config after breaking archive_command")
					defer func() {
						_, restoreErr := db.Exec(fmt.Sprintf("ALTER SYSTEM SET archive_command = '%s'",
							strings.ReplaceAll(originalArchiveCommand, "'", "''")))
						assert.NoError(t, restoreErr, "Failed to restore archive_command")
						_, restoreErr = db.Exec("SELECT pg_reload_conf()")
						assert.NoError(t, restoreErr, "Failed to reload config after restoring archive_command")
					}()

					// Insert additional rows (these should NOT persist after restore)
					additionalRows := []string{"row4_after_backup", "row5_after_backup"}
					for _, data := range additionalRows {
						_, err = db.Exec("INSERT INTO backup_restore_test (data) VALUES ($1)", data)
						require.NoError(t, err, "Failed to insert additional row: %s", data)
					}

					// Verify all rows exist before restore
					var countAfterInsert int
					err = db.QueryRow("SELECT COUNT(*) FROM backup_restore_test").Scan(&countAfterInsert)
					require.NoError(t, err)
					expectedCountBeforeRestore := len(initialRows) + len(additionalRows)
					assert.Equal(t, expectedCountBeforeRestore, countAfterInsert,
						"Count should include both initial and additional rows")

					listReq := &multipoolermanagerdata.GetBackupsRequest{
						Limit: 20,
					}

					listCtx := utils.WithShortDeadline(t)
					listResp, err := standbyBackupClient.GetBackups(listCtx, listReq)
					require.NoError(t, err, "Listing backups should succeed")
					require.NotNil(t, listResp, "List response should not be nil")

					// Find our backup in the standby's list
					foundBackup := findBackupInList(t, listResp.Backups, fullBackupID)
					assertBackupComplete(t, foundBackup, fullBackupID)
					t.Logf("Backup verified in standby's list: ID=%s, Status=%s, StopLSN=%s",
						foundBackup.BackupId, foundBackup.Status, foundBackup.StopLsn)

					// Capture the standby's current term so we can verify it's preserved
					// across the restore. Bootstrap recruits every member, so the
					// term is already > 0 — any non-zero value after restore proves
					// the term file wasn't wiped along with PGDATA.
					primaryID := &clustermetadatapb.ID{
						Component: clustermetadatapb.ID_MULTIPOOLER,
						Cell:      "test-cell",
						Name:      setup.PrimaryMultipooler.Name,
					}
					preRestoreStatus, err := standbyBackupClient.Status(utils.WithShortDeadline(t), &multipoolermanagerdata.StatusRequest{})
					require.NoError(t, err, "Should be able to read standby status before restore")
					preRestoreTerm := preRestoreStatus.ConsensusStatus.GetTermRevocation().GetRevokedBelowTerm()
					require.Greater(t, preRestoreTerm, int64(0),
						"standby should have a non-zero term from bootstrap recruitment")

					// There is no explicit restore RPC — the postgres monitor
					// autonomously restores from the latest backup whenever it
					// observes no data directory and backups are available (see
					// remedialActionRestoreFromBackup).
					standbyDB := triggerAutonomousRestoreAndConnect(t, setup, standbyBackupClient)
					defer standbyDB.Close()

					// Verify term revocation was preserved across the restore, and
					// that primary_term is 0 (never been primary). The monitor polls
					// every 5s (see monitorRetryInterval in manager.go), so this
					// wait budget needs headroom beyond that plus however long the
					// restore itself took — triggerAutonomousRestoreAndConnect
					// already waited for PostgresReady, so this should resolve fast.
					var restoredTerm int64
					var statusResp *multipoolermanagerdata.StatusResponse
					require.Eventually(t, func() bool {
						statusCtx := utils.WithShortDeadline(t)
						statusResp, err = standbyBackupClient.Status(statusCtx, &multipoolermanagerdata.StatusRequest{})
						if err != nil {
							return false
						}
						restoredTerm = statusResp.ConsensusStatus.GetTermRevocation().GetRevokedBelowTerm()
						return true
					}, 10*time.Second, 100*time.Millisecond, "Should be able to read standby status after restore")
					t.Logf("Term after restore: %d (pre-restore: %d)", restoredTerm, preRestoreTerm)
					assert.Equal(t, preRestoreTerm, restoredTerm,
						"Term revocation should be preserved across restore (same as pre-restore value)")
					assert.Equal(t, int64(0), leaderTerm(statusResp.ConsensusStatus),
						"primary_term should be 0 after restore")

					// Check row count BEFORE calling SetPrimary below. The backup
					// was taken from the primary, which carries no primary_conninfo
					// of its own, so the restored data directory has no way to
					// stream anything from the primary until SetPrimary establishes
					// that connection — this is the one point where a row count
					// matching only the pre-backup rows unambiguously proves the
					// data came from the restore itself, not from replication
					// catching back up to the primary's current state afterward
					// (which would also pull in the post-backup rows, masking a
					// restore that silently did nothing).
					var countAfterRestore int
					err = standbyDB.QueryRow("SELECT COUNT(*) FROM backup_restore_test").Scan(&countAfterRestore)
					require.NoError(t, err)
					assert.Equal(t, len(initialRows), countAfterRestore,
						"restored standby should have only the pre-backup rows, proving the data came from the backup, not replication catch-up after SetPrimary reconnects it")
					t.Logf("✓ Found %d rows in restored standby database (matches pre-backup count)", countAfterRestore)

					// Configure replication after restore via SetPrimary, using a
					// rule strictly higher than anything the restored node carries so
					// the standby branch fires.
					setPrimaryCtx := utils.WithTimeout(t, 30*time.Second)
					_, err = standbyConsensusClient.SetPrimary(setPrimaryCtx, &consensusdatapb.SetPrimaryRequest{
						ReplicationPrimary: &clustermetadatapb.ReplicationPrimary{
							Position: &clustermetadatapb.RulePosition{
								Decision: &clustermetadatapb.ShardRule{
									RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: restoredTerm + 1},
									LeaderId:   primaryID,
								},
							},
							Primary: &clustermetadatapb.PoolerAddress{
								Id:           primaryID,
								Host:         "localhost",
								PostgresPort: int32(setup.PrimaryPgctld.PgPort),
							},
						},
					})
					require.NoError(t, err, "Should be able to configure replication after restore")

					// Insert a new row on primary after restore to test replication
					testData := "row_after_restore"
					_, err = db.Exec("INSERT INTO backup_restore_test (data) VALUES ($1)", testData)
					require.NoError(t, err, "Should be able to insert data on primary after restore")

					// Wait for replication to standby
					require.Eventually(t, func() bool {
						var newRowExists bool
						err := standbyDB.QueryRow("SELECT EXISTS(SELECT 1 FROM backup_restore_test WHERE data = $1)", testData).Scan(&newRowExists)
						return err == nil && newRowExists
					}, 10*time.Second, 100*time.Millisecond, "New row should replicate to standby after restore")

					// Check if standby.signal exists
					standbySignalPath := filepath.Join(setup.StandbyPgctld.PoolerDir, "pg_data", "standby.signal")
					_, statErr := os.Stat(standbySignalPath)
					assert.Nil(t, statErr, "standby signal should exist")

					// Verify that the standby is still acting as a replica (in recovery mode)
					var isInRecovery bool
					err = standbyDB.QueryRow("SELECT pg_is_in_recovery()").Scan(&isInRecovery)
					require.NoError(t, err, "Should be able to query recovery status")
					assert.True(t, isInRecovery, "Standby should still be in recovery mode after restore")
				})

				t.Run("RestoreAndVerify_ArchivingOn", func(t *testing.T) {
					// Mirror image of ArchivingOff above: archive_command is
					// left intact, so rows inserted after this subtest's own
					// backup DO reach the archive and must be replayed by
					// restore_command during recovery. Checked before
					// SetPrimary/primary_conninfo is configured, so only
					// restore_command's archive-get — not streaming
					// replication catch-up — can explain their presence.
					// Takes its own fresh backup rather than reusing
					// fullBackupID above, so the expected row count doesn't
					// depend on exactly what ArchivingOff left behind.
					var baseCount int
					err = db.QueryRow("SELECT COUNT(*) FROM backup_restore_test").Scan(&baseCount)
					require.NoError(t, err, "Failed to read base row count")

					archivingOnBackupID := createAndVerifyBackup(t, backupClient, "full", true, 5*time.Minute, nil)

					archivedRows := []string{"row_archived_1", "row_archived_2"}
					for _, data := range archivedRows {
						_, err = db.Exec("INSERT INTO backup_restore_test (data) VALUES ($1)", data)
						require.NoError(t, err, "Failed to insert archived row: %s", data)
					}

					// Force the current WAL segment to close so archive_command
					// ships it immediately rather than waiting for it to fill.
					var switchedSegment string
					require.NoError(t, db.QueryRow("SELECT pg_walfile_name(pg_switch_wal())").Scan(&switchedSegment), "Failed to switch WAL")

					// archive_status/<segment>.done is postgres's own record that
					// archive_command succeeded for exactly this segment. The
					// cumulative pg_stat_archiver counters cannot be used here:
					// ArchivingOff above deliberately broke archive_command, and
					// any file the archiver reached in that window (with async
					// archive-push, typically the previous backup's .backup
					// history file) leaves failed_count > 0 for good.
					doneMarker := filepath.Join(setup.PrimaryPgctld.PoolerDir, "pg_data", "pg_wal", "archive_status", switchedSegment+".done")
					require.Eventually(t, func() bool {
						_, statErr := os.Stat(doneMarker)
						return statErr == nil
					}, 10*time.Second, 100*time.Millisecond, "WAL segment %s with the new rows should be archived", switchedSegment)

					standbyDB := triggerAutonomousRestoreAndConnect(t, setup, standbyBackupClient)
					defer standbyDB.Close()

					listCtx := utils.WithShortDeadline(t)
					listResp, err := standbyBackupClient.GetBackups(listCtx, &multipoolermanagerdata.GetBackupsRequest{Limit: 20})
					require.NoError(t, err, "Listing backups should succeed")
					foundBackup := findBackupInList(t, listResp.Backups, archivingOnBackupID)
					assertBackupComplete(t, foundBackup, archivingOnBackupID)

					var countAfterRestore int
					require.Eventually(t, func() bool {
						if err := standbyDB.QueryRow("SELECT COUNT(*) FROM backup_restore_test").Scan(&countAfterRestore); err != nil {
							return false
						}
						return countAfterRestore == baseCount+len(archivedRows)
					}, 10*time.Second, 100*time.Millisecond,
						"restore_command should replay the archived rows before SetPrimary is ever called")
					t.Logf("✓ restore_command replayed %d archived rows before SetPrimary", countAfterRestore-baseCount)
				})

				t.Run("GetBackups_WithoutLimit", func(t *testing.T) {
					t.Log("Listing backups without limit...")

					listReq := &multipoolermanagerdata.GetBackupsRequest{
						Limit: 0, // No limit
					}

					listCtx := utils.WithShortDeadline(t)
					listResp, err := backupClient.GetBackups(listCtx, listReq)
					require.NoError(t, err, "Listing backups without limit should succeed")
					require.NotNil(t, listResp, "List response should not be nil")

					// Should have at least our backup
					assert.NotEmpty(t, listResp.Backups, "Should have at least one backup")

					t.Logf("Listed %d backup(s) without limit", len(listResp.Backups))
				})

				t.Run("GetBackups_WithSmallLimit", func(t *testing.T) {
					t.Log("Listing backups with limit=1...")

					listReq := &multipoolermanagerdata.GetBackupsRequest{
						Limit: 1,
					}

					listCtx := utils.WithShortDeadline(t)
					listResp, err := backupClient.GetBackups(listCtx, listReq)
					require.NoError(t, err, "Listing backups with limit should succeed")
					require.NotNil(t, listResp, "List response should not be nil")

					// Should return at most 1 backup
					assert.LessOrEqual(t, len(listResp.Backups), 1,
						"Should return at most 1 backup when limit=1")

					t.Logf("Listed %d backup(s) with limit=1", len(listResp.Backups))
				})
			})

			t.Run("CreateDifferentialBackup", func(t *testing.T) {
				t.Log("Creating differential backup...")
				createAndVerifyBackup(t, backupClient, "differential", true, 5*time.Minute, nil)

				// Verify differential backup appears in list
				listReq := &multipoolermanagerdata.GetBackupsRequest{
					Limit: 10,
				}

				listCtx := utils.WithShortDeadline(t)
				listResp, err := backupClient.GetBackups(listCtx, listReq)
				require.NoError(t, err, "Listing backups should succeed")

				// Should now have at least 2 backups (full + differential)
				assert.GreaterOrEqual(t, len(listResp.Backups), 2,
					"Should have at least 2 backups (full + differential)")

				t.Logf("Verified %d total backups exist", len(listResp.Backups))
			})

			t.Run("CreateIncrementalBackup", func(t *testing.T) {
				t.Log("Creating incremental backup...")
				createAndVerifyBackup(t, backupClient, "incremental", true, 5*time.Minute, nil)

				// Verify incremental backup appears in list
				listReq := &multipoolermanagerdata.GetBackupsRequest{
					Limit: 10,
				}

				listCtx := utils.WithShortDeadline(t)
				listResp, err := backupClient.GetBackups(listCtx, listReq)
				require.NoError(t, err, "Listing backups should succeed")

				// Should now have at least 3 backups (full + differential + incremental)
				assert.GreaterOrEqual(t, len(listResp.Backups), 3,
					"Should have at least 3 backups (full + differential + incremental)")

				t.Logf("Verified %d total backups exist", len(listResp.Backups))
			})

			t.Run("VerifyBackups", func(t *testing.T) {
				t.Log("Running full-stanza pgbackrest verify...")
				verifyCtx := utils.WithTimeout(t, 5*time.Minute)
				resp, err := backupClient.VerifyBackups(verifyCtx, &multipoolermanagerdata.VerifyBackupsRequest{})
				require.NoError(t, err, "VerifyBackups should succeed against a healthy stanza")
				require.NotNil(t, resp, "VerifyBackups response should not be nil")
				assert.Greater(t, resp.Duration.AsDuration(), time.Duration(0), "duration must be > 0")
				assert.NotEmpty(t, resp.RawOutput, "raw_output must include pgbackrest verify output")
				t.Logf("Verify completed in %s; output length=%d", resp.Duration.AsDuration(), len(resp.RawOutput))
			})

			// Negative path: a corrupted repository must not pass verify. Only
			// the filesystem backend exposes the repo as editable files; the S3
			// backend keeps blobs inside s3mock. Corruption is reversed via
			// t.Cleanup so the shared stanza stays healthy for later tests.
			if backend == "filesystem" {
				t.Run("VerifyBackups_DetectsCorruptBackup", func(t *testing.T) {
					corruptBackupDataFile(t, setup.TempDir)

					t.Log("Running pgbackrest verify against a corrupted repo...")
					verifyCtx := utils.WithTimeout(t, 30*time.Second)
					_, err := backupClient.VerifyBackups(verifyCtx, &multipoolermanagerdata.VerifyBackupsRequest{})
					require.Equal(t, codes.Internal, status.Code(err), "corruption must fail verification")
					require.Equal(t, "pgbackrest verify found problems in stanza multigres", status.Convert(err).Message())
				})
			}
		})
	}
}

func TestBackup_ValidationErrors(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}

	setup := getSharedTestSetup(t)
	setupPoolerTest(t, setup)

	// Wait for manager to be ready
	waitForManagerReady(t, setup, setup.PrimaryMultipooler)

	// Create backup client connection
	backupClient := createBackupClient(t, setup.PrimaryMultipooler.GrpcPort)

	t.Run("MissingType", func(t *testing.T) {
		req := &multipoolermanagerdata.BackupRequest{
			ForcePrimary: true, // Set to true to test type validation
			Type:         "",   // Missing
		}

		ctx := utils.WithShortDeadline(t)
		resp, err := backupClient.Backup(ctx, req)

		assert.Error(t, err, "Should return error for missing type")
		assert.Nil(t, resp, "Response should be nil on error")
		assert.Contains(t, err.Error(), "type", "Error should mention type")
	})

	t.Run("InvalidType", func(t *testing.T) {
		req := &multipoolermanagerdata.BackupRequest{
			ForcePrimary: true,      // Set to true to test type validation
			Type:         "invalid", // Invalid type
		}

		ctx := utils.WithShortDeadline(t)
		resp, err := backupClient.Backup(ctx, req)

		assert.Error(t, err, "Should return error for invalid type")
		assert.Nil(t, resp, "Response should be nil on error")
		assert.Contains(t, err.Error(), "invalid", "Error should mention invalid type")
	})

	t.Run("BackupFromPrimaryWithoutForcePrimary", func(t *testing.T) {
		req := &multipoolermanagerdata.BackupRequest{
			ForcePrimary: false, // Not forced
			Type:         "full",
		}

		ctx := utils.WithShortDeadline(t)
		resp, err := backupClient.Backup(ctx, req)

		assert.Error(t, err, "Should return error for backup from primary without ForcePrimary")
		assert.Nil(t, resp, "Response should be nil on error")
		assert.Contains(t, err.Error(), "primary", "Error should mention primary database")
	})
}

func TestBackup_FromStandby(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}

	backends := availableBackends
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			setup := getSetupForBackend(t, backend)
			setupPoolerTest(t, setup)

			// Wait for standby manager to be ready
			waitForManagerReady(t, setup, setup.StandbyMultipooler)

			// Create backup client connection to standby
			backupClient := createBackupClient(t, setup.StandbyMultipooler.GrpcPort)

			t.Run("CreateFullBackupFromStandby", func(t *testing.T) {
				t.Log("Creating full backup from standby...")
				backupID := createAndVerifyBackup(t, backupClient, "full", false, 5*time.Minute, nil)
				foundBackup := listAndFindBackup(t, backupClient, backupID, 10)

				t.Logf("Standby backup verified in list: ID=%s, Status=%s, StopLSN=%s",
					foundBackup.BackupId, foundBackup.Status, foundBackup.StopLsn)
			})

			t.Run("CreateIncrementalBackupFromStandby", func(t *testing.T) {
				t.Log("Creating incremental backup from standby...")
				createAndVerifyBackup(t, backupClient, "incremental", false, 5*time.Minute, nil)
			})
		})
	}
}

// TestBackup_MultiadminAPIs tests the Multiadmin backup/restore orchestration layer.
// This also tests the multipooler backup and restore functionality since Multiadmin
// delegates to multipooler for actual backup operations.
func TestBackup_MultiadminAPIs(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}

	backends := availableBackends
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			setup := getSetupForBackend(t, backend)
			setupPoolerTest(t, setup)

			// Wait for managers to be ready
			waitForManagerReady(t, setup, setup.PrimaryMultipooler)
			waitForManagerReady(t, setup, setup.StandbyMultipooler)

			// Create a MultiadminServer for testing
			logger := slog.Default()
			adminServer := adminserver.NewMultiadminServer(setup.TopoServer, logger, grpc.WithTransportCredentials(insecure.NewCredentials()))
			defer adminServer.Stop()

			t.Run("Backup_CreateAndGetStatus", func(t *testing.T) {
				t.Log("Step 1: Creating backup via Multiadmin API...")

				// Create a backup request
				backupReq := &multiadminpb.BackupRequest{
					Database:   "postgres",
					TableGroup: "default",
					Shard:      "0-inf",
					Type:       "full",
				}

				backupResp, err := adminServer.Backup(t.Context(), backupReq)
				require.NoError(t, err, "Backup request should succeed")
				require.NotEmpty(t, backupResp.JobId, "Job ID should be returned")
				t.Logf("Backup job started with ID: %s", backupResp.JobId)

				t.Log("Step 2: Waiting for backup job to complete...")
				status := waitForJobCompletion(t, adminServer, backupResp.JobId, 5*time.Minute)
				require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, status.Status, "Job should be completed")
				require.NotEmpty(t, status.BackupId, "Backup ID should be set on completion")
				t.Logf("Backup completed with backup_id: %s", status.BackupId)

				t.Run("GetBackups_VerifyBackup", func(t *testing.T) {
					t.Log("Step 3: Listing backups via Multiadmin API...")

					getBackupsReq := &multiadminpb.GetBackupsRequest{
						Database:   "postgres",
						TableGroup: "default",
						Shard:      "0-inf",
						Limit:      10,
					}

					getBackupsResp, err := adminServer.GetBackups(t.Context(), getBackupsReq)
					require.NoError(t, err, "GetBackups should succeed")
					require.NotEmpty(t, getBackupsResp.Backups, "Should have at least one backup")

					// Find our backup
					var foundBackup *multiadminpb.BackupInfo
					for _, backup := range getBackupsResp.Backups {
						if backup.BackupId == status.BackupId {
							foundBackup = backup
							break
						}
					}

					require.NotNil(t, foundBackup, "Our backup should be in the list")
					assert.Equal(t, "postgres", foundBackup.Database)
					assert.Equal(t, "default", foundBackup.TableGroup)
					assert.Equal(t, "0-inf", foundBackup.Shard)
					assert.Equal(t, multiadminpb.BackupStatus_BACKUP_STATUS_COMPLETE, foundBackup.Status)
					// Verify the LSN range and server version make it all the way
					// through multiadmin: pgbackrest info JSON (start/stop LSN) and the
					// pg_version annotation captured at backup time are surfaced on the
					// multiadmin BackupInfo.
					assert.NotEmpty(t, foundBackup.StartLsn, "BackupInfo should carry start LSN")
					assert.NotEmpty(t, foundBackup.StopLsn, "BackupInfo should carry stop LSN")
					assert.NotEmpty(t, foundBackup.PgVersion, "BackupInfo should carry pg_version")
					t.Logf("Backup verified in list: %s (start_lsn=%s stop_lsn=%s pg_version=%s)",
						foundBackup.BackupId, foundBackup.StartLsn, foundBackup.StopLsn, foundBackup.PgVersion)
				})
			})

			t.Run("GetBackupJobStatus_SurvivesMultiadminRestart", func(t *testing.T) {
				// This test verifies that GetBackupJobStatus works even after Multiadmin restarts
				// by falling back to querying the Multipooler for backup status via GetBackupByJobId.
				//
				// We simulate a restart by creating a fresh Multiadmin server that has no in-memory
				// job state. The new server should still be able to retrieve job status by querying
				// the Multipooler, which has the backup metadata stored in pgbackrest.

				t.Log("Step 1: Creating backup via Multiadmin API...")

				// Create a backup request
				backupReq := &multiadminpb.BackupRequest{
					Database:   "postgres",
					TableGroup: "default",
					Shard:      "0-inf",
					Type:       "full",
				}

				backupResp, err := adminServer.Backup(t.Context(), backupReq)
				require.NoError(t, err, "Backup request should succeed")
				require.NotEmpty(t, backupResp.JobId, "Job ID should be returned")
				originalJobID := backupResp.JobId
				t.Logf("Backup job started with ID: %s", originalJobID)

				t.Log("Step 2: Waiting for backup job to complete...")
				status := waitForJobCompletion(t, adminServer, originalJobID, 5*time.Minute)
				require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, status.Status, "Job should be completed")
				completedBackupID := status.BackupId
				t.Logf("Backup completed with backup_id: %s", completedBackupID)

				t.Log("Step 3: Verifying job status is available from in-memory tracker...")
				statusFromTracker, err := adminServer.GetBackupJobStatus(t.Context(), &multiadminpb.GetBackupJobStatusRequest{
					JobId: originalJobID,
				})
				require.NoError(t, err, "GetBackupJobStatus should succeed from tracker")
				require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, statusFromTracker.Status)
				t.Logf("Job status from tracker: %s", statusFromTracker.Status)

				t.Log("Step 4: Creating fresh Multiadmin server (simulating restart with no in-memory state)...")
				// Note: We don't stop the original adminServer since the test infrastructure manages it.
				// Instead, we create a new server to demonstrate the fallback works without in-memory state.
				freshAdminServer := adminserver.NewMultiadminServer(setup.TopoServer, logger, grpc.WithTransportCredentials(insecure.NewCredentials()))
				defer freshAdminServer.Stop()

				t.Log("Step 5: Verifying job status is NOT available without shard context...")
				_, err = freshAdminServer.GetBackupJobStatus(t.Context(), &multiadminpb.GetBackupJobStatusRequest{
					JobId: originalJobID,
					// No shard context - should return NotFound since fresh server has no tracker state
				})
				require.Error(t, err, "GetBackupJobStatus without shard context should fail on fresh server")
				t.Logf("Expected error without shard context: %v", err)

				t.Log("Step 6: Verifying job status IS available WITH shard context (fallback to pooler)...")
				statusFromPooler, err := freshAdminServer.GetBackupJobStatus(t.Context(), &multiadminpb.GetBackupJobStatusRequest{
					JobId:      originalJobID,
					Database:   "postgres",
					TableGroup: "default",
					Shard:      "0-inf",
				})
				require.NoError(t, err, "GetBackupJobStatus with shard context should succeed via pooler fallback")
				require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, statusFromPooler.Status,
					"Job status should be COMPLETED")
				require.Equal(t, completedBackupID, statusFromPooler.BackupId,
					"Backup ID should match the original")
				require.Equal(t, multiadminpb.JobType_JOB_TYPE_BACKUP, statusFromPooler.JobType,
					"Job type should be BACKUP")

				t.Logf("✓ Job status retrieved from pooler fallback after Multiadmin restart")
				t.Logf("✓ Job ID: %s", statusFromPooler.JobId)
				t.Logf("✓ Backup ID: %s", statusFromPooler.BackupId)
				t.Logf("✓ Status: %s", statusFromPooler.Status)
			})
		})
	}
}

func sidecarClientConf(poolerDir string) string {
	return filepath.Join(local.NewPgBackRestdPaths(poolerDir).StateDir, "conf", "pgbackrest.conf")
}

// overrideRetentionInConfig rewrites the pgbackrest.conf to use a custom retention-full value.
// It registers a cleanup function to restore the original config when the test completes.
func overrideRetentionInConfig(t *testing.T, poolerDir string, retentionFull string) {
	t.Helper()
	configPath := sidecarClientConf(poolerDir)
	original, err := os.ReadFile(configPath)
	require.NoError(t, err, "Should be able to read pgbackrest.conf at %s", configPath)

	updated := strings.Replace(string(original), "repo1-retention-full=7", "repo1-retention-full="+retentionFull, 1)
	require.NotEqual(t, string(original), updated, "Should have replaced repo1-retention-full=7 in config")
	err = os.WriteFile(configPath, []byte(updated), 0o644)
	require.NoError(t, err, "Should be able to write updated pgbackrest.conf")
	t.Logf("Updated retention-full to %s in %s", retentionFull, configPath)

	t.Cleanup(func() {
		_ = os.WriteFile(configPath, original, 0o644)
	})
}

func TestExpireAuto(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}

	backends := availableBackends
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			setup := getSetupForBackend(t, backend)
			setupPoolerTest(t, setup)

			waitForManagerReady(t, setup, setup.PrimaryMultipooler)
			waitForManagerReady(t, setup, setup.StandbyMultipooler)

			// Override retention in pgbackrest.conf to keep only 1 full backup
			overrideRetentionInConfig(t, setup.PrimaryMultipooler.PoolerDir, "1")
			overrideRetentionInConfig(t, setup.StandbyMultipooler.PoolerDir, "1")

			logger := slog.Default()
			adminServer := adminserver.NewMultiadminServer(setup.TopoServer, logger, grpc.WithTransportCredentials(insecure.NewCredentials()))
			defer adminServer.Stop()

			backupReq := &multiadminpb.BackupRequest{
				Database:   "postgres",
				TableGroup: "default",
				Shard:      "0-inf",
				Type:       "full",
			}
			getBackupsReq := &multiadminpb.GetBackupsRequest{
				Database:   "postgres",
				TableGroup: "default",
				Shard:      "0-inf",
				Limit:      100,
			}

			t.Log("Step 1: Creating first full backup...")
			backupResp1, err := adminServer.Backup(t.Context(), backupReq)
			require.NoError(t, err)
			status1 := waitForJobCompletion(t, adminServer, backupResp1.JobId, 5*time.Minute)
			require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, status1.Status)
			backupID1 := status1.BackupId
			t.Logf("First backup completed: %s", backupID1)

			t.Log("Step 2: Verifying first backup exists...")
			getResp, err := adminServer.GetBackups(t.Context(), getBackupsReq)
			require.NoError(t, err)
			require.Len(t, getResp.Backups, 1, "Should have exactly one backup")

			t.Log("Step 3: Creating second full backup (should auto-expire first)...")
			backupResp2, err := adminServer.Backup(t.Context(), backupReq)
			require.NoError(t, err)
			status2 := waitForJobCompletion(t, adminServer, backupResp2.JobId, 5*time.Minute)
			require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, status2.Status)
			backupID2 := status2.BackupId
			t.Logf("Second backup completed: %s", backupID2)

			t.Log("Step 4: Verifying expire-auto removed first backup...")
			getResp, err = adminServer.GetBackups(t.Context(), getBackupsReq)
			require.NoError(t, err)
			var foundIDs []string
			for _, b := range getResp.Backups {
				foundIDs = append(foundIDs, b.BackupId)
			}
			assert.NotContains(t, foundIDs, backupID1, "First backup should have been auto-expired")
			assert.Contains(t, foundIDs, backupID2, "Second backup should still exist")
			t.Logf("After auto-expiration, remaining backups: %v", foundIDs)
		})
	}
}

func TestExpireBackups(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}

	backends := availableBackends
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			setup := getSetupForBackend(t, backend)
			setupPoolerTest(t, setup)

			// Wait for managers to be ready
			waitForManagerReady(t, setup, setup.PrimaryMultipooler)
			waitForManagerReady(t, setup, setup.StandbyMultipooler)

			// Create a MultiadminServer for testing
			logger := slog.Default()
			adminServer := adminserver.NewMultiadminServer(setup.TopoServer, logger, grpc.WithTransportCredentials(insecure.NewCredentials()))
			defer adminServer.Stop()

			backupReq := &multiadminpb.BackupRequest{
				Database:   "postgres",
				TableGroup: "default",
				Shard:      "0-inf",
				Type:       "full",
			}
			getBackupsReq := &multiadminpb.GetBackupsRequest{
				Database:   "postgres",
				TableGroup: "default",
				Shard:      "0-inf",
				Limit:      100,
			}

			t.Log("Step 1: Creating first full backup...")
			backupResp1, err := adminServer.Backup(t.Context(), backupReq)
			require.NoError(t, err, "First backup request should succeed")
			status1 := waitForJobCompletion(t, adminServer, backupResp1.JobId, 5*time.Minute)
			require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, status1.Status)
			backupID1 := status1.BackupId
			t.Logf("First backup completed: %s", backupID1)

			t.Log("Step 2: Creating second full backup...")
			backupResp2, err := adminServer.Backup(t.Context(), backupReq)
			require.NoError(t, err, "Second backup request should succeed")
			status2 := waitForJobCompletion(t, adminServer, backupResp2.JobId, 5*time.Minute)
			require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, status2.Status)
			backupID2 := status2.BackupId
			t.Logf("Second backup completed: %s", backupID2)

			t.Log("Step 3: Verifying both backups exist...")
			getResp, err := adminServer.GetBackups(t.Context(), getBackupsReq)
			require.NoError(t, err)
			var foundIDs []string
			for _, b := range getResp.Backups {
				foundIDs = append(foundIDs, b.BackupId)
			}
			assert.Contains(t, foundIDs, backupID1, "First backup should exist before expire")
			assert.Contains(t, foundIDs, backupID2, "Second backup should exist before expire")
			t.Logf("Both backups present: %v", foundIDs)

			t.Log("Step 4: Expiring with count-based retention of 1...")
			expireResp, err := adminServer.ExpireBackups(t.Context(), &multiadminpb.ExpireBackupsRequest{
				Database:   "postgres",
				TableGroup: "default",
				Shard:      "0-inf",
				Overrides: map[string]string{
					"repo1_retention_full":      "1",
					"repo1_retention_full_type": "count",
				},
			})
			require.NoError(t, err, "ExpireBackups should succeed")
			t.Logf("Expired backup IDs: %v", expireResp.ExpiredBackupIds)

			t.Log("Step 5: Verifying first backup was expired...")
			getResp, err = adminServer.GetBackups(t.Context(), getBackupsReq)
			require.NoError(t, err)
			foundIDs = nil
			for _, b := range getResp.Backups {
				foundIDs = append(foundIDs, b.BackupId)
			}
			assert.NotContains(t, foundIDs, backupID1, "First backup should have been expired")
			assert.Contains(t, foundIDs, backupID2, "Second backup should still exist")
			assert.Contains(t, expireResp.ExpiredBackupIds, backupID1, "Expired IDs should contain first backup")
			assert.NotContains(t, expireResp.ExpiredBackupIds, backupID2, "Expired IDs should not contain second backup")
			t.Logf("After expiration, remaining backups: %v", foundIDs)
		})
	}
}

func TestExpireBackups_Differential(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}

	// Tests that after expiring with retention_full=1, only the latest
	// full backup and its differential survive. Older fulls and any
	// differentials (whether auto-expired by pgbackrest or explicitly
	// expired) are gone.

	backends := availableBackends
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			setup := getSetupForBackend(t, backend)
			setupPoolerTest(t, setup)

			waitForManagerReady(t, setup, setup.PrimaryMultipooler)
			waitForManagerReady(t, setup, setup.StandbyMultipooler)

			logger := slog.Default()
			adminServer := adminserver.NewMultiadminServer(setup.TopoServer, logger, grpc.WithTransportCredentials(insecure.NewCredentials()))
			defer adminServer.Stop()

			backupReq := func(backupType string) *multiadminpb.BackupRequest {
				return &multiadminpb.BackupRequest{
					Database:   "postgres",
					TableGroup: "default",
					Shard:      "0-inf",
					Type:       backupType,
				}
			}
			getBackupsReq := &multiadminpb.GetBackupsRequest{
				Database:   "postgres",
				TableGroup: "default",
				Shard:      "0-inf",
				Limit:      100,
			}

			t.Log("Step 1: Creating full1...")
			full1Resp, err := adminServer.Backup(t.Context(), backupReq("full"))
			require.NoError(t, err)
			full1Status := waitForJobCompletion(t, adminServer, full1Resp.JobId, 5*time.Minute)
			require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, full1Status.Status)
			t.Logf("full1: %s", full1Status.BackupId)

			t.Log("Step 2: Creating diff1 on full1...")
			diff1Resp, err := adminServer.Backup(t.Context(), backupReq("differential"))
			require.NoError(t, err)
			diff1Status := waitForJobCompletion(t, adminServer, diff1Resp.JobId, 5*time.Minute)
			require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, diff1Status.Status)
			t.Logf("diff1: %s", diff1Status.BackupId)

			t.Log("Step 3: Creating full2...")
			full2Resp, err := adminServer.Backup(t.Context(), backupReq("full"))
			require.NoError(t, err)
			full2Status := waitForJobCompletion(t, adminServer, full2Resp.JobId, 5*time.Minute)
			require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, full2Status.Status)
			full2ID := full2Status.BackupId
			t.Logf("full2: %s", full2ID)

			t.Log("Step 4: Creating diff2 on full2...")
			diff2Resp, err := adminServer.Backup(t.Context(), backupReq("differential"))
			require.NoError(t, err)
			diff2Status := waitForJobCompletion(t, adminServer, diff2Resp.JobId, 5*time.Minute)
			require.Equal(t, multiadminpb.JobStatus_JOB_STATUS_COMPLETED, diff2Status.Status)
			diff2ID := diff2Status.BackupId
			t.Logf("diff2: %s", diff2ID)

			t.Log("Step 5: Listing backups before explicit expire...")
			getResp, err := adminServer.GetBackups(t.Context(), getBackupsReq)
			require.NoError(t, err)
			var beforeIDs []string
			for _, b := range getResp.Backups {
				beforeIDs = append(beforeIDs, b.BackupId)
			}
			require.Contains(t, beforeIDs, full2ID, "full2 should exist")
			require.Contains(t, beforeIDs, diff2ID, "diff2 should exist")
			t.Logf("Backups before expire: %v", beforeIDs)

			t.Log("Step 6: Expiring with retention_full=1...")
			expireResp, err := adminServer.ExpireBackups(t.Context(), &multiadminpb.ExpireBackupsRequest{
				Database:   "postgres",
				TableGroup: "default",
				Shard:      "0-inf",
				Overrides: map[string]string{
					"repo1_retention_full":      "1",
					"repo1_retention_full_type": "count",
				},
			})
			require.NoError(t, err, "ExpireBackups should succeed")
			t.Logf("Expired backup IDs: %v", expireResp.ExpiredBackupIds)

			t.Log("Step 7: Verifying only full2 + diff2 remain...")
			getResp, err = adminServer.GetBackups(t.Context(), getBackupsReq)
			require.NoError(t, err)
			var afterIDs []string
			for _, b := range getResp.Backups {
				afterIDs = append(afterIDs, b.BackupId)
			}
			assert.ElementsMatch(t, []string{full2ID, diff2ID}, afterIDs,
				"Only full2 and diff2 should remain after expire")
			if assert.Len(t, afterIDs, 2) {
				assert.Equal(t, diff2ID, afterIDs[0], "GetBackups should return the newer diff2 before full2")
				assert.Equal(t, full2ID, afterIDs[1], "the older full2 should come last")
			}
			assert.NotContains(t, expireResp.ExpiredBackupIds, full2ID, "full2 should not be expired")
			assert.NotContains(t, expireResp.ExpiredBackupIds, diff2ID, "diff2 should not be expired")
			t.Logf("After expiration, remaining: %v, expired: %v", afterIDs, expireResp.ExpiredBackupIds)
		})
	}
}

// leaderTerm returns the coordinator term of cs's decided rule if cs names
// itself as leader, else 0. Mirrors the semantics of the now-removed
// commonconsensus.LeaderTerm.
func leaderTerm(cs *clustermetadatapb.ConsensusStatus) int64 {
	if commonconsensus.SelfConsensusRole(cs) != commonconsensus.ConsensusRoleLeader {
		return 0
	}
	return commonconsensus.PossiblyUndecidedRule(cs.GetCurrentPosition().GetPosition()).GetRuleNumber().GetCoordinatorTerm()
}

// TestBackup_Encrypted asserts the observable properties of client-side backup
// encryption on the shared (encrypted) setup: cipher settings in each pooler's
// sidecar conf (0600) and key file, the seeded row with the key's fingerprint, and
// repo files that are unreadable as plaintext. Broad encrypted
// backup/restore/expire coverage comes from every other test in this file
// running against the same encrypted setup; TestBackup_Unencrypted is the mirror
// for the unencrypted path.
func TestBackup_Encrypted(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}

	// The shared setups are encrypted, so reuse one rather than spinning a
	// dedicated cluster.
	setup := getSetupForBackend(t, "filesystem")
	require.NotEmpty(t, setup.BackupCipherKey, "encrypted setup must mint a cipher key")

	waitForManagerReady(t, setup, setup.PrimaryMultipooler)
	waitForManagerReady(t, setup, setup.StandbyMultipooler)

	t.Run("ConfCarriesCipher", func(t *testing.T) {
		for _, pgctld := range []*ProcessInstance{setup.PrimaryPgctld, setup.StandbyPgctld} {
			confPath := sidecarClientConf(pgctld.PoolerDir)
			content, err := os.ReadFile(confPath)
			require.NoError(t, err, "pgbackrest.conf should exist at %s", confPath)
			assert.Contains(t, string(content), "repo1-cipher-type="+backup.CipherType)
			require.False(t, strings.Contains(string(content), "repo1-cipher-pass="), "sidecar config must not carry the key")
			keys, err := backup.LoadCipherKeys(pgctld.PgBackRestCipherFile)
			require.NoError(t, err)
			require.True(t, keys[backup.InitialRepoGeneration] == setup.BackupCipherKey, "sidecar key file must carry the expected key")
			keyInfo, err := os.Stat(pgctld.PgBackRestCipherFile)
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0o600), keyInfo.Mode().Perm())

			info, err := os.Stat(confPath)
			require.NoError(t, err)
			assert.Equal(t, os.FileMode(0o600), info.Mode().Perm(),
				"sidecar configuration must be private")
		}
	})

	t.Run("RepoFilesAreEncrypted", func(t *testing.T) {
		// A plaintext backup.info is an INI file starting with readable
		// section headers; an encrypted one is ciphertext.
		infoPath := filepath.Join(setup.TempDir, "backup-repo", "backup", "multigres", "backup.info")
		content, err := os.ReadFile(infoPath)
		require.NoError(t, err, "backup.info should exist in the repo")
		assert.NotContains(t, string(content), "[backrest]",
			"backup.info must not be readable plaintext in an encrypted repo")
	})

	t.Run("SeededRepoMetadata", func(t *testing.T) {
		db := connectToPostgresViaSocket(t,
			getPostgresSocketPath(setup.PrimaryPgctld.PoolerDir),
			setup.PrimaryPgctld.PgPort)
		defer db.Close()

		var generation, repoNumber int64
		var fingerprint, state string
		var encrypted, authoritative bool
		err := db.QueryRow(`SELECT generation, repo_number, encrypted, key_fingerprint, state, authoritative
			FROM multigres.pgbackrest_repos`).Scan(&generation, &repoNumber, &encrypted, &fingerprint, &state, &authoritative)
		require.NoError(t, err, "pgbackrest_repos should have the seeded row")
		assert.Equal(t, int64(1), generation)
		assert.Equal(t, int64(1), repoNumber)
		assert.True(t, encrypted)
		assert.Equal(t, backup.CipherKeyFingerprint(setup.BackupCipherKey), fingerprint,
			"seeded fingerprint must match the mounted key")
		assert.Equal(t, "active", state)
		assert.True(t, authoritative)
	})
}

// TestBackup_Unencrypted covers the unencrypted repo path. The shared setups are
// encrypted, so it spins its own 2-node cluster without a cipher key and asserts
// the mirror of TestBackup_Encrypted: no cipher in the conf, plaintext repo
// files, an unencrypted seeded pgbackrest_repos row, and a working backup.
func TestBackup_Unencrypted(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}

	// Own (non-shared) cluster: the shared setups are encrypted, so this
	// provisions a dedicated unencrypted cluster.
	shardSetup := shardsetup.New(t, shardsetup.WithMultipoolerCount(2))
	t.Cleanup(func() { shardSetup.Cleanup(t.Failed()) })
	setup := newMultipoolerTestSetup(shardSetup)
	require.Empty(t, setup.BackupCipherKey, "unencrypted setup must not mint a cipher key")

	waitForManagerReady(t, setup, setup.PrimaryMultipooler)
	waitForManagerReady(t, setup, setup.StandbyMultipooler)

	t.Run("ConfHasNoCipher", func(t *testing.T) {
		for _, pgctld := range []*ProcessInstance{setup.PrimaryPgctld, setup.StandbyPgctld} {
			confPath := sidecarClientConf(pgctld.PoolerDir)
			content, err := os.ReadFile(confPath)
			require.NoError(t, err, "pgbackrest.conf should exist at %s", confPath)
			assert.NotContains(t, string(content), "cipher-type",
				"unencrypted repo conf must not carry a cipher type")
			assert.NotContains(t, string(content), "cipher-pass",
				"unencrypted repo conf must not carry a cipher pass")
		}
	})

	t.Run("RepoFilesArePlaintext", func(t *testing.T) {
		// An unencrypted backup.info is a readable INI file with section headers.
		infoPath := filepath.Join(setup.TempDir, "backup-repo", "backup", "multigres", "backup.info")
		content, err := os.ReadFile(infoPath)
		require.NoError(t, err, "backup.info should exist in the repo")
		assert.Contains(t, string(content), "[backrest]",
			"backup.info should be readable plaintext in an unencrypted repo")
	})

	t.Run("SeededRepoMetadata", func(t *testing.T) {
		db := connectToPostgresViaSocket(t,
			getPostgresSocketPath(setup.PrimaryPgctld.PoolerDir),
			setup.PrimaryPgctld.PgPort)
		defer db.Close()

		var generation, repoNumber int64
		var fingerprint, state string
		var encrypted, authoritative bool
		err := db.QueryRow(`SELECT generation, repo_number, encrypted, key_fingerprint, state, authoritative
			FROM multigres.pgbackrest_repos`).Scan(&generation, &repoNumber, &encrypted, &fingerprint, &state, &authoritative)
		require.NoError(t, err, "pgbackrest_repos should have the seeded row")
		assert.Equal(t, int64(1), generation)
		assert.Equal(t, int64(1), repoNumber)
		assert.False(t, encrypted)
		assert.Empty(t, fingerprint, "unencrypted repo must not record a key fingerprint")
		assert.Equal(t, "active", state)
		assert.True(t, authoritative)
	})

	t.Run("OnDemandBackup", func(t *testing.T) {
		backupClient := createBackupClient(t, setup.PrimaryMultipooler.GrpcPort)
		backupID := createAndVerifyBackup(t, backupClient, "full", true, 5*time.Minute, nil)
		foundBackup := listAndFindBackup(t, backupClient, backupID, 10)
		assertBackupComplete(t, foundBackup, backupID)
	})
}
