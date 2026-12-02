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

package backupfaults

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	metadata "github.com/multigres/multigres/go/pb/clustermetadata"
	managerpb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
	"github.com/multigres/multigres/go/provisioner/local"
	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/s3mock"
	"github.com/multigres/multigres/go/test/utils"
)

func TestRestoreRestartFencesActiveWriterWhenAbortDenied(t *testing.T) {
	for _, mode := range []string{"abort-only", "control-recovers", "control-stays-offline"} {
		t.Run(mode, func(t *testing.T) { testRestoreRestart(t, mode, nil) })
	}
}

type restoreCrashTest struct {
	configure func(*clustersetup.ProcessInstance)
	whileHeld func(t *testing.T, pg *clustersetup.ProcessInstance, probe string)
}

func testRestoreRestart(t *testing.T, mode string, crash *restoreCrashTest) {
	if testing.Short() || utils.ShouldSkipRealPostgres() {
		t.Skip("requires real PostgreSQL")
	}
	const bucket = "multigres"
	s3, err := s3mock.NewServer(0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s3.Stop()) })
	require.NoError(t, s3.CreateBucket(bucket))
	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	t.Setenv("AWS_SESSION_TOKEN", "")
	front, arm, hit, release := holdBackupData(t, s3.Endpoint())
	setup, cleanup := shardsetup.NewIsolated(t, shardsetup.WithMultipoolerCount(1), shardsetup.WithS3Backup(bucket, "us-east-1", front), shardsetup.WithDeferredMultipoolerStart())
	defer cleanup()
	defer release()
	src := setup.GetMultipoolerInstance("pooler-1")
	require.NoError(t, src.Multipooler.Start(t.Context(), t))
	backups := createBackupClient(t, src.Multipooler.GrpcPort)
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		resp, err := backups.GetBackups(ctx, &managerpb.GetBackupsRequest{Limit: 1})
		return err == nil && len(resp.Backups) == 1 && resp.Backups[0].Status == managerpb.BackupMetadata_COMPLETE
	}, 2*time.Minute, time.Second, "source must have a complete backup")

	// The source also reads data objects while verifying its first backup and
	// restoring itself. Finish those reads before arming the target fault.
	sourcePG, err := clustersetup.NewPgctldClient(src.Pgctld.GrpcPort)
	require.NoError(t, err)
	defer sourcePG.Close()
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		stat, err := sourcePG.Status(ctx, &pgctldpb.StatusRequest{})
		log, logErr := os.ReadFile(src.Multipooler.LogFile)
		return err == nil && stat.GetPid() != 0 && logErr == nil &&
			strings.Contains(string(log), `"event_type":"restore.attempt","outcome":"success"`)
	}, time.Minute, time.Second, "source must finish restoring itself")

	var wantedSegment string
	if crash != nil {
		db := connectToPostgresViaSocket(t, filepath.Join(src.Pgctld.PoolerDir, "pg_sockets"), src.Pgctld.PgPort)
		defer db.Close()
		// Deferred bootstrap leaves this isolated, single source in recovery.
		// Promote it explicitly before producing the WAL this test must replay.
		var promoted bool
		require.NoError(t, db.QueryRowContext(t.Context(), "SELECT pg_promote(true, 30)").Scan(&promoted))
		require.True(t, promoted)
		_, err := db.ExecContext(t.Context(), "CREATE TABLE async_archive_test (phase text NOT NULL)")
		require.NoError(t, err)
		wantedSegment = writeAndSwitchWAL(t, db, "after-bootstrap")
		waitForSegmentArchived(t, s3, filepath.Join(src.Pgctld.PoolerDir, "pg_data", "pg_wal", "archive_status"), wantedSegment)
	}

	target := setup.CreateMultipoolerInstance(t, "pooler-2", utils.GetFreePort(t), utils.GetFreePort(t), utils.GetFreePort(t))
	if crash != nil {
		crash.configure(target.Pgctld)
	}
	require.NoError(t, target.Pgctld.Start(t.Context(), t))
	dir := target.Pgctld.PoolerDir
	fault := newRestoreControlFault(t, local.NewPgBackRestdPaths(dir).ControlSocket)
	target.Multipooler.ExtraArgs = append(target.Multipooler.ExtraArgs, "--pgbackrest-control-socket", fault.socket)
	arm()
	require.NoError(t, target.Multipooler.Start(t.Context(), t))
	select {
	case <-hit:
	case <-time.After(time.Minute):
		t.Fatal("real restore did not reach the S3 data gate")
	}
	marker := filepath.Join(dir, constants.RestoreSentinelFile)
	ticket, err := os.ReadFile(marker)
	require.NoError(t, err)
	id := strings.TrimSpace(string(ticket))
	require.NotEmpty(t, id)
	require.Equal(t, id, fault.runningRestore(t))
	pgdata := filepath.Join(dir, "pg_data")
	entries, err := os.ReadDir(pgdata)
	require.NoError(t, err)
	require.NotEmpty(t, entries, "restore must have started populating PGDATA before the S3 hold")
	probe := filepath.Join(pgdata, "w3-discard-probe")
	require.NoError(t, os.WriteFile(probe, []byte(id), 0o600))

	if crash != nil {
		crash.whileHeld(t, target.Pgctld, probe)
		require.FileExists(t, marker)
		require.NoFileExists(t, filepath.Join(pgdata, constants.PostmasterPIDFile))
		release()
		require.NoError(t, target.Pgctld.StartPgBackRestd(t.Context()))
		shardsetup.WaitForEvent(t, target.Multipooler.LogFile, "restore.attempt", "success", 2*time.Minute)
		db := connectToPostgresViaSocket(t, filepath.Join(dir, "pg_sockets"), target.Pgctld.PgPort)
		defer db.Close()
		require.Eventually(t, func() bool {
			var phase string
			return db.QueryRowContext(t.Context(), "SELECT phase FROM async_archive_test").Scan(&phase) == nil && phase == "after-bootstrap"
		}, time.Minute, time.Second, "replacement must replay the row archived after the base backup")
		require.NoFileExists(t, marker)
		require.NoFileExists(t, probe)
		setup.StopPostgres(t, src.Name, "fast")
		var promoted bool
		require.NoError(t, db.QueryRowContext(t.Context(), "SELECT pg_promote(true, 30)").Scan(&promoted))
		require.True(t, promoted)
		after := writeAndSwitchWAL(t, db, "archived-by-replacement")
		require.NotEqual(t, wantedSegment, after)
		waitForSegmentArchived(t, s3, filepath.Join(pgdata, "pg_wal", "archive_status"), after)
		t.Logf("Replacement restored the archived row and pushed new segment %s", after)
		return
	}

	fault.deny.Store(true)
	fault.denyAll.Store(mode != "abort-only")
	const quarantineAfter = 15 * time.Second
	const attemptFloor = 4
	if mode != "abort-only" {
		target.Multipooler.ExtraArgs = append(target.Multipooler.ExtraArgs,
			"--postgres-unrecoverable-timeout="+quarantineAfter.String(),
			"--postgres-unrecoverable-min-attempts="+strconv.Itoa(attemptFloor))
	}
	old := target.Multipooler.Process
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, stopped := old.Kill(ctx)
	require.True(t, stopped, "old manager must exit before starting its replacement")
	require.Equal(t, id, fault.runningRestore(t), "only the manager was killed")
	require.NoError(t, target.Multipooler.Start(t.Context(), t))
	require.NotEqual(t, old.Process.Pid, target.Multipooler.Process.Process.Pid)
	var firstDenied time.Time
	for range 2 {
		select {
		case denied := <-fault.denied:
			require.Equal(t, id, denied.id)
			if firstDenied.IsZero() {
				firstDenied = denied.at
			}
		case <-time.After(30 * time.Second):
			t.Fatal("restarted manager did not attempt exact-ID Abort while restore was active")
		}
	}
	require.Equal(t, id, fault.runningRestore(t))
	unchanged, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, ticket, unchanged)
	retained, err := os.ReadFile(probe)
	require.NoError(t, err, "PGDATA must not be discarded")
	require.Equal(t, id, string(retained))
	require.NoFileExists(t, filepath.Join(pgdata, constants.PostmasterPIDFile))
	pg, err := clustersetup.NewPgctldClient(target.Pgctld.GrpcPort)
	require.NoError(t, err)
	defer pg.Close()
	checkCtx, checkCancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer checkCancel()
	_, err = pg.Start(checkCtx, &pgctldpb.StartRequest{})
	require.ErrorContains(t, err, "restore sentinel")
	_, err = pg.Restart(checkCtx, &pgctldpb.RestartRequest{})
	require.ErrorContains(t, err, "restore sentinel")
	manager := createBackupClient(t, target.Multipooler.GrpcPort)
	status, err := manager.Status(checkCtx, &managerpb.StatusRequest{})
	require.NoError(t, err)
	require.False(t, status.GetStatus().GetIsInitialized())

	topoID := setup.GetMultipoolerID("pooler-2")
	if mode != "abort-only" {
		record, err := setup.TopoServer.GetMultipooler(checkCtx, topoID)
		require.NoError(t, err)
		require.NotContains(t, record.GetPortMap(), "pgbackrest")
		require.NotEqual(t, metadata.PoolerLifecycleStatus_LIFECYCLE_QUARANTINED, record.GetLifecycleStatus().GetStatus())
	}
	if mode == "control-stays-offline" {
		var reason string
		var quarantinedAt time.Time
		require.Eventually(t, func() bool {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			record, err := setup.TopoServer.GetMultipooler(ctx, topoID)
			if err != nil || record.GetLifecycleStatus().GetStatus() != metadata.PoolerLifecycleStatus_LIFECYCLE_QUARANTINED {
				return false
			}
			life := record.GetLifecycleStatus()
			quarantinedAt = life.GetUpdated().AsTime()
			reason = life.GetReason()
			return true
		}, 45*time.Second, 100*time.Millisecond)
		require.GreaterOrEqual(t, quarantinedAt.Sub(firstDenied), quarantineAfter)
		var elapsed string
		var attempts int
		_, err := fmt.Sscanf(reason, "postgres failed to recover for %s across %d attempts", &elapsed, &attempts)
		require.NoError(t, err)
		require.GreaterOrEqual(t, attempts, attemptFloor)
		require.Contains(t, reason, "restore settlement unconfirmed")
		stat, err := pg.Status(t.Context(), &pgctldpb.StatusRequest{})
		require.NoError(t, err)
		require.Zero(t, stat.GetPid())
		unchanged, err := os.ReadFile(marker)
		require.NoError(t, err)
		require.Equal(t, ticket, unchanged)
		retained, err := os.ReadFile(probe)
		require.NoError(t, err)
		require.Equal(t, id, string(retained))
		return
	}

	fault.deny.Store(false)
	fault.denyAll.Store(false)
	select {
	case settled := <-fault.settled:
		require.Equal(t, id, settled, "the original ticket must settle before retry")
	case <-time.After(15 * time.Second):
		t.Fatal("restarted manager did not settle the marked restore")
	}
	// Wait for a positively settled abort before dropping the object gate.
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		stat, err := pg.Status(ctx, &pgctldpb.StatusRequest{})
		_, fileErr := os.Stat(probe)
		return err == nil && stat.GetPid() == 0 && os.IsNotExist(fileErr)
	}, 30*time.Second, 100*time.Millisecond, "after Abort, the replacement backup must authorize discarding partial PGDATA")
	release()
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		stat, err := pg.Status(ctx, &pgctldpb.StatusRequest{})
		_, fileErr := os.Stat(marker)
		return err == nil && stat.GetPid() != 0 && os.IsNotExist(fileErr)
	}, time.Minute, time.Second, "retry must restore and start PostgreSQL after retiring its marker")
	if mode == "control-recovers" {
		port := int32(target.Pgctld.PgBackRestPort)
		require.NotEqual(t, int32(8432), port, "fixture must discriminate the observed value from the default")
		require.Eventually(t, func() bool {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			record, err := setup.TopoServer.GetMultipooler(ctx, topoID)
			return err == nil && record.GetPortMap()["pgbackrest"] == port &&
				record.GetLifecycleStatus().GetStatus() != metadata.PoolerLifecycleStatus_LIFECYCLE_QUARANTINED
		}, 10*time.Second, 100*time.Millisecond)
	}
}

func TestRetainedPostgresRestartsWithInvalidS3Endpoint(t *testing.T) {
	if testing.Short() || utils.ShouldSkipRealPostgres() {
		t.Skip("requires real PostgreSQL")
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	setup, cleanup := shardsetup.NewIsolated(t)
	defer cleanup()
	inst := setup.GetPrimary(t)
	db := connectToPostgresViaSocket(t, constants.PostgresSocketDir(inst.Pgctld.PoolerDir), inst.Pgctld.PgPort)
	_, err := db.ExecContext(t.Context(), "CREATE TABLE retained_restart AS SELECT 42 AS id")
	require.NoError(t, db.Close())
	require.NoError(t, err)
	setup.StopPostgres(t, inst.Name, "fast")
	inst.Multipooler.TerminateGracefully(t.Logf, 5*time.Second)
	inst.Pgctld.BackupLocation = utils.S3BackupLocation("retained-test", "us-east-1", utils.WithS3Endpoint("http://127.0.0.1:1"))
	require.NoError(t, setup.TopoServer.UpdateDatabaseFields(t.Context(), "postgres", func(db *metadata.Database) error { db.BackupLocation = inst.Pgctld.BackupLocation; return nil }))
	require.NoError(t, inst.Pgctld.RestartPgBackRestd(t.Context()))
	require.NoError(t, inst.Multipooler.Start(t.Context(), t))
	db = connectToPostgresViaSocket(t, constants.PostgresSocketDir(inst.Pgctld.PoolerDir), inst.Pgctld.PgPort)
	defer db.Close()
	require.NoError(t, db.QueryRowContext(utils.WithShortDeadline(t), "SELECT id FROM retained_restart WHERE id = 42").Scan(new(int)))
	_, err = createBackupClient(t, inst.Multipooler.GrpcPort).Backup(utils.WithTimeout(t, 30*time.Second), &managerpb.BackupRequest{Type: "full", ForcePrimary: true})
	require.ErrorContains(t, err, "S3 endpoint must be a host[:port] or HTTPS URL")
}
