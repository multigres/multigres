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

package pgbackrestsidecar

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/pb/pgbackrestdservice"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
)

// TestSidecar_SidecarDownNoWALLost stops the sidecar while WAL is produced.
// Archiving must fail (postgres keeps the segment .ready and retries), and once
// the sidecar is back every segment up to the current LSN is in the repository.
//
// It fails if archive_command ever reports success without the segment being in
// the repository (a push that returns early, or a fallback that drops the
// segment): postgres would recycle the WAL and the segment would be missing
// from the repository below.
func TestSidecar_SidecarDownNoWALLost(t *testing.T) {
	c := newSidecarCluster(t, 2)
	primary := c.setup.GetPrimary(t)
	db := openSocketDB(t, primary)

	waitArchived(t, c, primary, writeAndSwitch(t, db, "before"), 2*time.Minute)

	var failedBefore int64
	require.NoError(t, db.QueryRow("SELECT failed_count FROM pg_stat_archiver").Scan(&failedBefore))

	primary.PgBackRestd.Terminate(t.Logf, 10*time.Second)
	require.False(t, primary.PgBackRestd.IsRunning(), "the sidecar should be stopped")

	var down []string
	for range 3 {
		down = append(down, writeAndSwitch(t, db, "while-down"))
	}
	require.Eventually(t, func() bool {
		var failed int64
		return db.QueryRow("SELECT failed_count FROM pg_stat_archiver").Scan(&failed) == nil && failed > failedBefore
	}, 3*time.Minute, time.Second, "archive_command should fail while the sidecar is down")
	archiveStatus := filepath.Join(primary.Pgctld.PoolerDir, "pg_data", "pg_wal", "archive_status")
	for _, seg := range down {
		require.FileExists(t, filepath.Join(archiveStatus, seg+".ready"), "%s must stay queued", seg)
		require.False(t, repoSegments(c.s3)[seg], "%s cannot be in the repository: nothing could push it", seg)
	}

	restartAt := time.Now()
	require.NoError(t, primary.PgBackRestd.Start(c.setup.Context(), t))
	status := sidecarStatus(t, primary)
	wantIdentity := backup.SidecarWALIdentity(status.GetRepositoryScope(), status.GetLocationFingerprint(), status.GetInstanceId())
	require.Eventually(t, func() bool {
		got, e := os.ReadFile(filepath.Join(primary.Pgctld.PoolerDir, backup.WALIdentityFile))
		return e == nil && strings.HasPrefix(string(got), wantIdentity+"\n")
	}, 4*time.Second, 50*time.Millisecond, "socket event should republish identity before the ten-second periodic sync")
	t.Logf("reconciled restarted WAL identity in %s", time.Since(restartAt))
	for _, seg := range down {
		waitArchived(t, c, primary, seg, 3*time.Minute)
	}
	last := writeAndSwitch(t, db, "after")
	waitArchived(t, c, primary, last, 2*time.Minute)

	// Everything postgres still holds below the current segment is in the repository.
	rows, err := db.Query(`SELECT name FROM pg_ls_waldir()
		WHERE name ~ '^[0-9A-F]{24}$' AND name < pg_walfile_name(pg_current_wal_lsn()) ORDER BY name`)
	require.NoError(t, err)
	defer rows.Close()
	inRepo := repoSegments(c.s3)
	n := 0
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		n++
		assert.True(t, inRepo[name], "segment %s is missing from the repository", name)
	}
	require.NoError(t, rows.Err())
	require.Positive(t, n)
	ready, err := filepath.Glob(filepath.Join(archiveStatus, "*.ready"))
	require.NoError(t, err)
	assert.Empty(t, ready, "no segment should still be queued")
}

// TestSidecar_OlderConfigureRejected sends a Configure whose revision is below
// the one the sidecar holds. It is refused, reports the held revision, and
// changes nothing, including across a sidecar restart.
//
// It fails if the revision check is dropped or compared the wrong way: the
// older list would be accepted and Status would move backwards.
func TestSidecar_OlderConfigureRejected(t *testing.T) {
	c := newSidecarCluster(t, 2)
	inst := c.setup.GetPrimary(t)

	before := sidecarStatus(t, inst)
	require.True(t, before.Configured, "multipooler configures the sidecar at startup")
	require.NotEmpty(t, before.Repos)

	// A different repo number, so an accepted request would be visible in Status.
	older := &pgbackrestdservice.ConfigureRequest{
		Revision:            before.Revision - 1,
		Repos:               []*pgbackrestdservice.RepoGeneration{{Generation: before.Repos[0].Generation + 7, RepoNumber: before.Repos[0].RepoNumber}},
		LocationFingerprint: before.LocationFingerprint,
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	resp, err := controlClient(inst).Configure(ctx, connect.NewRequest(older))
	require.NoError(t, err)
	assert.False(t, resp.Msg.Accepted, "an older revision must be refused")
	assert.Equal(t, before.Revision, resp.Msg.HeldRevision)

	after := sidecarStatus(t, inst)
	assert.Equal(t, before.Revision, after.Revision)
	assert.Equal(t, before.Repos, after.Repos)

	inst.PgBackRestd.Terminate(t.Logf, 10*time.Second)
	require.NoError(t, inst.PgBackRestd.Start(c.setup.Context(), t))
	restarted := sidecarStatus(t, inst)
	assert.GreaterOrEqual(t, restarted.Revision, before.Revision, "a restart must not move the sidecar backwards")
	if restarted.Configured {
		assert.Equal(t, before.Repos, restarted.Repos)
	}
}

// legacyArchiveCommand and legacyRestoreCommand are what a pod that runs
// pgBackRest inside postgres's container leaves in postgresql.auto.conf, with
// the paths of another pooler.
func legacyArchiveCommand(poolerDir string) string {
	return "pgbackrest --stanza=multigres --config=" + poolerDir + "/pgbackrest/pgbackrest.conf archive-push %p"
}

func legacyRestoreCommand(poolerDir string) string {
	return "pgctld restore-wrapper '" + poolerDir + "/restore_command.pid' -- pgbackrest --stanza='multigres' --config='" +
		poolerDir + "/pgbackrest/pgbackrest.conf' archive-get %f \"%p\""
}

func confQuote(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }

// setAutoConfCommands rewrites archive_command and restore_command in a
// stopped postgres's postgresql.auto.conf, replacing any existing lines.
func setAutoConfCommands(t *testing.T, poolerDir, archive, restore string) {
	t.Helper()
	path := filepath.Join(poolerDir, "pg_data", "postgresql.auto.conf")
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var kept []string
	for line := range strings.SplitSeq(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "archive_command") || strings.HasPrefix(trimmed, "restore_command") {
			continue
		}
		if trimmed != "" {
			kept = append(kept, line)
		}
	}
	kept = append(kept, "archive_command = "+confQuote(archive), "restore_command = "+confQuote(restore))
	require.NoError(t, os.WriteFile(path, []byte(strings.Join(kept, "\n")+"\n"), 0o600))
}

func readAutoConf(t *testing.T, poolerDir string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(poolerDir, "pg_data", "postgresql.auto.conf"))
	require.NoError(t, err)
	return string(data)
}

// TestSidecar_RejectsLegacyWALCommands verifies that cutover cannot route
// around the sidecar and leaves the previous command untouched for diagnosis.
func TestSidecar_RejectsUnrecognisedWALCommands(t *testing.T) {
	c := newSidecarCluster(t, 2)
	standby := c.setup.GetStandbys()[0]
	resume := c.setup.StopPostgres(t, standby.Name, "fast")
	defer resume()

	dir := standby.Pgctld.PoolerDir
	foreign := filepath.Join(c.setup.TempDir, "legacy-pod", "data")
	setAutoConfCommands(t, dir, "unrecognised_archive", legacyRestoreCommand(foreign))
	before := readAutoConf(t, dir)

	client, err := shardsetup.NewPgctldClient(standby.Pgctld.GrpcPort)
	require.NoError(t, err)
	defer client.Close()
	_, err = client.Start(t.Context(), &pgctldpb.StartRequest{})
	require.ErrorContains(t, err, "wal_command_unrecognized")
	require.Equal(t, before, readAutoConf(t, dir))
	status, err := client.Status(t.Context(), &pgctldpb.StatusRequest{})
	require.NoError(t, err)
	require.Equal(t, pgctldpb.ServerStatus_STOPPED, status.GetStatus())

	setAutoConfCommands(t, dir, backup.ArchiveWALCommand, backup.RestoreWALCommand)
	_, err = client.Start(t.Context(), &pgctldpb.StartRequest{})
	require.NoError(t, err)
	db := openSocketDB(t, standby)
	var archive string
	require.NoError(t, db.QueryRow("SHOW archive_command").Scan(&archive))
	require.Equal(t, backup.ArchiveWALCommand, archive)
	// The monitor may clear restore_command on a cohort member.
}

func TestSidecar_RetainedVolumeStartsWithoutSidecar(t *testing.T) {
	c := newSidecarCluster(t, 2)
	standby := c.setup.GetStandbys()[0]
	want := seedArchive(t, c, 1)
	resume := c.setup.StopPostgres(t, standby.Name, "fast")
	defer resume()
	standby.Multipooler.TerminateGracefully(t.Logf, 10*time.Second)
	standby.PgBackRestd.Terminate(t.Logf, 10*time.Second)
	require.NoError(t, standby.Multipooler.Start(t.Context(), t))
	shardsetup.WaitForManagerReady(t, standby.Multipooler)
	require.Eventually(t, rowCountIs(openSocketDB(t, standby), want), 2*time.Minute, time.Second)
	require.False(t, standby.PgBackRestd.IsRunning())
}

func TestSidecar_ConvertsLegacyAfterUncleanStopAndPIDCollision(t *testing.T) {
	c := newSidecarCluster(t, 2)
	standby := c.setup.GetStandbys()[0]
	resume := c.setup.StopPostgres(t, standby.Name, "fast")
	defer resume()
	client, err := shardsetup.NewPgctldClient(standby.Pgctld.GrpcPort)
	require.NoError(t, err)
	defer client.Close()
	_, err = client.Start(t.Context(), &pgctldpb.StartRequest{})
	require.NoError(t, err)
	dir := standby.Pgctld.PoolerDir
	data := filepath.Join(dir, "pg_data")
	pidPath := filepath.Join(data, "postmaster.pid")
	lock, err := os.ReadFile(pidPath)
	require.NoError(t, err)
	c.setup.KillPostgres(t, standby.Name)
	lines := strings.Split(string(lock), "\n")
	lines[0] = strconv.Itoa(os.Getpid()) // live process, but not the postmaster
	require.NoError(t, os.WriteFile(pidPath, []byte(strings.Join(lines, "\n")), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(data, "postmaster.opts"), []byte(`postgres "-c" "port=5432"`), 0o600))
	foreign := filepath.Join(c.setup.TempDir, "previous-volume")
	setAutoConfCommands(t, dir, legacyArchiveCommand(foreign), legacyRestoreCommand(foreign))
	_, err = client.Start(t.Context(), &pgctldpb.StartRequest{})
	require.NoError(t, err)
	require.Contains(t, readAutoConf(t, dir), backup.ArchiveWALCommand)
	var running int
	require.NoError(t, openSocketDB(t, standby).QueryRow("SELECT 1").Scan(&running))
	require.Equal(t, 1, running)
}
