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
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multigres/multigres/go/tools/executil"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
	"github.com/multigres/multigres/go/provisioner/local"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/s3mock"
	"github.com/multigres/multigres/go/test/utils"
)

// TestAsyncWALArchive_PushRetryAndArchiveReplay exercises asynchronous WAL
// archiving (archive-async=y, the only mode multigres renders) end to end
// against the s3mock, on the durability properties that matter:
//
//  1. Successful archival: a forced WAL switch on the primary lands the
//     segment in the repo through pgbackrest's async archive-push process
//     and postgres marks it done.
//  2. Retry after a storage outage: while WAL PUTs fail, archive_command
//     fails and the segment stays queued in pg_wal/archive_status with no
//     acknowledgement in the spool (never reported archived, never dropped);
//     once storage recovers the queued segment is pushed with no operator
//     action.
//  3. Restore and replay: a fresh pooler restores from the bootstrap backup
//     and replays every archived segment, including the one that was
//     retried, through async archive-get.
func TestAsyncWALArchive_PushRetryAndArchiveReplay(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end tests in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end test (no postgres binaries available)")
	}

	// A cap smaller than one segment must never acknowledge a dropped segment,
	// including in the separately spawned async worker.
	t.Setenv("PGBACKREST_ARCHIVE_PUSH_QUEUE_MAX", "1MiB")

	// WAL-segment PUTs fail (HTTP 500) while the outage flag is set; stanza
	// metadata and backup writes always pass so bootstrap is unaffected.
	var walOutage atomic.Bool
	var asyncPushes sync.Map
	var pushConf atomic.Value
	s3Server, err := s3mock.NewServer(0, s3mock.WithPutCallback(
		func(ctx context.Context, _ string, key string) error {
			if strings.Contains(key, "/archive/") && walSegmentKey.MatchString(key) {
				if conf, _ := pushConf.Load().(string); conf != "" {
					// The PUT is still in flight, so the real worker cannot have exited.
					out, err := executil.Command(ctx, "ps", "-ww", "-axo", "command=").Output()
					if err != nil {
						return fmt.Errorf("inspect async archive worker: %w", err)
					}
					for line := range strings.SplitSeq(string(out), "\n") {
						if strings.Contains(line, "--config="+conf+" ") && strings.Contains(line, " archive-push:async ") {
							asyncPushes.Store(key, true)
						}
					}
				}
				if walOutage.Load() {
					return fmt.Errorf("injected archive storage outage for %s", key)
				}
			}
			return nil
		},
	))
	require.NoError(t, err)
	defer func() { _ = s3Server.Stop() }()
	require.NoError(t, s3Server.CreateBucket("multigres"))

	// pgBackRest demands AWS credentials; s3mock does not validate them.
	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	os.Unsetenv("AWS_SESSION_TOKEN")

	var withheld atomic.Value
	var getAttempts atomic.Int32
	front := repositoryProxy(t, s3Server.Endpoint(), func(w http.ResponseWriter, r *http.Request, next http.Handler) {
		if segment, _ := withheld.Load().(string); segment != "" && r.Method == http.MethodGet &&
			strings.Contains(r.URL.Path, "/archive/") && strings.HasPrefix(filepath.Base(r.URL.Path), segment+"-") {
			getAttempts.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithS3Backup("multigres", "us-east-1", front),
	)
	defer cleanup()

	primary := setup.GetPrimary(t)
	require.NotNil(t, primary)
	sidecarState := local.NewPgBackRestdPaths(primary.Pgctld.PoolerDir).StateDir

	// The rendered conf is the contract under test.
	confPath := filepath.Join(sidecarState, "conf", "pgbackrest.conf")
	pushConf.Store(confPath)
	conf, err := os.ReadFile(confPath)
	require.NoError(t, err)
	require.Regexp(t, `(?m)^archive-async=y$`, string(conf))
	require.NotRegexp(t, `(?m)^archive-push-queue-max=`, string(conf), "a push queue limit would let pgbackrest drop WAL")

	primaryDB := connectToPostgresViaSocket(t, filepath.Join(primary.Pgctld.PoolerDir, "pg_sockets"), primary.Pgctld.PgPort)
	defer primaryDB.Close()
	var archiveCommand string
	require.NoError(t, primaryDB.QueryRow("SHOW archive_command").Scan(&archiveCommand))
	require.Equal(t, backup.ArchiveWALCommand, archiveCommand)
	_, err = primaryDB.Exec("CREATE TABLE async_archive_test (id serial PRIMARY KEY, phase text NOT NULL)")
	require.NoError(t, err)

	archiveStatus := filepath.Join(primary.Pgctld.PoolerDir, "pg_data", "pg_wal", "archive_status")
	spoolOut := filepath.Join(sidecarState, "spool", "archive", "multigres", "out")

	// --- 1. Successful archival with async mode enabled.
	seg1 := writeAndSwitchWAL(t, primaryDB, "archived")
	waitForSegmentArchived(t, s3Server, archiveStatus, seg1)
	require.DirExists(t, spoolOut, "async archive-push must use the sidecar spool")
	for _, key := range walKeysFor(s3Server, seg1) {
		_, workerObserved := asyncPushes.Load(key)
		require.True(t, workerObserved, "the sidecar's async worker must deliver %s", key)
	}
	t.Logf("Segment %s archived asynchronously", seg1)

	// --- 2. Storage outage: archive_command must fail, and the segment must
	// stay queued in archive_status with no ack in the spool.
	walOutage.Store(true)
	seg2 := writeAndSwitchWAL(t, primaryDB, "queued-during-outage")
	require.Eventually(t, func() bool {
		var lastFailed sql.NullString
		if err := primaryDB.QueryRow("SELECT last_failed_wal FROM pg_stat_archiver").Scan(&lastFailed); err != nil {
			return false
		}
		return lastFailed.String == seg2
	}, 90*time.Second, 1*time.Second, "archive_command should fail for %s while WAL PUTs are rejected", seg2)
	require.FileExists(t, filepath.Join(archiveStatus, seg2+".ready"),
		"an unarchived segment must stay queued in archive_status")
	require.NoFileExists(t, filepath.Join(archiveStatus, seg2+".done"),
		"postgres must not have been told the segment was archived")
	require.NoFileExists(t, filepath.Join(spoolOut, seg2+".ok"),
		"no acknowledgement may exist in the spool for a segment the repo never received")
	require.Empty(t, walKeysFor(s3Server, seg2))
	t.Logf("Segment %s correctly held back during the outage", seg2)

	// Storage recovers. The next WAL switch wakes the archiver so the retry
	// does not have to wait out its 60s backoff; it retries the oldest
	// .ready first, so seg2 goes before seg3.
	walOutage.Store(false)
	seg3 := writeAndSwitchWAL(t, primaryDB, "after-outage")
	waitForSegmentArchived(t, s3Server, archiveStatus, seg2)
	waitForSegmentArchived(t, s3Server, archiveStatus, seg3)
	t.Logf("Segments %s and %s archived after the outage cleared", seg2, seg3)

	// Warm archive-get on a sidecar whose PostgreSQL is not consuming its
	// restore queue. The next segment must appear before it is requested.
	paths := local.NewPgBackRestdPaths(primary.Pgctld.PoolerDir)
	transport := unixTransport(paths.WALSocket)
	defer transport.CloseIdleConnections()
	walClient := &http.Client{Transport: transport, Timeout: 30 * time.Second}
	get := func(segment string) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://pgbackrestd/wal/"+segment, nil)
		require.NoError(t, err)
		res, err := walClient.Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode)
		data, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		return data
	}
	first := get(seg1)
	require.NotEmpty(t, first)
	prefetched := filepath.Join(sidecarState, "spool", "archive", "multigres", "in", seg2)
	var prefetch []byte
	require.Eventually(t, func() bool {
		prefetch, err = os.ReadFile(prefetched)
		return err == nil && len(prefetch) == len(first)
	}, 30*time.Second, 100*time.Millisecond, "the retried WAL must be prefetched before any GET for it")
	withheld.Store(seg2)
	require.True(t, bytes.Equal(prefetch, get(seg2)), "GET must deliver the exact prefetched WAL")
	require.NoFileExists(t, prefetched, "the prefetched WAL must have been consumed")
	require.Zero(t, getAttempts.Load(), "delivery must not require a foreground repository GET")
	withheld.Store("")
	t.Logf("Successfully consumed prefetched WAL %s while repository GET was denied for it", seg2)

	t.Run("StopRestoreCommandLeavesNoPartial", func(t *testing.T) {
		gateSocket, disconnected := holdWALDelivery(t, paths.WALSocket)
		dest := filepath.Join(t.TempDir(), "RECOVERYXLOG")
		fetch := func(socket string) *executil.Cmd {
			cmd := executil.Command(t.Context(), backup.RestoreWALExecutable, seg2, dest)
			cmd.AddEnv(backup.WALSocketEnv+"="+socket, backup.WALPoolerDirEnv+"="+primary.Pgctld.PoolerDir)
			return cmd
		}
		cmd := fetch(gateSocket)
		require.NoError(t, cmd.Start())
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, _ = cmd.Stop(ctx)
		})
		temps := filepath.Join(filepath.Dir(dest), ".multigres-wal-*")
		require.Eventually(t, func() bool {
			names, _ := filepath.Glob(temps)
			if len(names) != 1 {
				return false
			}
			partial, err := os.Stat(names[0])
			return err == nil && partial.Size() == 1<<20
		}, 30*time.Second, 50*time.Millisecond, "the real restore wrapper must have written a partial WAL before StopRestoreCommand")
		pg, err := shardsetup.NewPgctldClient(primary.Pgctld.GrpcPort)
		require.NoError(t, err)
		defer pg.Close()
		result, err := pg.StopRestoreCommand(t.Context(), &pgctldpb.StopRestoreCommandRequest{})
		require.NoError(t, err)
		require.True(t, result.GetFound())
		require.True(t, result.GetKilled())
		select {
		case err := <-done:
			require.Error(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("stopped wrapper did not exit")
		}
		select {
		case <-disconnected:
		case <-time.After(5 * time.Second):
			t.Fatal("stopped wrapper did not cancel its in-flight delivery")
		}
		require.NoFileExists(t, dest)
		require.NoFileExists(t, filepath.Join(primary.Pgctld.PoolerDir, constants.RestoreCommandPIDFile))
		names, err := filepath.Glob(temps)
		require.NoError(t, err)
		require.Empty(t, names)
		out, err := fetch(paths.WALSocket).CombinedOutput()
		require.NoError(t, err, "%s", out)
		retried, err := os.ReadFile(dest)
		require.NoError(t, err)
		require.True(t, bytes.Equal(prefetch, retried))
		t.Log("Stopped restore command after 1 MiB landed; left no partial or final file, and retry delivered complete WAL")
	})

	// --- 3. A fresh pooler restores from the bootstrap backup and replays
	// the archive. Nothing wires it to a streaming primary (no multiorch),
	// so every row it sees came through restore_command (archive-get).
	const restoredName = "pooler-3"
	restored := setup.CreateMultipoolerInstance(t, restoredName,
		utils.GetFreePort(t), utils.GetFreePort(t), utils.GetFreePort(t))
	require.NoError(t, restored.Pgctld.Start(t.Context(), t))
	require.NoError(t, restored.Multipooler.Start(t.Context(), t))
	shardsetup.WaitForEvent(t, restored.Multipooler.LogFile, "restore.attempt", "success", 120*time.Second)
	shardsetup.WaitForManagerReady(t, restored.Multipooler)

	restoredDB := connectToPostgresViaSocket(t, filepath.Join(restored.Pgctld.PoolerDir, "pg_sockets"), restored.Pgctld.PgPort)
	defer restoredDB.Close()
	var restoreCommand string
	require.NoError(t, restoredDB.QueryRow("SHOW restore_command").Scan(&restoreCommand))
	require.Equal(t, backup.RestoreWALCommand, restoreCommand)
	require.Eventually(t, func() bool {
		var n int
		if err := restoredDB.QueryRow("SELECT count(*) FROM async_archive_test").Scan(&n); err != nil {
			return false
		}
		return n == 3
	}, 120*time.Second, 1*time.Second, "restored pooler should replay every archived segment")

	restoredLog := filepath.Join(restored.Pgctld.PoolerDir, "pg_data", "postgresql.log")
	requireLogLine(t, restoredLog,
		fmt.Sprintf("restored log file %q from archive", seg2),
		"the retried segment must have been replayed from the archive")
	// The next WAL after replay has not been archived. Its spool status is
	// written by async archive-get, not by a foreground synchronous fetch.
	restoreState := local.NewPgBackRestdPaths(restored.Pgctld.PoolerDir).StateDir
	spoolIn := filepath.Join(restoreState, "spool", "archive", "multigres", "in")
	require.Eventually(t, func() bool {
		paths, err := filepath.Glob(filepath.Join(spoolIn, "*.ok"))
		return err == nil && len(paths) > 0
	}, 30*time.Second, 100*time.Millisecond, "async archive-get must publish a missing WAL result to the sidecar spool")
	t.Logf("%s replayed the archive, including retried segment %s, through async archive-get", restoredName, seg2)
}

// requireLogLine waits briefly for line to appear in the log at path: the
// process that wrote it has already finished its work, but its output may
// not have hit the file yet.
func requireLogLine(t *testing.T, path, line, msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		data, err := os.ReadFile(path)
		return err == nil && strings.Contains(string(data), line)
	}, 30*time.Second, 500*time.Millisecond, "%s: %q not found in %s", msg, line, path)
}

// writeAndSwitchWAL commits one row, then forces a WAL switch so the segment
// holding that row becomes eligible for archive_command. Returns that
// segment's name.
func writeAndSwitchWAL(t *testing.T, db *sql.DB, phase string) string {
	t.Helper()
	_, err := db.Exec("INSERT INTO async_archive_test (phase) VALUES ($1)", phase)
	require.NoError(t, err)
	var segment string
	require.NoError(t, db.QueryRow("SELECT pg_walfile_name(pg_switch_wal())").Scan(&segment))
	return segment
}

// waitForSegmentArchived waits until postgres has marked the segment done
// (archive_command returned success) and the segment is in the repo.
func waitForSegmentArchived(t *testing.T, s3Server *s3mock.Server, archiveStatus, segment string) {
	t.Helper()
	require.Eventually(t, func() bool {
		if _, err := os.Stat(filepath.Join(archiveStatus, segment+".done")); err != nil {
			return false
		}
		return len(walKeysFor(s3Server, segment)) > 0
	}, 120*time.Second, 1*time.Second, "segment %s should be archived", segment)
}

// walKeysFor returns the archive keys in the repo for the given WAL segment.
func walKeysFor(s3Server *s3mock.Server, segment string) []string {
	var keys []string
	for _, key := range s3Server.ListKeys("multigres", "") {
		if strings.Contains(key, "/archive/") && strings.Contains(key, segment) {
			keys = append(keys, key)
		}
	}
	return keys
}
