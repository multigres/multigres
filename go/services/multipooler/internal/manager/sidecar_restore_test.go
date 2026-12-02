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
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	metadata "github.com/multigres/multigres/go/pb/clustermetadata"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	"github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
	backupengine "github.com/multigres/multigres/go/services/multipooler/internal/manager/backup"
	"github.com/multigres/multigres/go/services/pgbackrestd"
	"github.com/multigres/multigres/go/tools/fileutil"
)

func TestMarkedRestoreSettlesBeforeRepositoryInfo(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "w3-restore-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	data := filepath.Join(dir, "pg")
	pooler := filepath.Join(dir, "pooler")
	repo := filepath.Join(dir, "repo")
	require.NoError(t, os.MkdirAll(pooler, 0o700))
	t.Setenv("PGDATA", data)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())
	bin := filepath.Join(dir, "pgbackrest")
	script := fmt.Sprintf(`#!/bin/sh
while [ "${1#--}" != "$1" ]; do shift; done
case "$1" in
server) exec sleep 60;;
restore) mkdir -p %[1]q; echo 17 > %[1]q/PG_VERSION; touch %[1]q/partial; [ -f %[3]q ] || exec sleep 60;;
info) printf 'repository checked\n' > %[2]q; printf '[{"name":"multigres","repo":[{"key":1,"status":{"code":0}}],"backup":[]}]';;
esac
`, data, filepath.Join(dir, "info"), filepath.Join(dir, "allow-success"))
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o700))
	cfg := pgbackrestd.Config{PgBackRestBinary: bin, WALSegmentSizeBytes: 32 << 20, StateDir: filepath.Join(dir, "state"), PGData: data, PGSocketDir: filepath.Join(dir, "pgsock"), TLSCertDir: filepath.Join(dir, "certs"), WALSocket: filepath.Join(dir, "w", "sock"), ControlSocket: filepath.Join(dir, "c", "sock"), PGUser: "postgres", PGPort: 5432, ServerPort: port, LocationType: pgbackrestd.LocationFilesystem, FSRepoPath: repo, TableGroup: "app", TableGroupID: 1, Shard: "0"}
	s, err := pgbackrestd.New(cfg, slog.Default())
	require.NoError(t, err)
	result := make(chan error, 1)
	go func() { result <- s.Serve(t.Context()) }()
	t.Cleanup(func() { require.NoError(t, <-result) })
	client, err := newSidecarClient(cfg.ControlSocket)
	require.NoError(t, err)
	t.Cleanup(client.transport.CloseIdleConnections)
	var status *pb.StatusResponse
	require.Eventually(t, func() bool { status, err = client.status(t.Context()); return err == nil }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, client.configure(t.Context(), status, status.GetLocationFingerprint(), false))
	pm := createTestManagerWithBackupLocation(t, pooler, "", "", metadata.PoolerType_REPLICA, repo)
	pm.sidecar = client
	pm.pgctldClient = &diskStatusPgctldClient{}
	pm.backup = backupengine.NewEngine(pm.logger, pm.record, backupengine.Settings{Sidecar: client.run, PgDataDir: data})
	loc, err := backup.NewConfig(&metadata.BackupLocation{Location: &metadata.BackupLocation_Filesystem{Filesystem: &metadata.FilesystemBackup{Path: repo}}})
	require.NoError(t, err)
	pm.backup.SetBackupConfig(loc)
	scoped, err := loc.ForShard(cfg.TableGroup, cfg.TableGroupID, cfg.Shard)
	require.NoError(t, err)
	matching := scoped.LocationFingerprint()
	pm.backupFingerprint = matching.Hash()

	t.Run("start refuses configured sidecar with mismatched location fingerprint", func(t *testing.T) {
		require.NoError(t, pm.prepareSidecarStart(t.Context()))
		other := matching
		other.FSRepoPath = filepath.Join(dir, "other-repo")
		pm.backupFingerprint = other.Hash()
		defer func() { pm.backupFingerprint = matching.Hash() }()
		const mismatch = "backup location fingerprint differs from shard repository"
		require.ErrorContains(t, pm.prepareSidecarStart(t.Context()), mismatch)
		require.ErrorContains(t, pm.startPostgres(t.Context()), mismatch)
	})

	// Use a fresh manager that has no knowledge of how the marked Run was sent.
	id := status.GetNextRestoreId()
	require.NoError(t, fileutil.AtomicWriteFile(pm.restoreSentinel().path, []byte(id+"\n"), 0o600))
	worker := make(chan error, 1)
	go func() {
		_, _, _, err := client.run(t.Context(), &pb.RunRequest{Command: pb.Command_COMMAND_RESTORE, RestoreId: id, Args: []string{"--type=standby"}})
		worker <- err
	}()
	require.Eventually(t, func() bool { _, err := os.Stat(filepath.Join(data, "partial")); return err == nil }, 5*time.Second, 10*time.Millisecond)
	pm.initialized = true
	require.False(t, pm.isInitialized(t.Context()))
	require.ErrorContains(t, pm.prepareSidecarStart(t.Context()), "marked restore")
	ctx, err := pm.actionLock.Acquire(t.Context(), "recover")
	require.NoError(t, err)
	defer pm.actionLock.Release(ctx)
	_, _, err = pm.createFirstBackupAndInitializeLocked(ctx)
	require.ErrorContains(t, err, "marked restore")
	_, _, _, err = client.run(ctx, &pb.RunRequest{Command: pb.Command_COMMAND_INFO})
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	infoLog := filepath.Join(dir, "info")
	require.NoFileExists(t, infoLog)
	state, err := pm.discoverPostgresState(ctx)
	require.NoError(t, err)
	require.Equal(t, remedialActionRestoreFromBackup, pm.determineRemedialAction(ctx, state))
	pm.sidecar = &sidecarClient{PgBackRestdClient: denyRestoreAbort{client.PgBackRestdClient}}
	require.ErrorContains(t, pm.restoreAndStartPostgres(ctx), "restore settlement unconfirmed")
	require.NoFileExists(t, infoLog)
	require.FileExists(t, pm.restoreSentinel().path)
	require.FileExists(t, filepath.Join(data, "partial"))
	require.ErrorContains(t, pm.prepareSidecarStart(ctx), "marked restore")
	require.False(t, pm.isInitialized(ctx))
	stillRunning, err := client.status(ctx)
	require.NoError(t, err)
	require.Equal(t, id, stillRunning.GetRunningRestoreId())

	pm.sidecar = client
	otherID := "0123456789abcdef0123456789abcdef"
	require.NoError(t, fileutil.AtomicWriteFile(pm.restoreSentinel().path, []byte(otherID+"\n"), 0o600))
	require.ErrorContains(t, pm.restoreAndStartPostgres(ctx), "another restore is running")
	require.NoFileExists(t, infoLog)
	require.FileExists(t, filepath.Join(data, "partial"))
	require.NoError(t, fileutil.AtomicWriteFile(pm.restoreSentinel().path, []byte(id+"\n"), 0o600))
	require.ErrorContains(t, pm.restoreAndStartPostgres(ctx), "no complete backups")
	require.Error(t, <-worker)
	require.FileExists(t, infoLog)
	require.FileExists(t, pm.restoreSentinel().path)
	require.FileExists(t, filepath.Join(data, "partial"))
	// Exact success is retried as finalization, not repository discovery or discard.
	require.NoError(t, os.Remove(infoLog))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "allow-success"), nil, 0o600))
	settled, err := client.status(ctx)
	require.NoError(t, err)
	id = settled.GetNextRestoreId()
	require.NoError(t, fileutil.AtomicWriteFile(pm.restoreSentinel().path, []byte(id+"\n"), 0o600))
	_, _, code, err := client.run(ctx, &pb.RunRequest{Command: pb.Command_COMMAND_RESTORE, RestoreId: id, Args: []string{"--type=standby"}})
	require.NoError(t, err)
	require.Zero(t, code)
	badConf := filepath.Join(data, "postgresql.auto.conf")
	require.NoError(t, os.Mkdir(badConf, 0o700))
	for range 2 {
		require.ErrorContains(t, pm.restoreAndStartPostgres(ctx), "cannot edit non-regular file")
		require.NoFileExists(t, infoLog)
		require.FileExists(t, pm.restoreSentinel().path)
		require.FileExists(t, filepath.Join(data, "partial"))
		require.False(t, pm.isInitialized(ctx))
	}
}

func TestFreshRestoreChecksPgctldStatusWithoutStop(t *testing.T) {
	pm, data, _ := newAutoRestoreTestManager(t, "", false)
	require.NoError(t, os.RemoveAll(data))
	require.NoError(t, pm.restoreSentinel().remove())
	pg := &mockPgctldClient{statusResponse: &pgctldpb.StatusResponse{Status: pgctldpb.ServerStatus_NOT_INITIALIZED}}
	pm.pgctldClient = pg
	require.NoError(t, pm.assertRestoreTarget(t.Context(), false))
	require.NoError(t, os.MkdirAll(data, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(data, "retained"), []byte("retain"), 0o600))
	require.ErrorContains(t, pm.assertRestoreTarget(t.Context(), false), "empty PGDATA")
	require.NoFileExists(t, pm.restoreSentinel().path)
}

func TestRestoreMarkerRetainedUntilDataParentCanBeSynced(t *testing.T) {
	pm, _, _ := newAutoRestoreTestManager(t, "", false)
	pm.sidecar = &sidecarClient{}
	pm.pgctldClient = &mockPgctldClient{statusResponse: &pgctldpb.StatusResponse{Status: pgctldpb.ServerStatus_NOT_INITIALIZED}}
	parent := filepath.Join(t.TempDir(), "missing")
	t.Setenv("PGDATA", filepath.Join(parent, "pg_data"))
	marker := pm.restoreSentinel().path
	payload := []byte("0123456789abcdef0123456789abcdef\n")
	require.NoError(t, fileutil.AtomicWriteFile(marker, payload, 0o600))
	require.ErrorIs(t, pm.prepareRestore(t.Context(), false), os.ErrNotExist)
	persisted, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, payload, persisted)
	require.Error(t, pm.requireNoRestore())
	require.NoError(t, os.Mkdir(parent, 0o700))
	require.NoError(t, pm.prepareRestore(t.Context(), false))
	require.NoFileExists(t, marker)
	require.NoError(t, pm.requireNoRestore())
}

// Refuse Abort while leaving the submitted Run and all other RPCs on the real socket.
type denyRestoreAbort struct {
	pgbackrestdserviceconnect.PgBackRestdClient
}

func (denyRestoreAbort) Abort(context.Context, *connect.Request[pb.AbortRequest]) (*connect.Response[pb.AbortResponse], error) {
	return nil, connect.NewError(connect.CodeUnavailable, errors.New("abort delivery unavailable"))
}

func TestManagedRoleProbeRejectsLegacyPostmaster(t *testing.T) {
	pm, data, _ := newAutoRestoreTestManager(t, "", false)
	pm.sidecar = &sidecarClient{}
	require.NoError(t, os.WriteFile(filepath.Join(data, "postmaster.opts"), []byte(`postgres "-D" "pg_data"`), 0o600))
	_, err := pm.postgresMode(t.Context())
	require.ErrorContains(t, err, "managed restart is required")
}
