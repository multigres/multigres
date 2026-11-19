// Copyright 2026 Supabase, Inc.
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
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
)

func TestOfflineWALReadinessInventory(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PGDATA", dir)
	pm := newTestManager(t, withRecord(newRecordFromProto(&clustermetadatapb.Multipooler{PoolerDir: dir})))
	p := filepath.Join(dir, "postgresql.auto.conf")
	pm.config = &Config{}
	write := func(s string) { require.NoError(t, os.WriteFile(p, []byte(s), 0o600)) }
	const known = "archive_command = '" + backup.ArchiveWALCommand + "'\n"
	const custom = "ARCHIVE_COMMAND\t'MyArchive'\n"
	write(custom + known)
	require.Equal(t, "wal_wrapper_unverified", pm.walCommandReadiness(t.Context()))
	write(known + custom)
	require.Equal(t, "wal_command_unrecognized", pm.walCommandReadiness(t.Context()))
	write("restore_command = '" + backup.RestoreWALCommand + "'\n")
	pm.pgctldClient = &mockPgctldClient{statusResponse: &pgctldpb.StatusResponse{Status: pgctldpb.ServerStatus_STOPPED}}
	require.Equal(t, "wal_wrapper_unavailable", pm.walCommandReadiness(t.Context()))
	pm.pgctldClient = &mockPgctldClient{statusError: errors.New("unreachable")}
	require.Equal(t, "wal_wrapper_unverified", pm.walCommandReadiness(t.Context()))
	got, err := os.ReadFile(p)
	require.NoError(t, err)
	require.Equal(t, "restore_command = '"+backup.RestoreWALCommand+"'\n", string(got))
}

func TestWALReadinessBoundsStatusAndDoesNotForceHandshake(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PGDATA", dir)
	pm := newTestManager(t, withRecord(newRecordFromProto(&clustermetadatapb.Multipooler{PoolerDir: dir})))
	path := filepath.Join(dir, "postgresql.auto.conf")
	require.NoError(t, os.WriteFile(path, []byte("archive_command = '"+backup.ArchiveWALCommand+"'\n"), 0o600))
	pg := &walStatusClient{response: stoppedWALStatus(dir, dir)}
	pm.pgctldClient = pg
	require.Empty(t, pm.walCommandReadiness(t.Context()))
	require.Equal(t, []bool{false}, pg.forced)
	pg.response.WalWrapperProbeUnknown = true
	require.Equal(t, "wal_wrapper_unverified", pm.walCommandReadiness(t.Context()))
	pg.response.WalWrapperProbeUnknown = false
	pg.response.Status = pgctldpb.ServerStatus_RUNNING
	pg.response.Ready = true
	// The admin query service is unavailable even though pgctld sees Postgres.
	require.Equal(t, "wal_wrapper_unverified", pm.walCommandReadiness(t.Context()))

	pm.pgctldClient = &mockPgctldClient{statusBlockForever: true}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		require.Equal(t, "wal_wrapper_unverified", pm.walCommandReadiness(t.Context()))
		require.Equal(t, walReadinessTimeout, time.Since(start))
	})

	require.NoError(t, os.Remove(path))
	require.Empty(t, pm.walCommandReadiness(t.Context()))
	require.NoError(t, os.Mkdir(path, 0o700))
	require.Equal(t, "wal_wrapper_unverified", pm.walCommandReadiness(t.Context()))
}

func TestReadWALInventoryRejectsNonRegularAndOversize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "postgresql.auto.conf")
	require.NoError(t, syscall.Mkfifo(path, 0o600))
	_, err := readWALInventory(path)
	require.Error(t, err)
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	require.NoError(t, os.Truncate(path, 2<<20))
	_, err = readWALInventory(path)
	require.Error(t, err)
}

type walStatusClient struct {
	mockPgctldClient
	response *pgctldpb.StatusResponse
	err      error
	forced   []bool
	onStatus func()
}

func (p *walStatusClient) Status(_ context.Context, req *pgctldpb.StatusRequest, _ ...grpc.CallOption) (*pgctldpb.StatusResponse, error) {
	p.forced = append(p.forced, req.GetRecheckWalWrappers())
	if p.onStatus != nil {
		p.onStatus()
	}
	return p.response, p.err
}

func stoppedWALStatus(dir, data string) *pgctldpb.StatusResponse {
	return &pgctldpb.StatusResponse{WalWrapperVersion: backup.WALWrapperVersion, PoolerDir: dir, DataDir: data, Status: pgctldpb.ServerStatus_STOPPED}
}
