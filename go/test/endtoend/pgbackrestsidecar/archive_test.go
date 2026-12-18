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
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/provisioner/local"
	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/s3mock"
)

func TestSidecar_SidecarDownNoWALLost(t *testing.T) {
	if testing.Short() {
		t.Skip("requires real PostgreSQL and pgBackRest")
	}
	repo, err := s3mock.NewServer(0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, repo.Stop()) })
	require.NoError(t, repo.CreateBucket("multigres"))
	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	t.Setenv("AWS_SESSION_TOKEN", "")
	cluster, cleanup := shardsetup.NewIsolated(t, shardsetup.WithMultipoolerCount(2),
		shardsetup.WithS3Backup("multigres", "us-east-1", repo.Endpoint()))
	defer cleanup()
	pg := cluster.GetPrimary(t).Pgctld
	db := postgresDB(t, pg)
	defer db.Close()
	_, err = db.ExecContext(t.Context(), "CREATE TABLE sidecar_archive_proof (phase text NOT NULL)")
	require.NoError(t, err)
	switchWAL := func(phase string) string {
		t.Helper()
		_, err := db.ExecContext(t.Context(), "INSERT INTO sidecar_archive_proof VALUES ($1)", phase)
		require.NoError(t, err)
		var name string
		require.NoError(t, db.QueryRowContext(t.Context(), "SELECT pg_walfile_name(pg_switch_wal())").Scan(&name))
		return name
	}
	archived := func(segment string) bool {
		return slices.ContainsFunc(repo.ListKeys("multigres", ""), func(key string) bool {
			return strings.Contains(key, "/archive/") && strings.HasPrefix(filepath.Base(key), segment+"-")
		})
	}
	status := filepath.Join(pg.PoolerDir, "pg_data", "pg_wal", "archive_status")
	waitArchived := func(segment string) {
		t.Helper()
		require.Eventually(t, func() bool { return archived(segment) }, 2*time.Minute, time.Second)
		require.Eventually(t, func() bool {
			_, err := os.Stat(filepath.Join(status, segment+".done"))
			return err == nil
		}, 30*time.Second, time.Second)
	}
	waitArchived(switchWAL("before"))
	var started string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT pg_postmaster_start_time()::text").Scan(&started))
	require.NoError(t, pg.StopPgBackRestd())
	down := switchWAL("down")
	require.Eventually(t, func() bool {
		var failed sql.NullString
		return db.QueryRowContext(t.Context(), "SELECT last_failed_wal FROM pg_stat_archiver").Scan(&failed) == nil && failed.String == down
	}, 2*time.Minute, time.Second)
	require.FileExists(t, filepath.Join(status, down+".ready"))
	require.NoFileExists(t, filepath.Join(status, down+".done"))
	state := local.NewPgBackRestdPaths(pg.PoolerDir).StateDir
	require.NoFileExists(t, filepath.Join(state, "spool", "archive", "multigres", "out", down+".ok"))
	require.False(t, archived(down))
	t.Logf("%s remained ready and unacknowledged while the sidecar was down", down)

	require.NoError(t, pg.StartPgBackRestd(t.Context()))
	waitArchived(down)
	waitArchived(switchWAL("after"))
	var current string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT pg_postmaster_start_time()::text").Scan(&current))
	require.Equal(t, started, current)
	t.Logf("%s reached the repository after sidecar restart without restarting PostgreSQL", down)
}

func postgresDB(t *testing.T, pg *clustersetup.ProcessInstance) *sql.DB {
	t.Helper()
	db, err := sql.Open("postgres", clustersetup.GetPostgresDSN(filepath.Join(pg.PoolerDir, "pg_sockets"), pg.PgPort, "sslmode=disable", "connect_timeout=3"))
	require.NoError(t, err)
	return db
}

func TestMain(m *testing.M) {
	os.Exit(shardsetup.RunTestMain(m)) //nolint:forbidigo // TestMain reports the suite status.
}
