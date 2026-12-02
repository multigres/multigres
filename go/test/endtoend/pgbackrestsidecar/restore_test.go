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
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	managerpb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

func TestSidecar_RestoresPreConversionBackup(t *testing.T) {
	if testing.Short() {
		t.Skip("requires real PostgreSQL and pgBackRest")
	}
	cluster, cleanup := shardsetup.NewIsolated(t, shardsetup.WithMultipoolerCount(2))
	defer cleanup()
	primary := cluster.GetPrimary(t)
	standbys := cluster.GetStandbys()
	require.Len(t, standbys, 1)
	donor := standbys[0]
	require.NotEqual(t, primary.Pgctld.PoolerDir, donor.Pgctld.PoolerDir)
	sourceDB := postgresDB(t, primary.Pgctld)
	defer sourceDB.Close()
	donorDB := postgresDB(t, donor.Pgctld)
	defer donorDB.Close()
	var recovering bool
	require.NoError(t, sourceDB.QueryRowContext(t.Context(), "SELECT pg_is_in_recovery()").Scan(&recovering))
	require.False(t, recovering)
	require.NoError(t, donorDB.QueryRowContext(t.Context(), "SELECT pg_is_in_recovery()").Scan(&recovering))
	require.True(t, recovering)
	_, err := sourceDB.ExecContext(t.Context(), "CREATE TABLE w4_legacy (id int PRIMARY KEY); INSERT INTO w4_legacy VALUES (1)")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var n int
		return donorDB.QueryRowContext(t.Context(), "SELECT count(*) FROM w4_legacy").Scan(&n) == nil && n == 1
	}, time.Minute, time.Second, "standby must receive the pre-backup write via streaming")

	// The unrelated fixture file under base/ is copied from the standby by
	// pgBackRest. Use distinct, valid PostgreSQL pages so page verification
	// doesn't mark the backup incomplete on a non-page-aligned probe.
	_, err = sourceDB.ExecContext(t.Context(), "CREATE TABLE w4_page_proof (id int); INSERT INTO w4_page_proof VALUES (42)")
	require.NoError(t, err)
	_, err = sourceDB.ExecContext(t.Context(), "CHECKPOINT")
	require.NoError(t, err)
	var legacyFile, proofFile string
	require.NoError(t, sourceDB.QueryRowContext(t.Context(), "SELECT pg_relation_filepath('w4_legacy'), pg_relation_filepath('w4_page_proof')").Scan(&legacyFile, &proofFile))
	primaryData := filepath.Join(primary.Pgctld.PoolerDir, "pg_data")
	primaryPage, err := os.ReadFile(filepath.Join(primaryData, legacyFile))
	require.NoError(t, err)
	standbyPage, err := os.ReadFile(filepath.Join(primaryData, proofFile))
	require.NoError(t, err)
	require.NotEmpty(t, primaryPage)
	require.Len(t, standbyPage, len(primaryPage))
	require.False(t, bytes.Equal(primaryPage, standbyPage))
	marker := filepath.Join(filepath.Dir(legacyFile), "w4-backup-source")
	primaryProbe := filepath.Join(primaryData, marker)
	standbyProbe := filepath.Join(donor.Pgctld.PoolerDir, "pg_data", marker)
	require.NoError(t, os.WriteFile(primaryProbe, primaryPage, 0o600))
	defer os.Remove(primaryProbe)
	require.NoError(t, os.WriteFile(standbyProbe, standbyPage, 0o600))
	defer os.Remove(standbyProbe)

	// Don't reload the running donor. Only the files captured in the backup
	// use the prior command ABI, including the foreign donor's absolute root.
	oldRoot := primary.Pgctld.PoolerDir
	path := filepath.Join(oldRoot, "pg_data", "postgresql.auto.conf")
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	var config strings.Builder
	for line := range strings.SplitSeq(string(original), "\n") {
		trim := strings.TrimSpace(line)
		if !strings.HasPrefix(trim, "archive_command") && !strings.HasPrefix(trim, "restore_command") {
			config.WriteString(line + "\n")
		}
	}
	archive, restore := backup.LegacyWALCommands(backup.ClientConfigPath(oldRoot), oldRoot)
	fmt.Fprintf(&config, "archive_command = '%s'\nrestore_command = '%s'\n", strings.ReplaceAll(archive, "'", "''"), strings.ReplaceAll(restore, "'", "''"))
	require.NoError(t, os.WriteFile(path, []byte(config.String()), 0o600))
	defer func() { require.NoError(t, os.WriteFile(path, original, 0o600)) }()
	client, err := shardsetup.NewMultipoolerClient(donor.Multipooler.GrpcPort)
	require.NoError(t, err)
	defer client.Close()
	result, err := client.Manager.Backup(t.Context(), &managerpb.BackupRequest{Type: "full"})
	require.NoError(t, err)
	require.NotEmpty(t, result.GetBackupId())

	backups, err := client.Manager.GetBackups(t.Context(), &managerpb.GetBackupsRequest{Limit: 5})
	require.NoError(t, err)
	require.NotEmpty(t, backups.GetBackups())
	require.Equal(t, result.GetBackupId(), backups.GetBackups()[0].GetBackupId())
	require.Equal(t, managerpb.BackupMetadata_COMPLETE, backups.GetBackups()[0].GetStatus())

	_, err = sourceDB.ExecContext(t.Context(), "INSERT INTO w4_legacy VALUES (2)")
	require.NoError(t, err)
	_, err = sourceDB.ExecContext(t.Context(), "SELECT pg_switch_wal()")
	require.NoError(t, err)
	target := cluster.CreateMultipoolerInstance(t, "pooler-3", utils.GetFreePort(t), utils.GetFreePort(t), utils.GetFreePort(t))
	require.NoError(t, target.Pgctld.Start(t.Context(), t))
	require.NoError(t, target.Multipooler.Start(t.Context(), t))
	shardsetup.WaitForEvent(t, target.Multipooler.LogFile, "restore.attempt", "success", 2*time.Minute)
	restored := postgresDB(t, target.Pgctld)
	defer restored.Close()
	require.Eventually(t, func() bool {
		var n int
		return restored.QueryRowContext(t.Context(), "SELECT count(*) FROM w4_legacy").Scan(&n) == nil && n == 2
	}, time.Minute, time.Second, "restored standby must replay WAL after the selected backup")
	root := filepath.Join(target.Pgctld.PoolerDir, "pg_data")
	data, err := os.ReadFile(filepath.Join(root, marker))
	require.NoError(t, err)
	require.True(t, bytes.Equal(standbyPage, data), "backup data files must actually come from the TLS standby")
	converted, err := os.ReadFile(filepath.Join(root, "postgresql.auto.conf"))
	require.NoError(t, err)
	require.Contains(t, string(converted), backup.ArchiveWALCommand)
	require.Contains(t, string(converted), backup.RestoreWALCommand)
	require.NotContains(t, string(converted), oldRoot)
	t.Logf("Backup %s restored replica-sourced data, normalized both legacy WAL commands, and replayed the post-backup row", result.GetBackupId())
}
