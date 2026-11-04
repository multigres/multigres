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
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/tools/executil"
)

// Bootstrap leaves an empty stanza when its archive check fails. Crash the
// real sidecar during the retry's stanza delete; its local supervisor must
// positively retire the worker before the replacement can finish bootstrap.
func TestSidecar_StanzaDeleteCrashAndRetry(t *testing.T) {
	c := newSidecarCluster(t, 1, shardsetup.WithDeferredMultipoolerStart())
	var inst *shardsetup.MultipoolerInstance
	for _, v := range c.setup.Multipoolers {
		inst = v
	}
	require.NotNil(t, inst)
	side := inst.PgBackRestd
	outage := newS3Rule(func(r *http.Request) bool { return r.Method == http.MethodPut && walKey.MatchString(r.URL.Path) })
	outage.failStatus = http.StatusInternalServerError
	c.front.addRule(outage)
	defer outage.release()
	held := c.front.addRule(holdRule(func(r *http.Request) bool {
		return r.Method == http.MethodDelete || (r.Method == http.MethodPost && r.URL.Query().Has("delete"))
	}))
	defer held.release()
	require.NoError(t, inst.Multipooler.Start(t.Context(), t))
	select {
	case <-held.hit:
	case <-time.After(3 * time.Minute):
		t.Fatal("bootstrap did not reach the real stanza delete")
	}
	old := sidecarStatus(t, inst).GetInstanceId()
	require.NotEmpty(t, old)
	//nolint:gocritic // Simulate a crash, not a graceful shutdown.
	require.NoError(t, side.Process.Process.Signal(syscall.SIGKILL))
	require.Eventually(t, func() bool { return !side.IsRunning() }, 30*time.Second, 50*time.Millisecond)
	held.release()
	outage.release()
	require.Eventually(t, func() bool {
		entries, err := os.ReadDir(side.Paths.StateDir)
		if err != nil {
			return false
		}
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".pending") {
				return false
			}
		}
		return true
	}, 45*time.Second, 100*time.Millisecond)
	require.NoError(t, side.Start(c.setup.Context(), t))
	require.NotEqual(t, old, sidecarStatus(t, inst).GetInstanceId())
	require.Eventually(t, func() bool {
		for _, k := range c.s3.ListKeys(bucket, "") {
			if strings.HasSuffix(k, "backup.manifest") {
				return true
			}
		}
		return false
	}, 2*time.Minute, time.Second, "retry must complete an initial backup in the same repository")
	// The deferred-start fixture does not elect a primary. Wait for the
	// first backup to restore rather than racing DDL against role changes.
	shardsetup.WaitForEvent(t, inst.Multipooler.LogFile, "restore.attempt", "success", 5*time.Minute)
	require.NotEmpty(t, repoSegments(c.s3), "bootstrap retry must archive real WAL")
	db := openSocketDB(t, inst)
	var restored int
	require.NoError(t, db.QueryRow("SELECT 1").Scan(&restored))
	require.Equal(t, 1, restored)
}

// The lease monitor can signal the supervisor even when the daemon cannot
// process HTTP cancellation or a separate shutdown RPC.
func TestSidecar_LeaseLossReapsDeleteWithDaemonSuspended(t *testing.T) {
	c := newSidecarCluster(t, 1, shardsetup.WithDeferredMultipoolerStart())
	var inst *shardsetup.MultipoolerInstance
	for _, v := range c.setup.Multipoolers {
		inst = v
	}
	require.NotNil(t, inst)
	outage := newS3Rule(func(r *http.Request) bool { return r.Method == http.MethodPut && walKey.MatchString(r.URL.Path) })
	outage.failStatus = http.StatusInternalServerError
	c.front.addRule(outage)
	defer outage.release()
	held := c.front.addRule(holdRule(func(r *http.Request) bool {
		return r.Method == http.MethodDelete || (r.Method == http.MethodPost && r.URL.Query().Has("delete"))
	}))
	defer held.release()
	require.NoError(t, inst.Multipooler.Start(t.Context(), t))
	select {
	case <-held.hit:
	case <-time.After(3 * time.Minute):
		t.Fatal("bootstrap did not reach the delete")
	}
	stateDir := inst.PgBackRestd.Paths.StateDir
	pending, err := filepath.Glob(filepath.Join(stateDir, "worker-*.pending"))
	require.NoError(t, err)
	require.NotEmpty(t, pending)
	instanceID := sidecarStatus(t, inst).GetInstanceId()
	daemon := inst.PgBackRestd.Process.Process
	require.NoError(t, daemon.Signal(syscall.SIGSTOP))
	defer func() { _ = daemon.Signal(syscall.SIGCONT) }()
	ref := &clustermetadatapb.ShardRef{Database: "postgres", TableGroup: "default", Shard: "0-inf"}
	require.NoError(t, c.setup.TopoServer.RevokeBackup(t.Context(), ref))
	require.Eventually(t, func() bool {
		for _, p := range pending {
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				return false
			}
		}
		return true
	}, 25*time.Second, 50*time.Millisecond, "supervisor must retire the delete without resuming the daemon or releasing the S3 request")
	require.NoError(t, daemon.Signal(syscall.SIGCONT))
	require.Eventually(t, func() bool {
		return inst.PgBackRestd.IsRunning() && sidecarStatus(t, inst).GetInstanceId() == instanceID
	}, 10*time.Second, 200*time.Millisecond, "normal lease cancellation must not restart a healthy daemon")
}

func TestSidecar_ReplicaPassfilePunctuationWorksWithLibpq(t *testing.T) {
	c := newSidecarCluster(t, 2)
	primary := c.setup.GetPrimary(t)
	db := openSocketDB(t, primary)
	const user = "wal:replication"
	const password = `pg:pass\word`
	_, err := db.Exec(`CREATE ROLE "wal:replication" WITH LOGIN REPLICATION PASSWORD 'pg:pass\word'`)
	require.NoError(t, err)
	body, err := backup.EncodePgpass(user, password)
	require.NoError(t, err)
	pass := filepath.Join(t.TempDir(), "replication.pgpass")
	require.NoError(t, os.WriteFile(pass, body, 0o600))
	socket := filepath.Join(primary.Pgctld.PoolerDir, "pg_sockets")
	dsn := fmt.Sprintf("host=%s port=%d dbname=replication user=%s replication=true passfile=%s connect_timeout=5", socket, primary.Pgctld.PgPort, user, pass)
	out, err := executil.Command(t.Context(), "psql", "-X", "-w", "-At", "-d", dsn, "-c", "IDENTIFY_SYSTEM").CombinedOutput()
	require.NoError(t, err, "%s", out)
	require.Contains(t, string(out), "|")
}
