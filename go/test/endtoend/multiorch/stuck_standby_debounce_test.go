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

package multiorch

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// monitorTickInterval mirrors the postgres monitor's fixed poll interval
// (monitorRetryInterval in the multipooler manager). The waits below are
// expressed in ticks so the test still gives the monitor a chance to act when
// an iteration is slow.
const monitorTickInterval = 5 * time.Second

// divergenceMarkLogMessage is the line the monitor logs when it concludes a
// stuck standby's WAL diverged. Its absence is what this test asserts.
const divergenceMarkLogMessage = "marking suspected divergence to self-heal via pg_rewind"

// TestStuckStandbyDebounceResetsWhenPostgresComesBackUp covers the converse of
// TestRewindDivergedReplica: a standby that could not stream for a while, then
// had its postgres replaced, must not inherit the old instance's stuck time.
//
// The monitor concludes divergence when a standby stays unable to stream from
// its recorded, reachable leader for longer than the stuck threshold. That
// measurement belongs to one postgres instance: when the node is brought up
// again, the new instance has to find the leader from scratch, and time charged
// against the old one says nothing about whether this node's WAL diverged. If
// the clock survives the bring-up, the first tick afterwards can cross the
// threshold and mark divergence on a standby that was never given the chance to
// stream — which drains a healthy node until a needless pg_rewind clears it.
//
// Scenario:
//  1. 3-node cluster, no persistent multiorch, so only the node's own monitor acts
//  2. Break one standby's replication authentication, leaving primary_conninfo
//     and the leader's reachability intact — the exact shape the stuck check
//     debounces
//  3. Let the monitor observe it and arm the debounce
//  4. Stop that node's postgres and keep it down past the threshold: with
//     postgres down the stuck check cannot run, so the armed clock just runs on
//  5. Let the monitor bring postgres back up, and give it a full tick with
//     replication still broken — this is where a surviving clock fires
//  6. Repair authentication and verify the standby rejoins, never having been
//     marked diverged
func TestStuckStandbyDebounceResetsWhenPostgresComesBackUp(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping TestStuckStandbyDebounceResetsWhenPostgresComesBackUp in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end stuck standby debounce test (no postgres binaries)")
	}

	// The threshold has to outlast everything the repaired standby needs after
	// the bring-up: a monitor tick to start postgres, the tick this test waits
	// out with replication still broken, and one WAL receiver retry once the
	// password is restored. Scaled with the rest of the test's waits so the
	// margin holds on a slow runner.
	stuckThreshold := utils.ScaleTimeout(30 * time.Second)

	// No persistent multiorch: NewIsolated bootstraps the shard with a throwaway
	// temp-multiorch that is torn down before the test body runs. Nothing but the
	// node's own monitor reacts to the standby, and a divergence verdict would
	// stick instead of being repaired out from under the assertion.
	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithCellName("test-cell"),
		shardsetup.WithMultipoolerExtraArgs("--standby-stuck-divergence-threshold="+stuckThreshold.String()),
	)
	defer cleanup()

	primaryName := waitForShardReady(t, setup, 2, utils.ScaleTimeout(60*time.Second))

	var standbyName string
	for name := range setup.Multipoolers {
		if name != primaryName {
			standbyName = name
			break
		}
	}
	require.NotEmpty(t, standbyName, "should have a standby")
	t.Logf("Primary=%s, standby under test=%s", primaryName, standbyName)

	primaryInst := setup.GetMultipoolerInstance(primaryName)
	require.NotNil(t, primaryInst, "primary instance should exist")
	standbyInst := setup.GetMultipoolerInstance(standbyName)
	require.NotNil(t, standbyInst, "standby instance should exist")

	primaryDB := connectToPostgres(t, filepath.Join(primaryInst.Pgctld.PoolerDir, "pg_sockets"), primaryInst.Pgctld.PgPort)
	defer primaryDB.Close()

	verifyReplicaReplicating(t, setup, standbyName, primaryName)

	// Break replication for this standby alone. Standbys authenticate with SCRAM
	// using the passfile primary_conninfo points at, so a wrong password there
	// stops this node streaming while primary_conninfo still names the leader and
	// the leader still accepts connections — the two gates the stuck check gives
	// a verdict behind. The other standby keeps streaming, so the primary's
	// synchronous quorum survives. The file is written once at multipooler
	// startup, so it stays broken across a postgres restart.
	pgpassPath := filepath.Join(standbyInst.Pgctld.PoolerDir, "pgbackrest", "pgbackrest.pgpass")
	originalPgpass, err := os.ReadFile(pgpassPath)
	require.NoError(t, err, "should read the standby's passfile")
	require.NoError(t, os.WriteFile(pgpassPath, []byte("*:*:*:postgres:not-the-password\n"), 0o600),
		"should install a wrong replication password on the standby")

	_, err = primaryDB.Exec("SELECT pg_terminate_backend(pid) FROM pg_stat_replication WHERE application_name LIKE '%' || $1", standbyName)
	require.NoError(t, err, "should terminate the standby's walsender on the primary")
	t.Logf("Broke replication authentication for %s", standbyName)

	// The debounce arms only while primary_conninfo still points at the leader,
	// so assert both: a cleared conninfo would mean the test never armed it and
	// the final assertion would pass for the wrong reason.
	shardsetup.EventuallyPoolerCondition(t,
		[]*shardsetup.MultipoolerInstance{standbyInst},
		utils.ScaleTimeout(30*time.Second), 500*time.Millisecond,
		func(r shardsetup.PoolerStatusResult) (bool, string) {
			if r.Err != nil {
				return false, "status error: " + r.Err.Error()
			}
			if host := r.Status.GetReplicationStatus().GetPrimaryConnInfo().GetHost(); host == "" {
				return false, "primary_conninfo cleared; the debounce would never arm"
			}
			if status := r.Status.GetReplicationStatus().GetWalReceiverStatus(); status == "streaming" {
				return false, "WAL receiver still streaming"
			}
			return true, ""
		},
		"standby should stop streaming while still pointed at the leader",
	)

	// Give the monitor a tick to observe the stuck standby and arm the debounce.
	time.Sleep(2 * monitorTickInterval)

	// Take postgres down. StopPostgres disables automatic restarts first, so the
	// node stays down; with no postgres to query, the stuck check cannot run and
	// the armed clock simply keeps running.
	resumeRestarts := setup.StopPostgres(t, standbyName, "fast")
	t.Logf("Stopped postgres on %s; holding it down past the %s threshold", standbyName, stuckThreshold)
	time.Sleep(stuckThreshold)

	// Bring it back. The monitor starts postgres, which is where the debounce is
	// reset.
	resumeRestarts()
	shardsetup.EventuallyPoolerCondition(t,
		[]*shardsetup.MultipoolerInstance{standbyInst},
		utils.ScaleTimeout(60*time.Second), 500*time.Millisecond,
		func(r shardsetup.PoolerStatusResult) (bool, string) {
			if r.Err != nil {
				return false, "status error: " + r.Err.Error()
			}
			if !r.Status.GetPostgresReady() {
				return false, "postgres not ready yet"
			}
			return true, ""
		},
		"monitor should start postgres on the standby again",
	)
	t.Logf("Postgres is back up on %s", standbyName)

	// Replication is still broken, so this is a full monitor tick in exactly the
	// state the stuck check gives a verdict on. Without the reset, the clock here
	// reads well past the threshold and the node is marked diverged.
	time.Sleep(2 * monitorTickInterval)

	// Repair authentication; the WAL receiver picks the passfile up on its next
	// retry.
	require.NoError(t, os.WriteFile(pgpassPath, originalPgpass, 0o600),
		"should restore the standby's replication password")
	verifyReplicaReplicating(t, setup, standbyName, primaryName)

	poolerLog, err := os.ReadFile(standbyInst.Multipooler.LogFile)
	require.NoError(t, err, "should read the standby's multipooler log")
	require.NotContains(t, string(poolerLog), divergenceMarkLogMessage,
		"standby must not be marked diverged: its stuck time predates the postgres instance that came back up")
}
