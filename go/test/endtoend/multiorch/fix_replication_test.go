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

package multiorch

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestFixReplication tests multiorch's ability to detect a replica with broken
// replication and automatically fix it by configuring primary_conninfo.
//
// The test:
// 1. Sets up a 3-node cluster with primary and 2 replicas
// 2. Breaks replication by stopping replication and clearing primary_conninfo
// 3. Verifies multiorch detects the problem and fixes replication
func TestFixReplication(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping TestFixReplication test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end fix replication test (short mode or no postgres binaries)")
	}

	// Setup test cluster (3 nodes: primary + 2 replicas)
	// We need 3 nodes because the "remove from standby list" test requires
	// at least one standby remaining after removal (list can't be empty).
	// Note: multiorch is NOT started yet - we'll start it after breaking replication
	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithCellName("test-cell"),
	)
	defer cleanup()

	t.Logf("Test cluster ready in directory: %s", setup.TempDir)
	t.Logf("Identified primary: %s", setup.PrimaryName)

	// Find the replica name
	var replicaName string
	for name := range setup.Multipoolers {
		if name != setup.PrimaryName {
			replicaName = name
			break
		}
	}
	require.NotEmpty(t, replicaName, "should have a replica")
	t.Logf("Identified replica: %s", replicaName)

	// Create test clients for primary and replica
	primaryClient := setup.NewPrimaryClient(t)
	defer primaryClient.Close()

	replicaInst := setup.GetMultipoolerInstance(replicaName)
	require.NotNil(t, replicaInst, "replica instance should exist")

	replicaClient, err := shardsetup.NewMultipoolerClient(replicaInst.Multipooler.GrpcPort)
	require.NoError(t, err, "should be able to create replica client")
	defer replicaClient.Close()

	// Create a test table on primary
	t.Log("Creating test table on primary...")
	_, err = primaryClient.Pooler.ExecuteQuery(context.Background(), "CREATE TABLE IF NOT EXISTS fix_replication_test (id SERIAL PRIMARY KEY, data TEXT)", 0)
	require.NoError(t, err, "should be able to create test table")

	// Verify replication is currently working (before we break it)
	t.Log("Verifying replication is working before breaking it...")
	verifyReplicationStreaming(t, replicaClient)

	// Wait for CREATE TABLE to be replicated to replica before breaking replication.
	t.Log("Waiting for table to be replicated to replica...")
	require.Eventually(t, func() bool {
		_, err := replicaClient.Pooler.ExecuteQuery(context.Background(), "SELECT 1 FROM fix_replication_test LIMIT 0", 0)
		if err != nil {
			t.Logf("Table not yet on replica: %v", err)
			return false
		}
		return true
	}, utils.ScaleTimeout(10*time.Second), 100*time.Millisecond, "table should be replicated to replica")
	t.Log("Table verified on replica")

	// Break replication (while multiorch is NOT running) and write a row the
	// replica does not have.
	t.Logf("Breaking replication on %s...", replicaName)
	brokenRow := breakReplicationAndWrite(t, primaryClient, replicaClient, "inserted_while_broken")

	// NOW start multiorch - it should detect and fix the broken replication
	t.Log("Starting multiorch to detect and fix replication...")
	setup.StartMultiorchs(t.Context(), t)

	// Trigger recovery to fix the replication
	// Use longer timeout for first recovery since multiorch needs to discover poolers
	t.Log("Triggering recovery to fix replication...")
	setup.RequireRecovery(t, "multiorch", shardsetup.RecoveryScenarioFixReplication)

	// Verify data IS now visible on replica after fix
	t.Log("Verifying data IS now visible on replica after fix...")
	require.Eventually(t, func() bool {
		count, err := countRows(t, replicaClient, brokenRow)
		if err != nil {
			t.Logf("Error querying replica: %v", err)
			return false
		}
		if count != "1" {
			t.Logf("Waiting for data to replicate... count=%s %s", count, replicationDiagnostics(t, primaryClient, replicaClient))
			return false
		}
		return true
	}, utils.ScaleTimeout(5*time.Second), 100*time.Millisecond, "data should replicate to replica after fix")

	// Verify replica was added to primary's synchronous standby list
	// Since RequireRecovery() blocks until problems are resolved, this should be true immediately
	t.Log("Verifying replica is in primary's synchronous standby list...")
	require.True(t, isReplicaInStandbyList(t, primaryClient, replicaName),
		"replica should be in primary's synchronous standby list after RequireRecovery")

	t.Log("First fix completed successfully, breaking replication again...")

	// Disable recovery while we break replication and assert the broken state,
	// preventing the background loop from racing against our assertions.
	enableRecovery := setup.DisableRecovery(t, "multiorch")

	// Break replication a second time to verify multiorch can fix it repeatedly
	t.Logf("Breaking replication on %s (second time)...", replicaName)
	brokenRow = breakReplicationAndWrite(t, primaryClient, replicaClient, "inserted_while_broken_2")

	enableRecovery()

	// Trigger recovery to detect and fix the broken replication
	t.Log("Triggering recovery to detect and fix replication (second time)...")
	setup.RequireRecovery(t, "multiorch", shardsetup.RecoveryScenarioFixReplication)

	// Verify new data IS now visible on replica after second fix
	t.Log("Verifying new data IS now visible on replica after second fix...")
	require.Eventually(t, func() bool {
		count, err := countRows(t, replicaClient, brokenRow)
		if err != nil {
			t.Logf("Error querying replica: %v", err)
			return false
		}
		if count != "1" {
			t.Logf("Waiting for data to replicate... count=%s %s", count, replicationDiagnostics(t, primaryClient, replicaClient))
			return false
		}
		return true
	}, utils.ScaleTimeout(5*time.Second), 500*time.Millisecond, "new data should replicate to replica after second fix")

	// Verify replica is still in primary's synchronous standby list after second fix
	// Since RequireRecovery() blocks until problems are resolved, this should be true immediately
	t.Log("Verifying replica is in primary's synchronous standby list (after second fix)...")
	require.True(t, isReplicaInStandbyList(t, primaryClient, replicaName),
		"replica should be in primary's synchronous standby list after second RequireRecovery")

	// Test case: Replica not in standby list (but replication is working)
	// This tests the ReplicaNotInStandbyListAnalyzer
	t.Log("Testing fix for replica not in standby list...")

	// Disable recovery while we remove the replica and assert the broken state.
	enableRecovery = setup.DisableRecovery(t, "multiorch")

	// Remove replica from standby list (without breaking replication)
	t.Logf("Removing replica %s from primary's standby list...", replicaName)
	removeReplicaFromStandbyList(t, primaryClient, replicaName)

	// Verify replica was actually removed.
	// pg_reload_conf() sends SIGHUP to the postmaster and returns immediately; the
	// actual reload propagates asynchronously to each backend. Use Eventually to
	// tolerate the brief window where SHOW synchronous_standby_names may still
	// return the old value on a freshly acquired connection.
	t.Log("Verifying replica was removed from standby list...")
	require.Eventually(t, func() bool {
		return !isReplicaInStandbyList(t, primaryClient, replicaName)
	}, utils.ScaleTimeout(5*time.Second), 200*time.Millisecond, "replica should not be in standby list after removal")

	// Verify replication is still working (primary_conninfo should still be configured)
	t.Log("Verifying replication is still working after standby list removal...")
	verifyReplicationStreaming(t, replicaClient)

	enableRecovery()

	// Trigger recovery to add replica back to standby list
	t.Log("Triggering recovery to add replica back to standby list...")
	setup.RequireRecovery(t, "multiorch", shardsetup.RecoveryScenarioFixReplication)

	// Verify replica is back in standby list
	// Since RequireRecovery() blocks until problems are resolved, this should be true immediately
	t.Log("Verifying replica is back in standby list...")
	require.True(t, isReplicaInStandbyList(t, primaryClient, replicaName),
		"replica should be back in standby list after RequireRecovery")

	// Verify replication is still working after fix
	t.Log("Verifying replication is still working after standby list fix...")
	verifyReplicationStreaming(t, replicaClient)

	t.Log("TestFixReplication completed successfully")
}

// replicationDiagnostics renders enough state from both the replica and the
// primary to tell whether a replica that's "not yet replicating" is: not
// connected at all, connected to the wrong host, connected but not
// streaming/paused, or streaming but simply behind — and whether the two
// nodes even agree on who the current leader is. Used in "waiting for data
// to replicate" polling loops to aid flake investigation without needing to
// dig through preserved logs after the fact.
func replicationDiagnostics(t *testing.T, primaryClient, replicaClient *shardsetup.MultipoolerClient) string {
	t.Helper()

	ctx := utils.WithTimeout(t, 5*time.Second)

	replicaStatus, replicaErr := replicaClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	primaryStatus, primaryErr := primaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	if replicaErr != nil || primaryErr != nil {
		return fmt.Sprintf("[replica status err=%v, primary status err=%v]", replicaErr, primaryErr)
	}

	repl := replicaStatus.GetStatus().GetReplicationStatus()
	walReceiver := repl.GetWalReceiverStatus()
	if walReceiver == "" {
		walReceiver = "none"
	}

	// recorded_primary is what SetPrimary/Promote last told the replica to use
	// (best-effort, not persisted) — distinct from primary_conninfo, which is
	// the pooler's own reconciliation of that record onto postgres. A nil/empty
	// recorded_primary means orch never informed this pooler at all.
	rp := replicaStatus.GetConsensusStatus().GetReplicationPrimary()
	recordedPrimary := "none"
	if rp != nil {
		recordedPrimary = fmt.Sprintf("host=%s position=%s rewind_ready=%v",
			rp.GetPrimary().GetHost(), commonconsensus.FormatRulePosition(rp.GetPosition()), rp.GetRewindReady())
	}

	return fmt.Sprintf(
		"[replica: wal_receiver=%s, connected_to=%s, last_receive_lsn=%s, last_replay_lsn=%s, position=%s, recorded_primary=[%s] | primary: position=%s]",
		walReceiver,
		repl.GetPrimaryConnInfo().GetHost(),
		repl.GetLastReceiveLsn(),
		repl.GetLastReplayLsn(),
		commonconsensus.FormatRulePosition(replicaStatus.GetConsensusStatus().GetCurrentPosition().GetPosition()),
		recordedPrimary,
		commonconsensus.FormatRulePosition(primaryStatus.GetConsensusStatus().GetCurrentPosition().GetPosition()),
	)
}

// verifyReplicationStreaming checks that the replica has replication configured and is receiving WAL
func verifyReplicationStreaming(t *testing.T, client *shardsetup.MultipoolerClient) {
	t.Helper()

	ctx := utils.WithTimeout(t, 5*time.Second)

	statusResp, err := client.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err, "Status should succeed")
	require.NotNil(t, statusResp.Status, "Status should not be nil")
	repStatus := statusResp.Status.ReplicationStatus

	// Verify primary_conninfo is configured
	require.NotNil(t, repStatus, "ReplicationStatus should be set")
	require.NotNil(t, repStatus.PrimaryConnInfo, "PrimaryConnInfo should be set")
	require.NotEmpty(t, repStatus.PrimaryConnInfo.Host, "PrimaryConnInfo.Host should not be empty")

	// Verify we're receiving WAL (LastReceiveLsn is set when streaming)
	require.NotEmpty(t, repStatus.LastReceiveLsn, "LastReceiveLsn should not be empty when streaming")

	t.Logf("Replication verified: primary_host=%s, last_receive_lsn=%s",
		repStatus.PrimaryConnInfo.Host, repStatus.LastReceiveLsn)
}

// breakReplicationAndWrite clears primary_conninfo on the standby, then inserts
// a row on the primary that the standby does not receive, and returns the row's
// data value.
//
// The standby's own postgres monitor rewrites a cleared primary_conninfo from
// the consensus rule on its next tick (every 5s), without multiorch. When a tick
// lands before the last check here, the arrangement is tried again with a new
// row. A tick can still land after that check: the row then arrives without
// multiorch, which the caller's assertions accept.
func breakReplicationAndWrite(t *testing.T, primary, replica *shardsetup.MultipoolerClient, data string) string {
	t.Helper()
	const attempts = 5
	for attempt := 1; attempt <= attempts; attempt++ {
		row := fmt.Sprintf("%s_%d", data, attempt)
		ctx := utils.WithTimeout(t, 10*time.Second)

		// Clear primary_conninfo directly. The pooler-side RPCs (SetPrimary,
		// SetPrimaryConnInfo) all set the value rather than clearing it, and
		// StopReplication marks the pooler as refusing SetPrimary, so the only way
		// to break replication in a way multiorch repairs is to reset the GUC.
		_, err := replica.Pooler.ExecuteQuery(ctx, "ALTER SYSTEM RESET primary_conninfo", 0)
		require.NoError(t, err, "ALTER SYSTEM RESET primary_conninfo should succeed")
		_, err = replica.Pooler.ExecuteQuery(ctx, "SELECT pg_reload_conf()", 1)
		require.NoError(t, err, "pg_reload_conf should succeed")

		// The WAL receiver stops some time after the reload, and until then it
		// would still receive the row.
		if !waitReplicationOff(t, replica) {
			t.Logf("attempt %d: replication did not stop or was restored; breaking again", attempt)
			continue
		}
		before := queryValue(t, primary, "SELECT pg_current_wal_insert_lsn()")
		_, err = primary.Pooler.ExecuteQuery(ctx, fmt.Sprintf("INSERT INTO fix_replication_test (data) VALUES ('%s')", row), 0)
		require.NoError(t, err, "should be able to insert data on primary")

		// Compare WAL positions rather than look for the row: a row that is
		// missing may only be waiting for replay.
		noNewWAL := fmt.Sprintf("coalesce(pg_last_wal_receive_lsn() <= '%[1]s', true) AND pg_last_wal_replay_lsn() <= '%[1]s'", before)
		if queryValue(t, replica, "SELECT "+replicationOffSQL+" AND "+noNewWAL) != "t" {
			t.Logf("attempt %d: replication restored before the check; breaking again", attempt)
			continue
		}
		t.Logf("Replication broken; %q is on the primary only", row)
		return row
	}
	require.FailNow(t, "replication was restored before every check", "%d attempts", attempts)
	return ""
}

// replicationOffSQL is true on a standby that neither receives WAL nor is
// configured to.
const replicationOffSQL = "current_setting('primary_conninfo') = '' AND NOT EXISTS (SELECT FROM pg_stat_wal_receiver)"

// waitReplicationOff waits a short time for replicationOffSQL, and reports
// whether it became true.
func waitReplicationOff(t *testing.T, replica *shardsetup.MultipoolerClient) bool {
	t.Helper()
	deadline := time.Now().Add(utils.ScaleTimeout(2 * time.Second))
	for {
		if queryValue(t, replica, "SELECT "+replicationOffSQL) == "t" {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// queryValue runs a query that returns one value.
func queryValue(t *testing.T, client *shardsetup.MultipoolerClient, query string) string {
	t.Helper()
	result, err := client.Pooler.ExecuteQuery(utils.WithShortDeadline(t), query, 1)
	require.NoError(t, err, "query should succeed: %s", query)
	require.Len(t, result.Rows, 1, "query should return one row: %s", query)
	return string(result.Rows[0].Values[0])
}

// countRows counts the rows of fix_replication_test with the given data value.
func countRows(t *testing.T, client *shardsetup.MultipoolerClient, data string) (string, error) {
	t.Helper()
	result, err := client.Pooler.ExecuteQuery(utils.WithShortDeadline(t),
		fmt.Sprintf("SELECT COUNT(*) FROM fix_replication_test WHERE data = '%s'", data), 1)
	if err != nil {
		return "", err
	}
	return string(result.Rows[0].Values[0]), nil
}

// isReplicaInStandbyList checks if the replica is in the primary's synchronous standby list
func isReplicaInStandbyList(t *testing.T, primaryClient *shardsetup.MultipoolerClient, replicaName string) bool {
	t.Helper()

	ctx := utils.WithTimeout(t, 5*time.Second)

	statusResp, err := primaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	if err != nil {
		t.Logf("Status failed: %v", err)
		return false
	}

	if statusResp.Status == nil || statusResp.Status.PrimaryStatus == nil || statusResp.Status.PrimaryStatus.SyncReplicationConfig == nil {
		t.Log("Waiting for sync replication config...")
		return false
	}

	// Look for the replica in the standby list by Name
	// In shardsetup, standbys are identified by Name (e.g., "pooler-1", "pooler-2")
	for _, standbyID := range statusResp.Status.PrimaryStatus.SyncReplicationConfig.StandbyIds {
		if standbyID.Name == replicaName {
			t.Logf("Found replica %s in standby list", replicaName)
			return true
		}
	}

	t.Logf("Replica %s not yet in standby list, current standbys: %v",
		replicaName, statusResp.Status.PrimaryStatus.SyncReplicationConfig.StandbyIds)
	return false
}

// removeReplicaFromStandbyList removes the replica from the primary's synchronous standby list.
func removeReplicaFromStandbyList(t *testing.T, primaryClient *shardsetup.MultipoolerClient, replicaName string) {
	t.Helper()

	ctx := utils.WithTimeout(t, 10*time.Second)

	// Read the primary's current rule number for the CAS guard.
	statusResp, err := primaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err, "Status should succeed")
	currentRule := statusResp.GetConsensusStatus().GetCurrentPosition().GetPosition().GetDecision().GetRuleNumber()
	require.NotNil(t, currentRule, "primary must have a current rule number")

	// Use UpdateConsensusRule to remove the replica
	// In shardsetup, the ID uses Cell="test-cell" and Name=replicaName
	_, err = primaryClient.Consensus.UpdateConsensusRule(ctx, &multipoolermanagerdatapb.UpdateConsensusRuleRequest{
		Operation: multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_COHORT_REMOVE,
		StandbyIds: []*clustermetadatapb.ID{{
			Component: clustermetadatapb.ID_MULTIPOOLER,
			Cell:      "test-cell",
			Name:      replicaName,
		}},
		ExpectedOutgoingRule: currentRule,
	})
	require.NoError(t, err, "UpdateConsensusRule (remove) should succeed")
	t.Logf("Removed replica %s from standby list via RPC", replicaName)
}
