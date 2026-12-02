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

// Package endtoend contains integration tests for multigres components.
//
// Bootstrap test:
//   - TestBootstrapInitialization: Verifies multiorch automatically detects and bootstraps
//     uninitialized shards without manual intervention, including synchronous replication setup.
package multiorch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonbackup "github.com/multigres/multigres/go/common/backup"
	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/testtiming"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

func TestBootstrapInitialization(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end bootstrap test (short mode)")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end bootstrap test (no postgres binaries)")
	}

	// Create an isolated, uninitialized 3-node cluster using shardsetup
	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithoutInitialization(),
		shardsetup.WithDurabilityPolicy("AT_LEAST_2"),
	)
	defer cleanup()

	// Verify that no node has cohort members configured before multiorch starts.
	// Nodes may have auto-initialized (data directory created, postgres running),
	// but cohort membership (sync replication) is only configured by multiorch.
	for name, inst := range setup.Multipoolers {
		func() {
			client, err := shardsetup.NewMultipoolerClient(inst.Multipooler.GrpcPort)
			require.NoError(t, err, "should connect to %s", name)
			defer client.Close()

			ctx := utils.WithTimeout(t, 5*time.Second)
			status, err := client.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
			require.NoError(t, err, "should get status from %s", name)

			cohortMembers := commonconsensus.PossiblyUndecidedRule(status.GetConsensusStatus().GetCurrentPosition().GetPosition()).GetCohortMembers()
			t.Logf("Node %s Status: IsInitialized=%v, HasDataDirectory=%v, PostgresReady=%v, PostgresStatus=%s, PoolerType=%s, CohortMembers=%d",
				name, status.Status.IsInitialized, status.Status.HasDataDirectory,
				status.Status.PostgresReady, status.Status.PostgresStatus, status.Status.PoolerType,
				len(cohortMembers))

			// No node should have a cohort configured before multiorch starts
			require.Empty(t, cohortMembers, "Node %s should have no cohort members before multiorch", name)
			// No node should be primary before multiorch elects one
			require.NotEqual(t, multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY, status.Status.PostgresStatus, "Node %s should not be primary before multiorch", name)
			t.Logf("Node %s has no cohort members and is not primary (ready for multiorch to configure)", name)
		}()
	}

	// Create and start multiorch to trigger cohort initialization
	watchTargets := []string{"postgres/default/0-inf"}
	config := &shardsetup.SetupConfig{CellName: setup.CellName}
	mo, moCleanup := setup.CreateMultiorchInstance(t, "test-multiorch", watchTargets, config)
	require.NoError(t, mo.Start(t.Context(), t), "should start multiorch")
	t.Cleanup(moCleanup)

	// Wait for multiorch to bootstrap the shard: primary elected, both standbys
	// initialized and replicating, sync replication configured on primary.
	t.Log("Waiting for multiorch to bootstrap the shard...")
	primaryName := waitForShardReady(t, setup, 2, 60*time.Second)
	require.NotEmpty(t, primaryName, "Expected multiorch to bootstrap shard automatically")
	setup.PrimaryName = primaryName

	// Get primary instance for verification tests
	primary := setup.GetMultipoolerInstance(setup.PrimaryName)
	require.NotNil(t, primary, "Primary instance should exist")

	// The backup creator and elected primary can be different poolers (any node that wins
	// the backup lease creates the first backup), so check all pooler logs.
	t.Run("verify backup.attempt events", func(t *testing.T) {
		found := false
		for _, inst := range setup.Multipoolers {
			data, err := os.ReadFile(inst.Multipooler.LogFile)
			require.NoError(t, err)
			events := shardsetup.ParseEvents(t, bytes.NewReader(data))
			if shardsetup.HasEvent(events, "backup.attempt", "success") {
				found = true
				assert.True(t, shardsetup.HasEvent(events, "backup.attempt", "started"))
				break
			}
		}
		assert.True(t, found, "expected backup.attempt success event in at least one pooler log")
	})

	t.Run("verify restore.attempt events in standby logs", func(t *testing.T) {
		for name, inst := range setup.Multipoolers {
			if name == setup.PrimaryName {
				continue
			}
			// WaitForEvent handles the timing race: isInitialized() can return true
			// before restoreFromBackupLocked emits its success event.
			events := shardsetup.WaitForEvent(t, inst.Multipooler.LogFile,
				"restore.attempt", "success", 30*time.Second)
			assert.True(t, shardsetup.HasEvent(events, "restore.attempt", "started"),
				"expected restore.attempt started in standby %s log", name)
		}
	})

	t.Run("verify primary.promotion event in multiorch log", func(t *testing.T) {
		data, err := os.ReadFile(mo.LogFile)
		require.NoError(t, err)
		events := shardsetup.ParseEvents(t, bytes.NewReader(data))
		assert.True(t, shardsetup.HasEvent(events, "primary.promotion", "started"))
		assert.True(t, shardsetup.HasEvent(events, "primary.promotion", "success"))
	})

	// Verify bootstrap results
	t.Run("verify primary initialized", func(t *testing.T) {
		t.Logf("Primary node: %s", setup.PrimaryName)

		primaryClient := setup.NewPrimaryClient(t)
		defer primaryClient.Close()

		ctx := t.Context()

		// Verify primary term is set to 1 (bootstrap term)
		status, err := primaryClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
		require.NoError(t, err, "Should be able to get status from primary")
		require.NotNil(t, status.ConsensusStatus.GetTermRevocation(), "Primary should have consensus term")
		assert.Equal(t, int64(1), status.ConsensusStatus.GetTermRevocation().GetRevokedBelowTerm(), "Primary should be on term 1 after bootstrap")
		require.NotNil(t, status.Status.PrimaryStatus, "Primary should have primary status")
		assert.Equal(t, int64(1), leaderTerm(status.ConsensusStatus), "Primary term should be 1 after bootstrap")
		t.Logf("Primary %s: term=%d, primary_term=%d", setup.PrimaryName,
			status.ConsensusStatus.GetTermRevocation().GetRevokedBelowTerm(), leaderTerm(status.ConsensusStatus))

		// Verify multigres schema exists
		resp, err := primaryClient.Pooler.ExecuteQuery(ctx,
			"SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'multigres')", 1)
		require.NoError(t, err)
		require.Len(t, resp.Rows, 1)
		assert.Equal(t, "t", string(resp.Rows[0].Values[0]), "multigres schema should exist")
	})

	t.Run("verify standbys initialized", func(t *testing.T) {
		standbyCount := 0
		for name, inst := range setup.Multipoolers {
			if name == setup.PrimaryName {
				continue
			}
			client, err := shardsetup.NewMultipoolerClient(inst.Multipooler.GrpcPort)
			require.NoError(t, err)

			ctx := utils.WithTimeout(t, 5*time.Second)
			status, err := client.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
			require.NoError(t, err)
			if status.Status.IsInitialized && status.Status.PoolerType == clustermetadatapb.PoolerType_REPLICA {
				standbyCount++

				// Verify replica has primary_term = 0 (never been primary)
				assert.Equal(t, int64(0), leaderTerm(status.ConsensusStatus),
					"Standby %s should have primary_term=0 (never been primary)", name)

				t.Logf("Standby node: %s (pooler_type=%s, primary_term=%d)",
					name, status.Status.PoolerType, leaderTerm(status.ConsensusStatus))
			}
			client.Close()
		}
		// Should have at least 1 standby
		assert.GreaterOrEqual(t, standbyCount, 1, "Should have at least one standby")
	})

	t.Run("verify multigres internal tables exist", func(t *testing.T) {
		// Verify tables exist on all initialized nodes
		for name, inst := range setup.Multipoolers {
			verifyMultigresTables(t, name, inst.Multipooler.GrpcPort)
		}
	})

	t.Run("verify all nodes initialized", func(t *testing.T) {
		// All nodes should eventually be marked initialized after bootstrap.
		// We deliberately don't assert ConsensusStatus.TermRevocation.RevokedBelowTerm
		// here: under the Recruit/Promote/SetPrimary model that field is a per-pooler
		// revocation promise set by Recruit, and bootstrap only requires a Recruit
		// quorum (e.g. 2 of 3) — non-recruited members legitimately stay at term 0
		// while still being healthy cohort participants once SetPrimary brings them in.
		var allInstances []*shardsetup.MultipoolerInstance
		for _, inst := range setup.Multipoolers {
			allInstances = append(allInstances, inst)
		}
		shardsetup.EventuallyPoolerCondition(t, allInstances, 30*time.Second, 1*time.Second,
			func(r shardsetup.PoolerStatusResult) (bool, string) {
				if !r.Status.IsInitialized {
					return false, "not yet initialized"
				}
				return true, ""
			},
			"All nodes should be initialized after bootstrap",
		)
	})

	t.Run("verify rule history", func(t *testing.T) {
		primaryClient := setup.NewPrimaryClient(t)
		defer primaryClient.Close()

		ctx := t.Context()

		// Query rule_history table for the bootstrap promotion record.
		// TODO: Switch to requesting consensus status from the multipooler RPC once
		// ConsensusStatus is hooked up to RPCs; that will avoid the direct SQL query.
		resp, err := primaryClient.Pooler.ExecuteQuery(ctx, `
			SELECT coordinator_term, leader_id, coordinator_id, wal_position, reason,
			       array_to_json(cohort_members)::text, array_to_json(accepted_members)::text
			FROM multigres.rule_history
			WHERE event_type = 'promotion'
			ORDER BY coordinator_term DESC, leader_subterm DESC
			LIMIT 1
		`, 7)
		require.NoError(t, err, "should query rule_history")
		require.Len(t, resp.Rows, 1, "should have exactly one rule history promotion record")

		row := resp.Rows[0]
		termNumber := string(row.Values[0])
		leaderID := string(row.Values[1])
		coordinatorID := string(row.Values[2])
		walPosition := string(row.Values[3])
		reason := string(row.Values[4])
		cohortMembersJSON := string(row.Values[5])
		acceptedMembersJSON := string(row.Values[6])

		// Verify coordinator_term is 1
		assert.Equal(t, "1", termNumber, "coordinator_term should be 1 for initial bootstrap")

		// Verify leader_id matches primary name (format: cell_name)
		expectedLeaderID := fmt.Sprintf("%s_%s", setup.CellName, setup.PrimaryName)
		assert.Equal(t, expectedLeaderID, leaderID, "leader_id should match primary")

		// Verify coordinator_id matches the multiorch's cell_name format
		// The coordinator ID uses ClusterIDString which returns cell_name format
		expectedCoordinatorID := setup.CellName + "_test-multiorch"
		assert.Equal(t, expectedCoordinatorID, coordinatorID, "coordinator_id should match multiorch's cell_name format")

		// Verify WAL position is non-empty
		assert.NotEmpty(t, walPosition, "wal_position should be non-empty")

		assert.Equal(t, "ShardInit", reason, "reason should be 'ShardInit'")

		// Parse and verify cohort_members is a valid JSON array
		var cohortMembers []string
		err = json.Unmarshal([]byte(cohortMembersJSON), &cohortMembers)
		require.NoError(t, err, "cohort_members should be valid JSON array")
		assert.Contains(t, cohortMembers, expectedLeaderID, "cohort_members should contain leader")

		// Parse and verify accepted_members is a valid JSON array
		var acceptedMembers []string
		err = json.Unmarshal([]byte(acceptedMembersJSON), &acceptedMembers)
		require.NoError(t, err, "accepted_members should be valid JSON array")
		assert.Contains(t, acceptedMembers, expectedLeaderID, "accepted_members should contain leader")

		t.Logf("Rule history verified: term=%s, leader=%s, coordinator=%s, reason=%s",
			termNumber, leaderID, coordinatorID, reason)
	})

	t.Run("verify sync replication configured", func(t *testing.T) {
		primaryClient := setup.NewPrimaryClient(t)
		defer primaryClient.Close()

		ctx := t.Context()
		syncStandbyNames, err := shardsetup.QueryStringValue(ctx, primaryClient.Pooler, "SHOW synchronous_standby_names")
		require.NoError(t, err, "should query synchronous_standby_names")

		assert.NotEmpty(t, syncStandbyNames,
			"synchronous_standby_names should be configured for AT_LEAST_2 policy")
		t.Logf("synchronous_standby_names = %s", syncStandbyNames)

		// Verify it contains ANY keyword (postgres sync replication method for AT_LEAST_2 policy)
		assert.Contains(t, strings.ToUpper(syncStandbyNames), "ANY",
			"should use ANY method for AT_LEAST_2 policy")

		// Verify synchronous_commit is set to 'on'
		syncCommit, err := shardsetup.QueryStringValue(ctx, primaryClient.Pooler, "SHOW synchronous_commit")
		require.NoError(t, err, "should query synchronous_commit")
		assert.Equal(t, "on", syncCommit, "synchronous_commit should be 'on'")
	})

	t.Run("verify auto-restore on startup", func(t *testing.T) {
		// Find an initialized standby
		var standbyName string
		var standbyInst *shardsetup.MultipoolerInstance
		for name, inst := range setup.Multipoolers {
			if name == setup.PrimaryName {
				continue
			}
			client, err := shardsetup.NewMultipoolerClient(inst.Multipooler.GrpcPort)
			require.NoError(t, err)

			ctx := utils.WithTimeout(t, 5*time.Second)
			status, err := client.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
			client.Close()

			if err == nil && status.Status.IsInitialized && status.Status.PoolerType == clustermetadatapb.PoolerType_REPLICA {
				standbyName = name
				standbyInst = inst
				break
			}
		}
		require.NotEmpty(t, standbyName, "Should have at least one initialized standby")
		t.Logf("Selected standby for auto-restore test: %s", standbyName)

		// Stop multipooler
		standbyInst.Multipooler.TerminateGracefully(t.Logf, 5*time.Second)

		// Stop postgres via pgctld
		standbyInst.Pgctld.StopPostgres(t)

		// Remove pg_data directory to simulate complete data loss
		pgDataDir := filepath.Join(standbyInst.Pgctld.PoolerDir, "pg_data")
		err := os.RemoveAll(pgDataDir)
		require.NoError(t, err, "Should remove pg_data directory")
		t.Logf("Removed pg_data directory: %s", pgDataDir)

		// Restart multipooler (should auto-restore from backup)
		require.NoError(t, standbyInst.Multipooler.Start(t.Context(), t), "Should restart multipooler")
		t.Logf("Restarted multipooler for %s (should auto-restore)", standbyName)

		// Wait for multipooler to be ready
		shardsetup.WaitForManagerReady(t, standbyInst.Multipooler)

		// Wait for auto-restore to complete. We don't assert
		// ConsensusStatus.TermRevocation.RevokedBelowTerm > 0 here: a
		// freshly-restored standby that joins via SetPrimary/FixReplication never
		// makes a revocation promise (Recruit isn't called on join), so term=0
		// is the expected steady state for it.
		const autoRestoreTimeout = 15 * time.Second
		restoreStart := time.Now()
		shardsetup.EventuallyPoolerCondition(t,
			[]*shardsetup.MultipoolerInstance{standbyInst}, autoRestoreTimeout, 1*time.Second,
			func(r shardsetup.PoolerStatusResult) (bool, string) {
				if !r.Status.IsInitialized {
					return false, "not yet initialized"
				}
				if !r.Status.PostgresReady {
					return false, "postgres not running"
				}
				return true, ""
			},
			"auto-restore should complete within timeout",
		)
		testtiming.Record(t, "standby auto-restore", time.Since(restoreStart), utils.ScaleTimeout(autoRestoreTimeout))

		// Verify final state
		client, err := shardsetup.NewMultipoolerClient(standbyInst.Multipooler.GrpcPort)
		require.NoError(t, err)
		defer client.Close()

		ctx := utils.WithTimeout(t, 5*time.Second)
		status, err := client.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
		require.NoError(t, err)

		assert.True(t, status.Status.IsInitialized, "Standby should be initialized after auto-restore")
		assert.True(t, status.Status.HasDataDirectory, "Standby should have data directory after auto-restore")
		assert.True(t, status.Status.PostgresReady, "PostgreSQL should be running after auto-restore")
		assert.Equal(t, multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY, status.Status.PostgresStatus, "Should be in standby role after auto-restore")

		t.Logf("Auto-restore succeeded: IsInitialized=%v, HasDataDirectory=%v, PostgresReady=%v, ServerStatus=%s",
			status.Status.IsInitialized, status.Status.HasDataDirectory,
			status.Status.PostgresReady, status.Status.PostgresStatus)

		waitForStreaming := func() {
			require.Eventually(t, func() bool {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				v, err := shardsetup.QueryStringValue(ctx, client.Pooler, "SELECT status FROM pg_stat_wal_receiver")
				return err == nil && v == "streaming"
			}, 30*time.Second, 250*time.Millisecond)
		}
		waitForStreaming()
		standbyInst.Multipooler.TerminateGracefully(t.Logf, 5*time.Second)
		standbyInst.Pgctld.StopPostgres(t)
		poolerDir := standbyInst.Pgctld.PoolerDir
		passfile := filepath.Join(poolerDir, "replication.pgpass")
		legacy := filepath.Join(poolerDir, "pgbackrest", "pgpass")
		autoConf := filepath.Join(pgDataDir, "postgresql.auto.conf")
		before, err := os.ReadFile(autoConf)
		require.NoError(t, err)
		require.True(t, bytes.Contains(before, []byte(passfile)))
		require.NoError(t, os.WriteFile(autoConf, bytes.ReplaceAll(before, []byte(passfile), []byte(legacy)), 0o600))
		require.NoError(t, os.Remove(passfile))
		require.NoFileExists(t, legacy)
		// The retained standby has no usable passfile until the restarted
		// manager rewrites primary_conninfo and restores the SCRAM credential.
		require.NoError(t, standbyInst.Multipooler.Start(t.Context(), t))
		waitForStreaming()
		info, err := os.Stat(passfile)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		after, err := os.ReadFile(autoConf)
		require.NoError(t, err)
		require.True(t, bytes.Contains(after, []byte(passfile)))
		require.False(t, bytes.Contains(after, []byte(legacy)))
	})

	t.Run("verify archive_command config on all nodes", func(t *testing.T) {
		// Verify each postmaster uses the WAL socket wrapper.
		for name, inst := range setup.Multipoolers {
			// Read postgresql.auto.conf
			autoConfPath := filepath.Join(inst.Pgctld.PoolerDir, "pg_data", "postgresql.auto.conf")
			content, err := os.ReadFile(autoConfPath)
			require.NoError(t, err, "Should read postgresql.auto.conf on %s", name)

			autoConfStr := string(content)

			// Verify archive_mode is enabled (we write it with quotes to match PostgreSQL's normalized format)
			assert.Contains(t, autoConfStr, "archive_mode = 'on'",
				"Node %s should have archive_mode enabled", name)

			assert.Contains(t, autoConfStr, "archive_command = '"+commonbackup.ArchiveWALCommand+"'",
				"Node %s should use the local sidecar WAL wrapper", name)
		}
	})
}

// leaderTerm returns the coordinator term of cs's decided rule if cs names
// itself as leader, else 0. Mirrors the semantics of the now-removed
// commonconsensus.LeaderTerm.
func leaderTerm(cs *clustermetadatapb.ConsensusStatus) int64 {
	if commonconsensus.SelfConsensusRole(cs) != commonconsensus.ConsensusRoleLeader {
		return 0
	}
	return commonconsensus.PossiblyUndecidedRule(cs.GetCurrentPosition().GetPosition()).GetRuleNumber().GetCoordinatorTerm()
}

// verifyMultigresTables checks that multigres internal tables exist on an initialized node.
// Skips uninitialized nodes.
func verifyMultigresTables(t *testing.T, name string, grpcPort int) {
	t.Helper()

	client, err := shardsetup.NewMultipoolerClient(grpcPort)
	if err != nil {
		return
	}
	defer client.Close()

	ctx := utils.WithShortDeadline(t)

	status, err := client.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	if err != nil || !status.Status.IsInitialized {
		return
	}

	// Check heartbeat table exists
	resp, err := client.Pooler.ExecuteQuery(ctx, `
		SELECT EXISTS (
			SELECT FROM information_schema.tables
			WHERE table_schema = 'multigres' AND table_name = 'heartbeat'
		)
	`, 1)
	if err != nil {
		t.Errorf("Failed to query heartbeat table on %s: %v", name, err)
		return
	}
	if string(resp.Rows[0].Values[0]) != "t" {
		t.Errorf("Heartbeat table should exist on %s", name)
	}

	t.Logf("Verified multigres tables exist on %s (pooler_type=%s)", name, status.Status.PoolerType)
}
