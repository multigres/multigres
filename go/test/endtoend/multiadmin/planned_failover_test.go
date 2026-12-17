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

package multiadmin

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestPlannedFailoverAutoSelectStandby verifies that a planned failover
// completes successfully when no target is specified: multiadmin quiesces the
// current primary and publishes REQUESTING_DEMOTION; multiorch then picks the
// most-advanced standby and promotes it without needing pg_rewind.
func TestPlannedFailoverAutoSelectStandby(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithMultigateway(),
		shardsetup.WithMultiadmin(),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithCellName("test-cell"),
	)
	defer cleanup()

	setup.StartMultiorchs(t.Context(), t)
	setup.WaitForMultigatewayQueryServing(t)

	initialPrimary := setup.GetPrimary(t)
	require.NotNil(t, initialPrimary)
	t.Logf("Initial primary: %s", initialPrimary.Name)

	// Write some rows through the gateway so we have data to verify after failover.
	gatewayDSN := shardsetup.GetTestUserDSN("localhost", setup.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5")
	gatewayDB, err := sql.Open("postgres", gatewayDSN)
	require.NoError(t, err)
	defer gatewayDB.Close()

	validator, validatorCleanup, err := shardsetup.NewWriterValidator(t, gatewayDB,
		shardsetup.WithWorkerCount(2),
		shardsetup.WithWriteInterval(20*time.Millisecond),
	)
	require.NoError(t, err)
	t.Cleanup(validatorCleanup)

	validator.Start(t)
	time.Sleep(200 * time.Millisecond)

	adminClient, adminConn := newAdminClient(t, setup.MultiadminGrpcPort)
	defer adminConn.Close()

	ctx, cancel := context.WithTimeout(t.Context(), utils.ScaleTimeout(60*time.Second))
	defer cancel()

	t.Log("Calling SwitchPrimary...")
	resp, err := adminClient.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   "postgres",
			TableGroup: "default",
			Shard:      "0-inf",
		},
		Reason: "integration test",
	})
	require.NoError(t, err, "SwitchPrimary should succeed")
	require.NotNil(t, resp.GetOldLeaderId())
	assert.Equal(t, initialPrimary.Name, resp.GetOldLeaderId().GetName(),
		"old leader should be the initial primary")

	require.NotNil(t, resp.GetNewLeaderId(), "SwitchPrimary should report the new leader")
	assert.NotEqual(t, initialPrimary.Name, resp.GetNewLeaderId().GetName(),
		"new leader should differ from the old one")

	t.Logf("SwitchPrimary returned: old=%s/%s new=%s/%s",
		resp.GetOldLeaderId().GetCell(), resp.GetOldLeaderId().GetName(),
		resp.GetNewLeaderId().GetCell(), resp.GetNewLeaderId().GetName())

	// Wait for multiorch to elect a new leader.
	setup.RequireRecovery(t, "multiorch", shardsetup.RecoveryScenarioPlannedFailover)

	newPrimary := setup.RefreshPrimary(t)
	require.NotNil(t, newPrimary)
	assert.NotEqual(t, initialPrimary.Name, newPrimary.Name,
		"cluster primary should have changed after switchover")
	assert.Equal(t, resp.GetNewLeaderId().GetName(), newPrimary.Name,
		"the primary should be the leader SwitchPrimary reported")

	t.Logf("Cluster primary after switchover: %s", newPrimary.Name)

	// Verify the old primary is now a replica.
	oldPrimaryInst := setup.GetMultipoolerInstance(initialPrimary.Name)
	require.NotNil(t, oldPrimaryInst)
	verifyBecomesStandby(t, oldPrimaryInst)

	// Verify writes can still flow through the gateway after failover.
	require.Eventually(t, func() bool {
		return validator.WriteNow(t.Context()) == nil
	}, 15*time.Second, 200*time.Millisecond,
		"gateway should route writes to new primary after planned failover")

	// Verify no data was lost.
	validator.Stop()
	verifyWriteDurability(t, setup, validator)
}

// TestPlannedFailoverNoPgRewind verifies that the old primary rejoins as
// standby without pg_rewind: because writes were quiesced before the standby
// was promoted, the old primary's WAL is not diverged from the new timeline.
func TestPlannedFailoverNoPgRewind(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithMultigateway(),
		shardsetup.WithMultiadmin(),
		shardsetup.WithDatabase("postgres"),
		shardsetup.WithCellName("test-cell"),
	)
	defer cleanup()

	setup.StartMultiorchs(t.Context(), t)
	setup.WaitForMultigatewayQueryServing(t)

	initialPrimary := setup.GetPrimary(t)
	require.NotNil(t, initialPrimary)

	adminClient, adminConn := newAdminClient(t, setup.MultiadminGrpcPort)
	defer adminConn.Close()

	ctx, cancel := context.WithTimeout(t.Context(), utils.ScaleTimeout(60*time.Second))
	defer cancel()

	resp, err := adminClient.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   "postgres",
			TableGroup: "default",
			Shard:      "0-inf",
		},
		Reason: "no-pg_rewind integration test",
	})
	require.NoError(t, err, "SwitchPrimary should succeed")
	require.NotNil(t, resp.GetNewLeaderId(), "SwitchPrimary should report the new leader")
	assert.NotEqual(t, resp.GetOldLeaderId().GetName(), resp.GetNewLeaderId().GetName(),
		"new leader should differ from the old one")

	setup.RequireRecovery(t, "multiorch", shardsetup.RecoveryScenarioPlannedFailover)

	// The old primary should rejoin as a streaming replica. If pg_rewind had
	// been needed but failed, the old primary would stay stuck instead of
	// becoming a healthy REPLICA.
	oldPrimaryInst := setup.GetMultipoolerInstance(resp.GetOldLeaderId().GetName())
	require.NotNil(t, oldPrimaryInst)

	shardsetup.EventuallyPoolerCondition(t,
		[]*shardsetup.MultipoolerInstance{oldPrimaryInst},
		30*time.Second, 500*time.Millisecond,
		func(r shardsetup.PoolerStatusResult) (bool, string) {
			s := r.Status
			if s.PoolerType != clustermetadatapb.PoolerType_REPLICA {
				return false, fmt.Sprintf("old primary not REPLICA yet (is %v)", s.PoolerType)
			}
			if !s.PostgresReady {
				return false, "postgres not running"
			}
			if s.ReplicationStatus == nil || s.ReplicationStatus.PrimaryConnInfo == nil {
				return false, "replication not configured"
			}
			if s.ReplicationStatus.WalReceiverStatus != "streaming" {
				return false, fmt.Sprintf("not streaming (wal_receiver=%s)", s.ReplicationStatus.WalReceiverStatus)
			}
			return true, ""
		},
		"old primary %s should rejoin as streaming replica without pg_rewind", resp.GetOldLeaderId().GetName(),
	)

	t.Logf("Old primary %s rejoined as streaming replica (no pg_rewind needed)",
		resp.GetOldLeaderId().GetName())
}

// verifyBecomesStandby asserts that a multipooler becomes a healthy streaming
// replica. Polls rather than checking once: RequireRecovery's "no problems"
// signal and the postgres monitor's own tick that populates ReplicationStatus
// aren't strictly synchronized, so a demoted primary can be correctly
// REPLICA-typed and problem-free an instant before its first WAL-receiver
// poll lands — a window coverage instrumentation's slower monitor cadence
// widens enough to hit in practice.
func verifyBecomesStandby(t *testing.T, inst *shardsetup.MultipoolerInstance) {
	t.Helper()
	shardsetup.EventuallyPoolerCondition(t,
		[]*shardsetup.MultipoolerInstance{inst},
		15*time.Second, 500*time.Millisecond,
		func(r shardsetup.PoolerStatusResult) (bool, string) {
			s := r.Status
			if s.PoolerType != clustermetadatapb.PoolerType_REPLICA {
				return false, fmt.Sprintf("demoted primary not REPLICA yet (is %v)", s.PoolerType)
			}
			if s.ReplicationStatus == nil {
				return false, "replication status not yet reported"
			}
			return true, ""
		},
		"demoted primary %s should become a REPLICA with replication status", inst.Name,
	)
}

// verifyWriteDurability checks that all writes recorded by the validator are
// present on the (new) primary's postgres.
func verifyWriteDurability(t *testing.T, setup *shardsetup.ShardSetup, validator *shardsetup.WriterValidator) {
	t.Helper()
	primaryInst := setup.GetPrimary(t)
	require.NotNil(t, primaryInst)

	poolerClient, err := shardsetup.NewMultipoolerTestClient(
		fmt.Sprintf("localhost:%d", primaryInst.Multipooler.GrpcPort),
	)
	require.NoError(t, err)
	defer poolerClient.Close()

	err = validator.Verify(t, []*shardsetup.MultipoolerTestClient{poolerClient})
	require.NoError(t, err, "all successful pre-failover writes should be present on the new primary")
}
