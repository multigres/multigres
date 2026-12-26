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

package tablegroup

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/constants"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestTableGroupCreationWithoutEtcd creates a tablegroup while etcd is down. The
// catalog accepts it, keeps it across a failover, and finishes it once etcd is back.
func TestTableGroupCreationWithoutEtcd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end tablegroup test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithMultigateway(),
		shardsetup.WithMultiadmin(),
		shardsetup.WithMultigatewayExtraArgs("--enable-tablegroup-ddl"),
		shardsetup.WithDatabase("postgres"),
	)
	defer cleanup()
	setup.StartMultiorchs(t.Context(), t)
	setup.WaitForMultigatewayQueryServing(t)

	setup.StopEtcd(t)
	createThroughGateway(t, setup, `CREATE TABLEGROUP commerce`)

	// A snapshot is served only once a quorum holds it.
	assert.Contains(t, catalogTableGroups(t, setup), "commerce")

	old := setup.PrimaryName
	setup.KillPostgres(t, old)
	setup.PrimaryName = shardsetup.WaitForNewPrimary(t, setup, old, utils.ScaleTimeout(60*time.Second))
	require.NotEqual(t, old, setup.PrimaryName)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Contains(c, catalogTableGroups(t, setup), "commerce")
	}, utils.ScaleTimeout(30*time.Second), 500*time.Millisecond, "the new primary lost the creation, or cannot serve its catalog")

	setup.RestartEtcd(t)
	primary := setup.NewPrimaryClient(t)
	defer primary.Close()
	// Asking for the same tablegroup again joins the creation in progress.
	created, err := primary.Manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
	require.NoError(t, err)
	require.NotEmpty(t, created.GetOperationId())

	// The provisioner reaches the catalog through etcd, so the new primary has to
	// register itself there first.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		registered, err := commonconsensus.FindRoutingPrimary(utils.WithShortDeadline(t), setup.TopoServer, &clustermetadatapb.ShardRef{
			Database: "postgres", TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard,
		})
		if assert.NoError(c, err) {
			assert.Equal(c, setup.PrimaryName, registered.GetId().GetName())
		}
	}, utils.ScaleTimeout(60*time.Second), 500*time.Millisecond, "the new primary never registered itself")
	tg := newProvisioner(t, setup).find(t, "commerce")
	require.NotNil(t, tg)
	setup.ProvisionTableGroup(t, tg, shardsetup.DefaultPoolersPerShard)
	require.Eventually(t, func() bool {
		return getOperation(t, primary.Manager, created.GetOperationId()).GetState() == multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE
	}, provisionTimeout, time.Second, "the creation never completed")
}

// catalogTableGroups asks the catalog primary for its snapshot and returns the names of
// its tablegroups, or nil if it does not answer.
func catalogTableGroups(t *testing.T, setup *shardsetup.ShardSetup) []string {
	t.Helper()
	primary := setup.NewPrimaryClient(t)
	defer primary.Close()
	resp, err := primary.Manager.GetShardingCatalog(utils.WithShortDeadline(t), &multipoolermanagerdatapb.GetShardingCatalogRequest{})
	if err != nil {
		t.Logf("the catalog primary did not answer: %v", err)
		return nil
	}
	return snapshotTableGroups(resp)
}
