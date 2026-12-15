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

// Package shardedsetup is the smoke test of shardsetup's sharded cluster: a
// catalog shard plus provisioned tablegroups, shared by the package's tests.
package shardedsetup

import (
	"os"
	"testing"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
)

// commerce has three poolers per shard so a shard keeps a quorum under the
// default AT_LEAST_2 policy after losing its primary. customer exercises
// composing a second tablegroup with the default pooler count.
var setupManager = shardsetup.NewSharedSetupManager(func(t *testing.T) *shardsetup.ShardSetup {
	return shardsetup.New(t,
		// Sharded tables are created through the gateway, which takes their
		// statements only with tablegroup DDL enabled.
		shardsetup.WithMultigatewayExtraArgs("--enable-tablegroup-ddl"),
		shardsetup.WithTableGroupSpec(shardsetup.TableGroupSpec{
			Name: "commerce", Shards: []string{"0-80", "80-inf"}, PoolersPerShard: 3,
		}),
		shardsetup.WithTableGroup("customer", "0-40", "40-80", "80-inf"),
	)
})

func TestMain(m *testing.M) {
	exitCode := shardsetup.RunTestMain(m)
	if exitCode != 0 {
		setupManager.DumpLogs()
	}
	setupManager.Cleanup()
	os.Exit(exitCode) //nolint:forbidigo // TestMain() is allowed to call os.Exit
}

// getSharedSetup returns the package's cluster, validated clean for the test.
func getSharedSetup(t *testing.T) *shardsetup.ShardSetup {
	t.Helper()
	setup := setupManager.Get(t)
	setup.SetupTest(t)
	return setup
}
