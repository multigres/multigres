// Copyright 2025 Supabase, Inc.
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

// Package shardsetup provides shared test infrastructure for end-to-end tests of a single shard.
//
// # Overview
//
// This package provides a ShardSetup struct that manages the infrastructure for testing
// a PostgreSQL shard: multipoolers (pgctld + multipooler pairs) and optionally multiorch instances.
//
// # Usage
//
// To use this package, follow these steps:
//
// 1. Create a main_test.go file in your test package with TestMain:
//
//	package yourpackage
//
//	import (
//		"os"
//		"testing"
//
//		"github.com/multigres/multigres/go/test/endtoend/shardsetup"
//	)
//
//	var sharedSetup *shardsetup.ShardSetup
//
//	func TestMain(m *testing.M) {
//		exitCode := shardsetup.RunTestMain(m, func(t *testing.T) *shardsetup.ShardSetup {
//			sharedSetup = shardsetup.New(t,
//				shardsetup.WithMultipoolerCount(2), // primary + standby
//				shardsetup.WithMultiorchCount(0),   // no multiorch for basic tests
//			)
//			return sharedSetup
//		})
//		os.Exit(exitCode)
//	}
//
// 2. In your tests, use the shared setup:
//
//	func TestSomething(t *testing.T) {
//		sharedSetup.SetupTest(t) // Validates clean state and registers cleanup
//
//		// Your test code here
//		client := sharedSetup.NewPrimaryClient(t)
//		defer client.Close()
//		// ...
//	}
//
// # Naming Convention
//
// Multipooler instances are named by index:
//   - Index 0: "primary"
//   - Index 1: "standby"
//   - Index 2+: "standby2", "standby3", etc.
//
// Access instances by name:
//
//	setup.GetMultipoolerInstance("primary")
//	setup.GetMultipoolerInstance("standby")
//	setup.PrimaryMultipooler() // shorthand for GetMultipooler("primary")
//	setup.StandbyMultipooler() // shorthand for GetMultipooler("standby")
//
// # Test Isolation
//
// The SetupTest method provides test isolation:
//   - Validates all nodes are in expected clean state before test
//   - Registers cleanup handler to reset state after test
//   - Clean state means: terms=1, types=PRIMARY/REPLICA, GUCs reset, WAL replay active
//
// # Replication
//
// Standbys replicate from the primary from bootstrap on, and the poolers keep
// that replication configured from the consensus rule. Tests can pause WAL
// replay with WithPausedReplication, or stop a standby's WAL receiver with the
// StopReplication RPC, which the pooler respects until StartReplication.
//
// # Sharded clusters
//
// Every single-shard field and method above describes the catalog shard
// (default/0-inf). WithTableGroup (or AddTableGroup on an existing setup)
// creates tablegroups on the catalog primary and provisions their shards, kept
// apart in ShardSetup.TableGroups as ProvisionedShard values, each with its own
// poolers and a multiorch that runs for the life of the setup:
//
//	setup := shardsetup.New(t,
//		shardsetup.WithMultigatewayExtraArgs("--enable-tablegroup-ddl"),
//		shardsetup.WithTableGroup("commerce", "0-80", "80-inf"),
//	)
//	tbl := setup.CreateShardedTable(t,
//		"CREATE TABLE public.orders (id bigint PRIMARY KEY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce")
//	setup.InsertShardedRows(t, tbl, []string{"id"}, []any{int64(1)})
//	setup.WaitForGatewayRoutingVersion(t, tbl.RoutingVersion)
//
// CreateShardedTable creates the table through the gateway, as a client
// would, and drops it the same way when the test ends. See tablegroups.go for
// the clean-state rules of provisioned shards.
//
// # Stand-ins to remove
//
// Parts of the sharded cluster stand in for product features that do not
// exist yet. As each feature lands, simplify the matching part:
//
//   - Gateway routing to provisioned tablegroups: InsertShardedRows goes and
//     tests read and write sharded tables through the gateway. ShardForKey,
//     HashRoutingID and ProvisionedShard.PrimaryDB stay, to check which shard
//     each row landed on. In the shardedsetup smoke test, read public.orders
//     back through the gateway in TestShardedTableRowsLandOnTheirShards, and
//     extend TestGatewayServesTheDefaultTableGroup to a provisioned tablegroup.
//   - A provisioner the end-to-end tests can run: provision and
//     ProvisionTableGroup go, AddTableGroups waits on that provisioner, and
//     tablegroup/creation_test.go asserts its name instead of
//     ProvisionerName.
package shardsetup
