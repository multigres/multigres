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
//		shardsetup.WithMultigateway(),
//		shardsetup.WithTableGroup("commerce", "0-80", "80-inf"),
//	)
//	tbl := setup.RegisterShardedTable(t, "commerce", "public", "orders",
//		"CREATE TABLE public.orders (id bigint PRIMARY KEY)", []string{"id"}, "orders_hash")
//	setup.InsertShardedRows(t, tbl, []string{"id"}, []any{int64(1)})
//	setup.WaitForGatewayRoutingVersion(t, tbl.RoutingVersion)
//
// RegisterShardedTable writes the sharding catalog directly, standing in for
// table and shard-key DDL, and undoes its writes when the test ends. See
// tablegroups.go for the clean-state rules of provisioned shards.
//
// # Stand-ins to remove
//
// Parts of the sharded cluster stand in for product features that do not
// exist yet. As each feature lands, simplify the matching part:
//
//   - Table and shard-key DDL: RegisterShardedTable issues the DDL instead of
//     running CREATE TABLE on each shard primary and writing the catalog. The
//     direct-write section of sharded_tables.go (catalogTx,
//     registerShardedTableInCatalog, unregisterShardedTable) goes, and so do
//     its WaitForReplicasCaughtUp call and dropShardedTable; cleanup becomes
//     the DROP TABLE. Because the catalog primary publishes its own writes at
//     once, WaitForGatewayRoutingVersion returns without waiting out the 5s
//     catalog_state reread.
//   - Gateway routing to provisioned tablegroups: InsertShardedRows goes and
//     tests read and write sharded tables through the gateway. ShardForKey,
//     HashRoutingID and ProvisionedShard.PrimaryDB stay, to check which shard
//     each row landed on. In the shardedsetup smoke test, read public.orders
//     back through the gateway in TestShardedTableRowsLandOnTheirShards, and
//     extend TestGatewayServesTheDefaultTableGroup to a provisioned tablegroup.
//   - Moving the home tablegroup: writeHomeTableGroup
//     (home_tablegroup_test.go) writes catalog_state.home_tablegroup_id
//     directly, through catalogTx. Once an import moves the home, the test
//     drives the import instead.
//   - A provisioner the end-to-end tests can run: provision and
//     ProvisionTableGroup go, AddTableGroups waits on that provisioner, and
//     tablegroup/creation_test.go asserts its name instead of
//     ProvisionerName.
//
// One known difference from the product: catalogStore.write validates the routing
// snapshot inside its transaction and refuses a write that would leave it
// invalid, but RegisterShardedTable's direct write commits first and validates
// after. A registration that breaks a catalog rule therefore commits an invalid
// snapshot. The registering test fails, and the snapshot stays until its
// cleanup unregisters the table. Until then the catalog primary serves it,
// every gateway rejects it and keeps its cached snapshot (so
// WaitForGatewayRoutingVersion times out), and every product catalog write that
// validates, such as CreateTableGroup or DropTableGroup, fails, including those
// of other tests sharing the setup.
package shardsetup
