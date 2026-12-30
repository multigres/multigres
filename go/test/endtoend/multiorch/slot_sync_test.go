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
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestSlotSyncPropagatesFailoverSlot verifies the slot-based physical-replication
// machinery end to end against real PostgreSQL: with
// --enable-slot-based-replication on, a failover logical slot created on the
// primary is copied to the standby by PostgreSQL's native slot-sync worker and
// becomes failover-ready there (synced, not temporary, not invalidated).
//
// This is the foundation the durable slot-creation barrier (multipooler) and
// slot-aware leader appointment (multiorch) build on: both assume that with the
// flag on, a failover slot actually propagates and persists on standbys. It
// exercises the full flag-gated path — the primary's per-follower physical slot,
// the standby's primary_slot_name + hot_standby_feedback + sync_replication_slots
// — without the gateway or the barrier in the way, so a failure here localizes to
// the machinery rather than the barrier logic layered on top.
func TestSlotSyncPropagatesFailoverSlot(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end slot-sync test (short mode)")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end slot-sync test (no postgres binaries)")
	}

	// Primary + one standby, synchronous durability, slot-based replication on so
	// the primary creates the follower's physical slot and the standby enables
	// primary_slot_name + hot_standby_feedback + sync_replication_slots.
	setup, cleanup := shardsetup.NewIsolated(
		t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithoutInitialization(),
		shardsetup.WithDurabilityPolicy("AT_LEAST_2"),
		shardsetup.WithMultipoolerExtraArgs("--enable-slot-based-replication=true"),
	)
	defer cleanup()

	// Start multiorch to bootstrap: elect a primary, recruit the standby, and
	// configure sync replication and (with the flag on) the slot machinery.
	watchTargets := []string{"postgres/default/0-inf"}
	config := &shardsetup.SetupConfig{CellName: setup.CellName}
	mo, moCleanup := setup.CreateMultiorchInstance(t, "test-multiorch", watchTargets, config)
	require.NoError(t, mo.Start(t.Context(), t), "should start multiorch")
	t.Cleanup(moCleanup)

	primaryName := waitForShardReady(t, setup, 1, 60*time.Second)
	require.NotEmpty(t, primaryName, "multiorch should bootstrap the shard")

	primary := setup.Multipoolers[primaryName]
	var standby *shardsetup.MultipoolerInstance
	var standbyName string
	for name, inst := range setup.Multipoolers {
		if name != primaryName {
			standby, standbyName = inst, name
			break
		}
	}
	require.NotNil(t, standby, "expected a standby distinct from the primary")

	// Create a failover logical slot on the primary. A failover subscription uses
	// pgoutput; here we use test_decoding so the test can act as a self-contained
	// consumer via pg_logical_slot_get_changes. Slot-sync is plugin-agnostic, so
	// this exercises the same machinery a pgoutput subscription relies on. A small
	// table gives the consumer real changes to decode.
	primaryDB := connectToPostgres(t, filepath.Join(primary.Pgctld.PoolerDir, "pg_sockets"), primary.Pgctld.PgPort)
	defer primaryDB.Close()

	const slot = "mg_e2e_failover"
	execCtx := utils.WithTimeout(t, 10*time.Second)
	_, err := primaryDB.ExecContext(execCtx,
		"SELECT pg_create_logical_replication_slot($1, 'test_decoding', false, false, true)", slot)
	require.NoError(t, err, "create failover logical slot on primary %s", primaryName)
	_, err = primaryDB.ExecContext(execCtx, "CREATE TABLE IF NOT EXISTS mg_e2e_probe (id bigint)")
	require.NoError(t, err, "create probe table on primary %s", primaryName)

	// The native slot-sync worker on the standby copies the slot and, once the
	// standby has caught up, persists it — at which point it is failover-ready.
	//
	// A never-consumed slot keeps its catalog_xmin frozen at creation while the
	// standby's catalog horizon creeps forward, and slot-sync refuses to persist a
	// slot whose catalog_xmin is behind the standby. So the test behaves like a
	// normal consumer, advancing the slot until it overtakes that horizon — see
	// advanceSlotPastStandbyHorizon. Once synced, the standby's own slot holds
	// catalog_xmin and it stays failover-ready.
	standbyDB := connectToPostgres(t, filepath.Join(standby.Pgctld.PoolerDir, "pg_sockets"), standby.Pgctld.PgPort)
	defer standbyDB.Close()

	require.Eventually(t, func() bool {
		if !advanceSlotPastStandbyHorizon(t, primaryDB, "INSERT INTO mg_e2e_probe VALUES (1)", slot) {
			return false
		}
		return slotIsFailoverReady(t, standbyDB, slot)
	}, slotSyncTimeout, 1*time.Second,
		"failover slot %q should become failover-ready on standby %s via native slot-sync", slot, standbyName)
}

// TestSlotSyncPropagatesAutoMarkedFailoverSlot is the end-to-end proof of the
// auto-marking feature through the full stack: a client creates a plain,
// non-failover logical slot through the multigateway (feature on), the gateway
// injects FAILOVER into the CREATE_REPLICATION_SLOT before it reaches postgres,
// and the resulting failover slot on the primary is propagated to the standby by
// native slot-sync until it is failover-ready — all without the client asking
// for failover. It ties the gateway rewrite (unit-tested in the multigateway
// handler) to the slot-sync machinery (TestSlotSyncPropagatesFailoverSlot) in one
// path: create-through-gateway → auto-marked on primary → synced on standby.
func TestSlotSyncPropagatesAutoMarkedFailoverSlot(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping end-to-end auto-mark slot-sync test (short mode)")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end auto-mark slot-sync test (no postgres binaries)")
	}

	// Primary + one standby with slot-based replication on, plus a multigateway
	// that also has the feature on so it auto-marks non-failover logical slots.
	setup, cleanup := shardsetup.NewIsolated(
		t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithoutInitialization(),
		shardsetup.WithDurabilityPolicy("AT_LEAST_2"),
		shardsetup.WithMultipoolerExtraArgs("--enable-slot-based-replication=true"),
		shardsetup.WithMultigatewayExtraArgs("--enable-slot-based-replication=true"),
	)
	defer cleanup()

	watchTargets := []string{"postgres/default/0-inf"}
	config := &shardsetup.SetupConfig{CellName: setup.CellName}
	mo, moCleanup := setup.CreateMultiorchInstance(t, "test-multiorch", watchTargets, config)
	require.NoError(t, mo.Start(t.Context(), t), "should start multiorch")
	t.Cleanup(moCleanup)

	primaryName := waitForShardReady(t, setup, 1, 60*time.Second)
	require.NotEmpty(t, primaryName, "multiorch should bootstrap the shard")

	// Under WithoutInitialization the gateway starts before bootstrap, so wait
	// until it has discovered the freshly promoted primary and can route.
	setup.WaitForMultigatewayQueryServing(t)

	primary := setup.Multipoolers[primaryName]
	var standby *shardsetup.MultipoolerInstance
	var standbyName string
	for name, inst := range setup.Multipoolers {
		if name != primaryName {
			standby, standbyName = inst, name
			break
		}
	}
	require.NotNil(t, standby, "expected a standby distinct from the primary")

	primaryDB := connectToPostgres(t, filepath.Join(primary.Pgctld.PoolerDir, "pg_sockets"), primary.Pgctld.PgPort)
	defer primaryDB.Close()
	standbyDB := connectToPostgres(t, filepath.Join(standby.Pgctld.PoolerDir, "pg_sockets"), standby.Pgctld.PgPort)
	defer standbyDB.Close()

	execCtx := utils.WithTimeout(t, 10*time.Second)
	_, err := primaryDB.ExecContext(execCtx, "CREATE TABLE IF NOT EXISTS mg_e2e_automark_probe (id bigint)")
	require.NoError(t, err, "create probe table on primary %s", primaryName)

	const slot = "mg_e2e_automark"

	// Create the logical slot THROUGH the gateway with NO failover option. With
	// the feature on the gateway rewrites the command to inject FAILOVER, so the
	// slot is born a failover slot on the primary without the client asking.
	gwConn := dialGatewayReplicationConn(t, setup)
	createCtx := utils.WithTimeout(t, 15*time.Second)
	_, err = gwConn.Query(createCtx, fmt.Sprintf(
		"CREATE_REPLICATION_SLOT %s LOGICAL test_decoding (SNAPSHOT 'nothing')", slot,
	))
	require.NoError(t, err, "create (auto-marked) logical slot through gateway")
	require.NoError(t, gwConn.Close(), "close gateway replication connection")

	// The gateway auto-marked it: on the primary the slot is a persistent
	// failover slot even though the command carried no FAILOVER option.
	var temporary, failover bool
	qctx := utils.WithTimeout(t, 5*time.Second)
	require.NoError(t, primaryDB.QueryRowContext(qctx,
		"SELECT temporary, failover FROM pg_replication_slots WHERE slot_name = $1", slot).Scan(&temporary, &failover))
	require.False(t, temporary, "auto-marked slot must be persistent")
	require.True(t, failover, "gateway must inject FAILOVER for a non-failover CREATE_REPLICATION_SLOT")

	// Native slot-sync then propagates it to the standby until it is
	// failover-ready (same drain technique as TestSlotSyncPropagatesFailoverSlot:
	// write + drain to advance catalog_xmin past the standby's horizon).
	require.Eventually(t, func() bool {
		if !advanceSlotPastStandbyHorizon(t, primaryDB, "INSERT INTO mg_e2e_automark_probe VALUES (1)", slot) {
			return false
		}
		return slotIsFailoverReady(t, standbyDB, slot)
	}, slotSyncTimeout, 1*time.Second,
		"auto-marked failover slot %q should become failover-ready on standby %s via native slot-sync", slot, standbyName)
}

// slotSyncTimeout bounds the wait for a failover slot to become failover-ready
// on the standby. It covers two clocks that are not the test's to control: the
// drain cycle that advances the slot past the standby's catalog horizon, and
// the slot-sync worker's own naptime, which doubles from 200ms towards 30s
// every time it wakes and finds nothing it can sync.
const slotSyncTimeout = 60 * time.Second

// advanceSlotPastStandbyHorizon runs one consumer-like cycle on the primary:
// write a row, log a standby snapshot, then drain the slot. It reports whether
// the cycle completed; a failed step is transient and the caller polls again.
//
// Draining with pg_logical_slot_get_changes, rather than
// pg_replication_slot_advance, is what a real subscriber does: it advances
// catalog_xmin over the changes actually received instead of skipping past
// undelivered ones.
//
// The standby snapshot is the step that is easy to leave out, and leaving it
// out is what made this wait flaky. A logical slot's catalog_xmin only moves to
// a consistent point the decoder reached, and those points come from
// XLOG_RUNNING_XACTS records, which the background writer emits at most every
// 15 seconds. Without a fresh one, a drain decodes the new row but leaves
// catalog_xmin where it was; slot-sync keeps refusing the slot as behind the
// standby, and each refusal doubles its naptime. The two clocks then have to
// line up inside the test's budget. Logging a snapshot every cycle lets the
// next drain advance catalog_xmin at once, so the sync lands while the worker
// is still waking quickly.
func advanceSlotPastStandbyHorizon(t *testing.T, primaryDB *sql.DB, insert, slot string) bool {
	t.Helper()
	ctx := utils.WithTimeout(t, 5*time.Second)
	if _, err := primaryDB.ExecContext(ctx, insert); err != nil {
		return false
	}
	if _, err := primaryDB.ExecContext(ctx, "SELECT pg_log_standby_snapshot()"); err != nil {
		return false
	}
	if _, err := primaryDB.ExecContext(ctx,
		"SELECT count(*) FROM pg_logical_slot_get_changes($1, NULL, NULL)", slot); err != nil {
		return false
	}
	return true
}

// slotIsFailoverReady reports whether the standby holds the slot as a synced,
// persistent, valid one: what a failover needs to find there.
func slotIsFailoverReady(t *testing.T, standbyDB *sql.DB, slot string) bool {
	t.Helper()
	ctx := utils.WithTimeout(t, 5*time.Second)
	var ready bool
	// sql.ErrNoRows until the slot has synced across; keep polling.
	if err := standbyDB.QueryRowContext(ctx,
		`SELECT synced AND NOT temporary AND invalidation_reason IS NULL
		   FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&ready); err != nil {
		return false
	}
	return ready
}

// dialGatewayReplicationConn opens a `replication=database` connection through
// the multigateway PG port, the path that triggers the gateway's auto-marking
// rewrite. Mirrors the helper of the same name in the shardsetup package's
// replication-stream tests (unexported there, so reimplemented here).
func dialGatewayReplicationConn(t *testing.T, setup *shardsetup.ShardSetup) *client.Conn {
	t.Helper()
	ctx := utils.WithTimeout(t, 15*time.Second)
	cfg := client.Config{
		Host:        "localhost",
		Port:        setup.MultigatewayPgPort,
		User:        shardsetup.DefaultTestUser,
		Password:    shardsetup.TestPostgresPassword,
		Database:    "postgres",
		DialTimeout: 10 * time.Second,
		Parameters:  map[string]string{"replication": "database"},
	}
	conn, err := client.Connect(ctx, ctx, &cfg)
	require.NoError(t, err, "open replication-mode connection through gateway")
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
