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

package migration

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The switch's point of no return is the DROP of a subscription detached from
// its slot. Against a real server: the detach keeps the slot on the
// publisher, a reattach resumes the link, the DROP of a detached
// subscription leaves the slot, and the slot is then dropped on its own.
func TestSourceSubscriptionDetach_RealPostgres(t *testing.T) {
	port := startTestPostgres(t, "wal_level = logical", "max_replication_slots = 10", "max_wal_senders = 10")
	ctx := context.Background()

	pub, err := pgx.Connect(ctx, pgDSN(port, "postgres", "postgres"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = pub.Close(ctx) })
	exec := func(conn *pgx.Conn, sqls ...string) {
		t.Helper()
		for _, sql := range sqls {
			_, err := conn.Exec(ctx, sql)
			require.NoError(t, err, sql)
		}
	}
	exec(pub,
		"CREATE TABLE t (id int PRIMARY KEY)",
		"CREATE PUBLICATION p FOR TABLE t",
		"SELECT pg_create_logical_replication_slot('mt_sub_9', 'pgoutput')",
		"CREATE DATABASE subdb",
	)
	sub, err := pgx.Connect(ctx, pgDSN(port, "postgres", "subdb"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sub.Close(ctx) })
	// The subscription starts disabled, attached to the slot made above, as a
	// subscription to its own server must.
	exec(sub,
		"CREATE TABLE t (id int PRIMARY KEY)",
		"CREATE SUBSCRIPTION mt_sub_9 CONNECTION '"+pgDSN(port, "postgres", "postgres")+"' PUBLICATION p WITH (connect = false, slot_name = 'mt_sub_9')",
	)

	src, err := newSource(ctx, infoOf(pgDSN(port, "postgres", "subdb")))
	require.NoError(t, err)
	t.Cleanup(src.close)

	state := func() (enabled bool, slot string) {
		t.Helper()
		require.NoError(t, sub.QueryRow(ctx, subscriptionSlotSQL, "mt_sub_9").Scan(&enabled, &slot))
		return enabled, slot
	}
	slotExists := func() bool {
		t.Helper()
		var n int
		require.NoError(t, pub.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'mt_sub_9'").Scan(&n))
		return n == 1
	}

	// A reattach enables a subscription that is attached but disabled.
	require.NoError(t, src.ReattachSubscription("mt_sub_9", "mt_sub_9"))
	enabled, slot := state()
	assert.True(t, enabled)
	assert.Equal(t, "mt_sub_9", slot)
	// A subscription made without connecting knows its tables once refreshed.
	exec(sub, "ALTER SUBSCRIPTION mt_sub_9 REFRESH PUBLICATION WITH (copy_data = false)")
	exec(pub, "INSERT INTO t VALUES (1)")
	require.Eventually(t, func() bool {
		var n int
		require.NoError(t, sub.QueryRow(ctx, "SELECT count(*) FROM t").Scan(&n))
		return n == 1
	}, 30*time.Second, 100*time.Millisecond, "the link streams")

	// The first two statements of DropSubscription ran, and the drop did not:
	// the slot is still there, and a reattach resumes the link from it.
	exec(sub, "ALTER SUBSCRIPTION mt_sub_9 DISABLE", "ALTER SUBSCRIPTION mt_sub_9 SET (slot_name = NONE)")
	require.True(t, slotExists())
	exec(pub, "INSERT INTO t VALUES (2)")
	require.NoError(t, src.ReattachSubscription("mt_sub_9", "mt_sub_9"))
	enabled, slot = state()
	assert.True(t, enabled)
	assert.Equal(t, "mt_sub_9", slot)
	require.Eventually(t, func() bool {
		var n int
		require.NoError(t, sub.QueryRow(ctx, "SELECT count(*) FROM t").Scan(&n))
		return n == 2
	}, 30*time.Second, 100*time.Millisecond, "the write made while detached arrives")

	// The full drop changes only the subscriber: the slot stays.
	require.NoError(t, src.DropSubscription("mt_sub_9"))
	exists, err := src.SubscriptionExists("mt_sub_9")
	require.NoError(t, err)
	assert.False(t, exists)
	assert.True(t, slotExists(), "the DROP of a detached subscription leaves the slot")
	require.NoError(t, src.ReattachSubscription("mt_sub_9", "mt_sub_9"), "a missing subscription is not an error")

	// The slot goes on its own, once its walsender has stopped, even in a
	// read-only session.
	exec(pub, "SET default_transaction_read_only = on")
	pubSrc := &source{ctx: ctx, conn: pub}
	require.Eventually(t, func() bool {
		require.NoError(t, pubSrc.DropReplicationSlot("mt_sub_9"))
		return !slotExists()
	}, 30*time.Second, 100*time.Millisecond)
	require.NoError(t, pubSrc.DropReplicationSlot("mt_sub_9"), "a missing slot is not an error")
}
