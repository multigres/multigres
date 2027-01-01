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

package reserved

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/fakepgserver"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
)

// inUseFor moves the start of the connection's current operation into the
// past, as if the operation had held the connection for d.
func inUseFor(pool *Pool, rc *Conn, d time.Duration) {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	rc.inUseSince = time.Now().Add(-d)
}

// TestStats_LongestInUse: the stat follows the connection that has been in use
// the longest, and a connection that has gone idle no longer counts.
func TestStats_LongestInUse(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	assert.Zero(t, pool.Stats().LongestInUse, "nothing is in use in an empty pool")

	older, olderDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	newer, newerDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	inUseFor(pool, older, time.Hour)
	inUseFor(pool, newer, time.Minute)

	stats := pool.Stats()
	assert.Equal(t, 2, stats.InUse)
	assert.Zero(t, stats.HeldForLife)
	assert.GreaterOrEqual(t, stats.LongestInUse, time.Hour)
	assert.Less(t, stats.LongestInUse, time.Hour+time.Minute)

	// The older one goes idle: the other is now the longest in use.
	olderDone()
	stats = pool.Stats()
	assert.GreaterOrEqual(t, stats.LongestInUse, time.Minute)
	assert.Less(t, stats.LongestInUse, 2*time.Minute)

	newerDone()
	assert.Zero(t, pool.Stats().LongestInUse, "nothing is in use once both are idle")

	// A new operation starts from zero: the earlier one is over.
	_, gotDone, err := pool.Get(t.Context(), older.ConnID())
	require.NoError(t, err)
	assert.Less(t, pool.Stats().LongestInUse, time.Minute)
	gotDone()
}

// TestStats_LongestInUse_NotExtendedByAWaitingLookup: the stat measures how
// long an operation has held its connection. A lookup that waits for that
// operation does not restart the clock, and the operation that follows starts
// its own.
func TestStats_LongestInUse_NotExtendedByAWaitingLookup(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	first, firstDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	inUseFor(pool, first, time.Hour)

	second := getAsync(t.Context(), pool, first.ConnID())
	waitForLockWaits(t, pool, 1)
	assert.GreaterOrEqual(t, pool.Stats().LongestInUse, time.Hour, "a waiting lookup must not restart the clock")

	firstDone()
	got := second.wait(t)
	require.NoError(t, got.err)
	stats := pool.Stats()
	assert.Equal(t, 1, stats.InUse)
	assert.Less(t, stats.LongestInUse, time.Minute, "the second operation has only just taken the connection")

	got.done()
	assert.Zero(t, pool.Stats().LongestInUse)
}

// TestStats_HeldForLife: a connection that has opted out of the inactivity
// timeout is in use for as long as it exists, by design. It is counted apart
// and does not show up as the longest in use.
func TestStats_HeldForLife(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	// What the pubsub listener does with its LISTEN connection.
	listen, _, err := pool.NewConn(t.Context(), nil, WithoutDone())
	require.NoError(t, err)
	listen.AddReservationReason(protoutil.ReasonListen)
	listen.SetInactivityTimeout(0)
	inUseFor(pool, listen, 24*time.Hour)

	repl, err := pool.NewLogicalReplicationConn(t.Context())
	require.NoError(t, err)
	defer repl.Release(ReleaseError, nil)
	inUseFor(pool, repl, 24*time.Hour)

	stats := pool.Stats()
	assert.Equal(t, 2, stats.InUse)
	assert.Equal(t, 2, stats.HeldForLife)
	assert.Zero(t, stats.LongestInUse)
	assert.Zero(t, pool.WarnLongInUse(t.Context()), "a connection held for life is never reported")

	// One ordinary operation next to them is what the stat reports.
	conn, connDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	inUseFor(pool, conn, time.Hour)

	stats = pool.Stats()
	assert.Equal(t, 3, stats.InUse)
	assert.Equal(t, 2, stats.HeldForLife)
	assert.GreaterOrEqual(t, stats.LongestInUse, time.Hour)
	assert.Less(t, stats.LongestInUse, 2*time.Hour)
	connDone()
}

// TestWarnLongInUse: a connection an operation has held for longer than the
// limit is reported once for that operation, and neither killed nor otherwise
// touched.
func TestWarnLongInUse(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()

	// Only this test's own WarnLongInUse calls log: the background killer of a
	// pool with manualKillTimeout does not tick during the test.
	var logs bytes.Buffer
	pool := NewPool(context.Background(), &PoolConfig{
		InactivityTimeout: manualKillTimeout,
		LongUseWarnAfter:  time.Minute,
		Logger:            slog.New(slog.NewTextHandler(&logs, nil)),
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig:   server.ClientConfig(),
			ConnPoolConfig: &connpool.Config{Capacity: 8, MaxIdleCount: 8},
		},
	})
	defer pool.Close()

	long, longDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	long.AddReservationReason(protoutil.ReasonTransaction)
	short, shortDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	idle, idleDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	idleDone()

	assert.Zero(t, pool.WarnLongInUse(t.Context()), "nothing has been in use for long yet")
	assert.Empty(t, logs.String())

	inUseFor(pool, long, 2*time.Minute)
	inUseFor(pool, short, 30*time.Second)

	assert.Equal(t, 1, pool.WarnLongInUse(t.Context()))
	logged := logs.String()
	assert.Contains(t, logged, "level=WARN")
	assert.Contains(t, logged, "reserved connection in use for a long time")
	assert.Contains(t, logged, "reservation_reasons=transaction")
	assert.Contains(t, logged, "warn_after=1m0s")
	assert.NotContains(t, logged, "conn_id="+idString(short), "a connection under the limit is not reported")
	assert.NotContains(t, logged, "conn_id="+idString(idle), "an idle connection is not reported")
	assert.Contains(t, logged, "conn_id="+idString(long))

	// Reported, not killed.
	stats := pool.Stats()
	assert.Equal(t, 3, stats.Active)
	assert.Zero(t, stats.KillCount)
	assert.Zero(t, stats.TimeoutCount)

	// The same operation is reported once.
	logs.Reset()
	assert.Zero(t, pool.WarnLongInUse(t.Context()))
	assert.Empty(t, logs.String())

	// A lookup that waits for the operation does not make it new.
	waiting := getAsync(t.Context(), pool, long.ConnID())
	waitForLockWaits(t, pool, 1)
	assert.Zero(t, pool.WarnLongInUse(t.Context()))

	// The operation ends and the waiting one takes the connection: a long
	// operation is reported again.
	longDone()
	got := waiting.wait(t)
	require.NoError(t, got.err)
	again := got.conn
	assert.Zero(t, pool.WarnLongInUse(t.Context()), "the new operation has only just started")
	inUseFor(pool, again, 2*time.Minute)
	assert.Equal(t, 1, pool.WarnLongInUse(t.Context()))
	got.done()
	shortDone()
}

// TestNewPool_LongUseWarnAfterDefault: zero selects the default.
func TestNewPool_LongUseWarnAfterDefault(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	pool := newInUseTestPool(t, server, manualKillTimeout)
	defer pool.Close()

	assert.Equal(t, 10*time.Minute, pool.config.LongUseWarnAfter)

	conn, connDone, err := pool.NewConn(t.Context(), nil)
	require.NoError(t, err)
	defer connDone()
	inUseFor(pool, conn, 9*time.Minute)
	assert.Zero(t, pool.WarnLongInUse(t.Context()))
	inUseFor(pool, conn, 11*time.Minute)
	assert.Equal(t, 1, pool.WarnLongInUse(t.Context()))
}

// idString renders a connection's ID the way the text log handler does.
func idString(rc *Conn) string {
	return slog.Int64Value(rc.ConnID()).String()
}
