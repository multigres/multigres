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

package reserved

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/fakepgserver"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/pgprotocol/scram"
	pgserver "github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/regular"
)

// fakeReplicationCredentialProvider is a test CredentialProvider that
// reports every role as having the REPLICATION attribute. Used to let
// fakepgserver accept replication-mode startup parameters.
type fakeReplicationCredentialProvider struct{}

func (fakeReplicationCredentialProvider) GetCredentials(_ context.Context, _, _ string) (*pgserver.Credentials, error) {
	return &pgserver.Credentials{
		Hash:              &scram.ScramHash{},
		IsReplicationRole: true,
	}, nil
}

func TestLogicalReplicationConfigAddsStartupParameter(t *testing.T) {
	base := client.Config{
		Parameters: map[string]string{"application_name": "multipooler", "other_param": "keep-me"},
	}

	cfg := logicalReplicationClientConfig(base, 42)

	assert.Equal(t, "database", cfg.Parameters["replication"])
	assert.Equal(t, "mg-replconn-42", cfg.Parameters["application_name"],
		"application_name must be tagged with the connection ID so replicationstats "+
			"can correlate pg_stat_replication rows back to this connection")
	assert.Equal(t, "keep-me", cfg.Parameters["other_param"],
		"other existing parameters must be preserved")

	assert.Equal(t, "multipooler", base.Parameters["application_name"], "must not mutate caller's config")
	_, baseHasReplication := base.Parameters["replication"]
	assert.False(t, baseHasReplication, "must not mutate caller's config")
}

func TestLogicalReplicationConfigHandlesNilParameters(t *testing.T) {
	base := client.Config{}

	cfg := logicalReplicationClientConfig(base, 7)

	assert.Equal(t, "database", cfg.Parameters["replication"])
	assert.Equal(t, "mg-replconn-7", cfg.Parameters["application_name"])
	assert.Nil(t, base.Parameters, "must not mutate caller's config")
}

func TestNewLogicalReplicationConnTagsReasonAndStartupParam(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})

	pool := newTestPool(t, server)
	defer pool.Close()

	conn, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)
	defer conn.Release(ReleaseError, nil) // Pooled wrapper has pool=nil → closes the underlying socket.

	assert.True(t, protoutil.HasLogicalReplicationReason(conn.RemainingReasons()),
		"replication conn must be tagged with ReasonLogicalReplication")
	assert.Equal(t, pgserver.ReplicationLogical, server.LastReplicationMode(),
		"replication=database must have been parsed by the server")
	assert.Equal(t, "mg-replconn-"+strconv.FormatInt(conn.ConnID(), 10), server.LastApplicationName(),
		"application_name must be tagged with this connection's ID for replicationstats correlation")
}

func TestNewLogicalReplicationConnMarksBackendTaintedAtAcquire(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})

	pool := NewPool(context.Background(), &PoolConfig{
		InactivityTimeout: 5 * time.Second,
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig:   server.ClientConfig(),
			ConnPoolConfig: &connpool.Config{Capacity: 1, MaxIdleCount: 1},
		},
	})
	defer pool.Close()

	conn, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)
	assert.Equal(t, pgserver.ReplicationLogical, server.LastReplicationMode())

	// ReleaseCommit does not prevent reuse by itself. The replacement normal
	// startup below proves the replication-mode backend was marked tainted when
	// it was acquired rather than relying on release-reason classification.
	conn.Release(ReleaseCommit, nil)
	assert.Equal(t, pgserver.ReplicationOff, server.LastReplicationMode())

	plain, _, err := pool.NewConn(context.Background(), nil)
	require.NoError(t, err)
	plain.Release(ReleaseCommit, nil)
}

func TestNewLogicalReplicationConnIsExemptFromIdleKiller(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})

	pool := newTestPool(t, server)
	defer pool.Close()

	conn, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)
	defer conn.Release(ReleaseError, nil)

	assert.Zero(t, conn.InactivityTimeout(),
		"replication conn must carry inactivityTimeout=0 so the idle killer skips it; "+
			"idle teardown is Postgres' wal_sender_timeout's job")
	assert.False(t, conn.IsTimedOut())
}

func TestNewLogicalReplicationConnBlocksWhenCapFull(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})

	pool := NewPool(context.Background(), &PoolConfig{
		InactivityTimeout: 5 * time.Second,
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig:   server.ClientConfig(),
			ConnPoolConfig: &connpool.Config{Capacity: 2, MaxIdleCount: 2},
		},
	})
	defer pool.Close()

	c1, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)
	c2, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)

	shortCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	c3, err := pool.NewLogicalReplicationConn(shortCtx)
	require.Error(t, err, "third replication conn must not be created while cap=2 is full")
	assert.Nil(t, c3)

	c1.Release(ReleaseError, nil)
	c4, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err, "releasing a slot must let a new replication conn through")
	defer c4.Release(ReleaseError, nil)
	defer c2.Release(ReleaseError, nil)
}

// TestNewLogicalReplicationConnDialFailureFreesSlot exercises the
// dial-failure cleanup branch in Pool.NewLogicalReplicationConn. With
// cap=1, we succeed once (and release), then arm the fake server to
// reject the next replication startup; the failed acquire must surface
// an error and must NOT leak the slot. The discriminator is the
// short-context third acquire: if the slot leaked, Get would block on
// the empty pool until the short context fires; if it was freed, the
// fresh dial succeeds well within the deadline.
func TestNewLogicalReplicationConnDialFailureFreesSlot(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})

	pool := NewPool(context.Background(), &PoolConfig{
		InactivityTimeout: 5 * time.Second,
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig:   server.ClientConfig(),
			ConnPoolConfig: &connpool.Config{Capacity: 1, MaxIdleCount: 1},
		},
	})
	defer pool.Close()

	// Baseline: first open succeeds and releases the slot back to the pool.
	ok, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)
	ok.Release(ReleaseError, nil)

	// Arm the one-shot: the next replication-mode startup will be
	// rejected at the rolreplication gate. The toggle auto-resets so
	// the third acquire below is unaffected.
	server.SetRejectNextReplicationStartup(true)

	bad, err := pool.NewLogicalReplicationConn(context.Background())
	require.Error(t, err, "dial failure must surface as an error")
	assert.Nil(t, bad)

	// If the slot leaked, the next acquire would block on Get until the
	// short context fires. Use a tight deadline so a regression here
	// fails fast and visibly rather than waiting on the default timeout.
	shortCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	recovered, err := pool.NewLogicalReplicationConn(shortCtx)
	require.NoError(t, err, "slot from failed dial must be freed")
	recovered.Release(ReleaseError, nil)
}

// TestNewLogicalReplicationConnDetachThenReleaseFreesSlot verifies the pooler's
// accounting survives the StreamReplication handoff: detaching the raw socket
// (and closing it externally, as the tunnel does) must not strand the cap slot.
// After Release the active counts return to zero and the slot is reclaimable.
func TestNewLogicalReplicationConnDetachThenReleaseFreesSlot(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})

	pool := NewPool(context.Background(), &PoolConfig{
		InactivityTimeout: 5 * time.Second,
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig:   server.ClientConfig(),
			ConnPoolConfig: &connpool.Config{Capacity: 1, MaxIdleCount: 1},
		},
	})
	defer pool.Close()

	conn, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, pool.Stats().Active)
	require.Equal(t, 1, pool.Stats().LogicalReplicationActive)

	// Simulate the tunnel handoff: detach the raw socket and close it ourselves,
	// exactly as the StreamReplication handler + byte tunnel do.
	raw, _, err := conn.Conn().RawConn().DetachConn()
	require.NoError(t, err)
	require.NoError(t, raw.Close())

	// Release must free the cap slot and clear the active counts even though the
	// socket was detached and closed out from under the pool.
	conn.Release(ReleaseError, nil)
	assert.Equal(t, 0, pool.Stats().Active, "a detached+released conn must not leak an active slot")
	assert.Equal(t, 0, pool.Stats().LogicalReplicationActive)

	// The freed slot must be reusable within a tight deadline; a leak would make
	// this block on the empty cap=1 pool until the short context fires.
	shortCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	c2, err := pool.NewLogicalReplicationConn(shortCtx)
	require.NoError(t, err, "slot from a detached+released conn must be reclaimable")
	c2.Release(ReleaseError, nil)
}

// TestNewLogicalReplicationConnDetachReleaseFreesExactlyOneSlot guards against a
// double-free: detaching the socket (so the tunnel owns/closes it) and then
// Release must release the cap semaphore exactly once. If it freed twice, the
// semaphore would be over-released and a second concurrent acquire would wrongly
// succeed past cap=1.
func TestNewLogicalReplicationConnDetachReleaseFreesExactlyOneSlot(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})

	pool := NewPool(context.Background(), &PoolConfig{
		InactivityTimeout: 5 * time.Second,
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig:   server.ClientConfig(),
			ConnPoolConfig: &connpool.Config{Capacity: 1, MaxIdleCount: 1},
		},
	})
	defer pool.Close()

	conn, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)
	raw, _, err := conn.Conn().RawConn().DetachConn()
	require.NoError(t, err)
	require.NoError(t, raw.Close())
	conn.Release(ReleaseError, nil)

	// Exactly one slot is available: the first acquire takes it...
	c1, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)
	defer c1.Release(ReleaseError, nil)

	// ...and a second must block (double-free would have over-released cap=1).
	shortCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	c2, err := pool.NewLogicalReplicationConn(shortCtx)
	require.Error(t, err, "cap slot was freed more than once: the semaphore is over-released")
	assert.Nil(t, c2)
}

func TestPoolStatsLogicalReplicationActive(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})
	server.SetNeverFail(true) // needed for the plain NewConn path

	pool := newTestPool(t, server)
	defer pool.Close()

	assert.Equal(t, 0, pool.Stats().LogicalReplicationActive)

	c1, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)
	c2, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)
	plain, _, err := pool.NewConn(context.Background(), nil)
	require.NoError(t, err)

	s := pool.Stats()
	assert.Equal(t, 2, s.LogicalReplicationActive, "only replication conns should be counted")
	assert.Equal(t, 3, s.Active, "Active still totals all reserved conns")

	c1.Release(ReleaseError, nil)
	s = pool.Stats()
	assert.Equal(t, 1, s.LogicalReplicationActive)

	c2.Release(ReleaseError, nil)
	plain.Release(ReleaseCommit, nil)
}

func TestNewLogicalReplicationConnAfterCloseReturnsErrPoolClosed(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})

	pool := newTestPool(t, server)
	pool.Close()

	_, err := pool.NewLogicalReplicationConn(context.Background())
	require.ErrorIs(t, err, connpool.ErrPoolClosed, "must be retryable by the manager's closed-pool path")
}

// TestServingDrainPreservesLogicalReplicationTunnel verifies the fix for the
// migration DEACTIVATE deadlock: a not-serving transition's reserved-connection
// drain must NOT count or force-close a logical-replication streaming tunnel. A
// streaming walsender is a read-only WAL producer, so the serving gate (which
// stops client writes to a subscriber-mode target) must leave it running — the
// migration drain barrier depends on the reverse stream surviving the gate. A
// normal reserved connection is still counted and force-closed.
func TestServingDrainPreservesLogicalReplicationTunnel(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)
	server.SetCredentialProvider(fakeReplicationCredentialProvider{})

	var reserveCalls, releaseCalls atomic.Int64
	pool := NewPool(context.Background(), &PoolConfig{
		InactivityTimeout: 5 * time.Second,
		RegularPoolConfig: &regular.PoolConfig{
			ClientConfig:   server.ClientConfig(),
			ConnPoolConfig: &connpool.Config{Capacity: 4, MaxIdleCount: 4},
		},
		OnReserve: func() { reserveCalls.Add(1) },
		OnRelease: func() { releaseCalls.Add(1) },
	})
	defer pool.Close()

	// A normal reserved connection IS tracked by the serving-drain counter.
	normal, _, err := pool.NewConn(context.Background(), nil)
	require.NoError(t, err)
	// A logical-replication tunnel is NOT tracked (read-only walsender).
	tunnel, err := pool.NewLogicalReplicationConn(context.Background())
	require.NoError(t, err)

	assert.Equal(t, int64(1), reserveCalls.Load(),
		"OnReserve must fire for the normal reserved conn but not the logical-replication tunnel")

	// The drain's kill goes for the normal conn only, never the tunnel. With
	// no admin pool here the kill cannot be confirmed, so the drain fails and
	// the normal conn stays reserved and counted: it is released only once its
	// backend is confirmed gone.
	killed, err := pool.KillAllForDrain(context.Background(), time.Second)
	assert.Equal(t, 1, killed, "only the normal reserved conn is a kill target")
	assert.ErrorContains(t, err, "admin pool not configured")

	stats := pool.Stats()
	assert.Equal(t, 2, stats.Active, "an unconfirmed kill keeps the normal conn reserved; the tunnel survives")
	assert.Equal(t, 1, stats.LogicalReplicationActive)
	assert.Zero(t, releaseCalls.Load(), "an unconfirmed kill releases nothing, so the drain still counts it")
	assert.Same(t, normal, pool.active[normal.ConnID()], "the normal conn is still in the pool")

	// The counter stays balanced: OnRelease fires for the normal conn only.
	normal.Release(ReleaseError, nil)
	assert.Equal(t, int64(1), releaseCalls.Load())
	tunnel.Release(ReleaseError, nil)
	assert.Equal(t, int64(1), releaseCalls.Load(),
		"releasing the exempt tunnel must not fire OnRelease")
}
