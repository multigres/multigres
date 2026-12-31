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

package connpoolmanager

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/fakepgserver"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multipooler/internal/connstate"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/reserved"
)

// newTestUserPool creates a UserPool configured for testing with the given fake server.
func newTestUserPool(t *testing.T, server *fakepgserver.Server) *UserPool {
	t.Helper()

	ctx := context.Background()
	config := &UserPoolConfig{
		ClientConfig: server.ClientConfig(),
		AdminPool:    nil, // Not needed for basic tests
		RegularPoolConfig: &connpool.Config{
			Capacity:     4,
			MaxIdleCount: 4,
		},
		ReservedPoolConfig: &connpool.Config{
			Capacity:     4,
			MaxIdleCount: 4,
		},
		ReservedInactivityTimeout: 5 * time.Second,
	}

	pool, err := NewUserPool(ctx, config)
	require.NoError(t, err)
	return pool
}

func TestUserPool_Username(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()

	// Verify username matches the client config.
	assert.Equal(t, server.ClientConfig().User, pool.Username())
}

func TestUserPool_GetRegularConn(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()

	ctx := context.Background()

	// Get a regular connection.
	conn, err := pool.GetRegularConn(ctx)
	require.NoError(t, err)
	require.NotNil(t, conn)

	// Verify connection is working.
	assert.False(t, conn.Conn.IsClosed())

	conn.Recycle()

	// Verify stats.
	stats := pool.Stats()
	assert.Equal(t, int64(1), stats.Regular.Active)
	assert.Equal(t, int64(1), stats.Regular.Idle)
}

func TestUserPool_GetRegularConnWithSettings(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()

	// Accept SET and RESET commands.
	server.AddQueryPattern(`SELECT pg_catalog\.set_config\(.+\)`, &sqltypes.Result{})
	server.AddQueryPattern(`RESET .+`, &sqltypes.Result{})

	pool := newTestUserPool(t, server)
	defer pool.Close()

	ctx := context.Background()

	settings := connstate.NewSettings(map[string]string{
		"search_path": "public",
	}, 1)

	// Get a connection with settings.
	conn, err := pool.GetRegularConnWithSettings(ctx, settings)
	require.NoError(t, err)
	require.NotNil(t, conn)

	// Verify settings were applied.
	assert.Equal(t, settings, conn.Conn.Settings())

	conn.Recycle()

	// Verify SET was called.
	assert.Greater(t, server.GetPatternCalledNum(`SELECT pg_catalog\.set_config\(.+\)`), 0)
}

func TestUserPool_NewReservedConn(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()

	ctx := context.Background()

	// Create a reserved connection.
	conn, _, err := pool.NewReservedConn(ctx, nil)
	require.NoError(t, err)
	require.NotNil(t, conn)

	// Verify connection has a unique ID.
	assert.Greater(t, conn.ConnID(), int64(0))

	// Verify stats.
	stats := pool.Stats()
	assert.Equal(t, 1, stats.Reserved.Active)

	conn.Release(reserved.ReleaseCommit, nil)
}

func TestUserPool_NewReservedConn_WithSettings(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()

	// Accept SET commands.
	server.AddQueryPattern(`SELECT pg_catalog\.set_config\(.+\)`, &sqltypes.Result{})

	pool := newTestUserPool(t, server)
	defer pool.Close()

	ctx := context.Background()

	settings := connstate.NewSettings(map[string]string{
		"timezone": "UTC",
	}, 1)

	// Create a reserved connection with settings.
	conn, _, err := pool.NewReservedConn(ctx, settings)
	require.NoError(t, err)
	require.NotNil(t, conn)

	conn.Release(reserved.ReleaseCommit, nil)

	// Verify SET was called.
	assert.Greater(t, server.GetPatternCalledNum(`SELECT pg_catalog\.set_config\(.+\)`), 0)
}

func TestUserPool_GetReservedConn(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()

	ctx := context.Background()

	// Create a reserved connection.
	conn, connDone, err := pool.NewReservedConn(ctx, nil)
	require.NoError(t, err)
	connID := conn.ConnID()

	// The operation that created it has finished: the connection is free.
	connDone()

	// Retrieve by ID.
	retrieved, retrievedDone, err := pool.GetReservedConn(ctx, connID)
	require.NoError(t, err)
	assert.Equal(t, connID, retrieved.ConnID())

	retrieved.Release(reserved.ReleaseCommit, nil)
	retrievedDone()
}

func TestUserPool_GetReservedConn_NotFound(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()

	// Non-existent connection ID.
	_, _, err := pool.GetReservedConn(t.Context(), 999999)
	assert.ErrorIs(t, err, reserved.ErrConnNotFound)
}

// TestUserPool_NewReservedConn_ClosingPool: a pool that GC has claimed refuses
// the acquisition before it reaches the reserved pool. done is still there to
// be deferred, and does nothing.
func TestUserPool_NewReservedConn_ClosingPool(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()
	pool.closing.Store(true)

	conn, done, err := pool.NewReservedConn(context.Background(), nil)
	require.ErrorIs(t, err, connpool.ErrPoolClosed)
	assert.Nil(t, conn)
	require.NotNil(t, done)
	done()
}

// TestUserPool_ReservedConnDone: the done functions that NewReservedConn and
// GetReservedConn return end the use those calls started.
func TestUserPool_ReservedConnDone(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()

	conn, done, err := pool.NewReservedConn(context.Background(), nil)
	require.NoError(t, err)
	defer conn.Release(reserved.ReleaseCommit, nil)
	assert.Equal(t, 1, pool.Stats().Reserved.InUse)
	done()
	assert.Zero(t, pool.Stats().Reserved.InUse)

	_, done, err = pool.GetReservedConn(t.Context(), conn.ConnID())
	require.NoError(t, err)
	assert.Equal(t, 1, pool.Stats().Reserved.InUse)
	done()
	assert.Zero(t, pool.Stats().Reserved.InUse)
}

func TestUserPool_Close(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)

	ctx := context.Background()

	// Create some connections.
	regularConn, err := pool.GetRegularConn(ctx)
	require.NoError(t, err)
	regularConn.Recycle()

	reservedConn, _, err := pool.NewReservedConn(ctx, nil)
	require.NoError(t, err)

	// Close the pool.
	pool.Close()

	// Verify closed state.
	assert.True(t, pool.closed)

	// Reserved connection should be closed.
	assert.True(t, reservedConn.IsClosed())
}

func TestUserPool_Close_Idempotent(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)

	// Double close should not panic.
	pool.Close()
	pool.Close()

	assert.True(t, pool.closed)
}

func TestUserPool_Stats(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()

	ctx := context.Background()

	// Initial stats.
	stats := pool.Stats()
	assert.Equal(t, pool.Username(), stats.Username)
	assert.Equal(t, int64(0), stats.Regular.Active)
	assert.Equal(t, 0, stats.Reserved.Active)

	// Get a regular connection.
	regularConn, err := pool.GetRegularConn(ctx)
	require.NoError(t, err)

	stats = pool.Stats()
	assert.Equal(t, int64(1), stats.Regular.Active)
	assert.Equal(t, int64(1), stats.Regular.Borrowed)

	regularConn.Recycle()

	stats = pool.Stats()
	assert.Equal(t, int64(1), stats.Regular.Idle)
	assert.Equal(t, int64(0), stats.Regular.Borrowed)

	// Create a reserved connection.
	reservedConn, _, err := pool.NewReservedConn(ctx, nil)
	require.NoError(t, err)

	stats = pool.Stats()
	assert.Equal(t, 1, stats.Reserved.Active)

	reservedConn.Release(reserved.ReleaseCommit, nil)

	stats = pool.Stats()
	assert.Equal(t, 0, stats.Reserved.Active)
}

func TestUserPool_MultipleRegularConnections(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()

	ctx := context.Background()

	// Get multiple connections.
	conn1, err := pool.GetRegularConn(ctx)
	require.NoError(t, err)

	conn2, err := pool.GetRegularConn(ctx)
	require.NoError(t, err)

	conn3, err := pool.GetRegularConn(ctx)
	require.NoError(t, err)

	// Verify stats.
	stats := pool.Stats()
	assert.Equal(t, int64(3), stats.Regular.Borrowed)

	// Return all connections.
	conn1.Recycle()
	conn2.Recycle()
	conn3.Recycle()

	stats = pool.Stats()
	assert.Equal(t, int64(0), stats.Regular.Borrowed)
	assert.Equal(t, int64(3), stats.Regular.Idle)
}

func TestUserPool_MultipleReservedConnections(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()

	ctx := context.Background()

	// Create multiple reserved connections.
	conn1, _, err := pool.NewReservedConn(ctx, nil)
	require.NoError(t, err)

	conn2, _, err := pool.NewReservedConn(ctx, nil)
	require.NoError(t, err)

	// Verify unique IDs.
	assert.NotEqual(t, conn1.ConnID(), conn2.ConnID())

	// Verify stats.
	stats := pool.Stats()
	assert.Equal(t, 2, stats.Reserved.Active)

	// Release all.
	conn1.Release(reserved.ReleaseCommit, nil)
	conn2.Release(reserved.ReleaseCommit, nil)

	stats = pool.Stats()
	assert.Equal(t, 0, stats.Reserved.Active)
}

func TestUserPool_SetCapacity(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()

	ctx := t.Context()

	// Initial capacity is 4 for both pools (from newTestUserPool).
	stats := pool.Stats()
	assert.Equal(t, int64(4), stats.Regular.Capacity)
	assert.Equal(t, int64(4), stats.Reserved.RegularPool.Capacity)

	// Resize up.
	err := pool.SetCapacity(ctx, 8, 6)
	require.NoError(t, err)

	stats = pool.Stats()
	assert.Equal(t, int64(8), stats.Regular.Capacity)
	assert.Equal(t, int64(6), stats.Reserved.RegularPool.Capacity)

	// Resize down.
	err = pool.SetCapacity(ctx, 2, 2)
	require.NoError(t, err)

	stats = pool.Stats()
	assert.Equal(t, int64(2), stats.Regular.Capacity)
	assert.Equal(t, int64(2), stats.Reserved.RegularPool.Capacity)
}

// countingLogHandler counts how many records match msg.
type countingLogHandler struct {
	msg   string
	count int
}

func (h *countingLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *countingLogHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.msg {
		h.count++
	}
	return nil
}

func (h *countingLogHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }

func (h *countingLogHandler) WithGroup(_ string) slog.Handler { return h }

// TestUserPool_SetCapacity_SkipsLogWhenUnchanged verifies "user pool capacity
// updated" is logged only when the capacity actually changes, since the
// rebalancer calls SetCapacity every cycle regardless of whether the
// allocation moved.
func TestUserPool_SetCapacity_SkipsLogWhenUnchanged(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	handler := &countingLogHandler{msg: "user pool capacity updated"}
	ctx := context.Background()
	config := &UserPoolConfig{
		ClientConfig: server.ClientConfig(),
		RegularPoolConfig: &connpool.Config{
			Capacity:     4,
			MaxIdleCount: 4,
		},
		ReservedPoolConfig: &connpool.Config{
			Capacity:     4,
			MaxIdleCount: 4,
		},
		ReservedInactivityTimeout: 5 * time.Second,
		Logger:                    slog.New(handler),
	}
	pool, err := NewUserPool(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	require.NoError(t, pool.SetCapacity(ctx, 8, 6))
	assert.Equal(t, 1, handler.count, "first call with a real capacity change should log")

	require.NoError(t, pool.SetCapacity(ctx, 8, 6))
	assert.Equal(t, 1, handler.count, "repeating the same capacity should not log again")

	require.NoError(t, pool.SetCapacity(ctx, 2, 6))
	assert.Equal(t, 2, handler.count, "changing only the regular capacity should log")

	require.NoError(t, pool.SetCapacity(ctx, 2, 6))
	assert.Equal(t, 2, handler.count, "repeating that capacity should not log again")
}

func TestUserPool_SetCapacity_WithIdleConnections(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	defer pool.Close()

	ctx := context.Background()

	// Create some connections and return them to the pool.
	conn1, err := pool.GetRegularConn(ctx)
	require.NoError(t, err)
	conn2, err := pool.GetRegularConn(ctx)
	require.NoError(t, err)
	conn3, err := pool.GetRegularConn(ctx)
	require.NoError(t, err)

	conn1.Recycle()
	conn2.Recycle()
	conn3.Recycle()

	// Should have 3 idle connections.
	stats := pool.Stats()
	assert.Equal(t, int64(3), stats.Regular.Idle)

	// Resize down to 2 - should close 1 idle connection.
	err = pool.SetCapacity(ctx, 2, 4)
	require.NoError(t, err)

	stats = pool.Stats()
	assert.Equal(t, int64(2), stats.Regular.Capacity)
	// Idle count should be capped at new capacity.
	assert.LessOrEqual(t, stats.Regular.Idle, int64(2))
}

func TestUserPool_SetCapacity_ClosedPool(t *testing.T) {
	server := fakepgserver.New(t)
	defer server.Close()
	server.SetNeverFail(true)

	pool := newTestUserPool(t, server)
	pool.Close()

	ctx := context.Background()

	// Should return error for closed pool.
	err := pool.SetCapacity(ctx, 10, 10)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "closed")
}
