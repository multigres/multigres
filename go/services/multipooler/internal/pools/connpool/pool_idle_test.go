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

package connpool

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCloseIdleResources_UnlinksExpiredConnections verifies that the idle
// worker takes expired connections out of the stack instead of closing them
// in place.
//
// The bug: closeIdleResources closed expired connections but left them
// linked, relying on client pops to discard them, and pushed their
// replacements on top. A pool whose demand never drains the stack never pops
// that deep, so every pass buried more closed connections, each still holding
// its read and write buffers, under the fresh ones. The stack grew without
// bound and the pooler ran out of memory.
//
// The test keeps one connection hot with a checkout per cycle, lets the rest
// go cold, and runs the idle worker. After every cycle the stack must hold
// exactly the pool's open connections.
func TestCloseIdleResources_UnlinksExpiredConnections(t *testing.T) {
	const (
		capacity    = 4
		idleTimeout = time.Minute
		cycles      = 10
	)

	pool := newTestPool(capacity)
	defer pool.Close()
	// Set after Open so that no background idle worker runs: the test drives
	// closeIdleResources itself.
	pool.SetIdleTimeout(idleTimeout)

	ctx := context.Background()
	var conns []*Pooled[*mockConnection]
	for range capacity {
		conn, err := pool.Get(ctx)
		require.NoError(t, err)
		conns = append(conns, conn)
	}
	for _, conn := range conns {
		conn.Recycle()
	}
	require.Equal(t, capacity, pool.clean.Len())

	for cycle := range cycles {
		// Light traffic: one checkout keeps the top connection hot.
		hot, err := pool.Get(ctx)
		require.NoError(t, err)
		hot.Recycle()

		// Everything beneath it has sat idle past the timeout.
		pool.clean.ForEach(func(conn *Pooled[*mockConnection]) bool {
			if conn != hot {
				conn.timeUsed.set(monotonicNow() - 2*idleTimeout)
			}
			return true
		})

		pool.closeIdleResources(time.Now())

		assert.False(t, hot.Conn.IsClosed(), "cycle %d: the hot connection must survive", cycle)
		assert.EqualValues(t, capacity, pool.Active(), "cycle %d: expired connections are replaced", cycle)
		require.Equal(t, capacity, pool.clean.Len(), "cycle %d: closed connections must not stay in the stack", cycle)
		pool.clean.ForEach(func(conn *Pooled[*mockConnection]) bool {
			assert.False(t, conn.Conn.IsClosed(), "cycle %d: the stack holds a closed connection", cycle)
			return true
		})
	}

	assert.EqualValues(t, cycles*(capacity-1), pool.Metrics.IdleClosed())
}
