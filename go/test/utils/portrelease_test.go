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

package utils

import (
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestPortStaysAllocatedWhileBound is the regression test for the collision
// this guards against: a test allocates a port, hands it to something that
// outlives the test, and the port must not go back into circulation while that
// something is still listening on it.
//
// The subtest stands in for the first test in a package, which is the one that
// builds a cluster shared by every test in that package.
func TestPortStaysAllocatedWhileBound(t *testing.T) {
	var (
		port int
		lis  net.Listener
	)

	t.Run("allocates the port", func(t *testing.T) {
		port = GetFreePort(t)
		var err error
		lis, err = net.Listen("tcp", fmt.Sprintf(":%d", port))
		require.NoError(t, err, "port %d should be bindable right after it is allocated", port)
	})

	// The allocating test has finished and its cleanups have run, but the
	// listener standing in for a long-lived service still holds the port.
	_, held := portCache.Load(port)
	require.True(t, held, "port %d was released while a listener still held it", port)

	require.NoError(t, lis.Close())

	require.Eventually(t, func() bool {
		_, held := portCache.Load(port)
		return !held
	}, 30*time.Second, 50*time.Millisecond,
		"port %d was never released after its listener closed", port)
}

// TestReleaseFreesAnUnboundPortImmediately covers the common case: nothing is
// listening, so the port goes back without waiting for a re-probe.
func TestReleaseFreesAnUnboundPortImmediately(t *testing.T) {
	// Take the port from the allocator rather than binding and closing one:
	// a listen-then-close leaves a window in which something else can take the
	// number, which is the very thing the pool exists to prevent.
	port := GetFreePort(t)

	r := newPortReleaser()
	// freed is written from the re-probe goroutine if the probe decides the
	// port is held, so it cannot be a plain bool.
	var freed atomic.Bool
	r.release(port, func() { freed.Store(true) })

	require.True(t, freed.Load(), "an unbound port should be freed without a re-probe")
	require.Zero(t, r.pendingCount())
}

// TestReleaseWaitsForTheListenerToClose covers the re-probe loop.
func TestReleaseWaitsForTheListenerToClose(t *testing.T) {
	port := GetFreePort(t)
	// Stands in for a service under test, which binds the wildcard address.
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	require.NoError(t, err)

	r := newPortReleaser()
	r.minInterval = 10 * time.Millisecond
	r.maxInterval = 50 * time.Millisecond

	freed := make(chan struct{})
	r.release(port, func() { close(freed) })

	select {
	case <-freed:
		t.Fatalf("port %d was freed while a listener still held it", port)
	case <-time.After(200 * time.Millisecond):
	}
	require.Equal(t, 1, r.pendingCount())

	require.NoError(t, lis.Close())

	select {
	case <-freed:
	case <-time.After(30 * time.Second):
		t.Fatalf("port %d was never freed after its listener closed", port)
	}
	require.Eventually(t, func() bool { return r.pendingCount() == 0 },
		30*time.Second, 10*time.Millisecond)
}

// TestPortIsFreeSeesAWildcardHolder is why the probe binds the wildcard
// address: the services under test bind ":<port>", so a port one of them holds
// must not look free.
func TestPortIsFreeSeesAWildcardHolder(t *testing.T) {
	port := GetFreePort(t)
	// Stands in for a service under test, which binds the wildcard address.
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	require.NoError(t, err)

	require.False(t, portIsFree(port), "port %d is held by a wildcard listener", port)

	require.NoError(t, lis.Close())
	require.True(t, portIsFree(port), "port %d should be free once its listener closes", port)
}

// TestNextInterval covers the re-probe backoff: it grows while nothing is
// coming back, stops at the ceiling, and resets the moment a port is freed.
func TestNextInterval(t *testing.T) {
	r := newPortReleaser()
	r.minInterval = 250 * time.Millisecond
	r.maxInterval = 5 * time.Second

	tests := []struct {
		name    string
		current time.Duration
		freed   int
		want    time.Duration
	}{
		{"grows while nothing is freed", 250 * time.Millisecond, 0, 500 * time.Millisecond},
		{"keeps growing", 2 * time.Second, 0, 4 * time.Second},
		{"stops at the ceiling", 4 * time.Second, 0, 5 * time.Second},
		{"stays at the ceiling", 5 * time.Second, 0, 5 * time.Second},
		{"resets once a port is freed", 5 * time.Second, 1, 250 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, r.nextInterval(tt.current, tt.freed))
		})
	}
}

// TestHeldPortDoesNotTripTheLeakChecker guards the interaction between the
// re-probe goroutine and EnsureNoLeaks. Packages that call LeakCheckContext
// also allocate ports, and GetFreePort's cleanup runs before the leak check,
// so a port still held at that point starts the goroutine first.
func TestHeldPortDoesNotTripTheLeakChecker(t *testing.T) {
	port := GetFreePort(t)
	// Stands in for a service that outlives its test.
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	require.NoError(t, err)
	defer lis.Close()

	r := newPortReleaser()
	r.minInterval = 10 * time.Millisecond
	r.maxInterval = 20 * time.Millisecond
	r.release(port, func() {})
	require.Equal(t, 1, r.pendingCount(), "a held port should be pending, so its goroutine is running")

	require.NoError(t, GetLeaks(), "the re-probe goroutine must not count as a leak")
}
