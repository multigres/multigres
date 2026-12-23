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

	"github.com/multigres/multigres/go/tools/testpoll"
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
	defer lis.Close()

	// The allocating test has finished and its cleanups have run, but the
	// listener standing in for a long-lived service still holds the port.
	_, held := portCache.Load(port)
	require.True(t, held, "port %d was released while a listener still held it", port)
}

// TestABoundPortIsNotReleasedWhenItsServiceStops is the reason a held port is
// never re-probed. Tests stop a service and restart it on the same port — the
// postgres monitor tests leave postgres down for seconds — and the port must
// stay reserved across that outage, or another test binary takes the number and
// the restart fails to bind.
func TestABoundPortIsNotReleasedWhenItsServiceStops(t *testing.T) {
	var (
		port int
		lis  net.Listener
	)

	t.Run("allocates the port and starts the service", func(t *testing.T) {
		port = GetFreePort(t)
		var err error
		lis, err = net.Listen("tcp", fmt.Sprintf(":%d", port))
		require.NoError(t, err)
	})

	// The service goes down, as it does when a test restarts it deliberately.
	require.NoError(t, lis.Close())

	// Nothing is listening now, but the port's owner is still around and will
	// bind it again, so the reservation must survive the outage.
	testpoll.Never(t, func() bool {
		_, held := portCache.Load(port)
		return !held
	}, 2*time.Second, 100*time.Millisecond,
		"port %d was released while its service was down", port)

	// The restart must still get its port.
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	require.NoError(t, err, "port %d should still be bindable after the outage", port)
	require.NoError(t, lis.Close())
}

// TestReleaseFreesAnUnboundPortImmediately covers the common case: nothing is
// listening, so the port goes straight back.
func TestReleaseFreesAnUnboundPortImmediately(t *testing.T) {
	// Take the port from the allocator rather than binding and closing one:
	// a listen-then-close leaves a window in which something else can take the
	// number, which is the very thing the pool exists to prevent.
	port := GetFreePort(t)

	r := newPortReleaser()
	var freed atomic.Bool
	r.release(port, func() { freed.Store(true) })

	require.True(t, freed.Load(), "an unbound port should be freed")
	require.Zero(t, r.heldCount())
}

// TestReleaseHoldsABoundPort covers the other branch: the port is kept and the
// free callback never runs, not even once the listener closes.
func TestReleaseHoldsABoundPort(t *testing.T) {
	port := GetFreePort(t)
	// Stands in for a service under test, which binds the wildcard address.
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	require.NoError(t, err)

	r := newPortReleaser()
	var freed atomic.Bool
	r.release(port, func() { freed.Store(true) })

	require.False(t, freed.Load(), "port %d was freed while a listener still held it", port)
	require.Equal(t, 1, r.heldCount())

	require.NoError(t, lis.Close())

	testpoll.Never(t, freed.Load, 500*time.Millisecond, 50*time.Millisecond,
		"a held port must stay held: an unbound port does not mean its owner is gone")
	require.Equal(t, 1, r.heldCount())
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

// TestHoldingAPortStartsNoGoroutine keeps the releaser out of the leak checker.
// Packages that call LeakCheckContext also allocate ports, and GetFreePort's
// cleanup runs before the leak check, so holding a port must not leave anything
// running behind it.
func TestHoldingAPortStartsNoGoroutine(t *testing.T) {
	port := GetFreePort(t)
	// Stands in for a service that outlives its test.
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	require.NoError(t, err)
	defer lis.Close()

	r := newPortReleaser()
	r.release(port, func() {})
	require.Equal(t, 1, r.heldCount())

	require.NoError(t, GetLeaks(), "holding a port must not start a goroutine")
}
