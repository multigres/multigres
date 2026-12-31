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

package servenv

import (
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newRunTestEnv returns a ServEnv and a GrpcServer sharing one registry, with
// the gRPC server bound to a free loopback port. Init is deliberately not
// called: Start/Wait/Stop must not depend on telemetry or logging setup.
func newRunTestEnv(t *testing.T) (*ServEnv, *GrpcServer) {
	t.Helper()
	g, sv := newRunnableGRPCServerForTest(t)
	return sv, g
}

// occupyGrpcPort binds the gRPC port the server is configured for and holds it
// for the rest of the test, so GrpcServer.Serve cannot bind it. Binding first
// and reading the port back off the listener leaves no window in which another
// test could take it.
func occupyGrpcPort(t *testing.T, g *GrpcServer) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	g.port.Set(l.Addr().(*net.TCPAddr).Port)
}

// httpListenerAddr returns the address Start bound for HTTP, so a test can
// check afterwards that Stop closed it.
func httpListenerAddr(t *testing.T, sv *ServEnv) net.Addr {
	t.Helper()
	sv.mu.Lock()
	defer sv.mu.Unlock()
	require.NotNil(t, sv.httpListener, "Start should have bound an HTTP listener")
	return sv.httpListener.Addr()
}

// requireClosed asserts nothing is accepting on addr any more.
func requireClosed(t *testing.T, addr net.Addr) {
	t.Helper()
	require.Eventually(t, func() bool {
		conn, err := net.DialTimeout(addr.Network(), addr.String(), time.Second)
		if err != nil {
			return true
		}
		_ = conn.Close()
		return false
	}, 30*time.Second, 50*time.Millisecond, "HTTP listener on %s is still accepting", addr)
}

// TestStopAfterStartAndWait covers the ordinary lifecycle: a Start that runs
// to completion, a Wait released by InitiateShutdown, and a Stop that runs the
// full shutdown sequence and closes the HTTP listener.
func TestStopAfterStartAndWait(t *testing.T) {
	sv, g := newRunTestEnv(t)

	var onTermSync, onClose atomic.Int32
	sv.OnTermSync(func() { onTermSync.Add(1) })
	sv.OnClose(func() { onClose.Add(1) })

	require.NoError(t, sv.Start("127.0.0.1", 0, g))
	addr := httpListenerAddr(t, sv)

	sv.InitiateShutdown()
	require.NoError(t, sv.Wait())

	sv.Stop()

	assert.Equal(t, int32(1), onTermSync.Load(), "OnTermSync hooks should run after a completed Start")
	assert.Equal(t, int32(1), onClose.Load(), "OnClose hooks should run after a completed Start")
	requireClosed(t, addr)
}

// TestStopAfterFailedGrpcServe is the half-started case Stop exists for: Start
// binds the HTTP port and then fails at GrpcServer.Serve because the gRPC port
// is taken. Stop has to close the HTTP listener it bound, but must not drain
// gRPC servers that never served.
func TestStopAfterFailedGrpcServe(t *testing.T) {
	sv, g := newRunTestEnv(t)

	occupyGrpcPort(t, g)

	var onTermSync, onClose atomic.Int32
	sv.OnTermSync(func() { onTermSync.Add(1) })
	sv.OnClose(func() { onClose.Add(1) })

	err := sv.Start("127.0.0.1", 0, g)
	require.ErrorContains(t, err, "cannot listen on grpc port")
	addr := httpListenerAddr(t, sv)

	sv.Stop()

	assert.Zero(t, onTermSync.Load(), "OnTermSync hooks must not run for servers that never served")
	assert.Equal(t, int32(1), onClose.Load(), "OnClose hooks should still release what Start set up")
	requireClosed(t, addr)
}

// TestStopAfterFailedSocketFile covers the half-started case where a server is
// already accepting: Serve binds the gRPC port and registers its GracefulStop,
// then serveSocketFile fails. Stop has to drain that server rather than tear
// the service down underneath it.
func TestStopAfterFailedSocketFile(t *testing.T) {
	sv, g := newRunTestEnv(t)

	// A socket path whose parent directory does not exist, so the unix listen
	// fails after the TCP server is already serving.
	g.socketFile.Set(filepath.Join(t.TempDir(), "missing", "grpc.sock"))

	var onTermSync, onClose atomic.Int32
	sv.OnTermSync(func() { onTermSync.Add(1) })
	sv.OnClose(func() { onClose.Add(1) })

	err := sv.Start("127.0.0.1", 0, g)
	require.ErrorContains(t, err, "cannot listen on socket file")
	addr := httpListenerAddr(t, sv)

	sv.Stop()

	assert.Equal(t, int32(1), onTermSync.Load(), "a server that began serving must still be drained")
	assert.Equal(t, int32(1), onClose.Load(), "OnClose hooks should still release what Start set up")
	requireClosed(t, addr)
}

// TestStopTwice checks Stop is idempotent, so that an explicit Stop followed
// by Run's deferred one does not fire the shutdown hooks a second time.
func TestStopTwice(t *testing.T) {
	sv, g := newRunTestEnv(t)

	var onTermSync, onClose atomic.Int32
	sv.OnTermSync(func() { onTermSync.Add(1) })
	sv.OnClose(func() { onClose.Add(1) })

	require.NoError(t, sv.Start("127.0.0.1", 0, g))
	addr := httpListenerAddr(t, sv)

	sv.InitiateShutdown()
	require.NoError(t, sv.Wait())

	sv.Stop()
	sv.Stop()

	assert.Equal(t, int32(1), onTermSync.Load(), "the second Stop must not re-fire OnTermSync hooks")
	assert.Equal(t, int32(1), onClose.Load(), "the second Stop must not re-fire OnClose hooks")
	requireClosed(t, addr)
}

// TestStopWithoutStart checks Stop on a ServEnv that never started is a no-op
// rather than a shutdown of things that were never set up.
func TestStopWithoutStart(t *testing.T) {
	sv, _ := newRunTestEnv(t)

	var onTermSync, onClose atomic.Int32
	sv.OnTermSync(func() { onTermSync.Add(1) })
	sv.OnClose(func() { onClose.Add(1) })

	sv.Stop()

	assert.Zero(t, onTermSync.Load())
	assert.Zero(t, onClose.Load())
}

// TestRunReturnsAfterInitiateShutdown pins the behaviour every service relies
// on: Run blocks until something asks the process to terminate, then unwinds
// through Stop on its own.
func TestRunReturnsAfterInitiateShutdown(t *testing.T) {
	sv, g := newRunTestEnv(t)

	var onClose atomic.Int32
	sv.OnClose(func() { onClose.Add(1) })

	done := make(chan error, 1)
	go func() { done <- sv.Run("127.0.0.1", 0, g) }()

	// Run has to reach serving before the shutdown means anything.
	require.Eventually(t, func() bool {
		sv.mu.Lock()
		defer sv.mu.Unlock()
		return sv.state == runStateServing
	}, 30*time.Second, 10*time.Millisecond, "Run never reached the serving state")
	addr := httpListenerAddr(t, sv)

	sv.InitiateShutdown()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("Run did not return after InitiateShutdown")
	}

	assert.Equal(t, int32(1), onClose.Load())
	requireClosed(t, addr)
}

// TestRunReturnsStartError checks a failing Start surfaces its error from Run,
// and that Run's deferred Stop still unwound the HTTP listener behind it.
func TestRunReturnsStartError(t *testing.T) {
	sv, g := newRunTestEnv(t)

	occupyGrpcPort(t, g)

	var listenerAddr net.Addr
	// The HTTP listener is gone by the time Run returns, so note its address
	// from a run hook, which runs while Start still holds it.
	sv.OnRun(func() { listenerAddr = httpListenerAddr(t, sv) })

	err := sv.Run("127.0.0.1", 0, g)
	require.ErrorContains(t, err, "cannot listen on grpc port")

	require.NotNil(t, listenerAddr)
	requireClosed(t, listenerAddr)
}
