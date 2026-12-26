// Copyright 2019 The Vitess Authors.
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
//
// Modifications Copyright 2025 Supabase, Inc.

package servenv

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

// runState records how far Start got, so that Stop knows how much there is to
// unwind. Every value except runStateStopped is set by Start; Stop reads it
// once and then moves to runStateStopped.
type runState int

const (
	// runStateIdle means Start has not run, or returned before it bound
	// anything. There is nothing to unwind.
	runStateIdle runState = iota
	// runStateStarting means the HTTP listener is bound and its serving
	// goroutine is running, but no gRPC server is serving yet. The listener
	// has to be closed, but there is no in-flight gRPC work to drain.
	runStateStarting
	// runStatePartiallyServing means at least one gRPC server is serving but
	// Start did not finish, so the serving hooks never announced this process
	// to the rest of the cluster. There is in-flight work to drain, but no
	// caller was ever routed here to wait for.
	runStatePartiallyServing
	// runStateServing means Start ran to completion: the gRPC servers are
	// serving and the full graceful-shutdown sequence applies.
	runStateServing
	// runStateStopped means Stop has already run. It makes Stop idempotent.
	runStateStopped
)

// Run starts listening for RPC and HTTP requests, blocks until the process
// gets a signal, and then shuts down gracefully.
//
// It is Start, Wait and Stop in the order those are meant to be used; a
// caller that needs to drive the phases itself can call them directly
// instead.
func (sv *ServEnv) Run(bindAddress string, port int, grpcServers ...*GrpcServer) error {
	defer sv.Stop()
	if err := sv.Start(bindAddress, port, grpcServers...); err != nil {
		return err
	}
	return sv.Wait()
}

// Start brings the process up to serving: it binds the HTTP port and starts
// serving it, creates the gRPC servers, fires the run hooks, and then serves
// the gRPC servers. It does not block.
//
// Every error return leaves the ServEnv in a state Stop can unwind, so a
// caller must call Stop (directly or through Run's deferred call) even when
// Start fails. Half-started is the dangerous state here: by the time a late
// phase fails, the gRPC port may already be accepting and the run hooks may
// already hold resources nothing else will release.
//
// The gRPC servers are created before the run hooks, so services can register
// on any of them, and served after. The serving hooks (OnServing) run last,
// once they serve.
func (sv *ServEnv) Start(bindAddress string, port int, grpcServers ...*GrpcServer) error {
	// Install the signal handler first, before anything below can block or
	// bind a port. Until signal.Notify runs, SIGTERM keeps its default
	// disposition and kills the process outright - which, for a SIGTERM
	// arriving during a late startup phase, means dying with the gRPC port
	// already accepting connections and nothing unwinding. In particular it
	// covers the serving hooks, which make the process reachable to the rest
	// of the cluster. With the handler in place such a SIGTERM lands in
	// exitChan instead, and the shutdown that follows is the ordinary one.
	signal.Notify(sv.exitChan, syscall.SIGTERM, syscall.SIGINT)

	sv.PopulateListeningURL(int32(port))

	// Start the HTTP server early so liveness/startup probes respond
	// before potentially-blocking run hooks (e.g., waiting for topology
	// or manager readiness). This prevents a deadlock on K8s 1.33+ where
	// native sidecar startup probes must pass before main containers start.
	l, err := net.Listen("tcp", net.JoinHostPort(bindAddress, strconv.Itoa(port)))
	if err != nil {
		return fmt.Errorf("failed to listen on HTTP port %d: %w", port, err)
	}
	sv.setRunState(runStateStarting, l)

	// If port was 0, log the actual allocated port
	if port == 0 {
		if addr, ok := l.Addr().(*net.TCPAddr); ok {
			actualPort := addr.Port
			slog.Info("HTTP port was dynamically allocated", "requested_port", port, "actual_port", actualPort)
			// Update the ListeningURL with the actual port
			sv.PopulateListeningURL(int32(actualPort))
		}
	}

	// The HTTP-serving goroutine starts immediately, before Create() below -
	// Create() resolves the configured auth plugin (see
	// GrpcServer.resolveAuthPlugin), which for --grpc-auth-mode=jwt performs a
	// JWKS fetch that can take up to its own timeout (or fail outright on an
	// unreachable endpoint). Gating the HTTP listener on that would reintroduce
	// the exact startup-probe deadlock the comment above exists to avoid.
	// This is safe: GrpcServer.authPluginBox is read atomically, and
	// GrpcServer.AuthPlugin() (which every HTTP/Connect auth check goes
	// through) fails closed - not open - for the brief window where an auth
	// mode is configured but resolution hasn't completed yet, so no request
	// can slip through unauthenticated just because it raced startup.
	go func() {
		err := sv.HTTPServe(l)
		if err != nil {
			slog.Error("http serve returned unexpected error", "error", err)
		}
	}()

	// gRPC's own auth interceptor, by contrast, is attached once when
	// grpc.NewServer is constructed below - unlike HTTP, it cannot re-check
	// per request - so resolution must have already completed by then. That's
	// fine to wait on here: gRPC doesn't actually start Serve()ing until after
	// FireRunHooks below regardless, so this has no tighter deadline than it
	// already did.
	for _, grpcServer := range grpcServers {
		if err := grpcServer.Create(sv); err != nil {
			return fmt.Errorf("grpc server create: %w", err)
		}
	}

	if err := sv.FireRunHooks(); err != nil {
		return fmt.Errorf("run hooks: %w", err)
	}
	for _, grpcServer := range grpcServers {
		if err := grpcServer.Serve(sv); err != nil {
			return fmt.Errorf("grpc server serve: %w", err)
		}
		// Record this before the socket file, which can still fail: Serve has
		// put the server on its port and registered its GracefulStop as an
		// OnTermSync hook, so from here Stop has in-flight work to drain even
		// if a later phase returns an error.
		sv.setRunState(runStatePartiallyServing, l)
		if err := grpcServer.serveSocketFile(); err != nil {
			return fmt.Errorf("grpc socket file: %w", err)
		}
	}

	// Serving before the serving hooks, not after: the gRPC servers really are
	// serving by now, and the hooks are what make this process reachable to
	// the rest of the cluster. A SIGTERM that lands while they run therefore
	// gets the full shutdown sequence, OnTermSync hooks included, which is
	// what takes a published record back out again.
	sv.setRunState(runStateServing, l)
	sv.FireServingHooks()

	slog.Info("service successfully started", "port", port)
	return nil
}

// Wait blocks until the process is asked to terminate, by SIGTERM, SIGINT or
// InitiateShutdown. It returns nil; the error return is there so callers do
// not have to change if a future failure needs propagating.
func (sv *ServEnv) Wait() error {
	<-sv.exitChan
	return nil
}

// Stop shuts the process down gracefully: asynchronous OnTerm hooks, then the
// OnTermSync hooks and the remainder of the lameduck period, then the HTTP
// listener, the OnClose hooks and finally telemetry.
//
// It is safe to call after a Start that failed partway, and safe to call more
// than once - repeat calls do nothing. How much it does depends on how far
// Start got: after a Start that never bound the HTTP port there is nothing to
// unwind at all, and after one that failed before any gRPC server served it
// closes the HTTP listener and runs the OnClose hooks but does not drain
// servers that never served. A Start that failed once a server was already
// serving is drained like a normal shutdown, minus the lameduck remainder,
// which only a process the serving hooks announced has callers to wait for.
func (sv *ServEnv) Stop() {
	state, l := sv.takeRunState()
	if state == runStateStopped {
		return
	}

	// Stop routing signals to exitChan. Nothing reads it any more, and a
	// second SIGTERM arriving mid-shutdown should take its default
	// disposition rather than sit in the buffer unread.
	signal.Stop(sv.exitChan)

	if state == runStateIdle {
		return
	}

	startTime := time.Now()
	slog.Info("firing asynchronous OnTerm hooks")
	go sv.onTermHooks.Fire()

	// OnTermSync hooks drain in-flight work from servers that are serving -
	// GrpcServer.Serve registers its GracefulStop as one. A Start that failed
	// after a server began serving still has that work to drain, so this runs
	// for a partial start too; only a Start that never got a server serving
	// has nothing to do here.
	if state == runStatePartiallyServing || state == runStateServing {
		slog.Info("entering lameduck mode", "period", sv.lameduckPeriod.Get())
		sv.fireOnTermSyncHooks(sv.onTermTimeout.Get())
	}

	// The rest of the lameduck period is for callers already routed here, and
	// only a completed Start announced this process through the serving hooks.
	// After a partial start there is nobody to wait for, so draining in-flight
	// work is all there is to do and the remainder would be dead time.
	if state == runStateServing {
		if remain := sv.lameduckPeriod.Get() - time.Since(startTime); remain > 0 {
			slog.Info(fmt.Sprintf("sleeping an extra %v after OnTermSync to finish lameduck period", remain))
			time.Sleep(remain)
		}
	}

	if l != nil {
		_ = l.Close()
	}

	slog.Info("shutting down gracefully")
	sv.fireOnCloseHooks(sv.onCloseTimeout.Get())

	// Shutdown telemetry last to ensure all spans from cleanup are captured.
	// TODO(dweitzman): Propagate the cobra.Command() context into ServEnv instead of using context.Background()
	//nolint:gocritic // shutdown requires fresh context; see TODO above
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sv.telemetry.ShutdownTelemetry(ctx); err != nil {
		slog.Error("failed to shutdown telemetry", "error", err)
	}

	sv.SetListeningURL(url.URL{})
}

// setRunState records the phase Start has reached, along with the HTTP
// listener Stop has to close.
func (sv *ServEnv) setRunState(state runState, l net.Listener) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	sv.state = state
	sv.httpListener = l
}

// takeRunState returns the phase Start reached and the HTTP listener it bound,
// and marks the ServEnv stopped in the same critical section, so that only the
// first Stop gets anything to unwind.
func (sv *ServEnv) takeRunState() (runState, net.Listener) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	state, l := sv.state, sv.httpListener
	sv.state = runStateStopped
	sv.httpListener = nil
	return state, l
}
