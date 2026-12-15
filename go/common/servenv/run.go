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

// Run starts listening for RPC and HTTP requests,
// and blocks until it the process gets a signal.
//
// The gRPC servers are created before the run hooks, so services can register
// on any of them, and served after. The serving hooks (OnServing) run last,
// once they serve.
func (sv *ServEnv) Run(bindAddress string, port int, grpcServers ...*GrpcServer) error {
	sv.PopulateListeningURL(int32(port))

	// Start the HTTP server early so liveness/startup probes respond
	// before potentially-blocking run hooks (e.g., waiting for topology
	// or manager readiness). This prevents a deadlock on K8s 1.33+ where
	// native sidecar startup probes must pass before main containers start.
	l, err := net.Listen("tcp", net.JoinHostPort(bindAddress, strconv.Itoa(port)))
	if err != nil {
		return fmt.Errorf("failed to listen on HTTP port %d: %w", port, err)
	}

	// Close the HTTP listener on every early return; the normal shutdown below closes it first.
	defer func() { _ = l.Close() }()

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
		if err := grpcServer.serveSocketFile(); err != nil {
			return fmt.Errorf("grpc socket file: %w", err)
		}
	}

	// Catch SIGTERM before the serving hooks make the process reachable: a signal
	// while they run is held in exitChan and handled below, with lameduck and
	// OnClose, instead of killing the process.
	signal.Notify(sv.exitChan, syscall.SIGTERM, syscall.SIGINT)
	sv.FireServingHooks()

	slog.Info("service successfully started", "port", port)
	// Wait for signal
	<-sv.exitChan

	startTime := time.Now()
	slog.Info("entering lameduck mode", "period", sv.lameduckPeriod.Get())
	slog.Info("firing asynchronous OnTerm hooks")
	go sv.onTermHooks.Fire()

	sv.fireOnTermSyncHooks(sv.onTermTimeout.Get())
	if remain := sv.lameduckPeriod.Get() - time.Since(startTime); remain > 0 {
		slog.Info(fmt.Sprintf("sleeping an extra %v after OnTermSync to finish lameduck period", remain))
		time.Sleep(remain)
	}
	_ = l.Close()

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
	return nil
}
