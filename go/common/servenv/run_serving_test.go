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
	"context"
	"errors"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	testutil "github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/viperutil"
)

// newRunnableGRPCServerForTest returns a gRPC server on a free port and the ServEnv to run it with.
func newRunnableGRPCServerForTest(t *testing.T) (*GrpcServer, *ServEnv) {
	t.Helper()
	port := testutil.GetFreePort(t)

	reg := viperutil.NewRegistry()
	g := NewGrpcServer(reg)
	g.port.Set(port)
	g.bindAddress.Set("127.0.0.1")
	return g, NewServEnv(reg)
}

// reachable dials the gRPC port, then makes a health call, which only a serving server answers.
func reachable(t *testing.T, g *GrpcServer) error {
	t.Helper()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(g.Port()))
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return err
	}
	_ = conn.Close()

	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	resp, err := healthpb.NewHealthClient(cc).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		return err
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		return errors.New("not serving: " + resp.GetStatus().String())
	}
	return nil
}

// startForTest starts sv and stops it again when the test ends. Start does not
// block, so a test can drive startup on its own goroutine and read what the
// hooks recorded as soon as it returns: Hooks.Fire waits for every hook it
// launched, so their writes have happened by then.
func startForTest(t *testing.T, sv *ServEnv, g *GrpcServer) error {
	t.Helper()
	t.Cleanup(sv.Stop)
	return sv.Start("127.0.0.1", 0, g)
}

// TestRun_ServingHooksFireOnceTheGrpcServerServes: the serving hooks are for what makes the
// process reachable to others, such as registering it in a topology. By then the gRPC port
// accepts and answers, which the run hooks, which fire before the server serves, cannot say.
func TestRun_ServingHooksFireOnceTheGrpcServerServes(t *testing.T) {
	g, sv := newRunnableGRPCServerForTest(t)

	var order []string
	fired := 0
	var reachableFromHook error
	sv.OnRun(func() { order = append(order, "run") })
	sv.OnServing(func() {
		fired++
		order = append(order, "serving")
		reachableFromHook = reachable(t, g)
	})

	require.NoError(t, startForTest(t, sv, g))

	require.NoError(t, reachableFromHook, "a serving hook found the gRPC port unreachable")
	require.Equal(t, []string{"run", "serving"}, order, "run hooks fire before serving hooks")
	require.Equal(t, 1, fired, "a serving hook fires once")
}

// TestRun_RunHooksFireBeforeTheGrpcServerServes pins what the serving hooks exist for: the gRPC
// port is not bound when the run hooks fire, so a dial from one is refused. The same dial from
// a serving hook succeeds (see above).
func TestRun_RunHooksFireBeforeTheGrpcServerServes(t *testing.T) {
	g, sv := newRunnableGRPCServerForTest(t)
	var fromRunHook error
	ranRunHook := false
	sv.OnRun(func() {
		conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(g.Port())), time.Second)
		if conn != nil {
			_ = conn.Close()
		}
		fromRunHook, ranRunHook = err, true
	})

	require.NoError(t, startForTest(t, sv, g))

	require.True(t, ranRunHook, "the run hook never ran")
	require.Error(t, fromRunHook, "the gRPC port accepts during the run hooks: serving hooks are no longer needed")
}

// TestRun_ServingHooksDoNotFireWhenTheServerCannotServe: a port in use stops startup, and the
// process was never reachable, so what would announce it does not run.
func TestRun_ServingHooksDoNotFireWhenTheServerCannotServe(t *testing.T) {
	g, sv := newRunnableGRPCServerForTest(t)
	occupyGrpcPort(t, g)

	fired := false
	sv.OnServing(func() { fired = true })

	err := startForTest(t, sv, g)

	require.ErrorContains(t, err, "cannot listen on grpc port")
	require.False(t, fired)
}
