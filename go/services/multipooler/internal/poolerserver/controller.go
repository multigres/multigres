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

package poolerserver

import (
	"context"
	"time"

	"github.com/multigres/multigres/go/common/queryservice"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/pubsub"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"
)

// PoolerController defines the control interface for query serving.
// This follows the Vitess Controller pattern (see vitess/go/vt/vttablet/tabletserver/controller.go)
//
// The controller is responsible for:
// - Managing query serving state (SERVING, not-serving)
// - Handling query execution through the executor
// - Providing health status
//
// Read-only vs read-write behavior is determined by the PoolerType (PRIMARY vs REPLICA),
// not by the serving status. The MultipoolerManager creates and controls the lifecycle
// of the PoolerController, similar to how TabletManager controls TabletServer in Vitess.
type PoolerController interface {
	// OnStateChange transitions the query service to match the new serving state.
	// This is called by StateManager during state transitions.
	//
	// state.RoutingRole is the write-safety role. The query server admits leader-
	// bound traffic (WRITABLE and CONSISTENT) only when it is PRIMARY (out of
	// recovery AND the non-revoked committed + highest-known leader), which closes
	// the window between pg_promote() and the new rule committing to WAL. Sidecar
	// writers use the same role to avoid mutations on replicas/standbys.
	//
	// state.ServingStatus determines whether queries are accepted at all:
	//   - SERVING: Accept queries
	//   - not-serving: Reject all queries
	//
	// Returns error if the transition fails.
	OnStateChange(ctx context.Context, state servingstate.State) error

	// StartRequest checks whether a request should be admitted, based on its
	// RequestKind, the pooler's drain phase, on a primary the fence gate, and
	// the plan_epoch its target carries. It returns MTF01 (which the gateway
	// buffers and retries on the new primary) when the drain rejects it, MTF02
	// when the fence gate does, and MTF03 when the target's plan_epoch is
	// older than the pooler's (see checkPlanEpochLocked). Existing
	// reserved-connection ops are always admitted (the connection's existence is
	// the real gate); during a graceful drain, single queries are served until
	// the reserved pool has drained, while new reservations are rejected
	// throughout. See StartRequest for the full admission matrix. The caller
	// ends an admitted request with Admission.Done.
	StartRequest(target *query.Target, kind RequestKind) (Admission, error)

	// EnsureDrained returns nil once a pooler that is not serving is drained,
	// running its not-serving drain again if the last one could not end the
	// work left; ErrDrainIncomplete if it still cannot. See pooler.go.
	EnsureDrained(ctx context.Context) error

	// EnableFenceGate arms the admission fence gate: a primary refuses new
	// application work with MTF02 until a catalog read is applied, and again
	// after each promotion. See fence_gate.go.
	EnableFenceGate()

	// EnableDtx makes the pooler serve the distributed transaction
	// coordinator RPCs. See dtx_coordinator.go.
	EnableDtx(deps DtxDeps)

	// FenceEpoch returns the fence gate's epoch, which a catalog read takes
	// before it reads the catalog and passes to ApplyCatalogRead.
	FenceEpoch() uint64

	// ApplyCatalogRead applies a catalog read: a fence closes the gate, draining a
	// primary bounded by drainTimeout, and otherwise it opens. A read taken
	// before the gate was last reset, or whose drain was cancelled, fails with
	// ABORTED; a read of a snapshot older than one already applied fails with
	// UNAVAILABLE. A read that passes both checks sets the pooler's known
	// plan_epoch to the read's, on any routing role. Calls may run
	// concurrently. See fence_gate.go.
	ApplyCatalogRead(ctx context.Context, read CatalogRead, drainTimeout time.Duration) error

	// FenceDrainTimeout returns the bound ApplyCatalogRead drains with for a
	// requested drainTimeout: it if positive, else the pooler's drain grace
	// period if positive, else 30 seconds.
	FenceDrainTimeout(requested time.Duration) time.Duration

	// FenceGateChanged receives a value whenever the fence gate is armed,
	// reset (the pooler became primary) or closed.
	FenceGateChanged() <-chan struct{}

	// CatalogReadState reports the epoch together with what a primary needs: a nonzero unreadSince,
	// a catalog read before it admits work; closed, a periodic re-read for a
	// missed unfence. Neither read is needed on a replica.
	CatalogReadState() (unreadSince time.Time, closed bool, epoch uint64)

	// FenceClosedOnPrimary reports whether the pooler is routing primary and
	// its fence gate closed, drained, in epoch: when the fences read in epoch
	// may be acknowledged.
	FenceClosedOnPrimary(epoch uint64) bool

	// AwaitStateChange blocks until the pooler's routing role and serving status
	// match the given targets, or ctx is cancelled. Used by the health streamer to
	// ensure the query server is ready before broadcasting the new state.
	AwaitStateChange(ctx context.Context, routingRole servingstate.RoutingRole, servingStatus clustermetadatapb.PoolerServingStatus)

	// IsServing returns true if the query service is currently serving requests.
	IsServing() bool

	// IsHealthy returns nil if the controller is healthy and able to serve queries.
	// Returns an error describing the problem if unhealthy.
	//
	// Health checks typically include:
	//   - Database connection is alive
	//   - Controller is initialized
	//   - No internal errors
	IsHealthy() error

	// Executor returns the query executor for handling queries.
	// Returns an error if the controller is not initialized or not opened.
	Executor() (queryservice.QueryService, error)

	// InternalQueryService returns an InternalQueryService for simple internal queries.
	// This is used by internal components like heartbeat that need to execute
	// queries using the connection pool. The service's QueryAdmin* methods route
	// multigres sidecar schema access to the admin (true-superuser) pool.
	InternalQueryService() executor.InternalQueryService

	// RegisterGRPCServices registers gRPC services with the server.
	// This is called by MultipoolerManager during startup.
	RegisterGRPCServices()

	// SetPubSubListener sets the shared LISTEN/NOTIFY listener.
	SetPubSubListener(l *pubsub.Listener)

	// PubSubListener returns the shared LISTEN/NOTIFY listener (may be nil).
	PubSubListener() *pubsub.Listener
}

// Ensure Multipooler implements PoolerController at compile time
var _ PoolerController = (*QueryPoolerServer)(nil)
