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

package poolergateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/queryservice"
	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	"github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/tools/grpccommon"
	"github.com/multigres/multigres/go/tools/retry"

	"google.golang.org/grpc"
)

// errPoolerUninitialized is the initial error before health stream connects.
var errPoolerUninitialized = errors.New("pooler health not initialized")

// poolerHealth represents the health state received from a multipooler.
// This is a snapshot of health state that can be safely passed around
// without synchronization.
type poolerHealth struct {
	// PoolerID identifies the multipooler instance.
	PoolerID *clustermetadatapb.ID

	// ServingStatus is the serving state reported by the pooler. Buffer drain
	// (notifyLeaderServingFromSummary) requires both SERVING and the broadcast's
	// RoutingState advertising role PRIMARY — see that function for the race the
	// dual check guards against.
	ServingStatus clustermetadatapb.PoolerServingStatus

	// RoutingState is the pooler's self-reported routing/HA role plus the rule
	// that qualifies it. role == PRIMARY marks the writable routing primary; the
	// rule number is used as the failover-overlap tiebreaker among primaries.
	RoutingState *clustermetadatapb.RoutingState

	// ReplicationLagNs is the replication lag in nanoseconds reported by the pooler.
	// Zero on the primary or when not yet measured.
	ReplicationLagNs int64

	// RoutingVersion and PlanEpoch are the sharding catalog's versions, which
	// only the catalog shard's primary reports. Zero from any other pooler.
	RoutingVersion int64
	PlanEpoch      int64

	// SchemaToken is the pooler's schema token, which changes when the user
	// schema of its database does. It is comparable only with earlier tokens
	// from the same pooler, and empty from a pooler that is not tracking its
	// schema (any pooler but the writable leader).
	SchemaToken string

	// LastError is the most recent error from the health stream.
	LastError error

	// LastResponse is when we last received a health update.
	LastResponse time.Time
}

// isServing returns true if the pooler is serving traffic.
func (h *poolerHealth) isServing() bool {
	if h == nil {
		return false
	}
	return h.ServingStatus == clustermetadatapb.PoolerServingStatus_SERVING
}

// simpleCopy returns a shallow copy of the poolerHealth.
// This is not a deep copy: pointer fields (Target, PoolerID, LeaderObservation)
// reference the same underlying objects. This is safe because these proto objects
// are treated as immutable - they are never modified after creation.
// Returns a shallow copy that is safe to read concurrently.
func (h *poolerHealth) simpleCopy() *poolerHealth {
	if h == nil {
		return nil
	}
	return &poolerHealth{
		PoolerID:         h.PoolerID,
		ServingStatus:    h.ServingStatus,
		RoutingState:     h.RoutingState,
		ReplicationLagNs: h.ReplicationLagNs,
		RoutingVersion:   h.RoutingVersion,
		PlanEpoch:        h.PlanEpoch,
		SchemaToken:      h.SchemaToken,
		LastError:        h.LastError,
		LastResponse:     h.LastResponse,
	}
}

// poolerConnection manages a single gRPC connection to a multipooler instance.
// It wraps a QueryService and provides access to pooler metadata.
//
// A poolerConnection exists if and only if we are actively connected to the pooler.
// The pooler cache's OnLive hook constructs poolerConnection instances; its OnGone
// hook calls Shutdown.
//
// The connection maintains a health stream to the multipooler and tracks serving state.
// Only connections that are serving should be used for query routing.
type poolerConnection struct {
	// poolerInfo contains the pooler metadata from discovery.
	// Accessed atomically to avoid data races between UpdatePoolerInfo and readers.
	poolerInfo atomic.Pointer[topoclient.MultipoolerInfo]

	// conn is the underlying gRPC connection; nil for a LocalPooler, which is
	// called directly. Production code reaches the connection only via pooler
	// (which owns its lifecycle: Shutdown calls pooler.Close()). The field is
	// retained so telemetry tests can inspect the dial's OpenTelemetry
	// attributes directly.
	conn *grpc.ClientConn

	// pooler is the pooler's query service, credential lookup, health and
	// notifications: over gRPC, or direct calls to a pooler in this process.
	pooler queryservice.Pooler

	// logger for debugging
	logger *slog.Logger

	// ctx and cancel control the health stream goroutine lifecycle.
	// cancel must be called before discarding poolerConnection to ensure
	// the checkConn goroutine terminates.
	ctx    context.Context
	cancel context.CancelFunc

	// checkConnDone is closed by checkConn when its loop exits. Useful for
	// tests that need to assert the loop has stopped after context cancel,
	// rather than guessing with a sleep.
	checkConnDone chan struct{}

	// healthMu protects the health field
	healthMu sync.Mutex

	// health contains the current health state from the health stream.
	// Updated atomically as a unit when new health responses arrive.
	health *poolerHealth

	// healthTimedOut indicates if the health stream has timed out.
	// Accessed atomically because there's a race between the timeout
	// goroutine and the stream processing.
	healthTimedOut atomic.Bool

	// detectStaleness is whether a health stream that stays silent for the
	// staleness timeout is treated as dead. It is false for a pooler in this
	// process: the timeout looks for a network partition or a dead pooler
	// process, neither of which an in-process subscription can have, so a
	// timeout would only drop a healthy primary until the stream reopens.
	detectStaleness bool

	// onHealthUpdate is called when health state changes.
	// Used by loadBalancer to update its routing decisions.
	onHealthUpdate func(*poolerConnection)
}

// newPoolerConnection creates a new connection to a multipooler instance and
// starts health streaming automatically.
//
// The onHealthUpdate callback is invoked when health state changes. It may be
// nil if health updates don't need to be observed.
//
// Close must be called when the connection is no longer needed to stop the
// health stream goroutine and release resources.
func newPoolerConnection(
	ctx context.Context,
	pooler *clustermetadatapb.Multipooler,
	logger *slog.Logger,
	grpcDialOpt grpc.DialOption,
	local *LocalPooler,
	onHealthUpdate func(*poolerConnection),
) (*poolerConnection, error) {
	poolerInfo := &topoclient.MultipoolerInfo{Multipooler: pooler}
	poolerID := topoclient.ComponentIDString(pooler.Id)
	addr := poolerInfo.Addr()

	logger.DebugContext(ctx, "creating pooler connection",
		"pooler_id", poolerID,
		"addr", addr,
		"local", local != nil,
		"is_leader", pooler.GetRoutingState() != nil)

	// Call the pooler directly when it is in this process, over gRPC
	// otherwise.
	var conn *grpc.ClientConn
	var service queryservice.Pooler
	if local != nil {
		service = newDirectQueryService(local.Service)
	} else {
		var err error
		conn, err = grpccommon.NewClient(addr,
			grpccommon.WithAttributes(rpcclient.PoolerSpanAttributes(pooler.Id)...),
			grpccommon.WithDialOptions(grpcDialOpt),
		)
		if err != nil {
			return nil, fmt.Errorf("failed to create gRPC client for pooler %s at %s: %w", poolerID, addr, err)
		}
		service = newGRPCQueryService(conn, poolerID, logger)
	}

	// Derive a cancellable context from the service-lifetime context for the
	// health stream goroutine. This ensures proper shutdown propagation.
	ctx, cancel := context.WithCancel(ctx)

	// Initialize health state to DISABLED until the health stream provides data.
	// Shard identity is available via poolerInfo; the gateway derives role from
	// consensus observations, not the topology Type label.
	pc := &poolerConnection{
		conn:            conn,
		pooler:          service,
		logger:          logger,
		ctx:             ctx,
		cancel:          cancel,
		checkConnDone:   make(chan struct{}),
		detectStaleness: local == nil,
		onHealthUpdate:  onHealthUpdate,
		health: &poolerHealth{
			PoolerID:      pooler.Id,
			ServingStatus: clustermetadatapb.PoolerServingStatus_DISABLED,
			LastError:     errPoolerUninitialized,
		},
	}
	pc.poolerInfo.Store(poolerInfo)

	// Start health stream goroutine
	go pc.checkConn()

	logger.DebugContext(ctx, "pooler connection established",
		"pooler_id", poolerID,
		"addr", addr)

	return pc, nil
}

// ID returns the unique identifier for this pooler connection.
func (pc *poolerConnection) ID() topoclient.ComponentID {
	return topoclient.ComponentIDString(pc.poolerInfo.Load().Id)
}

// Cell returns the cell where this pooler is located.
func (pc *poolerConnection) Cell() string {
	return pc.poolerInfo.Load().Id.GetCell()
}

// UpdatePoolerInfo refreshes the pooler metadata (hostname, ports, shard) from
// a topology update. Leader identity is tracked separately via consensus
// observations (the load balancer's merged leader map), so a topology Type
// change here is not acted upon.
func (pc *poolerConnection) UpdatePoolerInfo(pooler *clustermetadatapb.Multipooler) {
	pc.poolerInfo.Store(&topoclient.MultipoolerInfo{Multipooler: pooler})
}

// PoolerInfo returns the underlying pooler metadata.
func (pc *poolerConnection) PoolerInfo() *topoclient.MultipoolerInfo {
	return pc.poolerInfo.Load()
}

// Pooler returns the pooler's query service, credential lookup, health and
// notifications for this connection.
func (pc *poolerConnection) Pooler() queryservice.Pooler {
	return pc.pooler
}

// ManagerClient returns a pooler manager client over this connection's gRPC
// channel, which serves the manager service alongside the query service. The
// local pooler is called in process, with no channel, and has none.
func (pc *poolerConnection) ManagerClient() (multipoolermanagerpb.MultipoolerManagerClient, error) {
	if pc.conn == nil {
		return nil, fmt.Errorf("pooler %s has no gRPC connection for its manager service", pc.ID())
	}
	return multipoolermanagerpb.NewMultipoolerManagerClient(pc.conn), nil
}

// QueryService returns the query execution service for this connection.
func (pc *poolerConnection) QueryService() queryservice.QueryService {
	return pc.pooler
}

// MigratorClient returns a Migrator service client on the same gRPC
// connection. The Migrator service is registered on the multipooler's gRPC
// server, so this reaches the migration coordinator on the shard primary. Used
// by the gateway's migration DDL interface.
func (pc *poolerConnection) MigratorClient() migratorpb.MigratorClient {
	return migratorpb.NewMigratorClient(pc.conn)
}

// Shutdown stops the health stream goroutine and closes the underlying
// gRPC connection. One-shot: a poolerConnection cannot be reopened. Called
// from the pooler cache's OnGone hook when the pooler leaves the topology.
func (pc *poolerConnection) Shutdown() error {
	poolerID := pc.ID()
	pc.logger.Debug("shutting down pooler connection", "pooler_id", poolerID)

	// Cancel the health stream context to stop the checkConn goroutine
	if pc.cancel != nil {
		pc.cancel()
	}

	if err := pc.pooler.Close(); err != nil {
		return fmt.Errorf("failed to close query service for pooler %s: %w", poolerID, err)
	}
	return nil
}

// Health returns the current health state.
// The returned poolerHealth is a snapshot that can be safely used without
// synchronization. We don't deep-copy because the poolerHealth object is
// never modified after creation.
func (pc *poolerConnection) Health() *poolerHealth {
	pc.healthMu.Lock()
	defer pc.healthMu.Unlock()
	return pc.health
}

// checkConn performs health checking on the pooler connection.
// It continuously attempts to maintain a health stream, retrying with
// exponential backoff on failures.
func (pc *poolerConnection) checkConn() {
	defer close(pc.checkConnDone)
	poolerID := pc.ID()
	pc.logger.Debug("starting health check loop", "pooler_id", poolerID)

	streamRetrier := retry.New(constants.DefaultHealthRetryDelay, constants.DefaultHealthCheckTimeout)

	for attempt, waitErr := range streamRetrier.Attempts(pc.ctx) {
		if waitErr != nil {
			// Context cancelled - connection is being closed.
			pc.logger.Debug("health check loop exiting",
				"pooler_id", poolerID,
				"attempt", attempt,
				"reason", waitErr)
			return
		}

		if attempt > 1 {
			pc.logger.Debug("retrying health stream",
				"pooler_id", poolerID,
				"attempt", attempt)
		}

		// Create a separate context for this stream attempt.
		// This allows the staleness timer to cancel the stream independently.
		streamCtx, streamCancel := context.WithCancel(pc.ctx)

		// Stream health responses. This blocks until an error or context cancellation.
		err := pc.streamHealth(streamCtx, streamCancel, streamRetrier)

		// Always cancel the stream context to clean up resources.
		streamCancel()

		if err != nil {
			pc.setHealthError(err)
		}
	}
}

// streamHealth opens a health stream and processes responses until an error occurs.
// streamCancel is called by the staleness timer to unblock stream.Recv().
// On each successful message, streamRetrier is reset to use minimum backoff.
func (pc *poolerConnection) streamHealth(
	streamCtx context.Context,
	streamCancel context.CancelFunc,
	streamRetrier *retry.Retry,
) error {
	poolerID := pc.ID()

	// Reset healthTimedOut from any previous stream attempt so a shutdown during
	// this attempt isn't misclassified as a staleness timeout.
	pc.healthTimedOut.Store(false)

	// Open the health stream.
	recv, err := pc.pooler.SubscribeHealth(streamCtx)
	if err != nil {
		pc.logger.WarnContext(streamCtx, "failed to open health stream",
			"pooler_id", poolerID,
			"error", err)
		return fmt.Errorf("failed to open health stream: %w", err)
	}

	pc.logger.DebugContext(streamCtx, "health stream opened", "pooler_id", poolerID)

	// Set up staleness timer. If no message is received within the timeout,
	// the timer cancels the stream context to unblock stream.Recv(). There is
	// none for a pooler in this process (see detectStaleness).
	stalenessTimeout := constants.DefaultHealthCheckTimeout
	var stalenessTimer *time.Timer
	if pc.detectStaleness {
		stalenessTimer = time.AfterFunc(stalenessTimeout, func() {
			pc.healthTimedOut.Store(true)
			pc.logger.WarnContext(streamCtx, "health stream timed out", "pooler_id", poolerID)
			streamCancel()
		})
		defer stalenessTimer.Stop()
	}

	// Process responses from the stream.
	for {
		response, err := recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				pc.logger.DebugContext(streamCtx, "health stream closed by server", "pooler_id", poolerID)
				return io.EOF
			}
			if streamCtx.Err() != nil {
				// Stream context cancelled (either staleness timeout or shutdown).
				if pc.healthTimedOut.Load() {
					return errors.New("health stream timed out")
				}
				return nil
			}
			pc.logger.WarnContext(streamCtx, "health stream error",
				"pooler_id", poolerID,
				"error", err)
			return fmt.Errorf("health stream recv: %w", err)
		}

		// We received a message successfully.
		pc.healthTimedOut.Store(false)

		// Reset backoff since we got a successful message.
		streamRetrier.Reset()

		// Update staleness timeout from server recommendation if provided.
		if response.RecommendedStalenessTimeout != nil {
			newTimeout := response.RecommendedStalenessTimeout.AsDuration()
			if newTimeout > 0 {
				stalenessTimeout = newTimeout
			}
		}
		if stalenessTimer != nil {
			stalenessTimer.Reset(stalenessTimeout)
		}

		// Process the health response.
		pc.processHealthResponse(response)
	}
}

// processHealthResponse updates the health state from a StreamPoolerHealthResponse.
// Creates a new immutable poolerHealth snapshot.
func (pc *poolerConnection) processHealthResponse(response *multipoolerservice.StreamPoolerHealthResponse) {
	poolerID := pc.ID()

	// Build new health snapshot from the response.
	newHealth := &poolerHealth{
		PoolerID:         response.PoolerId,
		ServingStatus:    response.ServingStatus,
		RoutingState:     response.RoutingState,
		ReplicationLagNs: response.ReplicationLagNs,
		RoutingVersion:   response.RoutingVersion,
		PlanEpoch:        response.PlanEpoch,
		SchemaToken:      response.SchemaToken,
		LastError:        nil,
		LastResponse:     time.Now(),
	}

	pc.healthMu.Lock()
	prevHealth := pc.health
	pc.health = newHealth
	pc.healthMu.Unlock()

	// Log state changes.
	if prevHealth == nil || prevHealth.ServingStatus != newHealth.ServingStatus {
		pc.logger.Info("pooler health state changed",
			"pooler_id", poolerID,
			"serving_status", newHealth.ServingStatus.String(),
			"is_serving", newHealth.isServing())
	}

	// Notify listener of health update.
	if pc.onHealthUpdate != nil {
		pc.onHealthUpdate(pc)
	}
}

// setHealthError updates the health state to reflect an error while preserving
// existing metadata. Uses simpleCopy to create a new snapshot, then updates
// error-related fields. This ensures forward compatibility: any new fields
// added to poolerHealth will be automatically preserved.
func (pc *poolerConnection) setHealthError(err error) {
	pc.healthMu.Lock()
	newHealth := pc.health.simpleCopy()
	newHealth.ServingStatus = clustermetadatapb.PoolerServingStatus_DISABLED
	newHealth.LastError = err
	pc.health = newHealth
	pc.healthMu.Unlock()

	// Notify listener that health changed (pooler is now unhealthy).
	if pc.onHealthUpdate != nil {
		pc.onHealthUpdate(pc)
	}
}
