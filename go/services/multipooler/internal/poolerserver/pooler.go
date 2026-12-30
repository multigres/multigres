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

// Package poolerserver implements the multipooler gRPC server
package poolerserver

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/queryservice"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/connpoolmanager"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/pubsub"
	"github.com/multigres/multigres/go/services/multipooler/internal/replication"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"
)

// QueryPoolerServer is the core pooler implementation for query serving.
// It encapsulates the components required to manage query execution
// (e.g. pooling, execution, transactions).
//
// In the future, components like the transaction engine and query engine
// should be added here. The current executor is temporary until those
// engines are introduced.
//
// The lifecycle of the pooler is managed by the MultipoolerManager.
// The connection pool manager (connpoolmanager) handles all database connections,
// including per-user connection pools that authenticate with SCRAM passthrough.
type QueryPoolerServer struct {
	logger      *slog.Logger
	poolManager connpoolmanager.PoolManager
	executor    *executor.Executor

	// tableGroup and shard identify which tablegroup/shard this pooler serves.
	// Set at construction time and immutable.
	tableGroup string
	shard      string

	mu sync.Mutex
	// routingRole is the write-safety role from OnStateChange: PRIMARY iff this
	// pooler is the writable leader (out of recovery AND the active — committed,
	// non-revoked, highest-known — consensus leader). Both leader-bound query
	// modes (WRITABLE and CONSISTENT) gate on it: writes and read-your-writes reads
	// route to the writable leader, closing the pg_promote()→WAL-commit window.
	routingRole   servingstate.RoutingRole
	servingStatus clustermetadatapb.PoolerServingStatus

	// hold is what is keeping this pooler from serving, from OnStateChange.
	// servingStatus cannot say: a divergence hold, an importing migration and a
	// restarting postgres all land on DRAINING, and so does a planned failover,
	// which has no hold at all. It is what notServingReasonLocked tells a
	// refused client. Guarded by mu.
	hold servingstate.ServingHold

	healthProvider HealthProvider

	// pubsubListener is the shared LISTEN/NOTIFY listener, set by MultipoolerManager.
	// Atomic because the manager swaps it on every connection reopen while gRPC
	// handlers read it.
	pubsubListener atomic.Pointer[pubsub.Listener]

	// drainPhase tracks the graceful-drain stage during a not-serving transition.
	// See drainPhase constants and StartRequest for the admission rules per stage.
	drainPhase drainPhase

	// fence is the admission fence gate of a primary pooler (see
	// fence_gate.go), a condition of its own: a fenced pooler stays SERVING.
	// Guarded by mu.
	fence fenceGate

	// planEpoch is the plan_epoch of the newest catalog snapshot the fence
	// gate applied (ApplyCatalogRead), by the gate's floor order; 0 until one is.
	// StartRequest refuses a new request planned under a lower one
	// (checkPlanEpochLocked). Guarded by mu.
	planEpoch int64

	// sealMu guards sealHolds and each drain's seal-hold bool (see
	// holdSeal in drain.go). Never held while taking mu.
	sealMu sync.Mutex
	// sealHolds is the number of seal holds taken; the pools are sealed while
	// it is positive.
	sealHolds int
	// notServingSeal is the not-serving drain's hold on the pool seal. A
	// not-serving drain that failed keeps it until the pooler serves again.
	notServingSeal bool
	// notServingDrainIncomplete is set when the last not-serving drain did
	// not drain the pooler: it failed, or its context ended first. It is
	// cleared by a not-serving drain that succeeds, and when the pooler
	// serves again. EnsureDrained drains again while it is set. Guarded by
	// mu.
	notServingDrainIncomplete bool

	// killOnDrainTimeout is whether a drain that runs out of time terminates
	// the backends still lent. It is false for an unmanaged pooler, whose
	// database Multigres does not own (see NewQueryPoolerServer).
	killOnDrainTimeout bool

	// gracePeriod is how long OnStateChange waits for in-flight connections to drain
	// before force-closing reserved connections. Configured via --connpool-drain-grace-period.
	gracePeriod time.Duration

	// stateChanged is closed and re-created on every state transition.
	// AwaitStateChange blocks on this channel to be notified when the
	// pooler's type and serving status are updated.
	stateChanged chan struct{}

	// drainStats holds drain-observability metrics. Never nil.
	drainStats *drainStats

	// replMetrics holds replication-tunnel instruments, shared across all
	// StreamReplication RPCs. Never nil (instruments fall back to noop).
	replMetrics *replication.Metrics
}

// drainPhase is the stage of a graceful not-serving transition. The drain runs
// in two stages so single autocommit queries keep flowing while transactions
// finish, and the pooler reports not-serving only once nothing is in flight.
type drainPhase int

const (
	// drainNone: not draining. Normal serving (or already not-serving).
	drainNone drainPhase = iota
	// drainReserved: stage 1 — waiting for reserved connections (transactions)
	// to finish. New reservations are rejected; single queries are still served;
	// existing reserved connections continue.
	drainReserved
	// drainRegular: stage 2 — transactions are drained; now also reject single
	// queries and wait for the remaining in-flight ones to finish, so the cutover
	// happens with zero in-flight work.
	drainRegular
)

// RequestKind classifies an incoming request for admission control during a
// graceful drain. It is computed by the gRPC handlers from the request's
// reservation fields and passed to StartRequest.
type RequestKind int

const (
	// RequestExistingReserved is an op on an EXISTING reserved connection
	// (continuing a transaction, COMMIT/ROLLBACK, temp-table cleanup, etc.).
	// Always admitted; the reserved connection's existence is the real gate.
	RequestExistingReserved RequestKind = iota
	// RequestSingleQuery is a one-off autocommit query that holds no reserved
	// connection. Served during stage 1 of the drain; rejected from stage 2 on.
	RequestSingleQuery
	// RequestNewReservation starts a NEW reserved connection (BEGIN/first
	// transaction statement, new temp table, portal, COPY). Rejected for the
	// whole drain so no new transactions accumulate.
	RequestNewReservation
)

// NewQueryPoolerServer creates a new QueryPoolerServer instance with the given pool manager
// and health provider.
// The pool manager must already be opened before calling this function.
// The health provider is used by StreamPoolerHealth to provide health updates to clients.
// gracePeriod controls how long OnStateChange waits for in-flight connections to drain
// during not-serving transitions before force-closing reserved connections.
//
// killOnDrainTimeout is whether a drain that runs out of time terminates the
// backends still lent (see drain.go). It is false for an unmanaged pooler,
// whose database Multigres does not own: its drains kill nothing, and fail
// instead when work admitted before them is still running at their bound.
func NewQueryPoolerServer(logger *slog.Logger, poolManager connpoolmanager.PoolManager, poolerID *clustermetadatapb.ID, tableGroup, shard string, healthProvider HealthProvider, gracePeriod time.Duration, backendVpidTrackingEnabled, killOnDrainTimeout bool) *QueryPoolerServer {
	var exec *executor.Executor
	if poolManager != nil {
		exec = executor.NewExecutor(logger, poolManager, poolerID, backendVpidTrackingEnabled)
	}

	replMetrics, replMetricsErr := replication.NewMetrics()
	if replMetricsErr != nil && logger != nil {
		// Non-fatal: instruments that failed fall back to noop.
		logger.Warn("failed to initialise some replication metrics", "error", replMetricsErr)
	}

	return &QueryPoolerServer{
		logger:         logger,
		poolManager:    poolManager,
		executor:       exec,
		tableGroup:     tableGroup,
		shard:          shard,
		servingStatus:  clustermetadatapb.PoolerServingStatus_DISABLED,
		healthProvider: healthProvider,
		gracePeriod:    gracePeriod,
		stateChanged:   make(chan struct{}),
		drainStats:     newDrainStats(),
		replMetrics:    replMetrics,

		fence:              fenceGate{changed: make(chan struct{}, 1)},
		killOnDrainTimeout: killOnDrainTimeout,
	}
}

// ReplicationMetrics returns the shared replication-tunnel instruments. Used by
// the gRPC StreamReplication handler to derive a per-stream recorder.
func (s *QueryPoolerServer) ReplicationMetrics() *replication.Metrics {
	return s.replMetrics
}

// OnStateChange transitions the query service to match the new serving state.
// Implements PoolerController interface.
//
// This method is only called by the StateManager, which serializes calls behind
// a mutex. Concurrent calls are not possible or expected.
//
// For not-serving transitions, this performs a two-stage graceful drain under a
// single gracePeriod deadline:
//  1. drainReserved — reject new transactions/reservations, keep serving single
//     autocommit queries, and wait for in-flight transactions (reserved
//     connections) to finish.
//  2. drainRegular — also reject single queries, and wait for the remaining
//     in-flight ones to finish, so the cutover happens with zero in-flight work
//     and the subsequent postgres demotion kills nothing.
//  3. Set servingStatus to the not-serving target.
//
// The drain is the one every drain runs (see drain.go), bounded by the grace
// period (none when it is zero). If it runs out of time, the pools are sealed
// and the work left is ended. The transition completes whatever the drain's
// outcome: a pooler that is not serving refuses new work anyway. A drain that
// could not end the work left is logged and counted, not returned, and keeps
// the pools sealed until the pooler serves again. A caller that needs the
// pooler drained before it goes on (the IMPORT hold) asks EnsureDrained.
func (s *QueryPoolerServer) OnStateChange(ctx context.Context, state servingstate.State) error {
	routingRole := state.Routing.Role
	servingStatus := state.ServingStatus
	if s.executor != nil {
		s.executor.SetBackendVpidTrackingWritable(routingRole.Writable())
	}

	s.mu.Lock()

	// Only the hold changed: same status, same routing role. The drain that put
	// the pooler here has already run, and running it again would spend another
	// grace period under the action lock. Record the new reason in place so
	// refusals name it, and leave the transition alone.
	if servingStatus == s.servingStatus && routingRole == s.routingRole && state.Hold != s.hold {
		s.logger.InfoContext(ctx, "serving hold changed",
			"hold_from", s.hold.String(), "hold_to", state.Hold.String(),
			"status", servingStatus.String())
		s.hold = state.Hold
		s.mu.Unlock()
		return nil
	}

	s.logger.InfoContext(ctx, "transitioning serving type",
		"routing_from", s.routingRole.String(), "routing_to", routingRole.String(),
		"status_from", s.servingStatus.String(), "status_to", servingStatus.String())
	fromRole := s.routingRole

	if servingStatus == clustermetadatapb.PoolerServingStatus_SERVING {
		s.setRoutingRoleLocked(routingRole)
		s.servingStatus = servingStatus
		s.hold = state.Hold
		s.drainPhase = drainNone
		s.notServingDrainIncomplete = false
		s.notifyStateChangedLocked()
		s.mu.Unlock()
		// A not-serving drain that failed kept the pools sealed until now.
		if s.poolManager != nil {
			s.releaseSeal(&s.notServingSeal)
		}
		return nil
	}

	// not-serving: begin stage 1 of the graceful drain, or stage 2 when the
	// pooler is already not serving (DRAINING to DISABLED, or a role change
	// while not serving): it serves nothing new, and stage 1 would admit
	// single queries again.
	// The routing role is NOT updated yet — in-flight requests on reserved
	// connections (e.g., COMMIT after a demotion) must still see the old role
	// so that checkTargetLocked allows them to complete.
	s.drainPhase = drainReserved
	if s.servingStatus != clustermetadatapb.PoolerServingStatus_SERVING {
		s.drainPhase = drainRegular
	}
	// Recorded before the drain, not after it with the status: the drain refuses
	// requests while it runs, and those refusals should already name the hold
	// this transition carries rather than the one it replaced.
	s.hold = state.Hold
	s.mu.Unlock()

	// Built from the status being moved to, which s.servingStatus only reaches
	// once the drain below has finished.
	_ = s.runNotServingDrain(ctx, fromRole, notServingRefusal(servingStatus, state.Hold))

	// Complete the transition. The routing role is set here (after drain) so that
	// in-flight requests saw the old role throughout the drain phase.
	s.mu.Lock()
	s.setRoutingRoleLocked(routingRole)
	s.servingStatus = servingStatus
	s.drainPhase = drainNone
	s.notifyStateChangedLocked()
	s.mu.Unlock()
	return nil
}

// notServingRefusal builds the refusal for a request the serving gate turns
// away, naming what refuses it. It takes the status and hold rather than
// reading the server so a drain can build its refusal from the state it is
// transitioning to, which it reaches only once the drain it refuses for has
// finished.
//
// DISABLED outranks the hold: the close path carries the previous hold forward,
// and whatever held the pooler before, a disabled pooler needs reopening before
// it serves again. A drain with no hold says only that it is draining — the
// paths that drain without one, a forced demotion among them, are not a planned
// failover, which sets HoldPlannedFailover.
func notServingRefusal(status clustermetadatapb.PoolerServingStatus, hold servingstate.ServingHold) error {
	if status == clustermetadatapb.PoolerServingStatus_DISABLED {
		return mterrors.NewNotServing("the pooler is disabled")
	}
	if reason := hold.Reason(); reason != "" {
		return mterrors.NewNotServing(reason)
	}
	return mterrors.NewNotServing("the pooler is draining")
}

// notServingLocked builds the refusal from the state the pooler is in now.
// Caller must hold s.mu.
func (s *QueryPoolerServer) notServingLocked() error {
	return notServingRefusal(s.servingStatus, s.hold)
}

// EnsureDrained returns nil once the pooler, not serving, is drained: nothing
// admitted before its not-serving drain still runs or can start. If that drain
// did not drain the pooler (it could not end the work left, or its context
// ended first), EnsureDrained runs it again, refusing everything from the
// start, and returns its error if it still does not drain: ErrDrainIncomplete,
// or ctx's. A pooler that is serving, or whose drain succeeded, returns nil at
// once. The IMPORT hold calls it after draining the pooler,
// before it touches target tables. Serialized with OnStateChange by the
// manager's action lock.
func (s *QueryPoolerServer) EnsureDrained(ctx context.Context) error {
	if s.poolManager == nil {
		return nil
	}
	s.mu.Lock()
	drained := !s.notServingDrainIncomplete || s.servingStatus == clustermetadatapb.PoolerServingStatus_SERVING
	role := s.routingRole
	refusal := s.notServingLocked()
	s.mu.Unlock()
	if drained {
		return nil
	}
	// A pooler that is not serving refuses everything new whatever its drain
	// phase, so the drain's phase moves nothing here.
	return s.runNotServingDrain(ctx, role, refusal)
}

// runNotServingDrain runs the not-serving drain, recorded with role, refusing
// what it drains with refusal, and records whether it drained the pooler
// (notServingDrainIncomplete).
func (s *QueryPoolerServer) runNotServingDrain(ctx context.Context, role servingstate.RoutingRole, refusal error) error {
	err := s.runDrain(ctx, drainSpec{
		reason:  drainReasonFailover,
		role:    role,
		timeout: s.gracePeriod,
		phase:   &s.drainPhase,
		seal:    &s.notServingSeal,
		refusal: refusal,
	})
	s.mu.Lock()
	s.notServingDrainIncomplete = err != nil
	s.mu.Unlock()
	return err
}

// StartRequest checks whether a request should be admitted, based on its
// RequestKind, the current drain phase, on a primary the fence gate, and the
// plan_epoch its target carries. Returns nil if allowed, MTF01 (which the
// gateway buffers + retries on the new primary) if the not-serving drain
// rejects it, MTF02 (which the gateway retries once its catalog snapshot lifts
// the fence) if the fence gate does, or MTF03 (which the gateway retries once
// its catalog snapshot is past the plan_epoch the request claimed) if the request was
// planned under an older catalog than the pooler knows.
//
// Admission matrix:
//
//	kind \ state      | SERVING | drainReserved | drainRegular | not-serving
//	------------------+---------+---------------+--------------+------------
//	ExistingReserved  | allow   | allow         | allow        | allow¹
//	SingleQuery       | allow   | allow         | reject MTF01 | reject MTF01
//	NewReservation    | allow   | reject MTF01  | reject MTF01 | reject MTF01
//
// ¹ ExistingReserved is always admitted regardless of serving status or
// demotion — the reserved connection's existence is the real gate. If the
// connection was force-closed during the drain, the executor returns an honest
// 40001 (transaction aborted) rather than the misleading MTF01. Tablegroup/shard
// mismatches (MTD01) are still rejected for every kind.
//
// The two-stage drain lets single autocommit queries keep flowing while
// transactions finish (drainReserved), then stops them too so the cutover
// happens with zero in-flight work (drainRegular).
//
// On a primary, a fence that is draining or closed refuses before this
// matrix: what the gate refuses is MTF02 whatever the serving status, so the
// gateway waits for the fence to lift and plans again, which may route the
// request elsewhere, rather than buffer for a new primary of a shard that no
// failover will serve sooner. That matters for an unmanaged pooler whose
// external database is down: it stays the routing primary but does not serve.
// An unread gate claims no fence, so the matrix decides first.
//
// A request the matrix admits is then checked against the fence gate
// (checkFenceLocked), which applies only while the routing role is PRIMARY:
//
//	kind \ gate       | open  | unread | fencing: drainReserved | drainRegular | fenced
//	------------------+-------+--------+------------------------+--------------+-------
//	ExistingReserved  | allow | allow  | allow                  | allow        | allow
//	SingleQuery       | allow | MTF02  | allow                  | MTF02        | MTF02
//	NewReservation    | allow | MTF02  | MTF02                  | MTF02        | MTF02
//
// A request the fence gate admits is then checked against the pooler's known
// plan_epoch (checkPlanEpochLocked), whatever the routing role, since a
// replica serves plans as stale as a primary does:
//
//	kind \ target plan_epoch | 0     | >= known | < known
//	-------------------------+-------+----------+--------
//	ExistingReserved         | allow | allow    | allow
//	SingleQuery              | allow | allow    | MTF03
//	NewReservation           | allow | allow    | MTF03
//
// An existing reserved connection is exempt, as from the fence gate: the
// statements of its transaction were admitted when it was reserved. A change
// that moves where rows are written also fences the old location, whose drain
// ends every reservation there before the cutover (see checkPlanEpochLocked).
// A pooler that has learned no plan_epoch yet knows 0, and so refuses nothing;
// one that is behind the gateway never refuses it.
//
// A drain waits for the work it refuses to have left the pooler, but the pool
// counts only the connections it has lent, and an admitted request may still
// be waiting for its connection. So StartRequest counts each request it admits
// in the pool's drain accounting (AddAdmitted), as the kind of connection it
// will hold, until the caller calls Done on the returned Admission. It counts
// it under the lock it admits it under, so a drain that begins after the
// admission waits for the request, and one that began before it refused it.
// An existing reserved connection is already counted, and gets the zero
// Admission.
func (s *QueryPoolerServer) StartRequest(target *query.Target, kind RequestKind) (Admission, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkTargetLocked(target, kind == RequestExistingReserved); err != nil {
		return Admission{}, err
	}
	if kind == RequestExistingReserved {
		return Admission{}, nil
	}
	if err := s.checkRaisedFenceLocked(kind); err != nil {
		return Admission{}, err
	}
	if err := s.checkDrainPhaseLocked(kind); err != nil {
		return Admission{}, err
	}
	if err := s.checkFenceLocked(kind); err != nil {
		return Admission{}, err
	}
	if err := s.checkPlanEpochLocked(target); err != nil {
		return Admission{}, err
	}
	if s.poolManager == nil {
		return Admission{}, nil
	}
	reservation := kind == RequestNewReservation
	s.poolManager.AddAdmitted(reservation)
	return Admission{pm: s.poolManager, reservation: reservation}, nil
}

// Admission is a request StartRequest admitted. The caller must call Done
// exactly once: when the request has finished, or as soon as the connection it
// runs on is counted by the pool for the rest of its life.
type Admission struct {
	pm          connpoolmanager.PoolManager
	reservation bool
}

// Done ends the admission. The zero Admission does nothing.
func (a Admission) Done() {
	if a.pm != nil {
		a.pm.RemoveAdmitted(a.reservation)
	}
}

// checkDrainLocked is StartRequest without the fence gate: the target check
// and the not-serving drain matrix. Caller must hold s.mu.
func (s *QueryPoolerServer) checkDrainLocked(target *query.Target, kind RequestKind) error {
	existingReserved := kind == RequestExistingReserved
	if err := s.checkTargetLocked(target, existingReserved); err != nil {
		return err
	}

	// In-flight operations on an existing reserved connection are admitted
	// regardless of serving status, demotion, or drain phase. The reserved
	// connection itself is the real gate: if it still exists the operation
	// completes on the live backend (postgres is demoted only after the drain
	// finishes); if it was force-closed because the drain exceeded its grace
	// period, the executor returns an honest 40001 so the client retries the
	// whole transaction — rather than the misleading MTF01 signal, which is
	// neither buffered nor retryable for a transaction that no longer exists.
	if existingReserved {
		return nil
	}
	return s.checkDrainPhaseLocked(kind)
}

// checkDrainPhaseLocked is the not-serving drain matrix of StartRequest for a
// new request. Caller must hold s.mu.
func (s *QueryPoolerServer) checkDrainPhaseLocked(kind RequestKind) error {
	switch s.drainPhase {
	case drainNone:
		// Not draining: admit while serving, reject once not-serving.
		if s.servingStatus != clustermetadatapb.PoolerServingStatus_SERVING {
			return s.notServingLocked()
		}
	case drainReserved:
		// Stage 1: keep serving single queries; reject new reservations.
		if kind != RequestSingleQuery {
			return s.notServingLocked()
		}
	default: // drainRegular
		// Stage 2: reject everything new (single queries and reservations).
		return s.notServingLocked()
	}
	return nil
}

// checkTargetLocked validates that the request's target matches this pooler's identity.
//
// Validation rules:
//   - TableGroup and Shard must always match. A mismatch is a routing bug (MTD01).
//   - Leadership: if the target is PRIMARY but this pooler is not the consensus
//     leader, the gateway has stale topology (likely a demotion happened). Returns
//     MTF01 to trigger buffering until the new primary is discovered. All other
//     combinations are allowed (a leader serves both PRIMARY and REPLICA traffic).
//
// existingReserved signals an in-flight operation on an existing reserved
// connection. Such operations bypass the demotion (leader→non-leader) check: the
// reserved connection's existence is the real gate (see StartRequest), so a
// demoted pooler whose reserved connection survived the drain can still conclude
// its transaction, and one whose connection was force-closed surfaces an honest
// 40001 from the executor rather than MTF01. Tablegroup/shard mismatches (real
// routing bugs) are still rejected.
//
// Caller must hold s.mu.
func (s *QueryPoolerServer) checkTargetLocked(target *query.Target, existingReserved bool) error {
	if target == nil {
		return nil
	}

	sk := target.GetShardRef()
	// TODO: add s.database and validate sk.GetDatabase() once
	// QueryPoolerServer is wired with the pooler's bound database.
	if s.tableGroup != "" && sk.GetTableGroup() != "" && sk.GetTableGroup() != s.tableGroup {
		return mterrors.MTD01.New("target tablegroup %q does not match pooler tablegroup %q", sk.GetTableGroup(), s.tableGroup)
	}

	if s.shard != "" && sk.GetShard() != "" && sk.GetShard() != s.shard {
		return mterrors.MTD01.New("target shard %q does not match pooler shard %q", sk.GetShard(), s.shard)
	}

	if existingReserved {
		return nil
	}

	// A leader-bound request (WRITABLE / CONSISTENT) hitting a non-writable pooler
	// means the gateway thinks this pooler is still the primary, but it is not the
	// writable leader (demoted, or not yet done promoting). Return MTF01 to trigger
	// buffering. Both modes gate on the routing role: writes must not land on an
	// older consensus timeline, and read-your-writes reads must not be served by a
	// not-yet-writable (still promoting) or superseded/deposed leader — they buffer
	// until a writable leader exists rather than returning a stale read.
	switch target.GetMode() {
	case query.Mode_MODE_WRITABLE, query.Mode_MODE_CONSISTENT:
		if s.routingRole != servingstate.RoutingRolePrimary {
			return mterrors.NewNotServing("this pooler is not the writable primary of its shard")
		}
	}

	return nil
}

// notifyStateChangedLocked closes the stateChanged channel to wake any
// AwaitStateChange callers, then replaces it with a fresh channel.
// Caller must hold s.mu.
func (s *QueryPoolerServer) notifyStateChangedLocked() {
	close(s.stateChanged)
	s.stateChanged = make(chan struct{})
}

// AwaitStateChange blocks until the pooler's routing role and serving status
// match the given targets, or ctx is cancelled. Used by the health streamer to
// ensure the query server is ready before broadcasting the new state.
func (s *QueryPoolerServer) AwaitStateChange(ctx context.Context, routingRole servingstate.RoutingRole, servingStatus clustermetadatapb.PoolerServingStatus) {
	for {
		s.mu.Lock()
		if s.routingRole == routingRole && s.servingStatus == servingStatus {
			s.mu.Unlock()
			return
		}
		ch := s.stateChanged
		s.mu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return
		}
	}
}

// IsServing returns true if currently serving queries.
// Implements PoolerController interface.
func (s *QueryPoolerServer) IsServing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.servingStatus == clustermetadatapb.PoolerServingStatus_SERVING
}

// IsHealthy checks if the controller is healthy.
// Implements PoolerController interface.
func (s *QueryPoolerServer) IsHealthy() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.executor == nil {
		return errors.New("executor not initialized")
	}

	if s.poolManager == nil {
		return errors.New("pool manager not initialized")
	}

	// The pool manager handles connection health internally.
	// If we have the executor and pool manager, we're healthy.
	return nil
}

// RegisterGRPCServices registers gRPC services (called by manager during startup).
// Implements PoolerController interface.
func (s *QueryPoolerServer) RegisterGRPCServices() {
	s.registerGRPCServices()
}

// Executor returns the executor instance for use by gRPC service handlers.
// Implements PoolerController interface.
// Returns error if the pooler is not initialized.
//
// Note: Callers must call StartRequest() before Executor() to check serving state.
// StartRequest returns MTF01 when not serving or shutting down, which the gateway
// uses to trigger failover buffering.
func (s *QueryPoolerServer) Executor() (queryservice.QueryService, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.executor == nil {
		return nil, errors.New("executor not initialized - pool manager was nil")
	}

	return s.executor, nil
}

// SetPubSubListener sets the PubSub listener on the pooler server.
// The listener is created and managed by the MultipoolerManager.
func (s *QueryPoolerServer) SetPubSubListener(l *pubsub.Listener) {
	s.pubsubListener.Store(l)
}

// PubSubListener returns the shared PubSub listener (may be nil).
func (s *QueryPoolerServer) PubSubListener() *pubsub.Listener {
	return s.pubsubListener.Load()
}

// PoolManager returns the pool manager instance.
// This is used by GetAuthCredentials to query pg_authid using an admin connection,
// which works even before the executor is fully initialized during bootstrap.
func (s *QueryPoolerServer) PoolManager() connpoolmanager.PoolManager {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.poolManager
}

// InternalQueryService returns the executor as an InternalQueryService for internal queries.
// Implements PoolerController interface.
//
// It bypasses StartRequest, and with it the drain and the fence gate: the manager's
// catalog writes must run while the catalog shard is fenced (see fence_gate.go).
func (s *QueryPoolerServer) InternalQueryService() executor.InternalQueryService {
	// Explicit nil check required: returning a nil *Executor directly would produce a
	// non-nil interface value wrapping a nil pointer, causing callers' == nil checks to
	// pass but method calls on the interface to panic.
	if s.executor == nil {
		return nil
	}
	return s.executor
}

// HealthProvider returns the health provider for streaming health updates.
func (s *QueryPoolerServer) HealthProvider() HealthProvider {
	return s.healthProvider
}
