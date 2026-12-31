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

package scatterconn

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/mterrors"
	pgClient "github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/queryservice"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	querypb "github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// mockGateway is a mock implementation of poolergateway.Gateway for testing.
type mockGateway struct {
	// targets records the target of every StreamExecute, PortalStreamExecute,
	// CopyReady and CopyOutReady, in order.
	targets []*querypb.Target

	// StreamExecute tracking
	streamExecuteCalled         bool
	streamExecuteSQL            string
	streamExecuteOpts           *querypb.ExecuteOptions
	streamExecuteReservationOps *querypb.ReservationOptions
	streamExecuteErr            error
	streamExecuteReturnState    *querypb.ReservedState

	// PortalStreamExecute tracking
	portalCalled         bool
	portalOpts           *querypb.ExecuteOptions
	portalReservationOps *querypb.ReservationOptions
	portalReturnState    *querypb.ReservedState
	portalErr            error

	// QueryServiceByID tracking
	queryServiceByIDCalled bool
	queryServiceByIDErr    error

	// ConcludeTransaction tracking
	concludeTransactionResult          *sqltypes.Result
	concludeRollbackSessionSettings    map[string]string
	releaseReservedConnectionSettings  map[string]string
	concludeRollbackSessionSettingsSet bool
	concludeTransactionReturnState     *querypb.ReservedState
	concludeTransactionErr             error

	// CopyReady tracking
	copyReadyFormat         int16
	copyReadyColumnFormats  []int16
	copyReadyReturnState    *querypb.ReservedState
	copyReadyReservationOps *querypb.ReservationOptions
	copyReadyErr            error

	// CopyOutReady tracking
	copyOutReadyReturnState    *querypb.ReservedState
	copyOutReadyReservationOps *querypb.ReservationOptions
	copyOutReadyErr            error

	// CopyFinalize tracking
	copyFinalizeResult      *sqltypes.Result
	copyFinalizeReturnState *querypb.ReservedState
	copyFinalizeErr         error

	// CopyAbort tracking
	copyAbortReturnState *querypb.ReservedState
	copyAbortErr         error

	// Describe tracking
	describeOpts *querypb.ExecuteOptions
	describeErr  error

	// Callback control
	callbackResult *sqltypes.Result

	// StreamReplication tracking
	streamReplicationInit   *multipoolerpb.StreamReplicationInit
	streamReplicationStream multipoolerpb.MultipoolerService_StreamReplicationClient
	streamReplicationErr    error

	// ReleaseReservedConnection tracking
	releaseReservedConnectionKeepSticky  bool
	releaseReservedConnectionReturnState *querypb.ReservedState
	releaseReservedConnectionErr         error

	// DiscardTempTables tracking
	discardTempTablesErr error

	// CancelReservedConnection tracking
	cancelReservedConnectionCalls    []*querypb.ExecuteOptions
	cancelReservedConnectionTargets  []*querypb.Target
	cancelReservedConnectionSignaled bool
	cancelReservedConnectionErr      error

	// duringConcludeTransaction, when set, runs while ConcludeTransaction is
	// in flight.
	duringConcludeTransaction func()
}

// StreamExecute implements queryservice.QueryService.
func (m *mockGateway) StreamExecute(_ context.Context, target *querypb.Target, sql string, opts *querypb.ExecuteOptions, reservationOpts *querypb.ReservationOptions, callback func(context.Context, *sqltypes.Result) error) (*querypb.ReservedState, error) {
	m.targets = append(m.targets, target)
	m.streamExecuteCalled = true
	m.streamExecuteSQL = sql
	m.streamExecuteOpts = opts
	m.streamExecuteReservationOps = reservationOpts
	if m.streamExecuteErr != nil {
		return m.streamExecuteReturnState, m.streamExecuteErr
	}
	if m.callbackResult != nil {
		if err := callback(context.Background(), m.callbackResult); err != nil {
			return m.streamExecuteReturnState, err
		}
	}
	return m.streamExecuteReturnState, nil
}

// QueryServiceByID implements poolergateway.Gateway.
func (m *mockGateway) QueryServiceByID(_ context.Context, _ *clustermetadatapb.ID, _ *querypb.Target) (queryservice.QueryService, error) {
	m.queryServiceByIDCalled = true
	if m.queryServiceByIDErr != nil {
		return nil, m.queryServiceByIDErr
	}
	return m, nil
}

// Unused interface methods.
func (m *mockGateway) ExecuteQuery(context.Context, *querypb.Target, string, *querypb.ExecuteOptions) (*sqltypes.Result, *querypb.ReservedState, error) {
	return nil, nil, nil
}

func (m *mockGateway) PortalStreamExecute(_ context.Context, target *querypb.Target, _ *querypb.PreparedStatement, _ *querypb.Portal, opts *querypb.ExecuteOptions, _ *multipoolerpb.PortalExecuteOptions, reservationOpts *querypb.ReservationOptions, callback func(context.Context, *sqltypes.Result) error) (*querypb.ReservedState, error) {
	m.targets = append(m.targets, target)
	m.portalCalled = true
	m.portalOpts = opts
	m.portalReservationOps = reservationOpts
	if m.portalErr != nil {
		return m.portalReturnState, m.portalErr
	}
	if m.callbackResult != nil {
		if err := callback(context.Background(), m.callbackResult); err != nil {
			return m.portalReturnState, err
		}
	}
	return m.portalReturnState, nil
}

func (m *mockGateway) Describe(_ context.Context, _ *querypb.Target, _ *querypb.PreparedStatement, _ *querypb.Portal, opts *querypb.ExecuteOptions) (*querypb.StatementDescription, error) {
	m.describeOpts = opts
	return nil, m.describeErr
}

func (m *mockGateway) Close() error { return nil }

func (m *mockGateway) CopyReady(_ context.Context, target *querypb.Target, _ string, _ *querypb.ExecuteOptions, reservationOpts *querypb.ReservationOptions) (int16, []int16, *querypb.ReservedState, error) {
	m.targets = append(m.targets, target)
	m.copyReadyReservationOps = reservationOpts
	return m.copyReadyFormat, m.copyReadyColumnFormats, m.copyReadyReturnState, m.copyReadyErr
}

func (m *mockGateway) CopySendData(context.Context, *querypb.Target, []byte, *querypb.ExecuteOptions) error {
	return nil
}

func (m *mockGateway) CopyFinalize(_ context.Context, _ *querypb.Target, _ []byte, _ *querypb.ExecuteOptions) (*sqltypes.Result, *querypb.ReservedState, error) {
	return m.copyFinalizeResult, m.copyFinalizeReturnState, m.copyFinalizeErr
}

func (m *mockGateway) CopyAbort(_ context.Context, _ *querypb.Target, _ string, _ *querypb.ExecuteOptions) (*querypb.ReservedState, error) {
	return m.copyAbortReturnState, m.copyAbortErr
}

func (m *mockGateway) CopyOutReady(_ context.Context, target *querypb.Target, _ string, _ *querypb.ExecuteOptions, reservationOpts *querypb.ReservationOptions) (int16, []int16, []*mterrors.PgDiagnostic, *querypb.ReservedState, error) {
	m.targets = append(m.targets, target)
	m.copyOutReadyReservationOps = reservationOpts
	return 0, nil, nil, m.copyOutReadyReturnState, m.copyOutReadyErr
}

func (m *mockGateway) CopyOutStream(_ context.Context, _ *querypb.Target, _ *querypb.ExecuteOptions, _ func(pgClient.CopyOutMessage) error) (*sqltypes.Result, *querypb.ReservedState, error) {
	return nil, nil, nil
}

func (m *mockGateway) ReleaseReservedConnection(_ context.Context, _ *querypb.Target, options *querypb.ExecuteOptions, keepStickyReservations bool) (*querypb.ReservedState, error) {
	m.releaseReservedConnectionKeepSticky = keepStickyReservations
	m.releaseReservedConnectionSettings = options.GetSessionSettings()
	return m.releaseReservedConnectionReturnState, m.releaseReservedConnectionErr
}

func (m *mockGateway) CancelReservedConnection(_ context.Context, target *querypb.Target, options *querypb.ExecuteOptions) (bool, error) {
	m.cancelReservedConnectionTargets = append(m.cancelReservedConnectionTargets, target)
	m.cancelReservedConnectionCalls = append(m.cancelReservedConnectionCalls, options)
	return m.cancelReservedConnectionSignaled, m.cancelReservedConnectionErr
}

func (m *mockGateway) ConcludeTransaction(_ context.Context, _ *querypb.Target, _ *querypb.ExecuteOptions, _ multipoolerpb.TransactionConclusion, _ []string, _ bool, _ bool, rollbackSessionSettings map[string]string) (*sqltypes.Result, *querypb.ReservedState, error) {
	m.concludeRollbackSessionSettings = rollbackSessionSettings
	m.concludeRollbackSessionSettingsSet = true
	if m.duringConcludeTransaction != nil {
		m.duringConcludeTransaction()
	}
	return m.concludeTransactionResult, m.concludeTransactionReturnState, m.concludeTransactionErr
}

func (m *mockGateway) DiscardTempTables(ctx context.Context, target *querypb.Target, options *querypb.ExecuteOptions) (*sqltypes.Result, *querypb.ReservedState, error) {
	return nil, nil, m.discardTempTablesErr
}

func (m *mockGateway) StreamReplication(_ context.Context, init *multipoolerpb.StreamReplicationInit) (queryservice.ReplicationStream, error) {
	m.streamReplicationInit = init
	return m.streamReplicationStream, m.streamReplicationErr
}

// newTestConn creates a test server.Conn for ScatterConn tests.
func newTestConn() *server.Conn {
	return server.NewTestConn(&bytes.Buffer{}).Conn
}

func TestScatterConn_Case1_ExistingReservedConnection(t *testing.T) {
	gw := &mockGateway{
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	// Simulates a COMMIT/ROLLBACK AND CHAIN that kept this reservation active:
	// transaction_primitive.go restores PendingBeginQuery to signal the new
	// transaction has not run a statement yet, even though PostgreSQL already
	// started it via CHAIN, so ReservationReasons already includes
	// ReasonTransaction below.
	state.PendingBeginQuery = "BEGIN"

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT 1", nil, state, engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.queryServiceByIDCalled, "should use QueryServiceByID for existing reserved connection")
	require.True(t, gw.streamExecuteCalled, "should call StreamExecute on the found query service")
	require.Equal(t, "SELECT 1", gw.streamExecuteSQL)
	require.Equal(t, uint64(42), gw.streamExecuteOpts.ReservedConnectionId)
	require.Nil(t, gw.streamExecuteReservationOps,
		"already transactional, so this must not be resent as a real BeginQuery")
	require.Empty(t, state.PendingBeginQuery,
		"a statement reaching the backend on the reused reservation answers it, even though it was not sent as a real BeginQuery")
}

func TestScatterConn_Case2_InTransactionNoReservedConn(t *testing.T) {
	gw := &mockGateway{
		streamExecuteReturnState: &querypb.ReservedState{
			ReservedConnectionId: 77,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		},
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT 1", nil, state, engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.streamExecuteCalled, "should call StreamExecute")
	require.Equal(t, "SELECT 1", gw.streamExecuteSQL)
	require.NotNil(t, gw.streamExecuteReservationOps, "should pass ReservationOptions")
	require.NotEqual(t, uint32(0), gw.streamExecuteReservationOps.GetReasons(), "should set reasons")
	require.False(t, gw.queryServiceByIDCalled)

	// Verify state was updated with the reserved connection
	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss)
	require.Equal(t, uint64(77), ss.ReservedState.GetReservedConnectionId())
}

func TestScatterConn_Case2_ReserveError(t *testing.T) {
	gw := &mockGateway{
		streamExecuteErr: errors.New("reserve failed"),
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT 1", nil, state, engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err)
	require.Contains(t, err.Error(), "reserve failed")
	require.True(t, gw.streamExecuteCalled, "should call StreamExecute")
	require.NotNil(t, gw.streamExecuteReservationOps, "should pass ReservationOptions")
	require.NotEqual(t, uint32(0), gw.streamExecuteReservationOps.GetReasons(), "should set reasons")
	// State should not be updated
	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	require.Nil(t, state.GetMatchingShardState(target))
}

// TestScatterConn_Case1_LogicalReplicationSlotPromotesExistingReservation
// verifies that a statement creating a logical replication slot on an
// already-reserved connection (e.g. inside an open transaction) ORs the
// logical-replication reason onto the existing reservation, exercising
// reservationReasonsForExecInfo's LogicalReplicationSlot branch from Case 1.
func TestScatterConn_Case1_LogicalReplicationSlotPromotesExistingReservation(t *testing.T) {
	gw := &mockGateway{
		callbackResult:           &sqltypes.Result{CommandTag: "SELECT 1"},
		streamExecuteReturnState: &querypb.ReservedState{ReservedConnectionId: 42, ReservationReasons: protoutil.ReasonTransaction | protoutil.ReasonLogicalReplication},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT pg_create_logical_replication_slot('s1', 'test_decoding', true)", nil, state,
		engine.PlanExecInfo{LogicalReplicationSlot: true}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.queryServiceByIDCalled, "should use QueryServiceByID for existing reserved connection")
	require.NotNil(t, gw.streamExecuteReservationOps, "should carry the promoted reservation reason")
	require.True(t, protoutil.HasLogicalReplicationReason(gw.streamExecuteReservationOps.GetReasons()))
}

// TestScatterConn_Case2_LogicalReplicationSlotReservesNewConn verifies that a
// statement creating a logical replication slot with no existing reservation
// and no open transaction still reserves a new connection with
// ReasonLogicalReplication.
func TestScatterConn_Case2_LogicalReplicationSlotReservesNewConn(t *testing.T) {
	gw := &mockGateway{
		streamExecuteReturnState: &querypb.ReservedState{
			ReservedConnectionId: 77,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonLogicalReplication,
		},
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn() // not in a transaction

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT pg_create_logical_replication_slot('s1', 'test_decoding', true)", nil, state,
		engine.PlanExecInfo{LogicalReplicationSlot: true}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.streamExecuteCalled)
	require.NotNil(t, gw.streamExecuteReservationOps)
	require.True(t, protoutil.HasLogicalReplicationReason(gw.streamExecuteReservationOps.GetReasons()))

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss)
	require.Equal(t, uint64(77), ss.ReservedState.GetReservedConnectionId())
}

// TestScatterConn_Case2_AdvisoryLockReservesNewConn verifies that a statement
// acquiring a session-level advisory lock with no existing reservation and no
// open transaction still reserves a new connection with
// ReasonSessionAdvisoryLock, exercising reservationReasonsForExecInfo's
// AdvisoryLock branch (otherwise only covered by the endtoend advisory-lock
// suite, which doesn't count toward this package's own unit coverage).
func TestScatterConn_Case2_AdvisoryLockReservesNewConn(t *testing.T) {
	gw := &mockGateway{
		streamExecuteReturnState: &querypb.ReservedState{
			ReservedConnectionId: 88,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonSessionAdvisoryLock,
		},
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn() // not in a transaction

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT pg_advisory_lock(1)", nil, state,
		engine.PlanExecInfo{AdvisoryLock: true}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.streamExecuteCalled)
	require.NotNil(t, gw.streamExecuteReservationOps)
	require.True(t, protoutil.HasSessionAdvisoryLockReason(gw.streamExecuteReservationOps.GetReasons()))

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss)
	require.Equal(t, uint64(88), ss.ReservedState.GetReservedConnectionId())
}

// TestScatterConn_Case1_SetSeedPromotesExistingReservation verifies that a
// setseed(...) call on an already-reserved connection (e.g. inside an open
// transaction) ORs the set-seed reason onto the existing reservation,
// exercising reservationReasonsForExecInfo's SetSeed branch from Case 1.
func TestScatterConn_Case1_SetSeedPromotesExistingReservation(t *testing.T) {
	gw := &mockGateway{
		callbackResult:           &sqltypes.Result{CommandTag: "SELECT 1"},
		streamExecuteReturnState: &querypb.ReservedState{ReservedConnectionId: 42, ReservationReasons: protoutil.ReasonTransaction | protoutil.ReasonSetSeed},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT setseed(0.5)", nil, state,
		engine.PlanExecInfo{SetSeed: true}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.queryServiceByIDCalled, "should use QueryServiceByID for existing reserved connection")
	require.NotNil(t, gw.streamExecuteReservationOps, "should carry the promoted reservation reason")
	require.True(t, protoutil.HasSetSeedReason(gw.streamExecuteReservationOps.GetReasons()))
}

// TestScatterConn_Case2_SetSeedReservesNewConn verifies that a setseed(...)
// call with no existing reservation and no open transaction still reserves a
// new connection with ReasonSetSeed.
func TestScatterConn_Case2_SetSeedReservesNewConn(t *testing.T) {
	gw := &mockGateway{
		streamExecuteReturnState: &querypb.ReservedState{
			ReservedConnectionId: 89,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonSetSeed,
		},
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn() // not in a transaction

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT setseed(0.5)", nil, state,
		engine.PlanExecInfo{SetSeed: true}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.streamExecuteCalled)
	require.NotNil(t, gw.streamExecuteReservationOps)
	require.True(t, protoutil.HasSetSeedReason(gw.streamExecuteReservationOps.GetReasons()))

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss)
	require.Equal(t, uint64(89), ss.ReservedState.GetReservedConnectionId())
}

// TestScatterConn_UnsafeConnection_PlainStatementReserves guards the crux of
// unsafe connection: even a plain statement (no transaction/temp/lock — what
// would otherwise take the unreserved Case 3 path) must reserve+quarantine its
// own backend, carrying ReasonUnsafeConnection. Without the gate including
// conn.UnsafeConnection(), such a statement would run on a shared pooled backend
// and leak any untracked state it changed.
func TestScatterConn_UnsafeConnection_PlainStatementReserves(t *testing.T) {
	gw := &mockGateway{
		streamExecuteReturnState: &querypb.ReservedState{
			ReservedConnectionId: 91,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonUnsafeConnection,
		},
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := server.NewTestConn(&bytes.Buffer{}, server.WithTestUnsafeConnection()).Conn // direct, not in a txn

	// A plain SELECT: no transaction, no temp table, no lock — the one that used
	// to take the unreserved path.
	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT 1", nil, state,
		engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.streamExecuteCalled)
	require.NotNil(t, gw.streamExecuteReservationOps, "an unsafe connection must reserve even for a plain statement")
	require.True(t, protoutil.HasUnsafeConnectionReason(gw.streamExecuteReservationOps.GetReasons()))
}

// TestScatterConn_UnsafeConnection_CopyReserves guards that a first COPY
// FROM/TO STDIN on an unsafe connection (no transaction, no prior reservation)
// still reserves and quarantines its backend with ReasonUnsafeConnection.
// Without it, a trigger or function that changes untracked session state during
// COPY would run on a pooled backend that is then recycled to another client.
func TestScatterConn_UnsafeConnection_CopyReserves(t *testing.T) {
	newDirectConn := func() *server.Conn {
		return server.NewTestConn(&bytes.Buffer{}, server.WithTestUnsafeConnection()).Conn // direct, not in a txn
	}
	reservedState := func() *querypb.ReservedState {
		return &querypb.ReservedState{
			ReservedConnectionId: 77,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonUnsafeConnection,
		}
	}

	t.Run("COPY FROM STDIN", func(t *testing.T) {
		gw := &mockGateway{copyReadyReturnState: reservedState()}
		sc := NewScatterConn(gw, slog.Default())
		state := handler.NewMultigatewayConnectionState()

		_, _, err := sc.CopyInitiate(context.Background(), newDirectConn(), "tg1", "", "COPY t FROM STDIN", 0, state,
			func(_ context.Context, _ *sqltypes.Result) error { return nil })

		require.NoError(t, err)
		require.NotNil(t, gw.copyReadyReservationOps, "an unsafe connection must reserve for a first COPY FROM STDIN")
		require.True(t, protoutil.HasUnsafeConnectionReason(gw.copyReadyReservationOps.GetReasons()))
	})

	t.Run("COPY TO STDOUT", func(t *testing.T) {
		gw := &mockGateway{copyOutReadyReturnState: reservedState()}
		sc := NewScatterConn(gw, slog.Default())
		state := handler.NewMultigatewayConnectionState()

		_, _, _, err := sc.CopyOutInitiate(context.Background(), newDirectConn(), "tg1", "", "COPY t TO STDOUT", 0, state)

		require.NoError(t, err)
		require.NotNil(t, gw.copyOutReadyReservationOps, "an unsafe connection must reserve for a first COPY TO STDOUT")
		require.True(t, protoutil.HasUnsafeConnectionReason(gw.copyOutReadyReservationOps.GetReasons()))
	})
}

// TestScatterConn_ReleaseAllReservedConnections_StickyUpdatesNotClears
// verifies that when the multipooler leaves a connection reserved because a
// sticky reason (ReasonSetSeed) survived (keepStickyReservations=true, the
// DISCARD ALL path), ScatterConn updates the shard's local state to the
// returned reservation rather than clearing it, mirroring DiscardTempTables.
func TestScatterConn_ReleaseAllReservedConnections_StickyUpdatesNotClears(t *testing.T) {
	gw := &mockGateway{
		releaseReservedConnectionReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonSetSeed,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonSetSeed,
	})

	err := sc.ReleaseAllReservedConnections(context.Background(), conn, state, true)

	require.NoError(t, err)
	require.True(t, gw.releaseReservedConnectionKeepSticky, "DISCARD ALL must request sticky preservation")

	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss, "shard state must be updated, not cleared, while a sticky reason survives")
	assert.Equal(t, uint64(42), ss.ReservedState.GetReservedConnectionId())
	assert.True(t, protoutil.HasSetSeedReason(ss.ReservedState.GetReservationReasons()))
}

// TestScatterConn_ReleaseAllReservedConnections_FullyReleasedClears verifies
// that when the multipooler fully releases a connection (no sticky reason
// remained, or keepStickyReservations was false for a real disconnect),
// ScatterConn clears the shard's local state.
func TestScatterConn_ReleaseAllReservedConnections_FullyReleasedClears(t *testing.T) {
	gw := &mockGateway{} // releaseReservedConnectionReturnState left nil: fully released
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonSetSeed,
	})

	err := sc.ReleaseAllReservedConnections(context.Background(), conn, state, false)

	require.NoError(t, err)
	require.False(t, gw.releaseReservedConnectionKeepSticky, "real disconnect must not request sticky preservation")
	assert.Nil(t, state.GetMatchingShardState(target), "shard state must be cleared once fully released")
}

// testPortalInfo builds a minimal PortalInfo for portal-path ScatterConn tests.
func testPortalInfo() *preparedstatement.PortalInfo {
	return &preparedstatement.PortalInfo{
		Portal: &querypb.Portal{Name: "portal1"},
		PreparedStatementInfo: &preparedstatement.PreparedStatementInfo{
			PreparedStatement: &querypb.PreparedStatement{Name: "stmt1", Query: "SELECT 1"},
		},
	}
}

// TestScatterConn_Portal_FirstStatementReservesViaPortalRPC verifies that a
// portal which opens a transaction while no reserved connection exists yet
// reserves atomically through PortalStreamExecute's reservation options — with
// no separate no-op "SELECT 1" StreamExecute round trip.
func TestScatterConn_Portal_FirstStatementReservesViaPortalRPC(t *testing.T) {
	gw := &mockGateway{
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
		portalReturnState: &querypb.ReservedState{
			ReservedConnectionId: 99,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTransaction,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	err := sc.PortalStreamExecute(context.Background(), "tg1", "", conn, state,
		testPortalInfo(), 0, false,
		engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.portalCalled, "should call PortalStreamExecute")
	require.False(t, gw.streamExecuteCalled, "must NOT issue a no-op SELECT 1 StreamExecute reserve")
	require.NotNil(t, gw.portalReservationOps, "should pass reservation options on the portal RPC")
	require.True(t, protoutil.HasTransactionReason(gw.portalReservationOps.GetReasons()),
		"reservation options should carry the transaction reason")
	require.Zero(t, gw.portalOpts.GetReservedConnectionId(),
		"no reserved connection id yet — the multipooler reserves one")

	// State updated with the authoritative reserved connection from the portal RPC.
	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss)
	require.Equal(t, uint64(99), ss.ReservedState.GetReservedConnectionId())
}

// TestScatterConn_Portal_TempTableReservesViaPortalRPC verifies the temp-table
// reservation reason is carried on the portal RPC (and the pending one-shot flag
// is cleared) when a portal is the first statement needing a reserved backend.
func TestScatterConn_Portal_TempTableReservesViaPortalRPC(t *testing.T) {
	gw := &mockGateway{
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
		portalReturnState: &querypb.ReservedState{
			ReservedConnectionId: 100,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTempTable,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn() // not in a transaction

	err := sc.PortalStreamExecute(context.Background(), "tg1", "", conn, state,
		testPortalInfo(), 0, false,
		engine.PlanExecInfo{TempTable: true}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.portalCalled)
	require.False(t, gw.streamExecuteCalled, "must NOT issue a no-op SELECT 1 reserve")
	require.NotNil(t, gw.portalReservationOps)
	require.True(t, protoutil.HasTempTableReason(gw.portalReservationOps.GetReasons()))
}

// TestScatterConn_Portal_ExistingReservedConnNoReserveReasons verifies that when
// a reserved connection already exists, the portal runs on it and carries no new
// reservation reasons (behavior preserved from before the refactor).
func TestScatterConn_Portal_ExistingReservedConnNoReserveReasons(t *testing.T) {
	gw := &mockGateway{
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
		portalReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTransaction,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	// Simulates a COMMIT/ROLLBACK AND CHAIN that kept this reservation active:
	// see TestScatterConn_Case1_ExistingReservedConnection.
	state.PendingBeginQuery = "BEGIN"

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.PortalStreamExecute(context.Background(), "tg1", "", conn, state,
		testPortalInfo(), 0, false,
		engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.portalCalled)
	require.True(t, gw.queryServiceByIDCalled, "should route to the reserved connection's pooler")
	require.False(t, gw.streamExecuteCalled)
	require.Equal(t, uint64(42), gw.portalOpts.GetReservedConnectionId())
	require.Nil(t, gw.portalReservationOps, "existing reservation needs no new reasons")
	require.Empty(t, state.PendingBeginQuery,
		"a portal reaching the backend on the reused reservation answers it, even though it was not sent as a real BeginQuery")
}

// TestScatterConn_Portal_ExistingReservationPromotedByDeferredBegin: a
// deferred BEGIN (user or the pipeline's synthetic one) whose first routed
// statement is a portal reaching a backend already pinned for a
// non-transactional reason (temp table, advisory lock) must promote that
// reservation to a transaction and carry the BEGIN text on the portal RPC —
// mirroring StreamExecute's Case 1. Dropping it would run the statement in
// autocommit on the pinned backend and silently lose the transaction.
func TestScatterConn_Portal_ExistingReservationPromotedByDeferredBegin(t *testing.T) {
	gw := &mockGateway{
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
		portalReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTempTable | protoutil.ReasonTransaction,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock) // BEGIN accepted, deferred
	state.PendingBeginQuery = "BEGIN ISOLATION LEVEL SERIALIZABLE"

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTempTable, // pinned, but not transactional
	})

	err := sc.PortalStreamExecute(context.Background(), "tg1", "", conn, state,
		testPortalInfo(), 0, false,
		engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.portalCalled)
	require.Equal(t, uint64(42), gw.portalOpts.GetReservedConnectionId(),
		"the transaction must start on the already-pinned backend")
	require.NotNil(t, gw.portalReservationOps, "the deferred BEGIN must ride the portal RPC")
	require.True(t, protoutil.HasTransactionReason(gw.portalReservationOps.GetReasons()),
		"the reservation must be promoted to a transaction")
	require.Equal(t, "BEGIN ISOLATION LEVEL SERIALIZABLE", gw.portalReservationOps.GetBeginQuery(),
		"the user's BEGIN text (options included) must be sent, not dropped")
	require.Empty(t, state.PendingBeginQuery)
}

// TestScatterConn_Portal_LogicalReplicationSlotReservesViaPortalRPC verifies
// the logical-replication reservation reason is carried on the portal RPC
// when a portal creating a logical replication slot is the first statement
// needing a reserved backend (Case 2, extended protocol).
func TestScatterConn_Portal_LogicalReplicationSlotReservesViaPortalRPC(t *testing.T) {
	gw := &mockGateway{
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
		portalReturnState: &querypb.ReservedState{
			ReservedConnectionId: 100,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonLogicalReplication,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn() // not in a transaction

	err := sc.PortalStreamExecute(context.Background(), "tg1", "", conn, state,
		testPortalInfo(), 0, false,
		engine.PlanExecInfo{LogicalReplicationSlot: true}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.portalCalled)
	require.False(t, gw.streamExecuteCalled, "must NOT issue a no-op SELECT 1 reserve")
	require.NotNil(t, gw.portalReservationOps)
	require.True(t, protoutil.HasLogicalReplicationReason(gw.portalReservationOps.GetReasons()))
}

// TestScatterConn_Portal_LogicalReplicationSlotPromotesExistingReservation
// verifies that a portal creating a logical replication slot on an
// already-reserved connection ORs the logical-replication reason onto the
// existing reservation (Case 1, extended protocol) — the narrower promotion
// path that, unlike StreamExecute's Case 1, does not also promote TempTable.
func TestScatterConn_Portal_LogicalReplicationSlotPromotesExistingReservation(t *testing.T) {
	gw := &mockGateway{
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
		portalReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTransaction | protoutil.ReasonLogicalReplication,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.PortalStreamExecute(context.Background(), "tg1", "", conn, state,
		testPortalInfo(), 0, false,
		engine.PlanExecInfo{LogicalReplicationSlot: true}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.portalCalled)
	require.True(t, gw.queryServiceByIDCalled, "should route to the reserved connection's pooler")
	require.NotNil(t, gw.portalReservationOps, "should carry the promoted reservation reason")
	require.True(t, protoutil.HasLogicalReplicationReason(gw.portalReservationOps.GetReasons()))
}

// TestScatterConn_Portal_AdvisoryLockPromotesExistingReservation verifies that
// a portal acquiring a session-level advisory lock on an already-reserved
// connection ORs the advisory-lock reason onto the existing reservation
// (Case 1, extended protocol).
func TestScatterConn_Portal_AdvisoryLockPromotesExistingReservation(t *testing.T) {
	gw := &mockGateway{
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
		portalReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTransaction | protoutil.ReasonSessionAdvisoryLock,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.PortalStreamExecute(context.Background(), "tg1", "", conn, state,
		testPortalInfo(), 0, false,
		engine.PlanExecInfo{AdvisoryLock: true}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.portalCalled)
	require.True(t, gw.queryServiceByIDCalled, "should route to the reserved connection's pooler")
	require.NotNil(t, gw.portalReservationOps, "should carry the promoted reservation reason")
	require.True(t, protoutil.HasSessionAdvisoryLockReason(gw.portalReservationOps.GetReasons()))
}

func TestScatterConn_Portal_ErrorAppliesReturnedReservedState(t *testing.T) {
	pgErr := mterrors.NewPgError("ERROR", mterrors.PgSSSyntaxError, "boom", "")
	gw := &mockGateway{
		portalErr: pgErr,
		portalReturnState: &querypb.ReservedState{
			ReservedConnectionId: 43,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTransaction,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget(conn.Database(), "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.PortalStreamExecute(context.Background(), "tg1", "", conn, state,
		testPortalInfo(), 0, false,
		engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.ErrorIs(t, err, pgErr)
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss)
	require.Equal(t, uint64(43), ss.ReservedState.GetReservedConnectionId(),
		"gateway must keep the multipooler's surviving reserved state after a portal error")
}

func TestScatterConn_NewTransactionErrorAppliesReturnedReservedState(t *testing.T) {
	gw := &mockGateway{
		streamExecuteErr: errors.New("insert failed"),
		streamExecuteReturnState: &querypb.ReservedState{
			ReservedConnectionId: 88,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTransaction,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "INSERT INTO t VALUES (1)", nil, state, engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err)
	target := protoutil.NewTarget(conn.Database(), "tg1", "", querypb.Mode_MODE_WRITABLE)
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss)
	require.Equal(t, uint64(88), ss.ReservedState.GetReservedConnectionId(),
		"gateway must track the reserved backend returned with a first-statement transaction error")
}

func TestScatterConn_Case3_NotInTransaction(t *testing.T) {
	gw := &mockGateway{
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	// TxState is Idle (default)

	err := sc.StreamExecute(context.Background(), newTestConn(), "tg1", "", "SELECT 1", nil, state, engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.True(t, gw.streamExecuteCalled, "should call regular StreamExecute")
	require.Equal(t, "SELECT 1", gw.streamExecuteSQL)
	require.False(t, gw.queryServiceByIDCalled, "should not call QueryServiceByID")
}

func TestScatterConn_Case3_StreamExecuteError(t *testing.T) {
	gw := &mockGateway{
		streamExecuteErr: errors.New("query failed"),
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()

	err := sc.StreamExecute(context.Background(), newTestConn(), "tg1", "", "SELECT 1", nil, state, engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err)
	require.Contains(t, err.Error(), "query failed")
}

func TestScatterConn_StreamExecute_ReservedConn_UpdatesShardState(t *testing.T) {
	// When StreamExecute succeeds on a reserved connection and the multipooler says
	// the connection is still active, shard state should be updated with the
	// authoritative reservation reasons.
	gw := &mockGateway{
		callbackResult: &sqltypes.Result{CommandTag: "SELECT 1"},
		streamExecuteReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTransaction | protoutil.ReasonTempTable,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT 1", nil, state, engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss)
	require.Equal(t, uint64(42), ss.ReservedState.GetReservedConnectionId())
	require.Equal(t, protoutil.ReasonTransaction|protoutil.ReasonTempTable, ss.ReservedState.GetReservationReasons())
}

func TestScatterConn_StreamExecute_ReservedConn_DestroyedSetsTxnFailed(t *testing.T) {
	// When StreamExecute returns a nil ReservedState (connection destroyed) while
	// in a transaction, the shard state must be cleared and TxnStatus set to Failed.
	gw := &mockGateway{
		streamExecuteErr: errors.New("reserved connection 42 not found"),
		// nil streamExecuteReturnState → destroyed
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT 1", nil, state, engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err)
	// Shard state must be cleared
	require.Nil(t, state.GetMatchingShardState(target))
	// Transaction status must be set to Failed
	require.Equal(t, protocol.TxnStatusFailed, conn.TxnStatus())
}

func TestScatterConn_Describe_ReservationLost(t *testing.T) {
	// Describe's RPC returns no ReservedState: a dead reservation is reported only
	// through the error. The gateway must apply the loss as StreamExecute does for a
	// zero ReservedState: forget a reservation that held only a transaction and pass
	// the error on, or end the session if it held session state.
	fatal := mterrors.NewPgError("FATAL", "57P01", "terminating connection due to administrator command", "")
	terminated := mterrors.NewReservedConnectionTerminated(42)
	tests := []struct {
		name            string
		err             error
		reasons         uint32
		txnStatus       protocol.TransactionStatus
		wantCleared     bool
		wantSessionLost bool
		wantTxnStatus   protocol.TransactionStatus
	}{
		{
			name:          "reserved connection terminated",
			err:           terminated,
			reasons:       protoutil.ReasonTransaction,
			txnStatus:     protocol.TxnStatusInBlock,
			wantCleared:   true,
			wantTxnStatus: protocol.TxnStatusFailed,
		},
		{
			name:          "terminated error wrapped like the gRPC client does",
			err:           mterrors.Wrapf(terminated, "describe failed"),
			reasons:       protoutil.ReasonTransaction,
			txnStatus:     protocol.TxnStatusInBlock,
			wantCleared:   true,
			wantTxnStatus: protocol.TxnStatusFailed,
		},
		{
			name:          "connection dead diagnostic",
			err:           fatal,
			reasons:       protoutil.ReasonTransaction,
			txnStatus:     protocol.TxnStatusInBlock,
			wantCleared:   true,
			wantTxnStatus: protocol.TxnStatusFailed,
		},
		{
			name:            "session state lost ends the session",
			err:             terminated,
			reasons:         protoutil.ReasonSessionAdvisoryLock,
			txnStatus:       protocol.TxnStatusIdle,
			wantCleared:     true,
			wantSessionLost: true,
			wantTxnStatus:   protocol.TxnStatusIdle,
		},
		{
			name:          "ordinary pg error keeps the reservation",
			err:           mterrors.NewPgError("ERROR", mterrors.PgSSSyntaxError, "syntax error", ""),
			reasons:       protoutil.ReasonSessionAdvisoryLock,
			txnStatus:     protocol.TxnStatusInBlock,
			wantCleared:   false,
			wantTxnStatus: protocol.TxnStatusInBlock,
		},
		{
			name:          "real serialization failure keeps the reservation",
			err:           mterrors.NewPgError("ERROR", mterrors.PgSSSerializationFailure, "could not serialize access", ""),
			reasons:       protoutil.ReasonSessionAdvisoryLock,
			txnStatus:     protocol.TxnStatusIdle,
			wantCleared:   false,
			wantTxnStatus: protocol.TxnStatusIdle,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gw := &mockGateway{describeErr: tt.err}
			sc := NewScatterConn(gw, slog.Default())
			state := handler.NewMultigatewayConnectionState()
			conn := newTestConn()
			conn.SetTxnStatus(tt.txnStatus)

			target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
			state.SetReservedConnection(target, &querypb.ReservedState{
				ReservedConnectionId: 42,
				PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
				ReservationReasons:   tt.reasons,
			})

			_, err := sc.Describe(context.Background(), "tg1", "", conn, state, nil,
				&preparedstatement.PreparedStatementInfo{PreparedStatement: &querypb.PreparedStatement{Name: "s1", Query: "SELECT 1"}})

			require.Error(t, err)
			require.Equal(t, uint64(42), gw.describeOpts.GetReservedConnectionId())
			var diag *mterrors.PgDiagnostic
			if tt.wantSessionLost {
				require.ErrorAs(t, err, &diag)
				require.Equal(t, mterrors.PgSSAdminShutdown, diag.Code)
				require.Equal(t, "FATAL", diag.Severity)
			} else {
				require.ErrorIs(t, err, tt.err, "the client gets the original error")
			}
			if tt.wantCleared {
				require.Nil(t, state.GetMatchingShardState(target))
			} else {
				ss := state.GetMatchingShardState(target)
				require.NotNil(t, ss)
				require.Equal(t, uint64(42), ss.ReservedState.GetReservedConnectionId())
			}
			require.Equal(t, tt.wantTxnStatus, conn.TxnStatus())
		})
	}
}

func TestScatterConn_Describe_NoReservation_ErrorLeavesStateAlone(t *testing.T) {
	// Without a reservation the terminated error can't refer to this session's
	// state, so nothing is cleared (and nothing is created).
	gw := &mockGateway{describeErr: mterrors.NewReservedConnectionTerminated(7)}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	_, err := sc.Describe(context.Background(), "tg1", "", conn, state, nil,
		&preparedstatement.PreparedStatementInfo{PreparedStatement: &querypb.PreparedStatement{Name: "s1", Query: "SELECT 1"}})

	require.Error(t, err)
	require.Zero(t, gw.describeOpts.GetReservedConnectionId())
	require.Equal(t, protocol.TxnStatusInBlock, conn.TxnStatus())
}

func TestScatterConn_ConcludeTransaction_RollbackOnDestroyedConn(t *testing.T) {
	// ROLLBACK on a destroyed connection should succeed with a synthetic result
	// and not propagate an error.
	gw := &mockGateway{
		concludeTransactionErr: errors.New("reserved connection not found"),
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	var callbackResult *sqltypes.Result
	err := sc.ConcludeTransaction(context.Background(), conn, state,
		multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK,
		nil, false, false,
		func(_ context.Context, result *sqltypes.Result) error {
			callbackResult = result
			return nil
		})

	require.NoError(t, err, "ROLLBACK on destroyed connection should not error")
	require.NotNil(t, callbackResult)
	require.Equal(t, "ROLLBACK", callbackResult.CommandTag)
	// Shard state must be cleared
	require.Nil(t, state.GetMatchingShardState(target))
}

func TestScatterConn_ConcludeTransaction_RollbackAndChainOnDestroyedConnFails(t *testing.T) {
	// ROLLBACK AND CHAIN must preserve backend continuity. If the reserved
	// backend is gone, do not synthesize a successful ROLLBACK result and let the
	// gateway transparently move the chained transaction to another backend.
	gw := &mockGateway{
		concludeTransactionErr: errors.New("reserved connection not found"),
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := &querypb.Target{
		ShardRef: &clustermetadatapb.ShardRef{
			TableGroup: "tg1",
		},
		Mode: querypb.Mode_MODE_WRITABLE,
	}
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	callbackCalled := false
	err := sc.ConcludeTransaction(context.Background(), conn, state,
		multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK,
		nil, false, true,
		func(_ context.Context, _ *sqltypes.Result) error {
			callbackCalled = true
			return nil
		})

	require.Error(t, err, "ROLLBACK AND CHAIN on destroyed connection must fail closed")
	require.Contains(t, err.Error(), "conclude transaction failed")
	require.False(t, callbackCalled, "must not emit a synthetic ROLLBACK command tag")
	require.Nil(t, state.GetMatchingShardState(target))
}

func TestScatterConn_ConcludeTransaction_CommitOnDestroyedConn(t *testing.T) {
	// COMMIT on a destroyed connection must propagate the error because the
	// client needs to know their COMMIT didn't happen (data may not be persisted).
	gw := &mockGateway{
		concludeTransactionErr: errors.New("reserved connection not found"),
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.ConcludeTransaction(context.Background(), conn, state,
		multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT,
		nil, false, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err, "COMMIT on destroyed connection must propagate error")
	require.Contains(t, err.Error(), "conclude transaction failed")
	// Shard state must be cleared
	require.Nil(t, state.GetMatchingShardState(target))
}

func TestScatterConn_ConcludeTransaction_CommitStillReserved(t *testing.T) {
	// After COMMIT, if the connection is still reserved (e.g., temp tables),
	// the shard state should be updated with the new reasons.
	poolerID := &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}
	gw := &mockGateway{
		concludeTransactionResult: &sqltypes.Result{CommandTag: "COMMIT"},
		concludeTransactionReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             poolerID,
			ReservationReasons:   protoutil.ReasonTempTable,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             poolerID,
		ReservationReasons:   protoutil.ReasonTransaction | protoutil.ReasonTempTable,
	})

	var callbackResult *sqltypes.Result
	err := sc.ConcludeTransaction(context.Background(), conn, state,
		multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT,
		nil, false, false,
		func(_ context.Context, result *sqltypes.Result) error {
			callbackResult = result
			return nil
		})

	require.NoError(t, err)
	require.NotNil(t, callbackResult)
	require.Equal(t, "COMMIT", callbackResult.CommandTag)
	// Shard state should still exist but with updated reasons
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss, "shard state should still exist")
	require.Equal(t, protoutil.ReasonTempTable, ss.ReservedState.GetReservationReasons())
}

func TestScatterConn_ConcludeTransaction_CommitFailsButReservationSurvives(t *testing.T) {
	// A COMMIT that fails on a deferred constraint still leaves the backend
	// healthy and reserved (e.g. for a temp table). The error must still
	// propagate to the client, but the surviving reservation must be tracked
	// instead of being wiped as if the connection were destroyed.
	poolerID := &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}
	gw := &mockGateway{
		concludeTransactionErr: errors.New("commit failed: foreign key violation"),
		concludeTransactionReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             poolerID,
			ReservationReasons:   protoutil.ReasonTempTable,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             poolerID,
		ReservationReasons:   protoutil.ReasonTransaction | protoutil.ReasonTempTable,
	})

	err := sc.ConcludeTransaction(context.Background(), conn, state,
		multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT,
		nil, false, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err, "COMMIT failure must still propagate to the client")
	require.Contains(t, err.Error(), "conclude transaction failed")

	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss, "surviving reservation must not be cleared")
	require.Equal(t, uint64(42), ss.ReservedState.GetReservedConnectionId())
	require.Equal(t, protoutil.ReasonTempTable, ss.ReservedState.GetReservationReasons())
}

func TestScatterConn_ConcludeTransaction_RollbackFailsButReservationSurvives(t *testing.T) {
	// Same surviving-reservation scenario but for plain ROLLBACK, which
	// swallows the error and synthesizes a ROLLBACK result. The surviving
	// reservation must still be tracked rather than cleared.
	poolerID := &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}
	gw := &mockGateway{
		concludeTransactionErr: errors.New("rollback failed"),
		concludeTransactionReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             poolerID,
			ReservationReasons:   protoutil.ReasonTempTable,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             poolerID,
		ReservationReasons:   protoutil.ReasonTransaction | protoutil.ReasonTempTable,
	})

	var callbackResult *sqltypes.Result
	err := sc.ConcludeTransaction(context.Background(), conn, state,
		multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK,
		nil, false, false,
		func(_ context.Context, result *sqltypes.Result) error {
			callbackResult = result
			return nil
		})

	require.NoError(t, err, "plain ROLLBACK must not propagate the underlying error")
	require.NotNil(t, callbackResult)
	require.Equal(t, "ROLLBACK", callbackResult.CommandTag)

	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss, "surviving reservation must not be cleared")
	require.Equal(t, uint64(42), ss.ReservedState.GetReservedConnectionId())
	require.Equal(t, protoutil.ReasonTempTable, ss.ReservedState.GetReservationReasons())
}

func TestScatterConn_CopyFinalize_ErrorClearsShardState(t *testing.T) {
	// CopyFinalize error should clear all shard state because the
	// multipooler destroys the connection on all error paths.
	gw := &mockGateway{
		copyFinalizeErr: errors.New("COPY operation failed"),
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonCopy | protoutil.ReasonTransaction,
	})

	err := sc.CopyFinalize(context.Background(), conn, "tg1", "", state, nil,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err)
	require.Contains(t, err.Error(), "COPY operation failed")
	// All shard state should be cleared
	require.Nil(t, state.GetMatchingShardState(target))
}

func TestScatterConn_CopyFinalize_ErrorSetsTxnFailed(t *testing.T) {
	// When CopyFinalize fails while in a transaction, TxnStatus should be set to Failed
	// so subsequent queries are rejected until ROLLBACK.
	gw := &mockGateway{
		copyFinalizeErr: errors.New("COPY operation failed"),
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonCopy | protoutil.ReasonTransaction,
	})

	err := sc.CopyFinalize(context.Background(), conn, "tg1", "", state, nil,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err)
	require.Contains(t, err.Error(), "COPY operation failed")
	// Shard state must be cleared
	require.Nil(t, state.GetMatchingShardState(target))
	// Transaction status must be set to Failed (defense-in-depth)
	require.Equal(t, protocol.TxnStatusFailed, conn.TxnStatus())
}

func TestScatterConn_CopyFinalize_ErrorPreservesReservedConn(t *testing.T) {
	// When CopyFinalize fails on a PG-level error (e.g., constraint violation)
	// but the multipooler kept the reserved connection alive because of an
	// unrelated reason (transaction, temp table), it returns the surviving
	// ReservedState alongside the error. The gateway must keep tracking that
	// connection — clearing state here would orphan the transaction and the
	// next statement would fail with "reserved connection not found".
	poolerID := &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}
	gw := &mockGateway{
		copyFinalizeErr: errors.New("constraint violation"),
		copyFinalizeReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             poolerID,
			ReservationReasons:   protoutil.ReasonTransaction,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             poolerID,
		ReservationReasons:   protoutil.ReasonCopy | protoutil.ReasonTransaction,
	})

	err := sc.CopyFinalize(context.Background(), conn, "tg1", "", state, nil,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err)
	require.Contains(t, err.Error(), "constraint violation")
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss, "reserved connection must survive PG-level COPY error when other reasons remain")
	require.Equal(t, uint64(42), ss.ReservedState.GetReservedConnectionId())
	require.Equal(t, protoutil.ReasonTransaction, ss.ReservedState.GetReservationReasons())
}

func TestScatterConn_CopyFinalize_ErrorForwardsNoticesBeforeError(t *testing.T) {
	poolerID := &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}
	gw := &mockGateway{
		copyFinalizeResult: &sqltypes.Result{
			Notices: []*mterrors.PgDiagnostic{{MessageType: 'N', Severity: "NOTICE", Message: "input = {\"f1\":0}"}},
		},
		copyFinalizeReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             poolerID,
			ReservationReasons:   protoutil.ReasonTransaction,
		},
		copyFinalizeErr: errors.New("new row violates check constraint"),
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget(conn.Database(), "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             poolerID,
		ReservationReasons:   protoutil.ReasonCopy | protoutil.ReasonTransaction,
	})

	var callbacks []*sqltypes.Result
	err := sc.CopyFinalize(context.Background(), conn, "tg1", "", state, nil,
		func(_ context.Context, result *sqltypes.Result) error {
			callbacks = append(callbacks, result)
			return nil
		})

	require.Error(t, err)
	require.Contains(t, err.Error(), "check constraint")
	require.Len(t, callbacks, 1, "notice result must be forwarded before returning the COPY error")
	require.Len(t, callbacks[0].Notices, 1)
	require.Equal(t, "input = {\"f1\":0}", callbacks[0].Notices[0].Message)
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss, "surviving reserved connection state should still be applied")
	require.Equal(t, protoutil.ReasonTransaction, ss.ReservedState.GetReservationReasons())
}

func TestScatterConn_CopyInitiate_ErrorPreservesReservedConn(t *testing.T) {
	// When CopyInitiate fails because PG rejected the COPY (e.g., column
	// "xyz" does not exist) but the reserved connection was already held
	// for a temp table or transaction, the multipooler returns the surviving
	// state through the ERROR phase. Gateway tracking must remain pointed at
	// that connection so the next statement on the session can reuse it.
	poolerID := &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}
	gw := &mockGateway{
		copyReadyErr: errors.New("column \"xyz\" of relation \"x\" does not exist"),
		copyReadyReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             poolerID,
			ReservationReasons:   protoutil.ReasonTempTable,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             poolerID,
		ReservationReasons:   protoutil.ReasonTempTable,
	})

	_, _, err := sc.CopyInitiate(context.Background(), conn, "tg1", "", "COPY x (xyz) FROM stdin", 0, state,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err)
	require.Contains(t, err.Error(), "column \"xyz\"")
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss, "reserved connection must survive PG-level COPY init error when other reasons remain")
	require.Equal(t, uint64(42), ss.ReservedState.GetReservedConnectionId())
}

// TestScatterConn_CopyInitiate_ReuseReservedConnClearsPendingBeginQuery covers
// a COPY reaching an already-reserved, already-transactional connection right
// after a COMMIT/ROLLBACK AND CHAIN: see
// TestScatterConn_Case1_ExistingReservedConnection for why PendingBeginQuery
// can be non-empty here without there being a real BEGIN left to send, and why
// it must still be cleared once this statement reaches the backend.
func TestScatterConn_CopyInitiate_ReuseReservedConnClearsPendingBeginQuery(t *testing.T) {
	poolerID := &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}
	gw := &mockGateway{
		copyReadyReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             poolerID,
			ReservationReasons:   protoutil.ReasonTransaction,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	state.PendingBeginQuery = "BEGIN"

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             poolerID,
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	_, _, err := sc.CopyInitiate(context.Background(), conn, "tg1", "", "COPY x FROM stdin", 0, state,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	require.Empty(t, state.PendingBeginQuery,
		"a statement reaching the backend on the reused reservation answers it, even though it was not sent as a real BeginQuery")
}

func TestScatterConn_CopyFinalize_SuccessStillReserved(t *testing.T) {
	// After CopyFinalize, if the connection is still reserved (e.g., in a transaction),
	// the shard state should be updated with the authoritative reasons.
	poolerID := &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}
	gw := &mockGateway{
		copyFinalizeResult: &sqltypes.Result{CommandTag: "COPY 10"},
		copyFinalizeReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             poolerID,
			ReservationReasons:   protoutil.ReasonTransaction,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             poolerID,
		ReservationReasons:   protoutil.ReasonCopy | protoutil.ReasonTransaction,
	})

	err := sc.CopyFinalize(context.Background(), conn, "tg1", "", state, nil,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.NoError(t, err)
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss, "shard state should still exist")
	require.Equal(t, protoutil.ReasonTransaction, ss.ReservedState.GetReservationReasons())
}

func TestScatterConn_CopyAbort_StillReserved(t *testing.T) {
	// After CopyAbort, if the connection is still reserved (e.g., in a transaction),
	// the shard state should be updated with the authoritative reasons.
	poolerID := &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}
	gw := &mockGateway{
		copyAbortReturnState: &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             poolerID,
			ReservationReasons:   protoutil.ReasonTransaction,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             poolerID,
		ReservationReasons:   protoutil.ReasonCopy | protoutil.ReasonTransaction,
	})

	err := sc.CopyAbort(context.Background(), conn, "tg1", "", state)

	require.NoError(t, err)
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss, "shard state should still exist")
	require.Equal(t, protoutil.ReasonTransaction, ss.ReservedState.GetReservationReasons())
}

func TestScatterConn_CopyAbort_ConnectionDestroyed(t *testing.T) {
	// After CopyAbort with a destroyed connection (nil ReservedState),
	// the shard state should be cleared.
	gw := &mockGateway{
		// nil copyAbortReturnState → destroyed
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonCopy | protoutil.ReasonTransaction,
	})

	err := sc.CopyAbort(context.Background(), conn, "tg1", "", state)

	require.NoError(t, err)
	// Shard state must be cleared
	require.Nil(t, state.GetMatchingShardState(target))
	// Transaction status must be set to Failed (was in a transaction)
	require.Equal(t, protocol.TxnStatusFailed, conn.TxnStatus())
}

// TestIsCancellationError exercises every branch of isCancellationError: nil,
// the two context sentinels (direct and wrapped), a query-canceled PgDiagnostic
// (57014, the statement_timeout / explicit-cancel code), a non-cancellation
// PgDiagnostic (40001), and a plain error.
func TestIsCancellationError(t *testing.T) {
	require.False(t, isCancellationError(nil))
	require.True(t, isCancellationError(context.Canceled))
	require.True(t, isCancellationError(context.DeadlineExceeded))
	require.True(t, isCancellationError(fmt.Errorf("stream aborted: %w", context.DeadlineExceeded)))
	require.True(t, isCancellationError(mterrors.NewQueryCanceled()), "query_canceled (57014)")
	require.True(t, isCancellationError(mterrors.NewStatementTimeout()), "statement_timeout (57014)")
	require.False(t, isCancellationError(mterrors.NewReservedConnectionTerminated(42)),
		"serialization_failure (40001) is not a cancellation")
	require.False(t, isCancellationError(errors.New("connection refused")))
}

// TestScatterConn_StreamExecute_ReservedConn_KeptOnCancellation is the
// regression test for the statement_timeout fix: a cancellation on a reserved
// (temp-table) connection that is NOT in a transaction block must NOT drop the
// reservation. The cancelled stream returns a nil reserved state, which
// applyReservedState would otherwise treat as "connection destroyed" and clear
// — losing the session's temp tables. The backend only rolled back the
// cancelled statement and is still alive, so the reservation must survive.
func TestScatterConn_StreamExecute_ReservedConn_KeptOnCancellation(t *testing.T) {
	gw := &mockGateway{
		streamExecuteErr: mterrors.NewStatementTimeout(),
		// nil streamExecuteReturnState → would be treated as destroyed without the fix
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusIdle) // temp-table reservation, not in a txn

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTempTable,
	})

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT pg_sleep(5)", nil, state, engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err, "the cancelled query still surfaces an error")
	ss := state.GetMatchingShardState(target)
	require.NotNil(t, ss, "reservation must survive a statement_timeout cancellation")
	require.Equal(t, uint64(42), ss.ReservedState.GetReservedConnectionId())
	require.NotEqual(t, protocol.TxnStatusFailed, conn.TxnStatus())
}

// TestScatterConn_StreamExecute_ReservedConn_CancellationInTransactionClears
// guards transaction safety: the keep-reservation path is gated on the
// connection NOT being in a transaction block. A cancellation while IN a
// transaction must still clear the reservation and mark the transaction failed
// (PostgreSQL aborts the transaction on a statement_timeout inside BEGIN), so
// transaction semantics are unchanged by the fix.
func TestScatterConn_StreamExecute_ReservedConn_CancellationInTransactionClears(t *testing.T) {
	gw := &mockGateway{
		streamExecuteErr: mterrors.NewStatementTimeout(),
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	target := protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)
	state.SetReservedConnection(target, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.StreamExecute(context.Background(), conn, "tg1", "", "SELECT pg_sleep(5)", nil, state, engine.PlanExecInfo{}, false,
		func(_ context.Context, _ *sqltypes.Result) error { return nil })

	require.Error(t, err)
	require.Nil(t, state.GetMatchingShardState(target),
		"an in-transaction cancellation still clears the reservation")
	require.Equal(t, protocol.TxnStatusFailed, conn.TxnStatus())
}

// TestScatterConn_StreamReplication verifies that StreamReplication fills in
// init.Target from the tablegroup/shard/state via buildTarget and forwards to
// the gateway, returning whatever stream/error it produces.
func TestScatterConn_StreamReplication(t *testing.T) {
	wantStream := multipoolerpb.MultipoolerService_StreamReplicationClient(nil)
	gw := &mockGateway{streamReplicationStream: wantStream}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()

	init := &multipoolerpb.StreamReplicationInit{User: "repluser"}
	stream, err := sc.StreamReplication(context.Background(), conn, "tg1", "0", state, init)

	require.NoError(t, err)
	require.Equal(t, wantStream, stream)
	require.NotNil(t, gw.streamReplicationInit)
	require.Same(t, init, gw.streamReplicationInit, "the same init must be forwarded, not a copy")
	require.Equal(t, "repluser", gw.streamReplicationInit.User, "caller-populated fields must survive")
	require.Equal(t, &clustermetadatapb.ShardRef{TableGroup: "tg1", Shard: "0"}, gw.streamReplicationInit.Target.ShardRef)
	require.Equal(t, querypb.Mode_MODE_WRITABLE, gw.streamReplicationInit.Target.Mode,
		"replication must route WRITABLE (leader) regardless of session replica-targeting")
}

// TestScatterConn_StreamReplication_TargetReplicaProducesInconsistentTarget
// proves buildTarget does NOT special-case replication: a connection that
// arrived on the replica-reads listener (state.TargetReplica()==true) still
// produces an INCONSISTENT target from this layer. The WRITABLE-forcing
// invariant that TestScatterConn_StreamReplication's "regardless of session
// replica-targeting" assertion describes is enforced one layer up, in
// PoolerGateway.StreamReplication (which clones the target and forces
// Mode_MODE_WRITABLE before dispatching to the pooler) — not here. This test
// exists so a future change to either layer can't silently stop enforcing
// that invariant without some test failing.
func TestScatterConn_StreamReplication_TargetReplicaProducesInconsistentTarget(t *testing.T) {
	wantStream := multipoolerpb.MultipoolerService_StreamReplicationClient(nil)
	gw := &mockGateway{streamReplicationStream: wantStream}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	state.SetTargetReplica(true)
	conn := newTestConn()

	init := &multipoolerpb.StreamReplicationInit{User: "repluser"}
	_, err := sc.StreamReplication(context.Background(), conn, "tg1", "0", state, init)

	require.NoError(t, err)
	require.NotNil(t, gw.streamReplicationInit)
	require.Equal(t, querypb.Mode_MODE_INCONSISTENT, gw.streamReplicationInit.Target.Mode,
		"ScatterConn itself does not force WRITABLE for replica-targeted connections; "+
			"PoolerGateway.StreamReplication is responsible for enforcing that")
}

// TestScatterConn_StreamReplication_PropagatesError verifies that a gateway
// error (e.g. no leader observed) is returned to the caller unchanged.
func TestScatterConn_StreamReplication_PropagatesError(t *testing.T) {
	wantErr := errors.New("no leader available")
	gw := &mockGateway{streamReplicationErr: wantErr}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()

	stream, err := sc.StreamReplication(context.Background(), conn, "tg1", "0", state, &multipoolerpb.StreamReplicationInit{})

	require.ErrorIs(t, err, wantErr)
	require.Nil(t, stream)
}

// TestConcludeTransaction_AlwaysSendsRollbackSessionSettings pins the strict
// contract: every conclude RPC carries rollback_session_settings. On the
// plain-ROLLBACK path the gateway has already reverted its state, so the
// current (post-revert) map is sent; the pooler treats absence as an
// invariant violation and would taint the backend.
func TestConcludeTransaction_AlwaysSendsRollbackSessionSettings(t *testing.T) {
	mock := &mockGateway{concludeTransactionResult: &sqltypes.Result{CommandTag: "ROLLBACK"}}
	sc := NewScatterConn(mock, slog.Default())
	conn := newTestConn()
	state := handler.NewMultigatewayConnectionState()
	// Simulate executeRollback's ordering: gateway state already reverted, no
	// transaction frames left.
	state.SetSessionVariable("work_mem", "1MB")
	state.SetReservedConnection(&querypb.Target{}, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	err := sc.ConcludeTransaction(context.Background(), conn, state,
		multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK,
		nil, false, false,
		func(context.Context, *sqltypes.Result) error { return nil })
	require.NoError(t, err)
	require.True(t, mock.concludeRollbackSessionSettingsSet)
	require.NotNil(t, mock.concludeRollbackSessionSettings,
		"conclude must always carry a rollback map; absence is an invariant violation pooler-side")
	assert.Equal(t, "1MB", mock.concludeRollbackSessionSettings["work_mem"],
		"with no transaction frame, the (already reverted) current map is the rollback map")
}

// TestReleaseAll_MidTransactionStampsPreBeginMap pins the disconnect-release
// label: the multipooler rolls an open transaction back before releasing, so
// PostgreSQL discards every in-transaction SET — the release options must
// carry the pre-BEGIN snapshot, never the current map still holding the
// abandoned transaction's settings. Outside a transaction no rollback runs
// and the current map is the truth.
func TestReleaseAll_MidTransactionStampsPreBeginMap(t *testing.T) {
	mock := &mockGateway{}
	sc := NewScatterConn(mock, slog.Default())
	conn := newTestConn()
	state := handler.NewMultigatewayConnectionState()
	state.SetSessionVariable("work_mem", "7MB")
	state.BeginTransaction()
	state.SetSessionVariable("work_mem", "9MB")
	state.SetReservedConnection(protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE),
		&querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTransaction,
		})

	require.NoError(t, sc.ReleaseAllReservedConnections(context.Background(), conn, state, false))
	require.NotNil(t, mock.releaseReservedConnectionSettings)
	assert.Equal(t, "7MB", mock.releaseReservedConnectionSettings["work_mem"],
		"mid-transaction disconnect must stamp the pre-BEGIN value the rollback restores")

	// Same shape without a transaction: no rollback will run, so the current
	// map is what the backend really holds.
	mock2 := &mockGateway{}
	sc2 := NewScatterConn(mock2, slog.Default())
	state2 := handler.NewMultigatewayConnectionState()
	state2.SetSessionVariable("work_mem", "9MB")
	state2.SetReservedConnection(protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE),
		&querypb.ReservedState{
			ReservedConnectionId: 43,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTempTable,
		})

	require.NoError(t, sc2.ReleaseAllReservedConnections(context.Background(), newTestConn(), state2, false))
	require.NotNil(t, mock2.releaseReservedConnectionSettings)
	assert.Equal(t, "9MB", mock2.releaseReservedConnectionSettings["work_mem"],
		"without a transaction the current map is the correct label")
}

// The first request of a transaction carries its deferred BEGIN. When it
// fails and leaves no reservation, as a refusal before it ran does (MTF02,
// MTF03), no backend holds the transaction, and the BEGIN is the session's
// again: its retry, or the client's next statement, starts the transaction
// with the same isolation level and access mode, not a plain BEGIN. A
// failure that leaves a reservation, and a success, consume it. A refusal
// also leaves the transaction open, not failed, on every path: it ran
// nothing.
func TestScatterConn_DeferredBeginSurvivesARequestThatReservesNothing(t *testing.T) {
	const begin = "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY"
	reserved := &querypb.ReservedState{ReservedConnectionId: 42, PoolerId: &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"}}
	noop := func(context.Context, *sqltypes.Result) error { return nil }
	paths := []struct {
		name string
		// fail sets the gateway to fail the request with err, returning rs.
		fail func(gw *mockGateway, err error, rs *querypb.ReservedState)
		run  func(t *testing.T, sc *ScatterConn, conn *server.Conn, state *handler.MultigatewayConnectionState) error
		sent func(gw *mockGateway) string
	}{{
		name: "StreamExecute",
		fail: func(gw *mockGateway, err error, rs *querypb.ReservedState) {
			gw.streamExecuteErr, gw.streamExecuteReturnState = err, rs
		},
		run: func(t *testing.T, sc *ScatterConn, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			return sc.StreamExecute(t.Context(), conn, "tg1", "", "SELECT 1", nil, state, engine.PlanExecInfo{}, false, noop)
		},
		sent: func(gw *mockGateway) string { return gw.streamExecuteReservationOps.GetBeginQuery() },
	}, {
		name: "PortalStreamExecute",
		fail: func(gw *mockGateway, err error, rs *querypb.ReservedState) {
			gw.portalErr, gw.portalReturnState = err, rs
		},
		run: func(t *testing.T, sc *ScatterConn, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			return sc.PortalStreamExecute(t.Context(), "tg1", "", conn, state, testPortalInfo(), 0, false, engine.PlanExecInfo{}, false, noop)
		},
		sent: func(gw *mockGateway) string { return gw.portalReservationOps.GetBeginQuery() },
	}, {
		name: "CopyInitiate",
		fail: func(gw *mockGateway, err error, rs *querypb.ReservedState) {
			gw.copyReadyErr, gw.copyReadyReturnState = err, rs
		},
		run: func(t *testing.T, sc *ScatterConn, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			_, _, err := sc.CopyInitiate(t.Context(), conn, "tg1", "", "COPY t FROM STDIN", 0, state, noop)
			return err
		},
		sent: func(gw *mockGateway) string { return gw.copyReadyReservationOps.GetBeginQuery() },
	}, {
		name: "CopyOutInitiate",
		fail: func(gw *mockGateway, err error, rs *querypb.ReservedState) {
			gw.copyOutReadyErr, gw.copyOutReadyReturnState = err, rs
		},
		run: func(t *testing.T, sc *ScatterConn, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			_, _, _, err := sc.CopyOutInitiate(t.Context(), conn, "tg1", "", "COPY t TO STDOUT", 0, state)
			return err
		},
		sent: func(gw *mockGateway) string { return gw.copyOutReadyReservationOps.GetBeginQuery() },
	}}
	for _, p := range paths {
		for _, tc := range []struct {
			name     string
			err      error
			rs       *querypb.ReservedState
			wantKept bool
		}{
			{"refused before it ran", mterrors.MTF03.New(5), nil, true},
			{"failed with a reservation left", errors.New("relation does not exist"), reserved, false},
			{"succeeded", nil, reserved, false},
		} {
			t.Run(p.name+"/"+tc.name, func(t *testing.T) {
				gw := &mockGateway{}
				p.fail(gw, tc.err, proto.CloneOf(tc.rs))
				sc := NewScatterConn(gw, slog.Default())
				conn := newTestConn()
				conn.SetTxnStatus(protocol.TxnStatusInBlock)
				state := handler.NewMultigatewayConnectionState()
				state.PendingBeginQuery = begin

				err := p.run(t, sc, conn, state)
				if tc.err != nil {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
				assert.Equal(t, begin, p.sent(gw), "the request carries the BEGIN")
				assert.Equal(t, protocol.TxnStatusInBlock, conn.TxnStatus(), "the transaction is still open")
				if tc.wantKept {
					assert.Equal(t, begin, state.PendingBeginQuery, "no backend holds the transaction")
				} else {
					assert.Empty(t, state.PendingBeginQuery, "the transaction is on the reservation")
				}
			})
		}
	}
}
