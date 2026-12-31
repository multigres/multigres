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
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/mterrors"
	pgClient "github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	querypb "github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// The tests here cover how a client's cancel request reaches a statement: to
// the pooler when the statement runs on a reserved connection, and by
// cancelling the statement's context otherwise.

var cancelRouteTarget = protoutil.NewTarget("", "tg1", "", querypb.Mode_MODE_WRITABLE)

// reserveForCancelRoute gives the session a reserved connection on
// cancelRouteTarget.
func reserveForCancelRoute(state *handler.MultigatewayConnectionState, connID uint64) {
	state.SetReservedConnection(cancelRouteTarget, &querypb.ReservedState{
		ReservedConnectionId: connID,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTempTable,
	})
}

func noResult(context.Context, *sqltypes.Result) error { return nil }

// A cancel request for a statement on a reserved connection goes to the
// pooler, names that connection, and leaves the statement's context alone. The
// statement then ends as PostgreSQL ends it, with SQLSTATE 57014 and the
// reservation state the pooler sends with it, which the session keeps: here a
// transaction, which a cancel that ends the request through its context loses
// (TestScatterConn_StreamExecute_ReservedConn_CancellationInTransactionClears).
func TestRouteCancel_ReservedConnectionGetsTheCancel(t *testing.T) {
	afterCancel := &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction | protoutil.ReasonTempTable,
	}
	gw := &mockGateway{
		callbackResult:                   &sqltypes.Result{},
		cancelReservedConnectionSignaled: true,
		streamExecuteReturnState:         afterCancel,
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	state.SetReservedConnection(cancelRouteTarget, &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	ctx := conn.BeginQueryCancel()
	defer conn.EndQueryCancel()

	// The mock runs the callback while the statement is in flight, and ends
	// the statement with the callback's error and the pooler's state.
	err := sc.StreamExecute(ctx, conn, "tg1", "", "SELECT pg_sleep(60)", nil, state, engine.PlanExecInfo{}, false,
		func(context.Context, *sqltypes.Result) error {
			assert.True(t, conn.CancelQuery())
			return mterrors.NewQueryCanceled()
		})
	require.True(t, mterrors.IsErrorCode(err, mterrors.PgSSQueryCanceled), "got %v", err)

	require.Len(t, gw.cancelReservedConnectionCalls, 1)
	options := gw.cancelReservedConnectionCalls[0]
	assert.Equal(t, uint64(42), options.GetReservedConnectionId())
	assert.Equal(t, conn.User(), options.GetUser())
	assert.Nil(t, options.GetUserAuth(), "the cancel needs no credentials")
	assert.True(t, protoutil.TargetEquals(cancelRouteTarget, gw.cancelReservedConnectionTargets[0]))
	assert.NoError(t, ctx.Err(), "a forwarded cancel must not cancel the statement's context")

	ss := state.GetMatchingShardState(cancelRouteTarget)
	require.NotNil(t, ss, "the session keeps the reservation the pooler still holds")
	assert.True(t, proto.Equal(afterCancel, ss.ReservedState), "the session holds the state the pooler sent with the error, got %v", ss.ReservedState)
}

// The route lasts as long as the request it was set for. Once the request has
// returned, the statement may go on with work that is not on the backend (a
// wait for a fence to lift, for a new tablegroup's schema): a cancel request
// then cancels the statement's context, and is not sent to the reserved
// connection, where PostgreSQL would drop it and nothing would end the wait.
func TestRouteCancel_EndsWithTheRequest(t *testing.T) {
	reserved := func() *querypb.ReservedState {
		return &querypb.ReservedState{
			ReservedConnectionId: 42,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonTempTable,
		}
	}
	type request func(ctx context.Context, sc *ScatterConn, gw *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error
	cases := map[string]request{
		"StreamExecute": func(ctx context.Context, sc *ScatterConn, _ *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			return sc.StreamExecute(ctx, conn, "tg1", "", "SELECT 1", nil, state, engine.PlanExecInfo{}, false, noResult)
		},
		"StreamExecute that fails": func(ctx context.Context, sc *ScatterConn, gw *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			gw.streamExecuteErr = mterrors.NewPgError("ERROR", "22012", "division by zero", "")
			require.Error(t, sc.StreamExecute(ctx, conn, "tg1", "", "SELECT 1/0", nil, state, engine.PlanExecInfo{}, false, noResult))
			return nil
		},
		"PortalStreamExecute": func(ctx context.Context, sc *ScatterConn, _ *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			return sc.PortalStreamExecute(ctx, "tg1", "", conn, state, testPortalInfo(), 0, false, engine.PlanExecInfo{}, false, noResult)
		},
		"Describe": func(ctx context.Context, sc *ScatterConn, _ *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			_, err := sc.Describe(ctx, "tg1", "", conn, state, testPortalInfo(), nil)
			return err
		},
		"ConcludeTransaction": func(ctx context.Context, sc *ScatterConn, _ *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			// Only a reservation that holds a transaction is concluded.
			inTransaction := reserved()
			inTransaction.ReservationReasons |= protoutil.ReasonTransaction
			state.SetReservedConnection(cancelRouteTarget, inTransaction)
			return sc.ConcludeTransaction(ctx, conn, state, multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT, nil, false, false, noResult)
		},
		"DiscardTempTables": func(ctx context.Context, sc *ScatterConn, _ *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			return sc.DiscardTempTables(ctx, conn, state, noResult)
		},
		"COPY FROM STDIN that fails to start": func(ctx context.Context, sc *ScatterConn, gw *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			gw.copyReadyErr = mterrors.NewPgError("ERROR", "42P01", `relation "t" does not exist`, "")
			_, _, err := sc.CopyInitiate(ctx, conn, "tg1", "", "COPY t FROM STDIN", 0, state, noResult)
			require.Error(t, err)
			return nil
		},
		"COPY FROM STDIN that is finalized": func(ctx context.Context, sc *ScatterConn, _ *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			if _, _, err := sc.CopyInitiate(ctx, conn, "tg1", "", "COPY t FROM STDIN", 0, state, noResult); err != nil {
				return err
			}
			return sc.CopyFinalize(ctx, conn, "tg1", "", state, nil, noResult)
		},
		"COPY FROM STDIN that is aborted": func(ctx context.Context, sc *ScatterConn, _ *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			if _, _, err := sc.CopyInitiate(ctx, conn, "tg1", "", "COPY t FROM STDIN", 0, state, noResult); err != nil {
				return err
			}
			return sc.CopyAbort(ctx, conn, "tg1", "", state)
		},
		"COPY TO STDOUT that fails to start": func(ctx context.Context, sc *ScatterConn, gw *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			gw.copyOutReadyErr = mterrors.NewPgError("ERROR", "42P01", `relation "t" does not exist`, "")
			_, _, _, err := sc.CopyOutInitiate(ctx, conn, "tg1", "", "COPY t TO STDOUT", 0, state)
			require.Error(t, err)
			return nil
		},
		"COPY TO STDOUT that is streamed": func(ctx context.Context, sc *ScatterConn, _ *mockGateway, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			if _, _, _, err := sc.CopyOutInitiate(ctx, conn, "tg1", "", "COPY t TO STDOUT", 0, state); err != nil {
				return err
			}
			_, err := sc.CopyOutStream(ctx, conn, "tg1", "", state, func(pgClient.CopyOutMessage) error { return nil })
			return err
		},
	}
	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			// Every request leaves the session holding the reservation, so
			// that only the end of the request can have ended the route.
			gw := &mockGateway{
				cancelReservedConnectionSignaled: true,
				streamExecuteReturnState:         reserved(),
				portalReturnState:                reserved(),
				concludeTransactionReturnState:   reserved(),
				copyReadyReturnState:             reserved(),
				copyOutReadyReturnState:          reserved(),
				copyFinalizeResult:               &sqltypes.Result{},
				copyFinalizeReturnState:          reserved(),
				copyAbortReturnState:             reserved(),
			}
			sc := NewScatterConn(gw, slog.Default())
			state := handler.NewMultigatewayConnectionState()
			conn := newTestConn()
			reserveForCancelRoute(state, 42)

			ctx := conn.BeginQueryCancel()
			defer conn.EndQueryCancel()

			require.NoError(t, run(ctx, sc, gw, conn, state))
			require.NoError(t, ctx.Err())

			assert.True(t, conn.CancelQuery())
			assert.Empty(t, gw.cancelReservedConnectionCalls, "no request is in flight, so nothing is forwarded")
			assert.ErrorIs(t, ctx.Err(), context.Canceled)
			assert.True(t, mterrors.IsErrorCode(context.Cause(ctx), mterrors.PgSSQueryCanceled), "got %v", context.Cause(ctx))
		})
	}
}

// A cancel request that arrives before the statement's request on a reserved
// connection is sent cancels the statement's context: nothing is in flight to
// forward it to. The request is then not sent at all. Sent with an ended
// context it would fail without the pooler's answer, and the session would
// drop a reservation whose backend has run nothing and still holds the
// transaction.
func TestRouteCancel_CancelledBeforeTheRequestKeepsTheReservation(t *testing.T) {
	type request func(ctx context.Context, sc *ScatterConn, conn *server.Conn, state *handler.MultigatewayConnectionState) error
	cases := map[string]request{
		"StreamExecute": func(ctx context.Context, sc *ScatterConn, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			return sc.StreamExecute(ctx, conn, "tg1", "", "SELECT 1", nil, state, engine.PlanExecInfo{}, false, noResult)
		},
		"PortalStreamExecute": func(ctx context.Context, sc *ScatterConn, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
			return sc.PortalStreamExecute(ctx, "tg1", "", conn, state, testPortalInfo(), 0, false, engine.PlanExecInfo{}, false, noResult)
		},
	}
	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			gw := &mockGateway{cancelReservedConnectionSignaled: true}
			sc := NewScatterConn(gw, slog.Default())
			state := handler.NewMultigatewayConnectionState()
			conn := newTestConn()
			conn.SetTxnStatus(protocol.TxnStatusInBlock)
			held := &querypb.ReservedState{
				ReservedConnectionId: 42,
				PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
				ReservationReasons:   protoutil.ReasonTransaction,
			}
			state.SetReservedConnection(cancelRouteTarget, held)

			ctx := conn.BeginQueryCancel()
			defer conn.EndQueryCancel()
			require.True(t, conn.CancelQuery())

			err := run(ctx, sc, conn, state)
			assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSQueryCanceled), "got %v", err)
			assert.False(t, gw.streamExecuteCalled || gw.portalCalled, "the request must not be sent")
			assert.Empty(t, gw.cancelReservedConnectionCalls)

			ss := state.GetMatchingShardState(cancelRouteTarget)
			require.NotNil(t, ss, "the reservation is untouched")
			assert.True(t, proto.Equal(held, ss.ReservedState))
		})
	}
}

// When the cancel cannot be forwarded, the statement's context is cancelled,
// which is all a cancel request did before.
func TestRouteCancel_FallsBackToTheContext(t *testing.T) {
	cases := map[string]func(gw *mockGateway){
		"pooler without the RPC": func(gw *mockGateway) {
			gw.cancelReservedConnectionErr = status.Error(codes.Unimplemented, "unknown method CancelReservedConnection")
		},
		"pooler does not answer": func(gw *mockGateway) {
			gw.cancelReservedConnectionErr = context.DeadlineExceeded
		},
		"pooler no longer holds the reservation": func(gw *mockGateway) {
			gw.cancelReservedConnectionSignaled = false
		},
		"pooler not found": func(gw *mockGateway) {
			gw.queryServiceByIDErr = errors.New("pooler gone")
		},
	}
	for name, breakForwarding := range cases {
		t.Run(name, func(t *testing.T) {
			gw := &mockGateway{callbackResult: &sqltypes.Result{}}
			sc := NewScatterConn(gw, slog.Default())
			state := handler.NewMultigatewayConnectionState()
			conn := newTestConn()
			reserveForCancelRoute(state, 42)

			ctx := conn.BeginQueryCancel()
			defer conn.EndQueryCancel()

			_ = sc.StreamExecute(ctx, conn, "tg1", "", "SELECT pg_sleep(60)", nil, state, engine.PlanExecInfo{}, false,
				func(context.Context, *sqltypes.Result) error {
					breakForwarding(gw)
					assert.True(t, conn.CancelQuery())
					return nil
				})

			assert.ErrorIs(t, ctx.Err(), context.Canceled)
		})
	}
}

// A statement that runs on a pooled connection has nothing to forward to: its
// cancel cancels the context, also when an earlier statement of the same query
// ran on a reserved connection.
func TestRouteCancel_PooledConnectionCancelsTheContext(t *testing.T) {
	gw := &mockGateway{callbackResult: &sqltypes.Result{}, cancelReservedConnectionSignaled: true}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	reserveForCancelRoute(state, 42)
	gw.streamExecuteReturnState = &querypb.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTempTable,
	}

	ctx := conn.BeginQueryCancel()
	defer conn.EndQueryCancel()

	// First statement of the query: on the reserved connection of tg1.
	require.NoError(t, sc.StreamExecute(ctx, conn, "tg1", "", "SELECT 1", nil, state, engine.PlanExecInfo{}, false, noResult))

	// Second statement: on tg2, where the session holds no reservation.
	gw.streamExecuteReturnState = nil
	_ = sc.StreamExecute(ctx, conn, "tg2", "", "SELECT pg_sleep(60)", nil, state, engine.PlanExecInfo{}, false,
		func(context.Context, *sqltypes.Result) error {
			assert.True(t, conn.CancelQuery())
			return nil
		})

	assert.Empty(t, gw.cancelReservedConnectionCalls, "the cancel must not go to the idle reservation on another target")
	assert.ErrorIs(t, ctx.Err(), context.Canceled)
	assert.True(t, state.GetMatchingShardState(cancelRouteTarget).ReservedState.GetReservedConnectionId() != 0, "the reservation on the other target is untouched")
}

// COMMIT and ROLLBACK run on the transaction's reserved connection, so their
// cancel is forwarded too.
func TestRouteCancel_ConcludeTransaction(t *testing.T) {
	gw := &mockGateway{cancelReservedConnectionSignaled: true}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()
	state.SetReservedConnection(cancelRouteTarget, &querypb.ReservedState{
		ReservedConnectionId: 7,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	})

	ctx := conn.BeginQueryCancel()
	defer conn.EndQueryCancel()
	gw.duringConcludeTransaction = func() { assert.True(t, conn.CancelQuery()) }

	require.NoError(t, sc.ConcludeTransaction(ctx, conn, state, multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT, nil, false, false, noResult))

	require.Len(t, gw.cancelReservedConnectionCalls, 1)
	assert.Equal(t, uint64(7), gw.cancelReservedConnectionCalls[0].GetReservedConnectionId())
	assert.NoError(t, ctx.Err())
}

// COPY FROM STDIN waits for the client's data between requests, on a reserved
// connection that its first request may have created. A cancel that arrives
// while it waits goes to that connection, although the request that set the
// route has returned and its context has ended.
func TestRouteCancel_CopyFromStdinWaitingForData(t *testing.T) {
	gw := &mockGateway{
		cancelReservedConnectionSignaled: true,
		copyReadyReturnState: &querypb.ReservedState{
			ReservedConnectionId: 77,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
			ReservationReasons:   protoutil.ReasonCopy,
		},
	}
	sc := NewScatterConn(gw, slog.Default())
	state := handler.NewMultigatewayConnectionState()
	conn := newTestConn()

	queryCtx := conn.BeginQueryCancel()
	defer conn.EndQueryCancel()

	requestCtx, endRequest := context.WithCancel(queryCtx)
	_, _, err := sc.CopyInitiate(requestCtx, conn, "tg1", "", "COPY t FROM STDIN", 0, state, noResult)
	require.NoError(t, err)
	endRequest()

	assert.True(t, conn.CancelQuery())

	require.Len(t, gw.cancelReservedConnectionCalls, 1)
	assert.Equal(t, uint64(77), gw.cancelReservedConnectionCalls[0].GetReservedConnectionId())
	assert.NoError(t, queryCtx.Err())
}
