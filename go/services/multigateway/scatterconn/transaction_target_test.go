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
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	querypb "github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// reserveOn gives state a reserved connection on tableGroup/0-inf held for
// reasons.
func reserveOn(state *handler.MultigatewayConnectionState, tableGroup string, reasons uint32) {
	state.SetReservedConnection(
		&querypb.Target{ShardRef: &clustermetadatapb.ShardRef{TableGroup: tableGroup, Shard: "0-inf"}, Mode: querypb.Mode_MODE_WRITABLE},
		&querypb.ReservedState{
			ReservedConnectionId: 7,
			ReservationReasons:   reasons,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		})
}

func TestTransactionTarget(t *testing.T) {
	inTxn := func() (*handler.MultigatewayConnectionState, func(tableGroup string, bound bool) (string, string, error)) {
		conn := newTestConn()
		conn.SetTxnStatus(protocol.TxnStatusInBlock)
		state := handler.NewMultigatewayConnectionState()
		return state, func(tableGroup string, bound bool) (string, string, error) {
			return engine.TransactionTarget(conn, state, tableGroup, "0-inf", bound)
		}
	}

	t.Run("outside a transaction a request runs on its own target", func(t *testing.T) {
		state := handler.NewMultigatewayConnectionState()
		reserveOn(state, "billing", protoutil.ReasonTransaction)
		for _, bound := range []bool{true, false} {
			tableGroup, shard, err := engine.TransactionTarget(newTestConn(), state, "default", "0-inf", bound)
			require.NoError(t, err)
			assert.Equal(t, "default", tableGroup)
			assert.Equal(t, "0-inf", shard)
		}
	})

	t.Run("a transaction that has not reached a pooler takes the first target", func(t *testing.T) {
		_, target := inTxn()
		for _, bound := range []bool{true, false} {
			tableGroup, _, err := target("billing", bound)
			require.NoError(t, err)
			assert.Equal(t, "billing", tableGroup)
		}
	})

	t.Run("the transaction's own target", func(t *testing.T) {
		state, target := inTxn()
		reserveOn(state, "billing", protoutil.ReasonTransaction)
		tableGroup, _, err := target("billing", true)
		require.NoError(t, err)
		assert.Equal(t, "billing", tableGroup)
	})

	t.Run("a statement bound to another tablegroup is refused", func(t *testing.T) {
		state, target := inTxn()
		reserveOn(state, "billing", protoutil.ReasonTransaction)
		_, _, err := target("default", true)
		require.ErrorContains(t, err, `a transaction cannot span tablegroups: it runs on tablegroup "billing" (shard 0-inf), and this statement is for tablegroup "default" (shard 0-inf)`)
		assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSFeatureNotSupported))
	})

	t.Run("a statement bound to nothing follows the transaction", func(t *testing.T) {
		state, target := inTxn()
		reserveOn(state, "billing", protoutil.ReasonTransaction)
		tableGroup, shard, err := target("default", false)
		require.NoError(t, err)
		assert.Equal(t, "billing", tableGroup)
		assert.Equal(t, "0-inf", shard)
	})

	t.Run("a reservation held for another reason is not the transaction's", func(t *testing.T) {
		state, target := inTxn()
		reserveOn(state, "default", protoutil.ReasonTempTable)
		tableGroup, _, err := target("billing", true)
		require.NoError(t, err)
		assert.Equal(t, "billing", tableGroup)
	})
}

// Inside a transaction on one tablegroup, a request bound to another reaches
// no pooler, and one bound to nothing is sent to the transaction's.
func TestTransactionDoesNotSpanTablegroups(t *testing.T) {
	gw := &mockGateway{}
	sc := NewScatterConn(gw, slog.Default())
	noop := func(context.Context, *sqltypes.Result) error { return nil }
	conn := newTestConn()
	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	state := handler.NewMultigatewayConnectionState()
	reserveOn(state, "billing", protoutil.ReasonTransaction)
	bound := engine.PlanExecInfo{BoundTarget: true}

	err := sc.StreamExecute(t.Context(), conn, "default", "0-inf", "SELECT * FROM t", nil, state, bound, false, noop)
	require.ErrorContains(t, err, "a transaction cannot span tablegroups")
	err = sc.PortalStreamExecute(t.Context(), "default", "0-inf", conn, state, testPortalInfo(), 0, false, bound, false, noop)
	require.ErrorContains(t, err, "a transaction cannot span tablegroups")
	_, _, err = sc.CopyInitiate(t.Context(), conn, "default", "0-inf", "COPY t FROM STDIN", 0, state, noop)
	require.ErrorContains(t, err, "a transaction cannot span tablegroups")
	_, _, _, err = sc.CopyOutInitiate(t.Context(), conn, "default", "0-inf", "COPY t TO STDOUT", 0, state)
	require.ErrorContains(t, err, "a transaction cannot span tablegroups")
	assert.Empty(t, gw.targets, "a refused request reaches no pooler")

	require.NoError(t, sc.StreamExecute(t.Context(), conn, "default", "0-inf", "SAVEPOINT s", nil, state, engine.PlanExecInfo{}, false, noop))
	require.Len(t, gw.targets, 1)
	assert.Equal(t, "billing", gw.targets[0].GetShardRef().GetTableGroup())
}
