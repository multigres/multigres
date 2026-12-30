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

package executor

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	querypb "github.com/multigres/multigres/go/pb/query"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// routedExec records where each pooler call of a statement was sent.
type routedExec struct {
	*mockExec

	mu    sync.Mutex
	calls []string
	// fenced, when set, is the tablegroup whose calls are refused with MTF02,
	// as its fenced primary refuses them; onRefuse then runs at each refusal.
	fenced   string
	onRefuse func()
}

// refuse returns the MTF02 of a call to a fenced tablegroup, nil for any
// other.
func (r *routedExec) refuse(tableGroup string) error {
	r.mu.Lock()
	fenced, onRefuse := r.fenced, r.onRefuse
	r.mu.Unlock()
	if fenced == "" || tableGroup != fenced {
		return nil
	}
	if onRefuse != nil {
		onRefuse()
	}
	return mterrors.MTF02.New()
}

// sent returns the calls recorded since the last take, without taking them.
func (r *routedExec) sent() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

// errCopyStarted ends a COPY once its first call has been recorded.
var errCopyStarted = mterrors.New(mtrpcpb.Code_ABORTED, "copy started")

func (r *routedExec) record(method, tableGroup, shard string, planEpoch int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, fmt.Sprintf("%s %s/%s@%d", method, tableGroup, shard, planEpoch))
}

// take returns the calls recorded since the last take.
func (r *routedExec) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	calls := r.calls
	r.calls = nil
	return calls
}

func (r *routedExec) StreamExecute(ctx context.Context, _ *server.Conn, tableGroup, shard, _ string, ps *querypb.PreparedStatement, _ *handler.MultigatewayConnectionState, info engine.PlanExecInfo, _ bool, callback func(context.Context, *sqltypes.Result) error) error {
	method := "execute"
	if ps != nil {
		method = "parse"
	}
	r.record(method, tableGroup, shard, info.PlanEpoch)
	if err := r.refuse(tableGroup); err != nil {
		return err
	}
	return callback(ctx, &sqltypes.Result{})
}

func (r *routedExec) PortalStreamExecute(ctx context.Context, tableGroup, shard string, _ *server.Conn, _ *handler.MultigatewayConnectionState, _ *preparedstatement.PortalInfo, _ int32, _ bool, info engine.PlanExecInfo, _ bool, callback func(context.Context, *sqltypes.Result) error) error {
	r.record("portal", tableGroup, shard, info.PlanEpoch)
	if err := r.refuse(tableGroup); err != nil {
		return err
	}
	return callback(ctx, &sqltypes.Result{})
}

func (r *routedExec) Describe(_ context.Context, tableGroup, shard string, _ *server.Conn, _ *handler.MultigatewayConnectionState, _ *preparedstatement.PortalInfo, _ *preparedstatement.PreparedStatementInfo) (*querypb.StatementDescription, error) {
	r.record("describe", tableGroup, shard, 0)
	return &querypb.StatementDescription{}, nil
}

func (r *routedExec) CopyInitiate(_ context.Context, _ *server.Conn, tableGroup, shard, _ string, planEpoch int64, _ *handler.MultigatewayConnectionState, _ func(context.Context, *sqltypes.Result) error) (int16, []int16, error) {
	r.record("copy-in", tableGroup, shard, planEpoch)
	return 0, nil, errCopyStarted
}

func (r *routedExec) CopyOutInitiate(_ context.Context, _ *server.Conn, tableGroup, shard, _ string, planEpoch int64, _ *handler.MultigatewayConnectionState) (int16, []int16, []*mterrors.PgDiagnostic, error) {
	r.record("copy-out", tableGroup, shard, planEpoch)
	return 0, nil, nil, errCopyStarted
}

const routedDB = "shop"

// routedCatalog places public.invoices in billing, public.orders in ordersIn,
// app.orders in billing, and public.clicks in events, which has two shards.
// billing and legacy are unsharded.
func routedCatalog(ordersIn int64) *shardingcatalogpb.Snapshot {
	active := shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE
	shardActive := shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE
	return &shardingcatalogpb.Snapshot{
		Tablegroups: []*shardingcatalogpb.TableGroup{
			{TablegroupId: 2, Name: "billing", State: active},
			{TablegroupId: 3, Name: "legacy", State: active},
			{TablegroupId: 4, Name: "events", State: active},
		},
		Shards: []*shardingcatalogpb.Shard{
			{ShardId: 2, TablegroupId: 2, Name: "0-inf", State: shardActive},
			{ShardId: 3, TablegroupId: 3, Name: "0-inf", State: shardActive},
			{ShardId: 4, TablegroupId: 4, Name: "0-80", State: shardActive, KeyRange: &clustermetadatapb.KeyRange{End: []byte{0x80}}},
			{ShardId: 5, TablegroupId: 4, Name: "80-inf", State: shardActive, KeyRange: &clustermetadatapb.KeyRange{Start: []byte{0x80}}},
		},
		Tables: []*shardingcatalogpb.Table{
			{TableId: 1, SchemaName: "public", TableName: "invoices", TablegroupId: 2},
			{TableId: 2, SchemaName: "public", TableName: "orders", TablegroupId: ordersIn},
			{TableId: 3, SchemaName: "app", TableName: "orders", TablegroupId: 2},
			{TableId: 4, SchemaName: "public", TableName: "clicks", TablegroupId: 4},
		},
	}
}

// newRoutedExecutor returns an executor over a catalog at plan_epoch 5 that
// places public.orders in legacy.
func newRoutedExecutor(t *testing.T) (*Executor, *routedExec, *fakeCatalog) {
	t.Helper()
	exec := &routedExec{mockExec: &mockExec{}}
	snapshots := newFakeCatalog(false)
	e := newTestExecutor(exec.mockExec)
	e.exec = exec
	t.Cleanup(e.planCache.Close)
	e.SetCatalog(snapshots, 10*time.Second)
	snapshots.setCatalog(routedDB, 5, routedCatalog(3))
	return e, exec, snapshots
}

func requireRefused(t *testing.T, err error, contains string) {
	t.Helper()
	require.ErrorContains(t, err, contains)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSFeatureNotSupported), "want SQLSTATE 0A000, got %v", err)
}

// Every path that reaches a shard sends a statement to the tablegroup of the
// tables it names, and refuses one that names tables of two.
func TestTableGroupRouting_EveryProtocolPath(t *testing.T) {
	const mixed = "SELECT * FROM invoices JOIN orders ON true"
	const mixedErr = "more than one tablegroup"

	t.Run("simple query", func(t *testing.T) {
		e, exec, _ := newRoutedExecutor(t)
		conn, state := testConnWithDB(routedDB), handler.NewMultigatewayConnectionState()
		for sql, want := range map[string]string{
			"SELECT * FROM invoices WHERE id = 1":   "execute billing/0-inf@5",
			"INSERT INTO orders VALUES (1)":         "execute legacy/0-inf@5",
			"SELECT 1":                              "execute default/0-inf@5",
			"SELECT * FROM nowhere":                 "execute default/0-inf@5",
			"SELECT * FROM multigres.tablegroup":    "execute default/0-inf@5",
			"ALTER TABLE invoices ADD COLUMN x int": "execute billing/0-inf@5", // not cacheable
		} {
			_, err := e.StreamExecute(t.Context(), conn, state, sql, parseOne(t, sql), noopCallback)
			require.NoError(t, err, sql)
			assert.Equal(t, []string{want}, exec.take(), sql)
		}
		_, err := e.StreamExecute(t.Context(), conn, state, mixed, parseOne(t, mixed), noopCallback)
		requireRefused(t, err, mixedErr)
		_, err = e.StreamExecute(t.Context(), conn, state, "SELECT * FROM clicks", parseOne(t, "SELECT * FROM clicks"), noopCallback)
		requireRefused(t, err, "which has 2 active shards")
		assert.Empty(t, exec.take(), "a refused statement reaches no shard")
	})

	t.Run("extended protocol: Bind and Execute of a portal", func(t *testing.T) {
		e, exec, _ := newRoutedExecutor(t)
		conn, state := testConnWithDB(routedDB), handler.NewMultigatewayConnectionState()
		for sql, want := range map[string]string{
			"SELECT * FROM invoices WHERE id = $1": "portal billing/0-inf@5",
			"UPDATE orders SET x = $1":             "portal legacy/0-inf@5",
			"SELECT $1::int":                       "portal default/0-inf@5",
			"TRUNCATE orders":                      "portal legacy/0-inf@5", // not cacheable
		} {
			_, err := e.PortalStreamExecute(t.Context(), conn, state, makePortalInfo(t, sql), 0, false, noopCallback)
			require.NoError(t, err, sql)
			assert.Equal(t, []string{want}, exec.take(), sql)
		}
		_, err := e.PortalStreamExecute(t.Context(), conn, state, makePortalInfo(t, mixed), 0, false, noopCallback)
		requireRefused(t, err, mixedErr)
		assert.Empty(t, exec.take())
	})

	t.Run("extended protocol: Describe of a statement and of a portal", func(t *testing.T) {
		e, exec, _ := newRoutedExecutor(t)
		conn, state := testConnWithDB(routedDB), handler.NewMultigatewayConnectionState()

		portal := makePortalInfo(t, "SELECT * FROM invoices WHERE id = $1")
		_, err := e.Describe(t.Context(), conn, state, portal, nil)
		require.NoError(t, err)
		_, err = e.Describe(t.Context(), conn, state, nil, makePortalInfo(t, "DELETE FROM orders").PreparedStatementInfo)
		require.NoError(t, err)
		_, err = e.Describe(t.Context(), conn, state, nil, makePortalInfo(t, "SELECT 1").PreparedStatementInfo)
		require.NoError(t, err)
		assert.Equal(t, []string{"describe billing/0-inf@0", "describe legacy/0-inf@0", "describe default/0-inf@0"}, exec.take())

		_, err = e.Describe(t.Context(), conn, state, nil, makePortalInfo(t, mixed).PreparedStatementInfo)
		requireRefused(t, err, mixedErr)
		assert.Empty(t, exec.take())
	})

	t.Run("extended protocol: Parse inside a transaction", func(t *testing.T) {
		e, exec, _ := newRoutedExecutor(t)
		conn, state := testConnWithDB(routedDB), handler.NewMultigatewayConnectionState()

		require.NoError(t, e.PrepareInTransaction(t.Context(), conn, state, "SELECT * FROM invoices WHERE id = $1", nil))
		require.NoError(t, e.PrepareInTransaction(t.Context(), conn, state, "SELECT $1::int", nil))
		require.NoError(t, e.PrepareInTransaction(t.Context(), conn, state, "not sql at all", nil))
		assert.Equal(t, []string{"parse billing/0-inf@5", "parse default/0-inf@5", "parse default/0-inf@5"}, exec.take())

		requireRefused(t, e.PrepareInTransaction(t.Context(), conn, state, mixed, nil), mixedErr)
		assert.Empty(t, exec.take())
	})

	t.Run("COPY", func(t *testing.T) {
		e, exec, _ := newRoutedExecutor(t)
		conn, state := testConnWithDB(routedDB), handler.NewMultigatewayConnectionState()
		for sql, want := range map[string]string{
			"COPY invoices FROM STDIN":              "copy-in billing/0-inf@5",
			"COPY orders TO STDOUT":                 "copy-out legacy/0-inf@5",
			"COPY (SELECT * FROM orders) TO STDOUT": "copy-out legacy/0-inf@5",
			"COPY nowhere FROM STDIN":               "copy-in default/0-inf@5",
		} {
			_, err := e.StreamExecute(t.Context(), conn, state, sql, parseOne(t, sql), noopCallback)
			require.ErrorIs(t, err, errCopyStarted, sql)
			assert.Equal(t, []string{want}, exec.take(), sql)
		}
		_, err := e.StreamExecute(t.Context(), conn, state, "COPY (SELECT * FROM invoices, orders) TO STDOUT", parseOne(t, "COPY (SELECT * FROM invoices, orders) TO STDOUT"), noopCallback)
		requireRefused(t, err, mixedErr)
		assert.Empty(t, exec.take())
	})
}

// With no catalog at all (a single-pooler gateway, minigres), or a catalog
// that places nothing outside the home tablegroup, every statement goes to
// default, whatever it names, and nothing is refused. With a catalog that has
// not loaded the database's snapshot, no path runs a statement.
func TestTableGroupRouting_WithoutASnapshotEverythingGoesToDefault(t *testing.T) {
	statements := []string{
		"SELECT * FROM invoices JOIN orders ON true",
		"SELECT * FROM clicks",
		"INSERT INTO orders VALUES (1)",
		"SELECT 1",
	}
	run := func(t *testing.T, e *Executor, exec *routedExec, epoch int64) {
		conn, state := testConnWithDB("unseen"), handler.NewMultigatewayConnectionState()
		for _, sql := range statements {
			_, err := e.StreamExecute(t.Context(), conn, state, sql, parseOne(t, sql), noopCallback)
			require.NoError(t, err, sql)
			_, err = e.PortalStreamExecute(t.Context(), conn, state, makePortalInfo(t, sql), 0, false, noopCallback)
			require.NoError(t, err, sql)
			_, err = e.Describe(t.Context(), conn, state, makePortalInfo(t, sql), nil)
			require.NoError(t, err, sql)
			require.NoError(t, e.PrepareInTransaction(t.Context(), conn, state, sql, nil))
			assert.Equal(t, []string{
				fmt.Sprintf("execute default/0-inf@%d", epoch),
				fmt.Sprintf("portal default/0-inf@%d", epoch),
				"describe default/0-inf@0",
				"parse default/0-inf@0",
			}, exec.take(), sql)
		}
		_, err := e.StreamExecute(t.Context(), conn, state, "COPY clicks FROM STDIN", parseOne(t, "COPY clicks FROM STDIN"), noopCallback)
		require.ErrorIs(t, err, errCopyStarted)
		assert.Equal(t, []string{fmt.Sprintf("copy-in default/0-inf@%d", epoch)}, exec.take())
	}

	t.Run("no snapshot of the database", func(t *testing.T) {
		e, exec, _ := newRoutedExecutor(t) // has a snapshot of routedDB only
		e.fenceWaitWindow = 20 * time.Millisecond
		conn, state := testConnWithDB("unseen"), handler.NewMultigatewayConnectionState()
		const sql = "SELECT * FROM orders"
		notLoaded := func(err error) {
			t.Helper()
			require.True(t, mterrors.IsErrorCode(err, mterrors.MTF04.ID), "%v", err)
		}
		_, err := e.StreamExecute(t.Context(), conn, state, sql, parseOne(t, sql), noopCallback)
		notLoaded(err)
		_, err = e.PortalStreamExecute(t.Context(), conn, state, makePortalInfo(t, sql), 0, false, noopCallback)
		notLoaded(err)
		_, err = e.Describe(t.Context(), conn, state, makePortalInfo(t, sql), nil)
		notLoaded(err)
		notLoaded(e.PrepareInTransaction(t.Context(), conn, state, sql, nil))
		_, err = e.StreamExecute(t.Context(), conn, state, "COPY orders FROM STDIN", parseOne(t, "COPY orders FROM STDIN"), noopCallback)
		notLoaded(err)
		assert.Empty(t, exec.take(), "nothing reaches a shard")
	})
	t.Run("no catalog", func(t *testing.T) {
		exec := &routedExec{mockExec: &mockExec{}}
		e := newTestExecutor(exec.mockExec)
		e.exec = exec
		t.Cleanup(e.planCache.Close)
		run(t, e, exec, 0)
	})
	t.Run("a snapshot that places nothing outside default", func(t *testing.T) {
		exec := &routedExec{mockExec: &mockExec{}}
		snapshots := newFakeCatalog(false)
		e := newTestExecutor(exec.mockExec)
		e.exec = exec
		t.Cleanup(e.planCache.Close)
		e.SetCatalog(snapshots, 10*time.Second)
		snapshots.setPlanEpoch("unseen", 4)
		conn, state := testConnWithDB("unseen"), handler.NewMultigatewayConnectionState()
		for _, sql := range statements {
			_, err := e.StreamExecute(t.Context(), conn, state, sql, parseOne(t, sql), noopCallback)
			require.NoError(t, err, sql)
			assert.Equal(t, []string{"execute default/0-inf@4"}, exec.take(), sql)
		}
	})
}

// A cached plan is not served once plan_epoch has advanced because a table
// moved: the statement is planned again and goes to the table's new
// tablegroup.
func TestTableGroupRouting_CachedPlanIsNotServedAfterATableMoves(t *testing.T) {
	const sql = "SELECT * FROM orders WHERE id = 1"

	check := func(t *testing.T, e *Executor, exec *routedExec, snapshots *fakeCatalog) {
		conn, state := testConnWithDB(routedDB), handler.NewMultigatewayConnectionState()
		run := func() *handler.ExecuteResult {
			res, err := e.StreamExecute(t.Context(), conn, state, sql, parseOne(t, sql), noopCallback)
			require.NoError(t, err)
			return res
		}
		assert.False(t, run().CacheHit)
		assert.True(t, run().CacheHit)
		assert.Equal(t, []string{"execute legacy/0-inf@5", "execute legacy/0-inf@5"}, exec.take())

		// public.orders moves from legacy to billing, which advances plan_epoch.
		snapshots.setCatalog(routedDB, 6, routedCatalog(2))

		assert.False(t, run().CacheHit, "the plan built under plan_epoch 5 must not be served")
		assert.True(t, run().CacheHit)
		assert.Equal(t, []string{"execute billing/0-inf@6", "execute billing/0-inf@6"}, exec.take())

		// The same holds on the extended protocol, which shares the cache.
		portalSQL := "SELECT * FROM orders WHERE id = $1"
		_, err := e.PortalStreamExecute(t.Context(), conn, state, makePortalInfo(t, portalSQL), 0, false, noopCallback)
		require.NoError(t, err)
		snapshots.setCatalog(routedDB, 7, routedCatalog(3))
		res, err := e.PortalStreamExecute(t.Context(), conn, state, makePortalInfo(t, portalSQL), 0, false, noopCallback)
		require.NoError(t, err)
		assert.False(t, res.CacheHit)
		assert.Equal(t, []string{"portal billing/0-inf@6", "portal legacy/0-inf@7"}, exec.take())
	}

	t.Run("the install invalidates the cache", func(t *testing.T) {
		e, exec, snapshots := newRoutedExecutor(t)
		check(t, e, exec, snapshots)
	})

	// Between a snapshot becoming readable and the cache being emptied for it,
	// only the plan_epoch recorded on the plan keeps it from being served.
	// Here the cache is never emptied.
	t.Run("the cache is not invalidated yet", func(t *testing.T) {
		e, exec, snapshots := newRoutedExecutor(t)
		snapshots.mu.Lock()
		snapshots.onPlanEpochChange = nil
		snapshots.mu.Unlock()
		check(t, e, exec, snapshots)
	})
}

// Sessions whose search paths resolve an unqualified name to different
// tablegroups each get their own plan, and both plans stay cached.
func TestTableGroupRouting_SearchPathsDoNotShareAPlan(t *testing.T) {
	e, exec, _ := newRoutedExecutor(t)
	const sql = "SELECT * FROM orders WHERE id = 1"
	conn := testConnWithDB(routedDB)

	public := handler.NewMultigatewayConnectionState()
	app := handler.NewMultigatewayConnectionState()
	app.SetSessionVariable("search_path", "app, public")
	other := handler.NewMultigatewayConnectionState()
	other.SetSessionVariable("search_path", "elsewhere")

	run := func(state *handler.MultigatewayConnectionState) bool {
		res, err := e.StreamExecute(t.Context(), conn, state, sql, parseOne(t, sql), noopCallback)
		require.NoError(t, err)
		return res.CacheHit
	}
	assert.False(t, run(public))
	assert.False(t, run(app))
	assert.False(t, run(other))
	assert.True(t, run(public))
	assert.True(t, run(app))
	assert.True(t, run(other))
	assert.Equal(t, []string{
		"execute legacy/0-inf@5", "execute billing/0-inf@5", "execute default/0-inf@5",
		"execute legacy/0-inf@5", "execute billing/0-inf@5", "execute default/0-inf@5",
	}, exec.take())

	// A SET inside a transaction takes effect for the next statement.
	public.BeginTransaction()
	public.SetSessionVariable("search_path", "app, public")
	assert.True(t, run(public))
	assert.Equal(t, []string{"execute billing/0-inf@5"}, exec.take())
	public.RollbackTransaction()
	assert.True(t, run(public))
	assert.Equal(t, []string{"execute legacy/0-inf@5"}, exec.take())

	// A path the gateway does not know is not guessed.
	public.MarkSearchPathSetLocally()
	_, err := e.StreamExecute(t.Context(), conn, public, sql, parseOne(t, sql), noopCallback)
	requireRefused(t, err, `cannot route unqualified table name "orders"`)
}

// inTransactionOn returns a connection in a transaction block and its state,
// holding the transaction's reserved connection on tableGroup/0-inf.
func inTransactionOn(tableGroup string) (*server.Conn, *handler.MultigatewayConnectionState) {
	conn := testConnWithDB(routedDB)
	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	state := handler.NewMultigatewayConnectionState()
	state.SetReservedConnection(
		&querypb.Target{ShardRef: &clustermetadatapb.ShardRef{Database: routedDB, TableGroup: tableGroup, Shard: "0-inf"}, Mode: querypb.Mode_MODE_WRITABLE},
		&querypb.ReservedState{ReservedConnectionId: 7, ReservationReasons: protoutil.ReasonTransaction})
	return conn, state
}

// Inside a transaction, Describe and COPY follow the rule Execute follows: a
// statement that names no table goes to the transaction's shard, and one
// whose tables are elsewhere is refused.
func TestTableGroupRouting_DescribeAndCopyFollowTheTransaction(t *testing.T) {
	const spanErr = "a transaction cannot span tablegroups"

	t.Run("Describe", func(t *testing.T) {
		e, exec, _ := newRoutedExecutor(t)
		conn, state := inTransactionOn("billing")

		_, err := e.Describe(t.Context(), conn, state, nil, makePortalInfo(t, "SELECT nextval('invoice_seq')").PreparedStatementInfo)
		require.NoError(t, err)
		_, err = e.Describe(t.Context(), conn, state, makePortalInfo(t, "SELECT * FROM invoices WHERE id = $1"), nil)
		require.NoError(t, err)
		assert.Equal(t, []string{"describe billing/0-inf@0", "describe billing/0-inf@0"}, exec.take())

		_, err = e.Describe(t.Context(), conn, state, nil, makePortalInfo(t, "SELECT * FROM orders").PreparedStatementInfo)
		requireRefused(t, err, spanErr)
		_, err = e.Describe(t.Context(), conn, state, nil, makePortalInfo(t, "SELECT * FROM nowhere").PreparedStatementInfo)
		requireRefused(t, err, spanErr)
		assert.Empty(t, exec.take())
	})

	t.Run("COPY", func(t *testing.T) {
		e, exec, _ := newRoutedExecutor(t)
		conn, state := inTransactionOn("billing")

		const tableless = "COPY (SELECT 1) TO STDOUT"
		_, err := e.StreamExecute(t.Context(), conn, state, tableless, parseOne(t, tableless), noopCallback)
		require.ErrorIs(t, err, errCopyStarted)
		assert.Equal(t, []string{"copy-out billing/0-inf@5"}, exec.take())

		const elsewhere = "COPY orders TO STDOUT"
		_, err = e.StreamExecute(t.Context(), conn, state, elsewhere, parseOne(t, elsewhere), noopCallback)
		requireRefused(t, err, spanErr)
		assert.Empty(t, exec.take())
	})
}
