// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

const (
	testCatalogTx = "9f1c2a44-7c1e-4a53-9a51-0f3a6c1d2b77"

	actionPrepare  = multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_PREPARE
	actionCommit   = multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_COMMIT
	actionRollback = multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_ROLLBACK
)

// shardedTestSnapshot is a catalog with the default tablegroup, commerce
// (0-80, 80-inf) holding the sharded table public.orders, and customer
// (0-inf) holding the sharded tables public.users and crm.orders.
func shardedTestSnapshot(t *testing.T) *shardingcatalog.Snapshot {
	t.Helper()
	shard := func(id, tableGroupID int64, name string) *shardingcatalogpb.Shard {
		kr, err := keyrange.ParseShardName(name)
		require.NoError(t, err)
		return &shardingcatalogpb.Shard{ShardId: id, TablegroupId: tableGroupID, Name: name, KeyRange: kr, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE}
	}
	key := func(id, tableID int64) *shardingcatalogpb.ShardKey {
		return &shardingcatalogpb.ShardKey{
			ShardKeyId: id, TableId: tableID, ShardIndexId: 20, Name: "k",
			Role:  shardingcatalogpb.ShardKeyRole_SHARD_KEY_ROLE_PRIMARY,
			State: shardingcatalogpb.ShardKeyState_SHARD_KEY_STATE_ACTIVE, Columns: []string{"id"},
		}
	}
	active := shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE
	snap, err := shardingcatalog.New(&shardingcatalogpb.Snapshot{
		RoutingVersion: 7,
		PlanEpoch:      2,
		Tablegroups: []*shardingcatalogpb.TableGroup{
			{TablegroupId: 1, Name: "default", State: active},
			{TablegroupId: 2, Name: "commerce", State: active},
			{TablegroupId: 3, Name: "customer", State: active},
		},
		Shards: []*shardingcatalogpb.Shard{
			shard(1, 1, "0-inf"), shard(2, 2, "0-80"), shard(3, 2, "80-inf"), shard(4, 3, "0-inf"),
		},
		Tables: []*shardingcatalogpb.Table{
			{TableId: 10, SchemaName: "public", TableName: "orders", TablegroupId: 2},
			{TableId: 11, SchemaName: "public", TableName: "users", TablegroupId: 3},
			{TableId: 12, SchemaName: "crm", TableName: "orders", TablegroupId: 3},
		},
		ShardIndices: []*shardingcatalogpb.ShardIndex{
			{ShardIndexId: 20, Name: "hash", Type: "hash", Params: "{}", State: shardingcatalogpb.ShardIndexState_SHARD_INDEX_STATE_ACTIVE},
		},
		ShardKeys: []*shardingcatalogpb.ShardKey{key(30, 10), key(31, 11), key(32, 12)},
	})
	require.NoError(t, err)
	return snap
}

// fakeShardedCatalog scripts the catalog primary and records what it was
// asked, in events, which it shares with the test's shardedExec.
type fakeShardedCatalog struct {
	events   *[]string
	snapshot *shardingcatalog.Snapshot

	registerReqs []*multipoolermanagerdatapb.RegisterShardedTableRequest
	registerRes  *multipoolermanagerdatapb.RegisterShardedTableResponse
	registerErr  error

	unregisterReqs []*multipoolermanagerdatapb.UnregisterShardedTableRequest
	unregisterErr  error

	concludeIDs  []string
	concludeErrs map[multipoolermanagerdatapb.CatalogTransactionAction]error
	waits        []shardingcatalog.Position
}

func (f *fakeShardedCatalog) RegisterShardedTable(_ context.Context, _ string, req *multipoolermanagerdatapb.RegisterShardedTableRequest) (*multipoolermanagerdatapb.RegisterShardedTableResponse, error) {
	*f.events = append(*f.events, "register "+req.GetSchemaName()+"."+req.GetTableName())
	f.registerReqs = append(f.registerReqs, req)
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	if f.registerRes != nil {
		return f.registerRes, nil
	}
	return &multipoolermanagerdatapb.RegisterShardedTableResponse{
		CatalogTransactionId: testCatalogTx, Shards: []string{"0-80", "80-inf"}, TableId: 99,
		ShardKeyName: req.GetTableName() + "_shard_key", ShardIndexType: "hash", ShardIndexParams: "{}",
	}, nil
}

func (f *fakeShardedCatalog) UnregisterShardedTable(_ context.Context, _ string, req *multipoolermanagerdatapb.UnregisterShardedTableRequest) (*multipoolermanagerdatapb.UnregisterShardedTableResponse, error) {
	*f.events = append(*f.events, "unregister "+req.GetSchemaName()+"."+req.GetTableName())
	f.unregisterReqs = append(f.unregisterReqs, req)
	if f.unregisterErr != nil {
		return nil, f.unregisterErr
	}
	return &multipoolermanagerdatapb.UnregisterShardedTableResponse{CatalogTransactionId: testCatalogTx}, nil
}

func (f *fakeShardedCatalog) ConcludeCatalogTransaction(_ context.Context, _ string, req *multipoolermanagerdatapb.ConcludeCatalogTransactionRequest) (*multipoolermanagerdatapb.ConcludeCatalogTransactionResponse, error) {
	action := strings.TrimPrefix(req.GetAction().String(), "CATALOG_TRANSACTION_ACTION_")
	*f.events = append(*f.events, "catalog "+action)
	f.concludeIDs = append(f.concludeIDs, req.GetCatalogTransactionId())
	if err := f.concludeErrs[req.GetAction()]; err != nil {
		return nil, err
	}
	return &multipoolermanagerdatapb.ConcludeCatalogTransactionResponse{
		RoutingVersion: 8, ConsensusRule: &clustermetadatapb.RuleNumber{CoordinatorTerm: 3},
	}, nil
}

func (f *fakeShardedCatalog) Snapshot(string) *shardingcatalog.Snapshot { return f.snapshot }

func (f *fakeShardedCatalog) WaitForSnapshot(_ context.Context, _ string, at shardingcatalog.Position) error {
	f.waits = append(f.waits, at)
	return nil
}

// shardedExec is the cluster as sharded DDL reaches it. A statement run in a
// transaction reserves a connection on its shard, as ScatterConn does.
type shardedExec struct {
	txMockIExecute
	events *[]string
	// respond answers a statement. Nil answers every statement with
	// defaultShardedResponse.
	respond func(tableGroup, shard, sql string) (*sqltypes.Result, error)
	// concludeErr fails ConcludeTransaction.
	concludeErr error
}

func textRow(values ...any) *sqltypes.Result {
	row := &sqltypes.Row{}
	for _, v := range values {
		if v == nil {
			row.Values = append(row.Values, nil)
			continue
		}
		row.Values = append(row.Values, sqltypes.Value(v.(string)))
	}
	return &sqltypes.Result{Rows: []*sqltypes.Row{row}}
}

// defaultShardedResponse is a session that can create public.orders: writable,
// in schema public with CREATE on it, no relation of the name, the search
// path "$user", public, and a key column id bigint NOT NULL.
func defaultShardedResponse(_, _, sql string) (*sqltypes.Result, error) {
	switch {
	case strings.Contains(sql, "has_schema_privilege"):
		return textRow("off", "public", "t", "f"), nil
	case strings.Contains(sql, "current_schemas"):
		return textRow("off", "public", `["pg_catalog","public"]`, nil), nil
	case strings.Contains(sql, "pg_attribute"):
		return textRow("id", "20", "bigint", "t", "t"), nil
	}
	return &sqltypes.Result{}, nil
}

func (e *shardedExec) StreamExecute(
	ctx context.Context,
	conn *server.Conn,
	tableGroup, shard, sql string,
	_ *query.PreparedStatement,
	state *handler.MultigatewayConnectionState,
	_ PlanExecInfo,
	_ bool,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	*e.events = append(*e.events, "exec "+tableGroup+"/"+shard+": "+sql)
	respond := e.respond
	if respond == nil {
		respond = defaultShardedResponse
	}
	result, err := respond(tableGroup, shard, sql)
	// A pooler that refuses a call for a fence has reserved nothing.
	if conn.IsInTransaction() && !mterrors.IsErrorCode(err, mterrors.MTF02.ID) {
		state.SetReservedConnection(protoutil.NewTarget("", tableGroup, shard, query.Mode_MODE_WRITABLE), &query.ReservedState{
			ReservedConnectionId: 100,
			PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: tableGroup + "-" + shard},
			ReservationReasons:   protoutil.ReasonTransaction,
		})
	}
	if err != nil {
		return err
	}
	if result == nil {
		return nil
	}
	return callback(ctx, result)
}

func (e *shardedExec) ConcludeTransaction(
	ctx context.Context,
	_ *server.Conn,
	state *handler.MultigatewayConnectionState,
	conclusion multipoolerpb.TransactionConclusion,
	_ []string,
	_ bool,
	chain bool,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	tag := "ROLLBACK"
	if conclusion == multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT {
		tag = "COMMIT"
	}
	if ctx.Err() != nil {
		// ScatterConn cannot reach a shard on a context that has ended.
		tag += " on an ended context"
	}
	*e.events = append(*e.events, "shards "+tag)
	if e.concludeErr != nil {
		state.ClearAllReservedConnections()
		return e.concludeErr
	}
	// AND CHAIN keeps the backend transaction, and with it the reservation.
	if !chain {
		state.ClearAllReservedConnections()
	}
	return callback(ctx, &sqltypes.Result{CommandTag: tag})
}

// shardedTest is one session against a scripted cluster and catalog.
type shardedTest struct {
	t       *testing.T
	events  []string
	catalog *fakeShardedCatalog
	exec    *shardedExec
	conn    *server.Conn
	state   *handler.MultigatewayConnectionState
	// results are what the statement sent the client.
	results []*sqltypes.Result
}

func newShardedTest(t *testing.T) *shardedTest {
	st := &shardedTest{t: t, conn: newTxTestConn(), state: handler.NewMultigatewayConnectionState()}
	st.catalog = &fakeShardedCatalog{events: &st.events, snapshot: shardedTestSnapshot(t)}
	st.exec = &shardedExec{events: &st.events}
	return st
}

func (st *shardedTest) run(p Primitive) error {
	st.t.Helper()
	st.events, st.results = nil, nil
	return p.StreamExecute(st.t.Context(), st.exec, st.conn, st.state, nil, PlanExecInfo{}, func(_ context.Context, r *sqltypes.Result) error {
		st.results = append(st.results, r)
		return nil
	})
}

// control runs BEGIN, COMMIT or ROLLBACK as the planner builds them.
func (st *shardedTest) control(kind ast.TransactionStmtKind, sql string) error {
	st.t.Helper()
	return st.run(NewTransactionPrimitive(kind, "", false, sql, "default", nil).WithShardedTableCatalog(st.catalog))
}

func (st *shardedTest) begin() {
	st.t.Helper()
	require.NoError(st.t, st.control(ast.TRANS_STMT_BEGIN, "BEGIN"))
}

// tags returns the command tags the client was sent.
func (st *shardedTest) tags() []string {
	var tags []string
	for _, r := range st.results {
		if r.CommandTag != "" {
			tags = append(tags, r.CommandTag)
		}
	}
	return tags
}

// notices returns the messages of the notices the client was sent.
func (st *shardedTest) notices() []string {
	var notices []string
	for _, r := range st.results {
		for _, n := range r.Notices {
			notices = append(notices, n.Message)
		}
	}
	return notices
}

// createOrders is CREATE TABLE orders (...) PRIMARY SHARD KEY (id) TABLEGROUP
// commerce, with the given SQL in place of the default one.
func (st *shardedTest) create(sql string) *CreateShardedTable {
	st.t.Helper()
	stmts, err := parser.ParseSQL(sql)
	require.NoError(st.t, err)
	require.Len(st.t, stmts, 1)
	stmt := stmts[0].(*ast.CreateStmt)
	key := ast.PrimaryShardKeys(stmt.TableElts)[0]
	index := key.Index
	if index == "" {
		index = "hash"
	}
	return NewCreateShardedTable(st.catalog, sql, ShardedTableSpec{
		Schema: stmt.Relation.SchemaName, Table: stmt.Relation.RelName, TableGroup: stmt.TableGroup,
		KeyName: key.Name, KeyColumns: key.ColumnNames(), ShardIndex: index, IfNotExists: stmt.IfNotExists, Statement: stmt,
	})
}

const createOrdersSQL = "CREATE TABLE orders (id bigint NOT NULL, note text, PRIMARY SHARD KEY (id)) TABLEGROUP commerce"

func requireSQLState(t *testing.T, err error, code string) *mterrors.PgDiagnostic {
	t.Helper()
	require.Error(t, err)
	var d *mterrors.PgDiagnostic
	require.ErrorAs(t, err, &d, "error %v carries no diagnostic", err)
	require.Equal(t, code, d.Code, "message: %s", d.Message)
	return d
}

func TestCreateShardedTable_OutsideATransaction(t *testing.T) {
	st := newShardedTest(t)
	require.NoError(t, st.run(st.create(createOrdersSQL)))

	definition := "CREATE TABLE public.orders (id BIGINT NOT NULL, note TEXT)"
	require.Len(t, st.events, 8)
	assert.True(t, strings.HasPrefix(st.events[0], "exec default/0-inf: SELECT pg_catalog.current_setting('transaction_read_only')"), st.events[0])
	assert.Equal(t, "register public.orders", st.events[1])
	assert.Equal(t, "exec commerce/0-80: "+definition, st.events[2])
	assert.Equal(t, "exec commerce/80-inf: "+definition, st.events[3])
	assert.True(t, strings.HasPrefix(st.events[4], "exec commerce/0-80: SELECT a.attname"), st.events[4])
	assert.Equal(t, []string{"catalog PREPARE", "shards COMMIT", "catalog COMMIT"}, st.events[5:8])

	req := st.catalog.registerReqs[0]
	assert.Empty(t, req.GetCatalogTransactionId(), "the first write opens the catalog transaction")
	assert.Equal(t, "commerce", req.GetTablegroup())
	assert.Equal(t, "public", req.GetSchemaName(), "the schema PostgreSQL resolved")
	assert.Equal(t, "orders", req.GetTableName())
	assert.Empty(t, req.GetShardKeyName())
	assert.Equal(t, []string{"id"}, req.GetShardKeyColumns())
	assert.Equal(t, "hash", req.GetShardIndex())
	assert.False(t, req.GetIfNotExists())

	assert.Equal(t, []string{testCatalogTx, testCatalogTx}, st.catalog.concludeIDs)
	require.Len(t, st.catalog.waits, 1, "the session waits for its own catalog write")
	assert.Equal(t, int64(8), st.catalog.waits[0].RoutingVersion)
	assert.Equal(t, int64(3), st.catalog.waits[0].Rule.GetCoordinatorTerm())

	assert.Equal(t, []string{"CREATE TABLE"}, st.tags())
	assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
	assert.Empty(t, st.state.CatalogTransactionID())
	assert.Empty(t, st.state.PendingShardedTables())
	assert.Empty(t, st.state.ShardStates)
}

func TestCreateShardedTable_SendsTheStatementWithoutItsShardingClauses(t *testing.T) {
	st := newShardedTest(t)
	require.NoError(t, st.run(st.create(
		`CREATE TABLE IF NOT EXISTS sales.orders (id bigint, total numeric(10,2) DEFAULT 0, PRIMARY KEY (id), `+
			`PRIMARY SHARD KEY by_id (id) USING hash) WITH (fillfactor = 70) TABLEGROUP commerce`)))

	assert.Contains(t, st.events[0], "'sales'::pg_catalog.name", "a named schema is looked up, not the current one")
	assert.Equal(t, "exec commerce/0-80: CREATE TABLE IF NOT EXISTS public.orders "+
		"(id BIGINT, total NUMERIC(10, 2) DEFAULT 0, PRIMARY KEY (id)) WITH (fillfactor = 70)", st.events[2],
		"in the schema PostgreSQL returned")
	req := st.catalog.registerReqs[0]
	assert.Equal(t, "by_id", req.GetShardKeyName())
	assert.True(t, req.GetIfNotExists())
}

func TestCreateShardedTable_InATransaction(t *testing.T) {
	st := newShardedTest(t)
	st.begin()
	require.NoError(t, st.run(st.create(createOrdersSQL)))

	assert.NotContains(t, strings.Join(st.events, "\n"), "catalog ", "nothing is concluded before the transaction ends")
	assert.NotContains(t, st.events, "shards COMMIT")
	assert.Equal(t, []string{"CREATE TABLE"}, st.tags())
	assert.Equal(t, protocol.TxnStatusInBlock, st.conn.TxnStatus())
	assert.Equal(t, testCatalogTx, st.state.CatalogTransactionID())
	assert.Equal(t, []handler.PendingShardedTable{
		{Schema: "public", Name: "orders", TableGroup: "commerce", Shards: []string{"0-80", "80-inf"}},
	}, st.state.PendingShardedTables())

	// A second table joins the same catalog transaction.
	require.NoError(t, st.run(st.create("CREATE TABLE items (id bigint NOT NULL, PRIMARY SHARD KEY (id)) TABLEGROUP commerce")))
	assert.Equal(t, testCatalogTx, st.catalog.registerReqs[1].GetCatalogTransactionId())
	assert.Len(t, st.state.PendingShardedTables(), 2)

	require.NoError(t, st.control(ast.TRANS_STMT_COMMIT, "COMMIT"))
	assert.Equal(t, []string{"catalog PREPARE", "shards COMMIT", "catalog COMMIT"}, st.events)
	assert.Equal(t, []string{"COMMIT"}, st.tags())
	assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
	assert.Empty(t, st.state.CatalogTransactionID())
	assert.Empty(t, st.state.PendingShardedTables())
}

func TestCreateShardedTable_RolledBackWithItsTransaction(t *testing.T) {
	st := newShardedTest(t)
	st.begin()
	require.NoError(t, st.run(st.create(createOrdersSQL)))

	require.NoError(t, st.control(ast.TRANS_STMT_ROLLBACK, "ROLLBACK"))
	assert.Equal(t, []string{"catalog ROLLBACK", "shards ROLLBACK"}, st.events)
	assert.Equal(t, []string{testCatalogTx}, st.catalog.concludeIDs)
	assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
	assert.Empty(t, st.state.CatalogTransactionID())
	assert.Empty(t, st.state.PendingShardedTables())
}

func TestCreateShardedTable_SessionChecks(t *testing.T) {
	session := func(row *sqltypes.Result) func(string, string, string) (*sqltypes.Result, error) {
		return func(tableGroup, shard, sql string) (*sqltypes.Result, error) {
			if strings.Contains(sql, "has_schema_privilege") {
				return row, nil
			}
			return defaultShardedResponse(tableGroup, shard, sql)
		}
	}
	tests := []struct {
		name    string
		sql     string
		row     *sqltypes.Result
		code    string
		message string
	}{
		{"read-only transaction", createOrdersSQL, textRow("on", "public", "t", "f"), mterrors.PgSSReadOnlyTransaction, "cannot execute CREATE TABLE in a read-only transaction"},
		{"no current schema", createOrdersSQL, textRow("off", nil, nil, "f"), mterrors.PgSSInvalidSchemaName, "no schema has been selected to create in"},
		{
			"named schema missing", strings.Replace(createOrdersSQL, "orders", "sales.orders", 1),
			textRow("off", nil, nil, "f"), mterrors.PgSSInvalidSchemaName, `schema "sales" does not exist`,
		},
		{"no privilege", createOrdersSQL, textRow("off", "public", "f", "f"), mterrors.PgSSInsufficientPrivilege, "permission denied for schema public"},
		{"relation exists", createOrdersSQL, textRow("off", "public", "t", "t"), mterrors.PgSSDuplicateTable, `relation "orders" already exists`},
		{"temporary schema", createOrdersSQL, textRow("off", "pg_temp_3", "t", "f"), mterrors.PgSSFeatureNotSupported, `a sharded table cannot be created in schema "pg_temp_3"`},
		{"no answer", createOrdersSQL, &sqltypes.Result{}, mterrors.PgSSInternalError, "the session check of CREATE TABLE returned no row"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := newShardedTest(t)
			st.exec.respond = session(tt.row)
			d := requireSQLState(t, st.run(st.create(tt.sql)), tt.code)
			assert.Equal(t, tt.message, d.Message)
			assert.Empty(t, st.catalog.registerReqs, "nothing is recorded")
			assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus(), "the statement's own transaction is rolled back")
			assert.Empty(t, st.state.ShardStates)
			assert.Empty(t, st.tags())
		})
	}
}

func TestCreateShardedTable_IfNotExists(t *testing.T) {
	sql := strings.Replace(createOrdersSQL, "TABLE orders", "TABLE IF NOT EXISTS orders", 1)

	t.Run("a relation of the name is on the catalog shard", func(t *testing.T) {
		st := newShardedTest(t)
		st.exec.respond = func(tableGroup, shard, sql string) (*sqltypes.Result, error) {
			if strings.Contains(sql, "has_schema_privilege") {
				return textRow("off", "public", "t", "t"), nil
			}
			return defaultShardedResponse(tableGroup, shard, sql)
		}
		require.NoError(t, st.run(st.create(sql)))
		assert.Equal(t, []string{`relation "orders" already exists, skipping`}, st.notices())
		assert.Equal(t, []string{"CREATE TABLE"}, st.tags())
		assert.Empty(t, st.catalog.registerReqs)
	})

	t.Run("the catalog has the sharded table", func(t *testing.T) {
		st := newShardedTest(t)
		st.catalog.registerRes = &multipoolermanagerdatapb.RegisterShardedTableResponse{CatalogTransactionId: testCatalogTx, AlreadyExists: true}
		require.NoError(t, st.run(st.create(sql)))
		assert.Equal(t, []string{`relation "orders" already exists, skipping`}, st.notices())
		assert.Equal(t, []string{"CREATE TABLE"}, st.tags())
		for _, event := range st.events {
			assert.NotContains(t, event, "exec commerce/", "no shard is touched")
		}
		assert.Equal(t, []string{"catalog PREPARE", "shards COMMIT", "catalog COMMIT"}, st.events[len(st.events)-3:],
			"the catalog transaction the lookup opened is still ended")
	})
}

func TestCreateShardedTable_CatalogRefusal(t *testing.T) {
	refusal := status.Error(codes.NotFound, `tablegroup "commerce" does not exist`)

	t.Run("outside a transaction", func(t *testing.T) {
		st := newShardedTest(t)
		st.catalog.registerErr = refusal
		d := requireSQLState(t, st.run(st.create(createOrdersSQL)), mterrors.PgSSUndefinedObject)
		assert.Equal(t, `tablegroup "commerce" does not exist`, d.Message)
		assert.Equal(t, "shards ROLLBACK", st.events[len(st.events)-1])
		assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
		assert.Empty(t, st.catalog.concludeIDs, "the refusal ended the catalog transaction: nothing to roll back")
	})

	t.Run("in a transaction that already created a table", func(t *testing.T) {
		st := newShardedTest(t)
		st.begin()
		require.NoError(t, st.run(st.create(createOrdersSQL)))
		st.catalog.registerErr = refusal
		_ = requireSQLState(t, st.run(st.create(strings.Replace(createOrdersSQL, "orders", "items", 1))), mterrors.PgSSUndefinedObject)

		assert.Equal(t, protocol.TxnStatusFailed, st.conn.TxnStatus(), "the transaction can only be rolled back")
		assert.Equal(t, "catalog ROLLBACK", st.events[len(st.events)-1], "the catalog transaction is released at once")
		assert.Empty(t, st.state.CatalogTransactionID())
		assert.Empty(t, st.state.PendingShardedTables())

		// COMMIT of the failed transaction rolls the shards back and has
		// nothing left to do in the catalog.
		require.NoError(t, st.control(ast.TRANS_STMT_COMMIT, "COMMIT"))
		assert.Equal(t, []string{"shards ROLLBACK"}, st.events)
		assert.Equal(t, []string{"ROLLBACK"}, st.tags())
	})
}

func TestCreateShardedTable_ShardFailureRollsEverythingBack(t *testing.T) {
	st := newShardedTest(t)
	failure := mterrors.NewPgError("ERROR", "42704", `type "money2" does not exist`, "")
	st.exec.respond = func(tableGroup, shard, sql string) (*sqltypes.Result, error) {
		if tableGroup == "commerce" && shard == "80-inf" {
			return nil, failure
		}
		return defaultShardedResponse(tableGroup, shard, sql)
	}
	err := st.run(st.create(createOrdersSQL))
	require.ErrorIs(t, err, failure)
	assert.Equal(t, []string{"catalog ROLLBACK", "shards ROLLBACK"}, st.events[len(st.events)-2:])
	assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
	assert.Empty(t, st.state.CatalogTransactionID())
	assert.Empty(t, st.state.PendingShardedTables())
	assert.Empty(t, st.tags())
}

func TestCreateShardedTable_KeyColumnChecks(t *testing.T) {
	tests := []struct {
		name    string
		column  *sqltypes.Result
		code    string
		message string
	}{
		{"nullable", textRow("id", "20", "bigint", "f", "t"), mterrors.PgSSInvalidTableDefinition, `column "id" of the primary shard key must be NOT NULL`},
		{"type the index cannot map", textRow("id", "1700", "numeric(10,2)", "t", "t"), mterrors.PgSSFeatureNotSupported, `shard index "hash" does not support column "id" of type numeric(10,2)`},
		{"nondeterministic collation", textRow("id", "25", "text", "t", "f"), mterrors.PgSSFeatureNotSupported, `column "id" of the primary shard key has a nondeterministic collation`},
		{"column not found", &sqltypes.Result{}, mterrors.PgSSUndefinedColumn, `column "id" named in the primary shard key does not exist`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := newShardedTest(t)
			st.exec.respond = func(tableGroup, shard, sql string) (*sqltypes.Result, error) {
				if strings.Contains(sql, "pg_attribute") {
					return tt.column, nil
				}
				return defaultShardedResponse(tableGroup, shard, sql)
			}
			d := requireSQLState(t, st.run(st.create(createOrdersSQL)), tt.code)
			assert.Equal(t, tt.message, d.Message)
			assert.Equal(t, []string{"catalog ROLLBACK", "shards ROLLBACK"}, st.events[len(st.events)-2:],
				"the table was created before the check: it is rolled back")
			assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
		})
	}

	t.Run("accepted types", func(t *testing.T) {
		for _, column := range []*sqltypes.Result{
			textRow("id", "23", "integer", "t", "t"), textRow("id", "25", "text", "t", "t"), textRow("id", "2950", "uuid", "t", "t"),
		} {
			st := newShardedTest(t)
			st.exec.respond = func(tableGroup, shard, sql string) (*sqltypes.Result, error) {
				if strings.Contains(sql, "pg_attribute") {
					return column, nil
				}
				return defaultShardedResponse(tableGroup, shard, sql)
			}
			require.NoError(t, st.run(st.create(createOrdersSQL)))
		}
	})
}

func TestCreateShardedTable_UnknownShardIndexType(t *testing.T) {
	st := newShardedTest(t)
	st.catalog.registerRes = &multipoolermanagerdatapb.RegisterShardedTableResponse{
		CatalogTransactionId: testCatalogTx, Shards: []string{"0-80", "80-inf"}, ShardIndexType: "from-the-future", ShardIndexParams: "{}",
	}
	require.Error(t, st.run(st.create(createOrdersSQL)))
	for _, event := range st.events {
		assert.NotContains(t, event, "exec commerce/", "no shard is touched for an index this gateway cannot build")
	}
	assert.Equal(t, []string{"catalog ROLLBACK", "shards ROLLBACK"}, st.events[len(st.events)-2:])
}

func TestShardedDDL_RefusedWhereItsCatalogTransactionCannotFollow(t *testing.T) {
	t.Run("after a savepoint", func(t *testing.T) {
		st := newShardedTest(t)
		st.begin()
		st.state.PushSavepoint("s1")
		err := st.run(st.create(createOrdersSQL))
		d := requireSQLState(t, err, mterrors.PgSSFeatureNotSupported)
		assert.Equal(t, "CREATE TABLE with a PRIMARY SHARD KEY is not supported in a transaction with a savepoint", d.Message)
		var rejection *mterrors.GatewayRejection
		assert.ErrorAs(t, err, &rejection, "nothing ran: the transaction need not fail")
		assert.Empty(t, st.events)
		assert.Equal(t, protocol.TxnStatusInBlock, st.conn.TxnStatus())
	})

	t.Run("later in a pipeline", func(t *testing.T) {
		st := newShardedTest(t)
		st.state.SetPipelining(true)
		d := requireSQLState(t, st.run(st.create(createOrdersSQL)), mterrors.PgSSActiveTransaction)
		assert.Equal(t, "CREATE TABLE with a PRIMARY SHARD KEY cannot be executed within a pipeline", d.Message)
		assert.Empty(t, st.events)
	})

	t.Run("a pipeline inside a transaction block is fine", func(t *testing.T) {
		st := newShardedTest(t)
		st.begin()
		st.state.SetPipelining(true)
		require.NoError(t, st.run(st.create(createOrdersSQL)))
	})
}

// regularPrimitive stands for the plan of a statement PostgreSQL runs.
type regularPrimitive struct {
	ran    int
	portal int
}

func (r *regularPrimitive) StreamExecute(ctx context.Context, _ IExecute, _ *server.Conn, _ *handler.MultigatewayConnectionState, _ []*ast.A_Const, _ PlanExecInfo, callback func(context.Context, *sqltypes.Result) error) error {
	r.ran++
	return callback(ctx, &sqltypes.Result{CommandTag: "REGULAR"})
}

func (r *regularPrimitive) PortalStreamExecute(ctx context.Context, _ IExecute, _ *server.Conn, _ *handler.MultigatewayConnectionState, _ *preparedstatement.PortalInfo, _ int32, _ bool, _ PlanExecInfo, callback func(context.Context, *sqltypes.Result) error) error {
	r.portal++
	return callback(ctx, &sqltypes.Result{CommandTag: "REGULAR"})
}

func (r *regularPrimitive) GetTableGroup() string { return "default" }
func (r *regularPrimitive) GetQuery() string      { return "regular" }
func (r *regularPrimitive) String() string        { return "Regular" }

func (st *shardedTest) drop(regular Primitive, ifExists, cascade bool, tables ...TableName) *DropShardedTable {
	return NewDropShardedTable(st.catalog, "DROP TABLE ...", tables, ifExists, cascade, regular)
}

func TestDropShardedTable_OutsideATransaction(t *testing.T) {
	st := newShardedTest(t)
	regular := &regularPrimitive{}
	require.NoError(t, st.run(st.drop(regular, false, false, TableName{Schema: "public", Name: "orders"})))

	require.Len(t, st.events, 7)
	assert.True(t, strings.HasPrefix(st.events[0], "exec default/0-inf: SELECT pg_catalog.current_setting('transaction_read_only')"), st.events[0])
	assert.Equal(t, []string{
		"unregister public.orders",
		"exec commerce/0-80: DROP TABLE public.orders",
		"exec commerce/80-inf: DROP TABLE public.orders",
		"catalog PREPARE", "shards COMMIT", "catalog COMMIT",
	}, st.events[1:])
	req := st.catalog.unregisterReqs[0]
	assert.Equal(t, "commerce", req.GetTablegroup())
	assert.Equal(t, []string{"0-80", "80-inf"}, req.GetShards())
	assert.Equal(t, []string{"DROP TABLE"}, st.tags())
	assert.Zero(t, regular.ran)
	assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
	assert.Empty(t, st.state.PendingShardedTables())
}

func TestDropShardedTable_ResolvesNamesThroughTheSearchPath(t *testing.T) {
	// searchPath answers the name lookup with a search path and the
	// relations that exist on the catalog shard.
	searchPath := func(path, relations string) func(string, string, string) (*sqltypes.Result, error) {
		return func(tableGroup, shard, sql string) (*sqltypes.Result, error) {
			if strings.Contains(sql, "current_schemas") {
				var found any
				if relations != "" {
					found = relations
				}
				return textRow("off", "public", path, found), nil
			}
			return defaultShardedResponse(tableGroup, shard, sql)
		}
	}

	t.Run("the first schema with the name wins: a sharded table", func(t *testing.T) {
		st := newShardedTest(t)
		st.exec.respond = searchPath(`["pg_catalog","crm","public"]`, "")
		regular := &regularPrimitive{}
		require.NoError(t, st.run(st.drop(regular, true, true, TableName{Name: "orders"})))
		assert.Contains(t, st.events[0], "ARRAY['orders']::pg_catalog.name[]")
		assert.Contains(t, st.events, "unregister crm.orders")
		assert.Contains(t, st.events, "exec customer/0-inf: DROP TABLE IF EXISTS crm.orders CASCADE")
		assert.Zero(t, regular.ran)
	})

	t.Run("the first schema with the name wins: another relation", func(t *testing.T) {
		st := newShardedTest(t)
		st.exec.respond = searchPath(`["pg_catalog","staging","public"]`, `[["staging","orders"]]`)
		regular := &regularPrimitive{}
		require.NoError(t, st.run(st.drop(regular, false, false, TableName{Name: "orders"})))
		assert.Equal(t, 1, regular.ran, "staging.orders shadows the sharded public.orders")
		assert.Equal(t, []string{"REGULAR"}, st.tags())
		assert.Empty(t, st.catalog.unregisterReqs)
	})

	t.Run("a name found nowhere is left to PostgreSQL", func(t *testing.T) {
		st := newShardedTest(t)
		st.exec.respond = searchPath(`["pg_catalog","staging"]`, "")
		regular := &regularPrimitive{}
		require.NoError(t, st.run(st.drop(regular, false, false, TableName{Name: "orders"})))
		assert.Equal(t, 1, regular.ran)
	})

	t.Run("a portal runs the regular statement as a portal", func(t *testing.T) {
		st := newShardedTest(t)
		st.exec.respond = searchPath(`["pg_catalog","staging"]`, "")
		regular := &regularPrimitive{}
		p := st.drop(regular, false, false, TableName{Name: "orders"})
		require.NoError(t, p.PortalStreamExecute(t.Context(), st.exec, st.conn, st.state, nil, 0, false, PlanExecInfo{}, discardResults))
		assert.Equal(t, 1, regular.portal)
		assert.Zero(t, regular.ran)
	})
}

func TestDropShardedTable_Refusals(t *testing.T) {
	t.Run("a sharded table and another table", func(t *testing.T) {
		st := newShardedTest(t)
		err := st.run(st.drop(&regularPrimitive{}, false, false, TableName{Schema: "public", Name: "orders"}, TableName{Schema: "public", Name: "notes"}))
		d := requireSQLState(t, err, mterrors.PgSSFeatureNotSupported)
		assert.Equal(t, `DROP TABLE cannot drop a sharded table and another table in one statement: "public.orders" is sharded and "public.notes" is not`, d.Message)
		assert.Empty(t, st.catalog.unregisterReqs)
	})

	t.Run("sharded tables of two tablegroups", func(t *testing.T) {
		st := newShardedTest(t)
		err := st.run(st.drop(&regularPrimitive{}, false, false, TableName{Schema: "public", Name: "orders"}, TableName{Schema: "public", Name: "users"}))
		d := requireSQLState(t, err, mterrors.PgSSFeatureNotSupported)
		assert.Contains(t, d.Message, "sharded tables of two tablegroups")
		assert.Empty(t, st.catalog.unregisterReqs)
	})

	t.Run("a read-only transaction", func(t *testing.T) {
		st := newShardedTest(t)
		st.exec.respond = func(string, string, string) (*sqltypes.Result, error) {
			return textRow("on", "public", `["pg_catalog","public"]`, nil), nil
		}
		d := requireSQLState(t, st.run(st.drop(&regularPrimitive{}, false, false, TableName{Schema: "public", Name: "orders"})), mterrors.PgSSReadOnlyTransaction)
		assert.Equal(t, "cannot execute DROP TABLE in a read-only transaction", d.Message)
		assert.Empty(t, st.catalog.unregisterReqs)
	})

	t.Run("after a savepoint", func(t *testing.T) {
		st := newShardedTest(t)
		st.begin()
		st.state.PushSavepoint("s1")
		d := requireSQLState(t, st.run(st.drop(&regularPrimitive{}, false, false, TableName{Schema: "public", Name: "orders"})), mterrors.PgSSFeatureNotSupported)
		assert.Equal(t, "DROP TABLE of a sharded table is not supported in a transaction with a savepoint", d.Message)
		assert.Empty(t, st.catalog.unregisterReqs)
	})

	t.Run("the catalog refuses", func(t *testing.T) {
		st := newShardedTest(t)
		st.catalog.unregisterErr = status.Error(codes.Aborted, "the sharding catalog changed")
		_ = requireSQLState(t, st.run(st.drop(&regularPrimitive{}, false, false, TableName{Schema: "public", Name: "orders"})), mterrors.PgSSCannotConnectNow)
		assert.Equal(t, "unregister public.orders", st.events[len(st.events)-1],
			"no shard was reached, and the refusal ended the catalog transaction: nothing to undo")
		assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
		assert.Empty(t, st.state.ShardStates)
	})
}

func TestDropShardedTable_SeesItsTransactionsOwnTables(t *testing.T) {
	st := newShardedTest(t)
	st.begin()
	require.NoError(t, st.run(st.create(strings.Replace(createOrdersSQL, "orders", "items", 1))))

	// items is in no snapshot yet: the session's own record of it is what
	// makes the drop a sharded one.
	regular := &regularPrimitive{}
	require.NoError(t, st.run(st.drop(regular, false, false, TableName{Name: "items"})))
	assert.Contains(t, st.events, "unregister public.items")
	assert.Equal(t, testCatalogTx, st.catalog.unregisterReqs[0].GetCatalogTransactionId())
	assert.Zero(t, regular.ran)
	assert.Equal(t, []handler.PendingShardedTable{{Schema: "public", Name: "items", Dropped: true}}, st.state.PendingShardedTables())

	// Dropped in this transaction, it is no longer a sharded table to it.
	require.NoError(t, st.run(st.drop(regular, true, false, TableName{Name: "items"})))
	assert.Equal(t, 1, regular.ran)

	// The same goes for a table of the snapshot.
	require.NoError(t, st.run(st.drop(regular, false, false, TableName{Schema: "public", Name: "orders"})))
	require.NoError(t, st.run(st.drop(regular, true, false, TableName{Schema: "public", Name: "orders"})))
	assert.Equal(t, 2, regular.ran)
}

func TestShardedTableGuard(t *testing.T) {
	guard := func(st *shardedTest, inner Primitive, creates, references []TableName) *ShardedTableGuard {
		return NewShardedTableGuard(st.catalog, "ALTER TABLE", creates, references, false, inner)
	}

	t.Run("a reference that resolves to a sharded table", func(t *testing.T) {
		st := newShardedTest(t)
		inner := &regularPrimitive{}
		err := st.run(guard(st, inner, nil, []TableName{{Name: "orders"}}))
		d := requireSQLState(t, err, mterrors.PgSSFeatureNotSupported)
		assert.Equal(t, `ALTER TABLE is not supported on sharded table "public.orders" yet`, d.Message)
		assert.Zero(t, inner.ran)
	})

	t.Run("a reference that resolves to another table", func(t *testing.T) {
		st := newShardedTest(t)
		st.exec.respond = func(string, string, string) (*sqltypes.Result, error) {
			return textRow("off", "staging", `["pg_catalog","staging","public"]`, `[["staging","orders"]]`), nil
		}
		inner := &regularPrimitive{}
		require.NoError(t, st.run(guard(st, inner, nil, []TableName{{Name: "orders"}})))
		assert.Equal(t, 1, inner.ran)
	})

	t.Run("creating a relation where a sharded table is", func(t *testing.T) {
		st := newShardedTest(t)
		inner := &regularPrimitive{}
		d := requireSQLState(t, st.run(guard(st, inner, []TableName{{Name: "orders"}}, nil)), mterrors.PgSSDuplicateTable)
		assert.Equal(t, `relation "orders" already exists`, d.Message)
		assert.Zero(t, inner.ran)
	})

	t.Run("creating a relation in another schema", func(t *testing.T) {
		st := newShardedTest(t)
		st.exec.respond = func(string, string, string) (*sqltypes.Result, error) {
			return textRow("off", "staging", `["pg_catalog","staging","public"]`, nil), nil
		}
		inner := &regularPrimitive{}
		require.NoError(t, st.run(guard(st, inner, []TableName{{Name: "orders"}}, nil)))
		assert.Equal(t, 1, inner.ran)
	})

	t.Run("IF NOT EXISTS skips the statement", func(t *testing.T) {
		for _, name := range []TableName{{Name: "orders"}, {Schema: "public", Name: "orders"}} {
			st := newShardedTest(t)
			inner := &regularPrimitive{}
			// The name it creates is looked at first: what else the statement
			// names does not matter once it is skipped.
			g := NewShardedTableGuard(st.catalog, "CREATE TABLE", []TableName{name}, []TableName{{Name: "users"}}, true, inner)
			require.NoError(t, st.run(g))
			assert.Zero(t, inner.ran)
			assert.Equal(t, []string{"CREATE TABLE"}, st.tags())
			assert.Equal(t, []string{`relation "orders" already exists, skipping`}, st.notices())

			st = newShardedTest(t)
			require.NoError(t, g.PortalStreamExecute(t.Context(), st.exec, st.conn, st.state, nil, 0, false, PlanExecInfo{}, discardResults))
			assert.Zero(t, inner.portal)
		}
	})

	t.Run("IF NOT EXISTS runs a statement whose name is free", func(t *testing.T) {
		st := newShardedTest(t)
		inner := &regularPrimitive{}
		g := NewShardedTableGuard(st.catalog, "CREATE TABLE", []TableName{{Schema: "staging", Name: "orders"}}, nil, true, inner)
		require.NoError(t, st.run(g))
		assert.Equal(t, 1, inner.ran)
	})

	t.Run("a name with its schema is looked up as written", func(t *testing.T) {
		st := newShardedTest(t)
		inner := &regularPrimitive{}
		d := requireSQLState(t, st.run(guard(st, inner, []TableName{{Schema: "crm", Name: "orders"}}, nil)), mterrors.PgSSDuplicateTable)
		assert.Equal(t, `relation "orders" already exists`, d.Message)
	})

	t.Run("a portal runs the statement as a portal", func(t *testing.T) {
		st := newShardedTest(t)
		inner := &regularPrimitive{}
		g := guard(st, inner, nil, []TableName{{Name: "notes"}})
		require.NoError(t, g.PortalStreamExecute(t.Context(), st.exec, st.conn, st.state, nil, 0, false, PlanExecInfo{}, discardResults))
		assert.Equal(t, 1, inner.portal)
	})

	t.Run("no sharded table left: no lookup", func(t *testing.T) {
		st := newShardedTest(t)
		st.catalog.snapshot = nil
		inner := &regularPrimitive{}
		require.NoError(t, st.run(guard(st, inner, nil, []TableName{{Name: "orders"}})))
		assert.Empty(t, st.events)
		assert.Equal(t, 1, inner.ran)
	})
}

func TestSessionShardedTables(t *testing.T) {
	catalog := &fakeShardedCatalog{snapshot: shardedTestSnapshot(t)}
	state := handler.NewMultigatewayConnectionState()

	assert.True(t, SessionShardedTables(nil, "db", nil).None())
	assert.True(t, SessionShardedTables(&fakeShardedCatalog{}, "db", state).None())

	tables := SessionShardedTables(catalog, "db", state)
	assert.False(t, tables.None())
	placement, ok := tables.Lookup("public", "orders")
	require.True(t, ok)
	assert.Equal(t, ShardedTablePlacement{TableGroup: "commerce", Shards: []string{"0-80", "80-inf"}}, placement)
	_, ok = tables.Lookup("public", "missing")
	assert.False(t, ok)
	assert.True(t, tables.Named("orders"))
	assert.False(t, tables.Named("missing"))
	name, ok := tables.InSchema("crm")
	assert.True(t, ok)
	assert.Equal(t, "orders", name)
	_, ok = tables.InSchema("staging")
	assert.False(t, ok)

	// What the open transaction did comes first.
	state.RecordShardedTableDropped("crm", "orders")
	state.RecordShardedTableCreated("staging", "events", "commerce", []string{"0-80", "80-inf"})
	tables = SessionShardedTables(catalog, "db", state)
	_, ok = tables.Lookup("crm", "orders")
	assert.False(t, ok, "dropped in the transaction")
	_, ok = tables.InSchema("crm")
	assert.False(t, ok)
	placement, ok = tables.Lookup("staging", "events")
	require.True(t, ok, "created in the transaction")
	assert.Equal(t, "commerce", placement.TableGroup)
	assert.True(t, tables.Named("events"))
	name, ok = tables.InSchema("staging")
	assert.True(t, ok)
	assert.Equal(t, "events", name)

	// The transaction's own tables are enough for the checks to run.
	assert.False(t, SessionShardedTables(&fakeShardedCatalog{}, "db", state).None())
}

func TestTransaction_CommitWithACatalogTransaction(t *testing.T) {
	inTransaction := func(t *testing.T) *shardedTest {
		st := newShardedTest(t)
		st.begin()
		require.NoError(t, st.run(st.create(createOrdersSQL)))
		return st
	}

	t.Run("the catalog cannot commit: everything is rolled back", func(t *testing.T) {
		st := inTransaction(t)
		st.catalog.concludeErrs = map[multipoolermanagerdatapb.CatalogTransactionAction]error{
			actionPrepare: status.Error(codes.Unavailable, "the catalog primary changed while the catalog transaction was open"),
		}
		d := requireSQLState(t, st.control(ast.TRANS_STMT_COMMIT, "COMMIT"), mterrors.PgSSCannotConnectNow)
		assert.Equal(t, "the catalog primary changed while the catalog transaction was open", d.Message)
		assert.Equal(t, []string{"catalog PREPARE", "catalog ROLLBACK", "shards ROLLBACK"}, st.events)
		assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus(), "a COMMIT that fails ends its transaction")
		assert.Empty(t, st.state.CatalogTransactionID())
		assert.Empty(t, st.tags())
	})

	t.Run("the shards fail to commit: the catalog is rolled back", func(t *testing.T) {
		st := inTransaction(t)
		st.exec.concludeErr = mterrors.NewPgError("ERROR", "23505", "duplicate key value violates unique constraint", "")
		d := requireSQLState(t, st.control(ast.TRANS_STMT_COMMIT, "COMMIT"), "23505")
		assert.Contains(t, d.Hint, "run CREATE TABLE IF NOT EXISTS again for each sharded table the transaction created, and DROP TABLE IF EXISTS for each one it dropped")
		assert.Equal(t, []string{"catalog PREPARE", "shards COMMIT", "catalog ROLLBACK"}, st.events)
		assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
		assert.Empty(t, st.state.CatalogTransactionID())
	})

	t.Run("the catalog fails to commit after the shards did", func(t *testing.T) {
		st := inTransaction(t)
		st.catalog.concludeErrs = map[multipoolermanagerdatapb.CatalogTransactionAction]error{
			actionCommit: status.Error(codes.Unavailable, "connection lost"),
		}
		d := requireSQLState(t, st.control(ast.TRANS_STMT_COMMIT, "COMMIT"), mterrors.PgSSInternalError)
		assert.Equal(t, "the transaction committed on the shards, but its sharded table changes may not be recorded in the sharding catalog: connection lost", d.Message)
		assert.Contains(t, d.Hint, "IF NOT EXISTS")
		assert.Equal(t, []string{"catalog PREPARE", "shards COMMIT", "catalog COMMIT"}, st.events)
		assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus(), "the transaction is over on the shards")
		assert.Empty(t, st.state.CatalogTransactionID())
		assert.Empty(t, st.catalog.waits)
	})

	t.Run("a failed transaction rolls the catalog back", func(t *testing.T) {
		st := inTransaction(t)
		st.conn.SetTxnStatus(protocol.TxnStatusFailed)
		require.NoError(t, st.control(ast.TRANS_STMT_COMMIT, "COMMIT"))
		assert.Equal(t, []string{"catalog ROLLBACK", "shards ROLLBACK"}, st.events)
		assert.Equal(t, []string{"ROLLBACK"}, st.tags())
		assert.Empty(t, st.state.CatalogTransactionID())
	})

	t.Run("no transaction left on any shard", func(t *testing.T) {
		st := inTransaction(t)
		st.state.ClearAllReservedConnections()
		d := requireSQLState(t, st.control(ast.TRANS_STMT_COMMIT, "COMMIT"), mterrors.PgSSInternalError)
		assert.Contains(t, d.Message, "no longer open on any shard")
		assert.Equal(t, []string{"catalog ROLLBACK"}, st.events)
		assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
	})

	t.Run("a primitive without the catalog fails closed", func(t *testing.T) {
		st := inTransaction(t)
		commit := NewTransactionPrimitive(ast.TRANS_STMT_COMMIT, "", false, "COMMIT", "default", nil)
		_ = requireSQLState(t, st.run(commit), mterrors.PgSSInternalError)
		assert.Equal(t, []string{"shards ROLLBACK"}, st.events)
		assert.Empty(t, st.state.CatalogTransactionID())
	})

	t.Run("COMMIT AND CHAIN starts the next transaction without one", func(t *testing.T) {
		st := inTransaction(t)
		chain := NewTransactionPrimitive(ast.TRANS_STMT_COMMIT, "", true, "COMMIT AND CHAIN", "default", nil).WithShardedTableCatalog(st.catalog)
		require.NoError(t, st.run(chain))
		assert.Equal(t, []string{"catalog PREPARE", "shards COMMIT", "catalog COMMIT"}, st.events)
		assert.Equal(t, protocol.TxnStatusInBlock, st.conn.TxnStatus())
		assert.Empty(t, st.state.CatalogTransactionID())
		assert.Empty(t, st.state.PendingShardedTables())
	})
}

func TestTransaction_StatementsRefusedWithACatalogTransaction(t *testing.T) {
	st := newShardedTest(t)
	st.begin()
	require.NoError(t, st.run(st.create(createOrdersSQL)))

	savepoint := NewTransactionPrimitive(ast.TRANS_STMT_SAVEPOINT, "s1", false, "SAVEPOINT s1", "default", nil).WithShardedTableCatalog(st.catalog)
	err := st.run(savepoint)
	d := requireSQLState(t, err, mterrors.PgSSFeatureNotSupported)
	assert.Equal(t, "SAVEPOINT is not supported in a transaction that created or dropped a sharded table", d.Message)
	assert.Empty(t, st.events, "the savepoint reaches no shard")
	assert.False(t, st.state.HasActiveSavepoint())

	prepare := NewTransactionPrimitive(ast.TRANS_STMT_PREPARE, "", false, "PREPARE TRANSACTION 'x'", "default", nil).WithShardedTableCatalog(st.catalog)
	d = requireSQLState(t, st.run(prepare), mterrors.PgSSFeatureNotSupported)
	assert.Equal(t, "PREPARE TRANSACTION is not supported in a transaction that created or dropped a sharded table", d.Message)
	assert.Empty(t, st.events)
	assert.Equal(t, protocol.TxnStatusInBlock, st.conn.TxnStatus())
	assert.Equal(t, testCatalogTx, st.state.CatalogTransactionID(), "the transaction is still open")
}

// A catalog transaction left behind by a transaction that ended some other
// way is rolled back before the next transaction begins: its writes must not
// be committed with that one.
func TestTransaction_BeginRollsBackAStaleCatalogTransaction(t *testing.T) {
	st := newShardedTest(t)
	st.state.SetCatalogTransactionID(testCatalogTx)
	st.state.RecordShardedTableCreated("public", "orders", "commerce", []string{"0-80"})

	st.begin()
	assert.Equal(t, []string{"catalog ROLLBACK"}, st.events)
	assert.Empty(t, st.state.CatalogTransactionID())
	assert.Empty(t, st.state.PendingShardedTables())

	// A BEGIN inside a transaction block leaves the open one alone.
	require.NoError(t, st.run(st.create(createOrdersSQL)))
	st.begin()
	assert.Empty(t, st.events)
	assert.Equal(t, testCatalogTx, st.state.CatalogTransactionID())
}

func TestRollbackCatalogTransaction_OnDisconnect(t *testing.T) {
	st := newShardedTest(t)
	st.begin()
	require.NoError(t, st.run(st.create(createOrdersSQL)))
	st.events = nil

	// The session's context is gone by the time its connections are released.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	RollbackCatalogTransaction(ctx, st.catalog, st.conn, st.state)
	assert.Equal(t, []string{"catalog ROLLBACK"}, st.events)
	assert.Empty(t, st.state.CatalogTransactionID())

	// Nothing to do without one, or without a catalog.
	RollbackCatalogTransaction(ctx, st.catalog, st.conn, st.state)
	RollbackCatalogTransaction(ctx, nil, st.conn, st.state)
	assert.Equal(t, []string{"catalog ROLLBACK"}, st.events)
}

func TestRunShardedDDL_RollsBackWhenTheStatementWasCancelled(t *testing.T) {
	st := newShardedTest(t)
	ctx, cancel := context.WithCancel(t.Context())
	failure := errors.New("canceling statement due to user request")
	err := runShardedDDL(ctx, st.catalog, st.exec, st.conn, st.state, func() error {
		st.state.SetCatalogTransactionID(testCatalogTx)
		cancel()
		return failure
	})
	require.ErrorIs(t, err, failure)
	assert.Equal(t, []string{"catalog ROLLBACK"}, st.events, "no shard was reached, so only the catalog has something to undo")
	assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
}

// A fence refusal of the statement's first call, before the transaction has
// reached any backend, is retried by the executor (runFenced). The retry must
// find the transaction as the refused attempt found it.
func TestRunShardedDDL_AFenceRefusalBeforeAnythingRanDoesNotFailTheTransaction(t *testing.T) {
	st := newShardedTest(t)
	st.begin()
	fenced := true
	st.exec.respond = func(tableGroup, shard, sql string) (*sqltypes.Result, error) {
		if fenced {
			return nil, mterrors.MTF02.New()
		}
		return defaultShardedResponse(tableGroup, shard, sql)
	}
	err := st.run(st.create(createOrdersSQL))
	require.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "%v", err)
	assert.Equal(t, protocol.TxnStatusInBlock, st.conn.TxnStatus(), "nothing ran: the executor runs the statement again")
	assert.Empty(t, st.state.CatalogTransactionID())

	// The retry, once the fence has lifted.
	fenced = false
	require.NoError(t, st.run(st.create(createOrdersSQL)))
	assert.Equal(t, protocol.TxnStatusInBlock, st.conn.TxnStatus())
	assert.Equal(t, []string{"CREATE TABLE"}, st.tags())
	assert.Equal(t, testCatalogTx, st.state.CatalogTransactionID())

	// Refused once the transaction is on a backend, the statement is not
	// retried, so the transaction fails like on any other error.
	fenced = true
	err = st.run(st.create(strings.Replace(createOrdersSQL, "orders", "items", 1)))
	require.True(t, mterrors.IsErrorCode(err, mterrors.MTF02.ID), "%v", err)
	assert.Equal(t, protocol.TxnStatusFailed, st.conn.TxnStatus())
	assert.Empty(t, st.state.CatalogTransactionID())
}

// A COMMIT stopped by the statement's context ending (a timeout, a cancel)
// still rolls the shards back: their transactions must not stay open under
// connections the gateway has let go of.
func TestTransaction_CommitStoppedByItsContextStillRollsBackTheShards(t *testing.T) {
	st := newShardedTest(t)
	st.begin()
	require.NoError(t, st.run(st.create(createOrdersSQL)))
	st.catalog.concludeErrs = map[multipoolermanagerdatapb.CatalogTransactionAction]error{
		actionPrepare: status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	st.events = nil
	commit := NewTransactionPrimitive(ast.TRANS_STMT_COMMIT, "", false, "COMMIT", "default", nil).WithShardedTableCatalog(st.catalog)
	require.Error(t, commit.StreamExecute(ctx, st.exec, st.conn, st.state, nil, PlanExecInfo{}, discardResults))
	assert.Equal(t, []string{"catalog PREPARE", "catalog ROLLBACK", "shards ROLLBACK"}, st.events)
	assert.Equal(t, protocol.TxnStatusIdle, st.conn.TxnStatus())
	assert.False(t, st.state.HasReservedConnection())
}
