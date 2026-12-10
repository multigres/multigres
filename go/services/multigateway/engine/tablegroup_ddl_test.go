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
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

const testTableGroupOpID = "6b9c6d1e-9c4e-4f2d-8c0a-1d2e3f4a5b6c"

// fakeTableGroupAdmin scripts the catalog primary. GetOperation answers from
// ops in order and repeats the last answer.
type fakeTableGroupAdmin struct {
	mu         sync.Mutex
	createReq  *multipoolermanagerdatapb.CreateTableGroupRequest
	createRes  *multipoolermanagerdatapb.CreateTableGroupResponse
	createErr  error
	foreignReq *multipoolermanagerdatapb.CreateForeignTableGroupRequest
	dropRes    []*multipoolermanagerdatapb.DropTableGroupResponse
	dropReqs   []*multipoolermanagerdatapb.DropTableGroupRequest
	dropErr    error
	dropErrs   []error // per call, nil meaning success; dropErr applies to every call
	dropCalls  int
	// foreignDrops counts the calls that came through DropForeignTableGroup;
	// they are recorded in dropReqs too.
	foreignDrops int
	ops          []fakeOpAnswer
	getCalls     int
	databases    []string
	alterReq     *multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest
	alterRes     *multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse
	alterErr     error
}

type fakeOpAnswer struct {
	op  *multipoolermanagerdatapb.Operation
	err error
}

func (f *fakeTableGroupAdmin) CreateTableGroup(_ context.Context, database string, req *multipoolermanagerdatapb.CreateTableGroupRequest) (*multipoolermanagerdatapb.CreateTableGroupResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.databases = append(f.databases, database)
	f.createReq = req
	return f.createRes, f.createErr
}

func (f *fakeTableGroupAdmin) CreateForeignTableGroup(_ context.Context, database string, req *multipoolermanagerdatapb.CreateForeignTableGroupRequest) (*multipoolermanagerdatapb.CreateForeignTableGroupResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.databases = append(f.databases, database)
	f.foreignReq = req
	if f.createErr != nil {
		return nil, f.createErr
	}
	return &multipoolermanagerdatapb.CreateForeignTableGroupResponse{
		OperationId: f.createRes.GetOperationId(), TablegroupId: f.createRes.GetTablegroupId(), AlreadyExists: f.createRes.GetAlreadyExists(),
	}, nil
}

func (f *fakeTableGroupAdmin) DropTableGroup(_ context.Context, database string, req *multipoolermanagerdatapb.DropTableGroupRequest) (*multipoolermanagerdatapb.DropTableGroupResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.databases = append(f.databases, database)
	f.dropReqs = append(f.dropReqs, req)
	if f.dropErr != nil {
		return nil, f.dropErr
	}
	if f.dropCalls < len(f.dropErrs) && f.dropErrs[f.dropCalls] != nil {
		f.dropCalls++
		return nil, f.dropErrs[f.dropCalls-1]
	}
	res := f.dropRes[min(f.dropCalls, len(f.dropRes)-1)]
	f.dropCalls++
	return res, nil
}

func (f *fakeTableGroupAdmin) DropForeignTableGroup(ctx context.Context, database string, req *multipoolermanagerdatapb.DropForeignTableGroupRequest) (*multipoolermanagerdatapb.DropForeignTableGroupResponse, error) {
	f.mu.Lock()
	f.foreignDrops++
	f.mu.Unlock()
	resp, err := f.DropTableGroup(ctx, database, &multipoolermanagerdatapb.DropTableGroupRequest{
		Name: req.GetName(), IfExists: req.GetIfExists(), TablegroupId: req.GetTablegroupId(),
	})
	if err != nil {
		return nil, err
	}
	return &multipoolermanagerdatapb.DropForeignTableGroupResponse{
		OperationId: resp.GetOperationId(), TablegroupId: resp.GetTablegroupId(),
		NotFound: resp.GetNotFound(), CancelledCreation: resp.GetCancelledCreation(),
	}, nil
}

func (f *fakeTableGroupAdmin) AlterForeignTableGroupTables(_ context.Context, database string, req *multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest) (*multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.databases = append(f.databases, database)
	f.alterReq = req
	return f.alterRes, f.alterErr
}

func (f *fakeTableGroupAdmin) GetOperation(_ context.Context, database, _ string) (*multipoolermanagerdatapb.Operation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.databases = append(f.databases, database)
	a := f.ops[min(f.getCalls, len(f.ops)-1)]
	f.getCalls++
	return a.op, a.err
}

func opIn(state multipoolermanagerdatapb.OperationState, lastError string) fakeOpAnswer {
	return fakeOpAnswer{op: &multipoolermanagerdatapb.Operation{OperationId: testTableGroupOpID, State: state, LastError: lastError}}
}

// privilegeExec answers the privilege query for a read-write session with
// allowed and records every routed query.
func privilegeExec(allowed string) *capturingExec {
	return sessionExec("off", allowed)
}

// sessionExec answers the privilege query with transaction_read_only and
// allowed.
func sessionExec(readOnly, allowed string) *capturingExec {
	return &capturingExec{mockIExecute: mockIExecute{streamExecuteResult: &sqltypes.Result{
		Rows: []*sqltypes.Row{{Values: []sqltypes.Value{sqltypes.Value(readOnly), sqltypes.Value(allowed)}}},
	}}}
}

// runTableGroupDDL executes prim on an idle connection to testdb and returns
// the results it streamed.
func runTableGroupDDL(t *testing.T, ctx context.Context, prim *TableGroupDDL, exec IExecute) ([]*sqltypes.Result, error) {
	t.Helper()
	prim.pollInterval = time.Millisecond
	conn := server.NewTestConn(&bytes.Buffer{}, server.WithTestDatabase("testdb"), server.WithTestUser("alice")).Conn
	var results []*sqltypes.Result
	err := prim.StreamExecute(ctx, exec, conn, handler.NewMultigatewayConnectionState(), nil, PlanExecInfo{},
		func(_ context.Context, r *sqltypes.Result) error {
			results = append(results, r)
			return nil
		})
	return results, err
}

func requirePgError(t *testing.T, err error, code string) *mterrors.PgDiagnostic {
	t.Helper()
	require.Error(t, err)
	var d *mterrors.PgDiagnostic
	require.True(t, errors.As(err, &d), "want a PgDiagnostic, got %T: %v", err, err)
	assert.Equal(t, code, d.Code, d.Message)
	return d
}

func newTestCreate(admin TableGroupAdmin, ifNotExists bool) *TableGroupDDL {
	return NewCreateTableGroup(admin, "CREATE TABLEGROUP commerce", "commerce", []string{"0-80", "80-inf"}, ifNotExists)
}

func newTestDrop(admin TableGroupAdmin, ifExists bool) *TableGroupDDL {
	return NewDropTableGroup(admin, "DROP TABLEGROUP commerce", "commerce", false, ifExists)
}

func TestTableGroupDDL_CreateWaitsForCompletion(t *testing.T) {
	admin := &fakeTableGroupAdmin{
		createRes: &multipoolermanagerdatapb.CreateTableGroupResponse{OperationId: testTableGroupOpID, TablegroupId: 7},
		ops:       []fakeOpAnswer{opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_CREATING, ""), opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_CREATING, ""), opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE, "")},
	}
	exec := privilegeExec("t")
	results, err := runTableGroupDDL(t, t.Context(), newTestCreate(admin, false), exec)
	require.NoError(t, err)

	assert.Equal(t, []string{tableGroupPrivilegeSQL}, exec.sqls, "the privilege check runs on the caller's session")
	assert.Equal(t, "commerce", admin.createReq.Name)
	assert.Equal(t, []string{"0-80", "80-inf"}, admin.createReq.Shards)
	assert.Equal(t, 3, admin.getCalls, "polls until done")
	for _, db := range admin.databases {
		assert.Equal(t, "testdb", db, "every call targets the client's database")
	}

	require.Len(t, results, 2)
	require.Len(t, results[0].Notices, 1, "the operation id is announced before the wait")
	notice := results[0].Notices[0]
	assert.Contains(t, notice.Message, `creating tablegroup "commerce" as operation `+testTableGroupOpID)
	assert.Contains(t, notice.Detail, "continues if this statement is cancelled")
	assert.Contains(t, notice.Hint, "SELECT multigres.cancel_operation('"+testTableGroupOpID+"')")
	assert.Equal(t, "CREATE TABLEGROUP", results[1].CommandTag)
}

// CREATE FOREIGN TABLEGROUP calls CreateForeignTableGroup with the connection
// and the caller's role, and waits for the creation like any other.
func TestTableGroupDDL_CreateForeign(t *testing.T) {
	admin := &fakeTableGroupAdmin{
		createRes: &multipoolermanagerdatapb.CreateTableGroupResponse{OperationId: testTableGroupOpID, TablegroupId: 7},
		ops:       []fakeOpAnswer{opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_CREATING, ""), opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE, "")},
	}
	prim := NewCreateForeignTableGroup(admin, "CREATE FOREIGN TABLEGROUP srctg CONNECTION ext", "srctg", "ext", true)
	results, err := runTableGroupDDL(t, t.Context(), prim, privilegeExec("t"))
	require.NoError(t, err)

	require.NotNil(t, admin.foreignReq)
	assert.Nil(t, admin.createReq, "not created as a managed tablegroup")
	assert.Equal(t, "srctg", admin.foreignReq.Name)
	assert.Equal(t, "ext", admin.foreignReq.Connection)
	assert.True(t, admin.foreignReq.IfNotExists)
	assert.Equal(t, "alice", admin.foreignReq.CallerRole, "the connection is checked against the caller's role")
	assert.Equal(t, 2, admin.getCalls, "polls until done")
	require.Len(t, results, 2)
	assert.Equal(t, "CREATE FOREIGN TABLEGROUP", results[1].CommandTag)
}

// CREATE FOREIGN TABLEGROUP IF NOT EXISTS finding the tablegroup active is a
// notice, under its own command tag.
func TestTableGroupDDL_CreateForeignAlreadyExists(t *testing.T) {
	admin := &fakeTableGroupAdmin{createRes: &multipoolermanagerdatapb.CreateTableGroupResponse{TablegroupId: 7, AlreadyExists: true}}
	prim := NewCreateForeignTableGroup(admin, "CREATE FOREIGN TABLEGROUP IF NOT EXISTS srctg CONNECTION ext", "srctg", "ext", true)
	results, err := runTableGroupDDL(t, t.Context(), prim, privilegeExec("t"))
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, "CREATE FOREIGN TABLEGROUP", results[0].CommandTag)
	require.Len(t, results[0].Notices, 1)
	assert.Equal(t, mterrors.PgSSDuplicateObject, results[0].Notices[0].Code)
}

// DROP FOREIGN TABLEGROUP asks for a foreign tablegroup, on the first drop and
// on the one that follows a cancelled creation.
func TestTableGroupDDL_DropForeign(t *testing.T) {
	admin := &fakeTableGroupAdmin{
		dropRes: []*multipoolermanagerdatapb.DropTableGroupResponse{{OperationId: testTableGroupOpID, TablegroupId: 7}},
		ops:     []fakeOpAnswer{opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE, "")},
	}
	prim := NewDropTableGroup(admin, "DROP FOREIGN TABLEGROUP srctg", "srctg", true, false)
	results, err := runTableGroupDDL(t, t.Context(), prim, privilegeExec("t"))
	require.NoError(t, err)
	require.Len(t, admin.dropReqs, 1)
	assert.Equal(t, 1, admin.foreignDrops, "DROP FOREIGN TABLEGROUP calls DropForeignTableGroup")
	assert.Equal(t, "DROP FOREIGN TABLEGROUP", results[len(results)-1].CommandTag)
}

// A drop of the wrong kind of tablegroup reaches the client as the pooler's
// diagnostic, with its SQLSTATE and hint, not as a generic code mapping.
func TestTableGroupDDL_DropWrongKindKeepsDiagnostic(t *testing.T) {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSWrongObjectType, `tablegroup "srctg" is a foreign tablegroup`, "")
	diag.Hint = "Use DROP FOREIGN TABLEGROUP to remove a foreign tablegroup."
	admin := &fakeTableGroupAdmin{dropErr: mterrors.ToGRPC(mterrors.WithCode(diag, mtrpcpb.Code_INVALID_ARGUMENT))}
	_, err := runTableGroupDDL(t, t.Context(), NewDropTableGroup(admin, "DROP TABLEGROUP srctg", "srctg", false, false), privilegeExec("t"))
	d := requirePgError(t, err, mterrors.PgSSWrongObjectType)
	assert.Equal(t, diag.Message, d.Message)
	assert.Equal(t, diag.Hint, d.Hint)
}

// The privilege error names the kind of tablegroup.
func TestTableGroupDDL_ForeignPrivilegeError(t *testing.T) {
	admin := &fakeTableGroupAdmin{}
	_, err := runTableGroupDDL(t, t.Context(), NewCreateForeignTableGroup(admin, "CREATE FOREIGN TABLEGROUP srctg CONNECTION ext", "srctg", "ext", false), privilegeExec("f"))
	d := requirePgError(t, err, mterrors.PgSSInsufficientPrivilege)
	assert.Equal(t, "permission denied to create foreign tablegroup", d.Message)
	assert.Equal(t, "Must be superuser to create a foreign tablegroup.", d.Hint)
	assert.Nil(t, admin.foreignReq, "nothing is recorded")
}

func TestTableGroupDDL_CreateIfNotExistsAlreadyActive(t *testing.T) {
	admin := &fakeTableGroupAdmin{createRes: &multipoolermanagerdatapb.CreateTableGroupResponse{TablegroupId: 7, AlreadyExists: true}}
	results, err := runTableGroupDDL(t, t.Context(), newTestCreate(admin, true), privilegeExec("t"))
	require.NoError(t, err)
	assert.True(t, admin.createReq.IfNotExists)
	assert.Zero(t, admin.getCalls, "nothing to wait for")
	require.Len(t, results, 1)
	require.Len(t, results[0].Notices, 1)
	assert.Equal(t, mterrors.PgSSDuplicateObject, results[0].Notices[0].Code)
	assert.Equal(t, `tablegroup "commerce" already exists, skipping`, results[0].Notices[0].Message)
	assert.Equal(t, "CREATE TABLEGROUP", results[0].CommandTag)
}

func TestTableGroupDDL_CreateFailed(t *testing.T) {
	t.Run("cancelled is operator intervention", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{
			createRes: &multipoolermanagerdatapb.CreateTableGroupResponse{OperationId: testTableGroupOpID},
			ops: []fakeOpAnswer{{op: &multipoolermanagerdatapb.Operation{
				OperationId: testTableGroupOpID, State: multipoolermanagerdatapb.OperationState_OPERATION_STATE_FAILED,
				CancelRequested: true, LastError: "cancelled",
			}}},
		}
		_, err := runTableGroupDDL(t, t.Context(), newTestCreate(admin, false), privilegeExec("t"))
		d := requirePgError(t, err, mterrors.PgSSOperatorIntervention)
		assert.Equal(t, `tablegroup "commerce" was not created: cancelled`, d.Message)
	})
	t.Run("a timeout is a system error with the reason", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{
			createRes: &multipoolermanagerdatapb.CreateTableGroupResponse{OperationId: testTableGroupOpID},
			ops:       []fakeOpAnswer{opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_FAILED, "timed out after 1h0m0s waiting for every shard to serve")},
		}
		_, err := runTableGroupDDL(t, t.Context(), newTestCreate(admin, false), privilegeExec("t"))
		d := requirePgError(t, err, mterrors.PgSSSystemError)
		assert.Contains(t, d.Message, "timed out after 1h0m0s")
	})
}

func TestTableGroupDDL_WaitRetriesTransientErrors(t *testing.T) {
	admin := &fakeTableGroupAdmin{
		createRes: &multipoolermanagerdatapb.CreateTableGroupResponse{OperationId: testTableGroupOpID},
		ops: []fakeOpAnswer{
			{err: status.Error(codes.Unavailable, "catalog primary failing over")},
			{err: status.Error(codes.FailedPrecondition, "tablegroup operations are served by the catalog shard")},
			opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE, ""),
		},
	}
	_, err := runTableGroupDDL(t, t.Context(), newTestCreate(admin, false), privilegeExec("t"))
	require.NoError(t, err)
	assert.Equal(t, 3, admin.getCalls)
}

func TestTableGroupDDL_WaitStopsOnDefiniteErrors(t *testing.T) {
	admin := &fakeTableGroupAdmin{
		createRes: &multipoolermanagerdatapb.CreateTableGroupResponse{OperationId: testTableGroupOpID},
		ops:       []fakeOpAnswer{{err: status.Error(codes.NotFound, "operation not found")}},
	}
	_, err := runTableGroupDDL(t, t.Context(), newTestCreate(admin, false), privilegeExec("t"))
	_ = requirePgError(t, err, mterrors.PgSSUndefinedObject)
	assert.Equal(t, 1, admin.getCalls)
}

func TestTableGroupDDL_WaitStopsOnInternalErrors(t *testing.T) {
	for _, answer := range []fakeOpAnswer{
		{err: status.Error(codes.Internal, "catalog row unreadable")},
		{}, // no operation in the response
	} {
		admin := &fakeTableGroupAdmin{
			createRes: &multipoolermanagerdatapb.CreateTableGroupResponse{OperationId: testTableGroupOpID},
			ops:       []fakeOpAnswer{answer},
		}
		_, err := runTableGroupDDL(t, t.Context(), newTestCreate(admin, false), privilegeExec("t"))
		_ = requirePgError(t, err, mterrors.PgSSInternalError)
		assert.Equal(t, 1, admin.getCalls, "a definite error is reported, not polled forever")
	}
}

func TestTableGroupDDL_TimeoutDuringTheRequestIsAStatementTimeout(t *testing.T) {
	admin := &fakeTableGroupAdmin{createErr: status.Error(codes.DeadlineExceeded, "context deadline exceeded")}
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	_, err := runTableGroupDDL(t, ctx, newTestCreate(admin, false), privilegeExec("t"))
	require.ErrorIs(t, err, context.DeadlineExceeded, "the server reports a statement timeout as 57014")
}

func TestTableGroupPrivilegeSQL_QualifiesEveryOperator(t *testing.T) {
	// The check runs with the caller's search_path; a bare = could resolve to
	// an operator the caller defined.
	assert.NotRegexp(t, `[^)]\s=\s`, tableGroupPrivilegeSQL)
	assert.Contains(t, tableGroupPrivilegeSQL, "rolname OPERATOR(pg_catalog.=) current_user")
}

func TestTableGroupDDL_CancelOnlyStopsTheWait(t *testing.T) {
	admin := &fakeTableGroupAdmin{
		createRes: &multipoolermanagerdatapb.CreateTableGroupResponse{OperationId: testTableGroupOpID},
		ops:       []fakeOpAnswer{opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_CREATING, "")},
	}
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(20*time.Millisecond, cancel)
	results, err := runTableGroupDDL(t, ctx, newTestCreate(admin, false), privilegeExec("t"))
	require.ErrorIs(t, err, context.Canceled, "the server reports a cancel as 57014")
	require.Len(t, results, 1, "only the announcing notice was sent")
	assert.Zero(t, admin.dropCalls, "the statement never cancels the operation itself")
}

func TestTableGroupDDL_PermissionDenied(t *testing.T) {
	for _, prim := range []*TableGroupDDL{newTestCreate(&fakeTableGroupAdmin{}, false), newTestDrop(&fakeTableGroupAdmin{}, false)} {
		admin := prim.admin.(*fakeTableGroupAdmin)
		_, err := runTableGroupDDL(t, t.Context(), prim, privilegeExec("f"))
		d := requirePgError(t, err, mterrors.PgSSInsufficientPrivilege)
		assert.Contains(t, d.Message, "permission denied to")
		assert.Contains(t, d.Hint, "Must be superuser to")
		assert.Empty(t, admin.databases, "the catalog is never called")
	}
}

func TestTableGroupDDL_RefusedInTransactionBlock(t *testing.T) {
	admin := &fakeTableGroupAdmin{}
	exec := privilegeExec("t")
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	err := newTestCreate(admin, false).StreamExecute(t.Context(), exec, conn, handler.NewMultigatewayConnectionState(), nil, PlanExecInfo{},
		func(context.Context, *sqltypes.Result) error { return nil })
	d := requirePgError(t, err, mterrors.PgSSActiveTransaction)
	assert.Equal(t, "CREATE TABLEGROUP cannot run inside a transaction block", d.Message)
	assert.Empty(t, admin.databases)
}

func TestTableGroupDDL_ReadOnlyIsReportedBeforeTheTransactionBlock(t *testing.T) {
	// As PostgreSQL does for CREATE DATABASE in BEGIN READ ONLY.
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	conn.SetTxnStatus(protocol.TxnStatusInBlock)
	err := newTestCreate(&fakeTableGroupAdmin{}, false).StreamExecute(t.Context(), sessionExec("on", "t"), conn, handler.NewMultigatewayConnectionState(), nil, PlanExecInfo{},
		func(context.Context, *sqltypes.Result) error { return nil })
	d := requirePgError(t, err, mterrors.PgSSReadOnlyTransaction)
	assert.Equal(t, "cannot execute CREATE TABLEGROUP in a read-only transaction", d.Message)
}

func TestTableGroupDDL_RefusedInAPipeline(t *testing.T) {
	admin := &fakeTableGroupAdmin{}
	exec := privilegeExec("t")
	state := handler.NewMultigatewayConnectionState()
	state.SetPipelining(true)
	err := newTestDrop(admin, false).StreamExecute(t.Context(), exec, server.NewTestConn(&bytes.Buffer{}).Conn, state, nil, PlanExecInfo{},
		func(context.Context, *sqltypes.Result) error { return nil })
	d := requirePgError(t, err, mterrors.PgSSActiveTransaction)
	assert.Equal(t, "DROP TABLEGROUP cannot be executed within a pipeline", d.Message)
	assert.Empty(t, admin.databases)
}

func TestTableGroupDDL_RefusedInAReadOnlySession(t *testing.T) {
	// On the replica-reads port the check runs on a standby, where
	// transaction_read_only is always on.
	for _, prim := range []*TableGroupDDL{newTestCreate(&fakeTableGroupAdmin{}, false), newTestDrop(&fakeTableGroupAdmin{}, false)} {
		admin := prim.admin.(*fakeTableGroupAdmin)
		_, err := runTableGroupDDL(t, t.Context(), prim, sessionExec("on", "t"))
		d := requirePgError(t, err, mterrors.PgSSReadOnlyTransaction)
		assert.Equal(t, "cannot execute "+prim.statementName()+" in a read-only transaction", d.Message)
		assert.Empty(t, admin.databases, "the catalog is never called")
	}
}

func TestTableGroupDDL_UnansweredSessionCheckIsRefused(t *testing.T) {
	admin := &fakeTableGroupAdmin{}
	exec := &capturingExec{mockIExecute: mockIExecute{streamExecuteResult: &sqltypes.Result{}}}
	_, err := runTableGroupDDL(t, t.Context(), newTestCreate(admin, false), exec)
	d := requirePgError(t, err, mterrors.PgSSInternalError)
	assert.Equal(t, "the CREATE TABLEGROUP privilege check returned no row", d.Message)
	assert.Empty(t, admin.databases)
}

// targetExec records the tablegroup and shard each query is routed to.
type targetExec struct {
	capturingExec
	targets []string
}

func (e *targetExec) StreamExecute(ctx context.Context, conn *server.Conn, tableGroup, shard, sql string,
	ps *query.PreparedStatement, state *handler.MultigatewayConnectionState, info PlanExecInfo,
	keepStructured bool, callback func(context.Context, *sqltypes.Result) error,
) error {
	e.targets = append(e.targets, tableGroup+"/"+shard)
	return e.capturingExec.StreamExecute(ctx, conn, tableGroup, shard, sql, ps, state, info, keepStructured, callback)
}

func TestTableGroupDDL_SessionCheckRunsOnTheCatalogShard(t *testing.T) {
	admin := &fakeTableGroupAdmin{dropRes: []*multipoolermanagerdatapb.DropTableGroupResponse{{NotFound: true}}}
	exec := &targetExec{capturingExec: *privilegeExec("t")}
	_, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, true), exec)
	require.NoError(t, err)
	assert.Equal(t, []string{constants.DefaultTableGroup + "/" + constants.DefaultShard}, exec.targets)
}

func TestTableGroupDDL_UnknownOutcomeSaysHowToFindTheRequest(t *testing.T) {
	t.Run("create", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{createErr: status.Error(codes.DeadlineExceeded, "context deadline exceeded")}
		_, err := runTableGroupDDL(t, t.Context(), newTestCreate(admin, false), privilegeExec("t"))
		d := requirePgError(t, err, mterrors.PgSSCannotConnectNow)
		assert.Equal(t, "The request may have been recorded. Run the statement again with IF NOT EXISTS to wait for it, or check multigres.operations.", d.Hint)
	})
	t.Run("drop", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{dropErr: status.Error(codes.Unavailable, "connection reset")}
		_, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, false), privilegeExec("t"))
		d := requirePgError(t, err, mterrors.PgSSCannotConnectNow)
		assert.Equal(t, "The request may have been recorded. Run the statement again with IF EXISTS to wait for it, or check multigres.operations.", d.Hint)
	})
	t.Run("a refusal has no hint", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{createErr: status.Error(codes.InvalidArgument, "shards overlap")}
		_, err := runTableGroupDDL(t, t.Context(), newTestCreate(admin, false), privilegeExec("t"))
		d := requirePgError(t, err, mterrors.PgSSInvalidParameterValue)
		assert.Empty(t, d.Hint)
	})
	t.Run("a cancel during the request is noticed first", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{createErr: status.Error(codes.Canceled, "context canceled")}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		results, err := runTableGroupDDL(t, ctx, newTestCreate(admin, false), privilegeExec("t"))
		require.ErrorIs(t, err, context.Canceled, "the server reports a cancel as 57014")
		require.Len(t, results, 1)
		n := results[0].Notices[0]
		assert.Equal(t, "the CREATE TABLEGROUP request may have been recorded before the statement ended", n.Message)
		assert.Equal(t, "Run the statement again with IF NOT EXISTS to wait for it, or check multigres.operations.", n.Hint)
	})
}

func TestTableGroupDDL_AdminErrorCodes(t *testing.T) {
	for grpcCode, pgCode := range map[codes.Code]string{
		codes.InvalidArgument:    mterrors.PgSSInvalidParameterValue,
		codes.AlreadyExists:      mterrors.PgSSDuplicateObject,
		codes.NotFound:           mterrors.PgSSUndefinedObject,
		codes.FailedPrecondition: mterrors.PgSSObjectNotInPrerequisiteState,
		codes.Unimplemented:      mterrors.PgSSFeatureNotSupported,
		codes.Unavailable:        mterrors.PgSSCannotConnectNow,
		codes.Internal:           mterrors.PgSSInternalError,
	} {
		admin := &fakeTableGroupAdmin{createErr: status.Error(grpcCode, `tablegroup "commerce" already exists`)}
		_, err := runTableGroupDDL(t, t.Context(), newTestCreate(admin, false), privilegeExec("t"))
		d := requirePgError(t, err, pgCode)
		assert.Equal(t, `tablegroup "commerce" already exists`, d.Message, "the pooler's message is kept")
	}
}

func TestTableGroupDDL_Drop(t *testing.T) {
	t.Run("an active tablegroup waits for teardown", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{
			dropRes: []*multipoolermanagerdatapb.DropTableGroupResponse{{OperationId: testTableGroupOpID, TablegroupId: 7}},
			ops:     []fakeOpAnswer{opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_DROPPING, ""), opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE, "")},
		}
		results, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, false), privilegeExec("t"))
		require.NoError(t, err)
		require.Len(t, results, 2)
		notice := results[0].Notices[0]
		assert.Contains(t, notice.Message, `dropping tablegroup "commerce" as operation `+testTableGroupOpID)
		assert.Equal(t, "Follow it in multigres.operations.", notice.Hint, "a drop cannot be cancelled")
		assert.Equal(t, "DROP TABLEGROUP", results[1].CommandTag)
	})
	t.Run("a failed drop is an error, never success", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{
			dropRes: []*multipoolermanagerdatapb.DropTableGroupResponse{{OperationId: testTableGroupOpID, TablegroupId: 7}},
			ops:     []fakeOpAnswer{opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_FAILED, "teardown failed")},
		}
		results, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, false), privilegeExec("t"))
		d := requirePgError(t, err, mterrors.PgSSSystemError)
		assert.Equal(t, `tablegroup "commerce" was not dropped: teardown failed`, d.Message)
		for _, r := range results {
			assert.Empty(t, r.CommandTag, "a failed drop must not send a command tag")
		}
	})
	t.Run("IF EXISTS on a missing tablegroup is a notice", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{dropRes: []*multipoolermanagerdatapb.DropTableGroupResponse{{NotFound: true}}}
		results, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, true), privilegeExec("t"))
		require.NoError(t, err)
		require.Len(t, results, 1)
		assert.Equal(t, `tablegroup "commerce" does not exist, skipping`, results[0].Notices[0].Message)
		assert.Equal(t, "DROP TABLEGROUP", results[0].CommandTag)
		assert.Zero(t, admin.getCalls)
	})
	t.Run("a creation it cancels is dropped again once it has failed", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{
			dropRes: []*multipoolermanagerdatapb.DropTableGroupResponse{
				{OperationId: testTableGroupOpID, TablegroupId: 7, CancelledCreation: true},
				{OperationId: testTableGroupOpID, TablegroupId: 7},
			},
			ops: []fakeOpAnswer{
				opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_CREATING, ""),
				opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_FAILED, "cancelled"),
				opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE, ""),
			},
		}
		results, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, false), privilegeExec("t"))
		require.NoError(t, err)
		assert.Equal(t, 2, admin.dropCalls, "the second drop waits for the rows to go, so success means the name is free")
		assert.True(t, admin.dropReqs[1].GetIfExists(), "the failed creation may already be gone")
		assert.EqualValues(t, 7, admin.dropReqs[1].GetTablegroupId(), "pinned to the incarnation the first drop acted on")
		require.Len(t, results, 3, "two announcing notices and the command tag")
		assert.Contains(t, results[0].Notices[0].Message, `cancelling the creation of tablegroup "commerce"`)
		assert.Contains(t, results[1].Notices[0].Message, `dropping tablegroup "commerce"`)
		assert.Equal(t, "DROP TABLEGROUP", results[2].CommandTag)
	})
	t.Run("a cancelled creation already gone is success without a notice", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{
			dropRes: []*multipoolermanagerdatapb.DropTableGroupResponse{
				{OperationId: testTableGroupOpID, TablegroupId: 7, CancelledCreation: true},
				{NotFound: true},
			},
			ops: []fakeOpAnswer{opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_FAILED, "cancelled")},
		}
		results, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, false), privilegeExec("t"))
		require.NoError(t, err)
		assert.Equal(t, 2, admin.dropCalls)
		require.Len(t, results, 2)
		assert.Empty(t, results[1].Notices, "it was dropped, it is not missing")
		assert.Equal(t, "DROP TABLEGROUP", results[1].CommandTag)
	})
	t.Run("a transient error on the second drop is retried", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{
			dropRes: []*multipoolermanagerdatapb.DropTableGroupResponse{
				{OperationId: testTableGroupOpID, TablegroupId: 7, CancelledCreation: true},
				{OperationId: testTableGroupOpID, TablegroupId: 7, CancelledCreation: true},
				{OperationId: testTableGroupOpID, TablegroupId: 7},
			},
			dropErrs: []error{nil, status.Error(codes.Unavailable, "catalog primary failing over")},
			ops: []fakeOpAnswer{
				opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_FAILED, "cancelled"),
				opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE, ""),
			},
		}
		results, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, false), privilegeExec("t"))
		require.NoError(t, err)
		assert.Equal(t, 3, admin.dropCalls, "cancel, a failed second drop, its retry")
		assert.Equal(t, "DROP TABLEGROUP", results[len(results)-1].CommandTag)
	})
	t.Run("a refusal on the second drop is reported", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{
			dropRes:  []*multipoolermanagerdatapb.DropTableGroupResponse{{OperationId: testTableGroupOpID, TablegroupId: 7, CancelledCreation: true}},
			dropErrs: []error{nil, status.Error(codes.Internal, "tablegroup \"commerce\" is dropping with 2 pending operations, want 1")},
			ops:      []fakeOpAnswer{opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_FAILED, "cancelled")},
		}
		_, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, false), privilegeExec("t"))
		d := requirePgError(t, err, mterrors.PgSSInternalError)
		assert.Contains(t, d.Message, "2 pending operations")
		assert.Empty(t, d.Hint, "a definite refusal, not an unknown outcome")
		assert.Equal(t, 2, admin.dropCalls)
	})
	t.Run("a cancelled creation that ends done is a broken contract", func(t *testing.T) {
		// The completing write checks cancel_requested, so a cancelled
		// creation cannot end done; one that does gets no second drop.
		admin := &fakeTableGroupAdmin{
			dropRes: []*multipoolermanagerdatapb.DropTableGroupResponse{{OperationId: testTableGroupOpID, TablegroupId: 7, CancelledCreation: true}},
			ops:     []fakeOpAnswer{opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE, "")},
		}
		_, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, false), privilegeExec("t"))
		d := requirePgError(t, err, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Contains(t, d.Message, "changed state while being dropped")
		assert.Equal(t, 1, admin.dropCalls)
	})
	t.Run("a pooler that keeps answering with a cancelled creation is an error", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{
			dropRes: []*multipoolermanagerdatapb.DropTableGroupResponse{{OperationId: testTableGroupOpID, TablegroupId: 7, CancelledCreation: true}},
			ops:     []fakeOpAnswer{opIn(multipoolermanagerdatapb.OperationState_OPERATION_STATE_FAILED, "cancelled")},
		}
		_, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, false), privilegeExec("t"))
		d := requirePgError(t, err, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Contains(t, d.Message, "changed state while being dropped")
		assert.Equal(t, 2, admin.dropCalls)
	})
	t.Run("pooler refusals keep their message", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{dropErr: status.Error(codes.FailedPrecondition, "the default tablegroup cannot be dropped")}
		_, err := runTableGroupDDL(t, t.Context(), newTestDrop(admin, false), privilegeExec("t"))
		d := requirePgError(t, err, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, "the default tablegroup cannot be dropped", d.Message)
	})
}

func TestTableGroupDDL_PortalDelegates(t *testing.T) {
	admin := &fakeTableGroupAdmin{dropRes: []*multipoolermanagerdatapb.DropTableGroupResponse{{NotFound: true}}}
	prim := newTestDrop(admin, true)
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	var tags []string
	err := prim.PortalStreamExecute(t.Context(), privilegeExec("t"), conn, handler.NewMultigatewayConnectionState(), nil, 0, false, PlanExecInfo{},
		func(_ context.Context, r *sqltypes.Result) error {
			tags = append(tags, r.CommandTag)
			return nil
		})
	require.NoError(t, err)
	assert.Equal(t, []string{"DROP TABLEGROUP"}, tags)
}

func TestTableGroupDDL_RunsOnTheDefaultTableGroup(t *testing.T) {
	assert.Equal(t, "default", newTestCreate(nil, false).GetTableGroup())
	assert.Equal(t, "default", newTestDrop(nil, false).GetTableGroup())
}
