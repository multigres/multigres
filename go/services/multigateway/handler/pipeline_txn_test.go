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

package handler

import (
	"context"
	"log/slog"
	"testing"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/sqltypes"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pipelineMockExecutor records every statement the handler executes, in
// order, and can fail selected statements. Like the production transaction
// primitives, it transitions the connection's TxnStatus for transaction
// statements it executes, so the handler's post-execution checks observe the
// state a real executor would leave.
type pipelineMockExecutor struct {
	mockExecutor
	executed []string
	failSQL  map[string]error
	// streamCtxErrs is the state of the context each StreamExecute call
	// arrived with.
	streamCtxErrs []error
}

func (m *pipelineMockExecutor) record(conn *server.Conn, sql string) error {
	m.executed = append(m.executed, sql)
	if err := m.failSQL[sql]; err != nil {
		return err
	}
	// Emulate the transaction primitives' TxnStatus transitions.
	switch sql {
	case "BEGIN":
		conn.SetTxnStatus(protocol.TxnStatusInBlock)
	case "COMMIT", "ROLLBACK":
		conn.SetTxnStatus(protocol.TxnStatusIdle)
	}
	return nil
}

func (m *pipelineMockExecutor) StreamExecute(ctx context.Context, conn *server.Conn, state *MultigatewayConnectionState, queryStr string, astStmt ast.Stmt, callback func(ctx context.Context, result *sqltypes.Result) error) (*ExecuteResult, error) {
	m.streamCtxErrs = append(m.streamCtxErrs, ctx.Err())
	if err := m.record(conn, queryStr); err != nil {
		return &ExecuteResult{}, err
	}
	return m.mockExecutor.StreamExecute(ctx, conn, state, queryStr, astStmt, callback)
}

func (m *pipelineMockExecutor) PortalStreamExecute(ctx context.Context, conn *server.Conn, state *MultigatewayConnectionState, portalInfo *preparedstatement.PortalInfo, maxRows int32, includeDescribe bool, callback func(ctx context.Context, result *sqltypes.Result) error) (*ExecuteResult, error) {
	sql := ""
	if stmt := portalInfo.AstStmt(); stmt != nil {
		sql = stmt.SqlString()
	}
	if err := m.record(conn, sql); err != nil {
		return &ExecuteResult{}, err
	}
	return m.mockExecutor.PortalStreamExecute(ctx, conn, state, portalInfo, maxRows, includeDescribe, callback)
}

func newPipelineTest(t *testing.T) (*MultigatewayHandler, *pipelineMockExecutor, *server.Conn) {
	t.Helper()
	executor := &pipelineMockExecutor{failSQL: map[string]error{}}
	h := NewMultigatewayHandler(executor, slog.Default(), 0)
	conn := &server.Conn{}
	conn.SetTxnStatus(protocol.TxnStatusIdle) // as newConn initializes production connections
	return h, executor, conn
}

// prepare parses sql as statement name `portal+"_stmt"` and binds it to portal.
func prepare(t *testing.T, h *MultigatewayHandler, conn *server.Conn, portal, sql string) {
	t.Helper()
	require.NoError(t, h.HandleParse(context.Background(), conn, portal+"_stmt", sql, nil))
	require.NoError(t, h.HandleBind(context.Background(), conn, portal, portal+"_stmt", nil, nil, nil))
}

// execPortal runs HandleExecute with the given pipeline lookahead, collecting
// callback results.
func execPortal(t *testing.T, h *MultigatewayHandler, conn *server.Conn, portal string, pipelineContinues bool) ([]*sqltypes.Result, error) {
	t.Helper()
	conn.SetPipelineContinuesForTest(pipelineContinues)
	defer conn.SetPipelineContinuesForTest(false)
	var results []*sqltypes.Result
	err := h.HandleExecute(context.Background(), conn, portal, 0, false, func(_ context.Context, r *sqltypes.Result) error {
		results = append(results, r)
		return nil
	})
	return results, err
}

// renderedSQL returns the canonical rendering the executor records for sql.
func renderedSQL(t *testing.T, h *MultigatewayHandler, conn *server.Conn, sql string) string {
	t.Helper()
	require.NoError(t, h.HandleParse(context.Background(), conn, "zz_render", sql, nil))
	stmt := h.GetPreparedStatementInfo(conn.ConnectionID(), "zz_render").AstStmt()
	require.NotNil(t, stmt)
	return stmt.SqlString()
}

// TestPipelineImplicitTxn_GroupsStatementsBetweenSyncs: two pipelined
// Executes share one implicit transaction — a synthetic BEGIN before the
// first, no second BEGIN, and a synthetic COMMIT at Sync.
func TestPipelineImplicitTxn_GroupsStatementsBetweenSyncs(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	prepare(t, h, conn, "p2", "INSERT INTO t VALUES (2)")
	insertSQL := renderedSQL(t, h, conn, "INSERT INTO t VALUES (1)")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)
	assert.Equal(t, []string{"BEGIN", insertSQL}, executor.executed,
		"a pipelined Execute must open the implicit transaction before running")
	assert.True(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusInBlock, conn.TxnStatus())
	assert.Equal(t, "BEGIN", state.PendingBeginQuery, "the synthetic BEGIN must be deferred, not a round trip")

	state.PendingBeginQuery = "" // a routed statement would consume it
	_, err = execPortal(t, h, conn, "p2", false)
	require.NoError(t, err)
	assert.Len(t, executor.executed, 3, "no second BEGIN for the last statement before Sync")

	require.NoError(t, h.HandleSync(context.Background(), conn))
	assert.Equal(t, "COMMIT", executor.executed[len(executor.executed)-1])
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus())
	assert.False(t, state.Pipelining())
}

// TestPipelineImplicitTxn_SingleExecuteKeepsAutocommit: the common
// Parse/Bind/Execute/Sync cycle must not gain a transaction — no BEGIN, no
// COMMIT, exactly one executor call.
func TestPipelineImplicitTxn_SingleExecuteKeepsAutocommit(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")

	_, err := execPortal(t, h, conn, "p1", false)
	require.NoError(t, err)
	require.NoError(t, h.HandleSync(context.Background(), conn))

	assert.Len(t, executor.executed, 1, "single-statement cycle must stay on the autocommit fast path")
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus())
}

// TestPipelineImplicitTxn_ExecuteErrorRollsBack: a failing statement aborts
// the whole implicit transaction at once; Sync then has nothing to commit.
func TestPipelineImplicitTxn_ExecuteErrorRollsBack(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	prepare(t, h, conn, "p2", "INSERT INTO t VALUES (2)")
	failSQL := renderedSQL(t, h, conn, "INSERT INTO t VALUES (2)")
	executor.failSQL[failSQL] = assert.AnError

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)
	_, err = execPortal(t, h, conn, "p2", true)
	require.ErrorIs(t, err, assert.AnError)

	assert.Equal(t, "ROLLBACK", executor.executed[len(executor.executed)-1],
		"an error anywhere in the pipeline must discard every statement since the last Sync")
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus())

	executed := len(executor.executed)
	require.NoError(t, h.HandleSync(context.Background(), conn))
	assert.Len(t, executor.executed, executed, "Sync after the rollback must be a no-op")
}

// A cancel request between two pipelined statements ends the context of the
// batch. The statement that finds it ended fails, and the ROLLBACK of the
// implicit transaction must still reach the pooler, on a context of its own.
func TestPipelineImplicitTxn_CancelBetweenStatementsStillRollsBack(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	prepare(t, h, conn, "p2", "INSERT INTO t VALUES (2)")
	executor.failSQL[renderedSQL(t, h, conn, "INSERT INTO t VALUES (2)")] = context.Canceled

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the cancel request landed after the first statement returned
	conn.SetPipelineContinuesForTest(true)
	defer conn.SetPipelineContinuesForTest(false)
	err = h.HandleExecute(ctx, conn, "p2", 0, false, func(context.Context, *sqltypes.Result) error { return nil })
	require.ErrorIs(t, err, context.Canceled, "the client gets the cancellation")

	require.Equal(t, "ROLLBACK", executor.executed[len(executor.executed)-1])
	require.NoError(t, executor.streamCtxErrs[len(executor.streamCtxErrs)-1],
		"the ROLLBACK must run on a context the cancel did not end")
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus())
}

// TestPipelineImplicitTxn_SyncRollsBackAfterBatchError: Parse/Bind errors
// never reach HandleExecute; the server-side BatchErrored flag makes Sync roll
// back instead of committing.
func TestPipelineImplicitTxn_SyncRollsBackAfterBatchError(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	conn.SetBatchErroredForTest(true) // as writeExtendedQueryError would for a failed Parse
	require.NoError(t, h.HandleSync(context.Background(), conn))
	assert.Equal(t, "ROLLBACK", executor.executed[len(executor.executed)-1],
		"a batch with any error must not commit its earlier statements")
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus())
}

// TestPipelineImplicitTxn_CommitFailureReturnsError: a commit failure at Sync
// rolls back and surfaces the error (the server turns it into ErrorResponse
// before ReadyForQuery).
func TestPipelineImplicitTxn_CommitFailureReturnsError(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	executor.failSQL["COMMIT"] = assert.AnError

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	err = h.HandleSync(context.Background(), conn)
	require.ErrorIs(t, err, assert.AnError)
	assert.Equal(t, "ROLLBACK", executor.executed[len(executor.executed)-1])
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus())
}

// TestPipelineImplicitTxn_BeginAdopts: a user BEGIN inside the implicit
// transaction adopts it into an explicit block — prior statements are kept,
// nothing runs on the backend, and Sync no longer commits.
func TestPipelineImplicitTxn_BeginAdopts(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	prepare(t, h, conn, "pbegin", "BEGIN")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)
	executedBefore := len(executor.executed)

	results, err := execPortal(t, h, conn, "pbegin", true)
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, "BEGIN", results[0].CommandTag)
	assert.Len(t, executor.executed, executedBefore, "adoption must not execute anything on the backend")
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusInBlock, conn.TxnStatus(), "the block is explicit now")

	require.NoError(t, h.HandleSync(context.Background(), conn))
	assert.Len(t, executor.executed, executedBefore, "Sync must not commit an explicit transaction")
	assert.Equal(t, protocol.TxnStatusInBlock, conn.TxnStatus())
}

// TestPipelineImplicitTxn_CommitWarnsAndEnds: a user COMMIT inside the
// implicit transaction gets PostgreSQL's "there is no transaction in
// progress" warning, still executes, and ends the implicit transaction so
// Sync has nothing left to do.
func TestPipelineImplicitTxn_CommitWarnsAndEnds(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	prepare(t, h, conn, "pcommit", "COMMIT")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	results, err := execPortal(t, h, conn, "pcommit", true)
	require.NoError(t, err)
	require.NotEmpty(t, results)
	require.NotEmpty(t, results[0].Notices, "PostgreSQL warns 25P01 for COMMIT in an implicit block")
	assert.Equal(t, mterrors.PgSSNoActiveTransaction, results[0].Notices[0].Code)
	assert.Equal(t, "COMMIT", executor.executed[len(executor.executed)-1])
	assert.False(t, state.InImplicitPipelineTxn())

	executed := len(executor.executed)
	require.NoError(t, h.HandleSync(context.Background(), conn))
	assert.Len(t, executor.executed, executed, "Sync must not double-commit")
}

// TestPipelineImplicitTxn_SavepointRefused: savepoint commands are outside a
// transaction block until a user BEGIN adopts it; they error and abort the
// implicit transaction.
func TestPipelineImplicitTxn_SavepointRefused(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	prepare(t, h, conn, "psp", "SAVEPOINT sp1")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	_, err = execPortal(t, h, conn, "psp", true)
	require.Error(t, err)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSNoActiveTransaction))
	assert.Equal(t, "ROLLBACK", executor.executed[len(executor.executed)-1])
	assert.False(t, state.InImplicitPipelineTxn())
}

// TestPipelineImplicitTxn_CommitsAtExecuteStatementSkipsTxn: statements
// PostgreSQL commits at Execute (here a transaction statement) never open the
// implicit transaction, even mid-pipeline.
func TestPipelineImplicitTxn_CommitsAtExecuteStatementSkipsTxn(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "pvac", "VACUUM")

	_, err := execPortal(t, h, conn, "pvac", true)
	require.NoError(t, err)
	vacuumSQL := renderedSQL(t, h, conn, "VACUUM")
	assert.Equal(t, []string{vacuumSQL}, executor.executed, "no synthetic BEGIN for a commits-at-Execute statement")
	assert.False(t, state.InImplicitPipelineTxn())
}

// TestPipelineImplicitTxn_ExplicitTxnUnaffected: inside a user transaction the
// pipeline machinery must stay out of the way entirely.
func TestPipelineImplicitTxn_ExplicitTxnUnaffected(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	conn.SetTxnStatus(protocol.TxnStatusInBlock)

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)
	assert.Len(t, executor.executed, 1, "no synthetic BEGIN inside an explicit transaction")
	assert.False(t, state.InImplicitPipelineTxn())

	require.NoError(t, h.HandleSync(context.Background(), conn))
	assert.Len(t, executor.executed, 1, "Sync must not touch an explicit transaction")
	assert.Equal(t, protocol.TxnStatusInBlock, conn.TxnStatus())
}

// TestHandleQuery_ConcludesImplicitPipelineTxn: a simple query arriving
// mid-pipeline runs inside the implicit transaction and concludes it, as
// PostgreSQL's exec_simple_query commits the implicit block at its end.
func TestHandleQuery_ConcludesImplicitPipelineTxn(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	err = h.HandleQuery(context.Background(), conn, "SELECT 1", func(context.Context, *sqltypes.Result) error { return nil })
	require.NoError(t, err)
	assert.Equal(t, "COMMIT", executor.executed[len(executor.executed)-1],
		"a simple query ends the pipeline's implicit transaction as Sync would")
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus())
	assert.False(t, state.Pipelining())
}

// TestHandleQuery_BeginAdoptsImplicitPipelineTxn: a simple-query BEGIN
// arriving mid-pipeline adopts the implicit transaction into an explicit
// block, exactly as its extended-protocol counterpart does — nothing runs on
// the backend and nothing commits; the block is the client's to conclude.
func TestHandleQuery_BeginAdoptsImplicitPipelineTxn(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)
	executedBefore := len(executor.executed)

	var tags []string
	err = h.HandleQuery(context.Background(), conn, "BEGIN", func(_ context.Context, r *sqltypes.Result) error {
		if r != nil {
			tags = append(tags, r.CommandTag)
		}
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"BEGIN"}, tags)
	assert.Len(t, executor.executed, executedBefore, "adoption must not run anything on the backend")
	assert.False(t, state.InImplicitPipelineTxn(), "the block is explicit now")
	assert.Equal(t, protocol.TxnStatusInBlock, conn.TxnStatus(), "the client's block must stay open")

	require.NoError(t, h.HandleSync(context.Background(), conn))
	assert.NotContains(t, executor.executed, "COMMIT", "Sync must not conclude an adopted block")
	assert.Equal(t, protocol.TxnStatusInBlock, conn.TxnStatus())
}

// TestHandleQuery_MultiStatementBeginAdopts: a BEGIN inside a multi-statement
// simple query mid-pipeline adopts the block too — the conclusion logic must
// not commit the explicit block the batch opened.
func TestHandleQuery_MultiStatementBeginAdopts(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	err = h.HandleQuery(context.Background(), conn, "BEGIN; SELECT 1", func(context.Context, *sqltypes.Result) error { return nil })
	require.NoError(t, err)
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusInBlock, conn.TxnStatus(), "the client's block must stay open")
	assert.NotContains(t, executor.executed, "COMMIT", "the batch's BEGIN adopted the block; nothing may commit it")

	require.NoError(t, h.HandleSync(context.Background(), conn))
	assert.NotContains(t, executor.executed, "COMMIT")
	assert.Equal(t, protocol.TxnStatusInBlock, conn.TxnStatus())
}

// TestHandleQuery_MultiStatementFailureBeforeBeginRollsBack: "SELECT 1/0;
// BEGIN" mid-pipeline — the first statement fails, so the BEGIN never
// executes and must NOT adopt the pipeline transaction into an explicit
// block. The adoption is tracked at execution time: the batch's failure rolls
// the implicit transaction back immediately and the session returns to idle,
// exactly as if the BEGIN had never been written.
func TestHandleQuery_MultiStatementFailureBeforeBeginRollsBack(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	failSQL := renderedSQL(t, h, conn, "SELECT 1/0")
	executor.failSQL[failSQL] = assert.AnError
	err = h.HandleQuery(context.Background(), conn, "SELECT 1/0; BEGIN", func(context.Context, *sqltypes.Result) error { return nil })
	require.Error(t, err)
	assert.Equal(t, "ROLLBACK", executor.executed[len(executor.executed)-1],
		"the failed batch must roll the pipeline's implicit transaction back")
	assert.False(t, state.InImplicitPipelineTxn(),
		"the unexecuted BEGIN must not have adopted (or leaked) the pipeline transaction")
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus(),
		"the session must be idle, not wedged in an explicit block the client never opened")

	// A Sync that does follow has nothing left to conclude.
	executedBefore := len(executor.executed)
	require.NoError(t, h.HandleSync(context.Background(), conn))
	assert.Len(t, executor.executed, executedBefore, "Sync must not issue anything further")
}

// TestHandleQuery_ErrorAbortsImplicitPipelineTxn: a failed simple query
// mid-pipeline rolls the implicit transaction back immediately —
// PostgreSQL's AbortCurrentTransaction treats an implicit block like a single
// statement (abort, cleanup, back to default), leaving the session idle,
// never stuck in 25P02: a simple query is its own cycle and no Sync need
// ever follow it.
func TestHandleQuery_ErrorRollsBackImplicitPipelineTxn(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	executor.failSQL["SELECT 2"] = assert.AnError
	err = h.HandleQuery(context.Background(), conn, "SELECT 2", func(context.Context, *sqltypes.Result) error { return nil })
	require.Error(t, err)
	assert.Equal(t, "ROLLBACK", executor.executed[len(executor.executed)-1],
		"a failed simple query must roll the implicit transaction back at once")
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus(), "the client must see ReadyForQuery 'I', not a stuck aborted session")

	// A Sync that does follow has nothing left to conclude.
	rollbacks := len(executor.executed)
	require.NoError(t, h.HandleSync(context.Background(), conn))
	assert.Len(t, executor.executed, rollbacks, "Sync must not issue anything further")
}

// TestPipelineImplicitTxn_BeginFailureReturnsError: when the synthetic BEGIN
// itself fails, HandleExecute returns the error without running the statement
// and no implicit transaction is left open.
func TestPipelineImplicitTxn_BeginFailureReturnsError(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")

	executor.failSQL["BEGIN"] = assert.AnError
	_, err := execPortal(t, h, conn, "p1", true)
	require.Error(t, err)
	assert.Equal(t, []string{"BEGIN"}, executor.executed, "the statement must not run after a failed BEGIN")
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus())
}

// TestPipelineImplicitTxn_BeginWithOptionsAdopts: BEGIN with isolation options
// mid-pipeline adopts the implicit transaction and its options, as PostgreSQL
// honors SET TRANSACTION properties while no query has run — possible here
// because the synthetic BEGIN is still deferred.
func TestPipelineImplicitTxn_BeginWithOptionsAdopts(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	prepare(t, h, conn, "pbegin", "BEGIN ISOLATION LEVEL SERIALIZABLE")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)
	executedBefore := len(executor.executed)

	results, err := execPortal(t, h, conn, "pbegin", true)
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, "BEGIN", results[0].CommandTag)
	assert.Len(t, executor.executed, executedBefore, "adoption must not run anything on the backend")
	assert.Equal(t, renderedSQL(t, h, conn, "BEGIN ISOLATION LEVEL SERIALIZABLE"), state.PendingBeginQuery,
		"the deferred BEGIN must carry the adopted isolation options")
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusInBlock, conn.TxnStatus())
}

// TestPipelineImplicitTxn_BeginOptionsAfterQueryRefused: once the deferred
// BEGIN has materialized on the backend, isolation options can no longer be
// honored; PostgreSQL refuses with 25001 and the implicit transaction aborts.
func TestPipelineImplicitTxn_BeginOptionsAfterQueryRefused(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	prepare(t, h, conn, "pbegin", "BEGIN ISOLATION LEVEL SERIALIZABLE")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)
	state.PendingBeginQuery = "" // the deferred BEGIN has reached the backend

	_, err = execPortal(t, h, conn, "pbegin", true)
	require.Error(t, err)
	assert.Equal(t, mterrors.PgSSActiveTransaction, mterrors.ExtractSQLSTATE(err))
	assert.Equal(t, "ROLLBACK", executor.executed[len(executor.executed)-1])
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus())
}

// TestPipelineImplicitTxn_CommitAndChainRefused: COMMIT AND CHAIN inside the
// implicit transaction is refused, as PostgreSQL refuses AND CHAIN in an
// implicit block, and the transaction aborts.
func TestPipelineImplicitTxn_CommitAndChainRefused(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	prepare(t, h, conn, "pchain", "COMMIT AND CHAIN")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	_, err = execPortal(t, h, conn, "pchain", true)
	require.Error(t, err)
	assert.Equal(t, mterrors.PgSSNoActiveTransaction, mterrors.ExtractSQLSTATE(err))
	assert.Equal(t, "ROLLBACK", executor.executed[len(executor.executed)-1])
	assert.False(t, state.InImplicitPipelineTxn())
}

// TestPipelineImplicitTxn_PrepareTransactionFallsThrough: PREPARE TRANSACTION
// is not special-cased — it reaches the executor, where the backend itself
// refuses it inside a transaction block.
func TestPipelineImplicitTxn_PrepareTransactionFallsThrough(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")
	prepare(t, h, conn, "pprep", "PREPARE TRANSACTION 't1'")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	_, err = execPortal(t, h, conn, "pprep", true)
	require.NoError(t, err)
	assert.Equal(t, renderedSQL(t, h, conn, "PREPARE TRANSACTION 't1'"), executor.executed[len(executor.executed)-1],
		"PREPARE TRANSACTION must fall through to the executor")
}

// TestHandleQuery_SavepointRefusedMidPipeline: a simple-query SAVEPOINT
// mid-pipeline is refused like its extended counterpart, and the implicit
// transaction aborts.
func TestHandleQuery_SavepointRefusedMidPipeline(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	err = h.HandleQuery(context.Background(), conn, "SAVEPOINT sp1", func(context.Context, *sqltypes.Result) error { return nil })
	require.Error(t, err)
	assert.Equal(t, mterrors.PgSSNoActiveTransaction, mterrors.ExtractSQLSTATE(err))
	assert.Equal(t, "ROLLBACK", executor.executed[len(executor.executed)-1])
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus())
}

// TestHandleQuery_CommitWarnsMidPipeline: a simple-query COMMIT mid-pipeline
// warns "there is no transaction in progress" and concludes the implicit
// transaction, exactly as its extended counterpart does.
func TestHandleQuery_CommitWarnsMidPipeline(t *testing.T) {
	h, executor, conn := newPipelineTest(t)
	state := h.getConnectionState(conn)
	prepare(t, h, conn, "p1", "INSERT INTO t VALUES (1)")

	_, err := execPortal(t, h, conn, "p1", true)
	require.NoError(t, err)

	var warned bool
	err = h.HandleQuery(context.Background(), conn, "COMMIT", func(_ context.Context, r *sqltypes.Result) error {
		if r != nil && len(r.Notices) > 0 && r.Notices[0].Code == mterrors.PgSSNoActiveTransaction {
			warned = true
		}
		return nil
	})
	require.NoError(t, err)
	assert.True(t, warned, "PostgreSQL warns 25P01 for COMMIT in an implicit block")
	assert.Equal(t, "COMMIT", executor.executed[len(executor.executed)-1])
	assert.False(t, state.InImplicitPipelineTxn())
	assert.Equal(t, protocol.TxnStatusIdle, conn.TxnStatus())
}
