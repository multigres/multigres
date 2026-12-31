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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// runForeignTableGroupTables executes prim on an idle connection to testdb as
// alice and returns the results it streamed.
func runForeignTableGroupTables(t *testing.T, prim *ForeignTableGroupTables, exec IExecute, conn *server.Conn, state *handler.MultigatewayConnectionState) ([]*sqltypes.Result, error) {
	t.Helper()
	if conn == nil {
		conn = server.NewTestConn(&bytes.Buffer{}, server.WithTestDatabase("testdb"), server.WithTestUser("alice")).Conn
	}
	if state == nil {
		state = handler.NewMultigatewayConnectionState()
	}
	var results []*sqltypes.Result
	err := prim.StreamExecute(t.Context(), exec, conn, state, nil, PlanExecInfo{},
		func(_ context.Context, r *sqltypes.Result) error {
			results = append(results, r)
			return nil
		})
	return results, err
}

func TestForeignTableGroupTables_Add(t *testing.T) {
	admin := &fakeTableGroupAdmin{alterRes: &multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse{
		Added: 3, MemberCount: 3, Notices: []string{`skipped 1 table the connection's role does not own: "app.audit"`},
	}}
	exec := privilegeExec("t")
	results, err := runForeignTableGroupTables(t, NewForeignTableGroupTables(admin, "ALTER FOREIGN TABLEGROUP srctg ADD TABLES IN SCHEMA public, app", "srctg", []string{"public", "app"}), exec, nil, nil)
	require.NoError(t, err)

	assert.Equal(t, []string{tableGroupPrivilegeSQL}, exec.sqls, "the privilege check runs on the caller's session")
	assert.Equal(t, []string{"testdb"}, admin.databases)
	assert.Equal(t, "srctg", admin.alterReq.GetName())
	assert.Equal(t, multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_ADD, admin.alterReq.GetAction())
	assert.False(t, admin.alterReq.GetAllTables())
	assert.Equal(t, []string{"public", "app"}, admin.alterReq.GetSchemata())
	assert.Equal(t, "alice", admin.alterReq.GetCallerRole(), "the connection is checked against the caller's role")

	require.Len(t, results, 1)
	assert.Equal(t, "ALTER FOREIGN TABLEGROUP", results[0].CommandTag)
	require.Len(t, results[0].Notices, 2)
	assert.Equal(t, `skipped 1 table the connection's role does not own: "app.audit"`, results[0].Notices[0].Message)
	assert.Equal(t, `added 3 table(s) to foreign tablegroup "srctg"`, results[0].Notices[1].Message)
}

func TestForeignTableGroupTables_Drop(t *testing.T) {
	admin := &fakeTableGroupAdmin{alterRes: &multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse{Dropped: 2}}
	results, err := runForeignTableGroupTables(t, NewDropAllForeignTableGroupTables(admin, "ALTER FOREIGN TABLEGROUP srctg DROP ALL TABLES", "srctg"), privilegeExec("t"), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_DROP, admin.alterReq.GetAction())
	assert.True(t, admin.alterReq.GetAllTables())
	assert.Empty(t, admin.alterReq.GetSchemata())
	require.Len(t, results, 1)
	require.Len(t, results[0].Notices, 1)
	assert.Equal(t, `removed 2 table(s) from foreign tablegroup "srctg"`, results[0].Notices[0].Message)
}

// The catalog primary's refusal reaches the client with its SQLSTATE and hint.
func TestForeignTableGroupTables_Refused(t *testing.T) {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState, `foreign tablegroup "srctg" already has 3 table(s)`, "")
	diag.Hint = "Run ALTER FOREIGN TABLEGROUP srctg DROP ALL TABLES first."
	admin := &fakeTableGroupAdmin{alterErr: mterrors.ToGRPC(mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION))}
	_, err := runForeignTableGroupTables(t, NewForeignTableGroupTables(admin, "", "srctg", []string{"public"}), privilegeExec("t"), nil, nil)
	d := requirePgError(t, err, mterrors.PgSSObjectNotInPrerequisiteState)
	assert.Equal(t, diag.Message, d.Message)
	assert.Equal(t, diag.Hint, d.Hint)
}

func TestForeignTableGroupTables_SessionChecks(t *testing.T) {
	t.Run("superuser only", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{}
		_, err := runForeignTableGroupTables(t, NewForeignTableGroupTables(admin, "", "srctg", []string{"public"}), privilegeExec("f"), nil, nil)
		d := requirePgError(t, err, mterrors.PgSSInsufficientPrivilege)
		assert.Equal(t, "permission denied to alter foreign tablegroup", d.Message)
		assert.Equal(t, "Must be superuser to alter a foreign tablegroup.", d.Hint)
		assert.Empty(t, admin.databases, "the catalog is never called")
	})
	t.Run("read-only session", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{}
		_, err := runForeignTableGroupTables(t, NewDropAllForeignTableGroupTables(admin, "", "srctg"), sessionExec("on", "t"), nil, nil)
		d := requirePgError(t, err, mterrors.PgSSReadOnlyTransaction)
		assert.Equal(t, "cannot execute ALTER FOREIGN TABLEGROUP in a read-only transaction", d.Message)
		assert.Empty(t, admin.databases)
	})
	t.Run("transaction block", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{}
		conn := server.NewTestConn(&bytes.Buffer{}).Conn
		conn.SetTxnStatus(protocol.TxnStatusInBlock)
		_, err := runForeignTableGroupTables(t, NewForeignTableGroupTables(admin, "", "srctg", []string{"public"}), privilegeExec("t"), conn, nil)
		d := requirePgError(t, err, mterrors.PgSSActiveTransaction)
		assert.Equal(t, "ALTER FOREIGN TABLEGROUP cannot run inside a transaction block", d.Message)
		assert.Empty(t, admin.databases)
	})
	t.Run("pipeline", func(t *testing.T) {
		admin := &fakeTableGroupAdmin{}
		state := handler.NewMultigatewayConnectionState()
		state.SetPipelining(true)
		_, err := runForeignTableGroupTables(t, NewForeignTableGroupTables(admin, "", "srctg", []string{"public"}), privilegeExec("t"), nil, state)
		d := requirePgError(t, err, mterrors.PgSSActiveTransaction)
		assert.Equal(t, "ALTER FOREIGN TABLEGROUP cannot be executed within a pipeline", d.Message)
		assert.Empty(t, admin.databases)
	})
}

func TestForeignTableGroupTables_String(t *testing.T) {
	assert.Equal(t, "ForeignTableGroupTables(srctg ADD TABLES IN SCHEMA public, app)",
		NewForeignTableGroupTables(nil, "", "srctg", []string{"public", "app"}).String())
	assert.Equal(t, "ForeignTableGroupTables(srctg DROP ALL TABLES)", NewDropAllForeignTableGroupTables(nil, "", "srctg").String())
}

// An ADD that names no schema stays an ADD, which the catalog primary refuses;
// it never becomes DROP ALL TABLES.
func TestForeignTableGroupTables_AddWithoutSchemasIsNotADrop(t *testing.T) {
	assert.Equal(t, multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_ADD,
		NewForeignTableGroupTables(nil, "", "srctg", nil).action())
	assert.Equal(t, multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_DROP,
		NewDropAllForeignTableGroupTables(nil, "", "srctg").action())
}

// The extended protocol runs the statement as the simple one does.
func TestForeignTableGroupTables_PortalDelegates(t *testing.T) {
	admin := &fakeTableGroupAdmin{alterRes: &multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse{Dropped: 1}}
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	var tags []string
	err := NewDropAllForeignTableGroupTables(admin, "", "srctg").PortalStreamExecute(t.Context(), privilegeExec("t"), conn,
		handler.NewMultigatewayConnectionState(), nil, 0, false, PlanExecInfo{},
		func(_ context.Context, r *sqltypes.Result) error {
			tags = append(tags, r.CommandTag)
			return nil
		})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER FOREIGN TABLEGROUP"}, tags)
	assert.Equal(t, multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_DROP, admin.alterReq.GetAction())
}

// A statement cancelled while the catalog primary works reports the
// cancellation, not the RPC error it caused.
func TestForeignTableGroupTables_Cancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	admin := &fakeTableGroupAdmin{alterErr: mterrors.ToGRPC(mterrors.New(mtrpcpb.Code_CANCELED, "context canceled"))}
	conn := server.NewTestConn(&bytes.Buffer{}).Conn
	err := NewForeignTableGroupTables(admin, "", "srctg", []string{"public"}).StreamExecute(ctx, privilegeExec("t"), conn,
		handler.NewMultigatewayConnectionState(), nil, PlanExecInfo{},
		func(context.Context, *sqltypes.Result) error { return nil })
	require.ErrorIs(t, err, context.Canceled)
}
