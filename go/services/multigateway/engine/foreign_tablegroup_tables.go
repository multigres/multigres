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
	"fmt"
	"strings"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/sqltypes"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// alterForeignTableGroupStatement is the statement's name in its command tag
// and messages.
const alterForeignTableGroupStatement = "ALTER FOREIGN TABLEGROUP"

// ForeignTableGroupTables executes ALTER FOREIGN TABLEGROUP name ADD TABLES
// IN SCHEMA and DROP ALL TABLES: the catalog primary's
// AlterForeignTableGroupTables registers or deregisters the external
// database's tables as the tablegroup's members, in one catalog transaction.
// There is no operation to wait on; the statement returns once the members
// are written. Like the other tablegroup statements it needs a superuser and
// runs neither in a transaction block, a pipeline nor a read-only session.
type ForeignTableGroupTables struct {
	admin TableGroupAdmin
	sql   string
	name  string
	// schemas are ADD's schemas; empty for DROP ALL TABLES.
	schemas []string
	drop    bool
}

// NewForeignTableGroupTables returns the primitive for ALTER FOREIGN
// TABLEGROUP name ADD TABLES IN SCHEMA schemas.
func NewForeignTableGroupTables(admin TableGroupAdmin, sql, name string, schemas []string) *ForeignTableGroupTables {
	return &ForeignTableGroupTables{admin: admin, sql: sql, name: name, schemas: schemas}
}

// NewDropAllForeignTableGroupTables returns the primitive for ALTER FOREIGN
// TABLEGROUP name DROP ALL TABLES. It is a constructor of its own so that an
// ADD can never become a DROP by naming no schema.
func NewDropAllForeignTableGroupTables(admin TableGroupAdmin, sql, name string) *ForeignTableGroupTables {
	return &ForeignTableGroupTables{admin: admin, sql: sql, name: name, drop: true}
}

func (f *ForeignTableGroupTables) action() multipoolermanagerdatapb.ForeignTableGroupTablesAction {
	if f.drop {
		return multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_DROP
	}
	return multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_ADD
}

func (f *ForeignTableGroupTables) StreamExecute(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	_ []*ast.A_Const,
	info PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	if err := checkTableGroupSession(ctx, exec, conn, state, info.PlanEpoch, alterForeignTableGroupStatement, "alter", "foreign tablegroup"); err != nil {
		return err
	}
	var database, user string
	if conn != nil {
		database, user = conn.Database(), conn.User()
	}
	resp, err := f.admin.AlterForeignTableGroupTables(ctx, database, &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{
		Name: f.name, Action: f.action(), AllTables: f.drop, Schemata: f.schemas, CallerRole: user,
	})
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return tableGroupAdminError(err)
	}
	notices := make([]*mterrors.PgDiagnostic, 0, len(resp.GetNotices())+1)
	for _, msg := range resp.GetNotices() {
		notices = append(notices, mterrors.NewPgNotice("NOTICE", mterrors.PgSSSuccessfulCompletion, msg, ""))
	}
	notices = append(notices, f.summaryNotice(resp))
	return callback(ctx, &sqltypes.Result{Notices: notices, CommandTag: alterForeignTableGroupStatement})
}

// summaryNotice says what the statement changed.
func (f *ForeignTableGroupTables) summaryNotice(resp *multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse) *mterrors.PgDiagnostic {
	msg := fmt.Sprintf("added %d table(s) to foreign tablegroup %q", resp.GetAdded(), f.name)
	if f.drop {
		msg = fmt.Sprintf("removed %d table(s) from foreign tablegroup %q", resp.GetDropped(), f.name)
	}
	return mterrors.NewPgNotice("NOTICE", mterrors.PgSSSuccessfulCompletion, msg, "")
}

// PortalStreamExecute delegates: the statement takes no parameters.
func (f *ForeignTableGroupTables) PortalStreamExecute(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	_ *preparedstatement.PortalInfo,
	_ int32,
	_ bool,
	info PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	return f.StreamExecute(ctx, exec, conn, state, nil, PlanExecInfo{PlanEpoch: info.PlanEpoch}, callback)
}

// GetTableGroup returns the catalog shard's tablegroup, where the statement
// runs its session check and whose primary it calls.
func (f *ForeignTableGroupTables) GetTableGroup() string { return constants.DefaultTableGroup }

func (f *ForeignTableGroupTables) GetQuery() string { return f.sql }

func (f *ForeignTableGroupTables) String() string {
	if f.drop {
		return fmt.Sprintf("ForeignTableGroupTables(%s DROP ALL TABLES)", f.name)
	}
	return fmt.Sprintf("ForeignTableGroupTables(%s ADD TABLES IN SCHEMA %s)", f.name, strings.Join(f.schemas, ", "))
}

var _ Primitive = (*ForeignTableGroupTables)(nil)
