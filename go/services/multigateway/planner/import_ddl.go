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

package planner

import (
	"fmt"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// A migration imports a foreign tablegroup's tables with logical replication,
// which carries rows but not schema changes. From CREATE MIGRATION until DROP
// MIGRATION, the gateway therefore refuses statements that change the
// database's schema: the import's catalog operation is in the sharding catalog
// snapshot (see shardingcatalogpb.Snapshot.operations), and a statement that
// changes the schema is refused while the snapshot has one.
//
// It also refuses statements that change roles. During an import a role must
// be the same in two places: on the default tablegroup, where the gateway
// authenticates the client, and on the source, where the source's pooler
// connects as the client's role. A role statement reaches only one of them,
// and nothing copies it to the other, so a new role could not log in, or a
// changed password would still be accepted. A cancelled import leaves its source
// the home tablegroup, so role changes stay refused until the home is the
// default tablegroup again: when the foreign tablegroup is dropped, or an
// import from it switches to its target.
//
// Temporary objects last only for their session, so creating and dropping them
// is allowed. A DROP does not say whether what it names is temporary: see
// tempDrop.
//
// The checks are best effort. The gateway sees an import only once its
// snapshot has caught up with the CREATE MIGRATION, and a statement that
// changes the schema or a role from inside a function, a procedure or a DO
// block is not seen. Neither is a change made on the source directly.

// CatalogSource gives the current sharding catalog snapshot of a database: the
// gateway's sharding catalog cache.
type CatalogSource interface {
	// Snapshot returns the database's current snapshot, or nil when none has
	// been fetched yet.
	Snapshot(database string) *shardingcatalog.Snapshot
}

// SetShardingCatalog sets the snapshots that tell the planner a migration is
// importing into a database, and so turns on the refusal of schema changes
// during an import. Must be called before connections are accepted.
func (p *Planner) SetShardingCatalog(catalog CatalogSource) {
	p.catalog = catalog
}

// checkImportDDL refuses stmt when it changes a role, or the schema of
// database, while a migration imports into it, and when it changes a role while
// the home is not the default tablegroup. For a DROP that may run
// because it can only drop temporary objects, it returns the statement to run
// in place of stmt (see tempDrop).
func (p *Planner) checkImportDDL(stmt ast.Stmt, database string, state *handler.MultigatewayConnectionState) (*ast.DropStmt, error) {
	if p.catalog == nil {
		return nil, nil
	}
	roles := changesRoles(stmt)
	if !roles && !changesSchema(stmt) {
		return nil, nil
	}
	snap := p.catalog.Snapshot(database)
	if snap == nil {
		return nil, nil
	}
	ops := snap.Operations()
	if len(ops) == 0 {
		if home := snap.Home().Name(); roles && home != constants.DefaultTableGroup {
			return nil, roleChangeAwayFromDefault(home)
		}
		return nil, nil
	}
	if roles {
		return nil, roleChangeDuringImport(ops[0].ID())
	}
	if drop, ok := stmt.(*ast.DropStmt); ok {
		if temp := tempDrop(drop, state != nil && state.HasTempTableReservation()); temp != nil {
			return temp, nil
		}
		return nil, dropDuringImport(ops[0].ID(), drop)
	}
	return nil, importInProgress(ops[0].ID())
}

// tempSchema is the schema that names the session's temporary objects.
const tempSchema = "pg_temp"

// tempDropTypes are the kinds of object that CREATE TEMP makes.
var tempDropTypes = map[ast.ObjectType]bool{
	ast.OBJECT_TABLE:    true,
	ast.OBJECT_VIEW:     true,
	ast.OBJECT_SEQUENCE: true,
}

// tempDrop returns drop with every name qualified with pg_temp, so that it can
// drop only the session's temporary objects, or nil when drop must be refused
// during an import.
//
// The gateway does not know which names are temporary. In a session that has
// created temporary objects (hasTemp, which stays set when they are dropped)
// an unqualified name may be one, and is qualified: if it is not temporary,
// PostgreSQL finds nothing by that name and the statement fails. With IF
// EXISTS it would instead skip a permanent object and succeed, so there every
// name must already say pg_temp.
func tempDrop(drop *ast.DropStmt, hasTemp bool) *ast.DropStmt {
	if !tempDropTypes[drop.RemoveType] || drop.Objects == nil {
		return nil
	}
	out := ast.CloneRefOfDropStmt(drop)
	for _, object := range out.Objects.Items {
		name, ok := object.(*ast.NodeList)
		if !ok || name == nil {
			return nil
		}
		switch name.Len() {
		case 1:
			if !hasTemp || drop.MissingOk {
				return nil
			}
			name.Items = append([]ast.Node{ast.NewString(tempSchema)}, name.Items...)
		case 2:
			if schema, ok := name.Items[0].(*ast.String); !ok || schema.SVal != tempSchema {
				return nil
			}
		default:
			return nil
		}
	}
	return out
}

// dropDuringImport is the error for a DROP while import operationID is in
// progress. Its hint tells how to drop a temporary object.
func dropDuringImport(operationID string, drop *ast.DropStmt) error {
	diag := importInProgress(operationID)
	if tempDropTypes[drop.RemoveType] {
		diag.Hint += " To drop a temporary object, qualify its name with " + tempSchema + "."
	}
	return diag
}

// roleChangeDuringImport is the error for a role change while import
// operationID is in progress.
func roleChangeDuringImport(operationID string) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		"role changes are not allowed while a migration imports into this database", "")
	diag.Detail = fmt.Sprintf("Import %s is in progress, and a role must stay the same on the default tablegroup and on the import's source.", operationID)
	diag.Hint = "Run the statement once the import has switched to its target and the migration is dropped."
	return diag
}

// roleChangeAwayFromDefault is the error for a role change while home, not the
// default tablegroup, is the home tablegroup and no import is in progress.
func roleChangeAwayFromDefault(home string) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		fmt.Sprintf("role changes are not allowed while tablegroup %q serves this database", home), "")
	diag.Detail = "Clients log in against the default tablegroup, and a role must stay the same on both."
	diag.Hint = fmt.Sprintf("Import the tablegroup and complete the migration, or drop it with DROP FOREIGN TABLEGROUP %s.", ast.QuoteIdentifier(home))
	return diag
}

// changesRoles reports whether stmt creates, changes, renames or drops a role,
// or changes a role's memberships or settings. SET ROLE changes only the
// session, and is not one of them.
func changesRoles(stmt ast.Stmt) bool {
	if s, ok := stmt.(*ast.RenameStmt); ok {
		return s.RenameType == ast.OBJECT_ROLE
	}
	switch stmt.NodeTag() {
	case ast.T_CreateRoleStmt, ast.T_AlterRoleStmt, ast.T_AlterRoleSetStmt,
		ast.T_DropRoleStmt, ast.T_GrantRoleStmt:
		return true
	}
	return false
}

// importInProgress is the error for a schema change while import operationID
// is in progress.
func importInProgress(operationID string) *mterrors.PgDiagnostic {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		"schema changes are not allowed while a migration imports into this database", "")
	diag.Detail = fmt.Sprintf("Import %s is in progress, and its replication does not carry schema changes.", operationID)
	diag.Hint = "Run the statement once the migration is dropped, or cancel the migration with DROP MIGRATION ... FORCE."
	return diag
}

// changesSchema reports whether stmt may change the database's schema. It
// lists the statements that do not: queries and data changes, session and
// transaction control, maintenance, roles (which are not part of a database's
// schema), Multigres's own migration, connection and tablegroup statements,
// and temporary objects, which last only for their session. Every other
// statement is taken to change the schema. Roles are checked apart, by
// changesRoles.
func changesSchema(stmt ast.Stmt) bool {
	switch s := stmt.(type) {
	case *ast.SelectStmt:
		into := s.LeafIntoClause()
		return into != nil && !isTempRel(into.Rel)
	case *ast.CreateTableAsStmt:
		return s.Into == nil || !isTempRel(s.Into.Rel)
	case *ast.CreateStmt:
		return !isTempRel(s.Relation)
	case *ast.CreateSeqStmt:
		return !isTempRel(s.Sequence)
	case *ast.ViewStmt:
		return !isTempRel(s.View)
	case *ast.ExplainStmt:
		// EXPLAIN ANALYZE runs its statement: CREATE TABLE AS among them.
		inner, ok := s.Query.(ast.Stmt)
		return ok && changesSchema(inner)
	case *ast.DropStmt:
		return s.RemoveType != ast.OBJECT_TABLEGROUP && s.RemoveType != ast.OBJECT_FOREIGN_TABLEGROUP
	}
	switch stmt.NodeTag() {
	case ast.T_InsertStmt, ast.T_UpdateStmt, ast.T_DeleteStmt, ast.T_MergeStmt,
		ast.T_SetOperationStmt, ast.T_CopyStmt, ast.T_TruncateStmt,
		ast.T_TransactionStmt, ast.T_VariableSetStmt, ast.T_VariableShowStmt,
		ast.T_ConstraintsSetStmt, ast.T_DiscardStmt,
		ast.T_PrepareStmt, ast.T_ExecuteStmt, ast.T_DeallocateStmt,
		ast.T_DeclareCursorStmt, ast.T_FetchStmt, ast.T_ClosePortalStmt,
		ast.T_ListenStmt, ast.T_UnlistenStmt, ast.T_NotifyStmt, ast.T_LockStmt,
		ast.T_CallStmt, ast.T_DoStmt, ast.T_LoadStmt,
		ast.T_CheckPointStmt, ast.T_VacuumStmt, ast.T_ClusterStmt, ast.T_ReindexStmt,
		ast.T_RefreshMatViewStmt,
		ast.T_CreateRoleStmt, ast.T_AlterRoleStmt, ast.T_AlterRoleSetStmt,
		ast.T_DropRoleStmt, ast.T_GrantRoleStmt,
		ast.T_CreateConnectionStmt, ast.T_DropConnectionStmt, ast.T_ShowConnectionsStmt,
		ast.T_CreateMigrationStmt, ast.T_AlterMigrationStmt, ast.T_DropMigrationStmt,
		ast.T_CreateTableGroupStmt, ast.T_AlterTableGroupStmt,
		ast.T_CreateForeignTableGroupStmt, ast.T_AlterForeignTableGroupStmt:
		return false
	}
	return true
}

// isTempRel reports whether rel names a temporary relation.
func isTempRel(rel *ast.RangeVar) bool {
	return rel != nil && rel.RelPersistence == ast.RELPERSISTENCE_TEMP
}
