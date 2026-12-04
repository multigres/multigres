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

package manager

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// A foreign tablegroup's members are rows of multigres.tablegroup_table, as
// for any tablegroup: the external database's tables, placed in the
// tablegroup that serves them. ALTER FOREIGN TABLEGROUP ... ADD ALL TABLES
// registers them and DROP ALL TABLES deregisters them; neither touches the
// external database. Membership is all or nothing: ADD resolves the whole set
// (migration.ResolveSourceTables) and needs a tablegroup with no members, so
// a resync is DROP, then ADD.
//
// ADD dials the external database and resolves its tables before taking the
// catalog lock, then writes in one catalog transaction that checks again what
// the resolution assumed: the tablegroup is the same incarnation, still
// active and still has no members. Both are refused while a routing rule or
// an unfinished operation uses the tablegroup: an import reads the members
// as the tables it moves.

// maxForeignTableGroupMembers is the most tables a foreign tablegroup may
// have. Every table is a row in each routing snapshot the gateways load, at
// roughly 44 bytes each; this keeps a snapshot far below the gRPC message
// limit while allowing any database a single import is meant for.
const maxForeignTableGroupMembers = 10000

// foreignTablesResolveTimeout bounds dialing the external database and
// resolving its tables. The catalog write that follows has its own bound
// (tableGroupOpTimeout).
const foreignTablesResolveTimeout = 60 * time.Second

// maxNamedTables is how many tables an error or notice names before it only
// counts the rest.
const maxNamedTables = 20

// resolveSourceTables resolves an external database's tables. A variable so
// tests can answer for a database they do not dial.
var resolveSourceTables = migration.ResolveSourceTables

// selectForeignTableGroupSQL reads a tablegroup by name ($1) with its
// connection, if it is foreign, and its number of members.
const selectForeignTableGroupSQL = `SELECT tg.tablegroup_id, tg.state, coalesce(c.name, ''), coalesce(c.owner_role, ''),
	coalesce(c.conninfo::text, ''),
	(SELECT count(*) FROM multigres.tablegroup_table m WHERE m.tablegroup_id = tg.tablegroup_id)
FROM multigres.tablegroup tg
LEFT JOIN multigres.foreign_tablegroup f ON f.tablegroup_id = tg.tablegroup_id
LEFT JOIN multigres.connections c ON c.connection_id = f.connection_id
WHERE tg.name = $1`

// selectTableGroupForUpdateSQL locks a tablegroup row by name ($1).
const selectTableGroupForUpdateSQL = `SELECT tablegroup_id, state FROM multigres.tablegroup WHERE name = $1 FOR UPDATE`

// countTableGroupMembersSQL counts a tablegroup's ($1) tables.
const countTableGroupMembersSQL = `SELECT count(*) FROM multigres.tablegroup_table WHERE tablegroup_id = $1`

// countTableGroupRulesSQL counts the routing rules from or to a tablegroup ($1).
const countTableGroupRulesSQL = `SELECT count(*) FROM multigres.routing_rule WHERE from_tablegroup_id = $1 OR to_tablegroup_id = $1`

// selectTableGroupOperationSQL finds an unfinished operation that acts on a
// tablegroup ($1): one naming it as request->>'tablegroup_id'.
const selectTableGroupOperationSQL = `SELECT operation_id::text, kind FROM multigres.operation
WHERE (request->>'tablegroup_id')::bigint = $1 AND ` + unfinishedOperationSQL + `
ORDER BY created_at LIMIT 1`

// selectRegisteredTablesSQL finds which of the tables ($1 schemas, $2 names,
// pairwise) are already members of a tablegroup, and of which; at most one
// more than maxNamedTables.
var selectRegisteredTablesSQL = fmt.Sprintf(`SELECT t.schema_name, t.table_name, tg.name
FROM multigres.tablegroup_table t
JOIN multigres.tablegroup tg USING (tablegroup_id)
JOIN unnest($1::text[], $2::text[]) AS u(schema_name, table_name)
  ON u.schema_name = t.schema_name AND u.table_name = t.table_name
ORDER BY t.schema_name, t.table_name LIMIT %d`, maxNamedTables+1)

// insertTableGroupMembersSQL registers tables ($1 schemas, $2 names,
// pairwise) in a tablegroup ($3).
const insertTableGroupMembersSQL = `INSERT INTO multigres.tablegroup_table (schema_name, table_name, tablegroup_id)
SELECT schema_name, table_name, $3 FROM unnest($1::text[], $2::text[]) AS u(schema_name, table_name)`

// selectConnectionOwnerSQL reads the owner role of the connection that
// serves a foreign tablegroup ($1), empty when the connection has none.
const selectConnectionOwnerSQL = `SELECT coalesce(c.owner_role, '')
FROM multigres.foreign_tablegroup f
JOIN multigres.connections c ON c.connection_id = f.connection_id
WHERE f.tablegroup_id = $1`

// deleteTableGroupMembersSQL deregisters every table of a tablegroup ($1).
const deleteTableGroupMembersSQL = `WITH deleted AS (DELETE FROM multigres.tablegroup_table WHERE tablegroup_id = $1 RETURNING 1)
SELECT count(*) FROM deleted`

// AlterForeignTableGroupTables changes a foreign tablegroup's members. See
// the file comment and the RPC's proto comment for the contract.
func (pm *MultipoolerManager) AlterForeignTableGroupTables(ctx context.Context, req *multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest) (*multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse, error) {
	if err := pm.checkTableGroupWriter(ctx); err != nil {
		return nil, err
	}
	if err := validateTableGroupName(req.GetName()); err != nil {
		return nil, err
	}
	if !req.GetAllTables() || len(req.GetSchemas()) > 0 || len(req.GetTables()) > 0 {
		return nil, mterrors.WithCode(mterrors.NewFeatureNotSupported(
			"only ALL TABLES is supported for a foreign tablegroup's members"), mtrpcpb.Code_UNIMPLEMENTED)
	}
	switch req.GetAction() {
	case multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_ADD:
		return pm.addForeignTableGroupTables(ctx, req.GetName(), req.GetCallerRole())
	case multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_DROP:
		return pm.dropForeignTableGroupTables(ctx, req.GetName(), req.GetCallerRole())
	default:
		return nil, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "unknown action %v", req.GetAction())
	}
}

// foreignTableGroup is a foreign tablegroup as ADD reads it before resolving.
type foreignTableGroup struct {
	id         int64
	connection *backingconn.Conn
	connName   string
}

// addForeignTableGroupTables is ADD ALL TABLES.
func (pm *MultipoolerManager) addForeignTableGroupTables(ctx context.Context, name, callerRole string) (*multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse, error) {
	tg, err := pm.readForeignTableGroupForAdd(ctx, name, callerRole)
	if err != nil {
		return nil, err
	}

	resolveCtx, cancel := context.WithTimeout(ctx, foreignTablesResolveTimeout)
	resolved, err := resolveSourceTables(resolveCtx, tg.connection)
	cancel()
	if err != nil {
		var diag *mterrors.PgDiagnostic
		if errors.As(err, &diag) {
			return nil, mterrors.WithCode(diag, mtrpcpb.Code_UNIMPLEMENTED)
		}
		return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"cannot resolve the tables of foreign tablegroup %q over connection %q: %v", name, tg.connName, err)
	}
	if err := checkResolvedTables(name, tg.connName, resolved); err != nil {
		return nil, err
	}

	schemas := make([]string, len(resolved.Tables))
	tables := make([]string, len(resolved.Tables))
	for i, t := range resolved.Tables {
		schemas[i], tables[i] = t.Schema, t.Name
	}
	_, err = pm.writeCatalog(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		id, err := lockActiveForeignTableGroup(ctx, tx, name)
		if err != nil {
			return catalogNoSnapshotChange, err
		}
		if id != tg.id {
			return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_ABORTED,
				"tablegroup %q was dropped and created again while its tables were resolved; run the statement again", name)
		}
		if err := checkNoMembers(ctx, tx, name, id); err != nil {
			return catalogNoSnapshotChange, err
		}
		if err := checkTableGroupUnused(ctx, tx, name, id); err != nil {
			return catalogNoSnapshotChange, err
		}
		if err := checkTablesUnregistered(ctx, tx, schemas, tables); err != nil {
			return catalogNoSnapshotChange, err
		}
		if _, err := tx.QueryArgs(ctx, insertTableGroupMembersSQL, schemas, tables, id); err != nil {
			return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to register the tablegroup's tables")
		}
		// Placement is part of the snapshot, and where a table's queries go
		// once routing reads it.
		return catalogInvalidatesPlans, nil
	})
	if err != nil {
		return nil, err
	}
	pm.logger.InfoContext(ctx, "registered foreign tablegroup tables", "tablegroup", name, "tablegroup_id", tg.id,
		"tables", len(resolved.Tables), "schemas", resolved.Schemas)
	return &multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse{
		Added:       int64(len(resolved.Tables)),
		MemberCount: int64(len(resolved.Tables)),
		Notices:     addNotices(tg.connName, resolved),
	}, nil
}

// readForeignTableGroupForAdd reads what ADD resolves against, outside the
// catalog lock: the tablegroup must be an active foreign tablegroup with no
// members, whose connection the caller may use. The write checks the
// tablegroup again under the lock.
func (pm *MultipoolerManager) readForeignTableGroupForAdd(ctx context.Context, name, callerRole string) (*foreignTableGroup, error) {
	qs, err := pm.catalogQueryService()
	if err != nil {
		return nil, err
	}
	readCtx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()
	res, err := qs.QueryAdminArgs(readCtx, selectForeignTableGroupSQL, name)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read the tablegroup")
	}
	if len(res.Rows) == 0 {
		return nil, mterrors.Errorf(mtrpcpb.Code_NOT_FOUND, "tablegroup %q does not exist", name)
	}
	var id, members int64
	var state, connName, owner, conninfo string
	if err := executor.ScanRow(res.Rows[0], &id, &state, &connName, &owner, &conninfo, &members); err != nil {
		return nil, mterrors.Wrap(err, "failed to read the tablegroup")
	}
	if connName == "" {
		return nil, notForeignTableGroupError(name)
	}
	if err := checkActive(name, state); err != nil {
		return nil, err
	}
	if callerRole != "" && owner != "" {
		denied, err := qs.QueryAdminArgs(readCtx, migration.ConnectionUseDeniedSQL, callerRole, owner)
		if err != nil {
			return nil, mterrors.Wrap(err, "failed to check connection ownership")
		}
		if len(denied.Rows) > 0 {
			return nil, connectionUseDeniedError(name, callerRole)
		}
	}
	if members > 0 {
		return nil, hasMembersError(name, members)
	}
	conn, err := migration.ConnFromColumns(connName, conninfo)
	switch {
	case errors.Is(err, migration.ErrConnectionUnreadable):
		return nil, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, err.Error())
	case err != nil:
		return nil, errUnusableConnection("%s", err)
	}
	return &foreignTableGroup{id: id, connection: conn, connName: connName}, nil
}

// checkResolvedTables refuses a resolution ADD cannot register: a
// partitioned table, a partition of a table that is not in the set, no
// tables, or more than maxForeignTableGroupMembers. Partitioned tables are
// not supported yet, and a partition is never registered on its own, so a
// partition whose parent is not registered would leave its rows behind.
func checkResolvedTables(name, connName string, resolved *migration.SourceTables) error {
	var partitioned []string
	tables := make(map[string]bool, len(resolved.Tables))
	for _, t := range resolved.Tables {
		tables[t.QualifiedName()] = true
		if t.Partitioned {
			partitioned = append(partitioned, t.QualifiedName())
		}
	}
	if len(partitioned) > 0 {
		return mterrors.WithCode(mterrors.NewFeatureNotSupported(fmt.Sprintf(
			"foreign tablegroup %q cannot have partitioned tables: %s", name, nameSome(partitioned))), mtrpcpb.Code_UNIMPLEMENTED)
	}
	var parents, orphans []string
	for _, p := range resolved.Partitions {
		if tables[p.Parent] {
			continue
		}
		orphans = append(orphans, fmt.Sprintf("%s (of %s)", p.Name, p.Parent))
		if !slices.Contains(parents, p.Parent) {
			parents = append(parents, p.Parent)
		}
	}
	if len(orphans) > 0 {
		slices.Sort(parents)
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSFeatureNotSupported, fmt.Sprintf(
			"foreign tablegroup %q cannot have partitioned tables: the connection's role owns partitions of %s",
			name, nameSome(parents)), "")
		diag.Detail = "Partitions: " + nameSome(orphans) + "."
		return mterrors.WithCode(diag, mtrpcpb.Code_UNIMPLEMENTED)
	}
	if len(resolved.Tables) == 0 {
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
			fmt.Sprintf("connection %q finds no tables for foreign tablegroup %q", connName, name), "")
		diag.Detail = "Searched schemas: " + describeSchemas(resolved.Schemas) + "."
		diag.Hint = "ADD ALL TABLES registers the tables the connection's role owns in the schemas of its search_path."
		return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
	}
	if len(resolved.Tables) > maxForeignTableGroupMembers {
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSProgramLimitExceeded,
			fmt.Sprintf("connection %q finds %d tables for foreign tablegroup %q, more than the limit of %d",
				connName, len(resolved.Tables), name, maxForeignTableGroupMembers), "")
		return mterrors.WithCode(diag, mtrpcpb.Code_RESOURCE_EXHAUSTED)
	}
	return nil
}

// addNotices tells the client what ADD resolved from, and what it left out.
func addNotices(connName string, resolved *migration.SourceTables) []string {
	notices := []string{fmt.Sprintf("resolved the tables of connection %q in schemas %s", connName, describeSchemas(resolved.Schemas))}
	if n := len(resolved.NotOwned); n > 0 {
		notices = append(notices, fmt.Sprintf("skipped %d table(s) the connection's role does not own: %s", n, nameSome(resolved.NotOwned)))
	}
	return notices
}

// dropForeignTableGroupTables is DROP ALL TABLES. The caller must be able to
// use the tablegroup's connection, as for ADD and CREATE FOREIGN TABLEGROUP.
func (pm *MultipoolerManager) dropForeignTableGroupTables(ctx context.Context, name, callerRole string) (*multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse, error) {
	var dropped int64
	_, err := pm.writeCatalog(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		id, err := lockActiveForeignTableGroup(ctx, tx, name)
		if err != nil {
			return catalogNoSnapshotChange, err
		}
		if err := checkConnectionUse(ctx, tx, name, id, callerRole); err != nil {
			return catalogNoSnapshotChange, err
		}
		if err := checkTableGroupUnused(ctx, tx, name, id); err != nil {
			return catalogNoSnapshotChange, err
		}
		res, err := tx.QueryArgs(ctx, deleteTableGroupMembersSQL, id)
		if err != nil {
			return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to deregister the tablegroup's tables")
		}
		if err := executor.ScanSingleRow(res, &dropped); err != nil {
			return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read the deregistered table count")
		}
		if dropped == 0 {
			return catalogNoSnapshotChange, nil
		}
		return catalogInvalidatesPlans, nil
	})
	if err != nil {
		return nil, err
	}
	if dropped > 0 {
		pm.logger.InfoContext(ctx, "deregistered foreign tablegroup tables", "tablegroup", name, "tables", dropped)
	}
	return &multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse{Dropped: dropped}, nil
}

// lockActiveForeignTableGroup locks the named tablegroup's row and returns its
// id, refusing a tablegroup that does not exist, is managed, or is not
// active. The lock keeps a DROP FOREIGN TABLEGROUP from marking it dropping
// until the write ends; a drop counts the members under the same lock.
func lockActiveForeignTableGroup(ctx context.Context, tx executor.InternalTx, name string) (int64, error) {
	res, err := tx.QueryArgs(ctx, selectTableGroupForUpdateSQL, name)
	if err != nil {
		return 0, mterrors.Wrap(err, "failed to look up tablegroup")
	}
	if len(res.Rows) == 0 {
		return 0, mterrors.Errorf(mtrpcpb.Code_NOT_FOUND, "tablegroup %q does not exist", name)
	}
	var id int64
	var state string
	if err := executor.ScanRow(res.Rows[0], &id, &state); err != nil {
		return 0, mterrors.Wrap(err, "failed to read tablegroup row")
	}
	connection, err := tableGroupConnection(ctx, tx, id)
	if err != nil {
		return 0, err
	}
	if connection == "" {
		return 0, notForeignTableGroupError(name)
	}
	if err := checkActive(name, state); err != nil {
		return 0, err
	}
	return id, nil
}

// checkNoMembers refuses ADD on a tablegroup that already has members.
func checkNoMembers(ctx context.Context, tx executor.InternalTx, name string, id int64) error {
	res, err := tx.QueryArgs(ctx, countTableGroupMembersSQL, id)
	if err != nil {
		return mterrors.Wrap(err, "failed to count the tablegroup's tables")
	}
	var members int64
	if err := executor.ScanSingleRow(res, &members); err != nil {
		return mterrors.Wrap(err, "failed to read the tablegroup's table count")
	}
	if members > 0 {
		return hasMembersError(name, members)
	}
	return nil
}

// checkTableGroupUnused refuses a membership change while a routing rule or
// an unfinished operation uses the tablegroup. An import moves the members it
// was created with, and a rule serves them; changing them underneath either
// would leave tables the import neither copied nor routes.
func checkTableGroupUnused(ctx context.Context, tx executor.InternalTx, name string, id int64) error {
	res, err := tx.QueryArgs(ctx, countTableGroupRulesSQL, id)
	if err != nil {
		return mterrors.Wrap(err, "failed to count the tablegroup's routing rules")
	}
	var rules int64
	if err := executor.ScanSingleRow(res, &rules); err != nil {
		return mterrors.Wrap(err, "failed to read the tablegroup's routing rule count")
	}
	if rules > 0 {
		return inUseError(fmt.Sprintf("foreign tablegroup %q is the source or target of %d routing rule(s)", name, rules))
	}
	res, err = tx.QueryArgs(ctx, selectTableGroupOperationSQL, id)
	if err != nil {
		return mterrors.Wrap(err, "failed to look up the tablegroup's operations")
	}
	if len(res.Rows) > 0 {
		var opID, kind string
		if err := executor.ScanRow(res.Rows[0], &opID, &kind); err != nil {
			return mterrors.Wrap(err, "failed to read the tablegroup's operation")
		}
		return inUseError(fmt.Sprintf("foreign tablegroup %q is in use by unfinished %s operation %s", name, kind, opID))
	}
	return nil
}

// checkTablesUnregistered refuses tables that are already members of a
// tablegroup: a table is a member of one tablegroup at a time.
func checkTablesUnregistered(ctx context.Context, tx executor.InternalTx, schemas, tables []string) error {
	res, err := tx.QueryArgs(ctx, selectRegisteredTablesSQL, schemas, tables)
	if err != nil {
		return mterrors.Wrap(err, "failed to look up registered tables")
	}
	if len(res.Rows) == 0 {
		return nil
	}
	var named []string
	for i, row := range res.Rows {
		if i == maxNamedTables {
			named = append(named, "...")
			break
		}
		var schema, table, tableGroup string
		if err := executor.ScanRow(row, &schema, &table, &tableGroup); err != nil {
			return mterrors.Wrap(err, "failed to read a registered table")
		}
		named = append(named, fmt.Sprintf("%s.%s (in %q)", schema, table, tableGroup))
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSDuplicateObject,
		"tables are already members of another tablegroup: "+strings.Join(named, ", "), "")
	diag.Detail = "A table is a member of one tablegroup at a time."
	return mterrors.WithCode(diag, mtrpcpb.Code_ALREADY_EXISTS)
}

// checkActive refuses a tablegroup that is still being created or is being
// dropped.
func checkActive(name, state string) error {
	switch state {
	case tableGroupStateActive:
		return nil
	case tableGroupStateCreating:
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "foreign tablegroup %q is still being created", name)
	case tableGroupStateDropping:
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "foreign tablegroup %q is being dropped", name)
	default:
		return mterrors.Errorf(mtrpcpb.Code_INTERNAL, "tablegroup %q has unknown state %q", name, state)
	}
}

// notForeignTableGroupError refuses ALTER FOREIGN TABLEGROUP on a managed
// tablegroup with wrong_object_type, as DROP FOREIGN TABLEGROUP does.
func notForeignTableGroupError(name string) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSWrongObjectType,
		fmt.Sprintf("tablegroup %q is not a foreign tablegroup", name), "")
	return mterrors.WithCode(diag, mtrpcpb.Code_INVALID_ARGUMENT)
}

// hasMembersError refuses ADD on a tablegroup that already has members.
func hasMembersError(name string, members int64) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		fmt.Sprintf("foreign tablegroup %q already has %d table(s)", name, members), "")
	diag.Hint = fmt.Sprintf("To register the external database's tables again, run ALTER FOREIGN TABLEGROUP %s DROP ALL TABLES, then ADD ALL TABLES.",
		ast.QuoteIdentifier(name))
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// checkConnectionUse refuses callerRole when it may not use the connection
// that serves foreign tablegroup id, as readForeignTableGroupForAdd does
// before ADD resolves. It is skipped when either role is empty.
func checkConnectionUse(ctx context.Context, tx executor.InternalTx, name string, id int64, callerRole string) error {
	if callerRole == "" {
		return nil
	}
	res, err := tx.QueryArgs(ctx, selectConnectionOwnerSQL, id)
	if err != nil {
		return mterrors.Wrap(err, "failed to read the tablegroup's connection")
	}
	var owner string
	if len(res.Rows) > 0 {
		if err := executor.ScanRow(res.Rows[0], &owner); err != nil {
			return mterrors.Wrap(err, "failed to read the tablegroup's connection")
		}
	}
	if owner == "" {
		return nil
	}
	denied, err := tx.QueryArgs(ctx, migration.ConnectionUseDeniedSQL, callerRole, owner)
	if err != nil {
		return mterrors.Wrap(err, "failed to check connection ownership")
	}
	if len(denied.Rows) > 0 {
		return connectionUseDeniedError(name, callerRole)
	}
	return nil
}

// connectionUseDeniedError refuses a caller that may not use a foreign
// tablegroup's connection. Like CREATE FOREIGN TABLEGROUP, which reports such
// a connection as not existing, it does not name the connection.
func connectionUseDeniedError(name, callerRole string) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSInsufficientPrivilege,
		fmt.Sprintf("permission denied for foreign tablegroup %q", name), "")
	diag.Detail = fmt.Sprintf("Role %q may not use the connection that serves it.", callerRole)
	return mterrors.WithCode(diag, mtrpcpb.Code_PERMISSION_DENIED)
}

// inUseError refuses a membership change while a rule or an operation uses
// the tablegroup.
func inUseError(message string) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectInUse, message, "")
	diag.Detail = "A foreign tablegroup's tables cannot change while a migration uses them."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// dropMembersHint is the hint for a DROP FOREIGN TABLEGROUP refused because
// the tablegroup has members.
func dropMembersHint(name string) string {
	return fmt.Sprintf("Run ALTER FOREIGN TABLEGROUP %s DROP ALL TABLES first; the external database's tables are not touched.",
		ast.QuoteIdentifier(name))
}

// nameSome names up to maxNamedTables of names and counts the rest.
func nameSome(names []string) string {
	if len(names) <= maxNamedTables {
		return strings.Join(names, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(names[:maxNamedTables], ", "), len(names)-maxNamedTables)
}

// describeSchemas lists schemas for a message.
func describeSchemas(schemas []string) string {
	if len(schemas) == 0 {
		return "(none)"
	}
	return strings.Join(schemas, ", ")
}
