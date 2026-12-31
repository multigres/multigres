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

package manager

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// ============================================================================
// Import operations (catalog shard only)
//
// An import moves a database from an external PostgreSQL, wrapped as a
// foreign tablegroup, into Multigres. Its catalog side is a
// multigres.operation row of kind import.
//
// The migrator drives an import (see package migration). It creates the
// operation together with its own migration row, and cancels it together with
// the removal of that row, each in one catalog write: the migrator passes the
// write of its own rows in, so both sides commit or roll back together. They
// can, because the import's target is the default tablegroup, whose primary
// is the catalog primary: the migration rows and the catalog rows are in one
// database.
//
// An import's tables are the foreign tablegroup's tables, which ALTER FOREIGN
// TABLEGROUP ... ADD TABLES IN SCHEMA registered. They stay members of the
// source while the import runs.
//
// While an import runs, its source is the database's home tablegroup (see
// home_tablegroup.go): the write that creates the import moves the home there,
// so the gateway sends the source every statement no table places elsewhere,
// and only the switch to its target moves the home back. Cancelling the import
// leaves the home at the source: its tables are still the source's, so
// everything else the application uses must stay there too. The same source can
// be imported again from there; dropping it makes the default tablegroup the
// home (see dropTableGroupTx). The default tablegroup must hold no application table when the import is created (see
// checkImportMovesHome), so moving the home needs no drain first.
//
// The same write raises the operation's admission fence on the default
// tablegroup, and cancelling the import deletes it. So a gateway that still
// routes by the old home is refused there (MTF02) and plans the statement
// again, and nothing but replication writes to the copy. The fence leaves the
// default tablegroup serving: a login reads its credentials there, which a
// fence lets through. The setup waits until the fence has drained the default
// tablegroup before it copies anything (see FenceImportTarget).
//
// The switch to the target, which must lift the fence, and anything after it,
// are not written here.
// ============================================================================

// importOperationKind is the multigres.operation kind of an import.
const importOperationKind = "import"

// importStatePreparing is the state an import operation is created in and
// keeps until it first switches to its target.
const importStatePreparing = "preparing"

// importOperationRequest is the JSON stored in multigres.operation.request for
// an import. Like an operation of every kind, it names the tablegroup it acts
// on by catalog id, as tablegroup_id: for an import, that is the foreign
// tablegroup it reads from. So a second operation on the source, such as a
// second import from it, is refused while this one is unfinished (see
// checkImportTableGroupsUnused).
type importOperationRequest struct {
	TableGroupID int64  `json:"tablegroup_id"`
	Name         string `json:"name"`
	// Target is the tablegroup the import moves the source's data into.
	Target string `json:"target"`
	// MigrationID is the id of the migrator's multigres.migration row that
	// drives the import. That row records the operation's id in turn.
	MigrationID int64 `json:"migration_id"`
}

// importSource is a foreign tablegroup an import may read from.
type importSource struct {
	tablegroupID   int64
	name           string
	connectionID   int64
	connectionName string
}

const (
	// selectImportSourceSQL reads a tablegroup by name ($1) with the
	// connection that serves it when it is foreign; both are NULL for a
	// managed tablegroup.
	selectImportSourceSQL = `SELECT t.tablegroup_id, t.state, c.connection_id, c.name
FROM multigres.tablegroup t
LEFT JOIN multigres.foreign_tablegroup f ON f.tablegroup_id = t.tablegroup_id
LEFT JOIN multigres.connections c ON c.connection_id = f.connection_id
WHERE t.name = $1`

	// selectImportSourceTablesSQL reads the tables of a tablegroup ($1).
	selectImportSourceTablesSQL = `SELECT schema_name, table_name FROM multigres.tablegroup_table
WHERE tablegroup_id = $1 ORDER BY schema_name, table_name`

	// selectImportSourceSelectorsSQL reads a foreign tablegroup's ($1)
	// selectors, in the order they were stored, a NULL name as empty.
	selectImportSourceSelectorsSQL = `SELECT kind, coalesce(schema_name, ''), coalesce(table_name, '')
FROM multigres.foreign_tablegroup_selector WHERE tablegroup_id = $1 ORDER BY selector_id`

	// selectImportSourceShardsSQL reads every shard of a tablegroup ($1).
	selectImportSourceShardsSQL = `SELECT shard_name, state FROM multigres.shard WHERE tablegroup_id = $1 ORDER BY shard_name`

	insertImportOperationSQL = `INSERT INTO multigres.operation (operation_id, kind, state, request)
VALUES ($1::uuid, $2, $3, $4::jsonb)`

	// selectImportOperationSQL locks an operation ($1) until the writing
	// transaction ends.
	selectImportOperationSQL = `SELECT kind, state FROM multigres.operation WHERE operation_id = $1::uuid FOR UPDATE`

	// selectTableGroupIDSQL reads a tablegroup's catalog id by name ($1).
	selectTableGroupIDSQL = `SELECT tablegroup_id FROM multigres.tablegroup WHERE name = $1`

	// selectDefaultApplicationTablesSQL reads the names of the relations with
	// rows (tables, foreign tables and materialized views) in the default
	// tablegroup's database that are neither the system's, nor Multigres's, nor
	// an extension's, up to one more than maxNamedDefaultTables. Partitions
	// are left out: their parent is named.
	selectDefaultApplicationTablesSQL = `SELECT format('%I.%I', n.nspname, c.relname)
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p', 'f', 'm') AND NOT c.relispartition
  AND n.nspname NOT IN ('information_schema', 'multigres') AND n.nspname !~ '^pg_'
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
    WHERE d.classid = 'pg_catalog.pg_class'::regclass AND d.objid = c.oid
      AND d.refclassid = 'pg_catalog.pg_extension'::regclass AND d.deptype = 'e')
ORDER BY 1 LIMIT 11`

	failImportOperationSQL = `UPDATE multigres.operation SET state = $2, last_error = $3, updated_at = now()
WHERE operation_id = $1::uuid`
)

// readImportSource reads the foreign tablegroup name for an import and checks
// that it can be one: it exists, it is foreign (it has a
// multigres.foreign_tablegroup row), it is active, and it has exactly one
// shard, 0-inf, which is active. The errors carry the SQLSTATE a SQL client
// sees: undefined_object for a missing tablegroup, feature_not_supported for a
// managed one (a migration from a managed tablegroup is not supported yet),
// and object_not_in_prerequisite_state for one that is not ready.
func readImportSource(ctx context.Context, tx executor.InternalTx, name string) (importSource, error) {
	result, err := tx.QueryArgs(ctx, selectImportSourceSQL, name)
	if err != nil {
		return importSource{}, mterrors.Wrap(err, "failed to read the migration source")
	}
	if len(result.Rows) == 0 {
		return importSource{}, mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedObject,
			fmt.Sprintf("tablegroup %q does not exist", name), ""), mtrpcpb.Code_NOT_FOUND)
	}
	var src importSource
	var state string
	var connectionID *int64
	var connectionName *string
	if err := executor.ScanRow(result.Rows[0], &src.tablegroupID, &state, &connectionID, &connectionName); err != nil {
		return importSource{}, mterrors.Wrap(err, "failed to read the migration source")
	}
	src.name = name
	if connectionID == nil || connectionName == nil {
		return importSource{}, mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSFeatureNotSupported,
			fmt.Sprintf("migrating from tablegroup %q is not supported: it is not a foreign tablegroup", name),
			"A migration source must be a foreign tablegroup, created with CREATE FOREIGN TABLEGROUP ... CONNECTION."),
			mtrpcpb.Code_UNIMPLEMENTED)
	}
	src.connectionID, src.connectionName = *connectionID, *connectionName
	if state != tableGroupStateActive {
		return importSource{}, notReadyImportSource(fmt.Sprintf("foreign tablegroup %q is %s, not active", name, state))
	}

	result, err = tx.QueryArgs(ctx, selectImportSourceShardsSQL, src.tablegroupID)
	if err != nil {
		return importSource{}, mterrors.Wrap(err, "failed to read the migration source's shards")
	}
	if len(result.Rows) != 1 {
		return importSource{}, notReadyImportSource(fmt.Sprintf(
			"foreign tablegroup %q has %d shards, not the one shard %s", name, len(result.Rows), constants.DefaultShard))
	}
	var shard, shardState string
	if err := executor.ScanRow(result.Rows[0], &shard, &shardState); err != nil {
		return importSource{}, mterrors.Wrap(err, "failed to read the migration source's shards")
	}
	if shard != constants.DefaultShard {
		return importSource{}, notReadyImportSource(fmt.Sprintf(
			"foreign tablegroup %q has the shard %s, not %s", name, shard, constants.DefaultShard))
	}
	if shardState != tableGroupStateActive {
		return importSource{}, notReadyImportSource(fmt.Sprintf(
			"shard %s of foreign tablegroup %q is %s, not active", shard, name, shardState))
	}
	return src, nil
}

// readImportSourceTables reads the tables of the import source src, as
// "schema.table", sorted.
func readImportSourceTables(ctx context.Context, tx executor.InternalTx, src importSource) ([]string, error) {
	result, err := tx.QueryArgs(ctx, selectImportSourceTablesSQL, src.tablegroupID)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read the migration source's tables")
	}
	tables := make([]string, 0, len(result.Rows))
	for _, row := range result.Rows {
		var schema, name string
		if err := executor.ScanRow(row, &schema, &name); err != nil {
			return nil, mterrors.Wrap(err, "failed to read the migration source's tables")
		}
		tables = append(tables, schema+"."+name)
	}
	return tables, nil
}

// readImportSourceSelectors reads the selectors of the import source src, in
// the order ADD stored them, refusing one this binary does not understand.
func readImportSourceSelectors(ctx context.Context, tx executor.InternalTx, src importSource) ([]migration.TableSelector, error) {
	result, err := tx.QueryArgs(ctx, selectImportSourceSelectorsSQL, src.tablegroupID)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read the migration source's table selectors")
	}
	selectors := make([]migration.TableSelector, 0, len(result.Rows))
	for _, row := range result.Rows {
		var kind, schema, table string
		if err := executor.ScanRow(row, &kind, &schema, &table); err != nil {
			return nil, mterrors.Wrap(err, "failed to read the migration source's table selectors")
		}
		sel := migration.TableSelector{Kind: migration.TableSelectorKind(kind), Schema: schema, Table: table}
		if err := sel.Validate(); err != nil {
			return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "foreign tablegroup %q has an invalid table selector: %v", src.name, err)
		}
		selectors = append(selectors, sel)
	}
	return selectors, nil
}

// checkImportTablesUnchanged refuses an import whose tables are not exactly
// the tables of its source src, members: the migrator resolved its tables
// from the source's tables, and ALTER FOREIGN TABLEGROUP changed them since.
// Both lists are sorted here: members come in the database collation's order,
// which need not be Go's byte order.
func checkImportTablesUnchanged(src importSource, tables, members []string) error {
	want := slices.Clone(tables)
	slices.Sort(want)
	want = slices.Compact(want)
	have := slices.Clone(members)
	slices.Sort(have)
	if slices.Equal(want, have) {
		return nil
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		fmt.Sprintf("the tables of foreign tablegroup %q changed while the migration was being created", src.name), "")
	diag.Hint = "Run CREATE MIGRATION again."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// maxNamedDefaultTables is how many of the default tablegroup's tables
// checkImportMovesHome names (selectDefaultApplicationTablesSQL reads one
// more).
const maxNamedDefaultTables = 10

// checkImportMovesHome refuses an import unless the database's home can be its
// source, the tablegroup with catalog id sourceID: the home must be the default
// tablegroup, or already the source, where an earlier import that was
// cancelled left it, and the default tablegroup must hold no application table. The gateway sends a statement on
// a table the catalog does not place to the home, so the tables default holds
// could no longer be reached while the import runs.
func checkImportMovesHome(ctx context.Context, tx executor.InternalTx, sourceID int64) error {
	result, err := tx.QueryArgs(ctx, snapshotHomeQuery)
	if err != nil {
		return mterrors.Wrap(err, "failed to read the home tablegroup")
	}
	var home int64
	if len(result.Rows) != 1 {
		return mterrors.Errorf(mtrpcpb.Code_INTERNAL, "read %d rows for the home tablegroup, not one", len(result.Rows))
	}
	if err := executor.ScanRow(result.Rows[0], &home); err != nil {
		return mterrors.Wrap(err, "failed to read the home tablegroup")
	}
	if home != 0 && home != sourceID {
		return mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
			"another tablegroup is the database's home tablegroup",
			"A cancelled import leaves its foreign tablegroup the home. Import from that tablegroup, or drop it first."),
			mtrpcpb.Code_FAILED_PRECONDITION)
	}

	result, err = tx.QueryArgs(ctx, selectDefaultApplicationTablesSQL)
	if err != nil {
		return mterrors.Wrap(err, "failed to read the migration target's tables")
	}
	if len(result.Rows) == 0 {
		return nil
	}
	names := make([]string, 0, len(result.Rows))
	for _, row := range result.Rows {
		var name string
		if err := executor.ScanRow(row, &name); err != nil {
			return mterrors.Wrap(err, "failed to read the migration target's tables")
		}
		names = append(names, name)
	}
	more := ""
	if len(names) > maxNamedDefaultTables {
		names, more = names[:maxNamedDefaultTables], " and others"
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		fmt.Sprintf("the %s tablegroup already has tables", constants.DefaultTableGroup),
		fmt.Sprintf("Tables: %s%s. They could not be reached while the import runs, because the gateway then serves the source.",
			strings.Join(names, ", "), more))
	diag.Hint = "Import into a database without tables of its own."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// notReadyImportSource is the error for a foreign tablegroup that cannot be
// imported from yet, or no longer can.
func notReadyImportSource(message string) error {
	return mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState, message, ""),
		mtrpcpb.Code_FAILED_PRECONDITION)
}

// ResolveImportSource returns the connection that serves the foreign
// tablegroup source and its tables, checking that an import can read from it
// (see readImportSource). It reads the catalog and writes nothing;
// CreateImport checks the source and its tables again. Only the catalog
// primary answers, so the answer is never older than a write the caller made.
func (pm *MultipoolerManager) ResolveImportSource(ctx context.Context, source string) (migration.ImportSource, error) {
	if err := pm.checkCatalogShard(); err != nil {
		return migration.ImportSource{}, err
	}
	if err := pm.checkCatalogPrimary(ctx); err != nil {
		return migration.ImportSource{}, mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}
	qs, err := pm.catalogQueryService()
	if err != nil {
		return migration.ImportSource{}, err
	}
	execCtx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()
	generation := pm.catalog.beginRead()
	tx, err := qs.BeginAdmin(execCtx)
	if err != nil {
		return migration.ImportSource{}, mterrors.Wrap(err, "failed to begin catalog transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()
	src, err := readImportSource(execCtx, tx, source)
	if err != nil {
		return migration.ImportSource{}, err
	}
	tables, err := readImportSourceTables(execCtx, tx, src)
	if err != nil {
		return migration.ImportSource{}, err
	}
	selectors, err := readImportSourceSelectors(execCtx, tx, src)
	if err != nil {
		return migration.ImportSource{}, err
	}
	// The caller reads the source because of this answer, so it is given only
	// durable state (see catalogStore). The read is done, so end the
	// transaction rather than hold its connection through the wait.
	_ = tx.Rollback(ctx)
	if _, err := pm.catalog.awaitDurable(execCtx, generation); err != nil {
		return migration.ImportSource{}, err
	}
	return migration.ImportSource{ConnectionName: src.connectionName, Tables: tables, Selectors: selectors}, nil
}

// importCreation is a request to create an import operation.
type importCreation struct {
	operationID string
	// source is the foreign tablegroup the import reads from.
	source string
	// connectionID is the connection the caller resolved the source to. The
	// write fails if the source is no longer served by it.
	connectionID int64
	// migrationID is the migrator's migration row that drives the import.
	migrationID int64
	// tables are the tables the import imports, as "schema.table": the
	// migrator's own list, which it stores with its migration row. The write
	// fails unless they are still exactly the source's tables.
	tables []string
}

// CreateImport creates, in one catalog write, the import operation
// operationID of the foreign tablegroup source into the default tablegroup,
// makes source the database's home tablegroup, fences the default tablegroup
// for the operation, and runs write in the same transaction: the migrator's own
// record of the import. Nothing changes unless all of it commits.
//
// connectionID is the connection the caller resolved source to (see
// ResolveImportSource); the write fails if source is no longer an import
// source served by it. It is refused while another unfinished operation acts
// on either tablegroup (see checkImportTableGroupsUnused), and when the home
// cannot move (see checkImportMovesHome).
func (pm *MultipoolerManager) CreateImport(ctx context.Context, operationID, source string, connectionID, migrationID int64, tables []string, write func(context.Context, executor.InternalTx) error) error {
	creation := importCreation{operationID: operationID, source: source, connectionID: connectionID, migrationID: migrationID, tables: tables}
	versions, err := pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, next int64) (catalogChange, error) {
		change, err := createImportOperation(ctx, tx, next, creation)
		if err != nil {
			return catalogNoSnapshotChange, err
		}
		if err := write(ctx, tx); err != nil {
			return catalogNoSnapshotChange, err
		}
		return change, nil
	})
	if err != nil {
		return err
	}
	pm.logger.InfoContext(ctx, "import created",
		"operation_id", operationID, "source", source, "migration_id", migrationID,
		"routing_version", versions.routingVersion)
	pm.applyImportFence(ctx, versions.routingVersion)
	return nil
}

// importFenceApplyTimeout bounds how long creating or cancelling an import
// waits for this pooler to apply the change of its fence.
const importFenceApplyTimeout = 5 * time.Second

// applyImportFence makes this pooler, the primary of the default tablegroup's
// one shard, read the fences of a catalog write at version now, rather than at
// its next periodic read. Best effort: the import's setup waits for the fence
// anyway, and a lifted fence is noticed at the next read.
func (pm *MultipoolerManager) applyImportFence(ctx context.Context, version int64) {
	if !pm.fenceGateEnabled {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, importFenceApplyTimeout)
	defer cancel()
	if _, _, err := pm.refreshCatalog(ctx, version, 0); err != nil {
		pm.logger.InfoContext(ctx, "failed to apply an import's fence change; it applies at the next read", "error", err)
	}
}

// importFenceStore is the catalog's fenceStore, except that raising takes its
// version check from the locked catalog_state row: the caller is the catalog
// primary itself, and has no snapshot to be stale against.
type importFenceStore struct{ catalogFenceStore }

func (s importFenceStore) raiseFences(ctx context.Context, change fenceChange) (fenceChangeResult, error) {
	var result fenceChangeResult
	versions, err := s.pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64) (catalogChange, error) {
		change.expectedRoutingVersion = current.routingVersion
		written, r, err := applyFenceChange(ctx, tx, current, next, change)
		result = r
		return written, err
	})
	if err != nil {
		return fenceChangeResult{}, err
	}
	result.versions = versions
	return result, nil
}

// FenceImportTarget returns once the import operation operationID's fence on
// the default tablegroup is FENCED: its primary has drained and acknowledged
// it (see fenceScopes). It raises the fence again if it is gone.
func (pm *MultipoolerManager) FenceImportTarget(ctx context.Context, operationID string) error {
	change := fenceChange{operationID: operationID, scopes: []fenceScopeSpec{{tablegroup: constants.DefaultTableGroup}}}
	_, err := pm.fenceScopes(ctx, importFenceStore{catalogFenceStore{pm: pm}}, change, pm.qsc.FenceDrainTimeout(0))
	return err
}

// createImportOperation is the catalog part of CreateImport, in tx. next is the
// routing_version the write commits at.
func createImportOperation(ctx context.Context, tx executor.InternalTx, next int64, c importCreation) (catalogChange, error) {
	if _, err := uuid.Parse(c.operationID); err != nil {
		return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid operation id %q: %v", c.operationID, err)
	}
	operationID := canonicalOperationID(c.operationID)

	src, err := readImportSource(ctx, tx, c.source)
	if err != nil {
		return catalogNoSnapshotChange, err
	}
	if src.connectionID != c.connectionID {
		return catalogNoSnapshotChange, notReadyImportSource(fmt.Sprintf(
			"foreign tablegroup %q is now served by connection %q, not the one the migration resolved it to", c.source, src.connectionName))
	}
	targetID, err := checkImportTableGroupsUnused(ctx, tx, src)
	if err != nil {
		return catalogNoSnapshotChange, err
	}
	if err := checkImportMovesHome(ctx, tx, src.tablegroupID); err != nil {
		return catalogNoSnapshotChange, err
	}
	members, err := readImportSourceTables(ctx, tx, src)
	if err != nil {
		return catalogNoSnapshotChange, err
	}
	if err := checkImportTablesUnchanged(src, c.tables, members); err != nil {
		return catalogNoSnapshotChange, err
	}

	request, err := json.Marshal(importOperationRequest{
		TableGroupID: src.tablegroupID,
		Name:         src.name,
		Target:       constants.DefaultTableGroup,
		MigrationID:  c.migrationID,
	})
	if err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to encode import request")
	}
	if _, err := tx.QueryArgs(ctx, insertImportOperationSQL,
		operationID, importOperationKind, importStatePreparing, string(request)); err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to create import operation")
	}
	if _, err := tx.QueryArgs(ctx, insertFenceSQL, operationID, targetID, nullableID(0), fenceStateFencing, next); err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to fence the migration target")
	}
	moved, err := setHomeTableGroupTx(ctx, tx, src.tablegroupID)
	if err != nil {
		return catalogNoSnapshotChange, err
	}
	// A snapshot holds the unfinished imports, so the write is a routing change
	// at least.
	return max(catalogRoutingChange, moved), nil
}

// checkImportTableGroupsUnused refuses an import while another unfinished
// operation acts on its source src or on the default tablegroup it imports
// into, and returns the default tablegroup's catalog id. catalogStore.write's lock
// serializes catalog writes, so none can start before this one commits.
func checkImportTableGroupsUnused(ctx context.Context, tx executor.InternalTx, src importSource) (int64, error) {
	if err := checkTableGroupUnused(ctx, tx, src.name, src.tablegroupID); err != nil {
		return 0, err
	}
	result, err := tx.QueryArgs(ctx, selectTableGroupIDSQL, constants.DefaultTableGroup)
	if err != nil {
		return 0, mterrors.Wrap(err, "failed to read the migration target")
	}
	if len(result.Rows) == 0 {
		return 0, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "the %s tablegroup does not exist", constants.DefaultTableGroup)
	}
	var targetID int64
	if err := executor.ScanRow(result.Rows[0], &targetID); err != nil {
		return 0, mterrors.Wrap(err, "failed to read the migration target")
	}
	result, err = tx.QueryArgs(ctx, selectTableGroupOperationSQL, targetID)
	if err != nil {
		return 0, mterrors.Wrap(err, "failed to look up the migration target's operations")
	}
	if len(result.Rows) > 0 {
		var opID, kind string
		if err := executor.ScanRow(result.Rows[0], &opID, &kind); err != nil {
			return 0, mterrors.Wrap(err, "failed to read the migration target's operation")
		}
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectInUse,
			fmt.Sprintf("the %s tablegroup is in use by unfinished %s operation %s", constants.DefaultTableGroup, kind, opID), "")
		return 0, mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
	}
	return targetID, nil
}

// Only DROP MIGRATION finishes an import's operation: FORCE cancels it here.
// The gateway refuses schema changes while the operation is unfinished, so
// switching an import, PHASE EXPORT, must leave it unfinished.
//
// CancelImport cancels the import operation operationID, in one catalog
// write: it deletes the operation's fences, moves it to failed with reason as
// its last error, and runs write in the same transaction (the migrator's
// removal of its own record of the import). The source stays the home, so the
// application keeps using it.
//
// Cancelling an import already failed changes nothing in the catalog and
// still runs write, so a retry of a cancellation whose caller failed after
// this committed completes; one that is done is refused.
func (pm *MultipoolerManager) CancelImport(ctx context.Context, operationID, reason string, write func(context.Context, executor.InternalTx) error) error {
	versions, err := pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		change, err := cancelImportOperation(ctx, tx, operationID, reason)
		if err != nil {
			return catalogNoSnapshotChange, err
		}
		if err := write(ctx, tx); err != nil {
			return catalogNoSnapshotChange, err
		}
		return change, nil
	})
	if err != nil {
		return err
	}
	pm.logger.InfoContext(ctx, "import cancelled",
		"operation_id", operationID, "routing_version", versions.routingVersion)
	pm.applyImportFence(ctx, versions.routingVersion)
	return nil
}

// cancelImportOperation is the catalog part of CancelImport, in tx.
func cancelImportOperation(ctx context.Context, tx executor.InternalTx, operationID, reason string) (catalogChange, error) {
	if _, err := uuid.Parse(operationID); err != nil {
		return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid operation id %q: %v", operationID, err)
	}
	operationID = canonicalOperationID(operationID)

	result, err := tx.QueryArgs(ctx, selectImportOperationSQL, operationID)
	if err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read operation")
	}
	if len(result.Rows) == 0 {
		return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_NOT_FOUND, "operation %s does not exist", operationID)
	}
	var kind, state string
	if err := executor.ScanRow(result.Rows[0], &kind, &state); err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read operation")
	}
	switch {
	case kind != importOperationKind:
		return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"operation %s is a %s, not an import", operationID, kind)
	case state == opStateFailed:
		// Already cancelled: finishing it deleted its fences.
		return catalogNoSnapshotChange, nil
	case state == opStateDone:
		return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"import %s is done and can no longer be cancelled", operationID)
	}

	// A finished operation holds no fence, and is not in a snapshot, so the
	// write is a routing change. The home does not move, so no cached plan is
	// stale.
	if err := deleteOperationFences(ctx, tx, operationID); err != nil {
		return catalogNoSnapshotChange, err
	}
	if _, err := tx.QueryArgs(ctx, failImportOperationSQL, operationID, opStateFailed, reason); err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to finish import operation")
	}
	return catalogRoutingChange, nil
}
