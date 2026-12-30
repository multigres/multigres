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
	"fmt"
	"strings"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// ============================================================================
// Switching an import between its source and its target (catalog shard only)
//
// An import has two sides: its source, the foreign tablegroup, and its
// target, the default tablegroup. One of them is the home and holds the
// import's tables; the other is fenced by the import's operation. While the
// import copies and catches up, the source is the home and the target is
// fenced (see import_operations.go).
//
// The migrator switches the import from one side to the other. It first
// fences the side that is the home (FenceImport), so that both are fenced,
// then stops its replication and reverses it, then switches the home in one
// catalog write (SwitchImport): the tables move to the other side, that side
// becomes the home, and its fence is lifted. So at every catalog version at
// least one side is fenced, and the home is open only once the other side is
// closed. A switch the migrator gives up before it switches the home lifts
// the fence it raised (UnfenceImport).
//
// An import that has switched to its target completes (CompleteImport): its
// operation ends done and its fences, the source's, go. The tables stay in
// the default tablegroup, which stays the home.
// ============================================================================

const (
	// selectImportOperationSourceSQL locks an operation ($1) until the writing
	// transaction ends and reads its kind, its state and, for an import, the
	// catalog id and name of its source.
	selectImportOperationSourceSQL = `SELECT o.kind, o.state, coalesce((o.request->>'tablegroup_id')::bigint, 0), coalesce(t.name, '')
FROM multigres.operation o
LEFT JOIN multigres.tablegroup t ON t.tablegroup_id = (o.request->>'tablegroup_id')::bigint
WHERE o.operation_id = $1::uuid FOR UPDATE OF o`

	// selectOperationFenceStateSQL reads the state of the fence an operation
	// ($1) holds on a whole tablegroup ($2).
	selectOperationFenceStateSQL = `SELECT state FROM multigres.admission_fence
WHERE operation_id = $1::uuid AND tablegroup_id = $2 AND shard_id IS NULL`

	// moveTableGroupMembersSQL moves tables ($1 schemas, $2 names, pairwise)
	// from one tablegroup ($3) to another ($4), returning a row per table
	// moved.
	moveTableGroupMembersSQL = `UPDATE multigres.tablegroup_table t SET tablegroup_id = $4
FROM unnest($1::text[], $2::text[]) AS u(schema_name, table_name)
WHERE t.schema_name = u.schema_name AND t.table_name = u.table_name AND t.tablegroup_id = $3
RETURNING 1`

	completeImportOperationSQL = `UPDATE multigres.operation SET state = $2, last_error = NULL, updated_at = now()
WHERE operation_id = $1::uuid`
)

// importOperation is an import's operation row, locked by the catalog write
// that read it.
type importOperation struct {
	id         string
	state      string
	sourceID   int64
	sourceName string
}

// readImportOperation locks and reads the import operation operationID,
// refusing one that does not exist or is not an import.
func readImportOperation(ctx context.Context, tx executor.InternalTx, operationID string) (importOperation, error) {
	res, err := tx.QueryArgs(ctx, selectImportOperationSourceSQL, operationID)
	if err != nil {
		return importOperation{}, mterrors.Wrap(err, "failed to read operation")
	}
	if len(res.Rows) == 0 {
		return importOperation{}, mterrors.Errorf(mtrpcpb.Code_NOT_FOUND, "operation %s does not exist", operationID)
	}
	op := importOperation{id: operationID}
	var kind string
	if err := executor.ScanRow(res.Rows[0], &kind, &op.state, &op.sourceID, &op.sourceName); err != nil {
		return importOperation{}, mterrors.Wrap(err, "failed to read operation")
	}
	if kind != importOperationKind {
		return importOperation{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"operation %s is a %s, not an import", operationID, kind)
	}
	if op.sourceID == 0 || op.sourceName == "" {
		return importOperation{}, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "import %s names no source tablegroup", operationID)
	}
	return op, nil
}

// finished reports whether the operation is done or failed.
func (op importOperation) finished() bool {
	return op.state == opStateDone || op.state == opStateFailed
}

// readHomeID reads the catalog id of the home tablegroup, the default
// tablegroup's (defaultID) when it is stored as NULL.
func readHomeID(ctx context.Context, tx executor.InternalTx, defaultID int64) (int64, error) {
	res, err := tx.QueryArgs(ctx, snapshotHomeQuery)
	if err != nil {
		return 0, mterrors.Wrap(err, "failed to read the home tablegroup")
	}
	var home int64
	if err := executor.ScanSingleRow(res, &home); err != nil {
		return 0, mterrors.Wrap(err, "failed to read the home tablegroup")
	}
	if home == 0 {
		return defaultID, nil
	}
	return home, nil
}

// readDefaultTableGroupID reads the default tablegroup's catalog id.
func readDefaultTableGroupID(ctx context.Context, tx executor.InternalTx) (int64, error) {
	res, err := tx.QueryArgs(ctx, selectTableGroupIDSQL, constants.DefaultTableGroup)
	if err != nil {
		return 0, mterrors.Wrap(err, "failed to read the default tablegroup")
	}
	if len(res.Rows) == 0 {
		return 0, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "the %s tablegroup does not exist", constants.DefaultTableGroup)
	}
	var id int64
	if err := executor.ScanRow(res.Rows[0], &id); err != nil {
		return 0, mterrors.Wrap(err, "failed to read the default tablegroup")
	}
	return id, nil
}

// importSideName is the name of side's tablegroup for op.
func importSideName(op importOperation, side migration.ImportSide) string {
	if side == migration.ImportSideSource {
		return op.sourceName
	}
	return constants.DefaultTableGroup
}

// importSideTableGroup reads, in a transaction of its own, the name of the
// tablegroup that is side of the import operation operationID.
func (pm *MultipoolerManager) importSideTableGroup(ctx context.Context, operationID string, side migration.ImportSide) (string, error) {
	if side == migration.ImportSideTarget {
		return constants.DefaultTableGroup, nil
	}
	if err := pm.checkCatalogShard(); err != nil {
		return "", err
	}
	qs, err := pm.catalogQueryService()
	if err != nil {
		return "", err
	}
	readCtx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()
	generation := pm.catalog.beginRead()
	tx, err := qs.BeginAdmin(readCtx)
	if err != nil {
		return "", mterrors.Wrap(err, "failed to begin catalog transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()
	op, err := readImportOperation(readCtx, tx, canonicalOperationID(operationID))
	if err != nil {
		return "", err
	}
	// Answer only with durable state (see catalogStore).
	_ = tx.Rollback(ctx)
	if _, err := pm.catalog.awaitDurable(readCtx, generation); err != nil {
		return "", err
	}
	return op.sourceName, nil
}

// FenceImport returns once side of the import operation operationID is
// fenced by it, FENCED: the primary of every shard of that tablegroup has
// drained the work it admitted before, within drainTimeout (the pooler's
// default when 0), and acknowledged the fence (see fenceScopes). It raises
// the fence if it is gone. When it fails, or ctx ends first, the fence it
// waited for is lifted.
func (pm *MultipoolerManager) FenceImport(ctx context.Context, operationID string, side migration.ImportSide, drainTimeout time.Duration) error {
	name, err := pm.importSideTableGroup(ctx, operationID, side)
	if err != nil {
		return err
	}
	change := fenceChange{operationID: operationID, scopes: []fenceScopeSpec{{tablegroup: name}}}
	_, err = pm.fenceScopes(ctx, importFenceStore{catalogFenceStore{pm: pm}}, change, pm.qsc.FenceDrainTimeout(drainTimeout))
	return err
}

// UnfenceImport lifts the import operation operationID's fence on side, if
// it holds one, and refreshes the primaries it reopens.
func (pm *MultipoolerManager) UnfenceImport(ctx context.Context, operationID string, side migration.ImportSide) error {
	name, err := pm.importSideTableGroup(ctx, operationID, side)
	if err != nil {
		return err
	}
	change := fenceChange{operationID: operationID, scopes: []fenceScopeSpec{{tablegroup: name}}, lift: true}
	var lifted []*shardingcatalog.Shard
	versions, err := pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64) (catalogChange, error) {
		change.expectedRoutingVersion = current.routingVersion
		written, result, err := applyFenceChange(ctx, tx, current, next, change)
		lifted = result.liftedShards
		return written, err
	})
	if err != nil {
		return err
	}
	pm.logger.InfoContext(ctx, "import fence lifted",
		"operation_id", operationID, "tablegroup", name, "routing_version", versions.routingVersion)
	pm.nudgeUnfencedShards(ctx, lifted, versions.routingVersion)
	return nil
}

// SwitchImport switches the import operation operationID's home to side to,
// in one catalog write: it moves the import's tables from the other side to
// to, makes to the home, lifts the operation's fence on to, and runs write
// in the same transaction (the migrator's record of the switch). The other
// side must be the home, hold the tables, and be FENCED by the operation, so
// no snapshot ever shows both sides open. Then it refreshes the primaries it
// reopened.
func (pm *MultipoolerManager) SwitchImport(ctx context.Context, operationID string, to migration.ImportSide, tables []string, write func(context.Context, executor.InternalTx) error) error {
	opID := canonicalOperationID(operationID)
	var lifted []*shardingcatalog.Shard
	versions, err := pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64) (catalogChange, error) {
		change, shards, err := switchImportHome(ctx, tx, current, next, opID, to, tables)
		if err != nil {
			return catalogNoSnapshotChange, err
		}
		if err := write(ctx, tx); err != nil {
			return catalogNoSnapshotChange, err
		}
		lifted = shards
		return change, nil
	})
	if err != nil {
		return err
	}
	pm.logger.InfoContext(ctx, "import switched",
		"operation_id", opID, "to", to.String(), "tables", len(tables), "routing_version", versions.routingVersion)
	pm.nudgeUnfencedShards(ctx, lifted, versions.routingVersion)
	return nil
}

// switchImportHome is the catalog part of SwitchImport, in tx. It returns the
// change and the shards whose fence it lifted.
func switchImportHome(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64, opID string, to migration.ImportSide, tables []string) (catalogChange, []*shardingcatalog.Shard, error) {
	if len(tables) == 0 {
		return catalogNoSnapshotChange, nil, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "an import switches at least one table")
	}
	op, err := readImportOperation(ctx, tx, opID)
	if err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	if op.finished() {
		return catalogNoSnapshotChange, nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"import %s is %s and can no longer switch", opID, op.state)
	}
	defaultID, err := readDefaultTableGroupID(ctx, tx)
	if err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	fromID, toID := op.sourceID, defaultID
	from := migration.ImportSideSource
	if to == migration.ImportSideSource {
		fromID, toID = defaultID, op.sourceID
		from = migration.ImportSideTarget
	}
	fromName, toName := importSideName(op, from), importSideName(op, to)

	home, err := readHomeID(ctx, tx, defaultID)
	if err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	if home != fromID {
		return catalogNoSnapshotChange, nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"import %s cannot switch to %q: %q is not the home tablegroup", opID, toName, fromName)
	}
	res, err := tx.QueryArgs(ctx, selectOperationFenceStateSQL, opID, fromID)
	if err != nil {
		return catalogNoSnapshotChange, nil, mterrors.Wrap(err, "failed to read the import's fences")
	}
	state := ""
	if len(res.Rows) > 0 {
		if err := executor.ScanRow(res.Rows[0], &state); err != nil {
			return catalogNoSnapshotChange, nil, mterrors.Wrap(err, "failed to read the import's fences")
		}
	}
	if state != fenceStateFenced {
		return catalogNoSnapshotChange, nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"import %s cannot switch to %q: %q is not FENCED by it", opID, toName, fromName)
	}

	// Lift the fence on the side that becomes the home, reading its shards
	// before it goes.
	_, lifted, err := applyFenceChange(ctx, tx, current, next, fenceChange{
		operationID:            opID,
		scopes:                 []fenceScopeSpec{{tablegroup: toName}},
		lift:                   true,
		expectedRoutingVersion: current.routingVersion,
	})
	if err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	if err := moveImportTables(ctx, tx, tables, fromID, toID, fromName, toName); err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	moved, err := setHomeTableGroupTx(ctx, tx, toID)
	if err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	return max(catalogRoutingChange, moved), lifted.liftedShards, nil
}

// moveImportTables moves tables ("schema.table") from the tablegroup fromID
// to toID, refusing unless every one of them was a member of fromID.
func moveImportTables(ctx context.Context, tx executor.InternalTx, tables []string, fromID, toID int64, fromName, toName string) error {
	schemas := make([]string, 0, len(tables))
	names := make([]string, 0, len(tables))
	for _, t := range tables {
		schema, name, ok := strings.Cut(t, ".")
		if !ok {
			return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "table %q is not schema-qualified", t)
		}
		schemas = append(schemas, schema)
		names = append(names, name)
	}
	res, err := tx.QueryArgs(ctx, moveTableGroupMembersSQL, schemas, names, fromID, toID)
	if err != nil {
		return mterrors.Wrapf(err, "failed to move the import's tables to %q", toName)
	}
	if len(res.Rows) != len(tables) {
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"%d of the import's %d tables are members of %q", len(res.Rows), len(tables), fromName)
	}
	return nil
}

// CompleteImport finishes the import operation operationID as done, in one
// catalog write: it deletes the operation's fences and runs write in the same
// transaction (the migrator's removal of its record of the import). The
// import must have switched to its target: its source must not be the home.
// The tables stay in the default tablegroup, the home. Then it refreshes the
// primaries whose fence it lifted.
//
// Completing an import already done changes nothing in the catalog and still
// runs write, so a retry of a completion whose caller failed after this
// committed completes.
func (pm *MultipoolerManager) CompleteImport(ctx context.Context, operationID string, write func(context.Context, executor.InternalTx) error) error {
	opID := canonicalOperationID(operationID)
	var lifted []*shardingcatalog.Shard
	versions, err := pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64) (catalogChange, error) {
		change, shards, err := completeImportOperation(ctx, tx, current, next, opID)
		if err != nil {
			return catalogNoSnapshotChange, err
		}
		if err := write(ctx, tx); err != nil {
			return catalogNoSnapshotChange, err
		}
		lifted = shards
		return change, nil
	})
	if err != nil {
		return err
	}
	pm.logger.InfoContext(ctx, "import completed", "operation_id", opID, "routing_version", versions.routingVersion)
	pm.nudgeUnfencedShards(ctx, lifted, versions.routingVersion)
	return nil
}

// completeImportOperation is the catalog part of CompleteImport, in tx.
func completeImportOperation(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64, opID string) (catalogChange, []*shardingcatalog.Shard, error) {
	op, err := readImportOperation(ctx, tx, opID)
	if err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	switch op.state {
	case opStateDone:
		return catalogNoSnapshotChange, nil, nil
	case opStateFailed:
		return catalogNoSnapshotChange, nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"import %s was cancelled and can no longer be completed", opID)
	}
	defaultID, err := readDefaultTableGroupID(ctx, tx)
	if err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	home, err := readHomeID(ctx, tx, defaultID)
	if err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	if home == op.sourceID {
		return catalogNoSnapshotChange, nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"import %s has not switched to its target: %q is still the home tablegroup", opID, op.sourceName)
	}
	// The source's fence is lifted through the fence code, for the shards to
	// refresh; deleteOperationFences then takes any other.
	_, lifted, err := applyFenceChange(ctx, tx, current, next, fenceChange{
		operationID:            opID,
		scopes:                 []fenceScopeSpec{{tablegroup: op.sourceName}},
		lift:                   true,
		expectedRoutingVersion: current.routingVersion,
	})
	if err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	if err := deleteOperationFences(ctx, tx, opID); err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	if _, err := tx.QueryArgs(ctx, completeImportOperationSQL, opID, opStateDone); err != nil {
		return catalogNoSnapshotChange, nil, mterrors.Wrap(err, "failed to finish import operation")
	}
	// A finished operation leaves the snapshot's list of imports.
	return catalogRoutingChange, lifted.liftedShards, nil
}

// checkImportNotSwitched refuses to cancel the import op while its source is
// not the home: the import has switched to its target, which holds writes
// the source lacks, so moving the home back to the source would lose them.
func checkImportNotSwitched(ctx context.Context, tx executor.InternalTx, op importOperation) error {
	defaultID, err := readDefaultTableGroupID(ctx, tx)
	if err != nil {
		return err
	}
	home, err := readHomeID(ctx, tx, defaultID)
	if err != nil {
		return err
	}
	if home == op.sourceID {
		return nil
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		fmt.Sprintf("import %s has switched to its target and cannot be cancelled", op.id), "")
	diag.Hint = "Switch it back with PHASE IMPORT first, or complete it."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}
