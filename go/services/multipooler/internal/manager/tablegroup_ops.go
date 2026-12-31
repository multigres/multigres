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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// Tablegroup operations: the catalog side of CREATE and DROP TABLEGROUP.
//
// The sharding catalog on the catalog shard (default tablegroup, 0-inf) is the
// single source of truth for which tablegroups should exist. This file holds
// the operations the catalog primary serves for it; tablegroup_loop.go holds
// the loop that completes them:
//
//   - CreateTableGroup records the intent in one transaction: a tablegroup row
//     in state creating, its shards in state preparing, and an operation row.
//   - DropTableGroup records the intent to drop: an active tablegroup moves to
//     dropping with a drop operation; a creating one has its creation
//     cancelled.
//   - GetOperation reports an operation's state, with progress read from
//     topology while a creation is in flight.
//   - ListTableGroups is what the provisioner reads to learn which tablegroups
//     to provision (creating, active) and which to remove (dropping). A
//     tablegroup missing from a list is not a removal signal: a provisioner
//     claims a tablegroup's id in topology before provisioning it and
//     releases the claim after removing everything, and a drop completes,
//     deleting the rows, only once the id has no claim and no pooler record.
//
// Every catalog write runs through catalogStore.write (catalog_store.go), which
// locks multigres.catalog_state first and advances its routing_version when
// the write changes a snapshot's contents. A CREATE that finds the name taken
// changes nothing and leaves the version alone, as does a write that touches
// only operation rows (cancelling a creation, recording a drop of a tablegroup
// already dropping).
//
// Only the catalog primary writes these tables, through the admin pool, which
// is the same single-writer arrangement ensureCatalogSchema relies on. A
// demoted primary cannot commit because its postgres is read-only, so no
// further fencing is needed.

// Operation kinds and states in multigres.operation. The columns are free
// text in SQL; these are the values this code writes and reads.
const (
	operationKindCreateTableGroup = "create_tablegroup"
	operationKindDropTableGroup   = "drop_tablegroup"

	operationStateCreating = "creating"
	operationStateDropping = "dropping"
	operationStateDone     = "done"
	operationStateFailed   = "failed"
)

// Tablegroup and shard states, matching the CHECK constraints in
// pg_catalog_schema.go. A tablegroup moves creating -> active -> dropping and
// is then deleted, or creating -> dropping when its creation fails; a shard
// moves preparing -> active, and is deleted with its tablegroup.
const (
	tableGroupStateCreating = "creating"
	tableGroupStateActive   = "active"
	tableGroupStateDropping = "dropping"

	shardStatePreparing = "preparing"
	shardStateRetired   = "retired"
)

// The catalog stores kinds and states as text; the API carries them as enums.
// A value missing from these maps reads as UNSPECIFIED.
var (
	operationKinds = map[string]multipoolermanagerdatapb.OperationKind{
		operationKindCreateTableGroup: multipoolermanagerdatapb.OperationKind_OPERATION_KIND_CREATE_TABLEGROUP,
		operationKindDropTableGroup:   multipoolermanagerdatapb.OperationKind_OPERATION_KIND_DROP_TABLEGROUP,
	}
	operationStates = map[string]multipoolermanagerdatapb.OperationState{
		operationStateCreating: multipoolermanagerdatapb.OperationState_OPERATION_STATE_CREATING,
		operationStateDropping: multipoolermanagerdatapb.OperationState_OPERATION_STATE_DROPPING,
		operationStateDone:     multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE,
		operationStateFailed:   multipoolermanagerdatapb.OperationState_OPERATION_STATE_FAILED,
	}
	tableGroupStates = map[string]shardingcatalogpb.TableGroupState{
		tableGroupStateCreating: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_CREATING,
		tableGroupStateActive:   shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE,
		tableGroupStateDropping: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_DROPPING,
	}
)

// tableGroupOpTimeout bounds each catalog transaction here. They touch a
// handful of rows; anything slower is a stuck lock.
const tableGroupOpTimeout = 10 * time.Second

// maxTableGroupNameLen is the longest tablegroup name accepted. The name is
// used unchanged as a Kubernetes resource name and label value, a pooler flag,
// a topology key, and a backup path, so it is held to the strictest of those
// rules. Lifting this later is an additive change; a mapping layer is not.
const maxTableGroupNameLen = 25

// tableGroupNamePattern is a lowercase DNS label: letters, digits and hyphens,
// starting and ending with a letter or digit.
var tableGroupNamePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

// validateTableGroupName checks a name against the rules above. The default
// tablegroup passes here and is rejected by the catalog instead, since it
// always exists.
func validateTableGroupName(name string) error {
	if name == "" {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "tablegroup name is required")
	}
	if len(name) > maxTableGroupNameLen {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "tablegroup name %q is longer than %d characters", name, maxTableGroupNameLen)
	}
	if !tableGroupNamePattern.MatchString(name) {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "tablegroup name %q must be lowercase letters, digits and hyphens, starting and ending with a letter or digit", name)
	}
	return nil
}

// tableGroupOperationRequest is the JSON stored in multigres.operation.request
// for a tablegroup operation: everything needed to report and complete the
// operation without joining other tables, so an operation stays inspectable
// after its tablegroup's rows are gone. A drop_tablegroup operation stores the
// same shape without shards.
type tableGroupOperationRequest struct {
	TableGroupID int64    `json:"tablegroup_id"`
	Name         string   `json:"name"`
	Shards       []string `json:"shards,omitempty"`
}

// checkTableGroupsSupported rejects tablegroup operations on a static leader
// (Config.StaticLeader, Minigres). Its database has one shard and no
// provisioner, so a creation or drop could never complete, and its gateway
// rejects tablegroup DDL; the completion loop does not run there either
// (StartTableGroupOperations).
func (pm *MultipoolerManager) checkTableGroupsSupported() error {
	if pm.config.StaticLeader {
		return mterrors.New(mtrpcpb.Code_UNIMPLEMENTED,
			"tablegroup operations are not supported on a static leader: its database has one shard and no provisioner")
	}
	return nil
}

// checkCatalogShard rejects callers on a pooler that does not serve the
// catalog shard, where the tables do not exist.
func (pm *MultipoolerManager) checkCatalogShard() error {
	if !pm.isCatalogShard() {
		ref := pm.record.ShardRef()
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"tablegroup operations are served by the catalog shard (%s/%s), not %s/%s",
			constants.DefaultTableGroup, constants.DefaultShard, ref.GetTableGroup(), ref.GetShard())
	}
	return nil
}

// checkCatalogPrimary rejects callers unless this pooler is the elected
// primary of the catalog shard: postgres is out of recovery
// (checkPrimaryGuardrails, read live) and the routing role is PRIMARY, which
// also needs this pooler to be the active consensus leader. Out of recovery
// alone is not enough: a promoted standby is out of recovery before its rule
// is committed, and a former primary stays out of recovery until it is
// demoted. A former primary that has not yet learned of the newer rule still
// passes, so a caller must never read an authoritative absence from an answer.
func (pm *MultipoolerManager) checkCatalogPrimary(ctx context.Context) error {
	_, err := pm.catalogPrimaryRule(ctx)
	return err
}

// catalogPrimaryRule is checkCatalogPrimary that also returns the consensus
// rule this pooler is the primary under.
func (pm *MultipoolerManager) catalogPrimaryRule(ctx context.Context) (*clustermetadatapb.RuleNumber, error) {
	return pm.primaryRule(ctx, "the catalog shard")
}

// primaryRule returns the consensus rule this pooler is the elected primary
// under, by the checks checkCatalogPrimary describes. shard names the pooler's
// shard in the error of a pooler that is not ("the catalog shard", "its
// shard").
func (pm *MultipoolerManager) primaryRule(ctx context.Context, shard string) (*clustermetadatapb.RuleNumber, error) {
	if err := pm.checkPrimaryGuardrails(ctx); err != nil {
		return nil, err
	}
	rs := pm.stateManager.RoutingState()
	if role := rs.GetRole(); role != clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY {
		return nil, &roleMismatchError{message: fmt.Sprintf(
			"operation not allowed: this pooler is not the elected primary of %s (routing role %s, service_id: %s)",
			shard, role, pm.serviceID.String())}
	}
	return rs.GetRule(), nil
}

// catalogQueryService returns the admin query service, or an error when the
// manager is not open yet.
func (pm *MultipoolerManager) catalogQueryService() (executor.InternalQueryService, error) {
	qs := pm.internalQueryService()
	if qs == nil {
		return nil, mterrors.New(mtrpcpb.Code_UNAVAILABLE, "internal query service unavailable for tablegroup operations")
	}
	return qs, nil
}

// tableGroupCreation is a validated request to create a tablegroup, managed
// or foreign: CreateTableGroup and CreateForeignTableGroup each validate their
// own request into one, and share the catalog transaction.
type tableGroupCreation struct {
	name        string
	ifNotExists bool
	ranges      []*clustermetadatapb.KeyRange
	layout      []string // canonical shard names, in range order
	// connection names the connection that serves a foreign tablegroup's one
	// shard; empty for a managed tablegroup.
	connection string
	// callerRole is the SQL role a foreign tablegroup's connection is checked
	// against; empty skips the check.
	callerRole string
}

// foreign reports whether the creation is of a foreign tablegroup.
func (c *tableGroupCreation) foreign() bool { return c.connection != "" }

// CreateTableGroup records the intent to create a managed tablegroup. See the
// file comment and the RPC's proto comment for the contract.
func (pm *MultipoolerManager) CreateTableGroup(ctx context.Context, req *multipoolermanagerdatapb.CreateTableGroupRequest) (*multipoolermanagerdatapb.CreateTableGroupResponse, error) {
	if err := pm.checkTableGroupWriter(ctx); err != nil {
		return nil, err
	}
	if err := validateTableGroupName(req.GetName()); err != nil {
		return nil, err
	}
	shards := req.GetShards()
	if len(shards) == 0 {
		shards = []string{constants.DefaultShard}
	}
	ranges, err := keyrange.ValidateShardLayout(shards)
	if err != nil {
		return nil, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid shard layout: %v", err)
	}
	created, err := pm.createTableGroup(ctx, &tableGroupCreation{
		name: req.GetName(), ifNotExists: req.GetIfNotExists(), ranges: ranges, layout: layoutNames(ranges),
	})
	if err != nil {
		return nil, err
	}
	return &multipoolermanagerdatapb.CreateTableGroupResponse{
		OperationId: created.operationID, TablegroupId: created.id, AlreadyExists: created.alreadyExists,
	}, nil
}

// CreateForeignTableGroup records the intent to create a foreign tablegroup:
// one 0-inf shard, served by the external PostgreSQL the connection names.
// See the RPC's proto comment for the contract.
func (pm *MultipoolerManager) CreateForeignTableGroup(ctx context.Context, req *multipoolermanagerdatapb.CreateForeignTableGroupRequest) (*multipoolermanagerdatapb.CreateForeignTableGroupResponse, error) {
	if err := pm.checkTableGroupWriter(ctx); err != nil {
		return nil, err
	}
	if err := validateTableGroupName(req.GetName()); err != nil {
		return nil, err
	}
	if req.GetName() == constants.DefaultTableGroup {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "the default tablegroup cannot be a foreign tablegroup")
	}
	if req.GetConnection() == "" {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a foreign tablegroup needs a connection")
	}
	ranges, err := keyrange.ValidateShardLayout([]string{constants.DefaultShard})
	if err != nil {
		return nil, mterrors.Wrap(err, "the unsharded layout")
	}
	created, err := pm.createTableGroup(ctx, &tableGroupCreation{
		name: req.GetName(), ifNotExists: req.GetIfNotExists(), ranges: ranges, layout: layoutNames(ranges),
		connection: req.GetConnection(), callerRole: req.GetCallerRole(),
	})
	if err != nil {
		return nil, err
	}
	return &multipoolermanagerdatapb.CreateForeignTableGroupResponse{
		OperationId: created.operationID, TablegroupId: created.id, AlreadyExists: created.alreadyExists,
	}, nil
}

// checkTableGroupWriter refuses a tablegroup write anywhere but on a ready
// catalog primary.
func (pm *MultipoolerManager) checkTableGroupWriter(ctx context.Context) error {
	if err := pm.checkTableGroupsSupported(); err != nil {
		return err
	}
	if err := pm.checkReady(); err != nil {
		return err
	}
	if err := pm.checkCatalogShard(); err != nil {
		return err
	}
	return pm.checkCatalogPrimary(ctx)
}

func layoutNames(ranges []*clustermetadatapb.KeyRange) []string {
	layout := make([]string, len(ranges))
	for i, kr := range ranges {
		layout[i] = keyrange.ShardName(kr)
	}
	return layout
}

// tableGroupCreated is the outcome of a creation: a new or joined operation,
// or an active tablegroup that IF NOT EXISTS accepted.
type tableGroupCreated struct {
	operationID   string
	id            int64
	alreadyExists bool
}

// createTableGroup writes a validated creation to the catalog.
func (pm *MultipoolerManager) createTableGroup(ctx context.Context, c *tableGroupCreation) (*tableGroupCreated, error) {
	var created *tableGroupCreated
	var change catalogChange
	versions, err := pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		// Resolved under the catalog lock, so a refused connection writes nothing.
		var connectionID int64
		if c.foreign() {
			id, err := pm.resolveForeignConnection(ctx, tx, c.connection, c.callerRole)
			if err != nil {
				return catalogNoSnapshotChange, err
			}
			if err := checkConnectionUnused(ctx, tx, c.connection, id, c.name); err != nil {
				return catalogNoSnapshotChange, err
			}
			connectionID = id
		}
		var err error
		created, change, err = createTableGroupTx(ctx, tx, c, connectionID)
		return change, err
	})
	if err != nil {
		return nil, err
	}
	if change != catalogNoSnapshotChange {
		pm.logger.InfoContext(ctx, "recorded tablegroup creation", "tablegroup", c.name, "tablegroup_id", created.id,
			"shards", c.layout, "foreign", c.foreign(), "operation_id", created.operationID, "routing_version", versions.routingVersion)
	}
	return created, nil
}

// createTableGroupTx is the creation's catalog transaction. A name that
// already has a row (an active tablegroup, or a creation to join) is resolved
// without writing anything, and reported as catalogNoSnapshotChange.
// connectionID is the resolved connection of a foreign tablegroup, which
// serves its one shard.
func createTableGroupTx(ctx context.Context, tx executor.InternalTx, c *tableGroupCreation, connectionID int64) (*tableGroupCreated, catalogChange, error) {
	// Claim the name. catalogStore.write's catalog_state lock already serializes
	// catalog writers, so a concurrent CREATE of the same name waits for this
	// transaction to end; if it committed, nothing is inserted there and the
	// name resolves against this row instead.
	res, err := tx.QueryArgs(ctx,
		"INSERT INTO multigres.tablegroup (name, state) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING RETURNING tablegroup_id",
		c.name, tableGroupStateCreating)
	if err != nil {
		return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to insert tablegroup")
	}
	if len(res.Rows) == 0 {
		res, err = tx.QueryArgs(ctx,
			"SELECT tablegroup_id, state FROM multigres.tablegroup WHERE name = $1 FOR UPDATE", c.name)
		if err != nil {
			return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to look up tablegroup")
		}
		if len(res.Rows) == 0 {
			// The conflicting row was deleted after the insert saw it: a
			// creation that failed concurrently. Retrying claims the name.
			return nil, catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_ABORTED, "tablegroup %q changed concurrently; retry", c.name)
		}
		var id int64
		var state string
		if err := executor.ScanRow(res.Rows[0], &id, &state); err != nil {
			return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read tablegroup row")
		}
		created, err := createTableGroupExisting(ctx, tx, c, id, state)
		return created, catalogNoSnapshotChange, err
	}
	var id int64
	if err := executor.ScanSingleRow(res, &id); err != nil {
		return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read new tablegroup id")
	}
	// Checked only for a new managed tablegroup: joining a creation already
	// recorded, or IF NOT EXISTS of an existing tablegroup, creates nothing.
	// A refusal rolls back the name claimed above.
	if !c.foreign() {
		if err := checkNoUnfinishedImport(ctx, tx, c.name); err != nil {
			return nil, catalogNoSnapshotChange, err
		}
	}
	for _, kr := range c.ranges {
		// Bounds travel as hex text and are decoded in SQL: query parameters
		// are sent in text format, so raw bytes cannot be bound to a bytea.
		// A nil parameter is NULL, which is how the catalog spells the start
		// and end of the keyspace.
		if _, err := tx.QueryArgs(ctx,
			"INSERT INTO multigres.shard (tablegroup_id, shard_name, range_start, range_end, state) VALUES ($1, $2, decode($3, 'hex'), decode($4, 'hex'), $5)",
			id, keyrange.ShardName(kr), hexBound(kr.GetStart()), hexBound(kr.GetEnd()), shardStatePreparing); err != nil {
			return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to insert shard")
		}
	}
	if c.foreign() {
		if _, err := tx.QueryArgs(ctx, insertForeignTableGroupSQL, id, connectionID); err != nil {
			return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to insert foreign tablegroup")
		}
	}
	opID, err := recordOperation(ctx, tx, operationKindCreateTableGroup, operationStateCreating,
		tableGroupOperationRequest{TableGroupID: id, Name: c.name, Shards: c.layout})
	if err != nil {
		return nil, catalogNoSnapshotChange, err
	}
	return &tableGroupCreated{operationID: opID, id: id}, catalogRoutingChange, nil
}

// lockForeignTableGroupConnectionsSQL locks the connection row of every
// foreign tablegroup until the transaction ends.
const lockForeignTableGroupConnectionsSQL = "SELECT c.connection_id FROM multigres.connections c " +
	"JOIN multigres.foreign_tablegroup f ON f.connection_id = c.connection_id FOR UPDATE OF c"

// selectUnfinishedImportSQL reads the first unfinished import's name (empty
// when it has none) and id, and how many there are.
const selectUnfinishedImportSQL = "SELECT coalesce(m.migration_name, ''), m.migration_id, count(*) OVER () " +
	"FROM multigres.migration m JOIN multigres.foreign_tablegroup f ON f.connection_id = m.connection_id " +
	"ORDER BY m.migration_id LIMIT 1"

// checkNoUnfinishedImport refuses to create a managed tablegroup while an
// import is unfinished, with object_not_in_prerequisite_state and a hint to
// finish or cancel the import. The import's first PHASE IMPORT copies the
// source's schemas into the default tablegroup only, so a tablegroup created
// during the import would be set up without them. A tablegroup created before
// the import is not refused, and a foreign tablegroup is never refused.
//
// An import is a migration from a foreign tablegroup: one that reads through
// a foreign tablegroup's connection. It is unfinished until it is completed or
// cancelled, which deletes its multigres.migration row; a failed import keeps
// its row and counts.
//
// The foreign tablegroups' connection rows are locked FOR UPDATE first. A
// migration insert holds a key-share lock on its connection's row (its foreign
// key into multigres.connections), so an import being created commits or
// rolls back before the migrations are read, and the read, a new statement,
// sees it. An import created after this transaction commits is not refused:
// the tablegroup was created first.
func checkNoUnfinishedImport(ctx context.Context, tx executor.InternalTx, name string) error {
	res, err := tx.QueryArgs(ctx, lockForeignTableGroupConnectionsSQL)
	if err != nil {
		return mterrors.Wrap(err, "failed to lock the foreign tablegroups' connections")
	}
	if len(res.Rows) == 0 {
		return nil // no foreign tablegroup, so no import
	}
	res, err = tx.QueryArgs(ctx, selectUnfinishedImportSQL)
	if err != nil {
		return mterrors.Wrap(err, "failed to look up unfinished imports")
	}
	if len(res.Rows) == 0 {
		return nil
	}
	var first string
	var id, count int64
	if err := executor.ScanRow(res.Rows[0], &first, &id, &count); err != nil {
		return mterrors.Wrap(err, "failed to read unfinished imports")
	}
	// A migration created through SQL always has a name. One created without
	// (through the migrator's API) is named by its id, which DROP MIGRATION
	// does not take, so the hint names no statement for it.
	label := fmt.Sprintf("%q", first)
	hint := fmt.Sprintf("Finish the import with DROP MIGRATION %[1]s, or cancel it with DROP MIGRATION %[1]s FORCE, then create the tablegroup.",
		ast.QuoteIdentifier(first))
	if first == "" {
		label = strconv.FormatInt(id, 10)
		hint = "Finish or cancel the import, then create the tablegroup."
	}
	imports := "import " + label + " is"
	if count > 1 {
		imports = fmt.Sprintf("import %s and %d other import(s) are", label, count-1)
		hint = "Finish or cancel every import, then create the tablegroup."
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		fmt.Sprintf("cannot create tablegroup %q while %s unfinished", name, imports), "")
	diag.Detail = "An import copies the source's schemas into the default tablegroup only."
	diag.Hint = hint
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// createTableGroupExisting resolves a CREATE for a name that already has a
// row, inside the caller's transaction. A tablegroup of the other kind, or a
// foreign tablegroup on another connection, is a conflict whatever the
// state: the caller would otherwise be told the tablegroup exists while it is
// served from another database. Otherwise an active tablegroup is a no-op
// with IF NOT EXISTS and an error without. A creating tablegroup returns its
// in-flight operation, so a retried or concurrent CREATE joins it, when the
// layout matches or IF NOT EXISTS is given (which, as in PostgreSQL, ignores
// the definition); otherwise a different layout is a conflict.
func createTableGroupExisting(ctx context.Context, tx executor.InternalTx, c *tableGroupCreation, id int64, state string) (*tableGroupCreated, error) {
	switch state {
	case tableGroupStateActive, tableGroupStateCreating:
		if err := checkTableGroupKind(ctx, tx, c, id, state); err != nil {
			return nil, err
		}
	}
	switch state {
	case tableGroupStateActive:
		if c.ifNotExists {
			return &tableGroupCreated{id: id, alreadyExists: true}, nil
		}
		return nil, mterrors.Errorf(mtrpcpb.Code_ALREADY_EXISTS, "tablegroup %q already exists", c.name)
	case tableGroupStateDropping:
		return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "tablegroup %q is being dropped", c.name)
	case tableGroupStateCreating:
	default:
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "tablegroup %q has unknown state %q", c.name, state)
	}

	if !c.ifNotExists {
		existing, err := tableGroupShardNames(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		if !slices.Equal(existing, c.layout) {
			return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
				"tablegroup %q is already being created with shards %v", c.name, existing)
		}
	}
	res, err := tx.QueryArgs(ctx,
		"SELECT operation_id FROM multigres.operation WHERE kind = $1 AND state = $2 AND (request->>'tablegroup_id')::bigint = $3",
		operationKindCreateTableGroup, operationStateCreating, id)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to look up tablegroup operation")
	}
	if len(res.Rows) != 1 {
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "tablegroup %q is creating with %d pending operations, want 1", c.name, len(res.Rows))
	}
	var opID string
	if err := executor.ScanRow(res.Rows[0], &opID); err != nil {
		return nil, mterrors.Wrap(err, "failed to read tablegroup operation")
	}
	return &tableGroupCreated{operationID: opID, id: id}, nil
}

// checkTableGroupKind is FAILED_PRECONDITION unless an existing tablegroup is
// of the kind the creation asks for, and a foreign one is on its connection.
func checkTableGroupKind(ctx context.Context, tx executor.InternalTx, c *tableGroupCreation, id int64, state string) error {
	existing, err := tableGroupConnection(ctx, tx, id)
	if err != nil {
		return err
	}
	if existing == c.connection {
		return nil
	}
	situation := "already exists"
	if state == tableGroupStateCreating {
		situation = "is already being created"
	}
	return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "tablegroup %q %s %s, not %s",
		c.name, situation, describeTableGroupKind(existing), describeTableGroupKind(c.connection))
}

// describeTableGroupKind names a tablegroup's kind from its connection.
func describeTableGroupKind(connection string) string {
	if connection == "" {
		return "as a managed tablegroup"
	}
	return fmt.Sprintf("as a foreign tablegroup on connection %q", connection)
}

// selectTableGroupConnectionSQL reads the connection of a foreign tablegroup
// ($1); a managed tablegroup has no row.
const selectTableGroupConnectionSQL = "SELECT c.name FROM multigres.foreign_tablegroup f " +
	"JOIN multigres.connections c ON c.connection_id = f.connection_id WHERE f.tablegroup_id = $1"

// insertForeignTableGroupSQL records a tablegroup ($1) as foreign, served by
// a connection ($2).
const insertForeignTableGroupSQL = "INSERT INTO multigres.foreign_tablegroup (tablegroup_id, connection_id) VALUES ($1, $2)"

// tableGroupConnection returns the name of the connection that serves a
// foreign tablegroup, or "" for a managed one.
func tableGroupConnection(ctx context.Context, tx executor.InternalTx, id int64) (string, error) {
	res, err := tx.QueryArgs(ctx, selectTableGroupConnectionSQL, id)
	if err != nil {
		return "", mterrors.Wrap(err, "failed to read the tablegroup's connection")
	}
	if len(res.Rows) == 0 {
		return "", nil
	}
	var connection string
	if err := executor.ScanRow(res.Rows[0], &connection); err != nil {
		return "", mterrors.Wrap(err, "failed to read the tablegroup's connection")
	}
	return connection, nil
}

// selectConnectionTableGroupSQL reads the foreign tablegroup other than the
// named one ($2) that a connection ($1) serves, if any.
const selectConnectionTableGroupSQL = "SELECT t.name, t.state FROM multigres.foreign_tablegroup f " +
	"JOIN multigres.tablegroup t ON t.tablegroup_id = f.tablegroup_id WHERE f.connection_id = $1 AND t.name <> $2"

// checkConnectionUnused is FAILED_PRECONDITION if the connection (id) already
// serves a foreign tablegroup other than the named one. Two tablegroups on one
// connection would put two poolers in front of one database: each would size
// its pools to the database's whole max_connections, and a fence on one would
// leave writes through the other open. A tablegroup being dropped keeps its
// connection until the drop completes. The catalog_state lock serializes
// creations, so the check cannot race another; the unique connection_id of
// multigres.foreign_tablegroup backs it.
func checkConnectionUnused(ctx context.Context, tx executor.InternalTx, connection string, id int64, name string) error {
	res, err := tx.QueryArgs(ctx, selectConnectionTableGroupSQL, id, name)
	if err != nil {
		return mterrors.Wrap(err, "failed to look up the connection's tablegroup")
	}
	if len(res.Rows) == 0 {
		return nil
	}
	var other, state string
	if err := executor.ScanRow(res.Rows[0], &other, &state); err != nil {
		return mterrors.Wrap(err, "failed to read the connection's tablegroup")
	}
	if state == tableGroupStateDropping {
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"connection %q still serves foreign tablegroup %q, which is being dropped", connection, other)
	}
	return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
		"connection %q already serves foreign tablegroup %q", connection, other)
}

// selectForeignConnectionSQL reads a connection by name ($1) for a foreign
// tablegroup, locked against deletion until the transaction ends.
const selectForeignConnectionSQL = "SELECT connection_id, owner_role, coalesce(conninfo::text, '') " +
	"FROM multigres.connections WHERE name = $1 FOR KEY SHARE"

// resolveForeignConnection returns the id of the named connection if the
// caller may use it, a pooler can front it (as GetBackingConnection serves
// it) and it serves this cluster's database: the foreign tablegroup's pooler
// would refuse to start on any of the last two. A connection the caller may
// not use is reported as not existing, as the migrator's connection
// operations report it, so its name cannot be probed; that check comes first,
// so nothing about the connection is revealed to such a caller.
func (pm *MultipoolerManager) resolveForeignConnection(ctx context.Context, tx executor.InternalTx, name, callerRole string) (int64, error) {
	notFound := mterrors.Errorf(mtrpcpb.Code_NOT_FOUND, "connection %q does not exist", name)
	// FOR KEY SHARE holds the row until the transaction ends: a DropConnection
	// does not take the catalog_state lock, and without it could delete the
	// row between this read and the insert of the multigres.foreign_tablegroup
	// row that references it, which would then fail on the foreign key.
	res, err := tx.QueryArgs(ctx, selectForeignConnectionSQL, name)
	if err != nil {
		return 0, mterrors.Wrap(err, "failed to look up connection")
	}
	if len(res.Rows) == 0 {
		return 0, notFound
	}
	var id int64
	var owner, conninfo string
	if err := executor.ScanRow(res.Rows[0], &id, &owner, &conninfo); err != nil {
		return 0, mterrors.Wrap(err, "failed to read connection")
	}
	if callerRole != "" && owner != "" {
		denied, err := tx.QueryArgs(ctx, migration.ConnectionUseDeniedSQL, callerRole, owner)
		if err != nil {
			return 0, mterrors.Wrap(err, "failed to check connection ownership")
		}
		if len(denied.Rows) > 0 {
			return 0, notFound
		}
	}
	conn, err := connectionFromColumns(name, conninfo)
	if err != nil {
		return 0, err
	}
	if database := pm.record.ShardRef().GetDatabase(); conn.GetDatabase() != database {
		return 0, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"connection %q serves database %q, which does not match the cluster's database %q", name, conn.GetDatabase(), database)
	}
	return id, nil
}

// hexBound encodes a key range bound for decode($n, 'hex'). An empty bound is
// the start or end of the keyspace and is stored as NULL.
func hexBound(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return hex.EncodeToString(b)
}

// tableGroupShardNames returns a tablegroup's non-retired shard names in
// canonical order. bytea compares bytewise, which is the order
// keyrange.ValidateShardLayout produces, with NULL (start of keyspace) first.
func tableGroupShardNames(ctx context.Context, tx executor.InternalTx, id int64) ([]string, error) {
	res, err := tx.QueryArgs(ctx,
		"SELECT shard_name FROM multigres.shard WHERE tablegroup_id = $1 AND state <> $2 ORDER BY range_start NULLS FIRST",
		id, shardStateRetired)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to list tablegroup shards")
	}
	names := make([]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		var name string
		if err := executor.ScanRow(row, &name); err != nil {
			return nil, mterrors.Wrap(err, "failed to read shard row")
		}
		names = append(names, name)
	}
	return names, nil
}

// operationRow is multigres.operation as read back for GetOperation.
type operationRow struct {
	id              string
	kind            string
	state           string
	request         tableGroupOperationRequest
	cancelRequested bool
	lastError       string
	createdAt       time.Time
	updatedAt       time.Time
}

// operationColumns reads the timestamps as microseconds since the epoch, which
// does not depend on the session's TimeZone or DateStyle.
const operationColumns = "operation_id, kind, state, request::text, cancel_requested, coalesce(last_error, ''), " +
	"(extract(epoch FROM created_at) * 1000000)::bigint, (extract(epoch FROM updated_at) * 1000000)::bigint"

func scanOperationRow(row *sqltypes.Row) (operationRow, error) {
	var op operationRow
	var request string
	var createdAt, updatedAt int64
	if err := executor.ScanRow(row, &op.id, &op.kind, &op.state, &request, &op.cancelRequested, &op.lastError, &createdAt, &updatedAt); err != nil {
		return op, err
	}
	op.createdAt = time.UnixMicro(createdAt).UTC()
	op.updatedAt = time.UnixMicro(updatedAt).UTC()
	switch op.kind {
	case operationKindCreateTableGroup, operationKindDropTableGroup:
		if err := json.Unmarshal([]byte(request), &op.request); err != nil {
			return op, fmt.Errorf("operation %s has an unreadable request: %w", op.id, err)
		}
	}
	return op, nil
}

// GetOperation returns an operation's current state. For a tablegroup
// creation that is not done, shards_serving is read from topology on each
// call, so a caller polling this sees progress before the catalog rows flip,
// and a failed operation still shows what topology holds for it. Only the
// catalog primary answers, so a caller never reads a replica that lags its
// own write.
func (pm *MultipoolerManager) GetOperation(ctx context.Context, operationID string) (*multipoolermanagerdatapb.Operation, error) {
	if err := pm.checkReady(); err != nil {
		return nil, err
	}
	if err := pm.checkCatalogShard(); err != nil {
		return nil, err
	}
	parsed, err := uuid.Parse(operationID)
	if err != nil {
		return nil, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "operation id %q is not a UUID", operationID)
	}
	// Bind the canonical form: uuid.Parse also accepts forms such as
	// urn:uuid:... that PostgreSQL's uuid input rejects.
	operationID = parsed.String()
	if err := pm.checkCatalogPrimary(ctx); err != nil {
		return nil, err
	}
	qs, err := pm.catalogQueryService()
	if err != nil {
		return nil, err
	}
	execCtx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()
	generation := pm.catalog.beginRead()
	res, err := qs.QueryAdminArgs(execCtx,
		"SELECT "+operationColumns+" FROM multigres.operation WHERE operation_id = $1", operationID)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read operation")
	}
	if _, err := pm.catalog.awaitDurable(execCtx, generation); err != nil {
		return nil, err
	}
	if len(res.Rows) == 0 {
		return nil, mterrors.Errorf(mtrpcpb.Code_NOT_FOUND, "operation %s not found", operationID)
	}
	op, err := scanOperationRow(res.Rows[0])
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read operation row")
	}
	out := op.toProto()
	switch {
	case op.kind == operationKindCreateTableGroup && op.state != operationStateDone:
		serving, err := pm.tableGroupShardsServing(ctx, op.request)
		if err != nil {
			// Progress is best effort; the state is still accurate.
			pm.logger.WarnContext(ctx, "failed to read tablegroup readiness from topology", "operation_id", op.id, "error", err)
		}
		out.ShardsServing = int32(serving)
	case op.kind == operationKindDropTableGroup && op.state != operationStateDone:
		records, err := pm.tableGroupPoolerRecords(ctx, op.request.Name)
		if err != nil {
			pm.logger.WarnContext(ctx, "failed to read tablegroup poolers from topology", "operation_id", op.id, "error", err)
		}
		out.PoolersRegistered = int32(poolersRegistered(records, op.request.TableGroupID))
		// Left unset when the claim cannot be read: the loop records that
		// error on the operation, which says more than a guessed value.
		if held, err := pm.tableGroupClaimHeld(ctx, op.request.TableGroupID); err != nil {
			pm.logger.WarnContext(ctx, "failed to read the tablegroup's provision claim", "operation_id", op.id, "error", err)
		} else {
			out.ClaimHeld = held
		}
	}
	return out, nil
}

func (op operationRow) toProto() *multipoolermanagerdatapb.Operation {
	out := &multipoolermanagerdatapb.Operation{
		OperationId:     op.id,
		Kind:            operationKinds[op.kind],
		State:           operationStates[op.state],
		LastError:       op.lastError,
		CancelRequested: op.cancelRequested,
		CreatedAt:       timestamppb.New(op.createdAt),
		UpdatedAt:       timestamppb.New(op.updatedAt),
	}
	switch op.kind {
	case operationKindCreateTableGroup:
		out.TablegroupId = op.request.TableGroupID
		out.TablegroupName = op.request.Name
		out.ShardsDesired = int32(len(op.request.Shards))
		if op.state == operationStateDone {
			out.ShardsServing = out.ShardsDesired
		}
	case operationKindDropTableGroup:
		out.TablegroupId = op.request.TableGroupID
		out.TablegroupName = op.request.Name
	}
	return out
}

// DropTableGroup records the intent to drop a tablegroup. See the RPC's proto
// comment for the contract. An active tablegroup moves to dropping with a
// drop_tablegroup operation, which the completion loop finishes once nothing
// holds the tablegroup any more (tablegroup_loop.go). A tablegroup still being
// created has its creation cancelled instead, and the caller follows that
// operation. A dropping tablegroup returns its drop operation, recording one
// if it has none, which is the case after a failed creation. With tablegroup_id
// set, a tablegroup of the name under another id counts as missing. An active
// tablegroup is refused while it contains tables, and a tablegroup in any
// state while it is the database's home tablegroup.
func (pm *MultipoolerManager) DropTableGroup(ctx context.Context, req *multipoolermanagerdatapb.DropTableGroupRequest) (*multipoolermanagerdatapb.DropTableGroupResponse, error) {
	return pm.dropTableGroup(ctx, req, false)
}

// DropForeignTableGroup records the intent to drop a foreign tablegroup, as
// DropTableGroup does for a managed one.
func (pm *MultipoolerManager) DropForeignTableGroup(ctx context.Context, req *multipoolermanagerdatapb.DropForeignTableGroupRequest) (*multipoolermanagerdatapb.DropForeignTableGroupResponse, error) {
	resp, err := pm.dropTableGroup(ctx, &multipoolermanagerdatapb.DropTableGroupRequest{
		Name: req.GetName(), IfExists: req.GetIfExists(), TablegroupId: req.GetTablegroupId(),
	}, true)
	if err != nil {
		return nil, err
	}
	return &multipoolermanagerdatapb.DropForeignTableGroupResponse{
		OperationId: resp.GetOperationId(), TablegroupId: resp.GetTablegroupId(),
		NotFound: resp.GetNotFound(), CancelledCreation: resp.GetCancelledCreation(),
	}, nil
}

// dropTableGroup is the drop of either kind of tablegroup: foreign says which
// kind the caller drops, and a tablegroup of the other kind is refused.
func (pm *MultipoolerManager) dropTableGroup(ctx context.Context, req *multipoolermanagerdatapb.DropTableGroupRequest, foreign bool) (*multipoolermanagerdatapb.DropTableGroupResponse, error) {
	if err := pm.checkTableGroupsSupported(); err != nil {
		return nil, err
	}
	if err := pm.checkReady(); err != nil {
		return nil, err
	}
	if err := pm.checkCatalogShard(); err != nil {
		return nil, err
	}
	if err := pm.checkCatalogPrimary(ctx); err != nil {
		return nil, err
	}
	if req.GetName() == constants.DefaultTableGroup {
		return nil, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "the default tablegroup cannot be dropped")
	}
	var resp *multipoolermanagerdatapb.DropTableGroupResponse
	versions, err := pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		var change catalogChange
		var err error
		resp, change, err = dropTableGroupTx(ctx, tx, req, foreign)
		return change, err
	})
	if err != nil {
		return nil, err
	}
	switch {
	case resp.GetCancelledCreation():
		pm.logger.InfoContext(ctx, "requested cancellation of tablegroup creation", "tablegroup", req.GetName(),
			"tablegroup_id", resp.GetTablegroupId(), "operation_id", resp.GetOperationId())
	case resp.GetOperationId() != "":
		pm.logger.InfoContext(ctx, "tablegroup drop recorded", "tablegroup", req.GetName(), "tablegroup_id", resp.GetTablegroupId(),
			"operation_id", resp.GetOperationId(), "routing_version", versions.routingVersion)
	}
	return resp, nil
}

// dropTableGroupTx is DropTableGroup's catalog transaction. Only moving an
// active tablegroup to dropping changes a snapshot; cancelling a creation or
// recording a drop operation touches operation rows alone.
func dropTableGroupTx(ctx context.Context, tx executor.InternalTx, req *multipoolermanagerdatapb.DropTableGroupRequest, foreign bool) (*multipoolermanagerdatapb.DropTableGroupResponse, catalogChange, error) {
	res, err := tx.QueryArgs(ctx,
		"SELECT tablegroup_id, state FROM multigres.tablegroup WHERE name = $1 FOR UPDATE", req.GetName())
	if err != nil {
		return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to look up tablegroup")
	}
	var id int64
	var state string
	if len(res.Rows) > 0 {
		if err := executor.ScanRow(res.Rows[0], &id, &state); err != nil {
			return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read tablegroup row")
		}
	}
	// No row, or a row of another incarnation when the caller pinned one: the
	// tablegroup the caller means is gone.
	if len(res.Rows) == 0 || (req.GetTablegroupId() != 0 && id != req.GetTablegroupId()) {
		if req.GetIfExists() {
			return &multipoolermanagerdatapb.DropTableGroupResponse{NotFound: true}, catalogNothingWritten, nil
		}
		return nil, catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_NOT_FOUND, "tablegroup %q does not exist", req.GetName())
	}
	if err := checkDropKind(ctx, tx, req.GetName(), id, foreign); err != nil {
		return nil, catalogNoSnapshotChange, err
	}
	if !foreign {
		if err := checkNotHomeTableGroup(ctx, tx, req.GetName(), id); err != nil {
			return nil, catalogNoSnapshotChange, err
		}
	}

	switch state {
	case tableGroupStateCreating:
		// Cancel the creation; the completion loop fails it and the
		// provisioner tears down whatever it built. The caller follows that
		// operation.
		res, err := tx.QueryArgs(ctx,
			"UPDATE multigres.operation SET cancel_requested = true, updated_at = now() "+
				"WHERE kind = $1 AND state = $2 AND (request->>'tablegroup_id')::bigint = $3 RETURNING operation_id",
			operationKindCreateTableGroup, operationStateCreating, id)
		if err != nil {
			return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to cancel tablegroup creation")
		}
		if len(res.Rows) != 1 {
			return nil, catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "tablegroup %q is creating with %d pending operations, want 1", req.GetName(), len(res.Rows))
		}
		var opID string
		if err := executor.ScanRow(res.Rows[0], &opID); err != nil {
			return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read tablegroup operation")
		}
		return &multipoolermanagerdatapb.DropTableGroupResponse{OperationId: opID, TablegroupId: id, CancelledCreation: true}, catalogNoSnapshotChange, nil

	case tableGroupStateActive:
		if foreign {
			// An import that switched to its target left the source without
			// tables, but switching back needs it.
			if err := checkTableGroupUnused(ctx, tx, req.GetName(), id); err != nil {
				return nil, catalogNoSnapshotChange, err
			}
		}
		// Whatever assigns tables to a tablegroup must check state = active
		// under the row lock taken above, or a table could be assigned to a
		// tablegroup that is already dropping, which the foreign key would
		// then keep from being deleted.
		res, err := tx.QueryArgs(ctx, "SELECT count(*) FROM multigres.tablegroup_table WHERE tablegroup_id = $1", id)
		if err != nil {
			return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to count the tablegroup's tables")
		}
		var tables int64
		if err := executor.ScanSingleRow(res, &tables); err != nil {
			return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read the tablegroup's table count")
		}
		if tables > 0 {
			if foreign {
				diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
					fmt.Sprintf("tablegroup %q contains %d table(s)", req.GetName(), tables), "")
				diag.Hint = dropMembersHint(req.GetName())
				return nil, catalogNoSnapshotChange, mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
			}
			return nil, catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "tablegroup %q contains %d table(s)", req.GetName(), tables)
		}
		change := catalogRoutingChange
		if foreign {
			// A cancelled import leaves its source the home.
			moved, err := leaveHomeTableGroupTx(ctx, tx, id)
			if err != nil {
				return nil, catalogNoSnapshotChange, err
			}
			change = max(change, moved)
		}
		if _, err := tx.QueryArgs(ctx,
			"UPDATE multigres.tablegroup SET state = $2 WHERE tablegroup_id = $1 AND state = $3",
			id, tableGroupStateDropping, tableGroupStateActive); err != nil {
			return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to mark tablegroup dropping")
		}
		opID, err := recordDropOperation(ctx, tx, id, req.GetName())
		if err != nil {
			return nil, catalogNoSnapshotChange, err
		}
		return &multipoolermanagerdatapb.DropTableGroupResponse{OperationId: opID, TablegroupId: id}, change, nil

	case tableGroupStateDropping:
		res, err := tx.QueryArgs(ctx,
			"SELECT operation_id FROM multigres.operation WHERE kind = $1 AND state = $2 AND (request->>'tablegroup_id')::bigint = $3",
			operationKindDropTableGroup, operationStateDropping, id)
		if err != nil {
			return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to look up tablegroup operation")
		}
		switch len(res.Rows) {
		case 0:
			// Dropping with no drop operation: a failed creation. Record one
			// so the caller has something to wait on.
			opID, err := recordDropOperation(ctx, tx, id, req.GetName())
			if err != nil {
				return nil, catalogNoSnapshotChange, err
			}
			return &multipoolermanagerdatapb.DropTableGroupResponse{OperationId: opID, TablegroupId: id}, catalogNoSnapshotChange, nil
		case 1:
			var opID string
			if err := executor.ScanRow(res.Rows[0], &opID); err != nil {
				return nil, catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read tablegroup operation")
			}
			return &multipoolermanagerdatapb.DropTableGroupResponse{OperationId: opID, TablegroupId: id}, catalogNothingWritten, nil
		default:
			return nil, catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "tablegroup %q is dropping with %d pending operations, want 1", req.GetName(), len(res.Rows))
		}

	default:
		return nil, catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "tablegroup %q has unknown state %q", req.GetName(), state)
	}
}

// checkDropKind refuses DROP TABLEGROUP of a foreign tablegroup and DROP
// FOREIGN TABLEGROUP of a managed one with wrong_object_type, as PostgreSQL
// refuses DROP TABLE of a foreign table. The diagnostic travels to the
// gateway in the error's details; the RPC code is INVALID_ARGUMENT.
func checkDropKind(ctx context.Context, tx executor.InternalTx, name string, id int64, dropForeign bool) error {
	connection, err := tableGroupConnection(ctx, tx, id)
	if err != nil {
		return err
	}
	isForeign := connection != ""
	if isForeign == dropForeign {
		return nil
	}
	var diag *mterrors.PgDiagnostic
	if isForeign {
		diag = mterrors.NewPgError("ERROR", mterrors.PgSSWrongObjectType,
			fmt.Sprintf("tablegroup %q is a foreign tablegroup", name), "")
		diag.Hint = "Use DROP FOREIGN TABLEGROUP to remove a foreign tablegroup."
	} else {
		diag = mterrors.NewPgError("ERROR", mterrors.PgSSWrongObjectType,
			fmt.Sprintf("tablegroup %q is not a foreign tablegroup", name), "")
		diag.Hint = "Use DROP TABLEGROUP to remove a tablegroup."
	}
	return mterrors.WithCode(diag, mtrpcpb.Code_INVALID_ARGUMENT)
}

// recordDropOperation inserts a drop_tablegroup operation in state dropping
// for a tablegroup, inside the caller's transaction, and returns its id.
func recordDropOperation(ctx context.Context, tx executor.InternalTx, id int64, name string) (string, error) {
	return recordOperation(ctx, tx, operationKindDropTableGroup, operationStateDropping, tableGroupOperationRequest{TableGroupID: id, Name: name})
}

// recordOperation inserts an operation with a fresh id inside the caller's
// transaction and returns the id.
func recordOperation(ctx context.Context, tx executor.InternalTx, kind, state string, request tableGroupOperationRequest) (string, error) {
	opID := uuid.NewString()
	encoded, err := json.Marshal(request)
	if err != nil {
		return "", mterrors.Wrap(err, "failed to encode operation request")
	}
	if _, err := tx.QueryArgs(ctx,
		"INSERT INTO multigres.operation (operation_id, kind, state, request) VALUES ($1, $2, $3, $4::jsonb)",
		opID, kind, state, string(encoded)); err != nil {
		return "", mterrors.Wrap(err, "failed to insert operation")
	}
	return opID, nil
}

// ListTableGroups returns every non-default tablegroup, with its shard layout,
// for the provisioner: creating and active ones to provision, dropping ones to
// remove. A tablegroup's rows are deleted only once its provision claim is
// released (see topoclient.Store.ClaimTableGroupProvisioning), so a
// provisioner that has started on an id sees it as dropping before it goes;
// absence from a list therefore never calls for removal, which is what makes
// a list from a node whose catalog lags (see checkCatalogPrimary) harmless.
func (pm *MultipoolerManager) ListTableGroups(ctx context.Context) ([]*multipoolermanagerdatapb.TableGroup, error) {
	if err := pm.checkReady(); err != nil {
		return nil, err
	}
	if err := pm.checkCatalogShard(); err != nil {
		return nil, err
	}
	if err := pm.checkCatalogPrimary(ctx); err != nil {
		return nil, err
	}
	qs, err := pm.catalogQueryService()
	if err != nil {
		return nil, err
	}
	execCtx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()
	generation := pm.catalog.beginRead()
	// One statement, so the tablegroups and their shards come from the same
	// snapshot: a tablegroup is listed with its whole layout or not at all.
	res, err := qs.QueryAdminArgs(execCtx,
		"SELECT t.tablegroup_id, t.name, t.state, s.shard_name, coalesce(c.name, '') FROM multigres.tablegroup t "+
			"JOIN multigres.shard s ON s.tablegroup_id = t.tablegroup_id AND s.state <> $2 "+
			"LEFT JOIN multigres.foreign_tablegroup f ON f.tablegroup_id = t.tablegroup_id "+
			"LEFT JOIN multigres.connections c ON c.connection_id = f.connection_id "+
			"WHERE t.name <> $1 ORDER BY t.tablegroup_id, s.range_start NULLS FIRST",
		constants.DefaultTableGroup, shardStateRetired)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to list tablegroups")
	}
	if _, err := pm.catalog.awaitDurable(execCtx, generation); err != nil {
		return nil, err
	}
	groups := []*multipoolermanagerdatapb.TableGroup{}
	for _, row := range res.Rows {
		var id int64
		var name, state, shard, connection string
		if err := executor.ScanRow(row, &id, &name, &state, &shard, &connection); err != nil {
			return nil, mterrors.Wrap(err, "failed to read tablegroup row")
		}
		if n := len(groups); n == 0 || groups[n-1].TablegroupId != id {
			groups = append(groups, &multipoolermanagerdatapb.TableGroup{
				TablegroupId: id, Name: name, State: tableGroupStates[state], Connection: connection,
			})
		}
		last := groups[len(groups)-1]
		last.Shards = append(last.Shards, shard)
	}
	return groups, nil
}

// tableGroupPoolerRecords returns the topology records of the poolers of a
// tablegroup, by name, across every cell: a database's poolers may live in any
// of them. A cell that cannot be read is reported in the error while the
// records from the cells that answered are still returned, so a count built
// from them is never higher than the truth.
func (pm *MultipoolerManager) tableGroupPoolerRecords(ctx context.Context, tableGroup string) ([]*clustermetadatapb.Multipooler, error) {
	ctx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()
	database := pm.record.ShardRef().GetDatabase()
	cells, err := pm.topoClient.GetCellNames(ctx)
	if err != nil {
		return nil, fmt.Errorf("list cells: %w", err)
	}
	var records []*clustermetadatapb.Multipooler
	var errs []error
	for _, cell := range cells {
		infos, err := pm.topoClient.GetMultipoolersByCell(ctx, cell, &topoclient.GetMultipoolersByCellOptions{
			DatabaseShard: &topoclient.DatabaseShard{Database: database, TableGroup: tableGroup},
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("list poolers in cell %s: %w", cell, err))
			continue
		}
		for _, info := range infos {
			records = append(records, info.Multipooler)
		}
	}
	return records, errors.Join(errs...)
}

// tableGroupShardsServing counts the shards in req's layout that have a
// serving primary registered in topology for this tablegroup incarnation.
func (pm *MultipoolerManager) tableGroupShardsServing(ctx context.Context, req tableGroupOperationRequest) (int, error) {
	records, err := pm.tableGroupPoolerRecords(ctx, req.Name)
	return shardsServing(records, req), err
}

// shardsServing counts the shards in req's layout that have a serving primary
// among records (see poolerIsServingPrimaryOf).
func shardsServing(records []*clustermetadatapb.Multipooler, req tableGroupOperationRequest) int {
	serving := make(map[string]bool, len(req.Shards))
	for _, mp := range records {
		if poolerIsServingPrimaryOf(mp, req.TableGroupID) {
			serving[mp.GetShardRef().GetShard()] = true
		}
	}
	n := 0
	for _, shard := range req.Shards {
		if serving[shard] {
			n++
		}
	}
	return n
}

// poolersRegistered counts the records among records that carry a tablegroup
// incarnation's catalog id, whatever their state: a pooler that stopped
// gracefully leaves its record marked shut down, and one that crashed leaves
// it as it was, so the provisioner deleting the records is what brings the
// count to zero.
func poolersRegistered(records []*clustermetadatapb.Multipooler, tableGroupID int64) int {
	n := 0
	for _, mp := range records {
		if mp.GetTablegroupId() == tableGroupID {
			n++
		}
	}
	return n
}

// poolerIsServingPrimaryOf is the readiness rule for one pooler record: it
// belongs to the tablegroup incarnation being created, it is the routing
// primary of its shard, it is serving, and its process lifecycle is active
// (or unknown, for a record written by an older pooler). The tablegroup id is
// what excludes poolers left over from a dropped tablegroup of the same name.
func poolerIsServingPrimaryOf(mp *clustermetadatapb.Multipooler, tableGroupID int64) bool {
	lifecycle := mp.GetLifecycleStatus().GetStatus()
	return mp.GetTablegroupId() == tableGroupID &&
		mp.GetRoutingState().GetRole() == clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY &&
		mp.GetServingStatus() == clustermetadatapb.PoolerServingStatus_SERVING &&
		(lifecycle == clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE ||
			lifecycle == clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_UNKNOWN)
}
