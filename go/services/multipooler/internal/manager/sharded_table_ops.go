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
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardindex"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// The catalog side of sharded table DDL (docs/sharding/ddl.md). A sharded
// table is a table with a primary shard key in a managed tablegroup other than
// the default one: a tablegroup_table row, one active primary shard_key row
// and its shard_key_column rows. A table without a shard key has no catalog
// row, so these two calls are the only product code that writes those tables.
//
// RegisterShardedTable writes the rows for CREATE TABLE ... PRIMARY SHARD KEY
// ... TABLEGROUP and UnregisterShardedTable deletes them for DROP TABLE. Both
// write in a held catalog transaction (catalog_transaction.go), which the
// gateway commits or rolls back with the client's transaction.
//
// What the catalog cannot see is left to the gateway: that the key column
// exists in the table, is NOT NULL and has a type the shard index accepts.
// The registration returns the shard index's type and parameters for that.

// maxIdentifierBytes is the longest identifier PostgreSQL keeps (NAMEDATALEN
// - 1). A generated shard key name stays within it, so the name can be
// written back in a statement.
const maxIdentifierBytes = 63

// shardKeyNameSuffix ends a generated primary shard key name, as _pkey ends a
// generated primary key constraint name.
const shardKeyNameSuffix = "_shard_key"

const (
	selectRegisteredTableSQL = "SELECT t.table_id, tg.tablegroup_id, tg.name FROM multigres.tablegroup_table t " +
		"JOIN multigres.tablegroup tg USING (tablegroup_id) WHERE t.schema_name = $1 AND t.table_name = $2"

	selectActiveShardNamesSQL = "SELECT shard_name FROM multigres.shard WHERE tablegroup_id = $1 AND state = $2 ORDER BY range_start NULLS FIRST"

	countTableGroupRulesSQL = "SELECT count(*) FROM multigres.routing_rule WHERE from_tablegroup_id = $1 OR to_tablegroup_id = $1"

	selectShardIndexSQL = "SELECT shard_index_id, type, params::text, state FROM multigres.shard_index WHERE name = $1"

	insertTableSQL = "INSERT INTO multigres.tablegroup_table (schema_name, table_name, tablegroup_id) VALUES ($1, $2, $3) RETURNING table_id"

	insertShardKeySQL = "INSERT INTO multigres.shard_key (table_id, shard_index_id, name, role, state) VALUES ($1, $2, $3, $4, $5) RETURNING shard_key_id"

	insertShardKeyColumnSQL = "INSERT INTO multigres.shard_key_column (shard_key_id, position, column_name) VALUES ($1, $2, $3)"

	countTableRulesSQL = "SELECT count(*) FROM multigres.routing_rule WHERE from_table_id = $1 " +
		"OR to_shard_key_id IN (SELECT shard_key_id FROM multigres.shard_key WHERE table_id = $1)"

	deleteShardKeyColumnsSQL = "DELETE FROM multigres.shard_key_column WHERE shard_key_id IN (SELECT shard_key_id FROM multigres.shard_key WHERE table_id = $1)"

	deleteShardKeysSQL = "DELETE FROM multigres.shard_key WHERE table_id = $1"

	deleteTableSQL = "DELETE FROM multigres.tablegroup_table WHERE table_id = $1"
)

// RegisterShardedTable records a sharded table in the held catalog
// transaction the request names, opening one when it names none. See the RPC's
// proto comment.
func (pm *MultipoolerManager) RegisterShardedTable(ctx context.Context, req *multipoolermanagerdatapb.RegisterShardedTableRequest) (*multipoolermanagerdatapb.RegisterShardedTableResponse, error) {
	if err := validateRegisterShardedTable(req); err != nil {
		return nil, err
	}
	var resp *multipoolermanagerdatapb.RegisterShardedTableResponse
	id, err := pm.writeHeldCatalog(ctx, req.GetCatalogTransactionId(),
		func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
			var err error
			if resp, err = registerShardedTableTx(ctx, tx, req); err != nil {
				return catalogNoSnapshotChange, err
			}
			if resp.GetAlreadyExists() {
				return catalogNoSnapshotChange, nil
			}
			// A statement that names the table is planned differently once the
			// table is sharded.
			return catalogInvalidatesPlans, nil
		})
	if err != nil {
		return nil, err
	}
	resp.CatalogTransactionId = id
	if !resp.GetAlreadyExists() {
		pm.logger.InfoContext(ctx, "registered a sharded table in a held catalog transaction",
			"schema", req.GetSchemaName(), "table", req.GetTableName(), "tablegroup", req.GetTablegroup(),
			"table_id", resp.GetTableId(), "shard_key", resp.GetShardKeyName(), "shard_index", req.GetShardIndex(),
			"catalog_transaction_id", id)
	}
	return resp, nil
}

// validateRegisterShardedTable checks what needs no catalog read.
func validateRegisterShardedTable(req *multipoolermanagerdatapb.RegisterShardedTableRequest) error {
	switch {
	case req.GetTablegroup() == "":
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a sharded table needs a tablegroup")
	case req.GetSchemaName() == "" || req.GetTableName() == "":
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a sharded table needs a schema and a table name")
	case req.GetShardIndex() == "":
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a primary shard key needs a shard index")
	case len(req.GetShardKeyColumns()) == 0:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a primary shard key needs at least one column")
	case len(req.GetShardKeyName()) > maxIdentifierBytes:
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "shard key name %q is longer than %d bytes", req.GetShardKeyName(), maxIdentifierBytes)
	}
	seen := make(map[string]struct{}, len(req.GetShardKeyColumns()))
	for _, column := range req.GetShardKeyColumns() {
		if column == "" {
			return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a shard key column needs a name")
		}
		if _, dup := seen[column]; dup {
			return mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSInvalidTableDefinition,
				fmt.Sprintf("column %q appears twice in the primary shard key", column), ""), mtrpcpb.Code_INVALID_ARGUMENT)
		}
		seen[column] = struct{}{}
	}
	if req.GetTablegroup() == constants.DefaultTableGroup {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"tables in the %s tablegroup cannot have a shard key", constants.DefaultTableGroup)
	}
	return nil
}

// registerShardedTableTx is the registration's catalog write. It runs under
// the catalog_state lock, so nothing it reads changes before it writes.
func registerShardedTableTx(ctx context.Context, tx executor.InternalTx, req *multipoolermanagerdatapb.RegisterShardedTableRequest) (*multipoolermanagerdatapb.RegisterShardedTableResponse, error) {
	// A name is looked up before it is inserted, rather than left to the
	// unique constraint: a constraint violation aborts the transaction, and
	// IF NOT EXISTS must leave it usable.
	registered, found, err := registeredTable(ctx, tx, req.GetSchemaName(), req.GetTableName())
	if err != nil {
		return nil, err
	}
	if found {
		if req.GetIfNotExists() {
			return &multipoolermanagerdatapb.RegisterShardedTableResponse{AlreadyExists: true}, nil
		}
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSDuplicateTable,
			fmt.Sprintf("relation %q already exists", req.GetTableName()),
			fmt.Sprintf("Table %q.%q is in tablegroup %q.", req.GetSchemaName(), req.GetTableName(), registered.tableGroup))
		return nil, mterrors.WithCode(diag, mtrpcpb.Code_ALREADY_EXISTS)
	}

	tableGroupID, err := lockUsableTableGroup(ctx, tx, req.GetTablegroup())
	if err != nil {
		return nil, err
	}
	shards, err := activeShardNames(ctx, tx, tableGroupID)
	if err != nil {
		return nil, err
	}
	if len(shards) == 0 {
		return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "tablegroup %q has no active shards", req.GetTablegroup())
	}
	index, err := usableShardIndex(ctx, tx, req.GetShardIndex(), req.GetShardKeyColumns())
	if err != nil {
		return nil, err
	}

	res, err := tx.QueryArgs(ctx, insertTableSQL, req.GetSchemaName(), req.GetTableName(), tableGroupID)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to insert the table")
	}
	var tableID int64
	if err := executor.ScanSingleRow(res, &tableID); err != nil {
		return nil, mterrors.Wrap(err, "failed to read the new table id")
	}
	keyName := req.GetShardKeyName()
	if keyName == "" {
		keyName = generatedShardKeyName(req.GetTableName())
	}
	res, err = tx.QueryArgs(ctx, insertShardKeySQL, tableID, index.id, keyName, shardKeyRolePrimary, shardStateActive)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to insert the primary shard key")
	}
	var keyID int64
	if err := executor.ScanSingleRow(res, &keyID); err != nil {
		return nil, mterrors.Wrap(err, "failed to read the new shard key id")
	}
	for i, column := range req.GetShardKeyColumns() {
		if _, err := tx.QueryArgs(ctx, insertShardKeyColumnSQL, keyID, i+1, column); err != nil {
			return nil, mterrors.Wrap(err, "failed to insert a shard key column")
		}
	}
	return &multipoolermanagerdatapb.RegisterShardedTableResponse{
		Shards: shards, TableId: tableID, ShardKeyName: keyName,
		ShardIndexType: index.typ, ShardIndexParams: index.params,
	}, nil
}

// catalogTable is a tablegroup_table row and the tablegroup it names.
type catalogTable struct {
	id           int64
	tableGroupID int64
	tableGroup   string
}

// registeredTable looks a table up in the catalog, and reports whether it has
// a row at all.
func registeredTable(ctx context.Context, tx executor.InternalTx, schema, table string) (catalogTable, bool, error) {
	res, err := tx.QueryArgs(ctx, selectRegisteredTableSQL, schema, table)
	if err != nil {
		return catalogTable{}, false, mterrors.Wrap(err, "failed to look up the table")
	}
	if len(res.Rows) == 0 {
		return catalogTable{}, false, nil
	}
	var t catalogTable
	if err := executor.ScanRow(res.Rows[0], &t.id, &t.tableGroupID, &t.tableGroup); err != nil {
		return catalogTable{}, false, mterrors.Wrap(err, "failed to read the table row")
	}
	return t, true, nil
}

// lockUsableTableGroup returns the id of the tablegroup a table is being
// created in, with its row locked, or refuses it: it must exist, be active
// and managed, and not be the source or target of a routing rule. The row
// lock is what DropTableGroup asks of whatever assigns tables to a tablegroup.
func lockUsableTableGroup(ctx context.Context, tx executor.InternalTx, name string) (int64, error) {
	res, err := tx.QueryArgs(ctx, "SELECT tablegroup_id, state FROM multigres.tablegroup WHERE name = $1 FOR UPDATE", name)
	if err != nil {
		return 0, mterrors.Wrap(err, "failed to look up tablegroup")
	}
	if len(res.Rows) == 0 {
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedObject, fmt.Sprintf("tablegroup %q does not exist", name), "")
		return 0, mterrors.WithCode(diag, mtrpcpb.Code_NOT_FOUND)
	}
	var id int64
	var state string
	if err := executor.ScanRow(res.Rows[0], &id, &state); err != nil {
		return 0, mterrors.Wrap(err, "failed to read tablegroup row")
	}
	if state != tableGroupStateActive {
		return 0, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "tablegroup %q is %s, not active", name, state)
	}
	connection, err := tableGroupConnection(ctx, tx, id)
	if err != nil {
		return 0, err
	}
	if connection != "" {
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSWrongObjectType,
			fmt.Sprintf("tablegroup %q is a foreign tablegroup", name),
			"Tables cannot be created in a foreign tablegroup.")
		return 0, mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
	}
	// A routing rule means an operation is moving the tablegroup's data. A
	// table created now would exist only where the operation started from.
	res, err = tx.QueryArgs(ctx, countTableGroupRulesSQL, id)
	if err != nil {
		return 0, mterrors.Wrap(err, "failed to count the tablegroup's routing rules")
	}
	var rules int64
	if err := executor.ScanSingleRow(res, &rules); err != nil {
		return 0, mterrors.Wrap(err, "failed to read the tablegroup's routing rule count")
	}
	if rules > 0 {
		return 0, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"tablegroup %q is the source or target of %d routing rule(s); retry once the operation that owns them has finished", name, rules)
	}
	return id, nil
}

// activeShardNames returns a tablegroup's active shard names in range order,
// as tableGroupShardNames orders them.
func activeShardNames(ctx context.Context, tx executor.InternalTx, tableGroupID int64) ([]string, error) {
	res, err := tx.QueryArgs(ctx, selectActiveShardNamesSQL, tableGroupID, shardStateActive)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to list the tablegroup's active shards")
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

// catalogShardIndex is a shard_index row.
type catalogShardIndex struct {
	id          int64
	typ, params string
}

// usableShardIndex returns the shard index a primary shard key on columns
// uses, or refuses it: it must exist, be active, be of a type this binary
// implements, map a value to one place, and take that many columns.
func usableShardIndex(ctx context.Context, tx executor.InternalTx, name string, columns []string) (catalogShardIndex, error) {
	res, err := tx.QueryArgs(ctx, selectShardIndexSQL, name)
	if err != nil {
		return catalogShardIndex{}, mterrors.Wrap(err, "failed to look up the shard index")
	}
	if len(res.Rows) == 0 {
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedObject, fmt.Sprintf("shard index %q does not exist", name), "")
		return catalogShardIndex{}, mterrors.WithCode(diag, mtrpcpb.Code_NOT_FOUND)
	}
	var index catalogShardIndex
	var state string
	if err := executor.ScanRow(res.Rows[0], &index.id, &index.typ, &index.params, &state); err != nil {
		return catalogShardIndex{}, mterrors.Wrap(err, "failed to read the shard index row")
	}
	if state != shardStateActive {
		return catalogShardIndex{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "shard index %q is %s, not active", name, state)
	}
	if _, err := shardindex.ForPrimaryShardKey(name, index.typ, index.params, len(columns)); err != nil {
		return catalogShardIndex{}, mterrors.WithCode(err, mtrpcpb.Code_FAILED_PRECONDITION)
	}
	return index, nil
}

// generatedShardKeyName names a primary shard key the statement did not name:
// <table>_shard_key, with the table name cut, at a character boundary, so
// that the whole fits in an identifier.
func generatedShardKeyName(table string) string {
	keep := maxIdentifierBytes - len(shardKeyNameSuffix)
	if len(table) > keep {
		for keep > 0 && !utf8.RuneStart(table[keep]) {
			keep--
		}
		table = table[:keep]
	}
	return table + shardKeyNameSuffix
}

// UnregisterShardedTable removes a sharded table's rows in the held catalog
// transaction the request names, opening one when it names none. See the RPC's
// proto comment.
func (pm *MultipoolerManager) UnregisterShardedTable(ctx context.Context, req *multipoolermanagerdatapb.UnregisterShardedTableRequest) (*multipoolermanagerdatapb.UnregisterShardedTableResponse, error) {
	if req.GetSchemaName() == "" || req.GetTableName() == "" {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a sharded table needs a schema and a table name")
	}
	id, err := pm.writeHeldCatalog(ctx, req.GetCatalogTransactionId(),
		func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
			if err := unregisterShardedTableTx(ctx, tx, req); err != nil {
				return catalogNoSnapshotChange, err
			}
			return catalogInvalidatesPlans, nil
		})
	if err != nil {
		return nil, err
	}
	pm.logger.InfoContext(ctx, "unregistered a sharded table in a held catalog transaction",
		"schema", req.GetSchemaName(), "table", req.GetTableName(), "catalog_transaction_id", id)
	return &multipoolermanagerdatapb.UnregisterShardedTableResponse{CatalogTransactionId: id}, nil
}

// unregisterShardedTableTx is the removal's catalog write.
func unregisterShardedTableTx(ctx context.Context, tx executor.InternalTx, req *multipoolermanagerdatapb.UnregisterShardedTableRequest) error {
	table, found, err := registeredTable(ctx, tx, req.GetSchemaName(), req.GetTableName())
	if err != nil {
		return err
	}
	tableID, tableGroup := table.id, table.tableGroup
	if !found {
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedTable,
			fmt.Sprintf("table %q.%q is not a sharded table", req.GetSchemaName(), req.GetTableName()), "")
		return mterrors.WithCode(diag, mtrpcpb.Code_NOT_FOUND)
	}
	// The gateway drops the table on the shards its snapshot listed. If the
	// catalog has since moved the table or changed the shards, some shard
	// would keep the table, so the client's transaction must not go on.
	if want := req.GetTablegroup(); want != "" && want != tableGroup {
		return mterrors.Errorf(mtrpcpb.Code_ABORTED,
			"table %q.%q is in tablegroup %q, not %q; retry", req.GetSchemaName(), req.GetTableName(), tableGroup, want)
	}
	if want := req.GetShards(); len(want) > 0 {
		shards, err := activeShardNames(ctx, tx, table.tableGroupID)
		if err != nil {
			return err
		}
		if !slices.Equal(shards, want) {
			return mterrors.Errorf(mtrpcpb.Code_ABORTED,
				"the shards of tablegroup %q changed to %v while table %q.%q was dropped on %v; retry",
				tableGroup, shards, req.GetSchemaName(), req.GetTableName(), want)
		}
	}
	res, err := tx.QueryArgs(ctx, countTableRulesSQL, tableID)
	if err != nil {
		return mterrors.Wrap(err, "failed to count the table's routing rules")
	}
	var rules int64
	if err := executor.ScanSingleRow(res, &rules); err != nil {
		return mterrors.Wrap(err, "failed to read the table's routing rule count")
	}
	if rules > 0 {
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"table %q.%q is named by %d routing rule(s); retry once the operation that owns them has finished",
			req.GetSchemaName(), req.GetTableName(), rules)
	}
	for _, stmt := range []string{deleteShardKeyColumnsSQL, deleteShardKeysSQL, deleteTableSQL} {
		if _, err := tx.QueryArgs(ctx, stmt, tableID); err != nil {
			return mterrors.Wrap(err, "failed to delete the table's catalog rows")
		}
	}
	return nil
}
