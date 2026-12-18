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
	"encoding/json"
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
// row, so ChangeShardedTables is the only product code that writes those
// tables.
//
// The statements run in the client's transaction, which also holds the table
// on every shard of its tablegroup, and the catalog must not show a table
// that the client then rolls back. So nothing is written when the statement
// runs. The gateway keeps the changes and sends them in one call as it
// commits the client's transaction, and they are one writeCatalog write
// (routing_snapshot.go), like every other catalog write.
//
// Between the statement and that call, the gateway holds the tablegroup with
// multigres.lock_tablegroup (pg_catalog_declared.sql) in the client's
// transaction on the catalog shard: a shared row lock on the tablegroup,
// which DropTableGroup's FOR UPDATE NOWAIT is refused by. Any number of
// transactions hold a tablegroup at once, so sharded DDL in one transaction
// does not wait for another's.
//
// What the catalog cannot see is left to the gateway: that the key column
// exists in the table, is NOT NULL and has a type the shard index accepts.

// maxIdentifierBytes is the longest identifier PostgreSQL keeps (NAMEDATALEN
// - 1). The names of a registration, and a generated shard key name, stay
// within it, so that each can be written back in a statement.
const maxIdentifierBytes = 63

// shardKeyNameSuffix ends a generated primary shard key name, as _pkey ends a
// generated primary key constraint name.
const shardKeyNameSuffix = "_shard_key"

const (
	selectRegisteredTableSQL = "SELECT t.table_id, tg.tablegroup_id, tg.name FROM multigres.tablegroup_table t " +
		"JOIN multigres.tablegroup tg USING (tablegroup_id) WHERE t.schema_name = $1 AND t.table_name = $2"

	// FOR SHARE, not FOR UPDATE: the client's transaction holds the same row
	// with multigres.lock_tablegroup while this write runs, and a stronger
	// lock would wait for it. See lockUsableTableGroup.
	selectTableGroupForShareSQL = "SELECT tablegroup_id, state FROM multigres.tablegroup WHERE name = $1 FOR SHARE"

	// selectPrimaryShardKeySQL reads a table's active primary shard key: its
	// name, its shard index's name, and its columns, in key order, as a JSON
	// array.
	selectPrimaryShardKeySQL = "SELECT k.name, si.name, " +
		"(SELECT coalesce(jsonb_agg(c.column_name ORDER BY c.position), '[]')::text FROM multigres.shard_key_column c WHERE c.shard_key_id = k.shard_key_id) " +
		"FROM multigres.shard_key k JOIN multigres.shard_index si USING (shard_index_id) " +
		"WHERE k.table_id = $1 AND k.role = $2 AND k.state = $3"

	selectActiveShardNamesSQL = "SELECT shard_name FROM multigres.shard WHERE tablegroup_id = $1 AND state = $2 ORDER BY range_start NULLS FIRST"

	selectShardIndexSQL = "SELECT shard_index_id, type, params::text, state FROM multigres.shard_index WHERE name = $1"

	insertTableSQL = "INSERT INTO multigres.tablegroup_table (schema_name, table_name, tablegroup_id) VALUES ($1, $2, $3) RETURNING table_id"

	insertShardKeySQL = "INSERT INTO multigres.shard_key (table_id, shard_index_id, name, role, state) VALUES ($1, $2, $3, $4, $5) RETURNING shard_key_id"

	insertShardKeyColumnSQL = "INSERT INTO multigres.shard_key_column (shard_key_id, position, column_name) VALUES ($1, $2, $3)"

	deleteShardKeyColumnsSQL = "DELETE FROM multigres.shard_key_column WHERE shard_key_id IN (SELECT shard_key_id FROM multigres.shard_key WHERE table_id = $1)"

	deleteShardKeysSQL = "DELETE FROM multigres.shard_key WHERE table_id = $1"

	deleteTableSQL = "DELETE FROM multigres.tablegroup_table WHERE table_id = $1"
)

// ChangeShardedTables records and removes sharded tables in one catalog
// write. See the RPC's proto comment.
func (pm *MultipoolerManager) ChangeShardedTables(ctx context.Context, req *multipoolermanagerdatapb.ChangeShardedTablesRequest) (*multipoolermanagerdatapb.ChangeShardedTablesResponse, error) {
	// The gateway calls once it has committed the client's transaction on
	// the shards, so a caller that stops waiting must not leave those tables
	// without their catalog rows: neither the primary check, which queries
	// postgres, nor the write stops with it. Each bounds itself.
	ctx = context.WithoutCancel(ctx)
	if err := pm.checkTableGroupWriter(ctx); err != nil {
		return nil, err
	}
	if err := validateShardedTableChanges(req); err != nil {
		return nil, err
	}

	var applied []*multipoolermanagerdatapb.ShardedTableChange
	versions, err := pm.writeCatalog(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		applied = applied[:0]
		for _, change := range req.GetChanges() {
			var wrote bool
			var err error
			if r := change.GetRegister(); r != nil {
				wrote, err = registerShardedTableTx(ctx, tx, r)
			} else {
				wrote, err = unregisterShardedTableTx(ctx, tx, change.GetUnregister())
			}
			if err != nil {
				return catalogNoSnapshotChange, err
			}
			if wrote {
				applied = append(applied, change)
			}
		}
		if len(applied) == 0 {
			return catalogNoSnapshotChange, nil
		}
		// A statement that names a table is planned differently once the
		// table is sharded, and once it no longer is.
		return catalogInvalidatesPlans, nil
	})
	if err != nil {
		return nil, err
	}
	for _, change := range applied {
		if r := change.GetRegister(); r != nil {
			pm.logger.InfoContext(ctx, "registered a sharded table",
				"schema", r.GetSchemaName(), "table", r.GetTableName(), "tablegroup", r.GetTablegroup(),
				"shard_index", r.GetShardIndex(), "routing_version", versions.routingVersion)
			continue
		}
		u := change.GetUnregister()
		pm.logger.InfoContext(ctx, "unregistered a sharded table",
			"schema", u.GetSchemaName(), "table", u.GetTableName(), "table_id", u.GetTableId(),
			"routing_version", versions.routingVersion)
	}
	return &multipoolermanagerdatapb.ChangeShardedTablesResponse{
		RoutingVersion: versions.routingVersion, PlanEpoch: versions.planEpoch,
	}, nil
}

// validateShardedTableChanges checks what needs no catalog read.
func validateShardedTableChanges(req *multipoolermanagerdatapb.ChangeShardedTablesRequest) error {
	if len(req.GetChanges()) == 0 {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "no sharded table changes given")
	}
	for i, change := range req.GetChanges() {
		var err error
		switch {
		case change.GetRegister() != nil:
			err = validateShardedTableRegistration(change.GetRegister())
		case change.GetUnregister() != nil:
			err = validateShardedTableRemoval(change.GetUnregister())
		default:
			err = mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "it neither registers nor unregisters a table")
		}
		if err != nil {
			return mterrors.Wrapf(err, "sharded table change %d", i+1)
		}
	}
	return nil
}

func validateShardedTableRegistration(r *multipoolermanagerdatapb.ShardedTableRegistration) error {
	switch {
	case r.GetTablegroup() == "":
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a sharded table needs a tablegroup")
	case r.GetSchemaName() == "" || r.GetTableName() == "":
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a sharded table needs a schema and a table name")
	case r.GetShardIndex() == "":
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a primary shard key needs a shard index")
	case len(r.GetShardKeyColumns()) == 0:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a primary shard key needs at least one column")
	case len(r.GetShards()) == 0:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a registration names the shards the table was created on")
	}
	// PostgreSQL cuts a longer name short, so the catalog would name a table,
	// a column or a key that the shards know under another name.
	names := append([]string{r.GetSchemaName(), r.GetTableName(), r.GetShardKeyName()}, r.GetShardKeyColumns()...)
	for _, name := range names {
		if len(name) > maxIdentifierBytes {
			return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "name %q is longer than %d bytes", name, maxIdentifierBytes)
		}
	}
	seen := make(map[string]struct{}, len(r.GetShardKeyColumns()))
	for _, column := range r.GetShardKeyColumns() {
		if column == "" {
			return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a shard key column needs a name")
		}
		if _, dup := seen[column]; dup {
			return mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSInvalidTableDefinition,
				fmt.Sprintf("column %q appears twice in the primary shard key", column), ""), mtrpcpb.Code_INVALID_ARGUMENT)
		}
		seen[column] = struct{}{}
	}
	if r.GetTablegroup() == constants.DefaultTableGroup {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"tables in the %s tablegroup cannot have a shard key", constants.DefaultTableGroup)
	}
	return nil
}

func validateShardedTableRemoval(u *multipoolermanagerdatapb.ShardedTableRemoval) error {
	switch {
	case u.GetSchemaName() == "" || u.GetTableName() == "":
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a sharded table needs a schema and a table name")
	case u.GetTableId() <= 0:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a removal names the catalog id of the table that was dropped")
	case len(u.GetShards()) == 0:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a removal names the shards the table was dropped on")
	}
	// As for a registration: a longer name is not the name of any table.
	for _, name := range []string{u.GetSchemaName(), u.GetTableName()} {
		if len(name) > maxIdentifierBytes {
			return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
				"name %q is longer than %d bytes", name, maxIdentifierBytes)
		}
	}
	return nil
}

// registerShardedTableTx writes one registration, and reports whether it
// wrote anything. A name that is already registered writes nothing when the
// registration says if_not_exists and the table is in the same tablegroup,
// or when the table is registered exactly as the registration describes it:
// the gateway repeats a call whose answer it lost, and by then it has
// committed the table on the shards. It runs under the catalog_state lock,
// so nothing it reads changes before it writes.
func registerShardedTableTx(ctx context.Context, tx executor.InternalTx, r *multipoolermanagerdatapb.ShardedTableRegistration) (bool, error) {
	// A name is looked up before it is inserted, rather than left to the
	// unique constraint: a constraint violation aborts the transaction, and
	// a registration that changes nothing must leave it usable for the
	// changes that follow.
	registered, found, err := registeredTable(ctx, tx, r.GetSchemaName(), r.GetTableName())
	if err != nil {
		return false, err
	}
	keyName := r.GetShardKeyName()
	if keyName == "" {
		keyName = generatedShardKeyName(r.GetTableName())
	}
	if found {
		// IF NOT EXISTS is a no-op only where the statement was one: on the
		// shards of the tablegroup that has the table, PostgreSQL skipped the
		// CREATE TABLE. A table registered in another tablegroup is on other
		// shards, so the statement did create one on these, under a name the
		// catalog has given away, and skipping the registration would hide
		// that.
		if r.GetIfNotExists() && registered.tableGroup == r.GetTablegroup() {
			return false, nil
		}
		same, err := registeredAs(ctx, tx, registered, r, keyName)
		if err != nil {
			return false, err
		}
		if same {
			return false, nil
		}
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSDuplicateTable,
			fmt.Sprintf("relation %q already exists", r.GetTableName()),
			fmt.Sprintf("Table %q.%q is in tablegroup %q.", r.GetSchemaName(), r.GetTableName(), registered.tableGroup))
		return false, mterrors.WithCode(diag, mtrpcpb.Code_ALREADY_EXISTS)
	}

	tableGroupID, err := lockUsableTableGroup(ctx, tx, r.GetTablegroup())
	if err != nil {
		return false, err
	}
	if err := requireActiveShards(ctx, tx, tableGroupID, r.GetTablegroup(), r.GetShards()); err != nil {
		return false, err
	}
	index, err := usableShardIndex(ctx, tx, r.GetShardIndex(), r.GetShardKeyColumns())
	if err != nil {
		return false, err
	}

	res, err := tx.QueryArgs(ctx, insertTableSQL, r.GetSchemaName(), r.GetTableName(), tableGroupID)
	if err != nil {
		return false, mterrors.Wrap(err, "failed to insert the table")
	}
	var tableID int64
	if err := executor.ScanSingleRow(res, &tableID); err != nil {
		return false, mterrors.Wrap(err, "failed to read the new table id")
	}
	res, err = tx.QueryArgs(ctx, insertShardKeySQL, tableID, index.id, keyName, shardKeyRolePrimary, shardStateActive)
	if err != nil {
		return false, mterrors.Wrap(err, "failed to insert the primary shard key")
	}
	var keyID int64
	if err := executor.ScanSingleRow(res, &keyID); err != nil {
		return false, mterrors.Wrap(err, "failed to read the new shard key id")
	}
	for i, column := range r.GetShardKeyColumns() {
		if _, err := tx.QueryArgs(ctx, insertShardKeyColumnSQL, keyID, i+1, column); err != nil {
			return false, mterrors.Wrap(err, "failed to insert a shard key column")
		}
	}
	return true, nil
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

// registeredAs reports whether table is registered as r describes it: in the
// same tablegroup, with an active primary shard key of the same name, shard
// index and columns.
func registeredAs(ctx context.Context, tx executor.InternalTx, table catalogTable, r *multipoolermanagerdatapb.ShardedTableRegistration, keyName string) (bool, error) {
	if table.tableGroup != r.GetTablegroup() {
		return false, nil
	}
	res, err := tx.QueryArgs(ctx, selectPrimaryShardKeySQL, table.id, shardKeyRolePrimary, shardStateActive)
	if err != nil {
		return false, mterrors.Wrap(err, "failed to read the table's primary shard key")
	}
	if len(res.Rows) != 1 {
		return false, nil
	}
	var name, index, columnsJSON string
	if err := executor.ScanRow(res.Rows[0], &name, &index, &columnsJSON); err != nil {
		return false, mterrors.Wrap(err, "failed to read the primary shard key row")
	}
	var columns []string
	if err := json.Unmarshal([]byte(columnsJSON), &columns); err != nil {
		return false, mterrors.Wrap(err, "failed to read the primary shard key's columns")
	}
	return name == keyName && index == r.GetShardIndex() && slices.Equal(columns, r.GetShardKeyColumns()), nil
}

// lockUsableTableGroup returns the id of the tablegroup a table is registered
// in, with its row locked, or refuses it: it must exist, be active and be
// managed. The row lock is what DropTableGroup asks of whatever assigns
// tables to a tablegroup. It is a shared one, because the client's
// transaction, on another connection, holds the same row with
// multigres.lock_tablegroup until this write has returned; FOR UPDATE would
// wait for that transaction, which is waiting for this write.
func lockUsableTableGroup(ctx context.Context, tx executor.InternalTx, name string) (int64, error) {
	res, err := tx.QueryArgs(ctx, selectTableGroupForShareSQL, name)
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
	return id, nil
}

// requireActiveShards refuses a change the gateway ran on shards that are not
// the tablegroup's active shards: it planned the statement on a snapshot the
// catalog has moved on from, so some shard has a table the others lack, or
// kept one the others dropped.
func requireActiveShards(ctx context.Context, tx executor.InternalTx, tableGroupID int64, tableGroup string, ranOn []string) error {
	res, err := tx.QueryArgs(ctx, selectActiveShardNamesSQL, tableGroupID, shardStateActive)
	if err != nil {
		return mterrors.Wrap(err, "failed to list the tablegroup's active shards")
	}
	active := make([]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		var name string
		if err := executor.ScanRow(row, &name); err != nil {
			return mterrors.Wrap(err, "failed to read shard row")
		}
		active = append(active, name)
	}
	// The order the gateway lists them in does not matter, only that it left
	// none out and added none.
	sortedRanOn := slices.Sorted(slices.Values(ranOn))
	if !slices.Equal(slices.Sorted(slices.Values(active)), sortedRanOn) {
		return mterrors.Errorf(mtrpcpb.Code_ABORTED,
			"the active shards of tablegroup %q are %v, and the statement ran on %v", tableGroup, active, ranOn)
	}
	return nil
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

// unregisterShardedTableTx deletes one table's rows, and reports whether it
// deleted anything. A table that is not registered is left at that: the
// gateway has dropped it on the shards, so the catalog already says what it
// should, and failing the call would only keep the transaction's other
// changes out of the catalog. So is a name that is registered under another
// id: the table the gateway dropped is gone from the catalog, as a call it
// is repeating left it, and the name has since been given to a new table,
// which is not the gateway's to remove.
func unregisterShardedTableTx(ctx context.Context, tx executor.InternalTx, u *multipoolermanagerdatapb.ShardedTableRemoval) (bool, error) {
	table, found, err := registeredTable(ctx, tx, u.GetSchemaName(), u.GetTableName())
	if err != nil {
		return false, err
	}
	if !found || table.id != u.GetTableId() {
		return false, nil
	}
	if err := requireActiveShards(ctx, tx, table.tableGroupID, table.tableGroup, u.GetShards()); err != nil {
		return false, err
	}
	for _, stmt := range []string{deleteShardKeyColumnsSQL, deleteShardKeysSQL, deleteTableSQL} {
		if _, err := tx.QueryArgs(ctx, stmt, table.id); err != nil {
			return false, mterrors.Wrap(err, "failed to delete the table's catalog rows")
		}
	}
	return true, nil
}
