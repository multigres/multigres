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
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// The catalog side of sharded table DDL (docs/sharding/ddl.md). A sharded
// table is a table with a primary shard key in a managed tablegroup other than
// the default one: a tablegroup_table row, one active primary shard_key row
// and its shard_key_column rows. A table without a shard key has no catalog
// row, so CommitShardedTableChanges is the only product code that writes
// those tables.
//
// The statements run in the client's transaction, which also holds the table
// on every shard of its tablegroup, and the catalog must not show a table
// that the client then rolls back. So a statement writes an intent
// (multigres.table_intent), not the table: BeginShardedTableChange makes every
// check the catalog can make and records what the statement will do and which
// transaction it runs in. The intent reserves the table's name and keeps its
// tablegroup from being dropped, with no lock held between the statement and
// the commit: whatever would conflict reads the intents in its own catalog
// write. When the client commits, CommitShardedTableChanges turns the
// transaction's intents into the catalog's rows; when it rolls back,
// AbortShardedTableChanges deletes them. Each is one catalogStore.write write
// (catalog_store.go), like every other catalog write.
//
// The gateway makes each of those calls once. An intent that none of them
// removed, because the gateway or the call failed, stays until an
// AbortShardedTableChanges call names it: nothing finds it yet. An intent
// names its transaction as the shard knows it so that the catalog primary
// can, by asking the shard what became of the transaction
// (docs/sharding/tablegroup-operations.md).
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

// The kinds of a sharded table intent, matching the CHECK constraint in
// pg_catalog_declared.sql.
const (
	tableIntentCreate = "create"
	tableIntentDrop   = "drop"
)

// tableIntentColumns are the columns readTableIntent reads, with the ones
// only one kind of intent has read as zero values for the other.
const tableIntentColumns = "i.intent_id, i.kind, i.schema_name, i.table_name, i.tablegroup_id, " +
	"coalesce(i.table_id, 0), coalesce(i.shard_index_id, 0), coalesce(i.shard_key_name, ''), " +
	"coalesce(i.shard_key_columns::text, '[]'), coalesce(i.replaces_intent_id, 0), " +
	"i.shard_id, i.xact_id, i.xact_start_usec"

const (
	selectRegisteredTableSQL = "SELECT t.table_id, tg.tablegroup_id, tg.name FROM multigres.tablegroup_table t " +
		"JOIN multigres.tablegroup tg USING (tablegroup_id) WHERE t.schema_name = $1 AND t.table_name = $2"

	// No row lock: DropTableGroup, which changes the tablegroup's state, is a
	// catalog write too, so the catalog_state lock keeps it from running
	// between this read and the intent's insert.
	selectTableGroupSQL = "SELECT tablegroup_id, state FROM multigres.tablegroup WHERE name = $1"

	selectActiveShardsSQL = "SELECT shard_id, shard_name FROM multigres.shard WHERE tablegroup_id = $1 AND state = $2 ORDER BY range_start NULLS FIRST"

	selectShardIndexSQL = "SELECT shard_index_id, type, params::text, state FROM multigres.shard_index WHERE name = $1"

	insertTableSQL = "INSERT INTO multigres.tablegroup_table (schema_name, table_name, tablegroup_id) VALUES ($1, $2, $3) RETURNING table_id"

	insertShardKeySQL = "INSERT INTO multigres.shard_key (table_id, shard_index_id, name, role, state) VALUES ($1, $2, $3, $4, $5) RETURNING shard_key_id"

	insertShardKeyColumnSQL = "INSERT INTO multigres.shard_key_column (shard_key_id, position, column_name) VALUES ($1, $2, $3)"

	deleteShardKeyColumnsSQL = "DELETE FROM multigres.shard_key_column WHERE shard_key_id IN (SELECT shard_key_id FROM multigres.shard_key WHERE table_id = $1)"

	deleteShardKeysSQL = "DELETE FROM multigres.shard_key WHERE table_id = $1"

	deleteTableSQL = "DELETE FROM multigres.tablegroup_table WHERE table_id = $1"

	selectTableIntentSQL = "SELECT " + tableIntentColumns + " FROM multigres.table_intent i WHERE i.intent_id = $1"

	// selectCreateIntentSQL finds the intent that is creating a table of a
	// name, and selectDropIntentSQL the one that is dropping a table, each
	// with its transaction. Each has at most one, by the table's partial
	// unique indexes.
	selectCreateIntentSQL = "SELECT intent_id, shard_id, xact_id, xact_start_usec FROM multigres.table_intent " +
		"WHERE kind = '" + tableIntentCreate + "' AND schema_name = $1 AND table_name = $2"
	selectDropIntentSQL = "SELECT intent_id, shard_id, xact_id, xact_start_usec FROM multigres.table_intent " +
		"WHERE kind = '" + tableIntentDrop + "' AND table_id = $1"

	insertCreateIntentSQL = "INSERT INTO multigres.table_intent (kind, schema_name, table_name, tablegroup_id, " +
		"shard_index_id, shard_key_name, shard_key_columns, replaces_intent_id, " +
		"shard_id, xact_id, xact_start_usec, coordinator_term, leader_subterm) " +
		"VALUES ('" + tableIntentCreate + "', $1, $2, $3, $4, $5, $6::jsonb, NULLIF($7::bigint, 0), $8, $9, $10, $11, $12) RETURNING intent_id"

	insertDropIntentSQL = "INSERT INTO multigres.table_intent (kind, schema_name, table_name, tablegroup_id, table_id, " +
		"shard_id, xact_id, xact_start_usec, coordinator_term, leader_subterm) " +
		"VALUES ('" + tableIntentDrop + "', $1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING intent_id"

	deleteTableIntentSQL = "DELETE FROM multigres.table_intent WHERE intent_id = $1 RETURNING intent_id"

	// deleteTransactionIntentsSQL deletes every intent of one transaction.
	deleteTransactionIntentsSQL = "DELETE FROM multigres.table_intent " +
		"WHERE shard_id = $1 AND xact_id = $2 AND xact_start_usec = $3 RETURNING intent_id"

	// selectTransactionShardSQL finds the shard a ShardTransaction names,
	// whatever its state.
	selectTransactionShardSQL = "SELECT s.shard_id FROM multigres.shard s JOIN multigres.tablegroup t USING (tablegroup_id) " +
		"WHERE t.name = $1 AND s.shard_name = $2"

	countTableGroupIntentsSQL = "SELECT count(*) FROM multigres.table_intent WHERE tablegroup_id = $1"
)

// intentTransaction is the client transaction an intent belongs to, as the
// catalog stores it: the shard, the transaction's id there, and when it began
// there. Every intent a transaction writes in one tablegroup has the same
// one, and no other transaction's has.
type intentTransaction struct {
	shardID       int64
	xactID        int64
	xactStartUsec int64
}

// tableIntent is a multigres.table_intent row.
type tableIntent struct {
	id           int64
	kind         string
	schema       string
	table        string
	tableGroupID int64
	// tableID is the table a drop intent removes.
	tableID int64
	// shardIndexID, keyName and keyColumns are the primary shard key a
	// create intent records.
	shardIndexID int64
	keyName      string
	keyColumns   []string
	// replaces is the drop intent that frees a create intent's name, or 0.
	replaces int64
	txn      intentTransaction
}

// readTableIntent reads an intent, and reports whether it is recorded.
func readTableIntent(ctx context.Context, tx executor.InternalTx, id int64) (tableIntent, bool, error) {
	res, err := tx.QueryArgs(ctx, selectTableIntentSQL, id)
	if err != nil {
		return tableIntent{}, false, mterrors.Wrap(err, "failed to read the sharded table intent")
	}
	if len(res.Rows) == 0 {
		return tableIntent{}, false, nil
	}
	intent, err := scanTableIntent(res.Rows[0])
	return intent, err == nil, err
}

// scanTableIntent reads a row of tableIntentColumns.
func scanTableIntent(row *sqltypes.Row) (tableIntent, error) {
	var intent tableIntent
	var columnsJSON string
	if err := executor.ScanRow(row, &intent.id, &intent.kind, &intent.schema, &intent.table, &intent.tableGroupID,
		&intent.tableID, &intent.shardIndexID, &intent.keyName, &columnsJSON, &intent.replaces,
		&intent.txn.shardID, &intent.txn.xactID, &intent.txn.xactStartUsec); err != nil {
		return tableIntent{}, mterrors.Wrap(err, "failed to read the sharded table intent row")
	}
	if err := json.Unmarshal([]byte(columnsJSON), &intent.keyColumns); err != nil {
		return tableIntent{}, mterrors.Wrap(err, "failed to read the sharded table intent's shard key columns")
	}
	return intent, nil
}

// BeginShardedTableChange records the intent of one statement to create or
// drop a sharded table. See the RPC's proto comment.
func (pm *MultipoolerManager) BeginShardedTableChange(ctx context.Context, req *multipoolermanagerdatapb.BeginShardedTableChangeRequest) (*multipoolermanagerdatapb.BeginShardedTableChangeResponse, error) {
	if err := pm.checkTableGroupWriter(ctx); err != nil {
		return nil, err
	}
	if err := validateShardedTableChange(req); err != nil {
		return nil, err
	}

	var intentID int64
	_, err := pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		var wrote bool
		var err error
		if r := req.GetRegister(); r != nil {
			intentID, wrote, err = beginRegistrationTx(ctx, tx, req.GetTransaction(), r)
		} else {
			intentID, wrote, err = beginRemovalTx(ctx, tx, req.GetTransaction(), req.GetUnregister())
		}
		if err == nil && !wrote {
			return catalogNothingWritten, nil
		}
		// An intent is not in the routing snapshot: no gateway routes by a
		// table its transaction has yet to commit.
		return catalogNoSnapshotChange, err
	})
	if err != nil {
		return nil, err
	}
	if intentID != 0 {
		txn := req.GetTransaction()
		schema, table, kind := req.GetUnregister().GetSchemaName(), req.GetUnregister().GetTableName(), tableIntentDrop
		if r := req.GetRegister(); r != nil {
			schema, table, kind = r.GetSchemaName(), r.GetTableName(), tableIntentCreate
		}
		pm.logger.InfoContext(ctx, "recorded a sharded table intent",
			"intent_id", intentID, "kind", kind, "schema", schema, "table", table,
			"tablegroup", txn.GetTablegroup(), "shard", txn.GetShard(), "xact_id", txn.GetXactId())
	}
	return &multipoolermanagerdatapb.BeginShardedTableChangeResponse{IntentId: intentID}, nil
}

// validateShardedTableChange checks what needs no catalog read.
func validateShardedTableChange(req *multipoolermanagerdatapb.BeginShardedTableChangeRequest) error {
	txn := req.GetTransaction()
	if err := validateShardTransaction(txn); err != nil {
		return err
	}
	if txn.GetConsensusRule() == nil {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a sharded table change names the consensus_rule its transaction's shard was served under")
	}
	var shards []string
	switch {
	case req.GetRegister() != nil:
		r := req.GetRegister()
		if err := validateShardedTableRegistration(r); err != nil {
			return err
		}
		if txn.GetTablegroup() != r.GetTablegroup() {
			return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
				"the transaction is on a shard of tablegroup %q, and the table is created in %q", txn.GetTablegroup(), r.GetTablegroup())
		}
		shards = r.GetShards()
	case req.GetUnregister() != nil:
		if err := validateShardedTableRemoval(req.GetUnregister()); err != nil {
			return err
		}
		shards = req.GetUnregister().GetShards()
	default:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a sharded table change registers or unregisters a table")
	}
	if !slices.Contains(shards, txn.GetShard()) {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"the transaction is on shard %q, which is not among the shards the statement runs on %v", txn.GetShard(), shards)
	}
	return nil
}

// validateShardTransaction checks that txn names a shard and a transaction on
// it, which is all a commit or an abort reads of it.
func validateShardTransaction(txn *multipoolermanagerdatapb.ShardTransaction) error {
	switch {
	case txn == nil:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a sharded table change names its transaction")
	case txn.GetTablegroup() == "" || txn.GetShard() == "":
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a transaction names the tablegroup and the shard it runs on")
	case txn.GetXactId() <= 0:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a transaction names its xact_id on the shard")
	case txn.GetXactStartUsec() <= 0:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a transaction names its xact_start_usec on the shard")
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
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a registration names the shards the table is created on")
	case r.GetReplacesIntentId() < 0:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "replaces_intent_id is the id of an intent, or zero")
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
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a removal names the catalog id of the table that is dropped")
	case len(u.GetShards()) == 0:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a removal names the shards the table is dropped on")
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

// errTableChangePending refuses a change of a table that another intent is
// already creating or dropping. The other transaction may never end, and this
// write holds the catalog_state lock, so it is refused rather than made to
// wait, as DropTableGroup is.
func errTableChangePending(schema, table, doing string) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectInUse,
		fmt.Sprintf("table %q.%q is being %s by another transaction", schema, table, doing), "")
	diag.Hint = "Retry once that transaction has committed or rolled back."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// errTableIntentNotRecorded refuses a call that names an intent the catalog
// does not have: an earlier call committed, aborted or replaced it.
func errTableIntentNotRecorded(id int64) error {
	return mterrors.Errorf(mtrpcpb.Code_NOT_FOUND,
		"sharded table intent %d is not recorded: it was committed, aborted or replaced before", id)
}

// beginRegistrationTx writes the create intent of one registration, and
// returns its id, or 0 when the registration needs none, and whether it wrote
// a row. It runs under the catalog_state lock, so nothing it reads changes
// before it writes.
func beginRegistrationTx(ctx context.Context, tx executor.InternalTx, txn *multipoolermanagerdatapb.ShardTransaction, r *multipoolermanagerdatapb.ShardedTableRegistration) (int64, bool, error) {
	registered, found, err := registeredTable(ctx, tx, r.GetSchemaName(), r.GetTableName())
	if err != nil {
		return 0, false, err
	}
	var replaced tableIntent
	switch {
	case r.GetReplacesIntentId() != 0:
		// The transaction dropped the table this name belongs to and creates
		// another: the removal it names must be that table's.
		var recorded bool
		replaced, recorded, err = readTableIntent(ctx, tx, r.GetReplacesIntentId())
		if err != nil {
			return 0, false, err
		}
		if !recorded {
			return 0, false, errTableIntentNotRecorded(r.GetReplacesIntentId())
		}
		if replaced.kind != tableIntentDrop || !found || replaced.tableID != registered.id {
			return 0, false, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
				"sharded table intent %d does not remove table %q.%q", replaced.id, r.GetSchemaName(), r.GetTableName())
		}
	case found && r.GetIfNotExists() && registered.tableGroup == r.GetTablegroup():
		// IF NOT EXISTS is a no-op only where the statement is one: on the
		// shards of the tablegroup that has the table, PostgreSQL skips the
		// CREATE TABLE. A table registered in another tablegroup is on other
		// shards, so the statement would create one on these, under a name
		// the catalog has given away.
		//
		// A table that a transaction is dropping is not there to be skipped
		// for long: once the drop commits, the shards create the table, and
		// this call left no intent to make it the catalog's.
		if err := refuseTableBeingDropped(ctx, tx, txn, r, registered.id); err != nil {
			return 0, false, err
		}
		return 0, false, nil
	case found:
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSDuplicateTable,
			fmt.Sprintf("relation %q already exists", r.GetTableName()),
			fmt.Sprintf("Table %q.%q is in tablegroup %q.", r.GetSchemaName(), r.GetTableName(), registered.tableGroup))
		return 0, false, mterrors.WithCode(diag, mtrpcpb.Code_ALREADY_EXISTS)
	}

	tableGroupID, err := usableTableGroup(ctx, tx, r.GetTablegroup())
	if err != nil {
		return 0, false, err
	}
	shardID, err := transactionShard(ctx, tx, tableGroupID, r.GetTablegroup(), txn.GetShard(), r.GetShards())
	if err != nil {
		return 0, false, err
	}
	own := intentTransaction{shardID: shardID, xactID: txn.GetXactId(), xactStartUsec: txn.GetXactStartUsec()}
	if replaced.id != 0 && replaced.tableGroupID == tableGroupID && replaced.txn != own {
		// A removal in the same tablegroup is told to be this transaction's by
		// the transaction it names. One in another tablegroup names the
		// client's transaction on a shard of that one, which the catalog
		// cannot tell to be the same client's: that is left to the gateway.
		return 0, false, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"sharded table intent %d, which removes table %q.%q, is another transaction's", replaced.id, r.GetSchemaName(), r.GetTableName())
	}
	// A name is looked up before it is inserted, rather than left to the
	// unique index, so that the caller is told what holds it.
	pending, held, err := pendingTableIntent(ctx, tx, selectCreateIntentSQL, r.GetSchemaName(), r.GetTableName())
	if err != nil {
		return 0, false, err
	}
	switch {
	case held && pending.txn != own:
		return 0, false, errTableChangePending(r.GetSchemaName(), r.GetTableName(), "created")
	case held:
		// The transaction's own: this call again after its answer was lost,
		// or the statement of a savepoint the client rolled back to, whose
		// removal failed. Either way this statement is the one that counts.
		if _, err := tx.QueryArgs(ctx, deleteTableIntentSQL, pending.id); err != nil {
			return 0, false, mterrors.Wrap(err, "failed to delete the transaction's earlier intent on the name")
		}
	}
	index, err := usableShardIndex(ctx, tx, r.GetShardIndex(), r.GetShardKeyColumns())
	if err != nil {
		return 0, false, err
	}
	keyName := r.GetShardKeyName()
	if keyName == "" {
		keyName = generatedShardKeyName(r.GetTableName())
	}
	columns, err := json.Marshal(r.GetShardKeyColumns())
	if err != nil {
		return 0, false, mterrors.Wrap(err, "failed to encode the shard key columns")
	}

	rule := txn.GetConsensusRule()
	res, err := tx.QueryArgs(ctx, insertCreateIntentSQL, r.GetSchemaName(), r.GetTableName(), tableGroupID,
		index.id, keyName, string(columns), r.GetReplacesIntentId(),
		shardID, txn.GetXactId(), txn.GetXactStartUsec(), rule.GetCoordinatorTerm(), rule.GetLeaderSubterm())
	if err != nil {
		return 0, false, mterrors.Wrap(err, "failed to insert the sharded table intent")
	}
	var intentID int64
	if err := executor.ScanSingleRow(res, &intentID); err != nil {
		return 0, false, mterrors.Wrap(err, "failed to read the new sharded table intent id")
	}
	return intentID, true, nil
}

// beginRemovalTx writes the drop intent of one removal and returns its id,
// and whether it wrote a row: it does not when the transaction already has
// the intent. The gateway planned the DROP TABLE on a snapshot that has the
// table under the id it names; a catalog that does not means the snapshot is
// stale.
func beginRemovalTx(ctx context.Context, tx executor.InternalTx, txn *multipoolermanagerdatapb.ShardTransaction, u *multipoolermanagerdatapb.ShardedTableRemoval) (int64, bool, error) {
	table, found, err := registeredTable(ctx, tx, u.GetSchemaName(), u.GetTableName())
	if err != nil {
		return 0, false, err
	}
	if !found || table.id != u.GetTableId() {
		return 0, false, mterrors.Errorf(mtrpcpb.Code_ABORTED,
			"table %q.%q is not registered under id %d", u.GetSchemaName(), u.GetTableName(), u.GetTableId())
	}
	if txn.GetTablegroup() != table.tableGroup {
		return 0, false, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"the transaction is on a shard of tablegroup %q, and table %q.%q is in %q",
			txn.GetTablegroup(), u.GetSchemaName(), u.GetTableName(), table.tableGroup)
	}
	shardID, err := transactionShard(ctx, tx, table.tableGroupID, table.tableGroup, txn.GetShard(), u.GetShards())
	if err != nil {
		return 0, false, err
	}
	own := intentTransaction{shardID: shardID, xactID: txn.GetXactId(), xactStartUsec: txn.GetXactStartUsec()}
	pending, held, err := pendingTableIntent(ctx, tx, selectDropIntentSQL, table.id)
	if err != nil {
		return 0, false, err
	}
	switch {
	case held && pending.txn != own:
		return 0, false, errTableChangePending(u.GetSchemaName(), u.GetTableName(), "dropped")
	case held:
		// The transaction's own, as for a registration. A removal says
		// nothing but which table, so the intent it left stands for this
		// statement too.
		return pending.id, false, nil
	}

	rule := txn.GetConsensusRule()
	res, err := tx.QueryArgs(ctx, insertDropIntentSQL, u.GetSchemaName(), u.GetTableName(), table.tableGroupID, table.id,
		shardID, txn.GetXactId(), txn.GetXactStartUsec(), rule.GetCoordinatorTerm(), rule.GetLeaderSubterm())
	if err != nil {
		return 0, false, mterrors.Wrap(err, "failed to insert the sharded table intent")
	}
	var intentID int64
	if err := executor.ScanSingleRow(res, &intentID); err != nil {
		return 0, false, mterrors.Wrap(err, "failed to read the new sharded table intent id")
	}
	return intentID, true, nil
}

// heldBy is the intent that holds a table's name or a table, and the
// transaction it belongs to.
type heldBy struct {
	id  int64
	txn intentTransaction
}

// pendingTableIntent runs selectCreateIntentSQL or selectDropIntentSQL and
// reports whether an intent holds what it looks up.
func pendingTableIntent(ctx context.Context, tx executor.InternalTx, query string, args ...any) (heldBy, bool, error) {
	res, err := tx.QueryArgs(ctx, query, args...)
	if err != nil {
		return heldBy{}, false, mterrors.Wrap(err, "failed to look up the sharded table intents on the table")
	}
	if len(res.Rows) == 0 {
		return heldBy{}, false, nil
	}
	var held heldBy
	if err := executor.ScanRow(res.Rows[0], &held.id, &held.txn.shardID, &held.txn.xactID, &held.txn.xactStartUsec); err != nil {
		return heldBy{}, false, mterrors.Wrap(err, "failed to read the sharded table intent row")
	}
	return held, true, nil
}

// refuseTableBeingDropped refuses the IF NOT EXISTS registration of a table
// that has a drop intent. Another transaction's is refused as any change of a
// table in use is. The transaction's own means the statement follows its DROP
// TABLE, and creates the table on the shards: the gateway registers that one
// with replaces_intent_id.
func refuseTableBeingDropped(ctx context.Context, tx executor.InternalTx, txn *multipoolermanagerdatapb.ShardTransaction, r *multipoolermanagerdatapb.ShardedTableRegistration, tableID int64) error {
	pending, held, err := pendingTableIntent(ctx, tx, selectDropIntentSQL, tableID)
	if err != nil || !held {
		return err
	}
	own, err := ownsIntent(ctx, tx, txn, pending.txn)
	if err != nil {
		return err
	}
	if !own {
		return errTableChangePending(r.GetSchemaName(), r.GetTableName(), "dropped")
	}
	return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
		"table %q.%q is dropped by sharded table intent %d of the same transaction: a registration that follows it names the intent in replaces_intent_id",
		r.GetSchemaName(), r.GetTableName(), pending.id)
}

// ownsIntent reports whether an intent's transaction is the one txn names.
// The shard is looked up only for a transaction of the same id and start.
func ownsIntent(ctx context.Context, tx executor.InternalTx, txn *multipoolermanagerdatapb.ShardTransaction, of intentTransaction) (bool, error) {
	if of.xactID != txn.GetXactId() || of.xactStartUsec != txn.GetXactStartUsec() {
		return false, nil
	}
	res, err := tx.QueryArgs(ctx, selectTransactionShardSQL, txn.GetTablegroup(), txn.GetShard())
	if err != nil {
		return false, mterrors.Wrap(err, "failed to look up the transaction's shard")
	}
	if len(res.Rows) == 0 {
		return false, nil
	}
	var shardID int64
	if err := executor.ScanRow(res.Rows[0], &shardID); err != nil {
		return false, mterrors.Wrap(err, "failed to read the transaction's shard")
	}
	return shardID == of.shardID, nil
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

// usableTableGroup returns the id of the tablegroup a table is created in, or
// refuses it: it must exist, be active and be managed. DropTableGroup asks
// whatever assigns tables to a tablegroup to check that it is active where
// the drop cannot run at the same time, which is any catalog write: once the
// intent is written, the drop finds it.
func usableTableGroup(ctx context.Context, tx executor.InternalTx, name string) (int64, error) {
	res, err := tx.QueryArgs(ctx, selectTableGroupSQL, name)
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

// transactionShard returns the id of the shard a change's transaction is on,
// after refusing a change the gateway runs on shards that are not the
// tablegroup's active shards: it planned the statement on a snapshot the
// catalog has moved on from, so some shard would have a table the others
// lack, or keep one the others dropped. The transaction's shard is one of
// the shards the statement runs on (validateShardedTableChange), so it is
// active too.
func transactionShard(ctx context.Context, tx executor.InternalTx, tableGroupID int64, tableGroup, shard string, runsOn []string) (int64, error) {
	res, err := tx.QueryArgs(ctx, selectActiveShardsSQL, tableGroupID, shardStateActive)
	if err != nil {
		return 0, mterrors.Wrap(err, "failed to list the tablegroup's active shards")
	}
	active := make([]string, 0, len(res.Rows))
	var shardID int64
	for _, row := range res.Rows {
		var id int64
		var name string
		if err := executor.ScanRow(row, &id, &name); err != nil {
			return 0, mterrors.Wrap(err, "failed to read shard row")
		}
		active = append(active, name)
		if name == shard {
			shardID = id
		}
	}
	// The order the gateway lists them in does not matter, only that it left
	// none out and added none.
	if !slices.Equal(slices.Sorted(slices.Values(active)), slices.Sorted(slices.Values(runsOn))) {
		return 0, mterrors.Errorf(mtrpcpb.Code_ABORTED,
			"the active shards of tablegroup %q are %v, and the statement runs on %v", tableGroup, active, runsOn)
	}
	return shardID, nil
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

// CommitShardedTableChanges turns the intents of a client transaction into
// the catalog's tables, in one catalog write. See the RPC's proto comment.
func (pm *MultipoolerManager) CommitShardedTableChanges(ctx context.Context, req *multipoolermanagerdatapb.CommitShardedTableChangesRequest) (*multipoolermanagerdatapb.CommitShardedTableChangesResponse, error) {
	// The gateway calls once it has committed the client's transaction on
	// the shards, so a caller that stops waiting must not leave those tables
	// without their catalog rows: neither the primary check, which queries
	// postgres, nor the write stops with it. Each bounds itself.
	ctx = context.WithoutCancel(ctx)
	if err := pm.checkTableGroupWriter(ctx); err != nil {
		return nil, err
	}
	if err := validateIntentSelection(req.GetIntentIds(), req.GetTransactions()); err != nil {
		return nil, err
	}

	var committed []tableIntent
	var dropped int
	versions, err := pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		var err error
		committed, dropped, err = commitTableIntentsTx(ctx, tx, req)
		switch {
		case err != nil:
			return catalogNoSnapshotChange, err
		case len(committed) > 0:
			// A statement that names a table is planned differently once
			// the table is sharded, and once it no longer is.
			return catalogInvalidatesPlans, nil
		case dropped > 0:
			return catalogNoSnapshotChange, nil
		}
		return catalogNothingWritten, nil
	})
	if err != nil {
		return nil, err
	}
	for _, intent := range committed {
		msg := "registered a sharded table"
		if intent.kind == tableIntentDrop {
			msg = "unregistered a sharded table"
		}
		pm.logger.InfoContext(ctx, msg, "intent_id", intent.id, "schema", intent.schema, "table", intent.table,
			"tablegroup_id", intent.tableGroupID, "routing_version", versions.routingVersion)
	}
	if dropped > 0 {
		pm.logger.InfoContext(ctx, "deleted the intents a committing transaction had given up", "count", dropped)
	}
	return &multipoolermanagerdatapb.CommitShardedTableChangesResponse{
		RoutingVersion: versions.routingVersion, PlanEpoch: versions.planEpoch,
	}, nil
}

// validateIntentSelection checks the intents and transactions a commit or an
// abort names: at least one of either, and no intent twice.
func validateIntentSelection(ids []int64, txns []*multipoolermanagerdatapb.ShardTransaction) error {
	if len(ids) == 0 && len(txns) == 0 {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "no sharded table intents or transactions given")
	}
	seen := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		if id <= 0 {
			return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "%d is not the id of a sharded table intent", id)
		}
		if _, dup := seen[id]; dup {
			return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "sharded table intent %d is given twice", id)
		}
		seen[id] = struct{}{}
	}
	for _, txn := range txns {
		if err := validateShardTransaction(txn); err != nil {
			return err
		}
	}
	return nil
}

// commitTableIntentsTx applies the intents req names, in order, and deletes
// them and every other intent of their transactions. It returns the intents
// it applied and how many others it deleted.
func commitTableIntentsTx(ctx context.Context, tx executor.InternalTx, req *multipoolermanagerdatapb.CommitShardedTableChangesRequest) ([]tableIntent, int, error) {
	intents := make([]tableIntent, 0, len(req.GetIntentIds()))
	position := make(map[int64]int, len(req.GetIntentIds()))
	for i, id := range req.GetIntentIds() {
		intent, recorded, err := readTableIntent(ctx, tx, id)
		if err != nil {
			return nil, 0, err
		}
		if !recorded {
			return nil, 0, errTableIntentNotRecorded(id)
		}
		intents = append(intents, intent)
		position[id] = i
	}
	for i, intent := range intents {
		// The name of a table that replaces another is free only once the
		// other's removal has been applied.
		if at, listed := position[intent.replaces]; intent.replaces != 0 && (!listed || at > i) {
			return nil, 0, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
				"sharded table intent %d creates a table in place of the one intent %d removes, which must be committed before it in the same call",
				intent.id, intent.replaces)
		}
	}

	txns, err := intentTransactions(ctx, tx, intents, req.GetTransactions())
	if err != nil {
		return nil, 0, err
	}
	// The intents go first: a drop intent references the table it removes.
	// Deleting one deletes the intent that replaces its table, which is in
	// intents and is applied all the same.
	for _, intent := range intents {
		if _, err := tx.QueryArgs(ctx, deleteTableIntentSQL, intent.id); err != nil {
			return nil, 0, mterrors.Wrap(err, "failed to delete the sharded table intent")
		}
	}
	for _, intent := range intents {
		var err error
		if intent.kind == tableIntentDrop {
			err = unregisterTableTx(ctx, tx, intent)
		} else {
			err = registerTableTx(ctx, tx, intent)
		}
		if err != nil {
			return nil, 0, err
		}
	}
	dropped, err := deleteTransactionIntents(ctx, tx, txns)
	if err != nil {
		return nil, 0, err
	}
	return intents, dropped, nil
}

// intentTransactions returns the transactions of intents and the ones named,
// each once. A named transaction whose shard the catalog no longer has is
// left out: it has no intent.
func intentTransactions(ctx context.Context, tx executor.InternalTx, intents []tableIntent, named []*multipoolermanagerdatapb.ShardTransaction) ([]intentTransaction, error) {
	var txns []intentTransaction
	add := func(txn intentTransaction) {
		if !slices.Contains(txns, txn) {
			txns = append(txns, txn)
		}
	}
	for _, intent := range intents {
		add(intent.txn)
	}
	for _, txn := range named {
		res, err := tx.QueryArgs(ctx, selectTransactionShardSQL, txn.GetTablegroup(), txn.GetShard())
		if err != nil {
			return nil, mterrors.Wrap(err, "failed to look up the transaction's shard")
		}
		if len(res.Rows) == 0 {
			continue
		}
		var shardID int64
		if err := executor.ScanRow(res.Rows[0], &shardID); err != nil {
			return nil, mterrors.Wrap(err, "failed to read the transaction's shard")
		}
		add(intentTransaction{shardID: shardID, xactID: txn.GetXactId(), xactStartUsec: txn.GetXactStartUsec()})
	}
	return txns, nil
}

// deleteTransactionIntents deletes every intent of txns and returns how many
// there were.
func deleteTransactionIntents(ctx context.Context, tx executor.InternalTx, txns []intentTransaction) (int, error) {
	deleted := 0
	for _, txn := range txns {
		res, err := tx.QueryArgs(ctx, deleteTransactionIntentsSQL, txn.shardID, txn.xactID, txn.xactStartUsec)
		if err != nil {
			return 0, mterrors.Wrap(err, "failed to delete the transaction's sharded table intents")
		}
		deleted += len(res.Rows)
	}
	return deleted, nil
}

// registerTableTx writes the rows of the table a create intent describes.
// BeginShardedTableChange made the checks, and nothing can have undone them
// since: the intent held the name, DropTableGroup refuses a tablegroup that
// has an intent, and the intent's foreign keys hold the tablegroup and the
// shard index in place.
func registerTableTx(ctx context.Context, tx executor.InternalTx, intent tableIntent) error {
	res, err := tx.QueryArgs(ctx, insertTableSQL, intent.schema, intent.table, intent.tableGroupID)
	if err != nil {
		return mterrors.Wrap(err, "failed to insert the table")
	}
	var tableID int64
	if err := executor.ScanSingleRow(res, &tableID); err != nil {
		return mterrors.Wrap(err, "failed to read the new table id")
	}
	res, err = tx.QueryArgs(ctx, insertShardKeySQL, tableID, intent.shardIndexID, intent.keyName, shardKeyRolePrimary, shardStateActive)
	if err != nil {
		return mterrors.Wrap(err, "failed to insert the primary shard key")
	}
	var keyID int64
	if err := executor.ScanSingleRow(res, &keyID); err != nil {
		return mterrors.Wrap(err, "failed to read the new shard key id")
	}
	for i, column := range intent.keyColumns {
		if _, err := tx.QueryArgs(ctx, insertShardKeyColumnSQL, keyID, i+1, column); err != nil {
			return mterrors.Wrap(err, "failed to insert a shard key column")
		}
	}
	return nil
}

// unregisterTableTx deletes the rows of the table a drop intent names, in the
// order their foreign keys allow.
func unregisterTableTx(ctx context.Context, tx executor.InternalTx, intent tableIntent) error {
	for _, stmt := range []string{deleteShardKeyColumnsSQL, deleteShardKeysSQL, deleteTableSQL} {
		if _, err := tx.QueryArgs(ctx, stmt, intent.tableID); err != nil {
			return mterrors.Wrap(err, "failed to delete the table's catalog rows")
		}
	}
	return nil
}

// AbortShardedTableChanges deletes intents. See the RPC's proto comment.
func (pm *MultipoolerManager) AbortShardedTableChanges(ctx context.Context, req *multipoolermanagerdatapb.AbortShardedTableChangesRequest) (*multipoolermanagerdatapb.AbortShardedTableChangesResponse, error) {
	// The caller is a client that rolled back, and may be gone before the
	// answer is: the delete is not left half asked for.
	ctx = context.WithoutCancel(ctx)
	if err := pm.checkTableGroupWriter(ctx); err != nil {
		return nil, err
	}
	if err := validateIntentSelection(req.GetIntentIds(), req.GetTransactions()); err != nil {
		return nil, err
	}

	var deleted int
	_, err := pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		deleted = 0
		for _, id := range req.GetIntentIds() {
			res, err := tx.QueryArgs(ctx, deleteTableIntentSQL, id)
			if err != nil {
				return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to delete the sharded table intent")
			}
			deleted += len(res.Rows)
		}
		txns, err := intentTransactions(ctx, tx, nil, req.GetTransactions())
		if err != nil {
			return catalogNoSnapshotChange, err
		}
		n, err := deleteTransactionIntents(ctx, tx, txns)
		deleted += n
		if err == nil && deleted == 0 {
			return catalogNothingWritten, nil
		}
		return catalogNoSnapshotChange, err
	})
	if err != nil {
		return nil, err
	}
	if deleted > 0 {
		pm.logger.InfoContext(ctx, "deleted sharded table intents", "count", deleted)
	}
	return &multipoolermanagerdatapb.AbortShardedTableChangesResponse{}, nil
}

// errTableGroupInUse refuses the drop of a tablegroup that has a sharded
// table intent: a transaction is creating or dropping a table in it, as
// PostgreSQL refuses to drop a database that has sessions.
func errTableGroupInUse(name string) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectInUse,
		fmt.Sprintf("tablegroup %q is being used by a table change that has not finished", name),
		"A transaction is creating or dropping a table in the tablegroup.")
	diag.Hint = "Retry once that transaction has committed or rolled back."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// tableGroupHasIntents reports whether a transaction is creating or dropping
// a table in the tablegroup.
func tableGroupHasIntents(ctx context.Context, tx executor.InternalTx, tableGroupID int64) (bool, error) {
	res, err := tx.QueryArgs(ctx, countTableGroupIntentsSQL, tableGroupID)
	if err != nil {
		return false, mterrors.Wrap(err, "failed to count the tablegroup's sharded table intents")
	}
	var count int64
	if err := executor.ScanSingleRow(res, &count); err != nil {
		return false, mterrors.Wrap(err, "failed to read the tablegroup's sharded table intent count")
	}
	return count > 0, nil
}
