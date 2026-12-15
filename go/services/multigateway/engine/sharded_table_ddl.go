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
	"slices"
	"strconv"
	"strings"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/parser/pgoid"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/shardindex"
	"github.com/multigres/multigres/go/common/sqltypes"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// CREATE TABLE ... PRIMARY SHARD KEY ... TABLEGROUP and DROP TABLE of a
// sharded table run in the gateway. A sharded table is a table on every shard
// of its tablegroup, and rows in the sharding catalog that say how its rows
// are placed. Both statements change the two together, in the session's
// transaction: see catalog_transaction.go for how the catalog follows it.
//
// The catalog is always written first. Its transaction holds the catalog's
// write lock until the session's transaction ends, so two statements that
// change sharded tables never interleave on the shards, and DROP TABLEGROUP
// waits for a table being created in its tablegroup.

const (
	createShardedTableStatement = "CREATE TABLE with a PRIMARY SHARD KEY"
	dropShardedTableStatement   = "DROP TABLE of a sharded table"
)

// ShardedTableSpec is a CREATE TABLE with a primary shard key, as the planner
// read and checked it.
type ShardedTableSpec struct {
	// Schema is the schema as written. Empty means the session's current
	// schema, which the statement asks PostgreSQL for.
	Schema     string
	Table      string
	TableGroup string
	// KeyName is the primary shard key's name. Empty leaves the catalog to
	// name it.
	KeyName     string
	KeyColumns  []string
	ShardIndex  string
	IfNotExists bool
	// Statement is the statement as parsed. Each shard runs it without its
	// sharding clauses and with the schema filled in.
	Statement *ast.CreateStmt
}

// CreateShardedTable executes CREATE TABLE for a sharded table.
type CreateShardedTable struct {
	catalog ShardedTableCatalog
	sql     string
	spec    ShardedTableSpec
}

// NewCreateShardedTable returns the primitive for a CREATE TABLE with a
// primary shard key.
func NewCreateShardedTable(catalog ShardedTableCatalog, sql string, spec ShardedTableSpec) *CreateShardedTable {
	return &CreateShardedTable{catalog: catalog, sql: sql, spec: spec}
}

// StreamExecute creates the table on every shard of its tablegroup and
// records it in the catalog.
func (c *CreateShardedTable) StreamExecute(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	_ []*ast.A_Const,
	_ PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	if err := checkShardedDDLAllowed(conn, state, createShardedTableStatement); err != nil {
		return err
	}
	err := runShardedDDL(ctx, c.catalog, exec, conn, state, func() error {
		return c.create(ctx, exec, conn, state, callback)
	})
	if err != nil {
		return err
	}
	return callback(ctx, &sqltypes.Result{CommandTag: "CREATE TABLE"})
}

// PortalStreamExecute runs the statement as StreamExecute does: a utility
// statement takes no parameters.
func (c *CreateShardedTable) PortalStreamExecute(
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
	return c.StreamExecute(ctx, exec, conn, state, nil, info, callback)
}

func (c *CreateShardedTable) create(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	skipped := func() error {
		return callback(ctx, &sqltypes.Result{Notices: []*mterrors.PgDiagnostic{relationExistsNotice(c.spec.Table)}})
	}

	schema, exists, err := c.checkSession(ctx, exec, conn, state)
	if err != nil {
		return err
	}
	if exists {
		if c.spec.IfNotExists {
			return skipped()
		}
		return DuplicateShardedTableError(c.spec.Table)
	}

	resp, err := c.catalog.RegisterShardedTable(ctx, conn.Database(), &multipoolermanagerdatapb.RegisterShardedTableRequest{
		CatalogTransactionId: state.CatalogTransactionID(),
		Tablegroup:           c.spec.TableGroup,
		SchemaName:           schema,
		TableName:            c.spec.Table,
		ShardKeyName:         c.spec.KeyName,
		ShardKeyColumns:      c.spec.KeyColumns,
		ShardIndex:           c.spec.ShardIndex,
		IfNotExists:          c.spec.IfNotExists,
	})
	if err != nil {
		return tableGroupAdminError(err)
	}
	state.SetCatalogTransactionID(resp.GetCatalogTransactionId())
	if resp.GetAlreadyExists() {
		return skipped()
	}
	shards := resp.GetShards()
	if len(shards) == 0 {
		return mterrors.NewPgError("ERROR", mterrors.PgSSInternalError,
			fmt.Sprintf("the sharding catalog returned no shard for tablegroup %q", c.spec.TableGroup), "")
	}
	index, err := shardindex.ForPrimaryShardKey(c.spec.ShardIndex, resp.GetShardIndexType(), resp.GetShardIndexParams(), len(c.spec.KeyColumns))
	if err != nil {
		return err
	}

	definition := c.definitionSQL(schema)
	for i, shard := range shards {
		// Every shard runs the same statement; the notices of one are enough.
		forward := discardResults
		if i == 0 {
			forward = noticesOnly(callback)
		}
		if err := exec.StreamExecute(ctx, conn, c.spec.TableGroup, shard, definition, nil, state, PlanExecInfo{}, false, forward); err != nil {
			return err
		}
	}
	if err := c.checkKeyColumns(ctx, exec, conn, state, schema, shards[0], index); err != nil {
		return err
	}
	state.RecordShardedTableCreated(schema, c.spec.Table, c.spec.TableGroup, shards)
	return nil
}

// definitionSQL returns the statement a shard runs: the table without its
// sharding clauses, in schema.
func (c *CreateShardedTable) definitionSQL(schema string) string {
	definition := c.spec.Statement.WithoutSharding()
	definition.Relation.SchemaName = schema
	return definition.SqlString()
}

// noticesOnly forwards the notices of a result to callback and drops the
// rest: its rows and its command tag.
func noticesOnly(callback func(context.Context, *sqltypes.Result) error) func(context.Context, *sqltypes.Result) error {
	return func(ctx context.Context, result *sqltypes.Result) error {
		if len(result.Notices) == 0 {
			return nil
		}
		return callback(ctx, &sqltypes.Result{Notices: result.Notices})
	}
}

// createShardedTableSessionSQL asks the session's backend on the catalog
// shard what the statement needs to know before it writes anything. It
// returns one row:
//
//   - transaction_read_only, as in tableGroupPrivilegeSQL;
//   - the schema the table goes in: the one named, or the session's current
//     schema. NULL when that schema does not exist;
//   - whether the caller may create in it;
//   - whether it has a relation of the table's name already. A sharded table
//     and another relation cannot share a name, though they are stored in
//     different places.
//
// It runs with the caller's search_path, so every function and operator in
// it is schema-qualified.
func createShardedTableSessionSQL(schema, table string) string {
	schemaExpr := "pg_catalog.current_schema()"
	if schema != "" {
		schemaExpr = ast.QuoteStringLiteral(schema) + "::pg_catalog.name"
	}
	return "SELECT pg_catalog.current_setting('transaction_read_only'), n.nspname, " +
		"pg_catalog.has_schema_privilege(n.oid, 'CREATE'), " +
		"EXISTS (SELECT 1 FROM pg_catalog.pg_class c WHERE c.relnamespace OPERATOR(pg_catalog.=) n.oid " +
		"AND c.relname OPERATOR(pg_catalog.=) " + ast.QuoteStringLiteral(table) + "::pg_catalog.name) " +
		"FROM (SELECT 1) AS one LEFT JOIN pg_catalog.pg_namespace n ON n.nspname OPERATOR(pg_catalog.=) " + schemaExpr
}

// checkSession runs createShardedTableSessionSQL and refuses the statement on
// what it says. It returns the schema the table goes in and whether a
// relation of its name is already there.
func (c *CreateShardedTable) checkSession(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
) (schema string, exists bool, err error) {
	var row *sqltypes.Row
	capture := func(_ context.Context, result *sqltypes.Result) error {
		if row == nil && len(result.Rows) > 0 {
			row = result.Rows[0]
		}
		return nil
	}
	sql := createShardedTableSessionSQL(c.spec.Schema, c.spec.Table)
	if err := exec.StreamExecute(ctx, conn, constants.DefaultTableGroup, constants.DefaultShard, sql, nil, state, PlanExecInfo{}, true, capture); err != nil {
		return "", false, err
	}
	if row == nil || len(row.Values) < 4 {
		return "", false, mterrors.NewPgError("ERROR", mterrors.PgSSInternalError,
			"the session check of CREATE TABLE returned no row", "")
	}
	if string(row.Values[0]) != "off" {
		return "", false, readOnlyTransactionError("CREATE TABLE")
	}
	if row.Values[1].IsNull() {
		if c.spec.Schema == "" {
			return "", false, mterrors.NewPgError("ERROR", mterrors.PgSSInvalidSchemaName,
				"no schema has been selected to create in", "")
		}
		return "", false, mterrors.NewPgError("ERROR", mterrors.PgSSInvalidSchemaName,
			fmt.Sprintf("schema %q does not exist", c.spec.Schema), "")
	}
	schema = string(row.Values[1])
	// PostgreSQL keeps the pg_ prefix for its own schemas. One of them is the
	// session's temporary schema, where the table would be a temporary one.
	if strings.HasPrefix(schema, "pg_") {
		return "", false, mterrors.NewFeatureNotSupported(
			fmt.Sprintf("a sharded table cannot be created in schema %q", schema))
	}
	if !pgBool(row.Values[2]) {
		return "", false, mterrors.NewPgError("ERROR", mterrors.PgSSInsufficientPrivilege,
			"permission denied for schema "+schema, "")
	}
	return schema, pgBool(row.Values[3]), nil
}

// pgBool reads a boolean column, in either of the spellings a result carries.
func pgBool(v sqltypes.Value) bool {
	s := string(v)
	return s == "t" || s == "true"
}

// shardKeyColumnsSQL reads, from a shard that has the table, what the catalog
// cannot see of the key's columns: for each, its name, type OID, type as
// PostgreSQL prints it, whether it is NOT NULL, and whether its collation is
// deterministic.
func shardKeyColumnsSQL(schema, table string, columns []string) string {
	quoted := make([]string, len(columns))
	for i, column := range columns {
		quoted[i] = ast.QuoteStringLiteral(column)
	}
	return "SELECT a.attname, a.atttypid::pg_catalog.int8, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull, " +
		"COALESCE((SELECT co.collisdeterministic FROM pg_catalog.pg_collation co WHERE co.oid OPERATOR(pg_catalog.=) a.attcollation), true) " +
		"FROM pg_catalog.pg_attribute a " +
		"JOIN pg_catalog.pg_class c ON c.oid OPERATOR(pg_catalog.=) a.attrelid " +
		"JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace " +
		"WHERE n.nspname OPERATOR(pg_catalog.=) " + ast.QuoteStringLiteral(schema) + "::pg_catalog.name " +
		"AND c.relname OPERATOR(pg_catalog.=) " + ast.QuoteStringLiteral(table) + "::pg_catalog.name " +
		"AND a.attname OPERATOR(pg_catalog.=) ANY (ARRAY[" + strings.Join(quoted, ", ") + "]::pg_catalog.name[]) " +
		"AND a.attnum OPERATOR(pg_catalog.>) 0 AND NOT a.attisdropped"
}

// checkKeyColumns checks the key's columns as PostgreSQL created them on
// shard: each must be NOT NULL, since a row with no key value has no place,
// of a type the shard index maps, and compared by a deterministic collation,
// since the index places a value by its bytes.
//
// The check runs after the table exists because only PostgreSQL knows what a
// column definition comes to: a PRIMARY KEY makes a column NOT NULL, and a
// type name may be a domain or sit in any schema of the search path.
func (c *CreateShardedTable) checkKeyColumns(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	schema, shard string,
	index shardindex.ShardIndex,
) error {
	type column struct {
		typ           pgoid.Oid
		typeName      string
		notNull       bool
		deterministic bool
	}
	found := map[string]column{}
	var parseErr error
	capture := func(_ context.Context, result *sqltypes.Result) error {
		for _, row := range result.Rows {
			if len(row.Values) < 5 {
				continue
			}
			oid, err := strconv.ParseUint(string(row.Values[1]), 10, 32)
			if err != nil {
				parseErr = err
				continue
			}
			found[string(row.Values[0])] = column{
				typ:           pgoid.Oid(oid),
				typeName:      string(row.Values[2]),
				notNull:       pgBool(row.Values[3]),
				deterministic: pgBool(row.Values[4]),
			}
		}
		return nil
	}
	sql := shardKeyColumnsSQL(schema, c.spec.Table, c.spec.KeyColumns)
	if err := exec.StreamExecute(ctx, conn, c.spec.TableGroup, shard, sql, nil, state, PlanExecInfo{}, true, capture); err != nil {
		return err
	}
	if parseErr != nil {
		return mterrors.NewPgError("ERROR", mterrors.PgSSInternalError,
			"cannot read the primary shard key's column types: "+parseErr.Error(), "")
	}
	typeChecking, checksTypes := index.(shardindex.TypeChecking)
	for _, name := range c.spec.KeyColumns {
		col, ok := found[name]
		if !ok {
			return mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedColumn,
				fmt.Sprintf("column %q named in the primary shard key does not exist", name), "")
		}
		if !col.notNull {
			return mterrors.NewPgError("ERROR", mterrors.PgSSInvalidTableDefinition,
				fmt.Sprintf("column %q of the primary shard key must be NOT NULL", name),
				"A row is placed by its shard key value, so the column cannot be null.")
		}
		if checksTypes && !typeChecking.AcceptsType(col.typ) {
			return mterrors.NewPgError("ERROR", mterrors.PgSSFeatureNotSupported,
				fmt.Sprintf("shard index %q does not support column %q of type %s", c.spec.ShardIndex, name, col.typeName), "")
		}
		if !col.deterministic {
			return mterrors.NewPgError("ERROR", mterrors.PgSSFeatureNotSupported,
				fmt.Sprintf("column %q of the primary shard key has a nondeterministic collation", name),
				"Values that compare equal under a nondeterministic collation can be placed on different shards.")
		}
	}
	return nil
}

// relationExistsNotice is CREATE TABLE IF NOT EXISTS finding the name taken.
func relationExistsNotice(name string) *mterrors.PgDiagnostic {
	return mterrors.NewPgNotice("NOTICE", mterrors.PgSSDuplicateTable,
		fmt.Sprintf("relation %q already exists, skipping", name), "")
}

// GetTableGroup returns the tablegroup the table is created in.
func (c *CreateShardedTable) GetTableGroup() string { return c.spec.TableGroup }

func (c *CreateShardedTable) GetQuery() string { return c.sql }

func (c *CreateShardedTable) String() string {
	return fmt.Sprintf("CreateShardedTable(%s tablegroup=%s key=%v index=%s if_not_exists=%t)",
		TableName{Schema: c.spec.Schema, Name: c.spec.Table}, c.spec.TableGroup, c.spec.KeyColumns, c.spec.ShardIndex, c.spec.IfNotExists)
}

var _ Primitive = (*CreateShardedTable)(nil)

// DropShardedTable executes a DROP TABLE that may name sharded tables. Which
// of its names are sharded tables is only known when it runs: an unqualified
// name resolves through the session's search path. A statement that names
// none runs as the regular DROP TABLE it is.
type DropShardedTable struct {
	catalog ShardedTableCatalog
	sql     string
	tables  []TableName
	// ifExists and cascade are the statement's IF EXISTS and CASCADE.
	ifExists bool
	cascade  bool
	// regular runs the statement on the catalog shard, where every table
	// that is not sharded lives.
	regular Primitive
}

// NewDropShardedTable returns the primitive for a DROP TABLE of tables, at
// least one of which may be a sharded table. regular runs the statement when
// none is.
func NewDropShardedTable(catalog ShardedTableCatalog, sql string, tables []TableName, ifExists, cascade bool, regular Primitive) *DropShardedTable {
	return &DropShardedTable{catalog: catalog, sql: sql, tables: tables, ifExists: ifExists, cascade: cascade, regular: regular}
}

// shardedDrop is a DROP TABLE whose tables are all sharded tables of one
// tablegroup.
type shardedDrop struct {
	tables    []TableName
	placement ShardedTablePlacement
}

// resolve sorts the statement's tables into sharded ones and others. It
// returns nil when none is sharded, and refuses a statement that mixes the
// two, or sharded tables of two tablegroups: one statement drops its tables
// together, and those live in different places.
func (d *DropShardedTable) resolve(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
) (*shardedDrop, error) {
	tables := SessionShardedTables(d.catalog, conn.Database(), state)
	if tables.None() {
		return nil, nil
	}
	names, err := querySessionNames(ctx, exec, conn, state, unqualifiedNames(d.tables))
	if err != nil {
		return nil, err
	}
	var drop shardedDrop
	var other *TableName
	for _, t := range d.tables {
		resolved := names.resolveReference(tables, t)
		if !resolved.sharded {
			if other == nil {
				other = &resolved.name
			}
			continue
		}
		if len(drop.tables) > 0 && !samePlacement(drop.placement, resolved.placement) {
			return nil, mterrors.NewFeatureNotSupported(fmt.Sprintf(
				"DROP TABLE cannot drop sharded tables of two tablegroups in one statement: %q is in %q and %q is in %q",
				drop.tables[0].String(), drop.placement.TableGroup, resolved.name.String(), resolved.placement.TableGroup))
		}
		if !slices.Contains(drop.tables, resolved.name) {
			drop.tables = append(drop.tables, resolved.name)
		}
		drop.placement = resolved.placement
	}
	if len(drop.tables) == 0 {
		return nil, nil
	}
	if other != nil {
		return nil, mterrors.NewFeatureNotSupported(fmt.Sprintf(
			"DROP TABLE cannot drop a sharded table and another table in one statement: %q is sharded and %q is not",
			drop.tables[0].String(), other.String()))
	}
	if names.readOnly {
		return nil, readOnlyTransactionError("DROP TABLE")
	}
	if err := checkShardedDDLAllowed(conn, state, dropShardedTableStatement); err != nil {
		return nil, err
	}
	return &drop, nil
}

func samePlacement(a, b ShardedTablePlacement) bool {
	return a.TableGroup == b.TableGroup && slices.Equal(a.Shards, b.Shards)
}

// StreamExecute drops the statement's tables: sharded ones from the catalog
// and from every shard of their tablegroup, others as PostgreSQL does.
func (d *DropShardedTable) StreamExecute(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	bindVars []*ast.A_Const,
	info PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	drop, err := d.resolve(ctx, exec, conn, state)
	if err != nil {
		return err
	}
	if drop == nil {
		return d.regular.StreamExecute(ctx, exec, conn, state, bindVars, info, callback)
	}
	return d.dropSharded(ctx, exec, conn, state, drop, callback)
}

// PortalStreamExecute is StreamExecute for a portal. Only the regular
// statement needs the portal: a utility statement takes no parameters.
func (d *DropShardedTable) PortalStreamExecute(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	portalInfo *preparedstatement.PortalInfo,
	maxRows int32,
	includeDescribe bool,
	info PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	drop, err := d.resolve(ctx, exec, conn, state)
	if err != nil {
		return err
	}
	if drop == nil {
		return d.regular.PortalStreamExecute(ctx, exec, conn, state, portalInfo, maxRows, includeDescribe, info, callback)
	}
	return d.dropSharded(ctx, exec, conn, state, drop, callback)
}

func (d *DropShardedTable) dropSharded(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	drop *shardedDrop,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	err := runShardedDDL(ctx, d.catalog, exec, conn, state, func() error {
		for _, t := range drop.tables {
			resp, err := d.catalog.UnregisterShardedTable(ctx, conn.Database(), &multipoolermanagerdatapb.UnregisterShardedTableRequest{
				CatalogTransactionId: state.CatalogTransactionID(),
				SchemaName:           t.Schema,
				TableName:            t.Name,
				Tablegroup:           drop.placement.TableGroup,
				Shards:               drop.placement.Shards,
			})
			if err != nil {
				return tableGroupAdminError(err)
			}
			state.SetCatalogTransactionID(resp.GetCatalogTransactionId())
		}
		sql := d.dropSQL(drop.tables)
		for i, shard := range drop.placement.Shards {
			forward := discardResults
			if i == 0 {
				forward = noticesOnly(callback)
			}
			if err := exec.StreamExecute(ctx, conn, drop.placement.TableGroup, shard, sql, nil, state, PlanExecInfo{}, false, forward); err != nil {
				return err
			}
		}
		for _, t := range drop.tables {
			state.RecordShardedTableDropped(t.Schema, t.Name)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return callback(ctx, &sqltypes.Result{CommandTag: "DROP TABLE"})
}

// dropSQL returns the statement a shard runs: the tables by their full names,
// with the statement's IF EXISTS and CASCADE.
func (d *DropShardedTable) dropSQL(tables []TableName) string {
	var b strings.Builder
	b.WriteString("DROP TABLE ")
	if d.ifExists {
		b.WriteString("IF EXISTS ")
	}
	for i, t := range tables {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(ast.QuoteIdentifier(t.Schema))
		b.WriteString(".")
		b.WriteString(ast.QuoteIdentifier(t.Name))
	}
	if d.cascade {
		b.WriteString(" CASCADE")
	}
	return b.String()
}

// GetTableGroup returns the tablegroup of the regular statement. The
// tablegroup of a sharded table is known only when the statement runs.
func (d *DropShardedTable) GetTableGroup() string { return d.regular.GetTableGroup() }

func (d *DropShardedTable) GetQuery() string { return d.sql }

func (d *DropShardedTable) String() string {
	return fmt.Sprintf("DropShardedTable(%v if_exists=%t cascade=%t)", d.tables, d.ifExists, d.cascade)
}

var _ Primitive = (*DropShardedTable)(nil)
