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
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// TableName is a table as a statement names it. Schema is empty when the
// statement left it out.
type TableName struct {
	Schema string
	Name   string
}

// String returns the name as PostgreSQL prints one in a message.
func (n TableName) String() string {
	if n.Schema == "" {
		return n.Name
	}
	return n.Schema + "." + n.Name
}

// ShardedTablePlacement is where a sharded table lives.
type ShardedTablePlacement struct {
	TableGroup string
	// Shards are the names of the tablegroup's active shards, in range order.
	Shards []string
}

// ShardedTables is the sharded tables a session sees: those of the gateway's
// catalog snapshot, changed by what the session's open transaction has
// created and dropped. The zero value has none.
type ShardedTables struct {
	snapshot *shardingcatalog.Snapshot
	pending  []handler.PendingShardedTable
}

// SessionShardedTables returns the sharded tables the session sees in
// database. catalog and state may be nil.
func SessionShardedTables(catalog ShardedTableCatalog, database string, state *handler.MultigatewayConnectionState) ShardedTables {
	var s ShardedTables
	if catalog != nil {
		s.snapshot = catalog.Snapshot(database)
	}
	if state != nil {
		s.pending = state.PendingShardedTables()
	}
	return s
}

// None reports whether the session sees no sharded table at all, which is
// what lets every statement skip the checks below.
func (s ShardedTables) None() bool {
	return (s.snapshot == nil || !s.snapshot.HasShardedTables()) && len(s.pending) == 0
}

// Lookup returns where the sharded table schema.name lives, and false when
// the session sees no such sharded table.
func (s ShardedTables) Lookup(schema, name string) (ShardedTablePlacement, bool) {
	for _, p := range s.pending {
		if p.Schema != schema || p.Name != name {
			continue
		}
		if p.Dropped {
			return ShardedTablePlacement{}, false
		}
		return ShardedTablePlacement{TableGroup: p.TableGroup, Shards: p.Shards}, true
	}
	if s.snapshot == nil {
		return ShardedTablePlacement{}, false
	}
	t, ok := s.snapshot.Table(schema, name)
	if !ok || t.PrimaryShardKey() == nil {
		return ShardedTablePlacement{}, false
	}
	group := t.TableGroup()
	shards := make([]string, 0, len(group.ActiveShards()))
	for _, sh := range group.ActiveShards() {
		shards = append(shards, sh.Name())
	}
	return ShardedTablePlacement{TableGroup: group.Name(), Shards: shards}, true
}

// Named reports whether a sharded table called name may exist in some schema.
// It is a cheap first test: a table the open transaction dropped still
// counts, and Lookup settles it.
func (s ShardedTables) Named(name string) bool {
	for _, p := range s.pending {
		if p.Name == name {
			return true
		}
	}
	return s.snapshot != nil && len(s.snapshot.ShardedTablesNamed(name)) > 0
}

// InSchema returns the name of a sharded table in schema, and false when the
// session sees none there.
func (s ShardedTables) InSchema(schema string) (string, bool) {
	for _, p := range s.pending {
		if p.Schema == schema && !p.Dropped {
			return p.Name, true
		}
	}
	if s.snapshot == nil {
		return "", false
	}
	for _, t := range s.snapshot.ShardedTablesInSchema(schema) {
		if _, ok := s.Lookup(schema, t.Name()); ok {
			return t.Name(), true
		}
	}
	return "", false
}

// sessionNames is what the session's backend on the catalog shard says about
// how names resolve for it.
type sessionNames struct {
	// readOnly is transaction_read_only: set for a read-only transaction or
	// session, and on a standby.
	readOnly bool
	// currentSchema is where an unqualified name is created. Empty when the
	// search path names no schema that exists.
	currentSchema string
	// searchPath is the schemas an unqualified name is looked up in, in
	// order, with the implicit ones (current_schemas(true)).
	searchPath []string
	// relations are the relations that exist there under one of the names
	// asked about, in a schema of the search path. Sharded tables are not
	// among them: they live on their tablegroup's shards only.
	relations map[TableName]bool
}

// sessionNamesSQL asks how names resolve for the session, and which of the
// unqualified names exist as relations in its search path. It runs with the
// caller's search_path, so every function and operator is schema-qualified.
func sessionNamesSQL(unqualified []string) string {
	relations := "NULL"
	if len(unqualified) > 0 {
		quoted := make([]string, len(unqualified))
		for i, name := range unqualified {
			quoted[i] = ast.QuoteStringLiteral(name)
		}
		relations = "(SELECT pg_catalog.json_agg(pg_catalog.json_build_array(n.nspname, c.relname)) " +
			"FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace " +
			"WHERE c.relname OPERATOR(pg_catalog.=) ANY (ARRAY[" + strings.Join(quoted, ", ") + "]::pg_catalog.name[]) " +
			"AND n.nspname OPERATOR(pg_catalog.=) ANY (pg_catalog.current_schemas(true)))"
	}
	return "SELECT pg_catalog.current_setting('transaction_read_only'), pg_catalog.current_schema(), " +
		"pg_catalog.array_to_json(pg_catalog.current_schemas(true)), " + relations
}

// querySessionNames runs sessionNamesSQL on the session's connection to the
// catalog shard.
func querySessionNames(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	unqualified []string,
) (sessionNames, error) {
	var row *sqltypes.Row
	capture := func(_ context.Context, result *sqltypes.Result) error {
		if row == nil && len(result.Rows) > 0 {
			row = result.Rows[0]
		}
		return nil
	}
	sql := sessionNamesSQL(unqualified)
	if err := exec.StreamExecute(ctx, conn, constants.DefaultTableGroup, constants.DefaultShard, sql, nil, state, PlanExecInfo{}, true, capture); err != nil {
		return sessionNames{}, err
	}
	if row == nil || len(row.Values) < 4 {
		return sessionNames{}, mterrors.NewPgError("ERROR", mterrors.PgSSInternalError,
			"the lookup of the session's search path returned no row", "")
	}
	names := sessionNames{
		readOnly:      string(row.Values[0]) != "off",
		currentSchema: string(row.Values[1]),
		relations:     map[TableName]bool{},
	}
	if err := json.Unmarshal(row.Values[2], &names.searchPath); err != nil {
		return sessionNames{}, mterrors.NewPgError("ERROR", mterrors.PgSSInternalError,
			"cannot read the session's search path: "+err.Error(), "")
	}
	if !row.Values[3].IsNull() {
		var found [][]string
		if err := json.Unmarshal(row.Values[3], &found); err != nil {
			return sessionNames{}, mterrors.NewPgError("ERROR", mterrors.PgSSInternalError,
				"cannot read the relations in the session's search path: "+err.Error(), "")
		}
		for _, pair := range found {
			if len(pair) == 2 {
				names.relations[TableName{Schema: pair[0], Name: pair[1]}] = true
			}
		}
	}
	return names, nil
}

// resolvedTable is a table a statement names, as it resolves for the session.
type resolvedTable struct {
	// name has the schema the table was found in. For an unqualified name
	// found nowhere, the schema stays empty.
	name TableName
	// sharded is set, with placement, when the name is a sharded table.
	sharded   bool
	placement ShardedTablePlacement
}

// resolveReference resolves a table an existing-table statement names, as
// PostgreSQL would if sharded tables lived beside the others: a qualified
// name directly, an unqualified one in the first schema of the search path
// that has a relation or a sharded table of that name.
func (n sessionNames) resolveReference(tables ShardedTables, name TableName) resolvedTable {
	if name.Schema != "" {
		placement, sharded := tables.Lookup(name.Schema, name.Name)
		return resolvedTable{name: name, sharded: sharded, placement: placement}
	}
	for _, schema := range n.searchPath {
		candidate := TableName{Schema: schema, Name: name.Name}
		if placement, sharded := tables.Lookup(schema, name.Name); sharded {
			return resolvedTable{name: candidate, sharded: true, placement: placement}
		}
		if n.relations[candidate] {
			return resolvedTable{name: candidate}
		}
	}
	return resolvedTable{name: name}
}

// unqualifiedNames returns the distinct names of the tables that carry no
// schema.
func unqualifiedNames(tables ...[]TableName) []string {
	var names []string
	for _, list := range tables {
		for _, t := range list {
			if t.Schema == "" && !slices.Contains(names, t.Name) {
				names = append(names, t.Name)
			}
		}
	}
	return names
}

// checkShardedDDLAllowed refuses a statement that changes sharded tables
// where its catalog transaction could not follow the session's transaction.
// It runs before the statement has done anything.
func checkShardedDDLAllowed(conn *server.Conn, state *handler.MultigatewayConnectionState, statement string) error {
	// Outside a transaction block the statement commits its own transaction
	// when it ends. Later in a pipeline it would have to share the pipeline's
	// implicit transaction instead, which the gateway does not hold open.
	if state.Pipelining() && !conn.IsInTransaction() {
		return mterrors.NewInPipeline(statement)
	}
	// ROLLBACK TO would have to undo part of the catalog transaction.
	if state.HasActiveSavepoint() {
		return mterrors.NewFeatureNotSupported(statement + " is not supported in a transaction with a savepoint")
	}
	return nil
}

// ShardedTableGuard runs a statement that is not sharded table DDL, once it
// has checked that the statement does not reach a sharded table. The planner
// refuses most statements that name one with its schema; what is left for
// the guard is a name without a schema, which resolves through the session's
// search path that only its backend knows, and a statement that IF NOT
// EXISTS turns into a skipped one.
//
// Without the check, such a statement runs on the catalog shard as if sharded
// tables did not exist: it creates a second relation with a sharded table's
// name, or changes whatever table of that name comes later in the search
// path.
type ShardedTableGuard struct {
	catalog   ShardedTableCatalog
	statement string
	// creates are the relations the statement creates, and references the
	// tables it changes. A name without a schema resolves when the statement
	// runs.
	creates    []TableName
	references []TableName
	// ifNotExists is the statement's IF NOT EXISTS: a sharded table of the
	// name it creates skips the statement, as any other relation would.
	ifNotExists bool
	inner       Primitive
}

// NewShardedTableGuard returns inner guarded against creating a relation
// called one of creates where a sharded table is, and against changing a
// sharded table through one of references. statement names the statement in
// the error, as in "ALTER TABLE", and is its command tag when ifNotExists
// skips it.
func NewShardedTableGuard(catalog ShardedTableCatalog, statement string, creates, references []TableName, ifNotExists bool, inner Primitive) *ShardedTableGuard {
	return &ShardedTableGuard{
		catalog: catalog, statement: statement, creates: creates, references: references,
		ifNotExists: ifNotExists, inner: inner,
	}
}

// check resolves the statement's names. It returns the name of a sharded
// table that makes the statement a skipped one, or an error that refuses it.
func (g *ShardedTableGuard) check(ctx context.Context, exec IExecute, conn *server.Conn, state *handler.MultigatewayConnectionState) (skip string, err error) {
	tables := SessionShardedTables(g.catalog, conn.Database(), state)
	if tables.None() {
		return "", nil
	}
	names, err := querySessionNames(ctx, exec, conn, state, unqualifiedNames(g.references))
	if err != nil {
		return "", err
	}
	// PostgreSQL looks for the name it creates before anything else, so IF
	// NOT EXISTS skips a statement whatever else it names.
	for _, t := range g.creates {
		schema := t.Schema
		if schema == "" {
			schema = names.currentSchema
		}
		if _, sharded := tables.Lookup(schema, t.Name); !sharded {
			continue
		}
		if g.ifNotExists {
			return t.Name, nil
		}
		return "", DuplicateShardedTableError(t.Name)
	}
	for _, t := range g.references {
		if resolved := names.resolveReference(tables, t); resolved.sharded {
			return "", UnsupportedOnShardedTableError(g.statement, resolved.name)
		}
	}
	return "", nil
}

// skipped answers a statement that IF NOT EXISTS skips, as PostgreSQL does.
func (g *ShardedTableGuard) skipped(ctx context.Context, name string, callback func(context.Context, *sqltypes.Result) error) error {
	return callback(ctx, &sqltypes.Result{
		CommandTag: g.statement,
		Notices:    []*mterrors.PgDiagnostic{relationExistsNotice(name)},
	})
}

// StreamExecute checks the statement's names and runs it.
func (g *ShardedTableGuard) StreamExecute(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	bindVars []*ast.A_Const,
	info PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	skip, err := g.check(ctx, exec, conn, state)
	if err != nil {
		return err
	}
	if skip != "" {
		return g.skipped(ctx, skip, callback)
	}
	return g.inner.StreamExecute(ctx, exec, conn, state, bindVars, info, callback)
}

// PortalStreamExecute checks the statement's names and runs its portal.
func (g *ShardedTableGuard) PortalStreamExecute(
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
	skip, err := g.check(ctx, exec, conn, state)
	if err != nil {
		return err
	}
	if skip != "" {
		return g.skipped(ctx, skip, callback)
	}
	return g.inner.PortalStreamExecute(ctx, exec, conn, state, portalInfo, maxRows, includeDescribe, info, callback)
}

func (g *ShardedTableGuard) GetTableGroup() string { return g.inner.GetTableGroup() }

func (g *ShardedTableGuard) GetQuery() string { return g.inner.GetQuery() }

func (g *ShardedTableGuard) String() string {
	return fmt.Sprintf("ShardedTableGuard(creates=%v references=%v %s)", g.creates, g.references, g.inner.String())
}

var _ Primitive = (*ShardedTableGuard)(nil)

// DuplicateShardedTableError refuses to create a relation where a sharded
// table of that name is, as PostgreSQL refuses a second relation of a name.
func DuplicateShardedTableError(name string) *mterrors.PgDiagnostic {
	return mterrors.NewPgError("ERROR", mterrors.PgSSDuplicateTable,
		fmt.Sprintf("relation %q already exists", name), "")
}

// UnsupportedOnShardedTableError refuses a statement the gateway cannot run
// on a sharded table yet. It is a gateway rejection: nothing has run.
func UnsupportedOnShardedTableError(statement string, table TableName) error {
	return mterrors.NewFeatureNotSupported(
		fmt.Sprintf("%s is not supported on sharded table %q yet", statement, table.String()))
}
