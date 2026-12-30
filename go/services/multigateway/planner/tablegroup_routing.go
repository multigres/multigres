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
	"slices"
	"strconv"
	"strings"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// A statement is sent to the tablegroup that holds the tables it names. The
// tables are read from the raw parse tree, each is resolved to a schema and
// looked up in one sharding catalog snapshot, and the statement goes to the
// only shard of the one tablegroup they are all in:
//
//   - a table in the multigres schema belongs to the default tablegroup, where
//     the catalog lives;
//   - a table the catalog does not place belongs to the catalog's home
//     tablegroup, and a statement that names no table goes there;
//   - a statement naming tables of more than one tablegroup, or a table of a
//     tablegroup that does not have exactly one active shard, is refused with
//     0A000.
//
// Only names in the parse tree count. A view, function or trigger that reads a
// table of another tablegroup is not seen: the statement goes where its own
// names say, and the shard there answers as PostgreSQL does for a relation it
// does not have.

// Routing is what one statement is routed against: one catalog snapshot, read
// once for the statement, and the search path its unqualified names resolve
// with. The zero value is a gateway without a catalog, where every statement
// goes to its one tablegroup.
type Routing struct {
	// Snapshot is the database's sharding catalog snapshot, nil when the
	// gateway has no catalog (a single pooler, minigres). Every statement
	// then goes to the planner's one tablegroup. Otherwise the snapshot says
	// where each table is served, and which tablegroup is the home of
	// everything else. A gateway that has a catalog does not plan before the
	// snapshot is loaded (see Executor.routing).
	Snapshot *shardingcatalog.Snapshot

	// SearchPath resolves unqualified table names.
	SearchPath SearchPath
}

// SearchPath is the schemas an unqualified table name is looked up in.
type SearchPath struct {
	// Schemas is the search path in order, with $user replaced by the login
	// user.
	Schemas []string

	// Unknown is set when the gateway cannot tell the session's search path:
	// Schemas is then not used, and an unqualified name is routed only when
	// no schema could send it outside the home tablegroup (see
	// tableGroupOf).
	Unknown bool
}

// EffectiveSearchPath returns the search path the gateway resolves the
// session's unqualified table names with: the session's search_path when a SET
// or a set_config(..., false) the gateway tracked set it (in or out of a
// transaction; a rollback restores the tracked value), else the one in the
// connection's startup parameters, else PostgreSQL's built-in default.
//
// The gateway does not see every source of search_path, so the result can
// differ from the backend's:
//
//   - A default set with ALTER ROLE ... SET or ALTER DATABASE ... SET, or in
//     postgresql.conf, is not read: the built-in default is used instead.
//   - $user is the login user. SET ROLE and SET SESSION AUTHORIZATION do not
//     change it here.
//   - A function's own SET search_path clause, and a search_path set inside a
//     function or DO block, are not seen.
//   - Temporary tables are not known, so a temporary table does not shadow a
//     placed table of the same name.
//
// The path is Unknown, rather than guessed, when the transaction set
// search_path with SET LOCAL or set_config(..., true), which the gateway
// forwards without tracking the value, when the startup packet's options
// mention search_path, or when the tracked value does not parse.
func EffectiveSearchPath(user string, state *handler.MultigatewayConnectionState) SearchPath {
	value := constants.DefaultSearchPath
	if state != nil {
		tracked, set, exact := state.SearchPathSetting()
		if !exact {
			return SearchPath{Unknown: true}
		}
		if set {
			value = tracked
		}
	}
	schemas, ok := splitSearchPath(value)
	if !ok {
		return SearchPath{Unknown: true}
	}
	for i, schema := range schemas {
		if schema == "$user" {
			schemas[i] = user
		}
	}
	return SearchPath{Schemas: schemas}
}

// splitSearchPath splits a search_path value into schema names as PostgreSQL
// does (SplitIdentifierString): names are separated by commas, an unquoted
// name is folded to lower case as the parser folds an identifier (ASCII
// letters only), a quoted name is taken as written with "" standing for one
// quote, and every name is truncated to PostgreSQL's identifier length. It
// returns false for a value PostgreSQL would reject. An empty value is an
// empty path.
func splitSearchPath(value string) ([]string, bool) {
	var schemas []string
	rest := strings.TrimSpace(value)
	if rest == "" {
		return nil, true
	}
	for {
		var name string
		if strings.HasPrefix(rest, `"`) {
			var b strings.Builder
			i := 1
			for {
				end := strings.IndexByte(rest[i:], '"')
				if end < 0 {
					return nil, false
				}
				b.WriteString(rest[i : i+end])
				i += end + 1
				if i < len(rest) && rest[i] == '"' {
					b.WriteByte('"')
					i++
					continue
				}
				break
			}
			name, rest = b.String(), rest[i:]
		} else {
			end := strings.IndexAny(rest, ", \t\n\r\f\v")
			if end < 0 {
				end = len(rest)
			}
			name, rest = parser.DowncaseIdentifier(rest[:end]), rest[end:]
		}
		if name == "" {
			return nil, false
		}
		schemas = append(schemas, parser.TruncateIdentifier(name))
		rest = strings.TrimSpace(rest)
		if rest == "" {
			return schemas, true
		}
		if rest[0] != ',' {
			return nil, false
		}
		rest = strings.TrimSpace(rest[1:])
		if rest == "" {
			return nil, false
		}
	}
}

// SingleDestination reports whether every statement goes to one tablegroup
// under r, whatever it names: there is no snapshot, or the snapshot says so
// (shardingcatalog.Snapshot.SingleDestination). No statement is walked and no
// name resolved then.
func (r Routing) SingleDestination() bool {
	return r.Snapshot == nil || r.Snapshot.SingleDestination()
}

// PlanEpoch is the plan_epoch a plan built against r records: the snapshot's,
// 0 (no claim) when there is none.
func (r Routing) PlanEpoch() int64 {
	if r.Snapshot == nil {
		return 0
	}
	return r.Snapshot.PlanEpoch()
}

// CacheKey is the part of a plan cache key that says how r resolves
// unqualified names, so that sessions whose search paths resolve a statement's
// names differently do not share a plan. Plans built against another snapshot
// are kept apart by plan_epoch, not by the key.
//
// It is empty when every statement goes to one tablegroup (SingleDestination),
// which is every gateway without tables placed outside the home tablegroup.
// Otherwise it is the schemas
// of the search path that hold a placed table, in order: a schema with no
// placed table resolves no name, so paths that differ only in such schemas
// share plans.
func (r Routing) CacheKey() string {
	if r.SingleDestination() {
		return ""
	}
	if r.SearchPath.Unknown {
		return "\x00?"
	}
	var b strings.Builder
	b.WriteByte(0)
	for _, schema := range r.SearchPath.Schemas {
		if r.Snapshot.HasTablesInSchema(schema) {
			// Each name is written with its length, so no schema name,
			// whatever bytes it holds, reads as two.
			b.WriteString(strconv.Itoa(len(schema)))
			b.WriteByte(':')
			b.WriteString(schema)
		}
	}
	return b.String()
}

// routeTarget is the tablegroup and shard a statement is sent to.
type routeTarget struct {
	tableGroup string
	shard      string

	// namesTables is set when the statement names at least one table, so the
	// target is where those tables are. It is false for the home tablegroup
	// of a statement that names none.
	namesTables bool
}

// fallbackTarget is where a statement that names no table goes, and where a
// table the catalog does not place is: the only shard of the catalog's home
// tablegroup (shardingcatalog.Snapshot.Home). The catalog decides it; the
// planner names a tablegroup itself only when there is no catalog.
func (p *Planner) fallbackTarget(routing Routing) (routeTarget, error) {
	if routing.Snapshot == nil {
		return p.noCatalogTarget(), nil
	}
	return onlyShardOf(routing.Snapshot.Home(), nil)
}

// noCatalogTarget is where every statement goes on a gateway without a
// catalog (a single pooler, minigres): the one tablegroup there is.
func (p *Planner) noCatalogTarget() routeTarget {
	return routeTarget{tableGroup: p.defaultTableGroup, shard: constants.DefaultShard}
}

// onlyShardOf returns the only shard of group, and refuses with 0A000 when
// group does not have exactly one active shard. table, when not nil, is the
// table that led there, for the error.
func onlyShardOf(group *shardingcatalog.TableGroup, table *ast.RangeVar) (routeTarget, error) {
	active := group.ActiveShards()
	if len(active) != 1 {
		subject := fmt.Sprintf("tablegroup %q", group.Name())
		if table != nil {
			subject = fmt.Sprintf("table %s is in tablegroup %q, which", tableLabel(table), group.Name())
		}
		return routeTarget{}, mterrors.NewFeatureNotSupported(fmt.Sprintf(
			"%s has %d active shards: only a tablegroup with exactly one active shard can be queried", subject, len(active)))
	}
	return routeTarget{tableGroup: group.Name(), shard: active[0].Name()}, nil
}

// target returns the target Plan resolved for the statement. A caller that
// plans with empty options, as tests do, gets the tablegroup of a gateway
// without a catalog.
func (p *Planner) target(opts PlanOptions) routeTarget {
	if opts.target.tableGroup == "" {
		return p.noCatalogTarget()
	}
	return opts.target
}

// routesByTables reports whether stmt is sent to the tablegroup of the tables
// it names. The statements it excludes name no table, or none that says
// where they run:
//
//   - SET, RESET and SHOW are answered by the gateway, or sent to the home
//     tablegroup;
//   - transaction control runs on the reserved connections the transaction
//     holds, and what reaches a backend outside one (a savepoint that opens a
//     deferred transaction, PREPARE TRANSACTION and its conclusion) goes to
//     the home tablegroup;
//   - DISCARD, DEALLOCATE and CLOSE act on session state, which lives on the
//     home tablegroup;
//   - LISTEN and UNLISTEN are served by the gateway, and NOTIFY goes to the
//     default tablegroup, which the gateway listens on, wherever the home is;
//   - tablegroup DDL and migration DDL are executed by the gateway against
//     the catalog shard, which is on the default tablegroup.
//
// Each planner of the first three groups is given the fallback target Plan
// resolved, so none names a tablegroup itself.
func routesByTables(stmt ast.Stmt) bool {
	switch stmt.NodeTag() {
	case ast.T_VariableSetStmt, ast.T_VariableShowStmt, ast.T_TransactionStmt,
		ast.T_ListenStmt, ast.T_UnlistenStmt, ast.T_NotifyStmt,
		ast.T_DiscardStmt, ast.T_DeallocateStmt, ast.T_ClosePortalStmt:
		return false
	}
	return !ast.IsTableGroupDDL(stmt) && !ast.IsMigrationDDL(stmt)
}

// RouteTarget returns the tablegroup and shard stmt is sent to under routing,
// for the paths that reach a shard without a plan (Describe, and Parse inside
// a transaction). namesTables is false when stmt names no table, or is nil,
// and so goes to the home tablegroup. It refuses a statement as Plan does.
func (p *Planner) RouteTarget(stmt ast.Stmt, conn *server.Conn, routing Routing) (tableGroup, shard string, namesTables bool, err error) {
	target, err := p.targetFor(stmt, conn, routing)
	if err != nil {
		return "", "", false, err
	}
	return target.tableGroup, target.shard, target.namesTables, nil
}

// targetFor returns where stmt is sent. A statement that EXECUTEs a prepared
// statement of the session, alone or wrapped (EXPLAIN EXECUTE, CREATE TABLE AS
// EXECUTE), is routed by the tables of the prepared statement's body as well.
func (p *Planner) targetFor(stmt ast.Stmt, conn *server.Conn, routing Routing) (routeTarget, error) {
	if stmt == nil || !routesByTables(stmt) {
		return p.fallbackTarget(routing)
	}
	if routing.SingleDestination() {
		// Every statement goes to one tablegroup, so this one is not walked.
		// It is treated as naming tables: if its transaction runs elsewhere
		// (it began under an older catalog), it must not follow it there.
		target, err := p.fallbackTarget(routing)
		target.namesTables = true
		return target, err
	}
	var prepared func(name string) ast.Stmt
	if conn != nil && conn.Handler() != nil {
		prepared = func(name string) ast.Stmt {
			if psi := conn.Handler().GetPreparedStatementInfo(conn.ConnectionID(), name); psi != nil {
				return psi.AstStmt()
			}
			return nil
		}
	}
	return p.targetForTables(collectTableNames(stmt, prepared), routing)
}

// targetForTables returns the one tablegroup the named tables are all in.
func (p *Planner) targetForTables(names []*ast.RangeVar, routing Routing) (routeTarget, error) {
	if len(names) == 0 {
		return p.fallbackTarget(routing)
	}
	// groups is the tablegroups the statement's tables are in, by name, each
	// with the first table found in it.
	type member struct {
		group *shardingcatalog.TableGroup
		table *ast.RangeVar
	}
	groups := make(map[string]member, 1)
	for _, name := range names {
		group, err := tableGroupOf(name, routing)
		if err != nil {
			return routeTarget{}, err
		}
		if _, seen := groups[group.Name()]; !seen {
			groups[group.Name()] = member{group: group, table: name}
		}
	}

	if len(groups) > 1 {
		groupNames := make([]string, 0, len(groups))
		for name := range groups {
			groupNames = append(groupNames, name)
		}
		slices.Sort(groupNames)
		parts := make([]string, len(groupNames))
		for i, name := range groupNames {
			parts[i] = fmt.Sprintf("%q (table %s)", name, tableLabel(groups[name].table))
		}
		return routeTarget{}, mterrors.NewFeatureNotSupported(
			"statement names tables of more than one tablegroup: " + strings.Join(parts, ", "))
	}

	var only member
	for _, m := range groups {
		only = m
	}
	target, err := onlyShardOf(only.group, only.table)
	target.namesTables = true
	return target, err
}

// tableGroupOf returns the tablegroup that serves the named table, which the
// catalog decides (shardingcatalog.Snapshot.TableGroupOf): the one it places
// the table in, and its home tablegroup for a table it does not place.
//
// A qualified name is looked up as written. An unqualified name is looked up
// in each schema of the search path in order, and the first schema that
// places a table of that name decides. The catalog knows only placed tables,
// so a table it does not place does not shadow a placed table of the same
// name later in the path.
//
// With an unknown search path, an unqualified name is in the home tablegroup
// when no schema places a table of that name outside it, and is refused with
// 0A000 otherwise: some search path would send it elsewhere.
func tableGroupOf(name *ast.RangeVar, routing Routing) (*shardingcatalog.TableGroup, error) {
	snap := routing.Snapshot
	if name.SchemaName != "" {
		return snap.TableGroupOf(name.SchemaName, name.RelName), nil
	}
	if routing.SearchPath.Unknown {
		for _, table := range snap.TablesNamed(name.RelName) {
			if snap.TableGroupOf(table.Schema(), table.Name()) != snap.Home() {
				return nil, mterrors.NewFeatureNotSupported(fmt.Sprintf(
					"cannot route unqualified table name %q: the session's search_path is not known to the gateway (it was set with SET LOCAL, set_config(..., true) or the startup options); qualify the name with its schema",
					name.RelName))
			}
		}
		return snap.Home(), nil
	}
	for _, schema := range routing.SearchPath.Schemas {
		if _, placed := snap.Table(schema, name.RelName); placed {
			return snap.TableGroupOf(schema, name.RelName), nil
		}
	}
	return snap.Home(), nil
}

// tableLabel is a table as an error message names it: schema-qualified when
// the statement qualified it, and quoted where PostgreSQL would quote it.
func tableLabel(table *ast.RangeVar) string {
	return ast.FormatQualifiedName(table.SchemaName, table.RelName)
}

// relationDropTypes is the DROP object types whose objects are relations
// named like tables.
var relationDropTypes = map[ast.ObjectType]bool{
	ast.OBJECT_TABLE:         true,
	ast.OBJECT_VIEW:          true,
	ast.OBJECT_MATVIEW:       true,
	ast.OBJECT_FOREIGN_TABLE: true,
	ast.OBJECT_SEQUENCE:      true,
	ast.OBJECT_INDEX:         true,
}

// collectTableNames returns the tables stmt names, as the parser's RangeVars,
// one for each schema and name, in the order they are found. It reads every RangeVar of the raw parse tree, which covers
// FROM and JOIN, subqueries, the bodies of CTEs, the target and USING of
// INSERT, UPDATE, DELETE and MERGE, COPY, and the statement inside EXPLAIN,
// PREPARE, CREATE TABLE AS, DECLARE CURSOR and the like, as well as the
// relations DDL names. The relations of DROP TABLE and its kin, which the
// grammar keeps as name lists, are read too.
//
// A name that refers to a CTE is not a table. CTE names are scoped as
// PostgreSQL scopes them: a CTE is visible in the statement its WITH is
// attached to and in the CTEs after it in the same WITH, and in every CTE of a
// WITH RECURSIVE, its own body included. The target of INSERT, UPDATE, DELETE
// and MERGE, and of SELECT INTO, is always a table. The relation a statement
// creates with the TEMP keyword is not collected.
//
// prepared, when not nil, returns the body of the session's prepared statement
// of a name, or nil. The tables of the body of each statement EXECUTE names
// are collected as the statement's own.
func collectTableNames(stmt ast.Stmt, prepared func(name string) ast.Stmt) []*ast.RangeVar {
	c := &tableCollector{prepared: prepared, seen: make(map[[2]string]struct{}), expanded: make(map[string]struct{})}
	c.walk(stmt, nil)
	return c.names
}

type tableCollector struct {
	prepared func(name string) ast.Stmt
	// seen is the schema and relation name of every table in names.
	seen  map[[2]string]struct{}
	names []*ast.RangeVar
	// expanded is the prepared statements whose bodies have been walked.
	expanded map[string]struct{}
}

// add collects table unless a table of its schema and name already is.
func (c *tableCollector) add(table *ast.RangeVar) {
	if table == nil || table.RelName == "" {
		return
	}
	key := [2]string{table.SchemaName, table.RelName}
	if _, dup := c.seen[key]; dup {
		return
	}
	c.seen[key] = struct{}{}
	c.names = append(c.names, table)
}

// cteScope is the CTE names visible at a point of the walk.
type cteScope struct {
	names  map[string]struct{}
	parent *cteScope
}

func (s *cteScope) has(name string) bool {
	for ; s != nil; s = s.parent {
		if _, ok := s.names[name]; ok {
			return true
		}
	}
	return false
}

// withClauseOf returns the WITH clause attached to node, nil when it has none.
func withClauseOf(node ast.Node) *ast.WithClause {
	switch n := node.(type) {
	case *ast.SelectStmt:
		if n != nil {
			return n.WithClause
		}
	case *ast.InsertStmt:
		if n != nil {
			return n.WithClause
		}
	case *ast.UpdateStmt:
		if n != nil {
			return n.WithClause
		}
	case *ast.DeleteStmt:
		if n != nil {
			return n.WithClause
		}
	case *ast.MergeStmt:
		if n != nil {
			return n.WithClause
		}
	}
	return nil
}

// walk collects the tables under node, with the CTE names in scope visible.
// A node with its own WITH clause opens a scope first.
func (c *tableCollector) walk(node ast.Node, scope *cteScope) {
	if node == nil {
		return
	}
	if with := withClauseOf(node); with != nil && with.Ctes != nil {
		c.walkWith(node, with, scope)
		return
	}
	c.traverse(node, scope)
}

// traverse collects the tables under root with the CTE names in scope
// visible, without opening a scope for root's own WITH clause.
func (c *tableCollector) traverse(root ast.Node, scope *cteScope) {
	ast.Rewrite(root, func(cursor *ast.Cursor) bool {
		switch n := cursor.Node().(type) {
		case *ast.RangeVar:
			if n == nil || n.RelPersistence == ast.RELPERSISTENCE_TEMP {
				// A relation created with the TEMP keyword is not in the
				// catalog, and is no table yet.
				return true
			}
			if _, into := cursor.Parent().(*ast.IntoClause); !into && n.SchemaName == "" && scope.has(n.RelName) {
				return true
			}
			c.add(n)
		case *ast.InsertStmt:
			if n != nil {
				c.add(n.Relation)
			}
		case *ast.UpdateStmt:
			if n != nil {
				c.add(n.Relation)
			}
		case *ast.DeleteStmt:
			if n != nil {
				c.add(n.Relation)
			}
		case *ast.MergeStmt:
			if n != nil {
				c.add(n.Relation)
			}
		case *ast.DropStmt:
			if n != nil && n.Objects != nil && relationDropTypes[n.RemoveType] {
				for _, object := range n.Objects.Items {
					c.addQualifiedName(object)
				}
			}
		case *ast.ExecuteStmt:
			// Each prepared statement is walked once. A statement prepared
			// through the protocol can EXECUTE itself, or another that
			// EXECUTEs it; walking it again would never end.
			if n == nil || c.prepared == nil {
				return true
			}
			if _, done := c.expanded[n.Name]; done {
				return true
			}
			c.expanded[n.Name] = struct{}{}
			if body := c.prepared(n.Name); body != nil {
				c.walk(body, nil)
			}
		}

		with := withClauseOf(cursor.Node())
		if with == nil || with.Ctes == nil || cursor.Node() == root {
			return true
		}
		// A statement with its own WITH opens a scope. Walk it apart from this
		// traversal, with that scope, and skip it here.
		c.walkWith(cursor.Node(), with, scope)
		return false
	}, nil)
}

// walkWith collects the tables under node, a statement with the WITH clause
// with. Each CTE body is walked with the CTEs visible to it, and then the
// statement with all of them. That last walk passes over the CTE bodies again,
// with every name of the WITH hidden, so it finds no table the first did not.
func (c *tableCollector) walkWith(node ast.Node, with *ast.WithClause, outer *cteScope) {
	scope := &cteScope{names: make(map[string]struct{}, len(with.Ctes.Items)), parent: outer}
	if with.Recursive {
		for _, item := range with.Ctes.Items {
			if cte, ok := item.(*ast.CommonTableExpr); ok && cte != nil {
				scope.names[cte.Ctename] = struct{}{}
			}
		}
	}
	for _, item := range with.Ctes.Items {
		cte, ok := item.(*ast.CommonTableExpr)
		if !ok || cte == nil {
			continue
		}
		c.walk(cte.Ctequery, scope)
		scope.names[cte.Ctename] = struct{}{}
	}
	c.traverse(node, scope)
}

// addQualifiedName adds the relation a DROP names: a list of one to three
// name parts, the last two being schema and relation.
func (c *tableCollector) addQualifiedName(object ast.Node) {
	list, ok := object.(*ast.NodeList)
	if !ok || list == nil || list.Len() == 0 {
		return
	}
	parts := make([]string, 0, list.Len())
	for _, item := range list.Items {
		s, ok := item.(*ast.String)
		if !ok || s == nil {
			return
		}
		parts = append(parts, s.SVal)
	}
	schema := ""
	if len(parts) >= 2 {
		schema = parts[len(parts)-2]
	}
	c.add(ast.NewRangeVar(parts[len(parts)-1], schema, ""))
}
