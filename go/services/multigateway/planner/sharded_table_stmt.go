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

package planner

import (
	"fmt"
	"slices"
	"strings"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/shardindex"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// Sharded tables. CREATE TABLE names a table's tablegroup with a TABLEGROUP
// clause and its primary shard key with a PRIMARY SHARD KEY element; see
// docs/sharding/ddl.md. The planner decides what such a statement is:
//
//   - a key and a tablegroup other than "default": a sharded table, created
//     by engine.CreateShardedTable on every shard of the tablegroup;
//   - TABLEGROUP "default" alone: a regular table, planned as if the clause
//     were not there;
//   - anything else: refused. A table without a shard key lives in the
//     default tablegroup only, and a table there has no shard key.
//
// A sharded table lives on its tablegroup's shards and not on the catalog
// shard, where every other statement runs. So the planner also keeps other
// DDL from treating its name as free or as some other table's: see
// guardShardedTables.

// defaultShardIndex is the shard index of a PRIMARY SHARD KEY without USING.
const defaultShardIndex = shardindex.HashType

// errShardedTablesDisabled rejects the sharding clauses of CREATE TABLE on a
// gateway where sharded table DDL is not enabled.
func errShardedTablesDisabled() error {
	return mterrors.NewFeatureNotSupported("sharded tables are not enabled on this cluster")
}

// SetShardedTableCatalog enables sharded table DDL, recorded through catalog.
// Must be called before connections are accepted.
func (p *Planner) SetShardedTableCatalog(catalog engine.ShardedTableCatalog) {
	p.shardedTables = catalog
}

// planCreateTableSharding reads the sharding clauses of a CREATE TABLE that
// has any. It returns the plan of a sharded table, or, for a table that names
// the default tablegroup and no key, the statement without the clause, to be
// planned as the regular table it is.
func (p *Planner) planCreateTableSharding(sql string, stmt *ast.CreateStmt) (*engine.Plan, *ast.CreateStmt, error) {
	if p.shardedTables == nil {
		return nil, nil, errShardedTablesDisabled()
	}
	if stmt.Relation == nil {
		return nil, nil, mterrors.NewFeatureNotSupported("CREATE TABLE with a sharding clause must name its table")
	}
	table := stmt.Relation.RelName
	keys := ast.PrimaryShardKeys(stmt.TableElts)
	if len(keys) > 1 {
		return nil, nil, mterrors.NewPgError("ERROR", mterrors.PgSSInvalidTableDefinition,
			fmt.Sprintf("multiple primary shard keys for table %q are not allowed", table), "")
	}
	inDefault := stmt.TableGroup == "" || stmt.TableGroup == constants.DefaultTableGroup
	switch {
	case len(keys) == 0 && inDefault:
		if stmt.Relation.RelPersistence == ast.RELPERSISTENCE_TEMP {
			return nil, nil, mterrors.NewFeatureNotSupported("a temporary table cannot be in a tablegroup")
		}
		return nil, stmt.WithoutSharding(), nil
	case len(keys) == 0:
		return nil, nil, mterrors.NewPgError("ERROR", mterrors.PgSSInvalidTableDefinition,
			fmt.Sprintf("table %q in tablegroup %q must have a PRIMARY SHARD KEY", table, stmt.TableGroup),
			fmt.Sprintf("A table without a shard key can only be in tablegroup %q.", constants.DefaultTableGroup))
	case stmt.TableGroup == "":
		return nil, nil, mterrors.NewPgError("ERROR", mterrors.PgSSInvalidTableDefinition,
			fmt.Sprintf("table %q has a PRIMARY SHARD KEY but no TABLEGROUP", table),
			"Name the tablegroup the table is sharded in with a TABLEGROUP clause.")
	case inDefault:
		return nil, nil, mterrors.NewPgError("ERROR", mterrors.PgSSInvalidTableDefinition,
			fmt.Sprintf("table %q in tablegroup %q cannot have a PRIMARY SHARD KEY", table, constants.DefaultTableGroup),
			"Create the table in a tablegroup made with CREATE TABLEGROUP.")
	}

	key := keys[0]
	if err := checkShardedTableDefinition(stmt, key); err != nil {
		return nil, nil, err
	}
	shardIndex := key.Index
	if shardIndex == "" {
		shardIndex = defaultShardIndex
	}
	prim := engine.NewCreateShardedTable(p.shardedTables, sql, engine.ShardedTableSpec{
		Schema:      stmt.Relation.SchemaName,
		Table:       table,
		TableGroup:  stmt.TableGroup,
		KeyName:     key.Name,
		KeyColumns:  key.ColumnNames(),
		ShardIndex:  shardIndex,
		IfNotExists: stmt.IfNotExists,
		Statement:   stmt,
	})
	plan := engine.NewPlan(sql, prim)
	plan.TablesUsed = ast.ExtractTablesUsed(stmt)
	plan.Type = planType(plan.Primitive, plan.ExecInfo)
	return plan, nil, nil
}

// checkShardedTableDefinition refuses what a sharded table cannot be yet, and
// a key that does not fit the table's columns. What only PostgreSQL can tell
// of the key's columns (their types, whether they are NOT NULL) is checked
// when the statement runs.
func checkShardedTableDefinition(stmt *ast.CreateStmt, key *ast.PrimaryShardKey) error {
	unsupported := func(what string) error {
		return mterrors.NewFeatureNotSupported(what + " is not supported for a sharded table")
	}
	switch stmt.Relation.RelPersistence {
	case ast.RELPERSISTENCE_TEMP:
		return unsupported("TEMPORARY")
	case ast.RELPERSISTENCE_UNLOGGED:
		return unsupported("UNLOGGED")
	}
	switch {
	case stmt.PartSpec != nil:
		return unsupported("PARTITION BY")
	case stmt.PartBound != nil:
		return unsupported("PARTITION OF")
	case stmt.InhRelations != nil && stmt.InhRelations.Len() > 0:
		return unsupported("INHERITS")
	case stmt.OfTypename != nil:
		return unsupported("OF type")
	}

	columns := map[string]bool{}
	if stmt.TableElts != nil {
		for _, elt := range stmt.TableElts.Items {
			switch e := elt.(type) {
			case *ast.TableLikeClause:
				// The table's columns would only be known to PostgreSQL.
				return unsupported("LIKE")
			case *ast.ColumnDef:
				if isSerialType(e.TypeName) {
					return mterrors.NewFeatureNotSupported(fmt.Sprintf(
						"column %q of a sharded table cannot be a serial column: each shard would number its rows on its own", e.Colname))
				}
				if isIdentityColumn(e) {
					return mterrors.NewFeatureNotSupported(fmt.Sprintf(
						"column %q of a sharded table cannot be an identity column: each shard would number its rows on its own", e.Colname))
				}
				columns[e.Colname] = true
			}
		}
	}

	names := key.ColumnNames()
	if len(names) == 0 {
		return mterrors.NewPgError("ERROR", mterrors.PgSSInvalidTableDefinition, "a PRIMARY SHARD KEY must name a column", "")
	}
	for i, name := range names {
		if !columns[name] {
			return mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedColumn,
				fmt.Sprintf("column %q named in the primary shard key does not exist", name), "")
		}
		if slices.Contains(names[:i], name) {
			return mterrors.NewPgError("ERROR", mterrors.PgSSDuplicateColumn,
				fmt.Sprintf("column %q appears twice in the primary shard key", name), "")
		}
	}
	return nil
}

// isSerialType reports whether t is one of the serial pseudo-types, which
// PostgreSQL turns into an integer column fed by a sequence of its own.
func isSerialType(t *ast.TypeName) bool {
	if t == nil || t.Names == nil || t.Names.Len() == 0 {
		return false
	}
	names := t.Names.Items
	if len(names) == 2 {
		if schema, ok := names[0].(*ast.String); !ok || schema.SVal != "pg_catalog" {
			return false
		}
	} else if len(names) != 1 {
		return false
	}
	name, ok := names[len(names)-1].(*ast.String)
	if !ok {
		return false
	}
	switch strings.ToLower(name.SVal) {
	case "serial", "serial4", "bigserial", "serial8", "smallserial", "serial2":
		return true
	}
	return false
}

// isIdentityColumn reports whether c is GENERATED ... AS IDENTITY.
func isIdentityColumn(c *ast.ColumnDef) bool {
	if c.Identity != 0 {
		return true
	}
	if c.Constraints == nil {
		return false
	}
	for _, item := range c.Constraints.Items {
		if constraint, ok := item.(*ast.Constraint); ok && constraint.Contype == ast.CONSTR_IDENTITY {
			return true
		}
	}
	return false
}

// rejectMisplacedSharding refuses the sharding clauses of CREATE TABLE where
// the grammar accepts them and the gateway does not run them: in CREATE
// FOREIGN TABLE, which shares the column list of CREATE TABLE, and in a
// CREATE TABLE inside CREATE SCHEMA.
func rejectMisplacedSharding(stmt ast.Stmt) error {
	switch s := stmt.(type) {
	case *ast.CreateForeignTableStmt:
		if s.Base != nil && s.Base.HasShardingClause() {
			return mterrors.NewFeatureNotSupported("a foreign table cannot have a PRIMARY SHARD KEY or a TABLEGROUP")
		}
	case *ast.CreateSchemaStmt:
		if s.SchemaElts == nil {
			return nil
		}
		for _, elt := range s.SchemaElts.Items {
			if create, ok := elt.(*ast.CreateStmt); ok && create.HasShardingClause() {
				return mterrors.NewFeatureNotSupported(
					"PRIMARY SHARD KEY and TABLEGROUP are not supported in a CREATE TABLE inside CREATE SCHEMA")
			}
		}
	}
	return nil
}

// wrapDropTable makes plan, the plan of a DROP TABLE, drop sharded tables
// too, when one of the statement's names may be one. Whether it is can depend
// on the session's search path, so the decision is made when the statement
// runs (engine.DropShardedTable); a statement that cannot name a sharded
// table keeps its plan.
func (p *Planner) wrapDropTable(sql string, stmt *ast.DropStmt, conn *server.Conn, state *handler.MultigatewayConnectionState, plan *engine.Plan) {
	if p.shardedTables == nil {
		return
	}
	tables := engine.SessionShardedTables(p.shardedTables, conn.Database(), state)
	if tables.None() {
		return
	}
	names, ok := dropTableNames(stmt)
	if !ok || !slices.ContainsFunc(names, func(t engine.TableName) bool { return mayBeSharded(tables, t) }) {
		return
	}
	plan.Primitive = engine.NewDropShardedTable(p.shardedTables, sql, names, stmt.MissingOk, stmt.Behavior == ast.DropCascade, plan.Primitive)
}

// mayBeSharded reports whether name can resolve to a sharded table: it is
// one, or it has no schema and some schema has a sharded table called that.
func mayBeSharded(tables engine.ShardedTables, name engine.TableName) bool {
	if name.Schema == "" {
		return tables.Named(name.Name)
	}
	_, sharded := tables.Lookup(name.Schema, name.Name)
	return sharded
}

// dropTableNames returns the tables a DROP TABLE names. Each is a list of one
// to three strings: the name, preceded by its schema, preceded by the
// database. It returns false for a statement it cannot read.
func dropTableNames(stmt *ast.DropStmt) ([]engine.TableName, bool) {
	if stmt.Objects == nil {
		return nil, false
	}
	names := make([]engine.TableName, 0, stmt.Objects.Len())
	for _, object := range stmt.Objects.Items {
		parts, ok := object.(*ast.NodeList)
		if !ok || parts.Len() == 0 || parts.Len() > 3 {
			return nil, false
		}
		var name engine.TableName
		for i, part := range parts.Items {
			s, ok := part.(*ast.String)
			if !ok {
				return nil, false
			}
			switch parts.Len() - i {
			case 1:
				name.Name = s.SVal
			case 2:
				name.Schema = s.SVal
			}
		}
		names = append(names, name)
	}
	return names, true
}

// guardShardedTables keeps a DDL statement that is not sharded table DDL from
// reaching a sharded table. Such a statement runs on the catalog shard, where
// the sharded table is not: left alone, it would create a second relation of
// the sharded table's name there, or change whichever table of that name
// comes later in the search path.
//
// A statement that names a sharded table with its schema is refused here.
// One that may name it without a schema keeps its plan behind an
// engine.ShardedTableGuard, which resolves the name when the statement runs.
// Queries and data changes are not covered: they fail on the catalog shard,
// where the table does not exist, until the gateway routes them.
func (p *Planner) guardShardedTables(stmt ast.Stmt, conn *server.Conn, state *handler.MultigatewayConnectionState, plan *engine.Plan) error {
	if p.shardedTables == nil {
		return nil
	}
	ddl, guarded := relationsOfDDL(stmt)
	if !guarded {
		return nil
	}
	tables := engine.SessionShardedTables(p.shardedTables, conn.Database(), state)
	if tables.None() {
		return nil
	}
	if schema, ok := schemaTakenAway(stmt); ok {
		for _, name := range schema {
			if table, found := tables.InSchema(name); found {
				return mterrors.NewFeatureNotSupported(fmt.Sprintf(
					"%s is not supported on schema %q while it has sharded tables: drop sharded table %q first",
					ddl.statement, name, engine.TableName{Schema: name, Name: table}.String()))
			}
		}
		return nil
	}

	var laterCreates, laterReferences []engine.TableName
	for _, t := range ddl.creates {
		if t.Schema == "" {
			if tables.Named(t.Name) {
				laterCreates = append(laterCreates, t)
			}
		} else if _, sharded := tables.Lookup(t.Schema, t.Name); sharded {
			if !ddl.ifNotExists {
				return engine.DuplicateShardedTableError(t.Name)
			}
			// IF NOT EXISTS skips the statement with a notice, which the
			// guard sends when the statement runs.
			laterCreates = append(laterCreates, t)
		}
	}
	for _, t := range ddl.references {
		if t.Schema == "" {
			if tables.Named(t.Name) {
				laterReferences = append(laterReferences, t)
			}
		} else if _, sharded := tables.Lookup(t.Schema, t.Name); sharded && len(laterCreates) == 0 {
			return engine.UnsupportedOnShardedTableError(ddl.statement, t)
		} else if sharded {
			// The statement may be skipped before it reaches the table: the
			// guard decides in order.
			laterReferences = append(laterReferences, t)
		}
	}
	if len(laterCreates) > 0 || len(laterReferences) > 0 {
		plan.Primitive = engine.NewShardedTableGuard(p.shardedTables, ddl.statement, laterCreates, laterReferences, ddl.ifNotExists, plan.Primitive)
	}
	return nil
}

// schemaTakenAway returns the schemas a statement drops or renames, and
// false for any other statement. A sharded table's catalog rows name its
// schema, and the schema also exists on the tablegroup's shards, which the
// statement does not reach.
func schemaTakenAway(stmt ast.Stmt) ([]string, bool) {
	switch s := stmt.(type) {
	case *ast.DropStmt:
		if s.RemoveType != ast.OBJECT_SCHEMA || s.Objects == nil {
			return nil, false
		}
		var schemas []string
		for _, object := range s.Objects.Items {
			switch o := object.(type) {
			case *ast.String:
				schemas = append(schemas, o.SVal)
			case *ast.NodeList:
				if o.Len() == 1 {
					if name, ok := o.Items[0].(*ast.String); ok {
						schemas = append(schemas, name.SVal)
					}
				}
			}
		}
		return schemas, true
	case *ast.RenameStmt:
		if s.RenameType != ast.OBJECT_SCHEMA {
			return nil, false
		}
		return []string{s.Subname}, true
	}
	return nil, false
}

// ddlRelations is what a DDL statement does to relations.
type ddlRelations struct {
	// statement names the statement in a message and, for a statement that
	// IF NOT EXISTS skips, is its command tag.
	statement string
	// creates are the relations the statement creates, and references the
	// tables it changes or depends on.
	creates    []engine.TableName
	references []engine.TableName
	// ifNotExists is the statement's IF NOT EXISTS: a relation of the name
	// skips the statement instead of failing it.
	ifNotExists bool
}

// relationsOfDDL returns the relations a DDL statement creates and the ones
// it otherwise names. It returns false for a statement guardShardedTables
// leaves alone: one that names no table, a query, or a data change.
func relationsOfDDL(stmt ast.Stmt) (ddlRelations, bool) {
	var ddl ddlRelations
	// target is the relation the statement creates. Its RangeVar is not
	// also a reference.
	var target *ast.RangeVar
	// walk is set for statements whose other RangeVars are tables the
	// statement changes or depends on. The ones that are not walked hold a
	// query, whose tables are left to PostgreSQL like those of any query.
	walk := true

	// EXPLAIN of CREATE TABLE AS checks the name as the statement would,
	// and with ANALYZE creates the table.
	explained := false
	if explain, ok := stmt.(*ast.ExplainStmt); ok {
		inner, ok := explain.Query.(*ast.CreateTableAsStmt)
		if !ok {
			return ddl, false
		}
		stmt, explained = inner, true
	}

	switch s := stmt.(type) {
	case *ast.CreateStmt:
		ddl.statement, target, ddl.ifNotExists = "CREATE TABLE", s.Relation, s.IfNotExists
	case *ast.CreateForeignTableStmt:
		ddl.statement = "CREATE FOREIGN TABLE"
		if s.Base != nil {
			target, ddl.ifNotExists = s.Base.Relation, s.Base.IfNotExists
		}
	case *ast.CreateTableAsStmt:
		ddl.statement, ddl.ifNotExists, walk = "CREATE TABLE AS", s.IfNotExists, false
		if s.ObjType == ast.OBJECT_MATVIEW {
			ddl.statement = "CREATE MATERIALIZED VIEW"
		}
		if s.Into != nil {
			target = s.Into.Rel
		}
	case *ast.ViewStmt:
		ddl.statement, target, walk = "CREATE VIEW", s.View, false
	case *ast.CreateSeqStmt:
		ddl.statement, target, ddl.ifNotExists, walk = "CREATE SEQUENCE", s.Sequence, s.IfNotExists, false
	case *ast.SelectStmt:
		// A query, unless it is SELECT INTO, which creates a table.
		into := s.LeafIntoClause()
		if into == nil {
			return ddl, false
		}
		ddl.statement, target, walk = "SELECT INTO", into.Rel, false
	case *ast.RenameStmt:
		switch {
		case s.RenameType == ast.OBJECT_SCHEMA:
			ddl.statement = "ALTER SCHEMA"
			return ddl, true
		case isRelationType(s.RenameType):
			ddl.statement = "ALTER " + s.RenameType.String()
			if s.Relation != nil {
				ddl.creates = append(ddl.creates, engine.TableName{Schema: s.Relation.SchemaName, Name: s.Newname})
			}
		default:
			// A column, constraint, trigger, rule or policy of a table.
			ddl.statement = "ALTER TABLE"
		}
	case *ast.AlterObjectSchemaStmt:
		ddl.statement = "ALTER " + s.ObjectType.String()
		if s.Relation != nil && isRelationType(s.ObjectType) {
			ddl.creates = append(ddl.creates, engine.TableName{Schema: s.NewSchema, Name: s.Relation.RelName})
		}
	case *ast.DropStmt:
		return relationsOfDrop(s)
	case *ast.AlterTableStmt:
		ddl.statement = "ALTER TABLE"
	case *ast.IndexStmt:
		ddl.statement = "CREATE INDEX"
	case *ast.TruncateStmt:
		ddl.statement = "TRUNCATE"
	case *ast.CreateTriggerStmt:
		ddl.statement = "CREATE TRIGGER"
	case *ast.RuleStmt:
		ddl.statement = "CREATE RULE"
	case *ast.LockStmt:
		ddl.statement = "LOCK TABLE"
	case *ast.VacuumStmt:
		ddl.statement = "ANALYZE"
		if s.IsVacuumcmd {
			ddl.statement = "VACUUM"
		}
	case *ast.ClusterStmt:
		ddl.statement = "CLUSTER"
	case *ast.ReindexStmt:
		ddl.statement = "REINDEX"
	case *ast.CreatePolicyStmt:
		ddl.statement = "CREATE POLICY"
	case *ast.AlterPolicyStmt:
		ddl.statement = "ALTER POLICY"
	case *ast.CreateStatsStmt:
		ddl.statement = "CREATE STATISTICS"
	case *ast.GrantStmt:
		ddl.statement = "REVOKE"
		if s.IsGrant {
			ddl.statement = "GRANT"
		}
	case *ast.AlterSeqStmt:
		ddl.statement = "ALTER SEQUENCE"
	default:
		return ddl, false
	}
	// A skipped statement answers with its command tag, which is not what
	// EXPLAIN returns: under EXPLAIN the name being taken is an error.
	if explained {
		ddl.ifNotExists = false
	}

	// A temporary relation goes in the session's temporary schema, where no
	// sharded table is. It hides a sharded table of its name from the session,
	// as it hides any other table.
	if target != nil && target.RelName != "" && target.RelPersistence != ast.RELPERSISTENCE_TEMP {
		ddl.creates = append(ddl.creates, engine.TableName{Schema: target.SchemaName, Name: target.RelName})
	}
	if walk {
		ast.Rewrite(stmt, func(cursor *ast.Cursor) bool {
			rv, ok := cursor.Node().(*ast.RangeVar)
			if !ok || rv == nil || rv == target || rv.RelName == "" {
				return true
			}
			name := engine.TableName{Schema: rv.SchemaName, Name: rv.RelName}
			if !slices.Contains(ddl.references, name) {
				ddl.references = append(ddl.references, name)
			}
			return true
		}, nil)
	}
	return ddl, true
}

// relationsOfDrop returns the tables a DROP other than DROP TABLE names.
// DROP TABLE has its own plan (wrapDropTable). A drop of another kind of
// relation, or of something that belongs to a table, cannot apply to a
// sharded table, but an unqualified name that is a sharded table's must not
// fall through to a table later in the search path.
func relationsOfDrop(s *ast.DropStmt) (ddlRelations, bool) {
	ddl := ddlRelations{statement: "DROP " + s.RemoveType.String()}
	if s.Objects == nil {
		return ddl, false
	}
	switch s.RemoveType {
	case ast.OBJECT_SCHEMA:
		return ddl, true
	case ast.OBJECT_VIEW, ast.OBJECT_MATVIEW, ast.OBJECT_SEQUENCE, ast.OBJECT_INDEX, ast.OBJECT_FOREIGN_TABLE:
		names, ok := dropTableNames(s)
		if !ok {
			return ddl, false
		}
		ddl.references = names
		return ddl, true
	case ast.OBJECT_TRIGGER, ast.OBJECT_POLICY, ast.OBJECT_RULE:
		// One object: the table's name, then the name of what is dropped.
		parts := make([]string, 0, s.Objects.Len())
		for _, item := range s.Objects.Items {
			part, ok := item.(*ast.String)
			if !ok {
				return ddl, false
			}
			parts = append(parts, part.SVal)
		}
		if len(parts) < 2 || len(parts) > 4 {
			return ddl, false
		}
		table := engine.TableName{Name: parts[len(parts)-2]}
		if len(parts) > 2 {
			table.Schema = parts[len(parts)-3]
		}
		ddl.references = []engine.TableName{table}
		return ddl, true
	}
	return ddl, false
}

// isRelationType reports whether t is a kind of relation, all of which share
// one namespace with tables.
func isRelationType(t ast.ObjectType) bool {
	switch t {
	case ast.OBJECT_TABLE, ast.OBJECT_VIEW, ast.OBJECT_MATVIEW, ast.OBJECT_SEQUENCE, ast.OBJECT_INDEX, ast.OBJECT_FOREIGN_TABLE:
		return true
	}
	return false
}
