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

package ast

import "strings"

// Multigres tablegroup DDL: CREATE TABLEGROUP, ALTER TABLEGROUP and DROP
// TABLEGROUP (the last is a DropStmt with OBJECT_TABLEGROUP), and CREATE,
// ALTER and DROP FOREIGN TABLEGROUP (a DropStmt with
// OBJECT_FOREIGN_TABLEGROUP). See
// docs/sharding/ddl.md for the syntax. These statements are parsed and
// deparsed here; the gateway executes the CREATE and DROP statements and ALTER
// FOREIGN TABLEGROUP itself and never forwards any of them to postgres
// (IsTableGroupDDL below).

// CreateTableGroupStmt is CREATE TABLEGROUP [IF NOT EXISTS] name
// [SHARDS ('range', ...)]. Shards is nil when the clause is omitted: a
// single 0-inf shard.
type CreateTableGroupStmt struct {
	BaseNode
	Name        string
	Shards      *NodeList // *String items, 'lower-upper' ranges
	IfNotExists bool
}

func NewCreateTableGroupStmt(name string, shards *NodeList, ifNotExists bool) *CreateTableGroupStmt {
	return &CreateTableGroupStmt{BaseNode: BaseNode{Tag: T_CreateTableGroupStmt}, Name: name, Shards: shards, IfNotExists: ifNotExists}
}

func (c *CreateTableGroupStmt) StatementType() string { return "CREATE TABLEGROUP" }

func (c *CreateTableGroupStmt) SqlString() string {
	s := "CREATE TABLEGROUP "
	if c.IfNotExists {
		s += "IF NOT EXISTS "
	}
	s += QuoteIdentifier(c.Name)
	if c.Shards != nil && c.Shards.Len() > 0 {
		s += " SHARDS " + shardRangeListSql(c.Shards)
	}
	return s
}

// CreateForeignTableGroupStmt is CREATE FOREIGN TABLEGROUP [IF NOT EXISTS]
// name CONNECTION connection: a tablegroup served by the external database a
// connection names, rather than by postgres instances of its own. It has no
// shards clause; its one shard is 0-inf.
type CreateForeignTableGroupStmt struct {
	BaseNode
	Name        string
	Connection  string
	IfNotExists bool
}

func NewCreateForeignTableGroupStmt(name, connection string, ifNotExists bool) *CreateForeignTableGroupStmt {
	return &CreateForeignTableGroupStmt{BaseNode: BaseNode{Tag: T_CreateForeignTableGroupStmt}, Name: name, Connection: connection, IfNotExists: ifNotExists}
}

func (c *CreateForeignTableGroupStmt) StatementType() string { return "CREATE FOREIGN TABLEGROUP" }

func (c *CreateForeignTableGroupStmt) SqlString() string {
	s := "CREATE FOREIGN TABLEGROUP "
	if c.IfNotExists {
		s += "IF NOT EXISTS "
	}
	return s + QuoteIdentifier(c.Name) + " CONNECTION " + QuoteIdentifier(c.Connection)
}

// AlterForeignTableGroupAction selects the ALTER FOREIGN TABLEGROUP form.
type AlterForeignTableGroupAction int

const (
	AlterForeignTableGroupAddTables AlterForeignTableGroupAction = iota
	AlterForeignTableGroupDropTables
)

// AlterForeignTableGroupStmt is ALTER FOREIGN TABLEGROUP name {ADD | DROP}
// {ALL TABLES | object [, ...]}: it changes which of the external database's
// tables are members of the foreign tablegroup. The object list takes CREATE
// PUBLICATION's forms (TABLE name, TABLES IN SCHEMA name). Which forms a
// foreign tablegroup accepts is the gateway's to decide.
type AlterForeignTableGroupStmt struct {
	BaseNode
	Name      string
	Action    AlterForeignTableGroupAction
	AllTables bool
	Objects   *NodeList // *PublicationObjSpec list; nil when AllTables
}

func NewAlterForeignTableGroupTables(name string, action AlterForeignTableGroupAction, allTables bool, objects *NodeList) *AlterForeignTableGroupStmt {
	// Resolve the CONTINUATION entries the grammar emits for the bare-name
	// forms in the list, as CREATE PUBLICATION does.
	if objects != nil {
		preprocessPubObjList(objects)
	}
	return &AlterForeignTableGroupStmt{
		BaseNode: BaseNode{Tag: T_AlterForeignTableGroupStmt},
		Name:     name, Action: action, AllTables: allTables, Objects: objects,
	}
}

func (a *AlterForeignTableGroupStmt) StatementType() string { return "ALTER FOREIGN TABLEGROUP" }

func (a *AlterForeignTableGroupStmt) SqlString() string {
	s := "ALTER FOREIGN TABLEGROUP " + QuoteIdentifier(a.Name)
	if a.Action == AlterForeignTableGroupDropTables {
		s += " DROP "
	} else {
		s += " ADD "
	}
	list := ""
	if !a.AllTables && a.Objects != nil {
		list = formatPubObjList(a.Objects)
	}
	if list == "" {
		// Built directly with no list: fall back to the form that re-parses.
		list = "ALL TABLES"
	}
	return s + list
}

// AlterTableGroupAction selects the ALTER TABLEGROUP form.
type AlterTableGroupAction int

const (
	AlterTableGroupRename AlterTableGroupAction = iota
	AlterTableGroupReshard
)

// AlterTableGroupStmt is ALTER TABLEGROUP name {RENAME TO new_name |
// RESHARD (sources) INTO (targets)}.
type AlterTableGroupStmt struct {
	BaseNode
	Name    string
	Action  AlterTableGroupAction
	NewName string    // RENAME TO
	Sources *NodeList // RESHARD: *String ranges being replaced
	Targets *NodeList // RESHARD: *String ranges replacing them
}

func NewAlterTableGroupRename(name, newName string) *AlterTableGroupStmt {
	return &AlterTableGroupStmt{BaseNode: BaseNode{Tag: T_AlterTableGroupStmt}, Name: name, Action: AlterTableGroupRename, NewName: newName}
}

func NewAlterTableGroupReshard(name string, sources, targets *NodeList) *AlterTableGroupStmt {
	return &AlterTableGroupStmt{BaseNode: BaseNode{Tag: T_AlterTableGroupStmt}, Name: name, Action: AlterTableGroupReshard, Sources: sources, Targets: targets}
}

func (a *AlterTableGroupStmt) StatementType() string { return "ALTER TABLEGROUP" }

func (a *AlterTableGroupStmt) SqlString() string {
	s := "ALTER TABLEGROUP " + QuoteIdentifier(a.Name)
	switch a.Action {
	case AlterTableGroupRename:
		return s + " RENAME TO " + QuoteIdentifier(a.NewName)
	case AlterTableGroupReshard:
		return s + " RESHARD " + shardRangeListSql(a.Sources) + " INTO " + shardRangeListSql(a.Targets)
	}
	return s
}

func shardRangeListSql(l *NodeList) string {
	var parts []string
	if l != nil {
		for _, item := range l.Items {
			if str, ok := item.(*String); ok {
				parts = append(parts, QuoteStringLiteral(str.SVal))
			}
		}
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// Multigres sharded tables: CREATE TABLE names the tablegroup the table lives
// in with a trailing TABLEGROUP clause (CreateStmt.TableGroup) and its primary
// shard key with a PRIMARY SHARD KEY element (PrimaryShardKey below). Neither
// is PostgreSQL syntax: the gateway removes both before it sends the statement
// to a shard (CreateStmt.WithoutSharding).

// IsShardedCreateTable reports whether stmt is a CREATE TABLE with a PRIMARY
// SHARD KEY or a TABLEGROUP clause. Like tablegroup DDL it is not PostgreSQL
// syntax, so the gateway never forwards its text to postgres.
func IsShardedCreateTable(stmt Stmt) bool {
	create, ok := stmt.(*CreateStmt)
	return ok && create.HasShardingClause()
}

// PrimaryShardKey is PRIMARY SHARD KEY [name] (column, ...) [USING index], an
// element of a CREATE TABLE column list. Name is empty when the key is not
// named, and Index is empty when USING is omitted.
type PrimaryShardKey struct {
	BaseNode
	Name    string
	Columns *NodeList // *String column names
	Index   string
}

func NewPrimaryShardKey(name string, columns *NodeList, index string) *PrimaryShardKey {
	return &PrimaryShardKey{BaseNode: BaseNode{Tag: T_PrimaryShardKey}, Name: name, Columns: columns, Index: index}
}

// ColumnNames returns the key's columns in the order they were written.
func (k *PrimaryShardKey) ColumnNames() []string {
	if k.Columns == nil {
		return nil
	}
	names := make([]string, 0, k.Columns.Len())
	for _, item := range k.Columns.Items {
		if str, ok := item.(*String); ok {
			names = append(names, str.SVal)
		}
	}
	return names
}

func (k *PrimaryShardKey) SqlString() string {
	s := "PRIMARY SHARD KEY "
	if k.Name != "" {
		s += QuoteIdentifier(k.Name) + " "
	}
	columns := k.ColumnNames()
	for i, column := range columns {
		columns[i] = QuoteIdentifier(column)
	}
	s += "(" + strings.Join(columns, ", ") + ")"
	if k.Index != "" {
		s += " USING " + QuoteIdentifier(k.Index)
	}
	return s
}

// PrimaryShardKeys returns the PRIMARY SHARD KEY elements among elts, the
// element list of a CREATE TABLE or CREATE FOREIGN TABLE.
func PrimaryShardKeys(elts *NodeList) []*PrimaryShardKey {
	if elts == nil {
		return nil
	}
	var keys []*PrimaryShardKey
	for _, item := range elts.Items {
		if key, ok := item.(*PrimaryShardKey); ok {
			keys = append(keys, key)
		}
	}
	return keys
}

// HasShardingClause reports whether the statement carries a TABLEGROUP clause
// or a PRIMARY SHARD KEY element.
func (c *CreateStmt) HasShardingClause() bool {
	return c.TableGroup != "" || len(PrimaryShardKeys(c.TableElts)) > 0
}

// WithoutSharding returns a copy of the statement with the TABLEGROUP clause
// and every PRIMARY SHARD KEY element removed: the statement PostgreSQL
// understands. The receiver is not changed.
func (c *CreateStmt) WithoutSharding() *CreateStmt {
	plain := CloneRefOfCreateStmt(c)
	plain.TableGroup = ""
	if plain.TableElts != nil {
		kept := make([]Node, 0, len(plain.TableElts.Items))
		for _, item := range plain.TableElts.Items {
			if _, ok := item.(*PrimaryShardKey); !ok {
				kept = append(kept, item)
			}
		}
		plain.TableElts.Items = kept
	}
	return plain
}

// IsTableGroupDDL reports whether stmt is a CREATE, ALTER or DROP TABLEGROUP,
// or a CREATE, ALTER or DROP FOREIGN TABLEGROUP.
// None of them is PostgreSQL syntax, so the gateway handles every one itself
// rather than forwarding it to postgres, where it would fail with a syntax
// error.
func IsTableGroupDDL(stmt Stmt) bool {
	switch s := stmt.(type) {
	case *CreateTableGroupStmt, *CreateForeignTableGroupStmt, *AlterTableGroupStmt, *AlterForeignTableGroupStmt:
		return true
	case *DropStmt:
		return s.RemoveType == OBJECT_TABLEGROUP || s.RemoveType == OBJECT_FOREIGN_TABLEGROUP
	}
	return false
}
