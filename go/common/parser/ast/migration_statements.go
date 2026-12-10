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

// Migration and connection statements. These are NOT part of PostgreSQL; they
// are a Multigres-specific SQL surface that the multigateway parses and handles
// in-gateway, translating them to migrator RPCs, rather than forwarding them to
// PostgreSQL.

package ast

import (
	"fmt"
	"strings"
)

// ==============================================================================
// CONNECTIONS
// ==============================================================================

// CreateConnectionStmt represents `CREATE CONNECTION name OPTIONS (...)`.
type CreateConnectionStmt struct {
	BaseNode
	Name        string
	Options     *NodeList // DefElem list of libpq connection options; may be nil
	IfNotExists bool
}

func NewCreateConnectionStmt(name string, options *NodeList, ifNotExists bool) *CreateConnectionStmt {
	return &CreateConnectionStmt{
		BaseNode:    BaseNode{Tag: T_CreateConnectionStmt},
		Name:        name,
		Options:     options,
		IfNotExists: ifNotExists,
	}
}

func (n *CreateConnectionStmt) String() string {
	return fmt.Sprintf("CreateConnectionStmt(%s)@%d", n.Name, n.Location())
}

func (n *CreateConnectionStmt) StatementType() string { return "CREATE" }

func (n *CreateConnectionStmt) SqlString() string {
	var b strings.Builder
	b.WriteString("CREATE CONNECTION ")
	if n.IfNotExists {
		b.WriteString("IF NOT EXISTS ")
	}
	b.WriteString(QuoteIdentifier(n.Name))
	if n.Options != nil {
		b.WriteString(" OPTIONS ")
		b.WriteString(connectionOptionListSQL(n.Options))
	}
	return b.String()
}

// DropConnectionStmt represents `DROP CONNECTION [IF EXISTS] name [, ...]`.
type DropConnectionStmt struct {
	BaseNode
	Names    *NodeList // *String list
	IfExists bool
}

func NewDropConnectionStmt(names *NodeList, ifExists bool) *DropConnectionStmt {
	return &DropConnectionStmt{
		BaseNode: BaseNode{Tag: T_DropConnectionStmt},
		Names:    names,
		IfExists: ifExists,
	}
}

func (n *DropConnectionStmt) String() string {
	return fmt.Sprintf("DropConnectionStmt@%d", n.Location())
}

func (n *DropConnectionStmt) StatementType() string { return "DROP" }

func (n *DropConnectionStmt) SqlString() string {
	var b strings.Builder
	b.WriteString("DROP CONNECTION ")
	if n.IfExists {
		b.WriteString("IF EXISTS ")
	}
	b.WriteString(nameListSQL(n.Names))
	return b.String()
}

// ShowConnectionsStmt represents `SHOW CONNECTIONS` or `SHOW CONNECTION name`.
type ShowConnectionsStmt struct {
	BaseNode
	Name string // "" means all connections
}

func NewShowConnectionsStmt(name string) *ShowConnectionsStmt {
	return &ShowConnectionsStmt{
		BaseNode: BaseNode{Tag: T_ShowConnectionsStmt},
		Name:     name,
	}
}

func (n *ShowConnectionsStmt) String() string {
	return fmt.Sprintf("ShowConnectionsStmt(%s)@%d", n.Name, n.Location())
}

func (n *ShowConnectionsStmt) StatementType() string { return "SHOW" }

func (n *ShowConnectionsStmt) SqlString() string {
	if n.Name == "" {
		return "SHOW CONNECTIONS"
	}
	return "SHOW CONNECTION " + QuoteIdentifier(n.Name)
}

// IsMigrationDDL reports whether stmt is one of the gateway's migration or
// connection management statements — CREATE/ALTER/DROP MIGRATION,
// CREATE/DROP CONNECTION, or SHOW CONNECTION[S]. None of these are real
// PostgreSQL syntax; a backend asked to Parse or Describe any of them would
// answer with a syntax error, so every site that forwards raw query text to a
// backend must check this first and handle the statement locally instead.
func IsMigrationDDL(stmt Stmt) bool {
	switch stmt.(type) {
	case *CreateMigrationStmt, *AlterMigrationStmt, *DropMigrationStmt,
		*CreateConnectionStmt, *DropConnectionStmt, *ShowConnectionsStmt:
		return true
	default:
		return false
	}
}

// RedactIfCredentialBearing reports whether stmt is a CREATE CONNECTION
// statement, the only statement type whose raw SQL text carries a source
// password as a literal, and if so returns a safe-to-log substitute for that
// raw text. Every site that logs a query's raw text must redact through this
// function rather than reimplementing the check, so a password is never
// missed.
func RedactIfCredentialBearing(stmt Stmt) (redacted string, ok bool) {
	switch s := stmt.(type) {
	case *CreateConnectionStmt:
		return "CREATE CONNECTION " + s.Name + " <redacted>", true
	default:
		return "", false
	}
}

// LogSafeQuery returns a version of queryStr safe to write to logs, redacting
// it through RedactIfCredentialBearing if stmt carries a credential.
func LogSafeQuery(queryStr string, stmt Stmt) string {
	if redacted, ok := RedactIfCredentialBearing(stmt); ok {
		return redacted
	}
	return queryStr
}

// LogSafeQueryMulti is LogSafeQuery for a batch of statements that share one
// raw query string (e.g. a simple-protocol query carrying several
// semicolon-separated statements): if any statement in stmts needs redaction,
// the whole batch is redacted rather than logged verbatim.
func LogSafeQueryMulti(queryStr string, stmts []Stmt) string {
	for _, stmt := range stmts {
		if redacted, ok := RedactIfCredentialBearing(stmt); ok {
			return redacted
		}
	}
	return queryStr
}

// ==============================================================================
// MIGRATIONS
// ==============================================================================

// MigrationTables carries the parsed table-selection clause of a CREATE
// MIGRATION: FOR ALL TABLES or a FOR object list. Not an AST Node; a
// grammar-only value type.
type MigrationTables struct {
	ForAllTables bool
	Objects      *NodeList // *PublicationObjSpec list; nil when ForAllTables
}

// MigrationEndpoint is one side of a CREATE MIGRATION: FROM's tablegroup and
// shards, or INTO's. Not an AST Node; a grammar-only value type.
type MigrationEndpoint struct {
	// TableGroup is empty for INTO SHARDS (...), new shards of the source.
	TableGroup string
	// Shards is the SHARDS ('range', ...) list, *String items; nil when
	// omitted.
	Shards *NodeList
}

// CreateMigrationStmt represents
//
//	CREATE MIGRATION [IF NOT EXISTS] name
//	    FROM source [SHARDS ('range', ...)]
//	    INTO { target [SHARDS ('range', ...)] | SHARDS ('range', ...) }
//	    [FOR { ALL TABLES | obj [, ...] }] [WITH (...)]
//
// An omitted FOR is FOR ALL TABLES. It also represents the deprecated form
//
//	CREATE MIGRATION [IF NOT EXISTS] name CONNECTION conn
//	    FOR { ALL TABLES | obj [, ...] } [WITH (...)]
//
// which names a connection instead of the tablegroups: Connection is set, and
// Source, Target and their shards are empty.
type CreateMigrationStmt struct {
	BaseNode
	Name         string
	Connection   string    // the deprecated CONNECTION form's connection
	Source       string    // FROM's tablegroup
	SourceShards *NodeList // FROM's SHARDS list, *String items; nil when omitted
	Target       string    // INTO's tablegroup; empty for INTO SHARDS (...)
	TargetShards *NodeList // INTO's SHARDS list, *String items; nil when omitted
	ForAllTables bool
	Objects      *NodeList // *PublicationObjSpec list; nil when ForAllTables
	Options      *NodeList // WITH options, a DefElem list; may be nil
	IfNotExists  bool
}

func NewCreateMigrationStmt(name string, source, target *MigrationEndpoint, tables *MigrationTables, options *NodeList, ifNotExists bool) *CreateMigrationStmt {
	if source == nil {
		source = &MigrationEndpoint{}
	}
	if target == nil {
		target = &MigrationEndpoint{}
	}
	if tables == nil {
		tables = &MigrationTables{ForAllTables: true}
	}
	// Resolve the CONTINUATION entries the grammar emits for the ambiguous
	// bare-name forms in the FOR list, exactly as CREATE PUBLICATION does.
	if tables.Objects != nil {
		preprocessPubObjList(tables.Objects)
	}
	return &CreateMigrationStmt{
		BaseNode:     BaseNode{Tag: T_CreateMigrationStmt},
		Name:         name,
		Source:       source.TableGroup,
		SourceShards: source.Shards,
		Target:       target.TableGroup,
		TargetShards: target.Shards,
		ForAllTables: tables.ForAllTables,
		Objects:      tables.Objects,
		Options:      options,
		IfNotExists:  ifNotExists,
	}
}

// NewCreateMigrationConnectionStmt builds the deprecated CREATE MIGRATION ...
// CONNECTION form.
func NewCreateMigrationConnectionStmt(name, connection string, tables *MigrationTables, options *NodeList, ifNotExists bool) *CreateMigrationStmt {
	n := NewCreateMigrationStmt(name, nil, nil, tables, options, ifNotExists)
	n.Connection = connection
	return n
}

func (n *CreateMigrationStmt) String() string {
	return fmt.Sprintf("CreateMigrationStmt(%s)@%d", n.Name, n.Location())
}

func (n *CreateMigrationStmt) StatementType() string { return "CREATE" }

func (n *CreateMigrationStmt) SqlString() string {
	var b strings.Builder
	b.WriteString("CREATE MIGRATION ")
	if n.IfNotExists {
		b.WriteString("IF NOT EXISTS ")
	}
	b.WriteString(QuoteIdentifier(n.Name))
	if n.Connection != "" {
		b.WriteString(" CONNECTION ")
		b.WriteString(QuoteIdentifier(n.Connection))
	} else {
		b.WriteString(" FROM ")
		b.WriteString(migrationTableGroupSQL(n.Source))
		if n.SourceShards != nil {
			b.WriteString(" SHARDS ")
			b.WriteString(shardRangeListSql(n.SourceShards))
		}
		b.WriteString(" INTO ")
		if n.Target != "" {
			b.WriteString(migrationTableGroupSQL(n.Target))
			if n.TargetShards != nil {
				b.WriteString(" ")
			}
		}
		if n.TargetShards != nil || n.Target == "" {
			b.WriteString("SHARDS ")
			b.WriteString(shardRangeListSql(n.TargetShards))
		}
	}
	// Reuse the CREATE PUBLICATION object-list renderer since PublicationObjSpec
	// has no SqlString of its own; calling it directly panics. An empty list,
	// only possible for a statement built directly rather than parsed, renders
	// as the default, ALL TABLES.
	list := ""
	if !n.ForAllTables && n.Objects != nil {
		list = formatPubObjList(n.Objects)
	}
	if list == "" {
		list = "ALL TABLES"
	}
	b.WriteString(" FOR ")
	b.WriteString(list)
	if n.Options != nil && len(n.Options.Items) > 0 {
		b.WriteString(" WITH ")
		b.WriteString(optionListSQL(n.Options))
	}
	return b.String()
}

// migrationTableGroupSQL renders a migration's tablegroup name. The default
// tablegroup's name is a reserved keyword, which the grammar takes bare as a
// migration's tablegroup, so it is rendered bare too.
func migrationTableGroupSQL(name string) string {
	if name == "default" {
		return "default"
	}
	return QuoteIdentifier(name)
}

// MigrationDirection is the replication direction a PHASE action sets. The
// keyword's two values name the direction being set, not a literal
// MigrationPhase value: multigres.stat_migration's migration_phase column
// reports the derived steady state as IMPORTING/EXPORTING, not IMPORT/EXPORT.
type MigrationDirection int

const (
	MigrationDirectionImport MigrationDirection = iota
	MigrationDirectionExport
)

func (d MigrationDirection) String() string {
	switch d {
	case MigrationDirectionImport:
		return "IMPORT"
	case MigrationDirectionExport:
		return "EXPORT"
	default:
		return ""
	}
}

// MigrationActionSpec carries a parsed ALTER MIGRATION PHASE action's
// parameters. It lets the grammar express the IF EXISTS split once rather than
// duplicating the action grammar per branch. Not an AST Node; a grammar-only
// value type.
//
// CONNECTION/SET subcommands existed here previously, re-pointing a
// migration's source connection or changing its sequence_margin or objects in
// place, backed by the now-removed UpdateMigration RPC. They are a candidate
// for future reintroduction but are not currently implemented.
type MigrationActionSpec struct {
	Direction MigrationDirection
	When      *A_Expr   // WHEN (field OP constant); nil if omitted
	Options   *NodeList // *DefElem list; may be nil
}

// AlterMigrationStmt represents
// `ALTER MIGRATION [IF EXISTS] name PHASE {IMPORT|EXPORT} [WHEN (cond)] [WITH (...)]`.
type AlterMigrationStmt struct {
	BaseNode
	Name      string
	IfExists  bool
	Direction MigrationDirection
	When      *A_Expr   // WHEN (field OP constant); nil if omitted
	Options   *NodeList // *DefElem list; may be nil
}

func NewAlterMigrationStmt(name string, ifExists bool, action *MigrationActionSpec) *AlterMigrationStmt {
	if action == nil {
		action = &MigrationActionSpec{}
	}
	return &AlterMigrationStmt{
		BaseNode:  BaseNode{Tag: T_AlterMigrationStmt},
		Name:      name,
		IfExists:  ifExists,
		Direction: action.Direction,
		When:      action.When,
		Options:   action.Options,
	}
}

func (n *AlterMigrationStmt) String() string {
	return fmt.Sprintf("AlterMigrationStmt(%s)@%d", n.Name, n.Location())
}

func (n *AlterMigrationStmt) StatementType() string { return "ALTER" }

func (n *AlterMigrationStmt) SqlString() string {
	var b strings.Builder
	b.WriteString("ALTER MIGRATION ")
	if n.IfExists {
		b.WriteString("IF EXISTS ")
	}
	b.WriteString(QuoteIdentifier(n.Name))
	b.WriteString(" PHASE ")
	b.WriteString(n.Direction.String())
	if n.When != nil {
		b.WriteString(" WHEN (")
		b.WriteString(n.When.SqlString())
		b.WriteString(")")
	}
	if n.Options != nil && len(n.Options.Items) > 0 {
		b.WriteString(" WITH ")
		b.WriteString(optionListSQL(n.Options))
	}
	return b.String()
}

// MigrationDropBehavior carries the trailing `[FORCE | WHEN (cond)] [WITH (...)]`
// of a DROP MIGRATION, so the grammar can express the IF EXISTS split once.
// Not an AST Node; a grammar-only value type.
type MigrationDropBehavior struct {
	Force   bool
	When    *A_Expr   // WHEN (field OP constant); nil if omitted, defaults to requiring the migration already caught up
	Options *NodeList // WITH (...) options, a DefElem list; may be nil
}

// DropMigrationStmt represents
// `DROP MIGRATION [IF EXISTS] name [, ...] [FORCE | [WHEN (cond)] [WITH (...)]]`.
type DropMigrationStmt struct {
	BaseNode
	Names    *NodeList // *String list
	IfExists bool
	Force    bool
	When     *A_Expr   // WHEN (field OP constant); nil if omitted, defaults to requiring the migration already caught up
	Options  *NodeList // WITH (...) options, a DefElem list; may be nil
}

func NewDropMigrationStmt(names *NodeList, ifExists bool, behavior *MigrationDropBehavior) *DropMigrationStmt {
	if behavior == nil {
		behavior = &MigrationDropBehavior{}
	}
	return &DropMigrationStmt{
		BaseNode: BaseNode{Tag: T_DropMigrationStmt},
		Names:    names,
		IfExists: ifExists,
		Force:    behavior.Force,
		When:     behavior.When,
		Options:  behavior.Options,
	}
}

func (n *DropMigrationStmt) String() string {
	return fmt.Sprintf("DropMigrationStmt@%d", n.Location())
}

func (n *DropMigrationStmt) StatementType() string { return "DROP" }

func (n *DropMigrationStmt) SqlString() string {
	var b strings.Builder
	b.WriteString("DROP MIGRATION ")
	if n.IfExists {
		b.WriteString("IF EXISTS ")
	}
	b.WriteString(nameListSQL(n.Names))
	switch {
	case n.Force:
		b.WriteString(" FORCE")
	case n.When != nil:
		b.WriteString(" WHEN (")
		b.WriteString(n.When.SqlString())
		b.WriteString(")")
	}
	if n.Options != nil && len(n.Options.Items) > 0 {
		b.WriteString(" WITH ")
		b.WriteString(optionListSQL(n.Options))
	}
	return b.String()
}

// ==============================================================================
// helpers
// ==============================================================================

// optionListSQL renders a parenthesized option list "( a, b, ... )" from a
// NodeList, deparsing each element via its SqlString. Used for `WITH (...)`
// options, whose grammar is `migration_option [ = value ]`, matching
// DefElem.SqlString's "name = value" form.
func optionListSQL(list *NodeList) string {
	if list == nil {
		return "()"
	}
	parts := make([]string, 0, len(list.Items))
	for _, it := range list.Items {
		parts = append(parts, it.SqlString())
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// connectionOptionListSQL renders a parenthesized CONNECTION OPTIONS list.
// Unlike optionListSQL, this grammar's `connection_option 'value'` never uses
// "="; reusing DefElem.SqlString's "name = value" form here would produce SQL
// the parser rejects.
func connectionOptionListSQL(list *NodeList) string {
	if list == nil {
		return "()"
	}
	parts := make([]string, 0, len(list.Items))
	for _, it := range list.Items {
		d, ok := it.(*DefElem)
		if !ok {
			continue
		}
		parts = append(parts, connectionOptionSQL(d))
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// connectionOptionSQL renders one CONNECTION OPTIONS element: name 'value'.
// CREATE CONNECTION's create_generic_options grammar never attaches an
// ADD/SET/DROP action (that form belongs to ALTER CONNECTION, which does not
// exist in this grammar), so there is no action to render here.
func connectionOptionSQL(d *DefElem) string {
	return QuoteIdentifier(d.Defname) + " " + d.Arg.SqlString()
}

// nameListSQL renders a comma-separated list of quoted identifiers from a
// NodeList of *String nodes.
func nameListSQL(list *NodeList) string {
	if list == nil {
		return ""
	}
	parts := make([]string, 0, len(list.Items))
	for _, it := range list.Items {
		if s, ok := it.(*String); ok {
			parts = append(parts, QuoteIdentifier(s.SVal))
		} else {
			parts = append(parts, it.SqlString())
		}
	}
	return strings.Join(parts, ", ")
}
