// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package migration

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
)

// A foreign tablegroup's members are the external database's tables its
// selectors name: ALTER FOREIGN TABLEGROUP ... ADD TABLES IN SCHEMA stores a
// selector per schema and registers what they resolve to. ResolveSourceTables
// is that resolution, and DiffSourceTables compares it with the members later:
// the ordinary and partitioned tables the connection's role owns, in the
// selected schemas, without partitions. A partition is not a table of its own
// to a foreign tablegroup; its rows belong to its parent. The resolution
// reports the partitions it left out, so that a caller can refuse a set whose
// partitions' parents are not in it. A table that belongs to an extension is
// the extension's, not the application's: the resolution leaves it out and
// reports it. An unlogged table is reported too, since logical replication
// cannot carry its rows.

// TableSelectorKind is the kind of a TableSelector, as stored in
// multigres.foreign_tablegroup_selector.kind.
type TableSelectorKind string

const (
	// SelectorAllTables selects every table; it has no schema or table.
	SelectorAllTables TableSelectorKind = "all_tables"
	// SelectorSchema selects the tables in one schema.
	SelectorSchema TableSelectorKind = "schema"
	// SelectorTable selects one table.
	SelectorTable TableSelectorKind = "table"
)

// TableSelector is one of the forms that name a foreign tablegroup's tables.
// It is the intent ADD stored; the members are what it resolved to. Only
// SelectorSchema is resolved today.
type TableSelector struct {
	Kind   TableSelectorKind
	Schema string
	Table  string
}

// SchemaSelectors returns a SelectorSchema per schema, in order.
func SchemaSelectors(schemas []string) []TableSelector {
	out := make([]TableSelector, len(schemas))
	for i, s := range schemas {
		out[i] = TableSelector{Kind: SelectorSchema, Schema: s}
	}
	return out
}

// Validate checks that the selector's fields fit its kind. The catalog does
// not constrain the kind, so a row read back is validated here.
func (s TableSelector) Validate() error {
	switch s.Kind {
	case SelectorAllTables:
		if s.Schema != "" || s.Table != "" {
			return fmt.Errorf("an %s selector names no schema or table", s.Kind)
		}
	case SelectorSchema:
		if s.Schema == "" || s.Table != "" {
			return fmt.Errorf("a %s selector names a schema and no table", s.Kind)
		}
	case SelectorTable:
		if s.Schema == "" || s.Table == "" {
			return fmt.Errorf("a %s selector names a schema and a table", s.Kind)
		}
	default:
		return fmt.Errorf("unknown table selector kind %q", s.Kind)
	}
	return nil
}

// ReservedSchemaDetail says why a foreign tablegroup cannot have the tables of
// schema, or is empty when it can. PostgreSQL reserves the pg_ prefix for its
// own schemas, the temporary ones among them (pg_temp_N, pg_toast_temp_N),
// and information_schema is its catalog's too. A role that may use a catalog
// table's owner, such as a superuser, would otherwise resolve catalog tables
// as its own, and another session's temporary tables. ALTER PUBLICATION ...
// ADD TABLES IN SCHEMA refuses the pg_ schemas with these details, and
// publishes none of information_schema's tables. The multigres schema holds
// the catalog on the Multigres side, and routing never sends its tables
// elsewhere. Names are compared exactly, as PostgreSQL compares them.
func ReservedSchemaDetail(schema string) string {
	switch {
	case schema == constants.MultigresSchema:
		return "The multigres schema holds the Multigres catalog."
	case strings.HasPrefix(schema, "pg_temp_"), strings.HasPrefix(schema, "pg_toast_temp_"):
		return "Temporary schemas cannot be replicated."
	case schema == "information_schema", strings.HasPrefix(schema, "pg_"):
		return "This operation is not supported for system schemas."
	default:
		return ""
	}
}

// selectorSchemas returns the schemas of selectors, which must all be
// SelectorSchema, without repeats and in order. A reserved schema
// (ReservedSchemaDetail) is refused.
func selectorSchemas(selectors []TableSelector) ([]string, error) {
	if len(selectors) == 0 {
		return nil, errors.New("no table selectors")
	}
	schemas := make([]string, 0, len(selectors))
	for _, s := range selectors {
		if err := s.Validate(); err != nil {
			return nil, err
		}
		if s.Kind != SelectorSchema {
			return nil, mterrors.NewFeatureNotSupported(fmt.Sprintf(
				"a foreign tablegroup's tables can only be selected by schema, not by a %s selector", s.Kind))
		}
		if detail := ReservedSchemaDetail(s.Schema); detail != "" {
			return nil, fmt.Errorf("schema %q cannot hold a foreign tablegroup's tables: %s", s.Schema, detail)
		}
		if !slices.Contains(schemas, s.Schema) {
			schemas = append(schemas, s.Schema)
		}
	}
	return schemas, nil
}

// SourceTable is one table of an external database.
type SourceTable struct {
	Schema      string
	Name        string
	Partitioned bool
}

// QualifiedName is the table's canonical "schema.table" name.
func (t SourceTable) QualifiedName() string { return t.Schema + "." + t.Name }

// SourceTables is what ResolveSourceTables found.
type SourceTables struct {
	// Schemas are the schemas the selectors name, in order and without
	// repeats.
	Schemas []string
	// MissingSchemas are the Schemas the external database does not have,
	// sorted.
	MissingSchemas []string
	// Tables are the tables the connection's role owns in Schemas, sorted
	// by qualified name.
	Tables []SourceTable
	// Partitions are the partitions the role owns in Schemas, which Tables
	// leaves out, sorted by qualified name.
	Partitions []SourcePartition
	// NotOwned are the qualified names of the tables in Schemas the role
	// does not own, which the resolution leaves out, sorted. Partitions and
	// extension members are not listed.
	NotOwned []string
	// ExtensionOwned are the qualified names of the tables the role owns in
	// Schemas that are members of an extension, which the resolution leaves
	// out, sorted.
	ExtensionOwned []string
	// Unlogged are the qualified names of the unlogged tables and partitions
	// the role owns in Schemas, extension members aside, sorted. They are
	// also in Tables or Partitions.
	Unlogged []string
}

// EmptySchemas returns the Schemas that exist on the external database but
// in which the resolution found no table, in Schemas order.
func (r *SourceTables) EmptySchemas() []string {
	found := make(map[string]bool, len(r.Tables))
	for _, t := range r.Tables {
		found[t.Schema] = true
	}
	var empty []string
	for _, s := range r.Schemas {
		if !found[s] && !slices.Contains(r.MissingSchemas, s) {
			empty = append(empty, s)
		}
	}
	return empty
}

// SourcePartition is a partition the resolution left out.
type SourcePartition struct {
	// Name is the partition's qualified name.
	Name string
	// Parent is the qualified name of the partitioned table it is a
	// partition of, which may be in another schema, or itself a partition.
	Parent string
}

// sourceTablesSQL returns the ordinary and partitioned tables the current
// role owns in the schemas $1, and for a partition the qualified name of its
// parent (NULL otherwise), whether it is unlogged, and whether it is a member
// of an extension. Partitions and extension members are rows so that the
// caller can report them; ResolveSourceTables keeps them out of the tables.
const sourceTablesSQL = `
SELECT n.nspname::text,
       c.relname::text,
       c.relkind = 'p',
       (SELECT pn.nspname::text || '.' || p.relname::text
          FROM pg_inherits i
          JOIN pg_class p ON p.oid = i.inhparent
          JOIN pg_namespace pn ON pn.oid = p.relnamespace
         WHERE c.relispartition AND i.inhrelid = c.oid),
       c.relpersistence = 'u',
       ` + extensionMemberSQL + `
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind IN ('r','p')
   AND pg_has_role(current_user, c.relowner, 'USAGE')
   AND n.nspname = ANY ($1::text[])`

// extensionMemberSQL is true for a pg_class row c that is a member of an
// extension: CREATE EXTENSION made it, and DROP EXTENSION drops it.
const extensionMemberSQL = `EXISTS (SELECT 1 FROM pg_depend d
               WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid
                 AND d.refclassid = 'pg_extension'::regclass AND d.deptype = 'e')`

// existingSchemasSQL returns which of the schemas $1 exist.
const existingSchemasSQL = `SELECT nspname::text FROM pg_namespace WHERE nspname = ANY ($1::text[])`

// notOwnedTablesSQL returns the ordinary and partitioned tables, not
// partitions or extension members, in the given schemas ($1) that the
// current role does not own: the complement, within those schemas, of the
// tables sourceTablesSQL keeps.
const notOwnedTablesSQL = `
SELECT n.nspname::text || '.' || c.relname::text
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind IN ('r','p')
   AND NOT c.relispartition
   AND NOT ` + extensionMemberSQL + `
   AND NOT pg_has_role(current_user, c.relowner, 'USAGE')
   AND n.nspname = ANY ($1::text[])
 ORDER BY 1`

// ResolveSourceTables dials the external database conn names and resolves the
// tables selectors name: every ordinary and partitioned table, other than a
// partition or extension member, that the connection's role owns in the
// selected schemas. The partitions it leaves out are in Partitions, the
// extension members in ExtensionOwned, the unlogged tables in Unlogged, and
// the selected schemas the database does not have in MissingSchemas. Only
// SelectorSchema selectors are supported; any other kind is refused with
// feature_not_supported, and a reserved schema (ReservedSchemaDetail) is
// refused before dialing. The connection is closed before it returns.
func ResolveSourceTables(ctx context.Context, conn *backingconn.Conn, selectors []TableSelector) (*SourceTables, error) {
	schemas, err := selectorSchemas(selectors)
	if err != nil {
		return nil, err
	}
	s, err := newSource(ctx, conn)
	if err != nil {
		return nil, err
	}
	defer s.close()
	// The queries below name catalog tables, functions, types and operators
	// without a schema. pg_catalog is searched first only when the search_path
	// does not name it, and the external database's settings for the role or
	// the database can name it after a schema of the role's, whose objects
	// would then answer for the catalog's. An empty search_path leaves
	// pg_catalog the only schema searched. The connection is this call's
	// alone, and nothing on it resolves a name through the search_path.
	if _, err := s.conn.Exec(ctx, emptySearchPathSQL); err != nil {
		return nil, fmt.Errorf("clear the search_path: %w", err)
	}
	return s.resolveTables(schemas)
}

// emptySearchPathSQL empties the session's search_path.
const emptySearchPathSQL = `SELECT pg_catalog.set_config('search_path', '', false)`

// TableDiff is what DiffSourceTables found.
type TableDiff struct {
	// Missing are the tables the source has that are not members; Extra are
	// the members the source no longer has (or that the role no longer owns).
	// Both are sorted.
	Missing, Extra []string
	// NotOwned and Unlogged are as in SourceTables.
	NotOwned, Unlogged []string
}

// DiffSourceTables resolves the tables selectors name as ResolveSourceTables
// does, and compares them with members, a foreign tablegroup's qualified
// table names. A selected schema the source no longer has contributes no
// table, so its members are extra. It only reads.
func DiffSourceTables(ctx context.Context, conn *backingconn.Conn, selectors []TableSelector, members []string) (*TableDiff, error) {
	resolved, err := ResolveSourceTables(ctx, conn, selectors)
	if err != nil {
		return nil, err
	}
	missing, extra := diffTables(resolved.Tables, members)
	return &TableDiff{Missing: missing, Extra: extra, NotOwned: resolved.NotOwned, Unlogged: resolved.Unlogged}, nil
}

// diffTables compares the tables a resolution found with members: missing are
// the tables that are not members, extra the members that were not found.
// Both are sorted and unique.
func diffTables(found []SourceTable, members []string) (missing, extra []string) {
	current := make(map[string]bool, len(found))
	for _, t := range found {
		current[t.QualifiedName()] = true
	}
	memberSet := make(map[string]bool, len(members))
	for _, m := range members {
		memberSet[m] = true
		if !current[m] {
			extra = append(extra, m)
		}
	}
	for name := range current {
		if !memberSet[name] {
			missing = append(missing, name)
		}
	}
	slices.Sort(missing)
	slices.Sort(extra)
	return missing, slices.Compact(extra)
}

// resolveTables is ResolveSourceTables on an open source, for schemas.
func (s *source) resolveTables(schemas []string) (*SourceTables, error) {
	out := &SourceTables{Schemas: schemas}
	existing, err := s.queryStrings(existingSchemasSQL, schemas)
	if err != nil {
		return nil, fmt.Errorf("read the selected schemas: %w", err)
	}
	for _, schema := range schemas {
		if !slices.Contains(existing, schema) {
			out.MissingSchemas = append(out.MissingSchemas, schema)
		}
	}
	slices.Sort(out.MissingSchemas)
	if err := s.readSourceTables(out); err != nil {
		return nil, err
	}
	slices.SortFunc(out.Tables, func(a, b SourceTable) int {
		return cmp.Or(cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Name, b.Name))
	})
	slices.SortFunc(out.Partitions, func(a, b SourcePartition) int { return cmp.Compare(a.Name, b.Name) })
	slices.Sort(out.ExtensionOwned)
	slices.Sort(out.Unlogged)
	if out.NotOwned, err = s.queryStrings(notOwnedTablesSQL, schemas); err != nil {
		return nil, fmt.Errorf("read tables the role does not own: %w", err)
	}
	return out, nil
}

// readSourceTables runs sourceTablesSQL over out.Schemas and fills
// out.Tables, out.Partitions, out.ExtensionOwned and out.Unlogged, unsorted.
// A table whose name this package cannot carry
// (checkQualifiedNamePartsSupported) is refused; a partition's or an
// extension member's name is only reported, so it is not checked.
func (s *source) readSourceTables(out *SourceTables) error {
	rows, err := s.conn.Query(s.ctx, sourceTablesSQL, out.Schemas)
	if err != nil {
		return fmt.Errorf("read the role's tables: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var schema, table string
		var partitioned, unlogged, extensionMember bool
		var parent *string
		if err := rows.Scan(&schema, &table, &partitioned, &parent, &unlogged, &extensionMember); err != nil {
			return fmt.Errorf("scan the role's tables: %w", err)
		}
		if extensionMember {
			out.ExtensionOwned = append(out.ExtensionOwned, schema+"."+table)
			continue
		}
		if unlogged {
			out.Unlogged = append(out.Unlogged, schema+"."+table)
		}
		if parent != nil {
			out.Partitions = append(out.Partitions, SourcePartition{Name: schema + "." + table, Parent: *parent})
			continue
		}
		if err := checkQualifiedNamePartsSupported(schema, table); err != nil {
			return err
		}
		out.Tables = append(out.Tables, SourceTable{Schema: schema, Name: table, Partitioned: partitioned})
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the role's tables: %w", err)
	}
	return nil
}

// queryStrings runs a query returning one text column and collects it.
func (s *source) queryStrings(sql string, args ...any) ([]string, error) {
	rows, err := s.conn.Query(s.ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
