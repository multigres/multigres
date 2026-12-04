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
	"fmt"
	"slices"

	"github.com/multigres/multigres/go/common/backingconn"
)

// A foreign tablegroup's members are the external database's tables that
// ALTER FOREIGN TABLEGROUP ... ADD ALL TABLES found. ResolveSourceTables is
// that resolution, and DiffSourceTables compares it with the members later:
// the ordinary and partitioned tables the connection's role owns, in the
// schemas of its search_path, without partitions. A partition is not a table
// of its own to a foreign tablegroup; its rows belong to its parent. The
// resolution reports the partitions it left out, so that a caller can refuse
// a set whose partitions' parents are not in it.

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
	// Schemas are the schemas swept: the role's search_path without the
	// system schemas, in search_path order.
	Schemas []string
	// Tables are the tables the connection's role owns in Schemas, sorted
	// by qualified name.
	Tables []SourceTable
	// Partitions are the partitions the role owns in Schemas, which Tables
	// leaves out, sorted by qualified name.
	Partitions []SourcePartition
	// NotOwned are the qualified names of the tables in Schemas the role
	// does not own, which the resolution leaves out, sorted. Partitions are
	// not listed.
	NotOwned []string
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
// parent (NULL otherwise). Partitions are rows so that the caller can report
// them; ResolveSourceTables keeps them out of the tables.
const sourceTablesSQL = `
SELECT n.nspname::text,
       c.relname::text,
       c.relkind = 'p',
       (SELECT pn.nspname::text || '.' || p.relname::text
          FROM pg_inherits i
          JOIN pg_class p ON p.oid = i.inhparent
          JOIN pg_namespace pn ON pn.oid = p.relnamespace
         WHERE c.relispartition AND i.inhrelid = c.oid)
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind IN ('r','p')
   AND pg_has_role(current_user, c.relowner, 'USAGE')
   AND n.nspname = ANY ($1::text[])`

// searchPathSchemasSQL returns the schemas of the session's search_path, in
// order, without the system schemas: the schemas tableMetadataSQL sweeps for
// "*". It runs on a fresh connection, so the search_path is the role's and the
// database's default (or the connection string's options).
const searchPathSchemasSQL = `
SELECT schema_name
  FROM unnest(current_schemas(true)) WITH ORDINALITY AS s(schema_name, position)
 WHERE schema_name NOT IN ('pg_catalog','information_schema')
   AND schema_name NOT LIKE 'pg\_%'
 ORDER BY position`

// notOwnedTablesSQL returns the ordinary and partitioned tables, not
// partitions, in the given schemas ($1) that the current role does not own:
// the complement, within those schemas, of the tables sourceTablesSQL keeps.
const notOwnedTablesSQL = `
SELECT n.nspname::text || '.' || c.relname::text
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind IN ('r','p')
   AND NOT c.relispartition
   AND NOT pg_has_role(current_user, c.relowner, 'USAGE')
   AND n.nspname = ANY ($1::text[])
 ORDER BY 1`

// ResolveSourceTables dials the external database conn names and resolves its
// tables: every ordinary and partitioned table, other than a partition, that
// the connection's role owns in the schemas of the role's default search_path,
// without the system schemas. The partitions it leaves out are in Partitions.
// A schema in the search_path that does not exist contributes nothing. The
// connection is closed before it returns.
func ResolveSourceTables(ctx context.Context, conn *backingconn.Conn) (*SourceTables, error) {
	s, err := newSource(ctx, conn)
	if err != nil {
		return nil, err
	}
	defer s.close()
	return s.resolveTables()
}

// DiffSourceTables resolves the external database's tables as
// ResolveSourceTables does, and compares them with members, a foreign
// tablegroup's qualified table names. missing are the
// tables the source has that are not members; extra are the members the
// source no longer has (or that the role no longer owns, or whose schema left
// the search_path). Both are sorted. It only reads.
func DiffSourceTables(ctx context.Context, conn *backingconn.Conn, members []string) (missing, extra []string, err error) {
	resolved, err := ResolveSourceTables(ctx, conn)
	if err != nil {
		return nil, nil, err
	}
	missing, extra = diffTables(resolved.Tables, members)
	return missing, extra, nil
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

// resolveTables is ResolveSourceTables on an open source.
func (s *source) resolveTables() (*SourceTables, error) {
	schemas, err := s.searchPathSchemas()
	if err != nil {
		return nil, err
	}
	out := &SourceTables{Schemas: schemas}
	if len(schemas) == 0 {
		return out, nil
	}
	if err := s.readSourceTables(out); err != nil {
		return nil, err
	}
	slices.SortFunc(out.Tables, func(a, b SourceTable) int {
		return cmp.Or(cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Name, b.Name))
	})
	slices.SortFunc(out.Partitions, func(a, b SourcePartition) int { return cmp.Compare(a.Name, b.Name) })
	if out.NotOwned, err = s.queryStrings(notOwnedTablesSQL, schemas); err != nil {
		return nil, fmt.Errorf("read tables the role does not own: %w", err)
	}
	return out, nil
}

// readSourceTables runs sourceTablesSQL over out.Schemas and fills
// out.Tables and out.Partitions, unsorted. A table whose name this package
// cannot carry (checkQualifiedNamePartsSupported) is refused; a partition's
// name is only reported, so it is not checked.
func (s *source) readSourceTables(out *SourceTables) error {
	rows, err := s.conn.Query(s.ctx, sourceTablesSQL, out.Schemas)
	if err != nil {
		return fmt.Errorf("read the role's tables: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var schema, table string
		var partitioned bool
		var parent *string
		if err := rows.Scan(&schema, &table, &partitioned, &parent); err != nil {
			return fmt.Errorf("scan the role's tables: %w", err)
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

// searchPathSchemas returns the schemas of the session's search_path, as
// searchPathSchemasSQL does. Never nil.
func (s *source) searchPathSchemas() ([]string, error) {
	schemas, err := s.queryStrings(searchPathSchemasSQL)
	if err != nil {
		return nil, fmt.Errorf("read the search_path schemas: %w", err)
	}
	if schemas == nil {
		schemas = []string{}
	}
	return schemas, nil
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
