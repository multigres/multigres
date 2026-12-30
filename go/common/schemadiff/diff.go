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

package schemadiff

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// Change is one DDL statement of a diff.
type Change struct {
	// Object is the table, view or composite type the statement changes or
	// creates, by name, or the function, by Function.Key.
	Object string
	// SQL is the statement, with names unqualified (see the package comment).
	SQL string
	// Breaking reports a statement that drops a table, a column, or a view or
	// function to does not have or defines otherwise, changes a column's
	// type, or changes whether a table is UNLOGGED: one that can lose data,
	// break a reader of the old shape, or rewrite a table.
	Breaking bool
}

// Options choose what Diff leaves alone. The zero value turns from into to
// completely.
type Options struct {
	// KeepExtra leaves the tables, views, functions and composite types only
	// from has in place: Diff drops none of them, and fails when it cannot
	// leave one alone (see Diff).
	KeepExtra bool
}

// phase is a stage of a diff. Diff emits every statement of a phase before
// any statement of the next, so that no statement runs before what it
// depends on.
type phase int

const (
	// phaseDropForeignKeys drops the foreign keys that to removes or
	// changes, the foreign keys that reference a rekeyed table (see
	// rekeyedTables), and the foreign keys between two tables Diff drops.
	phaseDropForeignKeys phase = iota
	// phaseDropViewsAndFunctions drops the views and functions Diff drops or
	// rebuilds (see diffViewsAndFunctions), dependents first. It runs before
	// any table, column or key changes, since PostgreSQL refuses to drop or
	// retype a column a view or function uses.
	phaseDropViewsAndFunctions
	// phaseDropTables drops the tables only from has. It runs before any key
	// is dropped, since a dropped table's foreign keys may pin one.
	phaseDropTables
	// phaseDropConstraints drops the other constraints, and the indexes,
	// that to removes or changes.
	phaseDropConstraints
	// phaseTypes creates the composite types to adds, dependencies first, and
	// adds the attributes to adds to the types both have (see diffTypes),
	// before any table needs them.
	phaseTypes
	// phaseCreateTables creates the tables to adds, with their columns only,
	// and grants PUBLIC's SELECT on them.
	phaseCreateTables
	// phaseColumns changes whether the tables both have are UNLOGGED, drops,
	// alters and adds their columns, and grants or revokes PUBLIC's SELECT on
	// them.
	phaseColumns
	// phaseAddConstraints adds the new and changed constraints other than
	// foreign keys, and creates the new and changed indexes.
	phaseAddConstraints
	// phaseAddForeignKeys adds the new, changed and rebuilt foreign keys,
	// once every table and key they reference exists.
	phaseAddForeignKeys
	// phaseCreateViewsAndFunctions creates the new, changed and rebuilt views
	// and functions, dependencies first, once every table they use is in its
	// final shape, and grants or revokes PUBLIC's SELECT on the views and
	// PUBLIC's EXECUTE on the functions that change only in that.
	phaseCreateViewsAndFunctions

	numPhases
)

// Diff returns the statements that turn the tables, views, functions and
// composite types of from into those of to, in an order in which they can run
// one after another: the phases above, in order. Within a phase, tables come
// in name order, and the members of a table in name order, except columns,
// which come in to's column order. The generated columns Diff adds to a table
// come after its other column changes, since a generated column may read a
// column declared after it, which ADD COLUMN refuses until that column exists.
//
// A changed constraint or index is dropped and created again. A foreign key
// depends on the unique index of the table it references, and on the types of
// that index's columns, so when Diff drops a primary key, unique or exclusion
// constraint, or an index, of a table, or changes the type of one of its
// columns, it also drops and adds again every foreign key that references that
// table. It does the same when it changes whether a table is UNLOGGED, since
// PostgreSQL refuses to make a table UNLOGGED while a permanent table
// references it.
// Column order is not compared, since PostgreSQL cannot reorder columns.
//
// A table's storage options change with ALTER TABLE ... SET and RESET, and the
// privileges PUBLIC holds on it with a REVOKE of those only from has and a
// GRANT of those only to has. A REVOKE takes away what the role that runs it
// granted, or, run by a superuser, what the table's owner granted: a
// privilege another role granted PUBLIC with its grant option stays, and
// Converge then fails its check. So does a privilege a table Diff creates
// takes from the default privileges of the schema it is created in (ALTER
// DEFAULT PRIVILEGES IN SCHEMA), which to's table, created in another
// schema, does not have: Diff assumes no one but the code that converges the
// schema changes its privileges.
//
// Diff fails on a change it cannot express as DDL that keeps the column: a
// column that becomes or stops being an identity, generated or serial column,
// changes its identity kind, or changes its generation expression, or a serial
// column that changes its type or whose sequence has another name (see
// alterColumn). It creates a serial column only as PostgreSQL's serial types
// create one, and fails on any other (see checkSerialCreatable). It fails on a
// change to a composite type other than creating it or adding attributes after
// its last one (see diffTypes), and on a composite type with an attribute of a
// table's or view's row type. With opts.KeepExtra it also fails when a table
// only from has holds a foreign key referencing a table whose keys or
// persistence change, or a view or function only from has uses something Diff
// drops or retypes, since that foreign key, view or function would have to
// change and Diff leaves it alone. Statements that PostgreSQL rejects for the
// data the table holds (a NOT NULL over NULLs, a type the old values do not
// cast to) fail when they run.
func Diff(from, to *Schema, opts Options) ([]Change, error) {
	var phases [numPhases][]Change
	add := func(p phase, object, sql string, breaking bool) {
		phases[p] = append(phases[p], Change{Object: object, SQL: sql, Breaking: breaking})
	}

	drops, creates, err := diffViewsAndFunctions(from, to, opts)
	if err != nil {
		return nil, err
	}
	phases[phaseDropViewsAndFunctions] = drops
	phases[phaseCreateViewsAndFunctions] = creates
	if phases[phaseTypes], err = diffTypes(from, to, opts); err != nil {
		return nil, err
	}

	rekeyed := rekeyedTables(from, to)
	for _, name := range slices.Sorted(maps.Keys(from.Tables)) {
		if _, ok := to.Tables[name]; ok {
			continue
		}
		have := from.Tables[name]
		if !opts.KeepExtra {
			// DROP TABLE removes the table's own foreign keys, but not one
			// that references another table Diff drops before this one.
			for _, cname := range slices.Sorted(maps.Keys(have.Constraints)) {
				c := have.Constraints[cname]
				if c.Type != ast.CONSTR_FOREIGN || c.References == name {
					continue
				}
				if _, kept := to.Tables[c.References]; c.References != "" && !kept {
					add(phaseDropForeignKeys, name, dropConstraintSQL(name, cname), false)
				}
			}
			add(phaseDropTables, name, "DROP TABLE "+quote(name), true)
			continue
		}
		for _, cname := range slices.Sorted(maps.Keys(have.Constraints)) {
			if c := have.Constraints[cname]; c.Type == ast.CONSTR_FOREIGN && rekeyed[c.References] {
				return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "foreign key %s of table %s, which the target schema does not have, references table %s, whose keys or persistence change",
					cname, name, c.References)
			}
		}
	}
	// kept reports a constraint of a table both have that Diff leaves in place.
	kept := func(have, want *Table, cname string) bool {
		old, c := have.Constraints[cname], want.Constraints[cname]
		return old != nil && c != nil && *old == *c && !(c.Type == ast.CONSTR_FOREIGN && rekeyed[c.References])
	}

	for _, name := range slices.Sorted(maps.Keys(to.Tables)) {
		want := to.Tables[name]
		have, ok := from.Tables[name]
		if !ok {
			for _, col := range want.Columns {
				if err := checkSerialCreatable(name, col); err != nil {
					return nil, err
				}
			}
			add(phaseCreateTables, name, createTableSQL(want), false)
			if len(want.PublicPrivileges) > 0 {
				add(phaseCreateTables, name, publicPrivilegesSQL(name, want.PublicPrivileges, true), false)
			}
			for _, cname := range slices.Sorted(maps.Keys(want.Constraints)) {
				addConstraint(add, want, want.Constraints[cname])
			}
			for _, iname := range slices.Sorted(maps.Keys(want.Indexes)) {
				add(phaseAddConstraints, name, want.Indexes[iname], false)
			}
			continue
		}

		for _, cname := range slices.Sorted(maps.Keys(have.Constraints)) {
			if kept(have, want, cname) {
				continue
			}
			p := phaseDropConstraints
			if have.Constraints[cname].Type == ast.CONSTR_FOREIGN {
				p = phaseDropForeignKeys
			}
			add(p, name, dropConstraintSQL(name, cname), false)
		}
		for _, iname := range slices.Sorted(maps.Keys(have.Indexes)) {
			if def, ok := want.Indexes[iname]; ok && def == have.Indexes[iname] {
				continue
			}
			add(phaseDropConstraints, name, "DROP INDEX "+quote(iname), false)
		}

		if have.Unlogged != want.Unlogged {
			// SET LOGGED and SET UNLOGGED rewrite the table.
			add(phaseColumns, name, fmt.Sprintf("ALTER TABLE %s SET %s", quote(name), persistence(want)), true)
		}
		for _, sql := range alterOptionsSQL(have, want) {
			add(phaseColumns, name, sql, false)
		}
		for _, col := range have.Columns {
			if want.column(col.Name) == nil {
				add(phaseColumns, name, fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", quote(name), quote(col.Name)), true)
			}
		}
		// addedGenerated are the generated columns to add, which wait for
		// every column they may read: PostgreSQL lets a generated column read
		// any column of its table but another generated one.
		var addedGenerated []*Column
		for _, col := range want.Columns {
			old := have.column(col.Name)
			if old == nil {
				if err := checkSerialCreatable(name, col); err != nil {
					return nil, err
				}
				if col.Generated != 0 {
					addedGenerated = append(addedGenerated, col)
					continue
				}
				add(phaseColumns, name, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s", quote(name), columnSQL(col)), false)
				continue
			}
			changes, err := alterColumn(name, old, col)
			if err != nil {
				return nil, err
			}
			phases[phaseColumns] = append(phases[phaseColumns], changes...)
		}
		for _, col := range addedGenerated {
			add(phaseColumns, name, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s", quote(name), columnSQL(col)), false)
		}
		if revoked := without(have.PublicPrivileges, want.PublicPrivileges); len(revoked) > 0 {
			add(phaseColumns, name, publicPrivilegesSQL(name, revoked, false), false)
		}
		if granted := without(want.PublicPrivileges, have.PublicPrivileges); len(granted) > 0 {
			add(phaseColumns, name, publicPrivilegesSQL(name, granted, true), false)
		}

		for _, cname := range slices.Sorted(maps.Keys(want.Constraints)) {
			if kept(have, want, cname) {
				continue
			}
			addConstraint(add, want, want.Constraints[cname])
		}
		for _, iname := range slices.Sorted(maps.Keys(want.Indexes)) {
			if def, ok := have.Indexes[iname]; ok && def == want.Indexes[iname] {
				continue
			}
			add(phaseAddConstraints, name, want.Indexes[iname], false)
		}
	}

	var changes []Change
	for _, p := range phases {
		changes = append(changes, p...)
	}
	return changes, nil
}

// rekeyedTables returns the tables both schemas have of which Diff drops a
// primary key, unique or exclusion constraint, or an index, changes the type
// of a column, or changes whether it is UNLOGGED: the changes a foreign key
// referencing the table may not survive. Postgres re-checks a foreign key when
// the type of a column it uses changes, and refuses the ALTER when the two
// ends are left incompatible, as they are between two ALTERs that each change
// one end. It refuses SET UNLOGGED on a table a permanent table references,
// and SET LOGGED on a table that references an UNLOGGED one, which a pair of
// tables changing persistence together passes through in one order or the
// other.
//
// A foreign key out of a table needs no rebuild of its own: to's foreign keys
// are valid for to's types, so when only the referencing column changes type
// the foreign key still matches the key it references, and when the
// referenced column changes too, that table is rekeyed.
func rekeyedTables(from, to *Schema) map[string]bool {
	rekeyed := map[string]bool{}
	for name, want := range to.Tables {
		have, ok := from.Tables[name]
		if !ok {
			continue
		}
		if have.Unlogged != want.Unlogged {
			rekeyed[name] = true
		}
		for cname, old := range have.Constraints {
			if old.Type == ast.CONSTR_CHECK || old.Type == ast.CONSTR_FOREIGN {
				continue
			}
			if c, ok := want.Constraints[cname]; !ok || *c != *old {
				rekeyed[name] = true
			}
		}
		for iname, def := range have.Indexes {
			if want.Indexes[iname] != def {
				rekeyed[name] = true
			}
		}
		for _, col := range have.Columns {
			if c := want.column(col.Name); c != nil && c.Type != col.Type {
				rekeyed[name] = true
			}
		}
	}
	return rekeyed
}

// addConstraint adds c in phaseAddForeignKeys if it is a foreign key, and in
// phaseAddConstraints otherwise.
func addConstraint(add func(p phase, table, sql string, breaking bool), t *Table, c *Constraint) {
	p := phaseAddConstraints
	if c.Type == ast.CONSTR_FOREIGN {
		p = phaseAddForeignKeys
	}
	add(p, t.Name, fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s %s", quote(t.Name), quote(c.Name), c.Definition), false)
}

// serialTypes maps the type of a serial column to the type that creates it.
var serialTypes = map[string]string{"smallint": "smallserial", "integer": "serial", "bigint": "bigserial"}

// checkSerialCreatable fails when col is a serial column Diff cannot create
// in table. Diff creates a serial column as smallserial, serial or bigserial,
// which makes PostgreSQL create the sequence <table>_<column>_seq, owned by
// the column, with the default options. So col must have one of those types,
// and its Default must call nextval on that sequence: a sequence of another
// name, as an explicit CREATE SEQUENCE ... OWNED BY declares, or one whose
// name PostgreSQL shortens past 63 bytes, would not be the one created.
//
// The model holds no sequences, so Diff cannot see one already named
// <table>_<column>_seq that it leaves in place, such as one made by hand or
// left OWNED BY NONE. PostgreSQL then names the new sequence
// <table>_<column>_seq1, the column's Default does not match the declared
// one, and Converge fails its check after applying the diff rather than
// commit it. A sequence owned by a table or column the diff drops is no such
// conflict: DROP TABLE and DROP COLUMN drop it before the column is created.
func checkSerialCreatable(table string, col *Column) error {
	if !col.Serial {
		return nil
	}
	if _, ok := serialTypes[col.Type]; !ok {
		return mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
			"column %s.%s is a serial column of type %s, which schemadiff can only create as smallint, integer or bigint", table, col.Name, col.Type)
	}
	if col.Default != serialDefault(table, col.Name) {
		return mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
			"column %s.%s is a serial column whose default %s is not %s, which schemadiff cannot create", table, col.Name, col.Default, serialDefault(table, col.Name))
	}
	return nil
}

// serialDefault returns the default of a serial column created as a serial
// type: a call of nextval on the sequence <table>_<column>_seq, as
// pg_get_expr prints it with the sequence visible.
func serialDefault(table, column string) string {
	return "nextval('" + quote(table+"_"+column+"_seq") + "'::regclass)"
}

// dropConstraintSQL returns the statement that drops constraint cname of
// table.
func dropConstraintSQL(table, cname string) string {
	return fmt.Sprintf("ALTER TABLE %s DROP CONSTRAINT %s", quote(table), quote(cname))
}

// alterColumn returns the statements that turn column old of table into col.
func alterColumn(table string, old, col *Column) ([]Change, error) {
	if old.Identity != col.Identity {
		return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED, "column %s.%s changes its identity, which schemadiff does not support", table, col.Name)
	}
	if old.Generated != col.Generated || (col.Generated != 0 && old.Default != col.Default) {
		return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED, "column %s.%s changes its generation, which schemadiff does not support", table, col.Name)
	}
	if old.Serial != col.Serial {
		return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED, "column %s.%s becomes or stops being a serial column, which schemadiff does not support", table, col.Name)
	}
	if col.Serial {
		// A serial column's sequence keeps the name and the type it was
		// created with: renaming the table or column does not rename it, and
		// ALTER COLUMN ... TYPE does not change its type, so a column widened
		// to bigint would still fail past the integer maximum. Both are a
		// migration's, which renames the sequence or changes it with ALTER
		// SEQUENCE ... AS.
		if old.Default != col.Default {
			return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
				"serial column %s.%s calls %s where the target schema calls %s; rename its sequence in the migration that renamed the table or column", table, col.Name, old.Default, col.Default)
		}
		if old.Type != col.Type {
			return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
				"serial column %s.%s changes its type from %s to %s, which would leave its sequence's type; change both in a migration", table, col.Name, old.Type, col.Type)
		}
	}

	prefix := fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s ", quote(table), quote(col.Name))
	var changes []Change
	// No USING: the column is converted with its assignment cast, so Postgres
	// refuses a type it cannot convert to that way (text to integer) or a value
	// that does not fit (a string longer than a narrower varchar), where an
	// explicit cast would silently truncate or round. Such a change is a
	// migration. The default is converted with the same cast, so it needs no
	// statement of its own before the TYPE.
	if old.Type != col.Type {
		changes = append(changes, Change{Object: table, SQL: prefix + "TYPE " + col.Type, Breaking: true})
	}
	if col.Generated == 0 && old.Default != col.Default {
		sql := prefix + "DROP DEFAULT"
		if col.Default != "" {
			sql = prefix + "SET DEFAULT " + col.Default
		}
		changes = append(changes, Change{Object: table, SQL: sql})
	}
	// An identity column is NOT NULL by definition, and both sides have the
	// same identity.
	if col.Identity == 0 && old.NotNull != col.NotNull {
		sql := prefix + "DROP NOT NULL"
		if col.NotNull {
			sql = prefix + "SET NOT NULL"
		}
		changes = append(changes, Change{Object: table, SQL: sql})
	}
	return changes, nil
}

// createTableSQL returns the CREATE TABLE of t with its columns and its
// storage options only.
func createTableSQL(t *Table) string {
	cols := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		cols[i] = "\t" + columnSQL(c)
	}
	create := "CREATE TABLE"
	if t.Unlogged {
		create = "CREATE UNLOGGED TABLE"
	}
	sql := fmt.Sprintf("%s %s (\n%s\n)", create, quote(t.Name), strings.Join(cols, ",\n"))
	if len(t.Options) > 0 {
		sql += " WITH (" + optionsSQL(t.Options, slices.Sorted(maps.Keys(t.Options))) + ")"
	}
	return sql
}

// alterOptionsSQL returns the statements that turn the storage options of
// have into those of want: an ALTER TABLE ... SET of the options want has
// that have lacks or has with another value, then an ALTER TABLE ... RESET of
// the options only have has, each in option name order.
func alterOptionsSQL(have, want *Table) []string {
	var set, reset []string
	for _, option := range slices.Sorted(maps.Keys(want.Options)) {
		if value, ok := have.Options[option]; !ok || value != want.Options[option] {
			set = append(set, option)
		}
	}
	for _, option := range slices.Sorted(maps.Keys(have.Options)) {
		if _, ok := want.Options[option]; !ok {
			reset = append(reset, quote(option))
		}
	}
	var stmts []string
	if len(set) > 0 {
		stmts = append(stmts, fmt.Sprintf("ALTER TABLE %s SET (%s)", quote(want.Name), optionsSQL(want.Options, set)))
	}
	if len(reset) > 0 {
		stmts = append(stmts, fmt.Sprintf("ALTER TABLE %s RESET (%s)", quote(want.Name), strings.Join(reset, ", ")))
	}
	return stmts
}

// optionsSQL returns the storage options named of options as WITH (...) and
// SET (...) take them: name = 'value', separated by commas. Every value is
// written as a string, which PostgreSQL accepts for an option of any type.
func optionsSQL(options map[string]string, named []string) string {
	parts := make([]string, len(named))
	for i, option := range named {
		parts[i] = quote(option) + " = " + ast.QuoteStringLiteral(options[option])
	}
	return strings.Join(parts, ", ")
}

// without returns the elements of a that b does not have, in a's order.
func without(a, b []string) []string {
	var out []string
	for _, e := range a {
		if !slices.Contains(b, e) {
			out = append(out, e)
		}
	}
	return out
}

// persistence returns how ALTER TABLE ... SET names t's persistence.
func persistence(t *Table) string {
	if t.Unlogged {
		return "UNLOGGED"
	}
	return "LOGGED"
}

// publicSelectSQL returns the GRANT or REVOKE that gives PUBLIC the SELECT
// privilege on the table or view relation when public, and takes it away
// otherwise.
func publicSelectSQL(relation string, public bool) string {
	return publicPrivilegesSQL(relation, []string{"SELECT"}, public)
}

// publicPrivilegesSQL returns the GRANT that gives PUBLIC privileges on the
// table or view relation when grant, and the REVOKE that takes them away
// otherwise.
func publicPrivilegesSQL(relation string, privileges []string, grant bool) string {
	list := strings.Join(privileges, ", ")
	if grant {
		return "GRANT " + list + " ON " + quote(relation) + " TO PUBLIC"
	}
	return "REVOKE " + list + " ON " + quote(relation) + " FROM PUBLIC"
}

// columnSQL returns the column definition of c, as CREATE TABLE and ADD
// COLUMN take it.
func columnSQL(c *Column) string {
	if c.Serial {
		// The serial type creates the sequence and the default; Diff only
		// creates a serial column whose Default is that one
		// (checkSerialCreatable). A serial type is always NOT NULL.
		return quote(c.Name) + " " + serialTypes[c.Type] + " NOT NULL"
	}
	sql := quote(c.Name) + " " + c.Type
	switch c.Generated {
	case ast.ATTRIBUTE_GENERATED_STORED:
		sql += " GENERATED ALWAYS AS (" + c.Default + ") STORED"
	case ast.ATTRIBUTE_GENERATED_VIRTUAL:
		sql += " GENERATED ALWAYS AS (" + c.Default + ") VIRTUAL"
	default:
		if c.Default != "" {
			sql += " DEFAULT " + c.Default
		}
	}
	switch c.Identity {
	case ast.ATTRIBUTE_IDENTITY_ALWAYS:
		sql += " GENERATED ALWAYS AS IDENTITY"
	case ast.ATTRIBUTE_IDENTITY_BY_DEFAULT:
		sql += " GENERATED BY DEFAULT AS IDENTITY"
	}
	if c.NotNull {
		sql += " NOT NULL"
	}
	return sql
}

// quote quotes an identifier where PostgreSQL needs it quoted.
func quote(name string) string {
	return ast.QuoteIdentifier(name)
}
