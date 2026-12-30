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

// Package schemadiff computes the DDL that turns the tables, views, functions
// and composite types of one PostgreSQL schema into those of another.
//
// Both sides are read from the catalog (Introspect), not parsed from DDL text,
// so PostgreSQL does all normalization: a type is what format_type prints, an
// expression what pg_get_expr prints, a constraint what pg_get_constraintdef
// prints, and an unnamed constraint carries the name PostgreSQL chose for it.
// Two tables created from equivalent DDL therefore compare equal field by
// field. To diff a live schema against declared DDL, run the DDL into a
// scratch schema and introspect that (IntrospectDeclared). Converge does that,
// diffs the live schema against the declaration with Options.KeepExtra, which
// keeps the tables, views, functions and composite types only the live schema
// has, applies the diff, and fails unless the live schema then diffs to
// nothing against the declaration.
//
// PostgreSQL renders a type, expression, constraint, index or view query with
// each name unqualified when the search_path makes it visible, and Introspect
// reads each schema with the search_path set to that schema alone. It also
// removes the schema from a function's name, which pg_get_functiondef always
// qualifies. The statements Diff returns are therefore unqualified too, and
// must run with the search_path set to the schema being changed.
//
// The model covers:
//
//   - ordinary tables: whether they are UNLOGGED, the privileges PUBLIC holds
//     on them, their storage options, their columns (type, collation, default,
//     NOT NULL, identity, stored or virtual generation, serial), their
//     constraints (primary key, unique, check, foreign key, exclusion) and
//     their indexes that back no constraint;
//   - views: their query, and whether PUBLIC may SELECT from them;
//   - functions and procedures: their definition, and whether PUBLIC may
//     execute them;
//   - composite types: their attributes (name, type, collation);
//   - uses within the schema: the tables, table columns, views, functions and
//     composite types a view's query or a function's signature or BEGIN ATOMIC
//     body depends on; the functions a table's defaults, constraints, indexes
//     and triggers call; the composite types a table's columns or a composite
//     type's attributes have; and the tables and views whose row type a
//     composite type's attribute has.
//
// It does not cover sequences (beyond the nextval call in a serial column's
// default), types other than composite types, the storage options of a
// table's TOAST table, ownership, privileges other than those above, comments,
// row security, triggers (beyond the functions a table's triggers call), or
// that a table is a partition.
//
// Introspect fails on what it cannot model faithfully: a partitioned table, a
// typed table, a materialized view, a view with options, a view or function
// that depends on a constraint, and an aggregate or window function. It
// records as Unmodeled what a view or function has that the model does not
// hold and dropping it would lose. For a view that is a privilege other than
// PUBLIC's SELECT held by a role other than its owner, a column privilege, a
// rule, a trigger, and a comment. For a function it is a privilege held by a
// role other than its owner and PUBLIC, and a comment.
//
// Diff fails on:
//
//   - a view or function of the target schema with something Unmodeled, which
//     Diff cannot create, whether it would create that view or function or
//     leave it in place;
//   - a view or function with something Unmodeled that Diff would drop and
//     create again, which would lose it;
//   - a function a table calls in a default, constraint, index or trigger that
//     Diff would drop or create;
//   - a column that becomes or stops being an identity, generated or serial
//     column, changes its identity kind, or changes its generation expression;
//   - a serial column that changes its type or whose sequence has another
//     name, and a serial column to create whose type is not smallint, integer
//     or bigint or whose default does not call nextval on the sequence
//     <table>_<column>_seq, the one PostgreSQL's serial types create;
//   - a composite type of the target schema with an attribute of a table's or
//     view's row type;
//   - any change to a composite type other than creating it or adding
//     attributes after its last one: dropping the type, and dropping,
//     retyping, renaming or reordering an attribute.
//
// With Options.KeepExtra, Diff leaves in place the tables, views, functions
// and composite types only the source schema has, so a composite type only
// the source schema has does not fail it. It then fails when one of them
// would have to change: a table with a foreign key that references a table
// whose primary key, unique or exclusion constraints, indexes, column types or
// persistence change, and a view or function that uses a table column Diff
// drops or retypes, or a view or function Diff drops.
package schemadiff

import "github.com/multigres/multigres/go/common/parser/ast"

// Schema is the ordinary tables, views, functions and composite types of one
// PostgreSQL schema.
type Schema struct {
	// Tables are by name.
	Tables map[string]*Table
	// Views are by name.
	Views map[string]*View
	// Functions are the functions and procedures, by Function.Key.
	Functions map[string]*Function
	// Types are the composite types made with CREATE TYPE ... AS (...), by
	// name. The row type of a table or view is not one of them.
	Types map[string]*Type
}

// Type is one composite type.
type Type struct {
	Name string
	// Attributes are in attribute-number order.
	Attributes []*Attribute
	// Uses are the composite types of the schema its attributes have, each a
	// Use of kind UseType, and the tables and views whose row type one has,
	// each of kind UseTable or UseView.
	Uses []Use
}

// Attribute is one attribute of a composite type.
type Attribute struct {
	Name string
	// Type is format_type of the attribute's type and typmod, followed by
	// " COLLATE <name>" when the collation differs from the type's default,
	// as for Column.Type.
	Type string
}

// View is one view.
type View struct {
	Name string
	// Query is pg_get_viewdef of the view: its SELECT, without the trailing
	// semicolon.
	Query string
	// PublicSelect reports whether PUBLIC may SELECT from the view, as it may
	// once SELECT is granted to PUBLIC.
	PublicSelect bool
	// Uses are what the view's query reads in the schema (see Use).
	Uses []Use
	// Unmodeled is what the view has that the model does not hold and a DROP
	// VIEW would lose, such as "grants, rules"; empty for nothing. PUBLIC's
	// SELECT is PublicSelect, not a grant here.
	Unmodeled string
}

// Function is one function or procedure.
type Function struct {
	Name string
	// Arguments is pg_get_function_identity_arguments of the function: the
	// argument types that identify it, such as "uuid" or "a integer, b text".
	Arguments string
	// Procedure reports a procedure rather than a function.
	Procedure bool
	// Definition is pg_get_functiondef of the function, a CREATE OR REPLACE
	// FUNCTION (or PROCEDURE) statement, with the function's name unqualified.
	Definition string
	// PublicExecute reports whether PUBLIC may execute the function, as it may
	// unless EXECUTE was revoked from it.
	PublicExecute bool
	// Uses are what the function's signature and body depend on in the
	// schema (see Use). Of a body, only a BEGIN ATOMIC one records them.
	Uses []Use
	// Unmodeled is what the function has that the model does not hold and a
	// DROP FUNCTION would lose, such as "grants"; empty for nothing.
	Unmodeled string
}

// routine returns FUNCTION or PROCEDURE, as DDL names f's kind.
func (f *Function) routine() string {
	if f.Procedure {
		return "PROCEDURE"
	}
	return "FUNCTION"
}

// Key returns the name and argument types that identify f, such as
// "cancel_operation(uuid)".
func (f *Function) Key() string {
	return f.Name + "(" + f.Arguments + ")"
}

// Use is a table, view, function or composite type that an object uses, in
// the same schema, as pg_depend records it.
type Use struct {
	Kind UseKind
	// Name is the table, view or type name, or the Function.Key.
	Name string
	// Column is the column of a table a view or function uses, or empty for
	// a use of the table as a whole, such as of its row type. A use of a
	// view, function or type has none.
	Column string
}

// UseKind is the kind of object a Use names.
type UseKind int

// The kinds of object a Use names.
const (
	UseTable UseKind = iota
	UseView
	UseFunction
	UseType
)

// Table is one ordinary table.
type Table struct {
	Name string
	// Unlogged reports an UNLOGGED table (relpersistence 'u').
	Unlogged bool
	// PublicPrivileges are the privileges PUBLIC holds on the table, such as
	// SELECT, sorted; nil for none. A privilege on a column alone is not one.
	PublicPrivileges []string
	// Options are the table's storage options (pg_class.reloptions), such as
	// fillfactor or autovacuum_vacuum_threshold, by option name. A value is
	// the text PostgreSQL stores, which is the value as the DDL wrote it: 0
	// and 0.0 are two values. The options of its TOAST table (toast.*) are
	// not among them.
	Options map[string]string
	// Columns are in attribute-number order.
	Columns []*Column
	// Constraints are by name. NOT NULL is a column property, not a
	// constraint here.
	Constraints map[string]*Constraint
	// Indexes are the CREATE INDEX statements (pg_get_indexdef) of the
	// table's indexes that back no constraint, by index name.
	Indexes map[string]string
	// Uses are the functions of the schema that the table's column defaults,
	// constraints, indexes and triggers call, each a Use of kind UseFunction,
	// and the composite types of the schema its columns have, each a Use of
	// kind UseType.
	Uses []Use
}

// Column is one column of a table.
type Column struct {
	Name string
	// Type is format_type of the column's type and typmod, followed by
	// " COLLATE <name>" when the collation differs from the type's default.
	Type    string
	NotNull bool
	// Default is the default expression, or the generation expression of a
	// generated column; empty for none.
	Default string
	// Identity is pg_attribute.attidentity: ast.ATTRIBUTE_IDENTITY_ALWAYS,
	// ast.ATTRIBUTE_IDENTITY_BY_DEFAULT, or 0 for a column that is not an
	// identity column.
	Identity byte
	// Generated is pg_attribute.attgenerated: ast.ATTRIBUTE_GENERATED_STORED,
	// ast.ATTRIBUTE_GENERATED_VIRTUAL, or 0 for a column that is not a
	// generated column. A generated column's expression is Default.
	Generated byte
	// Serial reports a column that is not an identity column and owns a
	// sequence, as a serial column does: its Default calls nextval on that
	// sequence. The model holds the sequence only through Default: not its
	// options or its current value.
	Serial bool
}

// Constraint is one table constraint.
type Constraint struct {
	Name string
	// Type is ast.CONSTR_PRIMARY, ast.CONSTR_UNIQUE, ast.CONSTR_CHECK,
	// ast.CONSTR_FOREIGN or ast.CONSTR_EXCLUSION.
	Type ast.ConstrType
	// Definition is pg_get_constraintdef of the constraint, such as
	// "UNIQUE (name)" or "CHECK (state = ...)".
	Definition string
	// References is the table a foreign key references, when that table is
	// in the same schema; empty otherwise.
	References string
}

// column returns the table's column with the given name, or nil.
func (t *Table) column(name string) *Column {
	for _, c := range t.Columns {
		if c.Name == name {
			return c
		}
	}
	return nil
}
