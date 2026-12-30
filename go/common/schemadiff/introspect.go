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
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// constraintTypes maps the pg_constraint.contype values Introspect reads to
// the constraint types of the parser.
var constraintTypes = map[string]ast.ConstrType{
	"p": ast.CONSTR_PRIMARY,
	"u": ast.CONSTR_UNIQUE,
	"c": ast.CONSTR_CHECK,
	"f": ast.CONSTR_FOREIGN,
	"x": ast.CONSTR_EXCLUSION,
}

// Querier runs one parameterized query and returns its result.
type Querier interface {
	QueryArgs(ctx context.Context, query string, args ...any) (*sqltypes.Result, error)
}

// selectSchemaSQL reads everything Introspect models about the schema named
// $1 in one statement, so that every row comes from the same snapshot: under
// READ COMMITTED, separate statements could each see a different catalog.
// The snapshot covers which objects and attributes the rows list, not their
// rendered text: format_type and the pg_get_*def functions read the catalog
// through the system caches, which see the latest committed catalog. DDL on
// the schema committed while the statement runs can therefore show in a
// definition; Introspect assumes no such DDL.
// Each row is (kind, table, ordinal, name, v1..v6), all text:
//
//   - kind 0, a table: v1..v5 are relkind, relpersistence, the privileges
//     PUBLIC holds on it, separated by commas, whether it is a typed table
//     (CREATE TABLE ... OF a type), and its storage options
//     (pg_class.reloptions) as a JSON array of name=value strings, or empty
//     for none.
//   - kind 1, a column: ordinal is attnum; v1..v6 are the type (with its
//     collation when not the type's default), NOT NULL, attidentity,
//     attgenerated, the default expression, and whether the column owns a
//     sequence (a serial column).
//   - kind 2, a constraint: v1..v3 are contype, the definition, and the
//     referenced table when it is in the same schema.
//   - kind 3, an index that backs no constraint: v1 is its definition.
//   - kind 4, a view (table is its name): v1..v5 are relkind, its query, its
//     options, what a DROP VIEW would lose, such as "grants, rules" (empty
//     for nothing), and whether PUBLIC may SELECT from it. What a DROP VIEW
//     would lose is: grants, when anyone but its owner holds a privilege on
//     it other than PUBLIC's SELECT; column grants; rules; triggers;
//     comments.
//   - kind 5, a function or procedure (table is its name, name its identity
//     arguments): v1..v5 are prokind, its definition (NULL for an aggregate
//     or window function, which pg_get_functiondef refuses), its name
//     qualified as the definition writes it, whether PUBLIC may execute it,
//     and what a DROP FUNCTION would lose (empty for nothing): grants, when
//     anyone but its owner and PUBLIC holds a privilege on it, comments.
//   - kind 6, a composite type (table is its name).
//   - kind 7, an attribute of a composite type (table is the type's name):
//     ordinal is attnum; v1 is the type, as for a column.
//   - kind 8, a use (table is the user, name what it uses, each as a useKey):
//     a view's query, or a function's signature or BEGIN ATOMIC body,
//     depending on a table, view, function or composite type of the schema;
//     a table's default, constraint, index or trigger calling a function of
//     it; a table's column or a composite type's attribute having a
//     composite type of it, or an array of one; or a composite type's
//     attribute having a table's or view's row type. v1 is the column of a
//     table used, or empty for the table as a whole (its row type) and for
//     any other use. A use of a constraint, as by a view whose GROUP BY relies on
//     a primary key, has the "k:" prefix and v1 the constraint's table.
//
// A NULL ACL stands for the default one (acldefault): for a function, PUBLIC
// may execute it; for a table or view, only its owner holds privileges.
//
// Every rendering function runs in pretty mode, the only mode in which
// pg_get_indexdef leaves the table name unqualified when it is visible. The
// sort keys are qualified: unqualified, ORDER BY would sort by the text output
// columns of the same names, putting attnum 10 before attnum 2.
const selectSchemaSQL = `SELECT kind::text, tbl, ord::text, name, v1, v2, v3, v4, v5, v6 FROM (
SELECT 0 AS kind, c.relname AS tbl, 0 AS ord, ''::text AS name, c.relkind::text AS v1,
	c.relpersistence::text AS v2,
	(SELECT coalesce(pg_catalog.string_agg(a.privilege_type, ','), '')
		FROM pg_catalog.aclexplode(coalesce(c.relacl, pg_catalog.acldefault('r', c.relowner))) a
		WHERE a.grantee = 0) AS v3,
	(c.reloftype <> 0)::text AS v4,
	coalesce(pg_catalog.array_to_json(c.reloptions)::text, '') AS v5, NULL::text AS v6
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relkind IN ('r', 'p')
UNION ALL
SELECT CASE WHEN c.relkind = 'c' THEN 7 ELSE 1 END, c.relname, a.attnum, a.attname,
	pg_catalog.format_type(a.atttypid, a.atttypmod)
		|| CASE WHEN a.attcollation <> t.typcollation THEN ' COLLATE ' || pg_catalog.quote_ident(co.collname) ELSE '' END,
	a.attnotnull::text, a.attidentity::text, a.attgenerated::text,
	coalesce(pg_catalog.pg_get_expr(d.adbin, d.adrelid, true), ''),
	(a.attidentity = '' AND EXISTS (
		SELECT 1 FROM pg_catalog.pg_depend dep
		JOIN pg_catalog.pg_class seq ON seq.oid = dep.objid
		WHERE dep.classid = 'pg_catalog.pg_class'::pg_catalog.regclass
			AND dep.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass
			AND dep.refobjid = a.attrelid AND dep.refobjsubid = a.attnum
			AND dep.deptype = 'a' AND seq.relkind = 'S'))::text
FROM pg_catalog.pg_attribute a
JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation
LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
WHERE n.nspname = $1 AND c.relkind IN ('r', 'c') AND a.attnum > 0 AND NOT a.attisdropped
UNION ALL
SELECT 2, c.relname, 0, con.conname, con.contype::text, pg_catalog.pg_get_constraintdef(con.oid, true),
	CASE WHEN r.relnamespace = c.relnamespace THEN r.relname::text ELSE '' END, NULL, NULL, NULL
FROM pg_catalog.pg_constraint con
JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_catalog.pg_class r ON r.oid = con.confrelid
WHERE n.nspname = $1 AND c.relkind = 'r' AND con.contype IN ('p', 'u', 'c', 'f', 'x')
UNION ALL
SELECT 3, c.relname, 0, i.relname, pg_catalog.pg_get_indexdef(x.indexrelid, 0, true), NULL, NULL, NULL, NULL, NULL
FROM pg_catalog.pg_index x
JOIN pg_catalog.pg_class c ON c.oid = x.indrelid
JOIN pg_catalog.pg_class i ON i.oid = x.indexrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relkind = 'r'
	AND NOT EXISTS (
		SELECT 1 FROM pg_catalog.pg_constraint con
		WHERE con.conrelid = x.indrelid AND con.conindid = x.indexrelid AND con.contype IN ('p', 'u', 'x'))
UNION ALL
SELECT 4, c.relname, 0, '', c.relkind::text, pg_catalog.pg_get_viewdef(c.oid, true),
	coalesce(pg_catalog.array_to_string(c.reloptions, ', '), ''),
	pg_catalog.concat_ws(', ',
		CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.aclexplode(coalesce(c.relacl, pg_catalog.acldefault('r', c.relowner))) a
			WHERE a.grantee <> c.relowner AND NOT (a.grantee = 0 AND a.privilege_type = 'SELECT')) THEN 'grants' END,
		CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_attribute va
			WHERE va.attrelid = c.oid AND va.attacl IS NOT NULL) THEN 'column grants' END,
		CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite vr
			WHERE vr.ev_class = c.oid AND vr.rulename <> '_RETURN') THEN 'rules' END,
		CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_trigger vt WHERE vt.tgrelid = c.oid) THEN 'triggers' END,
		CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_description vd
			WHERE vd.classoid = 'pg_catalog.pg_class'::pg_catalog.regclass AND vd.objoid = c.oid) THEN 'comments' END),
	EXISTS (SELECT 1 FROM pg_catalog.aclexplode(coalesce(c.relacl, pg_catalog.acldefault('r', c.relowner))) a
		WHERE a.grantee = 0 AND a.privilege_type = 'SELECT')::text,
	NULL
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relkind IN ('v', 'm')
UNION ALL
SELECT 5, p.proname, 0, pg_catalog.pg_get_function_identity_arguments(p.oid), p.prokind::text,
	CASE WHEN p.prokind IN ('f', 'p') THEN pg_catalog.pg_get_functiondef(p.oid) END,
	pg_catalog.quote_ident(n.nspname) || '.' || pg_catalog.quote_ident(p.proname),
	EXISTS (SELECT 1 FROM pg_catalog.aclexplode(coalesce(p.proacl, pg_catalog.acldefault('f', p.proowner))) a
		WHERE a.grantee = 0 AND a.privilege_type = 'EXECUTE')::text,
	pg_catalog.concat_ws(', ',
		CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.aclexplode(coalesce(p.proacl, pg_catalog.acldefault('f', p.proowner))) a
			WHERE a.grantee NOT IN (0, p.proowner)) THEN 'grants' END,
		CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_description pd
			WHERE pd.classoid = 'pg_catalog.pg_proc'::pg_catalog.regclass AND pd.objoid = p.oid) THEN 'comments' END),
	NULL
FROM pg_catalog.pg_proc p
JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
WHERE n.nspname = $1
UNION ALL
SELECT 6, c.relname, 0, '', NULL, NULL, NULL, NULL, NULL, NULL
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relkind = 'c'
UNION ALL
SELECT DISTINCT 8,
	CASE WHEN vc.oid IS NOT NULL THEN 'v:' || vc.relname
		WHEN dp.oid IS NOT NULL THEN 'f:' || dp.proname || '(' || pg_catalog.pg_get_function_identity_arguments(dp.oid) || ')'
		WHEN dcl.relkind = 'c' THEN 'y:' || dcl.relname
		ELSE 't:' || tc.relname END,
	0,
	CASE WHEN rc.oid IS NOT NULL THEN CASE rc.relkind WHEN 'c' THEN 'y:' WHEN 'v' THEN 'v:' WHEN 'm' THEN 'v:' ELSE 't:' END || rc.relname
		WHEN rp.oid IS NOT NULL THEN 'f:' || rp.proname || '(' || pg_catalog.pg_get_function_identity_arguments(rp.oid) || ')'
		ELSE 'k:' || rk.conname END,
	CASE WHEN rc.relkind = 'r' AND d.refobjsubid > 0 THEN ra.attname::text
		WHEN rkc.oid IS NOT NULL THEN rkc.relname::text ELSE '' END,
	NULL, NULL, NULL, NULL, NULL
FROM pg_catalog.pg_depend d
JOIN pg_catalog.pg_namespace n ON n.nspname = $1
-- The user: a view (through its rule), a function, the table of a default,
-- constraint, index or trigger, a table (through its columns), or a composite
-- type (through its attributes).
LEFT JOIN pg_catalog.pg_rewrite rw
	ON d.classid = 'pg_catalog.pg_rewrite'::pg_catalog.regclass AND rw.oid = d.objid
LEFT JOIN pg_catalog.pg_class vc ON vc.oid = rw.ev_class AND vc.relnamespace = n.oid AND vc.relkind = 'v'
LEFT JOIN pg_catalog.pg_proc dp
	ON d.classid = 'pg_catalog.pg_proc'::pg_catalog.regclass AND dp.oid = d.objid AND dp.pronamespace = n.oid
LEFT JOIN pg_catalog.pg_attrdef dad
	ON d.classid = 'pg_catalog.pg_attrdef'::pg_catalog.regclass AND dad.oid = d.objid
LEFT JOIN pg_catalog.pg_constraint dcon
	ON d.classid = 'pg_catalog.pg_constraint'::pg_catalog.regclass AND dcon.oid = d.objid
LEFT JOIN pg_catalog.pg_index dix
	ON d.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND dix.indexrelid = d.objid
LEFT JOIN pg_catalog.pg_trigger dtg
	ON d.classid = 'pg_catalog.pg_trigger'::pg_catalog.regclass AND dtg.oid = d.objid
LEFT JOIN pg_catalog.pg_class dcl
	ON d.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND dcl.oid = d.objid
	AND dcl.relnamespace = n.oid AND dcl.relkind IN ('r', 'c')
LEFT JOIN pg_catalog.pg_class tc
	ON tc.oid = coalesce(dad.adrelid, dcon.conrelid, dix.indrelid, dtg.tgrelid, CASE WHEN dcl.relkind = 'r' THEN dcl.oid END)
	AND tc.relnamespace = n.oid AND tc.relkind = 'r'
-- What it uses: a table, view or composite type, or its row type or an array
-- of it; a function; a constraint.
LEFT JOIN pg_catalog.pg_type rt
	ON d.refclassid = 'pg_catalog.pg_type'::pg_catalog.regclass AND rt.oid = d.refobjid
LEFT JOIN pg_catalog.pg_type rte ON rte.typarray = rt.oid
LEFT JOIN pg_catalog.pg_class rc
	ON rc.oid = CASE WHEN d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass THEN d.refobjid
		ELSE coalesce(nullif(rt.typrelid, 0), rte.typrelid) END
	AND rc.relnamespace = n.oid AND rc.relkind IN ('r', 'p', 'v', 'm', 'c')
LEFT JOIN pg_catalog.pg_attribute ra
	ON d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass AND ra.attrelid = d.refobjid AND ra.attnum = d.refobjsubid
LEFT JOIN pg_catalog.pg_proc rp
	ON d.refclassid = 'pg_catalog.pg_proc'::pg_catalog.regclass AND rp.oid = d.refobjid AND rp.pronamespace = n.oid
LEFT JOIN pg_catalog.pg_constraint rk
	ON d.refclassid = 'pg_catalog.pg_constraint'::pg_catalog.regclass AND rk.oid = d.refobjid
LEFT JOIN pg_catalog.pg_class rkc ON rkc.oid = rk.conrelid AND rkc.relnamespace = n.oid
WHERE d.deptype = 'n'
	-- A table only counts as a user of a function or a composite type, and a
	-- composite type only as a user of a composite type or of a table's or
	-- view's row type.
	AND (vc.oid IS NOT NULL OR dp.oid IS NOT NULL
		OR (tc.oid IS NOT NULL AND (rp.oid IS NOT NULL OR rc.relkind = 'c'))
		OR (dcl.relkind = 'c' AND rc.oid IS NOT NULL))
	AND (rc.oid IS NOT NULL OR rp.oid IS NOT NULL OR rkc.oid IS NOT NULL)
	AND (vc.oid IS NULL OR rc.oid IS DISTINCT FROM vc.oid)
	AND (dp.oid IS NULL OR rp.oid IS DISTINCT FROM dp.oid)
	AND (dcl.relkind IS DISTINCT FROM 'c' OR rc.oid IS DISTINCT FROM dcl.oid)
) rows
ORDER BY rows.kind, rows.tbl, rows.ord, rows.name, rows.v1`

// The kinds of row selectSchemaSQL returns.
const (
	rowTable      = "0"
	rowColumn     = "1"
	rowConstraint = "2"
	rowIndex      = "3"
	rowView       = "4"
	rowFunction   = "5"
	rowType       = "6"
	rowAttribute  = "7"
	rowUse        = "8"
)

// The prefixes of a useKey, which names a table, view, function or composite
// type in a kind 8 row. Each is two bytes.
var usePrefixes = map[string]UseKind{"t:": UseTable, "v:": UseView, "f:": UseFunction, "y:": UseType}

// Introspect reads the tables, views, functions and composite types of
// schema. A schema that
// does not exist reads as an empty one.
//
// q must run its queries in one open transaction, which the caller owns:
// Introspect sets the search_path to schema alone for the transaction while
// it reads, so that names in schema render unqualified, and sets it back
// before it returns. Introspect fails when the search_path it set does not
// hold for its next query, as when q runs each query in a transaction of its
// own.
func Introspect(ctx context.Context, q Querier, schema string) (_ *Schema, err error) {
	restore, err := setSearchPath(ctx, q, schema)
	if err != nil {
		return nil, err
	}
	defer func() {
		if restoreErr := restore(); restoreErr != nil && err == nil {
			err = restoreErr
		}
	}()

	rows, err := queryRows(ctx, q, selectSchemaSQL, schema, 10)
	if err != nil {
		return nil, mterrors.Wrapf(err, "failed to read schema %s", schema)
	}
	s := &Schema{Tables: map[string]*Table{}, Views: map[string]*View{}, Functions: map[string]*Function{}, Types: map[string]*Type{}}
	for _, r := range rows {
		kind, name, v := r[0], r[3], r[4:]
		switch kind {
		case rowView:
			view, err := readView(schema, r[1], v)
			if err != nil {
				return nil, err
			}
			s.Views[view.Name] = view
			continue
		case rowFunction:
			fn, err := readFunction(schema, r[1], name, v)
			if err != nil {
				return nil, err
			}
			s.Functions[fn.Key()] = fn
			continue
		case rowType:
			s.Types[r[1]] = &Type{Name: r[1]}
			continue
		case rowAttribute:
			// Types sort before their attributes, and every row comes from
			// the same snapshot, so the type is always there.
			typ := s.Types[r[1]]
			if typ == nil {
				return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "schema %s: attribute %s of unknown type %s", schema, name, r[1])
			}
			typ.Attributes = append(typ.Attributes, &Attribute{Name: name, Type: v[0]})
			continue
		case rowUse:
			if err := addUse(s, schema, r[1], name, v[0]); err != nil {
				return nil, err
			}
			continue
		}
		if kind == rowTable {
			if v[0] == "p" {
				return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED, "table %s.%s is partitioned, which schemadiff does not support", schema, r[1])
			}
			if v[3] == "true" {
				return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED, "table %s.%s is a typed table (OF a composite type), which schemadiff does not support", schema, r[1])
			}
			t := &Table{
				Name:        r[1],
				Unlogged:    v[1] == "u",
				Constraints: map[string]*Constraint{},
				Indexes:     map[string]string{},
			}
			if v[2] != "" {
				// PUBLIC holds a privilege once for each role that granted
				// it.
				t.PublicPrivileges = strings.Split(v[2], ",")
				slices.Sort(t.PublicPrivileges)
				t.PublicPrivileges = slices.Compact(t.PublicPrivileges)
			}
			if v[4] != "" {
				var options []string
				if err := json.Unmarshal([]byte(v[4]), &options); err != nil {
					return nil, mterrors.Wrapf(err, "failed to read the storage options of table %s.%s", schema, r[1])
				}
				t.Options = map[string]string{}
				for _, option := range options {
					// A name has no "=", so the first one ends it.
					optionName, value, _ := strings.Cut(option, "=")
					t.Options[optionName] = value
				}
			}
			s.Tables[r[1]] = t
			continue
		}
		// Tables sort first, and every row comes from the same snapshot, so
		// the table is always there.
		t := s.Tables[r[1]]
		if t == nil {
			return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "schema %s: %s of unknown table %s", schema, name, r[1])
		}
		switch kind {
		case rowColumn:
			t.Columns = append(t.Columns, &Column{
				Name:      name,
				Type:      v[0],
				NotNull:   v[1] == "true",
				Identity:  firstByte(v[2]),
				Generated: firstByte(v[3]),
				Default:   v[4],
				Serial:    v[5] == "true",
			})
		case rowConstraint:
			typ, ok := constraintTypes[v[0]]
			if !ok {
				return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "constraint %s of table %s.%s has unexpected type %q", name, schema, r[1], v[0])
			}
			t.Constraints[name] = &Constraint{Name: name, Type: typ, Definition: v[1], References: v[2]}
		case rowIndex:
			t.Indexes[name] = v[0]
		default:
			return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "schema %s: unexpected row kind %q", schema, kind)
		}
	}
	return s, nil
}

// readView returns the view of a kind 4 row.
func readView(schema, name string, v []string) (*View, error) {
	switch {
	case v[0] == "m":
		return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED, "%s.%s is a materialized view, which schemadiff does not support", schema, name)
	case v[2] != "":
		return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED, "view %s.%s has options (%s), which schemadiff does not support", schema, name, v[2])
	}
	return &View{
		Name:         name,
		Query:        strings.TrimSuffix(strings.TrimSpace(v[1]), ";"),
		PublicSelect: v[4] == "true",
		Unmodeled:    v[3],
	}, nil
}

// readFunction returns the function of a kind 5 row, with the name in its
// definition unqualified.
func readFunction(schema, name, arguments string, v []string) (*Function, error) {
	fn := &Function{Name: name, Arguments: arguments, Procedure: v[0] == "p", PublicExecute: v[3] == "true", Unmodeled: v[4]}
	if v[0] != "f" && v[0] != "p" {
		return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED, "%s.%s is an aggregate or window function, which schemadiff does not support", schema, fn.Key())
	}
	// pg_get_functiondef always qualifies the name.
	head := "CREATE OR REPLACE " + fn.routine() + " "
	qualified := head + v[2] + "("
	if !strings.HasPrefix(v[1], qualified) {
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "definition of function %s.%s does not start with %q", schema, fn.Key(), qualified)
	}
	fn.Definition = head + quote(name) + "(" + strings.TrimRight(strings.TrimPrefix(v[1], qualified), "\n")
	return fn, nil
}

// addUse records that user, a view, function, table or type, uses used, each a
// useKey, and column of it. A use of a constraint (the "k:" prefix, column
// its table) is refused: Diff can drop the constraint without dropping what
// uses it first.
func addUse(s *Schema, schema, user, used, column string) error {
	by, err := parseUseKey(user)
	if err != nil {
		return mterrors.Wrapf(err, "schema %s", schema)
	}
	if constraint, ok := strings.CutPrefix(used, "k:"); ok {
		return mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED, "%s %s.%s depends on constraint %s of table %s, which schemadiff does not support",
			kindName(by.Kind), schema, by.Name, constraint, column)
	}
	use, err := parseUseKey(used)
	if err != nil {
		return mterrors.Wrapf(err, "schema %s", schema)
	}
	use.Column = column
	switch by.Kind {
	case UseView:
		if view := s.Views[by.Name]; view != nil {
			view.Uses = append(view.Uses, use)
			return nil
		}
	case UseFunction:
		if fn := s.Functions[by.Name]; fn != nil {
			fn.Uses = append(fn.Uses, use)
			return nil
		}
	case UseTable:
		if t := s.Tables[by.Name]; t != nil {
			t.Uses = append(t.Uses, use)
			return nil
		}
	case UseType:
		if typ := s.Types[by.Name]; typ != nil {
			typ.Uses = append(typ.Uses, use)
			return nil
		}
	}
	return mterrors.Errorf(mtrpcpb.Code_INTERNAL, "schema %s: use by unknown %s", schema, user)
}

// parseUseKey parses a useKey: a prefix naming the kind, then the name.
func parseUseKey(key string) (Use, error) {
	if len(key) >= 2 {
		if kind, ok := usePrefixes[key[:2]]; ok {
			return Use{Kind: kind, Name: key[2:]}, nil
		}
	}
	return Use{}, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "unexpected use %q", key)
}

// firstByte returns the first byte of a "char" column's text, or 0 for the
// empty string, as an unset attidentity or attgenerated reads.
func firstByte(s string) byte {
	if s == "" {
		return 0
	}
	return s[0]
}

// queryRows runs query with schema as $1 and returns its rows as strings, a
// NULL as "". Every row must have width columns.
func queryRows(ctx context.Context, q Querier, query, schema string, width int) ([][]string, error) {
	res, err := q.QueryArgs(ctx, query, schema)
	if err != nil {
		return nil, err
	}
	rows := make([][]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		if len(row.Values) != width {
			return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "got %d columns, want %d", len(row.Values), width)
		}
		r := make([]string, width)
		for i, v := range row.Values {
			r[i] = string(v)
		}
		rows = append(rows, r)
	}
	return rows, nil
}

// singleString returns the only value of a one-row, one-column result.
func singleString(res *sqltypes.Result) (string, error) {
	if res == nil || len(res.Rows) != 1 || len(res.Rows[0].Values) != 1 {
		return "", mterrors.New(mtrpcpb.Code_INTERNAL, "want one row of one column")
	}
	return string(res.Rows[0].Values[0]), nil
}

// setSearchPath sets the search_path to schema alone for q's transaction,
// and returns the function that sets it back to what it was. It fails when
// the search_path it set does not hold for q's next query, as when q runs each
// query in a transaction of its own.
func setSearchPath(ctx context.Context, q Querier, schema string) (restore func() error, err error) {
	res, err := q.QueryArgs(ctx, "SELECT pg_catalog.current_setting('search_path')")
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read search_path")
	}
	prev, err := singleString(res)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read search_path")
	}
	res, err = q.QueryArgs(ctx, "SELECT pg_catalog.set_config('search_path', pg_catalog.quote_ident($1), true)", schema)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to set search_path")
	}
	set, err := singleString(res)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to set search_path")
	}
	restore = func() error {
		if _, err := q.QueryArgs(ctx, "SELECT pg_catalog.set_config('search_path', $1, true)", prev); err != nil {
			return mterrors.Wrap(err, "failed to restore search_path")
		}
		return nil
	}

	// Past the set, a failure sets the search_path back before it returns.
	res, err = q.QueryArgs(ctx, "SELECT pg_catalog.current_setting('search_path')")
	if err == nil {
		var got string
		if got, err = singleString(res); err == nil && got != set {
			err = mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "schemadiff must run inside a transaction: the search_path it set did not hold for its next query")
		}
	}
	if err != nil {
		_ = restore()
		return nil, mterrors.Wrap(err, "failed to check search_path")
	}
	return restore, nil
}
