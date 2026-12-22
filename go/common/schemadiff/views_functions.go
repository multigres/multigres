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
	"cmp"
	"maps"
	"slices"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// object is a view or function of one side of a diff.
type object struct {
	use      Use
	view     *View
	function *Function
}

// unmodeled returns what o has that the model does not hold (see
// View.Unmodeled).
func (o *object) unmodeled() string {
	if o.view != nil {
		return o.view.Unmodeled
	}
	return o.function.Unmodeled
}

// uses returns what o uses.
func (o *object) uses() []Use {
	if o.view != nil {
		return o.view.Uses
	}
	return o.function.Uses
}

// equal reports whether o and other define the same view or function. A
// view's PublicSelect and a function's PublicExecute are not compared: a
// change to it alone is a GRANT or REVOKE, not a rebuild.
func (o *object) equal(other *object) bool {
	if o.view != nil {
		return other.view != nil && o.view.Query == other.view.Query
	}
	return other.function != nil && o.function.Definition == other.function.Definition
}

// objects returns the views and functions of s, by Use.
func objects(s *Schema) map[Use]*object {
	objs := map[Use]*object{}
	for name, v := range s.Views {
		u := Use{Kind: UseView, Name: name}
		objs[u] = &object{use: u, view: v}
	}
	for key, f := range s.Functions {
		u := Use{Kind: UseFunction, Name: key}
		objs[u] = &object{use: u, function: f}
	}
	return objs
}

// changedColumns returns, by table of from, the columns Diff drops or whose
// type it changes: the changes PostgreSQL refuses while a view or function
// uses the column. A table Diff drops has all its columns and "", which
// stands for a use of the table as a whole.
func changedColumns(from, to *Schema, opts Options) map[string]map[string]bool {
	changed := map[string]map[string]bool{}
	for name, have := range from.Tables {
		want, ok := to.Tables[name]
		if !ok && opts.KeepExtra {
			continue
		}
		cols := map[string]bool{}
		if !ok {
			cols[""] = true
		}
		for _, col := range have.Columns {
			if !ok {
				cols[col.Name] = true
			} else if c := want.column(col.Name); c == nil || c.Type != col.Type {
				cols[col.Name] = true
			}
		}
		if len(cols) > 0 {
			changed[name] = cols
		}
	}
	return changed
}

// diffViewsAndFunctions returns the statements that drop and those that
// create the views and functions of a diff. A view or function is dropped
// when to does not have it (unless opts.KeepExtra) or defines it otherwise,
// and created when from does not have it or defines it otherwise. One that is
// unchanged is still dropped and created again when it uses a column Diff
// drops or retypes, a table Diff drops (changedColumns), or a view or
// function Diff drops: PostgreSQL refuses those changes while it exists. A
// function whose only change is whether PUBLIC may execute it gets a GRANT or
// REVOKE, and so does a view whose only change is whether PUBLIC may SELECT
// from it.
//
// Drops come dependents first and creates dependencies first, each otherwise
// in kind and name order. With opts.KeepExtra, a view or function only from
// has that would have to be dropped fails the diff. So does a function a
// table's default, constraint, index or trigger calls that would have to be
// dropped (PostgreSQL refuses) or created (functions come after every table
// change, too late for the table), and a view or function of to with
// something the model does not hold (Unmodeled), or one of from with it that
// would have to be dropped and created again.
func diffViewsAndFunctions(from, to *Schema, opts Options) (drops, creates []Change, err error) {
	have, want := objects(from), objects(to)
	columns := changedColumns(from, to, opts)

	dropped := map[Use]bool{}
	for u, o := range have {
		if w, ok := want[u]; (!ok && !opts.KeepExtra) || (ok && !o.equal(w)) {
			dropped[u] = true
		}
	}
	// Rebuild what uses a dropped object or a retyped table, until nothing
	// more is added.
	for changed := true; changed; {
		changed = false
		for _, u := range sortedUses(have) {
			if dropped[u] {
				continue
			}
			for _, used := range have[u].uses() {
				if (used.Kind == UseTable && columns[used.Name][used.Column]) || (used.Kind != UseTable && dropped[used]) {
					if _, ok := want[u]; !ok {
						return nil, nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
							"%s %s, which the target schema does not have, uses %s",
							kindName(u.Kind), u.Name, describeChange(used, columns))
					}
					dropped[u] = true
					changed = true
					break
				}
			}
		}
	}

	created := map[Use]bool{}
	for u, w := range want {
		if o, ok := have[u]; !ok || !o.equal(w) || dropped[u] {
			created[u] = true
		}
	}

	// The diff cannot give an object what the model does not hold, whether it
	// creates the object or leaves it: to cannot declare any. An object it
	// creates again was dropped, losing what from's had.
	for _, u := range sortedUses(want) {
		if want[u].unmodeled() != "" {
			return nil, nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
				"%s %s of the target schema has %s, which schemadiff cannot create", kindName(u.Kind), u.Name, want[u].unmodeled())
		}
		if o, had := have[u]; had && created[u] && o.unmodeled() != "" {
			return nil, nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
				"%s %s has %s, which the diff would lose by dropping it to create it again; schemadiff does not support that",
				kindName(u.Kind), u.Name, o.unmodeled())
		}
	}
	if err := checkTableUses(from, dropped, "drops"); err != nil {
		return nil, nil, err
	}
	if err := checkTableUses(to, created, "creates"); err != nil {
		return nil, nil, err
	}

	dropOrder, err := order(dropped, func(u Use) []Use { return have[u].uses() }, true)
	if err != nil {
		return nil, nil, err
	}
	for _, u := range dropOrder {
		// A view or function that to does not have, or defines otherwise, may
		// break its readers: a view can lose a column, a function change its
		// result. One rebuilt unchanged cannot.
		w, kept := want[u]
		drops = append(drops, Change{Object: u.Name, SQL: dropSQL(have[u]), Breaking: !kept || !have[u].equal(w)})
	}
	createOrder, err := order(created, func(u Use) []Use { return want[u].uses() }, false)
	if err != nil {
		return nil, nil, err
	}
	for _, u := range createOrder {
		creates = append(creates, createSQL(want[u])...)
	}
	for _, u := range sortedUses(want) {
		w := want[u]
		if created[u] {
			continue
		}
		switch o := have[u]; {
		case w.view != nil && o.view.PublicSelect != w.view.PublicSelect:
			creates = append(creates, Change{Object: u.Name, SQL: publicSelectSQL(w.view.Name, w.view.PublicSelect)})
		case w.function != nil && o.function.PublicExecute != w.function.PublicExecute:
			creates = append(creates, Change{Object: u.Name, SQL: publicExecuteSQL(w.function)})
		}
	}
	return drops, creates, nil
}

// order returns the members of set in an order in which each comes before
// what it uses (dependentsFirst) or after it, otherwise in kind and name
// order. uses returns what a member uses; only uses within set constrain the
// order.
func order(set map[Use]bool, uses func(Use) []Use, dependentsFirst bool) ([]Use, error) {
	// before[u] are the members that must come before u.
	before := map[Use]map[Use]bool{}
	for u := range set {
		before[u] = map[Use]bool{}
	}
	for u := range set {
		for _, used := range uses(u) {
			if !set[used] || used == u {
				continue
			}
			if dependentsFirst {
				before[used][u] = true
			} else {
				before[u][used] = true
			}
		}
	}
	var out []Use
	for len(before) > 0 {
		var ready []Use
		for u, b := range before {
			if len(b) == 0 {
				ready = append(ready, u)
			}
		}
		if len(ready) == 0 {
			return nil, mterrors.New(mtrpcpb.Code_INTERNAL, "objects use each other in a cycle")
		}
		slices.SortFunc(ready, compareUses)
		for _, u := range ready {
			delete(before, u)
			for _, b := range before {
				delete(b, u)
			}
		}
		out = append(out, ready...)
	}
	return out, nil
}

// sortedUses returns the keys of objs in kind and name order.
func sortedUses(objs map[Use]*object) []Use {
	return slices.SortedFunc(maps.Keys(objs), compareUses)
}

func compareUses(a, b Use) int {
	return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Name, b.Name))
}

// checkTableUses fails when a table of s calls a function in set, which
// Diff drops or creates (verb).
func checkTableUses(s *Schema, set map[Use]bool, verb string) error {
	for _, name := range slices.Sorted(maps.Keys(s.Tables)) {
		for _, used := range s.Tables[name].Uses {
			if set[used] {
				return mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
					"table %s calls function %s in a default, constraint, index or trigger, and the diff %s that function, which schemadiff does not support",
					name, used.Name, verb)
			}
		}
	}
	return nil
}

// describeChange returns how an error names used and what Diff does to it.
func describeChange(used Use, changed map[string]map[string]bool) string {
	switch {
	case used.Kind != UseTable:
		return kindName(used.Kind) + " " + used.Name + ", which the diff drops"
	case changed[used.Name][""]:
		return "table " + used.Name + ", which the diff drops"
	default:
		return "column " + used.Name + "." + used.Column + ", which the diff drops or retypes"
	}
}

// kindName returns how an error names an object of kind k.
func kindName(k UseKind) string {
	switch k {
	case UseTable:
		return "table"
	case UseView:
		return "view"
	case UseType:
		return "type"
	}
	return "function"
}

// dropSQL returns the statement that drops o.
func dropSQL(o *object) string {
	if o.view != nil {
		return "DROP VIEW " + quote(o.view.Name)
	}
	return "DROP " + o.function.routine() + " " + functionRef(o.function)
}

// createSQL returns the statements that create o: a view that PUBLIC may
// SELECT from is followed by the GRANT, and a function that PUBLIC may not
// execute by the REVOKE.
func createSQL(o *object) []Change {
	if o.view != nil {
		changes := []Change{{Object: o.use.Name, SQL: "CREATE VIEW " + quote(o.view.Name) + " AS " + o.view.Query}}
		if o.view.PublicSelect {
			changes = append(changes, Change{Object: o.use.Name, SQL: publicSelectSQL(o.view.Name, true)})
		}
		return changes
	}
	changes := []Change{{Object: o.use.Name, SQL: o.function.Definition}}
	if !o.function.PublicExecute {
		changes = append(changes, Change{Object: o.use.Name, SQL: publicExecuteSQL(o.function)})
	}
	return changes
}

// publicExecuteSQL returns the GRANT or REVOKE that gives PUBLIC the
// EXECUTE privilege on f that f.PublicExecute says it has.
func publicExecuteSQL(f *Function) string {
	if f.PublicExecute {
		return "GRANT EXECUTE ON " + f.routine() + " " + functionRef(f) + " TO PUBLIC"
	}
	return "REVOKE EXECUTE ON " + f.routine() + " " + functionRef(f) + " FROM PUBLIC"
}

// functionRef returns how a statement names f: its quoted name and its
// identity arguments.
func functionRef(f *Function) string {
	return quote(f.Name) + "(" + f.Arguments + ")"
}
