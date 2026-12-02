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

// uses returns what o uses.
func (o *object) uses() []Use {
	if o.view != nil {
		return o.view.Uses
	}
	return o.function.Uses
}

// equal reports whether o and other define the same view or function. A
// function's PublicExecute is not compared: a change to it alone is a GRANT
// or REVOKE, not a rebuild.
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

// retypedTables returns the tables of from that Diff drops, or of which it
// drops a column or changes a column's type: the changes PostgreSQL refuses
// while a view or function uses the table.
func retypedTables(from, to *Schema, opts Options) map[string]bool {
	retyped := map[string]bool{}
	for name, have := range from.Tables {
		want, ok := to.Tables[name]
		if !ok {
			retyped[name] = !opts.KeepExtra
			continue
		}
		for _, col := range have.Columns {
			if c := want.column(col.Name); c == nil || c.Type != col.Type {
				retyped[name] = true
			}
		}
	}
	return retyped
}

// diffViewsAndFunctions returns the statements that drop and those that
// create the views and functions of a diff. A view or function is dropped
// when to does not have it (unless opts.KeepExtra) or defines it otherwise,
// and created when from does not have it or defines it otherwise. One that is
// unchanged is still dropped and created again when it uses a table whose
// columns Diff drops or retypes (retypedTables), or a view or function Diff
// drops: PostgreSQL refuses those changes while it exists. A function whose
// only change is whether PUBLIC may execute it gets a GRANT or REVOKE.
//
// Drops come dependents first and creates dependencies first, each otherwise
// in kind and name order. With opts.KeepExtra, a view or function only from
// has that would have to be dropped fails the diff.
func diffViewsAndFunctions(from, to *Schema, opts Options) (drops, creates []Change, err error) {
	have, want := objects(from), objects(to)
	retyped := retypedTables(from, to, opts)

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
				if (used.Kind == UseTable && retyped[used.Name]) || (used.Kind != UseTable && dropped[used]) {
					if _, ok := want[u]; !ok {
						return nil, nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
							"%s %s, which the target schema does not have, uses %s, which changes",
							kindName(u.Kind), u.Name, used.Name)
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

	dropOrder, err := order(have, dropped, true)
	if err != nil {
		return nil, nil, err
	}
	for _, u := range dropOrder {
		_, kept := want[u]
		drops = append(drops, Change{Object: u.Name, SQL: dropSQL(have[u]), Breaking: !kept})
	}
	createOrder, err := order(want, created, false)
	if err != nil {
		return nil, nil, err
	}
	for _, u := range createOrder {
		creates = append(creates, createSQL(want[u])...)
	}
	for _, u := range sortedUses(want) {
		w := want[u]
		if created[u] || w.function == nil {
			continue
		}
		if o := have[u]; o.function.PublicExecute != w.function.PublicExecute {
			creates = append(creates, Change{Object: u.Name, SQL: publicExecuteSQL(w.function)})
		}
	}
	return drops, creates, nil
}

// order returns the members of set in an order in which each comes before
// what it uses (dependentsFirst) or after it, otherwise in kind and name
// order. Only uses within set constrain it.
func order(objs map[Use]*object, set map[Use]bool, dependentsFirst bool) ([]Use, error) {
	// before[u] are the members that must come before u.
	before := map[Use]map[Use]bool{}
	for u := range set {
		before[u] = map[Use]bool{}
	}
	for u := range set {
		for _, used := range objs[u].uses() {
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
			return nil, mterrors.New(mtrpcpb.Code_INTERNAL, "views and functions use each other in a cycle")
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

// kindName returns how an error names a view or function of kind k.
func kindName(k UseKind) string {
	if k == UseView {
		return "view"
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

// createSQL returns the statements that create o: a function that PUBLIC
// may not execute is followed by the REVOKE.
func createSQL(o *object) []Change {
	if o.view != nil {
		return []Change{{Object: o.use.Name, SQL: "CREATE VIEW " + quote(o.view.Name) + " AS " + o.view.Query}}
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
