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
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// diffTypes returns the statements that turn the composite types of from
// into those of to: a CREATE TYPE for each type only to has, dependencies
// first and otherwise in name order, then an ALTER TYPE ... ADD ATTRIBUTE for
// each attribute that to's type has after the last attribute of from's, in
// type name and attribute order.
//
// Those are the only type changes it makes. It fails on a type only from
// has, unless opts.KeepExtra leaves it in place, and on a type of both whose
// attributes in from are not the first attributes of to's, by name and type
// in order: an attribute dropped, retyped, renamed or added before another.
// Such a change is a numbered migration's, since it can break or rewrite
// every table with a column of the type. It also fails on a type of to with
// an attribute of a table's or view's row type: types are created before any
// table or view, and PostgreSQL refuses to change such a table's columns.
func diffTypes(from, to *Schema, opts Options) ([]Change, error) {
	for _, name := range slices.Sorted(maps.Keys(to.Types)) {
		for _, u := range to.Types[name].Uses {
			if u.Kind == UseTable || u.Kind == UseView {
				return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
					"type %s has an attribute of the row type of %s %s, which schemadiff does not support", name, kindName(u.Kind), u.Name)
			}
		}
	}
	if !opts.KeepExtra {
		for _, name := range slices.Sorted(maps.Keys(from.Types)) {
			if _, ok := to.Types[name]; !ok {
				return nil, mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
					"type %s, which the target schema does not have, would have to be dropped, which schemadiff does not support; drop it in a migration", name)
			}
		}
	}

	created := map[Use]bool{}
	var added []Change
	for _, name := range slices.Sorted(maps.Keys(to.Types)) {
		want := to.Types[name]
		have, ok := from.Types[name]
		if !ok {
			created[Use{Kind: UseType, Name: name}] = true
			continue
		}
		if err := checkAttributesKept(have, want); err != nil {
			return nil, err
		}
		for _, a := range want.Attributes[len(have.Attributes):] {
			added = append(added, Change{
				Object: name,
				SQL:    fmt.Sprintf("ALTER TYPE %s ADD ATTRIBUTE %s %s", quote(name), quote(a.Name), a.Type),
			})
		}
	}

	createOrder, err := order(created, func(u Use) []Use { return to.Types[u.Name].Uses }, false)
	if err != nil {
		return nil, err
	}
	changes := make([]Change, 0, len(createOrder)+len(added))
	for _, u := range createOrder {
		changes = append(changes, Change{Object: u.Name, SQL: createTypeSQL(to.Types[u.Name])})
	}
	return append(changes, added...), nil
}

// checkAttributesKept fails unless the attributes of have are the first
// attributes of want, by name and type in order.
func checkAttributesKept(have, want *Type) error {
	for i, a := range have.Attributes {
		if i >= len(want.Attributes) {
			return mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
				"type %s drops attribute %s, which schemadiff does not support; change the type in a migration", have.Name, a.Name)
		}
		w := want.Attributes[i]
		switch {
		case w.Name != a.Name:
			return mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
				"type %s has attribute %s where the target schema has %s, which schemadiff does not support; change the type in a migration",
				have.Name, a.Name, w.Name)
		case w.Type != a.Type:
			return mterrors.Errorf(mtrpcpb.Code_UNIMPLEMENTED,
				"type %s changes attribute %s from %s to %s, which schemadiff does not support; change the type in a migration",
				have.Name, a.Name, a.Type, w.Type)
		}
	}
	return nil
}

// createTypeSQL returns the CREATE TYPE of t.
func createTypeSQL(t *Type) string {
	attrs := make([]string, len(t.Attributes))
	for i, a := range t.Attributes {
		attrs[i] = "\t" + quote(a.Name) + " " + a.Type
	}
	if len(attrs) == 0 {
		return fmt.Sprintf("CREATE TYPE %s AS ()", quote(t.Name))
	}
	return fmt.Sprintf("CREATE TYPE %s AS (\n%s\n)", quote(t.Name), strings.Join(attrs, ",\n"))
}
