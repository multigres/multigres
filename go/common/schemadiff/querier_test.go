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
	"errors"
	"strings"

	"github.com/multigres/multigres/go/common/sqltypes"
)

// The search_path queries setSearchPath runs.
const (
	readSearchPathSQL    = "SELECT pg_catalog.current_setting('search_path')"
	setSearchPathSQL     = "SELECT pg_catalog.set_config('search_path', pg_catalog.quote_ident($1), true)"
	restoreSearchPathSQL = "SELECT pg_catalog.set_config('search_path', $1, true)"
)

// fakeQuerier answers the queries of Introspect, IntrospectDeclared, Converge
// and apply without a database, and fails the one its fault names. It keeps a
// search_path the set_config queries change, as one transaction would, and
// answers selectSchemaSQL for a schema from schemas.
type fakeQuerier struct {
	searchPath string
	// noHold makes a set of the search_path not hold for the next query, as
	// when each query runs in a transaction of its own.
	noHold bool
	// schemas is the selectSchemaSQL rows for a schema, one entry per call
	// in order; the last entry answers every later call.
	schemas map[string][][][]string
	calls   map[string]int
	fault   fault
	queries []string
}

// fault picks the at'th query (from 1) whose text contains query, and makes it
// fail with err, or, with err nil, answer no rows.
type fault struct {
	query string
	at    int
	err   error
	seen  int
}

// errFake is the error a fault returns.
var errFake = errors.New("fake failure")

func newFakeQuerier(f fault) *fakeQuerier {
	if f.at == 0 {
		f.at = 1
	}
	return &fakeQuerier{searchPath: `"$user", public`, schemas: map[string][][][]string{}, calls: map[string]int{}, fault: f}
}

func (q *fakeQuerier) QueryArgs(_ context.Context, query string, args ...any) (*sqltypes.Result, error) {
	q.queries = append(q.queries, query)
	if q.fault.query != "" && strings.Contains(query, q.fault.query) {
		q.fault.seen++
		if q.fault.seen == q.fault.at {
			if q.fault.err != nil {
				return nil, q.fault.err
			}
			return &sqltypes.Result{}, nil
		}
	}
	switch query {
	case readSearchPathSQL:
		return oneValue(q.searchPath), nil
	case setSearchPathSQL:
		if !q.noHold {
			q.searchPath = args[0].(string)
		}
		return oneValue(args[0].(string)), nil
	case restoreSearchPathSQL:
		q.searchPath = args[0].(string)
		return oneValue(q.searchPath), nil
	case selectSchemaSQL:
		schema := args[0].(string)
		answers := q.schemas[schema]
		n := q.calls[schema]
		q.calls[schema]++
		if len(answers) == 0 {
			return &sqltypes.Result{}, nil
		}
		rows := answers[min(n, len(answers)-1)]
		res := &sqltypes.Result{}
		for _, r := range rows {
			row := &sqltypes.Row{}
			for _, v := range r {
				row.Values = append(row.Values, sqltypes.Value(v))
			}
			res.Rows = append(res.Rows, row)
		}
		return res, nil
	}
	return &sqltypes.Result{}, nil
}

// ran reports whether q ran a query whose text contains part.
func (q *fakeQuerier) ran(part string) bool {
	for _, query := range q.queries {
		if strings.Contains(query, part) {
			return true
		}
	}
	return false
}

func oneValue(v string) *sqltypes.Result {
	return &sqltypes.Result{Rows: []*sqltypes.Row{{Values: []sqltypes.Value{sqltypes.Value(v)}}}}
}

// tableRow is the selectSchemaSQL row of a table with no columns.
func tableRow(name string) []string {
	return []string{rowTable, name, "", name, "r", "", "", "", "", ""}
}

// serialColumnRow is the selectSchemaSQL row of a serial bigint column whose
// sequence, ids, was created and owned by hand, which Diff cannot create.
func serialColumnRow(table, name string) []string {
	return []string{rowColumn, table, "", name, "bigint", "true", "", "", "nextval('ids'::regclass)", "true"}
}
