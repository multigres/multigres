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

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// declaredSavepoint is the savepoint IntrospectDeclared rolls back to.
const declaredSavepoint = "schemadiff_declared"

// IntrospectDeclared returns the schema that script, DDL for schema,
// declares. It runs script, requalified from schema into scratch (see
// Requalify), into scratch, which it creates, and introspects scratch. It
// does so under a savepoint of q's transaction, and rolls back to the
// savepoint before it returns, so that it leaves nothing behind whether it
// succeeds or fails, and leaves the transaction usable after a failure. q
// must run its queries in one open transaction, as for Introspect, and
// scratch must not exist.
func IntrospectDeclared(ctx context.Context, q Querier, script, schema, scratch string) (_ *Schema, err error) {
	stmts, err := Requalify(script, schema, scratch)
	if err != nil {
		return nil, err
	}
	if _, err := q.QueryArgs(ctx, "SAVEPOINT "+declaredSavepoint); err != nil {
		return nil, mterrors.Wrap(err, "failed to set a savepoint for the declared schema")
	}
	defer func() {
		_, rollbackErr := q.QueryArgs(ctx, "ROLLBACK TO SAVEPOINT "+declaredSavepoint)
		if rollbackErr == nil {
			_, rollbackErr = q.QueryArgs(ctx, "RELEASE SAVEPOINT "+declaredSavepoint)
		}
		if rollbackErr != nil && err == nil {
			err = mterrors.Wrap(rollbackErr, "failed to roll back the declared schema")
		}
	}()

	if _, err := q.QueryArgs(ctx, "CREATE SCHEMA "+quote(scratch)); err != nil {
		return nil, mterrors.Wrapf(err, "failed to create schema %s for the declared schema", scratch)
	}
	for i, stmt := range stmts {
		if _, err := q.QueryArgs(ctx, stmt); err != nil {
			return nil, mterrors.Wrapf(err, "failed to run statement %d of the declared schema", i+1)
		}
	}
	return Introspect(ctx, q, scratch)
}

// Converge brings schema to what script, DDL for schema, declares, in q's
// transaction, which the caller owns and commits, and returns the statements
// it applied: none when schema already has what script declares. It
// introspects what script declares (IntrospectDeclared, in scratch) and
// schema, applies the Diff between them, and fails unless schema then diffs
// to nothing against the declaration. The tables, views and functions only
// schema has are kept (Options.KeepExtra).
//
// The statements run with the search_path set to schema alone, which
// Converge sets back before it returns. q must run its queries in one open
// transaction, as for Introspect, and scratch must not exist.
func Converge(ctx context.Context, q Querier, schema, script, scratch string) ([]Change, error) {
	declared, err := IntrospectDeclared(ctx, q, script, schema, scratch)
	if err != nil {
		return nil, err
	}
	live, err := Introspect(ctx, q, schema)
	if err != nil {
		return nil, err
	}
	opts := Options{KeepExtra: true}
	changes, err := Diff(live, declared, opts)
	if err != nil || len(changes) == 0 {
		return nil, err
	}
	if err := apply(ctx, q, schema, changes); err != nil {
		return nil, err
	}

	// A diff that leaves something different is a bug in the model or the
	// diff: fail rather than commit a schema that does not match.
	after, err := Introspect(ctx, q, schema)
	if err != nil {
		return nil, err
	}
	again, err := Diff(after, declared, opts)
	if err != nil {
		return nil, err
	}
	if len(again) > 0 {
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL,
			"schema %s does not match its declaration after the diff was applied; %d statements remain, the first: %s",
			schema, len(again), again[0].SQL)
	}
	return changes, nil
}

// apply runs changes in q's transaction with the search_path set to schema
// alone, as their unqualified names need, and sets it back.
func apply(ctx context.Context, q Querier, schema string, changes []Change) (err error) {
	restore, err := setSearchPath(ctx, q, schema)
	if err != nil {
		return err
	}
	defer func() {
		if restoreErr := restore(); restoreErr != nil && err == nil {
			err = restoreErr
		}
	}()
	for _, c := range changes {
		if _, err := q.QueryArgs(ctx, c.SQL); err != nil {
			return mterrors.Wrapf(err, "failed to apply a change to %s", c.Object)
		}
	}
	return nil
}
