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

// Package tableschema checks the columns of a table and adds the ones it lacks, for
// tables that an older release created without columns a newer release needs.
package tableschema

import (
	"context"
	"slices"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// Column is a column a release needs. Type is spliced into the ALTER as written, so it
// must be a constant, never input. A column added to an existing table must be nullable
// or have a default, so existing rows stay valid.
type Column struct {
	Name string
	Type string
}

// ColumnNamesSQL lists the columns of the table named by $1, a qualified name whose parts
// are already quoted where they need it (see qualifiedName). It returns no rows where the
// table does not exist. The table is named with to_regclass, not a ::regclass cast: a cast
// of a constant is resolved while the statement is planned and raises for a missing table.
const ColumnNamesSQL = `SELECT attname FROM pg_attribute
	WHERE attrelid = to_regclass($1)
		AND attnum > 0 AND NOT attisdropped`

// lockTimeout bounds the wait for the table lock the ALTER needs.
const lockTimeout = "1s"

// qualifiedName is the table's name as SQL, with each part quoted where it needs it.
func qualifiedName(schema, table string) string {
	return ast.QuoteIdentifier(schema) + "." + ast.QuoteIdentifier(table)
}

// MissingColumns returns the columns of want that the table lacks, in the order of want.
// It returns none where the table does not exist: there is nothing to add them to.
func MissingColumns(ctx context.Context, qs executor.InternalQueryService, schema, table string, want []Column) ([]Column, error) {
	qualified := qualifiedName(schema, table)
	res, err := qs.QueryAdminArgs(ctx, ColumnNamesSQL, qualified)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read the columns of "+qualified)
	}
	if len(res.Rows) == 0 {
		return nil, nil
	}

	present := make([]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		var name string
		if err := executor.ScanRow(row, &name); err != nil {
			return nil, mterrors.Wrap(err, "failed to read the columns of "+qualified)
		}
		present = append(present, name)
	}

	var missing []Column
	for _, col := range want {
		if !slices.Contains(present, col.Name) {
			missing = append(missing, col)
		}
	}
	return missing, nil
}

// AddColumnSQL is the statement that adds col to the table. It does not check whether the
// column is already there: the caller must do that.
func AddColumnSQL(schema, table string, col Column) string {
	return "ALTER TABLE " + qualifiedName(schema, table) + " ADD COLUMN IF NOT EXISTS " + ast.QuoteIdentifier(col.Name) + " " + col.Type
}

// AddColumnsSQL is the AddColumnSQL statement for each of cols. A caller that compares the
// schema it last ensured uses it to see a change when a column is added to cols.
func AddColumnsSQL(schema, table string, cols []Column) []string {
	out := make([]string, len(cols))
	for i, col := range cols {
		out[i] = AddColumnSQL(schema, table, col)
	}
	return out
}

// addSQLColumn adds a column to a table in tx, so it runs under the transaction's lock timeout.
func addSQLColumn(ctx context.Context, tx executor.InternalTx, schema, table string, col Column) error {
	if _, err := tx.Query(ctx, AddColumnSQL(schema, table, col)); err != nil {
		return mterrors.Wrap(err, "failed to add column "+col.Name+" to "+qualifiedName(schema, table))
	}
	return nil
}

// AddMissingColumns adds the columns of want that the table lacks. It writes nothing when
// none are missing, because ALTER TABLE takes an ACCESS EXCLUSIVE lock even when
// ADD COLUMN IF NOT EXISTS changes nothing. The ALTER gives up after lockTimeout waiting for
// that lock instead of queueing every reader of the table behind it.
func AddMissingColumns(ctx context.Context, qs executor.InternalQueryService, schema, table string, want []Column) error {
	qualified := qualifiedName(schema, table)
	missing, err := MissingColumns(ctx, qs, schema, table, want)
	if err != nil || len(missing) == 0 {
		return err
	}
	tx, err := qs.BeginAdmin(ctx)
	if err != nil {
		return mterrors.Wrap(err, "failed to begin the upgrade of "+qualified)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Query(ctx, "SET LOCAL lock_timeout = '"+lockTimeout+"'"); err != nil {
		return mterrors.Wrap(err, "failed to set the lock timeout for the upgrade of "+qualified)
	}
	for _, col := range missing {
		if err := addSQLColumn(ctx, tx, schema, table, col); err != nil {
			return err
		}
	}
	return mterrors.Wrap(tx.Commit(ctx), "failed to commit the upgrade of "+qualified)
}
