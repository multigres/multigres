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

package tableschema

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

func columnsResult(names ...string) *sqltypes.Result {
	rows := make([][]any, len(names))
	for i, n := range names {
		rows[i] = []any{n}
	}
	return mock.MakeQueryResult([]string{"attname"}, rows)
}

var columnNamesPattern = "^" + regexp.QuoteMeta(ColumnNamesSQL) + "$"

var want = []Column{
	{Name: "quorum_commit_lsn", Type: "pg_lsn"},
	{Name: "quorum_commit_ts", Type: "TIMESTAMPTZ"},
}

func TestMissingColumns(t *testing.T) {
	original := []string{"shard_id", "leader_id", "ts"}

	tests := []struct {
		name    string
		columns []string
		want    []Column
	}{
		{name: "original table", columns: original, want: want},
		{name: "one column added", columns: append([]string{"quorum_commit_lsn"}, original...), want: want[1:]},
		{name: "current table", columns: append([]string{"quorum_commit_lsn", "quorum_commit_ts"}, original...), want: nil},
		{name: "table absent", columns: nil, want: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qs := mock.NewQueryService()
			qs.AddQueryPatternOnce(columnNamesPattern, columnsResult(tt.columns...))
			got, err := MissingColumns(t.Context(), qs, "multigres", "heartbeat", want)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}

	t.Run("a failed read", func(t *testing.T) {
		qs := mock.NewQueryService()
		qs.AddQueryPatternOnceWithError(columnNamesPattern, errors.New("connection reset"))
		_, err := MissingColumns(t.Context(), qs, "multigres", "heartbeat", want)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "connection reset")
	})
}

// AddMissingColumns runs a transaction only when a column is missing. Where only the read is
// registered, a passing call proves nothing else ran: the mock fails any other statement.
func TestAddMissingColumns(t *testing.T) {
	current := columnsResult("shard_id", "leader_id", "ts", "quorum_commit_lsn", "quorum_commit_ts")
	original := columnsResult("shard_id", "leader_id", "ts")
	setLockTimeout := "^" + regexp.QuoteMeta("SET LOCAL lock_timeout = '"+lockTimeout+"'") + "$"

	t.Run("current table only reads", func(t *testing.T) {
		qs := mock.NewQueryService()
		qs.AddQueryPatternOnce(columnNamesPattern, current)
		require.NoError(t, AddMissingColumns(t.Context(), qs, "multigres", "heartbeat", want))
		assert.NoError(t, qs.ExpectationsWereMet())
	})

	t.Run("original table gets both columns", func(t *testing.T) {
		qs := mock.NewQueryService()
		qs.AddQueryPatternOnce(columnNamesPattern, original)
		qs.AddQueryPatternOnce(setLockTimeout, mock.MakeQueryResult(nil, nil))
		qs.AddQueryPatternOnce("ADD COLUMN IF NOT EXISTS quorum_commit_lsn pg_lsn$", mock.MakeQueryResult(nil, nil))
		qs.AddQueryPatternOnce("ADD COLUMN IF NOT EXISTS quorum_commit_ts TIMESTAMPTZ$", mock.MakeQueryResult(nil, nil))
		require.NoError(t, AddMissingColumns(t.Context(), qs, "multigres", "heartbeat", want))
		assert.NoError(t, qs.ExpectationsWereMet())
	})

	t.Run("only the missing column is added", func(t *testing.T) {
		qs := mock.NewQueryService()
		qs.AddQueryPatternOnce(columnNamesPattern, columnsResult("shard_id", "leader_id", "ts", "quorum_commit_lsn"))
		qs.AddQueryPatternOnce(setLockTimeout, mock.MakeQueryResult(nil, nil))
		qs.AddQueryPatternOnce("ADD COLUMN IF NOT EXISTS quorum_commit_ts TIMESTAMPTZ$", mock.MakeQueryResult(nil, nil))
		require.NoError(t, AddMissingColumns(t.Context(), qs, "multigres", "heartbeat", want))
		assert.NoError(t, qs.ExpectationsWereMet())
	})

	t.Run("a failed ALTER fails the upgrade", func(t *testing.T) {
		qs := mock.NewQueryService()
		qs.AddQueryPatternOnce(columnNamesPattern, original)
		qs.AddQueryPatternOnce(setLockTimeout, mock.MakeQueryResult(nil, nil))
		qs.AddQueryPatternOnceWithError("ADD COLUMN IF NOT EXISTS quorum_commit_lsn", errors.New("lock timeout"))
		err := AddMissingColumns(t.Context(), qs, "multigres", "heartbeat", want)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to add column quorum_commit_lsn")
	})

	t.Run("a failed read fails the upgrade", func(t *testing.T) {
		qs := mock.NewQueryService()
		qs.AddQueryPatternOnceWithError(columnNamesPattern, errors.New("connection reset"))
		require.Error(t, AddMissingColumns(t.Context(), qs, "multigres", "heartbeat", want))
	})
}

// Each failing step of the upgrade fails it, and a transaction that was begun is rolled back.
func TestAddMissingColumnsFailures(t *testing.T) {
	original := columnsResult("shard_id", "leader_id", "ts")
	setLockTimeout := "^" + regexp.QuoteMeta("SET LOCAL lock_timeout = '"+lockTimeout+"'") + "$"
	ok := mock.MakeQueryResult(nil, nil)

	t.Run("beginning the transaction", func(t *testing.T) {
		qs := mock.NewQueryService()
		qs.AddQueryPatternOnce(columnNamesPattern, original)
		qs.SetBeginError(errors.New("no connection"))
		err := AddMissingColumns(t.Context(), qs, "multigres", "heartbeat", want)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to begin the upgrade of multigres.heartbeat")
	})

	t.Run("setting the lock timeout", func(t *testing.T) {
		qs := mock.NewQueryService()
		qs.AddQueryPatternOnce(columnNamesPattern, original)
		qs.AddQueryPatternOnceWithError(setLockTimeout, errors.New("syntax error"))
		qs.AddQueryPatternOnce("^ROLLBACK$", ok)
		err := AddMissingColumns(t.Context(), qs, "multigres", "heartbeat", want)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to set the lock timeout")
		assert.NoError(t, qs.ExpectationsWereMet(), "the transaction is rolled back")
	})

	t.Run("the second column fails after the first was added", func(t *testing.T) {
		qs := mock.NewQueryService()
		qs.AddQueryPatternOnce(columnNamesPattern, original)
		qs.AddQueryPatternOnce(setLockTimeout, ok)
		qs.AddQueryPatternOnce("ADD COLUMN IF NOT EXISTS quorum_commit_lsn pg_lsn$", ok)
		qs.AddQueryPatternOnceWithError("ADD COLUMN IF NOT EXISTS quorum_commit_ts TIMESTAMPTZ$", errors.New("lock timeout"))
		qs.AddQueryPatternOnce("^ROLLBACK$", ok)
		err := AddMissingColumns(t.Context(), qs, "multigres", "heartbeat", want)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to add column quorum_commit_ts")
		assert.NoError(t, qs.ExpectationsWereMet(), "the first ALTER is rolled back with the transaction")
	})

	t.Run("committing", func(t *testing.T) {
		qs := mock.NewQueryService()
		qs.AddQueryPatternOnce(columnNamesPattern, original)
		qs.AddQueryPatternOnce(setLockTimeout, ok)
		qs.AddQueryPatternOnce("ADD COLUMN IF NOT EXISTS quorum_commit_lsn pg_lsn$", ok)
		qs.AddQueryPatternOnce("ADD COLUMN IF NOT EXISTS quorum_commit_ts TIMESTAMPTZ$", ok)
		qs.AddQueryPatternOnceWithError("^COMMIT$", errors.New("connection reset"))
		err := AddMissingColumns(t.Context(), qs, "multigres", "heartbeat", want)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to commit the upgrade of multigres.heartbeat")
	})
}

// A row without the column name fails the read instead of being skipped.
func TestMissingColumnsUnscannableRow(t *testing.T) {
	qs := mock.NewQueryService()
	qs.AddQueryPatternOnce(columnNamesPattern, &sqltypes.Result{Rows: []*sqltypes.Row{{}}})
	_, err := MissingColumns(t.Context(), qs, "multigres", "heartbeat", want)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to read the columns of multigres.heartbeat")
}

// Schema, table and column names that need quoting are quoted in the ALTER.
func TestAddMissingColumnsQuotesNames(t *testing.T) {
	qs := mock.NewQueryService()
	qs.AddQueryPatternOnce(columnNamesPattern, columnsResult("shard_id"))
	qs.AddQueryPatternOnce("^"+regexp.QuoteMeta("SET LOCAL lock_timeout = '"+lockTimeout+"'")+"$", mock.MakeQueryResult(nil, nil))
	qs.AddQueryPatternOnce("^"+regexp.QuoteMeta(`ALTER TABLE "my schema"."Heartbeat" ADD COLUMN IF NOT EXISTS "Quorum" text`)+"$", mock.MakeQueryResult(nil, nil))
	require.NoError(t, AddMissingColumns(t.Context(), qs, "my schema", "Heartbeat", []Column{{Name: "Quorum", Type: "text"}}))
	assert.NoError(t, qs.ExpectationsWereMet())
}

// argsRecorder records the arguments of the column read.
type argsRecorder struct {
	executor.InternalQueryService
	args []any
}

func (r *argsRecorder) QueryAdminArgs(ctx context.Context, query string, args ...any) (*sqltypes.Result, error) {
	r.args = args
	return r.InternalQueryService.QueryAdminArgs(ctx, query, args...)
}

// TestColumnReadQuotesNamesOnce: the qualified name is built in Go, with each part quoted
// once, whether MissingColumns is called directly or through AddMissingColumns, so a name
// that needs quoting is not quoted twice and the table is still found.
func TestColumnReadQuotesNamesOnce(t *testing.T) {
	read := func(call func(qs executor.InternalQueryService) error) []any {
		mockQS := mock.NewQueryService()
		mockQS.AddQueryPatternOnce(columnNamesPattern, columnsResult("shard_id", "Quorum"))
		rec := &argsRecorder{InternalQueryService: mockQS}
		require.NoError(t, call(rec))
		return rec.args
	}
	columns := []Column{{Name: "Quorum", Type: "text"}}

	assert.Equal(t, []any{`"my schema"."Heartbeat"`}, read(func(qs executor.InternalQueryService) error {
		_, err := MissingColumns(t.Context(), qs, "my schema", "Heartbeat", columns)
		return err
	}))
	assert.Equal(t, []any{`"my schema"."Heartbeat"`}, read(func(qs executor.InternalQueryService) error {
		return AddMissingColumns(t.Context(), qs, "my schema", "Heartbeat", columns)
	}))
	assert.Equal(t, []any{"multigres.migration"}, read(func(qs executor.InternalQueryService) error {
		_, err := MissingColumns(t.Context(), qs, "multigres", "migration", columns)
		return err
	}))
}
