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

package dtxstore

import (
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/dtx"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

var testGID = dtx.GID{CoordinatorShardID: 42, TxnID: uuid.MustParse("3f9c2a1e-7b4d-4c8e-9a51-0d2e6f8b1c47")}

const testGIDText = "multigres:42:3f9c2a1e-7b4d-4c8e-9a51-0d2e6f8b1c47"

func shardRef(db, tg, shard string) *clustermetadatapb.ShardRef {
	return &clustermetadatapb.ShardRef{Database: db, TableGroup: tg, Shard: shard}
}

func pattern(sql string) string { return "^" + regexp.QuoteMeta(sql) + "$" }

func TestEnsureSchema(t *testing.T) {
	t.Run("creates a missing table", func(t *testing.T) {
		m := mock.NewQueryService()
		m.AddQueryPattern(pattern(TableExistsSQL), mock.MakeQueryResult([]string{"exists"}, [][]any{{"f"}}))
		created := false
		m.AddQueryPatternWithCallback(pattern(CreateTableSQL), mock.MakeQueryResult(nil, nil), func(string) { created = true })

		require.NoError(t, New(m).EnsureSchema(t.Context()))
		assert.True(t, created)
	})

	t.Run("writes nothing when the table exists", func(t *testing.T) {
		m := mock.NewQueryService()
		m.AddQueryPattern(pattern(TableExistsSQL), mock.MakeQueryResult([]string{"exists"}, [][]any{{"t"}}))
		// No pattern for CreateTableSQL: running it would fail the call.

		require.NoError(t, New(m).EnsureSchema(t.Context()))
	})

	t.Run("reports a failed check", func(t *testing.T) {
		m := mock.NewQueryService()
		m.AddQueryPatternWithError(pattern(TableExistsSQL), errors.New("connection refused"))

		err := New(m).EnsureSchema(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "connection refused")
	})
}

func TestInsert(t *testing.T) {
	participants := []*clustermetadatapb.ShardRef{
		shardRef("db", "tg1", "0-80"),
		shardRef("db", "tg1", "80-inf"),
		shardRef("db", "default", "0-inf"),
	}

	t.Run("sends the participants as parallel arrays in order", func(t *testing.T) {
		m := mock.NewQueryService()
		var gotArgs []any
		m.AddQueryPatternWithArgsCallback(pattern(insertSQL), mock.MakeQueryResult(nil, nil), func(_ string, args []any) { gotArgs = args })

		require.NoError(t, New(m).Insert(t.Context(), testGID, participants))
		assert.Equal(t, []any{
			testGIDText,
			[]string{"db", "db", "db"},
			[]string{"tg1", "tg1", "default"},
			[]string{"0-80", "80-inf", "0-inf"},
		}, gotArgs)
	})

	t.Run("reports a failed insert", func(t *testing.T) {
		m := mock.NewQueryService()
		m.AddQueryPatternWithError(pattern(insertSQL), errors.New("duplicate key value violates unique constraint"))

		err := New(m).Insert(t.Context(), testGID, participants)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "duplicate key")
		assert.Contains(t, err.Error(), testGIDText)
	})

	t.Run("rejects invalid participants without a query", func(t *testing.T) {
		for name, ps := range map[string][]*clustermetadatapb.ShardRef{
			"none":           nil,
			"nil entry":      {shardRef("db", "tg", "0-inf"), nil},
			"empty shard":    {shardRef("db", "tg", "")},
			"empty tg":       {shardRef("db", "", "0-inf")},
			"empty database": {shardRef("", "tg", "0-inf")},
		} {
			t.Run(name, func(t *testing.T) {
				m := mock.NewQueryService() // no patterns: any query fails the test
				err := New(m).Insert(t.Context(), testGID, ps)
				require.Error(t, err)
				assert.Zero(t, m.AdminQueryCount())
			})
		}
	})
}

func TestDecide(t *testing.T) {
	stateResult := func(state string) *sqltypes.Result {
		return mock.MakeQueryResult([]string{"state"}, [][]any{{state}})
	}
	noRows := mock.MakeQueryResult([]string{"state"}, nil)

	tests := []struct {
		name       string
		to         State
		update     *sqltypes.Result // result of the compare-and-set
		reread     *sqltypes.Result // result of the second read; nil: not expected
		wantState  State
		wantErr    error
		errContain string
	}{
		{name: "commit wins", to: Committed, update: stateResult("COMMITTED"), wantState: Committed},
		{name: "abort wins", to: Aborted, update: stateResult("ABORTED"), wantState: Aborted},
		{name: "commit finds it already committed", to: Committed, update: noRows, reread: stateResult("COMMITTED"), wantState: Committed},
		{name: "commit finds it aborted", to: Committed, update: noRows, reread: stateResult("ABORTED"), wantState: Aborted},
		{name: "abort finds it committed", to: Aborted, update: noRows, reread: stateResult("COMMITTED"), wantState: Committed},
		{name: "record gone", to: Committed, update: noRows, reread: noRows, wantErr: ErrNotFound},
		{name: "still preparing is an error", to: Committed, update: noRows, reread: stateResult("PREPARING"), errContain: "still PREPARING"},
		{name: "unknown state is an error", to: Aborted, update: noRows, reread: stateResult("WEIRD"), errContain: "unknown state"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := mock.NewQueryService()
			var updateArgs []any
			m.AddQueryPatternWithArgsCallback(pattern(decideSQL), tt.update, func(_ string, args []any) { updateArgs = args })
			if tt.reread != nil {
				m.AddQueryPattern(pattern(readStateSQL), tt.reread)
			}

			state, err := New(m).Decide(t.Context(), testGID, tt.to)
			assert.Equal(t, []any{testGIDText, string(tt.to)}, updateArgs)
			switch {
			case tt.wantErr != nil:
				assert.ErrorIs(t, err, tt.wantErr)
			case tt.errContain != "":
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errContain)
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.wantState, state)
			}
		})
	}
}

func TestDecideRejectsInvalidTarget(t *testing.T) {
	for _, to := range []State{Preparing, "", "committed"} {
		m := mock.NewQueryService()
		_, err := New(m).Decide(t.Context(), testGID, to)
		require.Error(t, err, "Decide(%q)", to)
		assert.Zero(t, m.AdminQueryCount())
	}
}

func TestDecideReportsFailedQueries(t *testing.T) {
	t.Run("compare-and-set", func(t *testing.T) {
		m := mock.NewQueryService()
		m.AddQueryPatternWithError(pattern(decideSQL), errors.New("connection reset"))
		_, err := New(m).Decide(t.Context(), testGID, Committed)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "connection reset")
	})
	t.Run("re-read", func(t *testing.T) {
		m := mock.NewQueryService()
		m.AddQueryPattern(pattern(decideSQL), mock.MakeQueryResult([]string{"state"}, nil))
		m.AddQueryPatternWithError(pattern(readStateSQL), errors.New("connection reset"))
		_, err := New(m).Decide(t.Context(), testGID, Committed)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "connection reset")
	})
}

func TestGet(t *testing.T) {
	cols := []string{"state", "created_at", "database", "table_group", "shard"}

	t.Run("reads the record with participants in order", func(t *testing.T) {
		m := mock.NewQueryService()
		var gotArgs []any
		m.AddQueryPatternWithArgsCallback(pattern(getSQL), mock.MakeQueryResult(cols, [][]any{
			{"COMMITTED", "2026-12-21 10:11:12.5", "db", "tg1", "80-inf"},
			{"COMMITTED", "2026-12-21 10:11:12.5", "db", "tg1", "0-80"},
		}), func(_ string, args []any) { gotArgs = args })

		rec, err := New(m).Get(t.Context(), testGID)
		require.NoError(t, err)
		assert.Equal(t, []any{testGIDText}, gotArgs)
		assert.Equal(t, testGID, rec.GID)
		assert.Equal(t, Committed, rec.State)
		assert.True(t, rec.CreatedAt.Equal(time.Date(2026, 12, 21, 10, 11, 12, 500_000_000, time.UTC)), "created_at %v", rec.CreatedAt)
		require.Len(t, rec.Participants, 2)
		assert.True(t, proto.Equal(shardRef("db", "tg1", "80-inf"), rec.Participants[0]))
		assert.True(t, proto.Equal(shardRef("db", "tg1", "0-80"), rec.Participants[1]))
	})

	t.Run("no record", func(t *testing.T) {
		m := mock.NewQueryService()
		m.AddQueryPattern(pattern(getSQL), mock.MakeQueryResult(cols, nil))

		_, err := New(m).Get(t.Context(), testGID)
		assert.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("unknown state", func(t *testing.T) {
		m := mock.NewQueryService()
		m.AddQueryPattern(pattern(getSQL), mock.MakeQueryResult(cols, [][]any{
			{"DONE", "2026-12-21 10:11:12", "db", "tg1", "0-80"},
		}))

		_, err := New(m).Get(t.Context(), testGID)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown state")
	})
}

func TestDelete(t *testing.T) {
	t.Run("deletes a record in the expected state", func(t *testing.T) {
		m := mock.NewQueryService()
		var gotArgs []any
		m.AddQueryPatternWithArgsCallback(pattern(deleteSQL), mock.MakeQueryResult([]string{"gid"}, [][]any{{testGIDText}}),
			func(_ string, args []any) { gotArgs = args })

		deleted, err := New(m).Delete(t.Context(), testGID, Aborted)
		require.NoError(t, err)
		assert.True(t, deleted)
		assert.Equal(t, []any{testGIDText, "ABORTED"}, gotArgs)
	})

	t.Run("nothing to delete", func(t *testing.T) {
		m := mock.NewQueryService()
		m.AddQueryPattern(pattern(deleteSQL), mock.MakeQueryResult([]string{"gid"}, nil))

		deleted, err := New(m).Delete(t.Context(), testGID, Committed)
		require.NoError(t, err)
		assert.False(t, deleted)
	})

	t.Run("refuses to delete a PREPARING record", func(t *testing.T) {
		m := mock.NewQueryService()
		_, err := New(m).Delete(t.Context(), testGID, Preparing)
		require.Error(t, err)
		assert.Zero(t, m.AdminQueryCount())
	})
}
