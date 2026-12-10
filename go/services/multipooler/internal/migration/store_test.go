// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package migration

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/shardref"
	"github.com/multigres/multigres/go/services/multipooler/internal/tableschema"
)

// fakeQS is an in-memory executor.InternalQueryService that records admin
// queries and returns a scripted result for the migration SELECT.
type fakeQS struct {
	selectResult  *sqltypes.Result
	journalResult *sqltypes.Result
	// scriptedResults maps an exact SQL string to the result QueryAdminArgs
	// returns for it; any query not in the map falls back to emptyResult() (0
	// rows), i.e. "not present" — the same shape a real pg_replication_slots miss
	// returns, so tests that want a 0-row result need not script anything.
	scriptedResults map[string]*sqltypes.Result
	// scriptedErrs maps an exact SQL string to the error QueryAdmin and
	// QueryAdminArgs return for it.
	scriptedErrs map[string]error
	// scriptedErrSeq maps an exact SQL string to a queue of errors returned on
	// successive QueryAdminArgs calls for that query: each call pops the front
	// error, and once the queue drains, later calls fall through to
	// scriptedErrs/scriptedResults. Models a retry loop that fails N times
	// before succeeding.
	scriptedErrSeq map[string][]error
	adminQueries   []string
	adminArgs      []qsArgCall
	// noQueryTextQueries records calls through QueryAdminNoQueryText, kept
	// separate from adminQueries so a test can assert a query ran through the
	// secret-safe path rather than the traced one.
	noQueryTextQueries []string
	tx                 *fakeTx
}

type qsArgCall struct {
	sql  string
	args []any
}

func emptyResult() *sqltypes.Result { return &sqltypes.Result{} }

func (f *fakeQS) QueryAdmin(_ context.Context, query string) (*sqltypes.Result, error) {
	f.adminQueries = append(f.adminQueries, query)
	if err, ok := f.scriptedErrs[query]; ok {
		return nil, err
	}
	if query == selectMigrationSQL && f.selectResult != nil {
		return f.selectResult, nil
	}
	if res, ok := f.scriptedResults[query]; ok {
		return res, nil
	}
	return emptyResult(), nil
}

// QueryAdminNoQueryText records into noQueryTextQueries, not adminQueries: a
// test asserting on adminQueries alone would otherwise miss that a query ran
// through the wrong (tracing) path, defeating the point of this fake.
func (f *fakeQS) QueryAdminNoQueryText(_ context.Context, query string) (*sqltypes.Result, error) {
	f.noQueryTextQueries = append(f.noQueryTextQueries, query)
	if res, ok := f.scriptedResults[query]; ok {
		return res, nil
	}
	return emptyResult(), nil
}

func (f *fakeQS) QueryAdminArgs(_ context.Context, query string, args ...any) (*sqltypes.Result, error) {
	f.adminArgs = append(f.adminArgs, qsArgCall{sql: query, args: args})
	if errs, ok := f.scriptedErrSeq[query]; ok && len(errs) > 0 {
		f.scriptedErrSeq[query] = errs[1:]
		return nil, errs[0]
	}
	if err, ok := f.scriptedErrs[query]; ok {
		return nil, err
	}
	if res, ok := f.scriptedResults[query]; ok {
		return res, nil
	}
	if query == selectJournalSQL && f.journalResult != nil {
		return f.journalResult, nil
	}
	return emptyResult(), nil
}

func (f *fakeQS) BeginAdmin(context.Context) (executor.InternalTx, error) {
	if f.tx == nil {
		f.tx = &fakeTx{}
	}
	return f.tx, nil
}

// Unused-by-store methods, present to satisfy the interface.
func (f *fakeQS) Query(context.Context, string) (*sqltypes.Result, error) {
	return emptyResult(), nil
}

func (f *fakeQS) QueryArgs(context.Context, string, ...any) (*sqltypes.Result, error) {
	return emptyResult(), nil
}
func (f *fakeQS) QueryMultiStatement(context.Context, string) error      { return nil }
func (f *fakeQS) QueryAdminMultiStatement(context.Context, string) error { return nil }
func (f *fakeQS) Begin(context.Context) (executor.InternalTx, error)     { return &fakeTx{}, nil }

type fakeTx struct {
	calls      []qsArgCall
	committed  bool
	rolledBack bool
	// scriptedErrs maps an exact SQL string to the error QueryArgs returns for it.
	scriptedErrs map[string]error
}

func (t *fakeTx) QueryArgs(_ context.Context, query string, args ...any) (*sqltypes.Result, error) {
	t.calls = append(t.calls, qsArgCall{sql: query, args: args})
	if err, ok := t.scriptedErrs[query]; ok {
		return nil, err
	}
	return emptyResult(), nil
}

func (t *fakeTx) Query(_ context.Context, query string) (*sqltypes.Result, error) {
	t.calls = append(t.calls, qsArgCall{sql: query})
	if err, ok := t.scriptedErrs[query]; ok {
		return nil, err
	}
	return emptyResult(), nil
}
func (t *fakeTx) Commit(context.Context) error   { t.committed = true; return nil }
func (t *fakeTx) Rollback(context.Context) error { t.rolledBack = true; return nil }
func (t *fakeTx) StatelessQuery(context.Context, string) ([]*sqltypes.Result, error) {
	return nil, nil
}

func (t *fakeTx) StatelessQueryArgs(context.Context, string, ...any) ([]*sqltypes.Result, error) {
	return nil, nil
}

func TestNullableString(t *testing.T) {
	require.Nil(t, nullableString(""))
	require.Equal(t, "nightly", nullableString("nightly"))
}

func TestStoreInsert(t *testing.T) {
	qs := &fakeQS{}
	s := NewStore(qs)
	s.cache = map[int64]*Migration{7: {ID: 7}} // Insert invalidates it

	m := &Migration{
		ID: 1, Phase: PhaseCreated,
		Name: "nightly", ConnectionID: 42, TargetDatabase: "d",
		Tables: []string{"public.orders", "public.items"}, CopyData: true,
	}
	require.NoError(t, s.Insert(context.Background(), m))

	require.True(t, qs.tx.committed) // the deferred Rollback after Commit is a no-op
	require.Contains(t, qs.tx.calls[0].sql, "INSERT INTO multigres.migration")
	// One row per table after the migration row.
	require.Contains(t, qs.tx.calls[1].sql, "migration_tables")
	require.Contains(t, qs.tx.calls[2].sql, "migration_tables")
	require.Nil(t, s.cache, "Insert invalidates the cache")
}

// InsertIn and DeleteIn write in the caller's transaction, which they never
// commit or roll back, and record the import's operation and source.
func TestStoreInsertInAndDeleteIn(t *testing.T) {
	s := NewStore(&fakeQS{})
	tx := &fakeTx{}
	ctx := context.Background()

	s.cache = map[int64]*Migration{7: {ID: 7}}
	m := &Migration{
		ID: 1, Phase: PhaseCreated, ConnectionID: 42, TargetDatabase: "d",
		Tables:           []string{"public.orders"},
		SourceTableGroup: "v2", SourceShard: "0-inf", OperationID: "11111111-1111-1111-1111-111111111111",
	}
	require.NoError(t, s.InsertIn(ctx, tx, m))
	require.False(t, tx.committed)
	require.False(t, tx.rolledBack)
	require.Nil(t, s.cache, "InsertIn drops the cache")
	require.Equal(t, insertMigrationSQL, tx.calls[0].sql)
	args := tx.calls[0].args
	require.Equal(t, []any{"11111111-1111-1111-1111-111111111111", "v2", "0-inf"}, args[len(args)-3:])
	require.Contains(t, tx.calls[1].sql, "migration_tables")

	s.cache = map[int64]*Migration{1: m}
	require.NoError(t, s.DeleteIn(ctx, tx, 1))
	require.Equal(t, qsArgCall{sql: deleteMigrationSQL, args: []any{int64(1)}}, tx.calls[2])
	require.False(t, tx.committed)
	require.Nil(t, s.cache, "DeleteIn drops the cache")

	// A migration without an operation stores a NULL operation and no source.
	tx = &fakeTx{}
	require.NoError(t, s.InsertIn(ctx, tx, &Migration{ID: 2, Phase: PhaseCreated, ConnectionID: 42}))
	args = tx.calls[0].args
	require.Equal(t, []any{nil, "", ""}, args[len(args)-3:])
}

func TestStoreInsertRejectsBadTableName(t *testing.T) {
	qs := &fakeQS{}
	s := NewStore(qs)
	m := &Migration{ID: 1, Phase: PhaseCreated, Tables: []string{"nodot"}}
	err := s.Insert(context.Background(), m)
	require.Error(t, err)
	require.Contains(t, err.Error(), "expected schema.table")
	require.False(t, qs.tx.committed, "a failed insert must not commit")
	require.True(t, qs.tx.rolledBack, "a failed insert rolls back")
}

func TestStoreUpdateAndDelete(t *testing.T) {
	qs := &fakeQS{}
	s := NewStore(qs)
	m := &Migration{
		ID: 1, Phase: PhaseExporting,
		ConnectionID: 42, Tables: []string{"public.orders"},
	}
	require.NoError(t, s.Update(context.Background(), m))
	require.True(t, qs.tx.committed)
	require.Contains(t, qs.tx.calls[0].sql, "UPDATE multigres.migration")
	// The table set is cleared then re-inserted.
	require.Contains(t, qs.tx.calls[1].sql, "DELETE FROM multigres.migration_tables")
	require.Contains(t, qs.tx.calls[2].sql, "migration_tables")

	require.NoError(t, s.Delete(context.Background(), 1))
	require.Contains(t, qs.adminArgs[len(qs.adminArgs)-1].sql, "DELETE FROM multigres.migration")
}

// selectRow builds one migration row in selectMigrationSQL column order.
func selectRow(id int64, name, createdAt string) *sqltypes.Row {
	return &sqltypes.Row{Values: []sqltypes.Value{
		sqltypes.Value(strconv.FormatInt(id, 10)), // migration_id
		sqltypes.Value("IMPORTING"),               // migration_phase
		sqltypes.Value(name),                      // migration_name (COALESCE '')
		sqltypes.Value("42"),                      // connection_id
		sqltypes.Value("d"),                       // (migration_target).database
		sqltypes.Value("0"),                       // (migration_target).shard
		sqltypes.Value("default"),                 // (migration_target).table_group
		sqltypes.Value("0"),                       // sequence_margin
		sqltypes.Value("true"),                    // copy_data
		sqltypes.Value("false"),                   // skip_schema_copy
		sqltypes.Value("IMPORT"),                  // direction
		sqltypes.Value("[]"),                      // quiesce_roles
		sqltypes.Value("true"),                    // public_had_connect
		sqltypes.Value("false"),                   // quiesce_applied
		sqltypes.Value("{}"),                      // quiesce_role_conn_limits
		sqltypes.Value("{}"),                      // quiesce_roles_had_connect
		sqltypes.Value(""),                        // last_error
		sqltypes.Value(""),                        // reverse_link_error
		sqltypes.Value(createdAt),                 // created_at
		nil,                                       // streaming_since (NULL)
		sqltypes.Value(""),                        // owner_role
		sqltypes.Value(""),                        // operation_id (COALESCE '')
		sqltypes.Value(""),                        // source_tablegroup
		sqltypes.Value(""),                        // source_shard
		sqltypes.Value("[]"),                      // created_schemas
		sqltypes.Value(`["public.orders"]`),       // tables
		nil,                                       // copy_recovery (NULL)
	}}
}

func TestStoreGetByRefAndList(t *testing.T) {
	qs := &fakeQS{selectResult: &sqltypes.Result{Rows: []*sqltypes.Row{
		selectRow(1, "nightly", "2026-01-01T00:00:00Z"),
		selectRow(2, "", "2026-01-02T00:00:00Z"),
	}}}
	s := NewStore(qs)
	ctx := context.Background()

	// By id.
	m, err := s.GetByRef(ctx, Ref{ID: 1})
	require.NoError(t, err)
	require.Equal(t, "nightly", m.Name)
	require.Equal(t, []string{"public.orders"}, m.Tables)
	require.True(t, m.CopyData)

	// By name resolves to the same migration.
	byName, err := s.GetByRef(ctx, Ref{Name: "nightly"})
	require.NoError(t, err)
	require.Equal(t, int64(1), byName.ID)

	// Unknown ref, and an empty ref, are not found.
	_, err = s.GetByRef(ctx, Ref{Name: "nope"})
	require.ErrorIs(t, err, ErrNotFound)
	_, err = s.GetByRef(ctx, Ref{})
	require.ErrorIs(t, err, ErrNotFound)

	// Get(id) works; List is ordered by creation time.
	_, err = s.Get(ctx, 2)
	require.NoError(t, err)
	all, err := s.List(ctx)
	require.NoError(t, err)
	require.Len(t, all, 2)
	require.Equal(t, int64(1), all[0].ID)
	require.Equal(t, int64(2), all[1].ID)
}

// TestStoreForgetReloadsOnNextRead covers a node whose cache was loaded in an
// earlier role: after Forget, the next read must come from the database, and
// Forget must return even while a load holds the store's lock.
func TestStoreForgetReloadsOnNextRead(t *testing.T) {
	qs := &fakeQS{selectResult: &sqltypes.Result{}}
	s := NewStore(qs)
	ctx := context.Background()

	_, err := s.Get(ctx, 1)
	require.ErrorIs(t, err, ErrNotFound)

	// Another primary created the migration; the cache does not know.
	qs.selectResult = &sqltypes.Result{Rows: []*sqltypes.Row{selectRow(1, "nightly", "2026-01-01T00:00:00Z")}}
	_, err = s.Get(ctx, 1)
	require.ErrorIs(t, err, ErrNotFound, "a warm cache answers without reading the table")

	s.mu.Lock() // a load in flight
	forgot := make(chan struct{})
	go func() {
		s.Forget()
		close(forgot)
	}()
	select {
	case <-forgot:
	case <-time.After(5 * time.Second):
		t.Fatal("Forget blocked behind the store lock")
	}
	s.mu.Unlock()

	m, err := s.Get(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, "nightly", m.Name)
	all, err := s.List(ctx)
	require.NoError(t, err)
	require.Len(t, all, 1)
}

func TestScanMigration(t *testing.T) {
	m, err := scanMigration(selectRow(9, "daily", "2026-03-04T05:06:07Z"))
	require.NoError(t, err)
	require.Equal(t, int64(9), m.ID)
	require.Equal(t, "daily", m.Name)
	require.Equal(t, PhaseImporting, m.Phase)
	require.Equal(t, DirectionImport, m.Direction, "direction column round-trips into the row")
	require.Nil(t, m.StreamingSince)
	require.Equal(t, []string{"public.orders"}, m.Tables)
	require.Equal(t, "default", m.TargetTableGroup)

	_, err = scanMigration(&sqltypes.Row{Values: []sqltypes.Value{sqltypes.Value("only-one")}})
	require.Error(t, err, "too few columns must error")
}

// TestScanMigration_QuiesceRoleConnLimits covers the round-trip this guards
// against: a non-empty quiesce_role_conn_limits column (an operator-set custom
// CONNECTION LIMIT recorded before the ACTIVATE cutover zeroed it) must survive
// scanning, not just the degenerate "{}" case every other fixture row uses.
func TestScanMigration_QuiesceRoleConnLimits(t *testing.T) {
	row := selectRow(9, "daily", "2026-03-04T05:06:07Z")
	row.Values[14] = sqltypes.Value(`{"app":5,"reporting":-1}`) // quiesce_role_conn_limits
	m, err := scanMigration(row)
	require.NoError(t, err)
	require.Equal(t, map[string]int32{"app": 5, "reporting": -1}, m.QuiesceRoleConnLimits)
}

// TestScanMigration_QuiesceRolesHadConnect covers the round-trip this guards
// against: a non-empty quiesce_roles_had_connect column (recording which
// quiesce roles genuinely held a personal CONNECT grant before the ACTIVATE
// cutover revoked it) must survive scanning, not just the degenerate "{}" case
// every other fixture row uses.
func TestScanMigration_QuiesceRolesHadConnect(t *testing.T) {
	row := selectRow(9, "daily", "2026-03-04T05:06:07Z")
	row.Values[15] = sqltypes.Value(`{"app":true,"reporting":false}`) // quiesce_roles_had_connect
	m, err := scanMigration(row)
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"app": true, "reporting": false}, m.QuiesceRolesHadConnect)
}

// TestScanMigration_RejectsMalformedQuiesceColumns covers the unmarshal error
// path of each quiesce JSON column: a corrupt value must surface as an error
// naming the column instead of silently dropping the restore state.
func TestScanMigration_RejectsMalformedQuiesceColumns(t *testing.T) {
	for _, tc := range []struct {
		column string
		idx    int
	}{
		{"quiesce_roles", 11},
		{"quiesce_role_conn_limits", 14},
		{"quiesce_roles_had_connect", 15},
	} {
		t.Run(tc.column, func(t *testing.T) {
			row := selectRow(9, "daily", "2026-03-04T05:06:07Z")
			row.Values[tc.idx] = sqltypes.Value(`not json`)
			_, err := scanMigration(row)
			require.ErrorContains(t, err, "unmarshal "+tc.column)
		})
	}
}

// TestCacheStore_NoopWhenCacheNotLoaded: write-through caching must not
// populate a cache that was never loaded, or a later Get would see a partial one.
func TestCacheStore_NoopWhenCacheNotLoaded(t *testing.T) {
	s := NewStore(&fakeQS{})
	s.cacheStore(&Migration{ID: 3})
	require.Nil(t, s.cache)
}

// TestCacheStore_CopiesTheQuiesceState: the cache holds an independent copy, so
// a caller that keeps changing its Migration, including the quiesce maps and
// role list, cannot alter what a later Get returns.
func TestCacheStore_CopiesTheQuiesceState(t *testing.T) {
	s := NewStore(&fakeQS{})
	s.cache = map[int64]*Migration{}
	m := &Migration{
		ID: 3, QuiesceRoles: []string{"app"},
		QuiesceRoleConnLimits:  map[string]int32{"app": 5},
		QuiesceRolesHadConnect: map[string]bool{"app": true},
	}

	s.cacheStore(m)
	m.QuiesceRoles[0] = "other"
	m.QuiesceRoleConnLimits["app"] = 0
	m.QuiesceRolesHadConnect["app"] = false

	got := s.cache[3]
	require.Equal(t, []string{"app"}, got.QuiesceRoles)
	require.Equal(t, map[string]int32{"app": 5}, got.QuiesceRoleConnLimits)
	require.Equal(t, map[string]bool{"app": true}, got.QuiesceRolesHadConnect)
}

// TestMarshalQuiesceColumn covers both branches for each column type: the
// empty-input case (the "[]"/"{}" column default) and the non-empty encoding,
// which Insert/Update/scanMigration's round-trip tests otherwise exercise
// through the empty case only.
func TestMarshalQuiesceColumn(t *testing.T) {
	require.Equal(t, "[]", marshalQuiesceColumn([]string(nil), "[]"))
	require.JSONEq(t, `["app","reporting"]`, marshalQuiesceColumn([]string{"app", "reporting"}, "[]"))

	require.Equal(t, "{}", marshalQuiesceColumn(map[string]int32(nil), "{}"))
	require.JSONEq(t, `{"app":0,"reporting":-1}`, marshalQuiesceColumn(map[string]int32{"app": 0, "reporting": -1}, "{}"))

	require.Equal(t, "{}", marshalQuiesceColumn(map[string]bool(nil), "{}"))
	require.JSONEq(t, `{"app":true,"reporting":false}`, marshalQuiesceColumn(map[string]bool{"app": true, "reporting": false}, "{}"))
}

func TestStorePersistsDirection(t *testing.T) {
	ctx := context.Background()

	// With no explicit Direction, the persisted value is derived from the phase, so
	// an EXPORTING migration is stored as EXPORT.
	qs := &fakeQS{}
	require.NoError(t, NewStore(qs).Update(ctx,
		&Migration{ID: 1, Phase: PhaseExporting, ConnectionID: 42}))
	require.Contains(t, qs.tx.calls[0].sql, "direction=")
	require.Contains(t, qs.tx.calls[0].args, "EXPORT",
		"a streaming phase persists its derived direction")

	// A COMPLETING row carries no direction of its own, so the explicit Direction is
	// what gets stored — this is what lets a crashed drop finish correctly.
	qsC := &fakeQS{}
	require.NoError(t, NewStore(qsC).Update(ctx,
		&Migration{ID: 1, Phase: PhaseCompleting, Direction: DirectionExport, ConnectionID: 42}))
	require.Contains(t, qsC.tx.calls[0].args, "EXPORT",
		"COMPLETING persists the explicit direction, not the phase default")

	// Insert persists the direction too (CREATED derives IMPORT).
	qsI := &fakeQS{}
	require.NoError(t, NewStore(qsI).Insert(ctx,
		&Migration{ID: 1, Phase: PhaseCreated, ConnectionID: 42}))
	require.Contains(t, qsI.tx.calls[0].sql, "direction")
	require.Contains(t, qsI.tx.calls[0].args, "IMPORT")
}

// journalRow builds one migration_journal row in selectJournalSQL column order.
func journalRow(seq, id int64, name, event, phase, direction, fromLSN, toLSN, lastErr, detail, createdAt string) *sqltypes.Row {
	return &sqltypes.Row{Values: []sqltypes.Value{
		sqltypes.Value(strconv.FormatInt(seq, 10)), // seq
		sqltypes.Value(strconv.FormatInt(id, 10)),  // migration_id
		sqltypes.Value(name),                       // migration_name
		sqltypes.Value(event),                      // event
		sqltypes.Value(phase),                      // phase
		sqltypes.Value(direction),                  // direction
		sqltypes.Value(fromLSN),                    // from_lsn
		sqltypes.Value(toLSN),                      // to_lsn
		sqltypes.Value(lastErr),                    // last_error
		sqltypes.Value(detail),                     // detail
		sqltypes.Value(createdAt),                  // created_at
	}}
}

func TestStoreInsertJournal(t *testing.T) {
	qs := &fakeQS{}
	s := NewStore(qs)
	// A pre-loaded cache must NOT be disturbed by a journal append (journal is a
	// separate concern from the cached migration state).
	s.cache = map[int64]*Migration{1: {ID: 1}}

	err := s.InsertJournal(context.Background(), &JournalEntry{
		MigrationID: 1, MigrationName: "nightly", Event: JournalEventActivate,
		Phase: PhaseExporting, Direction: DirectionExport,
		FromLSN: "0/1000", ToLSN: "0/2000", Detail: "cutover",
	})
	require.NoError(t, err)

	last := qs.adminArgs[len(qs.adminArgs)-1]
	require.Contains(t, last.sql, "INSERT INTO multigres.migration_journal")
	require.Equal(t, []any{int64(1), "nightly", "ACTIVATE", "EXPORTING", "EXPORT", "0/1000", "0/2000", "", "cutover"}, last.args)
	require.NotNil(t, s.cache, "journal append leaves the migration cache intact")
}

func TestStoreListJournal(t *testing.T) {
	qs := &fakeQS{journalResult: &sqltypes.Result{Rows: []*sqltypes.Row{
		journalRow(1, 1, "nightly", "CREATE", "CREATED", "IMPORT", "", "", "", "", "2026-01-01T00:00:00Z"),
		journalRow(2, 1, "nightly", "ACTIVATE", "EXPORTING", "EXPORT", "0/1000", "0/2000", "", "cutover", "2026-01-02T00:00:00Z"),
	}}}
	s := NewStore(qs)

	entries, err := s.ListJournal(context.Background(), 1)
	require.NoError(t, err)
	require.Len(t, entries, 2)

	require.Equal(t, int64(1), qs.adminArgs[len(qs.adminArgs)-1].args[0], "filters by migration_id")

	require.Equal(t, int64(1), entries[0].Seq)
	require.Equal(t, int64(1), entries[0].MigrationID)
	require.Equal(t, JournalEventCreate, entries[0].Event)
	require.Equal(t, PhaseCreated, entries[0].Phase)
	require.Equal(t, DirectionImport, entries[0].Direction)

	require.Equal(t, JournalEventActivate, entries[1].Event)
	require.Equal(t, PhaseExporting, entries[1].Phase)
	require.Equal(t, DirectionExport, entries[1].Direction)
	require.Equal(t, "0/1000", entries[1].FromLSN, "handoff drained-to LSN round-trips")
	require.Equal(t, "0/2000", entries[1].ToLSN, "handoff new-writer LSN round-trips")
	require.Equal(t, "cutover", entries[1].Detail)
}

func TestScanJournalEntry(t *testing.T) {
	e, err := scanJournalEntry(journalRow(7, 9, "daily", "DEACTIVATE", "IMPORTING", "IMPORT", "0/A", "0/B", "boom", "roll back", "2026-03-04T05:06:07Z"))
	require.NoError(t, err)
	require.Equal(t, int64(7), e.Seq)
	require.Equal(t, int64(9), e.MigrationID)
	require.Equal(t, "daily", e.MigrationName)
	require.Equal(t, JournalEventDeactivate, e.Event)
	require.Equal(t, "boom", e.LastError)

	_, err = scanJournalEntry(&sqltypes.Row{Values: []sqltypes.Value{sqltypes.Value("only-one")}})
	require.Error(t, err, "too few columns must error")
}

// noLegacyShardRefResult answers shardref.CheckLegacyTypeSQL for a shard with
// neither the legacy multigres.shard_key composite nor multigres.shard_ref.
func noLegacyShardRefResult() *sqltypes.Result {
	return &sqltypes.Result{Rows: []*sqltypes.Row{{Values: []sqltypes.Value{sqltypes.Value("f"), sqltypes.Value("f")}}}}
}

// boolResult is a one-row, one-column boolean result.
func boolResult(v bool) *sqltypes.Result {
	val := "f"
	if v {
		val = "t"
	}
	return &sqltypes.Result{Rows: []*sqltypes.Row{{Values: []sqltypes.Value{sqltypes.Value(val)}}}}
}

// TestEnsureSchemaCreatesStatViewOnlyWhereConnectionsExist proves the foreign
// key into multigres.connections and the stat_migration view, which joins it,
// are created where that table exists and skipped, with ErrNoConnectionsTable,
// where it does not. The migration tables themselves are created on both.
func TestEnsureSchemaCreatesStatViewOnlyWhereConnectionsExist(t *testing.T) {
	for _, tc := range []struct {
		name            string
		haveConnections bool
	}{{"catalog shard", true}, {"other shard", false}} {
		t.Run(tc.name, func(t *testing.T) {
			qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
				shardref.CheckLegacyTypeSQL: noLegacyShardRefResult(),
				connectionsPresentSQL:       boolResult(tc.haveConnections),
			}}
			err := NewStore(qs).EnsureSchema(context.Background())
			if tc.haveConnections {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrNoConnectionsTable, "the caller decides whether that is expected")
			}
			joined := strings.Join(qs.adminQueries, "\n")
			require.Contains(t, joined, "CREATE TABLE IF NOT EXISTS multigres.migration ")
			require.NotContains(t, joined, "multigres.migration_connection", "no shard creates multigres.migration_connection")
			require.Equal(t, tc.haveConnections, strings.Contains(joined, AddConnectionForeignKeySQL), "the foreign key only where connections exists")
			require.Equal(t, tc.haveConnections, strings.Contains(joined, CreateStatMigrationViewSQL))
			require.Equal(t, tc.haveConnections, strings.Contains(joined, GrantStatMigrationSQL))
		})
	}
}

// TestAddConnectionForeignKeyIsGuardedAndNotValid: the foreign key is added only when it is
// missing (so a run where it exists takes no lock), NOT VALID (so an old dangling row does not
// fail the ensure), and names its relations with to_regclass, not a ::regclass cast, which is
// resolved at plan time and raises when a relation is missing.
func TestAddConnectionForeignKeyIsGuardedAndNotValid(t *testing.T) {
	fk := AddConnectionForeignKeySQL
	require.Contains(t, fk, "FOREIGN KEY (connection_id)")
	require.Contains(t, fk, "REFERENCES multigres.connections (connection_id)")
	require.Contains(t, fk, "IF NOT EXISTS (")
	require.Contains(t, fk, "conrelid = to_regclass('multigres.migration')")
	require.Contains(t, fk, "confrelid = to_regclass('multigres.connections')")
	require.NotContains(t, fk, "::regclass")
	require.Contains(t, fk, "NOT VALID")
}

// TestEnsureSchemaAddsTheForeignKeyAfterTheMigrationTable: the key is added once multigres.migration
// exists, and before the view.
func TestEnsureSchemaAddsTheForeignKeyAfterTheMigrationTable(t *testing.T) {
	qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
		shardref.CheckLegacyTypeSQL: noLegacyShardRefResult(),
		connectionsPresentSQL:       boolResult(true),
	}}
	require.NoError(t, NewStore(qs).EnsureSchema(context.Background()))
	idx := func(q string) int {
		for i, got := range qs.adminQueries {
			if got == q {
				return i
			}
		}
		return -1
	}
	table, fk, view := idx(CreateMigrationSQL), idx(AddConnectionForeignKeySQL), idx(ensureStatMigrationViewSQL)
	require.GreaterOrEqual(t, table, 0)
	require.Greater(t, fk, table)
	require.Greater(t, view, fk)
}

// TestMigrationHasNoForeignKeyToConnections pins that multigres.migration, which
// every shard creates, does not reference the catalog-only connections table.
func TestMigrationHasNoForeignKeyToConnections(t *testing.T) {
	require.NotContains(t, CreateMigrationSQL, "REFERENCES")
	require.Contains(t, CreateMigrationSQL, "connection_id BIGINT NOT NULL,")
}

// TestEnsureSchemaCreatesJournal proves EnsureSchema issues the journal DDL (and
// its index) alongside the migration tables.
func TestEnsureSchemaCreatesJournal(t *testing.T) {
	qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
		shardref.CheckLegacyTypeSQL: noLegacyShardRefResult(),
		connectionsPresentSQL:       boolResult(true),
	}}
	require.NoError(t, NewStore(qs).EnsureSchema(context.Background()))
	joined := strings.Join(qs.adminQueries, "\n")
	require.Contains(t, joined, shardref.CreateTypeSQL, "the shared shard_ref type is ensured first")
	require.Contains(t, joined, "multigres.shard_ref NOT NULL", "migration_target is typed shard_ref")
	require.Contains(t, joined, "CREATE TABLE IF NOT EXISTS multigres.migration_journal")
	require.Contains(t, joined, "migration_journal_migration_id_idx")
	require.NotContains(t, CreateMigrationJournalSQL, "REFERENCES",
		"journal must have no FK so it is retained after the migration row is dropped")
}

// connectionRow is a row of a connection, its conninfo being the rendering of dsn.
func connectionRow(id int64, name, dsn string) *sqltypes.Row {
	data, err := json.Marshal(infoOf(dsn))
	if err != nil {
		panic(err)
	}
	return connectionRowWithConnInfo(id, name, dsn, string(data))
}

func connectionRowWithConnInfo(id int64, name, dsn, conninfo string) *sqltypes.Row {
	return &sqltypes.Row{Values: []sqltypes.Value{
		sqltypes.Value(strconv.FormatInt(id, 10)), // connection_id
		sqltypes.Value(name),                      // name
		sqltypes.Value(dsn),                       // dsn
		sqltypes.Value(""),                        // owner_role
		sqltypes.Value("2026-01-01T00:00:00Z"),    // created_at
		sqltypes.Value(conninfo),                  // coalesce(conninfo::text, '')
	}}
}

func TestStoreConnectionsUseTheSharedTable(t *testing.T) {
	ctx := context.Background()
	conninfo := &backingconn.Conn{
		Hosts: []string{"db.example.com"}, Ports: []int{5432}, Database: "app", User: "alice", Password: "pw",
		Params: map[string]string{"sslcert": "/c.pem"},
	}
	const stored = `{"host":["db.example.com"],"port":[5432],"dbname":"app","user":"alice","password":"pw","params":{"sslcert":"/c.pem"}}`

	qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
		selectConnectionByIDSQL:   {Rows: []*sqltypes.Row{connectionRowWithConnInfo(7, "src", conninfo.DSN(), stored)}},
		selectConnectionByNameSQL: {Rows: []*sqltypes.Row{connectionRowWithConnInfo(7, "src", conninfo.DSN(), stored)}},
		selectConnectionsSQL:      {Rows: []*sqltypes.Row{connectionRow(9, "b", "host=b"), connectionRow(7, "a", "host=a")}},
	}}
	s := NewStore(qs)

	// The id is assigned by the caller, not by the table: the migrator keeps
	// its own id scheme. The conninfo is written as JSON, in a column of its own.
	require.NoError(t, s.InsertConnection(ctx, &Connection{ID: 7, Name: "src", DSN: conninfo.DSN(), ConnInfo: conninfo, OwnerRole: "alice"}))
	require.Len(t, qs.adminArgs, 1)
	require.Contains(t, qs.adminArgs[0].sql, "INSERT INTO multigres.connections")
	require.Contains(t, qs.adminArgs[0].sql, "$5::jsonb")
	require.Equal(t, []any{int64(7), "src", conninfo.DSN(), "alice", stored}, qs.adminArgs[0].args)

	c, err := s.GetConnectionByRef(ctx, Ref{ID: 7})
	require.NoError(t, err)
	require.Equal(t, "src", c.Name)
	require.Equal(t, conninfo, c.ConnInfo, "the row is read back with its conninfo")
	c, err = s.GetConnectionByRef(ctx, Ref{Name: "src"})
	require.NoError(t, err)
	require.Equal(t, int64(7), c.ID)
	_, err = s.GetConnectionByRef(ctx, Ref{})
	require.ErrorIs(t, err, ErrConnectionNotFound)

	all, err := s.ListConnections(ctx)
	require.NoError(t, err)
	require.Len(t, all, 2)
	require.Equal(t, []int64{7, 9}, []int64{all[0].ID, all[1].ID}, "listed by id")

	for _, q := range qs.adminArgs {
		require.NotContains(t, q.sql, "migration_connection")
	}
}

// deleteResult is the (deleted, referenced) row deleteConnectionSQL returns.
func deleteResult(deleted, referenced bool) *sqltypes.Result {
	val := func(b bool) sqltypes.Value {
		if b {
			return sqltypes.Value("t")
		}
		return sqltypes.Value("f")
	}
	return &sqltypes.Result{Rows: []*sqltypes.Row{{Values: []sqltypes.Value{val(deleted), val(referenced)}}}}
}

func TestStoreDeleteConnection(t *testing.T) {
	ctx := context.Background()

	t.Run("deleted", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{deleteConnectionSQL: deleteResult(true, false)}}
		require.NoError(t, NewStore(qs).DeleteConnection(ctx, 7))
		require.Len(t, qs.adminArgs, 1, "one statement decides the outcome")
		require.Equal(t, []any{int64(7)}, qs.adminArgs[0].args)
	})

	t.Run("a migration references it", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{deleteConnectionSQL: deleteResult(false, true)}}
		err := NewStore(qs).DeleteConnection(ctx, 7)
		require.ErrorIs(t, err, ErrConnectionInUse)
		require.Len(t, qs.adminArgs, 1, "no follow-up probe")
	})

	t.Run("no such connection", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{deleteConnectionSQL: deleteResult(false, false)}}
		err := NewStore(qs).DeleteConnection(ctx, 7)
		require.ErrorIs(t, err, ErrConnectionNotFound)
		require.Len(t, qs.adminArgs, 1, "no follow-up probe")
	})

	t.Run("the reference check and the delete are one statement", func(t *testing.T) {
		require.Contains(t, deleteConnectionSQL, "DELETE FROM multigres.connections")
		require.Contains(t, deleteConnectionSQL, "FROM multigres.migration WHERE connection_id")
		require.Contains(t, deleteConnectionSQL, "NOT (SELECT referenced FROM ref)")
	})
}

// foreignKeyViolation is PostgreSQL's foreign_key_violation on the named constraint.
func foreignKeyViolation(constraint string) error {
	return &mterrors.PgDiagnostic{
		MessageType: 'E', Severity: "ERROR", Code: mterrors.PgSSForeignKeyViolation,
		Message: "violates foreign key constraint \"" + constraint + "\"", Constraint: constraint,
	}
}

// TestStoreMapsTheConnectionsForeignKey: a migration written by another process while a
// connection is being deleted (or the other way around) is caught by the foreign key, not
// by the statements' own checks. Only that constraint is mapped; another constraint's
// foreign_key_violation, or another code on that constraint, is a plain error.
func TestStoreMapsTheConnectionsForeignKey(t *testing.T) {
	ctx := context.Background()
	fk := foreignKeyViolation(migrationConnectionsFKey)
	other := foreignKeyViolation("migration_tables_migration_id_fkey")
	wrongCode := &mterrors.PgDiagnostic{
		MessageType: 'E', Severity: "ERROR", Code: mterrors.PgSSUndefinedTable, Constraint: migrationConnectionsFKey,
	}

	t.Run("the constraint named by the catalog DDL", func(t *testing.T) {
		require.Contains(t, AddConnectionForeignKeySQL, "ADD CONSTRAINT "+migrationConnectionsFKey+" ")
	})

	deleteWith := func(err error) error {
		qs := &fakeQS{scriptedErrs: map[string]error{deleteConnectionSQL: err}}
		return NewStore(qs).DeleteConnection(ctx, 7)
	}
	insertWith := func(err error) error {
		qs := &fakeQS{tx: &fakeTx{scriptedErrs: map[string]error{insertMigrationSQL: err}}}
		return NewStore(qs).Insert(ctx, &Migration{ID: 1, Phase: PhaseCreated, ConnectionID: 7})
	}

	t.Run("delete: a reference written while deleting is in use", func(t *testing.T) {
		require.ErrorIs(t, deleteWith(fk), ErrConnectionInUse)
	})
	t.Run("delete: a connection a foreign tablegroup uses is in use", func(t *testing.T) {
		require.ErrorIs(t, deleteWith(foreignKeyViolation(foreignTableGroupConnectionsFKey)), ErrConnectionInUse)
	})
	t.Run("insert: a connection deleted meanwhile is not found", func(t *testing.T) {
		err := insertWith(fk)
		require.ErrorIs(t, err, ErrConnectionNotFound)
		require.NotErrorIs(t, err, ErrConnectionInUse)
	})
	t.Run("another constraint is not remapped", func(t *testing.T) {
		err := deleteWith(other)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrConnectionInUse)
		require.NotErrorIs(t, err, ErrConnectionNotFound)
		err = insertWith(other)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrConnectionInUse)
		require.NotErrorIs(t, err, ErrConnectionNotFound)
	})
	t.Run("another code on that constraint is not remapped", func(t *testing.T) {
		require.NotErrorIs(t, deleteWith(wrongCode), ErrConnectionInUse)
		require.NotErrorIs(t, insertWith(wrongCode), ErrConnectionNotFound)
	})
	t.Run("an insert that fails does not commit", func(t *testing.T) {
		qs := &fakeQS{tx: &fakeTx{scriptedErrs: map[string]error{insertMigrationSQL: fk}}}
		require.Error(t, NewStore(qs).Insert(ctx, &Migration{ID: 1, Phase: PhaseCreated, ConnectionID: 7}))
		require.False(t, qs.tx.committed)
		require.True(t, qs.tx.rolledBack)
	})
}

// undefinedTable is PostgreSQL's undefined_table error for the named relation.
func undefinedTable(relation string) error {
	return &mterrors.PgDiagnostic{
		MessageType: 'E', Severity: "ERROR", Code: mterrors.PgSSUndefinedTable,
		Message: `relation "` + relation + `" does not exist`,
	}
}

// TestStoreConnectionQueriesReportAMissingConnectionsTable: every connection query
// maps undefined_table on multigres.connections to ErrNoConnectionsTable, so the
// service can say where connections live instead of leaking a raw SQL error.
func TestStoreConnectionQueriesReportAMissingConnectionsTable(t *testing.T) {
	ctx := context.Background()
	missing := undefinedTable("multigres.connections")

	cases := map[string]struct {
		failing string
		call    func(*Store) error
	}{
		"insert":      {insertConnectionSQL, func(s *Store) error { return s.InsertConnection(ctx, &Connection{ID: 1, Name: "src"}) }},
		"get by id":   {selectConnectionByIDSQL, func(s *Store) error { _, err := s.GetConnectionByRef(ctx, Ref{ID: 1}); return err }},
		"get by name": {selectConnectionByNameSQL, func(s *Store) error { _, err := s.GetConnectionByRef(ctx, Ref{Name: "src"}); return err }},
		"list":        {selectConnectionsSQL, func(s *Store) error { _, err := s.ListConnections(ctx); return err }},
		"delete":      {deleteConnectionSQL, func(s *Store) error { return s.DeleteConnection(ctx, 1) }},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			qs := &fakeQS{scriptedErrs: map[string]error{tc.failing: missing}}
			err := tc.call(NewStore(qs))
			require.ErrorIs(t, err, ErrNoConnectionsTable)
		})
	}

	t.Run("another missing relation is not that condition", func(t *testing.T) {
		qs := &fakeQS{scriptedErrs: map[string]error{deleteConnectionSQL: undefinedTable("multigres.migration")}}
		err := NewStore(qs).DeleteConnection(ctx, 1)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrNoConnectionsTable)
	})

	t.Run("other errors pass through", func(t *testing.T) {
		boom := errors.New("connection reset")
		qs := &fakeQS{scriptedErrs: map[string]error{selectConnectionsSQL: boom}}
		_, err := NewStore(qs).ListConnections(ctx)
		require.ErrorIs(t, err, boom)
		require.NotErrorIs(t, err, ErrNoConnectionsTable)
	})
}

// migrationColumnsResult is what tableschema.ColumnNamesSQL returns for a table
// with the given columns.
func migrationColumnsResult(names ...string) *sqltypes.Result {
	res := &sqltypes.Result{}
	for _, n := range names {
		res.Rows = append(res.Rows, &sqltypes.Row{Values: []sqltypes.Value{sqltypes.Value(n)}})
	}
	return res
}

func upgradeColumnNames() []string {
	names := make([]string, len(migrationUpgradeColumns))
	for i, c := range migrationUpgradeColumns {
		names[i] = c.Name
	}
	return names
}

// ensureSchemaWithColumns runs EnsureSchema on a shard where multigres.migration
// has the given columns and multigres.connections is absent, as on a shard that
// is not the catalog shard.
func ensureSchemaWithColumns(t *testing.T, columns ...string) *fakeQS {
	t.Helper()
	qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
		shardref.CheckLegacyTypeSQL: noLegacyShardRefResult(),
		tableschema.ColumnNamesSQL:  migrationColumnsResult(columns...),
		connectionsPresentSQL:       boolResult(false),
	}}
	require.ErrorIs(t, NewStore(qs).EnsureSchema(context.Background()), ErrNoConnectionsTable)
	return qs
}

func alterStatements(qs *fakeQS) []string {
	var out []string
	if qs.tx == nil {
		return out
	}
	for _, c := range qs.tx.calls {
		if strings.HasPrefix(c.sql, "ALTER TABLE") {
			out = append(out, c.sql)
		}
	}
	return out
}

// TestEnsureSchemaAddsAllUpgradeColumnsToAnOlderTable: a table from before the
// quiesce columns lacks all of them, so each is added in one transaction.
func TestEnsureSchemaAddsAllUpgradeColumnsToAnOlderTable(t *testing.T) {
	qs := ensureSchemaWithColumns(t, "migration_id", "migration_name", "migration_phase")

	alters := alterStatements(qs)
	require.Len(t, alters, len(migrationUpgradeColumns))
	for i, c := range migrationUpgradeColumns {
		require.Contains(t, alters[i], c.Name+" "+c.Type)
	}
	require.True(t, qs.tx.committed)
}

// TestEnsureSchemaAddsOnlyTheMissingUpgradeColumns: a table that has some of the
// columns gets just the others.
func TestEnsureSchemaAddsOnlyTheMissingUpgradeColumns(t *testing.T) {
	qs := ensureSchemaWithColumns(t, "migration_id", "owner_role", "quiesce_roles")

	alters := alterStatements(qs)
	require.Len(t, alters, len(migrationUpgradeColumns)-2)
	joined := strings.Join(alters, "\n")
	require.NotContains(t, joined, "owner_role")
	require.NotContains(t, joined, "quiesce_roles ")
	require.Contains(t, joined, "public_had_connect BOOLEAN NOT NULL DEFAULT true")
	require.Contains(t, joined, "quiesce_roles_had_connect TEXT NOT NULL DEFAULT '{}'")
	require.True(t, qs.tx.committed)
}

// TestEnsureSchemaLeavesACurrentTableAlone: with every column present nothing is
// altered and no transaction starts, because ALTER TABLE locks the table even
// when it changes nothing.
func TestEnsureSchemaLeavesACurrentTableAlone(t *testing.T) {
	qs := ensureSchemaWithColumns(t, append([]string{"migration_id"}, upgradeColumnNames()...)...)

	require.Nil(t, qs.tx, "no transaction is begun")
}

// TestEnsureSchemaReadsTheColumnsOfTheMigrationTable: the column read names
// multigres.migration, quoted once as a qualified name.
func TestEnsureSchemaReadsTheColumnsOfTheMigrationTable(t *testing.T) {
	qs := ensureSchemaWithColumns(t)

	var reads [][]any
	for _, a := range qs.adminArgs {
		if a.sql == tableschema.ColumnNamesSQL {
			reads = append(reads, a.args)
		}
	}
	require.Equal(t, [][]any{{"multigres.migration"}}, reads)
}

// TestEnsureSchemaReportsAFailedUpgrade: a failed upgrade fails EnsureSchema, which
// keeps the pooler from serving as the primary of a shard it cannot read.
func TestEnsureSchemaReportsAFailedUpgrade(t *testing.T) {
	boom := errors.New("lock timeout")

	qs := &fakeQS{
		scriptedResults: map[string]*sqltypes.Result{shardref.CheckLegacyTypeSQL: noLegacyShardRefResult()},
		scriptedErrs:    map[string]error{tableschema.ColumnNamesSQL: boom},
	}
	require.ErrorIs(t, NewStore(qs).EnsureSchema(context.Background()), boom, "a failed column check")

	alter := alterStatements(ensureSchemaWithColumns(t, "migration_id"))[0]
	qs = &fakeQS{
		scriptedResults: map[string]*sqltypes.Result{
			shardref.CheckLegacyTypeSQL: noLegacyShardRefResult(),
			tableschema.ColumnNamesSQL:  migrationColumnsResult("migration_id"),
		},
		tx: &fakeTx{scriptedErrs: map[string]error{alter: boom}},
	}
	require.ErrorIs(t, NewStore(qs).EnsureSchema(context.Background()), boom, "a failed ALTER")
	require.False(t, qs.tx.committed)
	require.True(t, qs.tx.rolledBack)
}

// originalMigrationColumns are the columns multigres.migration had when it first
// shipped (b2137f9ba), which every shard has.
var originalMigrationColumns = []string{
	"migration_id", "migration_name", "created_at", "migration_phase", "migration_target",
	"connection_id", "sequence_margin", "copy_data", "skip_schema_copy", "direction",
	"last_error", "reverse_link_error", "streaming_since",
}

// upgradeOnlyColumns are columns added after CreateMigrationSQL was frozen (see
// TestMigrationSchemaGolden). They exist only through migrationUpgradeColumns.
var upgradeOnlyColumns = map[string]string{
	"copy_recovery":     "JSONB NULL",
	"operation_id":      "UUID NULL",
	"source_tablegroup": "TEXT NOT NULL DEFAULT ''",
	"source_shard":      "TEXT NOT NULL DEFAULT ''",
	"created_schemas":   "TEXT NOT NULL DEFAULT '[]'",
}

// createMigrationColumns returns the columns of CreateMigrationSQL, with their definitions.
func createMigrationColumns(t *testing.T) map[string]string {
	t.Helper()
	body := CreateMigrationSQL[strings.Index(CreateMigrationSQL, "(\n")+2 : strings.LastIndex(CreateMigrationSQL, "\n)")]
	cols := map[string]string{}
	for line := range strings.SplitSeq(body, "\n") {
		name, definition, ok := strings.Cut(strings.TrimSpace(line), " ")
		require.True(t, ok, "column line %q", line)
		cols[name] = strings.TrimSuffix(definition, ",")
	}
	return cols
}

// TestUpgradeColumnsAreTheColumnsAddedAfterTheOriginalTable keeps three things in step so
// no shard's table can lack a column the store reads: every column CreateMigrationSQL has
// beyond the original table is upgraded, with the same definition, and every column the
// store's SELECT names is one CreateMigrationSQL creates or an upgrade adds. CreateMigrationSQL
// is frozen (TestMigrationSchemaGolden), so a column added since exists only as an upgrade.
func TestUpgradeColumnsAreTheColumnsAddedAfterTheOriginalTable(t *testing.T) {
	created := createMigrationColumns(t)

	added := map[string]string{}
	for name, definition := range created {
		if !slices.Contains(originalMigrationColumns, name) {
			added[name] = definition
		}
	}
	upgraded := map[string]string{}
	for _, c := range migrationUpgradeColumns {
		upgraded[c.Name] = c.Type
	}
	maps.Copy(added, upgradeOnlyColumns)
	require.Equal(t, added, upgraded,
		"migrationUpgradeColumns must list exactly the columns CreateMigrationSQL has beyond the original table, as it defines them, plus upgradeOnlyColumns")

	for _, m := range regexp.MustCompile(`\bm\.([a-z_]+)`).FindAllStringSubmatch(selectMigrationSQL, -1) {
		_, upgradeOnly := upgradeOnlyColumns[m[1]]
		require.True(t, upgradeOnly || created[m[1]] != "", "selectMigrationSQL names %s, which CreateMigrationSQL does not create", m[1])
	}
}

// TestSchemaSQLChangesWithTheUpgradeColumns: adding an upgrade column changes SchemaSQL,
// which the catalog definition hash covers, so shards redo the ensure and get the column.
func TestSchemaSQLChangesWithTheUpgradeColumns(t *testing.T) {
	before := strings.Join(SchemaSQL(), "\n")

	original := migrationUpgradeColumns
	t.Cleanup(func() { migrationUpgradeColumns = original })
	migrationUpgradeColumns = append(slices.Clone(original), tableschema.Column{Name: "extra", Type: "TEXT"})

	require.NotEqual(t, before, strings.Join(SchemaSQL(), "\n"))
}

func validCopyRecovery(stage string) *CopyRecovery {
	return &CopyRecovery{
		Stage: stage, SubscriptionOID: 1234, SystemID: "7702590315057866946",
		Tables: []CopyRecoveryTable{{Name: "public.orders", OID: 5678}},
	}
}

func TestStoreCopyRecoveryRoundTrip(t *testing.T) {
	for _, stage := range []string{CopyRecoveryDetach, CopyRecoveryAttach, CopyRecoveryWait} {
		t.Run(stage, func(t *testing.T) {
			qs := &fakeQS{}
			m := &Migration{
				ID: 1, Phase: PhaseCopying, ConnectionID: 42,
				Tables: []string{"public.orders"}, CopyRecovery: validCopyRecovery(stage),
			}
			require.NoError(t, NewStore(qs).Update(t.Context(), m))
			require.True(t, qs.tx.committed)
			persisted := qs.tx.calls[0]
			require.Equal(t, updateMigrationSQL, persisted.sql)
			require.Len(t, persisted.args, 14)
			recoveryJSON, ok := persisted.args[12].(string)
			require.True(t, ok, "JSON is passed as text with an explicit jsonb cast")
			row := selectRow(1, "", "2026-03-04T05:06:07Z")
			row.Values[len(row.Values)-1] = sqltypes.Value(recoveryJSON)
			loaded, err := scanMigration(row)
			require.NoError(t, err)
			require.Equal(t, m.CopyRecovery, loaded.CopyRecovery)
		})
	}
}

func TestStoreCopyRecoveryCanBeCleared(t *testing.T) {
	qs := &fakeQS{}
	s := NewStore(qs)
	s.cache = map[int64]*Migration{1: {ID: 1, CopyRecovery: validCopyRecovery(CopyRecoveryWait)}}
	require.NoError(t, s.Update(t.Context(), &Migration{ID: 1, Phase: PhaseCopying, ConnectionID: 42}))
	require.Nil(t, qs.tx.calls[0].args[12], "clearing repair intent writes SQL NULL")
	loaded, err := s.Get(t.Context(), 1)
	require.NoError(t, err)
	require.Nil(t, loaded.CopyRecovery)

	loaded, err = scanMigration(selectRow(1, "", "2026-03-04T05:06:07Z"))
	require.NoError(t, err)
	require.Nil(t, loaded.CopyRecovery, "old rows have no repair intent")
}

func TestStoreCopyRecoveryCacheIsIndependent(t *testing.T) {
	qs := &fakeQS{}
	s := NewStore(qs)
	s.cache = map[int64]*Migration{1: {ID: 1}}
	m := &Migration{
		ID: 1, Phase: PhaseCopying, ConnectionID: 42,
		Tables: []string{"public.orders"}, CopyRecovery: validCopyRecovery(CopyRecoveryDetach),
	}
	require.NoError(t, s.Update(t.Context(), m))
	m.Tables[0] = "public.changed"
	m.CopyRecovery.Stage = CopyRecoveryWait
	m.CopyRecovery.Tables[0].Name = "public.changed"
	m.CopyRecovery.Tables = append(m.CopyRecovery.Tables, CopyRecoveryTable{Name: "public.extra", OID: 9999})
	loaded, err := s.Get(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, []string{"public.orders"}, loaded.Tables)
	require.Equal(t, validCopyRecovery(CopyRecoveryDetach), loaded.CopyRecovery)
	require.NotSame(t, m.CopyRecovery, loaded.CopyRecovery)
}

func TestStoreCopyRecoveryUpdateFailureKeepsCache(t *testing.T) {
	failure := errors.New("write failed")
	qs := &fakeQS{tx: &fakeTx{scriptedErrs: map[string]error{updateMigrationSQL: failure}}}
	s := NewStore(qs)
	s.cache = map[int64]*Migration{1: {ID: 1, CopyRecovery: validCopyRecovery(CopyRecoveryDetach)}}
	m := &Migration{ID: 1, Phase: PhaseCopying, ConnectionID: 42, CopyRecovery: validCopyRecovery(CopyRecoveryAttach)}
	require.ErrorIs(t, s.Update(t.Context(), m), failure)
	require.False(t, qs.tx.committed)
	require.True(t, qs.tx.rolledBack)
	loaded, err := s.Get(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, CopyRecoveryDetach, loaded.CopyRecovery.Stage)
}

func TestStoreCopyRecoveryRejectsInvalidUpdate(t *testing.T) {
	qs := &fakeQS{}
	m := &Migration{ID: 1, Phase: PhaseCopying, CopyRecovery: validCopyRecovery("unknown")}
	err := NewStore(qs).Update(t.Context(), m)
	require.ErrorContains(t, err, "invalid copy recovery stage")
	require.Nil(t, qs.tx, "invalid intent must not reach the database")
}

func TestScanMigrationRejectsMalformedCopyRecovery(t *testing.T) {
	for name, value := range map[string]string{
		"invalid JSON":      `{"stage":`,
		"JSON null":         `null`,
		"array":             `[]`,
		"empty object":      `{}`,
		"unknown stage":     `{"stage":"unknown","subscription_oid":1234,"system_id":"7702590315057866946","tables":[{"name":"public.orders","oid":5678}]}`,
		"missing identity":  `{"stage":"detach","tables":[{"name":"public.orders","oid":5678}]}`,
		"missing tables":    `{"stage":"detach","subscription_oid":1234,"system_id":"7702590315057866946"}`,
		"unqualified table": `{"stage":"detach","subscription_oid":1234,"system_id":"7702590315057866946","tables":[{"name":"orders","oid":5678}]}`,
		"duplicate table":   `{"stage":"detach","subscription_oid":1234,"system_id":"7702590315057866946","tables":[{"name":"public.orders","oid":5678},{"name":"public.orders","oid":5679}]}`,
		"duplicate OID":     `{"stage":"detach","subscription_oid":1234,"system_id":"7702590315057866946","tables":[{"name":"public.orders","oid":5678},{"name":"public.items","oid":5678}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			row := selectRow(1, "", "2026-03-04T05:06:07Z")
			row.Values[len(row.Values)-1] = sqltypes.Value(value)
			_, err := scanMigration(row)
			require.ErrorContains(t, err, "unmarshal copy recovery")
		})
	}
}

func TestMigrationUpgradeColumnsIncludeCopyRecovery(t *testing.T) {
	require.Contains(t, migrationUpgradeColumns, tableschema.Column{Name: "copy_recovery", Type: "JSONB NULL"},
		"a table created by an older release gains the column before the coordinator reads it")
}

// The schemas an import created are written by Update and read back.
func TestStorePersistsCreatedSchemas(t *testing.T) {
	ctx := context.Background()
	qs := &fakeQS{}
	require.NoError(t, NewStore(qs).Update(ctx, &Migration{ID: 1, Phase: PhaseSchemaCopy, ConnectionID: 42, CreatedSchemas: []string{"app", "billing"}}))
	require.Contains(t, qs.tx.calls[0].sql, "created_schemas=$14")
	require.Contains(t, qs.tx.calls[0].args, `["app","billing"]`)

	row := selectRow(1, "m", "2026-01-01T00:00:00Z")
	row.Values[len(row.Values)-3] = sqltypes.Value(`["app","billing"]`)
	m, err := scanMigration(row)
	require.NoError(t, err)
	require.Equal(t, []string{"app", "billing"}, m.CreatedSchemas)
}
