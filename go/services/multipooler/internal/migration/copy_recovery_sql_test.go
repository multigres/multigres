// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package migration

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// copySQLTx scripts catalog results while retaining the ordering of statements.
// Ordering matters: the snapshot must follow the subscription lock, and table
// identity and membership must be rechecked under relation locks before TRUNCATE.
type copySQLTx struct {
	fakeTx
	results            map[string]*sqltypes.Result
	tableResults       map[string]*sqltypes.Result
	errs               map[string]error
	externalForeignKey bool
	rollbackContextErr error
	rollbackErr        error
	commitErr          error
}

func (tx *copySQLTx) Query(ctx context.Context, query string) (*sqltypes.Result, error) {
	return tx.QueryArgs(ctx, query)
}

func (tx *copySQLTx) QueryArgs(_ context.Context, query string, args ...any) (*sqltypes.Result, error) {
	tx.calls = append(tx.calls, qsArgCall{sql: query, args: args})
	if err := tx.errs[query]; err != nil {
		return nil, err
	}
	if query == copyTruncateTableSQL && len(args) == 1 {
		return tx.tableResults[args[0].(string)], nil
	}
	if query == copyExternalForeignKeySQL {
		if tx.externalForeignKey {
			return copySQLRow("t"), nil
		}
		return copySQLRow("f"), nil
	}
	if result := tx.results[query]; result != nil {
		return result, nil
	}
	return emptyResult(), nil
}

func (tx *copySQLTx) Rollback(ctx context.Context) error {
	tx.rollbackContextErr = ctx.Err()
	if err := tx.fakeTx.Rollback(ctx); err != nil {
		return err
	}
	return tx.rollbackErr
}

func (tx *copySQLTx) Commit(ctx context.Context) error {
	if err := tx.fakeTx.Commit(ctx); err != nil {
		return err
	}
	return tx.commitErr
}

type copySQLQS struct {
	fakeQS
	copyTx   *copySQLTx
	begun    bool
	beginErr error
}

func (qs *copySQLQS) BeginAdmin(context.Context) (executor.InternalTx, error) {
	qs.begun = true
	if qs.beginErr != nil {
		return nil, qs.beginErr
	}
	return qs.copyTx, nil
}

func copySQLRow(values ...string) *sqltypes.Result {
	row := &sqltypes.Row{}
	for _, value := range values {
		row.Values = append(row.Values, sqltypes.Value(value))
	}
	return &sqltypes.Result{Rows: []*sqltypes.Row{row}}
}

func copySQLSnapshotRow() *sqltypes.Result {
	return copySQLRow("7", "9", `["migration_pub"]`, "main_slot", "t",
		`[{"name":"public.healthy","oid":21,"state":"r","ordinary":true}]`)
}

func copySQLRecovery() *CopyRecovery {
	return &CopyRecovery{
		Stage: CopyRecoveryDetach, SubscriptionOID: 7, SystemID: "9",
		Tables: []CopyRecoveryTable{{Name: "public.stuck", OID: 20}},
	}
}

func copySQLStatements(tx *copySQLTx) []string {
	statements := make([]string, 0, len(tx.calls))
	for _, call := range tx.calls {
		statements = append(statements, call.sql)
	}
	return statements
}

func TestCopySnapshotIdentityAndRelations(t *testing.T) {
	qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{copySnapshotSQL: copySQLSnapshotRow()}}
	snapshot, err := newTarget(qs).CopySnapshot(t.Context(), "migration_sub")
	require.NoError(t, err)
	require.Equal(t, &CopySnapshot{
		SubscriptionOID: 7, SystemID: "9", Publications: []string{"migration_pub"},
		SlotName: "main_slot", Enabled: true,
		Relations: []CopyRelation{{Name: "public.healthy", OID: 21, State: "r", Ordinary: true}},
	}, snapshot)
	require.Equal(t, []any{"migration_sub"}, qs.adminArgs[0].args)

	qs.scriptedResults[copySnapshotSQL] = emptyResult()
	_, err = newTarget(qs).CopySnapshot(t.Context(), "migration_sub")
	require.ErrorContains(t, err, "absent from the writable target database")
}

func TestWithCopyLockReadsAfterLockAndAlwaysRollsBack(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tx := &copySQLTx{results: map[string]*sqltypes.Result{copySnapshotSQL: copySQLSnapshotRow()}}
	qs := &copySQLQS{copyTx: tx}
	callbackErr := errors.New("diagnosis failed")
	err := newTarget(qs).WithCopyLock(ctx, `migration"sub`, func(s *CopySnapshot) error {
		require.Equal(t, int64(7), s.SubscriptionOID)
		require.Equal(t, []string{
			"SET TRANSACTION ISOLATION LEVEL READ COMMITTED", "SET LOCAL lock_timeout = '1s'",
			`ALTER SUBSCRIPTION "migration""sub" SET (synchronous_commit = on)`, copySnapshotSQL,
		}, copySQLStatements(tx))
		cancel()
		return callbackErr
	})
	require.ErrorIs(t, err, callbackErr)
	require.False(t, tx.committed)
	require.True(t, tx.rolledBack)
	require.NoError(t, tx.rollbackContextErr, "cleanup must release the reserved connection even if its caller canceled")
}

func TestWithCopyLockBusyDefersWithoutSnapshot(t *testing.T) {
	lock := `ALTER SUBSCRIPTION migration_sub SET (synchronous_commit = on)`
	tx := &copySQLTx{errs: map[string]error{lock: &pgconn.PgError{Code: "55P03"}}}
	qs := &copySQLQS{copyTx: tx}
	err := newTarget(qs).WithCopyLock(t.Context(), "migration_sub", func(*CopySnapshot) error {
		t.Fatal("a live handoff must defer diagnosis")
		return nil
	})
	require.ErrorIs(t, err, ErrCopyLockBusy)
	require.NotContains(t, copySQLStatements(tx), copySnapshotSQL)
	require.True(t, tx.rolledBack)
	require.False(t, tx.committed)
}

func TestSetSubscriptionPublicationsChecksIdentity(t *testing.T) {
	qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{copySnapshotSQL: copySQLSnapshotRow()}}
	target := newTarget(qs)
	recovery := copySQLRecovery()
	recovery.SystemID = "different"
	err := target.SetSubscriptionPublications(t.Context(), "migration_sub", "recovery_pub", recovery)
	require.ErrorContains(t, err, "identity changed")
	require.Empty(t, qs.adminQueries, "identity drift must stop before changing membership")

	recovery.SystemID = "9"
	require.NoError(t, target.SetSubscriptionPublications(t.Context(), "migration_sub", `recovery"pub`, recovery))
	require.Equal(t, []string{`ALTER SUBSCRIPTION migration_sub SET PUBLICATION "recovery""pub" WITH (refresh = true, copy_data = true)`}, qs.adminQueries)
}

func TestTruncateCopyTablesLocksChecksAndDurablyCommits(t *testing.T) {
	tx := &copySQLTx{
		results:      map[string]*sqltypes.Result{copySnapshotSQL: copySQLSnapshotRow()},
		tableResults: map[string]*sqltypes.Result{"public.stuck": copySQLRow("20", "t", "f")},
	}
	qs := &copySQLQS{copyTx: tx}
	require.NoError(t, newTarget(qs).TruncateCopyTables(t.Context(), "migration_sub", copySQLRecovery()))
	statements := copySQLStatements(tx)
	lock := `LOCK TABLE ONLY public.stuck IN ACCESS EXCLUSIVE MODE`
	truncate := `TRUNCATE ONLY public.stuck CONTINUE IDENTITY RESTRICT`
	require.Less(t, slices.Index(statements, lock), slices.Index(statements, copySnapshotSQL))
	require.Less(t, slices.Index(statements, copySnapshotSQL), slices.Index(statements, copyTruncateTableSQL))
	require.Less(t, slices.Index(statements, copyTruncateTableSQL), slices.Index(statements, truncate))
	require.Contains(t, statements, "SET LOCAL synchronous_commit = on")
	require.True(t, tx.committed, "TRUNCATE must commit before the coordinator records the attach stage")
}

// A table another table's foreign key references cannot be truncated, so the
// repair deletes its rows with foreign key triggers off and still commits once.
func TestTruncateCopyTablesDeletesRowsWhenAnotherTableReferencesThem(t *testing.T) {
	tx := &copySQLTx{
		results:            map[string]*sqltypes.Result{copySnapshotSQL: copySQLSnapshotRow()},
		tableResults:       map[string]*sqltypes.Result{"public.stuck": copySQLRow("20", "t", "f")},
		externalForeignKey: true,
	}
	require.NoError(t, newTarget(&copySQLQS{copyTx: tx}).TruncateCopyTables(t.Context(), "migration_sub", copySQLRecovery()))
	statements := copySQLStatements(tx)
	for _, sql := range statements {
		require.False(t, strings.HasPrefix(sql, "TRUNCATE "), "a referenced table cannot be truncated")
	}
	require.Less(t, slices.Index(statements, copyExternalForeignKeySQL), slices.Index(statements, "SET LOCAL session_replication_role = replica"))
	require.Less(t, slices.Index(statements, "SET LOCAL session_replication_role = replica"), slices.Index(statements, "DELETE FROM ONLY public.stuck"))
	require.Equal(t, []any{"{20}"}, tx.calls[slices.IndexFunc(tx.calls, func(c qsArgCall) bool { return c.sql == copyExternalForeignKeySQL })].args)
	require.True(t, tx.committed)
}

func TestTruncateCopyTablesRefusesChangedIdentityOrMembership(t *testing.T) {
	for _, tc := range []struct {
		name     string
		row      *sqltypes.Result
		recovery func(*CopyRecovery)
	}{
		{name: "recreated relation", row: copySQLRow("999", "t", "f")},
		{name: "partition or inherited table", row: copySQLRow("20", "f", "f")},
		{name: "another subscription", row: copySQLRow("20", "t", "t")},
		{name: "subscription recreated", recovery: func(r *CopyRecovery) { r.SubscriptionOID++ }},
		{name: "different target", recovery: func(r *CopyRecovery) { r.SystemID = "other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := &copySQLTx{
				results:      map[string]*sqltypes.Result{copySnapshotSQL: copySQLSnapshotRow()},
				tableResults: map[string]*sqltypes.Result{"public.stuck": tc.row},
			}
			qs := &copySQLQS{copyTx: tx}
			recovery := copySQLRecovery()
			if tc.recovery != nil {
				tc.recovery(recovery)
			}
			require.Error(t, newTarget(qs).TruncateCopyTables(t.Context(), "migration_sub", recovery))
			for _, sql := range copySQLStatements(tx) {
				require.False(t, strings.HasPrefix(sql, "TRUNCATE "), "must refuse before destructive statement")
			}
			require.False(t, tx.committed)
			require.True(t, tx.rolledBack)
		})
	}
}

func TestTruncateCopyTablesRequiresDetachStage(t *testing.T) {
	qs := &copySQLQS{}
	recovery := copySQLRecovery()
	recovery.Stage = CopyRecoveryAttach
	require.ErrorContains(t, newTarget(qs).TruncateCopyTables(t.Context(), "migration_sub", recovery), "detach-stage")
	require.False(t, qs.begun)
}

func TestValidatePlainCopyPublication(t *testing.T) {
	tables := []copyPublicationTable{{Name: "public.b", Ordinary: true}, {Name: "public.a", Ordinary: true}}
	require.NoError(t, validatePlainCopyPublication(false, false, true, false, true, tables, []string{"public.a", "public.b"}))
	require.NoError(t, validatePlainCopyPublication(false, false, true, false, true, nil, nil))
	for _, tc := range []struct {
		name                             string
		all, root, changes, schemas, gen bool
	}{
		{name: "all tables", all: true, changes: true, gen: true},
		{name: "partition roots", root: true, changes: true, gen: true},
		{name: "omitted change kinds", gen: true},
		{name: "schemas", schemas: true, changes: true, gen: true},
		{name: "generated columns", changes: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, validatePlainCopyPublication(tc.all, tc.root, tc.changes, tc.schemas, tc.gen, tables, []string{"public.a", "public.b"}))
		})
	}
	for _, table := range []copyPublicationTable{
		{Name: "public.a"},
		{Name: "public.a", Ordinary: true, Filtered: true},
		{Name: "public.a", Ordinary: true, Columns: true},
	} {
		require.Error(t, validatePlainCopyPublication(false, false, true, false, true, []copyPublicationTable{table}, []string{"public.a"}))
	}
	require.ErrorContains(t, validatePlainCopyPublication(false, false, true, false, true, tables, []string{"public.a"}), "table set changed")
}

func TestCopyPublicationSQLSupportsPostgreSQL14(t *testing.T) {
	query14, err := copyPublicationSQLForVersion(140023)
	require.NoError(t, err)
	require.NotContains(t, query14, "pg_publication_namespace")
	require.NotContains(t, query14, "pr.prqual")
	require.NotContains(t, query14, "pr.prattrs")
	require.Contains(t, query14, "(to_jsonb(pr)->>'prqual') IS NOT NULL")
	query17, err := copyPublicationSQLForVersion(170011)
	require.NoError(t, err)
	require.Equal(t, copyPublicationSQL, query17)
	_, err = copyPublicationSQLForVersion(130025)
	require.ErrorContains(t, err, "PostgreSQL 14 or newer")
}

func TestCopySnapshotRejectsUnreadableState(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		name    string
		qs      *fakeQS
		wantErr string
	}{
		{"query fails", &fakeQS{scriptedErrs: map[string]error{copySnapshotSQL: boom}}, "read table copy state"},
		{"wrong shape", &fakeQS{scriptedResults: map[string]*sqltypes.Result{copySnapshotSQL: copySQLRow("7")}}, "decode table copy state"},
		{"bad publications", &fakeQS{scriptedResults: map[string]*sqltypes.Result{
			copySnapshotSQL: copySQLRow("7", "9", "not json", "main_slot", "t", "[]"),
		}}, "decode subscription publications"},
		{"bad relations", &fakeQS{scriptedResults: map[string]*sqltypes.Result{
			copySnapshotSQL: copySQLRow("7", "9", "[]", "main_slot", "t", "not json"),
		}}, "decode subscription tables"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := newTarget(tc.qs).CopySnapshot(t.Context(), "migration_sub")
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestWithCopyLockReportsFailures(t *testing.T) {
	boom := errors.New("boom")
	callback := func(*CopySnapshot) error {
		t.Fatal("the callback must not run when the lock or snapshot fails")
		return nil
	}

	qs := &copySQLQS{beginErr: boom}
	require.ErrorIs(t, newTarget(qs).WithCopyLock(t.Context(), "migration_sub", callback), boom)

	tx := &copySQLTx{errs: map[string]error{"SET LOCAL lock_timeout = '1s'": boom}}
	err := newTarget(&copySQLQS{copyTx: tx}).WithCopyLock(t.Context(), "migration_sub", callback)
	require.ErrorIs(t, err, boom)
	require.NotErrorIs(t, err, ErrCopyLockBusy, "only a lock timeout defers diagnosis")
	require.True(t, tx.rolledBack)

	tx = &copySQLTx{errs: map[string]error{copySnapshotSQL: boom}}
	require.ErrorIs(t, newTarget(&copySQLQS{copyTx: tx}).WithCopyLock(t.Context(), "migration_sub", callback), boom)

	tx = &copySQLTx{
		results:     map[string]*sqltypes.Result{copySnapshotSQL: copySQLSnapshotRow()},
		rollbackErr: boom,
	}
	err = newTarget(&copySQLQS{copyTx: tx}).WithCopyLock(t.Context(), "migration_sub", func(*CopySnapshot) error { return nil })
	require.ErrorIs(t, err, boom, "a connection that cannot be released is reported")
	require.ErrorContains(t, err, "release table copy transaction")
}

func TestIsCopyLockBusy(t *testing.T) {
	require.True(t, isCopyLockBusy(&pgconn.PgError{Code: "55P03"}))
	require.True(t, isCopyLockBusy(fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: "55P03"})))
	require.False(t, isCopyLockBusy(&pgconn.PgError{Code: "40001"}))
	require.False(t, isCopyLockBusy(errors.New("plain")))
}

func TestSetSubscriptionPublicationsReportsFailures(t *testing.T) {
	boom := errors.New("boom")
	_, err := newTarget(&fakeQS{scriptedErrs: map[string]error{copySnapshotSQL: boom}}).CopySnapshot(t.Context(), "migration_sub")
	require.ErrorIs(t, err, boom)
	err = newTarget(&fakeQS{scriptedErrs: map[string]error{copySnapshotSQL: boom}}).
		SetSubscriptionPublications(t.Context(), "migration_sub", "recovery_pub", copySQLRecovery())
	require.ErrorIs(t, err, boom)

	alter := `ALTER SUBSCRIPTION migration_sub SET PUBLICATION recovery_pub WITH (refresh = true, copy_data = true)`
	qs := &fakeQS{
		scriptedResults: map[string]*sqltypes.Result{copySnapshotSQL: copySQLSnapshotRow()},
		scriptedErrs:    map[string]error{alter: boom},
	}
	err = newTarget(qs).SetSubscriptionPublications(t.Context(), "migration_sub", "recovery_pub", copySQLRecovery())
	require.ErrorIs(t, err, boom)
	require.ErrorContains(t, err, "refresh table copy subscription")
}

func TestTruncateCopyTablesReportsFailures(t *testing.T) {
	boom := errors.New("boom")
	statement := func(sql string) map[string]error { return map[string]error{sql: boom} }
	for _, tc := range []struct {
		name string
		errs map[string]error
		rows map[string]*sqltypes.Result
		want string
	}{
		{name: "isolation", errs: statement("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")},
		{name: "lock timeout", errs: statement("SET LOCAL lock_timeout = '1s'")},
		{name: "durability", errs: statement("SET LOCAL synchronous_commit = on"), want: "require durable"},
		{name: "subscription lock", errs: statement("ALTER SUBSCRIPTION migration_sub SET (synchronous_commit = on)"), want: "lock subscription"},
		{name: "table lock", errs: statement("LOCK TABLE ONLY public.stuck IN ACCESS EXCLUSIVE MODE"), want: "lock table copy recovery tables"},
		{name: "snapshot", errs: statement(copySnapshotSQL)},
		{name: "guard query", errs: statement(copyTruncateTableSQL), want: "truncation guard"},
		{name: "guard row missing", rows: map[string]*sqltypes.Result{"public.stuck": emptyResult()}, want: "truncation guard"},
		{name: "foreign key query", errs: statement(copyExternalForeignKeySQL), want: "read foreign keys"},
		{name: "truncate", errs: statement("TRUNCATE ONLY public.stuck CONTINUE IDENTITY RESTRICT"), want: "truncate detached table copies"},
		{name: "commit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := &copySQLTx{
				results:      map[string]*sqltypes.Result{copySnapshotSQL: copySQLSnapshotRow()},
				tableResults: map[string]*sqltypes.Result{"public.stuck": copySQLRow("20", "t", "f")},
				errs:         tc.errs,
			}
			if tc.rows != nil {
				tx.tableResults = tc.rows
			}
			if tc.name == "commit" {
				tx.commitErr = boom
			}
			err := newTarget(&copySQLQS{copyTx: tx}).TruncateCopyTables(t.Context(), "migration_sub", copySQLRecovery())
			require.Error(t, err)
			if tc.errs != nil {
				require.ErrorIs(t, err, boom)
			}
			if tc.want != "" {
				require.ErrorContains(t, err, tc.want)
			}
			require.True(t, tx.rolledBack)
		})
	}

	for name, errs := range map[string]map[string]error{
		"replication role": statement("SET LOCAL session_replication_role = replica"),
		"delete":           statement("DELETE FROM ONLY public.stuck"),
	} {
		t.Run(name, func(t *testing.T) {
			tx := &copySQLTx{
				results:            map[string]*sqltypes.Result{copySnapshotSQL: copySQLSnapshotRow()},
				tableResults:       map[string]*sqltypes.Result{"public.stuck": copySQLRow("20", "t", "f")},
				externalForeignKey: true,
				errs:               errs,
			}
			err := newTarget(&copySQLQS{copyTx: tx}).TruncateCopyTables(t.Context(), "migration_sub", copySQLRecovery())
			require.ErrorIs(t, err, boom)
			require.False(t, tx.committed)
			require.True(t, tx.rolledBack)
		})
	}

	qs := &copySQLQS{beginErr: boom}
	require.ErrorIs(t, newTarget(qs).TruncateCopyTables(t.Context(), "migration_sub", copySQLRecovery()), boom)

	for name, tables := range map[string][]CopyRecoveryTable{
		"unnamed":   {{Name: "", OID: 20}},
		"no oid":    {{Name: "public.stuck", OID: 0}},
		"duplicate": {{Name: "public.stuck", OID: 20}, {Name: "public.stuck", OID: 20}},
	} {
		t.Run(name, func(t *testing.T) {
			recovery := copySQLRecovery()
			recovery.Tables = tables
			tx := &copySQLTx{}
			err := newTarget(&copySQLQS{copyTx: tx}).TruncateCopyTables(t.Context(), "migration_sub", recovery)
			require.ErrorContains(t, err, "invalid or duplicate")
			require.False(t, tx.committed)
		})
	}
}
