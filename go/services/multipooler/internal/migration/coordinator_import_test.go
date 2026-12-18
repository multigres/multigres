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
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// A migration is an import from a foreign tablegroup: its row commits with the
// import's catalog operation, and is removed with its cancellation.

func importParams() CreateParams {
	return CreateParams{
		SourceTableGroup: testSourceTableGroup,
		TargetDatabase:   "app",
		TargetTableGroup: "default",
		Name:             "v2_in",
		Tables:           []string{"*"},
	}
}

func TestCreateMigration_CreatesTheImport(t *testing.T) {
	tc := newTestCoord(t)
	tc.catalog.members[testSourceTableGroup] = []string{"app.items", "public.orders"}
	tc.src.resolved = []string{"app.items", "public.orders"}

	p, err := tc.c.CreateMigration(context.Background(), importParams())
	require.NoError(t, err)

	m := tc.store.migs[p.ID]
	require.NotNil(t, m)
	assert.Equal(t, testSourceTableGroup, m.SourceTableGroup)
	assert.Equal(t, "0-inf", m.SourceShard)
	assert.Equal(t, [][]string{{"app.items", "public.orders"}}, tc.diffed, "the tablegroup's tables are checked against the source")
	assert.Equal(t, [][]string{{"app.items", "public.orders"}}, tc.src.validated, "the tablegroup's tables are validated as named tables")
	assert.Equal(t, []string{"app.items", "public.orders"}, m.Tables, "FOR ALL TABLES is the tablegroup's tables")
	assert.Equal(t, m.Tables, tc.catalog.tables[m.OperationID], "the catalog checks the list the row stores")
	assert.Equal(t, defaultConnID, m.ConnectionID, "the connection that serves the source tablegroup")
	require.NotEmpty(t, m.OperationID)
	assert.Equal(t, map[string]string{m.OperationID: testSourceTableGroup}, tc.catalog.created)
	assert.Equal(t, p.ID, tc.catalog.migrationIDs[m.OperationID], "the operation names its migration")
	assert.Equal(t, m.OperationID, p.OperationID)
	assert.Equal(t, testSourceTableGroup, p.SourceTableGroup)
	assert.Equal(t, "src", p.ConnectionName)
}

func TestCreateMigration_RefusedSourceCreatesNothing(t *testing.T) {
	refused := mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSFeatureNotSupported, "not a foreign tablegroup", ""), mtrpcpb.Code_UNIMPLEMENTED)

	t.Run("at resolution", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.catalog.resolveErr = refused
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.ErrorIs(t, err, refused, "the catalog's error, with its SQLSTATE, reaches the caller")
		assert.Empty(t, tc.store.migs)
		assert.Empty(t, tc.dialed, "the source is not validated")
	})
	t.Run("at the catalog write", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.src.resolved = []string{"public.orders"}
		tc.catalog.createErr = refused
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.ErrorIs(t, err, refused)
		assert.Empty(t, tc.store.migs, "no row without its operation")
		assert.Empty(t, tc.store.journalEvents(0))
	})
	t.Run("an unknown source", func(t *testing.T) {
		tc := newTestCoord(t)
		p := importParams()
		p.SourceTableGroup = "nope"
		_, err := tc.c.CreateMigration(context.Background(), p)
		require.ErrorContains(t, err, `tablegroup "nope" does not exist`)
		assert.Empty(t, tc.store.migs)
	})
}

// A migration from a foreign tablegroup takes all its tables: those ADD
// TABLES IN SCHEMA registered.
func TestCreateMigration_TakesAllTheTablegroupsTables(t *testing.T) {
	for name, tables := range map[string][]string{
		"named tables":      {"public.orders"},
		"a schema":          {"public.*"},
		"all and a table":   {"*", "public.orders"},
		"a table and all":   {"public.orders", "*"},
		"the same wildcard": {"*", "*"},
	} {
		t.Run(name, func(t *testing.T) {
			tc := newTestCoord(t)
			p := importParams()
			p.Tables = tables
			_, err := tc.c.CreateMigration(context.Background(), p)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_UNIMPLEMENTED, mterrors.Code(err), "error: %v", err)
			assert.Equal(t, mterrors.PgSSFeatureNotSupported, mterrors.ExtractSQLSTATE(err))
			assert.ErrorContains(t, err, "a migration takes all its tables (FOR ALL TABLES)")
			assert.Empty(t, tc.dialed)
			assert.Empty(t, tc.catalog.created)
		})
	}
}

func TestCreateMigration_RefusesATablegroupWithoutTables(t *testing.T) {
	tc := newTestCoord(t)
	tc.catalog.members[testSourceTableGroup] = nil
	_, err := tc.c.CreateMigration(context.Background(), importParams())
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	var diag *mterrors.PgDiagnostic
	require.ErrorAs(t, err, &diag)
	assert.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code)
	assert.Equal(t, `foreign tablegroup "v2" has no tables`, diag.Message)
	assert.Equal(t, "ALTER FOREIGN TABLEGROUP v2 ADD TABLES IN SCHEMA registers them.", diag.Hint)
	assert.Empty(t, tc.dialed, "the source is not opened")
	assert.Empty(t, tc.diffed)
	assert.Empty(t, tc.catalog.created)
}

// The tablegroup's tables must be every table its selectors resolve to now,
// and no other: the migration is refused on any difference, naming the
// tables, before the source is validated.
func TestCreateMigration_RefusesTablesThatNoLongerMatchTheSource(t *testing.T) {
	many := make([]string, maxNamedImportTables+2)
	for i := range many {
		many[i] = fmt.Sprintf("public.t%02d", i)
	}
	for _, tt := range []struct {
		name           string
		missing, extra []string
		detail         string
	}{
		{
			name: "a table not registered", missing: []string{"public.items"},
			detail: "Not in the tablegroup: public.items.",
		},
		{
			name: "a table the source lost", extra: []string{"public.orders"},
			detail: "No longer in the external database: public.orders.",
		},
		{
			name: "both", missing: []string{"app.a", "app.b"}, extra: []string{"public.orders"},
			detail: "Not in the tablegroup: app.a, app.b. No longer in the external database: public.orders.",
		},
		{
			name: "many", missing: many,
			detail: "Not in the tablegroup: public.t00, public.t01, public.t02, public.t03, public.t04, public.t05, " +
				"public.t06, public.t07, public.t08, public.t09, public.t10, public.t11, public.t12, public.t13, " +
				"public.t14, public.t15, public.t16, public.t17, public.t18, public.t19, and 2 more.",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tc := newTestCoord(t)
			tc.missing, tc.extra = tt.missing, tt.extra
			tc.catalog.selectors[testSourceTableGroup] = SchemaSelectors([]string{"public", "App"})
			_, err := tc.c.CreateMigration(context.Background(), importParams())
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
			var diag *mterrors.PgDiagnostic
			require.ErrorAs(t, err, &diag)
			assert.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code)
			assert.Equal(t, `the tables of foreign tablegroup "v2" no longer match its external database`, diag.Message)
			assert.Equal(t, tt.detail, diag.Detail)
			assert.Equal(t, `ALTER FOREIGN TABLEGROUP v2 DROP ALL TABLES, then ALTER FOREIGN TABLEGROUP v2 ADD TABLES IN SCHEMA public, "App", registers its current tables.`, diag.Hint)
			assert.Equal(t, [][]TableSelector{SchemaSelectors([]string{"public", "App"})}, tc.diffedSelectors,
				"the check resolves the stored selectors")
			assert.Empty(t, tc.src.validated, "the source is not validated")
			assert.Empty(t, tc.catalog.created)
			assert.Empty(t, tc.store.migs)
		})
	}
	t.Run("the check fails", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.diffErr = errors.New("connection refused")
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.ErrorContains(t, err, "connection refused")
		assert.Empty(t, tc.catalog.created)
	})
}

func TestCreateMigration_NeedsTheCatalog(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.catalog = nil
	_, err := tc.c.CreateMigration(context.Background(), importParams())
	require.ErrorContains(t, err, "does not serve the catalog")
}

func TestDropMigration_ForceCancelsTheImport(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.resolved = []string{"public.orders"}
	ctx := context.Background()
	p, err := tc.c.CreateMigration(ctx, importParams())
	require.NoError(t, err)
	opID := tc.store.migs[p.ID].OperationID

	_, err = tc.c.DropMigration(ctx, Ref{Name: "v2_in"}, DropOptions{Force: true})
	require.NoError(t, err)
	assert.Empty(t, tc.store.migs, "the row is gone")
	assert.Equal(t, []string{opID}, tc.catalog.cancelled)
	assert.Equal(t, []string{cancelledImportReason}, tc.catalog.reasons)
	assert.Empty(t, tc.catalog.created, "the operation went with it")
	assert.Contains(t, tc.store.journalEvents(p.ID), JournalEventDrop)
}

// A cancellation that fails keeps the row, so the drop can be retried: the
// teardown is idempotent, and so is cancelling a cancelled import.
func TestDropMigration_ForceKeepsTheRowWhenTheCancellationFails(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.resolved = []string{"public.orders"}
	ctx := context.Background()
	p, err := tc.c.CreateMigration(ctx, importParams())
	require.NoError(t, err)

	tc.catalog.cancelErr = errors.New("catalog primary unavailable")
	_, err = tc.c.DropMigration(ctx, Ref{ID: p.ID}, DropOptions{Force: true})
	require.ErrorContains(t, err, "catalog primary unavailable")
	require.Contains(t, tc.store.migs, p.ID)

	tc.catalog.cancelErr = nil
	_, err = tc.c.DropMigration(ctx, Ref{ID: p.ID}, DropOptions{Force: true})
	require.NoError(t, err)
	assert.Empty(t, tc.store.migs)
}

// An import completes by switching first, which is not supported yet: a
// graceful drop and PHASE EXPORT are refused, and the migration is untouched.
// PHASE EXPORT must never finish the import's catalog operation: only DROP
// MIGRATION does, and the gateway refuses schema changes until then.
func TestImport_CannotSwitchOrCompleteYet(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.resolved = []string{"public.orders"}
	tc.tgt.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 1}
	ctx := context.Background()
	p, err := tc.c.CreateMigration(ctx, importParams())
	require.NoError(t, err)
	_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err, "copying is allowed")
	phase := tc.store.migs[p.ID].Phase

	_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionExport, ActivateOptions{})
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_UNIMPLEMENTED, mterrors.Code(err), "error: %v", err)
	assert.Contains(t, err.Error(), "PHASE EXPORT")

	for name, opts := range map[string]DropOptions{"graceful": {}, "wait": {Wait: true}} {
		_, err = tc.c.DropMigration(ctx, Ref{ID: p.ID}, opts)
		require.Error(t, err, name)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err), "%s: %v", name, err)
		var diag *mterrors.PgDiagnostic
		require.True(t, errors.As(err, &diag), name)
		assert.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code)
		assert.Contains(t, diag.Hint+diag.Detail, "FORCE")
	}
	assert.Equal(t, phase, tc.store.migs[p.ID].Phase, "nothing ran")
	assert.Empty(t, tc.catalog.cancelled)
}

// A migration with no catalog operation is dropped as before, without the
// catalog.
func TestDropMigration_WithoutAnOperation(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCreated})
	tc.c.catalog = nil
	_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{Force: true})
	require.NoError(t, err)
	assert.Empty(t, tc.store.migs)
}

// Ending an import leaves the source's tables and data in place: teardown
// removes only what the import added to the source for replication.
func TestDropMigration_ImportLeavesTheSourceTables(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.resolved = []string{"public.orders"}
	ctx := context.Background()
	p, err := tc.c.CreateMigration(ctx, importParams())
	require.NoError(t, err)
	_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err)

	tc.log = nil
	_, err = tc.c.DropMigration(ctx, Ref{ID: p.ID}, DropOptions{Force: true})
	require.NoError(t, err)
	var sourceCalls []string
	for _, call := range tc.log {
		if strings.HasPrefix(call, "source.") {
			sourceCalls = append(sourceCalls, call)
		}
	}
	require.NotEmpty(t, sourceCalls, "teardown reaches the source")
	for _, call := range sourceCalls {
		assert.True(t, strings.HasPrefix(call, "source.DropPublication") ||
			strings.HasPrefix(call, "source.DropFailbackApplyRole") ||
			strings.HasPrefix(call, "source.SetReadOnly(false)"),
			"teardown must only undo replication on the source, got %s", call)
	}
}

// The first PHASE IMPORT checks the migration's tables against the source
// again, just before the dump and before the drain: the dump copies whole
// schemas, so a table created since would be copied empty.
func TestImportSetup_ChecksTheTablesAgain(t *testing.T) {
	// started creates the import, then makes the source change as change
	// does, and runs the first PHASE IMPORT, counting the drains.
	started := func(t *testing.T, change func(tc *testCoord)) (*testCoord, int, error) {
		t.Helper()
		tc := importCoord(t)
		ctx := context.Background()
		p, err := tc.c.CreateMigration(ctx, importParams())
		require.NoError(t, err)
		tc.diffed, tc.diffedSelectors = nil, nil
		tc.log = tc.log[:0]
		change(tc)
		drained := 0
		tc.c.drainForImport = func(context.Context) error { drained++; return nil }
		_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
		return tc, drained, err
	}

	t.Run("unchanged", func(t *testing.T) {
		tc, drained, err := started(t, func(*testCoord) {})
		require.NoError(t, err)
		assert.Equal(t, 1, drained)
		assert.Equal(t, [][]string{{"app.items", "public.orders"}}, tc.diffed, "the migration's own tables are compared")
		assert.Equal(t, [][]TableSelector{SchemaSelectors([]string{"app", "public"})}, tc.diffedSelectors,
			"with the source's stored selectors")
	})
	t.Run("a table created and one dropped since", func(t *testing.T) {
		tc, drained, err := started(t, func(tc *testCoord) {
			tc.missing, tc.extra = []string{"app.new"}, []string{"public.orders"}
		})
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, `the tables of migration "v2_in" no longer match the external database of foreign tablegroup "v2"`, diag.Message)
		assert.Equal(t, "Not in the migration: app.new. No longer in the external database: public.orders.", diag.Detail)
		assert.Equal(t, "A migration's tables are fixed when it is created. DROP MIGRATION v2_in FORCE cancels it; "+
			"then ALTER FOREIGN TABLEGROUP v2 DROP ALL TABLES, then ALTER FOREIGN TABLEGROUP v2 ADD TABLES IN SCHEMA app, public "+
			"registers the current tables, and CREATE MIGRATION creates it again.", diag.Hint)
		assert.Zero(t, drained, "the shard is not drained")
		assert.NotContains(t, tc.log, "source.DumpSchemas", "nothing is dumped")
		assert.Equal(t, PhaseFailed, tc.store.migs[mustOnlyID(t, tc)].Phase)
	})
	t.Run("a migration without a name", func(t *testing.T) {
		err := staleMigrationTables(&Migration{ID: 7, SourceTableGroup: "v2"}, SchemaSelectors([]string{"app"}), []string{"app.new"}, nil)
		var diag *mterrors.PgDiagnostic
		require.ErrorAs(t, err, &diag)
		assert.Contains(t, diag.Message, `migration "7"`)
		assert.Contains(t, diag.Hint, "DROP MIGRATION ... FORCE cancels it")
	})
	t.Run("a table no longer owned", func(t *testing.T) {
		_, drained, err := started(t, func(tc *testCoord) { tc.notOwned = []string{"app.items"} })
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Contains(t, diag.Message, "hold tables the connection's role does not own: app.items")
		assert.Zero(t, drained)
	})
	t.Run("a table made unlogged", func(t *testing.T) {
		_, drained, err := started(t, func(tc *testCoord) { tc.unlogged = []string{"app.items"} })
		_ = requirePgCode(t, err, mtrpcpb.Code_UNIMPLEMENTED, mterrors.PgSSFeatureNotSupported)
		assert.Zero(t, drained)
	})
	t.Run("the catalog cannot be read", func(t *testing.T) {
		_, drained, err := started(t, func(tc *testCoord) { tc.catalog.resolveErr = errors.New("catalog unavailable") })
		require.ErrorContains(t, err, "catalog unavailable")
		assert.Zero(t, drained)
	})
	t.Run("the tablegroup's members changed since", func(t *testing.T) {
		tc, drained, err := started(t, func(tc *testCoord) {
			tc.catalog.members[testSourceTableGroup] = []string{"app.items", "app.new"}
			tc.catalog.selectors[testSourceTableGroup] = SchemaSelectors([]string{"app", "public"})
		})
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, `the tables of foreign tablegroup "v2" changed since migration "v2_in" was created`, diag.Message)
		assert.Equal(t, "Not in the migration: app.new. No longer in the tablegroup: public.orders.", diag.Detail)
		assert.Contains(t, diag.Hint, "DROP MIGRATION v2_in FORCE cancels it")
		assert.Empty(t, tc.diffed, "the external database is not compared")
		assert.Zero(t, drained)
	})
	t.Run("the source cannot be compared", func(t *testing.T) {
		_, drained, err := started(t, func(tc *testCoord) { tc.diffErr = errors.New("connection refused") })
		require.ErrorContains(t, err, "connection refused")
		assert.Zero(t, drained)
	})
	t.Run("a quiesce role gone since", func(t *testing.T) {
		_, drained, err := started(t, func(tc *testCoord) { tc.src.checkRolesErr = errors.New(`quiesce role "app" does not exist`) })
		require.ErrorContains(t, err, `quiesce role "app" does not exist`)
		assert.Zero(t, drained)
	})
}

// mustOnlyID returns the id of the one migration in tc's store.
func mustOnlyID(t *testing.T, tc *testCoord) int64 {
	t.Helper()
	require.Len(t, tc.store.migs, 1)
	for id := range tc.store.migs {
		return id
	}
	return 0
}
