// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package manager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

const (
	addTables  = multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_ADD
	dropTables = multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_DROP
)

// resolveStub records the calls to a stubbed resolveSourceTables.
type resolveStub struct {
	calls     int
	selectors []migration.TableSelector
}

// stubResolve answers resolveSourceTables with resolved or err for the rest of
// the test, recording each call's selectors.
func stubResolve(t *testing.T, resolved *migration.SourceTables, err error) *resolveStub {
	t.Helper()
	stub := &resolveStub{}
	prev := resolveSourceTables
	resolveSourceTables = func(_ context.Context, conn *backingconn.Conn, selectors []migration.TableSelector) (*migration.SourceTables, error) {
		stub.calls++
		stub.selectors = selectors
		assert.Equal(t, "db.example.com", conn.Hosts[0], "the tablegroup's connection is dialed")
		return resolved, err
	}
	t.Cleanup(func() { resolveSourceTables = prev })
	return stub
}

// expectForeignRead answers ADD's read of the tablegroup, before the lock:
// one row with the given state, connection and member count, or none when
// state is empty. An empty connection is a managed tablegroup.
func (env *tableGroupTestEnv) expectForeignRead(state, connection, owner string, members int64) {
	var rows [][]any
	if state != "" {
		conninfo := ""
		if connection != "" {
			conn, err := backingconn.ParseDSN(backingDSN)
			if err != nil {
				panic(err)
			}
			conn.Complete()
			data, err := json.Marshal(conn)
			if err != nil {
				panic(err)
			}
			conninfo = string(data)
		}
		rows = [][]any{{testTableGroupID, state, connection, owner, conninfo, members}}
	}
	env.expect("^"+regexp.QuoteMeta(selectForeignTableGroupSQL)+"$",
		[]string{"tablegroup_id", "state", "name", "owner_role", "conninfo", "count"}, rows)
}

// expectForeignLock answers the locked read of the tablegroup in a write:
// id in state, served by connection (managed when empty).
func (env *tableGroupTestEnv) expectForeignLock(id int64, state, connection string) {
	env.dropLookupOn(connection, []any{id, state})
}

// expectUnused answers the checks that no rule and no unfinished operation
// uses the tablegroup: rules counts the rules, and opKind names an unfinished
// operation when set.
func (env *tableGroupTestEnv) expectUnused(rules int64, opKind string) {
	env.expect("^"+regexp.QuoteMeta(countTableGroupRulesSQL)+"$", []string{"count"}, [][]any{{rules}})
	var ops [][]any
	if opKind != "" {
		ops = [][]any{{testOpID, opKind}}
	}
	env.expect("^"+regexp.QuoteMeta(selectTableGroupOperationSQL)+"$", []string{"operation_id", "kind"}, ops)
}

// expectConnectionUse answers the check, under the lock, that the caller may
// use the tablegroup's connection: owned by owner, and denied when denied.
func (env *tableGroupTestEnv) expectConnectionUse(owner string, denied bool) {
	env.expect("^"+regexp.QuoteMeta(selectConnectionOwnerSQL)+"$", []string{"owner_role"}, [][]any{{owner}})
	var rows [][]any
	if denied {
		rows = [][]any{{int64(1)}}
	}
	env.expect("^"+regexp.QuoteMeta(migration.ConnectionUseDeniedSQL)+"$", []string{"?column?"}, rows)
}

// expectSelected answers the reads of the schemas the tablegroup selects:
// pre before the lock, and locked under it.
func (env *tableGroupTestEnv) expectSelected(pre, locked []string) {
	rowsOf := func(schemas []string) [][]any {
		rows := make([][]any, len(schemas))
		for i, s := range schemas {
			rows[i] = []any{s}
		}
		return rows
	}
	pattern := "^" + regexp.QuoteMeta(selectTableGroupSchemasSQL) + "$"
	env.qs.AddQueryPatternOnce(pattern, mock.MakeQueryResult([]string{"schema_name"}, rowsOf(pre)))
	env.expect(pattern, []string{"schema_name"}, rowsOf(locked))
}

// expectDeleteSelectors answers DROP's delete of the selectors.
func (env *tableGroupTestEnv) expectDeleteSelectors() {
	env.expect("^"+regexp.QuoteMeta(deleteTableGroupSelectorsSQL)+"$", nil, nil)
}

func twoSourceTables() *migration.SourceTables {
	return &migration.SourceTables{
		Schemas:  []string{"public", "app"},
		Tables:   []migration.SourceTable{{Schema: "app", Name: "items"}, {Schema: "public", Name: "orders"}},
		NotOwned: []string{"public.audit"},
	}
}

func addRequest(name string) *multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest {
	return &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{Name: name, Action: addTables, Schemata: []string{"public", "app"}, CallerRole: "alice"}
}

func requireDiag(t *testing.T, err error, code mtrpcpb.Code, sqlstate string) *mterrors.PgDiagnostic {
	t.Helper()
	require.Error(t, err)
	assert.Equal(t, code, mterrors.Code(err), "error: %v", err)
	var diag *mterrors.PgDiagnostic
	require.True(t, errors.As(err, &diag), "want a PgDiagnostic, got %v", err)
	assert.Equal(t, sqlstate, diag.Code, diag.Message)
	return diag
}

func TestAddForeignTableGroupTables_RegistersTheResolvedTables(t *testing.T) {
	env := newCatalogTestEnv(t)
	resolved := twoSourceTables()
	resolved.ExtensionOwned = []string{"public.spatial_ref_sys"}
	stub := stubResolve(t, resolved, nil)
	env.expectLock()
	env.expectForeignRead(tableGroupStateActive, "src", "", 0)
	env.expectSelected(nil, nil)
	env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
	env.expectUnused(0, "")
	env.expect("^"+regexp.QuoteMeta(countTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{int64(0)}})
	env.expect("^"+regexp.QuoteMeta(selectRegisteredTablesSQL)+"$", []string{"schema_name", "table_name", "name"}, nil)
	env.expect("^"+regexp.QuoteMeta(insertTableGroupSelectorsSQL)+"$", nil, nil)
	env.expect("^"+regexp.QuoteMeta(insertTableGroupMembersSQL)+"$", nil, nil)
	env.expectCatalogRows()
	env.expectAdvance(5)
	env.expectCommit()

	req := addRequest("v2")
	req.Schemata = []string{"public", "app", "public"}
	resp, err := env.pm.AlterForeignTableGroupTables(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, 1, stub.calls)
	assert.Equal(t, migration.SchemaSelectors([]string{"public", "app"}), stub.selectors, "a schema named twice is selected once")
	assert.Equal(t, int64(2), resp.Added)
	assert.Equal(t, int64(2), resp.MemberCount)
	assert.Equal(t, []string{
		`resolved the tables of connection "src" in schemas public, app`,
		`skipped 1 table(s) the connection's role does not own: public.audit`,
		`skipped 1 table(s) that belong to an extension: public.spatial_ref_sys`,
	}, resp.Notices)

	inserts := env.argsOf("INSERT INTO multigres.tablegroup_table")
	require.Len(t, inserts, 1)
	assert.Equal(t, []any{[]string{"app", "public"}, []string{"items", "orders"}, testTableGroupID}, inserts[0])
	selectors := env.argsOf("INSERT INTO multigres.foreign_tablegroup_selector")
	require.Len(t, selectors, 1, "the selectors are stored with the members")
	assert.Equal(t, []any{testTableGroupID, []string{"schema", "schema"}, []string{"public", "app"}, []string{"", ""}}, selectors[0])
	assert.Len(t, env.queriesMatching("plan_epoch = plan_epoch + 1"), 1, "placement invalidates cached plans")
	assert.Len(t, env.queriesMatching("COMMIT"), 1)
}

// What ADD reads before resolving refuses the statement before the external
// database is dialed.
func TestAddForeignTableGroupTables_RefusedBeforeResolving(t *testing.T) {
	cases := []struct {
		name                     string
		state, connection, owner string
		members                  int64
		denied                   bool
		code                     mtrpcpb.Code
		contains                 string
		sqlstate, hint           string
	}{
		{name: "missing", code: mtrpcpb.Code_NOT_FOUND, contains: `tablegroup "v2" does not exist`},
		{
			name: "managed", state: tableGroupStateActive, code: mtrpcpb.Code_INVALID_ARGUMENT,
			contains: "is not a foreign tablegroup", sqlstate: mterrors.PgSSWrongObjectType,
		},
		{name: "creating", state: tableGroupStateCreating, connection: "src", code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "still being created"},
		{name: "dropping", state: tableGroupStateDropping, connection: "src", code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "is being dropped"},
		{
			name: "connection the caller may not use", state: tableGroupStateActive, connection: "src", owner: "bob", denied: true,
			code: mtrpcpb.Code_PERMISSION_DENIED, contains: `permission denied for foreign tablegroup "v2"`,
			sqlstate: mterrors.PgSSInsufficientPrivilege,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			stub := stubResolve(t, twoSourceTables(), nil)
			env.expectLock()
			env.expectForeignRead(c.state, c.connection, c.owner, c.members)
			var denied [][]any
			if c.denied {
				denied = [][]any{{int64(1)}}
			}
			env.expect("^"+regexp.QuoteMeta(migration.ConnectionUseDeniedSQL)+"$", []string{"?column?"}, denied)

			_, err := env.pm.AlterForeignTableGroupTables(t.Context(), addRequest("v2"))
			require.Error(t, err)
			assert.Equal(t, c.code, mterrors.Code(err), "error: %v", err)
			assert.Contains(t, err.Error(), c.contains)
			if c.sqlstate != "" {
				diag := requireDiag(t, err, c.code, c.sqlstate)
				assert.Equal(t, c.hint, diag.Hint)
			}
			assert.Zero(t, stub.calls, "the external database is not dialed")
			assert.Empty(t, env.queriesMatching("FOR UPDATE"), "the catalog is not locked")
		})
	}
}

// A resolution ADD cannot register is refused before the catalog is locked.
func TestAddForeignTableGroupTables_RefusedResolution(t *testing.T) {
	many := &migration.SourceTables{Schemas: []string{"public"}}
	for i := range maxForeignTableGroupMembers + 1 {
		many.Tables = append(many.Tables, migration.SourceTable{Schema: "public", Name: fmt.Sprintf("t%05d", i)})
	}
	cases := []struct {
		name     string
		resolved *migration.SourceTables
		err      error
		code     mtrpcpb.Code
		sqlstate string
		contains string
	}{
		{
			name: "no tables", resolved: &migration.SourceTables{Schemas: []string{"public"}},
			code: mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: `connection "src" finds no tables for foreign tablegroup "v2" in schema "public"`,
		},
		{
			name: "a schema without tables",
			resolved: &migration.SourceTables{Schemas: []string{"public", "app", "billing"}, Tables: []migration.SourceTable{
				{Schema: "public", Name: "orders"},
			}},
			code: mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: `finds no tables for foreign tablegroup "v2" in schemas "app", "billing"`,
		},
		{
			name: "schemas the external database lacks",
			resolved: &migration.SourceTables{Schemas: []string{"public", "billing", "app"}, MissingSchemas: []string{"app", "billing"}, Tables: []migration.SourceTable{
				{Schema: "public", Name: "orders"},
			}},
			code: mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSInvalidSchemaName,
			contains: `schemas "app", "billing" do not exist in the database of connection "src"`,
		},
		{
			name:     "a schema the external database lacks",
			resolved: &migration.SourceTables{Schemas: []string{"app"}, MissingSchemas: []string{"app"}},
			code:     mtrpcpb.Code_FAILED_PRECONDITION, sqlstate: mterrors.PgSSInvalidSchemaName,
			contains: `schema "app" does not exist in the database of connection "src"`,
		},
		{
			name: "partitioned tables",
			resolved: &migration.SourceTables{Schemas: []string{"public"}, Tables: []migration.SourceTable{
				{Schema: "public", Name: "events", Partitioned: true}, {Schema: "public", Name: "orders"},
			}},
			code: mtrpcpb.Code_UNIMPLEMENTED, sqlstate: mterrors.PgSSFeatureNotSupported,
			contains: `foreign tablegroup "v2" cannot have partitioned tables: public.events`,
		},
		{
			name: "partitions of a table that is not in the set",
			resolved: &migration.SourceTables{Schemas: []string{"app"}, Tables: []migration.SourceTable{
				{Schema: "app", Name: "orders"},
			}, Partitions: []migration.SourcePartition{
				{Name: "app.events_2025", Parent: "archive.events"},
				{Name: "app.events_2026", Parent: "archive.events"},
				{Name: "app.logs_1", Parent: "other.logs"},
			}},
			code: mtrpcpb.Code_UNIMPLEMENTED, sqlstate: mterrors.PgSSFeatureNotSupported,
			contains: `foreign tablegroup "v2" cannot have partitioned tables: the connection's role owns partitions of archive.events, other.logs`,
		},
		{
			name: "only partitions",
			resolved: &migration.SourceTables{Schemas: []string{"app"}, Partitions: []migration.SourcePartition{
				{Name: "app.events_2025", Parent: "archive.events"},
			}},
			code: mtrpcpb.Code_UNIMPLEMENTED, sqlstate: mterrors.PgSSFeatureNotSupported,
			contains: "owns partitions of archive.events",
		},
		{
			name: "a partitioned table with its partitions",
			resolved: &migration.SourceTables{Schemas: []string{"public"}, Tables: []migration.SourceTable{
				{Schema: "public", Name: "events", Partitioned: true}, {Schema: "public", Name: "orders"},
			}, Partitions: []migration.SourcePartition{{Name: "public.events_2025", Parent: "public.events"}}},
			code: mtrpcpb.Code_UNIMPLEMENTED, sqlstate: mterrors.PgSSFeatureNotSupported,
			contains: `foreign tablegroup "v2" cannot have partitioned tables: public.events`,
		},
		{
			name: "over the member limit", resolved: many,
			code: mtrpcpb.Code_RESOURCE_EXHAUSTED, sqlstate: mterrors.PgSSProgramLimitExceeded,
			contains: "finds 10001 tables for foreign tablegroup \"v2\", more than the limit of 10000",
		},
		{
			name: "a name the migrator cannot carry", err: mterrors.NewFeatureNotSupported(`table "a.b.c": a literal dot`),
			code: mtrpcpb.Code_UNIMPLEMENTED, sqlstate: mterrors.PgSSFeatureNotSupported, contains: "a literal dot",
		},
		{
			name: "unlogged tables",
			resolved: &migration.SourceTables{Schemas: []string{"public"}, Tables: []migration.SourceTable{
				{Schema: "public", Name: "cache"}, {Schema: "public", Name: "orders"},
			}, Unlogged: []string{"public.cache"}},
			code: mtrpcpb.Code_UNIMPLEMENTED, sqlstate: mterrors.PgSSFeatureNotSupported,
			contains: `foreign tablegroup "v2" cannot have unlogged tables: public.cache`,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			stubResolve(t, c.resolved, c.err)
			env.expectLock()
			env.expectForeignRead(tableGroupStateActive, "src", "", 0)
			env.expectSelected(nil, nil)

			_, err := env.pm.AlterForeignTableGroupTables(t.Context(), addRequest("v2"))
			diag := requireDiag(t, err, c.code, c.sqlstate)
			assert.Contains(t, diag.Message, c.contains)
			assert.Empty(t, env.queriesMatching("FOR UPDATE"), "the catalog is not locked")
		})
	}

	t.Run("an unreachable source", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		stubResolve(t, nil, errors.New("connect to source: connection refused"))
		env.expectLock()
		env.expectForeignRead(tableGroupStateActive, "src", "", 0)
		env.expectSelected(nil, nil)
		_, err := env.pm.AlterForeignTableGroupTables(t.Context(), addRequest("v2"))
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		assert.Contains(t, err.Error(), `cannot resolve the tables of foreign tablegroup "v2" over connection "src": connect to source: connection refused`)
	})
}

// The write checks again, under the catalog lock, what the resolution
// assumed, and what only the lock can decide.
func TestAddForeignTableGroupTables_RefusedUnderTheLock(t *testing.T) {
	cases := []struct {
		name       string
		id         int64
		selected   []string
		members    int64
		rules      int64
		opKind     string
		registered [][]any
		code       mtrpcpb.Code
		contains   string
	}{
		{name: "dropped and created again", id: testTableGroupID + 1, code: mtrpcpb.Code_ABORTED, contains: "was dropped and created again"},
		{
			name: "a schema added meanwhile", id: testTableGroupID, selected: []string{"app"}, code: mtrpcpb.Code_ABORTED,
			contains: `the tables of tablegroup "v2" changed while they were resolved`,
		},
		{
			name: "over the member limit with the members", id: testTableGroupID, members: maxForeignTableGroupMembers - 1,
			code: mtrpcpb.Code_RESOURCE_EXHAUSTED, contains: "finds 10001 tables",
		},
		{name: "a routing rule", id: testTableGroupID, rules: 1, code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "source or target of 1 routing rule(s)"},
		{name: "an unfinished operation", id: testTableGroupID, opKind: importOperationKind, code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "in use by unfinished import operation " + testOpID},
		{
			name: "tables in another tablegroup", id: testTableGroupID, registered: [][]any{{"public", "orders", "default"}},
			code: mtrpcpb.Code_ALREADY_EXISTS, contains: `tables are already members of another tablegroup: public.orders (in "default")`,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			stubResolve(t, twoSourceTables(), nil)
			env.expectLock()
			env.expectForeignRead(tableGroupStateActive, "src", "", 0)
			env.expectSelected(nil, c.selected)
			env.expectForeignLock(c.id, tableGroupStateActive, "src")
			env.expect("^"+regexp.QuoteMeta(countTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{c.members}})
			env.expectUnused(c.rules, c.opKind)
			env.expect("^"+regexp.QuoteMeta(selectRegisteredTablesSQL)+"$", []string{"schema_name", "table_name", "name"}, c.registered)
			env.expect("^"+regexp.QuoteMeta(insertTableGroupSelectorsSQL)+"$", nil, nil)
			env.expect("^"+regexp.QuoteMeta(insertTableGroupMembersSQL)+"$", nil, nil)
			env.expectCommit()

			_, err := env.pm.AlterForeignTableGroupTables(t.Context(), addRequest("v2"))
			require.Error(t, err)
			assert.Equal(t, c.code, mterrors.Code(err), "error: %v", err)
			assert.Contains(t, err.Error(), c.contains)
			assert.Empty(t, env.queriesMatching("INSERT INTO multigres.tablegroup_table"), "nothing is registered")
			assert.Empty(t, env.queriesMatching("INSERT INTO multigres.foreign_tablegroup_selector"), "no selector is stored")
			assert.Empty(t, env.queriesMatching("COMMIT"), "nothing is committed")
		})
	}
}

// ADD adds the schemas the tablegroup does not select yet, and skips the
// others with a notice.
func TestAddForeignTableGroupTables_AddsNewSchemas(t *testing.T) {
	env := newCatalogTestEnv(t)
	stub := stubResolve(t, &migration.SourceTables{
		Schemas: []string{"app"},
		Tables:  []migration.SourceTable{{Schema: "app", Name: "items"}},
	}, nil)
	env.expectLock()
	env.expectForeignRead(tableGroupStateActive, "src", "", 3)
	env.expectSelected([]string{"public"}, []string{"public"})
	env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
	env.expectUnused(0, "")
	env.expect("^"+regexp.QuoteMeta(countTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{int64(3)}})
	env.expect("^"+regexp.QuoteMeta(selectRegisteredTablesSQL)+"$", []string{"schema_name", "table_name", "name"}, nil)
	env.expect("^"+regexp.QuoteMeta(insertTableGroupSelectorsSQL)+"$", nil, nil)
	env.expect("^"+regexp.QuoteMeta(insertTableGroupMembersSQL)+"$", nil, nil)
	env.expectCatalogRows()
	env.expectAdvance(5)
	env.expectCommit()

	resp, err := env.pm.AlterForeignTableGroupTables(t.Context(), addRequest("v2"))
	require.NoError(t, err)
	assert.Equal(t, migration.SchemaSelectors([]string{"app"}), stub.selectors, "only the new schema is resolved")
	assert.Equal(t, int64(1), resp.Added)
	assert.Equal(t, int64(4), resp.MemberCount)
	assert.Equal(t, []string{
		`foreign tablegroup "v2" already has the tables of schemas public; skipped them`,
		`resolved the tables of connection "src" in schemas app`,
	}, resp.Notices)
	inserts := env.argsOf("INSERT INTO multigres.tablegroup_table")
	require.Len(t, inserts, 1)
	assert.Equal(t, []any{[]string{"app"}, []string{"items"}, testTableGroupID}, inserts[0])
	selectors := env.argsOf("INSERT INTO multigres.foreign_tablegroup_selector")
	require.Len(t, selectors, 1)
	assert.Equal(t, []any{testTableGroupID, []string{"schema"}, []string{"app"}, []string{""}}, selectors[0])
}

// An ADD of schemas the tablegroup already selects changes nothing, without
// dialing the external database, but is refused while the tablegroup is in
// use.
func TestAddForeignTableGroupTables_OnlySelectedSchemas(t *testing.T) {
	t.Run("a no-op with a notice", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		stub := stubResolve(t, twoSourceTables(), nil)
		env.expectLock()
		env.expectForeignRead(tableGroupStateActive, "src", "", 2)
		env.expectSelected([]string{"app", "public"}, nil)
		env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
		env.expectUnused(0, "")
		env.expect("^"+regexp.QuoteMeta(countTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{int64(2)}})
		env.expectCommit()

		resp, err := env.pm.AlterForeignTableGroupTables(t.Context(), addRequest("v2"))
		require.NoError(t, err)
		assert.Zero(t, stub.calls, "the external database is not dialed")
		assert.Zero(t, resp.Added)
		assert.Equal(t, int64(2), resp.MemberCount)
		assert.Equal(t, []string{`foreign tablegroup "v2" already has the tables of schemas public, app; skipped them`}, resp.Notices)
		assert.Empty(t, env.queriesMatching("INSERT INTO"), "nothing is written")
	})
	t.Run("refused while in use", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		stubResolve(t, twoSourceTables(), nil)
		env.expectLock()
		env.expectForeignRead(tableGroupStateActive, "src", "", 2)
		env.expectSelected([]string{"app", "public"}, nil)
		env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
		env.expectUnused(0, importOperationKind)

		_, err := env.pm.AlterForeignTableGroupTables(t.Context(), addRequest("v2"))
		_ = requireDiag(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectInUse)
	})
}

// ADD takes only schemas, and DROP only all tables.
func TestAlterForeignTableGroupTables_SupportedForms(t *testing.T) {
	for name, req := range map[string]*multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{
		"ADD with nothing":         {Name: "v2", Action: addTables},
		"ADD ALL TABLES":           {Name: "v2", Action: addTables, AllTables: true},
		"ADD ALL TABLES, schemas":  {Name: "v2", Action: addTables, AllTables: true, Schemata: []string{"public"}},
		"ADD TABLE":                {Name: "v2", Action: addTables, Tables: []string{"public.orders"}},
		"ADD schemas and TABLE":    {Name: "v2", Action: addTables, Schemata: []string{"public"}, Tables: []string{"app.items"}},
		"DROP TABLES IN SCHEMA":    {Name: "v2", Action: dropTables, Schemata: []string{"public"}},
		"DROP ALL TABLES, schemas": {Name: "v2", Action: dropTables, AllTables: true, Schemata: []string{"public"}},
		"DROP TABLE":               {Name: "v2", Action: dropTables, AllTables: true, Tables: []string{"public.orders"}},
	} {
		t.Run(name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectPrimary()
			_, err := env.pm.AlterForeignTableGroupTables(t.Context(), req)
			_ = requireDiag(t, err, mtrpcpb.Code_UNIMPLEMENTED, mterrors.PgSSFeatureNotSupported)
		})
	}
	t.Run("an empty schema name", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		_, err := env.pm.AlterForeignTableGroupTables(t.Context(), &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{
			Name: "v2", Action: addTables, Schemata: []string{"public", ""},
		})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
	})
	t.Run("no action", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		_, err := env.pm.AlterForeignTableGroupTables(t.Context(), &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{Name: "v2", AllTables: true})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
	})
}

func TestDropForeignTableGroupTables(t *testing.T) {
	dropRequest := &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{Name: "v2", Action: dropTables, AllTables: true, CallerRole: "alice"}

	t.Run("deregisters the members", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
		env.expectConnectionUse("bob", false)
		env.expectUnused(0, "")
		env.expectDeleteSelectors()
		env.expect("^"+regexp.QuoteMeta(deleteTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{int64(2)}})
		env.expectCatalogRows()
		env.expectAdvance(5)
		env.expectCommit()

		resp, err := env.pm.AlterForeignTableGroupTables(t.Context(), dropRequest)
		require.NoError(t, err)
		assert.Equal(t, int64(2), resp.Dropped)
		assert.Equal(t, [][]any{{testTableGroupID}}, env.argsOf("DELETE FROM multigres.tablegroup_table"))
		assert.Equal(t, [][]any{{testTableGroupID}}, env.argsOf("DELETE FROM multigres.foreign_tablegroup_selector"), "the selectors go with the members")
		assert.Equal(t, [][]any{{"alice", "bob"}}, env.argsOf("pg_has_role"), "the caller is checked against the connection's owner")
		assert.Len(t, env.queriesMatching("plan_epoch = plan_epoch + 1"), 1)
	})
	t.Run("no members changes no snapshot", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
		env.expectConnectionUse("bob", false)
		env.expectUnused(0, "")
		env.expectDeleteSelectors()
		env.expect("^"+regexp.QuoteMeta(deleteTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{int64(0)}})
		env.expectCommit()

		resp, err := env.pm.AlterForeignTableGroupTables(t.Context(), dropRequest)
		require.NoError(t, err)
		assert.Zero(t, resp.Dropped)
		assert.Empty(t, env.queriesMatching("UPDATE multigres.catalog_state"), "no version advances")
		assert.Len(t, env.queriesMatching("DELETE FROM multigres.foreign_tablegroup_selector"), 1, "the selectors are deleted all the same")
	})
	for name, c := range map[string]struct {
		rules  int64
		opKind string
	}{
		"while a routing rule uses it":          {rules: 1},
		"while an unfinished operation uses it": {opKind: importOperationKind},
	} {
		t.Run(name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectLock()
			env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
			env.expectConnectionUse("bob", false)
			env.expectUnused(c.rules, c.opKind)
			env.expect("^"+regexp.QuoteMeta(deleteTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{int64(2)}})

			_, err := env.pm.AlterForeignTableGroupTables(t.Context(), dropRequest)
			_ = requireDiag(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectInUse)
			assert.Empty(t, env.queriesMatching("DELETE FROM multigres.tablegroup_table"), "nothing is deregistered")
			assert.Empty(t, env.queriesMatching("DELETE FROM multigres.foreign_tablegroup_selector"))
		})
	}
	t.Run("a managed tablegroup", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.expectForeignLock(testTableGroupID, tableGroupStateActive, "")
		_, err := env.pm.AlterForeignTableGroupTables(t.Context(), dropRequest)
		_ = requireDiag(t, err, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.PgSSWrongObjectType)
	})
	t.Run("a connection the caller may not use", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
		env.expectConnectionUse("bob", true)
		env.expectUnused(0, "")
		env.expect("^"+regexp.QuoteMeta(deleteTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{int64(2)}})

		_, err := env.pm.AlterForeignTableGroupTables(t.Context(), dropRequest)
		diag := requireDiag(t, err, mtrpcpb.Code_PERMISSION_DENIED, mterrors.PgSSInsufficientPrivilege)
		assert.Equal(t, `permission denied for foreign tablegroup "v2"`, diag.Message)
		assert.Equal(t, `Role "alice" may not use the connection that serves it.`, diag.Detail)
		assert.Empty(t, env.queriesMatching("DELETE FROM multigres.tablegroup_table"), "nothing is deregistered")
	})
	t.Run("a connection without an owner is not checked", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
		env.expectConnectionUse("", true)
		env.expectUnused(0, "")
		env.expectDeleteSelectors()
		env.expect("^"+regexp.QuoteMeta(deleteTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{int64(0)}})
		env.expectCommit()

		_, err := env.pm.AlterForeignTableGroupTables(t.Context(), dropRequest)
		require.NoError(t, err)
		assert.Empty(t, env.queriesMatching("pg_has_role"))
	})
}

// DROP FOREIGN TABLEGROUP of a tablegroup with members says how to remove
// them.
func TestDropForeignTableGroup_WithMembersHintsAtDropAllTables(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.dropLookupOn("src", []any{testTableGroupID, tableGroupStateActive})
	env.expectDropCounts(3, 0)

	_, err := env.pm.DropForeignTableGroup(t.Context(), &multipoolermanagerdatapb.DropForeignTableGroupRequest{Name: "v2-src"})
	diag := requireDiag(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
	assert.Equal(t, `tablegroup "v2-src" contains 3 table(s)`, diag.Message)
	assert.Equal(t, `Run ALTER FOREIGN TABLEGROUP "v2-src" DROP ALL TABLES first; the external database's tables are not touched.`, diag.Hint)
}

// A catalog query that fails fails the statement, and nothing is committed.
func TestAlterForeignTableGroupTables_CatalogQueryFails(t *testing.T) {
	queryErr := errors.New("catalog query failed")
	pattern := func(sql string) string { return "^" + regexp.QuoteMeta(sql) + "$" }
	expectAdd := func(env *tableGroupTestEnv) {
		env.expectLock()
		env.expectForeignRead(tableGroupStateActive, "src", "", 0)
		env.expectSelected(nil, nil)
		env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
		env.expectUnused(0, "")
		env.expect(pattern(countTableGroupMembersSQL), []string{"count"}, [][]any{{int64(0)}})
		env.expect(pattern(selectRegisteredTablesSQL), []string{"schema_name", "table_name", "name"}, nil)
		env.expect(pattern(insertTableGroupSelectorsSQL), nil, nil)
		env.expect(pattern(insertTableGroupMembersSQL), nil, nil)
		env.expectCatalogRows()
		env.expectAdvance(5)
		env.expectCommit()
	}
	expectDrop := func(env *tableGroupTestEnv) {
		env.expectLock()
		env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
		env.expectConnectionUse("bob", false)
		env.expectUnused(0, "")
		env.expectDeleteSelectors()
		env.expect(pattern(deleteTableGroupMembersSQL), []string{"count"}, [][]any{{int64(2)}})
		env.expectCatalogRows()
		env.expectAdvance(5)
		env.expectCommit()
	}
	dropRequest := &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{Name: "v2", Action: dropTables, AllTables: true, CallerRole: "alice"}

	for name, c := range map[string]struct {
		failing string
		drop    bool
	}{
		"ADD: the tablegroup read":       {failing: pattern(selectForeignTableGroupSQL)},
		"ADD: the selected schemas read": {failing: pattern(selectTableGroupSchemasSQL)},
		"ADD: the locked tablegroup":     {failing: "FROM multigres.tablegroup WHERE name = \\$1 FOR UPDATE"},
		"ADD: the member count":          {failing: pattern(countTableGroupMembersSQL)},
		"ADD: the selector insert":       {failing: pattern(insertTableGroupSelectorsSQL)},
		"ADD: the member insert":         {failing: pattern(insertTableGroupMembersSQL)},
		"DROP: the locked tablegroup":    {failing: "FROM multigres.tablegroup WHERE name = \\$1 FOR UPDATE", drop: true},
		"DROP: the connection's owner":   {failing: pattern(selectConnectionOwnerSQL), drop: true},
		"DROP: the connection use check": {failing: pattern(migration.ConnectionUseDeniedSQL), drop: true},
		"DROP: the selector delete":      {failing: pattern(deleteTableGroupSelectorsSQL), drop: true},
		"DROP: the member delete":        {failing: pattern(deleteTableGroupMembersSQL), drop: true},
	} {
		t.Run(name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.qs.AddQueryPatternWithError(c.failing, queryErr)
			req := addRequest("v2")
			if c.drop {
				expectDrop(env)
				req = dropRequest
			} else {
				stubResolve(t, twoSourceTables(), nil)
				expectAdd(env)
			}
			_, err := env.pm.AlterForeignTableGroupTables(t.Context(), req)
			require.ErrorIs(t, err, queryErr)
			assert.Empty(t, env.queriesMatching("COMMIT"), "nothing is committed")
		})
	}
}
