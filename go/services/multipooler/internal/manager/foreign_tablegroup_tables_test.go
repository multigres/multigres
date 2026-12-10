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
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

const (
	addAllTables  = multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_ADD
	dropAllTables = multipoolermanagerdatapb.ForeignTableGroupTablesAction_FOREIGN_TABLE_GROUP_TABLES_ACTION_DROP
)

// stubResolve answers resolveSourceTables with resolved or err for the rest of
// the test, and returns the number of calls so far.
func stubResolve(t *testing.T, resolved *migration.SourceTables, err error) func() int {
	t.Helper()
	calls := 0
	prev := resolveSourceTables
	resolveSourceTables = func(_ context.Context, conn *backingconn.Conn) (*migration.SourceTables, error) {
		calls++
		assert.Equal(t, "db.example.com", conn.Hosts[0], "the tablegroup's connection is dialed")
		return resolved, err
	}
	t.Cleanup(func() { resolveSourceTables = prev })
	return func() int { return calls }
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

func twoSourceTables() *migration.SourceTables {
	return &migration.SourceTables{
		Schemas:  []string{"public", "app"},
		Tables:   []migration.SourceTable{{Schema: "app", Name: "items"}, {Schema: "public", Name: "orders"}},
		NotOwned: []string{"public.audit"},
	}
}

func addRequest(name string) *multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest {
	return &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{Name: name, Action: addAllTables, AllTables: true, CallerRole: "alice"}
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
	calls := stubResolve(t, twoSourceTables(), nil)
	env.expectLock()
	env.expectForeignRead(tableGroupStateActive, "src", "", 0)
	env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
	env.expect("^"+regexp.QuoteMeta(countTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{int64(0)}})
	env.expectUnused(0, "")
	env.expect("^"+regexp.QuoteMeta(selectRegisteredTablesSQL)+"$", []string{"schema_name", "table_name", "name"}, nil)
	env.expect("^"+regexp.QuoteMeta(insertTableGroupMembersSQL)+"$", nil, nil)
	env.expectCatalogRows()
	env.expectAdvance(5)
	env.expectCommit()

	resp, err := env.pm.AlterForeignTableGroupTables(t.Context(), addRequest("v2"))
	require.NoError(t, err)
	assert.Equal(t, 1, calls())
	assert.Equal(t, int64(2), resp.Added)
	assert.Equal(t, int64(2), resp.MemberCount)
	assert.Equal(t, []string{
		`resolved the tables of connection "src" in schemas public, app`,
		`skipped 1 table(s) the connection's role does not own: public.audit`,
	}, resp.Notices)

	inserts := env.argsOf("INSERT INTO multigres.tablegroup_table")
	require.Len(t, inserts, 1)
	assert.Equal(t, []any{[]string{"app", "public"}, []string{"items", "orders"}, testTableGroupID}, inserts[0])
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
			name: "with members", state: tableGroupStateActive, connection: "src", members: 3, code: mtrpcpb.Code_FAILED_PRECONDITION,
			contains: "already has 3 table(s)", sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			hint: "To register the external database's tables again, run ALTER FOREIGN TABLEGROUP v2 DROP ALL TABLES, then ADD ALL TABLES.",
		},
		{
			name: "connection the caller may not use", state: tableGroupStateActive, connection: "src", owner: "bob", denied: true,
			code: mtrpcpb.Code_PERMISSION_DENIED, contains: `permission denied for foreign tablegroup "v2"`,
			sqlstate: mterrors.PgSSInsufficientPrivilege,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			calls := stubResolve(t, twoSourceTables(), nil)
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
			assert.Zero(t, calls(), "the external database is not dialed")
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
			contains: `connection "src" finds no tables for foreign tablegroup "v2"`,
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
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			stubResolve(t, c.resolved, c.err)
			env.expectLock()
			env.expectForeignRead(tableGroupStateActive, "src", "", 0)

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
		members    int64
		rules      int64
		opKind     string
		registered [][]any
		code       mtrpcpb.Code
		contains   string
	}{
		{name: "dropped and created again", id: testTableGroupID + 1, code: mtrpcpb.Code_ABORTED, contains: "was dropped and created again"},
		{name: "members added meanwhile", id: testTableGroupID, members: 2, code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "already has 2 table(s)"},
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
			env.expectForeignLock(c.id, tableGroupStateActive, "src")
			env.expect("^"+regexp.QuoteMeta(countTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{c.members}})
			env.expectUnused(c.rules, c.opKind)
			env.expect("^"+regexp.QuoteMeta(selectRegisteredTablesSQL)+"$", []string{"schema_name", "table_name", "name"}, c.registered)
			env.expect("^"+regexp.QuoteMeta(insertTableGroupMembersSQL)+"$", nil, nil)
			env.expectCommit()

			_, err := env.pm.AlterForeignTableGroupTables(t.Context(), addRequest("v2"))
			require.Error(t, err)
			assert.Equal(t, c.code, mterrors.Code(err), "error: %v", err)
			assert.Contains(t, err.Error(), c.contains)
			assert.Empty(t, env.queriesMatching("INSERT INTO multigres.tablegroup_table"), "nothing is registered")
			assert.Empty(t, env.queriesMatching("COMMIT"), "nothing is committed")
		})
	}
}

func TestAlterForeignTableGroupTables_OnlyAllTables(t *testing.T) {
	for name, req := range map[string]*multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{
		"not all tables": {Name: "v2", Action: addAllTables},
		"schemas":        {Name: "v2", Action: addAllTables, AllTables: true, Schemas: []string{"public"}},
		"tables":         {Name: "v2", Action: dropAllTables, AllTables: true, Tables: []string{"public.orders"}},
	} {
		t.Run(name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectPrimary()
			_, err := env.pm.AlterForeignTableGroupTables(t.Context(), req)
			_ = requireDiag(t, err, mtrpcpb.Code_UNIMPLEMENTED, mterrors.PgSSFeatureNotSupported)
		})
	}
	t.Run("no action", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		_, err := env.pm.AlterForeignTableGroupTables(t.Context(), &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{Name: "v2", AllTables: true})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
	})
}

func TestDropForeignTableGroupTables(t *testing.T) {
	dropRequest := &multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest{Name: "v2", Action: dropAllTables, AllTables: true, CallerRole: "alice"}

	t.Run("deregisters the members", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
		env.expectConnectionUse("bob", false)
		env.expectUnused(0, "")
		env.expect("^"+regexp.QuoteMeta(deleteTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{int64(2)}})
		env.expectCatalogRows()
		env.expectAdvance(5)
		env.expectCommit()

		resp, err := env.pm.AlterForeignTableGroupTables(t.Context(), dropRequest)
		require.NoError(t, err)
		assert.Equal(t, int64(2), resp.Dropped)
		assert.Equal(t, [][]any{{testTableGroupID}}, env.argsOf("DELETE FROM multigres.tablegroup_table"))
		assert.Equal(t, [][]any{{"alice", "bob"}}, env.argsOf("pg_has_role"), "the caller is checked against the connection's owner")
		assert.Len(t, env.queriesMatching("plan_epoch = plan_epoch + 1"), 1)
	})
	t.Run("no members changes nothing", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.expectForeignLock(testTableGroupID, tableGroupStateActive, "src")
		env.expectConnectionUse("bob", false)
		env.expectUnused(0, "")
		env.expect("^"+regexp.QuoteMeta(deleteTableGroupMembersSQL)+"$", []string{"count"}, [][]any{{int64(0)}})
		env.expectCommit()

		resp, err := env.pm.AlterForeignTableGroupTables(t.Context(), dropRequest)
		require.NoError(t, err)
		assert.Zero(t, resp.Dropped)
		assert.Empty(t, env.queriesMatching("UPDATE multigres.catalog_state"), "no version advances")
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
