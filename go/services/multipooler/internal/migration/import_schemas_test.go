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
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// importCoord is a test coordinator with an import of app.items and
// public.orders ready to create.
func importCoord(t *testing.T) *testCoord {
	t.Helper()
	tc := newTestCoord(t)
	tc.catalog.members[testSourceTableGroup] = []string{"app.items", "public.orders"}
	tc.src.resolved = []string{"app.items", "public.orders"}
	return tc
}

func requirePgCode(t *testing.T, err error, code mtrpcpb.Code, sqlstate string) *mterrors.PgDiagnostic {
	t.Helper()
	require.Error(t, err)
	assert.Equal(t, code, mterrors.Code(err), "error: %v", err)
	var diag *mterrors.PgDiagnostic
	require.ErrorAs(t, err, &diag)
	assert.Equal(t, sqlstate, diag.Code, diag.Message)
	return diag
}

// CREATE MIGRATION refuses an import whose schemas are not each absent or
// empty in the default tablegroup, naming what they hold. Extension members
// do not count: SchemaObjects leaves them out.
func TestCreateMigration_ImportSchemasMustBeAbsentOrEmpty(t *testing.T) {
	t.Run("absent and empty schemas", func(t *testing.T) {
		tc := importCoord(t)
		tc.tgt.schemaObjects = map[string][]string{"public": nil}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err)
	})
	t.Run("a schema that holds objects", func(t *testing.T) {
		tc := importCoord(t)
		tc.tgt.schemaObjects = map[string][]string{
			"public": {"table public.orders", "function public.f()"},
			"app":    {"type app.mood"},
		}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, "a migration copies whole schemas, and the schemas it would copy into the default tablegroup are not empty", diag.Message)
		assert.Equal(t, "app holds type app.mood; public holds table public.orders, function public.f().", diag.Detail)
		assert.Contains(t, diag.Hint, "Drop or empty those schemas")
		assert.Empty(t, tc.catalog.created, "nothing is created")
	})
	t.Run("more objects than it names", func(t *testing.T) {
		tc := importCoord(t)
		var many []string
		for i := range maxNamedSchemaObjects + 1 {
			many = append(many, "table public.t"+string(rune('a'+i)))
		}
		tc.tgt.schemaObjects = map[string][]string{"public": many}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Contains(t, diag.Detail, "table public.tj, and more.")
	})
}

func TestCreateMigration_RefusesTheMultigresSchema(t *testing.T) {
	tc := newTestCoord(t)
	tc.catalog.members[testSourceTableGroup] = []string{"multigres.t"}
	tc.src.resolved = []string{"multigres.t"}
	_, err := tc.c.CreateMigration(context.Background(), importParams())
	diag := requirePgCode(t, err, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.PgSSReservedName)
	assert.Equal(t, `schema "multigres" is reserved for Multigres's own objects`, diag.Message)
	assert.Empty(t, tc.catalog.created)
}

// The import copies whole schemas, so it refuses tables in them whose rows
// it would not copy.
func TestCreateMigration_RefusesTablesItWouldNotCopy(t *testing.T) {
	t.Run("not owned by the connection's role", func(t *testing.T) {
		tc := importCoord(t)
		tc.notOwned = []string{"public.audit"}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, `the schemas of foreign tablegroup "v2" hold tables the connection's role does not own: public.audit`, diag.Message)
		assert.Empty(t, tc.catalog.created)
	})
	t.Run("unlogged", func(t *testing.T) {
		tc := importCoord(t)
		tc.unlogged = []string{"public.cache"}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_UNIMPLEMENTED, mterrors.PgSSFeatureNotSupported)
		assert.Contains(t, diag.Message, "unlogged tables, which a migration cannot copy: public.cache")
		assert.Empty(t, tc.catalog.created)
	})
}

// An import needs a PostgreSQL 15 or later source, checked at CREATE
// MIGRATION and again at setup.
func TestImport_RefusesASourceOlderThan15(t *testing.T) {
	t.Run("at CREATE MIGRATION", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.validateInfo = &SourceInfo{ServerVersionNum: 140010, CanCreateSubscription: true}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, "the source runs PostgreSQL 14.10; a migration needs PostgreSQL 15 or later", diag.Message)
		assert.Equal(t, "Upgrade the source to PostgreSQL 15 or later.", diag.Hint)
		assert.Empty(t, tc.catalog.created)
	})
	t.Run("15 is accepted", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.validateInfo = &SourceInfo{ServerVersionNum: 150000, CanCreateSubscription: true}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err)
	})
	t.Run("checked again before the drain", func(t *testing.T) {
		tc := importCoord(t)
		ctx := context.Background()
		p, err := tc.c.CreateMigration(ctx, importParams())
		require.NoError(t, err)
		tc.src.validateInfo = &SourceInfo{ServerVersionNum: 130020, CanCreateSubscription: true}
		drained := 0
		tc.c.drainForImport = func(context.Context) error { drained++; return nil }
		_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
		_ = requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Zero(t, drained, "the shard is not drained")
	})
}

func TestCreateMigration_RefusesAPgDumpThatCannotDumpTheSource(t *testing.T) {
	for name, c := range map[string]struct {
		pgDump, source int
		contains       string
	}{
		"older than the source":      {pgDump: 170006, source: 180001, contains: "the source runs PostgreSQL 18, newer than this pooler's pg_dump 17.6"},
		"a development build source": {pgDump: 170006, source: 180000, contains: "the source runs PostgreSQL 18"},
	} {
		t.Run(name, func(t *testing.T) {
			tc := importCoord(t)
			tc.pgDump = c.pgDump
			tc.src.validateInfo = &SourceInfo{ServerVersionNum: c.source, CanCreateSubscription: true}
			_, err := tc.c.CreateMigration(context.Background(), importParams())
			diag := requirePgCode(t, err, mtrpcpb.Code_UNIMPLEMENTED, mterrors.PgSSFeatureNotSupported)
			assert.Equal(t, c.contains, diag.Message[:min(len(diag.Message), len(c.contains))])
			assert.Empty(t, tc.catalog.created)
		})
	}
	t.Run("a newer pg_dump dumps an older source", func(t *testing.T) {
		tc := importCoord(t)
		tc.pgDump = 180002
		tc.src.validateInfo = &SourceInfo{ServerVersionNum: 150020, CanCreateSubscription: true}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err)
	})
	t.Run("an older minor of pg_dump dumps a newer minor", func(t *testing.T) {
		tc := importCoord(t)
		tc.pgDump = 170006
		tc.src.validateInfo = &SourceInfo{ServerVersionNum: 170012, CanCreateSubscription: true}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err)
	})
}

// CREATE MIGRATION dumps the schemas and applies the dump to the target in a
// transaction it rolls back; a dump the target cannot apply is refused
// before anything is recorded.
func TestCreateMigration_DryRunsTheSchemaCopy(t *testing.T) {
	t.Run("a dump the target applies", func(t *testing.T) {
		tc := importCoord(t)
		tc.tgt.schemaObjects = map[string][]string{"public": nil}
		tc.src.dumpSchema = "CREATE TABLE app.items ();"
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err)
		assert.Equal(t, []string{"app", "public"}, tc.src.dumpedSchemas)
		assert.Equal(t, []string{"app"}, tc.src.dumpCreate, "only the absent schema is created")
		assert.Equal(t, "CREATE TABLE app.items ();", tc.tgt.dryRunSchema)
		assert.Empty(t, tc.tgt.appliedSchema, "nothing is applied for real")
	})
	t.Run("a dump the target refuses", func(t *testing.T) {
		tc := importCoord(t)
		tc.tgt.dryRunErr = mterrors.NewPgError("ERROR", "22023", `unrecognized parameter "pg_attver"`, "")
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, "the default tablegroup cannot create the definitions of the schemas the migration would copy", diag.Message)
		assert.Equal(t, `22023: unrecognized parameter "pg_attver"`, diag.Detail)
		assert.Contains(t, diag.Hint, "rolled back")
		assert.Empty(t, tc.catalog.created)
		assert.Empty(t, tc.store.migs)
	})
	t.Run("a dump that fails", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.dumpErr = errors.New("pg_dump: exit status 1: connection refused")
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.ErrorContains(t, err, "connection refused")
		assert.NotContains(t, tc.log, "target.DryRunSchema")
		assert.Empty(t, tc.catalog.created)
	})
}

// The connection's role must have USAGE on every schema the import copies,
// at CREATE MIGRATION and again before the drain.
func TestImport_RefusesSchemasWithoutUsage(t *testing.T) {
	t.Run("at CREATE MIGRATION", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.noUsage = []string{"app", "My Schema"}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_PERMISSION_DENIED, mterrors.PgSSInsufficientPrivilege)
		assert.Equal(t, `the connection's role has no USAGE on schemas the migration copies: app, "My Schema"`, diag.Message)
		assert.Contains(t, diag.Hint, "Grant the connection's role USAGE")
		assert.NotContains(t, tc.log, "source.DumpSchemas", "refused before the trial run")
		assert.Empty(t, tc.catalog.created)
	})
	t.Run("before the drain", func(t *testing.T) {
		tc := importCoord(t)
		ctx := context.Background()
		p, err := tc.c.CreateMigration(ctx, importParams())
		require.NoError(t, err)
		tc.src.noUsage = []string{"app"}
		drained := 0
		tc.c.drainForImport = func(context.Context) error { drained++; return nil }
		_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
		_ = requirePgCode(t, err, mtrpcpb.Code_PERMISSION_DENIED, mterrors.PgSSInsufficientPrivilege)
		assert.Zero(t, drained, "the shard is not drained")
	})
}

// The roles and extensions the schemas use must exist on the target, and no
// extension configuration table in them may hold rows a user added.
func TestImport_RequiresRolesAndExtensions(t *testing.T) {
	t.Run("missing roles and extensions", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.depRoles, tc.src.depExtensions = []string{"alice", "App Owner"}, []string{"hstore"}
		tc.tgt.missingRoles, tc.tgt.missingExtensions = []string{"App Owner"}, []string{"hstore"}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSUndefinedObject)
		assert.Equal(t, `Roles: "App Owner". Extensions: hstore.`, diag.Detail)
		assert.Contains(t, diag.Hint, "create them in the default tablegroup")
		assert.Equal(t, []string{"alice", "App Owner"}, tc.tgt.checkedRoles, "every role the schemas use is looked up")
		assert.NotContains(t, tc.log, "source.DumpSchemas", "refused before the trial run")
		assert.Empty(t, tc.catalog.created)
	})
	t.Run("only missing extensions", func(t *testing.T) {
		tc := importCoord(t)
		tc.tgt.missingExtensions = []string{"citext"}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSUndefinedObject)
		assert.Equal(t, "Extensions: citext.", diag.Detail)
	})
	t.Run("an extension table with rows a user added", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.extRows = []string{"app.settings"}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, "extension configuration tables in the schemas the migration copies hold rows a user added: app.settings", diag.Message)
		assert.Empty(t, tc.catalog.created)
	})
	t.Run("checked again before the drain", func(t *testing.T) {
		tc := importCoord(t)
		ctx := context.Background()
		p, err := tc.c.CreateMigration(ctx, importParams())
		require.NoError(t, err)
		tc.tgt.missingRoles = []string{"alice"}
		drained := 0
		tc.c.drainForImport = func(context.Context) error { drained++; return nil }
		_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
		_ = requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSUndefinedObject)
		assert.Zero(t, drained, "the shard is not drained")
	})
}

// An owner may not have rights on the target it lacks on the source: the
// copy keeps owners, so its code would run with them.
func TestImport_RefusesOwnersWithMoreRightsOnTheTarget(t *testing.T) {
	t.Run("more rights on the target", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.owners = []RoleRights{{Name: "app"}, {Name: "postgres"}, {Name: "Reporter"}, {Name: "root", Superuser: true}}
		tc.tgt.roleRights = []RoleRights{{Name: "app"}, {Name: "postgres", Superuser: true, BypassRLS: true}, {Name: "Reporter", BypassRLS: true}, {Name: "root", Superuser: true}}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, `postgres has SUPERUSER and BYPASSRLS in the default tablegroup and not on the source. "Reporter" has BYPASSRLS in the default tablegroup and not on the source.`, diag.Detail)
		assert.Contains(t, diag.Hint, "keeps owners")
		assert.NotContains(t, tc.log, "source.DumpSchemas", "refused before the trial run")
		assert.Empty(t, tc.catalog.created)
	})
	t.Run("the same rights", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.owners = []RoleRights{{Name: "app"}, {Name: "root", Superuser: true, BypassRLS: true}}
		tc.tgt.roleRights = []RoleRights{{Name: "app"}, {Name: "root", Superuser: true, BypassRLS: true}}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err)
	})
	t.Run("checked again before the drain", func(t *testing.T) {
		tc := importCoord(t)
		ctx := context.Background()
		p, err := tc.c.CreateMigration(ctx, importParams())
		require.NoError(t, err)
		tc.src.owners = []RoleRights{{Name: "app"}}
		tc.tgt.roleRights = []RoleRights{{Name: "app", Superuser: true}}
		drained := 0
		tc.c.drainForImport = func(context.Context) error { drained++; return nil }
		_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
		_ = requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Zero(t, drained, "the shard is not drained")
	})
}

// An object that depends on one outside the schemas the import copies is
// refused unless the target has that object.
func TestImport_RefusesReferencesOutsideTheSchemas(t *testing.T) {
	users := OutsideReference{Referenced: "table auth.users", Type: "table", Names: []string{"auth", "users"}}
	fk, view := users, users
	fk.Object = "table constraint profiles_id_fkey on app.profiles"
	view.Object = `rule "_RETURN" on app.v`
	level := OutsideReference{Object: "table app.profiles", Referenced: "type auth.level", Type: "type", Names: []string{"auth.level"}}

	t.Run("absent on the target", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.outside = []OutsideReference{fk, view, level}
		tc.tgt.hasObjects = map[string]bool{"auth.level": true}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, `table constraint profiles_id_fkey on app.profiles references table auth.users; rule "_RETURN" on app.v references table auth.users.`, diag.Detail)
		assert.Equal(t, 2, tc.tgt.lookedUp, "each referenced object is looked up once")
		assert.NotContains(t, tc.log, "source.DumpSchemas", "refused before the trial run")
		assert.Empty(t, tc.catalog.created)
	})
	t.Run("present on the target", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.outside = []OutsideReference{fk, level}
		tc.tgt.hasObjects = map[string]bool{"auth.users": true, "auth.level": true}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err)
	})
	t.Run("many", func(t *testing.T) {
		tc := importCoord(t)
		for range maxNamedReferences + 3 {
			tc.src.outside = append(tc.src.outside, fk)
		}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.True(t, strings.HasSuffix(diag.Detail, "; and 3 more."), diag.Detail)
	})
	t.Run("checked again before the drain", func(t *testing.T) {
		tc := importCoord(t)
		ctx := context.Background()
		p, err := tc.c.CreateMigration(ctx, importParams())
		require.NoError(t, err)
		tc.src.outside = []OutsideReference{fk}
		drained := 0
		tc.c.drainForImport = func(context.Context) error { drained++; return nil }
		_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
		_ = requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Zero(t, drained, "the shard is not drained")
	})
}

// startImport creates the import and starts its setup.
func startImport(t *testing.T, tc *testCoord) (*Migration, error) {
	t.Helper()
	ctx := context.Background()
	p, err := tc.c.CreateMigration(ctx, importParams())
	require.NoError(t, err)
	_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
	return tc.store.migs[p.ID], err
}

// Setup records the schemas it creates, then copies every schema's
// definitions whole. It drops no table and strips nothing from the
// definitions.
func TestImportSetup_CopiesTheSchemasWhole(t *testing.T) {
	tc := importCoord(t)
	tc.tgt.schemaObjects = map[string][]string{"public": nil}
	tc.src.dumpSchema = "CREATE TABLE app.items ();"
	var recorded []string
	tc.src.onValidate = nil
	m, err := startImport(t, tc)
	require.NoError(t, err)
	recorded = m.CreatedSchemas

	assert.Equal(t, []string{"app"}, recorded, "the absent schema is recorded")
	assert.Equal(t, []string{"app", "public"}, tc.src.dumpedSchemas)
	assert.Equal(t, []string{"app"}, tc.src.dumpCreate, "only the absent schema's own entries are kept")
	assert.Equal(t, "CREATE TABLE app.items ();", tc.tgt.appliedSchema)
	dump, apply := slices.Index(tc.log, "source.DumpSchemas"), slices.Index(tc.log, "target.ApplySchema")
	require.GreaterOrEqual(t, dump, 0)
	assert.Less(t, dump, apply, "the definitions are applied after the dump")
	assert.Less(t, apply, slices.Index(tc.log, "source.CreatePublication"), "and before the publication")
}

// Setup checks the schemas again before the drain: one that gained objects
// since CREATE MIGRATION fails the setup without draining the shard.
func TestImportSetup_ChecksTheSchemasAgainBeforeTheDrain(t *testing.T) {
	tc := importCoord(t)
	ctx := context.Background()
	p, err := tc.c.CreateMigration(ctx, importParams())
	require.NoError(t, err)
	tc.log = tc.log[:0]
	tc.tgt.schemaObjects = map[string][]string{"app": {"table app.items"}}
	drained := 0
	tc.c.drainForImport = func(context.Context) error { drained++; return nil }

	_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
	_ = requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
	assert.Zero(t, drained, "the shard is not drained")
	assert.NotContains(t, tc.log, "source.DumpSchemas")
}

// A setup that stopped after it recorded the schemas it creates is not run
// again; FORCE cancels it.
func TestImportSetup_DoesNotResumeAfterTheSchemaCopyStarted(t *testing.T) {
	tc := importCoord(t)
	ctx := context.Background()
	p, err := tc.c.CreateMigration(ctx, importParams())
	require.NoError(t, err)
	tc.log = tc.log[:0]
	m := tc.store.migs[p.ID]
	m.Phase = PhaseSchemaCopy
	m.CreatedSchemas = []string{"app"}

	_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
	diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
	assert.Contains(t, diag.Message, "stopped while it copied the schemas and cannot be resumed")
	assert.Contains(t, diag.Hint, "DROP MIGRATION ... FORCE")
	assert.NotContains(t, tc.log, "source.DumpSchemas")
}

// DROP MIGRATION ... FORCE drops the schemas the import created, and no other.
func TestDropMigration_ForceDropsTheCreatedSchemas(t *testing.T) {
	t.Run("drops them", func(t *testing.T) {
		tc := importCoord(t)
		tc.tgt.schemaObjects = map[string][]string{"public": nil}
		m, err := startImport(t, tc)
		require.NoError(t, err)
		_, err = tc.c.DropMigration(context.Background(), Ref{ID: m.ID}, DropOptions{Force: true})
		require.NoError(t, err)
		assert.Equal(t, [][]string{{"app"}}, tc.tgt.droppedSchemas, "public existed before the import")
		assert.Empty(t, tc.store.migs)
	})
	t.Run("none created", func(t *testing.T) {
		tc := importCoord(t)
		tc.tgt.schemaObjects = map[string][]string{"public": nil, "app": nil}
		m, err := startImport(t, tc)
		require.NoError(t, err)
		_, err = tc.c.DropMigration(context.Background(), Ref{ID: m.ID}, DropOptions{Force: true})
		require.NoError(t, err)
		assert.Empty(t, tc.tgt.droppedSchemas)
	})
	t.Run("a failure keeps the migration", func(t *testing.T) {
		tc := importCoord(t)
		m, err := startImport(t, tc)
		require.NoError(t, err)
		tc.tgt.dropSchemasErr = errors.New("lock timeout")
		_, err = tc.c.DropMigration(context.Background(), Ref{ID: m.ID}, DropOptions{Force: true})
		require.ErrorContains(t, err, "lock timeout")
		assert.Contains(t, tc.store.migs, m.ID, "the drop can be run again")
		assert.Empty(t, tc.catalog.cancelled)
	})
}

func TestParsePgDumpVersion(t *testing.T) {
	for out, want := range map[string]int{
		"pg_dump (PostgreSQL) 17.12\n":            170012,
		"pg_dump (PostgreSQL) 17.11 (Homebrew)\n": 170011,
		"pg_dump (PostgreSQL) 18devel\n":          180000,
		"pg_dump (PostgreSQL) 18beta1\n":          180000,
	} {
		got, err := parsePgDumpVersion(out)
		require.NoError(t, err, out)
		assert.Equal(t, want, got, out)
	}
	_, err := parsePgDumpVersion("psql (PostgreSQL) 17.12")
	require.Error(t, err)
}
