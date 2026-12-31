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

package schemadiff

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/schemadiff"
)

// The catalog tests diff every released shape of the sharding catalog
// (multigres.*, pg_catalog_declared.sql) against every other, and converge
// each to the declaration as the ensure does. Each frozen snapshot is a golden
// file of the format catalog_schema.golden had while catalogTables, a list of
// idempotent statements, created the catalog: those statements, then the
// catalogSeed inserts, each after a "== table" or "== seed" line.
//
// legacy is the pre-versioning catalog that format 1 drops; the prNNNN files
// are the catalog as the pull request that changed it left it, in the order
// they merged, up to pr1807, the last shape catalogTables created; and
// current is the declaration itself, with today's catalogSeed, so a catalog
// change is diffed against every earlier shape the moment it is made. Only
// the frozen snapshots have their diffs pinned (EachReleaseDiff), so a
// catalog change fails these tests only when it stops converging, or when
// converging to it applies a breaking statement catalogBreakingChanges does
// not list. The snapshots are a frozen record of the catalogTables era
// and take no new entries: current covers every later change.
var catalogSnapshots = []struct {
	name string
	path string
}{
	{"legacy", "testdata/catalog/legacy.golden"},
	{"pr1597", "testdata/catalog/pr1597.golden"},
	{"pr1604", "testdata/catalog/pr1604.golden"},
	{"pr1684", "testdata/catalog/pr1684.golden"},
	{"pr1689", "testdata/catalog/pr1689.golden"},
	{"pr1693", "testdata/catalog/pr1693.golden"},
	{"pr1732", "testdata/catalog/pr1732.golden"},
	{"pr1677", "testdata/catalog/pr1677.golden"},
	{"pr1739", "testdata/catalog/pr1739.golden"},
	{"pr1690", "testdata/catalog/pr1690.golden"},
	{"pr1777", "testdata/catalog/pr1777.golden"},
	{"pr1807", "testdata/catalog/pr1807.golden"},
	{"current", catalogDeclaredPath},
}

// catalogDeclaredPath is the script catalogDeclaration embeds: the catalog as
// plain DDL.
const catalogDeclaredPath = "../../../services/multipooler/internal/manager/pg_catalog_declared.sql"

// catalogSeedPath is the golden copy of today's catalogSeed, in the snapshot
// format: the seed of the current snapshot.
const catalogSeedPath = "../../../services/multipooler/internal/manager/testdata/catalog_schema.golden"

// catalogScratch is the scratch schema the tests converge the catalog with,
// as the ensure does.
const catalogScratch = "multigres_declared"

// migrationSchemaPath is the golden copy of the migrator's schema
// (migration.SchemaSQL), which the migrator creates in the multigres schema
// beside the catalog. Its statements are separated by blank lines, and the
// ones only the catalog shard runs follow a "-- catalog shard only" line.
const migrationSchemaPath = "../../../services/multipooler/internal/migration/testdata/migration_schema.golden"

// catalogFormat1SQL is the statement of catalog format 1
// (catalogMigrations), which a full ensure runs on the legacy catalog before
// the convergence.
const catalogFormat1SQL = "DROP TABLE IF EXISTS multigres.shard, multigres.tablegroup_table, multigres.tablegroup"

// catalogFormat3SQL is the statement of catalog format 3, which a full ensure
// runs before the convergence on every catalog older than format 3, giving it
// plan_epoch's default of 1. It changes nothing on a catalog that already has
// it, or has no catalog_state (legacy).
const catalogFormat3SQL = "ALTER TABLE IF EXISTS multigres.catalog_state ALTER COLUMN plan_epoch SET DEFAULT 1"

// catalogFormat4SQL is the statement of catalog format 4, which a full ensure
// runs before the convergence on every catalog older than format 4: it adds
// the home tablegroup column, whose foreign key the convergence then adds. It
// changes nothing on a catalog that already has the column, or has no
// catalog_state (legacy).
const catalogFormat4SQL = "ALTER TABLE IF EXISTS multigres.catalog_state ADD COLUMN IF NOT EXISTS home_tablegroup_id bigint"

// catalogEverDeclaredPath is a script, in the declaration's format, of
// everything the declaration has declared since pr1807: see the top of the
// file, and TestCatalogDeclaration_BreakingChangesAreListed.
const catalogEverDeclaredPath = "testdata/catalog/ever_declared.sql"

// catalogBreakingChanges lists the breaking statements (schemadiff.Change.Breaking:
// one that drops or retypes a column, drops a view or function the
// declaration defines otherwise, or changes whether a table is UNLOGGED) that
// converging an earlier catalog to the declaration applies, by the catalog it
// is applied to: a frozen snapshot, or "ever_declared"
// (catalogEverDeclaredPath). TestCatalogDeclaration_BreakingChangesAreListed
// requires each catalog to apply exactly the statements listed for it, in the
// order Diff returns them, so an edit of pg_catalog_declared.sql that drops or
// retypes what a deployed catalog has fails until its statement is listed
// here.
//
// To make an intended breaking change, add the statement the test reports to
// the list of every catalog the test reports it for, with a comment saying
// why losing what it drops is safe; ever_declared.sql itself stays as it is.
// That edit is the review point: nothing else in CI stops a deployed catalog
// from losing the column, and the binary that applies the statement only logs
// it (reportBreakingCatalogChanges). A statement PostgreSQL would refuse over
// the rows a catalog holds, or a rename, needs a numbered migration instead
// (see the top of pg_catalog_declared.sql).
var catalogBreakingChanges = map[string][]string{}

// catalogSnapshot is one parsed snapshot.
type catalogSnapshot struct {
	name   string
	tables []string
	seed   []string
}

// readCatalogDeclaration returns the declaration's script.
func readCatalogDeclaration(t *testing.T) string {
	t.Helper()
	script, err := os.ReadFile(filepath.FromSlash(catalogDeclaredPath))
	require.NoError(t, err)
	return string(script)
}

func readCatalogSnapshots(t *testing.T) []catalogSnapshot {
	t.Helper()
	var snaps []catalogSnapshot
	for _, s := range catalogSnapshots {
		if s.path == catalogDeclaredPath {
			// The statements of the declaration, as they run in the multigres
			// schema, and the seed of today's golden file.
			tables, err := schemadiff.Requalify(readCatalogDeclaration(t), "multigres", "multigres")
			require.NoError(t, err)
			snap := readCatalogSnapshot(t, s.name, catalogSeedPath)
			snap.tables = tables
			snaps = append(snaps, snap)
			continue
		}
		snaps = append(snaps, readCatalogSnapshot(t, s.name, s.path))
		require.NotEmpty(t, snaps[len(snaps)-1].tables, s.path)
	}
	return snaps
}

// readCatalogSnapshot reads the snapshot file at path.
func readCatalogSnapshot(t *testing.T, name, path string) catalogSnapshot {
	t.Helper()
	f, err := os.Open(filepath.FromSlash(path))
	require.NoError(t, err)
	defer f.Close()
	snap := catalogSnapshot{name: name}
	var cur *[]string
	var stmt strings.Builder
	flush := func() {
		if cur != nil {
			*cur = append(*cur, strings.TrimSpace(stmt.String()))
		}
		stmt.Reset()
	}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "== table":
			flush()
			cur = &snap.tables
		case line == "== seed":
			flush()
			cur = &snap.seed
		case cur == nil:
			// The header: comments and the format line.
		default:
			stmt.WriteString(line + "\n")
		}
	}
	flush()
	require.NoError(t, sc.Err())
	return snap
}

// catalogServer is a postgres with one database per snapshot, holding that
// snapshot's tables, and an admin connection that creates the database a case
// changes.
type catalogServer struct {
	port  int
	admin conn
	want  map[string]*schemadiff.Schema
}

func startCatalogServer(t *testing.T, ctx context.Context, snaps []catalogSnapshot) *catalogServer {
	t.Helper()
	port := startPostgres(t)
	s := &catalogServer{port: port, admin: conn{dial(t, ctx, port, "postgres")}, want: map[string]*schemadiff.Schema{}}
	for _, snap := range snaps {
		c := s.createDB(t, ctx, "want_"+snap.name, snap.tables...)
		s.want[snap.name] = introspectCatalog(t, ctx, c)
		require.NotEmpty(t, s.want[snap.name].Tables, snap.name)
	}
	return s
}

// createDB creates database name, replacing one of that name, creates the
// multigres schema in it, and runs stmts there.
func (s *catalogServer) createDB(t *testing.T, ctx context.Context, name string, stmts ...string) conn {
	t.Helper()
	run(t, ctx, s.admin, fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", name))
	run(t, ctx, s.admin, "CREATE DATABASE "+name)
	c := conn{dial(t, ctx, s.port, name)}
	run(t, ctx, c, "CREATE SCHEMA multigres")
	for _, stmt := range stmts {
		run(t, ctx, c, stmt)
	}
	return c
}

func introspectCatalog(t *testing.T, ctx context.Context, c conn) *schemadiff.Schema {
	t.Helper()
	run(t, ctx, c, "BEGIN")
	defer run(t, ctx, c, "ROLLBACK")
	s, err := schemadiff.Introspect(ctx, c, "multigres")
	require.NoError(t, err)
	return s
}

// applyChanges runs changes in one transaction with the search_path set to
// multigres, and rolls it back if one fails.
func applyChanges(ctx context.Context, c conn, changes []schemadiff.Change) error {
	if _, err := c.Conn.Query(ctx, "BEGIN; SET LOCAL search_path = multigres"); err != nil {
		return err
	}
	for _, ch := range changes {
		if _, err := c.Conn.Query(ctx, ch.SQL); err != nil {
			_, _ = c.Conn.Query(ctx, "ROLLBACK")
			return fmt.Errorf("%s: %w", ch.SQL, err)
		}
	}
	_, err := c.Conn.Query(ctx, "COMMIT")
	return err
}

// requireConverges diffs the catalog c holds against want with opts, requires
// that the diff applies and that a second diff is empty, and returns the first
// diff.
func requireConverges(t *testing.T, ctx context.Context, c conn, want *schemadiff.Schema, opts schemadiff.Options) []schemadiff.Change {
	t.Helper()
	changes, err := schemadiff.Diff(introspectCatalog(t, ctx, c), want, opts)
	require.NoError(t, err)
	require.NoError(t, applyChanges(ctx, c, changes))
	again, err := schemadiff.Diff(introspectCatalog(t, ctx, c), want, opts)
	require.NoError(t, err)
	require.Empty(t, again, "the diff must converge")
	return changes
}

func changeSQL(changes []schemadiff.Change) []string {
	out := make([]string, len(changes))
	for i, ch := range changes {
		out[i] = ch.SQL
	}
	return out
}

// TestCatalogHistory_EverySnapshotToEveryOther diffs the empty catalog of every
// snapshot to every other, upgrades and downgrades alike, both dropping the
// tables the target does not have and keeping them, and requires each diff to
// converge. Dropping the extra tables, a downgrade to legacy recreates its
// tables with their serial keys. Keeping them, Diff refuses it: legacy re-keys
// tablegroup, tablegroup_table and shard, which tables legacy does not have
// (shard_key and later ones) reference.
func TestCatalogHistory_EverySnapshotToEveryOther(t *testing.T) {
	ctx := t.Context()
	snaps := readCatalogSnapshots(t)
	s := startCatalogServer(t, ctx, snaps)
	for _, mode := range []struct {
		name string
		opts schemadiff.Options
	}{
		{"drop_extra", schemadiff.Options{}},
		{"keep_extra", schemadiff.Options{KeepExtra: true}},
	} {
		for _, from := range snaps {
			for _, to := range snaps {
				if from.name == to.name {
					continue
				}
				t.Run(mode.name+"/"+from.name+"_to_"+to.name, func(t *testing.T) {
					c := s.createDB(t, ctx, "have", from.tables...)
					if to.name == "legacy" && mode.opts.KeepExtra {
						_, err := schemadiff.Diff(introspectCatalog(t, ctx, c), s.want[to.name], mode.opts)
						require.ErrorContains(t, err, "which the target schema does not have, references table")
						return
					}
					changes := requireConverges(t, ctx, c, s.want[to.name], mode.opts)
					for _, ch := range changes {
						if strings.HasPrefix(ch.SQL, "DROP TABLE") {
							require.False(t, mode.opts.KeepExtra, ch.SQL)
						}
					}
				})
			}
		}
	}
}

// TestCatalogHistory_SnapshotIsItsOwnFixpoint requires that a catalog diffs
// to nothing against the shape it was created at: introspection reads the
// same model from equal catalogs in different databases.
func TestCatalogHistory_SnapshotIsItsOwnFixpoint(t *testing.T) {
	ctx := t.Context()
	snaps := readCatalogSnapshots(t)
	s := startCatalogServer(t, ctx, snaps)
	for _, snap := range snaps {
		t.Run(snap.name, func(t *testing.T) {
			c := s.createDB(t, ctx, "have", append(snap.tables, snap.seed...)...)
			changes, err := schemadiff.Diff(introspectCatalog(t, ctx, c), s.want[snap.name], schemadiff.Options{})
			require.NoError(t, err)
			assert.Empty(t, changes)
		})
	}
}

// TestCatalogHistory_UpgradesAreAdditive upgrades a seeded catalog of every
// frozen, versioned snapshot to every later one. Up to pr1807 the catalog
// only ever appended tables and nullable or defaulted columns, so every
// upgrade must apply over the seed rows, keep them, and contain no breaking
// change. An upgrade may be empty: a release can change only what the model
// does not hold, such as a type or a comment. current is left out: a change
// of the declaration may drop or change what earlier shapes have.
func TestCatalogHistory_UpgradesAreAdditive(t *testing.T) {
	ctx := t.Context()
	snaps := readCatalogSnapshots(t)
	require.Equal(t, "current", snaps[len(snaps)-1].name)
	snaps = snaps[1 : len(snaps)-1] // without legacy and current
	s := startCatalogServer(t, ctx, snaps)
	for i, from := range snaps {
		for _, to := range snaps[i+1:] {
			t.Run(from.name+"_to_"+to.name, func(t *testing.T) {
				c := s.createDB(t, ctx, "have", append(from.tables, from.seed...)...)
				changes := requireConverges(t, ctx, c, s.want[to.name], schemadiff.Options{})
				for _, ch := range changes {
					assert.False(t, ch.Breaking, ch.SQL)
				}
				requireSeedSurvives(t, ctx, c)
			})
		}
	}
}

// requireSeedSurvives requires the seed rows of a snapshot to be in c's
// catalog.
func requireSeedSurvives(t *testing.T, ctx context.Context, c conn) {
	t.Helper()
	res, err := c.QueryArgs(ctx, "SELECT count(*) FROM multigres.shard s JOIN multigres.tablegroup tg USING (tablegroup_id) WHERE tg.name = 'default' AND s.shard_name = '0-inf'")
	require.NoError(t, err)
	assert.Equal(t, "1", string(res.Rows[0].Values[0]), "the seed rows must survive the upgrade")
}

// TestCatalogHistory_EachReleaseDiff pins the diff of each frozen catalog
// snapshot to the next, seeded. current is left out: its diff changes with
// every catalog change.
func TestCatalogHistory_EachReleaseDiff(t *testing.T) {
	want := map[string][]string{
		"pr1597_to_pr1604": {
			"CREATE TABLE connections (\n\tconnection_id bigint GENERATED BY DEFAULT AS IDENTITY NOT NULL,\n\tname text NOT NULL,\n\tdsn text NOT NULL,\n\towner_role text DEFAULT ''::text NOT NULL,\n\tcreated_at timestamp with time zone DEFAULT now() NOT NULL\n)",
			"ALTER TABLE connections ADD CONSTRAINT connections_name_key UNIQUE (name)",
			"ALTER TABLE connections ADD CONSTRAINT connections_pkey PRIMARY KEY (connection_id)",
		},
		"pr1604_to_pr1684": {
			"CREATE TABLE routing_rule (\n\trule_id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,\n\toperation_id uuid NOT NULL,\n\tscope text NOT NULL,\n\tfrom_tablegroup_id bigint NOT NULL,\n\tfrom_table_id bigint,\n\tto_tablegroup_id bigint NOT NULL,\n\tto_shard_id bigint,\n\tto_shard_key_id bigint,\n\tcreated_at timestamp with time zone DEFAULT now() NOT NULL,\n\tcreated_version bigint NOT NULL\n)",
			"ALTER TABLE routing_rule ADD CONSTRAINT routing_rule_check CHECK ((scope = 'table'::text) = (from_table_id IS NOT NULL))",
			"ALTER TABLE routing_rule ADD CONSTRAINT routing_rule_check1 CHECK ((scope = 'tablegroup'::text) = (to_shard_id IS NOT NULL))",
			"ALTER TABLE routing_rule ADD CONSTRAINT routing_rule_pkey PRIMARY KEY (rule_id)",
			"ALTER TABLE routing_rule ADD CONSTRAINT routing_rule_scope_check CHECK (scope = ANY (ARRAY['tablegroup'::text, 'table'::text]))",
			"ALTER TABLE routing_rule ADD CONSTRAINT routing_rule_from_table_id_fkey FOREIGN KEY (from_table_id) REFERENCES tablegroup_table(table_id)",
			"ALTER TABLE routing_rule ADD CONSTRAINT routing_rule_from_tablegroup_id_fkey FOREIGN KEY (from_tablegroup_id) REFERENCES tablegroup(tablegroup_id)",
			"ALTER TABLE routing_rule ADD CONSTRAINT routing_rule_operation_id_fkey FOREIGN KEY (operation_id) REFERENCES operation(operation_id)",
			"ALTER TABLE routing_rule ADD CONSTRAINT routing_rule_to_shard_id_fkey FOREIGN KEY (to_shard_id) REFERENCES shard(shard_id)",
			"ALTER TABLE routing_rule ADD CONSTRAINT routing_rule_to_shard_key_id_fkey FOREIGN KEY (to_shard_key_id) REFERENCES shard_key(shard_key_id)",
			"ALTER TABLE routing_rule ADD CONSTRAINT routing_rule_to_tablegroup_id_fkey FOREIGN KEY (to_tablegroup_id) REFERENCES tablegroup(tablegroup_id)",
		},
		"pr1684_to_pr1689": {
			"ALTER TABLE connections ADD COLUMN conninfo jsonb",
			"ALTER TABLE connections ADD CONSTRAINT connections_conninfo_servers CHECK (conninfo IS NULL OR\nCASE\n    WHEN COALESCE(jsonb_typeof(conninfo) = 'object'::text, false) AND COALESCE(jsonb_typeof(conninfo -> 'host'::text) = 'array'::text, false) AND COALESCE(jsonb_typeof(conninfo -> 'port'::text) = 'array'::text, false) THEN jsonb_array_length(conninfo -> 'host'::text) >= 1 AND jsonb_array_length(conninfo -> 'port'::text) >= 1 AND NOT jsonb_path_exists(conninfo, 'strict $.\"host\"[*]?(@.type() != \"string\" || @ == \"\")'::jsonpath) AND NOT jsonb_path_exists(conninfo, 'strict $.\"port\"[*]?(((@.type() != \"number\" || @ < 1) || @ > 65535) || @ != @.floor())'::jsonpath) AND (jsonb_array_length(conninfo -> 'port'::text) = 1 OR jsonb_array_length(conninfo -> 'port'::text) = jsonb_array_length(conninfo -> 'host'::text))\n    ELSE false\nEND)",
		},
		"pr1689_to_pr1693": {
			"CREATE TABLE admission_fence (\n\tfence_id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,\n\toperation_id uuid NOT NULL,\n\ttablegroup_id bigint NOT NULL,\n\tshard_id bigint,\n\tstate text NOT NULL,\n\tversion bigint NOT NULL\n)",
			"ALTER TABLE admission_fence ADD CONSTRAINT admission_fence_pkey PRIMARY KEY (fence_id)",
			"ALTER TABLE admission_fence ADD CONSTRAINT admission_fence_state_check CHECK (state = ANY (ARRAY['FENCING'::text, 'FENCED'::text]))",
			"ALTER TABLE admission_fence ADD CONSTRAINT admission_fence_operation_id_fkey FOREIGN KEY (operation_id) REFERENCES operation(operation_id)",
			"ALTER TABLE admission_fence ADD CONSTRAINT admission_fence_shard_id_fkey FOREIGN KEY (shard_id) REFERENCES shard(shard_id)",
			"ALTER TABLE admission_fence ADD CONSTRAINT admission_fence_tablegroup_id_fkey FOREIGN KEY (tablegroup_id) REFERENCES tablegroup(tablegroup_id)",
		},
		"pr1693_to_pr1732": {
			"ALTER TABLE catalog_state ADD COLUMN definition_hash text",
		},
		// pr1677 adds a view and a function.
		"pr1732_to_pr1677": {
			"CREATE VIEW operations AS SELECT operation_id,\n    kind,\n    state,\n    (request ->> 'tablegroup_id'::text)::bigint AS tablegroup_id,\n    request ->> 'name'::text AS tablegroup_name,\n    request -> 'shards'::text AS shards,\n    cancel_requested,\n    last_error,\n    created_at,\n    updated_at\n   FROM operation",
			"CREATE OR REPLACE FUNCTION cancel_operation(uuid)\n RETURNS boolean\n LANGUAGE plpgsql\nAS $function$\n\t\tBEGIN\n\t\t\t-- The catalog_state row lock every catalog writer takes first\n\t\t\t-- (writeCatalog in routing_snapshot.go).\n\t\t\tPERFORM 1 FROM multigres.catalog_state FOR UPDATE;\n\t\t\tUPDATE multigres.operation SET cancel_requested = true, updated_at = now()\n\t\t\tWHERE operation_id = $1 AND kind = 'create_tablegroup' AND state = 'creating' AND NOT cancel_requested;\n\t\t\tRETURN FOUND;\n\t\tEND\n\t\t$function$",
			"REVOKE EXECUTE ON FUNCTION cancel_operation(uuid) FROM PUBLIC",
		},
		"pr1677_to_pr1739": {
			"CREATE TABLE admission_fence_ack (\n\tfence_id bigint NOT NULL,\n\tshard_id bigint NOT NULL,\n\tpooler_id text NOT NULL,\n\tcoordinator_term bigint,\n\tleader_subterm bigint,\n\tacked_at timestamp with time zone DEFAULT now() NOT NULL\n)",
			"ALTER TABLE admission_fence_ack ADD CONSTRAINT admission_fence_ack_pkey PRIMARY KEY (fence_id, shard_id)",
			"ALTER TABLE admission_fence_ack ADD CONSTRAINT admission_fence_ack_fence_id_fkey FOREIGN KEY (fence_id) REFERENCES admission_fence(fence_id) ON DELETE CASCADE",
			"ALTER TABLE admission_fence_ack ADD CONSTRAINT admission_fence_ack_shard_id_fkey FOREIGN KEY (shard_id) REFERENCES shard(shard_id)",
		},
		"pr1739_to_pr1690": {
			"CREATE TABLE foreign_tablegroup (\n\ttablegroup_id bigint NOT NULL,\n\tconnection_id bigint NOT NULL\n)",
			"ALTER TABLE foreign_tablegroup ADD CONSTRAINT foreign_tablegroup_connection_id_key UNIQUE (connection_id)",
			"ALTER TABLE foreign_tablegroup ADD CONSTRAINT foreign_tablegroup_pkey PRIMARY KEY (tablegroup_id)",
			"ALTER TABLE foreign_tablegroup ADD CONSTRAINT foreign_tablegroup_connection_id_fkey FOREIGN KEY (connection_id) REFERENCES connections(connection_id)",
			"ALTER TABLE foreign_tablegroup ADD CONSTRAINT foreign_tablegroup_tablegroup_id_fkey FOREIGN KEY (tablegroup_id) REFERENCES tablegroup(tablegroup_id)",
		},
		"pr1690_to_pr1777": {
			"CREATE TABLE shard_primary (\n\tshard_id bigint NOT NULL,\n\tcoordinator_term bigint NOT NULL,\n\tleader_subterm bigint NOT NULL,\n\tpooler_id text NOT NULL,\n\tregistered_at timestamp with time zone DEFAULT now() NOT NULL\n)",
			"ALTER TABLE shard_primary ADD CONSTRAINT shard_primary_pkey PRIMARY KEY (shard_id)",
			"ALTER TABLE shard_primary ADD CONSTRAINT shard_primary_shard_id_fkey FOREIGN KEY (shard_id) REFERENCES shard(shard_id) ON DELETE CASCADE",
		},
		"pr1777_to_pr1807": {
			"ALTER TABLE catalog_state ALTER COLUMN plan_epoch SET DEFAULT 1",
		},
	}
	ctx := t.Context()
	all := readCatalogSnapshots(t)
	snaps := all[1 : len(all)-1] // without legacy and current
	s := startCatalogServer(t, ctx, snaps)
	for i := range len(snaps) - 1 {
		from, to := snaps[i], snaps[i+1]
		name := from.name + "_to_" + to.name
		t.Run(name, func(t *testing.T) {
			c := s.createDB(t, ctx, "have", append(from.tables, from.seed...)...)
			changes := requireConverges(t, ctx, c, s.want[to.name], schemadiff.Options{})
			expected, ok := want[name]
			require.True(t, ok, "no expected diff for %s", name)
			assert.Equal(t, expected, changeSQL(changes))
		})
	}
}

// TestCatalogHistory_LegacyNeedsAMigration shows why format 1 is a numbered
// migration and not a diff: the seeded legacy catalog cannot be altered into
// format 1, since tablegroup gains a NOT NULL state column with no default.
// On the empty legacy catalog the same diff applies (see
// TestCatalogHistory_EverySnapshotToEveryOther).
func TestCatalogHistory_LegacyNeedsAMigration(t *testing.T) {
	ctx := t.Context()
	snaps := readCatalogSnapshots(t)
	legacy, first := snaps[0], snaps[1]
	s := startCatalogServer(t, ctx, snaps[:2])
	c := s.createDB(t, ctx, "have", append(legacy.tables, legacy.seed...)...)
	changes, err := schemadiff.Diff(introspectCatalog(t, ctx, c), s.want[first.name], schemadiff.Options{})
	require.NoError(t, err)

	var breaking []string
	for _, ch := range changes {
		if ch.Breaking {
			breaking = append(breaking, ch.SQL)
		}
	}
	assert.Equal(t, []string{
		"ALTER TABLE shard DROP COLUMN oid",
		"ALTER TABLE shard DROP COLUMN tablegroup_oid",
		"ALTER TABLE shard DROP COLUMN key_range_start",
		"ALTER TABLE shard DROP COLUMN key_range_end",
		"ALTER TABLE tablegroup DROP COLUMN oid",
		"ALTER TABLE tablegroup DROP COLUMN type",
		"ALTER TABLE tablegroup_table DROP COLUMN oid",
		"ALTER TABLE tablegroup_table DROP COLUMN tablegroup_oid",
		"ALTER TABLE tablegroup_table DROP COLUMN name",
	}, breaking)
	require.ErrorContains(t, applyChanges(ctx, c, changes), "contains null values")
}

// introspectDeclaration returns what catalogDeclaration declares, as the
// ensure introspects it.
func introspectDeclaration(t *testing.T, ctx context.Context, s *catalogServer) *schemadiff.Schema {
	t.Helper()
	c := s.createDB(t, ctx, "declared")
	run(t, ctx, c, "BEGIN")
	defer run(t, ctx, c, "ROLLBACK")
	declared, err := schemadiff.IntrospectDeclared(ctx, c, readCatalogDeclaration(t), "multigres", catalogScratch)
	require.NoError(t, err)
	return declared
}

// convergeCatalog converges c's catalog to the declaration in a transaction
// of its own, as the ensure does, and commits it.
func convergeCatalog(t *testing.T, ctx context.Context, c conn) []schemadiff.Change {
	t.Helper()
	run(t, ctx, c, "BEGIN")
	changes, err := schemadiff.Converge(ctx, c, "multigres", readCatalogDeclaration(t), catalogScratch)
	if err != nil {
		run(t, ctx, c, "ROLLBACK")
		require.NoError(t, err)
	}
	run(t, ctx, c, "COMMIT")
	return changes
}

// addSelectorSQL is what converging pr1777 or pr1807 to the declaration
// applies: foreign_tablegroup_selector, which the declaration added after
// them, and its constraints.
var addSelectorSQL = []string{
	"CREATE TABLE foreign_tablegroup_selector (\n\tselector_id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,\n\ttablegroup_id bigint NOT NULL,\n\tkind text NOT NULL,\n\tschema_name text,\n\ttable_name text\n)",
	"ALTER TABLE foreign_tablegroup_selector ADD CONSTRAINT foreign_tablegroup_selector_pkey PRIMARY KEY (selector_id)",
	"ALTER TABLE foreign_tablegroup_selector ADD CONSTRAINT foreign_tablegroup_selector_table_in_schema CHECK (table_name IS NULL OR schema_name IS NOT NULL)",
	"ALTER TABLE foreign_tablegroup_selector ADD CONSTRAINT foreign_tablegroup_selector_unique UNIQUE NULLS NOT DISTINCT (tablegroup_id, kind, schema_name, table_name)",
	"ALTER TABLE foreign_tablegroup_selector ADD CONSTRAINT foreign_tablegroup_selector_tablegroup_id_fkey FOREIGN KEY (tablegroup_id) REFERENCES foreign_tablegroup(tablegroup_id) ON DELETE CASCADE",
}

// TestCatalogDeclaration_ConvergesEveryCatalog converges a seeded catalog of
// every snapshot to the declaration, as the ensure does: the convergence must
// apply over the seed rows, keep them, and leave a catalog that diffs to
// nothing against the declaration, so that a second convergence has nothing
// to do. Legacy first runs format 1, which a diff cannot do for it
// (TestCatalogHistory_LegacyNeedsAMigration), and loses its seed rows with
// the tables format 1 drops; every snapshot runs formats 3 and 4, as the
// ensure does before the convergence. On pr1777, and on pr1807, the last shape
// catalogTables created, the convergence only adds
// foreign_tablegroup_selector, which came after the declaration replaced
// catalogTables, and the foreign key of the home tablegroup column format 4
// adds. Current already has everything, so the convergence changes nothing on
// an up-to-date catalog. A snapshot that has routing_rule keeps it: the
// declaration no longer has it, and no migration drops it, since binaries
// from before routing rules were removed read it.
func TestCatalogDeclaration_ConvergesEveryCatalog(t *testing.T) {
	ctx := t.Context()
	snaps := readCatalogSnapshots(t)
	s := startCatalogServer(t, ctx, nil)
	declared := introspectDeclaration(t, ctx, s)

	for _, snap := range snaps {
		t.Run(snap.name, func(t *testing.T) {
			stmts := slices.Concat(snap.tables, snap.seed)
			if snap.name == "legacy" {
				stmts = append(stmts, catalogFormat1SQL)
			}
			stmts = append(stmts, catalogFormat3SQL, catalogFormat4SQL)
			c := s.createDB(t, ctx, "have", stmts...)
			applied := convergeCatalog(t, ctx, c)
			switch snap.name {
			case "pr1777", "pr1807":
				assert.ElementsMatch(t, append(slices.Clone(addSelectorSQL),
					"ALTER TABLE catalog_state ADD CONSTRAINT catalog_state_home_tablegroup_id_fkey FOREIGN KEY (home_tablegroup_id) REFERENCES tablegroup(tablegroup_id)",
				), changeSQL(applied))
			case "current":
				assert.Empty(t, changeSQL(applied))
			}
			if snap.name != "legacy" {
				requireSeedSurvives(t, ctx, c)
			}

			have := introspectCatalog(t, ctx, c)
			delete(have.Tables, "routing_rule")
			changes, err := schemadiff.Diff(have, declared, schemadiff.Options{})
			require.NoError(t, err)
			assert.Empty(t, changeSQL(changes))
		})
	}
}

// TestCatalogDeclaration_ConvergesAnEmptySchema converges the multigres
// schema of a fresh shard, which has none of the catalog yet, and requires it
// to then hold exactly the declaration.
func TestCatalogDeclaration_ConvergesAnEmptySchema(t *testing.T) {
	ctx := t.Context()
	s := startCatalogServer(t, ctx, nil)
	declared := introspectDeclaration(t, ctx, s)
	c := s.createDB(t, ctx, "have")
	assert.NotEmpty(t, convergeCatalog(t, ctx, c))
	changes, err := schemadiff.Diff(introspectCatalog(t, ctx, c), declared, schemadiff.Options{})
	require.NoError(t, err)
	assert.Empty(t, changeSQL(changes))
}

// TestCatalogDeclaration_ConvergesANewerCatalog converges catalogs a newer
// binary has extended, at the same format, as an older binary's ensure does
// during a roll. A table only the catalog has is kept, and needs nothing.
// Anything a newer binary added to, or changed in, a table, view or function
// the declaration has is converged back to the declaration.
func TestCatalogDeclaration_ConvergesANewerCatalog(t *testing.T) {
	ctx := t.Context()
	snaps := readCatalogSnapshots(t)
	current := snaps[len(snaps)-1]
	require.Equal(t, "current", current.name)
	s := startCatalogServer(t, ctx, nil)
	declared := introspectDeclaration(t, ctx, s)

	t.Run("a table", func(t *testing.T) {
		c := s.createDB(t, ctx, "have", slices.Concat(current.tables, current.seed,
			[]string{"CREATE TABLE multigres.newer (id bigint PRIMARY KEY)"})...)
		assert.Empty(t, changeSQL(convergeCatalog(t, ctx, c)))
		assert.Contains(t, introspectCatalog(t, ctx, c).Tables, "newer")
	})
	for _, tt := range []struct{ name, newer string }{
		{"a column", "ALTER TABLE multigres.connections ADD COLUMN newer text"},
		{"a default", "ALTER TABLE multigres.connections ALTER COLUMN dsn SET DEFAULT ''"},
		{"a constraint", "ALTER TABLE multigres.shard ADD CONSTRAINT newer CHECK (shard_name <> '')"},
		{"an index", "CREATE INDEX newer ON multigres.operation (state)"},
		{"a view", "CREATE OR REPLACE VIEW multigres.operations AS SELECT operation_id, kind, state, (request->>'tablegroup_id')::bigint AS tablegroup_id, request->>'name' AS tablegroup_name, request->'shards' AS shards, cancel_requested, last_error, created_at, updated_at, initiating_role FROM multigres.operation"},
		{"a function's grant", "GRANT EXECUTE ON FUNCTION multigres.cancel_operation(uuid) TO PUBLIC"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := s.createDB(t, ctx, "have", slices.Concat(current.tables, current.seed, []string{tt.newer})...)
			assert.NotEmpty(t, convergeCatalog(t, ctx, c))
			changes, err := schemadiff.Diff(introspectCatalog(t, ctx, c), declared, schemadiff.Options{})
			require.NoError(t, err)
			assert.Empty(t, changeSQL(changes))
			requireSeedSurvives(t, ctx, c)
		})
	}
}

// readMigrationSchema returns the statements of the migrator's schema, as the
// catalog shard runs them.
func readMigrationSchema(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.FromSlash(migrationSchemaPath))
	require.NoError(t, err)
	var stmts []string
	for group := range strings.SplitSeq(strings.TrimSuffix(string(data), ";\n"), "\n-- catalog shard only\n") {
		stmts = append(stmts, strings.Split(group, ";\n\n")...)
	}
	return stmts
}

// TestCatalogDeclaration_KeepsTheMigratorSchema diffs a catalog shard's
// multigres schema, which also holds the migrator's tables, the shard_ref type
// they use, and the stat_migration view, granted to PUBLIC, to the
// declaration. Introspect must read it, recording PUBLIC's SELECT on the view;
// the convergence, which diffs with KeepExtra, changes nothing; a diff without
// KeepExtra refuses to drop the type, and without it would drop the
// migrator's tables and view.
func TestCatalogDeclaration_KeepsTheMigratorSchema(t *testing.T) {
	ctx := t.Context()
	snaps := readCatalogSnapshots(t)
	current := snaps[len(snaps)-1]
	require.Equal(t, "current", current.name)
	s := startCatalogServer(t, ctx, nil)
	declared := introspectDeclaration(t, ctx, s)

	c := s.createDB(t, ctx, "have", slices.Concat(current.tables, current.seed, readMigrationSchema(t))...)
	live := introspectCatalog(t, ctx, c)
	require.Contains(t, live.Views, "stat_migration")
	assert.True(t, live.Views["stat_migration"].PublicSelect)
	assert.Empty(t, live.Views["stat_migration"].Unmodeled)
	require.Contains(t, live.Types, "shard_ref")

	assert.Empty(t, changeSQL(convergeCatalog(t, ctx, c)))

	_, err := schemadiff.Diff(live, declared, schemadiff.Options{})
	require.ErrorContains(t, err, "type shard_ref, which the target schema does not have, would have to be dropped")
	delete(live.Types, "shard_ref")
	changes, err := schemadiff.Diff(live, declared, schemadiff.Options{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE migration_tables DROP CONSTRAINT migration_tables_migration_id_fkey",
		"DROP VIEW stat_migration",
		"DROP TABLE migration",
		"DROP TABLE migration_journal",
		"DROP TABLE migration_tables",
	}, changeSQL(changes))
}

// scratchDependsOnLiveSQL lists every dependency PostgreSQL records from an
// object of schema $1 on an object of schema $2: each object's identity, as
// pg_identify_object gives it. An object of a schema either has it as its
// schema or, for one that belongs to a table instead (a rule, a default),
// names it in its identity.
const scratchDependsOnLiveSQL = `SELECT DISTINCT o.identity, r.identity
FROM pg_catalog.pg_depend d,
	LATERAL pg_catalog.pg_identify_object(d.classid, d.objid, d.objsubid) o,
	LATERAL pg_catalog.pg_identify_object(d.refclassid, d.refobjid, d.refobjsubid) r
WHERE (o.schema = $1 OR o.identity LIKE '% ' || $1 || '.%' OR o.identity LIKE $1 || '.%')
	AND (r.schema = $2 OR r.identity LIKE '% ' || $2 || '.%' OR r.identity LIKE $2 || '.%')
ORDER BY 1, 2`

// TestCatalogDeclaration_ScratchDependsOnNothingLive runs the declaration,
// requalified, into the scratch schema of a catalog shard whose multigres
// schema holds the whole catalog and the migrator's schema, as the ensure
// does, and requires nothing in the scratch schema to depend on anything in
// multigres. A name Requalify missed would leave a scratch object bound to
// the live one it names, which the scratch schema would then read from or
// reference, and which no diff would show. The check itself is shown to find
// such a dependency.
//
// It sees only the dependencies PostgreSQL records: those of tables,
// constraints, defaults, indexes, views and SQL-standard function bodies. A
// PL/pgSQL body is stored as text and resolved when it runs, so a name
// Requalify missed in one, as in cancel_operation, records none; TestRequalify
// covers those rewrites instead.
func TestCatalogDeclaration_ScratchDependsOnNothingLive(t *testing.T) {
	ctx := t.Context()
	snaps := readCatalogSnapshots(t)
	current := snaps[len(snaps)-1]
	require.Equal(t, "current", current.name)
	s := startCatalogServer(t, ctx, nil)
	c := s.createDB(t, ctx, "have", slices.Concat(current.tables, current.seed, readMigrationSchema(t))...)

	stmts, err := schemadiff.Requalify(readCatalogDeclaration(t), "multigres", catalogScratch)
	require.NoError(t, err)
	run(t, ctx, c, "BEGIN")
	defer run(t, ctx, c, "ROLLBACK")
	run(t, ctx, c, "CREATE SCHEMA "+catalogScratch)
	for _, stmt := range stmts {
		run(t, ctx, c, stmt)
	}
	dependencies := func() []string {
		t.Helper()
		res, err := c.QueryArgs(ctx, scratchDependsOnLiveSQL, catalogScratch, "multigres")
		require.NoError(t, err)
		var deps []string
		for _, row := range res.Rows {
			deps = append(deps, string(row.Values[0])+" -> "+string(row.Values[1]))
		}
		return deps
	}
	assert.Empty(t, dependencies(), "the scratch schema must not depend on the live catalog")

	run(t, ctx, c, "CREATE VIEW "+catalogScratch+".leak AS SELECT name FROM multigres.tablegroup")
	assert.Contains(t, dependencies(), `"_RETURN" on `+catalogScratch+`.leak -> multigres.tablegroup.name`)
}

// TestCatalogDeclaration_BreakingChangesAreListed converges a catalog of every
// frozen, versioned snapshot, and one of everything the declaration has
// declared since (catalogEverDeclaredPath), to the declaration, keeping what
// the declaration does not have, as the ensure does. The breaking statements
// each convergence applies must be the ones catalogBreakingChanges lists for
// that catalog, which is none unless a breaking change was made on purpose.
// legacy is left out: format 1 drops its tables before any convergence
// (TestCatalogHistory_LegacyNeedsAMigration).
//
// A frozen snapshot is seeded and has run formats 3 and 4, as in
// TestCatalogDeclaration_ConvergesEveryCatalog, so its convergence must also
// apply over the seed rows. The ever_declared catalog is empty, since
// today's seed need not fit the columns it keeps. It closes the gap the
// frozen snapshots leave: they end at pr1807, so a column the declaration
// added later and then dropped is in none of them. For that it must hold
// everything the declaration declares, which the test requires by name:
// every table, column, view, function, composite type and attribute. A
// column it holds at another type than the declaration shows as the breaking
// ALTER COLUMN ... TYPE.
//
// What the test does not see: a table, view or function removed from the
// declaration, which the convergence keeps and so applies no statement for;
// and a statement a numbered migration runs, which is not part of the
// convergence.
func TestCatalogDeclaration_BreakingChangesAreListed(t *testing.T) {
	ctx := t.Context()
	all := readCatalogSnapshots(t)
	current := all[len(all)-1]
	require.Equal(t, "current", current.name)
	everScript, err := os.ReadFile(filepath.FromSlash(catalogEverDeclaredPath))
	require.NoError(t, err)
	ever, err := schemadiff.Requalify(string(everScript), "multigres", "multigres")
	require.NoError(t, err)

	type catalog struct {
		name  string
		stmts []string
	}
	var catalogs []catalog
	for _, snap := range all[1 : len(all)-1] { // without legacy and current
		catalogs = append(catalogs, catalog{snap.name, slices.Concat(snap.tables, snap.seed, []string{catalogFormat3SQL, catalogFormat4SQL})})
	}
	catalogs = append(catalogs, catalog{"ever_declared", ever})
	for name := range catalogBreakingChanges {
		require.True(t, slices.ContainsFunc(catalogs, func(c catalog) bool { return c.name == name }),
			"catalogBreakingChanges lists %q, which is no catalog this test converges", name)
	}

	s := startCatalogServer(t, ctx, []catalogSnapshot{current})
	declared := s.want[current.name]
	opts := schemadiff.Options{KeepExtra: true}
	for _, from := range catalogs {
		t.Run(from.name, func(t *testing.T) {
			c := s.createDB(t, ctx, "have", from.stmts...)
			have := introspectCatalog(t, ctx, c)
			if from.name == "ever_declared" {
				assert.Empty(t, missingFrom(have, declared),
					"pg_catalog_declared.sql declares what %s does not have; add each to that file, as the declaration writes it", catalogEverDeclaredPath)
			}

			changes, err := schemadiff.Diff(have, declared, opts)
			require.NoError(t, err)
			var breaking []string
			for _, ch := range changes {
				if ch.Breaking {
					breaking = append(breaking, ch.SQL)
				}
			}
			listed := catalogBreakingChanges[from.name]
			for _, sql := range breaking {
				assert.Contains(t, listed, sql,
					"converging the %s catalog to pg_catalog_declared.sql applies the breaking statement %q, which drops or retypes what that catalog has. "+
						"If the declaration is meant to do that, list the statement in catalogBreakingChanges[%q] (see its comment); otherwise undo the change to the declaration",
					from.name, sql, from.name)
			}
			for _, sql := range listed {
				assert.Contains(t, breaking, sql,
					"catalogBreakingChanges[%q] lists %q, which converging that catalog to pg_catalog_declared.sql does not apply; remove it from the list", from.name, sql)
			}
			if !t.Failed() {
				assert.Equal(t, listed, breaking, "catalogBreakingChanges[%q] must list the breaking statements once each, in the order Diff returns them", from.name)
			}

			requireConverges(t, ctx, c, declared, opts)
		})
	}
}

// missingFrom returns what want has that have lacks, by name: tables, columns,
// views, functions, composite types and attributes, sorted. It does not
// compare what both have.
func missingFrom(have, want *schemadiff.Schema) []string {
	var missing []string
	for name, table := range want.Tables {
		h, ok := have.Tables[name]
		if !ok {
			missing = append(missing, "table "+name)
			continue
		}
		for _, col := range table.Columns {
			if !slices.ContainsFunc(h.Columns, func(c *schemadiff.Column) bool { return c.Name == col.Name }) {
				missing = append(missing, "column "+name+"."+col.Name)
			}
		}
	}
	for name := range want.Views {
		if _, ok := have.Views[name]; !ok {
			missing = append(missing, "view "+name)
		}
	}
	for key := range want.Functions {
		if _, ok := have.Functions[key]; !ok {
			missing = append(missing, "function "+key)
		}
	}
	for name, typ := range want.Types {
		h, ok := have.Types[name]
		if !ok {
			missing = append(missing, "type "+name)
			continue
		}
		for _, attr := range typ.Attributes {
			if !slices.ContainsFunc(h.Attributes, func(a *schemadiff.Attribute) bool { return a.Name == attr.Name }) {
				missing = append(missing, "attribute "+name+"."+attr.Name)
			}
		}
	}
	slices.Sort(missing)
	return missing
}
