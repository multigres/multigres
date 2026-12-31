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

package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/schemadiff"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/tools/telemetry"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// catalogStatePresentPattern and sidecarStatePresentPattern match
// readStateFormat's existence probe of each state table.
const (
	catalogStatePresentPattern = `to_regclass\('multigres\.catalog_state'\)`
	sidecarStatePresentPattern = `to_regclass\('multigres\.sidecar_state'\)`
)

// catalogFormatWritePattern matches ensureSchemaTransaction's format_version
// write to catalog_state.
const catalogFormatWritePattern = "UPDATE multigres.catalog_state SET format_version"

// ensureSchemaTransactionErr runs ensureSchemaTransaction and returns its
// error.
func ensureSchemaTransactionErr(pm *MultipoolerManager, ctx context.Context, rule *clustermetadatapb.RuleNumber) error {
	_, err := pm.ensureSchemaTransaction(ctx, rule)
	return err
}

// addSidecarStateAbsent registers readStateFormat's probe finding no
// sidecar_state, once, as on a shard no binary with that table has ensured.
func addSidecarStateAbsent(m *mock.QueryService) {
	m.AddQueryPatternOnce(sidecarStatePresentPattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{false}}))
}

// addSidecarStateCreated registers, each once, what ensureSchemaTransaction
// does to a shard that has no sidecar_state before it applies a migration:
// it creates the table and inserts its row.
func addSidecarStateCreated(m *mock.QueryService) {
	m.AddQueryPatternOnce(sidecarStateCreatePattern, mock.MakeQueryResult(nil, nil))
	m.AddQueryPatternOnce(exactPattern(seedSidecarStateSQL), mock.MakeQueryResult(nil, nil))
}

// addSidecarStateRecord registers, each once, everything
// ensureSchemaTransaction writes to sidecar_state on a shard that had none:
// the table, its row and the format.
func addSidecarStateRecord(m *mock.QueryService) {
	addSidecarStateCreated(m)
	m.AddQueryPatternOnce(sidecarFormatWritePattern, mock.MakeQueryResult(nil, nil))
}

// exactPattern matches stmt and nothing else.
func exactPattern(stmt string) string {
	return "^" + regexp.QuoteMeta(stmt) + "$"
}

// addCatalogConverge registers the stub convergence (convergeCatalogStubSQL).
func addCatalogConverge(m *mock.QueryService) {
	m.AddQueryPatternOnce(exactPattern(convergeCatalogStubSQL), mock.MakeQueryResult(nil, nil))
}

// addCatalogEnsureTail registers the convergence, catalogSeed, the read of the connections without
// a conninfo and the format_version write, which ensureSchemaTransaction runs on every call that is
// not at a newer format.
func addCatalogEnsureTail(m *mock.QueryService) {
	addCatalogConverge(m)
	for _, stmt := range catalogSeed {
		m.AddQueryPatternOnce(exactPattern(stmt), mock.MakeQueryResult(nil, nil))
	}
	m.AddQueryPatternOnce(exactPattern(selectUnfilledConnectionsSQL), mock.MakeQueryResult(nil, nil))
	addSidecarStateRecord(m)
	m.AddQueryPatternOnce(catalogFormatWritePattern, mock.MakeQueryResult(nil, nil))
}

// catalogLockTimeoutSQL is the lock timeout ensureSchemaTransaction sets after
// taking the advisory lock.
const catalogLockTimeoutSQL = "SET LOCAL lock_timeout = '" + catalogSchemaLockTimeout + "'"

// addCatalogLock registers ensureSchemaTransaction's advisory lock and the lock
// timeout it sets right after.
func addCatalogLock(m *mock.QueryService) {
	m.AddQueryPatternOnce("pg_advisory_xact_lock", mock.MakeQueryResult(nil, nil))
	m.AddQueryPatternOnce(exactPattern(catalogLockTimeoutSQL), mock.MakeQueryResult(nil, nil))
}

// addFreshCatalogEnsure registers the queries ensureSchemaTransaction runs against
// a catalog shard with no catalog_state (fresh or legacy): the lock, the
// existence probe, every migration statement, the convergence, catalogSeed
// and the format_version write.
func addFreshCatalogEnsure(m *mock.QueryService) {
	addCatalogLock(m)
	m.AddQueryPatternOnce(catalogStatePresentPattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{false}}))
	addSidecarStateAbsent(m)
	for _, mig := range schemaMigrations {
		for _, stmt := range slices.Concat(mig.statements, mig.postStatements) {
			m.AddQueryPatternOnce(exactPattern(stmt), mock.MakeQueryResult(nil, nil))
		}
	}
	addCatalogEnsureTail(m)
}

// addExistingCatalogState registers the lock, the probe and the format_version
// read for a catalog that already has catalog_state at the given format.
func addExistingCatalogState(m *mock.QueryService, format int) {
	addCatalogLock(m)
	m.AddQueryPatternOnce(catalogStatePresentPattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{true}}))
	m.AddQueryPatternOnce("SELECT format_version FROM multigres.catalog_state",
		mock.MakeQueryResult([]string{"format_version"}, [][]any{{format}}))
	addSidecarStateAbsent(m)
}

// recordCatalogEnsure runs ensureSchemaTransaction with every query succeeding and
// returns the queries it ran, in order. exists and format answer the format
// read.
func recordCatalogEnsure(t *testing.T, exists bool, format int) []string {
	t.Helper()
	pm, m := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)

	var queries []string
	record := func(q string) { queries = append(queries, q) }
	m.AddQueryPatternWithCallback(catalogStatePresentPattern,
		mock.MakeQueryResult([]string{"exists"}, [][]any{{exists}}), record)
	m.AddQueryPatternWithCallback("^SELECT format_version FROM multigres.catalog_state FOR UPDATE$",
		mock.MakeQueryResult([]string{"format_version"}, [][]any{{format}}), record)
	m.AddQueryPatternWithCallback(sidecarStatePresentPattern,
		mock.MakeQueryResult([]string{"exists"}, [][]any{{false}}), record)
	m.AddQueryPatternWithCallback("SET routing_version",
		mock.MakeQueryResult([]string{"routing_version", "plan_epoch"}, [][]any{{int64(1), int64(0)}}), record)
	m.AddQueryPatternWithCallback(".*", mock.MakeQueryResult(nil, nil), record)

	require.NoError(t, ensureSchemaTransactionErr(pm, context.Background(), nil))
	return queries
}

// catalogEnsureTail is the statement sequence ensureSchemaTransaction ends with
// whenever it is not at a newer format, from the convergence on, for a
// catalog upgraded from format from: the postStatements of the formats it
// applies come after the convergence and catalogSeed.
func catalogEnsureTail(from int) []string {
	tail := []string{convergeCatalogStubSQL}
	tail = append(tail, catalogSeed...)
	for _, mig := range schemaMigrations[from:] {
		tail = append(tail, mig.postStatements...)
	}
	tail = append(tail, selectUnfilledConnectionsSQL)
	return append(tail, recordSidecarFormatSQL, recordCatalogFormatSQL, "COMMIT")
}

func TestCatalogMigrations_OrderedAndContiguous(t *testing.T) {
	require.NotEmpty(t, schemaMigrations)
	for i, m := range schemaMigrations {
		assert.Equal(t, i+1, m.version, "schemaMigrations[%d] must upgrade to format %d", i, i+1)
		assert.NotEmpty(t, slices.Concat(m.statements, m.postStatements), "format %d migration has no statements", m.version)
	}
	assert.Equal(t, len(schemaMigrations), latestSchemaFormat())
}

func TestEnsureSchemaTransaction_FreshAppliesMigrationsThenConvergesAndSeeds(t *testing.T) {
	queries := recordCatalogEnsure(t, false, 0)

	want := []string{
		"BEGIN", "SELECT pg_advisory_xact_lock($1)", catalogLockTimeoutSQL,
		"SELECT to_regclass('multigres.catalog_state') IS NOT NULL",
		"SELECT to_regclass('multigres.sidecar_state') IS NOT NULL", createSidecarStateSQL, seedSidecarStateSQL,
	}
	for _, mig := range schemaMigrations {
		want = append(want, mig.statements...)
	}
	want = append(want, catalogEnsureTail(0)...)
	assert.Equal(t, want, queries)
}

// A migration's statements run before the convergence, and its
// postStatements after the convergence and catalogSeed, in format order, and
// only for the formats the catalog is missing.
func TestEnsureSchemaTransaction_PostStatementsRunAfterConvergenceAndSeed(t *testing.T) {
	saved := schemaMigrations
	schemaMigrations = append(slices.Clone(saved),
		schemaMigration{version: len(saved) + 1, statements: []string{"SELECT 'pre a'"}, postStatements: []string{"SELECT 'post a'"}},
		schemaMigration{version: len(saved) + 2, postStatements: []string{"SELECT 'post b'"}},
	)
	t.Cleanup(func() { schemaMigrations = saved })

	queries := recordCatalogEnsure(t, true, len(saved))
	pre, postA, postB := slices.Index(queries, "SELECT 'pre a'"), slices.Index(queries, "SELECT 'post a'"), slices.Index(queries, "SELECT 'post b'")
	converge := slices.Index(queries, convergeCatalogStubSQL)
	lastSeed := slices.Index(queries, catalogSeed[len(catalogSeed)-1])
	require.GreaterOrEqual(t, pre, 0)
	assert.Less(t, pre, converge, "statements run before the convergence")
	assert.Greater(t, postA, converge, "postStatements run after the convergence")
	assert.Greater(t, postA, lastSeed, "and after catalogSeed")
	assert.Greater(t, postB, postA, "in format order")
	assert.Less(t, postB, slices.Index(queries, "COMMIT"), "in the same transaction")
	for _, mig := range saved {
		for _, stmt := range mig.postStatements {
			assert.NotContains(t, queries, stmt, "an applied format's postStatements do not run again")
		}
	}

	// At the latest format no migration runs, in either phase.
	queries = recordCatalogEnsure(t, true, latestSchemaFormat())
	assert.NotContains(t, queries, "SELECT 'post a'")
	assert.NotContains(t, queries, "SELECT 'post b'")
}

// Format 2 deletes the fences finished operations left, as plain SQL after
// the convergence has created admission_fence.
func TestCatalogFormat2_DeletesFencesOfFinishedOperations(t *testing.T) {
	m := schemaMigrations[1]
	require.Equal(t, 2, m.version)
	assert.Empty(t, m.statements, "nothing runs before the tables")
	require.Len(t, m.postStatements, 1)
	stmt := m.postStatements[0]
	assert.True(t, strings.HasPrefix(stmt, "DELETE FROM multigres.admission_fence"), stmt)
	assert.Contains(t, stmt, "'"+opStateDone+"', '"+opStateFailed+"'")
	assert.NotContains(t, stmt, "DO $$", "plain SQL")
	assert.Equal(t, catalogRoutingChange, m.change, "fences are in the snapshot")

	queries := recordCatalogEnsure(t, true, 1)
	assert.Greater(t, slices.Index(queries, stmt), slices.Index(queries, convergeCatalogStubSQL))
}

// No migration drops routing_rule: binaries from before routing rules were
// removed read it, and the convergence keeps it, since the declaration no
// longer has it.
func TestCatalogMigrations_KeepRoutingRule(t *testing.T) {
	assert.NotContains(t, catalogDeclaration, "routing_rule")
	for _, m := range schemaMigrations {
		for _, stmt := range slices.Concat(m.statements, m.postStatements) {
			assert.NotContains(t, stmt, "routing_rule", "format %d", m.version)
		}
	}
}

func TestEnsureSchemaTransaction_AtLatestConvergesAndSeeds(t *testing.T) {
	queries := recordCatalogEnsure(t, true, latestSchemaFormat())

	// No migration runs, but the convergence and catalogSeed do, so an
	// existing catalog picks up what was added since it was created.
	want := []string{
		"BEGIN", "SELECT pg_advisory_xact_lock($1)", catalogLockTimeoutSQL,
		"SELECT to_regclass('multigres.catalog_state') IS NOT NULL",
		"SELECT format_version FROM multigres.catalog_state FOR UPDATE",
		"SELECT to_regclass('multigres.sidecar_state') IS NOT NULL", createSidecarStateSQL, seedSidecarStateSQL,
	}
	want = append(want, catalogEnsureTail(latestSchemaFormat())...)
	assert.Equal(t, want, queries)
	assert.Empty(t, queriesContaining(queries, "SET routing_version"), "a routine open advances nothing")
}

// queriesContaining returns the queries that contain substr.
func queriesContaining(queries []string, substr string) []string {
	var out []string
	for _, q := range queries {
		if strings.Contains(q, substr) {
			out = append(out, q)
		}
	}
	return out
}

// withRewritingMigration appends a format that rewrites snapshot rows and
// declares change, for the length of the test.
func withRewritingMigration(t *testing.T, change catalogChange) {
	t.Helper()
	saved := schemaMigrations
	schemaMigrations = append(slices.Clone(saved), schemaMigration{
		version:    len(saved) + 1,
		statements: []string{"UPDATE multigres.shard SET state = state"},
		change:     change,
	})
	t.Cleanup(func() { schemaMigrations = saved })
}

// TestEnsureSchemaTransaction_LocksCatalogStateFirst pins the lock order shared
// with catalogStore.write: the catalog_state row is locked before any statement
// that locks another catalog table, such as the DDL of a migration or the
// convergence.
func TestEnsureSchemaTransaction_LocksCatalogStateFirst(t *testing.T) {
	withRewritingMigration(t, catalogNoSnapshotChange)
	queries := recordCatalogEnsure(t, true, latestSchemaFormat()-1)
	lock := slices.Index(queries, "SELECT format_version FROM multigres.catalog_state FOR UPDATE")
	require.GreaterOrEqual(t, lock, 0, "the format read locks catalog_state")
	assert.Less(t, lock, slices.Index(queries, "UPDATE multigres.shard SET state = state"), "before a migration")
	assert.Less(t, lock, slices.Index(queries, convergeCatalogStubSQL), "before the convergence")
}

func TestEnsureSchemaTransaction_MigrationAdvancesWhatItDeclares(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change catalogChange
		want   []string
	}{
		{"no snapshot change", catalogNoSnapshotChange, nil},
		{"routing change", catalogRoutingChange, []string{
			"UPDATE multigres.catalog_state SET routing_version = routing_version + 1 RETURNING routing_version, plan_epoch",
		}},
		{"invalidates plans", catalogInvalidatesPlans, []string{
			"UPDATE multigres.catalog_state SET routing_version = routing_version + 1, plan_epoch = plan_epoch + 1 RETURNING routing_version, plan_epoch",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withRewritingMigration(t, tc.change)
			queries := recordCatalogEnsure(t, true, latestSchemaFormat()-1)
			assert.Equal(t, tc.want, queriesContaining(queries, "SET routing_version"))
			if tc.want != nil {
				assert.Less(t, slices.Index(queries, tc.want[0]), slices.Index(queries, "COMMIT"), "advanced in the same transaction")
			}
		})
	}
}

// A fresh or legacy catalog has no catalog_state, so no gateway can hold a
// snapshot of it: even a migration that declares a routing change advances
// nothing, and a fresh catalog starts at version 0.
func TestEnsureSchemaTransaction_FreshCatalogAdvancesNothing(t *testing.T) {
	withRewritingMigration(t, catalogRoutingChange)
	queries := recordCatalogEnsure(t, false, 0)
	assert.Empty(t, queriesContaining(queries, "SET routing_version"))
}

func TestEnsureSchemaTransaction_NewerFormatLeftAlone(t *testing.T) {
	pm, m := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)
	addExistingCatalogState(m, latestSchemaFormat()+1)

	// Any query beyond the lock and the format read (migrations, the
	// convergence, catalogSeed, the format write) has no pattern and would
	// fail.
	require.NoError(t, ensureSchemaTransactionErr(pm, context.Background(), nil))
	assert.NoError(t, m.ExpectationsWereMet())
}

func TestCatalogFormat1_DropsLegacyTablesOnly(t *testing.T) {
	// Format 1 only drops the legacy tables; the convergence creates the
	// current ones under the same names after it runs.
	require.Len(t, schemaMigrations[0].statements, 1)
	stmt := schemaMigrations[0].statements[0]
	assert.True(t, strings.HasPrefix(stmt, "DROP TABLE IF EXISTS"), "format 1 statement: %s", stmt)
	for _, table := range []string{"multigres.shard", "multigres.tablegroup_table", "multigres.tablegroup"} {
		assert.Contains(t, stmt, table)
	}
}

func TestCatalogSeed_Idempotent(t *testing.T) {
	for _, stmt := range catalogSeed {
		assert.Contains(t, stmt, "ON CONFLICT", "catalogSeed statements must be idempotent")
	}
}

// catalogGoldenPath is the checked-in copy of catalogSeed that
// TestCatalogSchema_Golden pins it to. The catalog tests in
// go/test/endtoend/schemadiff read it too, for the seed of the current
// catalog.
var catalogGoldenPath = filepath.Join("testdata", "catalog_schema.golden")

// catalogGolden is the parsed golden file: the catalog format it was written
// at, and the catalogSeed statements.
type catalogGolden struct {
	format int
	seed   []string
}

const (
	goldenFormatPrefix = "format "
	goldenSeedMarker   = "== seed"
)

func (g catalogGolden) String() string {
	var b strings.Builder
	b.WriteString(`# Golden copy of catalogSeed (pg_catalog_schema.go), checked by
# TestCatalogSchema_Golden. Appending entries is fine; editing or removing one
# needs a new numbered migration in schemaMigrations. Rewrite with
# CATALOG_SCHEMA_REWRITE=1.
`)
	fmt.Fprintf(&b, "%s%d\n", goldenFormatPrefix, g.format)
	for _, stmt := range g.seed {
		fmt.Fprintf(&b, "%s\n%s\n", goldenSeedMarker, stmt)
	}
	return b.String()
}

func parseCatalogGolden(t *testing.T, data string) catalogGolden {
	t.Helper()
	var g catalogGolden
	if data == "" {
		return g
	}
	var cur *[]string
	var stmt []string
	flush := func() {
		if cur != nil {
			*cur = append(*cur, strings.Join(stmt, "\n"))
		}
		stmt = nil
	}
	for line := range strings.SplitSeq(strings.TrimSuffix(data, "\n"), "\n") {
		switch {
		case cur == nil && strings.HasPrefix(line, "#"):
		case cur == nil && strings.HasPrefix(line, goldenFormatPrefix):
			format, err := strconv.Atoi(strings.TrimPrefix(line, goldenFormatPrefix))
			require.NoError(t, err, "golden format line")
			g.format = format
		case line == goldenSeedMarker:
			flush()
			cur = &g.seed
		default:
			require.NotNil(t, cur, "golden line outside an entry: %q", line)
			stmt = append(stmt, line)
		}
	}
	flush()
	return g
}

// firstChangedEntry returns the index of the first entry of golden that
// current no longer has unchanged at the same position, or -1 if golden is a
// prefix of current (current only appends).
func firstChangedEntry(golden, current []string) int {
	for i, stmt := range golden {
		if i >= len(current) || current[i] != stmt {
			return i
		}
	}
	return -1
}

// TestCatalogSchema_Golden pins catalogSeed to testdata/catalog_schema.golden.
// Deployed catalogs have run every seed statement and never run an edit of
// one, so an edit or removal must come with a new numbered migration (a
// format newer than the golden file's) that converts existing catalogs.
// Appending is always fine. Either way, rewrite the golden file with
// CATALOG_SCHEMA_REWRITE=1. The shape of the catalog is checked by the
// catalog tests in go/test/endtoend/schemadiff instead.
func TestCatalogSchema_Golden(t *testing.T) {
	current := catalogGolden{format: latestSchemaFormat(), seed: catalogSeed}

	data, err := os.ReadFile(catalogGoldenPath)
	if err != nil && !os.IsNotExist(err) {
		require.NoError(t, err)
	}
	golden := parseCatalogGolden(t, string(data))

	if current.format == golden.format {
		if i := firstChangedEntry(golden.seed, current.seed); i >= 0 {
			t.Fatalf("catalogSeed[%d] was edited or removed without a new catalog migration.\n"+
				"Existing catalogs already ran it and will never re-run an edit, so they would keep the old rows.\n"+
				"Leave the entry as it was and append the change instead, or add a numbered migration to\n"+
				"schemaMigrations that converts existing catalogs, then rewrite %s with CATALOG_SCHEMA_REWRITE=1.\n"+
				"golden entry:\n%s", i, catalogGoldenPath, golden.seed[i])
		}
	}

	want := current.String()
	if string(data) == want {
		return
	}
	if os.Getenv("CATALOG_SCHEMA_REWRITE") != "" {
		require.NoError(t, os.MkdirAll(filepath.Dir(catalogGoldenPath), 0o755))
		require.NoError(t, os.WriteFile(catalogGoldenPath, []byte(want), 0o644))
		return
	}
	t.Fatalf("%s is out of date with catalogSeed; rewrite it with CATALOG_SCHEMA_REWRITE=1", catalogGoldenPath)
}

func TestEnsureSchemaTransaction_Errors(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func(m *mock.QueryService)
		errorContains string
	}{
		{
			name: "lock fails",
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnceWithError("pg_advisory_xact_lock", errors.New("canceling statement"))
			},
			errorContains: "failed to lock the shard schema",
		},
		{
			name: "lock timeout fails",
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("pg_advisory_xact_lock", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnceWithError(exactPattern(catalogLockTimeoutSQL), errors.New("connection reset"))
			},
			errorContains: "failed to set the shard schema lock timeout",
		},
		{
			name: "format read fails",
			setupMock: func(m *mock.QueryService) {
				addCatalogLock(m)
				m.AddQueryPatternOnce(catalogStatePresentPattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{true}}))
				m.AddQueryPatternOnce("SELECT format_version FROM multigres.catalog_state", mock.MakeQueryResult([]string{"format_version"}, nil))
			},
			errorContains: "failed to read catalog format version",
		},
		{
			name: "migration statement fails",
			setupMock: func(m *mock.QueryService) {
				addCatalogLock(m)
				m.AddQueryPatternOnce(catalogStatePresentPattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{false}}))
				addSidecarStateAbsent(m)
				addSidecarStateCreated(m)
				m.AddQueryPatternOnceWithError("^DROP TABLE IF EXISTS", errors.New("permission denied"))
			},
			errorContains: "failed to apply schema format 1 migration",
		},
		{
			name: "the convergence fails",
			setupMock: func(m *mock.QueryService) {
				addExistingCatalogState(m, latestSchemaFormat())
				addSidecarStateCreated(m)
				m.AddQueryPatternOnceWithError(exactPattern(convergeCatalogStubSQL), errors.New("permission denied"))
			},
			errorContains: "failed to converge the catalog to its declaration",
		},
		{
			name: "seed statement fails",
			setupMock: func(m *mock.QueryService) {
				addExistingCatalogState(m, latestSchemaFormat())
				addSidecarStateCreated(m)
				addCatalogConverge(m)
				m.AddQueryPatternOnceWithError(exactPattern(catalogSeed[0]), errors.New("permission denied"))
			},
			errorContains: "failed to seed catalog",
		},
		{
			name: "a data migration fails",
			setupMock: func(m *mock.QueryService) {
				addExistingCatalogState(m, 1)
				addSidecarStateCreated(m)
				for _, mig := range schemaMigrations[2:] {
					for _, stmt := range mig.statements {
						m.AddQueryPatternOnce(exactPattern(stmt), mock.MakeQueryResult(nil, nil))
					}
				}
				addCatalogConverge(m)
				for _, stmt := range catalogSeed {
					m.AddQueryPatternOnce(exactPattern(stmt), mock.MakeQueryResult(nil, nil))
				}
				m.AddQueryPatternOnceWithError(exactPattern(schemaMigrations[1].postStatements[0]), errors.New("permission denied"))
			},
			errorContains: "failed to apply schema format 2 data migration",
		},
		{
			name: "the connections without a conninfo cannot be listed",
			setupMock: func(m *mock.QueryService) {
				addExistingCatalogState(m, latestSchemaFormat())
				addSidecarStateCreated(m)
				addCatalogConverge(m)
				for _, stmt := range catalogSeed {
					m.AddQueryPatternOnce(exactPattern(stmt), mock.MakeQueryResult(nil, nil))
				}
				m.AddQueryPatternOnceWithError(exactPattern(selectUnfilledConnectionsSQL), errors.New("permission denied"))
			},
			errorContains: "failed to list connections without a conninfo",
		},
		{
			name: "a conninfo cannot be stored",
			setupMock: func(m *mock.QueryService) {
				addExistingCatalogState(m, latestSchemaFormat())
				addSidecarStateCreated(m)
				addCatalogConverge(m)
				for _, stmt := range catalogSeed {
					m.AddQueryPatternOnce(exactPattern(stmt), mock.MakeQueryResult(nil, nil))
				}
				m.AddQueryPatternOnce(exactPattern(selectUnfilledConnectionsSQL), mock.MakeQueryResult(
					[]string{"connection_id", "name", "dsn"}, [][]any{{int64(1), "legacy", legacyDSN}}))
				m.AddQueryPatternOnceWithError(exactPattern(fillConnInfoSQL), errors.New("permission denied"))
			},
			errorContains: "failed to store the conninfo of a connection",
		},
		{
			name: "format write fails",
			setupMock: func(m *mock.QueryService) {
				addExistingCatalogState(m, latestSchemaFormat())
				addSidecarStateCreated(m)
				addCatalogConverge(m)
				for _, stmt := range catalogSeed {
					m.AddQueryPatternOnce(exactPattern(stmt), mock.MakeQueryResult(nil, nil))
				}
				m.AddQueryPatternOnce(exactPattern(selectUnfilledConnectionsSQL), mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce(sidecarFormatWritePattern, mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnceWithError(catalogFormatWritePattern, errors.New("permission denied"))
			},
			errorContains: "failed to record catalog format version",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pm, m := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)
			tt.setupMock(m)
			committed := false
			m.AddQueryPatternWithCallback("^COMMIT$", mock.MakeQueryResult(nil, nil), func(string) { committed = true })

			err := ensureSchemaTransactionErr(pm, context.Background(), nil)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.errorContains)
			assert.False(t, committed, "a failed ensure must not commit")
			assert.NoError(t, m.ExpectationsWereMet())
		})
	}
}

// legacyDSN is what a connection created before the conninfo column holds: a dsn, and a password.
const legacyDSN = "host=db.example.com port=5433 dbname=app user=alice password='s3 cret' sslmode=require"

// fillConnInfoRun runs ensureSchemaTransaction on a catalog that has the given connections without a
// conninfo, and returns the log it wrote and the connections it stored a conninfo for.
func fillConnInfoRun(t *testing.T, rows [][]any) (log string, stored int) {
	t.Helper()
	pm, m := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)
	var buf bytes.Buffer
	pm.logger = slog.New(slog.NewTextHandler(&buf, nil))

	addExistingCatalogState(m, latestSchemaFormat())
	addCatalogConverge(m)
	for _, stmt := range catalogSeed {
		m.AddQueryPatternOnce(exactPattern(stmt), mock.MakeQueryResult(nil, nil))
	}
	m.AddQueryPatternOnce(exactPattern(selectUnfilledConnectionsSQL),
		mock.MakeQueryResult([]string{"connection_id", "name", "dsn"}, rows))
	m.AddQueryPatternWithCallback(exactPattern(fillConnInfoSQL), mock.MakeQueryResult(nil, nil), func(string) { stored++ })
	addSidecarStateRecord(m)
	m.AddQueryPatternOnce(catalogFormatWritePattern, mock.MakeQueryResult(nil, nil))

	require.NoError(t, ensureSchemaTransactionErr(pm, context.Background(), nil))
	require.NoError(t, m.ExpectationsWereMet())
	return buf.String(), stored
}

// A connection with a dsn and no conninfo is given one when the catalog is set up; one whose dsn
// cannot be a connection (no password, a socket host) is left as it is, named in the log, and the
// log holds nothing of any dsn.
func TestEnsureSchemaTransaction_FillsTheConnInfoOfALegacyConnection(t *testing.T) {
	log, stored := fillConnInfoRun(t, [][]any{
		{int64(1), "legacy", legacyDSN},
		{int64(2), "no-password", "host=secret-host.example.com dbname=app user=alice sslmode=require"},
		{int64(3), "socket", "host=/var/run/secret-socket dbname=app user=alice password=hunter2"},
		{int64(4), "not-a-dsn", "this is not hunter3"},
	})
	assert.Equal(t, 1, stored, "only the connection that can be converted is written")
	for _, name := range []string{"no-password", "socket", "not-a-dsn"} {
		assert.Contains(t, log, "connection="+name)
	}
	assert.NotContains(t, log, "legacy", "a connection that was converted is not reported")
	for _, secret := range []string{"s3 cret", "cret", "secret-host", "db.example.com", "secret-socket", "hunter", "alice", "sslmode"} {
		assert.NotContains(t, log, secret, "the log holds nothing of a dsn")
	}
}

// Setup that finds nothing to convert writes nothing and says nothing.
func TestEnsureSchemaTransaction_FillsNothingWhenEveryConnectionHasAConnInfo(t *testing.T) {
	log, stored := fillConnInfoRun(t, nil)
	assert.Zero(t, stored)
	assert.Empty(t, log)
}

// The stored conninfo and dsn are what CreateConnection stores for the same dsn, so that a
// converted connection is indistinguishable from one created now.
func TestLegacyConnInfoIsWhatCreateConnectionStores(t *testing.T) {
	conn, err := backingconn.FromDSN(legacyDSN)
	require.NoError(t, err)
	want, err := json.Marshal(conn)
	require.NoError(t, err)

	got, rendering, err := legacyConnInfo(legacyDSN)
	require.NoError(t, err)
	assert.JSONEq(t, string(want), got)
	assert.JSONEq(t, `{"host":["db.example.com"],"port":[5433],"dbname":"app","user":"alice","password":"s3 cret","sslmode":"require"}`, got)
	assert.Equal(t, conn.DSN(), rendering)
	assert.Equal(t, `dbname='app' host='db.example.com' password='s3 cret' port='5433' sslmode='require' user='alice'`, rendering)

	_, _, err = legacyConnInfo("host=h dbname=app user=alice")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "alice")
}

// A committed ensure warns about the statements its convergence applied that
// drop or retype what the catalog had, and counts them; one that does not
// commit does neither.
func TestEnsureSchemaTransaction_ReportsBreakingChanges(t *testing.T) {
	const drop = "ALTER TABLE operation DROP COLUMN note"
	withStubChanges(t, []schemadiff.Change{
		{Object: "operation", SQL: drop, Breaking: true},
		{Object: "t", SQL: "CREATE TABLE t ()"},
	})

	for _, tt := range []struct {
		name      string
		commitErr error
		want      int64
	}{
		{name: "committed", want: 1},
		{name: "not committed", commitErr: errors.New("commit failed")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			setup := telemetry.SetupTestTelemetry(t)
			require.NoError(t, setup.Telemetry.InitTelemetry(t.Context(), "test-multipooler"))
			pm, m := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)
			var logs bytes.Buffer
			pm.logger = slog.New(slog.NewJSONHandler(&logs, nil))
			metrics, err := newManagerMetrics()
			require.NoError(t, err)
			pm.metrics = metrics

			m.AddQueryPatternWithCallback(catalogStatePresentPattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{true}}), nil)
			m.AddQueryPatternWithCallback("^SELECT format_version FROM multigres.catalog_state FOR UPDATE$",
				mock.MakeQueryResult([]string{"format_version"}, [][]any{{latestSchemaFormat()}}), nil)
			m.AddQueryPatternWithCallback(sidecarStatePresentPattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{false}}), nil)
			if tt.commitErr != nil {
				m.AddQueryPatternOnceWithError("^COMMIT$", tt.commitErr)
			}
			m.AddQueryPatternWithCallback(".*", mock.MakeQueryResult(nil, nil), nil)

			err = ensureSchemaTransactionErr(pm, t.Context(), nil)
			if tt.commitErr != nil {
				require.Error(t, err)
				assert.NotContains(t, logs.String(), drop)
				var rm metricdata.ResourceMetrics
				require.NoError(t, setup.MetricReader.Collect(t.Context(), &rm))
				for _, sm := range rm.ScopeMetrics {
					for _, mm := range sm.Metrics {
						assert.NotEqual(t, "mg.pooler.catalog.breaking_changes", mm.Name, "nothing is counted without a commit")
					}
				}
				return
			}
			require.NoError(t, err)
			assert.Contains(t, logs.String(), `"level":"WARN"`)
			assert.Contains(t, logs.String(), drop)
			assert.NotContains(t, logs.String(), "CREATE TABLE t ()", "only the breaking statements are reported")
			sum, ok := findMetric(t, setup.MetricReader, "mg.pooler.catalog.breaking_changes").Data.(metricdata.Sum[int64])
			require.True(t, ok)
			require.Len(t, sum.DataPoints, 1)
			assert.Equal(t, tt.want, sum.DataPoints[0].Value)
		})
	}
}
