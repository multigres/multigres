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
	"errors"
	"regexp"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/heartbeat"
	"github.com/multigres/multigres/go/services/multipooler/internal/shardref"
	"github.com/multigres/multigres/go/services/multipooler/internal/tableschema"
)

// shardKinds are the two kinds of shard ensureShardSchema runs on.
var shardKinds = []struct {
	name       string
	tableGroup string
	catalog    bool
}{
	{name: "other shard", tableGroup: "commerce"},
	{name: "catalog shard", tableGroup: constants.DefaultTableGroup, catalog: true},
}

// definitionHash returns the schemaDefinitionHash of a kind of shard.
func definitionHash(catalogShard bool) string {
	if catalogShard {
		return catalogShardDefinitionHash
	}
	return otherShardDefinitionHash
}

// withSchemaMigrations makes migrations the schema's migration list, and the
// definition hashes those of it, for the length of the test.
func withSchemaMigrations(t *testing.T, migrations []schemaMigration) {
	t.Helper()
	savedMigrations, savedCatalog, savedOther := schemaMigrations, catalogShardDefinitionHash, otherShardDefinitionHash
	schemaMigrations = migrations
	catalogShardDefinitionHash = computeSchemaDefinitionHash(schemaEnsureRevision, true)
	otherShardDefinitionHash = computeSchemaDefinitionHash(schemaEnsureRevision, false)
	t.Cleanup(func() {
		schemaMigrations, catalogShardDefinitionHash, otherShardDefinitionHash = savedMigrations, savedCatalog, savedOther
	})
}

// stateRow is what a state table records, for a mock: no table, a table
// without its row, or a row.
type stateRow struct {
	table  bool
	row    bool
	format int
	hash   any
}

// noState is a shard without the state table, and state a row of one.
var noState = stateRow{}

func state(format int, hash any) stateRow {
	return stateRow{table: true, row: true, format: format, hash: hash}
}

// read registers the plain read of the state row, as schemaStateCurrent
// makes it, once.
func (s stateRow) read(m *mock.QueryService, pattern, table string, record func(string)) {
	switch {
	case !s.table:
		m.AddQueryPatternOnceWithError(pattern,
			mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedTable, `relation "multigres.`+table+`" does not exist`, ""))
	case !s.row:
		m.AddQueryPatternWithCallback(pattern, mock.MakeQueryResult([]string{"format_version", "definition_hash"}, nil), record)
	default:
		m.AddQueryPatternWithCallback(pattern, sidecarStateResult(s.format, s.hash), record)
	}
}

// locked registers the reads of the state row inside the transaction, as
// readStateFormat makes them.
func (s stateRow) locked(m *mock.QueryService, table string, record func(string)) {
	m.AddQueryPatternWithCallback(`to_regclass\('multigres\.`+table+`'\)`,
		mock.MakeQueryResult([]string{"exists"}, [][]any{{s.table}}), record)
	var rows [][]any
	if s.row {
		rows = [][]any{{s.format}}
	}
	m.AddQueryPatternWithCallback("^SELECT format_version FROM multigres."+table+" FOR UPDATE$",
		mock.MakeQueryResult([]string{"format_version"}, rows), record)
}

// schemaEnsure is one run of ensureShardSchema against a mock.
type schemaEnsure struct {
	// sidecar and catalog are the two state rows; catalog is read only on
	// the catalog shard.
	sidecar, catalog stateRow
	// lockedSidecar, when set, is the sidecar row the transaction finds,
	// where it differs from the one the plain read found.
	lockedSidecar *stateRow
	// fail, when not empty, is a pattern whose query fails.
	fail string

	// queries are the queries the ensure ran, in order, and args the
	// arguments of each statement that took some, by statement.
	queries []string
	args    map[string][]any
}

// run registers every query ensureShardSchema can run on a shard whose
// sidecar tables and catalog are in place, logs each one that runs, and runs
// the ensure. A query nothing else answers succeeds with no rows.
func (e *schemaEnsure) run(t *testing.T, tableGroup string) error {
	t.Helper()
	pm, m := newTestManagerWithMock(t, tableGroup, constants.DefaultShard)
	e.args = map[string][]any{}
	record := func(q string) { e.queries = append(e.queries, q) }
	if e.fail != "" {
		m.AddQueryPatternOnceWithError(e.fail, errors.New("connection reset"))
	}
	e.sidecar.read(m, sidecarStateReadPattern, "sidecar_state", record)
	e.catalog.read(m, catalogDefinitionReadPattern, "catalog_state", record)
	lockedSidecar := e.sidecar
	if e.lockedSidecar != nil {
		lockedSidecar = *e.lockedSidecar
	}
	lockedSidecar.locked(m, "sidecar_state", record)
	e.catalog.locked(m, "catalog_state", record)
	for _, stmt := range []string{recordSidecarFormatSQL, recordCatalogFormatSQL, recordSidecarDefinitionSQL, recordCatalogDefinitionSQL} {
		m.AddQueryPatternWithArgsCallback(exactPattern(stmt), mock.MakeQueryResult(nil, nil), func(q string, args []any) {
			record(q)
			e.args[q] = args
		})
	}
	addSidecarReadsInPlace(m, record)
	m.AddQueryPatternWithCallback(connectionsProbePattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{true}}), record)
	m.AddQueryPatternWithCallback("SET routing_version",
		mock.MakeQueryResult([]string{"routing_version", "plan_epoch"}, [][]any{{int64(5), int64(1)}}), record)
	m.AddQueryPatternWithCallback(".*", mock.MakeQueryResult(nil, nil), record)
	return pm.ensureShardSchema(t.Context(), nil)
}

// index returns where stmt first ran, or -1.
func (e *schemaEnsure) index(stmt string) int { return slices.Index(e.queries, stmt) }

// sidecarHelperReads are the reads of the sidecar helpers on a shard whose
// sidecar tables are in place, in the order a full ensure makes them.
var sidecarHelperReads = []string{
	shardref.CheckLegacyTypeSQL,
	shardref.CheckTypeSQL,
	backendVpidInPlaceSQL,
	tableschema.ColumnNamesSQL,
}

// stateReads are the plain reads schemaStateCurrent makes on a kind of shard.
func stateReads(catalogShard bool) []string {
	if catalogShard {
		return []string{sidecarStateSQL, catalogDefinitionSQL}
	}
	return []string{sidecarStateSQL}
}

// hashRecords are the hash records that end a full ensure on a kind of shard.
func hashRecords(catalogShard bool) []string {
	if catalogShard {
		return []string{recordSidecarDefinitionSQL, recordCatalogDefinitionSQL}
	}
	return []string{recordSidecarDefinitionSQL}
}

// TestEnsureShardSchema_FastPath checks, on both kinds of shard, which
// recorded states skip the full ensure and which run it, and what a full
// ensure runs around its transaction.
func TestEnsureShardSchema_FastPath(t *testing.T) {
	for _, kind := range shardKinds {
		t.Run(kind.name, func(t *testing.T) {
			latest, hash := latestSchemaFormat(), definitionHash(kind.catalog)
			current := state(latest, hash)
			skipped := append(stateReads(kind.catalog), heartbeat.GrantProbeReadSQL)

			t.Run("matching format and hash only reads", func(t *testing.T) {
				e := &schemaEnsure{sidecar: current, catalog: current}
				require.NoError(t, e.run(t, kind.tableGroup))
				assert.Equal(t, skipped, e.queries)
			})

			t.Run("newer format is left untouched", func(t *testing.T) {
				e := &schemaEnsure{sidecar: state(latest+1, "a newer binary's hash"), catalog: current}
				require.NoError(t, e.run(t, kind.tableGroup))
				assert.Equal(t, []string{sidecarStateSQL, heartbeat.GrantProbeReadSQL}, e.queries)
			})

			for _, tt := range []struct {
				name    string
				sidecar stateRow
			}{
				{name: "different hash", sidecar: state(latest, "another binary's hash")},
				{name: "no hash", sidecar: state(latest, nil)},
				{name: "older format", sidecar: state(latest-1, hash)},
				{name: "no row", sidecar: stateRow{table: true}},
				{name: "no sidecar_state", sidecar: noState},
			} {
				t.Run(tt.name+" runs the full ensure", func(t *testing.T) {
					e := &schemaEnsure{sidecar: tt.sidecar, catalog: current}
					require.NoError(t, e.run(t, kind.tableGroup))

					// The sidecar helpers come first, then the transaction.
					begin := e.index("BEGIN")
					require.Positive(t, begin)
					first := e.index(sidecarHelperReads[0])
					require.GreaterOrEqual(t, first, 0)
					assert.Equal(t, sidecarHelperReads, e.queries[first:begin])

					// The transaction records the format, and creates the
					// table where there is none.
					commit := e.index("COMMIT")
					format := e.index(recordSidecarFormatSQL)
					assert.Greater(t, format, begin)
					assert.Less(t, format, commit)
					assert.Equal(t, []any{latest}, e.args[recordSidecarFormatSQL])
					assert.Equal(t, !tt.sidecar.table, e.index(createSidecarStateSQL) > begin, "sidecar_state is created only where it is missing")
					assert.Equal(t, !tt.sidecar.row, e.index(seedSidecarStateSQL) > begin, "its row is inserted only where it is missing")
					assert.Equal(t, kind.catalog, e.index(convergeCatalogStubSQL) > begin, "only the catalog shard converges the catalog")
					assert.Equal(t, kind.catalog, e.index(recordCatalogFormatSQL) > begin)

					// The hash is recorded last, and then the probe grant runs.
					tail := append(hashRecords(kind.catalog), heartbeat.GrantProbeReadSQL)
					assert.Equal(t, tail, e.queries[len(e.queries)-len(tail):])
					for _, record := range hashRecords(kind.catalog) {
						assert.Equal(t, []any{hash, latest}, e.args[record])
					}
				})
			}

			t.Run("a failed sidecar helper records nothing", func(t *testing.T) {
				e := &schemaEnsure{sidecar: noState, catalog: current, fail: backendVpidCheckPattern}
				require.ErrorContains(t, e.run(t, kind.tableGroup), "connection reset")
				assert.Empty(t, e.args, "no format and no hash is recorded")
				assert.Equal(t, -1, e.index("SELECT pg_advisory_xact_lock($1)"), "the transaction does not begin")
				assert.Equal(t, -1, e.index(heartbeat.GrantProbeReadSQL))
			})

			t.Run("a failed transaction records no hash", func(t *testing.T) {
				e := &schemaEnsure{sidecar: noState, catalog: current, fail: exactPattern(recordSidecarFormatSQL)}
				require.ErrorContains(t, e.run(t, kind.tableGroup), "failed to record the schema format version")
				assert.Equal(t, -1, e.index("COMMIT"))
				for _, record := range hashRecords(kind.catalog) {
					assert.NotContains(t, e.args, record)
				}
			})

			t.Run("a newer format found under the lock is left untouched", func(t *testing.T) {
				newer := state(latest+1, "a newer binary's hash")
				e := &schemaEnsure{sidecar: state(latest, "another binary's hash"), catalog: current, lockedSidecar: &newer}
				require.NoError(t, e.run(t, kind.tableGroup))
				assert.Empty(t, e.args, "no format and no hash is recorded")
				assert.Equal(t, -1, e.index("COMMIT"))
				assert.Equal(t, heartbeat.GrantProbeReadSQL, e.queries[len(e.queries)-1])
			})
		})
	}
}

// TestEnsureShardSchema_CatalogShardNeedsBothRows checks the rules of the
// catalog shard's second row, catalog_state, which binaries that know no
// sidecar_state read and write.
func TestEnsureShardSchema_CatalogShardNeedsBothRows(t *testing.T) {
	latest, hash := latestSchemaFormat(), catalogShardDefinitionHash
	current := state(latest, hash)
	skipped := []string{sidecarStateSQL, catalogDefinitionSQL, heartbeat.GrantProbeReadSQL}

	for _, tt := range []struct {
		name             string
		sidecar, catalog stateRow
		// from is the format the full ensure starts from.
		from int
	}{
		{name: "an older binary recorded its hash in catalog_state", sidecar: current, catalog: state(latest, "an older binary's hash"), from: latest},
		{name: "catalog_state has no hash", sidecar: current, catalog: state(latest, nil), from: latest},
		{name: "catalog_state is at an older format", sidecar: current, catalog: state(latest-1, hash), from: latest - 1},
		{name: "catalog_state is missing", sidecar: current, catalog: noState, from: 0},
		{name: "a shard of a binary without sidecar_state", sidecar: noState, catalog: state(latest-1, "that binary's hash"), from: latest - 1},
	} {
		t.Run(tt.name+" runs the full ensure", func(t *testing.T) {
			e := &schemaEnsure{sidecar: tt.sidecar, catalog: tt.catalog}
			require.NoError(t, e.run(t, constants.DefaultTableGroup))
			assert.Equal(t, []any{hash, latest}, e.args[recordSidecarDefinitionSQL])
			assert.Equal(t, []any{hash, latest}, e.args[recordCatalogDefinitionSQL])
			assert.Equal(t, []any{latest}, e.args[recordCatalogFormatSQL])
			// The migrations after the starting format run, and no other.
			for _, m := range schemaMigrations {
				for _, stmt := range slices.Concat(m.statements, m.postStatements) {
					assert.Equal(t, m.version > tt.from, e.index(stmt) >= 0, "format %d: %s", m.version, stmt)
				}
			}
		})
	}

	t.Run("a newer format in catalog_state alone is left untouched", func(t *testing.T) {
		e := &schemaEnsure{sidecar: current, catalog: state(latest+1, "a newer binary's hash")}
		require.NoError(t, e.run(t, constants.DefaultTableGroup))
		assert.Equal(t, skipped, e.queries)
	})

	t.Run("another shard reads no catalog_state", func(t *testing.T) {
		e := &schemaEnsure{sidecar: state(latest, otherShardDefinitionHash), catalog: state(latest+1, "ignored")}
		require.NoError(t, e.run(t, "commerce"))
		assert.Equal(t, []string{sidecarStateSQL, heartbeat.GrantProbeReadSQL}, e.queries)
	})
}

// TestEnsureShardSchema_Migrations checks, on both kinds of shard, which
// migrations a full ensure applies and where: the statements of the missing
// formats that apply to the shard, in order, before the catalog shard's
// convergence, their postStatements after its seed, and the latest format
// recorded whichever of them applied.
func TestEnsureShardSchema_Migrations(t *testing.T) {
	withSchemaMigrations(t, []schemaMigration{
		{version: 1, scope: everyShard, statements: []string{"SELECT 'every pre 1'"}, postStatements: []string{"SELECT 'every post 1'"}},
		{version: 2, scope: catalogShardOnly, statements: []string{"SELECT 'catalog pre 2'"}, postStatements: []string{"SELECT 'catalog post 2'"}, change: catalogRoutingChange},
		{version: 3, scope: everyShard, statements: []string{"SELECT 'every pre 3'"}},
		{version: 4, scope: catalogShardOnly, postStatements: []string{"SELECT 'catalog post 4'"}},
	})
	migrationStatement := regexp.MustCompile(`^SELECT '(every|catalog) (pre|post) \d'$`)
	applied := func(e *schemaEnsure) []string {
		var out []string
		for _, q := range e.queries {
			if migrationStatement.MatchString(q) {
				out = append(out, q)
			}
		}
		return out
	}

	for _, kind := range shardKinds {
		t.Run(kind.name, func(t *testing.T) {
			hash := definitionHash(kind.catalog)
			for _, tt := range []struct {
				name string
				from int
				// every and catalog are what applies on every shard and
				// what applies on the catalog shard besides, in the order
				// the catalog shard runs all of it.
				want []string
			}{
				{name: "from format 0", from: 0, want: []string{
					"SELECT 'every pre 1'", "SELECT 'catalog pre 2'", "SELECT 'every pre 3'",
					"SELECT 'every post 1'", "SELECT 'catalog post 2'", "SELECT 'catalog post 4'",
				}},
				{name: "from format 2", from: 2, want: []string{"SELECT 'every pre 3'", "SELECT 'catalog post 4'"}},
				{name: "from format 4", from: 4},
			} {
				t.Run(tt.name, func(t *testing.T) {
					recorded := state(tt.from, "an older binary's hash")
					e := &schemaEnsure{sidecar: recorded, catalog: recorded}
					require.NoError(t, e.run(t, kind.tableGroup))

					var want []string
					for _, stmt := range tt.want {
						if kind.catalog || stmt[len("SELECT '"):len("SELECT 'every")] == "every" {
							want = append(want, stmt)
						}
					}
					assert.Equal(t, want, applied(e))
					assert.Equal(t, []any{4}, e.args[recordSidecarFormatSQL], "the format passes the migrations that do not apply")
					assert.Equal(t, []any{hash, 4}, e.args[recordSidecarDefinitionSQL])

					if !kind.catalog {
						assert.Equal(t, -1, e.index(convergeCatalogStubSQL))
						return
					}
					// Statements come before the convergence, and
					// postStatements after the seed.
					converge, seed := e.index(convergeCatalogStubSQL), e.index(catalogSeed[len(catalogSeed)-1])
					for _, stmt := range want {
						if stmt[len(stmt)-len("pre 1'"):len(stmt)-len(" 1'")] == "pre" {
							assert.Less(t, e.index(stmt), converge, stmt)
						} else {
							assert.Greater(t, e.index(stmt), seed, stmt)
						}
					}
					// The routing change of format 2 advances the versions
					// only when that migration applied.
					assert.Equal(t, tt.from < 2, slices.ContainsFunc(e.queries, func(q string) bool {
						return regexp.MustCompile("SET routing_version").MatchString(q)
					}))
				})
			}
		})
	}
}

// TestSchemaMigrations_OnlyCatalogMigrationsDeclareAChange checks the rules
// of the list: contiguous versions from 1, and a routing snapshot change
// declared only by a migration of the catalog shard, the one shard with the
// rows a snapshot holds.
func TestSchemaMigrations_OnlyCatalogMigrationsDeclareAChange(t *testing.T) {
	for i, m := range schemaMigrations {
		assert.Equal(t, i+1, m.version, "entry %d", i)
		if m.scope != catalogShardOnly {
			assert.Equal(t, catalogNoSnapshotChange, m.change, "format %d applies to every shard and declares a change", m.version)
		}
	}
	assert.True(t, schemaMigration{scope: everyShard}.appliesTo(false))
	assert.True(t, schemaMigration{scope: everyShard}.appliesTo(true))
	assert.True(t, schemaMigration{scope: catalogShardOnly}.appliesTo(true))
	assert.False(t, schemaMigration{scope: catalogShardOnly}.appliesTo(false))
}

// TestSchemaDefinitionHash_CoversTheEnsure checks that each hash changes with
// everything a full ensure applies on its kind of shard, so a binary that
// applies something new never mistakes a schema for current, and is stable
// otherwise.
func TestSchemaDefinitionHash_CoversTheEnsure(t *testing.T) {
	hashes := func() [2]string {
		return [2]string{computeSchemaDefinitionHash(schemaEnsureRevision, false), computeSchemaDefinitionHash(schemaEnsureRevision, true)}
	}
	base := hashes()
	assert.Equal(t, [2]string{otherShardDefinitionHash, catalogShardDefinitionHash}, base, "stable")
	assert.NotEqual(t, base[0], base[1], "the two kinds of shard differ")
	for _, h := range base {
		assert.Regexp(t, regexp.MustCompile(`^[0-9a-f]{64}$`), h)
	}

	// requireChanged requires the hash of each kind of shard listed to differ
	// from base, and the other to equal it.
	requireChanged := func(what string, got [2]string, other, catalog bool) {
		t.Helper()
		assert.Equal(t, other, got[0] != base[0], "%s: other shards", what)
		assert.Equal(t, catalog, got[1] != base[1], "%s: the catalog shard", what)
	}

	requireChanged("the revision", [2]string{
		computeSchemaDefinitionHash(schemaEnsureRevision+1, false), computeSchemaDefinitionHash(schemaEnsureRevision+1, true),
	}, true, true)

	savedSidecar := sidecarDeclaration
	sidecarDeclaration += "\nCREATE TABLE multigres.t (id bigint);\n"
	got := hashes()
	sidecarDeclaration = savedSidecar
	requireChanged("the sidecar declaration", got, true, true)

	savedCatalog := catalogDeclaration
	catalogDeclaration += "\nCREATE TABLE multigres.t (id bigint);\n"
	got = hashes()
	catalogDeclaration = savedCatalog
	requireChanged("the catalog declaration", got, false, true)

	savedSeed := catalogSeed
	catalogSeed = append(slices.Clone(savedSeed), "SELECT 1")
	got = hashes()
	catalogSeed = savedSeed
	requireChanged("the seed", got, false, true)

	withMigrations := func(change func(ms []schemaMigration) []schemaMigration) [2]string {
		saved := schemaMigrations
		schemaMigrations = change(slices.Clone(saved))
		defer func() { schemaMigrations = saved }()
		return hashes()
	}
	last := len(schemaMigrations) - 1
	requireChanged("a migration's statements", withMigrations(func(ms []schemaMigration) []schemaMigration {
		ms[last].statements = append(slices.Clone(ms[last].statements), "SELECT 1")
		return ms
	}), true, true)
	requireChanged("a migration's postStatements", withMigrations(func(ms []schemaMigration) []schemaMigration {
		ms[last].postStatements = append(slices.Clone(ms[last].postStatements), "SELECT 1")
		return ms
	}), true, true)
	requireChanged("a migration's scope", withMigrations(func(ms []schemaMigration) []schemaMigration {
		ms[last].scope = everyShard
		return ms
	}), true, true)
	requireChanged("a new format", withMigrations(func(ms []schemaMigration) []schemaMigration {
		return append(ms, schemaMigration{version: len(ms) + 1})
	}), true, true)
	assert.Equal(t, base, hashes(), "stable")
}

// ensureAssignsTransactionID runs ensureShardSchema inside a transaction of
// its own connection, which it rolls back, and reports whether the ensure
// assigned a transaction id, as any write does.
func ensureAssignsTransactionID(t *testing.T, pm *MultipoolerManager, connect func() *client.Conn) bool {
	t.Helper()
	ctx := t.Context()
	conn := connect()
	_, err := conn.Query(ctx, "BEGIN")
	require.NoError(t, err)
	saved := pm.qsc
	pm.qsc = &sessionController{qs: &sessionQueryService{conn: conn, observed: true}}
	defer func() { pm.qsc = saved }()
	require.NoError(t, pm.ensureShardSchema(ctx, nil))
	res, err := conn.Query(ctx, "SELECT pg_current_xact_id_if_assigned() IS NOT NULL")
	require.NoError(t, err)
	_, err = conn.Query(ctx, "ROLLBACK")
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.Len(t, res[0].Rows, 1)
	return string(res[0].Rows[0].Values[0]) == "t"
}

// readStateRow returns the format and hash a state table records.
func readStateRow(t *testing.T, qs *sessionQueryService, table string) (format, hash string) {
	t.Helper()
	res, err := qs.Query(t.Context(), "SELECT format_version::text, coalesce(definition_hash, '<none>') FROM multigres."+table)
	require.NoError(t, err)
	require.Len(t, res.Rows, 1, "%s holds one row", table)
	return string(res.Rows[0].Values[0]), string(res.Rows[0].Values[1])
}

// requireStateRecorded requires every state row of a kind of shard to record
// this binary's format and hash.
func requireStateRecorded(t *testing.T, qs *sessionQueryService, catalogShard bool) {
	t.Helper()
	tables := []string{"sidecar_state"}
	if catalogShard {
		tables = append(tables, "catalog_state")
	}
	for _, table := range tables {
		format, hash := readStateRow(t, qs, table)
		assert.Equal(t, strconv.Itoa(latestSchemaFormat()), format, table)
		assert.Equal(t, definitionHash(catalogShard), hash, table)
	}
}

// TestEnsureShardSchema_AgainstPostgres checks, against a real postgres and
// on both kinds of shard, what bootstrap and a full ensure leave recorded,
// and that an ensure of a current shard assigns no transaction id.
func TestEnsureShardSchema_AgainstPostgres(t *testing.T) {
	connect := startTestPostgres(t)
	qs := &sessionQueryService{conn: connect()}
	ctx := t.Context()
	exec := func(t *testing.T, stmt string) {
		t.Helper()
		require.NoError(t, qs.QueryMultiStatement(ctx, stmt))
	}

	for _, kind := range shardKinds {
		t.Run(kind.name, func(t *testing.T) {
			// bootstrap creates the shard's schema as createSidecarSchema
			// does, on a database without it.
			bootstrap := func(t *testing.T) *MultipoolerManager {
				t.Helper()
				dropSidecar(t, qs)
				pm := sidecarTestManager(t, qs, kind.tableGroup)
				require.NoError(t, pm.createSidecarSchema(ctx, testBootstrapPolicy()))
				return pm
			}
			// requireOneFullEnsure requires the next ensure to leave the
			// state recorded, and the ones after it not to write. With
			// observe, it first requires that next ensure to write; a shard
			// without sidecar_state cannot be observed, since the failed
			// read of the missing table aborts the observing transaction.
			requireOneFullEnsure := func(t *testing.T, pm *MultipoolerManager, observe bool) {
				t.Helper()
				if observe {
					assert.True(t, ensureAssignsTransactionID(t, pm, connect), "the shard needs a full ensure")
				}
				require.NoError(t, pm.ensureShardSchema(ctx, nil))
				requireStateRecorded(t, qs, kind.catalog)
				for range 2 {
					assert.False(t, ensureAssignsTransactionID(t, pm, connect), "a current shard's ensure must not assign a transaction id")
				}
			}

			t.Run("bootstrap records the state", func(t *testing.T) {
				pm := bootstrap(t)
				requireStateRecorded(t, qs, kind.catalog)
				for range 2 {
					assert.False(t, ensureAssignsTransactionID(t, pm, connect), "the ensure after bootstrap must not assign a transaction id")
				}
			})

			// A shard the binary before sidecar_state set up: no
			// sidecar_state, and on the catalog shard catalog_state at the
			// latest format with that binary's hash.
			t.Run("a shard of a binary without sidecar_state", func(t *testing.T) {
				pm := bootstrap(t)
				exec(t, "DROP TABLE multigres.sidecar_state")
				if kind.catalog {
					exec(t, "UPDATE multigres.catalog_state SET definition_hash = 'the hash of a binary without sidecar_state'")
				}
				requireOneFullEnsure(t, pm, false)
			})

			t.Run("another binary's hash", func(t *testing.T) {
				pm := bootstrap(t)
				exec(t, "UPDATE multigres.sidecar_state SET definition_hash = 'another binary'")
				requireOneFullEnsure(t, pm, true)
			})

			t.Run("a newer format is left as it is", func(t *testing.T) {
				pm := bootstrap(t)
				exec(t, "UPDATE multigres.sidecar_state SET format_version = 99, definition_hash = 'a newer binary'")
				assert.False(t, ensureAssignsTransactionID(t, pm, connect))
				// The records themselves leave it too.
				for _, record := range []string{recordSidecarFormatSQL} {
					_, err := qs.QueryArgs(ctx, record, latestSchemaFormat())
					require.NoError(t, err)
				}
				_, err := qs.QueryArgs(ctx, recordSidecarDefinitionSQL, definitionHash(kind.catalog), latestSchemaFormat())
				require.NoError(t, err)
				format, hash := readStateRow(t, qs, "sidecar_state")
				assert.Equal(t, "99", format)
				assert.Equal(t, "a newer binary", hash)
			})

			if !kind.catalog {
				return
			}

			// A binary without sidecar_state that became the primary
			// converged the catalog and recorded its hash in catalog_state
			// alone.
			t.Run("catalog_state records another binary's hash", func(t *testing.T) {
				pm := bootstrap(t)
				exec(t, "UPDATE multigres.catalog_state SET definition_hash = 'a binary without sidecar_state'")
				requireOneFullEnsure(t, pm, true)
			})

			t.Run("a newer format in catalog_state is left as it is", func(t *testing.T) {
				pm := bootstrap(t)
				exec(t, "UPDATE multigres.catalog_state SET format_version = 99, definition_hash = 'a newer binary'")
				assert.False(t, ensureAssignsTransactionID(t, pm, connect))
				// Under the lock too, where a full ensure finds it.
				exec(t, "UPDATE multigres.sidecar_state SET definition_hash = NULL")
				leftAlone, err := pm.ensureSchemaTransaction(ctx, nil)
				require.NoError(t, err)
				assert.True(t, leftAlone)
				format, _ := readStateRow(t, qs, "catalog_state")
				assert.Equal(t, "99", format)
				_, hash := readStateRow(t, qs, "sidecar_state")
				assert.Equal(t, "<none>", hash, "no hash is recorded over a newer format")
			})
		})
	}
}
