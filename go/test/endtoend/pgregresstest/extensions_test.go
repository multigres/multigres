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

package pgregresstest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
)

// TestExternalSpecs_Coherent guards the catalog/spec invariants so a config
// edit can't silently break the external suite: every runnable external
// extension has a build spec, real build specs pin exactly one of Tag/Commit,
// aliases point at their covering build spec, and every DependsOn entry resolves
// to a spec.
func TestExternalSpecs_Coherent(t *testing.T) {
	require.Empty(t, CheckExternalSpecs(),
		"every runnable external extension needs an externalSpecs entry")

	for name, spec := range externalSpecs {
		assert.Equal(t, name, spec.Name, "spec key and Name must match")
		for _, dep := range spec.DependsOn {
			_, ok := externalSpecs[dep]
			assert.True(t, ok, "%s: DependsOn %q has no externalSpecs entry", name, dep)
		}

		if spec.TestRunner == "postgis-alias" {
			assert.Empty(t, spec.Repo, "%s: alias should not clone a repo", name)
			assert.Empty(t, spec.Tag, "%s: alias should not pin a tag", name)
			assert.Empty(t, spec.Commit, "%s: alias should not pin a commit", name)
			assert.Contains(t, spec.DependsOn, "postgis", "%s: alias must depend on postgis", name)
			continue
		}

		assert.NotEmpty(t, spec.Repo, "%s: Repo required", name)
		assert.True(t, (spec.Tag == "") != (spec.Commit == ""),
			"%s: exactly one of Tag and Commit must be set (tag=%q commit=%q)",
			name, spec.Tag, spec.Commit)
	}
}

// TestExternalSpec_ByMajor checks that specs follow the PostgreSQL major under
// test, and that majors without an entry keep the default values.
func TestExternalSpec_ByMajor(t *testing.T) {
	for _, tc := range []struct{ version, pgauditTag, plpgsqlCheckTest string }{
		{"", "17.1", "plpgsql_check_active-17"},
		{"17.12", "17.1", "plpgsql_check_active-17"},
		{"18.7", "18.1", "plpgsql_check_active-18"},
	} {
		t.Run("version="+tc.version, func(t *testing.T) {
			t.Setenv(constants.TestPostgresVersionEnvVar, tc.version)

			spec, ok := externalSpec("pgaudit")
			require.True(t, ok)
			assert.Equal(t, tc.pgauditTag, spec.Tag)

			spec, ok = externalSpec("plpgsql_check")
			require.True(t, ok)
			assert.Contains(t, spec.RegressTests, tc.plpgsqlCheckTest)
			assert.Equal(t, "v2.9.1", spec.Tag, "fields the major doesn't override keep their value")
		})
	}
}

// TestMajorTestdataDir checks that a major without its own testdata uses the
// closest older major's.
func TestMajorTestdataDir(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "pg17"), 0o755))
	assert.Equal(t, "pg17", majorTestdataDir(root, "17"))
	assert.Equal(t, "pg17", majorTestdataDir(root, "19"))

	require.NoError(t, os.Mkdir(filepath.Join(root, "pg18"), 0o755))
	assert.Equal(t, "pg17", majorTestdataDir(root, "17"))
	assert.Equal(t, "pg18", majorTestdataDir(root, "18"))
	assert.Equal(t, "pg18", majorTestdataDir(root, "19"))
}

// TestCheckPatchModeAllowed checks that patches are never regenerated into
// another major's directory.
func TestCheckPatchModeAllowed(t *testing.T) {
	assert.NoError(t, checkPatchModeAllowed(PatchModeVerify, "18", "pg17"))
	assert.NoError(t, checkPatchModeAllowed(PatchModeGenerate, "17", "pg17"))
	assert.NoError(t, checkPatchModeAllowed(PatchModeGenerate, "18", "pg18"))
	assert.ErrorContains(t, checkPatchModeAllowed(PatchModeGenerate, "18", "pg17"), "testdata/pg17")
}

// TestExternalBuildList_OrdersHypopgBeforeIndexAdvisor mirrors the pgtap/
// pg_partman ordering test for the hypopg → index_advisor dependency.
func TestExternalBuildList_OrdersHypopgBeforeIndexAdvisor(t *testing.T) {
	t.Setenv("PGEXTERNAL_TESTS", "index_advisor")

	specs := ExternalBuildList()
	names := make([]string, len(specs))
	for i, s := range specs {
		names[i] = s.Name
	}
	require.Equal(t, []string{"hypopg", "index_advisor"}, names,
		"hypopg must be installed before index_advisor")
}

// TestExternalBuildOnlySmokeSelection verifies build-only extensions are still
// selected, built, preloaded, and smoke-loaded, while staying out of the covered
// upstream-suite list.
func TestExternalBuildOnlySmokeSelection(t *testing.T) {
	t.Setenv("PGEXTERNAL_TESTS", "pgaudit")

	modules := ExternalModules()
	require.Len(t, modules, 1)
	assert.Equal(t, "pgaudit", modules[0].Name)
	assert.Equal(t, HarnessSmoke, modules[0].Harness)
	assert.Equal(t, []ExtensionInstall{{Name: "pgaudit"}}, modules[0].PreCreateExtensions)

	build := ExternalBuildList()
	require.Len(t, build, 1)
	assert.Equal(t, "pgaudit", build[0].Name)

	var coveredNames []string
	for _, spec := range CoveredExternalExtensions() {
		coveredNames = append(coveredNames, spec.Name)
	}
	assert.NotContains(t, coveredNames, "pgaudit")
}

// TestWrappersBuildOnlySmokeSelection verifies wrappers is selected for the
// build/load smoke path with its extra pgrx feature and not counted as covered.
func TestWrappersBuildOnlySmokeSelection(t *testing.T) {
	t.Setenv("PGEXTERNAL_TESTS", "wrappers")

	modules := ExternalModules()
	require.Len(t, modules, 1)
	assert.Equal(t, "wrappers", modules[0].Name)
	assert.Equal(t, HarnessSmoke, modules[0].Harness)
	assert.Equal(t, "pgrx", modules[0].BuildSystem)
	assert.Equal(t, "wrappers", modules[0].BuildSubdir)
	assert.Equal(t, []string{"helloworld_fdw"}, modules[0].PgrxFeatures)
	assert.Equal(t, []ExtensionInstall{{Name: "wrappers"}}, modules[0].PreCreateExtensions)

	build := ExternalBuildList()
	require.Len(t, build, 1)
	assert.Equal(t, "wrappers", build[0].Name)

	var coveredNames []string
	for _, spec := range CoveredExternalExtensions() {
		coveredNames = append(coveredNames, spec.Name)
	}
	assert.NotContains(t, coveredNames, "wrappers")
}

// TestExternalPartialSelection verifies partial extensions are runnable and
// buildable, while staying out of the fully-covered upstream-suite list.
func TestExternalPartialSelection(t *testing.T) {
	t.Setenv("PGEXTERNAL_TESTS", "hypopg")

	modules := ExternalModules()
	require.Len(t, modules, 1)
	assert.Equal(t, "hypopg", modules[0].Name)

	build := ExternalBuildList()
	require.Len(t, build, 1)
	assert.Equal(t, "hypopg", build[0].Name)

	var coveredNames []string
	for _, spec := range CoveredExternalExtensions() {
		coveredNames = append(coveredNames, spec.Name)
	}
	assert.NotContains(t, coveredNames, "hypopg")
}

// TestExternalContribDeps_ResolvesThroughBuildDependencies verifies the
// contrib-module resolution walks the full build list (selected extensions plus
// their DependsOn chain), so a narrowed run still installs a dependency's
// ContribDeps: PGEXTERNAL_TESTS=pgsodium pulls in pgtap (DependsOn), whose
// extension.sql needs citext/isn/ltree.
func TestExternalContribDeps_ResolvesThroughBuildDependencies(t *testing.T) {
	t.Setenv("PGEXTERNAL_TESTS", "pgsodium")
	assert.Equal(t, []string{"citext", "isn", "ltree"}, ExternalContribDeps(),
		"pgtap is built as pgsodium's dependency, so its contrib deps must be installed")

	t.Setenv("PGEXTERNAL_TESTS", "vector")
	assert.Empty(t, ExternalContribDeps(),
		"pgvector is self-contained: no contrib deps directly or via DependsOn")
}

// TestExternalPreloadLibraries_MergesSelection verifies the preload union
// honors PGEXTERNAL_TESTS and merges across extensions, since the generated
// shared_preload_libraries snippet is built from it.
func TestExternalPreloadLibraries_MergesSelection(t *testing.T) {
	t.Setenv("PGEXTERNAL_TESTS", "pg_cron plpgsql_check")
	assert.Equal(t, []string{"pg_cron", "plpgsql_check"}, ExternalPreloadLibraries())

	t.Setenv("PGEXTERNAL_TESTS", "pgaudit")
	assert.Equal(t, []string{"pgaudit"}, ExternalPreloadLibraries())

	t.Setenv("PGEXTERNAL_TESTS", "pg_net supabase_vault")
	assert.Equal(t, []string{"pg_net", "supabase_vault"}, ExternalPreloadLibraries())

	t.Setenv("PGEXTERNAL_TESTS", "vector")
	assert.Empty(t, ExternalPreloadLibraries(),
		"a selection with no preload needs must generate no snippet")
}

func TestExternalVaultGetKeyConfigSelection(t *testing.T) {
	t.Setenv("PGEXTERNAL_TESTS", "supabase_vault")

	path := generatedVaultGetKeyConfPath()
	require.NotEmpty(t, path)

	conf, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Contains(t, string(conf), "vault.getkey_script = '")

	script := filepath.Join(filepath.Dir(path), "vault_getkey.sh")
	info, err := os.Stat(script)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o700), info.Mode().Perm())

	body, err := os.ReadFile(script)
	require.NoError(t, err)
	assert.Contains(t, string(body), "000102030405060708090a0b0c0d0e0f000102030405060708090a0b0c0d0e0f")
}

func TestExtensionCoverageMarkdown_BuildOnlySmokeResult(t *testing.T) {
	report := ExtensionCoverageMarkdown(&TestResults{
		Tests: []IndividualTestResult{{
			Name:   "pgaudit/load",
			Status: "pass",
		}},
	})

	assert.Contains(t, report, "partial extensions have known compatibility gaps documented by patches")
	assert.Contains(t, report, "Build-only external extensions are built")
	assert.Contains(t, report, "| hypopg | external | ⚠️ partial | — | — (not run) |")
	assert.Contains(t, report, "| pgaudit | external | 🔧 build-only | load | ✅ pass |")
}

// TestListRegressTests covers the three selection modes of the pg_regress
// external path: the derived sql/*.sql wildcard, ExcludeGlobs filtering
// (pgtap's prepared-statement fixture files), and the explicit RegressTests
// override (plpgsql_check's per-major-version REGRESS list).
func TestListRegressTests(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "sql"), 0o755))
	for _, f := range []string{"alpha.sql", "beta.sql", "gamma.sql"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "sql", f), []byte("-- t"), 0o644))
	}

	t.Run("derived wildcard, sorted", func(t *testing.T) {
		got := listRegressTests(ExternalExtension{}, dir)
		assert.Equal(t, []string{"alpha", "beta", "gamma"}, got)
	})

	t.Run("exclude globs filter the wildcard", func(t *testing.T) {
		got := listRegressTests(ExternalExtension{
			ExcludeGlobs: []string{"sql/beta.sql"},
		}, dir)
		assert.Equal(t, []string{"alpha", "gamma"}, got)
	})

	t.Run("explicit RegressTests wins, in REGRESS order", func(t *testing.T) {
		got := listRegressTests(ExternalExtension{
			RegressTests: []string{"gamma", "alpha"},
			ExcludeGlobs: []string{"sql/gamma.sql"}, // ignored for explicit lists
		}, dir)
		assert.Equal(t, []string{"gamma", "alpha"}, got)
	})
}

// TestPgtapSpec_ExcludesPreparedStatementFixtures guards pgtap's exclusion of
// the files whose subject is SQL-level prepared statements, which multigateway
// owns by design (see the pgtap spec in extensions.go).
func TestPgtapSpec_ExcludesPreparedStatementFixtures(t *testing.T) {
	spec, ok := externalSpecs["pgtap"]
	require.True(t, ok, "pgtap must have a build spec")
	assert.Equal(t, "test", spec.TestSubdir)
	assert.Equal(t, []ExtensionInstall{{Name: "pgtap"}}, spec.PreCreateExtensions)
	assert.Equal(t, []string{"citext", "isn", "ltree"}, spec.ContribDeps)
	assert.Equal(t, []string{
		// Files whose subject is SQL-level prepared statements (gateway-owned).
		"sql/performs_ok.sql",
		"sql/performs_within.sql",
		"sql/resultset.sql",
		"sql/valueset.sql",
		// Excluded for a distinct reason (see the pgtap spec): its whole suite runs
		// behind set_search_path()'s dynamic session SET, which the gateway rejects,
		// aborting the wrapping transaction at the top of the file.
		"sql/privs.sql",
	}, spec.ExcludeGlobs)
}
