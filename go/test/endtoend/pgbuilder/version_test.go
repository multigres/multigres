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

package pgbuilder

import (
	"bufio"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
)

// repoRoot is the repository root relative to this package's directory, which
// is the working directory of `go test`.
var repoRoot = filepath.Join("..", "..", "..", "..")

// versionVarRe matches a KEY="value" assignment in tools/postgres_version.sh.
var versionVarRe = regexp.MustCompile(`^([A-Z][A-Z0-9_]*)="([^"]*)"$`)

// readPostgresVersionFile parses tools/postgres_version.sh, the single source
// of truth for the PostgreSQL version CI and the images run on.
func readPostgresVersionFile(t *testing.T) map[string]string {
	t.Helper()
	f, err := os.Open(filepath.Join(repoRoot, "tools", "postgres_version.sh"))
	require.NoError(t, err)
	defer f.Close()

	vars := map[string]string{}
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		if m := versionVarRe.FindStringSubmatch(strings.TrimSpace(scanner.Text())); m != nil {
			vars[m[1]] = m[2]
		}
	}
	require.NoError(t, scanner.Err())
	return vars
}

// pinnedMajorRe matches the POSTGRES_N_VERSION key of a pinned major.
var pinnedMajorRe = regexp.MustCompile(`^POSTGRES_(\d+)_VERSION$`)

// TestPostgresVersionPinsAgree fails when a copy of the pinned PostgreSQL
// version drifts from tools/postgres_version.sh. Dockerfiles and Go constants
// can't read that file, so they carry copies that this test keeps in step.
func TestPostgresVersionPinsAgree(t *testing.T) {
	vars := readPostgresVersionFile(t)

	// Every pinned major's version and apt version must agree.
	var majors []string
	for key, version := range vars {
		m := pinnedMajorRe.FindStringSubmatch(key)
		if m == nil {
			continue
		}
		major := m[1]
		majors = append(majors, major)
		assert.Regexp(t, `^`+major+`\.\d+$`, version, "%s must be %s.minor", key, major)
		aptKey := "POSTGRES_" + major + "_APT_VERSION"
		assert.True(t, strings.HasPrefix(vars[aptKey], version+"-"),
			"%s %q must be a package of PostgreSQL %s", aptKey, vars[aptKey], version)
		// A major's Docker image is optional, but must be its pinned minor.
		imageKey := "POSTGRES_" + major + "_IMAGE"
		if image, ok := vars[imageKey]; ok {
			assert.Regexp(t, `^postgres:`+regexp.QuoteMeta(version)+`@sha256:[0-9a-f]{64}$`, image,
				"%s must be postgres:%s pinned by digest", imageKey, version)
		}
	}

	// The default major also feeds the images and the source build, which
	// carry copies of its pins.
	major := vars["POSTGRES_DEFAULT_MAJOR"]
	require.Contains(t, majors, major, "POSTGRES_DEFAULT_MAJOR must name a pinned major")
	version := vars["POSTGRES_"+major+"_VERSION"]
	assert.Equal(t, version, DefaultPostgresVersion,
		"pgbuilder.DefaultPostgresVersion must be POSTGRES_%s_VERSION", major)

	imageKey := "POSTGRES_" + major + "_IMAGE"
	image := vars[imageKey]
	require.Regexp(t, `^postgres:`+regexp.QuoteMeta(version)+`@sha256:[0-9a-f]{64}$`, image,
		"%s must be postgres:%s pinned by digest", imageKey, version)

	for _, tc := range []struct {
		file string
		want string
	}{
		{"Dockerfile.cluster", "ARG POSTGRES_IMAGE=" + image + "\n"},
		{"Dockerfile.pgctld", "FROM " + image + "\n"},
		{"docker-compose.yml", `"${MULTIGRES_POSTGRES_IMAGE:-` + image + `}"`},
	} {
		data, err := os.ReadFile(filepath.Join(repoRoot, tc.file))
		require.NoError(t, err)
		assert.True(t, strings.Contains(string(data), tc.want),
			"%s must contain %q (%s from tools/postgres_version.sh)", tc.file, tc.want, imageKey)
	}
}

// TestPostgresVersion_FollowsEnvVar checks that the environment selects the
// version built, and that each version has its own source checkout, so
// switching versions never re-clones or mixes them.
func TestPostgresVersion_FollowsEnvVar(t *testing.T) {
	t.Setenv("MULTIGRES_PG_CACHE_DIR", t.TempDir())

	t.Setenv(constants.TestPostgresVersionEnvVar, "")
	assert.Equal(t, DefaultPostgresVersion, PgVersion())
	defaultSource := New(t).SourceDir

	t.Setenv(constants.TestPostgresVersionEnvVar, "18.7")
	assert.Equal(t, "18.7", PgVersion())
	assert.Equal(t, "18", PgMajorVersion())
	assert.Equal(t, "REL_18_7", PostgresVersion())
	assert.NotEqual(t, defaultSource, New(t).SourceDir)
}
