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
)

// repoRoot is the repository root relative to this package's directory, which
// is the working directory of `go test`.
var repoRoot = filepath.Join("..", "..", "..", "..")

// versionVarRe matches a KEY="value" assignment in tools/postgres_version.sh.
var versionVarRe = regexp.MustCompile(`^([A-Z_]+)="([^"]*)"$`)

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

// TestPostgresVersionPinsAgree fails when a copy of the pinned PostgreSQL
// version drifts from tools/postgres_version.sh. Dockerfiles and Go constants
// can't read that file, so they carry copies that this test keeps in step.
func TestPostgresVersionPinsAgree(t *testing.T) {
	vars := readPostgresVersionFile(t)
	for _, key := range []string{
		"POSTGRES_VERSION", "POSTGRES_APT_VERSION", "POSTGIS_APT_VERSION",
		"PGVECTOR_IMAGE_APT_VERSION", "POSTGRES_IMAGE",
	} {
		require.NotEmpty(t, vars[key], "tools/postgres_version.sh must set %s", key)
	}
	version := vars["POSTGRES_VERSION"]
	require.Regexp(t, `^\d+\.\d+$`, version, "POSTGRES_VERSION must be major.minor")

	assert.Equal(t, "REL_"+strings.ReplaceAll(version, ".", "_"), PostgresVersion,
		"pgbuilder.PostgresVersion must be the git tag for POSTGRES_VERSION")
	assert.True(t, strings.HasPrefix(vars["POSTGRES_APT_VERSION"], version+"-"),
		"POSTGRES_APT_VERSION %q must be a package of PostgreSQL %s", vars["POSTGRES_APT_VERSION"], version)

	image := vars["POSTGRES_IMAGE"]
	require.Regexp(t, `^postgres:`+regexp.QuoteMeta(version)+`@sha256:[0-9a-f]{64}$`, image,
		"POSTGRES_IMAGE must be postgres:%s pinned by digest", version)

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
			"%s must contain %q (POSTGRES_IMAGE from tools/postgres_version.sh)", tc.file, tc.want)
	}
}
