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
	"cmp"
	"os"
	"strings"

	"github.com/multigres/multigres/go/common/constants"
)

// DefaultPostgresVersion is the version built when
// constants.TestPostgresVersionEnvVar is unset. It must match the default
// major's pin in tools/postgres_version.sh; version_test.go checks.
const DefaultPostgresVersion = "17.12"

// PgVersion returns the PostgreSQL major.minor version to build ("17.12"), as
// the server reports it in server_version.
func PgVersion() string {
	return cmp.Or(os.Getenv(constants.TestPostgresVersionEnvVar), DefaultPostgresVersion)
}

// PgMajorVersion returns the major of PgVersion ("17"). pgrx uses it to form
// the per-version feature/init flag ("pg17").
func PgMajorVersion() string {
	major, _, _ := strings.Cut(PgVersion(), ".")
	return major
}

// PostgresVersion returns the git tag of PgVersion ("REL_17_12").
func PostgresVersion() string {
	return "REL_" + strings.ReplaceAll(PgVersion(), ".", "_")
}
