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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/schemadiff"
)

// catalogDeclaredScratchPath holds catalogDeclaration requalified into a
// scratch schema: the statements the catalog tests in
// go/test/endtoend/schemadiff run, as Requalify deparses them.
var catalogDeclaredScratchPath = filepath.Join("testdata", "catalog_declared_scratch.sql")

// TestCatalogDeclaration_Requalifies requires catalogDeclaration, requalified
// into a scratch schema, to be exactly testdata/catalog_declared_scratch.sql.
// Rewrite it with CATALOG_SCHEMA_REWRITE=1.
func TestCatalogDeclaration_Requalifies(t *testing.T) {
	stmts, err := schemadiff.Requalify(catalogDeclaration, "multigres", "scratch")
	require.NoError(t, err)
	want := strings.Join(stmts, ";\n\n") + ";\n"

	data, err := os.ReadFile(catalogDeclaredScratchPath)
	if err != nil && !os.IsNotExist(err) {
		require.NoError(t, err)
	}
	if os.Getenv("CATALOG_SCHEMA_REWRITE") != "" && string(data) != want {
		require.NoError(t, os.WriteFile(catalogDeclaredScratchPath, []byte(want), 0o644))
		return
	}
	require.Equal(t, want, string(data),
		"%s is out of date with catalogDeclaration; rewrite it with CATALOG_SCHEMA_REWRITE=1", catalogDeclaredScratchPath)
}
