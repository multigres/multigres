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

package testgolden

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recorder records Check's log and failure instead of failing the test.
type recorder struct{ log, failure string }

func (r *recorder) Helper() {}

func (r *recorder) Logf(format string, args ...any) { r.log = fmt.Sprintf(format, args...) }

func (r *recorder) Fatalf(format string, args ...any) { r.failure = fmt.Sprintf(format, args...) }

func TestCheck(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.golden")
	require.NoError(t, os.WriteFile(path, []byte("a\nb\nc\n"), 0o600))

	t.Run("matching output passes", func(t *testing.T) {
		t.Setenv(EnvUpdate, "")
		var r recorder
		Check(&r, path, []byte("a\nb\nc\n"))
		assert.Empty(t, r.failure)
	})

	t.Run("a mismatch shows a unified diff", func(t *testing.T) {
		t.Setenv(EnvUpdate, "")
		var r recorder
		Check(&r, path, []byte("a\nB\nc\nd\n"))
		assert.Contains(t, r.failure, "@@ -1,3 +1,4 @@")
		assert.Contains(t, r.failure, "-b\n+B\n")
		assert.Contains(t, r.failure, "+d\n")
		assert.Contains(t, r.failure, "UPDATE_GOLDEN=1")
	})

	t.Run("a missing golden file says how to create it", func(t *testing.T) {
		t.Setenv(EnvUpdate, "")
		var r recorder
		Check(&r, filepath.Join(t.TempDir(), "missing.golden"), []byte("x"))
		assert.Contains(t, r.failure, "to create it, rerun with UPDATE_GOLDEN=1")
	})

	t.Run("update rewrites the file and says so", func(t *testing.T) {
		t.Setenv(EnvUpdate, "1")
		t.Setenv("CI", "")
		newPath := filepath.Join(t.TempDir(), "sub", "new.golden")
		var r recorder
		Check(&r, newPath, []byte("fresh\n"))
		require.Empty(t, r.failure)
		assert.Equal(t, "rewrote "+newPath, r.log)
		data, err := os.ReadFile(newPath)
		require.NoError(t, err)
		assert.Equal(t, "fresh\n", string(data))
	})

	t.Run("update is refused in CI", func(t *testing.T) {
		t.Setenv(EnvUpdate, "1")
		t.Setenv("CI", "true")
		var r recorder
		Check(&r, path, []byte("changed\n"))
		assert.Contains(t, r.failure, "only rewritten locally")
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, "a\nb\nc\n", string(data), "the golden file is untouched")
	})
}
