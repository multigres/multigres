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

package backup

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNormalizeStoppedWALCommands(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "postgresql.auto.conf")
	src := `ARCHIVE_COMMAND = 'pgbackrest --config=/former/root/pgbackrest/pgbackrest.conf --stanza=multigres archive-push %p'` + "\nprimary_conninfo = 'host=unchanged'\n"
	require.NoError(t, os.WriteFile(path, []byte(src), 0o600))
	pid := filepath.Join(dir, "postmaster.pid")
	require.NoError(t, os.WriteFile(pid, []byte("12345\n"), 0o600))
	require.ErrorContains(t, NormalizeStoppedWALCommands(t.Context(), dir, dir), "ownership is unresolved")
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, src, string(original))
	require.NoError(t, os.Remove(pid))
	require.NoError(t, NormalizeStoppedWALCommands(t.Context(), dir, dir))
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "archive_command = '"+ArchiveWALCommand+"'\nprimary_conninfo = 'host=unchanged'\n", string(got))
}
