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

package fileutil

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAtomicWriteFileReplacesExistingMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatalf("create existing file: %v", err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatalf("set existing file mode: %v", err)
	}

	if err := AtomicWriteFile(path, []byte("new"), 0o600); err != nil {
		t.Fatalf("AtomicWriteFile() error: %v", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat replaced file: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("mode = %o, want 600", got)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read replaced file: %v", err)
	}
	if got := string(content); got != "new" {
		t.Errorf("content = %q, want %q", got, "new")
	}
}

func TestAtomicReplaceFileFailureBeforeRename(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "postgresql.auto.conf")
	original := []byte("archive_command = 'legacy'\nshared_buffers = '128MB'\n")
	require.NoError(t, os.WriteFile(path, original, 0o640))
	before, err := os.Stat(path)
	require.NoError(t, err)
	replacement := []byte("archive_command = 'stable'\nshared_buffers = '128MB'\n")
	injected := errors.New("rename failed")
	err = atomicReplaceFile(path, replacement, func(tmp, target string) error {
		require.Equal(t, path, target)
		require.Equal(t, dir, filepath.Dir(tmp))
		data, err := os.ReadFile(tmp)
		require.NoError(t, err)
		require.Equal(t, replacement, data)
		return injected
	})
	require.ErrorIs(t, err, injected)
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, original, got)
	after, err := os.Stat(path)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.NoError(t, AtomicReplaceFile(path, replacement))
	after, err = os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, before.Mode(), after.Mode())
}

// A process may rewrite a file of its own user whose group it does not belong
// to, as when two containers share a user but not a primary group.
func TestAtomicWriteFileForeignGroup(t *testing.T) {
	uid, gid := uint32(os.Getuid()), uint32(os.Getgid())
	denied := func(*os.File, int, int) error { return syscall.EPERM }

	tests := []struct {
		name     string
		owner    syscall.Stat_t
		mode     os.FileMode
		chownErr func(*os.File, int, int) error
		wantErr  error
	}{
		{"private file", syscall.Stat_t{Uid: uid, Gid: gid + 1}, 0o600, denied, nil},
		{"group readable file", syscall.Stat_t{Uid: uid, Gid: gid + 1}, 0o640, denied, syscall.EPERM},
		{"other readable file", syscall.Stat_t{Uid: uid, Gid: gid + 1}, 0o604, denied, syscall.EPERM},
		{"other user", syscall.Stat_t{Uid: uid + 1, Gid: gid}, 0o600, denied, syscall.EPERM},
		{
			"other failure",
			syscall.Stat_t{Uid: uid, Gid: gid + 1},
			0o600,
			func(*os.File, int, int) error { return syscall.EIO },
			syscall.EIO,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "postgresql.auto.conf")
			require.NoError(t, os.WriteFile(path, []byte("old"), 0o600))

			err := atomicWriteFile(path, []byte("new"), tt.mode, &tt.owner, os.Rename, tt.chownErr)

			got, readErr := os.ReadFile(path)
			require.NoError(t, readErr)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.Equal(t, "old", string(got))
				return
			}
			require.NoError(t, err)
			require.Equal(t, "new", string(got))
		})
	}
}
