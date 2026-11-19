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

package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/tools/executil"
)

func TestMain(m *testing.M) {
	switch filepath.Base(os.Args[0]) {
	case backup.ArchiveWALExecutable, backup.RestoreWALExecutable:
		main()
		return
	}
	os.Exit(m.Run()) //nolint:forbidigo // TestMain returns the suite status.
}

func TestInstalledArchiveSurvivesPgctldRollback(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "pgwal-install-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	ctl := filepath.Join(dir, "pgctld")
	self, err := os.Executable()
	require.NoError(t, err)
	require.NoError(t, executil.Command(t.Context(), "cp", "-p", self, ctl).Run())
	for _, name := range []string{backup.ArchiveWALExecutable, backup.RestoreWALExecutable} {
		require.NoError(t, os.Symlink("pgctld", filepath.Join(dir, name)))
	}
	require.NoError(t, executil.Command(t.Context(), "../../../tools/install-wal-commands.sh", dir).Run())
	// Our installer uses independent copies, so even an in-place overwrite is safe.
	require.NoError(t, os.WriteFile(ctl, []byte("#!/bin/sh\nexit 0\n"), 0o755))
	t.Setenv(backup.WALPoolerDirEnv, dir)
	t.Setenv(backup.WALBinDirEnv, dir)
	t.Setenv(backup.WALSocketEnv, filepath.Join(dir, "wal.sock"))
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	file := filepath.Join(dir, "00000001.history")
	require.NoError(t, os.WriteFile(file, []byte("WAL contents"), 0o600))
	dest := filepath.Join(dir, "archived")
	sock := filepath.Join(dir, "wal.sock")
	identity := backup.SidecarWALIdentity("scope", "location", "instance")
	cutover := strings.Repeat("a", 64)
	require.NoError(t, os.WriteFile(backup.WALCutoverPath(sock), []byte(cutover), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, backup.WALIdentityFile), []byte(identity+"\n"+sock), 0o600))
	var accept atomic.Bool
	listener, err := net.Listen("unix", sock)
	require.NoError(t, err)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !accept.Load() || r.Method != http.MethodPost || r.URL.Path != "/wal/00000001.history" || r.Header.Get(backup.WALIdentityHeader) != identity || r.Header.Get(backup.WALCutoverHeader) != cutover {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if err := os.WriteFile(dest, []byte("WAL contents"), 0o600); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set(backup.WALIdentityHeader, identity)
		w.Header().Set(backup.WALCutoverHeader, cutover)
		w.WriteHeader(http.StatusOK)
	}))
	_ = server.Listener.Close()
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)

	push := func() error {
		return executil.Command(t.Context(), "sh", "-c", strings.ReplaceAll(backup.ArchiveWALCommand, "%p", "$1"), "sh", file).Run()
	}
	var exit *exec.ExitError
	require.ErrorAs(t, push(), &exit)
	require.NotZero(t, exit.ExitCode())
	require.NoFileExists(t, dest)
	accept.Store(true)
	require.NoError(t, push())
	got, err := os.ReadFile(dest)
	require.NoError(t, err)
	require.Equal(t, "WAL contents", string(got))
}
