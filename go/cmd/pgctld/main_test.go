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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
	dir := t.TempDir()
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
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	file := filepath.Join(dir, "segment")
	require.NoError(t, os.WriteFile(file, []byte("WAL contents"), 0o600))
	socketDir, err := os.MkdirTemp("/tmp", "pgctld-wal-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	listener, err := net.Listen("unix", filepath.Join(socketDir, "wal.sock"))
	require.NoError(t, err)
	t.Setenv(backup.WALSocketEnv, listener.Addr().String())
	var allow atomic.Bool
	var attempts atomic.Int32
	server := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/wal/segment" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		attempts.Add(1)
		if !allow.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})}
	t.Cleanup(func() { _ = server.Close() })
	go func() { _ = server.Serve(listener) }()
	push := func() error {
		return executil.Command(t.Context(), "sh", "-c", strings.ReplaceAll(backup.ArchiveWALCommand, "%p", "$1"), "sh", file).Run()
	}
	var exit *exec.ExitError
	require.ErrorAs(t, push(), &exit)
	require.NotZero(t, exit.ExitCode())
	allow.Store(true)
	require.NoError(t, push())
	require.EqualValues(t, 2, attempts.Load())
}
