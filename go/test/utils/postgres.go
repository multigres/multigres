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

package utils

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/pgprotocol/client"
)

// StartTestPostgres starts a throwaway PostgreSQL for one test and returns a
// function that opens a connection to it as the postgres superuser. It skips
// the test if the PostgreSQL binaries aren't on the PATH.
//
// The server listens only on a unix socket, so tests never compete for a TCP
// port, and is stopped and deleted when the test ends. It sets environment
// variables, so the test can't call t.Parallel.
//
// Each serverSetting is a "name=value" server parameter, for example
// "max_prepared_transactions=10". Values can't contain spaces.
func StartTestPostgres(t *testing.T, serverSettings ...string) func() *client.Conn {
	t.Helper()
	if !HasPostgreSQLBinaries() {
		t.Skip("PostgreSQL binaries not found")
	}

	// /tmp keeps the socket path under the macOS limit.
	dir, err := os.MkdirTemp("/tmp", "pgtest-*")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	data, sockets := filepath.Join(dir, "data"), filepath.Join(dir, "sockets")
	require.NoError(t, os.MkdirAll(sockets, 0o700))
	// Keep the caller's PGHOST and PGPORT from pointing pg_ctl elsewhere.
	t.Setenv("PGPORT", "5432")
	t.Setenv("PGHOST", "")
	env := append(os.Environ(), "LC_ALL=C")

	initdb := exec.Command("initdb", "-D", data, "-U", "postgres", "--no-instructions", "-A", "trust")
	initdb.Env = env
	out, err := initdb.CombinedOutput()
	require.NoError(t, err, "initdb: %s", out)

	var opts strings.Builder
	opts.WriteString("-p 5432 -c listen_addresses= -c unix_socket_directories=" + sockets)
	for _, setting := range serverSettings {
		require.NotContains(t, setting, " ", "server setting %q", setting)
		opts.WriteString(" -c " + setting)
	}
	logFile := filepath.Join(dir, "postgres.log")
	start := exec.Command("pg_ctl", "start", "-D", data, "-l", logFile, "-w", "-t", "30", "-o", opts.String())
	start.Env = env
	if out, err := start.CombinedOutput(); err != nil {
		pgLog, _ := os.ReadFile(logFile)
		require.NoError(t, err, "pg_ctl start: %s\npostgres log:\n%s", out, pgLog)
	}
	t.Cleanup(func() {
		stop := exec.Command("pg_ctl", "stop", "-D", data, "-m", "fast")
		stop.Env = env
		_ = stop.Run()
	})

	return func() *client.Conn {
		t.Helper()
		conn, err := client.Connect(t.Context(), t.Context(), &client.Config{
			SocketFile: filepath.Join(sockets, ".s.PGSQL.5432"),
			User:       "postgres",
			Database:   "postgres",
		})
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		return conn
	}
}
