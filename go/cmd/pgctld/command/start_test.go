// Copyright 2025 Supabase, Inc.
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

package command

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/cmd/pgctld/testutil"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/services/pgctld"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
)

func TestStartDoesNotLaunchPostgresOnInconclusiveWALCheck(t *testing.T) {
	bin := t.TempDir()
	launched := filepath.Join(bin, "launched")
	t.Setenv("TEST_PG_CTL_LAUNCHED", launched)
	testutil.MockBinary(t, bin, "pg_ctl", `: > "$TEST_PG_CTL_LAUNCHED"`)
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	config := &pgctld.PostgresCtlConfig{PoolerDir: bin, PostgresDataDir: bin}
	walEnv := func(ctx context.Context, dir string) ([]string, error) {
		return walChildEnvForInstall(ctx, func(context.Context, string, bool) (uint32, bool) {
			return 0, true
		}, bin, dir)
	}

	err := startPostgreSQLWithConfig(t.Context(), slog.New(slog.DiscardHandler), config, walEnv)
	assert.ErrorContains(t, err, "remained inconclusive")
	assert.NoFileExists(t, launched, "pg_ctl must not be invoked")
}

func TestRunStart(t *testing.T) {
	tests := []struct {
		name          string
		setupDataDir  func(string) string // Now takes postgres data dir, not base dir
		setupBinaries bool
		expectError   bool
		errorContains string
	}{
		{
			name: "start with uninitialized data dir fails",
			setupDataDir: func(pgDataDir string) string {
				return testutil.CreateDataDir(t, pgDataDir, false) // uninitialized
			},
			setupBinaries: true,
			expectError:   true,
		},
		{
			name: "successful start with initialized data dir",
			setupDataDir: func(pgDataDir string) string {
				dataDir := testutil.CreateDataDir(t, pgDataDir, true) // initialized
				return dataDir
			},
			setupBinaries: true,
			expectError:   false,
		},
		{
			name: "running postmaster without sidecar marker cannot be adopted",
			setupDataDir: func(dir string) string {
				dataDir := testutil.CreateDataDir(t, dir, true)
				testutil.CreatePIDFile(t, dataDir, 12345)
				return dataDir
			},
			setupBinaries: true,
			expectError:   true,
			errorContains: "managed restart is required",
		},
		{
			name: "server already running",
			setupDataDir: func(pgDataDir string) string {
				dataDir := testutil.CreateDataDir(t, pgDataDir, true)
				// Create PID file to simulate running server
				testutil.CreatePIDFile(t, dataDir, 12345)
				require.NoError(t, os.WriteFile(filepath.Join(dataDir, "postmaster.opts"), []byte(`postgres "-c" "multigres.wal_backend=sidecar-v2"`), 0o600))
				return dataDir
			},
			setupBinaries: true,
			expectError:   false, // Should succeed but report already running
		},
		{
			name: "start refused while a restore sentinel is present",
			setupDataDir: func(baseDir string) string {
				dataDir := testutil.CreateDataDir(t, baseDir, true)
				require.NoError(t, os.WriteFile(filepath.Join(baseDir, constants.RestoreSentinelFile), []byte("x"), 0o644))
				return dataDir
			},
			setupBinaries: true,
			expectError:   true,
			errorContains: "restore sentinel",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Setup temporary directories
			baseDir, cleanup := testutil.TempDir(t, "pgctld_start_test")
			defer cleanup()

			tt.setupDataDir(baseDir)

			// runStart now resolves the postgres password via
			// GetPostgresPassword, which errors when no source is configured.
			// Set POSTGRES_PASSWORD so the test exercises the start path
			// rather than the missing-credential error.
			t.Setenv(constants.PgPasswordEnvVar, "test-password")

			t.Setenv("MULTIGRES_WAL_POOLER_DIR", "")
			t.Setenv("PGPASSFILE", "")
			// Setup mock binaries if needed
			if tt.setupBinaries {
				binDir := filepath.Join(baseDir, "bin")
				require.NoError(t, os.MkdirAll(binDir, 0o755))
				testutil.CreateMockPostgreSQLBinaries(t, binDir)

				if tt.name == "successful start with initialized data dir" {
					captureWALLaunchEnv(t, binDir, baseDir)
				}
				// Add to PATH for test
				originalPath := os.Getenv("PATH")
				os.Setenv("PATH", binDir+":"+originalPath)
				defer os.Setenv("PATH", originalPath)
			}

			// Create a fresh root command for each test
			cmd, _ := GetRootCommand()

			// Set up the command arguments
			args := []string{"start", "--pooler-dir", baseDir}
			cmd.SetArgs(args)

			err := cmd.Execute()

			if tt.expectError {
				require.Error(t, err)
				if tt.errorContains != "" {
					assert.Contains(t, err.Error(), tt.errorContains)
				}
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCheckNoIncompleteRestore(t *testing.T) {
	t.Run("no sentinel", func(t *testing.T) {
		require.NoError(t, checkNoIncompleteRestore(t.TempDir()))
	})

	t.Run("sentinel present", func(t *testing.T) {
		poolerDir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(poolerDir, constants.RestoreSentinelFile), []byte("x"), 0o644))
		err := checkNoIncompleteRestore(poolerDir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "refusing to start PostgreSQL")
	})

	t.Run("dangling sentinel symlink", func(t *testing.T) {
		poolerDir := t.TempDir()
		require.NoError(t, os.Symlink("missing", filepath.Join(poolerDir, constants.RestoreSentinelFile)))
		require.ErrorContains(t, checkNoIncompleteRestore(poolerDir), "refusing to start PostgreSQL")
	})

	t.Run("sentinel unreadable", func(t *testing.T) {
		// A pooler dir that is a regular file makes the stat fail with ENOTDIR,
		// which must not be mistaken for "no sentinel".
		poolerDir := filepath.Join(t.TempDir(), "file")
		require.NoError(t, os.WriteFile(poolerDir, []byte("x"), 0o644))
		err := checkNoIncompleteRestore(poolerDir)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to check restore sentinel")
	})
}

func TestIsDataDirInitialized(t *testing.T) {
	tests := []struct {
		name        string
		setupDir    func(string) string
		initialized bool
	}{
		{
			name: "uninitialized directory",
			setupDir: func(baseDir string) string {
				return testutil.CreateDataDir(t, baseDir, false)
			},
			initialized: false,
		},
		{
			name: "initialized directory",
			setupDir: func(baseDir string) string {
				return testutil.CreateDataDir(t, baseDir, true)
			},
			initialized: true,
		},
		{
			name: "non-existent directory",
			setupDir: func(baseDir string) string {
				nonExistent := filepath.Join(baseDir, "nonexistent")
				t.Setenv(constants.PgDataDirEnvVar, nonExistent)
				return nonExistent
			},
			initialized: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			baseDir, cleanup := testutil.TempDir(t, "pgctld_init_test")
			defer cleanup()

			tt.setupDir(baseDir)
			result := pgctld.IsDataDirInitialized()
			assert.Equal(t, tt.initialized, result)
		})
	}
}

// TestReadPostmasterPID_ToleratesTruncatedFile pins the contract that
// reloadWithSignal, status reporting, and the startup readiness loop depend
// on: a torn lock file with a readable first line must not fail them, no
// matter what (if anything) follows it.
func TestReadPostmasterPID_ToleratesTruncatedFile(t *testing.T) {
	baseDir, cleanup := testutil.TempDir(t, "pgctld_pid_contract_test")
	defer cleanup()

	dataDir := testutil.CreateDataDir(t, baseDir, true)
	pidFile := filepath.Join(dataDir, "postmaster.pid")
	// Only the PID made it to disk.
	require.NoError(t, os.WriteFile(pidFile, []byte(strconv.Itoa(testutil.DeadPID)+"\n"), 0o644))

	pid, err := readPostmasterPID(dataDir)
	require.NoError(t, err)
	assert.Equal(t, testutil.DeadPID, pid)
}

// TestReadPostmasterPID_UnparseablePIDIsAnError covers the other half of
// readPostmasterPID's contract: unlike a missing start-time line, a PID line
// that isn't a number leaves nothing for PID-only callers to act on, so it
// must be a real error rather than silently reporting PID 0.
func TestReadPostmasterPID_UnparseablePIDIsAnError(t *testing.T) {
	baseDir, cleanup := testutil.TempDir(t, "pgctld_pid_contract_test")
	defer cleanup()

	dataDir := testutil.CreateDataDir(t, baseDir, true)
	pidFile := filepath.Join(dataDir, "postmaster.pid")
	require.NoError(t, os.WriteFile(pidFile, []byte("not-a-pid\n"+dataDir+"\n"), 0o644))

	pid, err := readPostmasterPID(dataDir)
	require.Error(t, err)
	assert.Equal(t, 0, pid)
}

// checkPostgreSQLRunningTestConfig builds the config checkPostgreSQLRunning
// needs to reach pg_isready, pointed at dataDir under poolerDir.
func checkPostgreSQLRunningTestConfig(t *testing.T, poolerDir, dataDir string) *pgctld.PostgresCtlConfig {
	t.Helper()
	config, err := pgctld.NewPostgresCtlConfig(
		5432, constants.DefaultPostgresUser, constants.DefaultPostgresDatabase, 30,
		dataDir, pgctld.PostgresConfigFile(), poolerDir, "localhost", pgctld.PostgresSocketDir(poolerDir),
	)
	require.NoError(t, err)
	return config
}

func TestIsPostgreSQLRunning(t *testing.T) {
	tests := []struct {
		name          string
		setupDir      func(string) string
		setupBinaries bool
		isRunning     bool
	}{
		{
			name: "server running with PID file",
			setupDir: func(baseDir string) string {
				dataDir := testutil.CreateDataDir(t, baseDir, true)
				testutil.CreatePIDFile(t, dataDir, 12345)
				return dataDir
			},
			setupBinaries: true, // mock pg_isready defaults to exit 0
			isRunning:     true,
		},
		{
			name: "server not running",
			setupDir: func(baseDir string) string {
				return testutil.CreateDataDir(t, baseDir, true)
			},
			isRunning: false, // no postmaster.pid: pg_isready is never even invoked
		},
		{
			name: "uninitialized directory",
			setupDir: func(baseDir string) string {
				return testutil.CreateDataDir(t, baseDir, false)
			},
			isRunning: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			baseDir, cleanup := testutil.TempDir(t, "pgctld_running_test")
			defer cleanup()

			if tt.setupBinaries {
				binDir := filepath.Join(baseDir, "bin")
				require.NoError(t, os.MkdirAll(binDir, 0o755))
				testutil.CreateMockPostgreSQLBinaries(t, binDir)

				originalPath := os.Getenv("PATH")
				os.Setenv("PATH", binDir+":"+originalPath)
				defer os.Setenv("PATH", originalPath)
			}

			dataDir := tt.setupDir(baseDir)
			config := checkPostgreSQLRunningTestConfig(t, baseDir, dataDir)

			logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
			result, err := checkPostgreSQLRunning(t.Context(), logger, config)
			require.NoError(t, err)
			assert.Equal(t, tt.isRunning, result)
		})
	}
}

// TestCheckPostgreSQLRunning_StaleLockRemovedWhenPostgresNotResponding
// covers a stale postmaster.pid: it records a PID that some unrelated
// process now holds, as happens when a reschedule lands on a fresh PID
// namespace. Nothing is actually listening as postgres, so pg_isready
// reports "no response" (exit 2) regardless of who (if anyone) holds the
// recorded PID.
func TestCheckPostgreSQLRunning_StaleLockRemovedWhenPostgresNotResponding(t *testing.T) {
	baseDir, cleanup := testutil.TempDir(t, "pgctld_stale_pid_test")
	defer cleanup()

	dataDir := testutil.CreateDataDir(t, baseDir, true)
	testutil.CreateDeadPIDFile(t, dataDir, testutil.DeadPID)

	binDir := filepath.Join(baseDir, "bin")
	require.NoError(t, os.MkdirAll(binDir, 0o755))
	testutil.MockBinary(t, binDir, "pg_isready", "exit 2")
	originalPath := os.Getenv("PATH")
	os.Setenv("PATH", binDir+":"+originalPath)
	defer os.Setenv("PATH", originalPath)

	config := checkPostgreSQLRunningTestConfig(t, baseDir, dataDir)
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	result, err := checkPostgreSQLRunning(t.Context(), logger, config)
	require.NoError(t, err)
	assert.False(t, result, "a postmaster.pid pg_isready cannot reach must not read as running")

	_, statErr := os.Stat(filepath.Join(dataDir, "postmaster.pid"))
	assert.True(t, os.IsNotExist(statErr), "the stale postmaster.pid should have been removed")
}

// TestProbePostgreSQLRunningAndReady_DoesNotRemoveStaleLock covers the
// side-effect-free probe used by Status: unlike checkPostgreSQLRunning, a
// pg_isready exit 2 must NOT delete postmaster.pid. Status is polled
// continuously and concurrently by multipooler's readiness checks, and doing
// the removal there could race a postgres pgctld itself started transiently
// (e.g. init's post-initdb SQL-dir setup) and orphan it.
func TestProbePostgreSQLRunningAndReady_DoesNotRemoveStaleLock(t *testing.T) {
	baseDir, cleanup := testutil.TempDir(t, "pgctld_probe_stale_pid_test")
	defer cleanup()

	dataDir := testutil.CreateDataDir(t, baseDir, true)
	testutil.CreateDeadPIDFile(t, dataDir, testutil.DeadPID)

	binDir := filepath.Join(baseDir, "bin")
	require.NoError(t, os.MkdirAll(binDir, 0o755))
	testutil.MockBinary(t, binDir, "pg_isready", "exit 2")
	originalPath := os.Getenv("PATH")
	os.Setenv("PATH", binDir+":"+originalPath)
	defer os.Setenv("PATH", originalPath)

	config := checkPostgreSQLRunningTestConfig(t, baseDir, dataDir)
	running, ready, err := probePostgreSQLRunningAndReady(t.Context(), config)
	require.NoError(t, err)
	assert.False(t, running)
	assert.False(t, ready)

	_, statErr := os.Stat(filepath.Join(dataDir, "postmaster.pid"))
	assert.NoError(t, statErr, "probing must never remove postmaster.pid, stale or not")
}

// TestCheckPostgreSQLRunning_RejectingConnectionsStillCountsAsRunning covers
// a postmaster mid-startup or crash recovery: pg_isready's exit 1 ("rejecting
// connections") means it is alive but not ready yet, which must not be
// mistaken for stale.
func TestCheckPostgreSQLRunning_RejectingConnectionsStillCountsAsRunning(t *testing.T) {
	baseDir, cleanup := testutil.TempDir(t, "pgctld_starting_test")
	defer cleanup()

	dataDir := testutil.CreateDataDir(t, baseDir, true)
	testutil.CreateDeadPIDFile(t, dataDir, testutil.DeadPID)

	binDir := filepath.Join(baseDir, "bin")
	require.NoError(t, os.MkdirAll(binDir, 0o755))
	testutil.MockBinary(t, binDir, "pg_isready", "exit 1")
	originalPath := os.Getenv("PATH")
	os.Setenv("PATH", binDir+":"+originalPath)
	defer os.Setenv("PATH", originalPath)

	config := checkPostgreSQLRunningTestConfig(t, baseDir, dataDir)
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	result, err := checkPostgreSQLRunning(t.Context(), logger, config)
	require.NoError(t, err)
	assert.True(t, result, "a postmaster rejecting connections is still running")

	_, statErr := os.Stat(filepath.Join(dataDir, "postmaster.pid"))
	assert.NoError(t, statErr, "postmaster.pid must be preserved")
}

// TestCheckPostgreSQLRunning_UnreachablePgIsReadyReturnsError covers
// pg_isready itself failing to run at all (e.g. missing from PATH, as
// opposed to running and reporting an exit code): with no definitive signal
// either way, checkPostgreSQLRunning must not guess — it returns an error
// and must not delete a lock file it can't disprove.
func TestCheckPostgreSQLRunning_UnreachablePgIsReadyReturnsError(t *testing.T) {
	baseDir, cleanup := testutil.TempDir(t, "pgctld_pgisready_missing_test")
	defer cleanup()

	dataDir := testutil.CreateDataDir(t, baseDir, true)
	testutil.CreateDeadPIDFile(t, dataDir, testutil.DeadPID)

	// Deliberately no pg_isready anywhere on PATH — not even the real system
	// one, which a test machine with PostgreSQL installed might otherwise pick up.
	binDir := filepath.Join(baseDir, "bin")
	require.NoError(t, os.MkdirAll(binDir, 0o755))
	originalPath := os.Getenv("PATH")
	os.Setenv("PATH", binDir)
	defer os.Setenv("PATH", originalPath)

	config := checkPostgreSQLRunningTestConfig(t, baseDir, dataDir)
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	result, err := checkPostgreSQLRunning(t.Context(), logger, config)
	assert.Error(t, err, "an unreachable pg_isready must surface as an error, not a guess")
	assert.False(t, result)

	_, statErr := os.Stat(filepath.Join(dataDir, "postmaster.pid"))
	assert.NoError(t, statErr, "postmaster.pid must be preserved")
}

// TestCheckPostgreSQLRunning_BrokenExitCodeReturnsError covers pg_isready's
// exit 3 ("no attempt made", e.g. invalid connection parameters): per
// review, this means something is broken in the control plane itself, not
// in postgres, and must be flagged as an error rather than guessed either
// way.
func TestCheckPostgreSQLRunning_BrokenExitCodeReturnsError(t *testing.T) {
	baseDir, cleanup := testutil.TempDir(t, "pgctld_pgisready_broken_test")
	defer cleanup()

	dataDir := testutil.CreateDataDir(t, baseDir, true)
	testutil.CreateDeadPIDFile(t, dataDir, testutil.DeadPID)

	binDir := filepath.Join(baseDir, "bin")
	require.NoError(t, os.MkdirAll(binDir, 0o755))
	testutil.MockBinary(t, binDir, "pg_isready", "exit 3")
	originalPath := os.Getenv("PATH")
	os.Setenv("PATH", binDir+":"+originalPath)
	defer os.Setenv("PATH", originalPath)

	config := checkPostgreSQLRunningTestConfig(t, baseDir, dataDir)
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	result, err := checkPostgreSQLRunning(t.Context(), logger, config)
	assert.Error(t, err, "pg_isready exit 3 must surface as an error, not a guess")
	assert.False(t, result)

	_, statErr := os.Stat(filepath.Join(dataDir, "postmaster.pid"))
	assert.NoError(t, statErr, "postmaster.pid must be preserved")
}

func TestInitializeDataDir(t *testing.T) {
	t.Run("successful initialization", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_initdb_test")
		defer cleanup()

		// baseDir serves as poolerDir; dataDir will be poolerDir/pg_data
		poolerDir := baseDir
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(poolerDir, "pg_data"))

		// Setup mock initdb binary
		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.CreateMockPostgreSQLBinaries(t, binDir)

		// Add to PATH for test
		originalPath := os.Getenv("PATH")
		os.Setenv("PATH", binDir+":"+originalPath)
		defer os.Setenv("PATH", originalPath)

		logger := slog.New(slog.DiscardHandler)
		cfg := PgCtldServiceConfig{
			User:           constants.DefaultPostgresUser,
			Password:       shardsetup.TestPostgresPassword,
			PasswordSource: PasswordSourceEnv,
		}
		err := initializeDataDir(logger, cfg)
		require.NoError(t, err)

		// Verify directory was created (dataDir is poolerDir/pg_data)
		dataDir := filepath.Join(poolerDir, "pg_data")
		assert.DirExists(t, dataDir)

		// Verify PG_VERSION file exists (created by mock)
		assert.FileExists(t, filepath.Join(dataDir, "PG_VERSION"))
	})

	t.Run("fails with invalid directory permissions", func(t *testing.T) {
		// Try to create data dir in a read-only location (simulate permission
		// error). The function initializeDataDir reads the PGDATA env var to
		// determine where to initialize, so we set it to a location that should
		// fail.
		t.Setenv(constants.PgDataDirEnvVar, "/root/impossible_dir")
		logger := slog.New(slog.DiscardHandler)
		cfg := PgCtldServiceConfig{
			User:           constants.DefaultPostgresUser,
			Password:       shardsetup.TestPostgresPassword,
			PasswordSource: PasswordSourceEnv,
		}
		err := initializeDataDir(logger, cfg)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "initdb failed")
	})

	t.Run("panics when PasswordSource is unset", func(t *testing.T) {
		// Validates the programmer-error guard in initializeDataDir. Production
		// callers populate PasswordSource via PgCtlCommand.GetPostgresPassword,
		// which errors out when no source is configured; reaching this code
		// with an unset source means a caller bypassed the resolver.
		baseDir, cleanup := testutil.TempDir(t, "pgctld_initdb_nopw_test")
		defer cleanup()
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(baseDir, "pg_data"))

		logger := slog.New(slog.DiscardHandler)
		cfg := PgCtldServiceConfig{
			User: constants.DefaultPostgresUser,
			// PasswordSource intentionally unset.
		}
		assert.Panics(t, func() { _ = initializeDataDir(logger, cfg) },
			"unset PasswordSource should panic — production callers must go through GetPostgresPassword")
	})

	t.Run("extra initdb args are forwarded to initdb", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_initdb_args_test")
		defer cleanup()

		argsFile := filepath.Join(baseDir, "initdb-args.txt")

		// Mock initdb that records its arguments to a file so we can assert on them.
		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.MockBinary(t, binDir, "initdb", `
echo "$@" > `+argsFile+`
mkdir -p "$2/base"
echo "15.0" > "$2/PG_VERSION"
touch "$2/postgresql.conf"
touch "$2/pg_hba.conf"
`)

		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(baseDir, "pg_data"))

		logger := slog.New(slog.DiscardHandler)
		cfg := PgCtldServiceConfig{
			User:           constants.DefaultPostgresUser,
			Password:       "test-password",
			PasswordSource: PasswordSourceEnv,
			InitdbArgs:     "--locale-provider=icu --icu-locale=en_US.UTF-8",
		}
		err := initializeDataDir(logger, cfg)
		require.NoError(t, err)

		argsBytes, err := os.ReadFile(argsFile)
		require.NoError(t, err)
		argsOut := string(argsBytes)
		assert.Contains(t, argsOut, "--locale-provider=icu")
		assert.Contains(t, argsOut, "--icu-locale=en_US.UTF-8")
	})
}

func TestRunInitdbSQLFiles(t *testing.T) {
	t.Run("executes each file in order with expected psql args", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_init_sql_test")
		defer cleanup()

		argsLog := filepath.Join(baseDir, "psql-args.log")

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.MockBinary(t, binDir, "psql", `echo "$@" >> `+argsLog)
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		fileA := filepath.Join(baseDir, "a.sql")
		fileB := filepath.Join(baseDir, "b.sql")
		require.NoError(t, os.WriteFile(fileA, []byte("CREATE TABLE a();"), 0o644))
		require.NoError(t, os.WriteFile(fileB, []byte("CREATE TABLE b();"), 0o644))

		logger := slog.New(slog.DiscardHandler)
		pg := &pgInstance{
			socketDir: "/tmp",
			port:      5432,
			user:      "postgres",
			logger:    logger,
		}
		err := runInitdbSQLFiles(logger, pg, "mydb", []string{fileA, fileB})
		require.NoError(t, err)

		logBytes, err := os.ReadFile(argsLog)
		require.NoError(t, err)
		lines := strings.Split(strings.TrimSpace(string(logBytes)), "\n")
		require.Len(t, lines, 2, "expected one psql invocation per file")

		assert.Contains(t, lines[0], fileA, "first invocation should reference a.sql")
		assert.Contains(t, lines[1], fileB, "second invocation should reference b.sql")
		for _, line := range lines {
			assert.Contains(t, line, "ON_ERROR_STOP=1")
			assert.Contains(t, line, "-d mydb")
		}
	})

	t.Run("returns error on missing file without invoking psql", func(t *testing.T) {
		logger := slog.New(slog.DiscardHandler)
		// nil pgInstance is safe here: os.Stat runs before the first psql call.
		err := runInitdbSQLFiles(logger, nil, "mydb", []string{"/nonexistent/file.sql"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not accessible")
	})

	t.Run("aborts on first file failure and skips remaining", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_init_sql_fail_test")
		defer cleanup()

		runLog := filepath.Join(baseDir, "psql-runs.log")

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.MockBinary(t, binDir, "psql", `
echo "$@" >> `+runLog+`
if [[ "$*" == *"fail.sql"* ]]; then
    echo "mock psql: simulated failure" >&2
    exit 1
fi
`)
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		failFile := filepath.Join(baseDir, "fail.sql")
		nextFile := filepath.Join(baseDir, "next.sql")
		require.NoError(t, os.WriteFile(failFile, []byte("BAD"), 0o644))
		require.NoError(t, os.WriteFile(nextFile, []byte("OK"), 0o644))

		logger := slog.New(slog.DiscardHandler)
		pg := &pgInstance{
			socketDir: "/tmp",
			port:      5432,
			user:      "postgres",
			logger:    logger,
		}
		err := runInitdbSQLFiles(logger, pg, "mydb", []string{failFile, nextFile})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "fail.sql")

		logBytes, err := os.ReadFile(runLog)
		require.NoError(t, err)
		got := string(logBytes)
		assert.Contains(t, got, "fail.sql", "first file should have been invoked")
		assert.NotContains(t, got, "next.sql", "remaining files must not be invoked after a failure")
	})
}

// TestInitdbSQLExecutionOrder verifies that --pg-initdb-sql-dirs runs before
// --pg-initdb-sql-files: directories establish the base schema; files apply
// targeted overrides on top. This matches the documented ordering in postInitdbSetup.
func TestInitdbSQLExecutionOrder(t *testing.T) {
	baseDir, cleanup := testutil.TempDir(t, "pgctld_sql_order_test")
	defer cleanup()

	argsLog := filepath.Join(baseDir, "psql-args.log")

	binDir := filepath.Join(baseDir, "bin")
	require.NoError(t, os.MkdirAll(binDir, 0o755))
	testutil.MockBinary(t, binDir, "psql", `echo "$@" >> `+argsLog)
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	sqlDir := filepath.Join(baseDir, "migrations")
	require.NoError(t, os.MkdirAll(sqlDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(sqlDir, "schema.sql"), []byte("CREATE TABLE t();"), 0o644))

	patchFile := filepath.Join(baseDir, "patch.sql")
	require.NoError(t, os.WriteFile(patchFile, []byte("ALTER TABLE t ADD COLUMN x int;"), 0o644))

	logger := slog.New(slog.DiscardHandler)
	pg := &pgInstance{
		socketDir: "/tmp",
		port:      5432,
		user:      "postgres",
		logger:    logger,
	}

	// Simulate the postInitdbSetup call order: dirs then files.
	require.NoError(t, runInitdbSQLDirs(logger, pg, "mydb", []string{"myrole:" + sqlDir}))
	require.NoError(t, runInitdbSQLFiles(logger, pg, "mydb", []string{patchFile}))

	logBytes, err := os.ReadFile(argsLog)
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSpace(string(logBytes)), "\n")
	require.Len(t, lines, 2, "expected one psql invocation for the dir and one for the file")

	assert.Contains(t, lines[0], "schema.sql", "dir invocation must come first")
	assert.Contains(t, lines[1], "patch.sql", "file invocation must come second")
}

func TestRunInitdbSQLDirs(t *testing.T) {
	t.Run("runs sql files in lexicographic order under the specified role", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_sql_dirs_test")
		defer cleanup()

		argsLog := filepath.Join(baseDir, "psql-args.log")

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.MockBinary(t, binDir, "psql", `echo "$@" >> `+argsLog)
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		sqlDir := filepath.Join(baseDir, "scripts")
		require.NoError(t, os.MkdirAll(sqlDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(sqlDir, "02-b.sql"), []byte("SELECT 2;"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(sqlDir, "01-a.sql"), []byte("SELECT 1;"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(sqlDir, "README.md"), []byte("ignore me"), 0o644))

		logger := slog.New(slog.DiscardHandler)
		pg := &pgInstance{
			socketDir: "/tmp",
			port:      5432,
			user:      "postgres",
			logger:    logger,
		}
		err := runInitdbSQLDirs(logger, pg, "mydb", []string{"myrole:" + sqlDir})
		require.NoError(t, err)

		logBytes, err := os.ReadFile(argsLog)
		require.NoError(t, err)
		line := strings.TrimSpace(string(logBytes))
		// Single psql invocation for the directory
		require.NotContains(t, line, "\n", "expected a single psql invocation for the directory")
		assert.Contains(t, line, `SET SESSION AUTHORIZATION "myrole"`)
		assert.Contains(t, line, "01-a.sql")
		assert.Contains(t, line, "02-b.sql")
		assert.NotContains(t, line, "README.md")
		assert.Contains(t, line, "RESET SESSION AUTHORIZATION")
		// 01-a.sql must appear before 02-b.sql
		assert.Less(t, strings.Index(line, "01-a.sql"), strings.Index(line, "02-b.sql"))
	})

	t.Run("empty directory is a no-op", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_sql_dirs_empty_test")
		defer cleanup()

		argsLog := filepath.Join(baseDir, "psql-args.log")

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.MockBinary(t, binDir, "psql", `echo "$@" >> `+argsLog)
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		emptyDir := filepath.Join(baseDir, "empty")
		require.NoError(t, os.MkdirAll(emptyDir, 0o755))

		logger := slog.New(slog.DiscardHandler)
		err := runInitdbSQLDirs(logger, nil, "mydb", []string{"myrole:" + emptyDir})
		require.NoError(t, err)
		_, statErr := os.Stat(argsLog)
		assert.True(t, os.IsNotExist(statErr), "psql must not be called for an empty directory")
	})

	t.Run("invalid entry without colon returns error", func(t *testing.T) {
		logger := slog.New(slog.DiscardHandler)
		err := runInitdbSQLDirs(logger, nil, "mydb", []string{"nodirformat"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "role:path")
	})

	t.Run("invalid entry with empty role returns error", func(t *testing.T) {
		logger := slog.New(slog.DiscardHandler)
		err := runInitdbSQLDirs(logger, nil, "mydb", []string{":/tmp/somedir"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "role:path")
	})

	t.Run("unreadable directory returns error", func(t *testing.T) {
		logger := slog.New(slog.DiscardHandler)
		err := runInitdbSQLDirs(logger, nil, "mydb", []string{"myrole:/nonexistent/path"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "cannot read init SQL dir")
	})

	t.Run("psql failure propagates and skips remaining dirs", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_sql_dirs_fail_test")
		defer cleanup()

		runLog := filepath.Join(baseDir, "psql-runs.log")

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.MockBinary(t, binDir, "psql", `
echo "$@" >> `+runLog+`
if [[ "$*" == *"fail-dir"* ]]; then
    echo "mock psql: simulated failure" >&2
    exit 1
fi
`)
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		failDir := filepath.Join(baseDir, "fail-dir")
		nextDir := filepath.Join(baseDir, "next-dir")
		require.NoError(t, os.MkdirAll(failDir, 0o755))
		require.NoError(t, os.MkdirAll(nextDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(failDir, "a.sql"), []byte("BAD"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(nextDir, "b.sql"), []byte("OK"), 0o644))

		logger := slog.New(slog.DiscardHandler)
		pg := &pgInstance{
			socketDir: "/tmp",
			port:      5432,
			user:      "postgres",
			logger:    logger,
		}
		err := runInitdbSQLDirs(logger, pg, "mydb", []string{"myrole:" + failDir, "myrole:" + nextDir})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "init SQL dir failed")

		logBytes, err := os.ReadFile(runLog)
		require.NoError(t, err)
		got := string(logBytes)
		assert.Contains(t, got, "fail-dir", "first dir should have been invoked")
		assert.NotContains(t, got, "next-dir", "second dir must not be invoked after failure")
	})
}

func TestReadLogTail(t *testing.T) {
	tests := []struct {
		name     string
		content  string
		lines    int
		expected string
	}{
		{
			name:     "normal case with trailing newline",
			content:  "line1\nline2\nline3\nline4\nline5\n",
			lines:    3,
			expected: "line3\nline4\nline5",
		},
		{
			name:     "fewer lines than requested",
			content:  "line1\nline2\n",
			lines:    5,
			expected: "line1\nline2",
		},
		{
			name:     "empty file",
			content:  "",
			lines:    5,
			expected: "(empty log file)",
		},
		{
			name:     "whitespace only",
			content:  "  \n\n  \n",
			lines:    5,
			expected: "(empty log file)",
		},
		{
			name:     "exact number of lines",
			content:  "line1\nline2\nline3",
			lines:    3,
			expected: "line1\nline2\nline3",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create temp file with content
			tmpDir, cleanup := testutil.TempDir(t, "log_tail_test")
			defer cleanup()

			logPath := filepath.Join(tmpDir, "test.log")
			err := os.WriteFile(logPath, []byte(tt.content), 0o644)
			require.NoError(t, err)

			result := readLogTail(logPath, tt.lines)
			assert.Equal(t, tt.expected, result)
		})
	}

	t.Run("file not found", func(t *testing.T) {
		result := readLogTail("/nonexistent/path/log.txt", 10)
		assert.Contains(t, result, "failed to read log")
	})
}

func TestWaitForPostgreSQL(t *testing.T) {
	t.Run("server becomes ready immediately", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_wait_test")
		defer cleanup()

		// Create initialized data directory with postgresql.conf
		testutil.CreateDataDir(t, baseDir, true)

		// Setup mock pg_isready that succeeds
		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.CreateMockPostgreSQLBinaries(t, binDir)

		originalPath := os.Getenv("PATH")
		os.Setenv("PATH", binDir+":"+originalPath)
		defer os.Setenv("PATH", originalPath)

		// Create config that matches the test setup
		config, err := pgctld.NewPostgresCtlConfig(
			5432,
			constants.DefaultPostgresUser,
			constants.DefaultPostgresDatabase,
			30, // timeout
			pgctld.PostgresDataDir(),
			pgctld.PostgresConfigFile(),
			baseDir,
			"localhost",
			pgctld.PostgresSocketDir(baseDir),
		)
		require.NoError(t, err)

		logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
		err = waitForPostgreSQLWithConfig(t.Context(), logger, config)
		assert.NoError(t, err)
	})

	t.Run("timeout waiting for server", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_timeout_test")
		defer cleanup()

		// Keep a mock server alive so a delayed poll cannot mistake this for a crash.
		dataDir := testutil.CreateDataDir(t, baseDir, true)
		testutil.CreatePIDFile(t, dataDir, 0)

		// Create mock pg_isready that always fails
		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.MockBinary(t, binDir, "pg_isready", "exit 1")

		originalPath := os.Getenv("PATH")
		os.Setenv("PATH", binDir+":"+originalPath)
		defer os.Setenv("PATH", originalPath)

		// Create config with short timeout for test
		config, err := pgctld.NewPostgresCtlConfig(
			5432,
			"postgres",
			"postgres",
			1, // 1 second timeout
			pgctld.PostgresDataDir(),
			pgctld.PostgresConfigFile(),
			baseDir,
			"localhost",
			pgctld.PostgresSocketDir(baseDir),
		)
		require.NoError(t, err)

		logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
		err = waitForPostgreSQLWithConfig(t.Context(), logger, config)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "did not become ready")
	})
}

// Readiness is noticed within about a poll interval of postgres becoming ready, not at
// the next whole second.
func TestWaitForPostgreSQLNoticesReadinessPromptly(t *testing.T) {
	const wholeSecond = time.Second
	wait := func(t *testing.T, pgIsReadyScript string) (time.Duration, string) {
		t.Helper()
		baseDir, cleanup := testutil.TempDir(t, "pgctld_ready_prompt_test")
		defer cleanup()
		testutil.CreateDataDir(t, baseDir, true)

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.MockBinary(t, binDir, "pg_isready", strings.ReplaceAll(pgIsReadyScript, "COUNTER", filepath.Join(baseDir, "calls")))
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		config, err := pgctld.NewPostgresCtlConfig(5432, "postgres", "postgres", 30,
			pgctld.PostgresDataDir(), pgctld.PostgresConfigFile(), baseDir, "localhost", pgctld.PostgresSocketDir(baseDir))
		require.NoError(t, err)

		var logs strings.Builder
		start := time.Now()
		err = waitForPostgreSQLWithConfig(t.Context(), slog.New(slog.NewTextHandler(&logs, nil)), config)
		elapsed := time.Since(start)
		require.NoError(t, err)
		return elapsed, logs.String()
	}

	t.Run("ready at the first check", func(t *testing.T) {
		elapsed, _ := wait(t, "exit 0")
		assert.Less(t, elapsed, wholeSecond)
	})

	t.Run("ready at the third check", func(t *testing.T) {
		// The first two checks fail, as they do while postgres is still starting.
		elapsed, logs := wait(t, `n=$(cat COUNTER 2>/dev/null || echo 0); n=$((n+1)); echo $n > COUNTER; [ "$n" -ge 3 ] && exit 0; exit 2`)
		assert.Less(t, elapsed, wholeSecond)
		assert.Contains(t, logs, "attempts=3")
	})
}

func TestWaitForPostgreSQLCrashDetection(t *testing.T) {
	t.Run("detects crashed process", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_crash_test")
		defer cleanup()

		// Create initialized data directory
		dataDir := testutil.CreateDataDir(t, baseDir, true)

		// Create PID file with non-existent PID (simulates crashed process)
		testutil.CreateDeadPIDFile(t, dataDir, testutil.DeadPID)

		// Create mock pg_isready that always fails
		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.MockBinary(t, binDir, "pg_isready", "exit 1")

		originalPath := os.Getenv("PATH")
		os.Setenv("PATH", binDir+":"+originalPath)
		defer os.Setenv("PATH", originalPath)

		config, err := pgctld.NewPostgresCtlConfig(
			5432,
			"postgres",
			"postgres",
			5, // 5 second timeout
			pgctld.PostgresDataDir(),
			pgctld.PostgresConfigFile(),
			baseDir,
			"localhost",
			pgctld.PostgresSocketDir(baseDir),
		)
		require.NoError(t, err)

		logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
		err = waitForPostgreSQLWithConfig(t.Context(), logger, config)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "crashed")
	})
}
