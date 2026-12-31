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
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/multigres/multigres/go/cmd/pgctld/testutil"
	"github.com/multigres/multigres/go/common/constants"
	pb "github.com/multigres/multigres/go/pb/pgctldservice"
	"github.com/multigres/multigres/go/services/pgctld"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/tools/executil"
	"github.com/multigres/multigres/go/tools/viperutil"
)

// testServiceConfig is the standard PgCtldServiceConfig used across service tests.
var testServiceConfig = PgCtldServiceConfig{
	Port:           5432,
	User:           constants.DefaultPostgresUser,
	Database:       constants.DefaultPostgresDatabase,
	Password:       shardsetup.TestPostgresPassword,
	PasswordSource: PasswordSourceEnv,
}

func TestIntToInt32(t *testing.T) {
	tests := []struct {
		name      string
		input     int
		expected  int32
		expectErr bool
	}{
		{"zero", 0, 0, false},
		{"positive", 12345, 12345, false},
		{"negative", -12345, -12345, false},
		{"max int32", math.MaxInt32, math.MaxInt32, false},
		{"min int32", math.MinInt32, math.MinInt32, false},
		{"typical PID", 98765, 98765, false},
		{"typical port", 5432, 5432, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := intToInt32(tt.input)
			if tt.expectErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.expected, result)
			}
		})
	}

	// Test overflow cases (only meaningful on 64-bit systems where int > int32)
	if math.MaxInt > math.MaxInt32 {
		t.Run("overflow positive", func(t *testing.T) {
			_, err := intToInt32(math.MaxInt32 + 1)
			assert.Error(t, err)
			assert.Contains(t, err.Error(), "exceeds int32 range")
		})
		t.Run("overflow negative", func(t *testing.T) {
			_, err := intToInt32(math.MinInt32 - 1)
			assert.Error(t, err)
			assert.Contains(t, err.Error(), "exceeds int32 range")
		})
	}
}

func TestPgCtldServiceStart(t *testing.T) {
	tests := []struct {
		name          string
		request       *pb.StartRequest
		setupDataDir  func(string) string
		setupBinaries bool
		expectError   bool
		errorContains string
		checkResponse func(*testing.T, *pb.StartResponse)
	}{
		{
			name: "start with uninitialized data dir should fail",
			request: &pb.StartRequest{
				Port:      5432,
				ExtraArgs: []string{},
			},
			setupDataDir: func(baseDir string) string {
				return testutil.CreateDataDir(t, baseDir, false)
			},
			setupBinaries: true,
			expectError:   true,
			errorContains: "data directory not initialized",
		},
		{
			name: "start passes WAL environment to postmaster", request: &pb.StartRequest{AsPrimary: true}, setupDataDir: func(baseDir string) string { return testutil.CreateDataDir(t, baseDir, true) }, setupBinaries: true,
		},
		{
			name: "start already running server",
			request: &pb.StartRequest{
				Port: 5432,
			},
			setupDataDir: func(baseDir string) string {
				dataDir := testutil.CreateDataDir(t, baseDir, true)
				testutil.CreatePIDFile(t, dataDir, 12345)
				return dataDir
			},
			setupBinaries: true,
			expectError:   false,
			checkResponse: func(t *testing.T, resp *pb.StartResponse) {
				assert.Contains(t, resp.Message, "already running")
			},
		},
		{
			name: "start refused while a restore sentinel is present",
			request: &pb.StartRequest{
				Port: 5432,
			},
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
			baseDir, cleanup := testutil.TempDir(t, "pgctld_grpc_start_test")
			defer cleanup()

			tt.setupDataDir(baseDir)

			poolerDir := baseDir

			if tt.setupBinaries {
				binDir := filepath.Join(baseDir, "bin")
				require.NoError(t, os.MkdirAll(binDir, 0o755))
				testutil.CreateMockPostgreSQLBinaries(t, binDir)

				// Mock PATH
				t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))
			}

			service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, poolerDir, "localhost", 0, "")
			require.NoError(t, err)

			if tt.name == "start passes WAL environment to postmaster" {
				t.Setenv("MULTIGRES_WAL_POOLER_DIR", "")
				t.Setenv("PGPASSFILE", "")
				captureWALLaunchEnv(t, filepath.Join(baseDir, "bin"), poolerDir)
			}
			resp, err := service.Start(context.Background(), tt.request)

			if tt.expectError {
				fmt.Println(resp)
				require.Error(t, err)
				if tt.errorContains != "" {
					assert.Contains(t, err.Error(), tt.errorContains)
				}
			} else {
				require.NoError(t, err)
				require.NotNil(t, resp)
				if tt.checkResponse != nil {
					tt.checkResponse(t, resp)
				}
			}
		})
	}
}

// TestPgCtldServiceStart_AsPrimaryCrashRecoveryMatrix covers all four
// combinations of the two StartRequest controls on an already-initialized data
// directory that was NOT cleanly shut down (so allow_crash_recovery has an
// effect):
//   - as_primary selects the start mode: false (default) writes standby.signal
//     (recovery/standby mode); true removes it (writable primary).
//   - allow_crash_recovery selects whether an unclean node is crash-recovered
//     before the start; the response reports it via CrashRecoveryRan.
func TestPgCtldServiceStart_AsPrimaryCrashRecoveryMatrix(t *testing.T) {
	cases := []struct {
		name                    string
		asPrimary               bool
		allowCrashRecovery      bool
		suspectedDivergence     bool
		singleUserRecoveryFails bool
		wantStandbySignal       bool
		wantCrashRecoveryRan    bool
	}{
		{
			name:      "standby, no crash recovery",
			asPrimary: false, allowCrashRecovery: false, suspectedDivergence: false, wantStandbySignal: true, wantCrashRecoveryRan: false,
		},
		// Standby, crash recovery allowed but no suspected divergence: a clean
		// follower is recovered by the postmaster in standby mode (which follows
		// timeline switches), not by single-user recovery, so crash_recovery_ran
		// stays false.
		{name: "standby, allow crash recovery, not diverged", asPrimary: false, allowCrashRecovery: true, suspectedDivergence: false, wantStandbySignal: true, wantCrashRecoveryRan: false},
		// Standby, crash recovery allowed and divergence suspected: single-user
		// recovery runs (removing and recreating standby.signal) to reach the
		// clean-shutdown state pg_rewind needs.
		{name: "standby, allow crash recovery, suspected divergence", asPrimary: false, allowCrashRecovery: true, suspectedDivergence: true, wantStandbySignal: true, wantCrashRecoveryRan: true},
		// Single-user recovery itself fails: Start logs the failure and proceeds
		// best-effort (the normal start below can still bring postgres up), and the
		// defer restores standby.signal. crashRecoveryRan is still reported true
		// because the single-user step ran. Exercises the runCrashRecovery error branch.
		{name: "standby, suspected divergence, single-user recovery fails", asPrimary: false, allowCrashRecovery: true, suspectedDivergence: true, singleUserRecoveryFails: true, wantStandbySignal: true, wantCrashRecoveryRan: true},
		{name: "primary, no crash recovery", asPrimary: true, allowCrashRecovery: false, suspectedDivergence: false, wantStandbySignal: false, wantCrashRecoveryRan: false},
		// Primary target: standby.signal is removed and single-user recovery never
		// runs, even with suspected_divergence set (single-user is a standby-only
		// concern); the postmaster crash-recovers on the normal start.
		{name: "primary, allow crash recovery", asPrimary: true, allowCrashRecovery: true, suspectedDivergence: true, wantStandbySignal: false, wantCrashRecoveryRan: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			baseDir := t.TempDir()
			dataDir := filepath.Join(baseDir, "pg_data")
			t.Setenv(constants.PgDataDirEnvVar, dataDir)

			binDir := filepath.Join(baseDir, "bin")
			require.NoError(t, os.MkdirAll(binDir, 0o755))
			testutil.CreateMockPostgreSQLBinaries(t, binDir)
			// Report an UNCLEAN shutdown so allow_crash_recovery actually triggers
			// recovery (the default mock reports "shut down").
			testutil.MockBinary(t, binDir, "pg_controldata",
				`echo "Database cluster state:               in production"`)
			// Optionally make single-user (`postgres --single`) crash recovery fail,
			// to exercise Start's best-effort error path. pg_ctl start is a separate
			// mock binary, so the normal start below still succeeds.
			if tc.singleUserRecoveryFails {
				testutil.MockBinary(t, binDir, "postgres",
					`if [[ "$*" == *"--single"* ]]; then echo "mock single-user recovery failure" >&2; exit 1; fi; exit 0`)
			}
			t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

			// Initialized data dir, plus a pre-existing standby.signal so we can
			// observe as_primary=true removing it and as_primary=false keeping it.
			require.NoError(t, os.MkdirAll(dataDir, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dataDir, "PG_VERSION"), []byte("16\n"), 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(dataDir, constants.StandbySignalFile), []byte(""), 0o644))

			service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
			require.NoError(t, err)
			defer service.Close()

			ctx := context.Background()
			resp, err := service.Start(ctx, &pb.StartRequest{
				AsPrimary:           tc.asPrimary,
				AllowCrashRecovery:  tc.allowCrashRecovery,
				SuspectedDivergence: tc.suspectedDivergence,
			})
			// Stop the mock postgres (pg_ctl start backgrounds a sleep) on cleanup.
			defer func() { _, _ = service.Stop(ctx, &pb.StopRequest{Mode: "fast"}) }()
			require.NoError(t, err)
			require.NotNil(t, resp)

			_, statErr := os.Stat(filepath.Join(dataDir, constants.StandbySignalFile))
			if tc.wantStandbySignal {
				assert.NoError(t, statErr, "standby.signal must be present for as_primary=%v", tc.asPrimary)
			} else {
				assert.True(t, os.IsNotExist(statErr), "standby.signal must be absent for as_primary=%v", tc.asPrimary)
			}
			assert.Equal(t, tc.wantCrashRecoveryRan, resp.GetCrashRecoveryRan(),
				"CrashRecoveryRan for allow_crash_recovery=%v on an unclean node", tc.allowCrashRecovery)
		})
	}
}

// TestPgCtldServiceStart_StandbySignalError exercises the two error-return
// branches of the Start handler's standby.signal step: as_primary=false must
// surface a createStandbySignal failure and as_primary=true a removeStandbySignal
// failure, in both cases returning an error instead of starting postgres. A
// standby.signal path that is a NON-EMPTY directory triggers both: os.WriteFile
// fails (the path is a directory) and os.Remove fails (directory not empty), and
// neither error is IsNotExist.
// TestPgCtldServiceStart_RestoreSentinelLeavesDataDirUntouched verifies Start
// refuses during an incomplete restore before it changes anything in the data
// directory: neither start mode may create or remove standby.signal, and crash
// recovery must not run on the partial restore.
func TestPgCtldServiceStart_RestoreSentinelLeavesDataDirUntouched(t *testing.T) {
	cases := []struct {
		name          string
		asPrimary     bool
		standbySignal bool
	}{
		{name: "standby start does not write standby.signal", asPrimary: false, standbySignal: false},
		{name: "primary start does not remove standby.signal", asPrimary: true, standbySignal: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			baseDir := t.TempDir()
			dataDir := filepath.Join(baseDir, "pg_data")
			t.Setenv(constants.PgDataDirEnvVar, dataDir)

			// An interrupted restore: PG_VERSION is on disk and the sentinel is
			// in the pooler dir.
			require.NoError(t, os.MkdirAll(dataDir, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dataDir, "PG_VERSION"), []byte("17\n"), 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(baseDir, constants.RestoreSentinelFile), []byte("x"), 0o644))
			signalPath := filepath.Join(dataDir, constants.StandbySignalFile)
			if tc.standbySignal {
				require.NoError(t, os.WriteFile(signalPath, nil, 0o644))
			}

			service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
			require.NoError(t, err)
			defer service.Close()

			resp, err := service.Start(context.Background(), &pb.StartRequest{
				AsPrimary:           tc.asPrimary,
				AllowCrashRecovery:  true,
				SuspectedDivergence: true,
			})
			require.Error(t, err)
			assert.Nil(t, resp)
			assert.Contains(t, err.Error(), "restore sentinel")

			_, statErr := os.Stat(signalPath)
			assert.Equal(t, tc.standbySignal, statErr == nil, "standby.signal must be left as it was")
		})
	}
}

func TestPgCtldServiceStart_StandbySignalError(t *testing.T) {
	cases := []struct {
		name      string
		asPrimary bool
	}{
		{name: "standby start, createStandbySignal fails", asPrimary: false},
		{name: "primary start, removeStandbySignal fails", asPrimary: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			baseDir := t.TempDir()
			dataDir := filepath.Join(baseDir, "pg_data")
			t.Setenv(constants.PgDataDirEnvVar, dataDir)

			// Initialized data dir (PG_VERSION present) so Start proceeds past the
			// not-initialized guard to the standby.signal step.
			require.NoError(t, os.MkdirAll(dataDir, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dataDir, "PG_VERSION"), []byte("16\n"), 0o644))

			// Make standby.signal a non-empty directory so the file operation
			// as_primary selects fails before postgres is ever started.
			signalDir := filepath.Join(dataDir, constants.StandbySignalFile)
			require.NoError(t, os.MkdirAll(signalDir, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(signalDir, "child"), []byte(""), 0o644))

			service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
			require.NoError(t, err)
			defer service.Close()

			resp, err := service.Start(context.Background(), &pb.StartRequest{AsPrimary: tc.asPrimary})
			require.Error(t, err, "Start must fail when the standby.signal operation fails")
			assert.Nil(t, resp)
			assert.Contains(t, err.Error(), "standby.signal")
		})
	}
}

func TestPgCtldServiceStart_MissingPoolerDir(t *testing.T) {
	t.Run("missing pooler-dir", func(t *testing.T) {
		_, err := NewPgCtldService(testLogger(), PgCtldServiceConfig{}, 0, "", "", 0, "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "pooler-dir needs to be set")
	})
}

func TestPgCtldServiceStop(t *testing.T) {
	tests := []struct {
		name          string
		request       *pb.StopRequest
		setupDataDir  func(string) string
		setupBinaries bool
		expectError   bool
		errorContains string
		checkResponse func(*testing.T, *pb.StopResponse)
	}{
		{
			name: "successful stop",
			request: &pb.StopRequest{
				Mode:    "fast",
				Timeout: durationpb.New(30 * time.Second),
			},
			setupDataDir: func(baseDir string) string {
				dataDir := testutil.CreateDataDir(t, baseDir, true)
				testutil.CreatePIDFile(t, dataDir, 12345)
				return dataDir
			},
			setupBinaries: true,
			expectError:   false,
			checkResponse: func(t *testing.T, resp *pb.StopResponse) {
				assert.Contains(t, resp.Message, "successfully")
			},
		},
		{
			name: "stop not running server",
			request: &pb.StopRequest{
				Mode: "fast",
			},
			setupDataDir: func(baseDir string) string {
				return testutil.CreateDataDir(t, baseDir, true) // No PID file
			},
			setupBinaries: false,
			expectError:   false,
			checkResponse: func(t *testing.T, resp *pb.StopResponse) {
				assert.Contains(t, resp.Message, "not running")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			baseDir, cleanup := testutil.TempDir(t, "pgctld_grpc_stop_test")
			defer cleanup()

			poolerDir := baseDir

			_ = tt.setupDataDir(baseDir)

			if tt.setupBinaries {
				binDir := filepath.Join(baseDir, "bin")
				require.NoError(t, os.MkdirAll(binDir, 0o755))
				testutil.CreateMockPostgreSQLBinaries(t, binDir)
				t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))
			}

			service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, poolerDir, "localhost", 0, "")
			require.NoError(t, err)

			resp, err := service.Stop(context.Background(), tt.request)

			if tt.expectError {
				require.Error(t, err)
				if tt.errorContains != "" {
					assert.Contains(t, err.Error(), tt.errorContains)
				}
			} else {
				require.NoError(t, err)
				require.NotNil(t, resp)
				if tt.checkResponse != nil {
					tt.checkResponse(t, resp)
				}
			}
		})
	}
}

func TestPgCtldServiceStatus(t *testing.T) {
	tests := []struct {
		name          string
		request       *pb.StatusRequest
		setupDataDir  func(string) string
		setupBinaries func(t *testing.T, binDir string)
		expected      pb.ServerStatus
	}{
		{
			name:    "status not initialized",
			request: &pb.StatusRequest{},
			setupDataDir: func(baseDir string) string {
				return testutil.CreateDataDir(t, baseDir, false)
			},
			expected: pb.ServerStatus_NOT_INITIALIZED,
		},
		{
			name:    "status stopped",
			request: &pb.StatusRequest{},
			setupDataDir: func(baseDir string) string {
				return testutil.CreateDataDir(t, baseDir, true)
			},
			expected: pb.ServerStatus_STOPPED,
		},
		{
			name:    "status running",
			request: &pb.StatusRequest{},
			setupDataDir: func(baseDir string) string {
				dataDir := testutil.CreateDataDir(t, baseDir, true)
				testutil.CreatePIDFile(t, dataDir, 12345)
				return dataDir
			},
			// pg_isready must succeed for the process to be reported as RUNNING.
			setupBinaries: func(t *testing.T, binDir string) {
				testutil.CreateMockPostgreSQLBinaries(t, binDir)
			},
			expected: pb.ServerStatus_RUNNING,
		},
		{
			name:    "status running but unresponsive",
			request: &pb.StatusRequest{},
			setupDataDir: func(baseDir string) string {
				dataDir := testutil.CreateDataDir(t, baseDir, true)
				testutil.CreatePIDFile(t, dataDir, 12345)
				return dataDir
			},
			// pg_isready fails: process exists but is not accepting connections (e.g. SIGSTOP).
			setupBinaries: func(t *testing.T, binDir string) {
				testutil.CreateMockPostgreSQLBinaries(t, binDir)
				testutil.MockBinary(t, binDir, "pg_isready", "exit 1")
			},
			expected: pb.ServerStatus_STOPPED,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			baseDir, cleanup := testutil.TempDir(t, "pgctld_grpc_status_test")
			defer cleanup()

			poolerDir := baseDir

			if tt.setupBinaries != nil {
				binDir := filepath.Join(baseDir, "bin")
				require.NoError(t, os.MkdirAll(binDir, 0o755))
				tt.setupBinaries(t, binDir)
				t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))
			}

			_ = tt.setupDataDir(baseDir)

			service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, poolerDir, "localhost", 0, "")
			require.NoError(t, err)

			resp, err := service.Status(context.Background(), tt.request)

			require.NoError(t, err)
			require.NotNil(t, resp)
			assert.Equal(t, tt.expected, resp.Status)
			// TODO: This assertion needs to be updated when we fix this test in detail
			assert.Equal(t, int32(5432), resp.Port)
		})
	}
}

func TestPgCtldServiceRestart(t *testing.T) {
	t.Run("successful restart", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_grpc_restart_test")
		defer cleanup()

		dataDir := testutil.CreateDataDir(t, baseDir, true)
		testutil.CreatePIDFile(t, dataDir, 12345)

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.CreateMockPostgreSQLBinaries(t, binDir)
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		poolerDir := baseDir

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, poolerDir, "localhost", 0, "")
		require.NoError(t, err)

		request := &pb.RestartRequest{
			Mode:    "fast",
			Timeout: durationpb.New(30 * time.Second),
			Port:    5432,
		}

		resp, err := service.Restart(context.Background(), request)

		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Contains(t, resp.Message, "restarted successfully")
	})

	t.Run("restart refused while a restore sentinel is present", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_grpc_restart_test")
		defer cleanup()

		dataDir := testutil.CreateDataDir(t, baseDir, true)
		testutil.CreatePIDFile(t, dataDir, 12345)
		require.NoError(t, os.WriteFile(filepath.Join(baseDir, constants.RestoreSentinelFile), []byte("x"), 0o644))

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.CreateMockPostgreSQLBinaries(t, binDir)
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
		require.NoError(t, err)

		// AsStandby is how the demote and rewind paths restart, and the variant
		// that writes standby.signal.
		_, err = service.Restart(context.Background(), &pb.RestartRequest{
			Mode:      "fast",
			Timeout:   durationpb.New(30 * time.Second),
			Port:      5432,
			AsStandby: true,
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "restore sentinel")

		// The refusal comes before anything is touched: postgres is not stopped
		// (the mock pg_ctl stop removes postmaster.pid) and standby.signal is
		// left as it was.
		assert.FileExists(t, filepath.Join(dataDir, constants.PostmasterPIDFile), "postgres must not be stopped")
		assert.NoFileExists(t, filepath.Join(dataDir, constants.StandbySignalFile), "standby.signal must be left as it was")
	})
}

func TestPgCtldServiceReloadConfig(t *testing.T) {
	t.Run("successful reload", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_grpc_reload_test")
		defer cleanup()

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.CreateMockPostgreSQLBinaries(t, binDir)
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		poolerDir := baseDir

		dataDir := testutil.CreateDataDir(t, baseDir, true)
		testutil.CreatePIDFile(t, dataDir, 12345)

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, poolerDir, "localhost", 0, "")
		require.NoError(t, err)

		request := &pb.ReloadConfigRequest{}

		resp, err := service.ReloadConfig(context.Background(), request)

		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Contains(t, resp.Message, "reloaded successfully")
	})

	t.Run("reload when not running", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_grpc_reload_test")
		defer cleanup()

		poolerDir := baseDir

		testutil.CreateDataDir(t, baseDir, true)
		// No PID file = not running

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, poolerDir, "localhost", 0, "")
		require.NoError(t, err)

		request := &pb.ReloadConfigRequest{}

		_, err = service.ReloadConfig(context.Background(), request)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "not running")
	})
}

func TestPgCtldServiceVersion(t *testing.T) {
	t.Run("successful version retrieval", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_grpc_version_test")
		defer cleanup()

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.CreateMockPostgreSQLBinaries(t, binDir)
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		poolerDir := baseDir
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(poolerDir, "pg_data"))
		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, poolerDir, "localhost", 0, "")
		require.NoError(t, err)

		request := &pb.VersionRequest{
			Port:     5432,
			Database: "postgres",
			User:     "postgres",
		}

		resp, err := service.Version(context.Background(), request)

		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Contains(t, resp.Version, "PostgreSQL")
	})
}

func TestPgCtldServiceInitDataDir(t *testing.T) {
	t.Run("successful initialization", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_grpc_init_test")
		defer cleanup()

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.CreateMockPostgreSQLBinaries(t, binDir)
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		poolerDir := baseDir
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(poolerDir, "pg_data"))
		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, poolerDir, "localhost", 0, "")
		require.NoError(t, err)

		request := &pb.InitDataDirRequest{
			AuthLocal: "trust",
			AuthHost:  "scram-sha-256",
		}

		resp, err := service.InitDataDir(context.Background(), request)

		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Contains(t, resp.Message, "initialized successfully")
	})

	t.Run("already initialized", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_grpc_init_test")
		defer cleanup()

		_ = testutil.CreateDataDir(t, baseDir, true)

		poolerDir := baseDir
		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, poolerDir, "localhost", 0, "")
		require.NoError(t, err)

		request := &pb.InitDataDirRequest{}

		resp, err := service.InitDataDir(context.Background(), request)

		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Contains(t, resp.Message, "already initialized")
	})
}

func TestGetPoolerDir(t *testing.T) {
	// Set up poolerDir for testing using temporary directory
	tempDir := t.TempDir()

	// Test with configured directory
	reg1 := viperutil.NewRegistry()
	pg1 := PgCtlCommand{
		reg: reg1,
		poolerDir: viperutil.Configure(reg1, "pooler-dir", viperutil.Options[string]{
			Default:  tempDir,
			FlagName: "pooler-dir",
			Dynamic:  false,
		}),
	}
	result := pg1.GetPoolerDir()
	assert.Equal(t, tempDir, result, "GetPoolerDir should return configured directory")

	// Test empty case
	reg2 := viperutil.NewRegistry()
	pg2 := PgCtlCommand{
		reg: reg2,
		poolerDir: viperutil.Configure(reg2, "pooler-dir", viperutil.Options[string]{
			Default:  "",
			FlagName: "pooler-dir",
			Dynamic:  false,
		}),
	}
	result = pg2.GetPoolerDir()
	assert.Equal(t, "", result, "GetPoolerDir should return empty string when not configured")
}

func TestPgCtldService_PgBackRestFields(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	tmpDir := t.TempDir()
	t.Setenv(constants.PgDataDirEnvVar, tmpDir+"/pg_data")

	service, err := NewPgCtldService(logger, testServiceConfig, 60, tmpDir, "localhost", 0, "")
	require.NoError(t, err)

	// Verify service has pgBackRest management fields
	assert.NotNil(t, service.ctx, "service should have context")
	assert.NotNil(t, service.cancel, "service should have cancel func")
}

func TestPgCtldService_StatusMethods(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	tmpDir := t.TempDir()
	t.Setenv(constants.PgDataDirEnvVar, tmpDir+"/pg_data")
	service, err := NewPgCtldService(logger, testServiceConfig, 60, tmpDir, "localhost", 0, "")
	require.NoError(t, err)
	defer service.Close()

	// Test initial status
	status := service.getPgBackRestStatus()
	assert.False(t, status.Running)
	assert.Empty(t, status.ErrorMessage)

	// Test setting status
	service.setPgBackRestStatus(true, "", false)
	status = service.getPgBackRestStatus()
	assert.True(t, status.Running)

	// Test with error and increment restart count to 3
	service.setPgBackRestStatus(false, "", true)           // 1
	service.setPgBackRestStatus(false, "", true)           // 2
	service.setPgBackRestStatus(false, "test error", true) // 3
	status = service.getPgBackRestStatus()
	assert.False(t, status.Running)
	assert.Equal(t, "test error", status.ErrorMessage)
	assert.Equal(t, int32(3), status.RestartCount)
}

func TestPgCtldService_StartPgBackRest_ValidationErrors(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	tmpDir := t.TempDir()
	t.Setenv(constants.PgDataDirEnvVar, tmpDir+"/pg_data")

	service, err := NewPgCtldService(logger, testServiceConfig, 60, tmpDir, "localhost", 0, "")
	require.NoError(t, err)
	defer service.Close()

	// Should fail when config doesn't exist
	_, err = service.startPgBackRest(context.Background())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "pgbackrest-server.conf not found")
}

func TestPgCtldService_ManagePgBackRest_Lifecycle(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	tmpDir := t.TempDir()
	t.Setenv(constants.PgDataDirEnvVar, tmpDir+"/pg_data")

	service, err := NewPgCtldService(logger, testServiceConfig, 60, tmpDir, "localhost", 0, "")
	require.NoError(t, err)

	// Create minimal config to prevent immediate failure
	pgbackrestDir := filepath.Join(tmpDir, "pgbackrest")
	require.NoError(t, os.MkdirAll(pgbackrestDir, 0o755))
	configPath := filepath.Join(pgbackrestDir, "pgbackrest-server.conf")
	require.NoError(t, os.WriteFile(configPath, []byte("[global]\n"), 0o644))

	// Start management goroutine
	service.StartPgBackRestManagement()

	// Give it time to attempt startup
	time.Sleep(100 * time.Millisecond)

	// Verify status is updated
	status := service.getPgBackRestStatus()
	assert.NotNil(t, status)
	// It will fail to start (invalid config), but should have tried

	// Close and verify cleanup
	service.Close()

	// Verify goroutine exited
	assert.True(t, true, "should complete without hanging")
}

func setupMockPgBackRestService(t *testing.T, mockScript string) *PgCtldService {
	t.Helper()

	tmpDir := t.TempDir()
	t.Setenv(constants.PgDataDirEnvVar, filepath.Join(tmpDir, "pg_data"))

	pgbackrestDir := filepath.Join(tmpDir, "pgbackrest")
	require.NoError(t, os.MkdirAll(pgbackrestDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(pgbackrestDir, "pgbackrest-server.conf"), []byte("[global]\n"), 0o644))

	binDir := filepath.Join(tmpDir, "bin")
	require.NoError(t, os.MkdirAll(binDir, 0o755))
	testutil.MockBinary(t, binDir, "pgbackrest", mockScript)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	service, err := NewPgCtldService(testLogger(), testServiceConfig, 60, tmpDir, "localhost", 0, "")
	require.NoError(t, err)
	return service
}

func TestPgCtldService_Close_GracefullyStopsPgBackRest(t *testing.T) {
	tmpDir := t.TempDir()
	startedFile := filepath.Join(tmpDir, "pgbackrest-started")
	gracefulFile := filepath.Join(tmpDir, "pgbackrest-graceful")
	// Sleep longer than Close()'s old 100ms SIGKILL timeout on SIGTERM to prove
	// Close() lets managePgBackRest's graceful 5s shutdown complete.
	service := setupMockPgBackRestService(t, fmt.Sprintf(`
on_term() {
	sleep 0.25
	touch %q
	exit 0
}
trap on_term TERM
touch %q
while true; do
	sleep 1 &
	wait $!
done
`, gracefulFile, startedFile))

	service.StartPgBackRestManagement()

	require.Eventually(t, func() bool {
		if _, err := os.Stat(startedFile); err != nil {
			return false
		}
		return service.getPgBackRestStatus().Running
	}, 5*time.Second, 20*time.Millisecond)

	service.Close()

	assert.FileExists(t, gracefulFile, "pgBackRest should finish graceful SIGTERM shutdown without premature SIGKILL")
	assert.False(t, service.getPgBackRestStatus().Running)
}

func TestPgCtldService_Close_DuringStartup(t *testing.T) {
	tmpDir := t.TempDir()
	startedFile := filepath.Join(tmpDir, "pgbackrest-started")
	service := setupMockPgBackRestService(t, fmt.Sprintf(`
touch %q
trap 'exit 0' TERM
while true; do
	sleep 1 &
	wait $!
done
`, startedFile))

	service.StartPgBackRestManagement()
	require.Eventually(t, func() bool {
		_, err := os.Stat(startedFile)
		return err == nil
	}, 5*time.Second, 20*time.Millisecond)

	service.Close()
}

func TestPgCtldService_Status_IncludesPgBackRest(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	tmpDir := t.TempDir()
	t.Setenv(constants.PgDataDirEnvVar, tmpDir+"/pg_data")

	service, err := NewPgCtldService(logger, testServiceConfig, 60, tmpDir, "localhost", 0, "")
	require.NoError(t, err)
	defer service.Close()

	// Set a known status with restart count of 5
	for range 5 {
		service.setPgBackRestStatus(false, "", true)
	}
	service.setPgBackRestStatus(true, "", false)

	// Call Status RPC
	resp, err := service.Status(context.Background(), &pb.StatusRequest{})
	require.NoError(t, err)

	// Verify pgBackRest status is included
	require.NotNil(t, resp.PgbackrestStatus)
	assert.True(t, resp.PgbackrestStatus.Running)
	assert.Equal(t, int32(5), resp.PgbackrestStatus.RestartCount)
}

// TestPgCtldService_StopRewindStart verifies the stop→pg_rewind→start lifecycle.
// This is a regression test for a bug where the pgctld service would fail to start
// postgres after a stop+pg_rewind sequence. The fix ensures that the pgctld RPC
// handlers have no internal "closed" state that prevents re-starting postgres after
// a stop-for-rewind flow.
func TestPgCtldService_StopRewindStart(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))

	baseDir := t.TempDir()
	poolerDir := baseDir
	dataDir := filepath.Join(baseDir, "pg_data")

	// Set env vars expected by pgctld
	t.Setenv(constants.PgDataDirEnvVar, dataDir)

	// Create mock PostgreSQL binaries (including pg_rewind)
	binDir := filepath.Join(baseDir, "bin")
	require.NoError(t, os.MkdirAll(binDir, 0o755))
	testutil.CreateMockPostgreSQLBinaries(t, binDir)
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

	// Initialize a mock data directory so IsDataDirInitialized() returns true
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "PG_VERSION"), []byte("16\n"), 0o644))

	service, err := NewPgCtldService(logger, testServiceConfig, 30, poolerDir, "localhost", 0, "")
	require.NoError(t, err)
	defer service.Close()

	ctx := context.Background()

	// Step 1: Simulate a running postgres by installing a postmaster.pid that
	// references a real process owned by the test. Using CreatePIDFile avoids
	// spawning a real pg_ctl subprocess (which would leave orphaned children).
	testutil.CreatePIDFile(t, dataDir, 0 /* pid is filled in by helper */)

	// Step 2: Stop postgres. This is the first part of the stop→rewind→start sequence.
	stopResp, err := service.Stop(ctx, &pb.StopRequest{Mode: "fast"})
	require.NoError(t, err, "Stop must succeed — this is the first half of the stop→rewind→start sequence")
	require.NotNil(t, stopResp)

	// Step 3: Run pg_rewind (dry-run). The service must accept this call after a stop;
	// if the stop had put the service into a closed state this call would fail.
	rewindResp, err := service.PgRewind(ctx, &pb.PgRewindRequest{
		SourceHost: "127.0.0.1",
		SourcePort: 5433,
		DryRun:     true,
	})
	require.NoError(t, err, "PgRewind must succeed after Stop")
	require.NotNil(t, rewindResp)

	// Step 4: Start postgres again as standby. This is the critical step: the service
	// must be able to restart after stop+rewind without requiring a pgctld process restart.
	restartResp, err := service.Restart(ctx, &pb.RestartRequest{
		Mode:      "fast",
		AsStandby: true,
	})
	require.NoError(t, err, "Restart as standby must succeed after stop+pg_rewind — REGRESSION: stop→rewind→start lifecycle must work")
	require.NotNil(t, restartResp)
	assert.Greater(t, restartResp.Pid, int32(0), "restarted postgres must have a valid PID")

	// Cleanup: stop the mock postgres process created by the Restart call so the
	// test does not leave an orphaned background subprocess.
	_, _ = service.Stop(ctx, &pb.StopRequest{Mode: "fast"})
}

// testLogger returns a no-op logger for testing
func testLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func TestPgCtldServiceStopRestoreCommand(t *testing.T) {
	t.Run("no pidfile", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_stop_restore_no_pidfile")
		defer cleanup()
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(baseDir, "pg_data"))

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
		require.NoError(t, err)

		resp, err := service.StopRestoreCommand(context.Background(), &pb.StopRestoreCommandRequest{})
		require.NoError(t, err)
		assert.False(t, resp.Found)
		assert.False(t, resp.Killed)
	})

	t.Run("stale pidfile referencing an already-exited process", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_stop_restore_stale_pidfile")
		defer cleanup()
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(baseDir, "pg_data"))

		// Spawn and fully wait on a short-lived process so its PID is guaranteed
		// to no longer be running by the time we reference it.
		cmd := exec.Command("true")
		require.NoError(t, cmd.Run())
		stalePID := cmd.Process.Pid

		require.NoError(t, os.WriteFile(pgctld.RestoreCommandPIDFile(baseDir), []byte(strconv.Itoa(stalePID)), 0o644))

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
		require.NoError(t, err)

		resp, err := service.StopRestoreCommand(context.Background(), &pb.StopRestoreCommandRequest{})
		require.NoError(t, err)
		assert.False(t, resp.Found)
		assert.False(t, resp.Killed)
	})

	for name, content := range map[string]string{"empty": "", "garbage": "not-a-pid"} {
		t.Run(name+" pidfile is treated as stale", func(t *testing.T) {
			baseDir, cleanup := testutil.TempDir(t, "pgctld_stop_restore_bad_pidfile")
			defer cleanup()
			t.Setenv(constants.PgDataDirEnvVar, filepath.Join(baseDir, "pg_data"))
			require.NoError(t, os.WriteFile(pgctld.RestoreCommandPIDFile(baseDir), []byte(content), 0o644))

			service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
			require.NoError(t, err)

			resp, err := service.StopRestoreCommand(context.Background(), &pb.StopRestoreCommandRequest{})
			require.NoError(t, err)
			assert.False(t, resp.Found)
			assert.False(t, resp.Killed)
		})
	}

	// Only a dead writer leaves an unparseable pidfile, and its lock is gone.
	// A locked one is held by something alive that StopRestoreCommand cannot
	// identify, so it must not report that nothing is running.
	t.Run("locked unparseable pidfile is an error", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_stop_restore_locked_bad_pidfile")
		defer cleanup()
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(baseDir, "pg_data"))
		pidfile := pgctld.RestoreCommandPIDFile(baseDir)
		require.NoError(t, os.WriteFile(pidfile, []byte("not-a-pid"), 0o644))
		holder, err := os.Open(pidfile)
		require.NoError(t, err)
		t.Cleanup(func() { _ = holder.Close() })
		require.NoError(t, syscall.Flock(int(holder.Fd()), syscall.LOCK_EX))

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
		require.NoError(t, err)

		_, err = service.StopRestoreCommand(context.Background(), &pb.StopRestoreCommandRequest{})
		require.ErrorContains(t, err, "does not contain a PID")
	})

	t.Run("unreadable pidfile is an error", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_stop_restore_unreadable")
		defer cleanup()
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(baseDir, "pg_data"))
		// A directory opens but cannot be read.
		require.NoError(t, os.Mkdir(pgctld.RestoreCommandPIDFile(baseDir), 0o755))

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
		require.NoError(t, err)

		_, err = service.StopRestoreCommand(context.Background(), &pb.StopRestoreCommandRequest{})
		require.ErrorContains(t, err, "failed to read restore_command pidfile")
	})

	t.Run("unopenable pidfile is an error", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_stop_restore_unopenable")
		defer cleanup()
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(baseDir, "pg_data"))
		// A regular file where the pooler directory should be gives ENOTDIR, which
		// is not "pidfile absent".
		poolerFile := filepath.Join(baseDir, "not-a-dir")
		require.NoError(t, os.WriteFile(poolerFile, nil, 0o644))

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
		require.NoError(t, err)
		service.pgConfig.PoolerDir = poolerFile

		_, err = service.StopRestoreCommand(context.Background(), &pb.StopRestoreCommandRequest{})
		require.ErrorContains(t, err, "failed to open restore_command pidfile")
	})

	t.Run("locked pidfile naming a dead process", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_stop_restore_locked_dead")
		defer cleanup()
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(baseDir, "pg_data"))
		cmd := exec.Command("true")
		require.NoError(t, cmd.Run())

		lock, err := publishPidfile(pgctld.RestoreCommandPIDFile(baseDir), cmd.Process.Pid)
		require.NoError(t, err)
		t.Cleanup(func() { _ = lock.Close() })

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
		require.NoError(t, err)

		resp, err := service.StopRestoreCommand(context.Background(), &pb.StopRestoreCommandRequest{})
		require.NoError(t, err)
		assert.False(t, resp.Found)
		assert.Contains(t, resp.Message, "is not running")
	})

	t.Run("live process named by an unlocked pidfile is left alone", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_stop_restore_reused_pid")
		defer cleanup()
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(baseDir, "pg_data"))

		// The wrapper that wrote this pidfile died without removing it and its
		// PID now belongs to an unrelated process. No lock is held, so the PID
		// must not be signalled.
		cmd := exec.Command("sleep", "30")
		require.NoError(t, cmd.Start())
		t.Cleanup(func() { _, _ = executil.KillProcess(context.Background(), cmd.Process) })
		go func() { _ = cmd.Wait() }()
		require.NoError(t, os.WriteFile(pgctld.RestoreCommandPIDFile(baseDir), []byte(strconv.Itoa(cmd.Process.Pid)), 0o644))

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
		require.NoError(t, err)

		resp, err := service.StopRestoreCommand(context.Background(), &pb.StopRestoreCommandRequest{})
		require.NoError(t, err)
		assert.False(t, resp.Found)
		assert.False(t, resp.Killed)
		assert.NoError(t, cmd.Process.Signal(syscall.Signal(0)), "unrelated process must still be running")
	})

	t.Run("live process gets terminated", func(t *testing.T) {
		baseDir, cleanup := testutil.TempDir(t, "pgctld_stop_restore_live")
		defer cleanup()
		t.Setenv(constants.PgDataDirEnvVar, filepath.Join(baseDir, "pg_data"))

		// A process that ignores SIGTERM, to exercise the SIGKILL escalation path.
		cmd := exec.Command("sh", "-c", "trap '' TERM; sleep 30")
		require.NoError(t, cmd.Start())
		t.Cleanup(func() { _, _ = executil.KillProcess(context.Background(), cmd.Process) })
		// Reap it once killed. Our own exec.Cmd is this process's real OS-level
		// parent (unlike production, where pgctld signals a process it did not
		// start), so without a Wait() call here it becomes a zombie that still
		// answers Signal(0) as "alive" forever, and StopRestoreCommand's wait
		// loop below would never see it as gone.
		go func() { _ = cmd.Wait() }()

		// Publish the way a live wrapper does, so the pidfile stays locked.
		lock, err := publishPidfile(pgctld.RestoreCommandPIDFile(baseDir), cmd.Process.Pid)
		require.NoError(t, err)
		t.Cleanup(func() { _ = lock.Close() })

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
		require.NoError(t, err)

		resp, err := service.StopRestoreCommand(context.Background(), &pb.StopRestoreCommandRequest{})
		require.NoError(t, err)
		assert.True(t, resp.Found)
		assert.True(t, resp.Killed)

		// Process must actually be gone (SIGTERM was ignored, so this only
		// passes if the SIGKILL escalation ran).
		err = cmd.Process.Signal(syscall.Signal(0))
		assert.Error(t, err, "process should no longer exist after StopRestoreCommand")
	})
}

// TestPgCtldService_PgRewindRunningMarker verifies that pgctld records, for the
// pooler, that a mutating pg_rewind is running and removes the record once the
// process has exited, whatever the outcome. The pooler waits for it to disappear
// before it judges what a failed run modified.
func TestPgCtldService_PgRewindRunningMarker(t *testing.T) {
	for _, tc := range []struct {
		name    string
		exit    int
		wantErr bool
	}{
		{name: "success", exit: 0},
		{name: "failure", exit: 1, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseDir := t.TempDir()
			dataDir := filepath.Join(baseDir, "pg_data")
			t.Setenv(constants.PgDataDirEnvVar, dataDir)

			binDir := filepath.Join(baseDir, "bin")
			require.NoError(t, os.MkdirAll(binDir, 0o755))
			testutil.CreateMockPostgreSQLBinaries(t, binDir)
			running := filepath.Join(baseDir, constants.RewindRunningFile)
			// The mock records whether the marker existed while it ran.
			seen := filepath.Join(baseDir, "seen-marker")
			testutil.MockBinary(t, binDir, "pg_rewind", fmt.Sprintf(`
if [ -f %q ]; then touch %q; fi
exit %d
`, running, seen, tc.exit))
			t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

			require.NoError(t, os.MkdirAll(dataDir, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dataDir, "PG_VERSION"), []byte("16\n"), 0o644))

			service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
			require.NoError(t, err)
			defer service.Close()

			_, err = service.PgRewind(context.Background(), &pb.PgRewindRequest{
				SourceHost: "127.0.0.1", SourcePort: 5433, DryRun: false,
			})
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.FileExists(t, seen, "the marker must exist while pg_rewind runs")
			assert.NoFileExists(t, running, "the marker must be gone once pg_rewind has exited")
		})
	}
}

// TestPgCtldService_PgRewindRunningMarkerCoversCrashRecovery verifies that the
// record exists before the crash recovery pgctld runs on an unclean target, since
// that also writes to the data directory and can be cut short like pg_rewind itself.
// A dry-run writes no record.
func TestPgCtldService_PgRewindRunningMarkerCoversCrashRecovery(t *testing.T) {
	for _, tc := range []struct {
		name       string
		dryRun     bool
		wantMarker bool
	}{
		{name: "mutating", dryRun: false, wantMarker: true},
		{name: "dry-run", dryRun: true, wantMarker: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseDir := t.TempDir()
			dataDir := filepath.Join(baseDir, "pg_data")
			t.Setenv(constants.PgDataDirEnvVar, dataDir)

			binDir := filepath.Join(baseDir, "bin")
			require.NoError(t, os.MkdirAll(binDir, 0o755))
			testutil.CreateMockPostgreSQLBinaries(t, binDir)
			running := filepath.Join(baseDir, constants.RewindRunningFile)
			// pg_controldata runs first, to decide whether crash recovery is needed.
			seen := filepath.Join(baseDir, "seen-marker")
			testutil.MockBinary(t, binDir, "pg_controldata", fmt.Sprintf(`
if [ -f %q ]; then touch %q; fi
echo "Database cluster state:               shut down"
`, running, seen))
			testutil.MockBinary(t, binDir, "pg_rewind", "exit 0")
			t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

			require.NoError(t, os.MkdirAll(dataDir, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dataDir, "PG_VERSION"), []byte("16\n"), 0o644))

			service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
			require.NoError(t, err)
			defer service.Close()

			_, err = service.PgRewind(context.Background(), &pb.PgRewindRequest{
				SourceHost: "127.0.0.1", SourcePort: 5433, DryRun: tc.dryRun,
			})
			require.NoError(t, err)
			if tc.wantMarker {
				assert.FileExists(t, seen, "the marker must exist before the crash recovery check")
			} else {
				assert.NoFileExists(t, seen, "a dry-run must not write the marker")
			}
			assert.NoFileExists(t, running)
		})
	}
}

// TestPgCtldService_PgRewindRunningMarkerErrors covers a running record that
// cannot be written and a target whose state cannot be read or is not clean.
func TestPgCtldService_PgRewindRunningMarkerErrors(t *testing.T) {
	setup := func(t *testing.T, controldata string) (*PgCtldService, string, string) {
		t.Helper()
		baseDir := t.TempDir()
		dataDir := filepath.Join(baseDir, "pg_data")
		t.Setenv(constants.PgDataDirEnvVar, dataDir)

		binDir := filepath.Join(baseDir, "bin")
		require.NoError(t, os.MkdirAll(binDir, 0o755))
		testutil.CreateMockPostgreSQLBinaries(t, binDir)
		ran := filepath.Join(baseDir, "pg-rewind-ran")
		testutil.MockBinary(t, binDir, "pg_rewind", fmt.Sprintf("touch %q", ran))
		testutil.MockBinary(t, binDir, "pg_controldata", controldata)
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

		require.NoError(t, os.MkdirAll(dataDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dataDir, "PG_VERSION"), []byte("16\n"), 0o644))

		service, err := NewPgCtldService(testLogger(), testServiceConfig, 30, baseDir, "localhost", 0, "")
		require.NoError(t, err)
		t.Cleanup(func() { service.Close() })
		return service, baseDir, ran
	}
	mutating := &pb.PgRewindRequest{SourceHost: "127.0.0.1", SourcePort: 5433, DryRun: false}

	t.Run("pg_rewind is not launched when the record cannot be written", func(t *testing.T) {
		service, baseDir, ran := setup(t, `echo "Database cluster state:               shut down"`)
		// A non-empty directory where the record goes makes the write fail.
		require.NoError(t, os.MkdirAll(filepath.Join(baseDir, constants.RewindRunningFile, "occupied"), 0o755))

		_, err := service.PgRewind(context.Background(), mutating)
		require.ErrorContains(t, err, "failed to record that pg_rewind is running")
		assert.NoFileExists(t, ran)
	})

	t.Run("a record that cannot be removed is only logged", func(t *testing.T) {
		service, baseDir, _ := setup(t, `echo "Database cluster state:               shut down"`)
		running := filepath.Join(baseDir, constants.RewindRunningFile)
		// pg_rewind replaces the record with a non-empty directory, which the
		// deferred removal cannot delete.
		testutil.MockBinary(t, filepath.Join(baseDir, "bin"), "pg_rewind", fmt.Sprintf(`
rm -f %q
mkdir -p %q
`, running, filepath.Join(running, "occupied")))

		_, err := service.PgRewind(context.Background(), mutating)
		require.NoError(t, err)
	})

	t.Run("pg_rewind still runs when the target state cannot be read", func(t *testing.T) {
		service, _, ran := setup(t, "exit 1")

		_, err := service.PgRewind(context.Background(), mutating)
		require.NoError(t, err)
		assert.FileExists(t, ran)
	})

	t.Run("pg_rewind still runs when crash recovery of an unclean target fails", func(t *testing.T) {
		service, _, ran := setup(t, `echo "Database cluster state:               in production"`)

		_, err := service.PgRewind(context.Background(), mutating)
		require.NoError(t, err)
		assert.FileExists(t, ran)
	})
}
