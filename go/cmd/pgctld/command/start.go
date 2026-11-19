// Copyright 2025 Supabase, Inc.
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

package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/safefs"
	"github.com/multigres/multigres/go/common/servenv"
	"github.com/multigres/multigres/go/services/pgctld"
)

// StartResult contains the result of starting PostgreSQL
type StartResult struct {
	PID            int
	AlreadyRunning bool
	Message        string
}

// NewPostgresCtlConfigFromDefaults creates a PostgresCtlConfig using
// command-line parameters. Port, listen_addresses, and
// unix_socket_directories come from CLI flags, not from the config file.
//
// Password is intentionally left unset — callers that need it (start, stop)
// resolve it via PgCtlCommand.GetPostgresPassword so the file/env precedence
// stays in one place.
func NewPostgresCtlConfigFromDefaults(poolerDir string, pgPort int, pgListenAddresses string, pgUser string, pgDatabase string, timeout int) (*pgctld.PostgresCtlConfig, error) {
	postgresConfigFile := pgctld.PostgresConfigFile()

	effectivePort := pgPort
	effectiveListenAddresses := pgListenAddresses
	effectiveUnixSocketDirectories := pgctld.PostgresSocketDir(poolerDir)

	config, err := pgctld.NewPostgresCtlConfig(effectivePort, pgUser, pgDatabase, timeout, pgctld.PostgresDataDir(), postgresConfigFile, poolerDir, effectiveListenAddresses, effectiveUnixSocketDirectories)
	if err != nil {
		return nil, fmt.Errorf("failed to create config: %w", err)
	}
	return config, nil
}

// AddStartCommand adds the start subcommand to the root command
func AddStartCommand(root *cobra.Command, pc *PgCtlCommand) {
	startCmd := &PgCtlStartCmd{
		pgCtlCmd: pc,
	}
	root.AddCommand(startCmd.createCommand())
}

// PgCtlStartCmd holds the start command configuration
type PgCtlStartCmd struct {
	pgCtlCmd *PgCtlCommand
}

func (s *PgCtlStartCmd) createCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "start",
		Short: "Start PostgreSQL server",
		Long: `Start a PostgreSQL server instance with the configured parameters.

The start command initializes the data directory if needed and starts PostgreSQL.
Configuration can be provided via config file, environment variables, or CLI flags.
CLI flags take precedence over config file and environment variable settings.

Examples:
  # Start with default settings
  pgctld start --pooler-dir /var/lib/postgresql/data

  # Start on custom port
  pgctld start --pooler-dir /var/lib/postgresql/data --port 5433

  # Start with custom socket directory and config file
  pgctld start --pooler-dir /var/lib/postgresql/data -s /var/run/postgresql -c /etc/postgresql/custom.conf`,
		PreRunE: func(cmd *cobra.Command, args []string) error {
			return s.pgCtlCmd.validateInitialized(cmd, args)
		},
		RunE: s.runStart,
	}

	return cmd
}

func (s *PgCtlStartCmd) runStart(cmd *cobra.Command, args []string) error {
	config, err := NewPostgresCtlConfigFromDefaults(s.pgCtlCmd.GetPoolerDir(), s.pgCtlCmd.pgPort.Get(), s.pgCtlCmd.pgListenAddresses.Get(), s.pgCtlCmd.pgUser.Get(), s.pgCtlCmd.pgDatabase.Get(), s.pgCtlCmd.timeout.Get())
	if err != nil {
		return err
	}
	password, _, _, err := s.pgCtlCmd.GetPostgresPassword()
	if err != nil {
		return err
	}
	config.Password = password

	svc := &PgCtldService{logger: s.pgCtlCmd.lg.GetLogger(), pgConfig: config}
	result, err := svc.StartPostgreSQLWithResult(cmd.Context())
	if err != nil {
		return err
	}

	// Display appropriate message for CLI users
	if result.AlreadyRunning {
		fmt.Printf("PostgreSQL is already running (PID: %d)\n", result.PID)
	} else {
		fmt.Printf("PostgreSQL server started successfully (PID: %d)\n", result.PID)
	}

	return nil
}

// StartPostgreSQLWithResult starts PostgreSQL with the given configuration and returns detailed result information
func (s *PgCtldService) StartPostgreSQLWithResult(ctx context.Context) (*StartResult, error) {
	logger := s.logger
	config := s.pgConfig

	// Check if PostgreSQL is already running
	running, err := checkPostgreSQLRunning(ctx, logger, config)
	if err != nil {
		return nil, fmt.Errorf("failed to check if PostgreSQL is running: %w", err)
	}
	if running {
		if err := requireSidecarPostmaster(config.PostgresDataDir); err != nil {
			return nil, err
		}
		logger.Info("Postgres is already running") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		result := &StartResult{AlreadyRunning: true, Message: "PostgreSQL is already running"}

		// Get PID of running instance
		if pid, err := readPostmasterPID(config.PostgresDataDir); err == nil {
			result.PID = pid
		}

		return result, nil
	}

	// Checked here so it covers every start path: the start command, the Start
	// RPC and restarts (including the demote and rewind restarts), which both
	// also check before touching the data directory. It guards starting
	// postgres; one that is already running is reported as such above.
	if err := checkNoIncompleteRestore(config.PoolerDir); err != nil {
		return nil, err
	}

	result := &StartResult{}

	// Ensure Unix socket directory exists before starting PostgreSQL
	// This is necessary for restarts after restores, where pgBackRest only restores pg_data
	// but not external directories like pg_sockets
	if config.UnixSocketDirectories != "" {
		if err := os.MkdirAll(config.UnixSocketDirectories, 0o755); err != nil {
			return nil, fmt.Errorf("failed to create Unix socket directory %s: %w", config.UnixSocketDirectories, err)
		}
		logger.InfoContext(ctx, "ensured Unix socket directory exists", "socket_dir", config.UnixSocketDirectories)
	}

	// pgctld has adjudicated and removed any stale postmaster lock. Do not
	// convert from multipooler before this point: its PID namespace is different.
	root, err := safefs.OpenRoot(config.PostgresDataDir)
	if err != nil {
		return nil, err
	}
	convertErr := backup.ConvertStoppedWALCommands(ctx, root, "postgresql.auto.conf", config.PoolerDir)
	root.Close()
	if convertErr != nil {
		return nil, convertErr
	}

	// Enforce PGDATA permission invariant before pg_ctl start
	if err := ensurePGDATAPermissions(logger, config.PostgresDataDir); err != nil {
		return nil, fmt.Errorf("PGDATA permission check failed: %w", err)
	}

	if err := sweepWALFetchTemps(config.PostgresDataDir, config.PoolerDir); err != nil {
		logger.WarnContext(ctx, "failed to sweep stale WAL fetch temporary files; continuing PostgreSQL start", "error", err)
	}

	// Start PostgreSQL
	logger.InfoContext(ctx, "starting Postgres server", "data_dir", config.PostgresDataDir)
	if err := startPostgreSQLWithConfig(ctx, logger, config); err != nil {
		return nil, fmt.Errorf("failed to start PostgreSQL: %w", err)
	}

	// Wait for server to be ready
	logger.InfoContext(ctx, "waiting for Postgres to be ready")
	if err := waitForPostgreSQLWithConfig(logger, config); err != nil {
		return nil, fmt.Errorf("PostgreSQL failed to become ready: %w", err)
	}

	// Get PID of started instance
	if pid, err := readPostmasterPID(config.PostgresDataDir); err == nil {
		result.PID = pid
	}

	result.Message = "PostgreSQL server started successfully"
	logger.Info("Postgres server started successfully") //nolint:sloglint // message intentionally starts with an operation name or proper noun
	return result, nil
}

// checkNoIncompleteRestore refuses to start postgres while multipooler's
// restore sentinel is in poolerDir. multipooler writes it before a pgBackRest
// restore and removes it only once the restore has completed, so while it is
// there the data directory may be a partial restore. Starting postgres on such
// a directory would let it serve, while the sentinel still tells multipooler
// to delete the directory and restore again at its next restart. An unreadable
// sentinel is also refused, so a partial restore is never started by mistake.
func checkNoIncompleteRestore(poolerDir string) error {
	path := filepath.Join(poolerDir, constants.RestoreSentinelFile)
	_, err := os.Stat(path)
	switch {
	case err == nil:
		return fmt.Errorf("refusing to start PostgreSQL: restore sentinel %s is present, so the data directory may be a partial restore", path)
	case os.IsNotExist(err):
		return nil
	default:
		return fmt.Errorf("failed to check restore sentinel %s: %w", path, err)
	}
}

// StartPostgreSQLWithConfig starts PostgreSQL with the given configuration
func (s *PgCtldService) StartPostgreSQLWithConfig(ctx context.Context) error {
	logger := s.logger
	result, err := s.StartPostgreSQLWithResult(ctx)
	if err != nil {
		return err
	}

	// For backward compatibility, log the message if provided
	if result.Message != "" && !result.AlreadyRunning {
		logger.InfoContext(ctx, result.Message)
	}

	return nil
}

// ensurePGDATAPermissions ensures PGDATA is owned by the effective UID and set to 0700 before pg_ctl start.
// initdb sets this on bootstrap, but restore, rewind, or volume remounts may change it.
func ensurePGDATAPermissions(logger *slog.Logger, dataDir string) error {
	info, err := os.Stat(dataDir)
	if err != nil {
		return fmt.Errorf("failed to stat PGDATA %s: %w", dataDir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("PGDATA %s is not a directory", dataDir)
	}

	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("failed to get syscall stat for PGDATA %s", dataDir)
	}

	currentUID := uint32(os.Geteuid())
	if stat.Uid != currentUID {
		return fmt.Errorf("PGDATA %s owned by UID %d, expected %d, refusing to start (ownership mismatch is a configuration error)",
			dataDir, stat.Uid, currentUID)
	}

	if info.Mode().Perm() == 0o700 && (info.Mode()&os.ModeSetgid) == 0 {
		return nil
	}

	oldMode := fmt.Sprintf("%04o", stat.Mode&0o7777)
	if err := os.Chmod(dataDir, 0o700); err != nil {
		return fmt.Errorf("failed to chmod PGDATA %s to 0700: %w", dataDir, err)
	}

	logger.Debug("normalized PGDATA permissions",
		"path", dataDir,
		"old_mode", oldMode,
		"new_mode", "0700",
	)

	return nil
}

// checkPostgreSQLRunning wraps probePostgreSQLRunningAndReady with one added
// side effect: a lock file the probe finds stale is removed (see
// removeStalePostmasterPID) so pg_ctl/postgres don't inherit the same false
// positive. For callers about to act on the result — Start, Stop, Restart,
// ReloadConfig, crash recovery. Status polls the probe directly instead; see
// its doc comment for why.
//
// Returns an error when pg_isready itself can't answer the question — see
// classifyPgIsReady — rather than guessing either way; running is false
// whenever err is non-nil.
func checkPostgreSQLRunning(ctx context.Context, logger *slog.Logger, config *pgctld.PostgresCtlConfig) (running bool, err error) {
	running, _, err = probePostgreSQLRunningAndReady(ctx, config)
	if err != nil {
		return false, err
	} else if running {
		return true, nil
	}

	dataDir := config.PostgresDataDir
	pidFile := filepath.Join(dataDir, constants.PostmasterPIDFile)
	info, err := os.Lstat(pidFile)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if postmasterMightOwnVolume(dataDir) {
		return false, errors.New("postmaster.pid may still belong to a live PostgreSQL process that is not responding")
	}
	current, err := os.Lstat(pidFile)
	if err != nil {
		return false, err
	}
	if !os.SameFile(info, current) {
		return false, errors.New("postmaster.pid changed during stale-lock check")
	}
	pid, _ := readPostmasterPID(dataDir)
	removeStalePostmasterPID(logger, pidFile, pid)
	return false, nil
}

// probePostgreSQLRunningAndReady reports whether postmaster.pid records a
// postmaster that is genuinely still running for this data directory, and
// whether it is fully accepting connections — without touching the lock
// file. Safe to call repeatedly and concurrently with anything else holding
// that lock file.
//
// A bare "does a process with this PID exist" check is not enough: after a
// pod reschedule onto a different node, postmaster.pid survives on the
// reattached volume holding a PID from the old container, and the new
// container has its own fresh PID namespace. If an unrelated process there
// happens to hold that PID number, a liveness check alone reports a false
// positive forever. Probing the actual connection endpoint via pg_isready
// rules that out: an unrelated process holding the recorded PID is not
// listening as postgres, whatever its identity.
//
// Status uses this directly, not checkPostgreSQLRunning: Status is a
// read-only query polled continuously in the background and must not have
// the side effect of mutating state on a bad probe. The actual stale-lock
// cleanup still happens the next time something calls checkPostgreSQLRunning
// (i.e. Start).
func probePostgreSQLRunningAndReady(ctx context.Context, config *pgctld.PostgresCtlConfig) (running, ready bool, err error) {
	dataDir := config.PostgresDataDir
	pidFile := filepath.Join(dataDir, constants.PostmasterPIDFile)
	if _, statErr := os.Stat(pidFile); statErr != nil {
		// No lock file (or one we can't even stat) means nothing to corroborate
		// against — that's "not running", not the control-plane error
		// classifyPgIsReady's own error return is for.
		return false, false, nil //nolint:nilerr
	}

	exitCode, runErr := runPgIsReady(ctx, config, pgIsReadyTimeoutSecs(ctx))
	return classifyPgIsReady(exitCode, runErr)
}

// removeStalePostmasterPID deletes a postmaster.pid file whose postmaster is
// no longer responding, logging the action so operators have visibility into
// this self-healing step.
func removeStalePostmasterPID(logger *slog.Logger, pidFile string, pid int) {
	logger.Warn("removing stale postmaster.pid: postgres is not responding",
		"pid", pid, "path", pidFile)
	if err := os.Remove(pidFile); err != nil && !os.IsNotExist(err) {
		logger.Warn("failed to remove stale postmaster.pid", "error", err, "path", pidFile)
	}
}

// sweepWALFetchTemps runs only before a managed start, not in a live
// postmaster's working directory. The old invocation's rename will fail if
// it still holds an unlinked temp file.
func sweepWALFetchTemps(dataDir, poolerDir string) error {
	// PostgreSQL permits pg_wal itself to be a link to another volume. Root
	// at the resolved WAL directory, never at an individual entry within it.
	target, err := filepath.EvalSymlinks(filepath.Join(dataDir, "pg_wal"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	base, err := filepath.EvalSymlinks(poolerDir)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(base, target)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return errors.New("pg_wal is outside the configured pooler directory; refusing cleanup")
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		return err
	}
	defer root.Close()
	wal, err := root.OpenRoot(rel)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer wal.Close()
	f, err := wal.Open(".")
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		entries, err := f.ReadDir(128)
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".multigres-wal-") && !entry.IsDir() {
				if e := wal.Remove(entry.Name()); e != nil && !errors.Is(e, os.ErrNotExist) {
					return e
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

const sidecarPostmasterOption = "multigres.wal_backend=sidecar-v2"

// requireSidecarPostmaster checks PostgreSQL's own launch record, which a
// previous-release postmaster writes without the sidecar launch option.
func requireSidecarPostmaster(dataDir string) error {
	opts, err := readPostmasterRecord(dataDir, "postmaster.opts")
	if err != nil || !strings.Contains(string(opts), `"`+sidecarPostmasterOption+`"`) {
		return errors.New("PostgreSQL was not started with sidecar WAL wrappers; a managed PostgreSQL restart is required")
	}
	return nil
}

// readPostmasterRecord uses a nonblocking, bounded read of a regular file.
func readPostmasterRecord(dataDir, name string) ([]byte, error) {
	root, err := safefs.OpenRoot(dataDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return root.ReadFile(name)
}

// postmasterMightOwnVolume is conservative when readiness is unavailable.
// A dead PID is not an owner; an unreadable record or a live PID is ambiguous.
func postmasterMightOwnVolume(dataDir string) bool {
	record, err := readPostmasterRecord(dataDir, constants.PostmasterPIDFile)
	if err != nil {
		return !errors.Is(err, os.ErrNotExist)
	}
	lines := strings.Split(string(record), "\n")
	pid, err := strconv.Atoi(strings.TrimSpace(lines[0]))
	if err != nil || pid == 0 {
		return true
	}
	// A negative first line is PostgreSQL's single-user backend lock.
	if pid < 0 {
		pid = -pid
	}
	if pid <= 0 {
		return true
	}
	if errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
		return false
	}
	var started int64
	if len(lines) > 2 {
		started, _ = strconv.ParseInt(strings.TrimSpace(lines[2]), 10, 64)
	}
	return processMightBePostmaster(pid, dataDir, started)
}

func verifyWALSettings(ctx context.Context, config *pgctld.PostgresCtlConfig) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var configured bool
	for _, setting := range []struct{ name, expected string }{
		{"archive_library", ""},
		{"archive_command", backup.ArchiveWALCommand},
		{"restore_command", backup.RestoreWALCommand},
	} {
		//nolint:gocritic // This subprocess must use the caller's deadline.
		cmd := exec.CommandContext(ctx, "postgres", "-D", config.PostgresDataDir, "-c", "config_file="+config.PostgresConfigFile, "-C", setting.name)
		cmd.WaitDelay = time.Second
		out, err := cmd.Output()
		if err != nil {
			return false, fmt.Errorf("cannot verify effective %s before PostgreSQL start: %w", setting.name, err)
		}
		value := strings.TrimSuffix(string(out), "\n")
		if setting.name == "archive_command" && value == "(disabled)" {
			continue
		}
		if value != "" && value != setting.expected {
			return false, fmt.Errorf("refusing PostgreSQL start with non-sidecar %s; convert WAL commands on the preceding release first", setting.name)
		}
		configured = configured || value != ""
	}
	return configured, nil
}

func startPostgreSQLWithConfig(ctx context.Context, logger *slog.Logger, config *pgctld.PostgresCtlConfig) error {
	configured, err := verifyWALSettings(ctx, config)
	if err != nil {
		return err
	}
	env := walChildEnv(config.PoolerDir)
	if configured && env[0] == backup.WALBinDirEnv+"=" {
		return errors.New("refusing PostgreSQL start without verified sidecar WAL executables")
	}
	// Use pg_ctl to start PostgreSQL properly as a daemon
	// Pass port, listen_addresses, and unix_socket_directories as command-line parameters for portability
	postgresOpts := fmt.Sprintf("-c config_file=%s -c port=%d -c listen_addresses=%s -c unix_socket_directories=%s -c %s",
		config.PostgresConfigFile, config.Port, config.ListenAddresses, config.UnixSocketDirectories, sidecarPostmasterOption)

	args := []string{
		"start",
		"-D", config.PostgresDataDir,
		"-o", postgresOpts,
		"-l", filepath.Join(config.PostgresDataDir, "postgresql.log"),
		"-W", // don't wait - we'll check readiness ourselves
	}

	logger.InfoContext(ctx, "starting Postgres with configuration", "port", config.Port, "data_dir", config.PostgresDataDir, "config_file", config.PostgresConfigFile)

	cmd := exec.Command("pg_ctl", args...)
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Run(); err != nil {
		return fmt.Errorf("failed to start PostgreSQL with pg_ctl: %w", err)
	}

	// If orphan detection environment variables are set, spawn a watchdog process
	// that will stop postgres if the test parent dies or testdata dir is deleted
	if servenv.IsTestOrphanDetectionEnabled() {
		logger.InfoContext(ctx, "spawning watchdog process for orphan detection")
		watchdogCmd := exec.Command(
			"run_command_if_parent_dies.sh",
			"pg_ctl", "stop",
			"-D", config.PostgresDataDir,
			"-m", "fast",
		)
		// Put watchdog in its own process group so SIGINT/SIGTERM to parent doesn't kill it
		// The watchdog needs to survive the parent's death to perform cleanup
		watchdogCmd.SysProcAttr = &syscall.SysProcAttr{
			Setpgid: true,
			Pgid:    0,
		}
		// Environment variables automatically inherit
		if err := watchdogCmd.Start(); err != nil {
			logger.WarnContext(ctx, "failed to start watchdog process", "error", err)
			// Don't fail the start operation if watchdog fails to start
		} else {
			logger.InfoContext(ctx, "watchdog process started", "pid", watchdogCmd.Process.Pid)
		}
	}

	return nil
}

// readLogTail reads the last N lines from the PostgreSQL log file for diagnostics
func readLogTail(logPath string, lines int) string {
	content, err := os.ReadFile(logPath)
	if err != nil {
		return fmt.Sprintf("(failed to read log: %v)", err)
	}

	trimmed := strings.TrimSpace(string(content))
	if trimmed == "" {
		return "(empty log file)"
	}

	allLines := strings.Split(trimmed, "\n")
	if len(allLines) <= lines {
		return trimmed
	}

	return strings.Join(allLines[len(allLines)-lines:], "\n")
}

func waitForPostgreSQLWithConfig(logger *slog.Logger, config *pgctld.PostgresCtlConfig) error {
	socketDir := pgctld.PostgresSocketDir(config.PoolerDir)
	logPath := filepath.Join(config.PostgresDataDir, "postgresql.log")
	var lastOutput string

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	timeout := time.After(time.Duration(config.Timeout) * time.Second)
	attempt := 0

	for {
		select {
		case <-timeout:
			// On timeout, include diagnostic information
			logTail := readLogTail(logPath, 20)
			logger.Error("Postgres startup timeout", //nolint:sloglint // message intentionally starts with an operation name or proper noun
				"timeout_seconds", config.Timeout,
				"attempts", attempt,
				"last_pg_isready_output", lastOutput,
				"postgresql_log_tail", logTail,
			)
			return fmt.Errorf("PostgreSQL did not become ready within %d seconds (pg_isready: %s)",
				config.Timeout, lastOutput)

		case <-ticker.C:
			attempt++

			// Check if PostgreSQL process is still running (after first second)
			if attempt > 1 {
				pid, err := readPostmasterPID(config.PostgresDataDir)
				if err != nil {
					// No PID file means PostgreSQL never started or crashed immediately
					logTail := readLogTail(logPath, 20)
					logger.Error("Postgres process not running during startup", //nolint:sloglint // message intentionally starts with an operation name or proper noun
						"attempt", attempt,
						"error", err,
						"postgresql_log_tail", logTail,
					)
					return fmt.Errorf("PostgreSQL process not running: %w (check postgresql.log)", err)
				}

				if !isProcessRunning(pid) {
					// PID file exists but process is gone - crashed
					logTail := readLogTail(logPath, 20)
					logger.Error("Postgres process crashed during startup", //nolint:sloglint // message intentionally starts with an operation name or proper noun
						"pid", pid,
						"attempt", attempt,
						"postgresql_log_tail", logTail,
					)
					return fmt.Errorf("PostgreSQL process (PID %d) crashed during startup (check postgresql.log)", pid)
				}
			}

			cmd := exec.Command("pg_isready",
				"-h", socketDir,
				"-p", strconv.Itoa(config.Port),
				"-U", config.User,
				"-d", config.Database,
			)

			output, err := cmd.CombinedOutput()
			lastOutput = strings.TrimSpace(string(output))
			if err == nil {
				logger.Info("Postgres is ready", "attempts", attempt) //nolint:sloglint // message intentionally starts with an operation name or proper noun
				return nil
			}

			// Log progress every 5 seconds
			if attempt > 0 && attempt%5 == 0 {
				logger.Info("still waiting for Postgres to be ready",
					"attempt", attempt,
					"timeout", config.Timeout,
					"pg_isready_output", lastOutput,
				)
			}
		}
	}
}

// readPostmasterPID returns just the PID recorded in postmaster.pid (line
// 1). Only that line is required: postgres writes the lock file in one
// non-atomic write(), so a torn read that yields a good first line and
// nothing else must still succeed for callers that need nothing but the PID.
func readPostmasterPID(dataDir string) (int, error) {
	content, err := readPostmasterRecord(dataDir, constants.PostmasterPIDFile)
	if err != nil {
		return 0, err
	}

	// strings.Split always returns at least one element, even for empty
	// input, so lines[0] below is never an out-of-range access.
	lines := strings.Split(string(content), "\n")

	pid, err := strconv.Atoi(strings.TrimSpace(lines[0]))
	if err != nil {
		return 0, fmt.Errorf("invalid PID in postmaster.pid: %s", lines[0])
	}

	return pid, nil
}

func isProcessRunning(pid int) bool {
	process, err := os.FindProcess(pid)
	if err != nil {
		return false
	}

	// On Unix, sending signal 0 checks if process exists without actually sending a signal.
	// This is the standard way to check if a process is running.
	err = process.Signal(syscall.Signal(0))
	return err == nil
}
