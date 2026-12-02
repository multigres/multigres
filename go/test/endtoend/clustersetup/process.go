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

package clustersetup

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/pb/pgctldservice"
	"github.com/multigres/multigres/go/provisioner/local"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/executil"
)

// ProcessInstance represents a process instance for testing (pgctld, multipooler, or multiorch).
// This struct is extracted from multipooler/setup_test.go and extended for multiorch support.
type ProcessInstance struct {
	Name       string
	PoolerDir  string // Used by pgctld, multipooler
	ConfigFile string // Used by pgctld
	LogFile    string
	GrpcPort   int
	PgPort     int    // Used by pgctld
	PgctldAddr string // Used by multipooler
	EtcdAddr   string // Used by multipooler for topology
	GlobalRoot string // Topology global root path (used by multipooler, multiorch, multigateway)
	// Process: don't attach StdoutPipe/StderrPipe here — see IsRunningOrZombie below.
	Process *executil.Cmd
	Binary  string
	// BinaryPath, when set, is the executable started in place of Binary, which
	// is otherwise resolved through PATH. Binary still names the process type.
	BinaryPath string
	// Baseline marks BinaryPath as an older build than the harness targets, so
	// flags it does not support are dropped from its command line.
	Baseline    bool
	Environment []string

	// Multiorch-specific fields
	HttpPort                 int      // HTTP port (used by pgctld and multiorch for health endpoints)
	Cell                     string   // Cell name (used by multipooler and multiorch)
	WatchTargets             []string // Database/tablegroup/shard targets to watch (multiorch)
	ServiceID                string   // Service ID (used by multipooler and multiorch)
	AllowUnsafeInitialCohort bool     // Allow bootstrapping a cohort that can't survive losing any member (test use only)

	// Multigateway TLS fields
	TLSCertFile string // TLS certificate file (multigateway)
	TLSKeyFile  string // TLS private key file (multigateway)

	// ReplicaPgPort is the optional PostgreSQL replica-reads listener port (multigateway).
	ReplicaPgPort int

	// ExtraArgs holds additional command-line flags appended to the process args.
	// Used by multigateway for buffer config, etc.
	ExtraArgs []string

	// LogLevel sets --log-level for multipooler/multiorch/multigateway.
	// Defaults to "debug" when empty so existing tests keep verbose logs;
	// benchmarks set "warn" to remove logging from the hot path.
	LogLevel string

	// pgctld's test fixture owns a separate sidecar child when configured.
	PgBackRestPort          int
	PgBackRestCertDir       string
	PgBackRestCertPaths     *local.PgBackRestCertPaths
	PgBackRestCipherFile    string
	PgBackRestPeers         map[int]string
	ConfigureSidecarCommand func(*exec.Cmd) // Optional process attributes for isolated fixtures.
	pgBackRestd             *executil.Cmd

	// InitdbSQLFiles is a list of SQL files executed after initdb against the
	// target database when InitDataDir runs on this pgctld instance.
	InitdbSQLFiles []string

	// InitdbSQLDirs is a list of role:path entries; each dir's .sql files run
	// under SET SESSION AUTHORIZATION <role> after initdb (pgctld --pg-initdb-sql-dirs).
	InitdbSQLDirs []string

	// PgInitdbExtraConfFiles is a list of postgresql.conf snippets live-included
	// (include_if_exists) at the end of the generated config (pgctld
	// --pg-initdb-extra-conf).
	// Populated by WithMultipoolerPGTLS to enable ssl on the postgres side.
	PgInitdbExtraConfFiles []string

	// PgInitdbArgs is forwarded to pgctld via --pg-initdb-args. Used by the
	// pgregress harness to pass `--no-locale --encoding=SQL_ASCII` so locale-
	// sensitive output (char/varchar sort, to_char 'L' currency, etc.) matches
	// upstream pg_regress fixtures, which initdb the regression cluster in C
	// locale.
	PgInitdbArgs string

	// PgHbaTemplate is an alternate pg_hba.conf template path passed to pgctld
	// via --pg-hba-template. Used by WithMultipoolerPGTLS to relax auth on
	// 127.0.0.1 so the multipooler's per-user pools can dial over TLS without
	// SCRAM passthrough plumbing.
	PgHbaTemplate string

	// SocketFile, PgClientSSLMode, and PgClientSSLRootCert configure the
	// multipooler → postgres dial. SocketFile is set to the default Unix socket
	// path during instance creation; setting it to the empty string forces a
	// TCP dial against the multipooler's hostname so the libpq-style sslmode
	// negotiation actually fires.
	SocketFile          string
	PgClientSSLMode     string
	PgClientSSLRootCert string

	// PgClientSSLNegotiation selects the libpq-style sslnegotiation value for
	// the multipooler → postgres dial: "postgres" (SSLRequest negotiation,
	// default) or "direct" (PostgreSQL 17 TLS-first handshake). Only
	// meaningful with a TLS-enforcing PgClientSSLMode.
	PgClientSSLNegotiation string

	// BackupLocation stores backup configuration from topology (used by pgctld)
	BackupLocation *clustermetadatapb.BackupLocation
}

// startAndReap starts cmd and reaps it in the background so a later
// IsRunningOrZombie() reports exit promptly instead of a zombie window. Only
// safe when Stdout/Stderr are a plain file or nil — never StdoutPipe/
// StderrPipe with reads still pending, since Wait() closes those pipes once
// it sees the process exit, racing a concurrent reader.
func startAndReap(cmd *executil.Cmd) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
	return nil
}

// logLevelOrDefault returns p.LogLevel, falling back to "debug" so tests that
// don't opt into a quieter level keep the historical verbose output.
func (p *ProcessInstance) logLevelOrDefault() string {
	if p.LogLevel == "" {
		return "debug"
	}
	return p.LogLevel
}

// multipoolerArgs returns the multipooler command-line arguments derived
// from this ProcessInstance. Extracted from startMultipooler so the arg
// construction is unit-testable without spawning a real process.
//
// p.SocketFile defaults to the standard Unix socket path during instance
// creation; tests that need to exercise the TCP path (e.g. PG TLS) clear
// it before Start, which passes an explicitly empty --socket-file to force a
// TCP dial (an omitted flag would derive the socket path from --pooler-dir).
func (p *ProcessInstance) multipoolerArgs() []string {
	args := []string{
		"--grpc-port", strconv.Itoa(p.GrpcPort),
		"--http-port", strconv.Itoa(p.HttpPort),
		"--database", "postgres", // Required parameter
		"--table-group", "default", // Required parameter (MVP only supports "default")
		"--shard", "0-inf", // Required parameter (MVP only supports "0-inf")
		"--pgctld-addr", p.PgctldAddr,
		"--pooler-dir", p.PoolerDir, // Use the same pooler dir as pgctld
		"--pg-port", strconv.Itoa(p.PgPort),
		"--service-map", "grpc-pooler,grpc-poolermanager,grpc-consensus,grpc-backup",
		"--topo-global-server-addresses", p.EtcdAddr,
		"--topo-global-root", "/multigres/global",
		"--cell", p.Cell,
		"--service-id", p.Name,
		"--hostname", "localhost",
		"--log-output", p.LogFile,
		"--log-level", p.logLevelOrDefault(),
		// Allow OnTermSync hooks (notably the graceful-shutdown sequence) to
		// run to completion. The default 10s is shorter than the graceful
		// shutdown total deadline; without this the hook is cut off mid-flight
		// on SIGTERM.
		"--onterm-timeout", "80s",
	}
	// Always pass the flag: explicit-empty forces TCP, while omitting it
	// would let the multipooler derive the socket path from --pooler-dir.
	args = append(args, "--socket-file="+p.SocketFile)
	if p.PgClientSSLMode != "" {
		args = append(args, "--pg-client-sslmode", p.PgClientSSLMode)
	}
	if p.PgClientSSLRootCert != "" {
		args = append(args, "--pg-client-sslrootcert", p.PgClientSSLRootCert)
	}
	if p.PgClientSSLNegotiation != "" {
		args = append(args, "--pg-client-sslnegotiation", p.PgClientSSLNegotiation)
	}
	if p.Baseline {
		if p.PgBackRestCertPaths != nil {
			args = append(args,
				"--pgbackrest-cert-file", p.PgBackRestCertPaths.ServerCertFile,
				"--pgbackrest-key-file", p.PgBackRestCertPaths.ServerKeyFile,
				"--pgbackrest-ca-file", p.PgBackRestCertPaths.CACertFile,
			)
		}
		if p.PgBackRestPort > 0 {
			args = append(args, "--pgbackrest-port", strconv.Itoa(p.PgBackRestPort))
		}
	} else {
		args = append(args, "--pgbackrest-control-socket", local.NewPgBackRestdPaths(p.PoolerDir).ControlSocket)
	}
	// EXPORT, the fail-back direction, builds the reverse-subscription conninfo
	// from the advertised target address. Production advertises the gateway; these
	// harness setups have no gateway, so each pooler advertises its own
	// localhost PG port. On the current primary this resolves to a reachable
	// target address, and because it is per-pooler it stays correct across a
	// target failover.
	args = append(args,
		"--migration-target-advertise-host", "localhost",
		"--migration-target-advertise-port", strconv.Itoa(p.PgPort),
	)
	// Append any extra args (e.g., connpool capacity/timeout flags from
	// WithMultipoolerExtraArgs). Placed last so they can override defaults.
	args = append(args, p.ExtraArgs...)
	return args
}

// minigresArgs builds the command line of a minigres process, which runs the
// multigateway and the multipooler in one process. PgPort is the client-facing
// port. The pooler's Postgres port and pooler directory are not passed: the
// pooler adopts them from pgctld, as in a real deployment.
func (p *ProcessInstance) minigresArgs() []string {
	args := []string{
		"--grpc-port", strconv.Itoa(p.GrpcPort),
		"--http-port", strconv.Itoa(p.HttpPort),
		"--pg-port", strconv.Itoa(p.PgPort),
		"--pg-bind-address", "127.0.0.1",
		"--database", "postgres",
		"--pgctld-addr", p.PgctldAddr,
		"--topo-global-server-addresses", p.EtcdAddr,
		"--topo-global-root", p.GlobalRoot,
		"--cell", p.Cell,
		"--service-id", p.ServiceID,
		"--hostname", "localhost",
		"--log-output", p.LogFile,
		"--log-level", p.logLevelOrDefault(),
		// Allow the pooler's graceful shutdown to run to completion, as for
		// the multipooler.
		"--onterm-timeout", "80s",
	}
	if p.TLSCertFile != "" && p.TLSKeyFile != "" {
		args = append(args,
			"--pg-tls-cert-file", p.TLSCertFile,
			"--pg-tls-key-file", p.TLSKeyFile,
		)
	}
	if p.Baseline {
		if p.PgBackRestCertPaths != nil {
			args = append(args,
				"--pgbackrest-cert-file", p.PgBackRestCertPaths.ServerCertFile,
				"--pgbackrest-key-file", p.PgBackRestCertPaths.ServerKeyFile,
				"--pgbackrest-ca-file", p.PgBackRestCertPaths.CACertFile,
			)
		}
		if p.PgBackRestPort > 0 {
			args = append(args, "--pgbackrest-port", strconv.Itoa(p.PgBackRestPort))
		}
	} else {
		args = append(args, "--pgbackrest-control-socket", local.NewPgBackRestdPaths(p.PoolerDir).ControlSocket)
	}
	// Placed last so they can override the defaults above.
	args = append(args, p.ExtraArgs...)
	return args
}

// startMinigres starts a minigres process and waits until its gRPC port
// accepts connections.
func (p *ProcessInstance) startMinigres(ctx context.Context, t *testing.T) error {
	t.Helper()

	t.Logf("Starting %s: binary '%s', PG port %d, gRPC port %d, cell %s", p.Name, p.Binary, p.PgPort, p.GrpcPort, p.Cell)

	p.Process = p.newCommand(ctx, t, p.minigresArgs())
	if len(p.Environment) > 0 {
		p.Process.SetEnv(p.Environment)
	}
	// Set MULTIGRES_TESTDATA_DIR for directory-deletion triggered cleanup
	p.Process.AddEnv("MULTIGRES_TESTDATA_DIR=" + filepath.Dir(p.LogFile))

	t.Logf("Running minigres command: %v", p.Process.Args)

	return p.waitForStartup(ctx, t, 15*time.Second, 30)
}

// Start starts the process instance (pgctld, multipooler, multiorch, multigateway, multiadmin, or minigres).
// Follows the proven pattern from multipooler/setup_test.go.
func (p *ProcessInstance) Start(ctx context.Context, t *testing.T) error {
	t.Helper()

	switch p.Binary {
	case "pgctld":
		return p.startPgctld(ctx, t)
	case "multipooler":
		return p.startMultipooler(ctx, t)
	case "multiorch":
		return p.startMultiorch(ctx, t)
	case "multigateway":
		return p.startMultigateway(ctx, t)
	case "multiadmin":
		return p.startMultiadmin(ctx, t)
	case "minigres":
		return p.startMinigres(ctx, t)
	}
	return fmt.Errorf("unknown binary type: %s", p.Binary)
}

// BuildPgctldServerArgs assembles the argv passed to `pgctld server`
// from this instance's configuration. Extracted from startPgctld so the
// flag-forwarding logic (initdb args, extra conf, SQL files/dirs) is
// unit-testable without spawning a real pgctld binary.
func BuildPgctldServerArgs(p *ProcessInstance) []string {
	args := []string{
		"server",
		"--pooler-dir", p.PoolerDir,
		"--grpc-port", strconv.Itoa(p.GrpcPort),
		"--http-port", strconv.Itoa(p.HttpPort),
		"--pg-port", strconv.Itoa(p.PgPort),
		"--timeout", "60",
		"--log-output", p.LogFile,
	}

	if p.Baseline {
		if p.PgBackRestPort > 0 {
			args = append(args, "--pgbackrest-port", strconv.Itoa(p.PgBackRestPort))
		}
		if p.PgBackRestCertDir != "" {
			args = append(args, "--pgbackrest-cert-dir", p.PgBackRestCertDir)
		}
	}

	for _, file := range p.InitdbSQLFiles {
		args = append(args, "--pg-initdb-sql-files", file)
	}
	for _, dir := range p.InitdbSQLDirs {
		args = append(args, "--pg-initdb-sql-dirs", dir)
	}
	for _, file := range p.PgInitdbExtraConfFiles {
		args = append(args, "--pg-initdb-extra-conf", file)
	}
	if p.PgInitdbArgs != "" {
		args = append(args, "--pg-initdb-args", p.PgInitdbArgs)
	}
	if p.PgHbaTemplate != "" {
		args = append(args, "--pg-hba-template", p.PgHbaTemplate)
	}
	return args
}

// startPgctld starts a pgctld instance (server only, PostgreSQL init/start done separately).
// Copied from multipooler/setup_test.go.
func (p *ProcessInstance) startPgctld(ctx context.Context, t *testing.T) error {
	t.Helper()

	t.Logf("Starting %s with binary '%s'", p.Name, p.Binary)
	t.Logf("Data dir: %s, gRPC port: %d, PG port: %d", p.PoolerDir, p.GrpcPort, p.PgPort)

	if !p.Baseline && p.PgBackRestPort > 0 {
		if err := p.startPgBackRestd(ctx); err != nil {
			return err
		}
	}
	args := BuildPgctldServerArgs(p)

	p.Process = p.newCommand(ctx, t, args)

	// Set MULTIGRES_TESTDATA_DIR for directory-deletion triggered cleanup
	if len(p.Environment) > 0 {
		p.Process.SetEnv(p.Environment)
	}
	if !p.Baseline && p.PgBackRestPort > 0 {
		p.Process.AddEnv(backup.WALSocketEnv + "=" + local.NewPgBackRestdPaths(p.PoolerDir).WALSocket)
	}
	p.Process.AddEnv("MULTIGRES_TESTDATA_DIR=" + filepath.Dir(p.PoolerDir))

	t.Logf("Running server command: %v", p.Process.Args)

	if err := p.waitForStartup(ctx, t, 20*time.Second, 50); err != nil {
		return errors.Join(err, p.stopPgBackRestd())
	}

	return nil
}

func (p *ProcessInstance) startPgBackRestd(ctx context.Context) error {
	paths := local.NewPgBackRestdPaths(p.PoolerDir)
	if err := paths.Prepare(TestPostgresPassword); err != nil {
		return err
	}
	if p.BackupLocation.GetS3() != nil {
		if err := paths.WriteS3Keys(os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), os.Getenv("AWS_SESSION_TOKEN")); err != nil {
			return err
		}
	}
	initdbArgs := p.PgInitdbArgs
	if initdbArgs == "" {
		initdbArgs = os.Getenv(constants.PgInitdbArgsEnvVar)
	}
	size, err := local.InitdbWALSegmentBytes(initdbArgs)
	if err != nil {
		return err
	}
	cfg := local.PgBackRestdConfig{
		PoolerDir: p.PoolerDir, PgUser: constants.DefaultPostgresUser, TableGroup: constants.DefaultTableGroup,
		Shard: constants.DefaultShard, TLSCertDir: p.PgBackRestCertDir, CipherKeyFile: p.PgBackRestCipherFile,
		PgPort: p.PgPort, ServerPort: p.PgBackRestPort, WALSegmentBytes: size, Location: p.BackupLocation,
		PeerPGDataByPort: p.PgBackRestPeers,
	}
	args, err := cfg.BuildArgs()
	if err != nil {
		return err
	}
	cmd := executil.Command(context.WithoutCancel(ctx), "pgbackrestd", append(args, "--log-output", filepath.Join(filepath.Dir(p.LogFile), "pgbackrestd.log"))...)
	var env []string
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		switch key {
		case "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN":
		default:
			env = append(env, entry)
		}
	}
	cmd.SetEnv(env)
	if p.ConfigureSidecarCommand != nil {
		p.ConfigureSidecarCommand(cmd.Cmd)
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	p.pgBackRestd = cmd
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	if err := local.WaitForPgBackRestd(ctx, paths.ControlSocket, exited); err != nil {
		return errors.Join(err, p.stopPgBackRestd())
	}
	return nil
}

// PgBackRestdProcess returns the running test sidecar process, or nil.
func (p *ProcessInstance) PgBackRestdProcess() *os.Process {
	if p.pgBackRestd == nil {
		return nil
	}
	return p.pgBackRestd.Process
}

// StartPgBackRestd starts a replacement sidecar without touching pgctld or PostgreSQL.
func (p *ProcessInstance) StartPgBackRestd(ctx context.Context) error {
	if p.pgBackRestd != nil {
		return errors.New("pgbackrestd is already running")
	}
	return p.startPgBackRestd(ctx)
}

// StopPgBackRestd gracefully stops only the sidecar.
func (p *ProcessInstance) StopPgBackRestd() error {
	return p.stopPgBackRestd()
}

// RestartPgBackRestd gracefully replaces the sidecar without touching pgctld or PostgreSQL.
func (p *ProcessInstance) RestartPgBackRestd(ctx context.Context) error {
	if p.pgBackRestd == nil {
		return errors.New("pgbackrestd is not running")
	}
	if err := p.StopPgBackRestd(); err != nil {
		return err
	}
	return p.StartPgBackRestd(ctx)
}

func (p *ProcessInstance) stopPgBackRestd() error {
	if p.pgBackRestd == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	if !executil.TerminatePID(ctx, p.pgBackRestd.Process.Pid) {
		return fmt.Errorf("pgbackrestd %d did not exit after SIGTERM", p.pgBackRestd.Process.Pid)
	}
	p.pgBackRestd = nil
	return nil
}

// startMultipooler starts a multipooler instance.
// Copied from multipooler/setup_test.go.
func (p *ProcessInstance) startMultipooler(ctx context.Context, t *testing.T) error {
	t.Helper()

	t.Logf("Starting %s: binary '%s', gRPC port %d, cell %s", p.Name, p.Binary, p.GrpcPort, p.Cell)

	args := p.multipoolerArgs()

	// Start the multipooler server
	p.Process = p.newCommand(ctx, t, args)

	// Set MULTIGRES_TESTDATA_DIR for directory-deletion triggered cleanup
	if len(p.Environment) > 0 {
		p.Process.SetEnv(p.Environment)
	}
	p.Process.AddEnv("MULTIGRES_TESTDATA_DIR=" + filepath.Dir(p.PoolerDir))

	t.Logf("Running multipooler command: %v", p.Process.Args)

	return p.waitForStartup(ctx, t, 15*time.Second, 30)
}

// startMultiorch starts a multiorch instance.
// Follows the pattern from multiorch/multiorch_helpers.go:startMultiorch.
func (p *ProcessInstance) startMultiorch(ctx context.Context, t *testing.T) error {
	t.Helper()

	t.Logf("Starting %s: binary '%s', gRPC port %d, HTTP port %d, service-id %s", p.Name, p.Binary, p.GrpcPort, p.HttpPort, p.ServiceID)

	args := []string{
		"--cell", p.Cell,
		"--service-id", p.ServiceID,
		"--watch-targets", strings.Join(p.WatchTargets, ","),
		"--topo-global-server-addresses", p.EtcdAddr,
		"--topo-global-root", "/multigres/global",
		"--grpc-port", strconv.Itoa(p.GrpcPort),
		"--http-port", strconv.Itoa(p.HttpPort),
		"--hostname", "localhost",
		"--bookkeeping-interval", "2s",
		"--pooler-health-check-interval", "500ms",
		"--recovery-cycle-interval", "500ms",
		"--log-level", p.logLevelOrDefault(),
	}

	if p.AllowUnsafeInitialCohort {
		args = append(args, "--allow-unsafe-initial-cohort")
	}

	// Coverage builds are slower — WAL receiver can take 3-10s to connect.
	// So, we Increase the verify-replication timeout to compensate. This must
	// fire for both coverage mechanisms: subprocess coverage (GOCOVERDIR) and
	// direct coverage (-coverpkg, detected via testing.CoverMode) — see
	// utils.RunningUnderCoverage.
	if utils.RunningUnderCoverage() {
		args = append(args, "--verify-replication-timeout", "15s")
	}

	p.Process = p.newCommand(ctx, t, args)
	if p.PoolerDir != "" {
		p.Process.SetDir(p.PoolerDir)
	}

	// Set up logging like multiorch_helpers.go does
	if p.LogFile != "" {
		logF, err := os.Create(p.LogFile)
		if err != nil {
			return fmt.Errorf("failed to create log file: %w", err)
		}
		p.Process.SetStdout(logF)
		p.Process.SetStderr(logF)
	}

	// Start the process with trace context propagation. Safe to reap:
	// Stdout/Stderr are set to a plain file above.
	if err := startAndReap(p.Process); err != nil {
		return fmt.Errorf("failed to start multiorch: %w", err)
	}
	t.Logf("Started multiorch (pid: %d, grpc: %d, http: %d, log: %s)",
		p.Process.Process.Pid, p.GrpcPort, p.HttpPort, p.LogFile)

	// Wait for multiorch to be ready (using TCP port check like multiorch_helpers.go)
	if err := WaitForPortReady(t, "multiorch", p.GrpcPort, 15*time.Second, p); err != nil {
		return err
	}
	return nil
}

// startMultigateway starts a multigateway instance.
func (p *ProcessInstance) startMultigateway(ctx context.Context, t *testing.T) error {
	t.Helper()

	t.Logf("Starting %s: binary '%s', PG port %d, gRPC port %d, HTTP port %d", p.Name, p.Binary, p.PgPort, p.GrpcPort, p.HttpPort)

	args := []string{
		"--cell", p.Cell,
		"--service-id", p.ServiceID,
		"--pg-port", strconv.Itoa(p.PgPort),
		"--pg-bind-address", "127.0.0.1",
		"--topo-global-server-addresses", p.EtcdAddr,
		"--topo-global-root", p.GlobalRoot,
		"--grpc-port", strconv.Itoa(p.GrpcPort),
		"--http-port", strconv.Itoa(p.HttpPort),
		"--hostname", "localhost",
		"--log-level", p.logLevelOrDefault(),
	}

	// Add replica port flag if configured
	if p.ReplicaPgPort > 0 {
		args = append(args, "--pg-replica-port", strconv.Itoa(p.ReplicaPgPort))
	}

	// Add TLS certificate flags if configured
	if p.TLSCertFile != "" && p.TLSKeyFile != "" {
		args = append(args,
			"--pg-tls-cert-file", p.TLSCertFile,
			"--pg-tls-key-file", p.TLSKeyFile,
		)
	}

	// Append any extra args (e.g., buffer configuration flags)
	args = append(args, p.ExtraArgs...)

	p.Process = p.newCommand(ctx, t, args)

	// Set MULTIGRES_TESTDATA_DIR for directory-deletion triggered cleanup
	if len(p.Environment) > 0 {
		p.Process.SetEnv(p.Environment)
	}
	p.Process.AddEnv("MULTIGRES_TESTDATA_DIR=" + filepath.Dir(p.LogFile))

	// Set up logging
	if p.LogFile != "" {
		logF, err := os.Create(p.LogFile)
		if err != nil {
			return fmt.Errorf("failed to create log file: %w", err)
		}
		p.Process.SetStdout(logF)
		p.Process.SetStderr(logF)
	}

	// Start the process with trace context propagation. Safe to reap:
	// Stdout/Stderr are set to a plain file above.
	if err := startAndReap(p.Process); err != nil {
		return fmt.Errorf("failed to start multigateway: %w", err)
	}
	t.Logf("Started multigateway (pid: %d, pg: %d, grpc: %d, http: %d, log: %s)",
		p.Process.Process.Pid, p.PgPort, p.GrpcPort, p.HttpPort, p.LogFile)

	// Wait for multigateway to be ready (Status RPC check)
	if err := WaitForPortReady(t, "multigateway", p.GrpcPort, 3*time.Second, p); err != nil {
		return err
	}
	t.Logf("Multigateway is ready")

	return nil
}

// startMultiadmin starts a multiadmin instance pointed at the harness's etcd.
// The HTTP port serves both the JSON API used by the Next.js web UI in
// web/multiadmin/ and the gRPC-gateway endpoints; the gRPC port is used by
// the multigres CLI (admin-server flag).
func (p *ProcessInstance) startMultiadmin(ctx context.Context, t *testing.T) error {
	t.Helper()

	t.Logf("Starting %s: binary '%s', HTTP port %d, gRPC port %d", p.Name, p.Binary, p.HttpPort, p.GrpcPort)

	args := []string{
		"--http-port", strconv.Itoa(p.HttpPort),
		"--grpc-port", strconv.Itoa(p.GrpcPort),
		"--topo-global-server-addresses", p.EtcdAddr,
		"--topo-global-root", p.GlobalRoot,
		"--service-map", "grpc-multiadmin",
		"--hostname", "localhost",
		"--log-level", p.logLevelOrDefault(),
	}

	p.Process = p.newCommand(ctx, t, args)

	if len(p.Environment) > 0 {
		p.Process.SetEnv(p.Environment)
	}

	if p.LogFile != "" {
		logF, err := os.Create(p.LogFile)
		if err != nil {
			return fmt.Errorf("failed to create log file: %w", err)
		}
		p.Process.SetStdout(logF)
		p.Process.SetStderr(logF)
	}

	// Safe to reap: Stdout/Stderr are set to a plain file above.
	if err := startAndReap(p.Process); err != nil {
		return fmt.Errorf("failed to start multiadmin: %w", err)
	}
	t.Logf("Started multiadmin (pid: %d, http: %d, grpc: %d, log: %s)",
		p.Process.Process.Pid, p.HttpPort, p.GrpcPort, p.LogFile)

	if err := WaitForPortReady(t, "multiadmin", p.GrpcPort, 15*time.Second, p); err != nil {
		return err
	}
	t.Logf("Multiadmin is ready")
	return nil
}

// waitForStartup handles the common startup and waiting logic.
// Copied from multipooler/setup_test.go.
func (p *ProcessInstance) waitForStartup(ctx context.Context, t *testing.T, timeout time.Duration, logInterval int) error {
	t.Helper()

	// Start the process in background with trace context propagation. Safe
	// to reap here: neither caller of waitForStartup (pgctld, multipooler)
	// sets Stdout/Stderr to a pipe.
	start := time.Now()
	err := startAndReap(p.Process)
	if err != nil {
		return fmt.Errorf("failed to start %s: %w", p.Name, err)
	}
	t.Logf("%s server process started with PID %d", p.Name, p.Process.Process.Pid)

	// Give the process a moment to potentially fail immediately
	time.Sleep(500 * time.Millisecond)

	// Check if process died immediately
	if code, exited := p.Process.ExitCode(); exited {
		t.Logf("%s process died immediately: exit code %d", p.Name, code)
		p.LogRecentOutput(t, "Process died immediately")
		return fmt.Errorf("%s process died immediately: exit code %d", p.Name, code)
	}

	// Wait for server to be ready
	deadline := time.Now().Add(timeout)
	connectAttempts := 0
	for time.Now().Before(deadline) {
		// Check if process died during startup
		if code, exited := p.Process.ExitCode(); exited {
			t.Logf("%s process died during startup: exit code %d", p.Name, code)
			p.LogRecentOutput(t, "Process died during startup")
			return fmt.Errorf("%s process died: exit code %d", p.Name, code)
		}

		connectAttempts++
		// Test gRPC connectivity
		conn, err := net.DialTimeout("tcp", fmt.Sprintf("localhost:%d", p.GrpcPort), 100*time.Millisecond)
		if err == nil {
			conn.Close()
			t.Logf("%s started successfully on gRPC port %d (after %d attempts, %s)", p.Name, p.GrpcPort, connectAttempts, time.Since(start).Round(time.Millisecond))
			return nil
		}
		if connectAttempts%logInterval == 0 {
			t.Logf("Still waiting for %s to start (attempt %d, error: %v)...", p.Name, connectAttempts, err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	// If we timed out, try to get process status
	if p.Process.IsRunningOrZombie() {
		t.Logf("%s process is still running but not responding on gRPC port %d", p.Name, p.GrpcPort)
	}

	t.Logf("Timeout waiting for %s after %d connection attempts", p.Name, connectAttempts)
	p.LogRecentOutput(t, "Timeout waiting for server to start")
	return fmt.Errorf("timeout: %s failed to start listening on port %d after %d attempts", p.Name, p.GrpcPort, connectAttempts)
}

// LogRecentOutput logs recent output from the process log file.
// Copied from multipooler/setup_test.go.
func (p *ProcessInstance) LogRecentOutput(t *testing.T, context string) {
	t.Helper()
	if p.LogFile == "" {
		return
	}

	content, err := os.ReadFile(p.LogFile)
	if err != nil {
		t.Logf("Failed to read log file %s: %v", p.LogFile, err)
		return
	}

	if len(content) == 0 {
		t.Logf("%s log file %s is empty", p.Name, p.LogFile)
		return
	}

	logContent := string(content)
	t.Logf("%s %s - Recent log output from %s:\n%s", p.Name, context, p.LogFile, logContent)
}

// IsRunningOrZombie delegates to Process.IsRunningOrZombie — see its docs
// for the zombie-window limitation this name discloses.
func (p *ProcessInstance) IsRunningOrZombie() bool {
	if p == nil || p.Process == nil {
		return false
	}
	return p.Process.IsRunningOrZombie()
}

// StopPostgres stops PostgreSQL via pgctld gRPC (best effort, no error handling).
// Uses "fast" mode, which takes a checkpoint before stopping.
// Use this to stop postgres before removing data directories for auto-restore tests.
func (p *ProcessInstance) StopPostgres(t *testing.T) {
	t.Helper()
	p.stopPostgreSQL("fast")
}

// StopPostgresImmediate stops PostgreSQL via pgctld gRPC with "immediate" mode,
// which sends SIGQUIT and skips the pre-shutdown checkpoint. Use this when the
// data directory is about to be wiped anyway, to avoid long graceful-shutdown
// windows that can leave the postgres listen port in TIME_WAIT and block the
// next postgres from binding it on restart.
func (p *ProcessInstance) StopPostgresImmediate(t *testing.T) {
	t.Helper()
	p.stopPostgreSQL("immediate")
}

// stopPostgreSQL stops PostgreSQL via gRPC (best effort, no error handling).
// mode is passed through to pg_ctl stop -m (smart | fast | immediate).
func (p *ProcessInstance) stopPostgreSQL(mode string) {
	conn, err := grpc.NewClient(
		fmt.Sprintf("passthrough:///localhost:%d", p.GrpcPort),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return // Can't connect, nothing we can do
	}
	defer conn.Close()

	client := pgctldservice.NewPgCtldClient(conn)

	// pg_ctl stop -m fast takes a checkpoint before stopping, which can
	// take several seconds under load. Immediate mode skips the checkpoint.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, _ = client.Stop(ctx, &pgctldservice.StopRequest{Mode: mode})
}

// TerminateGracefully gracefully terminates a process by first sending SIGTERM,
// waiting for graceful shutdown, and only using SIGKILL if necessary.
// For pgctld, it first stops PostgreSQL via gRPC so that System V shared memory
// segments are released (macOS kern.sysv.shmmni defaults to 32).
//
// It reports whether the process exited on its own within timeout. It returns
// false when the process had to be killed (or could not be stopped at all), so
// a caller that depends on the shutdown hooks having run can fail on it. Callers
// that only clean up may ignore the result.
func (p *ProcessInstance) TerminateGracefully(logf func(string, ...any), timeout time.Duration) bool {
	defer func() {
		if err := p.stopPgBackRestd(); err != nil {
			logf("WARNING: %v", err)
		}
	}()
	if p.Process == nil || p.Process.Process == nil {
		return true
	}

	// For pgctld, stop PostgreSQL first via gRPC. pg_ctl stop -m fast
	// releases SysV shared memory segments that would otherwise leak.
	if p.Binary == "pgctld" {
		p.stopPostgreSQL("fast")
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	exitErr, stopped := p.Process.Stop(ctx)
	// Stop reports success after a SIGKILL too. It only sends SIGKILL once the
	// graceful wait has used the whole budget, so an expired context means the
	// process did not exit by itself.
	graceful := stopped && ctx.Err() == nil
	switch {
	case !stopped:
		logf("WARNING: %s did not terminate within %v (shared memory segments may leak)", p.Name, timeout)
	case !graceful:
		logf("WARNING: %s did not exit within %v and was killed", p.Name, timeout)
	case exitErr != nil:
		logf("%s terminated with error: %v", p.Name, exitErr)
	default:
		logf("%s terminated gracefully", p.Name)
	}
	return graceful
}

// CleanupFunc returns a cleanup function that gracefully terminates the process.
func (p *ProcessInstance) CleanupFunc(logf func(string, ...any)) func() {
	return func() { p.TerminateGracefully(logf, 5*time.Second) }
}

// WaitForPortReady waits for proc to be ready by checking its gRPC port.
// Follows the pattern from multiorch/multiorch_helpers.go:waitForProcessReady.
func WaitForPortReady(t *testing.T, name string, grpcPort int, timeout time.Duration, proc *ProcessInstance) error {
	t.Helper()

	// Process startup is slower under coverage instrumentation; widen the wait
	// budget there (see ScaleTimeout).
	timeout = utils.ScaleTimeout(timeout)

	start := time.Now()
	deadline := start.Add(timeout)
	connectAttempts := 0
	for time.Now().Before(deadline) {
		// Fail fast if the process already died, instead of polling a dead target.
		if !proc.IsRunningOrZombie() {
			return fmt.Errorf("%s process exited before becoming ready on port %d", name, grpcPort)
		}

		connectAttempts++
		// Test gRPC connectivity
		conn, err := net.DialTimeout("tcp", fmt.Sprintf("localhost:%d", grpcPort), 100*time.Millisecond)
		if err == nil {
			conn.Close()
			t.Logf("%s ready on gRPC port %d (after %d attempts, %s)", name, grpcPort, connectAttempts, time.Since(start).Round(time.Millisecond))
			return nil
		}
		if connectAttempts%10 == 0 {
			t.Logf("Still waiting for %s to start (attempt %d)...", name, connectAttempts)
		}
		time.Sleep(100 * time.Millisecond)
	}

	return fmt.Errorf("timeout: %s failed to start listening on port %d after %d attempts", name, grpcPort, connectAttempts)
}
