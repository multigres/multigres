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

package shardsetup

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/cmd/pgctld/testutil"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/etcdtopo"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/provisioner/local"
	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/executil"
)

// MultipoolerInstance represents a multipooler instance, which is a pair of pgctld + multipooler processes.
// In multigres, a multipooler always has both: pgctld manages PostgreSQL, multipooler handles pooling.
type MultipoolerInstance struct {
	Name        string
	Pgctld      *ProcessInstance
	Multipooler *ProcessInstance
}

// ShardSetup holds shared test infrastructure for a single shard.
// MultipoolerInstances are stored in a map by name for flexible access.
type ShardSetup struct {
	TempDir        string
	TempDirCleanup func()
	EtcdClientAddr string
	EtcdCmd        *executil.Cmd
	TopoServer     topoclient.Store
	CellName       string

	// Context for all processes started by this ShardSetup.
	// Cancelled when Cleanup() is called to gracefully terminate all processes.
	runningCtx context.Context

	// upgradePending is set while the shard still runs baseline pgctld and
	// multipooler binaries that upgrade mode (BaselineBinDirEnv) has yet to
	// replace.
	upgradePending bool
	cancel         context.CancelFunc

	// MultipoolerInstances indexed by name (e.g., "pooler-1", "pooler-2", "pooler-3")
	Multipoolers map[string]*MultipoolerInstance

	// PrimaryName is the name of the node elected as primary after bootstrap.
	// Set by initializeWithMultiorch. Use GetPrimary() to access.
	PrimaryName string

	// Multiorch instances (can have multiple)
	MultiorchInstances map[string]*ProcessInstance

	// Multigateway instance (optional, enabled via WithMultigateway)
	Multigateway              *ProcessInstance
	MultigatewayPgPort        int // PostgreSQL protocol port for multigateway
	MultigatewayReplicaPgPort int // PostgreSQL replica-reads port for multigateway (0 = disabled)

	// Multiadmin instance (optional, enabled via WithMultiadmin).
	// The HTTP port is what the Next.js web UI in web/multiadmin/ talks to;
	// point it via MULTIADMIN_API_URL=http://localhost:<MultiadminHttpPort>.
	Multiadmin         *ProcessInstance
	MultiadminHttpPort int
	MultiadminGrpcPort int

	// PgBackRestCertPaths stores the paths to pgBackRest TLS certificates
	PgBackRestCertPaths *local.PgBackRestCertPaths

	// MultigatewayTLSCertPaths stores the paths to multigateway TLS certificates.
	// Set when WithMultigatewayTLS() is used.
	MultigatewayTLSCertPaths *MultigatewayTLSCertPaths

	// MultipoolerPGTLSCertPaths stores the paths used to provision postgres with
	// TLS and the matching CA the multipooler verifies against.
	// Set when WithMultipoolerPGTLS() is used.
	MultipoolerPGTLSCertPaths *MultipoolerPGTLSCertPaths

	// MetricsPorts maps instance name to its Prometheus metrics port.
	// Set when WithMetricsExport() is used. Scrape http://localhost:<port>/metrics.
	MetricsPorts map[string]int

	// BackupLocation stores backup configuration from topology
	BackupLocation *clustermetadatapb.BackupLocation

	// BackupCipherKey is the backup cipher passphrase minted by
	// WithBackupEncryption (empty when encryption is not enabled). Exposed so
	// tests can compute the expected key fingerprint.
	BackupCipherKey string

	// BaselineGucs stores the GUC values captured after bootstrap completes.
	// These are the "clean state" values that ValidateCleanState checks against
	// and that cleanup restores to. Structure: node name → GUC name → value.
	// After bootstrap with replication configured, this includes:
	// - Primary: synchronous_standby_names, synchronous_commit
	// - Replicas: primary_conninfo
	BaselineGucs map[string]map[string]string

	// TableGroups holds the tablegroups provisioned by WithTableGroup,
	// AddTableGroup or ProvisionTableGroup, by name. Their shards' processes
	// are kept here and never in Multipoolers or MultiorchInstances, so
	// every field above keeps meaning the catalog shard (default/0-inf).
	TableGroups map[string]*ProvisionedTableGroup

	// database is the database the setup created in topology.
	database string
	// provisionConfig is the part of the setup's configuration the
	// provisioner applies to the poolers and multiorchs it starts.
	provisionConfig provisionConfig
}

// Context returns the running context for this setup, which is cancelled when Cleanup() is called.
// Use this when starting processes that should live for the lifetime of the cluster.
func (s *ShardSetup) Context() context.Context {
	return s.runningCtx
}

// StopEtcd gracefully stops the etcd process to simulate an etcd outage.
func (s *ShardSetup) StopEtcd(t *testing.T) {
	t.Helper()
	if s.EtcdCmd == nil {
		t.Fatal("StopEtcd: no etcd process to stop")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, stopped := s.EtcdCmd.Stop(ctx)
	require.True(t, stopped, "StopEtcd: failed to stop etcd process within deadline")
	t.Log("StopEtcd: etcd process stopped")
}

// RestartEtcd starts etcd again after StopEtcd, at the same address and with the same
// data. It runs until the test ends.
func (s *ShardSetup) RestartEtcd(t *testing.T) {
	t.Helper()
	addr, err := url.Parse(s.EtcdClientAddr)
	require.NoError(t, err)
	port, err := strconv.Atoi(addr.Port())
	require.NoError(t, err)
	_, _, s.EtcdCmd = etcdtopo.StartEtcdWithOptions(t, etcdtopo.EtcdOptions{
		ClientPort: port, PeerPort: utils.GetFreePort(t), DataDir: filepath.Join(s.TempDir, "etcd_data"),
	})
	t.Log("RestartEtcd: etcd is back")
}

// GetMultipoolerInstance returns a multipooler instance by name, or nil if not found.
func (s *ShardSetup) GetMultipoolerInstance(name string) *MultipoolerInstance {
	if s == nil || s.Multipoolers == nil {
		return nil
	}
	return s.Multipoolers[name]
}

// GetMultipooler returns the multipooler process for an instance by name.
// Convenience method for tests that need just the multipooler process.
func (s *ShardSetup) GetMultipooler(name string) *ProcessInstance {
	inst := s.GetMultipoolerInstance(name)
	if inst == nil {
		return nil
	}
	return inst.Multipooler
}

// GetPgctld returns the pgctld process for an instance by name.
// Convenience method for tests that need just the pgctld process.
func (s *ShardSetup) GetPgctld(name string) *ProcessInstance {
	inst := s.GetMultipoolerInstance(name)
	if inst == nil {
		return nil
	}
	return inst.Pgctld
}

// GetMultiorch returns a multiorch instance by name, or nil if not found.
func (s *ShardSetup) GetMultiorch(name string) *ProcessInstance {
	if s == nil || s.MultiorchInstances == nil {
		return nil
	}
	return s.MultiorchInstances[name]
}

// GetPrimary returns the multipooler instance that was elected as primary.
// Fails the test if no primary has been set (e.g., before bootstrap).
func (s *ShardSetup) GetPrimary(t *testing.T) *MultipoolerInstance {
	t.Helper()
	if s == nil || s.PrimaryName == "" {
		t.Fatal("GetPrimary: no primary has been elected yet")
	}
	return s.GetMultipoolerInstance(s.PrimaryName)
}

// RefreshPrimary queries all multipoolers to find the current primary and
// updates PrimaryName. Fatals if no primary is found. Inside polling loops
// (assert.Never / assert.Eventually) use TryFindPrimary instead — a
// transient miss in a poll should not fatal the test.
func (s *ShardSetup) RefreshPrimary(t *testing.T) *MultipoolerInstance {
	t.Helper()
	inst, ok := s.TryFindPrimary(t)
	if !ok {
		t.Fatal("RefreshPrimary: no primary found in cluster")
	}
	return inst
}

// TryFindPrimary is the single-shot, non-fatal probe used by RefreshPrimary.
// Returns (instance, true) on success, (nil, false) when no pooler currently
// reports IsInitialized + PoolerType=PRIMARY. Suitable for poll callbacks
// (e.g. assert.Never) where a single miss should retry, not fail the test —
// the Status RPC for a given pooler can transiently time out while multiorch
// is reconciling sync_standby_names.
func (s *ShardSetup) TryFindPrimary(t *testing.T) (*MultipoolerInstance, bool) {
	t.Helper()

	for name, inst := range s.Multipoolers {
		client, err := NewMultipoolerClient(inst.Multipooler.GrpcPort)
		if err != nil {
			continue
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := client.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
		cancel()
		client.Close()

		if err != nil {
			continue
		}

		if resp.Status.IsInitialized && resp.Status.PoolerType == clustermetadatapb.PoolerType_PRIMARY {
			s.PrimaryName = name
			t.Logf("TryFindPrimary: current primary is %s", name)
			return inst, true
		}
	}

	return nil, false
}

// GetStandbys returns all multipooler instances that are not the primary.
func (s *ShardSetup) GetStandbys() []*MultipoolerInstance {
	var standbys []*MultipoolerInstance
	for name, inst := range s.Multipoolers {
		if name != s.PrimaryName {
			standbys = append(standbys, inst)
		}
	}
	return standbys
}

// PrimaryMultipooler returns the multipooler process for the elected primary.
func (s *ShardSetup) PrimaryMultipooler(t *testing.T) *ProcessInstance {
	t.Helper()
	return s.GetPrimary(t).Multipooler
}

// PrimaryPgctld returns the pgctld process for the elected primary.
func (s *ShardSetup) PrimaryPgctld(t *testing.T) *ProcessInstance {
	t.Helper()
	return s.GetPrimary(t).Pgctld
}

// ConnectPrimaryAdmin opens an administrative connection to the primary
// postgres of this cohort, for fixtures that must go around the pooler.
func (s *ShardSetup) ConnectPrimaryAdmin(t *testing.T) *pgx.Conn {
	t.Helper()
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, fmt.Sprintf("host=127.0.0.1 port=%d user=postgres password=%s dbname=postgres sslmode=disable",
		s.PostgresPort(t), TestPostgresPassword))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// CreateMultipoolerInstance creates a new multipooler instance (pgctld + multipooler pair) with the given name.
// The instance is added to the setup's Multipoolers map.
// Follows the patterns from multipooler/setup_test.go.
func (s *ShardSetup) CreateMultipoolerInstance(t *testing.T, name string, grpcPort, pgPort, multipoolerPort int) *MultipoolerInstance {
	t.Helper()

	if s.Multipoolers == nil {
		s.Multipoolers = make(map[string]*MultipoolerInstance)
	}
	inst := s.newMultipoolerInstance(t, name, grpcPort, pgPort, multipoolerPort)
	s.Multipoolers[name] = inst
	return inst
}

// newMultipoolerInstance creates a multipooler instance (pgctld + multipooler
// pair) without adding it to any shard's bookkeeping. CreateMultipoolerInstance
// adds it to the catalog shard; the provisioner adds it to a provisioned shard.
func (s *ShardSetup) newMultipoolerInstance(t *testing.T, name string, grpcPort, pgPort, multipoolerPort int) *MultipoolerInstance {
	t.Helper()

	// Generate pgBackRest certificates once for the entire setup (shared across all multipoolers)
	if s.PgBackRestCertPaths == nil {
		s.PgBackRestCertPaths = s.generatePgBackRestCerts(t)
	}

	// Allocate a port for pgBackRest server (one per multipooler)
	pgbackrestPort := utils.GetFreePort(t)

	// Allocate an HTTP port for pgctld health endpoints
	pgctldHttpPort := utils.GetFreePort(t)

	// Allocate an HTTP port for multipooler (prevents port collision with dynamic allocation)
	multipoolerHttpPort := utils.GetFreePort(t)

	// Create pgctld instance
	pgbackrestCertDir := filepath.Join(s.TempDir, "certs")
	pgctld := CreatePgctldInstance(t, name, s.TempDir, grpcPort, pgPort, pgctldHttpPort, pgbackrestPort, pgbackrestCertDir, s.BackupLocation)

	// Create multipooler instance with pgBackRest cert paths and port
	// The name (e.g., "primary") is used as the service-id, combined with cell in the topology
	multipooler := CreateMultipoolerProcessInstance(t, name, s.TempDir, multipoolerPort, multipoolerHttpPort,
		"localhost:"+strconv.Itoa(grpcPort), pgctld.PoolerDir, pgPort, s.EtcdClientAddr, s.CellName,
		s.PgBackRestCertPaths, pgbackrestPort)

	return &MultipoolerInstance{
		Name:        name,
		Pgctld:      pgctld,
		Multipooler: multipooler,
	}
}

// CreateMultipoolerProcessInstance creates a new multipooler process instance configuration.
// Follows the pattern from multipooler/setup_test.go:createMultipoolerInstance.
func CreateMultipoolerProcessInstance(t *testing.T, name, baseDir string, grpcPort, httpPort int, pgctldAddr string, pgctldDataDir string, pgPort int, etcdAddr string, cell string, certPaths *local.PgBackRestCertPaths, pgbackrestPort int) *ProcessInstance {
	t.Helper()

	logFile := filepath.Join(baseDir, name, "multipooler.log")
	// Create log directory
	err := os.MkdirAll(filepath.Dir(logFile), 0o755)
	require.NoError(t, err)

	// Default to the standard Unix socket path under the pgctld data dir.
	// Tests that need the TCP path (e.g. PG TLS) clear this after creation.
	socketFile := constants.PostgresSocketFilePath(pgctldDataDir, pgPort)

	inst := &ProcessInstance{
		Name:        name,
		Cell:        cell,
		LogFile:     logFile,
		GrpcPort:    grpcPort,
		HttpPort:    httpPort,
		PgPort:      pgPort,
		PgctldAddr:  pgctldAddr,
		PoolerDir:   pgctldDataDir,
		EtcdAddr:    etcdAddr,
		Binary:      "multipooler",
		SocketFile:  socketFile,
		Environment: append(utils.BaseTestEnv(), "PGCONNECT_TIMEOUT=5", "POSTGRES_PASSWORD="+TestPostgresPassword, constants.PgDataDirEnvVar+"="+filepath.Join(pgctldDataDir, "pg_data")),
	}

	// Store pgBackRest cert paths struct and port for later use when starting multipooler
	inst.PgBackRestCertPaths = certPaths
	inst.PgBackRestPort = pgbackrestPort

	return inst
}

// CreateMultiorchInstance creates a new multiorch instance and adds it to the setup.
// Returns the instance and a cleanup function that should be deferred or called manually.
// The cleanup function gracefully terminates the process if it's still running.
func (s *ShardSetup) CreateMultiorchInstance(t *testing.T, name string, watchTargets []string, config *SetupConfig) (*ProcessInstance, func()) {
	t.Helper()

	if s.MultiorchInstances == nil {
		s.MultiorchInstances = make(map[string]*ProcessInstance)
	}
	instance := s.newMultiorchInstance(t, name, watchTargets, config)
	s.MultiorchInstances[name] = instance
	return instance, instance.CleanupFunc(t.Logf)
}

// newMultiorchInstance creates a multiorch instance without adding it to any
// shard's bookkeeping. CreateMultiorchInstance adds it to the catalog shard;
// the provisioner gives it to a provisioned shard.
func (s *ShardSetup) newMultiorchInstance(t *testing.T, name string, watchTargets []string, config *SetupConfig) *ProcessInstance {
	t.Helper()

	orchDataDir := filepath.Join(s.TempDir, name)
	logFile := filepath.Join(orchDataDir, "multiorch.log")

	// Create data directory
	err := os.MkdirAll(orchDataDir, 0o755)
	require.NoError(t, err)

	grpcPort := utils.GetFreePort(t)
	httpPort := utils.GetFreePort(t)

	instance := &ProcessInstance{
		Name:                     name,
		PoolerDir:                orchDataDir,
		LogFile:                  logFile,
		GrpcPort:                 grpcPort,
		HttpPort:                 httpPort,
		Cell:                     config.CellName,
		EtcdAddr:                 s.EtcdClientAddr,
		WatchTargets:             watchTargets,
		ServiceID:                name, // Use the instance name as the service ID
		Binary:                   "multiorch",
		Environment:              os.Environ(),
		AllowUnsafeInitialCohort: !config.RequireFailureSafeInitialCohort,
		LogLevel:                 config.LogLevel,
	}

	return instance
}

// CreateMultigatewayInstance creates a multigateway process instance.
// Returns the created ProcessInstance. Does not start the process.
// Call Start() on the returned instance to start it, and waitForMultigatewayQueryServing() after bootstrap.
func (s *ShardSetup) CreateMultigatewayInstance(t *testing.T, name string, pgPort, httpPort, grpcPort int) *ProcessInstance {
	t.Helper()

	inst := &ProcessInstance{
		Name:        name,
		Binary:      "multigateway",
		Cell:        s.CellName,
		ServiceID:   fmt.Sprintf("%s-%s", name, s.CellName),
		PgPort:      pgPort,
		HttpPort:    httpPort,
		GrpcPort:    grpcPort,
		EtcdAddr:    s.EtcdClientAddr,
		GlobalRoot:  "/multigres/global",
		LogFile:     filepath.Join(s.TempDir, name+".log"),
		Environment: os.Environ(),
	}

	// Add TLS cert paths if multigateway TLS is enabled
	if s.MultigatewayTLSCertPaths != nil {
		inst.TLSCertFile = s.MultigatewayTLSCertPaths.ServerCertFile
		inst.TLSKeyFile = s.MultigatewayTLSCertPaths.ServerKeyFile
	}

	s.Multigateway = inst
	s.MultigatewayPgPort = pgPort

	return inst
}

// CreateMultiadminInstance creates a multiadmin process instance.
// Returns the created ProcessInstance. Does not start the process.
func (s *ShardSetup) CreateMultiadminInstance(t *testing.T, name string, httpPort, grpcPort int) *ProcessInstance {
	t.Helper()

	inst := &ProcessInstance{
		Name:        name,
		Binary:      "multiadmin",
		Cell:        s.CellName,
		ServiceID:   fmt.Sprintf("%s-%s", name, s.CellName),
		HttpPort:    httpPort,
		GrpcPort:    grpcPort,
		EtcdAddr:    s.EtcdClientAddr,
		GlobalRoot:  "/multigres/global",
		LogFile:     filepath.Join(s.TempDir, name+".log"),
		Environment: os.Environ(),
	}

	s.Multiadmin = inst
	s.MultiadminHttpPort = httpPort
	s.MultiadminGrpcPort = grpcPort

	return inst
}

// WaitForMultigatewayQueryServing waits for multigateway to be able to execute queries.
// This verifies that multigateway has discovered poolers from topology and can route queries.
// Should be called AFTER bootstrap completes.
//
// The timeout is generous (30s) because after bootstrap, the multigateway needs time to:
// 1. Receive the topology watch notification that pooler-1 was promoted to PRIMARY
// 2. Update its LoadBalancer with the new PRIMARY pooler
// This typically takes a few seconds but can be longer under load or slow CI environments.
func (s *ShardSetup) WaitForMultigatewayQueryServing(t *testing.T) {
	t.Helper()
	s.waitForMultigatewayQueryServingOnPort(t, s.MultigatewayPgPort)
}

// waitForMultigatewayQueryServingOnPort is WaitForMultigatewayQueryServing
// parameterized by port, so any gateway can share the same readiness probe.
func (s *ShardSetup) waitForMultigatewayQueryServingOnPort(t *testing.T, pgPort int) {
	t.Helper()
	clustersetup.WaitForQueryServingOnPort(t, pgPort, s.MultigatewayTLSCertPaths != nil)
}

// Cleanup cleans up the shared test infrastructure.
// If testsFailed is true, preserves the temp directory with logs for debugging.
// Follows the pattern from multipooler/setup_test.go:cleanupSharedTestSetup.
func (s *ShardSetup) Cleanup(testsFailed bool) {
	if s == nil {
		return
	}

	logf := func(format string, args ...any) {
		fmt.Fprintf(os.Stderr, format+"\n", args...)
	}

	// Gracefully terminate all processes BEFORE cancelling the context.
	// For pgctld this issues pg_ctl stop via gRPC, which releases System V
	// shared memory segments. The gRPC call must happen while the context
	// is still active so it can reach the running pgctld.
	//
	// Provisioned shards go first, each multiorch before its poolers so it
	// doesn't react to them stopping.
	for _, sh := range s.provisionedShards() {
		if sh.Multiorch != nil {
			sh.Multiorch.TerminateGracefully(logf, 5*time.Second)
		}
		terminateMultipoolers(logf, sh.Multipoolers)
	}
	terminateMultipoolers(logf, s.Multipoolers)
	if s.Multigateway != nil {
		s.Multigateway.TerminateGracefully(logf, 5*time.Second)
	}
	if s.Multiadmin != nil {
		s.Multiadmin.TerminateGracefully(logf, 5*time.Second)
	}
	for _, mo := range s.MultiorchInstances {
		mo.TerminateGracefully(logf, 5*time.Second)
	}

	// Cancel the context to terminate any remaining processes. Processes
	// wrapped in run_in_test.sh (etcd) are started with
	// context.Background() and use a separate goroutine to detect context
	// cancellation and clean up.
	if s.cancel != nil {
		s.cancel()
	}

	// Close topology server (can do this immediately since context cancellation is async)
	if s.TopoServer != nil {
		s.TopoServer.Close()
	}

	// Release segments of postmasters that died uncleanly, even when the temp
	// directory is preserved: nothing restarts postgres there afterwards.
	if s.TempDir != "" {
		testutil.ReleaseOrphanedSharedMemory(logf, s.TempDir)
	}

	// Clean up temp directory only if tests passed
	if s.TempDirCleanup != nil && !testsFailed {
		s.TempDirCleanup()
	}
}

// terminateMultipoolers gracefully stops every pooler's multipooler and pgctld.
func terminateMultipoolers(logf func(string, ...any), poolers map[string]*MultipoolerInstance) {
	for _, inst := range poolers {
		if inst.Multipooler != nil {
			inst.Multipooler.TerminateGracefully(logf, 5*time.Second)
		}
		if inst.Pgctld != nil {
			// pgctld needs longer: stopPostgreSQL issues pg_ctl stop
			// via gRPC (10s timeout) before SIGTERM is sent.
			inst.Pgctld.TerminateGracefully(logf, 15*time.Second)
		}
	}
}

// DumpServiceLogs prints the location of service log files to help debug test failures.
// Every process's log, provisioned shards' included, is under TempDir.
// Call this before cleanup so logs are available.
// Always prints the temp directory location. If TEST_PRINT_LOGS env var is set, also prints log contents.
// Follows the pattern from multipooler/setup_test.go:dumpServiceLogs.
func (s *ShardSetup) DumpServiceLogs() {
	if s == nil {
		return
	}

	// Use the shared utility function which prints location and optionally all logs
	PrintLogLocation(s.TempDir)
}

// CheckSharedProcesses verifies all shared test processes are still running.
// This catches crashes from previous tests early, before confusing timeout errors.
// Follows the pattern from multipooler/setup_test.go:checkSharedProcesses.
func (s *ShardSetup) CheckSharedProcesses(t *testing.T) {
	t.Helper()

	if s == nil {
		return
	}

	var dead []string

	// Check multigateway
	if s.Multigateway != nil && !s.Multigateway.IsRunningOrZombie() {
		dead = append(dead, "multigateway")
	}

	// Check multiadmin
	if s.Multiadmin != nil && !s.Multiadmin.IsRunningOrZombie() {
		dead = append(dead, "multiadmin")
	}

	// Check multipooler instances
	for name, inst := range s.Multipoolers {
		if inst.Pgctld != nil && !inst.Pgctld.IsRunningOrZombie() {
			dead = append(dead, name+"-pgctld")
		}
		if inst.Multipooler != nil && !inst.Multipooler.IsRunningOrZombie() {
			dead = append(dead, name+"-multipooler")
		}
	}

	// TODO (@rafa): We can check multiorch processes once
	// we are able to disable them on a shard basis.

	// Provisioned shards' multiorchs run for the life of the setup, so they
	// are checked too.
	for _, sh := range s.provisionedShards() {
		for name, inst := range sh.Multipoolers {
			if inst.Pgctld != nil && !inst.Pgctld.IsRunningOrZombie() {
				dead = append(dead, name+"-pgctld")
			}
			if inst.Multipooler != nil && !inst.Multipooler.IsRunningOrZombie() {
				dead = append(dead, name+"-multipooler")
			}
		}
		if sh.Multiorch != nil && !sh.Multiorch.IsRunningOrZombie() {
			dead = append(dead, sh.Multiorch.Name)
		}
	}

	if len(dead) > 0 {
		t.Fatalf("Shared test process(es) died: %v. A previous test likely crashed them. Check service logs above.", dead)
	}
}

// GetComparisonTargets returns test targets for both the primary PostgreSQL instance and
// the multigateway. Running identical tests against both ensures the proxy behavior
// matches native PostgreSQL exactly.
func (s *ShardSetup) GetComparisonTargets(t *testing.T) []TestTarget {
	t.Helper()
	primary := s.GetPrimary(t)
	return []TestTarget{
		{Name: "postgres", Port: primary.Pgctld.PgPort},
		{Name: "multigateway", Port: s.MultigatewayPgPort},
	}
}
