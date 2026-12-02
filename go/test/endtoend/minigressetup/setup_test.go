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

package minigressetup

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	brpb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	brconnect "github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
	"github.com/multigres/multigres/go/provisioner/local"
	adminserver "github.com/multigres/multigres/go/services/multiadmin"
	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/testpoll"
)

var setupManager = clustersetup.NewSharedSetupManager(func(t *testing.T) *Setup {
	return New(t)
})

func TestMain(m *testing.M) {
	exitCode := clustersetup.RunTestMain(m)
	if exitCode != 0 {
		setupManager.DumpLogs()
	}
	setupManager.Cleanup()
	os.Exit(exitCode) //nolint:forbidigo // TestMain() is allowed to call os.Exit
}

func skipIfShort(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("Skipping end-to-end test (short mode)")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("Skipping end-to-end test (no postgres binaries)")
	}
}

// TestMinigres_ServesQueries checks the harness end to end: the shared Minigres
// cluster is in its clean state, and both comparison targets answer, the proxy
// target through the minigres process.
func TestMinigres_ServesQueries(t *testing.T) {
	skipIfShort(t)
	setup := setupManager.Get(t)
	setup.SetupTest(t)

	targets := setup.ComparisonTargets(t)
	require.Len(t, targets, 2)
	for _, target := range targets {
		t.Run(target.Name, func(t *testing.T) {
			db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", target.Port, "sslmode=disable", "connect_timeout=5"))
			require.NoError(t, err)
			defer db.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			var one int
			require.NoError(t, db.QueryRowContext(ctx, "SELECT 1").Scan(&one))
			assert.Equal(t, 1, one)

			tx, err := db.BeginTx(ctx, nil)
			require.NoError(t, err)
			_, err = tx.ExecContext(ctx, "CREATE TEMP TABLE harness_check (x int)")
			require.NoError(t, err)
			_, err = tx.ExecContext(ctx, "INSERT INTO harness_check VALUES (1), (2)")
			require.NoError(t, err)
			var sum int
			require.NoError(t, tx.QueryRowContext(ctx, "SELECT sum(x) FROM harness_check").Scan(&sum))
			assert.Equal(t, 3, sum)
			require.NoError(t, tx.Rollback())
		})
	}
	assert.Equal(t, setup.ClientPort(), targets[1].Port, "the proxy target is the minigres client port")
	assert.Equal(t, setup.GatewayLogFile(), setup.PoolerLogFile(t), "minigres writes both halves to one log")
}

// TestMinigres_QueriesStayInProcess checks that the query service is not
// served over gRPC: the external gRPC port answers the admin services but not
// MultipoolerService, while queries through the client port still reach the
// multipooler, which the gateway calls directly in the same process.
func TestMinigres_QueriesStayInProcess(t *testing.T) {
	skipIfShort(t)
	setup := setupManager.Get(t)
	setup.SetupTest(t)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// The query service is not on the external port.
	queryClient, err := clustersetup.NewMultipoolerTestClient(fmt.Sprintf("localhost:%d", setup.Minigres.GrpcPort))
	require.NoError(t, err)
	defer queryClient.Close()
	_, err = queryClient.ExecuteQuery(ctx, "SELECT 1", 1)
	require.Error(t, err)
	assert.Equal(t, codes.Unimplemented, status.Code(err), "MultipoolerService must not be served on the external port: %v", err)
	assert.Contains(t, err.Error(), "unknown service", "the service is absent, not merely unimplemented")

	// The admin services are.
	managerClient, err := clustersetup.NewMultipoolerClient(setup.Minigres.GrpcPort)
	require.NoError(t, err)
	defer managerClient.Close()
	_, err = managerClient.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err, "the pooler manager service stays on the external port")

	// Queries still reach the multipooler, through the gateway.
	db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	defer db.Close()
	var one int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT 1").Scan(&one))
	assert.Equal(t, 1, one)
}

// TestMinigres_GatewayIgnoresOtherPoolers registers another pooler for the same
// database in the shared topology, as another Minigres process would, and
// checks that the gateway never learns of it: it follows only the pooler in
// its own process, not the topology.
func TestMinigres_GatewayIgnoresOtherPoolers(t *testing.T) {
	skipIfShort(t)
	setup := setupManager.Get(t)
	setup.SetupTest(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	own, err := setup.TopoServer.GetMultipooler(ctx, &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      cellName,
		Name:      serviceID,
	})
	require.NoError(t, err)
	other := topoclient.NewMultipooler("other-instance-pooler", cellName, "unreachable.invalid")
	other.ShardRef = own.ShardRef
	other.PortMap["grpc"] = 1
	require.NoError(t, setup.TopoServer.CreateMultipooler(ctx, other))
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_ = setup.TopoServer.UnregisterMultipooler(cleanupCtx, other.Id)
	})

	// The status page lists the poolers the gateway knows. A filtered record
	// leaves no trace to wait on, so wait for the gateway to list its own
	// pooler, then check that the other one never appears while the topology
	// watch delivers it (within milliseconds).
	statusURL := fmt.Sprintf("http://localhost:%d/multigateway", setup.Minigres.HttpPort)
	statusPage := func() string {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, statusURL, nil)
		if err != nil {
			return ""
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return ""
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK {
			return ""
		}
		return string(body)
	}
	require.Eventually(t, func() bool {
		return strings.Contains(statusPage(), "<th>"+serviceID+"</th>")
	}, 10*time.Second, 100*time.Millisecond, "the gateway lists its own pooler")
	testpoll.Never(t, func() bool {
		return strings.Contains(statusPage(), "other-instance-pooler")
	}, 3*time.Second, 100*time.Millisecond, "the gateway must not learn of other processes' poolers")

	// Queries still go to the own pooler.
	db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	defer db.Close()
	var one int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT 1").Scan(&one))
	assert.Equal(t, 1, one)
}

// TestMinigres_ServesWithoutEtcd checks that Minigres keeps serving when etcd
// goes down, and that it starts and serves while etcd is down: the gateway
// learns of its pooler in memory and registers in the background, and the
// static leader starts from its copy of the database record.
func TestMinigres_ServesWithoutEtcd(t *testing.T) {
	skipIfShort(t)
	setup, cleanup := NewIsolated(t)
	defer cleanup()

	setup.StopEtcd(t)
	setup.WaitForQueryServing(t)

	setup.Minigres.TerminateGracefully(t.Logf, 10*time.Second)
	require.NoError(t, setup.Minigres.Start(t.Context(), t), "minigres starts without etcd")
	setup.WaitForQueryServing(t)
}

// TestMinigres_HeartbeatWrittenOncePerStart checks that the static leader
// writes its heartbeat row when it starts and not again while it runs, and
// writes it again after a restart. The availability probe reads this row and
// counts an empty result as a failure.
func TestMinigres_HeartbeatWrittenOncePerStart(t *testing.T) {
	skipIfShort(t)
	setup, cleanup := NewIsolated(t)
	defer cleanup()
	setup.WaitForQueryServing(t)

	db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	defer db.Close()
	heartbeatTs := func() int64 {
		var ts int64
		if err := db.QueryRowContext(t.Context(), "SELECT ts FROM multigres.heartbeat").Scan(&ts); err != nil {
			return 0
		}
		return ts
	}

	var first int64
	require.Eventually(t, func() bool { first = heartbeatTs(); return first != 0 }, 10*time.Second, 100*time.Millisecond,
		"the heartbeat row is written at startup")
	time.Sleep(3 * time.Second) // three default heartbeat intervals
	assert.Equal(t, first, heartbeatTs(), "the heartbeat is not written again while the pooler runs")

	setup.Minigres.TerminateGracefully(t.Logf, 10*time.Second)
	require.NoError(t, setup.Minigres.Start(t.Context(), t))
	setup.WaitForQueryServing(t)
	require.Eventually(t, func() bool { return heartbeatTs() > first }, 10*time.Second, 100*time.Millisecond,
		"the heartbeat is written again after a restart")
}

// TestMinigres_ConfigFile starts Minigres with a config file and checks that a
// gateway setting in it, written behind the gateway's name, reaches the
// gateway.
func TestMinigres_ConfigFile(t *testing.T) {
	skipIfShort(t)
	file := filepath.Join(t.TempDir(), "minigres.yaml")
	require.NoError(t, os.WriteFile(file, []byte("multigateway.statement-timeout: 7s\n"), 0o600))
	setup, cleanup := NewIsolated(t, WithExtraArgs("--config-file="+file))
	defer cleanup()

	db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var timeout string
	require.NoError(t, db.QueryRowContext(ctx, "SHOW statement_timeout").Scan(&timeout))
	assert.Equal(t, "7s", timeout, "the gateway's statement timeout comes from the config file")
}

// TestMinigres_BackupAndRestore backs up a static leader through multiadmin
// without "force primary", lists and verifies the backup, then restores it
// into an empty data directory.
func TestMinigres_BackupAndRestore(t *testing.T) {
	skipIfShort(t)
	setup, cleanup := NewIsolated(t, WithPgInitdbArgs("--wal-segsize=32"))
	defer cleanup()

	db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	defer db.Close()
	_, err = db.ExecContext(t.Context(), "CREATE TABLE backup_check (v text); INSERT INTO backup_check VALUES ('kept')")
	require.NoError(t, err)

	// The monitor must configure a replacement even before this test issues a
	// backup, while the original postmaster stays in service.
	var startTime time.Time
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT pg_postmaster_start_time()").Scan(&startTime))
	node := setup.Pgctld
	path := local.NewPgBackRestdPaths(node.PoolerDir).ControlSocket
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}
	defer transport.CloseIdleConnections()
	client := brconnect.NewPgBackRestdClient(&http.Client{Transport: transport, Timeout: time.Second}, "http://pgbackrestd")
	initial, err := client.Status(t.Context(), connect.NewRequest(&brpb.StatusRequest{}))
	require.NoError(t, err)
	require.True(t, initial.Msg.GetConfigured())
	require.EqualValues(t, 32<<20, initial.Msg.GetWalSegmentSizeBytes())
	require.NoError(t, node.RestartPgBackRestd(t.Context()))
	require.Eventually(t, func() bool {
		resp, err := client.Status(t.Context(), connect.NewRequest(&brpb.StatusRequest{}))
		return err == nil && resp.Msg.GetConfigured() &&
			resp.Msg.GetNextRestoreId() != initial.Msg.GetNextRestoreId()
	}, 10*time.Second, 100*time.Millisecond, "replacement sidecar must be configured before a new backup")
	var after time.Time
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT pg_postmaster_start_time()").Scan(&after))
	require.True(t, startTime.Equal(after), "replacement must retain the same postmaster")

	admin := adminserver.NewMultiadminServer(setup.TopoServer, slog.Default(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer admin.Stop()
	shard := &multiadminpb.BackupRequest{Database: database, TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard, Type: "full"}

	resp, err := admin.Backup(t.Context(), shard)
	require.NoError(t, err, "a static leader is backed up without force primary")
	var backupID string
	require.Eventually(t, func() bool {
		status, err := admin.GetBackupJobStatus(t.Context(), &multiadminpb.GetBackupJobStatusRequest{JobId: resp.JobId})
		require.NoError(t, err)
		require.NotEqual(t, multiadminpb.JobStatus_JOB_STATUS_FAILED, status.Status, status.ErrorMessage)
		backupID = status.BackupId
		return status.Status == multiadminpb.JobStatus_JOB_STATUS_COMPLETED
	}, 5*time.Minute, time.Second)

	backups, err := admin.GetBackups(t.Context(), &multiadminpb.GetBackupsRequest{Database: database, TableGroup: shard.TableGroup, Shard: shard.Shard, Limit: 10})
	require.NoError(t, err)
	var ids []string
	for _, b := range backups.Backups {
		ids = append(ids, b.BackupId)
	}
	assert.Contains(t, ids, backupID)
	_, err = admin.VerifyBackups(t.Context(), &multiadminpb.VerifyBackupsRequest{Database: database, TableGroup: shard.TableGroup, Shard: shard.Shard})
	require.NoError(t, err)

	// Lose the data directory: the static leader restores the latest backup
	// and promotes itself.
	setup.Minigres.TerminateGracefully(t.Logf, 10*time.Second)
	setup.Pgctld.StopPostgres(t)
	require.NoError(t, os.RemoveAll(filepath.Join(setup.Pgctld.PoolerDir, "pg_data")))
	require.NoError(t, setup.Minigres.Start(t.Context(), t))
	setup.WaitForQueryServing(t)

	var v string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT v FROM backup_check").Scan(&v))
	assert.Equal(t, "kept", v)
	var walBytes int64
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT pg_size_bytes(current_setting('wal_segment_size'))").Scan(&walBytes))
	require.EqualValues(t, 32<<20, walBytes, "fresh restore must retain the non-default WAL segment size")

	// Keep the restored volume but replace the sidecar with a conflicting
	// launcher value. pgctld must observe the retained size and veto startup.
	setup.Minigres.TerminateGracefully(t.Logf, 10*time.Second)
	node.StopPostgres(t)
	node.PgInitdbArgs = "--wal-segsize=16"
	require.NoError(t, node.RestartPgBackRestd(t.Context()))
	require.NoError(t, setup.Minigres.Start(t.Context(), t))
	require.Eventually(t, func() bool {
		log, err := os.ReadFile(setup.Minigres.LogFile)
		return err == nil && strings.Contains(string(log), "WAL segment size mismatch: pg_control reports 33554432 bytes, pgbackrestd expects 16777216")
	}, 15*time.Second, 100*time.Millisecond)
	mismatch, err := client.Status(t.Context(), connect.NewRequest(&brpb.StatusRequest{}))
	require.NoError(t, err)
	require.False(t, mismatch.Msg.GetConfigured())
	require.NoFileExists(t, filepath.Join(node.PoolerDir, "pg_data", "postmaster.pid"))
	require.FileExists(t, filepath.Join(node.PoolerDir, "pg_data", "PG_VERSION"))
}

// TestMinigres_ShutdownWaitsForRunningQuery sends SIGTERM while a query runs
// on the gateway's direct path to the pooler, and checks that shutdown lets it
// finish before the pooler closes its pools and executor.
func TestMinigres_ShutdownWaitsForRunningQuery(t *testing.T) {
	skipIfShort(t)
	setup, cleanup := NewIsolated(t)
	defer cleanup()

	db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.PingContext(t.Context()))

	const sleepQuery = "SELECT 1 FROM pg_sleep(3)"
	queryErr := make(chan error, 1)
	go func() {
		var one int
		queryErr <- db.QueryRowContext(t.Context(), sleepQuery).Scan(&one)
	}()
	require.Eventually(t, func() bool {
		var running int
		err := db.QueryRowContext(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE query = $1", sleepQuery).Scan(&running)
		return err == nil && running == 1
	}, 10*time.Second, 50*time.Millisecond, "the query must be running before SIGTERM")

	exitErr, stopped := setup.Minigres.Process.Terminate(utils.WithTimeout(t, 30*time.Second))
	require.True(t, stopped, "minigres must exit after SIGTERM")
	assert.NoError(t, exitErr, "minigres must exit cleanly")
	assert.NoError(t, <-queryErr, "the running query must finish, not fail on closed pools")
}

// TestMinigres_ShutdownUnderLoad sends SIGTERM while clients run queries
// through minigres, and checks that shutdown is as clean for them as a
// standalone multigateway's: until minigres exits, their queries succeed or
// their connections end. The gateway drains before the pooler stops; in
// parallel, the pooler would refuse the open connections' queries.
func TestMinigres_ShutdownUnderLoad(t *testing.T) {
	skipIfShort(t)
	setup, cleanup := NewIsolated(t)
	defer cleanup()

	dsn := clustersetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5")
	refused := clustersetup.QueriesRefusedDuringShutdown(t, dsn, 4, func() {
		exitErr, stopped := setup.Minigres.Process.Terminate(utils.WithTimeout(t, 60*time.Second))
		require.True(t, stopped, "minigres must exit after SIGTERM")
		assert.NoError(t, exitErr, "minigres must exit cleanly")
	})
	if len(refused) > 0 {
		t.Errorf("%d queries were refused on an open connection during shutdown; first: %v", len(refused), refused[0])
	}
}

// TestMinigres_ReadyOnlyOnceServing restarts Minigres with PostgreSQL stopped,
// so the pooler has to start it, and checks that /ready reports ready only once
// a client query succeeds: Minigres must not be put behind a load balancer
// while every query still fails. Once ready, it stays ready while PostgreSQL is
// down.
func TestMinigres_ReadyOnlyOnceServing(t *testing.T) {
	skipIfShort(t)
	setup, cleanup := NewIsolated(t)
	defer cleanup()

	setup.Minigres.TerminateGracefully(t.Logf, 30*time.Second)
	setup.Pgctld.StopPostgres(t)
	require.NoError(t, setup.Minigres.Start(t.Context(), t))

	ready := func() bool {
		resp, err := http.Get(fmt.Sprintf("http://localhost:%d/ready", setup.Minigres.HttpPort))
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode == http.StatusOK
	}
	require.Eventually(t, ready, 60*time.Second, 50*time.Millisecond, "minigres must become ready")

	db, err := sql.Open("postgres", clustersetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	defer db.Close()
	var one int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT 1").Scan(&one), "a query must succeed once /ready reports ready")

	// Once it has served, it stays ready while PostgreSQL is down, as a
	// Multigres pooler does.
	setup.Pgctld.StopPostgres(t)
	testpoll.Never(t, func() bool { return !ready() }, 3*time.Second, 100*time.Millisecond, "minigres must stay ready while PostgreSQL is down")
}
