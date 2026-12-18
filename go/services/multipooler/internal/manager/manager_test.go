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

package manager

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	"github.com/multigres/multigres/go/services/multipooler/internal/connpoolmanager"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/heartbeat"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/viperutil"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	rpc "github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
)

func TestManagerState_InitialState(t *testing.T) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	serviceID := &clustermetadatapb.ID{
		Cell: "zone1",
		Name: "test-service",
	}

	multipooler := topoclient.NewMultipooler(serviceID.Name, serviceID.Cell, "localhost")
	multipooler.ShardRef = &clustermetadatapb.ShardRef{TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard, Database: "testdb"}
	multipooler.PoolerDir = "/tmp/test"

	config := &Config{
		TopoClient: ts,
	}

	manager, err := NewMultipoolerManager(logger, multipooler, config)
	require.NoError(t, err)
	defer manager.ShutdownForTest(t.Context())

	// Initial state should be Starting
	assert.Equal(t, ManagerStateStarting, manager.GetState())

	state, err := manager.GetStateAndError()
	assert.Equal(t, ManagerStateStarting, state)
	assert.Nil(t, err)
}

func TestManagerState_SyncsConnPoolMetricsState(t *testing.T) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	serviceID := &clustermetadatapb.ID{
		Cell: "zone1",
		Name: "test-service",
	}

	multipooler := topoclient.NewMultipooler(serviceID.Name, serviceID.Cell, "localhost")
	multipooler.ShardRef = &clustermetadatapb.ShardRef{TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard, Database: "testdb"}
	multipooler.PoolerDir = t.TempDir()

	config := &Config{
		TopoClient:     ts,
		ConnPoolConfig: connpoolmanager.NewConfig(viperutil.NewRegistry()),
	}

	manager, err := NewMultipoolerManager(logger, multipooler, config)
	require.NoError(t, err)
	defer manager.ShutdownForTest(t.Context())

	require.NotNil(t, manager.connPoolMgr)
}

func TestManagerState_ConnPoolMetricsSyncFailure(t *testing.T) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	serviceID := &clustermetadatapb.ID{
		Cell: "zone1",
		Name: "test-service",
	}

	multipooler := topoclient.NewMultipooler(serviceID.Name, serviceID.Cell, "localhost")
	multipooler.ShardRef = &clustermetadatapb.ShardRef{TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard, Database: "testdb"}
	multipooler.PoolerDir = t.TempDir()

	origRegisterAndSync := registerAndSyncStateAware
	t.Cleanup(func() {
		registerAndSyncStateAware = origRegisterAndSync
	})
	registerAndSyncStateAware = func(context.Context, *StateManager, StateAware) error {
		return assert.AnError
	}

	config := &Config{
		TopoClient:     ts,
		ConnPoolConfig: connpoolmanager.NewConfig(viperutil.NewRegistry()),
	}

	manager, err := NewMultipoolerManager(logger, multipooler, config)
	require.Nil(t, manager)
	require.Error(t, err)
	require.ErrorContains(t, err, "failed to sync connection pool metrics state")
}

func TestManagerState_LoadFailureTimeout(t *testing.T) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	ts, factory := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	// Inject error for all Get operations on multipooler
	serviceID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-service",
	}
	poolerPath := "/poolers/" + string(topoclient.ComponentIDString(serviceID)) + "/Pooler"
	factory.AddOperationError(memorytopo.Get, poolerPath, assert.AnError)

	multipooler := topoclient.NewMultipooler(serviceID.Name, serviceID.Cell, "localhost")
	multipooler.ShardRef = &clustermetadatapb.ShardRef{TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard, Database: "testdb"}
	multipooler.PoolerDir = "/tmp/test"

	config := &Config{
		TopoClient: ts,
	}

	// Create manager with a short timeout for testing
	manager, err := NewMultipoolerManagerWithTimeout(logger, multipooler, config, 1*time.Second)
	require.NoError(t, err)
	defer manager.ShutdownForTest(t.Context())

	// Start the async loader
	go manager.loadShardConfigFromGlobalTopo()

	// Wait for the state to become Error
	require.Eventually(t, func() bool {
		return manager.GetState() == ManagerStateError
	}, 3*time.Second, 100*time.Millisecond, "Manager should reach Error state")

	// Verify the error state
	state, err := manager.GetStateAndError()
	assert.Equal(t, ManagerStateError, state)
	assert.NotNil(t, err)
	assert.Contains(t, err.Error(), "timeout")
}

func TestManagerState_CancellationDuringLoad(t *testing.T) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	ts, factory := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	// Inject error to keep it retrying
	serviceID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-service",
	}
	poolerPath := "/poolers/" + string(topoclient.ComponentIDString(serviceID)) + "/Pooler"
	factory.AddOperationError(memorytopo.Get, poolerPath, assert.AnError)

	multipooler := topoclient.NewMultipooler(serviceID.Name, serviceID.Cell, "localhost")
	multipooler.ShardRef = &clustermetadatapb.ShardRef{TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard, Database: "testdb"}
	multipooler.PoolerDir = "/tmp/test"

	config := &Config{
		TopoClient: ts,
	}

	manager, err := NewMultipoolerManager(logger, multipooler, config)
	// If we don't open, Close is a noop.
	manager.isOpen = true
	require.NoError(t, err)

	// Start the async loader
	go manager.loadShardConfigFromGlobalTopo()

	// Give it a moment to start retrying
	time.Sleep(200 * time.Millisecond)

	// Cancel the manager
	manager.ShutdownForTest(t.Context())

	// Wait for the state to become Error due to context cancellation
	require.Eventually(t, func() bool {
		return manager.GetState() == ManagerStateError
	}, 3*time.Second, 100*time.Millisecond, "Manager should reach Error state after cancellation")

	// Verify the error contains "cancelled"
	_, err = manager.GetStateAndError()
	assert.Contains(t, err.Error(), "cancelled")
}

func TestManagerState_RetryUntilSuccess(t *testing.T) {
	t.Skip("TODO(sougou): Need to change to test new retry behavior after implementation")
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	ts, factory := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	// Create temp directory for pooler-dir
	poolerDir := t.TempDir()

	// Create the database in topology with backup location
	database := "testdb"
	addDatabaseToTopo(t, ts, database)

	// Create the multipooler in topology
	serviceID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-service",
	}
	multipooler := &clustermetadatapb.Multipooler{
		Id:            serviceID,
		Hostname:      "localhost",
		PortMap:       map[string]int32{"grpc": 8080},
		Type:          clustermetadatapb.PoolerType_PRIMARY,
		ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING,
		// A PRIMARY record must name itself as leader (the record invariant).
		RoutingState: &clustermetadatapb.RoutingState{Role: clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY},
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   database,
			TableGroup: constants.DefaultTableGroup,
			Shard:      constants.DefaultShard,
		},
	}
	require.NoError(t, ts.CreateMultipooler(ctx, multipooler))

	// Inject 2 one-time errors to simulate transient failures
	poolerPath := "/poolers/" + string(topoclient.ComponentIDString(serviceID)) + "/Pooler"
	factory.AddOneTimeOperationError(memorytopo.Get, poolerPath, assert.AnError)
	factory.AddOneTimeOperationError(memorytopo.Get, poolerPath, assert.AnError)

	multipoolerObj := topoclient.NewMultipooler(serviceID.Name, serviceID.Cell, "localhost")
	multipoolerObj.ShardRef = &clustermetadatapb.ShardRef{TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard}
	multipoolerObj.PoolerDir = poolerDir

	config := &Config{
		TopoClient: ts,
	}

	manager, err := NewMultipoolerManager(logger, multipoolerObj, config)
	require.NoError(t, err)
	defer manager.ShutdownForTest(t.Context())

	// Start async topo loader (consensus is loaded synchronously in the constructor)
	go manager.loadShardConfigFromGlobalTopo()

	// Wait for the state to become Ready after retries
	require.Eventually(t, func() bool {
		return manager.GetState() == ManagerStateReady
	}, 5*time.Second, 100*time.Millisecond, "Manager should reach Ready state after retries")

	// Verify the loaded multipooler
	state, err := manager.GetStateAndError()
	assert.Equal(t, ManagerStateReady, state)
	assert.Nil(t, err)
}

func TestManagerState_NilServiceID(t *testing.T) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	// Create Multipooler with nil Id to test validation
	multipooler := &clustermetadatapb.Multipooler{
		Id: nil, // Nil ID for testing
		ShardRef: &clustermetadatapb.ShardRef{
			TableGroup: constants.DefaultTableGroup,
			Shard:      constants.DefaultShard,
		},
		PoolerDir: "/tmp/test",
	}

	config := &Config{
		TopoClient: ts,
	}

	manager, err := NewMultipoolerManager(logger, multipooler, config)

	// Now that Multipooler.Id is validated in constructor, we expect an error immediately
	require.Error(t, err)
	require.Nil(t, manager)
	assert.Contains(t, err.Error(), "Multipooler.Id is required")
}

func TestGetBackupLocation(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()

	// Create test topology store
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	// Create test database with backup_location
	database := "testdb"
	addDatabaseToTopo(t, ts, database)

	// Create manager config
	serviceID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-service",
	}
	multipooler := &clustermetadatapb.Multipooler{
		Id: serviceID,
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   database,
			TableGroup: constants.DefaultTableGroup,
			Shard:      constants.DefaultShard,
		},
		PoolerDir: filepath.Join(tmpDir, "pooler"),
	}
	config := &Config{
		TopoClient: ts,
		PgctldAddr: "",
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	manager, err := NewMultipoolerManager(logger, multipooler, config)
	require.NoError(t, err)

	// Set backup config
	backupConfig, err := backup.NewConfig(
		utils.FilesystemBackupLocation("/var/backups/pgbackrest"),
	)
	require.NoError(t, err)
	manager.backup.SetBackupConfig(backupConfig)

	// Test backup config
	assert.Equal(t, "filesystem", backupConfig.Type())
	expectedShardBackupLocation := filepath.Join("/var/backups/pgbackrest", database, constants.DefaultTableGroup, constants.DefaultShard)
	shardPath, err := backupConfig.FullPath(database, constants.DefaultTableGroup, constants.DefaultShard)
	require.NoError(t, err)
	assert.Equal(t, expectedShardBackupLocation, shardPath)
}

func TestGetBackupLocation_S3(t *testing.T) {
	ctx := t.Context()
	tmpDir := t.TempDir()

	// Create test topology store
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	// Create test database with S3 backup location
	database := "testdb"
	addDatabaseToTopo(t, ts, database)

	// Create manager config
	serviceID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-service",
	}
	multipooler := &clustermetadatapb.Multipooler{
		Id: serviceID,
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   database,
			TableGroup: constants.DefaultTableGroup,
			Shard:      constants.DefaultShard,
		},
		PoolerDir: filepath.Join(tmpDir, "pooler"),
	}
	config := &Config{
		TopoClient: ts,
		PgctldAddr: "",
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	manager, err := NewMultipoolerManager(logger, multipooler, config)
	require.NoError(t, err)

	// Set S3 backup config
	backupConfig, err := backup.NewConfig(
		utils.S3BackupLocation("my-backup-bucket", "us-west-2",
			utils.WithS3KeyPrefix("prod/backups/")),
	)
	require.NoError(t, err)
	manager.backup.SetBackupConfig(backupConfig)

	// Test S3 backup config
	assert.Equal(t, "s3", backupConfig.Type())

	// Verify full path includes S3 bucket, prefix, and path components
	expectedPath := "s3://my-backup-bucket/prod/backups/testdb/default/0-inf"
	shardPath, err := backupConfig.FullPath(database, constants.DefaultTableGroup, constants.DefaultShard)
	require.NoError(t, err)
	assert.Equal(t, expectedPath, shardPath)

	// Verify PgBackRestConfig returns correct S3 settings
	pgbrConfig, err := backupConfig.PgBackRestConfig(1, 1, "multigres")
	require.NoError(t, err)
	assert.Equal(t, "s3", pgbrConfig["repo1-type"])
	assert.Equal(t, "my-backup-bucket", pgbrConfig["repo1-s3-bucket"])
	assert.Equal(t, "us-west-2", pgbrConfig["repo1-s3-region"])
	assert.Equal(t, "auto", pgbrConfig["repo1-s3-key-type"])
	assert.Equal(t, "/prod/backups/multigres", pgbrConfig["repo1-path"])
}

type backupConfigSidecar struct {
	rpc.PgBackRestdClient
	status     *pb.StatusResponse
	configured bool
}

func (c *backupConfigSidecar) Status(context.Context, *connect.Request[pb.StatusRequest]) (*connect.Response[pb.StatusResponse], error) {
	return connect.NewResponse(c.status), nil
}

func (c *backupConfigSidecar) Configure(_ context.Context, req *connect.Request[pb.ConfigureRequest]) (*connect.Response[pb.ConfigureResponse], error) {
	c.configured = req.Msg.GetLocationFingerprint() == c.status.GetLocationFingerprint() && req.Msg.GetWalSegmentSizeBytes() == c.status.GetWalSegmentSizeBytes()
	return connect.NewResponse(&pb.ConfigureResponse{Accepted: c.configured}), nil
}

// Topology selects generation 1. Its encryption policy must be applied before
// Configure and before a managed postmaster may start.
func TestManagerState_BackupCipherValidation(t *testing.T) {
	for _, tt := range []struct {
		name              string
		generation        int64
		required, present bool
		wantErr           string
	}{
		{name: "reject unknown generation", generation: 2, wantErr: "authoritative_generation 2 is not supported"},
		{name: "accept explicit generation one", generation: 1},
		{name: "required missing key", required: true, wantErr: "no usable cipher key"},
		{name: "required declared unencrypted", required: true, wantErr: "no usable cipher key"},
		{name: "required key present", required: true, present: true},
		{name: "optional key present", present: true},
		{name: "optional key absent"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
			defer ts.Close()
			location := utils.FilesystemBackupLocation(t.TempDir())
			location.RequireInitialRepoEncryption = tt.required
			location.AuthoritativeGeneration = tt.generation
			require.NoError(t, ts.CreateDatabase(ctx, "testdb", &clustermetadatapb.Database{Name: "testdb", BackupLocation: location}))
			pooler := topoclient.NewMultipooler("test-service", "zone1", "localhost")
			pooler.ShardRef = &clustermetadatapb.ShardRef{Database: "testdb", TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard}
			pooler.PoolerDir = t.TempDir()
			pm, err := NewMultipoolerManager(slog.Default(), pooler, &Config{TopoClient: ts})
			require.NoError(t, err)
			defer pm.ShutdownForTest(ctx)
			pm.loadShardConfigFromGlobalTopo()
			state, err := pm.GetStateAndError()
			if tt.generation == 2 {
				require.Equal(t, ManagerStateError, state)
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.Equal(t, ManagerStateReady, state)
			cfg, err := backup.NewConfig(location)
			require.NoError(t, err)
			sidecar := &backupConfigSidecar{status: &pb.StatusResponse{
				LocationFingerprint: cfg.LocationFingerprint().Hash(), WalSegmentSizeBytes: 16 << 20, CipherKeyPresent: tt.present,
			}}
			pm.sidecar = &sidecarClient{PgBackRestdClient: sidecar}
			pm.pgctldClient = &diskStatusPgctldClient{}
			err = pm.prepareSidecarStart(ctx)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.False(t, sidecar.configured)
			} else {
				require.NoError(t, err)
				require.True(t, sidecar.configured)
			}
			require.NoFileExists(t, filepath.Join(pooler.PoolerDir, "pgbackrest", "pgbackrest.conf"))
		})
	}
}

// TestWaitUntilReady_Success verifies that WaitUntilReady returns immediately
// when the manager is already in Ready state
func TestWaitUntilReady_Success(t *testing.T) {
	logger := slog.Default()

	serviceID := &clustermetadatapb.ID{
		Cell: "zone1",
		Name: "test-service",
	}
	multipooler := topoclient.NewMultipooler(serviceID.Name, serviceID.Cell, "localhost")
	multipooler.ShardRef = &clustermetadatapb.ShardRef{TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard, Database: "testdb"}
	multipooler.PoolerDir = "/tmp/test"

	config := &Config{
		ConsensusEnabled: false,
	}

	pm, err := NewMultipoolerManagerWithTimeout(logger, multipooler, config, 100*time.Millisecond)
	require.NoError(t, err)

	// Simulate immediate ready state
	pm.mu.Lock()
	pm.state = ManagerStateReady
	pm.topoLoaded = true
	close(pm.readyChan) // Signal that state has changed
	pm.mu.Unlock()

	ctx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
	defer cancel()

	err = pm.WaitUntilReady(ctx)
	require.NoError(t, err)
}

// TestWaitUntilReady_Error verifies that WaitUntilReady returns an error
// when the manager is in Error state
func TestWaitUntilReady_Error(t *testing.T) {
	logger := slog.Default()

	serviceID := &clustermetadatapb.ID{
		Cell: "zone1",
		Name: "test-service",
	}
	multipooler := topoclient.NewMultipooler(serviceID.Name, serviceID.Cell, "localhost")
	multipooler.ShardRef = &clustermetadatapb.ShardRef{TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard, Database: "testdb"}
	multipooler.PoolerDir = "/tmp/test"

	config := &Config{
		ConsensusEnabled: false,
	}

	pm, err := NewMultipoolerManagerWithTimeout(logger, multipooler, config, 100*time.Millisecond)
	require.NoError(t, err)

	// Simulate error state
	pm.mu.Lock()
	pm.state = ManagerStateError
	pm.stateError = assert.AnError
	close(pm.readyChan) // Signal that state has changed
	pm.mu.Unlock()

	ctx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
	defer cancel()

	err = pm.WaitUntilReady(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "manager is in error state")
}

// TestWaitUntilReady_Timeout verifies that WaitUntilReady returns a context error
// when the manager stays in Starting state and the context times out
func TestWaitUntilReady_Timeout(t *testing.T) {
	logger := slog.Default()

	serviceID := &clustermetadatapb.ID{
		Cell: "zone1",
		Name: "test-service",
	}
	multipooler := topoclient.NewMultipooler(serviceID.Name, serviceID.Cell, "localhost")
	multipooler.ShardRef = &clustermetadatapb.ShardRef{TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard, Database: "testdb"}
	multipooler.PoolerDir = "/tmp/test"

	config := &Config{
		ConsensusEnabled: false,
	}

	pm, err := NewMultipoolerManagerWithTimeout(logger, multipooler, config, 100*time.Millisecond)
	require.NoError(t, err)

	// Leave in Starting state - will timeout
	// Don't close readyChan to test context timeout

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	err = pm.WaitUntilReady(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "context")
}

// TestWaitUntilReady_ConcurrentCalls verifies that multiple goroutines can
// safely call WaitUntilReady concurrently without data races
func TestWaitUntilReady_ConcurrentCalls(t *testing.T) {
	logger := slog.Default()

	serviceID := &clustermetadatapb.ID{
		Cell: "zone1",
		Name: "test-service",
	}
	multipooler := topoclient.NewMultipooler(serviceID.Name, serviceID.Cell, "localhost")
	multipooler.ShardRef = &clustermetadatapb.ShardRef{TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard, Database: "testdb"}
	multipooler.PoolerDir = "/tmp/test"

	config := &Config{
		ConsensusEnabled: false,
	}

	pm, err := NewMultipoolerManagerWithTimeout(logger, multipooler, config, 100*time.Millisecond)
	require.NoError(t, err)

	// Start multiple goroutines calling WaitUntilReady
	const numGoroutines = 10
	errChan := make(chan error, numGoroutines)

	ctx := t.Context()

	for range numGoroutines {
		go func() {
			err := pm.WaitUntilReady(ctx)
			errChan <- err
		}()
	}

	// Simulate state transition to Ready after a delay
	time.Sleep(50 * time.Millisecond)
	pm.mu.Lock()
	pm.state = ManagerStateReady
	pm.topoLoaded = true
	close(pm.readyChan) // Signal that state has changed
	pm.mu.Unlock()

	// Collect results
	for range numGoroutines {
		err := <-errChan
		require.NoError(t, err)
	}
}

func TestNewMultipoolerManager_TableGroupAndShardValidation(t *testing.T) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	defer ts.Close()

	serviceID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-service",
	}

	tests := []struct {
		name        string
		tableGroup  string
		shard       string
		wantErr     bool
		errContains string
	}{
		{
			name:       "valid default tablegroup and shard",
			tableGroup: constants.DefaultTableGroup,
			shard:      constants.DefaultShard,
			wantErr:    false,
		},
		{
			name:        "empty tablegroup fails",
			tableGroup:  "",
			shard:       constants.DefaultShard,
			wantErr:     true,
			errContains: "TableGroup is required",
		},
		{
			name:        "empty shard fails",
			tableGroup:  constants.DefaultTableGroup,
			shard:       "",
			wantErr:     true,
			errContains: "Shard is required",
		},
		{
			name:       "non-default tablegroup with partial shard",
			tableGroup: "commerce",
			shard:      "0-80",
			wantErr:    false,
		},
		{
			name:        "non-default tablegroup with invalid shard fails",
			tableGroup:  "commerce",
			shard:       "garbage",
			wantErr:     true,
			errContains: "invalid shard name",
		},
		{
			name:        "default tablegroup with non-default shard fails",
			tableGroup:  constants.DefaultTableGroup,
			shard:       "80-inf",
			wantErr:     true,
			errContains: "tablegroup default only supports shard " + constants.DefaultShard,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			multipooler := &clustermetadatapb.Multipooler{
				Id:        serviceID,
				Hostname:  "localhost",
				PortMap:   map[string]int32{"grpc": 8080},
				PoolerDir: "/tmp/test",
				ShardRef: &clustermetadatapb.ShardRef{
					Database:   "testdb",
					TableGroup: tt.tableGroup,
					Shard:      tt.shard,
				},
			}

			config := &Config{
				TopoClient: ts,
			}

			manager, err := NewMultipoolerManager(logger, multipooler, config)
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errContains)
				assert.Nil(t, manager)
			} else {
				require.NoError(t, err)
				assert.NotNil(t, manager)
				manager.ShutdownForTest(t.Context())
			}
		})
	}
}

// TestNewMultipoolerManagerRefusesAnUnknownLeadershipMode: a mode this build
// does not know is neither managed nor unmanaged, so the manager refuses it
// before constructing anything.
func TestNewMultipoolerManagerRefusesAnUnknownLeadershipMode(t *testing.T) {
	ts, _ := memorytopo.NewServerAndFactory(t.Context(), "zone1")
	t.Cleanup(func() { ts.Close() })
	multipooler := &clustermetadatapb.Multipooler{
		Id:             &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "p"},
		LeadershipMode: clustermetadatapb.LeadershipMode(99),
		ShardRef:       &clustermetadatapb.ShardRef{Database: "testdb", TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard},
	}

	manager, err := NewMultipoolerManager(slog.New(slog.DiscardHandler), multipooler, &Config{TopoClient: ts})

	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	assert.Nil(t, manager)
}

// TestPause_PreservesPublisher verifies that Pause/resume does not stop the
// poolerRecord's publisher — the topology entry continues to reflect state
// changes throughout. (Pause is conceptually "stop serving queries", not
// "stop participating in cluster topology".)
func TestPause_PreservesPublisher(t *testing.T) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	t.Cleanup(func() { ts.Close() })

	serviceID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-pause-publisher",
	}
	multipooler := &clustermetadatapb.Multipooler{
		Id:            serviceID,
		Hostname:      "localhost",
		PortMap:       map[string]int32{"grpc": 8080},
		Type:          clustermetadatapb.PoolerType_REPLICA,
		ServingStatus: clustermetadatapb.PoolerServingStatus_DISABLED,
		PoolerDir:     t.TempDir(),
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   "testdb",
			TableGroup: constants.DefaultTableGroup,
			Shard:      constants.DefaultShard,
		},
	}
	require.NoError(t, ts.CreateMultipooler(ctx, multipooler))

	pm, err := NewMultipoolerManager(logger, multipooler, &Config{TopoClient: ts})
	require.NoError(t, err)
	t.Cleanup(func() { pm.ShutdownForTest(context.Background()) })

	// Inject a no-op query service so Open's heartbeat start doesn't panic
	// on a nil pool. This test isn't exercising heartbeat behavior; it just
	// needs Open to succeed so we have something to Pause.
	pm.qsc = &mockPoolerController{queryService: mock.NewQueryService()}

	// Start the publisher (in production this happens via init.go's OnRun
	// firing StartTopoRegistration). Then open the manager so Pause has
	// something to pause.
	pm.StartTopoRegistration(func(string) {})

	lockCtx, err := pm.actionLock.Acquire(ctx, "test-pause")
	defer pm.actionLock.Release(lockCtx)
	require.NoError(t, err)
	pm.Open(lockCtx)

	// Pause the manager. With the old "publisher tied to Open" design this
	// would have cancelled the publisher; with the new "publisher tied to
	// Register" design it should keep running.
	resume := pm.Pause(lockCtx)
	defer resume(lockCtx)

	// Mutate to PRIMARY while paused. The publisher should still pick this
	// up and reflect it in topology.
	require.NoError(t, pm.record.Mutate(lockCtx, func(s *MutablePoolerRecordState) {
		// A PRIMARY must carry a self-leadership observation naming itself.
		s.RoutingState = &clustermetadatapb.RoutingState{Role: clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY}
	}))

	require.Eventually(t, func() bool {
		mp, err := ts.GetMultipooler(ctx, serviceID)
		return err == nil && mp.Type == clustermetadatapb.PoolerType_PRIMARY
	}, 2*time.Second, 25*time.Millisecond, "publisher should reflect Mutate to PRIMARY in topology while paused")

	resume(lockCtx)
}

// TestOpen_HonorsMigrationHoldOnRestart is the regression test for the MEDIUM
// finding this guards against: openLocked used to publish its target serving
// status (SERVING, for the common Open() path) directly, without consulting
// the migration serving gate at all. A pooler restarting while an IMPORT
// migration is in progress on this shard would therefore briefly publish
// SERVING — bypassing the gate entirely — until the next ~5s postgres-monitor
// tick observed the drift and corrected it via fixDrift. refreshMigrationHold
// must run synchronously inside openLocked, and the published status must be
// reconciled against it, the same way every other serving-status transition
// during a migration already is (ReconcileMigrationHold,
// releaseForMigrationExport).
func TestOpen_HonorsMigrationHoldOnRestart(t *testing.T) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	t.Cleanup(func() { ts.Close() })

	serviceID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-open-migration-hold",
	}
	multipooler := &clustermetadatapb.Multipooler{
		Id:        serviceID,
		Hostname:  "localhost",
		PortMap:   map[string]int32{"grpc": 8080},
		Type:      clustermetadatapb.PoolerType_PRIMARY,
		PoolerDir: t.TempDir(),
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   "testdb",
			TableGroup: constants.DefaultTableGroup,
			Shard:      constants.DefaultShard,
		},
	}
	require.NoError(t, ts.CreateMultipooler(ctx, multipooler))

	pm, err := NewMultipoolerManager(logger, multipooler, &Config{TopoClient: ts})
	require.NoError(t, err)
	t.Cleanup(func() { pm.ShutdownForTest(context.Background()) })

	// An active IMPORT migration on this shard: the hold query comes back held
	// (count > 0), so Open must not publish SERVING unreconciled.
	mockQS := mock.NewQueryService()
	mockQS.AddQueryPattern(`SELECT count\(\*\) FROM multigres\.migration`,
		mock.MakeQueryResult([]string{"count"}, [][]any{{int64(1)}}))
	pm.qsc = &mockPoolerController{queryService: mockQS}

	lockCtx, err := pm.actionLock.Acquire(ctx, "test-open-migration-hold")
	require.NoError(t, err)
	defer pm.actionLock.Release(lockCtx)

	pm.Open(lockCtx)

	assert.Equal(t, clustermetadatapb.PoolerServingStatus_DRAINING, pm.record.ServingStatus(),
		"Open must hold serving (DRAINING) when an IMPORT migration is in progress on this shard, not publish SERVING unreconciled")
}

// TestPause_RestartsBackupHealthPoller verifies that the backup-health poller
// survives a Pause/resume cycle. The poller is bound to pm.ctx, which
// closeLocked cancels and openLocked recreates; StartBackupHealth opts the
// manager in so openLocked relaunches the poller on resume. Without that, the
// passive backup-health gauges would freeze after maintenance paths like
// pg_rewind / restart-as-standby.
//
// LastRefresh advances on every poll. The poll interval is 5 minutes, so within
// this test it only advances if resume actually relaunches the poller (which
// does an immediate refresh on launch) — making this a tight regression guard.
func TestPause_RestartsBackupHealthPoller(t *testing.T) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	t.Cleanup(func() { ts.Close() })

	serviceID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-pause-backup-health",
	}
	multipooler := &clustermetadatapb.Multipooler{
		Id:            serviceID,
		Hostname:      "localhost",
		PortMap:       map[string]int32{"grpc": 8080},
		Type:          clustermetadatapb.PoolerType_REPLICA,
		ServingStatus: clustermetadatapb.PoolerServingStatus_DISABLED,
		PoolerDir:     t.TempDir(),
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   "testdb",
			TableGroup: constants.DefaultTableGroup,
			Shard:      constants.DefaultShard,
		},
	}
	require.NoError(t, ts.CreateMultipooler(ctx, multipooler))

	pm, err := NewMultipoolerManager(logger, multipooler, &Config{TopoClient: ts})
	require.NoError(t, err)
	t.Cleanup(func() { pm.ShutdownForTest(context.Background()) })

	// No-op query service so Open's heartbeat start doesn't panic on a nil pool.
	pm.qsc = &mockPoolerController{queryService: mock.NewQueryService()}

	lockCtx, err := pm.actionLock.Acquire(ctx, "test-pause-backup-health")
	require.NoError(t, err)
	defer pm.actionLock.Release(lockCtx)
	pm.Open(lockCtx)

	// Opt into the poller (init.go does this once after Start in production).
	pm.StartBackupHealth()

	// Wait for the initial poll to populate the snapshot.
	require.Eventually(t, func() bool {
		return !pm.backup.Health().Snapshot().LastRefresh.IsZero()
	}, 2*time.Second, 25*time.Millisecond, "poller should refresh once after StartBackupHealth")
	beforeResume := pm.backup.Health().Snapshot().LastRefresh

	// Pause cancels pm.ctx (stopping the poller); resume recreates it and must
	// relaunch the poller, which refreshes again.
	resume := pm.Pause(lockCtx)
	resume(lockCtx)

	require.Eventually(t, func() bool {
		return pm.backup.Health().Snapshot().LastRefresh.After(beforeResume)
	}, 2*time.Second, 25*time.Millisecond, "poller should refresh again after resume")
}

// TestReopenConnections_DoesNotLeakHeartbeatWriters is a regression test for
// a leak where closeConnectionsLocked closed the ReplTracker but left it
// registered with the StateManager. Each reopen registered a fresh tracker
// beside the old ones, and the next writable fan-out reopened every old
// writer, so a primary that had been through a pg_rewind loop ran one
// heartbeat writer per reopen, all upserting the same row.
func TestReopenConnections_DoesNotLeakHeartbeatWriters(t *testing.T) {
	pm := newGracefulShutdownTestManager(t, nil)
	pm.qsc = &mockPoolerController{queryService: mock.NewQueryService()}
	pm.config.HeartbeatIntervalMs = 250
	pm.stateManager = NewStateManager(pm.logger, pm.record, selfLeaderConsensusStatus, pm.healthStreamer)
	setPostgresMode := func(mode pgmode.Mode) {
		t.Helper()
		lockCtx, err := pm.actionLock.Acquire(t.Context(), "test-set-postgres-mode")
		require.NoError(t, err)
		defer pm.actionLock.Release(lockCtx)
		require.NoError(t, pm.stateManager.Mutate(lockCtx, func(s *servingStateMutation) {
			s.PostgresMode = mode
		}))
	}
	setPostgresMode(pgmode.Primary)

	pm.mu.Lock()
	pm.openConnectionsLocked()
	pm.mu.Unlock()
	registered := len(pm.stateManager.components)

	var old []*heartbeat.ReplTracker
	for range 3 {
		old = append(old, pm.replTracker)
		pm.reopenConnections(t.Context())
	}
	t.Cleanup(func() {
		pm.mu.Lock()
		defer pm.mu.Unlock()
		pm.closeConnectionsLocked(false /* forReopen */)
	})

	// Demote and promote, the transition the rewind loop repeats.
	setPostgresMode(pgmode.InRecovery)
	setPostgresMode(pgmode.Primary)

	assert.Len(t, pm.stateManager.components, registered,
		"reopening must replace the connection components, not add to them")
	for i, rt := range old {
		assert.False(t, rt.HeartbeatWriter().IsOpen(), "tracker %d was closed by a reopen and must stay closed", i)
	}
	assert.True(t, pm.replTracker.HeartbeatWriter().IsOpen(), "the current tracker must write heartbeats")
}

// A static leader writes the heartbeat row once per start, not every interval:
// no replica measures lag from it and no coordinator checks its proof, but the
// availability probe needs the row.
func TestOpenConnections_StaticLeaderWritesHeartbeatOnce(t *testing.T) {
	pm := newGracefulShutdownTestManager(t, nil)
	queryService := mock.NewQueryService()
	var writes atomic.Int64
	queryService.AddQueryPatternWithCallback("INSERT INTO multigres\\.heartbeat", mock.MakeQueryResult([]string{}, [][]any{}),
		func(string) { writes.Add(1) })
	pm.qsc = &mockPoolerController{queryService: queryService}
	pm.config.HeartbeatIntervalMs = 50
	pm.config.StaticLeader = true
	pm.stateManager = NewStateManager(pm.logger, pm.record, selfLeaderConsensusStatus, pm.healthStreamer)
	lockCtx, err := pm.actionLock.Acquire(t.Context(), "test-set-postgres-mode")
	require.NoError(t, err)
	require.NoError(t, pm.stateManager.Mutate(lockCtx, func(s *servingStateMutation) {
		s.PostgresMode = pgmode.Primary
	}))
	pm.actionLock.Release(lockCtx)

	pm.mu.Lock()
	pm.openConnectionsLocked()
	pm.mu.Unlock()
	t.Cleanup(func() {
		pm.mu.Lock()
		defer pm.mu.Unlock()
		pm.closeConnectionsLocked(false /* forReopen */)
	})

	require.NotNil(t, pm.replTracker)
	require.Eventually(t, func() bool { return writes.Load() == 1 }, 2*time.Second, 5*time.Millisecond,
		"a static leader writes the heartbeat row when it starts")
	time.Sleep(300 * time.Millisecond)
	assert.EqualValues(t, 1, writes.Load(), "and does not write it again while it stays leader")
	assert.False(t, pm.replTracker.HeartbeatReader().IsOpen(), "nor reads it while it is the writable primary")
}
