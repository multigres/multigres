// Copyright 2026 Supabase, Inc.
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
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/sandbox"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	"github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	backupengine "github.com/multigres/multigres/go/services/multipooler/internal/manager/backup"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/repocreds"
	"github.com/multigres/multigres/go/tools/telemetry"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/proto"
)

// fakeSidecarServer is an in-process pgbackrestd control API.
type fakeSidecarServer struct {
	pgbackrestdserviceconnect.UnimplementedPgBackRestdHandler

	mu         sync.Mutex
	status     *pb.StatusResponse
	statusErr  error
	configures []*pb.ConfigureRequest
	// configureReply decides each Configure answer; nil accepts everything.
	configureReply   func(req *pb.ConfigureRequest) *pb.ConfigureResponse
	onConfigure      func()
	configureFailure func(*connect.Request[pb.ConfigureRequest]) error
	// statusHook and configureHook run inside the handler, before it answers.
	statusHook    func()
	configureHook func()
	shutdownHook  func(*pb.ShutdownRequest)
	deleteEOFFunc func(instance, run string)
	run           func(ctx context.Context, req *pb.RunRequest, stream *connect.ServerStream[pb.RunOutput]) error
}

func (f *fakeSidecarServer) Configure(_ context.Context, req *connect.Request[pb.ConfigureRequest]) (*connect.Response[pb.ConfigureResponse], error) {
	if f.configureHook != nil {
		f.configureHook()
	}
	if f.configureFailure != nil {
		if err := f.configureFailure(req); err != nil {
			return nil, err
		}
	}

	f.mu.Lock()
	f.configures = append(f.configures, req.Msg)
	reply, hook := f.configureReply, f.onConfigure
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	resp := &pb.ConfigureResponse{Accepted: true, HeldRevision: req.Msg.GetRevision()}
	if reply != nil {
		resp = reply(req.Msg)
	}
	if resp.GetAccepted() {
		f.mu.Lock()
		f.status.Configured = true
		f.status.Revision = req.Msg.GetRevision()
		f.status.Repos = req.Msg.GetRepos()
		f.status.WalAuthorizationMissing = false
		f.mu.Unlock()
	}
	return connect.NewResponse(resp), nil
}

func (f *fakeSidecarServer) Shutdown(_ context.Context, req *connect.Request[pb.ShutdownRequest]) (*connect.Response[pb.ShutdownResponse], error) {
	if f.shutdownHook != nil {
		f.shutdownHook(req.Msg)
	}
	return connect.NewResponse(&pb.ShutdownResponse{}), nil
}

func (f *fakeSidecarServer) Status(context.Context, *connect.Request[pb.StatusRequest]) (*connect.Response[pb.StatusResponse], error) {
	if f.statusHook != nil {
		f.statusHook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.statusErr != nil {
		return nil, f.statusErr
	}
	st := proto.Clone(f.status).(*pb.StatusResponse)
	st.RestoreIncarnation = "test-boot"
	return connect.NewResponse(st), nil
}

func (f *fakeSidecarServer) Run(ctx context.Context, req *connect.Request[pb.RunRequest], stream *connect.ServerStream[pb.RunOutput]) error {
	if f.run == nil {
		return f.UnimplementedPgBackRestdHandler.Run(ctx, req, stream)
	}
	return f.run(ctx, req.Msg, stream)
}

func (f *fakeSidecarServer) configureCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.configures)
}

func (f *fakeSidecarServer) lastConfigure(t *testing.T) *pb.ConfigureRequest {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	require.NotEmpty(t, f.configures, "Configure was never sent")
	return f.configures[len(f.configures)-1]
}

// serveFakeSidecar listens on a short temp socket (unix socket paths are
// capped near 100 bytes, which t.TempDir often exceeds).
func serveFakeSidecar(t *testing.T, f *fakeSidecarServer) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "sc")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "c.sock")
	l, err := net.Listen("unix", sock)
	require.NoError(t, err)
	mux := http.NewServeMux()
	path, h := pgbackrestdserviceconnect.NewPgBackRestdHandler(f)
	mux.Handle(path, h)
	mux.HandleFunc("POST /delete-settle/{instance}/{run}", func(w http.ResponseWriter, r *http.Request) {
		if f.statusHook != nil {
			f.statusHook()
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.statusErr == nil && f.status.GetInstanceId() == r.PathValue("instance") && !f.status.GetDeleteUnproven() && f.status.GetSettledStanzaDeleteRunId() == r.PathValue("run") {
			w.WriteHeader(http.StatusNoContent)
		} else {
			w.WriteHeader(http.StatusConflict)
		}
	})
	deleteLn, err := net.ListenUnix("unix", &net.UnixAddr{Name: backup.DeleteLifetimeSocket(sock), Net: "unix"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = deleteLn.Close() })
	go func() {
		for {
			conn, err := deleteLn.AcceptUnix()
			if err != nil {
				return
			}
			instance, run, stop, proof, err := backup.ReceiveDeleteLifetime(conn)
			if err == nil {
				_, _ = conn.Write([]byte{backup.DeleteQuiet})
				go func() {
					defer stop.Close()
					defer proof.Close()
					_, _ = io.Copy(io.Discard, stop)
					if f.deleteEOFFunc != nil {
						f.deleteEOFFunc(instance, run)
					}
				}()
			}
			_ = conn.Close()
		}
	}()

	srv := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })
	return sock
}

func TestSidecarClient_RunStreamsAndReturnsExit(t *testing.T) {
	f := &fakeSidecarServer{status: &pb.StatusResponse{}}
	f.run = func(_ context.Context, req *pb.RunRequest, stream *connect.ServerStream[pb.RunOutput]) error {
		assert.Equal(t, pb.Command_COMMAND_CHECK, req.GetCommand())
		assert.Equal(t, []string{"--repo=1"}, req.GetArgs())
		for _, m := range []*pb.RunOutput{
			{Chunk: &pb.RunOutput_Stdout{Stdout: []byte("out-1 ")}},
			{Chunk: &pb.RunOutput_Stderr{Stderr: []byte("err-1 ")}},
			{Chunk: &pb.RunOutput_Stdout{Stdout: []byte("out-2")}},
			{Chunk: &pb.RunOutput_ExitCode{ExitCode: 103}},
		} {
			if err := stream.Send(m); err != nil {
				return err
			}
		}
		return nil
	}
	c := newSidecarClient(serveFakeSidecar(t, f))
	t.Cleanup(c.Close)

	var stdout, stderr bytes.Buffer
	exit, err := c.Run(t.Context(), &pb.RunRequest{Command: pb.Command_COMMAND_CHECK, Args: []string{"--repo=1"}}, &stdout, &stderr)
	require.NoError(t, err)
	assert.Equal(t, 103, exit)
	assert.Equal(t, "out-1 out-2", stdout.String())
	assert.Equal(t, "err-1 ", stderr.String())

	t.Run("a stream with no exit code is an error", func(t *testing.T) {
		f.run = func(_ context.Context, _ *pb.RunRequest, stream *connect.ServerStream[pb.RunOutput]) error {
			return stream.Send(&pb.RunOutput{Chunk: &pb.RunOutput_Stdout{Stdout: []byte("partial")}})
		}
		_, err := c.Run(t.Context(), &pb.RunRequest{Command: pb.Command_COMMAND_CHECK, Args: nil}, &stdout, &stderr)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "without an exit code")
	})

	t.Run("a rejected command is an error, not an exit code", func(t *testing.T) {
		f.run = func(context.Context, *pb.RunRequest, *connect.ServerStream[pb.RunOutput]) error {
			return connect.NewError(connect.CodeInvalidArgument, errors.New("option not allowed"))
		}
		_, err := c.Run(t.Context(), &pb.RunRequest{Command: pb.Command_COMMAND_CHECK, Args: nil}, &stdout, &stderr)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "option not allowed")
	})

	t.Run("a canceled context ends a stalled call", func(t *testing.T) {
		started := make(chan struct{})
		f.run = func(ctx context.Context, _ *pb.RunRequest, stream *connect.ServerStream[pb.RunOutput]) error {
			_ = stream.Send(&pb.RunOutput{Chunk: &pb.RunOutput_Stdout{Stdout: []byte("x")}})
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := c.Run(ctx, &pb.RunRequest{Command: pb.Command_COMMAND_CHECK, Args: nil}, &stdout, &stderr)
			done <- err
		}()
		<-started
		cancel()
		select {
		case err := <-done:
			require.Error(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return after its context was canceled")
		}
	})
}

func TestSidecarClient_ConfigureAndStatus(t *testing.T) {
	f := &fakeSidecarServer{status: &pb.StatusResponse{ServerPort: 8432, GenerationsWithKeys: []uint32{1}}}
	f.configureReply = func(req *pb.ConfigureRequest) *pb.ConfigureResponse {
		if req.GetRevision() < 5 {
			return &pb.ConfigureResponse{Accepted: false, HeldRevision: 5}
		}
		return &pb.ConfigureResponse{Accepted: true, HeldRevision: req.GetRevision()}
	}
	c := newSidecarClient(serveFakeSidecar(t, f))
	t.Cleanup(c.Close)

	resp, err := c.Configure(t.Context(), 2, []RepoGeneration{{Generation: 1, RepoNumber: 1}}, 0)
	require.NoError(t, err)
	assert.False(t, resp.GetAccepted())
	assert.Equal(t, int64(5), resp.GetHeldRevision())

	resp, err = c.Configure(t.Context(), 6, []RepoGeneration{{Generation: 1, RepoNumber: 1}, {Generation: 2, RepoNumber: 2}}, 16<<20)
	require.NoError(t, err)
	assert.True(t, resp.GetAccepted())
	got := f.lastConfigure(t)
	assert.Equal(t, uint32(16<<20), got.GetWalSegmentSizeBytes())
	assert.Len(t, got.GetRepos(), 2)

	st, err := c.Status(t.Context())
	require.NoError(t, err)
	assert.True(t, st.GetConfigured())
	assert.Equal(t, int64(6), st.GetRevision())

	port, err := SidecarServerPort(t.Context(), serveFakeSidecar(t, f))
	require.NoError(t, err)
	assert.Equal(t, 8432, port)
}

func TestBackupLocationFingerprint(t *testing.T) {
	fs := utils.FilesystemBackupLocation("/data/backups")
	s3 := &clustermetadatapb.BackupLocation{Location: &clustermetadatapb.BackupLocation_S3{S3: &clustermetadatapb.S3Backup{
		Bucket: "b", Region: "r", Endpoint: "https://e", KeyPrefix: "p/",
	}}}
	assert.NotEqual(t, backupLocationFingerprint(fs), backupLocationFingerprint(s3))
	assert.Equal(t, backupLocationFingerprint(nil), backupLocationFingerprint(utils.FilesystemBackupLocation("/backups")),
		"a nil location is filesystem /backups")
	assert.Len(t, backupLocationFingerprint(fs), 64)
	// Pinned: the sidecar computes the same hash over the same JSON.
	assert.Equal(t, "ac9d5d4edc31242dd8ebdb27151e528dc39568c30066b8104248bea9cf6d1a19", backupLocationFingerprint(fs))
	// Every S3 field set: dropping any one of them from the hash changes this.
	// pgbackrestd pins the same value for the same inputs.
	assert.Equal(t, "3fd332ada31a0d7a11c515a65ea8edd6e030aad106be71742c70cc82dd777c58", backupLocationFingerprint(s3))
	other := &clustermetadatapb.BackupLocation{Location: &clustermetadatapb.BackupLocation_S3{S3: &clustermetadatapb.S3Backup{
		Bucket: "b", Region: "r", Endpoint: "https://e", KeyPrefix: "q/",
	}}}
	assert.NotEqual(t, backupLocationFingerprint(s3), backupLocationFingerprint(other), "the key prefix is part of the location")
}

// sidecarStartup is a manager wired to a fake sidecar,
// a memory topology holding the database record, and a mocked query service.
type sidecarStartup struct {
	pm        *MultipoolerManager
	fake      *fakeSidecarServer
	qs        *mock.QueryService
	poolerDir string
}

const startupDatabase = "startupdb"

func newSidecarStartup(t *testing.T, loc *clustermetadatapb.BackupLocation, fingerprintLoc *clustermetadatapb.BackupLocation) *sidecarStartup {
	t.Helper()
	pm, qs := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)

	poolerDir := t.TempDir()
	id := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "test-cell", Name: "test-pooler"}
	pm.record = newRecordFromProto(&clustermetadatapb.Multipooler{
		Id:        id,
		ShardRef:  &clustermetadatapb.ShardRef{Database: startupDatabase, TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard},
		PoolerDir: poolerDir,
	})
	require.NoError(t, pm.topoClient.CreateDatabase(t.Context(), startupDatabase, &clustermetadatapb.Database{
		Name: startupDatabase, BackupLocation: loc,
	}))

	fake := &fakeSidecarServer{status: &pb.StatusResponse{
		InstanceId:          "test-instance",
		LocationFingerprint: backupLocationFingerprint(fingerprintLoc),
		GenerationsWithKeys: nil,
		ServerPort:          8432,
	}}
	sock := serveFakeSidecar(t, fake)

	pm.config = &Config{
		PgBackRestControlSocket: sock,
		PgBackRestWALSocket:     "/run/pgbackrest-wal/wal.sock",
		DataVolumeRoot:          poolerDir,
		DataVolumeAnchor:        sandbox.AnchorDir,
	}
	pm.sidecar = newSidecarClient(sock)
	t.Cleanup(pm.sidecar.Close)
	pm.volumeRoot = pm.openSidecarVolumeRoot
	settings := pm.backupEngineSettings()
	settings.Sidecar = pm.sidecar
	pm.backup = newStubEngine(pm.logger, pm.record, settings)

	pm.serviceID = id
	pm.state = ManagerStateStarting
	pm.readyChan = make(chan struct{})
	pm.loadTimeout = 5 * time.Second
	pm.ctx = t.Context()
	var cancel context.CancelFunc
	pm.shutdownCtx, cancel = context.WithCancel(t.Context())
	t.Cleanup(cancel)
	return &sidecarStartup{pm: pm, fake: fake, qs: qs, poolerDir: poolerDir}
}

func TestStartup_ConfiguresFromCopyBeforePostgres(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/backups")

	t.Run("from the PVC copy", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		require.NoError(t, s.pm.writeGenerationsCopy(7, []RepoGeneration{{Generation: 1, RepoNumber: 1}, {Generation: 2, RepoNumber: 2}}))

		// The manager is not ready until topology and sidecar setup finish, and
		// postgres is only started once it is, so a Configure that lands while
		// the state is still Starting precedes any postgres start.
		stateAtConfigure := make(chan ManagerState, 4)
		s.fake.onConfigure = func() { stateAtConfigure <- s.pm.GetState() }

		s.pm.loadShardConfigFromGlobalTopo()

		require.Equal(t, ManagerStateReady, s.pm.GetState())
		require.Equal(t, ManagerStateStarting, <-stateAtConfigure)
		got := s.fake.lastConfigure(t)
		assert.Equal(t, int64(7), got.GetRevision())
		require.Len(t, got.GetRepos(), 2)
		assert.Equal(t, uint32(2), got.GetRepos()[1].GetGeneration())
		assert.Equal(t, uint32(2), got.GetRepos()[1].GetRepoNumber())
		assert.Nil(t, s.pm.pgctldClient, "nothing here starts postgres")
	})

	t.Run("no copy means revision 0, generation 1 at repo 1", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		s.pm.loadShardConfigFromGlobalTopo()

		require.Equal(t, ManagerStateReady, s.pm.GetState())
		got := s.fake.lastConfigure(t)
		assert.Equal(t, int64(0), got.GetRevision())
		require.Len(t, got.GetRepos(), 1)
		assert.Equal(t, uint32(1), got.GetRepos()[0].GetGeneration())
		assert.Equal(t, uint32(1), got.GetRepos()[0].GetRepoNumber())
	})

	t.Run("a sidecar that holds a newer list keeps it", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		require.NoError(t, s.pm.writeGenerationsCopy(2, []RepoGeneration{{Generation: 1, RepoNumber: 1}}))
		s.fake.configureReply = func(*pb.ConfigureRequest) *pb.ConfigureResponse {
			return &pb.ConfigureResponse{Accepted: false, HeldRevision: 9}
		}
		s.pm.loadShardConfigFromGlobalTopo()
		assert.Equal(t, ManagerStateReady, s.pm.GetState(), "a held higher revision is not a startup error")
	})

	t.Run("an unreachable sidecar is a startup error", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		s.pm.sidecar = newSidecarClient(filepath.Join(t.TempDir(), "nobody-listens"))
		s.pm.sidecar.configureTimeout = 50 * time.Millisecond
		s.pm.sidecar.configureRetry = 10 * time.Millisecond

		s.pm.loadShardConfigFromGlobalTopo()
		// With no sidecar to read Status from, the location cannot be checked,
		// and starting without that check would defeat it.
		state, err := s.pm.GetStateAndError()
		assert.Equal(t, ManagerStateError, state)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "sidecar unreachable")
	})
}

func TestStartup_DeletesLegacyDir(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/backups")

	t.Run("removes the directory with the conf and pgpass", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		legacy := filepath.Join(s.poolerDir, "pgbackrest")
		require.NoError(t, os.MkdirAll(filepath.Join(legacy, "logs"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(legacy, "pgbackrest.conf"), []byte("repo1-cipher-pass=hunter2\n"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(legacy, "pgbackrest.pgpass"), []byte("*:*:*:u:pw\n"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(legacy, "logs", "x.log"), nil, 0o600))
		keep := filepath.Join(s.poolerDir, "consensus.json")
		require.NoError(t, os.WriteFile(keep, []byte("{}"), 0o600))

		s.pm.loadShardConfigFromGlobalTopo()

		require.Equal(t, ManagerStateReady, s.pm.GetState())
		assert.NoFileExists(t, filepath.Join(legacy, "pgbackrest.conf"))
		assert.FileExists(t, filepath.Join(legacy, "pgbackrest.pgpass"))
		assert.FileExists(t, keep, "only the pgbackrest directory goes")
		assert.Equal(t, filepath.Join(s.poolerDir, "replication.pgpass"), s.pm.pgpassFilePath(), "only the replication passfile, outside the deleted dir")
		assert.NoFileExists(t, filepath.Join(legacy, "pgbackrest.conf"))
	})

	t.Run("a symlink in its place is removed, not followed", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		outside := t.TempDir()
		victim := filepath.Join(outside, "victim")
		require.NoError(t, os.WriteFile(victim, []byte("keep me"), 0o600))
		require.NoError(t, os.Symlink(outside, filepath.Join(s.poolerDir, "pgbackrest")))

		s.pm.loadShardConfigFromGlobalTopo()

		require.Equal(t, ManagerStateReady, s.pm.GetState())
		assert.FileExists(t, victim, "a link planted on the data volume must not redirect the delete")
		_, err := os.Lstat(filepath.Join(s.poolerDir, "pgbackrest"))
		assert.True(t, os.IsNotExist(err))
	})

	t.Run("an absent directory is fine", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		s.pm.loadShardConfigFromGlobalTopo()
		assert.Equal(t, ManagerStateReady, s.pm.GetState())
	})
}

func TestFingerprintMismatchIsError(t *testing.T) {
	topoLoc := utils.FilesystemBackupLocation("/backups/a")
	sidecarLoc := utils.FilesystemBackupLocation("/backups/b")

	s := newSidecarStartup(t, topoLoc, sidecarLoc)
	legacy := filepath.Join(s.poolerDir, "pgbackrest")
	require.NoError(t, os.MkdirAll(legacy, 0o755))
	// The mismatch is retried until the load timeout, then it is the error.
	s.pm.loadTimeout = 400 * time.Millisecond
	s.pm.sidecar.syncInterval = 20 * time.Millisecond
	var asked atomic.Int32
	s.fake.statusHook = func() { asked.Add(1) }

	s.pm.loadShardConfigFromGlobalTopo()

	state, err := s.pm.GetStateAndError()
	assert.Equal(t, ManagerStateError, state)
	require.ErrorIs(t, err, errSidecarLocationMismatch)
	assert.ErrorContains(t, err, "restart the sidecar with the backup location, CA file and TLS verification setting")
	assert.Greater(t, asked.Load(), int32(2), "the sidecar is asked again while the load timeout lasts")
	assert.Zero(t, s.fake.configureCount(), "a sidecar for another location is never configured")
	assert.DirExists(t, legacy, "nothing is deleted on the way to the refusal")
}

func TestCredentialExposedMetric(t *testing.T) {
	setup := telemetry.SetupTestTelemetry(t)
	require.NoError(t, setup.Telemetry.InitTelemetry(t.Context(), "test-multipooler"))

	read := func(t *testing.T) int64 {
		t.Helper()
		m := findMetric(t, setup.MetricReader, "pgbackrest.credential_exposed")
		g, ok := m.Data.(metricdata.Gauge[int64])
		require.True(t, ok)
		require.Len(t, g.DataPoints, 1)
		return g.DataPoints[0].Value
	}
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); repocreds.IsEnvVar(name) {
			t.Setenv(name, "")
			require.NoError(t, os.Unsetenv(name))
		}
	}
	// Written out here, not read from the list under test, so a name dropped
	// from that list fails a test.
	cases := []string{
		"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
		"AWS_ACCESS_KEY", "AWS_SECRET_KEY", "AWS_DEFAULT_PROFILE",
		"AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE", "AWS_PROFILE",
		"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN",
		"AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
		"PGBACKREST_REPO1_S3_KEY", "PGBACKREST_REPO1_S3_KEY_SECRET", "PGBACKREST_REPO2_S3_TOKEN", "PGBACKREST_REPO1_CIPHER_PASS",
	}

	clean := &MultipoolerManager{logger: slog.New(slog.DiscardHandler)}
	assert.False(t, clean.checkCredentialExposure())
	clean.registerCredentialExposedGauge()
	assert.Equal(t, int64(0), read(t))

	t.Run("set but empty", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "")
		pm := &MultipoolerManager{logger: slog.New(slog.DiscardHandler)}
		assert.True(t, pm.checkCredentialExposure(), "a variable that is present counts, whatever its value")
	})
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "x")
			var logs bytes.Buffer
			pm := &MultipoolerManager{logger: slog.New(slog.NewTextHandler(&logs, nil))}
			assert.True(t, pm.checkCredentialExposure(), "the pooler still starts; this only reports")
			assert.Contains(t, logs.String(), "level=ERROR")
			assert.Contains(t, logs.String(), name)
			assert.Equal(t, int64(1), pm.credentialExposed.Load())
		})
	}
}

// syncFixture is a manager with a mocked database for the sync
// loop's decisions.
func newSyncFixture(t *testing.T, sidecarRev int64, configured bool, copyRev int64) (*sidecarStartup, *[]string) {
	t.Helper()
	loc := utils.FilesystemBackupLocation("/backups")
	s := newSidecarStartup(t, loc, loc)
	s.fake.status.Revision = sidecarRev
	s.fake.status.Configured = configured
	if copyRev > 0 {
		require.NoError(t, s.pm.writeGenerationsCopy(copyRev, []RepoGeneration{{Generation: 1, RepoNumber: 1}}))
	}
	var updates []string
	s.qs.AddQueryPatternWithCallback("UPDATE multigres.pgbackrest_repos_meta", mock.MakeQueryResult([]string{"revision"}, [][]any{{100}}), func(q string) { updates = append(updates, q) })
	return s, &updates
}

func primaryMock(s *sidecarStartup, inRecovery string) {
	s.qs.AddQueryPatternWithCallback("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{inRecovery}}), nil)
}

func tableMock(s *sidecarStartup, rev int) {
	s.qs.AddQueryPatternWithCallback("pgbackrest_repos_meta m", mock.MakeQueryResult([]string{"revision", "generation", "repo_number"}, [][]any{{rev, 1, 1}}), nil)
}

func TestSyncSidecar_Transitions(t *testing.T) {
	t.Run("table ahead of the sidecar is sent", func(t *testing.T) {
		s, updates := newSyncFixture(t, 3, true, 0)
		primaryMock(s, "f")
		tableMock(s, 5)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Equal(t, int64(5), s.fake.lastConfigure(t).GetRevision())
		assert.Empty(t, *updates)
		rev, _, ok := s.pm.readGenerationsCopy()
		require.True(t, ok)
		assert.Equal(t, int64(5), rev, "the copy follows the table")
	})

	t.Run("equal revision and list sends nothing", func(t *testing.T) {
		s, _ := newSyncFixture(t, 5, true, 0)
		s.fake.status.Repos = []*pb.RepoGeneration{{Generation: 1, RepoNumber: 1}}
		primaryMock(s, "f")
		tableMock(s, 5)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Zero(t, s.fake.configureCount())
	})

	t.Run("equal mapping with missing authorization is repaired", func(t *testing.T) {
		s, _ := newSyncFixture(t, 5, true, 0)
		s.fake.status.Repos = []*pb.RepoGeneration{{Generation: 1, RepoNumber: 1}}
		s.fake.status.WalAuthorizationMissing = true
		primaryMock(s, "f")
		tableMock(s, 5)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		require.Equal(t, int64(5), s.fake.lastConfigure(t).GetRevision())
	})

	t.Run("an unconfigured sidecar is configured even with no database", func(t *testing.T) {
		s, _ := newSyncFixture(t, 0, false, 4)
		// No pg_is_in_recovery expectation: postgres is not up.
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Equal(t, int64(4), s.fake.lastConfigure(t).GetRevision(), "the copy repairs a sidecar that came up with state_error")
	})

	t.Run("table behind the sidecar on a primary is raised, then sent", func(t *testing.T) {
		s, updates := newSyncFixture(t, 50, true, 0)
		primaryMock(s, "f")
		tableMock(s, 5)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		require.Len(t, *updates, 1)
		assert.Equal(t, int64(100), s.fake.lastConfigure(t).GetRevision(), "re-sent with the revision the floor returned")
	})

	t.Run("table behind the PVC copy on a primary is raised, then sent", func(t *testing.T) {
		s, updates := newSyncFixture(t, 10, true, 40)
		primaryMock(s, "f")
		tableMock(s, 20)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		require.Len(t, *updates, 1)
		assert.Equal(t, int64(100), s.fake.lastConfigure(t).GetRevision())
	})

	t.Run("table behind the sidecar on a standby waits for the primary", func(t *testing.T) {
		s, updates := newSyncFixture(t, 50, true, 0)
		primaryMock(s, "t")
		tableMock(s, 5)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Empty(t, *updates, "only a primary may raise the revision")
		assert.Zero(t, s.fake.configureCount(), "and the sidecar is never moved back")
	})

	t.Run("a Configure refused after the read raises the floor and re-sends", func(t *testing.T) {
		s, updates := newSyncFixture(t, 3, true, 0)
		primaryMock(s, "f")
		tableMock(s, 5)
		refused := false
		s.fake.configureReply = func(req *pb.ConfigureRequest) *pb.ConfigureResponse {
			if !refused {
				refused = true
				return &pb.ConfigureResponse{Accepted: false, HeldRevision: 60}
			}
			return &pb.ConfigureResponse{Accepted: true, HeldRevision: req.GetRevision()}
		}
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		require.Len(t, *updates, 1)
		assert.Equal(t, int64(100), s.fake.lastConfigure(t).GetRevision())
		assert.Equal(t, 2, s.fake.configureCount())
	})

	t.Run("an empty table sends nothing", func(t *testing.T) {
		s, _ := newSyncFixture(t, 0, true, 0)
		primaryMock(s, "f")
		s.qs.AddQueryPatternWithCallback("pgbackrest_repos_meta m", mock.MakeQueryResult([]string{"revision", "generation", "repo_number"}, [][]any{{1, nil, nil}}), nil)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Zero(t, s.fake.configureCount())
	})
}

func segmentMock(s *sidecarStartup, bytes int) {
	s.qs.AddQueryPatternWithCallback("FROM pg_settings WHERE name = 'wal_segment_size'", mock.MakeQueryResult([]string{"setting"}, [][]any{{bytes}}), nil)
}

// postgres's wal_segment_size reaches the sidecar, and a change (or the first
// read, after a Configure that had none) is sent without any other difference.
func TestSyncSidecar_SendsWalSegmentSize(t *testing.T) {
	t.Run("read once postgres is up and sent with the list", func(t *testing.T) {
		s, _ := newSyncFixture(t, 3, true, 0)
		primaryMock(s, "f")
		tableMock(s, 5)
		segmentMock(s, 64<<20)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Equal(t, uint32(64<<20), s.fake.lastConfigure(t).GetWalSegmentSizeBytes())
	})

	t.Run("a segment size the sidecar lacks is sent although the list is current", func(t *testing.T) {
		s, _ := newSyncFixture(t, 5, true, 0)
		s.fake.status.Repos = []*pb.RepoGeneration{{Generation: 1, RepoNumber: 1}}
		primaryMock(s, "f")
		tableMock(s, 5)
		segmentMock(s, 1<<30)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		require.Equal(t, 1, s.fake.configureCount())
		assert.Equal(t, uint32(1<<30), s.fake.lastConfigure(t).GetWalSegmentSizeBytes())

		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Equal(t, 1, s.fake.configureCount(), "and not again once the sidecar accepted it")
	})

	t.Run("a changed segment size is re-sent", func(t *testing.T) {
		s, _ := newSyncFixture(t, 5, true, 0)
		s.fake.status.Repos = []*pb.RepoGeneration{{Generation: 1, RepoNumber: 1}}
		primaryMock(s, "f")
		tableMock(s, 5)
		s.pm.walSegBytes.Store(16 << 20)
		s.pm.sidecarWalSegBytes.Store(16 << 20)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Zero(t, s.fake.configureCount(), "unchanged: nothing to send")

		s.pm.walSegBytes.Store(64 << 20)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Equal(t, uint32(64<<20), s.fake.lastConfigure(t).GetWalSegmentSizeBytes())
	})

	t.Run("an unreadable size sends 0 and does not block the sync", func(t *testing.T) {
		s, _ := newSyncFixture(t, 3, true, 0)
		primaryMock(s, "f")
		tableMock(s, 5)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Zero(t, s.fake.lastConfigure(t).GetWalSegmentSizeBytes())
	})

	t.Run("the start-up Configure carries a size already known", func(t *testing.T) {
		s, _ := newSyncFixture(t, 0, false, 4)
		s.pm.walSegBytes.Store(32 << 20)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Equal(t, uint32(32<<20), s.fake.lastConfigure(t).GetWalSegmentSizeBytes())
	})
}

// TestSyncSidecar_Liveness checks that every input degraded still ends the
// pass, and that a sidecar that comes back is repaired by the next one.
func TestSyncSidecar_Liveness(t *testing.T) {
	t.Run("an unreachable sidecar fails the pass promptly", func(t *testing.T) {
		s, _ := newSyncFixture(t, 0, true, 0)
		s.pm.sidecar = newSidecarClient(filepath.Join(t.TempDir(), "gone"))
		done := make(chan error, 1)
		go func() { done <- s.pm.syncSidecar(t.Context()) }()
		select {
		case err := <-done:
			assert.Error(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("sync hung on an unreachable sidecar")
		}
	})

	t.Run("an unreadable table does not stop the next pass", func(t *testing.T) {
		s, _ := newSyncFixture(t, 3, true, 0)
		primaryMock(s, "f")
		s.qs.AddQueryPatternOnceWithError("pgbackrest_repos_meta m", errors.New("table unreadable"))
		require.Error(t, s.pm.syncSidecar(t.Context()))
		tableMock(s, 5)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Equal(t, int64(5), s.fake.lastConfigure(t).GetRevision())
	})

	t.Run("the loop reconfigures a sidecar that restarted unconfigured", func(t *testing.T) {
		s, _ := newSyncFixture(t, 0, true, 6)
		s.pm.sidecar.syncInterval = 20 * time.Millisecond
		go s.pm.runSidecarSync()
		require.Eventually(t, func() bool { return s.fake.configureCount() == 0 }, time.Second, 5*time.Millisecond)

		s.fake.mu.Lock()
		s.fake.status.Configured = false
		s.fake.mu.Unlock()
		require.Eventually(t, func() bool { return s.fake.configureCount() >= 1 }, 5*time.Second, 10*time.Millisecond,
			"a sidecar reporting not-configured must be configured again without a multipooler restart")
		assert.Equal(t, int64(6), s.fake.lastConfigure(t).GetRevision())
	})
}

func TestStartup_ReplicationPassfile(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/backups")
	t.Setenv(constants.PgPasswordEnvVar, "s3cret")
	s := newSidecarStartup(t, loc, loc)
	legacy := filepath.Join(s.poolerDir, "pgbackrest")
	require.NoError(t, os.MkdirAll(legacy, 0o755))
	// A pod that ran pgBackRest in-process kept the passfile primary_conninfo
	// names inside the pgbackrest directory.
	require.NoError(t, os.WriteFile(filepath.Join(legacy, "pgbackrest.pgpass"), []byte("*:*:*:postgres:s3cret\n"), 0o600))

	s.pm.loadShardConfigFromGlobalTopo()
	require.Equal(t, ManagerStateReady, s.pm.GetState())

	want := filepath.Join(s.poolerDir, "replication.pgpass")
	assert.Equal(t, want, s.pm.pgpassFilePath())
	assert.NotContains(t, want, string(filepath.Separator)+"pgbackrest"+string(filepath.Separator), "not under the deleted directory")
	assert.FileExists(t, filepath.Join(legacy, "pgbackrest.pgpass"), "retained standby path remains usable")
	info, err := os.Stat(want)
	require.NoError(t, err, "removing the legacy directory leaves the replication passfile")
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	got, err := os.ReadFile(want)
	require.NoError(t, err)
	assert.Equal(t, "*:*:*:"+constants.DefaultPostgresUser+":s3cret\n", string(got), "only the postgres user entry")

	t.Run("a standby's primary_conninfo carries the path and does not drift", func(t *testing.T) {
		expected := s.pm.expectedPrimaryConnInfoAt("primary.example.com", 5432)
		assert.Equal(t, want, expected.GetPassfile())
		rendered := buildPrimaryConnInfo(expected)
		assert.Contains(t, rendered, "passfile="+want)
		for range 3 {
			parsed, err := parseAndRedactPrimaryConnInfo(rendered)
			require.NoError(t, err)
			assert.False(t, connInfoDrifted(parsed, s.pm.expectedPrimaryConnInfoAt("primary.example.com", 5432)))
		}
	})

	t.Run("a second start rewrites it in place", func(t *testing.T) {
		s.pm.loadShardConfigFromGlobalTopo()
		_, err := os.Stat(want)
		require.NoError(t, err)
	})
}

func TestInitialRepo_SidecarSeedsRealFingerprint(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/backups")

	t.Run("encrypted", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		fp := backup.CipherKeyFingerprint("hunter2")
		s.fake.status.GenerationsWithKeys = []uint32{1}
		s.fake.status.GenerationFingerprints = map[uint32]string{1: fp}

		repo, err := s.pm.initialRepo(t.Context())
		require.NoError(t, err)
		assert.True(t, repo.Encrypted)
		assert.Equal(t, fp, repo.KeyFingerprint)
		assert.Equal(t, backup.InitialPgBackRestRepo(backup.CipherKeys{1: "hunter2"}), repo, "identical to the row seeded for the same key")
	})

	t.Run("unencrypted", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		repo, err := s.pm.initialRepo(t.Context())
		require.NoError(t, err)
		assert.Equal(t, backup.InitialPgBackRestRepo(nil), repo)
	})

	t.Run("a key without a fingerprint is refused", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		s.fake.status.GenerationsWithKeys = []uint32{1}
		_, err := s.pm.initialRepo(t.Context())
		require.Error(t, err)
	})
}

func TestSidecarCalls_AreBounded(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/backups")
	shorten := func(s *sidecarStartup) {
		s.pm.sidecar.callTimeout = 100 * time.Millisecond
		s.pm.sidecar.configureTimeout = 300 * time.Millisecond
		s.pm.sidecar.configureRetry = 20 * time.Millisecond
	}
	block := make(chan struct{})
	t.Cleanup(func() { close(block) })

	t.Run("a Status that never answers fails setup within the bound", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		shorten(s)
		s.fake.statusHook = func() { <-block }
		start := time.Now()
		err := s.pm.setupSidecar(t.Context(), loc, "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "sidecar unreachable")
		assert.Less(t, time.Since(start), 3*time.Second)
	})

	t.Run("a Configure that never answers does not hold setup", func(t *testing.T) {
		s := newSidecarStartup(t, loc, loc)
		shorten(s)
		s.fake.configureHook = func() { <-block }
		start := time.Now()
		require.NoError(t, s.pm.setupSidecar(t.Context(), loc, ""), "a Configure failure is logged and retried by the sync loop")
		assert.Less(t, time.Since(start), 3*time.Second)
	})

	t.Run("the sync pass is bounded too", func(t *testing.T) {
		s, _ := newSyncFixture(t, 0, true, 0)
		shorten(s)
		s.fake.statusHook = func() { <-block }
		start := time.Now()
		require.Error(t, s.pm.syncSidecar(t.Context()))
		assert.Less(t, time.Since(start), 3*time.Second)
	})
}

func TestSidecarSocketsValidation(t *testing.T) {
	assert.Error(t, validateSidecarSockets(&Config{}), "the sockets are required")
	assert.Error(t, validateSidecarSockets(nil))
	assert.NoError(t, validateSidecarSockets(&Config{PgBackRestControlSocket: "/run/c.sock", PgBackRestWALSocket: "/run/w.sock"}))
	err := validateSidecarSockets(&Config{PgBackRestControlSocket: "/run/c.sock"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--pgbackrest-wal-socket")
	assert.Error(t, validateSidecarSockets(&Config{PgBackRestControlSocket: "run/c.sock", PgBackRestWALSocket: "/run/w.sock"}), "relative")
	assert.Error(t, validateSidecarSockets(&Config{PgBackRestControlSocket: "/run/c.sock", PgBackRestWALSocket: "w.sock"}), "relative")

	// And the constructor refuses it, so the pooler fails at startup rather than
	// rendering --unix-socket '' into archive_command.
	_, err = NewMultipoolerManager(slog.New(slog.DiscardHandler), &clustermetadatapb.Multipooler{
		Id:       &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "z", Name: "n"},
		ShardRef: &clustermetadatapb.ShardRef{TableGroup: constants.DefaultTableGroup, Shard: constants.DefaultShard},
	}, &Config{PgBackRestControlSocket: "/run/c.sock"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--pgbackrest-wal-socket")
}

func TestSyncSidecar_TableBehindWarnsOncePerPair(t *testing.T) {
	s, updates := newSyncFixture(t, 50, true, 0)
	var logs bytes.Buffer
	s.pm.logger = slog.New(slog.NewTextHandler(&logs, nil))
	primaryMock(s, "t") // a standby: it can only wait
	tableMock(s, 5)

	for range 4 {
		require.NoError(t, s.pm.syncSidecar(t.Context()))
	}
	assert.Equal(t, 1, strings.Count(logs.String(), "trails the sidecar"), "the same (revision, floor) pair is logged once")
	assert.Equal(t, int64(1), s.pm.tableBehind.Load(), "and stays visible as a gauge")
	assert.Empty(t, *updates)

	s.fake.mu.Lock()
	s.fake.status.Revision = 60
	s.fake.mu.Unlock()
	require.NoError(t, s.pm.syncSidecar(t.Context()))
	assert.Equal(t, 2, strings.Count(logs.String(), "trails the sidecar"), "a new floor is a new line")

	s.fake.mu.Lock()
	s.fake.status.Revision = 3
	s.fake.mu.Unlock()
	require.NoError(t, s.pm.syncSidecar(t.Context()))
	assert.Equal(t, int64(0), s.pm.tableBehind.Load(), "the gauge clears once the table has caught up")
}

func TestLogSyncFailure_WarnsOncePerDistinctError(t *testing.T) {
	var logs bytes.Buffer
	pm := &MultipoolerManager{logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))}
	notBootstrapped := errors.New(`relation "multigres.pgbackrest_repos_meta" does not exist`)
	for range 5 {
		pm.logSyncFailure(notBootstrapped)
	}
	assert.Equal(t, 1, strings.Count(logs.String(), "level=WARN"))
	pm.logSyncFailure(errors.New("another"))
	assert.Equal(t, 2, strings.Count(logs.String(), "level=WARN"), "a different failure is worth a line")
	pm.logSyncFailure(nil)
	pm.logSyncFailure(notBootstrapped)
	assert.Equal(t, 3, strings.Count(logs.String(), "level=WARN"), "and a failure after recovery is new again")
}

// The replication passfile exists before the pgbackrest directory a pod that
// ran pgBackRest in-process left (and may have kept the passfile
// primary_conninfo names in) is touched: if the removal fails, the replication
// passfile is already written.
func TestStartup_SidecarWritesTheReplicationPassfileBeforeRemovingLegacy(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("a read-only directory does not stop root from removing its contents")
	}
	t.Setenv(constants.PgPasswordEnvVar, "pw")
	loc := utils.FilesystemBackupLocation("/backups")
	s := newSidecarStartup(t, loc, loc)
	legacy := filepath.Join(s.poolerDir, "pgbackrest")
	require.NoError(t, os.MkdirAll(legacy, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(legacy, "pgbackrest.pgpass"), []byte("*:*:*:u:pw\n"), 0o600))
	require.NoError(t, os.Chmod(legacy, 0o500))
	t.Cleanup(func() { _ = os.Chmod(legacy, 0o700) })

	s.pm.loadShardConfigFromGlobalTopo()

	assert.NotEqual(t, ManagerStateReady, s.pm.GetState(), "removing the legacy directory failed")
	assert.FileExists(t, filepath.Join(s.poolerDir, "replication.pgpass"), "but the replication passfile was already written")
	assert.FileExists(t, filepath.Join(legacy, "pgbackrest.pgpass"), "and the one in the directory is still there")
}

func TestSidecarClient_DialFailureIsNotDelivered(t *testing.T) {
	c := newSidecarClient(filepath.Join(t.TempDir(), "gone"))
	t.Cleanup(c.Close)
	var out bytes.Buffer
	_, err := c.Run(t.Context(), &pb.RunRequest{Command: pb.Command_COMMAND_RESTORE, Args: nil}, &out, &out)
	require.ErrorIs(t, err, backupengine.ErrRunNotDelivered)

	// A sidecar that answers and then fails is delivered: it may have started.
	f := &fakeSidecarServer{status: &pb.StatusResponse{}}
	f.run = func(context.Context, *pb.RunRequest, *connect.ServerStream[pb.RunOutput]) error {
		return connect.NewError(connect.CodeInternal, errors.New("boom"))
	}
	c2 := newSidecarClient(serveFakeSidecar(t, f))
	t.Cleanup(c2.Close)
	_, err = c2.Run(t.Context(), &pb.RunRequest{Command: pb.Command_COMMAND_RESTORE, Args: nil}, &out, &out)
	require.Error(t, err)
	assert.NotErrorIs(t, err, backupengine.ErrRunNotDelivered)
}

func TestSidecarSocketsValidation_ErrorIsDeterministic(t *testing.T) {
	cfg := &Config{PgBackRestControlSocket: "relative-control", PgBackRestWALSocket: "relative-wal"}
	for range 30 {
		err := validateSidecarSockets(cfg)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "--pgbackrest-control-socket", "the first flag in a fixed order is the one reported")
	}
}

func TestSyncSidecar_GaugeResetsWhenAPassCannotCompare(t *testing.T) {
	s, _ := newSyncFixture(t, 50, true, 0)
	primaryMock(s, "t")
	tableMock(s, 5)
	require.NoError(t, s.pm.syncSidecar(t.Context()))
	require.Equal(t, int64(1), s.pm.tableBehind.Load())

	// Next pass: the sidecar cannot be read, so nothing was compared.
	s.fake.mu.Lock()
	s.fake.statusErr = errors.New("down")
	s.fake.mu.Unlock()
	require.Error(t, s.pm.syncSidecar(t.Context()))
	assert.Equal(t, int64(0), s.pm.tableBehind.Load(), "the last verdict must not stand when a pass could not compare")
}

func TestSidecarClient_TimingOverridesAreLocal(t *testing.T) {
	first := newSidecarClient("/unused-first.sock")
	t.Cleanup(first.Close)
	first.callTimeout = time.Millisecond
	first.stopTimeout = time.Millisecond
	first.stopPoll = time.Millisecond
	first.syncInterval = time.Millisecond
	first.configureTimeout = time.Millisecond
	first.configureRetry = time.Millisecond
	second := newSidecarClient("/unused-second.sock")
	t.Cleanup(second.Close)
	assert.Equal(t, sidecarCallTimeout, second.callTimeout)
	assert.Equal(t, sidecarStopTimeout, second.stopTimeout)
	assert.Equal(t, sidecarStopPoll, second.stopPoll)
	assert.Equal(t, sidecarSyncInterval, second.syncInterval)
	assert.Equal(t, sidecarConfigureTimeout, second.configureTimeout)
	assert.Equal(t, sidecarConfigureRetry, second.configureRetry)
}

// The sidecar the pooler compared with the topology at startup can be replaced
// under it. One restarted with another CA file or with TLS verification off
// reports another location fingerprint (and comes up unconfigured, having set
// the persisted state aside). The running pooler must not configure it: it
// would then archive WAL under settings nobody compared with the topology.
// Every Configure the pooler does send names the fingerprint it expects, so
// the sidecar can refuse on its side as well.
func TestSyncSidecar_RefusesASidecarRestartedWithOtherSettings(t *testing.T) {
	loc := utils.S3BackupLocation("bucket", "us-east-1", utils.WithS3CAFile("/etc/pgbackrest/s3-ca/ca.crt"))
	restarted := utils.S3BackupLocation("bucket", "us-east-1", utils.WithS3SkipTLSVerify())
	want := backupLocationFingerprint(loc)
	require.NotEqual(t, want, backupLocationFingerprint(restarted))

	s := newSidecarStartup(t, loc, loc)
	require.NoError(t, s.pm.writeGenerationsCopy(4, []RepoGeneration{{Generation: 1, RepoNumber: 1}}))
	s.pm.loadShardConfigFromGlobalTopo()
	state, err := s.pm.GetStateAndError()
	require.NotEqual(t, ManagerStateError, state, "startup against a matching sidecar: %v", err)
	require.NoError(t, s.pm.syncSidecar(t.Context()))
	require.Equal(t, want, s.fake.lastConfigure(t).GetLocationFingerprint(), "a Configure names the fingerprint the pooler expects")

	// The sidecar alone is restarted with verification switched off.
	s.fake.mu.Lock()
	s.fake.status.LocationFingerprint = backupLocationFingerprint(restarted)
	s.fake.status.Configured = false
	s.fake.status.Repos = nil
	s.fake.mu.Unlock()
	before := s.fake.configureCount()
	for range 3 {
		err = s.pm.syncSidecar(t.Context())
		require.ErrorContains(t, err, "does not match topology")
	}
	assert.Equal(t, before, s.fake.configureCount(), "a sidecar restarted with other settings must not be configured")

	// Restarted again with the settings of the topology: it is configured.
	s.fake.mu.Lock()
	s.fake.status.LocationFingerprint = want
	s.fake.mu.Unlock()
	require.NoError(t, s.pm.syncSidecar(t.Context()))
	assert.Greater(t, s.fake.configureCount(), before)
	assert.Equal(t, want, s.fake.lastConfigure(t).GetLocationFingerprint())
}

// locationChange is a pooler set up for a database record whose backup
// location is then changed from one CA file to another: the forward rollout of
// a TLS setting.
func caLocations() (a, b *clustermetadatapb.BackupLocation) {
	return utils.S3BackupLocation("bucket", "us-east-1", utils.WithS3CAFile("/etc/pgbackrest/s3-ca/a.crt")),
		utils.S3BackupLocation("bucket", "us-east-1", utils.WithS3CAFile("/etc/pgbackrest/s3-ca/b.crt"))
}

func setTopologyLocation(t *testing.T, s *sidecarStartup, loc *clustermetadatapb.BackupLocation) {
	t.Helper()
	require.NoError(t, s.pm.topoClient.UpdateDatabaseFields(t.Context(), startupDatabase, func(db *clustermetadatapb.Database) error {
		db.BackupLocation = loc
		return nil
	}))
}

func restartFakeSidecar(s *sidecarStartup, loc *clustermetadatapb.BackupLocation) {
	s.fake.mu.Lock()
	defer s.fake.mu.Unlock()
	s.fake.status.LocationFingerprint = backupLocationFingerprint(loc)
	s.fake.status.Configured = false
	s.fake.status.Repos = nil
}

// The database record moves from location A to location B while multipooler
// runs, and the sidecar is restarted with B. Multipooler expected A since
// startup; on the mismatch it reads the record again, finds that it names what
// the sidecar serves, and configures the sidecar with B's fingerprint. Had it
// kept A, the sidecar would stay unconfigured until multipooler restarted.
func TestSidecarLocationChange_SidecarRestartedWhileThePoolerRuns(t *testing.T) {
	locA, locB := caLocations()
	wantA, wantB := backupLocationFingerprint(locA), backupLocationFingerprint(locB)
	require.NotEqual(t, wantA, wantB)

	s := newSidecarStartup(t, locA, locA)
	// The passes are made by hand, so that none runs between two steps.
	s.pm.skipSidecarSync = true
	require.NoError(t, s.pm.writeGenerationsCopy(4, []RepoGeneration{{Generation: 1, RepoNumber: 1}}))
	s.pm.loadShardConfigFromGlobalTopo()
	require.Equal(t, ManagerStateReady, s.pm.GetState())
	require.NoError(t, s.pm.syncSidecar(t.Context()))
	require.Equal(t, wantA, s.fake.lastConfigure(t).GetLocationFingerprint())

	// The sidecar is restarted with B before the record says B: refused, and
	// what the sidecar reports is not adopted.
	restartFakeSidecar(s, locB)
	before := s.fake.configureCount()
	require.ErrorIs(t, s.pm.syncSidecar(t.Context()), errSidecarLocationMismatch)
	require.Equal(t, before, s.fake.configureCount())
	require.Equal(t, wantA, *s.pm.sidecar.expectLocation.Load())

	// The record changes to B: the next pass adopts it and configures.
	setTopologyLocation(t, s, locB)
	require.NoError(t, s.pm.syncSidecar(t.Context()))
	require.Greater(t, s.fake.configureCount(), before)
	assert.Equal(t, wantB, s.fake.lastConfigure(t).GetLocationFingerprint())
	assert.Equal(t, wantB, *s.pm.sidecar.expectLocation.Load())

	// And a sidecar back on A is now the one that does not match.
	restartFakeSidecar(s, locA)
	after := s.fake.configureCount()
	require.ErrorIs(t, s.pm.syncSidecar(t.Context()), errSidecarLocationMismatch)
	assert.Equal(t, after, s.fake.configureCount())
}

// The other order: the record already names B and multipooler starts while
// the sidecar still runs with A. Multipooler does not become ready, so postgres
// is not started against that sidecar, and it does not fail either: it reads
// the record and the sidecar again until the sidecar has been restarted with B.
func TestSidecarLocationChange_PoolerStartsBeforeTheSidecarIsRestarted(t *testing.T) {
	locA, locB := caLocations()
	s := newSidecarStartup(t, locB, locA)
	s.pm.loadTimeout = 30 * time.Second
	s.pm.sidecar.syncInterval = 20 * time.Millisecond
	s.pm.skipSidecarSync = true

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.pm.loadShardConfigFromGlobalTopo()
	}()
	select {
	case <-done:
		state, err := s.pm.GetStateAndError()
		t.Fatalf("startup ended while the sidecar served another location: state %v, error %v", state, err)
	case <-time.After(300 * time.Millisecond):
	}
	require.Equal(t, ManagerStateStarting, s.pm.GetState())
	require.Zero(t, s.fake.configureCount(), "a sidecar for another location is never configured")

	restartFakeSidecar(s, locB)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("startup did not finish after the sidecar was restarted with the record's location")
	}
	state, err := s.pm.GetStateAndError()
	require.Equal(t, ManagerStateReady, state, "error: %v", err)
	assert.Equal(t, backupLocationFingerprint(locB), s.fake.lastConfigure(t).GetLocationFingerprint())
}

// floorFake makes the fake refuse revisions below floor, as a sidecar that set
// its saved state aside does.
func floorFake(s *sidecarStartup, floor int64, setAside []*pb.RepoGeneration) {
	s.fake.mu.Lock()
	defer s.fake.mu.Unlock()
	s.fake.status.Configured = false
	s.fake.status.Revision = floor
	s.fake.status.Repos = nil
	s.fake.status.SetAsideRepos = setAside
	s.fake.configureReply = func(req *pb.ConfigureRequest) *pb.ConfigureResponse {
		if req.GetRevision() < floor {
			return &pb.ConfigureResponse{Accepted: false, HeldRevision: floor}
		}
		return &pb.ConfigureResponse{Accepted: true, HeldRevision: req.GetRevision()}
	}
}

// A sidecar that set its saved state aside refuses the pooler's copy when the
// copy is older than that state. With no database to read (a standby that
// needs WAL from the archive first) nothing newer can be sent. The sidecar
// reports the list it set aside, and multipooler sends that list back at the
// sidecar's revision.
func TestSyncSidecar_AppliesTheListTheSidecarSetAside(t *testing.T) {
	kept := []*pb.RepoGeneration{{Generation: 1, RepoNumber: 1}, {Generation: 2, RepoNumber: 2}}
	for name, copyRev := range map[string]int64{"copy behind": 2, "no copy": 0} {
		t.Run(name, func(t *testing.T) {
			s, _ := newSyncFixture(t, 0, false, copyRev)
			floorFake(s, 4, kept)
			// No pg_is_in_recovery expectation: postgres is not up.
			require.NoError(t, s.pm.syncSidecar(t.Context()))
			last := s.fake.lastConfigure(t)
			assert.Equal(t, int64(4), last.GetRevision())
			assert.True(t, proto.Equal(&pb.ConfigureRequest{Repos: kept}, &pb.ConfigureRequest{Repos: last.GetRepos()}), "sent: %v", last.GetRepos())
		})
	}
}

// Without such a list the sidecar stays unconfigured: the copy is never sent
// under the higher revision. The pass fails with an error that names both
// revisions and what to do, unless the table can be read and holds a revision
// the sidecar accepts.
func TestSyncSidecar_SidecarThatHoldsNoListAndRefusesTheCopy(t *testing.T) {
	t.Run("no database: an error that says how to recover", func(t *testing.T) {
		s, _ := newSyncFixture(t, 0, false, 2)
		floorFake(s, 4, nil)
		err := s.pm.syncSidecar(t.Context())
		require.ErrorIs(t, err, errSidecarHoldsNoList)
		assert.ErrorContains(t, err, "the copy is at revision 2 and the sidecar once held revision 4")
		assert.ErrorContains(t, err, "generations.json.bad*")
		require.Equal(t, 1, s.fake.configureCount())
		assert.Equal(t, int64(2), s.fake.lastConfigure(t).GetRevision(), "the copy is not sent under another revision")
	})

	t.Run("a standby whose table trails too: the same error", func(t *testing.T) {
		s, _ := newSyncFixture(t, 0, false, 2)
		floorFake(s, 4, nil)
		primaryMock(s, "t")
		tableMock(s, 2)
		require.ErrorIs(t, s.pm.syncSidecar(t.Context()), errSidecarHoldsNoList)
	})

	t.Run("a table at the sidecar's revision configures it", func(t *testing.T) {
		s, _ := newSyncFixture(t, 0, false, 2)
		floorFake(s, 4, nil)
		primaryMock(s, "t")
		tableMock(s, 4)
		require.NoError(t, s.pm.syncSidecar(t.Context()))
		assert.Equal(t, int64(4), s.fake.lastConfigure(t).GetRevision())
	})
}

func TestStartupRevokesOldWALIdentityWhenControlUnavailable(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/current")
	f := newSidecarStartup(t, loc, loc)
	pm := f.pm
	pm.config.WALCommandWrappers = true
	pm.skipSidecarSync = true
	pm.sidecar.configureTimeout = time.Millisecond
	pm.sidecar.configureRetry = time.Millisecond
	f.fake.statusErr = errors.New("control unavailable")
	file := filepath.Join(f.poolerDir, backup.WALIdentityFile)
	prior := backup.SidecarWALIdentity("", "oldlocation", "stillrunning") + "\n" + pm.config.PgBackRestWALSocket
	require.NoError(t, os.WriteFile(file, []byte(prior), 0o600))
	pm.loadShardConfigFromGlobalTopo()
	require.Equal(t, ManagerStateReady, pm.GetState())
	require.NoFileExists(t, file)
}

func TestSidecarSocketReplacementWakesReconciliation(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/current")
	f := newSidecarStartup(t, loc, loc)
	pm := f.pm
	pm.skipSidecarSync = true
	f.fake.status.InstanceId = "old"
	f.fake.status.Configured = true
	pm.loadShardConfigFromGlobalTopo()
	require.Equal(t, ManagerStateReady, pm.GetState())

	// The periodic sync cannot make this test pass. Wait until the first pass
	// has called Status, which only happens after the directory watch is armed.
	pm.sidecar.syncInterval = time.Minute
	first := make(chan struct{}, 1)
	f.fake.statusHook = func() {
		select {
		case first <- struct{}{}:
		default:
		}
	}
	go pm.runSidecarSync()
	select {
	case <-first:
	case <-time.After(3 * time.Second):
		t.Fatal("initial sidecar reconciliation did not run")
	}
	socket := pm.config.PgBackRestControlSocket
	require.NoError(t, os.Remove(socket))
	l, err := net.Listen("unix", socket)
	require.NoError(t, err)
	peer := &fakeSidecarServer{status: &pb.StatusResponse{
		InstanceId:          "new",
		LocationFingerprint: backupLocationFingerprint(loc),
		Configured:          true,
	}}
	_, handler := pgbackrestdserviceconnect.NewPgBackRestdHandler(peer)
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	t.Cleanup(func() { _ = srv.Close() })
	go func() { _ = srv.Serve(l) }()
	want := backup.SidecarWALIdentity("", backupLocationFingerprint(loc), "new") + "\n" + pm.config.PgBackRestWALSocket
	require.Eventually(t, func() bool {
		got, err := os.ReadFile(filepath.Join(f.poolerDir, backup.WALIdentityFile))
		return err == nil && string(got) == want
	}, 3*time.Second, 20*time.Millisecond)
}

func TestSyncSidecarRevokesAuthorizationWhenPeerSwitchesDuringAdoption(t *testing.T) {
	locA, locB := caLocations()
	s := newSidecarStartup(t, locA, locA)
	s.pm.skipSidecarSync = true
	s.pm.loadShardConfigFromGlobalTopo()
	require.Equal(t, ManagerStateReady, s.pm.GetState())
	identity := filepath.Join(s.poolerDir, backup.WALIdentityFile)
	require.FileExists(t, identity)
	setTopologyLocation(t, s, locB)
	restartFakeSidecar(s, locB)
	calls := 0
	s.fake.statusHook = func() {
		calls++
		if calls == 3 {
			s.fake.mu.Lock()
			defer s.fake.mu.Unlock()
			s.fake.status.InstanceId = "unexpected-instance"
			s.fake.status.LocationFingerprint = backupLocationFingerprint(locA)
		}
	}
	require.ErrorContains(t, s.pm.syncSidecar(t.Context()), "WAL identity differs")
	require.NoFileExists(t, identity)
}

func TestSyncSidecarRepairsHeldWALWithoutSQL(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		copyRev                int64
		mismatched, unverified bool
		want                   int
	}{
		{name: "matching PVC while SQL is unavailable", copyRev: 5, want: 1},
		{name: "missing PVC"},
		{name: "older PVC", copyRev: 4},
		{name: "newer PVC", copyRev: 6},
		{name: "same revision different mapping", copyRev: 5, mismatched: true},
		{name: "unverified sidecar", copyRev: 5, unverified: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := newSyncFixture(t, 5, true, tc.copyRev)
			s.fake.status.Repos = []*pb.RepoGeneration{{Generation: 1, RepoNumber: 1}}
			s.fake.status.WalAuthorizationMissing = true
			if !tc.unverified {
				scope, loc := s.fake.status.GetRepositoryScope(), s.fake.status.GetLocationFingerprint()
				s.pm.sidecar.expectScope.Store(&scope)
				s.pm.sidecar.expectLocation.Store(&loc)
			}
			if tc.mismatched {
				s.fake.status.Repos[0].Generation = 2
			}
			// The query fixture has no pg_is_in_recovery response, like PostgreSQL
			// waiting on archive recovery before it can answer SQL.
			for range 3 {
				require.NoError(t, s.pm.syncSidecar(t.Context()))
			}
			require.Equal(t, tc.want, s.fake.configureCount())
			if tc.want != 0 {
				req := s.fake.lastConfigure(t)
				require.Equal(t, s.fake.status.GetInstanceId(), req.GetExpectedInstanceId())
				require.Equal(t, int64(5), req.GetRevision())
				require.Zero(t, req.GetWalSegmentSizeBytes())
				require.False(t, s.fake.status.GetWalAuthorizationMissing())
			}
		})
	}
}

func TestSyncSidecarRetiredKeyAllowsOnlyRevalidatedSQLHandoff(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		sqlRev                       int
		changedPeer, ordinaryFailure bool
		wantHandoff                  bool
	}{
		{name: "newer SQL mapping supersedes retired held key", sqlRev: 6, wantHandoff: true},
		{name: "SQL unavailable"},
		{name: "SQL is not newer", sqlRev: 5},
		{name: "peer replaced", sqlRev: 6, changedPeer: true},
		{name: "unclassified precondition failure", sqlRev: 6, ordinaryFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := newSyncFixture(t, 5, true, 0)
			f, pm := s.fake, s.pm
			f.status.Repos = []*pb.RepoGeneration{{Generation: 2, RepoNumber: 1}}
			f.status.WalAuthorizationMissing = true
			scope, loc, id := f.status.GetRepositoryScope(), f.status.GetLocationFingerprint(), f.status.GetInstanceId()
			pm.sidecar.expectScope.Store(&scope)
			pm.sidecar.expectLocation.Store(&loc)
			require.NoError(t, pm.writeGenerationsCopy(5, []RepoGeneration{{Generation: 2, RepoNumber: 1}}))
			if tc.sqlRev != 0 {
				primaryMock(s, "f")
				tableMock(s, tc.sqlRev)
			}
			attempts := make(chan string, 2)
			f.configureFailure = func(req *connect.Request[pb.ConfigureRequest]) error {
				if req.Msg.GetExpectedInstanceId() != "" {
					attempts <- req.Msg.GetExpectedInstanceId()
					if tc.changedPeer {
						f.mu.Lock()
						f.status.InstanceId = "replacement"
						f.mu.Unlock()
					}
					err := connect.NewError(connect.CodeFailedPrecondition, errors.New("held cipher generation is absent"))
					if !tc.ordinaryFailure {
						err.Meta().Set(backup.ConfigureMissingCipherKey, "2")
					}
					return err
				}
				attempts <- req.Header().Get(backup.ConfigurePeerInstance)
				return nil
			}
			err := pm.syncSidecar(t.Context())
			require.Equal(t, id, <-attempts)
			if tc.wantHandoff {
				require.NoError(t, err)
				require.Equal(t, id, <-attempts)
				require.Equal(t, int64(6), f.lastConfigure(t).GetRevision())
				require.Equal(t, uint32(1), f.lastConfigure(t).GetRepos()[0].GetGeneration())
			} else {
				require.ErrorContains(t, err, "held cipher generation is absent")
				require.Zero(t, f.configureCount())
			}
		})
	}
}
