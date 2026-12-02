// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build linux

package pgbackrestd

import (
	"bytes"
	"context"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"

	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	rpc "github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
	"github.com/multigres/multigres/go/tools/executil"
)

// Run with check_pid1.sh. The daemon is the actual container entrypoint, before
// any certificates, PostgreSQL cluster, or repository exist.
func TestRealCommandsAsPID1(t *testing.T) {
	if os.Getenv("TEST_PGBACKREST_PID1") != "1" {
		t.Skip("run check_pid1.sh for the Linux container gate")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	const root = "/tmp/w2"
	c := Config{
		WALSegmentSizeBytes: 16 << 20,
		StateDir:            root + "/state", ControlSocket: root + "/control/socket", WALSocket: root + "/wal/socket",
		PGPasswordFile: root + "/password", PGData: root + "/pg", PGSocketDir: root, PGPort: 5432, PGUser: "postgres", TLSCertDir: root + "/cert", LocationType: LocationFilesystem,
		FSRepoPath: root + "/repo", TableGroup: "app", TableGroupID: 99, Shard: "0-80",
	}
	api := rpc.NewPgBackRestdClient(unixHTTP(t, c.ControlSocket), "http://pgbackrestd")
	run := func(bin string, args ...string) []byte {
		t.Helper()
		out, err := executil.Command(ctx, bin, args...).CombinedOutput()
		require.NoError(t, err, "%s: %s", bin, out)
		return out
	}
	status := func() *pb.StatusResponse {
		t.Helper()
		r, err := api.Status(ctx, connect.NewRequest(&pb.StatusRequest{}))
		require.NoError(t, err)
		return r.Msg
	}
	require.Contains(t, string(run("ps", "-p", "1", "-o", "args=")), "/fixture/pgbackrestd serve")
	run("/fixture/pgbackrestd", "health", "--control-socket="+c.ControlSocket)
	require.False(t, status().Configured)
	require.False(t, status().ServerUp)
	require.NoDirExists(t, c.FSRepoPath)
	require.Equal(t, []string{"cannot read postgres password file (--pg-password-file)"}, status().ConfigurationErrors)
	t.Log("PID 1 is pgbackrestd; health succeeded with no TLS server, stanza or repo")
	require.NoError(t, os.MkdirAll(c.TLSCertDir, 0o700))
	run("openssl", "req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=pgbackrest",
		"-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1", "-keyout", c.TLSCertDir+"/pgbackrest.key", "-out", c.TLSCertDir+"/pgbackrest.crt")
	require.NoError(t, os.Chmod(c.TLSCertDir+"/pgbackrest.key", 0o600))
	crt, err := os.ReadFile(c.TLSCertDir + "/pgbackrest.crt")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(c.TLSCertDir+"/ca.crt", crt, 0o600))
	require.False(t, status().ServerUp, "valid TLS files alone cannot start inbound workers")
	require.NoFileExists(t, c.stateSub(filePgpass))
	require.NoError(t, os.WriteFile(c.PGPasswordFile, []byte("test-only-password\n"), 0o600))
	require.Eventually(t, func() bool { return status().ServerUp }, 10*time.Second, 100*time.Millisecond)
	require.Empty(t, status().ConfigurationErrors)
	require.FileExists(t, c.stateSub(filePgpass), "supervisor must recover without a local Run")
	t.Setenv("PGPASSFILE", c.stateSub(filePgpass))
	for _, table := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		data, err := os.ReadFile(table)
		require.NoError(t, err)
		for line := range strings.SplitSeq(string(data), "\n") {
			f := strings.Fields(line)
			// Docker's bridge DNS stub is not owned by the tested process.
			if len(f) > 3 && f[3] == "0A" && !strings.HasPrefix(f[1], "0B00007F:") {
				require.True(t, strings.HasSuffix(f[1], ":20F0"), "unexpected TCP listener: %s", f[1])
			}
		}
	}
	configureFixture(t, c, api)
	run("initdb", "-D", c.PGData, "-A", "scram-sha-256", "--pwfile="+c.PGPasswordFile, "-U", "postgres", "--no-locale")
	pgbr := func(args ...string) []byte {
		return run("/usr/bin/pgbackrest", append([]string{"--stanza=" + Stanza, "--config=" + c.stateSub(fileClientConf)}, args...)...)
	}
	pgbr("--no-online", "stanza-create")
	preflight := func(command pb.Command) (int32, error) { return runRPC(ctx, api, &pb.RunRequest{Command: command}) }
	n, err := preflight(pb.Command_COMMAND_STANZA_DELETE)
	require.NoError(t, err)
	require.Zero(t, n)
	pgbr("--no-online", "stanza-create")
	spool := c.stateSub(dirSpool + "/archive/" + Stanza + "/out")
	require.NoError(t, os.MkdirAll(spool, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(spool, "stale.ok"), nil, 0o600))
	n, err = preflight(pb.Command_COMMAND_ARCHIVE_SPOOL_RESET)
	require.NoError(t, err)
	require.Zero(t, n)
	require.NoDirExists(t, spool)
	t.Log("empty stanza delete and archive spool reset completed")
	wal := unixHTTP(t, c.WALSocket)
	httpWAL := func(method, name string) (int, []byte, error) {
		r, e := http.NewRequestWithContext(ctx, method, "http://pgbackrestd/wal/"+name, nil)
		if e != nil {
			return 0, nil, e
		}
		resp, e := wal.Do(r)
		if e != nil {
			return 0, nil, e
		}
		defer resp.Body.Close()
		b, e := io.ReadAll(resp.Body)
		return resp.StatusCode, b, e
	}
	initial := "000000010000000000000001"
	path := filepath.Join(c.PGData, "pg_wal", initial)
	require.FileExists(t, path)
	// Queue a real segment before starting postgres. Sample process metadata
	// while the detached worker writes the archive.
	expected, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(c.PGData, "pg_wal", "archive_status", initial+".ready"), nil, 0o600))
	async := make(chan int, 1)
	go func() {
		for ctx.Err() == nil {
			out, _ := executil.Command(ctx, "ps", "-ww", "-axo", "pid=,ppid=,args=").Output()
			for line := range strings.SplitSeq(string(out), "\n") {
				f := strings.Fields(line)
				if len(f) > 3 && f[1] == "1" && f[2] == "/usr/bin/pgbackrest" && strings.Contains(line, " archive-push:async ") {
					pid, _ := strconv.Atoi(f[0])
					async <- pid
					return
				}
			}
		}
	}()
	code, _, err := httpWAL(http.MethodPost, initial)
	require.NoError(t, err)
	require.Equal(t, 200, code)
	select {
	case pid := <-async:
		require.Eventually(t, func() bool { _, err := os.Stat(fmt.Sprintf("/proc/%d", pid)); return os.IsNotExist(err) }, 5*time.Second, 10*time.Millisecond)
		t.Logf("real archive-push worker PID %d adopted by PID 1 and reaped", pid)
	case <-time.After(2 * time.Second):
		t.Fatal("did not observe a detached archive-push worker reparented to PID 1")
	}
	code, data, err := httpWAL(http.MethodGet, initial)
	require.NoError(t, err)
	require.Equal(t, 200, code)
	require.True(t, string(expected) == string(data), "archived WAL differs from the source")
	code, _, err = httpWAL(http.MethodGet, "0000000100000000000000FF")
	require.NoError(t, err)
	require.Equal(t, 404, code, "normal pgBackRest exit 1 must survive Cmd.Wait while PID 1 reaps orphans")
	// PostgreSQL uses pgBackRest for the test cluster's subsequent WAL switches.
	ops := fmt.Sprintf("-k %s -p 5432 -c archive_mode=on -c 'archive_command=/usr/bin/pgbackrest --stanza=%s --config=%s archive-push %%p'", root, Stanza, c.stateSub(fileClientConf))
	run("pg_ctl", "-D", c.PGData, "-l", root+"/postgres.log", "-o", ops, "-w", "start")
	t.Cleanup(func() { _ = exec.Command("pg_ctl", "-D", c.PGData, "-m", "immediate", "stop").Run() })
	runCmd := func(command pb.Command, args ...string) {
		t.Helper()
		code, err := runRPC(ctx, api, &pb.RunRequest{Command: command, Args: args})
		require.NoError(t, err)
		require.Zero(t, code, "%s", command)
		t.Logf("%s terminal exit %d", command, code)
	}
	runCmd(pb.Command_COMMAND_CHECK)
	runCmd(pb.Command_COMMAND_BACKUP, "--type=full")
	testStandbyCancellation(t, ctx, c, runCmd)
	_, err = preflight(pb.Command_COMMAND_STANZA_DELETE)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
	runCmd(pb.Command_COMMAND_VERIFY)
	runCmd(pb.Command_COMMAND_REPO_LS, "--output=json")
	run("pg_ctl", "-D", c.PGData, "-m", "fast", "-w", "stop")
	require.NoError(t, os.Rename(c.PGData, c.PGData+"-original"))
	require.Eventually(t, func() bool { return status().ServerUp }, 10*time.Second, 50*time.Millisecond)
	id := status().NextRestoreId
	result, err := runRPC(ctx, api, &pb.RunRequest{Command: pb.Command_COMMAND_RESTORE, RestoreId: id, Args: []string{"--type=standby"}})
	require.NoError(t, err)
	require.Zero(t, result)
	require.FileExists(t, filepath.Join(c.PGData, "PG_VERSION"))
	require.Equal(t, id, status().LastSettledRestoreId)
	require.Equal(t, pb.RestoreOutcome_RESTORE_OUTCOME_SUCCEEDED, status().LastRestoreOutcome)
	require.Eventually(t, func() bool { return status().ServerUp }, 10*time.Second, 50*time.Millisecond)
	t.Log("restore completed from a running TLS server and TLS resumed")
}

func testStandbyCancellation(t *testing.T, ctx context.Context, primary Config, primaryRun func(pb.Command, ...string)) {
	t.Helper()
	c, dir := fixture(t)
	c.PGUser, c.PGPort, c.PGSocketDir = "postgres", 55432, dir
	c.PGPasswordFile = primary.PGPasswordFile
	c.FSRepoPath, c.TLSCertDir, c.TableGroup, c.TableGroupID, c.Shard = primary.FSRepoPath, primary.TLSCertDir, primary.TableGroup, primary.TableGroupID, primary.Shard
	c.PeerPGDataByPort = map[int]string{ServerPort: primary.PGData}
	run := func(name string, args ...string) string {
		t.Helper()
		out, err := executil.Command(ctx, name, args...).CombinedOutput()
		require.NoError(t, err, "%s: %s", name, out)
		return string(out)
	}
	run("pg_basebackup", "-h", primary.PGSocketDir, "-U", "postgres", "-D", c.PGData, "-R", "-X", "stream")
	run("pg_ctl", "-D", c.PGData, "-l", dir+"/standby.log", "-o", fmt.Sprintf("-k %s -p %d -c archive_mode=off", dir, c.PGPort), "-w", "start")
	t.Cleanup(func() { _ = exec.Command("pg_ctl", "-D", c.PGData, "-m", "immediate", "stop").Run() })
	api, stop := boot(t, c, "/usr/bin/pgbackrest")
	defer stop()
	configureFixture(t, c, api)
	sql := func(query string) string {
		return run("psql", "-h", dir, "-p", strconv.Itoa(c.PGPort), "-U", "postgres", "-Atc", query)
	}
	require.Equal(t, "t\n", sql("select pg_is_in_recovery()"))
	args := &pb.RunRequest{Command: pb.Command_COMMAND_BACKUP, Args: []string{"--type=full", "--pg2-host=localhost", "--pg2-host-port=8432"}}
	code, err := runRPC(ctx, api, args)
	require.NoError(t, err)
	require.Zero(t, code, "standby backup through the primary TLS peer recovered from missing pgpass")
	t.Log("inbound standby backup via recovered SCRAM pgpass succeeded")
	_ = sql("select pg_wal_replay_pause()")
	backupCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := runRPC(backupCtx, api, args); result <- err }()
	// Require both the backup lock and a live TLS child before cancellation.
	require.Eventually(t, func() bool {
		locks, _ := filepath.Glob(c.stateSub(dirLock) + "/*-backup*.lock")
		if len(locks) == 0 {
			return false
		}
		out := run("ps", "-ww", "-axo", "pid=,ppid=,args=")
		var pid string
		for line := range strings.SplitSeq(out, "\n") {
			if strings.Contains(line, "--config="+primary.stateSub(fileServerConf)+" server") {
				fields := strings.Fields(line)
				if len(fields) > 3 && fields[2] == "/usr/bin/pgbackrest" {
					pid = fields[0]
					break
				}
			}
		}
		if pid == "" {
			return false
		}
		for line := range strings.SplitSeq(out, "\n") {
			fields := strings.Fields(line)
			if len(fields) > 3 && fields[1] == pid && fields[2] == "/usr/bin/pgbackrest" {
				return true
			}
		}
		return false
	}, 10*time.Second, 20*time.Millisecond)
	cancel()
	require.Equal(t, connect.CodeCanceled, connect.CodeOf(<-result))
	primaryRun(pb.Command_COMMAND_BACKUP, "--type=full")
	// Use a context independent of the cancelled transport when checking settlement.
	require.Eventually(t, func() bool {
		reply, err := api.Status(ctx, connect.NewRequest(&pb.StatusRequest{}))
		return err == nil && len(reply.Msg.GetActiveCommands()) == 0
	}, 5*time.Second, 20*time.Millisecond)
	_ = sql("select pg_wal_replay_resume()")
	code, err = runRPC(ctx, api, args)
	require.NoError(t, err)
	require.Zero(t, code, "subsequent backup on the cancelled command's local lock")
	t.Log("cancelled standby backup with a live local lock and TLS peer worker; immediate former-peer backup exited 0")
}

func TestRealS3CARecovery(t *testing.T) {
	if os.Getenv("TEST_PGBACKREST_PID1") != "1" {
		t.Skip("run check_pid1.sh for the Linux S3 gate")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	c, dir := fixture(t)
	c.PGUser, c.PGPort, c.PGSocketDir = "postgres", 55434, dir
	c.LocationType, c.S3Bucket, c.S3Region = LocationS3, "sidecar-ca-proof", "us-east-1"
	// Terminate TLS in Go so pgBackRest gets a TLS close-notify. Moto's
	// Werkzeug development server closes some successful PUTs without it.
	backend, err := url.Parse("http://s3-fixture:5000")
	require.NoError(t, err)
	proxy := httptest.NewTLSServer(httputil.NewSingleHostReverseProxy(backend))
	t.Cleanup(proxy.Close)
	c.S3Endpoint, c.S3CredSource = proxy.URL, CredStatic
	c.S3StaticKeyDir, c.S3CAFile, c.DataVolume = dir, filepath.Join(dir, "recovered-ca.pem"), c.PGData
	const access, secret = "fixture-access", "fixture-secret"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "AWS_ACCESS_KEY_ID"), []byte(access), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "AWS_SECRET_ACCESS_KEY"), []byte(secret), 0o600))
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: proxy.Certificate().Raw})
	fixtureCA := filepath.Join(dir, "fixture-ca.pem")
	require.NoError(t, os.WriteFile(fixtureCA, ca, 0o600))
	s3client := s3.New(s3.Options{
		Region: c.S3Region, BaseEndpoint: aws.String(c.S3Endpoint), UsePathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider(access, secret, ""),
		HTTPClient:  proxy.Client(),
	})
	require.Eventually(t, func() bool {
		_, err := s3client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(c.S3Bucket)})
		return err == nil
	}, 10*time.Second, 100*time.Millisecond)
	api, _ := boot(t, c, "/usr/bin/pgbackrest")
	run := func(name string, args ...string) {
		t.Helper()
		command := executil.Command(ctx, name, args...).AddEnv(
			"PGBACKREST_REPO1_S3_KEY="+access, "PGBACKREST_REPO1_S3_KEY_SECRET="+secret,
		)
		out, err := command.CombinedOutput()
		require.NoError(t, err, "%s: %s", name, out)
	}
	run("/fixture/pgbackrestd", "health", "--control-socket="+c.ControlSocket)
	configureFixture(t, c, api)
	run("initdb", "-D", c.PGData, "-A", "trust", "-U", "postgres", "--no-locale")
	run("/usr/bin/pgbackrest", "--stanza="+Stanza, "--config="+c.stateSub(fileClientConf), "--repo1-storage-ca-file="+fixtureCA, "--io-timeout=5", "--log-level-console=detail", "--no-online", "stanza-create")
	opts := fmt.Sprintf("-k %s -p %d -c listen_addresses= -c archive_mode=on -c 'archive_command=/usr/bin/pgbackrest --stanza=%s --config=%s archive-push %%p'", dir, c.PGPort, Stanza, c.stateSub(fileClientConf))
	run("pg_ctl", "-D", c.PGData, "-l", dir+"/postgres.log", "-o", opts, "-w", "start")
	t.Cleanup(func() { _ = exec.Command("pg_ctl", "-D", c.PGData, "-m", "immediate", "stop").Run() })
	backup := func() (int32, error) {
		return runRPC(ctx, api, &pb.RunRequest{Command: pb.Command_COMMAND_BACKUP, Args: []string{"--type=full"}})
	}
	status := func() *pb.StatusResponse {
		t.Helper()
		reply, err := api.Status(ctx, connect.NewRequest(&pb.StatusRequest{}))
		require.NoError(t, err)
		return reply.Msg
	}
	require.Equal(t, []string{"cannot resolve --s3-ca-file"}, status().ConfigurationErrors)
	_, err = backup()
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.ErrorContains(t, err, "--s3-ca-file")
	require.NoError(t, os.WriteFile(c.S3CAFile, ca, 0o600))
	code, err := backup()
	require.NoError(t, err)
	require.Zero(t, code, "the first retry must complete a real S3 backup")
	require.Empty(t, status().ConfigurationErrors)
	key := filepath.Join(dir, "AWS_SECRET_ACCESS_KEY")
	require.NoError(t, os.Remove(key))
	require.Len(t, status().ConfigurationErrors, 1)
	require.Contains(t, status().ConfigurationErrors[0], "AWS_SECRET_ACCESS_KEY")
	_, err = backup()
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.ErrorContains(t, err, "AWS_SECRET_ACCESS_KEY")
	require.NoError(t, os.WriteFile(key, []byte(secret), 0o600))
	code, err = backup()
	require.NoError(t, err)
	require.Zero(t, code)
	t.Log("real TLS S3 backup recovered from missing CA and credentials without daemon restart")
}

func TestRealSidecarTelemetry(t *testing.T) {
	if os.Getenv("TEST_PGBACKREST_PID1") != "1" {
		t.Skip("run check_pid1.sh for the Linux telemetry gate")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:9464")
	require.NoError(t, err, "the PID 1 daemon must leave the default Prometheus port free")
	defer listener.Close()
	launch := func(exporter string, env ...string) {
		t.Helper()
		c, _ := fixture(t)
		//nolint:gocritic // Preserve immediate SIGKILL on test context cancellation so cleanup only waits for reaping.
		cmd := exec.CommandContext(t.Context(), "/fixture/pgbackrestd", "serve", "--state-dir="+c.StateDir, "--wal-socket="+c.WALSocket,
			"--control-socket="+c.ControlSocket, "--pgdata="+c.PGData, "--pg-socket-dir="+c.PGSocketDir, "--pg-user=postgres",
			"--tls-cert-dir="+c.TLSCertDir, "--location-type=filesystem", "--fs-repo-path="+c.FSRepoPath,
			"--wal-segment-size-bytes="+strconv.FormatUint(uint64(c.WALSegmentSizeBytes), 10), "--table-group="+c.TableGroup, "--shard="+c.Shard, "--server-port="+strconv.Itoa(c.ServerPort))
		cmd.Env = append(os.Environ(), "OTEL_METRICS_EXPORTER="+exporter, "OTEL_TRACES_EXPORTER=none", "OTEL_EXPORTER_PROMETHEUS_PORT=9464")
		cmd.Env = append(cmd.Env, env...)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		require.NoError(t, cmd.Start())
		t.Cleanup(func() { _ = cmd.Wait() })
		require.Eventually(t, func() bool {
			return executil.Command(t.Context(), "/fixture/pgbackrestd", "health", "--control-socket="+c.ControlSocket).Run() == nil
		}, 5*time.Second, 50*time.Millisecond)
	}
	launch("prometheus")
	t.Log("control probe succeeded with the requested Prometheus port occupied")
	received := make(chan struct{}, 1)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err == nil && r.URL.Path == "/v1/metrics" && bytes.Contains(data, []byte("pgbackrest.server.up")) {
			select {
			case received <- struct{}{}:
			default:
			}
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	t.Cleanup(collector.Close)
	launch("otlp", "OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf", "OTEL_EXPORTER_OTLP_ENDPOINT="+collector.URL, "OTEL_METRIC_EXPORT_INTERVAL=100")
	select {
	case <-received:
		t.Log("outbound OTLP carries pgbackrest.server.up")
	case <-time.After(5 * time.Second):
		t.Fatal("no outbound OTLP gauge")
	}
}
