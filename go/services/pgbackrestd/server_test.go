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

package pgbackrestd

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	rpc "github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
	"github.com/multigres/multigres/go/tools/executil"
	"github.com/multigres/multigres/go/tools/testpoll"
)

func fixture(t *testing.T) (Config, string) {
	t.Helper()
	// A short absolute path leaves room for Darwin's sockaddr_un limit.
	dir, err := os.MkdirTemp("/tmp", "pgbr-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	c := testConfig(t)
	c.StateDir = filepath.Join(dir, "state")
	c.WALSocket = filepath.Join(dir, "wal", "wal.sock")
	c.ControlSocket = filepath.Join(dir, "ctl", "control.sock")
	c.PGData = filepath.Join(dir, "pg")
	c.FSRepoPath = filepath.Join(dir, "repo")
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	c.ServerPort = l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())
	return c, dir
}

func unixHTTP(t *testing.T, socket string) *http.Client {
	t.Helper()
	var d net.Dialer
	c := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return d.DialContext(ctx, "unix", socket) }}, Timeout: 10 * time.Second}
	t.Cleanup(c.CloseIdleConnections)
	return c
}

func boot(t *testing.T, c Config, bin string, beforeAdmit ...func()) (rpc.PgBackRestdClient, func()) {
	t.Helper()
	s, err := New(c, slog.Default())
	require.NoError(t, err)
	s.bin, s.retry = bin, time.Millisecond
	if len(beforeAdmit) != 0 {
		s.beforeAdmit = beforeAdmit[0]
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := s.Serve(ctx); err != nil {
			t.Error(err)
		}
	}()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	rpcClient := rpc.NewPgBackRestdClient(unixHTTP(t, c.ControlSocket), "http://pgbackrestd")
	require.Eventually(t, func() bool {
		_, err := rpcClient.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	return rpcClient, stop
}

func configureFixture(t *testing.T, c Config, api rpc.PgBackRestdClient) {
	t.Helper()
	loc, err := c.backupConfig()
	require.NoError(t, err)
	reply, err := api.Configure(t.Context(), connect.NewRequest(&pb.ConfigureRequest{LocationFingerprint: loc.LocationFingerprint().Hash(), WalSegmentSizeBytes: 16 << 20}))
	require.NoError(t, err)
	require.True(t, reply.Msg.GetAccepted())
}

func runRPC(ctx context.Context, c rpc.PgBackRestdClient, r *pb.RunRequest) (int32, error) {
	stream, err := c.Run(ctx, connect.NewRequest(r))
	if err != nil {
		return -1, err
	}
	defer stream.Close()
	code := int32(-1)
	for stream.Receive() {
		if exit, ok := stream.Msg().Chunk.(*pb.RunOutput_ExitCode); ok {
			code = exit.ExitCode
		}
	}
	return code, stream.Err()
}

func stub(t *testing.T, dir, body string) string {
	t.Helper()
	bin := filepath.Join(dir, "pgbackrest")
	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\nset -eu\n"+body), 0o700))
	return bin
}

func TestServeLocksDataDirectoryBeforePrepare(t *testing.T) {
	c, dir := fixture(t)
	bin := stub(t, dir, "exit 0\n")
	_, stop := boot(t, c, bin)
	lockPath := filepath.Join(dir, ".pgbackrestd.lock")
	lockInfo, err := os.Stat(lockPath)
	require.NoError(t, err)

	other := c
	other.StateDir = filepath.Join(dir, "other-state")
	other.WALSocket = filepath.Join(dir, "other-wal", "wal.sock")
	other.ControlSocket = filepath.Join(dir, "other-ctl", "control.sock")
	for _, cfg := range []Config{c, other} {
		workingFile := cfg.stateSub("restore/lock/in-progress")
		require.NoError(t, os.MkdirAll(filepath.Dir(workingFile), 0o700))
		require.NoError(t, os.WriteFile(workingFile, nil, 0o600))
		contender, err := New(cfg, slog.Default())
		require.NoError(t, err)
		contender.bin = bin
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err = contender.Serve(ctx)
		cancel()
		require.ErrorContains(t, err, "another pgbackrestd holds lock")
		require.ErrorContains(t, err, lockPath)
		require.FileExists(t, workingFile)
	}

	stop()
	afterStop, err := os.Stat(lockPath)
	require.NoError(t, err)
	require.True(t, os.SameFile(lockInfo, afterStop))
	boot(t, other, bin)
	require.NoFileExists(t, other.stateSub("restore/lock/in-progress"))
}

func TestUnixWALRoutesAndRetry(t *testing.T) {
	c, dir := fixture(t)
	bin := stub(t, dir, `while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 version) echo 'pgBackRest stub';;
 archive-push)
   test "$2" = "$HOME/../pg/pg_wal/000000010000000000000001" || test "$2" = "${HOME%/*}/pg/pg_wal/000000010000000000000001"
   if [ ! -f "$HOME/push" ]; then touch "$HOME/push"; exit 23; fi;;
 archive-get)
   printf 'wal-bytes' > "$3"
   case "$2" in *2) exit 1;; *3) exit 22;; esac;;
 esac
 `)
	api, _ := boot(t, c, bin)
	wal := unixHTTP(t, c.WALSocket)
	control := unixHTTP(t, c.ControlSocket)
	request := func(client *http.Client, method, path string, status int) (http.Header, []byte) {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), method, "http://pgbackrestd"+path, nil)
		require.NoError(t, err)
		resp, err := client.Do(r)
		require.NoError(t, err)
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, status, resp.StatusCode)
		return resp.Header, data
	}
	p := "/wal/00000001000000000000000"
	request(wal, "GET", p+"1", 503)
	request(wal, "POST", p+"1", 503)
	request(wal, "GET", "/wal/invalid", 400)
	request(control, "GET", p+"1", 404)
	request(wal, "POST", rpc.PgBackRestdStatusProcedure, 404)
	for _, path := range []string{c.WALSocket, c.ControlSocket} {
		fi, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o660), fi.Mode().Perm())
	}
	configureFixture(t, c, api)
	request(wal, "POST", p+"1", 502)
	request(wal, "POST", p+"1", 200)
	request(wal, "GET", p+"2", 404)
	request(wal, "GET", p+"3", 502)
	headers, data := request(wal, "GET", p+"1", 200)
	require.Equal(t, "9", headers.Get("Content-Length"))
	require.Equal(t, "wal-bytes", string(data))
	entries, err := os.ReadDir(c.stateSub(dirTmp))
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestRestoreRefusedWhileBackupWaitsForWAL(t *testing.T) {
	c, dir := fixture(t)
	bin := stub(t, dir, `while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 backup)
   touch "$HOME/backup-waiting"
   while [ ! -f "$HOME/archived" ]; do sleep 0.01; done;;
 archive-push) touch "$HOME/archived";;
 esac
 `)
	api, _ := boot(t, c, bin)
	configureFixture(t, c, api)
	status := func() *pb.StatusResponse {
		t.Helper()
		reply, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
		require.NoError(t, err)
		return reply.Msg
	}
	id := status().GetNextRestoreId()
	backupDone := make(chan error, 1)
	go func() {
		code, err := runRPC(t.Context(), api, &pb.RunRequest{Command: pb.Command_COMMAND_BACKUP})
		if err == nil && code != 0 {
			err = fmt.Errorf("backup exited %d", code)
		}
		backupDone <- err
	}()
	require.Eventually(t, func() bool {
		_, err := os.Stat(c.stateSub("backup-waiting"))
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)

	restore := &pb.RunRequest{Command: pb.Command_COMMAND_RESTORE, RestoreId: id}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, err := runRPC(ctx, api, restore)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.ErrorContains(t, err, "repository command in progress")
	state := status()
	require.Equal(t, id, state.GetNextRestoreId())
	require.Empty(t, state.GetRunningRestoreId())
	require.Equal(t, []pb.Command{pb.Command_COMMAND_BACKUP}, state.GetActiveCommands())

	wal := unixHTTP(t, c.WALSocket)
	push, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://pgbackrestd/wal/000000010000000000000001", nil)
	require.NoError(t, err)
	resp, err := wal.Do(push)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)
	select {
	case err := <-backupDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("backup did not finish after archiving WAL")
	}
	code, err := runRPC(t.Context(), api, restore)
	require.NoError(t, err)
	require.Zero(t, code)
	require.Equal(t, id, status().GetLastSettledRestoreId())
}

func TestRestoreDrainsInFlightWAL(t *testing.T) {
	c, dir := fixture(t)
	bin := stub(t, dir, `while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 archive-push)
   touch "$HOME/wal-started"
   while [ ! -f "$HOME/release-wal" ]; do sleep 0.01; done
   touch "$HOME/wal-finished";;
 restore) test -f "$HOME/wal-finished";;
 esac
 `)
	api, _ := boot(t, c, bin)
	configureFixture(t, c, api)
	status, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
	require.NoError(t, err)
	id := status.Msg.GetNextRestoreId()
	wal := unixHTTP(t, c.WALSocket)
	push := func() (int, error) {
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://pgbackrestd/wal/000000010000000000000001", nil)
		if err != nil {
			return 0, err
		}
		resp, err := wal.Do(r)
		if err != nil {
			return 0, err
		}
		return resp.StatusCode, resp.Body.Close()
	}
	walDone := make(chan error, 1)
	go func() {
		code, err := push()
		if err == nil && code != http.StatusOK {
			err = fmt.Errorf("WAL push returned HTTP %d", code)
		}
		walDone <- err
	}()
	require.Eventually(t, func() bool {
		_, err := os.Stat(c.stateSub("wal-started"))
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)

	restoreDone := make(chan error, 1)
	go func() {
		code, err := runRPC(t.Context(), api, &pb.RunRequest{Command: pb.Command_COMMAND_RESTORE, RestoreId: id})
		if err == nil && code != 0 {
			err = fmt.Errorf("restore exited %d", code)
		}
		restoreDone <- err
	}()
	require.Eventually(t, func() bool {
		reply, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
		return err == nil && reply.Msg.GetRunningRestoreId() == id
	}, 5*time.Second, 10*time.Millisecond, "restore must be admitted while WAL is still live")
	code, err := push()
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, code)
	require.NoError(t, os.WriteFile(c.stateSub("release-wal"), nil, 0o600))
	for _, done := range []<-chan error{walDone, restoreDone} {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("WAL and restore did not finish after releasing WAL")
		}
	}
}

func TestExclusiveCleanupRetriesStart(t *testing.T) {
	c, dir := fixture(t)
	// Every start after the exclusive command's first one fails until the
	// allow file exists; archive-push fails while the stop file exists.
	bin := stub(t, dir, `while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 start)
   n=$(($(cat "$HOME/starts" 2>/dev/null || echo 0) + 1)); echo "$n" > "$HOME/starts"
   if [ "$n" -ge 3 ] && [ ! -f "$HOME/allow" ]; then exit 1; fi
   rm -f "$HOME/stop";;
 stop) touch "$HOME/stop";;
 archive-push) test ! -f "$HOME/stop";;
 esac
 `)
	api, _ := boot(t, c, bin)
	configureFixture(t, c, api)
	_, err := runRPC(t.Context(), api, &pb.RunRequest{Command: pb.Command_COMMAND_ARCHIVE_SPOOL_RESET})
	require.Equal(t, connect.CodeInternal, connect.CodeOf(err))
	wal := unixHTTP(t, c.WALSocket)
	push := func() int {
		r, err := http.NewRequestWithContext(t.Context(), "POST", "http://pgbackrestd/wal/000000010000000000000001", nil)
		require.NoError(t, err)
		resp, err := wal.Do(r)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		return resp.StatusCode
	}
	status, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
	require.NoError(t, err)
	require.Len(t, status.Msg.ConfigurationErrors, 1)
	require.Contains(t, status.Msg.ConfigurationErrors[0], "archiving is stopped")
	require.Equal(t, http.StatusBadGateway, push())
	require.NoError(t, os.WriteFile(filepath.Join(c.StateDir, "allow"), nil, 0o600))
	require.Eventually(t, func() bool {
		status, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
		require.NoError(t, err)
		return len(status.Msg.ConfigurationErrors) == 0 && push() == http.StatusOK
	}, 5*time.Second, 10*time.Millisecond)
}

func TestRestoreTicketAbortOrdersAndRestart(t *testing.T) {
	c, dir := fixture(t)
	require.NoError(t, os.MkdirAll(c.PGData, 0o700))
	writeMarker := filepath.Join(c.PGData, "restoring")
	bin := stub(t, dir, fmt.Sprintf(`while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 restore)
   touch %q
   touch "$HOME/restoring"
   if [ ! -f "$HOME/allow-success" ]; then sleep 60; fi;;
 start)
   if [ -f "$HOME/restoring" ] && [ ! -f "$HOME/allow-success" ]; then sleep 0.2; touch "$HOME/unwound"; fi;;
 esac
 `, writeMarker))
	decoded, release := make(chan struct{}, 1), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	api, stop := boot(t, c, bin, func() {
		select {
		case <-release:
			return
		default:
		}
		decoded <- struct{}{}
		<-release
	})
	configureFixture(t, c, api)
	status := func() *pb.StatusResponse {
		v, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
		require.NoError(t, err)
		return v.Msg
	}
	abort := func(id string) error {
		_, err := api.Abort(t.Context(), connect.NewRequest(&pb.AbortRequest{RestoreId: id}))
		return err
	}
	restore := func(id string) (int32, error) {
		return runRPC(t.Context(), api, &pb.RunRequest{Command: pb.Command_COMMAND_RESTORE, RestoreId: id, Args: []string{"--type=standby"}})
	}
	old := status().NextRestoreId
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(abort("")))
	// The Unix handler has decoded Run but has not yet admitted it.
	result := make(chan error, 1)
	go func() { _, err := restore(old); result <- err }()
	select {
	case <-decoded:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not reach admission")
	}
	require.NoError(t, abort(old))
	close(release)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(<-result))
	require.NoFileExists(t, c.stateSub("restoring"))
	require.NoFileExists(t, writeMarker)
	require.Empty(t, status().LastSettledRestoreId)
	id := status().NextRestoreId
	go func() { _, err := restore(id); result <- err }()
	require.Eventually(t, func() bool { _, err := os.Stat(c.stateSub("restoring")); return err == nil }, 4*time.Second, 10*time.Millisecond)
	active := status()
	require.Equal(t, id, active.RunningRestoreId)
	require.Empty(t, active.NextRestoreId)
	require.Equal(t, []pb.Command{pb.Command_COMMAND_RESTORE}, active.ActiveCommands)
	_, err := restore(id)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.NoError(t, abort(old))
	require.Equal(t, id, status().RunningRestoreId)
	require.NoError(t, abort(id))
	require.FileExists(t, c.stateSub("unwound"))
	require.Equal(t, connect.CodeCanceled, connect.CodeOf(<-result))
	require.Equal(t, id, status().LastSettledRestoreId)
	require.Equal(t, pb.RestoreOutcome_RESTORE_OUTCOME_ABORTED, status().LastRestoreOutcome)
	require.NoError(t, abort(id))
	require.NoError(t, os.WriteFile(c.stateSub("allow-success"), nil, 0o600))
	id = status().NextRestoreId
	code, err := restore(id)
	require.NoError(t, err)
	require.Zero(t, code)
	require.Equal(t, id, status().LastSettledRestoreId)
	require.Equal(t, pb.RestoreOutcome_RESTORE_OUTCOME_SUCCEEDED, status().LastRestoreOutcome)
	old = status().NextRestoreId
	require.NoError(t, os.WriteFile(c.stateSub(dirTmp+"/stale"), nil, 0o600))
	require.NoError(t, os.WriteFile(c.stateSub(dirSpool+"/kept"), nil, 0o600))
	stop()
	api, _ = boot(t, c, bin)
	require.False(t, status().Configured)
	require.NoFileExists(t, c.stateSub(dirTmp+"/stale"))
	require.FileExists(t, c.stateSub(dirSpool+"/kept"))
	configureFixture(t, c, api)
	_, err = restore(old)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
}

func TestTLSRetryAndHealth(t *testing.T) {
	if addr := os.Getenv("TEST_PGBACKREST_LISTEN"); addr != "" {
		l, err := net.Listen("tcp", addr)
		require.NoError(t, err)
		defer l.Close()
		for {
			conn, err := l.Accept()
			require.NoError(t, err)
			_ = conn.Close()
		}
	}
	self, err := os.Executable()
	require.NoError(t, err)
	c, dir := fixture(t)
	bin := stub(t, dir, fmt.Sprintf(`while [ "${1#--}" != "$1" ]; do shift; done
 if [ "$1" = server ]; then
   n=0; if [ -f "$HOME/attempts" ]; then n=$(cat "$HOME/attempts"); fi
   echo $((n+1)) > "$HOME/attempts"
   if [ "$n" -lt 6 ]; then
     while [ ! -f "$HOME/observed-$((n+1))" ]; do sleep 0.01; done
     exit 1
   fi
   if [ ! -f "$HOME/recover" ]; then exit 1; fi
   TEST_PGBACKREST_LISTEN=127.0.0.1:%d exec %q -test.run='^TestTLSRetryAndHealth$'
 fi
 `, c.ServerPort, self))
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() { otel.SetMeterProvider(prev); require.NoError(t, provider.Shutdown(context.Background())) })
	gauge := func() int64 {
		t.Helper()
		var collected metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(t.Context(), &collected))
		for _, scope := range collected.ScopeMetrics {
			for _, metric := range scope.Metrics {
				if metric.Name == "pgbackrest.server.up" {
					points := metric.Data.(metricdata.Gauge[int64]).DataPoints
					require.Len(t, points, 1)
					return points[0].Value
				}
			}
		}
		t.Fatal("pgbackrest.server.up not collected")
		return -1
	}
	api, _ := boot(t, c, bin)
	status := func() *pb.StatusResponse {
		r, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
		require.NoError(t, err)
		return r.Msg
	}
	require.False(t, status().Configured)
	require.False(t, status().ServerUp)
	require.Zero(t, gauge())
	for attempt := 1; attempt <= 6; attempt++ {
		require.Eventually(t, func() bool {
			b, _ := os.ReadFile(c.stateSub("attempts"))
			return strings.TrimSpace(string(b)) == strconv.Itoa(attempt)
		}, 5*time.Second, 10*time.Millisecond)
		require.Zero(t, gauge(), "failed TLS start %d", attempt)
		require.NoError(t, os.WriteFile(c.stateSub(fmt.Sprintf("observed-%d", attempt)), nil, 0o600))
	}
	require.NoError(t, os.WriteFile(c.stateSub("recover"), nil, 0o600))
	require.Eventually(t, func() bool { return status().ServerUp }, 5*time.Second, 20*time.Millisecond)
	require.EqualValues(t, 1, gauge())
	require.Equal(t, uint32(c.ServerPort), status().ServerPort)
}

func TestFetchSlotsAndTruncatedCommand(t *testing.T) {
	c, dir := fixture(t)
	bin := stub(t, dir, `while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 archive-get)
   touch "$HOME/$2"
   while [ ! -f "$HOME/release" ]; do sleep 0.02; done
   printf 'wal' > "$3";;
 repo-ls)
   dd if=/dev/zero bs=1048576 count=17 2>/dev/null
   echo 'test diagnostic' >&2;;
 esac
 `)
	api, _ := boot(t, c, bin)
	configureFixture(t, c, api)
	wal := unixHTTP(t, c.WALSocket)
	fetch := func(i int) (int, error) {
		r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("http://pgbackrestd/wal/00000001000000000000000%d", i), nil)
		if err != nil {
			return 0, err
		}
		resp, err := wal.Do(r)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		_, err = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode, err
	}
	type result struct {
		code int
		err  error
	}
	done := make(chan result, 2)
	for i := 1; i <= 2; i++ {
		go func() { code, err := fetch(i); done <- result{code, err} }()
	}
	require.Eventually(t, func() bool {
		m, _ := filepath.Glob(c.stateSub("00000001000000000000000*"))
		return len(m) == 2
	}, 3*time.Second, 10*time.Millisecond)
	code, err := fetch(3)
	require.NoError(t, err)
	require.Equal(t, 503, code)
	require.NoError(t, os.WriteFile(c.stateSub("release"), nil, 0o600))
	for range 2 {
		res := <-done
		require.NoError(t, res.err)
		require.Equal(t, 200, res.code)
	}
	matches, err := filepath.Glob(c.stateSub(dirTmp + "/wal-*"))
	require.NoError(t, err)
	require.Empty(t, matches)
	stream, err := api.Run(t.Context(), connect.NewRequest(&pb.RunRequest{Command: pb.Command_COMMAND_REPO_LS, Args: []string{"--output=json"}}))
	require.NoError(t, err)
	defer stream.Close()
	var bytes int
	var diagnostic strings.Builder
	var terminal *pb.RunOutput
	for stream.Receive() {
		msg := stream.Msg()
		bytes += len(msg.GetStdout())
		_, _ = diagnostic.Write(msg.GetStderr())
		if _, ok := msg.GetChunk().(*pb.RunOutput_ExitCode); ok {
			terminal = msg
		}
	}
	require.NoError(t, stream.Err())
	require.Equal(t, outputLimit, bytes)
	require.Equal(t, "test diagnostic\n", diagnostic.String())
	require.NotNil(t, terminal)
	require.True(t, terminal.GetOutputTruncated())
	require.Zero(t, terminal.GetExitCode())
}

func TestExclusiveDiagnostics(t *testing.T) {
	const helper = "TEST_PGBACKRESTD_EXCLUSIVE_DIAGNOSTICS"
	if os.Getenv(helper) == "1" {
		c, dir := fixture(t)
		bin := stub(t, dir, `while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 restore) echo 'fixture restore stdout'; echo 'fixture restore stderr' >&2; exit 23;;
 esac
 `)
		api, _ := boot(t, c, bin)
		configureFixture(t, c, api)
		status, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
		require.NoError(t, err)
		code, err := runRPC(t.Context(), api, &pb.RunRequest{
			Command: pb.Command_COMMAND_RESTORE, RestoreId: status.Msg.NextRestoreId, Args: []string{"--type=standby"},
		})
		require.NoError(t, err)
		require.EqualValues(t, 23, code)
		return
	}

	bin, err := os.Executable()
	require.NoError(t, err)
	cmd := executil.Command(t.Context(), bin, "-test.run=^TestExclusiveDiagnostics$")
	cmd.Env = append(cmd.Environ(), helper+"=1")
	stdout, err := os.CreateTemp(t.TempDir(), "stdout")
	require.NoError(t, err)
	defer stdout.Close()
	stderr, err := os.CreateTemp(t.TempDir(), "stderr")
	require.NoError(t, err)
	defer stderr.Close()
	cmd.Stdout, cmd.Stderr = stdout, stderr
	runErr := cmd.Run()
	out, err := os.ReadFile(stdout.Name())
	require.NoError(t, err)
	logs, err := os.ReadFile(stderr.Name())
	require.NoError(t, err)
	require.NoError(t, runErr, "stdout: %s\nstderr: %s", out, logs)
	require.Contains(t, string(out), "fixture restore stdout")
	require.Contains(t, string(logs), "fixture restore stderr")
}

func TestRestoreAbnormalLeaderAndUnwind(t *testing.T) {
	c, dir := fixture(t)
	require.NoError(t, os.MkdirAll(c.PGData, 0o700))
	late := filepath.Join(c.PGData, "late-write")
	bin := stub(t, dir, fmt.Sprintf(`while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 restore)
   if [ ! -f "$HOME/clean-exit" ]; then
     (sleep 2; touch %q) &
     echo $$ > "$HOME/group"
     kill -KILL $$
   fi
   if [ -f "$HOME/fail-after" ]; then touch "$HOME/fail-start"; fi;;
 start) if [ -f "$HOME/fail-start" ]; then exit 1; fi;;
 esac
 `, late))
	api, _ := boot(t, c, bin)
	configureFixture(t, c, api)
	status := func() *pb.StatusResponse {
		t.Helper()
		v, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
		require.NoError(t, err)
		return v.Msg
	}
	restore := func(id string) (int32, error) {
		return runRPC(t.Context(), api, &pb.RunRequest{Command: pb.Command_COMMAND_RESTORE, RestoreId: id, Args: []string{"--type=standby"}})
	}
	id := status().NextRestoreId
	code, err := restore(id)
	require.NoError(t, err)
	require.NotZero(t, code)
	_, err = api.Abort(t.Context(), connect.NewRequest(&pb.AbortRequest{RestoreId: id}))
	require.NoError(t, err)
	groupBytes, err := os.ReadFile(c.stateSub("group"))
	require.NoError(t, err)
	group, err := strconv.Atoi(strings.TrimSpace(string(groupBytes)))
	require.NoError(t, err)
	alive, err := processGroups(t.Context(), group, 0)
	require.NoError(t, err)
	require.False(t, alive)
	testpoll.Never(t, func() bool { _, err := os.Stat(late); return err == nil }, 2200*time.Millisecond, 25*time.Millisecond)
	require.Equal(t, id, status().LastSettledRestoreId)
	require.Equal(t, pb.RestoreOutcome_RESTORE_OUTCOME_FAILED, status().LastRestoreOutcome)
	for _, file := range []string{"clean-exit", "fail-after"} {
		require.NoError(t, os.WriteFile(c.stateSub(file), nil, 0o600))
	}
	id = status().NextRestoreId
	code, err = restore(id)
	require.Equal(t, connect.CodeInternal, connect.CodeOf(err))
	require.EqualValues(t, -1, code)
	require.Equal(t, id, status().LastSettledRestoreId)
	require.Equal(t, pb.RestoreOutcome_RESTORE_OUTCOME_FAILED, status().LastRestoreOutcome)
	for _, file := range []string{"fail-start", "fail-after"} {
		require.NoError(t, os.Remove(c.stateSub(file)))
	}
	id = status().NextRestoreId
	code, err = restore(id)
	require.NoError(t, err)
	require.Zero(t, code)
	require.Equal(t, id, status().LastSettledRestoreId)
	require.Equal(t, pb.RestoreOutcome_RESTORE_OUTCOME_SUCCEEDED, status().LastRestoreOutcome)
}

func TestRunStreamsWhileAliveAndSettlesWithStalledReader(t *testing.T) {
	c, dir := fixture(t)
	bin := stub(t, dir, `while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 info)
   echo $$ > "$HOME/info-group"
   echo early-stdout; echo early-stderr >&2
   while [ ! -f "$HOME/flood" ]; do sleep 0.01; done
   head -c 4000000 /dev/zero
   touch "$HOME/flooded"
   sleep 60;;
 esac
 `)
	api, _ := boot(t, c, bin)
	configureFixture(t, c, api)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream, err := api.Run(ctx, connect.NewRequest(&pb.RunRequest{Command: pb.Command_COMMAND_INFO}))
	require.NoError(t, err)
	defer stream.Close()
	var stdout, stderr string
	for stdout == "" || stderr == "" {
		require.True(t, stream.Receive(), "streams must emit before the child is released")
		stdout += string(stream.Msg().GetStdout())
		stderr += string(stream.Msg().GetStderr())
	}
	require.Equal(t, "early-stdout\n", stdout)
	require.Equal(t, "early-stderr\n", stderr)
	require.NoError(t, os.WriteFile(c.stateSub("flood"), nil, 0o600))
	require.Eventually(t, func() bool { _, err := os.Stat(c.stateSub("flooded")); return err == nil }, 4*time.Second, 10*time.Millisecond, "client is not consuming flood output")
	groupBytes, err := os.ReadFile(c.stateSub("info-group"))
	require.NoError(t, err)
	group, err := strconv.Atoi(strings.TrimSpace(string(groupBytes)))
	require.NoError(t, err)
	require.NoError(t, syscall.Kill(group, 0))
	cancel()
	require.Eventually(t, func() bool {
		status, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
		return err == nil && len(status.Msg.ActiveCommands) == 0
	}, 4*time.Second, 20*time.Millisecond)
	alive, err := processGroups(t.Context(), group, 0)
	require.NoError(t, err)
	require.False(t, alive)
}

func TestConfigureS3Endpoint(t *testing.T) {
	const endpointError = "S3 endpoint must be a host[:port] or HTTPS URL with no credentials, non-root path, query or fragment"
	for _, tc := range []struct {
		name, endpoint string
		valid          bool
	}{
		{name: "http", endpoint: "http://minio.example:9000"},
		{name: "redacted", endpoint: "http://test-user:test-password@minio.example:9000?token=test-token"},
		{name: "https", endpoint: "https://minio.example:9000/", valid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, dir := fixture(t)
			c.LocationType, c.S3Bucket, c.S3Region = LocationS3, "test", "us-east-1"
			c.S3Endpoint, c.S3CredSource, c.S3StaticKeyDir = tc.endpoint, CredStatic, dir
			for _, name := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("test-credential"), 0o600))
			}
			c.CipherKeyFile = filepath.Join(dir, "repo-key")
			require.NoError(t, os.WriteFile(c.CipherKeyFile, []byte(`{"1":"test-repo-key"}`), 0o600))
			bin := stub(t, dir, `while [ "${1#--}" != "$1" ]; do shift; done
case "$1" in
start|stop) exit 0;;
server) exit 1;;
version) echo 'pgBackRest stub';;
*) echo "$1" >> "$HOME/repository-children";;
esac
if [ "$1" = archive-get ]; then printf 'wal-bytes' > "$3"; fi
`)
			api, _ := boot(t, c, bin)
			configureFixture(t, c, api)
			configureFixture(t, c, api)
			loc, err := c.backupConfig()
			require.NoError(t, err)
			status, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
			require.NoError(t, err)
			require.True(t, status.Msg.GetConfigured())
			require.Equal(t, loc.LocationFingerprint().Hash(), status.Msg.GetLocationFingerprint())
			require.True(t, status.Msg.GetCipherKeyPresent())
			require.NotEmpty(t, status.Msg.GetCipherKeyFingerprint())
			if tc.valid {
				require.Empty(t, status.Msg.GetConfigurationErrors())
				conf, err := os.ReadFile(c.stateSub(fileClientConf))
				require.NoError(t, err)
				require.Contains(t, string(conf), "repo1-s3-endpoint=minio.example:9000\n")
			} else {
				require.Equal(t, []string{endpointError}, status.Msg.GetConfigurationErrors())
				require.NoFileExists(t, c.stateSub(fileClientConf))
			}
			wal := unixHTTP(t, c.WALSocket)
			for _, method := range []string{http.MethodPost, http.MethodGet} {
				req, err := http.NewRequestWithContext(t.Context(), method, "http://pgbackrestd/wal/000000010000000000000001", nil)
				require.NoError(t, err)
				resp, err := wal.Do(req)
				require.NoError(t, err)
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				require.NoError(t, err)
				if tc.valid {
					require.Equal(t, http.StatusOK, resp.StatusCode)
					if method == http.MethodGet {
						require.Equal(t, "wal-bytes", string(body))
					}
				} else {
					require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
					require.Equal(t, endpointError+"\n", string(body))
				}
			}
			runs := []*pb.RunRequest{{Command: pb.Command_COMMAND_BACKUP}}
			if !tc.valid {
				runs = append(runs,
					&pb.RunRequest{Command: pb.Command_COMMAND_RESTORE, RestoreId: status.Msg.GetNextRestoreId()},
					&pb.RunRequest{Command: pb.Command_COMMAND_STANZA_DELETE},
				)
			}
			for _, req := range runs {
				code, err := runRPC(t.Context(), api, req)
				if tc.valid {
					require.NoError(t, err)
					require.Zero(t, code)
				} else {
					var rpcErr *connect.Error
					require.ErrorAs(t, err, &rpcErr)
					require.Equal(t, connect.CodeUnavailable, rpcErr.Code())
					require.Equal(t, endpointError, rpcErr.Message())
				}
			}
			if tc.valid {
				children, err := os.ReadFile(c.stateSub("repository-children"))
				require.NoError(t, err)
				require.Equal(t, "archive-push\narchive-get\nbackup\n", string(children))
			} else {
				require.NoFileExists(t, c.stateSub("repository-children"))
				code, err := runRPC(t.Context(), api, &pb.RunRequest{Command: pb.Command_COMMAND_ARCHIVE_SPOOL_RESET})
				require.NoError(t, err)
				require.Zero(t, code)
			}
		})
	}
}

func TestWALWithoutPGPassword(t *testing.T) {
	c, dir := fixture(t)
	c.PGPasswordFile = filepath.Join(dir, "postgres-password")
	c.CipherKeyFile = filepath.Join(dir, "repo-key")
	require.NoError(t, os.WriteFile(c.CipherKeyFile, []byte(`{"1":"test-repo-key"}`), 0o600))
	require.NoError(t, os.MkdirAll(c.FSRepoPath, 0o700))
	bin := stub(t, dir, `while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 archive-push)
   test "$PGBACKREST_REPO1_CIPHER_PASS" = test-repo-key
   cp "$2" "$HOME/../repo/${2##*/}";;
 archive-get)
   test "$PGBACKREST_REPO1_CIPHER_PASS" = test-repo-key
   cp "$HOME/../repo/$2" "$3";;
 esac
 `)
	api, _ := boot(t, c, bin)
	configureFixture(t, c, api)
	wal := unixHTTP(t, c.WALSocket)
	const segment = "000000010000000000000001"
	request := func(t *testing.T, method string, want int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, "http://pgbackrestd/wal/"+segment, nil)
		require.NoError(t, err)
		resp, err := wal.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, want, resp.StatusCode, "%s: %s", method, body)
		return body
	}
	pgwal := filepath.Join(c.PGData, "pg_wal")
	require.NoError(t, os.MkdirAll(pgwal, 0o700))
	for _, state := range []string{"missing", "empty"} {
		t.Run(state, func(t *testing.T) {
			if state == "empty" {
				require.NoError(t, os.WriteFile(c.PGPasswordFile, nil, 0o600))
			}
			data := []byte("wal-with-" + state + "-password\x00\xff")
			require.NoError(t, os.WriteFile(filepath.Join(pgwal, segment), data, 0o600))
			request(t, "POST", http.StatusOK)
			require.Equal(t, data, request(t, "GET", http.StatusOK))
		})
	}

	// Make the PostgreSQL credential valid before isolating the repository failure.
	require.NoError(t, os.WriteFile(c.PGPasswordFile, []byte("test-pg-password"), 0o600))
	require.NoError(t, os.Remove(c.CipherKeyFile))
	for _, method := range []string{"POST", "GET"} {
		require.Contains(t, string(request(t, method, http.StatusServiceUnavailable)), "cannot load backup cipher key file")
	}
}

func TestOfflineRunWithoutPGPassword(t *testing.T) {
	c, dir := fixture(t)
	c.PGPasswordFile = filepath.Join(dir, "postgres-password")
	bin := stub(t, dir, `while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 restore|info) touch "$HOME/launched-$1";;
 esac
 `)
	api, _ := boot(t, c, bin)
	configureFixture(t, c, api)
	for _, state := range []string{"missing", "empty"} {
		t.Run(state, func(t *testing.T) {
			if state == "empty" {
				require.NoError(t, os.WriteFile(c.PGPasswordFile, nil, 0o600))
			}
			status, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
			require.NoError(t, err)
			code, err := runRPC(t.Context(), api, &pb.RunRequest{
				Command: pb.Command_COMMAND_RESTORE, RestoreId: status.Msg.NextRestoreId,
			})
			require.NoError(t, err)
			require.Zero(t, code)
			code, err = runRPC(t.Context(), api, &pb.RunRequest{Command: pb.Command_COMMAND_INFO})
			require.NoError(t, err)
			require.Zero(t, code)
			for _, name := range []string{"restore", "info"} {
				marker := c.stateSub("launched-" + name)
				require.FileExists(t, marker)
				require.NoError(t, os.Remove(marker))
			}
			require.NoFileExists(t, c.stateSub(filePgpass))
		})
	}
}

func TestMissingAndEmptyPGPassword(t *testing.T) {
	c, dir := fixture(t)
	c.PGPasswordFile = filepath.Join(dir, "postgres-password")
	bin := stub(t, dir, `while [ "${1#--}" != "$1" ]; do shift; done
 case "$1" in
 server) exit 1;;
 backup) test -s "$PGPASSFILE";;
 esac
 `)
	api, _ := boot(t, c, bin)
	configureFixture(t, c, api)
	backup := &pb.RunRequest{Command: pb.Command_COMMAND_BACKUP, Args: []string{"--type=full"}}
	for _, problem := range []string{"cannot read", "invalid"} {
		status, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
		require.NoError(t, err)
		require.False(t, status.Msg.ServerUp)
		require.Len(t, status.Msg.ConfigurationErrors, 1)
		require.Contains(t, status.Msg.ConfigurationErrors[0], problem+" postgres password file")
		_, err = runRPC(t.Context(), api, backup)
		require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
		require.ErrorContains(t, err, "--pg-password-file")
		if problem == "cannot read" {
			require.NoError(t, os.WriteFile(c.PGPasswordFile, nil, 0o600))
		}
	}
	require.NoError(t, os.WriteFile(c.PGPasswordFile, []byte("test-fixture-password\n"), 0o600))
	code, err := runRPC(t.Context(), api, backup)
	require.NoError(t, err)
	require.Zero(t, code)
	status, err := api.Status(t.Context(), connect.NewRequest(&pb.StatusRequest{}))
	require.NoError(t, err)
	require.Empty(t, status.Msg.ConfigurationErrors)
}

func TestTLSServerLogsPgpassWriteError(t *testing.T) {
	c, dir := fixture(t)
	c.PGPasswordFile = filepath.Join(dir, "postgres-password")
	require.NoError(t, os.WriteFile(c.PGPasswordFile, []byte("test-fixture-password\n"), 0o600))
	var logs bytes.Buffer
	s, err := New(c, slog.New(slog.NewTextHandler(&logs, nil)))
	require.NoError(t, err)
	require.NoError(t, s.prepare())
	// A directory in the way makes the atomic rename fail.
	require.NoError(t, os.Mkdir(c.stateSub(filePgpass), 0o700))
	s.servePG(t.Context())
	require.Contains(t, logs.String(), "cannot write private pgpass")
}

func TestStartupRemovesPgpassWithoutPasswordFile(t *testing.T) {
	c, dir := fixture(t)
	c.PGPasswordFile = filepath.Join(dir, "postgres-password")
	require.NoError(t, os.WriteFile(c.PGPasswordFile, []byte("test-fixture-password\n"), 0o600))
	s, err := New(c, slog.Default())
	require.NoError(t, err)
	require.NoError(t, s.prepare())
	require.NoError(t, c.writePgpass())
	require.NoError(t, s.prepare())
	require.FileExists(t, c.stateSub(filePgpass))

	c.PGPasswordFile = ""
	s, err = New(c, slog.Default())
	require.NoError(t, err)
	require.NoError(t, s.prepare())
	require.NoFileExists(t, c.stateSub(filePgpass))
}
