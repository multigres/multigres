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

package manager

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	metadata "github.com/multigres/multigres/go/pb/clustermetadata"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	brconnect "github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
	"github.com/multigres/multigres/go/services/pgbackrestd"
)

func TestSidecarBackupCancellationAllowsImmediateRetry(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "w3-backup-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	bin := filepath.Join(dir, "pgbackrest")
	require.NoError(t, os.WriteFile(bin, []byte(`#!/bin/sh
set -eu
io_timeout=
while [ "${1#--}" != "$1" ]; do
  case "$1" in --io-timeout=*) io_timeout=${1#*=};; esac
  shift
done
case "$1" in
server) exec sleep 60;;
version) printf 'pgBackRest test\n';;
info|stanza-create) printf '%s\n' "$io_timeout";;
start|stop) printf '%s:%s\n' "$1" "$io_timeout" >> "$HOME/local-steps";;
backup)
  if [ ! -f "$HOME/first-backup" ]; then
    printf '%s\n' "$$" > "$HOME/first-backup"
    printf 'backup admitted\n'
    exec sleep 60
  fi
  printf 'retry ran\n'
  ;;
esac
`), 0o700))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	cfg := pgbackrestd.Config{
		PgBackRestBinary: bin, WALSegmentSizeBytes: 32 << 20,
		StateDir: filepath.Join(dir, "state"), PGData: filepath.Join(dir, "pg"),
		PGSocketDir: filepath.Join(dir, "socket"), TLSCertDir: filepath.Join(dir, "certs"),
		WALSocket: filepath.Join(dir, "wal", "sock"), ControlSocket: filepath.Join(dir, "ctl", "sock"),
		PGUser: "postgres", PGPort: 5432, ServerPort: port,
		LocationType: pgbackrestd.LocationFilesystem, FSRepoPath: filepath.Join(dir, "repo"),
		TableGroup: "app", TableGroupID: 1, Shard: "0", CipherKeyFile: filepath.Join(dir, "key.json"),
	}
	require.NoError(t, os.WriteFile(cfg.CipherKeyFile, []byte(`{"2":"fixture-only"}`), 0o600))
	s, err := pgbackrestd.New(cfg, slog.Default())
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- s.Serve(t.Context()) }()
	t.Cleanup(func() { require.NoError(t, <-done) })

	client, err := newSidecarClient(cfg.ControlSocket)
	require.NoError(t, err)
	t.Cleanup(client.transport.CloseIdleConnections)
	var status *pb.StatusResponse
	require.Eventually(t, func() bool {
		status, err = client.status(t.Context())
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	req := &pb.RunRequest{Command: pb.Command_COMMAND_BACKUP}
	t.Run("optional invalid cipher", func(t *testing.T) {
		const diagnostic = "backup cipher key file is missing a generation 1 passphrase"
		require.False(t, status.GetCipherKeyPresent())
		require.Contains(t, status.GetConfigurationErrors(), diagnostic)
		require.NoError(t, client.configure(t.Context(), status, status.GetLocationFingerprint(), false))
		configured, err := client.status(t.Context())
		require.NoError(t, err)
		require.True(t, configured.GetConfigured())
		_, _, _, err = client.run(t.Context(), req)
		require.ErrorContains(t, err, diagnostic)
		require.NoFileExists(t, filepath.Join(cfg.StateDir, "first-backup"), "backup child must not execute")
	})
	require.NoError(t, os.WriteFile(cfg.CipherKeyFile, []byte(`{"1":"fixture-only"}`), 0o600))
	t.Run("repository deadlines reach child argv", func(t *testing.T) {
		for _, cmd := range []pb.Command{pb.Command_COMMAND_INFO, pb.Command_COMMAND_STANZA_CREATE} {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			out, _, code, err := client.run(ctx, &pb.RunRequest{Command: cmd})
			cancel()
			require.NoError(t, err)
			require.Zero(t, code)
			seconds, err := strconv.Atoi(strings.TrimSpace(string(out)))
			require.NoError(t, err, "%s did not receive a numeric child I/O timeout", cmd)
			require.GreaterOrEqual(t, seconds, 2)
			require.LessOrEqual(t, seconds, 4)
		}
		stepsPath := filepath.Join(cfg.StateDir, "local-steps")
		before, err := os.ReadFile(stepsPath)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		defer cancel()
		_, _, code, err := client.run(ctx, &pb.RunRequest{Command: pb.Command_COMMAND_ARCHIVE_SPOOL_RESET})
		require.NoError(t, err)
		require.Zero(t, code)
		steps, err := os.ReadFile(stepsPath)
		require.NoError(t, err)
		require.Equal(t, string(before)+"start:\nstop:\nstart:\n", string(steps))
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// Cancel on the production reader's attempt to read the second frame.
	// The fake child flushes one frame and then blocks until reaped.
	cancelClient := &sidecarClient{PgBackRestdClient: brconnect.NewPgBackRestdClient(&http.Client{
		Transport: cancelAfterRunFrame{client.transport, cancel},
	}, "http://pgbackrestd")}
	_, _, _, err = cancelClient.run(ctx, req)
	require.Error(t, err)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.NotContains(t, err.Error(), "settlement unconfirmed")
	pidText, err := os.ReadFile(filepath.Join(cfg.StateDir, "first-backup"))
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(pidText)))
	require.NoError(t, err)
	require.ErrorIs(t, syscall.Kill(pid, 0), syscall.ESRCH)
	out, _, code, err := client.run(t.Context(), req)
	require.NoError(t, err)
	require.Zero(t, code)
	require.Equal(t, "retry ran\n", string(out))

	t.Run("idle is not proof without a frame", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, _, _, err := client.run(ctx, req)
		require.ErrorContains(t, err, "settlement unconfirmed")
	})
}

// cancelAfterRunFrame observes, but does not replace, the real Unix transport.
// Status requests still use that transport without interference.
type cancelAfterRunFrame struct {
	base   http.RoundTripper
	cancel context.CancelFunc
}

func (r cancelAfterRunFrame) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := r.base.RoundTrip(req)
	if err == nil && strings.HasSuffix(req.URL.Path, "/Run") && resp.StatusCode == http.StatusOK {
		resp.Body = &cancelAfterFrameBody{ReadCloser: resp.Body, cancel: r.cancel}
	}
	return resp, err
}

type cancelAfterFrameBody struct {
	io.ReadCloser
	cancel context.CancelFunc
	frame  []byte
}

func (r *cancelAfterFrameBody) Read(p []byte) (int, error) {
	// Connect streaming frames start with a flags byte and a uint32 length.
	if len(r.frame) >= 5 && len(r.frame)-5 >= int(binary.BigEndian.Uint32(r.frame[1:5])) {
		r.cancel()
		return 0, context.Canceled
	}
	n, err := r.ReadCloser.Read(p)
	r.frame = append(r.frame, p[:n]...)
	return n, err
}

func TestSidecarRunFailureWithLiveContext(t *testing.T) {
	for _, tc := range []struct {
		name        string
		staysActive bool
	}{
		{name: "waits for settlement"},
		{name: "unconfirmed settlement leaves lease held", staysActive: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			handler := &failedSidecarRun{staysActive: tc.staysActive}
			_, h := brconnect.NewPgBackRestdHandler(handler)
			server := httptest.NewServer(h)
			defer server.Close()
			client := &sidecarClient{PgBackRestdClient: brconnect.NewPgBackRestdClient(server.Client(), server.URL)}
			ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
			defer ts.Close()
			shard := &metadata.ShardRef{Database: "db", TableGroup: "app", Shard: "0"}
			err := ts.WithBackupLease(ctx, shard, "test-pooler", "backup", slog.Default(), func(ctx context.Context) error {
				_, _, _, err := client.run(ctx, &pb.RunRequest{Command: pb.Command_COMMAND_BACKUP})
				require.NoError(t, ctx.Err(), "stream failure must leave the caller context live")
				return err
			})
			require.ErrorContains(t, err, "stream failed")
			_, unlock, acquireErr := ts.TryLockBackup(ctx, shard, "another pooler")
			if unlock != nil {
				var unlockErr error
				defer unlock(&unlockErr)
			}
			if tc.staysActive {
				require.ErrorContains(t, err, "settlement unconfirmed")
				require.ErrorIs(t, acquireErr, &topoclient.TopoError{Code: topoclient.NodeExists})
				return
			}
			require.NotContains(t, err.Error(), "settlement unconfirmed")
			require.GreaterOrEqual(t, handler.polls.Load(), int32(2), "must observe active then idle")
			require.NoError(t, acquireErr)
		})
	}
}

type failedSidecarRun struct {
	brconnect.UnimplementedPgBackRestdHandler
	polls       atomic.Int32
	staysActive bool
}

func (f *failedSidecarRun) Run(_ context.Context, _ *connect.Request[pb.RunRequest], stream *connect.ServerStream[pb.RunOutput]) error {
	if err := stream.Send(&pb.RunOutput{Chunk: &pb.RunOutput_Stdout{Stdout: []byte("admitted")}}); err != nil {
		return err
	}
	return connect.NewError(connect.CodeUnavailable, errors.New("stream failed"))
}

func (f *failedSidecarRun) Status(_ context.Context, _ *connect.Request[pb.StatusRequest]) (*connect.Response[pb.StatusResponse], error) {
	res := &pb.StatusResponse{}
	if f.polls.Add(1) == 1 || f.staysActive {
		res.ActiveCommands = []pb.Command{pb.Command_COMMAND_BACKUP}
	}
	return connect.NewResponse(res), nil
}
