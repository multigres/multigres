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

package backupfaults

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup/s3endpoint"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	rpc "github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
)

// holdBackupData gates restore object GETs before sending any response bytes.
// Stanza metadata and WAL requests still pass through to the real test S3 backend.
func holdBackupData(t *testing.T, endpoint string) (front string, arm func(), hit <-chan struct{}, release func()) {
	t.Helper()
	reached, resume := make(chan struct{}), make(chan struct{})
	var seen, done sync.Once
	var armed atomic.Bool
	front = repositoryProxy(t, endpoint, func(w http.ResponseWriter, r *http.Request, next http.Handler) {
		path := r.URL.Path
		if armed.Load() && r.Method == http.MethodGet && strings.Contains(path, "/backup/") &&
			(strings.Contains(path, "/pg_data/") || strings.Contains(path, "/bundle/")) {
			seen.Do(func() { close(reached) })
			select {
			case <-resume:
			case <-r.Context().Done():
				return
			}
		}
		next.ServeHTTP(w, r)
	})
	release = func() { done.Do(func() { close(resume) }) }
	t.Cleanup(release)
	return front, func() { armed.Store(true) }, reached, release
}

func repositoryProxy(t *testing.T, endpoint string, handle func(http.ResponseWriter, *http.Request, http.Handler)) string {
	t.Helper()
	host, err := s3endpoint.Host(endpoint)
	require.NoError(t, err)
	target := &url.URL{Scheme: "https", Host: host}
	proxy := httputil.NewSingleHostReverseProxy(target)
	transport := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}} //nolint:gosec // G402: isolated in-process S3 test certificate.
	proxy.Transport = transport
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handle(w, r, proxy)
	}))
	t.Cleanup(func() { srv.Close(); transport.CloseIdleConnections() })
	return srv.URL
}

func unixTransport(socket string) *http.Transport {
	return &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
}

// holdWALDelivery forwards the first MiB of a real WAL response and then
// waits for cancellation. The caller separately observes the on-disk bytes.
func holdWALDelivery(t *testing.T, upstreamSocket string) (string, <-chan struct{}) {
	t.Helper()
	l, err := net.Listen("unix", filepath.Join(filepath.Dir(upstreamSocket), "gate.sock"))
	require.NoError(t, err)
	transport := unixTransport(upstreamSocket)
	disconnected := make(chan struct{})
	var once sync.Once
	srv := &http.Server{ReadHeaderTimeout: 2 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req := r.Clone(r.Context())
		req.URL.Scheme, req.URL.Host, req.RequestURI = "http", "pgbackrestd", ""
		resp, err := transport.RoundTrip(req)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		w.Header().Set("Content-Length", resp.Header.Get("Content-Length"))
		w.WriteHeader(resp.StatusCode)
		if resp.StatusCode != http.StatusOK {
			_, _ = io.Copy(w, resp.Body)
			return
		}
		if _, err := io.CopyN(w, resp.Body, 1<<20); err != nil {
			return
		}
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
		once.Do(func() { close(disconnected) })
	})}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { require.NoError(t, srv.Close()); transport.CloseIdleConnections() })
	return l.Addr().String(), disconnected
}

type abortAttempt struct {
	id string
	at time.Time
}

type restoreControlFault struct {
	rpc.PgBackRestdClient
	socket  string
	deny    atomic.Bool
	denyAll atomic.Bool
	denied  chan abortAttempt
	settled chan string
	ctx     context.Context
}

func newRestoreControlFault(t *testing.T, upstreamSocket string) *restoreControlFault {
	t.Helper()
	// Keep the pathname short for Unix socket limits on both macOS and Linux.
	listener, err := net.Listen("unix", filepath.Join(filepath.Dir(upstreamSocket), "fault.sock"))
	require.NoError(t, err)
	transport := unixTransport(upstreamSocket)
	f := &restoreControlFault{PgBackRestdClient: rpc.NewPgBackRestdClient(&http.Client{Transport: transport}, "http://pgbackrestd"), socket: listener.Addr().String(), denied: make(chan abortAttempt, 16), settled: make(chan string, 16), ctx: t.Context()}
	_, handler := rpc.NewPgBackRestdHandler(f)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if f.denyAll.Load() && req.URL.Path != rpc.PgBackRestdAbortProcedure {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, req)
	}), ReadHeaderTimeout: 2 * time.Second}
	exited := make(chan error, 1)
	go func() { exited <- srv.Serve(listener) }()
	t.Cleanup(func() {
		require.NoError(t, srv.Close())
		require.ErrorIs(t, <-exited, http.ErrServerClosed)
		transport.CloseIdleConnections()
	})
	return f
}

func (f *restoreControlFault) Abort(ctx context.Context, req *connect.Request[pb.AbortRequest]) (*connect.Response[pb.AbortResponse], error) {
	if f.deny.Load() || f.denyAll.Load() {
		select {
		case f.denied <- abortAttempt{id: req.Msg.GetRestoreId(), at: time.Now()}:
		default:
		}
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("injected Abort denial"))
	}
	response, err := f.PgBackRestdClient.Abort(ctx, req)
	if err == nil {
		select {
		case f.settled <- req.Msg.GetRestoreId():
		default:
		}
	}
	return response, err
}

func (f *restoreControlFault) Run(ctx context.Context, req *connect.Request[pb.RunRequest], out *connect.ServerStream[pb.RunOutput]) error {
	if req.Msg.GetCommand() == pb.Command_COMMAND_RESTORE {
		// Model a broken downstream connection without canceling the original real
		// restore. The real daemon keeps ownership until explicit Abort or exit.
		ctx = f.ctx
	}
	upstream, err := f.PgBackRestdClient.Run(ctx, req)
	if err != nil {
		return err
	}
	defer upstream.Close()
	for upstream.Receive() {
		if err := out.Send(upstream.Msg()); err != nil && req.Msg.GetCommand() != pb.Command_COMMAND_RESTORE {
			return err
		}
	}
	return upstream.Err()
}

func (f *restoreControlFault) runningRestore(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	resp, err := f.PgBackRestdClient.Status(ctx, connect.NewRequest(&pb.StatusRequest{}))
	require.NoError(t, err)
	return resp.Msg.GetRunningRestoreId()
}
