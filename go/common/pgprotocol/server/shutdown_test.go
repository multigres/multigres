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

package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/pb/query"
)

// drainTestHandler gives the tests a few statements with a known lifecycle.
// Any other statement completes at once.
type drainTestHandler struct {
	testHandler
	started chan struct{} // receives when a blocking statement starts
	release chan struct{} // lets "wait" and "stuck" finish
	idle    time.Duration // idle_session_timeout
}

func (h *drainTestHandler) IdleSessionTimeout(*Conn) time.Duration { return h.idle }

func (h *drainTestHandler) run(ctx context.Context, conn *Conn, q string, callback func(context.Context, *sqltypes.Result) error) error {
	switch q {
	case "BEGIN":
		conn.SetTxnStatus(protocol.TxnStatusInBlock)
	case "COMMIT":
		conn.SetTxnStatus(protocol.TxnStatusIdle)
	case "wait": // a query that can be canceled
		h.started <- struct{}{}
		select {
		case <-h.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	case "stuck": // a query that ignores cancellation
		h.started <- struct{}{}
		<-h.release
	case "pipeline": // leaves work for Sync to conclude
		conn.SetConnectionState("pipeline")
	case "copy": // reads from the client while the statement runs
		h.started <- struct{}{}
		if _, err := conn.ReadMessageType(); err != nil {
			return err
		}
	}
	return callback(ctx, &sqltypes.Result{CommandTag: q})
}

func newDrainTestListener(t *testing.T, tlsConfig *tls.Config, idle time.Duration) (*Listener, *drainTestHandler) {
	t.Helper()
	h := &drainTestHandler{started: make(chan struct{}, 1), release: make(chan struct{}), idle: idle}
	h.queryFunc = h.run
	h.executeFunc = func(ctx context.Context, conn *Conn, portal string, _ int32, callback func(context.Context, *sqltypes.Result) error) error {
		return h.run(ctx, conn, portal, callback)
	}
	discard := func(context.Context, *sqltypes.Result) error { return nil }
	h.parseFunc = func(ctx context.Context, conn *Conn, _, q string, _ []uint32) error {
		return h.run(ctx, conn, q, discard)
	}
	h.describeFunc = func(ctx context.Context, conn *Conn, _ byte, name string) (*query.StatementDescription, error) {
		return &query.StatementDescription{}, h.run(ctx, conn, name, discard)
	}
	h.syncFunc = func(ctx context.Context, conn *Conn) error {
		if conn.GetConnectionState() == nil {
			return nil
		}
		return h.run(ctx, conn, "wait", discard)
	}
	l, err := NewListener(ListenerConfig{
		Address:           "127.0.0.1:0",
		Handler:           h,
		TrustAuthProvider: allowAllTrust{},
		TLSConfig:         tlsConfig,
		Logger:            testLogger(t),
	})
	require.NoError(t, err)
	go func() { _ = l.Serve() }()
	t.Cleanup(func() { _ = l.CloseListener() })
	return l, h
}

// connectSession opens a session on l and reads up to ReadyForQuery.
func connectSession(t *testing.T, l *Listener, clientTLS *tls.Config) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(20*time.Second)))
	if clientTLS != nil {
		require.NoError(t, binary.Write(conn, binary.BigEndian, []uint32{8, protocol.SSLRequestCode}))
		reply := make([]byte, 1)
		_, err := io.ReadFull(conn, reply)
		require.NoError(t, err)
		require.Equal(t, byte('S'), reply[0])
		conn = tls.Client(conn, clientTLS)
	}
	var startup bytes.Buffer
	writeStartupPacket(&startup, protocol.ProtocolVersionNumber, map[string]string{"user": "postgres"})
	_, err = conn.Write(startup.Bytes())
	require.NoError(t, err)
	for {
		if typ, _ := readMessage(t, conn); typ == protocol.MsgReadyForQuery {
			return conn
		}
	}
}

func sendQuery(t *testing.T, conn net.Conn, q string) {
	t.Helper()
	writeMessage(t, conn, protocol.MsgQuery, []byte(q+"\x00"))
}

func requireQueryServed(t *testing.T, conn net.Conn) {
	t.Helper()
	typ, body := readMessage(t, conn)
	require.Equal(t, byte(protocol.MsgCommandComplete), typ, "%q", body)
	typ, _ = readMessage(t, conn)
	require.Equal(t, byte(protocol.MsgReadyForQuery), typ)
}

// requireAdminShutdown checks that the next message is FATAL 57P01 and that
// the server then closes the connection.
func requireAdminShutdown(t *testing.T, conn net.Conn) {
	t.Helper()
	typ, body := readMessage(t, conn)
	require.Equal(t, byte(protocol.MsgErrorResponse), typ)
	assert.True(t, containsErrField(body, 'S', "FATAL"), "%q", body)
	assert.True(t, containsErrField(body, 'C', "57P01"), "%q", body)
	assert.True(t, containsErrField(body, 'M', "terminating connection due to administrator command"), "%q", body)
	_, err := conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

func startShutdown(ctx context.Context, l *Listener) <-chan struct{} {
	stopped := make(chan struct{})
	go func() {
		_ = l.Shutdown(ctx)
		close(stopped)
	}()
	return stopped
}

func requireStillOpen(t *testing.T, stopped <-chan struct{}) {
	t.Helper()
	select {
	case <-stopped:
		t.Fatal("Shutdown returned while a session was busy")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestListenerShutdown_EndsIdleSessionsAtOnce(t *testing.T) {
	serverTLS, roots := generateTestTLSConfig(t)
	for name, tc := range map[string]struct {
		server, client *tls.Config
		idle           time.Duration
	}{
		"plaintext":                {},
		"tls":                      {server: serverTLS, client: &tls.Config{RootCAs: roots, ServerName: "localhost", MinVersion: tls.VersionTLS12}},
		"idle_session_timeout set": {idle: time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			l, _ := newDrainTestListener(t, tc.server, tc.idle)
			fresh := connectSession(t, l, tc.client)
			used := connectSession(t, l, tc.client)
			sendQuery(t, used, "SELECT")
			requireQueryServed(t, used)

			stopped := startShutdown(t.Context(), l) // no deadline: nothing else can end them
			requireAdminShutdown(t, fresh)
			requireAdminShutdown(t, used)
			waitListenerSignal(t, stopped)
		})
	}
}

func TestListenerShutdown_LetsRunningQueryFinish(t *testing.T) {
	l, h := newDrainTestListener(t, nil, 0)
	conn := connectSession(t, l, nil)
	sendQuery(t, conn, "wait")
	waitListenerSignal(t, h.started)

	stopped := startShutdown(t.Context(), l)
	requireStillOpen(t, stopped)
	close(h.release)
	requireQueryServed(t, conn)
	requireAdminShutdown(t, conn)
	waitListenerSignal(t, stopped)
}

func TestListenerShutdown_LetsOpenTransactionFinish(t *testing.T) {
	l, _ := newDrainTestListener(t, nil, 0)
	conn := connectSession(t, l, nil)
	sendQuery(t, conn, "BEGIN")
	requireQueryServed(t, conn)

	stopped := startShutdown(t.Context(), l)
	requireStillOpen(t, stopped)
	for _, q := range []string{"INSERT", "COMMIT"} {
		sendQuery(t, conn, q)
		requireQueryServed(t, conn)
	}
	requireAdminShutdown(t, conn)
	waitListenerSignal(t, stopped)
}

// TestListenerShutdown_TellsBusySessionsAtDeadline checks that every kind of
// session still busy when ctx ends gets admin_shutdown before it is closed.
func TestListenerShutdown_TellsBusySessionsAtDeadline(t *testing.T) {
	for name, makeBusy := range map[string]func(t *testing.T, h *drainTestHandler, conn net.Conn){
		"running query": func(t *testing.T, h *drainTestHandler, conn net.Conn) {
			sendQuery(t, conn, "wait")
			waitListenerSignal(t, h.started)
		},
		"running extended query": func(t *testing.T, h *drainTestHandler, conn net.Conn) {
			// One write, as drivers send it, so the server has read the Sync.
			var batch bytes.Buffer
			writeMessage(t, &batch, protocol.MsgExecute, []byte("wait\x00\x00\x00\x00\x00"))
			writeMessage(t, &batch, protocol.MsgSync, nil)
			_, err := conn.Write(batch.Bytes())
			require.NoError(t, err)
			waitListenerSignal(t, h.started)
		},
		"parse waiting on the backend": func(t *testing.T, h *drainTestHandler, conn net.Conn) {
			writeMessage(t, conn, protocol.MsgParse, []byte("\x00wait\x00\x00\x00"))
			waitListenerSignal(t, h.started)
		},
		"statement describe waiting on the backend": func(t *testing.T, h *drainTestHandler, conn net.Conn) {
			writeMessage(t, conn, protocol.MsgDescribe, []byte("Swait\x00"))
			waitListenerSignal(t, h.started)
		},
		"portal describe waiting on the backend": func(t *testing.T, h *drainTestHandler, conn net.Conn) {
			writeMessage(t, conn, protocol.MsgDescribe, []byte("Pwait\x00"))
			writeMessage(t, conn, protocol.MsgFlush, nil) // the server holds the Describe until the next message
			waitListenerSignal(t, h.started)
		},
		"sync waiting on the backend": func(t *testing.T, h *drainTestHandler, conn net.Conn) {
			writeMessage(t, conn, protocol.MsgExecute, []byte("pipeline\x00\x00\x00\x00\x00"))
			writeMessage(t, conn, protocol.MsgFlush, nil)
			typ, _ := readMessage(t, conn)
			require.Equal(t, byte(protocol.MsgCommandComplete), typ)
			writeMessage(t, conn, protocol.MsgSync, nil)
			waitListenerSignal(t, h.started)
		},
		"idle in transaction": func(t *testing.T, _ *drainTestHandler, conn net.Conn) {
			sendQuery(t, conn, "BEGIN")
			requireQueryServed(t, conn)
		},
		"statement reading from the client": func(t *testing.T, h *drainTestHandler, conn net.Conn) {
			sendQuery(t, conn, "copy")
			waitListenerSignal(t, h.started)
		},
		"batch without its Sync": func(t *testing.T, _ *drainTestHandler, conn net.Conn) {
			writeMessage(t, conn, protocol.MsgExecute, []byte("SELECT\x00\x00\x00\x00\x00"))
			writeMessage(t, conn, protocol.MsgFlush, nil)
			typ, _ := readMessage(t, conn)
			require.Equal(t, byte(protocol.MsgCommandComplete), typ)
		},
		"half-sent message": func(t *testing.T, _ *drainTestHandler, conn net.Conn) {
			_, err := conn.Write([]byte{protocol.MsgQuery, 0, 0, 0, 100, 'S'})
			require.NoError(t, err)
			time.Sleep(50 * time.Millisecond) // let the server start on the body
		},
	} {
		t.Run(name, func(t *testing.T) {
			l, h := newDrainTestListener(t, nil, 0)
			conn := connectSession(t, l, nil)
			makeBusy(t, h, conn)

			ctx, deadline := context.WithCancel(t.Context())
			defer deadline()
			stopped := startShutdown(ctx, l)
			requireStillOpen(t, stopped)
			deadline()
			requireAdminShutdown(t, conn)
			waitListenerSignal(t, stopped)
		})
	}
}

// TestListenerShutdown_CutsSessionsThatDoNotEnd checks that a query that
// ignores cancellation can't hold Shutdown past the grace period.
func TestListenerShutdown_CutsSessionsThatDoNotEnd(t *testing.T) {
	l, h := newDrainTestListener(t, nil, 0)
	defer close(h.release)
	conn := connectSession(t, l, nil)
	sendQuery(t, conn, "stuck")
	waitListenerSignal(t, h.started)

	ctx, deadline := context.WithCancel(t.Context())
	deadline()
	start := time.Now()
	require.NoError(t, l.Shutdown(ctx))
	assert.GreaterOrEqual(t, time.Since(start), ShutdownNoticeGrace)
	_, err := conn.Read(make([]byte, 1))
	require.Error(t, err)
}

// TestListenerShutdown_UnderLoad shuts down while clients send queries back to
// back. Each query must be answered in full or not at all, and each session
// must end with admin_shutdown, whichever side of a read the shutdown lands on.
func TestListenerShutdown_UnderLoad(t *testing.T) {
	for range 20 {
		l, _ := newDrainTestListener(t, nil, time.Minute)
		var clients sync.WaitGroup
		for range 16 {
			conn := connectSession(t, l, nil)
			clients.Go(func() {
				for {
					// A write can fail once the server has closed; the
					// admin_shutdown error is then still there to read.
					_, _ = conn.Write([]byte("Q\x00\x00\x00\x0bSELECT\x00"))
					typ, body, err := readFrame(conn)
					if err != nil {
						// The reset for the refused query can discard the
						// error before the client reads it.
						assert.NotErrorIs(t, err, io.ErrUnexpectedEOF)
						return
					}
					if typ == protocol.MsgErrorResponse {
						assert.True(t, containsErrField(body, 'C', "57P01"), "%q", body)
						return
					}
					assert.Equal(t, byte(protocol.MsgCommandComplete), typ)
					typ, _, err = readFrame(conn)
					if !assert.NoError(t, err, "an answered query must end with ReadyForQuery") {
						return
					}
					assert.Equal(t, byte(protocol.MsgReadyForQuery), typ)
				}
			})
		}
		time.Sleep(5 * time.Millisecond)
		waitListenerSignal(t, startShutdown(t.Context(), l))
		clients.Wait()
	}
}

func readFrame(r io.Reader) (byte, []byte, error) {
	header := make([]byte, 5)
	if _, err := io.ReadFull(r, header); err != nil {
		return 0, nil, err
	}
	body := make([]byte, binary.BigEndian.Uint32(header[1:])-4)
	_, err := io.ReadFull(r, body)
	return header[0], body, err
}
