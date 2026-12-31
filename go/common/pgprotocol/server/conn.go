// Copyright 2025 Supabase, Inc.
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
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/sqltypes"
)

const (
	// connBufferSize is the size of read and write buffers.
	connBufferSize = 16 * 1024

	// defaultFlushDelay is the default delay before auto-flushing buffered writes.
	defaultFlushDelay = 100 * time.Millisecond
)

// errQueryCanceled is the sentinel used as the cancel cause for CancelRequest.
// Must be a single instance: CancelQuery sets it via context.WithCancelCause,
// and queryContextError checks it with errors.Is (pointer equality).
var errQueryCanceled = mterrors.NewQueryCanceled()

// errAuthenticationTimeout is the sentinel returned by serve() when the
// startup-phase deadline (authentication_timeout) fires. handleConnection
// matches on this specifically rather than the generic
// os.ErrDeadlineExceeded so that deadlines added in the future for other
// reasons (idle timeout, per-query socket deadline, etc.) are not silently
// suppressed by the same log-noise filter.
var errAuthenticationTimeout = errors.New("authentication timeout")

// Conn represents the server side connection with a PostgreSQL client.
// It handles the wire protocol encoding/decoding and connection state management.
type Conn struct {
	// conn is the underlying network connection.
	conn net.Conn

	// proxyClientAddress is true only after a trusted PROXY v2 address header.
	proxyClientAddress  bool
	proxyProtocolFailed bool

	// bufferedReader is used for reading from the connection.
	bufferedReader *bufio.Reader

	// bufferedWriter is used for writing to the connection.
	bufferedWriter *bufio.Writer

	// bufMu protects bufferedReader, bufferedWriter, and the
	// startPacket→writePacket critical section. It is held across
	// in-place packet encoding when startPacket reserves space inside
	// the bufferedWriter, so the body can't be split by an interleaved
	// write from the async notification pusher.
	bufMu sync.Mutex

	// outboundPoolBuf holds the listener-level bufpool buffer that
	// startPacket grabbed for an oversize (slow-path) packet. Non-nil
	// only between startPacket and writePacket, and only on the slow
	// path. writePacket returns it to the pool. Protected by bufMu.
	//
	// Stored as the original *[]byte the pool returned (rather than
	// taking &buf inside writePacket) because passing the address of a
	// stack-local slice to bufPool.Put would force the slice header to
	// escape to the heap on every call, even when the slow path
	// doesn't fire — sync.Pool retains its arguments. Going through
	// this field, which already points at heap memory the pool owns,
	// avoids that escape.
	outboundPoolBuf *[]byte

	// inboundPoolBuf is the read-path equivalent of outboundPoolBuf:
	// holds the listener-level bufpool buffer that readMessageBody
	// grabbed for the most recent message body. Non-nil between
	// readMessageBody and returnReadBuffer. Same escape-avoidance
	// rationale — the parameterless returnReadBuffer reads this field
	// instead of taking &buf, so callers don't pay a 24-byte slice-
	// header heap alloc per message.
	//
	// Reads on a Conn are sequential (one in flight at a time), so a
	// single field is enough.
	inboundPoolBuf *[]byte

	// listener is a reference to the listener that accepted this connection.
	listener *Listener

	// handler processes queries for this connection.
	handler Handler

	// credentialProvider supplies the SCRAM hash and rolreplication flag
	// for the authenticating role. A single lookup feeds both SCRAM and
	// the post-auth replication-role gate; the result is cached on
	// credentials below so the gate doesn't have to round-trip again.
	credentialProvider CredentialProvider

	// credentials is the result of a successful credentialProvider lookup,
	// populated before SCRAM starts. The replication-role gate reads
	// IsReplicationRole from here so neither path has to round-trip a
	// second time.
	credentials *Credentials

	// trustAuthProvider enables trust authentication for testing.
	// When set and AllowTrustAuth() returns true, password auth is skipped.
	trustAuthProvider TrustAuthProvider

	// tlsConfig holds the TLS configuration for SSL connections.
	// When set, the server accepts SSLRequest and upgrades to TLS.
	// When nil, SSLRequest is declined with 'N'.
	tlsConfig *tls.Config

	// requireTLS rejects a plaintext StartupMessage. Copied from the
	// listener at accept time. Cancel requests bypass this check.
	requireTLS bool

	// authMetrics receives auth- and TLS-path metric events for this
	// connection. Never nil — a noop is substituted at listener
	// construction when the caller did not supply one — so startup-phase
	// code can call methods unconditionally.
	authMetrics AuthMetricsRecorder

	// sslDone indicates that an SSLRequest has already been handled
	// (accepted or declined) for this connection. Prevents double negotiation.
	sslDone bool

	// tlsHandshakeComplete is set true once handleSSLRequest has accepted
	// SSL ('S') AND the TLS handshake has finished — i.e., c.conn has been
	// reassigned to the *tls.Conn. Used during the auth-timeout error path
	// to decide whether plaintext writes are still intelligible to the
	// client. Tracking this explicitly (rather than type-asserting c.conn)
	// keeps the check robust if c.conn is ever wrapped in instrumentation.
	tlsHandshakeComplete bool

	// tlsServerCert is the parsed leaf certificate offered to the client
	// during the TLS handshake. Captured once at handshake completion and
	// used to compute the tls-server-end-point channel binding hash for
	// SCRAM-SHA-256-PLUS. Nil for plaintext connections.
	tlsServerCert *x509.Certificate

	// directTLSFailed is set when a direct-TLS attempt (first byte 0x16,
	// PG 17 sslnegotiation=direct) was detected but could not be completed
	// — either TLS is not configured or the handshake itself failed. The
	// client is speaking raw TLS on the wire in both cases, so serve()'s
	// best-effort plaintext ErrorResponse would surface as garbage;
	// canSendPlaintextStartupError consults this flag to suppress it,
	// matching PostgreSQL's silent rejection of failed direct SSL startups.
	directTLSFailed bool

	// gssDone indicates that a GSSENCRequest has already been handled
	// for this connection. Prevents double negotiation.
	gssDone bool

	// logger for connection-specific logging.
	logger *slog.Logger

	// connectionID is a unique identifier for this connection.
	connectionID uint32

	// backendKeyData is the secret key for this backend, used for cancellation.
	backendKeyData uint32

	// notifPush holds the async notification pusher state.
	notifPush *notifPusher

	// Startup parameters sent by the client.
	user     string
	database string
	params   map[string]string

	// replicationMode reflects the parsed `replication` startup parameter.
	// Default ReplicationOff means a normal SQL session. ReplicationPhysical
	// or ReplicationLogical require pg_authid.rolreplication=true on the
	// authenticated role; the post-auth verifier enforces that.
	replicationMode ReplicationMode

	// unsafeConnection is the per-connection unsafe-connection opt-out. When true
	// the planner suppresses the unsafe-statement rejections for this connection
	// and the backend is pinned and quarantined (ReasonUnsafeConnection). It is a
	// one-way latch: it can be turned on — at connect time via the
	// `multigres.unsafe_connection` option, or mid-session via
	// `SET multigres.unsafe_connection = on` (the deprecated alias
	// `multigres.direct_connection` is also accepted) — but never off, since a
	// connection that has run under it may hold untracked backend state. The
	// backend is discarded at teardown.
	unsafeConnection bool

	// SCRAM-SHA-256 keys extracted during the client handshake, used for
	// passthrough authentication to the backing PostgreSQL. Nil for non-SCRAM
	// sessions. Zeroized in Close.
	scramClientKey []byte
	scramServerKey []byte

	// protocolVersion is the negotiated protocol version.
	protocolVersion protocol.ProtocolVersion

	// Current transaction state.
	txnStatus protocol.TransactionStatus

	// reportedParams is the value of each GUC_REPORT parameter this connection
	// has told the client, seeded by the startup ParameterStatus run. PostgreSQL
	// re-reports a parameter only when its value actually changes, so this is
	// what reportParameterStatus diffs against to avoid emitting a redundant
	// ParameterStatus for a SET that is a no-op (e.g. SET TimeZone='UTC' when
	// the session is already UTC). Written only from the connection's own
	// goroutine during startup and query handling.
	reportedParams map[string]string

	// state holds handler-specific connection state.
	// Handlers can store their own state here by calling SetConnectionState.
	// This allows different handler implementations to maintain their own state.
	state any

	// queryCancelMu protects queryCancelFunc and queryCancelForward.
	queryCancelMu sync.Mutex
	// queryCancelFunc cancels the current in-flight query context.
	// Set by BeginQueryCancel, cleared by EndQueryCancel.
	queryCancelFunc context.CancelCauseFunc
	// queryCancelForward, when set, is how a cancel request reaches the
	// in-flight query in place of cancelling its context. Set by
	// ForwardQueryCancel, cleared by BeginQueryCancel and EndQueryCancel.
	queryCancelForward func() bool

	// drain is what Listener.Shutdown uses to end the session.
	drain sessionDrain

	// closed indicates whether the connection has been closed.
	closed atomic.Bool

	// deferredPortalDescribe captures Describe('P') messages so an immediately
	// following Execute on the same portal can fold both into one backend
	// call via HandleExecute(includeDescribe=true). When the deferred state
	// is held and a non-Execute message arrives, resolveDeferredPortalDescribe
	// flushes it through HandleDescribe so the wire stays well-formed.
	//
	// Set by handleDescribe('P'); cleared by handleExecute on a name match,
	// by resolveDeferredPortalDescribe otherwise. Per-Conn state is fine —
	// the protocol guarantees one in-flight request per connection.
	deferredPortalDescribe     bool
	deferredPortalDescribeName string

	// pipelineContinues tells the handler, for the duration of one
	// HandleExecute call, whether more extended-protocol messages follow this
	// Execute before the next Sync — i.e. whether PostgreSQL would run the
	// statement inside the batch's implicit transaction instead of committing
	// it while the client waits on the Sync just behind it. Set by
	// handleExecute from a non-blocking peek at the next buffered message
	// byte (peekPipelineContinues); reset when the dispatch returns.
	pipelineContinues bool

	// batchErrored is true once an extended-query ErrorResponse has been
	// emitted in the current batch. Unlike discardingUntilSync it survives
	// until the batch boundary in serve(), so HandleSync can still see that
	// the batch failed (and must roll back, not commit, an implicit
	// transaction) after maybeDispatchDrain has already cleared the drain
	// flag for the Sync itself.
	batchErrored bool

	// discardingUntilSync is the extended-query error-recovery flag. Set
	// when an ErrorResponse is emitted from any extended-query handler
	// (Parse, Bind, Describe, Execute, Close); cleared only when
	// handleMessage observes Sync. While set, every other inbound message
	// — Parse/Bind/Describe/Execute/Close, a pipelined simple Query, or
	// anything else — is read off the wire and silently discarded — no
	// handler runs, no reply frame is emitted — matching PostgreSQL's
	// "reads and discards messages until a Sync message is reached" rule.
	// Without this gate, a CloseComplete (or ParseComplete, BindComplete,
	// etc.) emitted after ErrorResponse in the same pipelined batch
	// crashes strict drivers like Postgrex.
	discardingUntilSync bool

	// flushTimer is used for auto-flushing buffered writes.
	flushTimer *time.Timer

	// flushDelay is the delay before auto-flushing.
	flushDelay time.Duration

	// ctx is the context for this connection, cancelled when connection closes.
	ctx    context.Context
	cancel context.CancelFunc
}

// newConn creates a new connection.
func newConn(netConn net.Conn, listener *Listener, connectionID uint32) *Conn {
	ctx, cancel := context.WithCancel(context.TODO())

	c := &Conn{
		conn:           netConn,
		listener:       listener,
		connectionID:   connectionID,
		backendKeyData: generateBackendKey(),
		logger:         listener.logger.With("connection_id", connectionID),
		txnStatus:      protocol.TxnStatusIdle,
		flushDelay:     defaultFlushDelay,
		ctx:            ctx,
		cancel:         cancel,
		params:         make(map[string]string),
		state:          nil, // Handler will initialize its own state
	}

	// Use pooled readers.
	c.bufferedReader = listener.readersPool.Get().(*bufio.Reader)
	c.bufferedReader.Reset(netConn)

	return c
}

// Close closes the connection and releases resources.
func (c *Conn) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		// Already closed.
		return nil
	}

	c.cancel()
	c.zeroizeCredentials()
	c.returnPooledBuffers()

	return c.conn.Close()
}

// returnPooledBuffers releases the reader, read-buffer, and write-buffer
// resources back to their pools. Shared by Close() and DetachConn(), which
// must mirror each other's teardown order so neither leaks nor double-frees
// a pooled buffer.
func (c *Conn) returnPooledBuffers() {
	c.returnReader()
	// Defensive cleanup: if a handler panicked between readMessageBody
	// and its returnReadBuffer call, the inbound pool buffer is still
	// stashed on the Conn — release it now so the pool can recycle it.
	c.returnReadBuffer()
	// Same defense for the write side: a panic between startPacket and
	// writePacket leaves outboundPoolBuf set (writePacket's defer never
	// fires) and bufMu held. We can't re-lock here without deadlocking
	// our own goroutine, but this runs after concurrent access has
	// stopped so an unlocked Put is safe.
	c.returnOutboundBuffer()
	// End writer buffering (flushes and returns to pool). Flush errors
	// during teardown are uninteresting — we're closing the socket
	// next anyway — so swallow them here.
	_ = c.endWriterBuffering()
}

// zeroizeCredentials clears handler state and SCRAM passthrough keys so a
// post-mortem or memory dump cannot recover credentials for this session
// after close. Shared by Close() and DetachConn().
func (c *Conn) zeroizeCredentials() {
	// The state is set to nil so handlers should handle nil-checking.
	c.state = nil
	for i := range c.scramClientKey {
		c.scramClientKey[i] = 0
	}
	for i := range c.scramServerKey {
		c.scramServerKey[i] = 0
	}
	c.scramClientKey = nil
	c.scramServerKey = nil
}

// SetTxnStatus sets the protocol-level transaction status indicator.
// This value is sent in ReadyForQuery ('Z') messages to inform the client
// of the current transaction state:
//   - protocol.TxnStatusIdle ('I'): not in a transaction
//   - protocol.TxnStatusInBlock ('T'): in a transaction block
//   - protocol.TxnStatusFailed ('E'): in a failed transaction block
func (c *Conn) SetTxnStatus(status protocol.TransactionStatus) {
	c.txnStatus = status
}

// TxnStatus returns the current protocol-level transaction status.
func (c *Conn) TxnStatus() protocol.TransactionStatus {
	return c.txnStatus
}

// IsInTransaction returns true if the connection is currently in a transaction.
func (c *Conn) IsInTransaction() bool {
	return c.txnStatus == protocol.TxnStatusInBlock || c.txnStatus == protocol.TxnStatusFailed
}

// RemoteAddr returns the remote network address.
func (c *Conn) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

// LocalAddr returns the local network address.
func (c *Conn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

// ConnectionID returns the connection ID.
func (c *Conn) ConnectionID() uint32 {
	return c.connectionID
}

// Handler returns the protocol handler for this connection.
func (c *Conn) Handler() Handler {
	return c.handler
}

// DetachConn detaches the underlying network connection from this Conn and
// returns it along with any bytes the read buffer had already read ahead.
// After a successful call the Conn is closed for protocol use: a later Close()
// will not touch the returned socket, which the caller now owns.
//
// The caller MUST treat `buffered` as bytes that arrived before any subsequent
// socket read: prepend them to the read stream (e.g.
// io.MultiReader(bytes.NewReader(buffered), raw)). The write buffer is flushed
// before detaching, so writes may go straight to raw.
//
// Detach claims the close transition with the same CompareAndSwap that Close()
// uses, so it is mutually exclusive with Close(): a concurrent Close() either
// wins the CAS — in which case DetachConn returns an error and touches nothing —
// or loses it and short-circuits. Either way only one of them ever tears down
// c.conn or returns the pooled buffers, so there is no data race, double-free,
// or double-close. We claim teardown ourselves rather than leaning on a "later
// Close()" so the contract holds even if a concurrent closer is added later.
//
// The ordering here mirrors Close()'s teardown so detaching does not leak or
// double-free pooled buffers: the buffered read-ahead is captured before the
// reader is returned to the pool (the pool Resets readers to nil, discarding
// their buffer). Because the winning DetachConn owns teardown, every error path
// past the CAS must release resources itself — Close() will no-op. The caller
// owns and must close `raw`.
func (c *Conn) DetachConn() (raw net.Conn, buffered []byte, err error) {
	if !c.closed.CompareAndSwap(false, true) {
		return nil, nil, errors.New("pgwire: DetachConn on closed connection")
	}
	// We now own teardown; Close() will CAS-fail and no-op, so it no longer
	// reaches its c.cancel(). Cancel here exactly once.
	c.cancel()

	// On any error past this point we still own the socket — close it ourselves,
	// since Close() is now a no-op and would otherwise leak it. The caller has
	// already read any keys it needs (e.g. for SCRAM passthrough) before
	// detaching; zeroizeCredentials() mirrors Close()'s credential hygiene since
	// the CAS above makes a later Close() short-circuit before it can wipe these.
	fail := func(format string, args ...any) (net.Conn, []byte, error) {
		c.returnPooledBuffers()
		c.zeroizeCredentials()
		_ = c.conn.Close()
		c.conn = nil
		return nil, nil, fmt.Errorf(format, args...)
	}

	if err := c.flush(); err != nil {
		return fail("pgwire: flush before hijack: %w", err)
	}
	// Capture any read-ahead bytes before returning the reader to the pool;
	// returnReader Resets the reader to nil, which discards its buffer.
	if c.bufferedReader != nil {
		if n := c.bufferedReader.Buffered(); n > 0 {
			peeked, peekErr := c.bufferedReader.Peek(n)
			if peekErr != nil {
				return fail("pgwire: peek buffered bytes: %w", peekErr)
			}
			buffered = append([]byte(nil), peeked...) // copy; reader memory is reused
			if _, discardErr := c.bufferedReader.Discard(n); discardErr != nil {
				return fail("pgwire: discard buffered bytes: %w", discardErr)
			}
		}
	}

	c.returnPooledBuffers()
	c.zeroizeCredentials()

	raw = c.conn
	c.conn = nil // prevent a (CAS-failed, no-op) Close() from closing the hijacked socket
	return raw, buffered, nil
}

// User returns the authenticated user.
func (c *Conn) User() string {
	return c.user
}

// Database returns the database name.
func (c *Conn) Database() string {
	return c.database
}

// ReplicationMode returns the parsed `replication` startup parameter for this
// connection. ReplicationOff means the client did not request a replication
// connection (or sent replication=false).
func (c *Conn) ReplicationMode() ReplicationMode {
	return c.replicationMode
}

// UnsafeConnection reports whether this connection is running in unsafe-pooler
// mode (see Conn.unsafeConnection). Once latched on it never turns off.
func (c *Conn) UnsafeConnection() bool {
	return c.unsafeConnection
}

// CanCreateMigration reports whether the authenticated role could itself
// perform the logical-replication setup a migration drives. Trust-auth
// connections used in tests have no cached credentials and fail closed to
// false, matching the rest of the codebase's fail-closed handling of an
// unverifiable privilege check.
func (c *Conn) CanCreateMigration() bool {
	return c.credentials != nil && c.credentials.CanCreateMigration
}

// LatchUnsafeConnection turns unsafe connection on for this connection. It is a
// one-way latch (never turned off). Idempotent. Called from the connect-time
// option handling and the `SET multigres.unsafe_connection` primitive.
func (c *Conn) LatchUnsafeConnection() {
	c.unsafeConnection = true
}

// ScramClientKey returns the SCRAM-SHA-256 ClientKey extracted during the
// client's authentication handshake, or nil if the session did not
// authenticate via SCRAM. Used for passthrough auth to backend PostgreSQL.
func (c *Conn) ScramClientKey() []byte {
	return c.scramClientKey
}

// ScramServerKey returns the SCRAM-SHA-256 ServerKey from the user's
// verifier, or nil if the session did not authenticate via SCRAM.
func (c *Conn) ScramServerKey() []byte {
	return c.scramServerKey
}

// GetStartupParams returns the startup parameters sent by the client,
// excluding 'user' and 'database' which are handled separately.
func (c *Conn) GetStartupParams() map[string]string {
	result := make(map[string]string, len(c.params))
	for k, v := range c.params {
		if k == "user" || k == "database" {
			continue
		}
		result[k] = v
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

// Context returns the connection's context.
func (c *Conn) Context() context.Context {
	return c.ctx
}

// GetConnectionState returns the handler-specific connection state.
// Returns nil if no state has been set.
func (c *Conn) GetConnectionState() any {
	return c.state
}

// SetConnectionState sets the handler-specific connection state.
// This allows handlers to store their own state per connection.
func (c *Conn) SetConnectionState(state any) {
	c.state = state
}

// BackendKeyData returns the secret key for this connection.
func (c *Conn) BackendKeyData() uint32 {
	return c.backendKeyData
}

// BeginQueryCancel creates a child context for the current query that can be
// independently canceled. Returns the query context that should be passed to
// handler methods. Must be paired with EndQueryCancel.
func (c *Conn) BeginQueryCancel() context.Context {
	c.queryCancelMu.Lock()
	defer c.queryCancelMu.Unlock()

	queryCtx, cancel := context.WithCancelCause(c.operationContext())
	c.queryCancelFunc = cancel
	c.queryCancelForward = nil
	return queryCtx
}

// EndQueryCancel clears the query cancel function, signaling that no query
// is in flight. Calls the cancel function with nil to release context resources.
func (c *Conn) EndQueryCancel() {
	c.queryCancelMu.Lock()
	defer c.queryCancelMu.Unlock()

	if c.queryCancelFunc != nil {
		c.queryCancelFunc(nil)
		c.queryCancelFunc = nil
	}
	c.queryCancelForward = nil
}

// ForwardQueryCancel sets how a cancel request reaches the in-flight query
// from now until the query ends (EndQueryCancel) or the next call. With
// forward set, CancelQuery calls it and leaves the query context alone when
// it returns true; when it returns false the context is cancelled as if
// forward had not been set. A nil forward restores cancelling the context.
//
// A handler uses it for a query that something else can interrupt without
// abandoning the work in flight: the gateway forwards the cancel to the
// PostgreSQL backend a reserved connection runs the query on, so that the
// query ends with PostgreSQL's own error and the reservation survives.
//
// It is the handler's to call, from the goroutine that runs the query.
// forward runs on the goroutine that delivers the cancel request, at most
// once per request, and must return in bounded time.
func (c *Conn) ForwardQueryCancel(forward func() bool) {
	c.queryCancelMu.Lock()
	defer c.queryCancelMu.Unlock()

	c.queryCancelForward = forward
}

// CancelQuery cancels the in-flight query on this connection.
// Returns true if a query was in flight and was canceled.
func (c *Conn) CancelQuery() bool {
	c.queryCancelMu.Lock()
	cancel := c.queryCancelFunc
	forward := c.queryCancelForward
	if cancel == nil {
		c.queryCancelMu.Unlock()
		return false
	}
	if forward == nil {
		cancel(errQueryCanceled)
		c.queryCancelFunc = nil
		c.queryCancelMu.Unlock()
		return true
	}
	// forward makes a request of its own, so it runs without the mutex: the
	// query's goroutine takes the mutex when the query ends.
	c.queryCancelMu.Unlock()

	if forward() {
		return true
	}
	// Not forwarded: cancel the context of the query the request arrived
	// for. If that query has ended meanwhile, its context is already done and
	// this does nothing, so a query that began after it is not cancelled.
	cancel(errQueryCanceled)
	return true
}

// PipelineContinues reports whether, during a HandleExecute call, the next
// inbound message is known to be something other than Sync — i.e. the client
// is pipelining and PostgreSQL would run this statement inside the batch's
// implicit transaction rather than committing it while the client waits on
// the Sync just behind it. True also when the next message has not arrived
// yet and the answer is unknowable (see peekPipelineContinues). Only
// meaningful while a HandleExecute dispatched by this server is on the
// stack; false otherwise.
func (c *Conn) PipelineContinues() bool {
	return c.pipelineContinues
}

// SetPipelineContinuesForTest sets the flag PipelineContinues reports, for
// handler tests that call HandleExecute directly. Production code must not
// call it: handleExecute sets the flag from peekPipelineContinues.
func (c *Conn) SetPipelineContinuesForTest(v bool) {
	c.pipelineContinues = v
}

// BatchErrored reports whether an extended-query ErrorResponse has been
// emitted in the current batch. It stays set through the batch's Sync (unlike
// the drain flag, which Sync clears before dispatch), so HandleSync can tell
// a failed batch from a successful one. Reset at the batch boundary in
// serve().
func (c *Conn) BatchErrored() bool {
	return c.batchErrored
}

// SetBatchErroredForTest sets the flag BatchErrored reports, for handler
// tests. Production code must not call it: writeExtendedQueryError and
// handleSync set the flag, and the serve loop's batch boundary clears it.
func (c *Conn) SetBatchErroredForTest(v bool) {
	c.batchErrored = v
}

// queryContextError maps context-related errors to the appropriate PostgreSQL
// protocol error. Fatal diagnostics take priority because readiness is unsafe;
// otherwise cancel requests take priority since they indicate explicit user action. If no context-related error is detected, the original error is
// returned unchanged.
func queryContextError(queryCtx context.Context, err error) error {
	if err == nil || fatalDiagnostic(err) != nil {
		return err
	}
	// Shutdown sets errAdminShutdown as the cause when it terminates the session.
	if errors.Is(context.Cause(queryCtx), errAdminShutdown) {
		return errAdminShutdown
	}
	// CancelRequest sets errQueryCanceled as the cause on the query context.
	if errors.Is(context.Cause(queryCtx), errQueryCanceled) {
		return errQueryCanceled
	}
	// Statement timeout: the handler applies context.WithTimeout for statement
	// timeouts, and DeadlineExceeded propagates up through the error chain.
	if errors.Is(err, context.DeadlineExceeded) {
		return mterrors.NewStatementTimeout()
	}
	return err
}

// returnReader returns the buffered reader to the pool.
func (c *Conn) returnReader() {
	c.bufMu.Lock()
	defer c.bufMu.Unlock()

	if c.bufferedReader != nil {
		c.bufferedReader.Reset(nil)
		c.listener.readersPool.Put(c.bufferedReader)
		c.bufferedReader = nil
	}
}

// startWriterBuffering begins buffering writes.
func (c *Conn) startWriterBuffering() {
	c.bufMu.Lock()
	defer c.bufMu.Unlock()

	if c.bufferedWriter == nil {
		c.bufferedWriter = c.listener.writersPool.Get().(*bufio.Writer)
		c.bufferedWriter.Reset(c.conn)
	}
}

// flush flushes any buffered writes.
func (c *Conn) flush() error {
	c.bufMu.Lock()
	defer c.bufMu.Unlock()

	if c.bufferedWriter != nil {
		return c.bufferedWriter.Flush()
	}
	return nil
}

// Flush flushes any buffered writes to the client.
// This is exposed for external callers (like gateway handler) that need to
// ensure messages are sent immediately (e.g., CopyInResponse).
func (c *Conn) Flush() error {
	return c.flush()
}

// endWriterBuffering flushes any remaining buffered data and returns
// the writer to the pool. Returns the Flush error (broken-pipe, write
// timeout, etc.) so callers in the serve() loop can propagate it for
// connection-level cleanup; the writer is still detached and pooled
// even when Flush fails, so the connection state is consistent.
func (c *Conn) endWriterBuffering() error {
	c.bufMu.Lock()
	defer c.bufMu.Unlock()

	if c.bufferedWriter == nil {
		return nil
	}

	flushErr := c.bufferedWriter.Flush()

	// Return to pool regardless of flush outcome — the writer is in
	// a defined state (Reset clears its internal cursors), and
	// stranding it on the Conn would leak the pooled buffer.
	c.bufferedWriter.Reset(nil)
	c.listener.writersPool.Put(c.bufferedWriter)
	c.bufferedWriter = nil
	return flushErr
}

// abortWriterBuffering discards buffered bytes and returns the writer to its
// pool without flushing. It is used when the pgwire stream ends inside a frame:
// flushing or appending an ErrorResponse would expose malformed protocol data.
func (c *Conn) abortWriterBuffering() {
	c.bufMu.Lock()
	defer c.bufMu.Unlock()

	if c.bufferedWriter == nil {
		return
	}
	c.bufferedWriter.Reset(nil)
	c.listener.writersPool.Put(c.bufferedWriter)
	c.bufferedWriter = nil
}

// canSendPlaintextStartupError reports whether a best-effort plaintext
// ErrorResponse during the startup phase would be intelligible to the
// client. If the client sent SSLRequest and the server already answered
// 'S' but the TLS handshake hasn't completed, the underlying conn is
// still plaintext while the client is waiting for encrypted bytes — so
// any plaintext write would surface as garbage. Likewise a failed
// direct-TLS attempt (directTLSFailed): the client opened with a TLS
// ClientHello, so only TLS alerts — already sent by crypto/tls where
// applicable — make sense on the wire. Every other startup state (raw
// plaintext or fully upgraded TLS) can carry the reply.
func (c *Conn) canSendPlaintextStartupError() bool {
	if c.directTLSFailed || c.proxyProtocolFailed {
		return false
	}
	return !(c.sslDone && c.tlsConfig != nil && !c.tlsHandshakeComplete)
}

// generateBackendKey generates a cryptographically secure random backend key for cancellation.
// The backend key is sent to the client in the BackendKeyData message and is used
// to authenticate query cancellation requests.
func generateBackendKey() uint32 {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		// Fallback to time-based key if crypto/rand fails (should never happen).
		// This maintains backward compatibility with the TODO implementation.
		return uint32(time.Now().UnixNano() & 0xFFFFFFFF)
	}
	return binary.BigEndian.Uint32(b[:])
}

// serve is the main command processing loop for the connection.
// It reads messages from the client and processes them until the connection is closed.
//
// Write buffering is managed at this level rather than per-handler. The
// pgwire client pipelines a batch of extended-protocol messages
// (Parse + Bind + Describe + Execute + Sync) and only blocks reading
// after Sync — so coalescing the six reply messages into one syscall
// per batch matches what the client is actually waiting on, and drops
// the syscall.write count by ~5x on sysbench prepared workloads.
//
// The window opens lazily via startWriterBuffering() before each
// handleMessage call (idempotent: no-op if already attached) and is
// released back to the writer pool on flush boundaries — Sync, Flush,
// simple Query, and the error path. That keeps the steady-state for
// pipelined batches at one buffer / one flush, while still returning
// the writer to the pool when the connection genuinely idles between
// batches.
func (c *Conn) serve() error {
	// Bound the startup phase (SSL/GSS negotiation, StartupMessage, SCRAM
	// exchange) — equivalent to PostgreSQL's authentication_timeout. A
	// stalled or malicious client cannot pin this goroutine past the
	// deadline. The deadline is cleared once authentication completes so
	// the main command loop runs without an I/O timeout.
	startupDeadlineSet := false
	if d := c.listener.authenticationTimeout; d > 0 {
		if err := c.conn.SetDeadline(time.Now().Add(d)); err == nil {
			startupDeadlineSet = true
		} else {
			c.logger.Warn("failed to set startup deadline", "error", err)
		}
	}

	// First, handle the startup phase.
	if err := c.handleStartup(); err != nil {
		if errors.Is(err, io.EOF) {
			c.logger.Debug("client disconnected before startup")
			return nil
		}
		// errAuthRejected: a FATAL was already sent during the auth flow;
		// no AuthenticationOk was emitted and the connection was not
		// registered. Skip the command loop entirely so a misbehaving
		// client cannot send messages on a half-completed session, and
		// don't write a second error frame.
		if errors.Is(err, errAuthRejected) {
			c.logger.Debug("client rejected during startup; FATAL already sent")
			return nil
		}
		// Map a deadline-exceeded I/O error during startup to a clean
		// PG-format FATAL with SQLSTATE 08006 so libpq surfaces it as
		// "canceling authentication due to timeout" instead of a raw
		// I/O timeout. The startup deadline is still active here — any
		// write would inherit the expired deadline and fail — so clear
		// it first using a brief grace window for the error reply.
		if startupDeadlineSet && errors.Is(err, os.ErrDeadlineExceeded) {
			c.logger.Warn("startup phase timed out",
				"timeout", c.listener.authenticationTimeout,
				"remote_addr", c.RemoteAddr())
			if c.canSendPlaintextStartupError() {
				// Brief grace window: long enough to flush the error
				// to a well-behaved client, short enough that a wedged
				// client can't keep this goroutine pinned.
				_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				_ = c.writePgDiagnosticResponse(protocol.MsgErrorResponse, mterrors.NewAuthenticationTimeout())
				_ = c.flush()
			}
			// Return the sentinel so handleConnection can suppress its
			// redundant Error log without also swallowing unrelated
			// deadline-exceeded errors that future code paths may surface.
			return errAuthenticationTimeout
		}
		c.logger.Error("startup failed", "error", err)
		// Set a brief write-deadline grace window so the best-effort
		// error reply doesn't race against the still-active auth
		// deadline (which may fire mid-write on a slow client).
		if startupDeadlineSet {
			_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		}
		// Try to send an error response before closing — but only if
		// it would be intelligible. Same SSL-accepted-but-handshake-
		// pending guard as the timeout path above: a plaintext
		// ErrorResponse on a connection where the client expects
		// encrypted bytes would surface as garbage.
		if c.canSendPlaintextStartupError() {
			// If the error is already a PgDiagnostic (e.g., duplicate
			// SSLRequest with native SQLSTATE), send it directly.
			// Otherwise, wrap with MTE01.
			var diag *mterrors.PgDiagnostic
			if errors.As(err, &diag) {
				_ = c.writePgDiagnosticResponse(protocol.MsgErrorResponse, diag)
			} else {
				_ = c.writeError(mterrors.MTE01.NewWithDetail(err.Error()))
			}
			_ = c.flush()
		}
		return err
	}

	// Cancel requests close the connection inside handleStartup and
	// return nil — there is no authenticated session to enter the
	// command loop for, and SetDeadline on the closed fd would fail
	// and surface as a spurious Error log. Bail out cleanly here.
	if c.closed.Load() {
		return nil
	}

	// Authentication complete — clear the startup deadline before the
	// command loop. Subsequent reads must not inherit the auth-phase
	// deadline (idle clients are normal, not a protocol violation). If
	// the clear fails (rare — typically only when the fd is already
	// closed), abort instead of entering the loop with a stale deadline
	// that would trip the very next read.
	if startupDeadlineSet {
		if err := c.conn.SetDeadline(time.Time{}); err != nil {
			c.logger.Error("failed to clear startup deadline; tearing down connection",
				"error", err)
			return fmt.Errorf("clear startup deadline: %w", err)
		}
	}

	// A logical-replication (replication=database) connection is tunneled
	// byte-for-byte to the PRIMARY pooler rather than processed as a stream
	// of SQL commands. If the handler exposes the replication capability,
	// hand the authenticated socket over to it now. Physical replication
	// (ReplicationPhysical) is intentionally left to the command loop.
	if c.replicationMode == ReplicationLogical {
		if rh, ok := c.handler.(ReplicationHandler); ok {
			return rh.HandleReplicationStream(c.ctx, c)
		}
		// No replication handler installed: fall through to the existing
		// command loop.
	}

	// Main command loop. Startup already sent ReadyForQuery, so the first
	// frontend message is the start of a new command cycle. For extended query
	// protocol, only Sync completes that cycle and returns to ReadyForQuery;
	// Parse/Bind/Execute/Flush/etc. remain within the same cycle.
	c.enterCommandLoop()
	waitingForCommand := true
	for {
		// Check if connection is closed.
		if c.closed.Load() {
			return nil
		}

		// Read the message type (1 byte). If the handler manages
		// idle_session_timeout, arm a read deadline only while waiting for the
		// first client message of a new command cycle in an idle transaction state.
		// Clear it as soon as a byte arrives so message-body reads and query
		// execution are not accidentally governed by the idle-session clock.
		//
		// Listener.Shutdown ends the session here too, with admin_shutdown
		// (see sessionDrain).
		idleDeadlineArmed, end, err := c.beginMessageWait(waitingForCommand)
		if err != nil {
			c.logger.Error("failed to arm idle_session_timeout", "error", err)
			return err
		}
		if end {
			c.sendAdminShutdown()
			return nil
		}
		msgType, err := c.ReadMessageType()
		end, clearErr := c.endMessageWait(idleDeadlineArmed, err)
		if clearErr != nil {
			c.logger.Error("failed to clear read deadline", "error", clearErr)
			return clearErr
		}
		if end {
			c.sendAdminShutdown()
			return nil
		}
		if err != nil {
			if idleDeadlineArmed && isNetTimeout(err) {
				return c.handleIdleSessionTimeout()
			}
			// EOF or connection error - close gracefully.
			if errors.Is(err, io.EOF) {
				c.logger.Debug("client closed connection")
				return nil
			}
			c.logger.Error("error reading message type", "error", err)
			return err
		}
		waitingForCommand = false

		// Open a buffering window if one isn't already attached. Per-
		// handler bodies no longer manage this themselves; they just
		// write packets and let the loop decide when to flush.
		c.startWriterBuffering()

		// Process the message based on type.
		if err := c.handleMessage(msgType); err != nil {
			if errors.Is(err, io.EOF) {
				c.logger.Debug("client closed connection")
				return nil
			}
			// A FATAL ErrorResponse is already on the wire; PostgreSQL closes
			// without a ReadyForQuery, so flush and tear down without emitting
			// any further frames.
			if errors.Is(err, errFatalDiagnosticSent) {
				_ = c.endWriterBuffering()
				return nil
			}
			// The client is still inside an incomplete DataRow. No subsequent
			// pgwire frame would be parseable, so discard buffered output and close.
			if errors.Is(err, errIncompleteDataRow) {
				c.abortWriterBuffering()
				return err
			}
			// PostgreSQL closes the connection without emitting a pgwire error
			// when a frontend frame exceeds PQ_LARGE_MESSAGE_LIMIT.
			if errors.Is(err, errFrontendMessageTooLarge) {
				c.abortWriterBuffering()
				return err
			}
			// Shutdown interrupted the read of the rest of this message.
			if c.interruptedByShutdown(err) {
				c.sendAdminShutdown()
				return nil
			}
			c.logger.Error("error handling message", "type", string(msgType), "error", err)
			// Send error response and continue (unless it's a fatal error).
			_ = c.writeError(mterrors.MTD03.NewWithDetail(err.Error()))
			_ = c.writeReadyForQuery()
			// Best-effort flush of the error reply. Already returning
			// the original handler error, so swallow flush errors here.
			_ = c.endWriterBuffering()
			// For now, close connection on any error.
			return err
		}

		// Flush at end-of-batch boundaries. For pipelined messages
		// (Parse / Bind / Describe / Execute / Close) the buffer
		// stays attached so the next inbound message in the same
		// batch lands in the same flush. Flush errors here mean the
		// socket is broken — propagate so serve() can tear down the
		// connection instead of looping until the next ReadMessageType
		// fails (which would lose the original write-error context).
		// MsgSync and MsgQuery are normally end-of-batch boundaries: flush
		// and release the writer back to the pool so an idle connection
		// doesn't pin a 16 KB writer between batches, and let the next
		// loop iteration arm idle_session_timeout.
		//
		// A MsgQuery pipelined during extended-query error drain is the
		// exception: maybeDispatchDrain discards it like any other message
		// without dispatching or clearing c.discardingUntilSync, so it is
		// NOT a boundary — Sync is still pending. Treating it as one here
		// would let idle_session_timeout arm before the client sends the
		// required Sync, closing the connection out from under a client
		// that is still mid-batch.
		//
		// MsgFlush itself flushes inside handleMessage (and stays
		// buffered, since more pipelined messages typically follow);
		// it doesn't need a release here.
		// MsgFunctionCall is its own cycle boundary: the (rejection)
		// ErrorResponse + ReadyForQuery written by handleMessage must reach the
		// client now — no Sync will follow.
		isBatchBoundary := msgType == protocol.MsgSync || msgType == protocol.MsgFunctionCall ||
			(msgType == protocol.MsgQuery && !c.discardingUntilSync)
		if isBatchBoundary {
			if err := c.endWriterBuffering(); err != nil {
				c.logger.Error("flush at batch boundary failed", "type", string(msgType), "error", err)
				return err
			}
			waitingForCommand = true
			// The batch is over; an error in it no longer concerns the next one.
			c.batchErrored = false
		}
	}
}

// armIdleSessionTimeout applies the effective idle_session_timeout as a read
// deadline while the server is waiting for the first client message of a new
// command cycle. PostgreSQL's idle_session_timeout is armed around
// ReadyForQuery/ReadCommand, not between every extended-protocol message, and it
// applies only when the session is idle outside a transaction.
// Returns true when a timeout deadline was armed for the next ReadMessageType.
func (c *Conn) armIdleSessionTimeout(waitingForCommand bool) (bool, error) {
	if !waitingForCommand {
		return false, nil
	}
	provider, ok := c.handler.(IdleSessionTimeoutProvider)
	if !ok {
		return false, nil
	}
	if c.txnStatus != protocol.TxnStatusIdle {
		return false, nil
	}

	timeout := provider.IdleSessionTimeout(c)
	if timeout <= 0 {
		return false, nil
	}
	return true, c.conn.SetReadDeadline(time.Now().Add(timeout))
}

func isNetTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// handleIdleSessionTimeout sends the PostgreSQL-native FATAL 57P05 error and
// then lets the connection teardown path close the socket. Write/flush errors
// are not returned: the timeout already decided to terminate the session, and a
// concurrent client disconnect should not surface as a noisy handler error.
func (c *Conn) handleIdleSessionTimeout() error {
	c.logger.Debug("idle_session_timeout expired; closing connection")
	_ = c.conn.SetReadDeadline(time.Time{})
	// Brief grace window: long enough to flush the FATAL to a well-behaved
	// client, short enough that a wedged client can't keep this goroutine
	// pinned after the idle-session timeout has already decided to terminate
	// the session.
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	c.startWriterBuffering()
	_ = c.writePgDiagnosticResponse(protocol.MsgErrorResponse, mterrors.NewIdleSessionTimeout())
	_ = c.endWriterBuffering()
	return nil
}

// handleMessage processes a single message from the client.
//
// A Describe('P') is held by handleDescribe in case the very next message is
// Execute on the same portal — that pair is fused into one backend call. Any
// other message (including a follow-up Describe of either type) flushes the
// held state here first so the wire reply order matches what an unfused
// Describe(P)+Execute would produce.
//
// Extended-query error recovery: once an ErrorResponse has been emitted in
// the current batch, c.discardingUntilSync is set and every subsequent
// message — Parse / Bind / Describe / Execute / Close, or a pipelined
// simple Query — is read off the wire and discarded here without
// dispatching to a handler. Sync is the only message that clears the flag
// and proceeds to handleSync (which emits the ReadyForQuery the client is
// waiting on). This matches PostgreSQL's documented behavior and prevents
// the post-error frames (notably CloseComplete) that crash strict drivers.
func (c *Conn) handleMessage(msgType byte) error {
	if handled, err := c.maybeDispatchDrain(msgType); handled {
		return err
	}

	switch msgType {
	case protocol.MsgExecute:
		// handleExecute consumes the deferred describe directly (it folds
		// it into the backend call rather than flushing it separately).
		// handleExecute itself re-checks the drain flag after the
		// fallback resolveDeferredPortalDescribe path.
		return c.handleExecute()

	case protocol.MsgTerminate:
		c.logger.Debug("received termination message")
		return io.EOF // Signal connection should close
	}

	// Every other message must run after any pending portal describe is
	// flushed so the wire stays well-formed.
	if err := c.resolveDeferredPortalDescribe(); err != nil {
		return err
	}
	// resolveDeferredPortalDescribe may have flushed via HandleDescribe
	// and entered drain mode by emitting an ErrorResponse. In that case
	// the inbound message that triggered the flush (Parse/Bind/Close/…)
	// must also be discarded — otherwise its reply frame would land
	// between ErrorResponse and ReadyForQuery and crash strict drivers.
	if handled, err := c.maybeDispatchDrain(msgType); handled {
		return err
	}

	switch msgType {
	case protocol.MsgQuery:
		return c.handleQuery()

	case protocol.MsgParse:
		return c.handleParse()

	case protocol.MsgBind:
		return c.handleBind()

	case protocol.MsgDescribe:
		return c.handleDescribe()

	case protocol.MsgClose:
		return c.handleClose()

	case protocol.MsgSync:
		return c.handleSync()

	case protocol.MsgFlush:
		// Read and discard the message length (Int32, always 4: just
		// the length field itself). The 'H' type byte was already
		// consumed by serve()'s ReadMessageType; if we don't consume
		// the length here, the next ReadMessageType picks up 0x00
		// and treats it as a bogus type.
		bodyLen, err := c.ReadMessageLength()
		if err != nil {
			return fmt.Errorf("failed to read Flush message length: %w", err)
		}
		if bodyLen != 0 {
			if _, err := c.readMessageBody(bodyLen); err != nil {
				return fmt.Errorf("failed to read Flush message body: %w", err)
			}
			c.returnReadBuffer()
			return c.writeExtendedProtocolViolation("invalid Flush message",
				fmt.Errorf("expected empty body, got %d bytes", bodyLen))
		}
		// Push any buffered bytes (including a deferred Describe('P')
		// that resolveDeferredPortalDescribe flushed into the buffer
		// just above) out to the client. We do this here rather than
		// in serve()'s post-dispatch so direct callers of
		// handleMessage(MsgFlush) — e.g. the unit tests in
		// extended_query_test.go — see the same client-visible
		// behavior as the production read loop. The buffer stays
		// attached: more pipelined messages typically follow.
		return c.flush()

	case protocol.MsgFunctionCall:
		// The fast-path function call protocol is not supported: reject it
		// explicitly with 0A000 (feature_not_supported) and keep the session
		// alive. FunctionCall acts as its own cycle boundary in the protocol
		// (the backend replies FunctionCallResponse-or-ErrorResponse plus
		// ReadyForQuery without a Sync), so we answer ErrorResponse +
		// ReadyForQuery. The frame is still a normal length-prefixed frontend
		// message — drain it first so we never read its body bytes as message
		// types. libpq's large-object API (psql \lo_*, pg_dump with blobs,
		// JDBC LargeObjectManager) is the main remaining user of fast-path;
		// implementing passthrough is tracked as future work.
		if err := c.discardMessageBody(); err != nil {
			return fmt.Errorf("failed to discard unsupported FunctionCall message: %w", err)
		}
		if err := c.writeError(mterrors.NewFeatureNotSupported("fast-path function call protocol is not supported")); err != nil {
			return err
		}
		return c.writeReadyForQuery()

	case protocol.MsgCopyData, protocol.MsgCopyDone, protocol.MsgCopyFail:
		// A COPY ... FROM STDIN that ended early (it failed to start, or was
		// cancelled or failed part-way) leaves the frontend still sending its
		// data: it learns that the COPY is over only when it reads the
		// ErrorResponse. Accept and ignore these messages, as PostgreSQL does,
		// rather than drop the connection. A COPY in progress reads its own
		// messages and never comes through here.
		if err := c.discardMessageBody(); err != nil {
			return fmt.Errorf("failed to discard COPY message outside COPY: %w", err)
		}
		return nil

	default:
		return fmt.Errorf("unsupported message type: %c (0x%02x)", msgType, msgType)
	}
}

// handleQuery handles a 'Q' (Query) message - simple query protocol.
// Supports multiple statements in a single query (e.g., "SELECT 1; SELECT 2;").
//
// The buffering window is opened by the serve() loop and torn down
// (flushed + writer returned to the pool) after this returns, since
// MsgQuery is treated as a flush boundary. So we just write packets
// here and let the loop handle the syscall.
func (c *Conn) handleQuery() error {
	// Read the query string.
	queryStr, err := c.readQueryMessage()
	if err != nil {
		return fmt.Errorf("reading query message: %w", err)
	}

	// SQL can contain credentials. Leave SQL-aware logging to the handler,
	// which can redact statements after parsing them.
	c.logger.Debug("received query")

	// Create a cancelable query context so cancel requests can interrupt this query.
	queryCtx := c.BeginQueryCancel()
	defer c.EndQueryCancel()

	// Track state for current result set.
	// This is reset when we complete a result set (when CommandTag is set).
	sentRowDescription := false
	passthroughRowInProgress := false

	// Execute the query via the handler with streaming callback.
	// The callback will be invoked multiple times for:
	// 1. Large result sets (streamed in chunks)
	// 2. Multiple statements in a single query (each potentially with large result sets)
	err = c.handler.HandleQuery(queryCtx, c, queryStr, func(ctx context.Context, result *sqltypes.Result) error {
		// Handle empty query (nil result signals empty query).
		if result == nil {
			return c.writeEmptyQueryResponse()
		}

		// Send notices immediately (zero-buffering delivery).
		// Notices may arrive as standalone Results (no rows/CommandTag) from the gRPC
		// streaming path, or bundled with the final Result that has a CommandTag.
		for _, notice := range result.Notices {
			if err := c.writeNoticeResponse(notice); err != nil {
				return fmt.Errorf("writing notice response: %w", err)
			}
			if err := c.flush(); err != nil {
				return fmt.Errorf("flushing notice response: %w", err)
			}
		}

		// On first callback with fields for this result set, send RowDescription.
		// Use nil check (not len > 0) because zero-column results (e.g., "select union select")
		// have a non-nil empty Fields slice and still require a RowDescription message.
		if !sentRowDescription && result.Fields != nil {
			if err := c.writeRowDescription(result.Fields); err != nil {
				return fmt.Errorf("writing row description: %w", err)
			}
			sentRowDescription = true
		}

		// Send data rows: the opaque passthrough block verbatim if present,
		// otherwise the structured rows one frame at a time.
		if err := c.writeResultRows(result); err != nil {
			return err
		}
		if result.PassthroughBlock != nil {
			passthroughRowInProgress = result.PassthroughRowInProgress
		}

		// If CommandTag is set, this is the last packet of the current result set.
		if result.CommandTag != "" {
			if err := c.writeCommandComplete(result.CommandTag); err != nil {
				return fmt.Errorf("writing command complete: %w", err)
			}

			// Reset state for next result set (if any).
			sentRowDescription = false
		}

		// Report changed GUC_REPORT parameters. PostgreSQL reports them just
		// before ReadyForQuery (postgres.c), so after any CommandComplete above.
		// They ride the SET/RESET result on the local set_config path, and arrive
		// as their own CommandTag-less result on the routed (in-transaction /
		// ROLLBACK) path; either way reportParameterStatus drops the ones whose
		// value did not actually change.
		if err := c.reportParameterStatuses(result.ParameterStatus); err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		err = queryContextError(queryCtx, err)
		// Diagnostics can echo SQL literals too; log only their SQLSTATE here.
		c.logger.Error("query execution failed", "sqlstate", mterrors.ExtractSQLSTATE(err))
		if passthroughRowInProgress {
			return fmt.Errorf("%w: %w", errIncompleteDataRow, err)
		}
		if writeErr := c.writeError(err); writeErr != nil {
			return writeErr
		}
		// A relayed FATAL ends the session: PostgreSQL sends the
		// ErrorResponse and closes without a ReadyForQuery.
		if diag := fatalDiagnostic(err); diag != nil {
			c.logger.Info("relayed FATAL diagnostic; closing connection", "sqlstate", diag.Code)
			return errFatalDiagnosticSent
		}
	}

	// Send ReadyForQuery after all statements have been processed.
	// serve() flushes the buffer once we return.
	return c.writeReadyForQuery()
}

// preserveExtendedQueryError returns err unchanged when it already carries a
// structured PostgreSQL diagnostic, so the client sees the real SQLSTATE the
// handler produced (e.g. 42601 syntax_error from the parser on Parse, 26000
// invalid_sql_statement_name for a missing prepared statement on Bind/Describe,
// 34000 invalid_cursor_name for a missing portal on Describe). Only an opaque
// error with no SQLSTATE is wrapped with fallback, which marks a genuinely
// internal failure of the extended-query step. Drivers branch on these
// SQLSTATEs, so blanket-wrapping a structured error as an internal MTDxx code
// (which clients read as a proxy bug) would be a real protocol divergence from
// PostgreSQL — see the pgproto conformance suite's bind_before_parse and
// describe_unknown corpus files.
func preserveExtendedQueryError(err error, fallback *mterrors.MTError) error {
	var diag *mterrors.PgDiagnostic
	if errors.As(err, &diag) {
		return err
	}
	return fallback.NewWithDetail(err.Error())
}

func protocolViolation(message string, err error) *mterrors.PgDiagnostic {
	detail := ""
	if err != nil {
		detail = err.Error()
	}
	return mterrors.NewPgError("ERROR", mterrors.PgSSProtocolViolation, message, detail)
}

func (c *Conn) writeExtendedProtocolViolation(message string, err error) error {
	return c.writeExtendedQueryError(protocolViolation(message, err))
}

func requireMessageConsumed(reader *MessageReader, messageType string) error {
	if remaining := reader.Remaining(); remaining != 0 {
		return fmt.Errorf("invalid %s message: %d trailing bytes", messageType, remaining)
	}
	return nil
}

const (
	parameterTypeOIDWireSize = 4
	formatCodeWireSize       = 2
	parameterLengthWireSize  = 4
)

// handleParse handles a 'P' (Parse) message - extended query protocol.
// Parse message format:
// - Statement name (string, null-terminated)
// - Query string (string, null-terminated)
// - Number of parameter data types (int16)
// - Parameter data type OIDs ([]uint32)
//
// The buffering window is opened by serve(); we leave it attached on
// return so the next pipelined message in the same batch lands in
// the same flush. Sync (or an explicit Flush) is what pushes bytes
// to the client.
func (c *Conn) handleParse() error {
	// Read message length.
	bodyLen, err := c.ReadMessageLength()
	if err != nil {
		return fmt.Errorf("failed to read Parse message length: %w", err)
	}

	// Read message body.
	buf, err := c.readMessageBody(bodyLen)
	if err != nil {
		return fmt.Errorf("failed to read Parse message body: %w", err)
	}
	defer c.returnReadBuffer()

	// Parse the message.
	reader := NewMessageReader(buf)

	stmtName, err := reader.ReadString()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Parse message", fmt.Errorf("failed to read statement name: %w", err))
	}

	queryStr, err := reader.ReadString()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Parse message", fmt.Errorf("failed to read query string: %w", err))
	}

	paramCount, err := reader.ReadUint16()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Parse message", fmt.Errorf("failed to read parameter count: %w", err))
	}
	if int(paramCount) > reader.Remaining()/parameterTypeOIDWireSize {
		return c.writeExtendedProtocolViolation("invalid Parse message",
			fmt.Errorf("parameter type count %d exceeds remaining message body", paramCount))
	}

	paramTypes := make([]uint32, int(paramCount))
	for i := range paramCount {
		oid, err := reader.ReadUint32()
		if err != nil {
			return c.writeExtendedProtocolViolation("invalid Parse message", fmt.Errorf("failed to read parameter type %d: %w", i, err))
		}
		paramTypes[i] = oid
	}
	if err := requireMessageConsumed(&reader, "Parse"); err != nil {
		return c.writeExtendedProtocolViolation("invalid Parse message", err)
	}

	c.logger.Debug("parse", "name", stmtName, "param_count", paramCount)

	// Call the handler to validate and prepare the statement.
	// The handler is responsible for storing any state it needs.
	if err := c.handler.HandleParse(c.operationContext(), c, stmtName, queryStr, paramTypes); err != nil {
		// Do NOT send ReadyForQuery here. In the extended query protocol, the client
		// pipelines Parse + Describe + Sync (or Parse + Bind + Execute + Sync).
		// ReadyForQuery must only be sent in response to Sync. Sending it here would
		// cause protocol desynchronization: pgx would read the premature ReadyForQuery
		// and think the pipeline is done, but stale responses from subsequent messages
		// (Describe, Sync) would corrupt the next query's response stream.
		// writeExtendedQueryError flushes the error packet immediately — it
		// does not wait for Sync (see that function's comment for why).
		// ReadyForQuery itself still only comes from Sync, per the protocol.
		//
		// Preserve a structured PostgreSQL diagnostic (e.g. 42601 syntax_error
		// from the parser); only opaque errors are wrapped as MTD04, a genuinely
		// internal Parse failure. See preserveExtendedQueryError.
		return c.writeExtendedQueryError(preserveExtendedQueryError(c.shutdownError(err), mterrors.MTD04))
	}

	// Send ParseComplete message. Stays buffered for the rest of the batch.
	return c.writeMessage(protocol.MsgParseComplete, nil)
}

// handleBind handles a 'B' (Bind) message - extended query protocol.
// The serve() loop owns the buffering window; this handler just
// writes packets and returns.
func (c *Conn) handleBind() error {
	// Read message length.
	bodyLen, err := c.ReadMessageLength()
	if err != nil {
		return fmt.Errorf("failed to read Bind message length: %w", err)
	}

	// Read message body.
	buf, err := c.readMessageBody(bodyLen)
	if err != nil {
		return fmt.Errorf("failed to read Bind message body: %w", err)
	}
	defer c.returnReadBuffer()

	// Parse the message.
	reader := NewMessageReader(buf)

	portalName, err := reader.ReadString()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Bind message", fmt.Errorf("failed to read portal name: %w", err))
	}

	stmtName, err := reader.ReadString()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Bind message", fmt.Errorf("failed to read statement name: %w", err))
	}

	// Read parameter format codes
	paramFormatCount, err := reader.ReadUint16()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Bind message", fmt.Errorf("failed to read parameter format count: %w", err))
	}
	if int(paramFormatCount) > reader.Remaining()/formatCodeWireSize {
		return c.writeExtendedProtocolViolation("invalid Bind message",
			fmt.Errorf("parameter format count %d exceeds remaining message body", paramFormatCount))
	}
	paramFormats := make([]int16, int(paramFormatCount))
	for i := range paramFormatCount {
		format, err := reader.ReadInt16()
		if err != nil {
			return c.writeExtendedProtocolViolation("invalid Bind message", fmt.Errorf("failed to read parameter format: %w", err))
		}
		if format != 0 && format != 1 {
			return c.writeExtendedQueryError(mterrors.NewPgError("ERROR", mterrors.PgSSInvalidParameterValue,
				fmt.Sprintf("unsupported format code: %d", format), "Formats must be 0 (text) or 1 (binary)."))
		}
		paramFormats[i] = format
	}

	// Read parameters
	paramCount, err := reader.ReadUint16()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Bind message", fmt.Errorf("failed to read parameter count: %w", err))
	}
	if int(paramCount) > reader.Remaining()/parameterLengthWireSize {
		return c.writeExtendedProtocolViolation("invalid Bind message",
			fmt.Errorf("parameter count %d exceeds remaining message body", paramCount))
	}
	params := make([][]byte, int(paramCount))
	for i := range paramCount {
		param, err := reader.ReadByteString()
		if err != nil {
			return c.writeExtendedProtocolViolation("invalid Bind message", fmt.Errorf("failed to read parameter: %w", err))
		}
		params[i] = param
	}

	// Read result format codes
	resultFormatCount, err := reader.ReadUint16()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Bind message", fmt.Errorf("failed to read result format count: %w", err))
	}
	if int(resultFormatCount) > reader.Remaining()/formatCodeWireSize {
		return c.writeExtendedProtocolViolation("invalid Bind message",
			fmt.Errorf("result format count %d exceeds remaining message body", resultFormatCount))
	}
	resultFormats := make([]int16, int(resultFormatCount))
	for i := range resultFormatCount {
		format, err := reader.ReadInt16()
		if err != nil {
			return c.writeExtendedProtocolViolation("invalid Bind message", fmt.Errorf("failed to read result format: %w", err))
		}
		if format != 0 && format != 1 {
			return c.writeExtendedQueryError(mterrors.NewPgError("ERROR", mterrors.PgSSInvalidParameterValue,
				fmt.Sprintf("unsupported format code: %d", format), "Formats must be 0 (text) or 1 (binary)."))
		}
		resultFormats[i] = format
	}
	if err := requireMessageConsumed(&reader, "Bind"); err != nil {
		return c.writeExtendedProtocolViolation("invalid Bind message", err)
	}

	c.logger.Debug("bind", "portal", portalName, "statement", stmtName, "param_count", len(params))

	// Call the handler to create and bind the portal with parameters.
	if err := c.handler.HandleBind(c.ctx, c, portalName, stmtName, params, paramFormats, resultFormats); err != nil {
		// Do NOT send ReadyForQuery here — same reasoning as handleParse.
		// ReadyForQuery is sent only in response to Sync.
		// writeExtendedQueryError flushes the error packet immediately —
		// see that function's comment. ReadyForQuery itself still only
		// comes from Sync, per the protocol.
		//
		// Preserve a structured diagnostic (e.g. 26000 for a Bind referencing a
		// prepared statement that was never Parsed); only opaque errors become
		// MTD05. See preserveExtendedQueryError.
		return c.writeExtendedQueryError(preserveExtendedQueryError(err, mterrors.MTD05))
	}

	// Send BindComplete message. Stays buffered for the rest of the batch.
	return c.writeMessage(protocol.MsgBindComplete, nil)
}

// handleExecute handles an 'E' (Execute) message - extended query protocol.
// Execute message format:
// - Portal name (string, null-terminated)
// - Max rows to return (int32, 0 = no limit)
//
// serve() owns the buffering window. The reply (zero-or-more DataRow
// + CommandComplete) stays in the buffer until the trailing Sync
// flushes the batch.
func (c *Conn) handleExecute() error {
	// Read message length.
	bodyLen, err := c.ReadMessageLength()
	if err != nil {
		return fmt.Errorf("failed to read Execute message length: %w", err)
	}

	// Read message body.
	buf, err := c.readMessageBody(bodyLen)
	if err != nil {
		return fmt.Errorf("failed to read Execute message body: %w", err)
	}
	defer c.returnReadBuffer()

	// Parse the message.
	reader := NewMessageReader(buf)

	portalName, err := reader.ReadString()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Execute message", fmt.Errorf("failed to read portal name: %w", err))
	}

	maxRows, err := reader.ReadInt32()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Execute message", fmt.Errorf("failed to read max rows: %w", err))
	}
	if err := requireMessageConsumed(&reader, "Execute"); err != nil {
		return c.writeExtendedProtocolViolation("invalid Execute message", err)
	}

	c.logger.Debug("execute", "portal", portalName, "max_rows", maxRows)

	// If a Describe('P') was deferred for this exact portal, fold it into
	// this Execute call — the handler/executor will fetch RowDescription
	// alongside the data rows in one backend round trip. A mismatched
	// portal name forces the deferred describe to flush via the handler
	// before this Execute proceeds.
	includeDescribe := false
	if c.deferredPortalDescribe {
		if c.deferredPortalDescribeName == portalName {
			includeDescribe = true
			c.deferredPortalDescribe = false
			c.deferredPortalDescribeName = ""
		} else {
			if err := c.resolveDeferredPortalDescribe(); err != nil {
				return err
			}
			// If the deferred Describe flush errored, we're now in
			// drain mode. Don't run HandleExecute — its
			// RowDescription / DataRow / CommandComplete frames
			// would leak between ErrorResponse and ReadyForQuery.
			if c.discardingUntilSync {
				return nil
			}
		}
	}

	// Decide, before running the statement, whether the pipeline continues
	// past this Execute: PostgreSQL runs every statement between two Syncs in
	// one implicit transaction, and the handler must know whether to open one
	// before the statement executes. A non-blocking peek at the next buffered
	// message byte answers it; see peekPipelineContinues for why the
	// unknowable case defaults to true.
	c.pipelineContinues = c.peekPipelineContinues()
	defer func() { c.pipelineContinues = false }()
	return c.dispatchExecute(portalName, maxRows, includeDescribe)
}

// peekPipelineContinues reports whether the extended-query pipeline continues
// past the Execute message just read. It never blocks: only bytes already
// buffered are inspected, and it returns false — "this is the batch's last
// statement, autocommit is safe" — only when a COMPLETE, VALID Sync frame
// ('S' with body length exactly 4) is buffered next. Everything else returns
// true, the safe default: the handler then runs the statement inside the
// batch's implicit transaction and commits at Sync, which is PostgreSQL's own
// behavior for every extended-protocol statement (exec_execute_message never
// commits a plain statement; finish_xact_command at Sync does). Committing at
// Execute is an optimization; clients send the single-statement
// Parse/Bind/Execute/Sync cycle in one write, so the full Sync frame is
// normally buffered and the one-round-trip autocommit path is kept. A split
// only costs the rare statement a reserved connection and a COMMIT round
// trip, never correctness.
//
// The strictness is load-bearing. A partially-arrived Sync must not count:
// the client could disconnect before completing it, and PostgreSQL would
// never commit. A Sync with a non-empty body must not count: it is a protocol
// violation whose error recovery aborts the implicit transaction in
// PostgreSQL, so nothing may have committed. And no other message type may be
// looked through, however harmless it seems — Close's contents can be invalid
// (error → batch rollback in PostgreSQL), and Flush delivers replies before
// the Sync where PostgreSQL commits, so committing early would make work
// durable that PostgreSQL would still discard if the client stopped there.
func (c *Conn) peekPipelineContinues() bool {
	if c.bufferedReader.Buffered() < 5 {
		return true // a complete Sync frame has not arrived: unknowable
	}
	next, err := c.bufferedReader.Peek(5)
	if err != nil {
		return true
	}
	return next[0] != byte(protocol.MsgSync) || binary.BigEndian.Uint32(next[1:5]) != 4
}

// dispatchExecute runs an Execute through the handler and streams its reply
// frames.
func (c *Conn) dispatchExecute(portalName string, maxRows int32, includeDescribe bool) error {
	// Create a cancelable query context so cancel requests can interrupt this execution.
	queryCtx := c.BeginQueryCancel()
	defer c.EndQueryCancel()

	// Track state for streaming results.
	sentRowDescription := false
	passthroughRowInProgress := false

	// Call the handler to execute the portal with streaming callback.
	// The handler is responsible for retrieving the portal and executing it.
	err := c.handler.HandleExecute(queryCtx, c, portalName, maxRows, includeDescribe, func(ctx context.Context, result *sqltypes.Result) error {
		// A nil result signals an empty / comment-only query, mirroring the
		// simple-query path. PostgreSQL answers Execute of an empty-string
		// portal with EmptyQueryResponse. If a Describe('P') was folded into
		// this Execute, its answer (NoData for an empty portal) is owed first.
		if result == nil {
			if includeDescribe && !sentRowDescription {
				if err := c.writeMessage(protocol.MsgNoData, nil); err != nil {
					return fmt.Errorf("writing no data: %w", err)
				}
			}
			return c.writeEmptyQueryResponse()
		}

		// Send notices immediately (zero-buffering delivery).
		for _, notice := range result.Notices {
			if err := c.writeNoticeResponse(notice); err != nil {
				return fmt.Errorf("writing notice response: %w", err)
			}
			if err := c.flush(); err != nil {
				return fmt.Errorf("flushing notice response: %w", err)
			}
		}

		// On first callback with fields, send RowDescription.
		// Use nil check (not len > 0) because zero-column results still require RowDescription.
		// When a folded Describe('P') is in flight, the same RowDescription resolves it.
		if !sentRowDescription && result.Fields != nil {
			if err := c.writeRowDescription(result.Fields); err != nil {
				return fmt.Errorf("writing row description: %w", err)
			}
			sentRowDescription = true
		}

		// Send data rows: the opaque passthrough block verbatim if present,
		// otherwise the structured rows one frame at a time.
		if err := c.writeResultRows(result); err != nil {
			return err
		}
		if result.PassthroughBlock != nil {
			passthroughRowInProgress = result.PassthroughRowInProgress
		}

		// If CommandTag is set, this is the last packet.
		if result.CommandTag != "" {
			// DML folded with a deferred Describe never sends Fields through
			// the callback, but the protocol still requires NoData before
			// CommandComplete. Emit it here so the wire order matches a
			// non-folded Describe(P)+Execute sequence.
			if includeDescribe && !sentRowDescription {
				if err := c.writeMessage(protocol.MsgNoData, nil); err != nil {
					return fmt.Errorf("writing no data: %w", err)
				}
			}
			if err := c.writeCommandComplete(result.CommandTag); err != nil {
				return fmt.Errorf("writing command complete: %w", err)
			}
		}

		// Report changed GUC_REPORT parameters, as the simple-query path does: a
		// SET/RESET run over the extended protocol changes the session just the
		// same, whether it took the local set_config path (value rides the
		// CommandTag result) or was routed to the backend (value arrives as its
		// own result). Sent after any CommandComplete and before the
		// ReadyForQuery that Sync writes, matching PostgreSQL's order.
		if err := c.reportParameterStatuses(result.ParameterStatus); err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		err = queryContextError(queryCtx, err)
		if passthroughRowInProgress {
			return fmt.Errorf("%w: %w", errIncompleteDataRow, err)
		}
		return c.writeExtendedQueryError(err)
	}

	return nil
}

// handleDescribe handles a 'D' (Describe) message - extended query protocol.
// Describes either a prepared statement ('S') or a portal ('P').
// serve() owns the buffering window; reply packets stay buffered
// until Sync flushes the batch.
func (c *Conn) handleDescribe() error {
	// Read message length.
	msgLen, err := c.ReadMessageLength()
	if err != nil {
		return fmt.Errorf("failed to read Describe message length: %w", err)
	}
	buf, err := c.readMessageBody(msgLen)
	if err != nil {
		return fmt.Errorf("failed to read describe body: %w", err)
	}
	defer c.returnReadBuffer()

	reader := NewMessageReader(buf)
	typ, err := reader.ReadByte()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Describe message", fmt.Errorf("failed to read target type: %w", err))
	}
	if typ != 'S' && typ != 'P' {
		return c.writeExtendedProtocolViolation("invalid Describe message", fmt.Errorf("unsupported target type %q", typ))
	}
	name, err := reader.ReadString()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Describe message", fmt.Errorf("failed to read target name: %w", err))
	}
	if err := requireMessageConsumed(&reader, "Describe"); err != nil {
		return c.writeExtendedProtocolViolation("invalid Describe message", err)
	}

	c.logger.Debug("describe", "type", string(typ), "name", name)

	// Describe('P') is captured and held: if the next message is Execute on
	// the same portal, the two fold into a single backend call. Otherwise
	// the next non-Execute handler (including a follow-up Describe of any
	// type) flushes the held state via resolveDeferredPortalDescribe in
	// handleMessage before its own reply runs. No writes happen here, so
	// skip buffer acquisition entirely.
	if typ == 'P' {
		c.deferredPortalDescribe = true
		c.deferredPortalDescribeName = name
		return nil
	}

	c.startWriterBuffering()
	// Flush errors at this teardown are best-effort — if the handler
	// itself returned an error we already have it in flight, and if
	// not, serve()'s post-dispatch will see the next ReadMessageType
	// fail and tear down the connection with the right context.
	defer func() { _ = c.endWriterBuffering() }()

	// Statement describe ('S') — call handler synchronously. Any prior
	// Describe('P') was already flushed by handleMessage before this call.
	desc, err := c.handler.HandleDescribe(c.operationContext(), c, typ, name)
	if err != nil {
		// Preserve a structured diagnostic — 26000 for an unknown prepared
		// statement, 34000 for an unknown portal — so the two cases stay
		// distinguishable; only opaque errors become MTD06.
		return c.writeExtendedQueryError(preserveExtendedQueryError(c.shutdownError(err), mterrors.MTD06))
	}

	// Send ParameterDescription only for statement describes ('S').
	// PostgreSQL protocol: Describe('S') returns ParameterDescription + RowDescription/NoData,
	// but Describe('P') returns only RowDescription/NoData — no ParameterDescription.
	// The 'P' branch above already returned, so this is reachable only for
	// 'S' under the contract; the explicit check is defense in depth in case
	// a future caller routes a different byte through this path.
	if typ == 'S' {
		if err := c.writeParameterDescription(desc.Parameters); err != nil {
			return fmt.Errorf("failed to write parameter description: %w", err)
		}
	}

	// Send RowDescription or NoData based on whether we have field info.
	// Use nil check (not len > 0) because zero-column results (e.g., "SELECT FROM foo")
	// have a non-nil empty Fields slice and still require a RowDescription message.
	if desc.Fields != nil {
		return c.writeRowDescription(desc.Fields)
	}
	// Send NoData when there are no fields (e.g., DML statements).
	return c.writeMessage(protocol.MsgNoData, nil)
}

// resolveDeferredPortalDescribe flushes a pending Describe('P') by calling
// the handler synchronously and writing the wire-correct RowDescription
// (or NoData) before any subsequent message's reply is generated. Called
// from every non-Execute handler that runs while a deferred Describe is
// outstanding.
//
// No-op when nothing is deferred.
func (c *Conn) resolveDeferredPortalDescribe() error {
	if !c.deferredPortalDescribe {
		return nil
	}
	name := c.deferredPortalDescribeName
	c.deferredPortalDescribe = false
	c.deferredPortalDescribeName = ""
	desc, err := c.handler.HandleDescribe(c.operationContext(), c, 'P', name)
	if err != nil {
		// Preserve a structured diagnostic (34000 for an unknown portal); only
		// opaque errors become MTD06. See preserveExtendedQueryError.
		return c.writeExtendedQueryError(preserveExtendedQueryError(c.shutdownError(err), mterrors.MTD06))
	}
	if desc != nil && desc.Fields != nil {
		return c.writeRowDescription(desc.Fields)
	}
	return c.writeMessage(protocol.MsgNoData, nil)
}

// handleClose handles a 'C' (Close) message - extended query protocol.
// Closes either a prepared statement ('S') or a portal ('P'). serve()
// owns the buffering window; CloseComplete stays buffered until the
// trailing Sync flushes the batch.
func (c *Conn) handleClose() error {
	// Read message length.
	msgLen, err := c.ReadMessageLength()
	if err != nil {
		return fmt.Errorf("failed to read Close message length: %w", err)
	}
	buf, err := c.readMessageBody(msgLen)
	if err != nil {
		return fmt.Errorf("failed to read close body: %w", err)
	}
	defer c.returnReadBuffer()

	reader := NewMessageReader(buf)
	typ, err := reader.ReadByte()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Close message", fmt.Errorf("failed to read target type: %w", err))
	}
	if typ != 'S' && typ != 'P' {
		return c.writeExtendedProtocolViolation("invalid Close message", fmt.Errorf("unsupported target type %q", typ))
	}
	name, err := reader.ReadString()
	if err != nil {
		return c.writeExtendedProtocolViolation("invalid Close message", fmt.Errorf("failed to read target name: %w", err))
	}
	if err := requireMessageConsumed(&reader, "Close"); err != nil {
		return c.writeExtendedProtocolViolation("invalid Close message", err)
	}

	c.logger.Debug("close", "type", string(typ), "name", name)

	// Call the handler.
	if err := c.handler.HandleClose(c.ctx, c, typ, name); err != nil {
		return c.writeExtendedQueryError(mterrors.MTD07.NewWithDetail(err.Error()))
	}

	// Send CloseComplete. Stays buffered for the rest of the batch.
	return c.writeMessage(protocol.MsgCloseComplete, nil)
}

// maybeDispatchDrain is the extended-query error-drain gate. When
// c.discardingUntilSync is set it routes the current inbound message
// without dispatching to its normal handler — Sync is the only drain
// boundary and clears the flag, signaling the caller to fall through
// so handleSync emits ReadyForQuery; Flush flushes buffered bytes
// without writing a reply; Terminate falls through to the normal
// teardown; and every other message type (Parse, Bind, Describe,
// Execute, Close, Query, and anything else) gets its body drained off
// the wire.
//
// Returns (handled=true, err) when the message was absorbed here and
// the caller should return immediately; (handled=false, nil) when the
// caller should continue to its normal dispatch.
//
// Called twice from handleMessage — once at the top for messages that
// arrive while drain mode is already set, and once again after
// resolveDeferredPortalDescribe runs (which can itself enter drain
// mode by flushing a failing deferred Describe).
func (c *Conn) maybeDispatchDrain(msgType byte) (handled bool, err error) {
	if !c.discardingUntilSync {
		return false, nil
	}
	switch msgType {
	case protocol.MsgSync:
		// Sync is the ONLY drain boundary. Per the PostgreSQL protocol, after an
		// extended-query error the backend "reads and discards messages until a Sync
		// is reached, then issues ReadyForQuery". Clear the flag and fall through so
		// handleSync emits ReadyForQuery.
		c.discardingUntilSync = false
		return false, nil
	case protocol.MsgTerminate:
		// Connection teardown — fall through to normal dispatch.
		return false, nil
	case protocol.MsgFlush:
		// Flush still pushes any buffered ErrorResponse to the client
		// but writes no reply of its own. Mirror the length-consume +
		// flush dance that handleMessage's MsgFlush branch does.
		bodyLen, err := c.ReadMessageLength()
		if err != nil {
			return true, fmt.Errorf("failed to read Flush message length: %w", err)
		}
		if bodyLen != 0 {
			if _, err := c.readMessageBody(bodyLen); err != nil {
				return true, fmt.Errorf("failed to read Flush message body: %w", err)
			}
			c.returnReadBuffer()
		}
		return true, c.flush()
	default:
		// Discard until Sync. The PostgreSQL protocol discards ALL messages, not an
		// enumerated subset — e.g. a simple Query ('Q') pipelined after an
		// extended-query error (Postgrex mode: :savepoint's "RELEASE SAVEPOINT
		// postgrex_query") must be skipped like any other message; executing it
		// would emit extra frames between ErrorResponse and the Sync's
		// ReadyForQuery, desyncing strict clients. drainExtendedQueryMessage is
		// generic per-message framing, so this covers Parse/Bind/Describe/Execute/
		// Close/Query and any other message type uniformly.
		return true, c.drainExtendedQueryMessage()
	}
}

// drainExtendedQueryMessage reads and discards a single extended-query
// message body while the connection is in error-drain mode. The bytes
// must still be consumed off the wire so the next ReadMessageType aligns
// to the next message header — only the handler call and the reply
// frame are suppressed. readMessageBody handles zero-length bodies as a
// no-op, so no special case is needed here.
func (c *Conn) drainExtendedQueryMessage() error {
	bodyLen, err := c.ReadMessageLength()
	if err != nil {
		return fmt.Errorf("read length while draining: %w", err)
	}
	if _, err := c.readMessageBody(bodyLen); err != nil {
		return fmt.Errorf("read body while draining: %w", err)
	}
	c.returnReadBuffer()
	return nil
}

// writeExtendedQueryError writes an ErrorResponse and enters error-drain
// mode. PostgreSQL's protocol spec requires that after an extended-query
// message errors, the backend discards every subsequent message until
// Sync and only then emits ReadyForQuery. Strict drivers (Postgrex, JDBC)
// treat any frame between ErrorResponse and ReadyForQuery as protocol
// corruption and drop the connection.
//
// Use this from any handler that processes an extended-query inbound
// message (Parse, Bind, Describe, Execute, Close) when reporting an
// error to the client. Do NOT use it from handleQuery (simple Query is
// its own self-contained ErrorResponse + ReadyForQuery flow) or from
// handleSync (Sync itself emits ReadyForQuery and is the boundary the
// drain ends at).
func (c *Conn) writeExtendedQueryError(err error) error {
	c.discardingUntilSync = true
	c.batchErrored = true
	if writeErr := c.writeError(err); writeErr != nil {
		return writeErr
	}
	// A relayed FATAL ends the session immediately — no drain-until-Sync, no
	// ReadyForQuery. PostgreSQL closes right after the ErrorResponse.
	if diag := fatalDiagnostic(err); diag != nil {
		c.logger.Info("relayed FATAL diagnostic; closing connection", "sqlstate", diag.Code)
		return errFatalDiagnosticSent
	}
	// Flush now rather than leaving the ErrorResponse buffered until Sync.
	//
	// Execute (and Parse/Bind/Describe/Close) aren't flush boundaries by
	// design — see the isBatchBoundary comment in serve() — so without this,
	// the buffer would sit until a Sync arrives. That's fine for a client
	// that plans to send Sync regardless of the result. It's not fine for a
	// client that pipelines a recovery attempt WITHOUT Sync and decides what
	// to send next based on whether this errored (e.g. Postgrex's
	// mode: :savepoint, which pipelines Bind + Execute + an optimistic
	// "RELEASE SAVEPOINT ..." with no Flush/Sync): it can't know to send
	// Sync until it has actually seen this error, so it never does, and the
	// buffered response would sit here until something else — like the
	// client's own timeout, then disconnecting — eventually forces a flush.
	//
	// The PostgreSQL protocol spec is genuinely ambiguous about whether the
	// general "buffer until Flush" discretion
	// (https://www.postgresql.org/docs/current/protocol-flow.html, Extended
	// Query section) extends to this error case — "the backend issues
	// ErrorResponse" doesn't explicitly say "flushes immediately." This
	// isn't fixing a protocol violation; it's resolving that ambiguity to
	// match what a real PostgreSQL 17.6 instance actually does on the wire
	// (confirmed via a tshark-decoded packet capture: it delivers an
	// extended-query ErrorResponse in ~0.6ms with no Flush message sent by
	// the client). Matching that observed behavior, not a narrower reading
	// of the ambiguous prose, is the correct target for a wire-compatible
	// proxy.
	//
	// This does not touch the discard-until-Sync gate itself (still correct,
	// still spec-compliant — a message pipelined after the error is properly
	// discarded, not dispatched, until Sync). Only the timing of delivering
	// the already-written ErrorResponse changes.
	return c.flush()
}

// handleSync handles an 'S' (Sync) message - extended query protocol.
// Sync indicates the end of an extended query cycle and transaction boundary.
// Always sends ReadyForQuery in response.
//
// Sync is a flush boundary: serve() will release the buffering window
// (flushing any queued ParseComplete / BindComplete / RowDescription /
// DataRow / CommandComplete from earlier messages in the batch, plus
// the ReadyForQuery we write here) once we return.
func (c *Conn) handleSync() error {
	bodyLen, err := c.ReadMessageLength()
	if err != nil {
		return fmt.Errorf("failed to read Sync message length: %w", err)
	}
	if bodyLen != 0 {
		if _, err := c.readMessageBody(bodyLen); err != nil {
			return fmt.Errorf("failed to read Sync message body: %w", err)
		}
		c.returnReadBuffer()
		// A malformed Sync is still the batch's conclusion. Mark the batch
		// errored and give the handler its Sync callback, so an implicit
		// pipeline transaction is rolled back — PostgreSQL's error recovery
		// aborts the implicit transaction on any message error. Skipping the
		// handler here would leave the transaction open for a later Sync to
		// commit: work the client was just told failed.
		c.batchErrored = true
		if err := c.writeError(protocolViolation("invalid Sync message", fmt.Errorf("expected empty body, got %d bytes", bodyLen))); err != nil {
			return err
		}
		return c.concludeBatch()
	}

	c.logger.Debug("sync")
	return c.concludeBatch()
}

// concludeBatch gives the handler its Sync callback and answers the Sync.
func (c *Conn) concludeBatch() error {
	if err := c.handler.HandleSync(c.operationContext(), c); err != nil {
		err = c.shutdownError(err)
		// Preserve a PostgreSQL diagnostic (e.g. a deferred-constraint failure
		// from the implicit pipeline transaction's commit) so the client sees
		// the real SQLSTATE rather than a generic wrapper.
		if writeErr := c.writeError(preserveExtendedQueryError(err, mterrors.MTD08)); writeErr != nil {
			return writeErr
		}
		// The shutdown ends the session: no ReadyForQuery.
		if errors.Is(err, errAdminShutdown) {
			return errFatalDiagnosticSent
		}
	}

	// Any other error still gets ReadyForQuery after Sync.
	return c.writeReadyForQuery()
}

// notifPusher serializes async notification delivery and synchronous flushes.
// Only its worker receives from ch; otherwise a synchronous drain can overtake a
// notification already dequeued by the background pusher.
type notifPusher struct {
	ch            chan *sqltypes.Notification
	flushRequests chan chan error
	cancel        context.CancelFunc
	done          chan struct{}
}

// EnableAsyncNotifications starts a background goroutine that delivers
// notifications from notifCh to the client socket. Must be called at most once.
// Returns a channel that the caller should send notifications to.
func (c *Conn) EnableAsyncNotifications(ctx context.Context) chan<- *sqltypes.Notification {
	ctx, cancel := context.WithCancel(ctx)
	pusher := &notifPusher{
		ch:            make(chan *sqltypes.Notification, 256),
		flushRequests: make(chan chan error),
		cancel:        cancel,
		done:          make(chan struct{}),
	}
	c.notifPush = pusher
	go c.runAsyncNotificationPusher(ctx, pusher)
	return pusher.ch
}

func (c *Conn) runAsyncNotificationPusher(ctx context.Context, pusher *notifPusher) {
	defer close(pusher.done)
	for {
		select {
		case <-ctx.Done():
			return
		case result := <-pusher.flushRequests:
			err := c.flushQueuedNotifications(pusher.ch)
			result <- err
			if err != nil {
				return
			}
		case notif := <-pusher.ch:
			if notif == nil {
				continue
			}
			c.startWriterBuffering()
			if err := c.writeNotificationResponseMsg(notif.PID, notif.Channel, notif.Payload); err != nil {
				c.logger.ErrorContext(ctx, "failed to push notification", "error", err)
				return
			}
			if err := c.flush(); err != nil {
				c.logger.ErrorContext(ctx, "failed to flush notification", "error", err)
				return
			}
		}
	}
}

// flushQueuedNotifications runs only on the pusher worker, preserving FIFO order
// while draining everything queued before ReadyForQuery or shutdown.
func (c *Conn) flushQueuedNotifications(ch <-chan *sqltypes.Notification) error {
	c.startWriterBuffering()
	for {
		select {
		case notif := <-ch:
			if notif == nil {
				continue
			}
			if err := c.writeNotificationResponseMsg(notif.PID, notif.Channel, notif.Payload); err != nil {
				return err
			}
		default:
			return c.flush()
		}
	}
}

func (c *Conn) flushNotificationPusher(pusher *notifPusher) error {
	result := make(chan error, 1)
	select {
	case pusher.flushRequests <- result:
	case <-pusher.done:
		return nil
	}
	select {
	case err := <-result:
		return err
	case <-pusher.done:
		return nil
	}
}

// StopAsyncNotifications drains queued notifications and waits for any in-flight
// write before stopping the pusher.
func (c *Conn) StopAsyncNotifications() {
	pusher := c.notifPush
	if pusher == nil {
		return
	}
	if err := c.flushNotificationPusher(pusher); err != nil {
		c.logger.Error("failed to flush notifications before stopping", "error", err)
	}
	pusher.cancel()
	<-pusher.done
	c.notifPush = nil
}

// FlushPendingNotifications asks the sole notification worker to drain queued
// notifications before ReadyForQuery. It must not receive from the worker's
// channel itself, because two consumers can reorder notifications.
func (c *Conn) FlushPendingNotifications() error {
	if c.notifPush == nil {
		return nil
	}
	return c.flushNotificationPusher(c.notifPush)
}

// writeNotificationResponseMsg writes a NotificationResponse ('A')
// packet: int32 pid, null-terminated channel, null-terminated payload.
// Goes through startPacket/writePacket — caller does NOT need to hold
// bufMu (the helpers manage it).
func (c *Conn) writeNotificationResponseMsg(pid int32, channel, payload string) error {
	bodyLen := 4 + len(channel) + 1 + len(payload) + 1
	buf, pos := c.startPacket(protocol.MsgNotificationResponse, bodyLen)
	pos = writeInt32At(buf, pos, pid)
	pos = writeStringAt(buf, pos, channel)
	pos = writeStringAt(buf, pos, payload)
	return c.writePacket(buf, pos)
}
