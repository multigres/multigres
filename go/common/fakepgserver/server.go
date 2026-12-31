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

// Package fakepgserver provides a fake PostgreSQL server for testing.
// It speaks the PostgreSQL wire protocol and returns pre-configured results.
// The API mirrors go/tools/fakepgdb for consistency.
package fakepgserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/pb/query"
)

// Server is a fake PostgreSQL server for testing.
// All methods are thread-safe.
type Server struct {
	// t is our testing.TB instance.
	t testing.TB

	// listener is the PostgreSQL protocol listener.
	listener *server.Listener

	// address is the server's listening address (host:port).
	address string

	// name is the name of this server (for debugging).
	name string

	// orderMatters controls whether query order matters.
	orderMatters atomic.Bool

	// mu protects all the following fields.
	mu sync.Mutex

	// data maps tolower(query) to a result.
	data map[string]*sqltypes.Result

	// rejectedData maps tolower(query) to an error.
	rejectedData map[string]error
	// txnStatusAfter maps tolower(query) to the transaction status the
	// server reports from that query on (see SetTxnStatusAfterQuery).
	txnStatusAfter map[string]protocol.TransactionStatus

	// parseErr, when set, rejects extended-protocol Parse messages.
	parseErr error

	// patternData is a map of regexp queries to results.
	patternData map[string]exprResult

	// patternCalled keeps track of how many times each pattern was matched.
	patternCalled map[string]int

	// queryCalled keeps track of how many times a query was called.
	queryCalled map[string]int

	// querylog keeps track of all called queries.
	querylog []string

	// expectedExecuteFetch is the array of expected queries (for ordered mode).
	expectedExecuteFetch []ExpectedExecuteFetch

	// expectedExecuteFetchIndex is the current index of the query.
	expectedExecuteFetchIndex int

	// neverFail makes unmatched queries return empty results instead of errors.
	neverFail atomic.Bool

	// idleSessionTimeout, when non-zero, ends sessions left idle this long
	// with FATAL 57P05, as PostgreSQL's idle_session_timeout does.
	idleSessionTimeout atomic.Int64

	// queryPatternUserCallback stores optional callbacks when a query with a pattern is called.
	queryPatternUserCallback map[*regexp.Regexp]func(string)

	// credentialProvider is the optional inner CredentialProvider used by
	// the listener's auth path. Tests that exercise replication startup
	// (replication=true / replication=database) must install one whose
	// IsReplicationRole is true; without it, verifyReplicationRole fails
	// closed for the trust-auth path.
	credentialProvider server.CredentialProvider

	// lastReplicationMode is the parsed `replication` startup parameter
	// of the most recently established connection. Recorded via the
	// ConnectionEstablishedHandler hook.
	lastReplicationMode server.ReplicationMode

	// lastApplicationName is the `application_name` startup parameter of the
	// most recently established connection. Recorded via the
	// ConnectionEstablishedHandler hook.
	lastApplicationName string

	// rejectNextReplStartup, when armed, causes the next replication-mode
	// startup (replication=true / replication=database) to be rejected with
	// FATAL 42501 as if the role lacked the REPLICATION attribute. One-shot:
	// consumed via CompareAndSwap so it auto-resets after the first matching
	// startup. Non-replication startups are unaffected. Used by tests to
	// assert dial-failure cleanup paths.
	//
	// We piggyback on verifyReplicationRole's GetCredentials path (see the
	// GetCredentials method below) rather than introducing a new
	// startup-rejection hook so the fake's failure modes stay aligned with
	// production rolreplication-rejection plumbing — tests exercise the same
	// post-auth gate real postgres uses, not a parallel error path.
	//
	// Listener-config qualifier: this scoping works because GetCredentials is
	// reached only from verifyReplicationRole under fakepgserver's hardcoded
	// trust auth. If fakepgserver ever grows SCRAM (which calls
	// GetCredentials for every login, not just replication startups), this
	// toggle would broaden to non-replication startups and the logic in
	// GetCredentials would need to gate on replication mode explicitly.
	rejectNextReplStartup atomic.Bool
}

type exprResult struct {
	queryPattern string
	expr         *regexp.Regexp
	result       *sqltypes.Result
	err          string
}

// trustAllProvider implements server.TrustAuthProvider for testing.
// It allows all connections without password authentication,
// simulating Unix socket trust authentication.
type trustAllProvider struct{}

// AllowTrustAuth always returns true, allowing all connections without password.
func (p *trustAllProvider) AllowTrustAuth(_ context.Context, _, _ string) bool {
	return true
}

// GetCredentials dispatches to the test-installed CredentialProvider when one
// is set. Trust-auth replication startups invoke this path inside
// verifyReplicationRole (server/startup.go) when the auth-time SCRAM lookup
// was skipped. Without an installed provider, replication startups are
// rejected — which is the right default for a fake server.
func (s *Server) GetCredentials(ctx context.Context, user, database string) (*server.Credentials, error) {
	s.mu.Lock()
	provider := s.credentialProvider
	s.mu.Unlock()
	if provider == nil {
		return nil, fmt.Errorf("fakepgserver: no credential provider configured for %q", user)
	}
	creds, err := provider.GetCredentials(ctx, user, database)
	if err != nil {
		return nil, err
	}
	// One-shot rejection toggle: clear IsReplicationRole so the post-auth
	// gate in verifyReplicationRole rejects this connection with a FATAL
	// 42501, matching production rolreplication-rejection plumbing rather
	// than a parallel error path. Trust-auth replication startups are the
	// only path that reaches here under fakepgserver's current listener
	// config, so non-replication sessions are unaffected. See the
	// rejectNextReplStartup field comment for the SCRAM caveat.
	if s.rejectNextReplStartup.CompareAndSwap(true, false) {
		out := *creds
		out.IsReplicationRole = false
		return &out, nil
	}
	return creds, nil
}

// SetRejectNextReplicationStartup arms a one-shot toggle that causes the
// next replication-mode startup (replication=true / replication=database)
// to be rejected at the rolreplication gate. The toggle auto-resets after
// firing, so subsequent replication startups succeed again. Pass false to
// disarm explicitly. Tests use this to exercise dial-failure cleanup
// without dropping the listener.
func (s *Server) SetRejectNextReplicationStartup(reject bool) {
	s.rejectNextReplStartup.Store(reject)
}

// SetCredentialProvider installs a server.CredentialProvider that the
// listener's auth path will consult. Tests that exercise replication startup
// (replication=true / replication=database) must call this with a provider
// whose Credentials carry IsReplicationRole=true, otherwise the post-auth
// gate rejects the connection.
func (s *Server) SetCredentialProvider(provider server.CredentialProvider) *Server {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.credentialProvider = provider
	return s
}

// LastReplicationMode returns the replication mode of the most recently
// established connection. Returns ReplicationOff if no connection has
// completed startup, or the last connection was a normal (non-replication)
// session.
//
// The `replication` startup parameter is stripped from GetStartupParams()
// after parsing, so tests must use this accessor to verify wire-level
// replication mode.
func (s *Server) LastReplicationMode() server.ReplicationMode {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastReplicationMode
}

// recordReplicationMode is invoked by the handler's ConnectionEstablished
// hook to stash the most recent connection's mode for test assertions.
func (s *Server) recordReplicationMode(mode server.ReplicationMode) {
	s.mu.Lock()
	s.lastReplicationMode = mode
	s.mu.Unlock()
}

// LastApplicationName returns the application_name startup parameter sent by
// the most recently established connection.
func (s *Server) LastApplicationName() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastApplicationName
}

// recordApplicationName is invoked by the handler's ConnectionEstablished
// hook to stash the most recent connection's application_name for test
// assertions.
func (s *Server) recordApplicationName(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastApplicationName = name
}

// ExpectedExecuteFetch defines for an expected query the to be faked output.
// It is used for ordered expected output.
type ExpectedExecuteFetch struct {
	Query       string
	QueryResult *sqltypes.Result
	Error       error

	// AfterCallbackError, when set alongside QueryResult, causes the handler
	// to first deliver the result via callback and then return this error.
	// This simulates mid-stream failures where partial data is delivered
	// before the connection dies (e.g., rows sent then FATAL 57P01).
	AfterCallbackError error
}

// New creates a new fake PostgreSQL server for testing.
// The server listens on a random available TCP port.
func New(t testing.TB) *Server {
	s := &Server{
		t:                        t,
		name:                     "fakepgserver",
		data:                     make(map[string]*sqltypes.Result),
		rejectedData:             make(map[string]error),
		txnStatusAfter:           make(map[string]protocol.TransactionStatus),
		queryCalled:              make(map[string]int),
		patternCalled:            make(map[string]int),
		queryPatternUserCallback: make(map[*regexp.Regexp]func(string)),
		patternData:              make(map[string]exprResult),
	}

	// Create the handler.
	handler := &fakeHandler{server: s}

	// Create listener on random port with trust auth (simulates Unix socket
	// trust auth). The server itself is wired as the CredentialProvider so
	// tests can install one at runtime via SetCredentialProvider — required
	// for replication-mode startups, which post-auth gate on the role's
	// IsReplicationRole flag.
	var err error
	s.listener, err = server.NewListener(server.ListenerConfig{
		Address:            "127.0.0.1:0", // Random available port.
		Handler:            handler,
		TrustAuthProvider:  &trustAllProvider{},
		CredentialProvider: s,
		Logger:             slog.Default(),
	})
	if err != nil {
		t.Fatalf("fakepgserver: failed to create listener: %v", err)
	}

	// Get the actual address.
	s.address = s.listener.Addr().String()

	// Start serving in background.
	go func() {
		if err := s.listener.Serve(); err != nil {
			// Don't log errors if the listener was closed intentionally.
			if !errors.Is(err, net.ErrClosed) {
				t.Logf("fakepgserver: serve error: %v", err)
			}
		}
	}()

	t.Logf("fakepgserver: listening on %s", s.address)

	return s
}

// Name returns the name of the server.
func (s *Server) Name() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.name
}

// SetName sets the name of the server.
func (s *Server) SetName(name string) *Server {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.name = name
	return s
}

// Address returns the server's listening address.
func (s *Server) Address() string {
	return s.address
}

// ClientConfig returns a client.Config for connecting to this server.
// No password is needed since fakepgserver uses trust authentication.
func (s *Server) ClientConfig() *client.Config {
	host, port, err := net.SplitHostPort(s.address)
	if err != nil {
		s.t.Fatalf("fakepgserver: failed to parse address: %v", err)
	}

	var portNum int
	_, _ = fmt.Sscanf(port, "%d", &portNum)

	return &client.Config{
		Host:     host,
		Port:     portNum,
		User:     "test",
		Database: "testdb",
	}
}

// Close closes the server and stops accepting connections.
func (s *Server) Close() {
	if err := s.listener.Close(); err != nil {
		s.t.Logf("fakepgserver: close error: %v", err)
	}
}

// CloseListener closes only the TCP listener, preventing new connections
// while keeping existing connections alive. Use this for testing scenarios
// where the initial connection should work but reconnect attempts should fail.
func (s *Server) CloseListener() {
	if err := s.listener.CloseListener(); err != nil {
		s.t.Logf("fakepgserver: close listener error: %v", err)
	}
}

// OrderMatters sets the orderMatters flag.
func (s *Server) OrderMatters() {
	s.orderMatters.Store(true)
}

//
// Methods to add expected queries and results.
//

// AddQuery adds a query and its expected result.
func (s *Server) AddQuery(q string, result *sqltypes.Result) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := strings.ToLower(q)
	s.data[key] = result
	s.queryCalled[key] = 0
}

// AddQueryPattern adds an expected result for a set of queries.
// These patterns are checked if no exact matches from AddQuery() are found.
// This function forces the addition of begin/end anchors (^$) and turns on
// case-insensitive matching mode.
func (s *Server) AddQueryPattern(queryPattern string, result *sqltypes.Result) {
	expr := regexp.MustCompile("(?is)^" + queryPattern + "$")
	s.mu.Lock()
	defer s.mu.Unlock()
	s.patternData[queryPattern] = exprResult{
		queryPattern: queryPattern,
		expr:         expr,
		result:       result,
	}
}

// RemoveQueryPattern removes a query pattern that was previously added.
func (s *Server) RemoveQueryPattern(queryPattern string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.patternData, queryPattern)
	delete(s.patternCalled, queryPattern)
}

// RejectQueryPattern allows a query pattern to be rejected with an error.
func (s *Server) RejectQueryPattern(queryPattern, errMsg string) {
	expr := regexp.MustCompile("(?is)^" + queryPattern + "$")
	s.mu.Lock()
	defer s.mu.Unlock()
	s.patternData[queryPattern] = exprResult{
		queryPattern: queryPattern,
		expr:         expr,
		err:          errMsg,
	}
}

// ClearQueryPattern removes all query patterns set up.
func (s *Server) ClearQueryPattern() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.patternData = make(map[string]exprResult)
	s.patternCalled = make(map[string]int)
}

// AddQueryPatternWithCallback is similar to AddQueryPattern: in addition it calls the provided callback function.
func (s *Server) AddQueryPatternWithCallback(queryPattern string, result *sqltypes.Result, callback func(string)) {
	s.AddQueryPattern(queryPattern, result)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queryPatternUserCallback[s.patternData[queryPattern].expr] = callback
}

// DeleteQuery deletes query from the fake server.
func (s *Server) DeleteQuery(query string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := strings.ToLower(query)
	delete(s.data, key)
	delete(s.queryCalled, key)
}

// DeleteAllQueries deletes all expected queries from the fake server.
func (s *Server) DeleteAllQueries() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = make(map[string]*sqltypes.Result)
	s.patternData = make(map[string]exprResult)
	s.queryCalled = make(map[string]int)
	s.patternCalled = make(map[string]int)
}

// AddRejectedQuery adds a query which will be rejected at execution time.
func (s *Server) AddRejectedQuery(query string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rejectedData[strings.ToLower(query)] = err
}

// SetTxnStatusAfterQuery makes the server report status in the ReadyForQuery
// that ends each simple query equal to query, whether it succeeds or is
// rejected, and in every ReadyForQuery after it until another such query
// changes it. Without it the server always reports idle. A test uses it for
// what PostgreSQL does around a transaction: BEGIN leaves the backend in a
// transaction block, and an error inside one leaves the block failed.
func (s *Server) SetTxnStatusAfterQuery(query string, status protocol.TransactionStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.txnStatusAfter[strings.ToLower(query)] = status
}

// txnStatusAfterQuery returns the status SetTxnStatusAfterQuery set for query.
func (s *Server) txnStatusAfterQuery(query string) (protocol.TransactionStatus, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	status, ok := s.txnStatusAfter[strings.ToLower(query)]
	return status, ok
}

// SetParseError makes extended-protocol Parse messages return err.
func (s *Server) SetParseError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.parseErr = err
}

func (s *Server) getParseError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.parseErr
}

// DeleteRejectedQuery deletes query from the fake server.
func (s *Server) DeleteRejectedQuery(query string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.rejectedData, strings.ToLower(query))
}

// GetQueryCalledNum returns how many times the server executed a certain query.
func (s *Server) GetQueryCalledNum(query string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	num, ok := s.queryCalled[strings.ToLower(query)]
	if !ok {
		return 0
	}
	return num
}

// QueryLog returns the query log as a semicolon separated string.
func (s *Server) QueryLog() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.querylog, ";")
}

// ResetQueryLog resets the query log.
func (s *Server) ResetQueryLog() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.querylog = nil
}

//
// Methods for ordered expected queries.
//

// AddExpectedExecuteFetch appends an ExpectedExecuteFetch to the end.
func (s *Server) AddExpectedExecuteFetch(entry ExpectedExecuteFetch) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expectedExecuteFetch = append(s.expectedExecuteFetch, entry)
}

// AddExpectedQuery adds a single query with no result.
func (s *Server) AddExpectedQuery(q string, err error) {
	s.AddExpectedExecuteFetch(ExpectedExecuteFetch{
		Query:       q,
		QueryResult: &sqltypes.Result{},
		Error:       err,
	})
}

// DeleteAllEntries removes all ordered entries.
func (s *Server) DeleteAllEntries() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expectedExecuteFetch = make([]ExpectedExecuteFetch, 0)
	s.expectedExecuteFetchIndex = 0
}

// VerifyAllExecutedOrFail checks that all expected queries were actually executed.
func (s *Server) VerifyAllExecutedOrFail() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.expectedExecuteFetchIndex != len(s.expectedExecuteFetch) {
		s.t.Errorf("%v: not all expected queries were executed. leftovers: %v", s.name, s.expectedExecuteFetch[s.expectedExecuteFetchIndex:])
	}
}

// GetPatternCalledNum returns how many times a pattern was matched.
func (s *Server) GetPatternCalledNum(pattern string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.patternCalled[pattern]
}

// VerifyAllPatternsUsedOrFail checks that all registered patterns were matched at least once.
func (s *Server) VerifyAllPatternsUsedOrFail() {
	s.mu.Lock()
	defer s.mu.Unlock()

	var unused []string
	for pattern := range s.patternData {
		if s.patternCalled[pattern] == 0 {
			unused = append(unused, pattern)
		}
	}
	if len(unused) > 0 {
		s.t.Errorf("%v: not all query patterns were used. unused patterns: %v", s.name, unused)
	}
}

// SetNeverFail makes unmatched queries return empty results instead of errors.
func (s *Server) SetNeverFail(neverFail bool) {
	s.neverFail.Store(neverFail)
}

// SetIdleSessionTimeout ends every session that sits idle for d with FATAL
// 57P05 and closes its socket, as PostgreSQL's idle_session_timeout does.
// Tests use it to leave a client holding a connection the server already
// closed. Sessions already waiting pick up the new value on their next
// command. Zero disables it.
func (s *Server) SetIdleSessionTimeout(d time.Duration) {
	s.idleSessionTimeout.Store(int64(d))
}

// handleQuery handles a query and returns the result.
// This is called by the handler.
func (s *Server) handleQuery(q string) (*sqltypes.Result, error) {
	if s.orderMatters.Load() {
		return s.handleQueryOrdered(q)
	}

	key := strings.ToLower(q)
	s.mu.Lock()
	s.queryCalled[key]++
	s.querylog = append(s.querylog, key)

	// Check if we should reject it.
	if err, ok := s.rejectedData[key]; ok {
		s.mu.Unlock()
		return nil, err
	}

	// Check explicit queries from AddQuery().
	result, ok := s.data[key]
	if ok {
		s.mu.Unlock()
		return result, nil
	}

	// Check query patterns from AddQueryPattern().
	for _, pat := range s.patternData {
		if pat.expr.MatchString(q) {
			s.patternCalled[pat.queryPattern]++
			userCallback, ok := s.queryPatternUserCallback[pat.expr]
			s.mu.Unlock()
			if ok {
				userCallback(q)
			}
			if pat.err != "" {
				return nil, errors.New(pat.err)
			}
			return pat.result, nil
		}
	}

	s.mu.Unlock()

	if s.neverFail.Load() {
		return &sqltypes.Result{CommandTag: "SELECT 0"}, nil
	}

	// Nothing matched.
	return nil, fmt.Errorf("fakepgserver: query '%s' is not supported on %v", q, s.name)
}

func (s *Server) handleQueryOrdered(q string) (*sqltypes.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	index := s.expectedExecuteFetchIndex

	if index >= len(s.expectedExecuteFetch) {
		if s.neverFail.Load() {
			return &sqltypes.Result{CommandTag: "SELECT 0"}, nil
		}
		s.t.Errorf("%v: got unexpected out of bound fetch: %v >= %v (%s)", s.name, index, len(s.expectedExecuteFetch), q)
		return nil, errors.New("unexpected out of bound fetch")
	}

	entry := s.expectedExecuteFetch[index]
	expected := entry.Query

	if strings.HasSuffix(expected, "*") {
		if !strings.HasPrefix(q, expected[0:len(expected)-1]) {
			if s.neverFail.Load() {
				return &sqltypes.Result{CommandTag: "SELECT 0"}, nil
			}
			s.t.Errorf("%v: got unexpected query start (index=%v): %v != %v", s.name, index, q, expected)
			return nil, errors.New("unexpected query")
		}
	} else {
		if q != expected {
			if s.neverFail.Load() {
				return &sqltypes.Result{CommandTag: "SELECT 0"}, nil
			}
			s.t.Errorf("%v: got unexpected query (index=%v): %v != %v", s.name, index, q, expected)
			return nil, errors.New("unexpected query")
		}
	}

	s.expectedExecuteFetchIndex++
	s.t.Logf("ExecuteFetch: %v: %v", s.name, q)

	if entry.Error != nil {
		return nil, entry.Error
	}

	if entry.AfterCallbackError != nil {
		return entry.QueryResult, entry.AfterCallbackError
	}

	return entry.QueryResult, nil
}

// MakeResult creates a simple sqltypes.Result from column names and row values.
// This is a convenience function for tests. All values are converted to text format.
func MakeResult(columns []string, rows [][]any) *sqltypes.Result {
	fields := make([]*query.Field, len(columns))
	for i, col := range columns {
		fields[i] = &query.Field{
			Name:         col,
			DataTypeOid:  25, // TEXT type OID
			DataTypeSize: -1, // Variable length
		}
	}

	sqlRows := make([]*sqltypes.Row, len(rows))
	for i, row := range rows {
		values := make([]sqltypes.Value, len(row))
		for j, val := range row {
			if val == nil {
				values[j] = nil // NULL
			} else {
				values[j] = fmt.Appendf(nil, "%v", val)
			}
		}
		sqlRows[i] = &sqltypes.Row{Values: values}
	}

	return &sqltypes.Result{
		Fields:     fields,
		Rows:       sqlRows,
		CommandTag: fmt.Sprintf("SELECT %d", len(rows)),
	}
}
