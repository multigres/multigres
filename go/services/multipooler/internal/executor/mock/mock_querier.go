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

// Package mock provides mock implementations for testing.
package mock

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"

	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// QueryService is a mock implementation of executor.InternalQueryService for testing.
type QueryService struct {
	mu           sync.Mutex
	patterns     []queryPattern
	beginErr     error
	adminQueries int
}

type queryPattern struct {
	pattern      *regexp.Regexp
	result       *sqltypes.Result
	err          error
	callback     func(string)
	argsCallback func(string, []any)                           // callback that receives the query's arguments
	ctxCallback  func(context.Context, string)                 // callback that receives context for blocking tests
	answer       func(string, []any) (*sqltypes.Result, error) // if set, computes the result from the query's arguments
	consumeOnce  bool                                          // if true, pattern is removed after first match
}

// NewQueryService creates a new mock query service for testing.
func NewQueryService() *QueryService {
	return &QueryService{}
}

// Compile-time check that QueryService implements InternalQueryService.
var _ executor.InternalQueryService = (*QueryService)(nil)

// AddQueryPattern adds a query pattern with an expected result.
func (m *QueryService) AddQueryPattern(pattern string, result *sqltypes.Result) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.patterns = append(m.patterns, queryPattern{
		pattern: regexp.MustCompile(pattern),
		result:  result,
	})
}

// AddQueryPatternWithCallback adds a query pattern with a callback.
func (m *QueryService) AddQueryPatternWithCallback(pattern string, result *sqltypes.Result, callback func(string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.patterns = append(m.patterns, queryPattern{
		pattern:  regexp.MustCompile(pattern),
		result:   result,
		callback: callback,
	})
}

// AddQueryPatternWithArgsCallback adds a query pattern with a callback that also receives the
// arguments the query was run with (nil for a query run without arguments).
func (m *QueryService) AddQueryPatternWithArgsCallback(pattern string, result *sqltypes.Result, callback func(string, []any)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.patterns = append(m.patterns, queryPattern{
		pattern:      regexp.MustCompile(pattern),
		result:       result,
		argsCallback: callback,
	})
}

// AddQueryPatternWithAnswer adds a query pattern whose result is computed, on every match, from
// the arguments the query was run with (nil for a query run without arguments). This is useful
// when one statement must answer differently by argument, such as a lookup by id.
func (m *QueryService) AddQueryPatternWithAnswer(pattern string, answer func(query string, args []any) (*sqltypes.Result, error)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.patterns = append(m.patterns, queryPattern{
		pattern: regexp.MustCompile(pattern),
		answer:  answer,
	})
}

// AddQueryPatternWithError adds a query pattern that returns an error.
func (m *QueryService) AddQueryPatternWithError(pattern string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.patterns = append(m.patterns, queryPattern{
		pattern: regexp.MustCompile(pattern),
		err:     err,
	})
}

// AddQueryPatternWithContextCallback adds a query pattern with a context-aware callback.
// This is useful for testing blocking queries that should respond to context cancellation.
func (m *QueryService) AddQueryPatternWithContextCallback(pattern string, result *sqltypes.Result, callback func(context.Context, string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.patterns = append(m.patterns, queryPattern{
		pattern:     regexp.MustCompile(pattern),
		result:      result,
		ctxCallback: callback,
	})
}

// AddQueryPatternOnce adds a query pattern that is consumed after the first match.
// This is useful when you need different results for subsequent calls to the same query.
func (m *QueryService) AddQueryPatternOnce(pattern string, result *sqltypes.Result) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.patterns = append(m.patterns, queryPattern{
		pattern:     regexp.MustCompile(pattern),
		result:      result,
		consumeOnce: true,
	})
}

// AddQueryPatternOnceWithError adds a query pattern that returns an error and is consumed after the first match.
func (m *QueryService) AddQueryPatternOnceWithError(pattern string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.patterns = append(m.patterns, queryPattern{
		pattern:     regexp.MustCompile(pattern),
		err:         err,
		consumeOnce: true,
	})
}

// PrependQueryPatternOnce adds a query pattern that is matched before every
// previously-registered pattern, and is consumed after the first match. Query
// matches the pattern list in registration order, so a pattern appended via
// AddQueryPatternOnce normally only takes priority over patterns added
// earlier; this lets a test helper absorb a well-known query that happens
// ahead of the test's own setup (e.g. a startup probe fired by the production
// code under test) without disturbing the order of patterns the test already
// queued for its own assertions.
func (m *QueryService) PrependQueryPatternOnce(pattern string, result *sqltypes.Result) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.patterns = append([]queryPattern{{
		pattern:     regexp.MustCompile(pattern),
		result:      result,
		consumeOnce: true,
	}}, m.patterns...)
}

// ExpectationsWereMet returns an error if any consumeOnce patterns were not matched.
// This is useful for verifying that all expected queries were executed.
func (m *QueryService) ExpectationsWereMet() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var unmet []string
	for _, p := range m.patterns {
		if p.consumeOnce {
			unmet = append(unmet, p.pattern.String())
		}
	}
	if len(unmet) > 0 {
		return fmt.Errorf("expected queries were not executed: %v", unmet)
	}
	return nil
}

// Query implements executor.InternalQueryService.
func (m *QueryService) Query(ctx context.Context, queryStr string) (*sqltypes.Result, error) {
	return m.query(ctx, queryStr, nil)
}

// query answers a query from the first pattern it matches; args are what the query was run
// with, passed to an args callback and otherwise ignored.
func (m *QueryService) query(ctx context.Context, queryStr string, args []any) (*sqltypes.Result, error) {
	m.mu.Lock()
	matchedIndex := -1
	for i := range m.patterns {
		if m.patterns[i].pattern.MatchString(queryStr) {
			matchedIndex = i
			break
		}
	}

	if matchedIndex == -1 {
		m.mu.Unlock()
		return nil, fmt.Errorf("no matching query pattern for: %s", queryStr)
	}

	// Copy the matched pattern's data before potentially modifying the slice
	matched := m.patterns[matchedIndex]

	// Remove the pattern if it should only be used once
	if matched.consumeOnce {
		m.patterns = append(m.patterns[:matchedIndex], m.patterns[matchedIndex+1:]...)
	}
	m.mu.Unlock()

	if matched.callback != nil {
		matched.callback(queryStr)
	}
	if matched.argsCallback != nil {
		matched.argsCallback(queryStr, args)
	}
	if matched.ctxCallback != nil {
		matched.ctxCallback(ctx, queryStr)
	}
	if matched.answer != nil {
		return matched.answer(queryStr, args)
	}
	if matched.err != nil {
		return nil, matched.err
	}
	return matched.result, nil
}

// QueryMultiStatement implements executor.InternalQueryService.
// For the mock, this delegates to Query (result is discarded).
func (m *QueryService) QueryMultiStatement(ctx context.Context, queryStr string) error {
	_, err := m.Query(ctx, queryStr)
	return err
}

// QueryArgs implements executor.InternalQueryService.
// For the mock, matching is done solely on the query string; the arguments reach only an args
// callback.
func (m *QueryService) QueryArgs(ctx context.Context, queryStr string, args ...any) (*sqltypes.Result, error) {
	return m.query(ctx, queryStr, args)
}

// AdminQueryCount returns the number of QueryAdmin* calls.
func (m *QueryService) AdminQueryCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.adminQueries
}

func (m *QueryService) recordAdminQuery() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.adminQueries++
}

// QueryAdmin implements executor.InternalQueryService.
// The mock records admin-pool queries through the same pattern matcher as Query.
func (m *QueryService) QueryAdmin(ctx context.Context, queryStr string) (*sqltypes.Result, error) {
	m.recordAdminQuery()
	return m.Query(ctx, queryStr)
}

// QueryAdminNoQueryText implements executor.InternalQueryService (delegates to Query).
func (m *QueryService) QueryAdminNoQueryText(ctx context.Context, queryStr string) (*sqltypes.Result, error) {
	m.recordAdminQuery()
	return m.Query(ctx, queryStr)
}

// QueryAdminArgs implements executor.InternalQueryService (delegates to Query).
func (m *QueryService) QueryAdminArgs(ctx context.Context, queryStr string, args ...any) (*sqltypes.Result, error) {
	m.recordAdminQuery()
	return m.query(ctx, queryStr, args)
}

// QueryAdminMultiStatement implements executor.InternalQueryService (delegates to Query).
func (m *QueryService) QueryAdminMultiStatement(ctx context.Context, queryStr string) error {
	m.recordAdminQuery()
	_, err := m.Query(ctx, queryStr)
	return err
}

// SetBeginError configures Begin to fail with the given error. Pass nil to clear.
// Useful for exercising transaction-start failure paths.
func (m *QueryService) SetBeginError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.beginErr = err
}

// Begin implements executor.InternalQueryService. The returned transaction
// routes Query/QueryArgs through the same pattern matcher as the stateless
// methods, so tests register patterns for the statements run inside the
// transaction (including BEGIN/COMMIT/ROLLBACK if they want to assert on them).
// BEGIN, COMMIT, and ROLLBACK are matched only when a pattern exists for them;
// otherwise they succeed silently so existing tests need not register them.
func (m *QueryService) Begin(ctx context.Context) (executor.InternalTx, error) {
	m.mu.Lock()
	beginErr := m.beginErr
	m.mu.Unlock()
	if beginErr != nil {
		return nil, beginErr
	}
	if err := m.queryIfMatched(ctx, "BEGIN"); err != nil {
		return nil, err
	}
	return &mockTx{m: m}, nil
}

// BeginAdmin implements executor.InternalQueryService. The mock has no
// separate admin pool, so this behaves identically to Begin.
func (m *QueryService) BeginAdmin(ctx context.Context) (executor.InternalTx, error) {
	return m.Begin(ctx)
}

// queryIfMatched runs queryStr through the matcher only if a pattern matches it,
// returning any configured error. Unmatched control statements succeed silently.
func (m *QueryService) queryIfMatched(ctx context.Context, queryStr string) error {
	m.mu.Lock()
	matched := false
	for i := range m.patterns {
		if m.patterns[i].pattern.MatchString(queryStr) {
			matched = true
			break
		}
	}
	m.mu.Unlock()
	if !matched {
		return nil
	}
	_, err := m.Query(ctx, queryStr)
	return err
}

// mockTx is the mock implementation of executor.InternalTx.
type mockTx struct {
	m        *QueryService
	finished bool
}

// Query implements executor.InternalTx.
func (tx *mockTx) Query(ctx context.Context, queryStr string) (*sqltypes.Result, error) {
	if tx.finished {
		return nil, errors.New("transaction already finished")
	}
	return tx.m.Query(ctx, queryStr)
}

// QueryArgs implements executor.InternalTx.
func (tx *mockTx) QueryArgs(ctx context.Context, queryStr string, args ...any) (*sqltypes.Result, error) {
	if tx.finished {
		return nil, errors.New("transaction already finished")
	}
	return tx.m.query(ctx, queryStr, args)
}

// Commit implements executor.InternalTx.
func (tx *mockTx) Commit(ctx context.Context) error {
	if tx.finished {
		return errors.New("transaction already finished")
	}
	tx.finished = true
	return tx.m.queryIfMatched(ctx, "COMMIT")
}

// Rollback implements executor.InternalTx.
func (tx *mockTx) Rollback(ctx context.Context) error {
	if tx.finished {
		return nil
	}
	tx.finished = true
	return tx.m.queryIfMatched(ctx, "ROLLBACK")
}

// MakeQueryResult creates a sqltypes.Result from columns and rows.
func MakeQueryResult(columns []string, rows [][]any) *sqltypes.Result {
	result := &sqltypes.Result{
		Fields: make([]*query.Field, len(columns)),
		Rows:   make([]*sqltypes.Row, len(rows)),
	}

	for i, col := range columns {
		result.Fields[i] = &query.Field{Name: col}
	}

	for i, row := range rows {
		values := make([]sqltypes.Value, len(row))
		for j, val := range row {
			if val == nil {
				values[j] = nil
			} else {
				values[j] = fmt.Appendf(nil, "%v", val)
			}
		}
		result.Rows[i] = &sqltypes.Row{Values: values}
	}

	return result
}
