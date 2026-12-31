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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/multigres/multigres/go/common/mterrors"
)

func TestQueryContextError_NilError(t *testing.T) {
	ctx := context.Background()
	assert.Nil(t, queryContextError(ctx, nil))
}

func TestQueryContextError_CancelTakesPriority(t *testing.T) {
	// Simulate BeginQueryCancel + CancelQuery: context canceled with errQueryCanceled cause.
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(errQueryCanceled)

	// Even though we pass a different error, cancel cause wins.
	err := queryContextError(ctx, errors.New("some gRPC error"))
	assert.Equal(t, errQueryCanceled, err)
}

func TestQueryContextError_DeadlineExceeded(t *testing.T) {
	ctx := context.Background()
	err := queryContextError(ctx, context.DeadlineExceeded)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSQueryCanceled))
	assert.Contains(t, err.Error(), "statement timeout")
}

func TestQueryContextError_WrappedDeadlineExceeded(t *testing.T) {
	ctx := context.Background()
	wrapped := fmt.Errorf("query failed: %w", context.DeadlineExceeded)
	err := queryContextError(ctx, wrapped)
	assert.True(t, mterrors.IsErrorCode(err, mterrors.PgSSQueryCanceled))
	assert.Contains(t, err.Error(), "statement timeout")
}

func TestQueryContextError_UnrelatedError(t *testing.T) {
	ctx := context.Background()
	original := errors.New("connection refused")
	err := queryContextError(ctx, original)
	assert.Equal(t, original, err)
}

func TestQueryContextError_CancelOverDeadline(t *testing.T) {
	// When both cancel cause and DeadlineExceeded are present, cancel wins.
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(errQueryCanceled)

	err := queryContextError(ctx, context.DeadlineExceeded)
	assert.Equal(t, errQueryCanceled, err)
}

func TestQueryContextError_PreservesFatalCleanupFailure(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(errQueryCanceled)
	fatal := mterrors.NewPgError("FATAL", mterrors.PgSSConnectionFailure, "cleanup unconfirmed", "")
	assert.Same(t, fatal, queryContextError(ctx, fatal))
}

// A cancel request with no forwarder cancels the query context, once.
func TestCancelQuery_CancelsContextWithoutForwarder(t *testing.T) {
	c := NewTestConn(&bytes.Buffer{}).Conn
	assert.False(t, c.CancelQuery(), "no query is in flight")

	ctx := c.BeginQueryCancel()
	defer c.EndQueryCancel()
	assert.True(t, c.CancelQuery())
	assert.Equal(t, errQueryCanceled, context.Cause(ctx))
	assert.False(t, c.CancelQuery(), "the query was already cancelled")
}

// A forwarder that takes the cancel leaves the query context alone.
func TestCancelQuery_ForwardedLeavesContextAlone(t *testing.T) {
	c := NewTestConn(&bytes.Buffer{}).Conn
	ctx := c.BeginQueryCancel()
	defer c.EndQueryCancel()

	forwarded := 0
	c.ForwardQueryCancel(func() bool { forwarded++; return true })

	assert.True(t, c.CancelQuery())
	assert.Equal(t, 1, forwarded)
	assert.NoError(t, ctx.Err(), "a forwarded cancel must not cancel the query context")

	// The query is still in flight, so a second request is forwarded too.
	assert.True(t, c.CancelQuery())
	assert.Equal(t, 2, forwarded)
	assert.NoError(t, ctx.Err())
}

// A forwarder that cannot take the cancel falls back to the query context.
func TestCancelQuery_FallsBackWhenNotForwarded(t *testing.T) {
	c := NewTestConn(&bytes.Buffer{}).Conn
	ctx := c.BeginQueryCancel()
	defer c.EndQueryCancel()

	c.ForwardQueryCancel(func() bool { return false })

	assert.True(t, c.CancelQuery())
	assert.Equal(t, errQueryCanceled, context.Cause(ctx))
}

// A nil forwarder restores cancelling the context: the statement moved to a
// connection that a cancel cannot be forwarded to.
func TestCancelQuery_NilForwarderRestoresContextCancel(t *testing.T) {
	c := NewTestConn(&bytes.Buffer{}).Conn
	ctx := c.BeginQueryCancel()
	defer c.EndQueryCancel()

	c.ForwardQueryCancel(func() bool { t.Error("replaced forwarder called"); return true })
	c.ForwardQueryCancel(nil)

	assert.True(t, c.CancelQuery())
	assert.Equal(t, errQueryCanceled, context.Cause(ctx))
}

// The forwarder belongs to one query: the end of the query and the start of
// the next both drop it, so a query never inherits the route of an earlier one.
func TestCancelQuery_ForwarderEndsWithItsQuery(t *testing.T) {
	c := NewTestConn(&bytes.Buffer{}).Conn
	stale := func() bool { t.Error("forwarder of an earlier query called"); return true }

	c.BeginQueryCancel()
	c.ForwardQueryCancel(stale)
	c.EndQueryCancel()
	assert.False(t, c.CancelQuery(), "no query is in flight")

	// Set outside a query, as a request that runs between queries would.
	c.ForwardQueryCancel(stale)
	ctx := c.BeginQueryCancel()
	defer c.EndQueryCancel()
	assert.True(t, c.CancelQuery())
	assert.Equal(t, errQueryCanceled, context.Cause(ctx))
}

// The forwarder makes a request of its own, so it must run without the
// connection's cancel mutex: the query's goroutine takes that mutex when the
// query ends, and must not wait for the request.
func TestCancelQuery_ForwarderRunsWithoutTheMutex(t *testing.T) {
	c := NewTestConn(&bytes.Buffer{}).Conn
	c.BeginQueryCancel()

	inForward := make(chan struct{})
	release := make(chan struct{})
	c.ForwardQueryCancel(func() bool {
		close(inForward)
		<-release
		return true
	})

	done := make(chan bool, 1)
	go func() { done <- c.CancelQuery() }()
	<-inForward

	// The query ends while the cancel is still being forwarded.
	ended := make(chan struct{})
	go func() {
		c.EndQueryCancel()
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("EndQueryCancel waited for the forwarder")
	}

	close(release)
	assert.True(t, <-done)
}

// A cancel that could not be forwarded cancels the query it arrived for, and
// not one that began while it was being forwarded.
func TestCancelQuery_LateFallbackSparesTheNextQuery(t *testing.T) {
	c := NewTestConn(&bytes.Buffer{}).Conn
	first := c.BeginQueryCancel()

	inForward := make(chan struct{})
	release := make(chan struct{})
	c.ForwardQueryCancel(func() bool {
		close(inForward)
		<-release
		return false
	})

	done := make(chan bool, 1)
	go func() { done <- c.CancelQuery() }()
	<-inForward

	c.EndQueryCancel()
	second := c.BeginQueryCancel()
	defer c.EndQueryCancel()

	close(release)
	assert.True(t, <-done)
	assert.Error(t, first.Err())
	assert.NoError(t, second.Err(), "the fallback must not cancel a query that began later")
}
