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

package poolerserver

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/admin"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"
)

const testDtxGID = "multigres:42:3f9c2a1e-7b4d-4c8e-9a51-0d2e6f8b1c47"

var (
	commitConclusion   = multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT
	rollbackConclusion = multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK
)

func writableTarget() *query.Target {
	return &query.Target{Mode: query.Mode_MODE_WRITABLE}
}

func TestConcludePreparedSQL(t *testing.T) {
	sql, err := concludePreparedSQL(writableTarget(), testDtxGID, commitConclusion)
	require.NoError(t, err)
	assert.Equal(t, "COMMIT PREPARED '"+testDtxGID+"'", sql)

	sql, err = concludePreparedSQL(writableTarget(), testDtxGID, rollbackConclusion)
	require.NoError(t, err)
	assert.Equal(t, "ROLLBACK PREPARED '"+testDtxGID+"'", sql)

	invalid := []struct {
		name       string
		target     *query.Target
		gid        string
		conclusion multipoolerpb.TransactionConclusion
	}{
		{"nil target", nil, testDtxGID, commitConclusion},
		{"consistent target", &query.Target{Mode: query.Mode_MODE_CONSISTENT}, testDtxGID, commitConclusion},
		{"unspecified mode", &query.Target{}, testDtxGID, commitConclusion},
		{"client GID", writableTarget(), "my-app-txn-1", commitConclusion},
		{"malformed GID", writableTarget(), "multigres:42:x' OR '1'='1", commitConclusion},
		{"empty GID", writableTarget(), "", commitConclusion},
		{"unspecified conclusion", writableTarget(), testDtxGID, multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_UNSPECIFIED},
	}
	for _, tt := range invalid {
		t.Run(tt.name, func(t *testing.T) {
			_, err := concludePreparedSQL(tt.target, tt.gid, tt.conclusion)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
		})
	}
}

func pgError(code, message string) error {
	return mterrors.NewPgError("ERROR", code, message, "")
}

func unreplicatedWarning() *mterrors.PgDiagnostic {
	return mterrors.NewPgNotice("WARNING", "01000",
		"canceling wait for synchronous replication due to user request",
		"The transaction has already committed locally, but might not have been replicated to the standby.")
}

func TestConcludeOutcome(t *testing.T) {
	other := pgError("42501", "permission denied to finish prepared transaction")
	tests := []struct {
		name     string
		results  []*sqltypes.Result
		err      error
		wantCode mtrpcpb.Code // OK: no error
		wantErr  error        // the exact error, when it is passed through
	}{
		{name: "concluded", results: []*sqltypes.Result{{CommandTag: "COMMIT PREPARED"}}},
		{name: "does not exist", err: pgError("42704", `prepared transaction with identifier "x" does not exist`)},
		{name: "busy", err: pgError("55000", `prepared transaction with identifier "x" is busy`), wantCode: mtrpcpb.Code_UNAVAILABLE},
		{
			name:     "standbys did not confirm",
			results:  []*sqltypes.Result{{CommandTag: "COMMIT PREPARED", Notices: []*mterrors.PgDiagnostic{unreplicatedWarning()}}},
			wantCode: mtrpcpb.Code_UNAVAILABLE,
		},
		{
			name:    "an unrelated notice",
			results: []*sqltypes.Result{{CommandTag: "COMMIT PREPARED", Notices: []*mterrors.PgDiagnostic{mterrors.NewPgNotice("NOTICE", "00000", "hello", "")}}},
		},
		{name: "other error passes through", err: other, wantErr: other},
		{name: "connection error passes through", err: errors.New("connection reset"), wantErr: errors.New("connection reset")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := concludeOutcome(testDtxGID, tt.results, tt.err)
			switch {
			case tt.wantErr != nil:
				assert.Equal(t, tt.wantErr.Error(), err.Error())
			case tt.wantCode != mtrpcpb.Code_OK:
				require.Error(t, err)
				assert.Equal(t, tt.wantCode, mterrors.Code(err))
			default:
				assert.NoError(t, err)
			}
		})
	}
}

// fakeSession is an adminSession whose Query records its arguments, closes
// started (if set), blocks until release is closed (if set) and then returns
// results and err.
type fakeSession struct {
	results  []*sqltypes.Result
	err      error
	started  chan struct{}
	release  chan struct{}
	sql      string
	queryCtx context.Context
	released atomic.Bool
}

func (f *fakeSession) Query(ctx context.Context, sql string) ([]*sqltypes.Result, error) {
	f.sql, f.queryCtx = sql, ctx
	if f.started != nil {
		close(f.started)
	}
	if f.release != nil {
		<-f.release
	}
	return f.results, f.err
}

func (f *fakeSession) Release() { f.released.Store(true) }

func acquireFake(f *fakeSession) func(context.Context) (adminSession, error) {
	return func(context.Context) (adminSession, error) { return f, nil }
}

func TestConcludePrepared_Runs(t *testing.T) {
	f := &fakeSession{results: []*sqltypes.Result{{CommandTag: "COMMIT PREPARED"}}}
	var doneCalls atomic.Int32
	err := concludePrepared(t.Context(), slog.New(slog.DiscardHandler), acquireFake(f), testDtxGID, "COMMIT PREPARED 'x'", func() { doneCalls.Add(1) })
	require.NoError(t, err)
	assert.Equal(t, "COMMIT PREPARED 'x'", f.sql)
	assert.True(t, f.released.Load())
	assert.Equal(t, int32(1), doneCalls.Load())
}

func TestConcludePrepared_NoAdminConnection(t *testing.T) {
	var doneCalls atomic.Int32
	acquire := func(context.Context) (adminSession, error) { return nil, errors.New("pool closed") }
	err := concludePrepared(t.Context(), slog.New(slog.DiscardHandler), acquire, testDtxGID, "COMMIT PREPARED 'x'", func() { doneCalls.Add(1) })
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
	assert.Equal(t, int32(1), doneCalls.Load(), "the admission ends")
}

// When the caller gives up, ConcludePrepared returns at once, but the
// statement is not cancelled, and the admission lasts until it finishes.
func TestConcludePrepared_CallerGivesUp(t *testing.T) {
	f := &fakeSession{
		results: []*sqltypes.Result{{CommandTag: "COMMIT PREPARED"}},
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	done := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())

	returned := make(chan error, 1)
	go func() {
		returned <- concludePrepared(ctx, slog.New(slog.DiscardHandler), acquireFake(f), testDtxGID, "COMMIT PREPARED 'x'", func() { close(done) })
	}()
	<-f.started // the statement is running
	cancel()

	select {
	case err := <-returned:
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
	case <-time.After(2 * time.Second):
		t.Fatal("ConcludePrepared did not return when the caller gave up")
	}

	select {
	case <-done:
		t.Fatal("the admission ended while the statement was still running")
	case <-time.After(50 * time.Millisecond):
	}
	require.NotNil(t, f.queryCtx)
	assert.NoError(t, f.queryCtx.Err(), "the statement's context must not end with the caller's")

	close(f.release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the admission did not end when the statement finished")
	}
	assert.True(t, f.released.Load())
}

// adminFailPoolManager is a drain mock pool manager whose admin pool always
// fails, so a test can see whether a request got past admission.
type adminFailPoolManager struct {
	*drainMockPoolManager
	adminCalls atomic.Int32
}

func (m *adminFailPoolManager) GetAdminConn(context.Context) (admin.PooledConn, error) {
	m.adminCalls.Add(1)
	return nil, errors.New("no admin pool in this test")
}

func TestQueryPoolerServerConcludePrepared_Admission(t *testing.T) {
	newServer := func(t *testing.T, role servingstate.RoutingRole) (*QueryPoolerServer, *adminFailPoolManager) {
		mock := &adminFailPoolManager{drainMockPoolManager: newDrainMockPoolManager()}
		s := newTestPoolerWithDrain(mock.drainMockPoolManager)
		s.poolManager = mock
		require.NoError(t, s.OnStateChange(t.Context(), servingState(role)))
		return s, mock
	}

	t.Run("a primary admits it", func(t *testing.T) {
		s, mock := newServer(t, servingstate.RoutingRolePrimary)
		err := s.ConcludePrepared(t.Context(), writableTarget(), testDtxGID, commitConclusion)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no admin connection")
		assert.Equal(t, int32(1), mock.adminCalls.Load())
		mock.mu.Lock()
		defer mock.mu.Unlock()
		assert.Zero(t, mock.regularCount, "the admission ended")
	})

	t.Run("a replica refuses it", func(t *testing.T) {
		s, mock := newServer(t, servingstate.RoutingRoleReplica)
		err := s.ConcludePrepared(t.Context(), writableTarget(), testDtxGID, commitConclusion)
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		assert.Zero(t, mock.adminCalls.Load())
	})

	t.Run("an invalid request is refused before admission", func(t *testing.T) {
		s, mock := newServer(t, servingstate.RoutingRolePrimary)
		err := s.ConcludePrepared(t.Context(), writableTarget(), "my-app-txn-1", commitConclusion)
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err))
		assert.Zero(t, mock.adminCalls.Load())
	})

	t.Run("a pooler of another shard refuses it", func(t *testing.T) {
		s, mock := newServer(t, servingstate.RoutingRolePrimary)
		s.shard = "0-80"
		target := writableTarget()
		target.ShardRef = &clustermetadatapb.ShardRef{Shard: "80-inf"}
		err := s.ConcludePrepared(t.Context(), target, testDtxGID, commitConclusion)
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		assert.Zero(t, mock.adminCalls.Load())
	})
}
