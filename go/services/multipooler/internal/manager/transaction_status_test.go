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

package manager

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

func TestResolveTransactionStatus(t *testing.T) {
	const start, other = int64(1000), int64(2000)
	sessions := func(starts ...int64) xactHolders { return xactHolders{sessionStarts: starts} }
	tests := []struct {
		name    string
		holders xactHolders
		status  string
		want    multipoolermanagerdatapb.TransactionStatus
	}{
		{"a session runs the transaction", sessions(start), xactInProgress, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_IN_PROGRESS},
		// The snapshot's xmax is one past the highest id that has ended, so
		// a transaction newer than every ended one reads as not ended.
		{"a session runs the transaction, the newest there is", sessions(start), xactNotEnded, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_IN_PROGRESS},
		// It was running when the holders were read, which was first.
		{"the transaction committed while the answer was read", sessions(start), xactCommitted, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_IN_PROGRESS},
		{"one of several sessions with the id runs it", sessions(other, start), xactInProgress, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_IN_PROGRESS},
		{"committed", xactHolders{}, xactCommitted, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_COMMITTED},
		{"aborted", xactHolders{}, xactAborted, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_ABORTED},
		{"forgotten", xactHolders{}, xactForgotten, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_FORGOTTEN},
		{"nothing has the id and none of it has ended", xactHolders{}, xactNotEnded, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_NOT_STARTED},
		{"another transaction has the id", sessions(other), xactInProgress, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_ID_REUSED},
		{"another transaction, the newest there is, has the id", sessions(other), xactNotEnded, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_ID_REUSED},
		// The other transaction ended while the answer was read: what it
		// came to is what the id came to.
		{"another transaction had the id and committed", sessions(other), xactCommitted, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_COMMITTED},
		{"another transaction had the id and aborted", sessions(other), xactAborted, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_ABORTED},
		{"in progress and no session has it", xactHolders{}, xactInProgress, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_UNKNOWN},
		{"a session that does not show when its transaction began has the id", sessions(unknownXactStart), xactInProgress, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_UNKNOWN},
		{"such a session has the id, the newest there is", sessions(unknownXactStart), xactNotEnded, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_UNKNOWN},
		{"such a session and the transaction itself have the id", sessions(unknownXactStart, start), xactInProgress, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_IN_PROGRESS},
		{"a prepared transaction has the id", xactHolders{prepared: true}, xactInProgress, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_UNKNOWN},
		// Never not started: something has the id.
		{"a prepared transaction, the newest there is, has the id", xactHolders{prepared: true}, xactNotEnded, multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_UNKNOWN},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveTransactionStatus(start, tt.holders, tt.status)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}

	_, err := resolveTransactionStatus(start, xactHolders{}, "something new")
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_INTERNAL, mterrors.Code(err))
}

// statusRequest asks commerce's shard 0-80 about transactions 900 and 901.
func statusRequest() *multipoolermanagerdatapb.GetTransactionStatusRequest {
	return &multipoolermanagerdatapb.GetTransactionStatusRequest{
		Tablegroup: "commerce", Shard: "0-80",
		Transactions: []*multipoolermanagerdatapb.TransactionRef{
			{XactId: 900, XactStartUsec: 1000},
			{XactId: 901, XactStartUsec: 2000},
		},
	}
}

func TestGetTransactionStatus(t *testing.T) {
	env := newTableGroupTestEnv(t, "commerce", "0-80")
	env.expectPrimary()
	// Transaction 900 is running. Nothing has 901, which aborted.
	env.expect(exactly(transactionHoldersSQL), []string{"ord", "start", "prepared"}, [][]any{{int64(1), int64(1000), "f"}})
	env.expect(exactly(transactionStatusSQL), []string{"status"}, [][]any{{xactInProgress}, {xactAborted}})

	resp, err := env.pm.GetTransactionStatus(t.Context(), statusRequest())
	require.NoError(t, err)
	assert.Equal(t, []multipoolermanagerdatapb.TransactionStatus{
		multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_IN_PROGRESS,
		multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_ABORTED,
	}, resp.Statuses)
	assert.Equal(t, testLeaderRule.GetCoordinatorTerm(), resp.ConsensusRule.GetCoordinatorTerm(), "the rule this pooler is primary under")

	// What has the ids is read before how they ended: a transaction found
	// running is in progress whatever the second read says.
	assert.Equal(t, []string{"SELECT pg_is_in_recovery()", transactionHoldersSQL, transactionStatusSQL}, env.queries)
	assert.Equal(t, [][]any{{"900,901"}}, env.argsOf("pg_stat_activity"))
	assert.Equal(t, [][]any{{"900,901"}}, env.argsOf("pg_xact_status"))
}

func TestGetTransactionStatus_APreparedTransaction(t *testing.T) {
	env := newTableGroupTestEnv(t, "commerce", "0-80")
	env.expectPrimary()
	env.expect(exactly(transactionHoldersSQL), []string{"ord", "start", "prepared"}, [][]any{{int64(2), int64(0), "t"}})
	env.expect(exactly(transactionStatusSQL), []string{"status"}, [][]any{{xactNotEnded}, {xactNotEnded}})

	resp, err := env.pm.GetTransactionStatus(t.Context(), statusRequest())
	require.NoError(t, err)
	assert.Equal(t, []multipoolermanagerdatapb.TransactionStatus{
		multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_NOT_STARTED,
		multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_UNKNOWN,
	}, resp.Statuses)
}

func TestGetTransactionStatus_Refused(t *testing.T) {
	edit := func(f func(*multipoolermanagerdatapb.GetTransactionStatusRequest)) *multipoolermanagerdatapb.GetTransactionStatusRequest {
		req := statusRequest()
		f(req)
		return req
	}
	tests := []struct {
		name     string
		request  *multipoolermanagerdatapb.GetTransactionStatusRequest
		code     mtrpcpb.Code
		contains string
	}{
		{
			"no transactions", edit(func(r *multipoolermanagerdatapb.GetTransactionStatusRequest) { r.Transactions = nil }),
			mtrpcpb.Code_INVALID_ARGUMENT, "no transactions given",
		},
		{
			"a transaction without an id", edit(func(r *multipoolermanagerdatapb.GetTransactionStatusRequest) { r.Transactions[1].XactId = 0 }),
			mtrpcpb.Code_INVALID_ARGUMENT, "transaction 2: a transaction is named by its xact_id and its xact_start_usec",
		},
		{
			"a transaction without a start time", edit(func(r *multipoolermanagerdatapb.GetTransactionStatusRequest) { r.Transactions[0].XactStartUsec = 0 }),
			mtrpcpb.Code_INVALID_ARGUMENT, "transaction 1: a transaction is named by its xact_id and its xact_start_usec",
		},
		{
			"another shard", edit(func(r *multipoolermanagerdatapb.GetTransactionStatusRequest) { r.Shard = "80-inf" }),
			mtrpcpb.Code_FAILED_PRECONDITION, `this pooler serves shard "0-80" of tablegroup "commerce"`,
		},
		{
			"another tablegroup", edit(func(r *multipoolermanagerdatapb.GetTransactionStatusRequest) { r.Tablegroup = "analytics" }),
			mtrpcpb.Code_FAILED_PRECONDITION, `not shard "0-80" of tablegroup "analytics"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newTableGroupTestEnv(t, "commerce", "0-80")
			env.expectPrimary()

			_, err := env.pm.GetTransactionStatus(t.Context(), tt.request)
			require.Error(t, err)
			assert.Equal(t, tt.code, mterrors.Code(err), "%v", err)
			assert.Contains(t, err.Error(), tt.contains)
			assert.Empty(t, env.queriesMatching("pg_xact_status"), "nothing was read")
		})
	}
}

// Only the shard's elected primary answers: a standby's PostgreSQL ran none
// of the shard's transactions.
func TestGetTransactionStatus_RequiresTheElectedPrimary(t *testing.T) {
	env := newTableGroupTestEnv(t, "commerce", "0-80")
	env.notTheElectedPrimary()

	_, err := env.pm.GetTransactionStatus(t.Context(), statusRequest())
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	assert.Empty(t, env.queriesMatching("pg_xact_status"), "nothing was read")
}

// A tablegroup's catalog id tells it from a dropped one of the same name.
func TestCheckOwnShard(t *testing.T) {
	env := newTableGroupTestEnv(t, "commerce", "0-80")
	require.NoError(t, env.pm.checkOwnShard(0, "commerce", "0-80"))
	require.NoError(t, env.pm.checkOwnShard(7, "commerce", "0-80"), "this pooler has no id to compare with")
	require.Error(t, env.pm.checkOwnShard(7, "commerce", "80-inf"))
}
