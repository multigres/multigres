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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

// Short names for what a shard says of a transaction.
const (
	txInProgress = multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_IN_PROGRESS
	txCommitted  = multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_COMMITTED
	txAborted    = multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_ABORTED
	txForgotten  = multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_FORGOTTEN
	txNotStarted = multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_NOT_STARTED
	txIDReused   = multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_ID_REUSED
	txUnknown    = multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_UNKNOWN
)

func TestDecideTableIntent(t *testing.T) {
	// The intent's transaction began on a shard served under rule 3.1.
	intent := pendingIntent{id: testIntentID, rule: ruleOf(3, 1)}
	tests := []struct {
		name   string
		rule   *clustermetadatapb.RuleNumber
		status multipoolermanagerdatapb.TransactionStatus
		want   intentVerdict
	}{
		{"in progress", ruleOf(3, 1), txInProgress, intentOpen},
		{"rolled back", ruleOf(3, 1), txAborted, intentOrphaned},
		{"never started", ruleOf(3, 1), txNotStarted, intentOrphaned},
		{"its id is another transaction's", ruleOf(3, 1), txIDReused, intentOrphaned},
		{"committed", ruleOf(3, 1), txCommitted, intentTransactionEnded},
		{"forgotten", ruleOf(3, 1), txForgotten, intentTransactionEnded},
		{"the shard could not tell", ruleOf(3, 1), txUnknown, intentUnchecked},
		{"a status this binary does not know", ruleOf(3, 1), multipoolermanagerdatapb.TransactionStatus(99), intentUnchecked},
		{"no status", ruleOf(3, 1), multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_UNSPECIFIED, intentUnchecked},
		// The rule changes with the cohort and the durability policy, under
		// a primary and transactions that stay as they are.
		{"in progress under a newer rule of the same term", ruleOf(3, 2), txInProgress, intentOpen},
		{"in progress under a newer term", ruleOf(4, 0), txInProgress, intentOpen},
		{"rolled back, says a later primary", ruleOf(4, 0), txAborted, intentOrphaned},
		// A deposed primary knows nothing of a transaction that began after
		// it was deposed: it would say the id was never given out.
		{"never started, says a primary deposed before the transaction began", ruleOf(3, 0), txNotStarted, intentUnchecked},
		{"rolled back, says a primary of an older term", ruleOf(2, 9), txAborted, intentUnchecked},
		{"in progress, says a primary of an older term", ruleOf(2, 9), txInProgress, intentUnchecked},
		{"an answer without a rule", nil, txAborted, intentUnchecked},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, why := decideTableIntent(intent, tt.rule, tt.status)
			assert.Equal(t, tt.want, got, why)
			assert.NotEmpty(t, why)
		})
	}
}

// An intent whose transaction has committed is seen so by every pass that
// runs between the gateway's commit of the shards and its commit of the
// intent, so it is reported only once it has stayed.
func TestEndedIntents(t *testing.T) {
	grace := tableIntentCommitGrace
	t.Cleanup(func() { tableIntentCommitGrace = grace })
	tableIntentCommitGrace = 30 * time.Second
	start := time.Now()
	ended := &endedIntents{}

	unresolved, report := ended.seen(41, start)
	assert.False(t, unresolved, "just committed")
	assert.False(t, report)
	unresolved, _ = ended.seen(41, start.Add(29*time.Second))
	assert.False(t, unresolved)

	unresolved, report = ended.seen(41, start.Add(30*time.Second))
	assert.True(t, unresolved, "left behind")
	assert.True(t, report)
	unresolved, report = ended.seen(41, start.Add(35*time.Second))
	assert.True(t, unresolved)
	assert.False(t, report, "reported once")

	// Another intent has its own grace period.
	unresolved, _ = ended.seen(42, start.Add(35*time.Second))
	assert.False(t, unresolved)

	// An intent that a pass no longer finds ended is forgotten: its id is
	// never given to another, but its transaction may be asked about again
	// and found in some other state.
	ended.keep(map[int64]struct{}{42: {}})
	unresolved, _ = ended.seen(41, start.Add(40*time.Second))
	assert.False(t, unresolved, "counted from now")
	unresolved, _ = ended.seen(42, start.Add(65*time.Second))
	assert.True(t, unresolved, "counted from when it was first seen")
}

// intentLoopEnv is the catalog primary with a client to reach shard
// primaries with, and commerce's shard 0-80 served by a routing primary.
type intentLoopEnv struct {
	*tableGroupTestEnv
	client *rpcclient.FakeClient
	// lowPrimary is the routing primary of commerce's shard 0-80.
	lowPrimary *clustermetadatapb.Multipooler
}

func newIntentLoopEnv(t *testing.T) *intentLoopEnv {
	t.Helper()
	grace := tableIntentCommitGrace
	t.Cleanup(func() { tableIntentCommitGrace = grace })
	env := &intentLoopEnv{tableGroupTestEnv: newCatalogTestEnv(t), client: rpcclient.NewFakeClient()}
	env.pm.config.ManagerClient = env.client
	env.addServingPrimary(t, "cell2", "commerce", "0-80", testTableGroupID)
	env.lowPrimary = &clustermetadatapb.Multipooler{
		Id: &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell2", Name: "commerce-0-80"},
	}
	return env
}

var listedIntentColumns = []string{
	"intent_id", "kind", "schema_name", "table_name", "shard_id", "xact_id", "xact_start_usec",
	"coordinator_term", "leader_subterm", "tablegroup_id", "name", "shard_name", "pooler_id", "coordinator_term", "leader_subterm",
}

// listedIntent is a row of the pass's read: an intent to create
// public.<table> in commerce whose transaction is on a shard that has no
// registered primary, served under rule 3.1 when the transaction began.
func listedIntent(id int64, table string, shardID int64, shard string, xactID int64) []any {
	return []any{
		id, tableIntentCreate, "public", table, shardID, xactID, testXactStart,
		int64(3), int64(1), testTableGroupID, "commerce", shard, "", int64(0), int64(0),
	}
}

// expectIntents answers the pass's read with rows, and the delete of the
// orphans with a catalog write in which every intent is found.
func (env *intentLoopEnv) expectIntents(rows ...[]any) {
	env.expect(exactly(listTableIntentsSQL), listedIntentColumns, rows)
	env.expectLock()
	env.expectAnswer(exactly(deleteTableIntentSQL), []string{"intent_id"}, func(args []any) [][]any { return [][]any{{args[0]}} })
	env.expectCommit()
	env.expect("^ROLLBACK$", nil, nil)
}

// lowShardAnswers makes the primary of commerce's shard 0-80 answer under
// rule 3.1 with statuses.
func (env *intentLoopEnv) lowShardAnswers(statuses ...multipoolermanagerdatapb.TransactionStatus) {
	env.client.SetGetTransactionStatusResponse(env.lowPrimary, &multipoolermanagerdatapb.GetTransactionStatusResponse{
		ConsensusRule: ruleOf(3, 1), Statuses: statuses,
	})
}

func TestReconcileTableIntents(t *testing.T) {
	env := newIntentLoopEnv(t)
	env.expectIntents(
		listedIntent(41, "orders", testShardLow, "0-80", 900),
		listedIntent(42, "payments", testShardLow, "0-80", 901),
		listedIntent(43, "refunds", testShardLow, "0-80", 902),
		listedIntent(44, "carts", testShardLow, "0-80", 903),
		listedIntent(45, "items", testShardLow, "0-80", 904),
	)
	env.lowShardAnswers(txInProgress, txAborted, txCommitted, txNotStarted, txUnknown)

	counts, err := env.pm.reconcileTableIntents(t.Context(), &endedIntents{})
	require.ErrorContains(t, err, "the shard could not tell", "what kept the pass from deciding an intent")
	assert.Equal(t, &tableIntentCounts{open: 1, committing: 1, unchecked: 1}, counts)

	// One call for the shard, with every transaction of its intents.
	requests := env.client.GetGetTransactionStatusRequests()
	require.Len(t, requests, 1)
	assert.Equal(t, "commerce", requests[0].GetTablegroup())
	assert.Equal(t, "0-80", requests[0].GetShard())
	assert.Equal(t, testTableGroupID, requests[0].GetTablegroupId())
	var asked []int64
	for _, txn := range requests[0].GetTransactions() {
		asked = append(asked, txn.GetXactId())
		assert.Equal(t, testXactStart, txn.GetXactStartUsec())
	}
	assert.Equal(t, []int64{900, 901, 902, 903, 904}, asked)

	// Only the intents whose transaction did not commit are deleted, in one
	// catalog write that changes no snapshot.
	assert.Equal(t, [][]any{{int64(42)}, {int64(44)}}, env.argsOf("DELETE FROM multigres.table_intent"))
	assert.Empty(t, env.queriesMatching("routing_version + 1"))
	assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
}

func TestReconcileTableIntents_NothingRecorded(t *testing.T) {
	env := newIntentLoopEnv(t)
	env.expectIntents()

	counts, err := env.pm.reconcileTableIntents(t.Context(), &endedIntents{})
	require.NoError(t, err)
	assert.Equal(t, &tableIntentCounts{}, counts)
	assert.Empty(t, env.client.GetGetTransactionStatusRequests(), "no shard is asked")
	assert.Equal(t, []string{listTableIntentsSQL}, env.queries, "nothing is written")
}

// An intent left by a transaction that committed is never deleted. It is
// reported once it has stayed longer than a gateway takes to commit it.
func TestReconcileTableIntents_ReportsWhatACommittedTransactionLeft(t *testing.T) {
	env := newIntentLoopEnv(t)
	env.expectIntents(listedIntent(41, "orders", testShardLow, "0-80", 900))
	env.lowShardAnswers(txCommitted)
	ended := &endedIntents{}

	tableIntentCommitGrace = time.Hour
	counts, err := env.pm.reconcileTableIntents(t.Context(), ended)
	require.NoError(t, err)
	assert.Equal(t, &tableIntentCounts{committing: 1}, counts)

	tableIntentCommitGrace = 0
	counts, err = env.pm.reconcileTableIntents(t.Context(), ended)
	require.NoError(t, err)
	assert.Equal(t, &tableIntentCounts{unresolved: 1}, counts)
	assert.Empty(t, env.queriesMatching("DELETE"), "the intent stays")
}

// A pass that could not decide an intent, because its shard did not answer or
// could not tell, leaves what the loop remembers of it: once the shard
// answers again the intent is not counted from the start, or reported a
// second time.
func TestReconcileTableIntents_RemembersAnIntentItCouldNotDecide(t *testing.T) {
	env := newIntentLoopEnv(t)
	env.expectIntents(listedIntent(41, "orders", testShardLow, "0-80", 900))
	env.lowShardAnswers(txCommitted)
	ended := &endedIntents{}
	lowPrimary := topoclient.ComponentIDString(env.lowPrimary.Id)

	tableIntentCommitGrace = 0
	counts, err := env.pm.reconcileTableIntents(t.Context(), ended)
	require.NoError(t, err)
	assert.Equal(t, &tableIntentCounts{unresolved: 1}, counts)
	first := ended.since[41]
	require.False(t, first.IsZero())

	// The shard cannot be reached.
	env.client.Errors[lowPrimary] = errors.New("connection refused")
	counts, err = env.pm.reconcileTableIntents(t.Context(), ended)
	require.ErrorContains(t, err, "connection refused")
	assert.Equal(t, &tableIntentCounts{unchecked: 1}, counts)
	assert.Equal(t, first, ended.since[41], "a shard that did not answer")

	// It answers, and cannot tell.
	delete(env.client.Errors, lowPrimary)
	env.lowShardAnswers(txUnknown)
	counts, err = env.pm.reconcileTableIntents(t.Context(), ended)
	require.ErrorContains(t, err, "the shard could not tell")
	assert.Equal(t, &tableIntentCounts{unchecked: 1}, counts)
	assert.Equal(t, first, ended.since[41], "a shard that could not tell")

	env.lowShardAnswers(txCommitted)
	counts, err = env.pm.reconcileTableIntents(t.Context(), ended)
	require.NoError(t, err)
	assert.Equal(t, &tableIntentCounts{unresolved: 1}, counts)
	assert.Equal(t, first, ended.since[41], "counted from when it was first seen")
	assert.Contains(t, ended.reported, int64(41), "and not reported again")

	// An intent that is found in another state is forgotten.
	env.lowShardAnswers(txInProgress)
	counts, err = env.pm.reconcileTableIntents(t.Context(), ended)
	require.NoError(t, err)
	assert.Equal(t, &tableIntentCounts{open: 1}, counts)
	assert.Empty(t, ended.since)
	assert.Empty(t, ended.reported)
}

// A shard that cannot be asked leaves its intents where they are, and does
// not keep the pass from the other shards.
func TestReconcileTableIntents_AShardThatCannotBeAsked(t *testing.T) {
	env := newIntentLoopEnv(t)
	env.expectIntents(
		listedIntent(41, "orders", testShardLow, "0-80", 900),
		// No pooler of 80-inf is in the topology.
		listedIntent(42, "payments", testShardHigh, "80-inf", 77),
	)
	env.lowShardAnswers(txAborted)

	counts, err := env.pm.reconcileTableIntents(t.Context(), &endedIntents{})
	require.ErrorContains(t, err, "shard 80-inf of tablegroup commerce")
	assert.Equal(t, &tableIntentCounts{unchecked: 1}, counts)
	assert.Equal(t, [][]any{{int64(41)}}, env.argsOf("DELETE FROM multigres.table_intent"))
}

func TestReconcileTableIntents_AnAnswerThatCannotBeUsed(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(env *intentLoopEnv)
		contains string
	}{
		{
			// The fake refuses as a pooler that is not its shard's primary.
			"the pooler refuses", func(env *intentLoopEnv) {},
			"pooler multipooler-cell2-commerce-0-80",
		},
		{
			"the call fails", func(env *intentLoopEnv) {
				env.client.Errors[topoclient.ComponentIDString(env.lowPrimary.Id)] = errors.New("connection refused")
			},
			"connection refused",
		},
		{
			"the pooler is primary under an older rule than the transaction began under", func(env *intentLoopEnv) {
				env.client.SetGetTransactionStatusResponse(env.lowPrimary, &multipoolermanagerdatapb.GetTransactionStatusResponse{
					ConsensusRule: ruleOf(2, 0), Statuses: []multipoolermanagerdatapb.TransactionStatus{txNotStarted},
				})
			},
			"primary under an older rule",
		},
		{
			"the answer has a status too few", func(env *intentLoopEnv) {
				env.client.SetGetTransactionStatusResponse(env.lowPrimary, &multipoolermanagerdatapb.GetTransactionStatusResponse{ConsensusRule: ruleOf(3, 1)})
			},
			"answered with 0 statuses for 1 transactions",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newIntentLoopEnv(t)
			env.expectIntents(listedIntent(41, "orders", testShardLow, "0-80", 900))
			tt.setup(env)

			counts, err := env.pm.reconcileTableIntents(t.Context(), &endedIntents{})
			require.ErrorContains(t, err, tt.contains)
			assert.Equal(t, &tableIntentCounts{unchecked: 1}, counts)
			assert.Empty(t, env.queriesMatching("DELETE"), "the intent stays")
		})
	}
}

// After a failover the topology may still name the old primary. The shard's
// registration names the new one, which is the one to ask.
func TestReconcileTableIntents_AsksTheRegisteredPrimaryWhileTheTopologyLags(t *testing.T) {
	env := newIntentLoopEnv(t)
	env.addPooler(t, "cell1", "commerce-0-80-b", "commerce", "0-80", testTableGroupID,
		clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA, clustermetadatapb.PoolerServingStatus_SERVING, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE)
	promoted := &clustermetadatapb.Multipooler{
		Id: &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell1", Name: "commerce-0-80-b"},
	}
	row := listedIntent(41, "orders", testShardLow, "0-80", 900)
	row[12], row[13], row[14] = string(topoclient.ComponentIDString(promoted.Id)), int64(4), int64(0)
	env.expectIntents(row)
	// The deposed primary would say the transaction is in progress: its
	// PostgreSQL has not been stopped yet.
	env.lowShardAnswers(txInProgress)
	env.client.SetGetTransactionStatusResponse(promoted, &multipoolermanagerdatapb.GetTransactionStatusResponse{
		ConsensusRule: ruleOf(4, 0), Statuses: []multipoolermanagerdatapb.TransactionStatus{txAborted},
	})

	counts, err := env.pm.reconcileTableIntents(t.Context(), &endedIntents{})
	require.NoError(t, err)
	assert.Equal(t, &tableIntentCounts{}, counts)
	assert.Equal(t, [][]any{{int64(41)}}, env.argsOf("DELETE FROM multigres.table_intent"))
}

// A pooler that is not the catalog primary runs no pass.
func TestTableIntentsPass_OnlyOnTheCatalogPrimary(t *testing.T) {
	env := newIntentLoopEnv(t)
	env.notTheElectedPrimary()
	env.expectIntents(listedIntent(41, "orders", testShardLow, "0-80", 900))

	require.NoError(t, env.pm.tableIntentsPass(t.Context(), &endedIntents{}))
	assert.Empty(t, env.queriesMatching("multigres."), "the catalog was not read")
	assert.Empty(t, env.client.GetGetTransactionStatusRequests())
}
