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

package shardedsetup

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	mdpb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// The tests here play the gateway's part in sharded table DDL, which does not
// exist yet: they run a statement in a transaction on the shards of commerce,
// read the transaction's identity there, and tell the catalog primary. What
// they check is the part that does exist: that the catalog primary learns
// from the shard what became of the transaction, and removes the intent of
// one that did not commit, without anyone telling it.

// intentEnv is what the intent tests drive: the catalog primary's manager and
// its postgres.
type intentEnv struct {
	setup   *shardsetup.ShardSetup
	manager multipoolermanagerpb.MultipoolerManagerClient
	catalog *sql.DB
}

func newIntentEnv(t *testing.T, setup *shardsetup.ShardSetup) *intentEnv {
	t.Helper()
	client, err := shardsetup.NewMultipoolerClient(setup.GetPrimary(t).Multipooler.GrpcPort)
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	db, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%d user=postgres dbname=postgres sslmode=disable password=%s",
		setup.PostgresSocketDir(t), setup.PostgresPort(t), shardsetup.TestPostgresPassword))
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return &intentEnv{setup: setup, manager: client.Manager, catalog: db}
}

// clientStatement is a statement a client runs in a transaction on every
// shard of commerce, as the gateway would run it.
type clientStatement struct {
	env *intentEnv
	// txs are the transaction on each shard, by shard name.
	txs map[string]*sql.Tx
	// txn names the transaction on anchor, the shard the catalog is told
	// about.
	anchor *shardsetup.ProvisionedShard
	txn    *mdpb.ShardTransaction
}

// runOnShards opens a transaction on the primary of each of shards, runs
// statement in it, and reads the identity of the one on the first. The
// transactions are rolled back when the test ends, if it did not end them.
func (env *intentEnv) runOnShards(t *testing.T, statement string, shards ...*shardsetup.ProvisionedShard) *clientStatement {
	t.Helper()
	st := &clientStatement{env: env, txs: map[string]*sql.Tx{}, anchor: shards[0]}
	for _, sh := range shards {
		tx, err := sh.PrimaryDB(t).BeginTx(t.Context(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		_, err = tx.ExecContext(t.Context(), statement)
		require.NoError(t, err, "%s on %s", statement, sh)
		st.txs[sh.Name] = tx
	}
	st.txn = &mdpb.ShardTransaction{
		Tablegroup: st.anchor.TableGroup, Shard: st.anchor.Name, ConsensusRule: env.shardRule(t, st.anchor),
	}
	// The statement the gateway runs.
	require.NoError(t, st.txs[st.anchor.Name].QueryRowContext(t.Context(), shardingcatalog.ShardTransactionSQL).
		Scan(&st.txn.XactId, &st.txn.XactStartUsec))
	return st
}

// shardRule returns the consensus rule the shard's primary registered in the
// catalog, which is the rule a gateway knows it to serve under.
func (env *intentEnv) shardRule(t *testing.T, sh *shardsetup.ProvisionedShard) *clustermetadatapb.RuleNumber {
	t.Helper()
	rule := &clustermetadatapb.RuleNumber{}
	require.NoError(t, env.catalog.QueryRowContext(t.Context(), `SELECT r.coordinator_term, r.leader_subterm
		FROM multigres.shard_primary r
		JOIN multigres.shard s USING (shard_id)
		JOIN multigres.tablegroup g USING (tablegroup_id)
		WHERE g.name = $1 AND s.shard_name = $2`, sh.TableGroup, sh.Name).Scan(&rule.CoordinatorTerm, &rule.LeaderSubterm),
		"the primary of %s is registered in the catalog", sh)
	return rule
}

func (st *clientStatement) commit(t *testing.T) {
	t.Helper()
	for shard, tx := range st.txs {
		require.NoError(t, tx.Commit(), "commit on %s", shard)
	}
}

func (st *clientStatement) rollback(t *testing.T) {
	t.Helper()
	for shard, tx := range st.txs {
		require.NoError(t, tx.Rollback(), "rollback on %s", shard)
	}
}

// commerceTable is the registration of public.<table> in commerce, keyed by
// id through the built-in hash index.
func commerceTable(table string) *mdpb.ShardedTableRegistration {
	return &mdpb.ShardedTableRegistration{
		Tablegroup: "commerce", SchemaName: "public", TableName: table,
		ShardKeyColumns: []string{"id"}, ShardIndex: "hash", Shards: []string{"0-80", "80-inf"},
	}
}

// beginCreate records the intent of st to create public.<table>, and deletes
// it when the test ends if it is still there.
func (st *clientStatement) beginCreate(t *testing.T, table string) int64 {
	t.Helper()
	resp, err := st.env.manager.BeginShardedTableChange(t.Context(), &mdpb.BeginShardedTableChangeRequest{
		Transaction: st.txn,
		Change:      &mdpb.BeginShardedTableChangeRequest_Register{Register: commerceTable(table)},
	})
	require.NoError(t, err)
	id := resp.GetIntentId()
	require.Positive(t, id)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := st.env.manager.AbortShardedTableChanges(ctx, &mdpb.AbortShardedTableChangesRequest{IntentIds: []int64{id}})
		assert.NoError(t, err, "cleanup: delete intent %d", id)
	})
	return id
}

// recorded reports whether the catalog has the intent.
func (env *intentEnv) recorded(t *testing.T, id int64) bool {
	t.Helper()
	var n int
	require.NoError(t, env.catalog.QueryRowContext(t.Context(), `SELECT count(*) FROM multigres.table_intent WHERE intent_id = $1`, id).Scan(&n))
	return n == 1
}

// requireDeleted waits for the catalog primary to delete the intent, which
// it does on a pass of its own every few seconds.
func (env *intentEnv) requireDeleted(t *testing.T, id int64, timeout time.Duration, why string) {
	t.Helper()
	require.Eventually(t, func() bool { return !env.recorded(t, id) }, utils.ScaleTimeout(timeout), 250*time.Millisecond,
		"intent %d was never deleted: %s", id, why)
}

// requireKept requires the intent to outlive two passes of the catalog
// primary.
func (env *intentEnv) requireKept(t *testing.T, id int64, why string) {
	t.Helper()
	for deadline := time.Now().Add(12 * time.Second); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		require.True(t, env.recorded(t, id), "intent %d was deleted: %s", id, why)
	}
}

func (env *intentEnv) snapshot(t *testing.T) *shardingcatalog.Snapshot {
	t.Helper()
	snap, err := shardingcatalog.New(env.setup.CatalogSnapshot(t.Context(), t))
	require.NoError(t, err)
	return snap
}

// transactionStatus asks the primary of sh what became of txns.
func transactionStatus(t *testing.T, sh *shardsetup.ProvisionedShard, pooler *shardsetup.MultipoolerInstance, txns ...*mdpb.TransactionRef) (*mdpb.GetTransactionStatusResponse, error) {
	t.Helper()
	client, err := shardsetup.NewMultipoolerClient(pooler.Multipooler.GrpcPort)
	require.NoError(t, err)
	defer client.Close()
	return client.Manager.GetTransactionStatus(t.Context(), &mdpb.GetTransactionStatusRequest{
		Tablegroup: sh.TableGroup, Shard: sh.Name, Transactions: txns,
	})
}

// dropOnShards drops public.<table> on the primary of every shard of
// commerce when the test ends.
func (env *intentEnv) dropOnShards(t *testing.T, table string) {
	t.Helper()
	t.Cleanup(func() {
		for _, sh := range env.setup.TableGroup(t, "commerce").Shards {
			sh.DropTableIfExists(t, "public."+table)
		}
	})
}

// A transaction that creates a sharded table and rolls back leaves its intent
// behind when nobody tells the catalog: the gateway that ran it died. The
// catalog primary asks the shard, and deletes the intent once the shard says
// the transaction rolled back. While the transaction is open it leaves the
// intent alone, however long that is.
func TestTableIntent_FollowsItsTransaction(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	env := newIntentEnv(t, setup)
	low, high := setup.Shard(t, "commerce", "0-80"), setup.Shard(t, "commerce", "80-inf")

	st := env.runOnShards(t, `CREATE TABLE public.intent_rolled_back (id bigint PRIMARY KEY)`, low, high)
	id := st.beginCreate(t, "intent_rolled_back")
	own := &mdpb.TransactionRef{XactId: st.txn.XactId, XactStartUsec: st.txn.XactStartUsec}

	// The shard knows the transaction by its id and its start time, and
	// tells it from another that would have the same id.
	another := &mdpb.TransactionRef{XactId: own.XactId, XactStartUsec: own.XactStartUsec + 1}
	never := &mdpb.TransactionRef{XactId: own.XactId + 1_000_000, XactStartUsec: own.XactStartUsec}
	resp, err := transactionStatus(t, low, low.Primary(t), own, another, never)
	require.NoError(t, err)
	assert.Equal(t, []mdpb.TransactionStatus{
		mdpb.TransactionStatus_TRANSACTION_STATUS_IN_PROGRESS,
		mdpb.TransactionStatus_TRANSACTION_STATUS_ID_REUSED,
		mdpb.TransactionStatus_TRANSACTION_STATUS_NOT_STARTED,
	}, resp.GetStatuses())
	assert.Equal(t, st.txn.GetConsensusRule().GetCoordinatorTerm(), resp.GetConsensusRule().GetCoordinatorTerm(),
		"the primary answers under the rule it registered")

	// Only the shard's primary answers, and only for its own shard.
	_, err = transactionStatus(t, low, low.Replicas()[0], own)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "a replica: %v", err)
	_, err = transactionStatus(t, high, low.Primary(t), own)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "another shard's primary: %v", err)

	// The name is held, and so is the tablegroup, for as long as the
	// transaction is open.
	other := env.runOnShards(t, `SELECT 1`, low)
	_, err = env.manager.BeginShardedTableChange(t.Context(), &mdpb.BeginShardedTableChangeRequest{
		Transaction: other.txn,
		Change:      &mdpb.BeginShardedTableChangeRequest_Register{Register: commerceTable("intent_rolled_back")},
	})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "another transaction creating the table: %v", err)
	other.rollback(t)
	env.requireKept(t, id, "its transaction is open")
	_, registered := env.snapshot(t).Table("public", "intent_rolled_back")
	assert.False(t, registered, "a table whose transaction is open is not in the snapshot")

	// The client rolls back, and nobody tells the catalog.
	st.rollback(t)
	env.requireDeleted(t, id, 30*time.Second, "its transaction rolled back")
	resp, err = transactionStatus(t, low, low.Primary(t), own)
	require.NoError(t, err)
	assert.Equal(t, []mdpb.TransactionStatus{mdpb.TransactionStatus_TRANSACTION_STATUS_ABORTED}, resp.GetStatuses())

	// The name is free again.
	again := env.runOnShards(t, `CREATE TABLE public.intent_rolled_back (id bigint PRIMARY KEY)`, low, high)
	second := again.beginCreate(t, "intent_rolled_back")
	// This time the gateway is there to say the client rolled back.
	again.rollback(t)
	_, err = env.manager.AbortShardedTableChanges(t.Context(), &mdpb.AbortShardedTableChangesRequest{
		Transactions: []*mdpb.ShardTransaction{again.txn},
	})
	require.NoError(t, err)
	assert.False(t, env.recorded(t, second), "a rollback deletes the transaction's intents at once")
}

// A transaction that commits has its intents committed by the gateway: the
// table is registered, and dropped again the same way.
func TestTableIntent_CommitRegistersTheTable(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	env := newIntentEnv(t, setup)
	low, high := setup.Shard(t, "commerce", "0-80"), setup.Shard(t, "commerce", "80-inf")
	env.dropOnShards(t, "intent_committed")

	st := env.runOnShards(t, `CREATE TABLE public.intent_committed (id bigint PRIMARY KEY)`, low, high)
	id := st.beginCreate(t, "intent_committed")
	st.commit(t)
	resp, err := env.manager.CommitShardedTableChanges(t.Context(), &mdpb.CommitShardedTableChangesRequest{
		IntentIds: []int64{id}, Transactions: []*mdpb.ShardTransaction{st.txn},
	})
	require.NoError(t, err)
	assert.False(t, env.recorded(t, id))

	snap := env.snapshot(t)
	assert.GreaterOrEqual(t, snap.RoutingVersion(), resp.GetRoutingVersion())
	table, ok := snap.Table("public", "intent_committed")
	require.True(t, ok, "the committed table is in the snapshot")
	assert.Equal(t, "commerce", table.TableGroup().Name())
	assert.Equal(t, []string{"id"}, table.PrimaryShardKey().Columns())
	setup.WaitForGatewayRoutingVersion(t, resp.GetRoutingVersion())

	// DROP TABLE, the same way.
	drop := env.runOnShards(t, `DROP TABLE public.intent_committed`, low, high)
	began, err := env.manager.BeginShardedTableChange(t.Context(), &mdpb.BeginShardedTableChangeRequest{
		Transaction: drop.txn,
		Change: &mdpb.BeginShardedTableChangeRequest_Unregister{Unregister: &mdpb.ShardedTableRemoval{
			SchemaName: "public", TableName: "intent_committed", TableId: table.ID(), Shards: []string{"0-80", "80-inf"},
		}},
	})
	require.NoError(t, err)
	_, registered := env.snapshot(t).Table("public", "intent_committed")
	assert.True(t, registered, "the table stays registered while the transaction that drops it is open")
	drop.commit(t)
	_, err = env.manager.CommitShardedTableChanges(t.Context(), &mdpb.CommitShardedTableChangesRequest{IntentIds: []int64{began.GetIntentId()}})
	require.NoError(t, err)
	_, registered = env.snapshot(t).Table("public", "intent_committed")
	assert.False(t, registered, "the dropped table is gone from the snapshot")
	assert.False(t, env.recorded(t, began.GetIntentId()))
}

// A transaction that commits on the shards while the gateway never commits
// its intents leaves the shards with a table the catalog does not have. The
// catalog primary cannot repair that, and must not make it worse: it keeps
// the intent, which still holds the name, and reports it.
func TestTableIntent_LeftByACommittedTransactionIsKeptAndReported(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	env := newIntentEnv(t, setup)
	low, high := setup.Shard(t, "commerce", "0-80"), setup.Shard(t, "commerce", "80-inf")
	env.dropOnShards(t, "intent_left_behind")
	mark := markLog(t, setup.GetPrimary(t))

	st := env.runOnShards(t, `CREATE TABLE public.intent_left_behind (id bigint PRIMARY KEY)`, low, high)
	id := st.beginCreate(t, "intent_left_behind")
	st.commit(t)

	resp, err := transactionStatus(t, low, low.Primary(t), &mdpb.TransactionRef{XactId: st.txn.XactId, XactStartUsec: st.txn.XactStartUsec})
	require.NoError(t, err)
	assert.Equal(t, []mdpb.TransactionStatus{mdpb.TransactionStatus_TRANSACTION_STATUS_COMMITTED}, resp.GetStatuses())

	// It is reported once it has stayed longer than a gateway takes to
	// commit an intent (30 seconds), and is still there.
	require.Eventually(t, func() bool { return mark.logged(t, "a sharded table intent was left behind") },
		utils.ScaleTimeout(90*time.Second), time.Second, "the catalog primary never reported the intent")
	assert.True(t, env.recorded(t, id), "an intent whose transaction committed is never deleted for it")
	_, registered := env.snapshot(t).Table("public", "intent_left_behind")
	assert.False(t, registered, "and its table is not registered for it either")
}

// A failover of the shard ends the transactions its old primary was running.
// The intent names its transaction by an id the old primary's PostgreSQL gave
// out, and it is the new primary that the catalog primary asks: the id means
// nothing there, or names a transaction that the new primary knows only as
// one that never committed.
func TestTableIntent_FailoverEndsItsTransaction(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	env := newIntentEnv(t, setup)
	low := setup.Shard(t, "commerce", "0-80")
	oldPrimary := low.RefreshPrimary(t).Name

	st := env.runOnShards(t, `CREATE TABLE public.intent_failed_over (id bigint PRIMARY KEY)`, low)
	id := st.beginCreate(t, "intent_failed_over")
	env.requireKept(t, id, "its transaction is open")

	low.KillPostgres(t, oldPrimary)
	newPrimary := low.WaitForNewPrimary(t, oldPrimary, 60*time.Second)
	require.NotEqual(t, oldPrimary, newPrimary)
	env.requireDeleted(t, id, 90*time.Second, "the PostgreSQL its transaction ran on is gone")

	// The new primary has no such table: the statement never committed.
	var n int
	require.NoError(t, low.PrimaryDB(t).QueryRowContext(t.Context(),
		`SELECT count(*) FROM pg_class WHERE relname = 'intent_failed_over'`).Scan(&n))
	assert.Zero(t, n)

	// Leave the shard clean for the next test: the old primary rejoins as a
	// replica.
	low.WaitForServing(t, utils.ScaleTimeout(2*time.Minute))
}
