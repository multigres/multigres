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
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
)

const (
	actionPrepare  = multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_PREPARE
	actionCommit   = multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_COMMIT
	actionRollback = multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_ROLLBACK
)

func concludeRequest(id string, action multipoolermanagerdatapb.CatalogTransactionAction) *multipoolermanagerdatapb.ConcludeCatalogTransactionRequest {
	return &multipoolermanagerdatapb.ConcludeCatalogTransactionRequest{CatalogTransactionId: id, Action: action}
}

// snapshotQueries is what validating a catalog write reads, in order.
var snapshotQueries = []string{
	snapshotTableGroupsQuery, snapshotShardsQuery, snapshotTablesQuery,
	snapshotShardIndicesQuery, snapshotShardKeysQuery, snapshotShardKeyColumnsQuery, selectRoutingRulesSQL, selectFencesSQL,
}

// advancePlansSQL is the version advance of a change that invalidates plans.
const advancePlansSQL = "UPDATE multigres.catalog_state SET routing_version = routing_version + 1, plan_epoch = plan_epoch + 1 RETURNING routing_version, plan_epoch"

// openCatalogTx opens a held catalog transaction that has registered
// public.orders, and registers what concluding it runs: the snapshot reads,
// the version advance to 5 and plan epoch 3, COMMIT and ROLLBACK. It returns
// the transaction's id; env.queries is cleared, so it holds only what
// follows.
func openCatalogTx(t *testing.T, env *tableGroupTestEnv) string {
	t.Helper()
	env.expectRegister(registerCatalog{})
	env.expectCatalogRows()
	env.expect("SET routing_version = routing_version \\+ 1, plan_epoch = plan_epoch \\+ 1",
		[]string{"routing_version", "plan_epoch"}, [][]any{{int64(5), int64(3)}})
	env.expectCommit()
	resp, err := env.pm.RegisterShardedTable(t.Context(), registerOrders())
	require.NoError(t, err)
	env.queries, env.args = nil, nil
	return resp.CatalogTransactionId
}

// shortenCatalogTxTimers sets how long a held transaction may stay open, and
// how long a prepared one is kept, for the length of the test.
func shortenCatalogTxTimers(t *testing.T, maxAge, grace time.Duration) {
	t.Helper()
	savedAge, savedGrace := catalogTxMaxAge, catalogTxCommitGrace
	catalogTxMaxAge, catalogTxCommitGrace = maxAge, grace
	t.Cleanup(func() { catalogTxMaxAge, catalogTxCommitGrace = savedAge, savedGrace })
}

func TestConcludeCatalogTransaction_Commit(t *testing.T) {
	env := newCatalogTestEnv(t)
	hs := env.withHealthStreamer(t, clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	id := openCatalogTx(t, env)

	resp, err := env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, actionCommit))
	require.NoError(t, err)
	assert.Equal(t, int64(5), resp.RoutingVersion)
	assert.Equal(t, testLeaderRule.CoordinatorTerm, resp.ConsensusRule.GetCoordinatorTerm(), "the rule the versions are published under")

	// As writeCatalog commits a write: validate what the snapshot would be,
	// advance once, commit, publish.
	want := append([]string{"SELECT pg_is_in_recovery()"}, snapshotQueries...)
	want = append(want, advancePlansSQL, "COMMIT")
	assert.Equal(t, want, env.queries)
	assert.Equal(t, int64(5), hs.getState().RoutingVersion)
	assert.Equal(t, int64(3), hs.getState().PlanEpoch, "a new sharded table invalidates cached plans")
	assert.Nil(t, env.pm.heldCatalog.held, "the slot is free")

	_, err = env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, actionCommit))
	require.Error(t, err, "a transaction commits once")
	assert.Equal(t, mtrpcpb.Code_ABORTED, mterrors.Code(err))
}

func TestConcludeCatalogTransaction_PrepareThenCommit(t *testing.T) {
	env := newCatalogTestEnv(t)
	id := openCatalogTx(t, env)

	resp, err := env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, actionPrepare))
	require.NoError(t, err)
	assert.Zero(t, resp.RoutingVersion, "nothing is committed yet")
	assert.Equal(t, append([]string{"SELECT pg_is_in_recovery()"}, snapshotQueries...), env.queries,
		"prepare makes the checks commit would fail on, and commits nothing")
	require.NotNil(t, env.pm.heldCatalog.find(id), "the transaction stays open")

	resp, err = env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, actionCommit))
	require.NoError(t, err)
	assert.Equal(t, int64(5), resp.RoutingVersion)
	assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
}

// A client that takes its time between the gateway's prepare and commit must
// not lose the catalog transaction to the age limit in between: the shards
// have committed by then.
func TestConcludeCatalogTransaction_PrepareKeepsTheTransactionForTheCommit(t *testing.T) {
	shortenCatalogTxTimers(t, 100*time.Millisecond, time.Minute)
	env := newCatalogTestEnv(t)
	id := openCatalogTx(t, env)

	_, err := env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, actionPrepare))
	require.NoError(t, err)
	time.Sleep(300 * time.Millisecond) // past the age limit
	_, err = env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, actionCommit))
	require.NoError(t, err)
}

func TestConcludeCatalogTransaction_Rollback(t *testing.T) {
	env := newCatalogTestEnv(t)
	id := openCatalogTx(t, env)

	resp, err := env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, actionRollback))
	require.NoError(t, err)
	assert.Zero(t, resp.RoutingVersion)
	assert.Equal(t, []string{"ROLLBACK"}, env.queries, "no check and no version advance")
	assert.Nil(t, env.pm.heldCatalog.held)

	// Rolling back is idempotent: the gateway may retry it, and a
	// transaction this pooler ended by itself is rolled back already.
	_, err = env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, actionRollback))
	require.NoError(t, err)
	_, err = env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest("3f0c6c3a-7b0e-4a55-9d0f-0c7d6f1a2b3c", actionRollback))
	require.NoError(t, err)
}

func TestConcludeCatalogTransaction_Rejects(t *testing.T) {
	env := newCatalogTestEnv(t)
	for _, c := range []struct {
		name string
		req  *multipoolermanagerdatapb.ConcludeCatalogTransactionRequest
		code mtrpcpb.Code
	}{
		{"no id", concludeRequest("", actionCommit), mtrpcpb.Code_INVALID_ARGUMENT},
		{"no action", concludeRequest("x", multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_UNSPECIFIED), mtrpcpb.Code_INVALID_ARGUMENT},
		{"commit of a transaction that is not open", concludeRequest("x", actionCommit), mtrpcpb.Code_ABORTED},
		{"prepare of a transaction that is not open", concludeRequest("x", actionPrepare), mtrpcpb.Code_ABORTED},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := env.pm.ConcludeCatalogTransaction(t.Context(), c.req)
			require.Error(t, err)
			assert.Equal(t, c.code, mterrors.Code(err))
		})
	}
	assert.Empty(t, env.queries)
}

// A pooler that is the primary under another rule than the one the
// transaction began under must not commit it: its versions would be published
// under the wrong rule.
func TestConcludeCatalogTransaction_RuleChangedSinceItBegan(t *testing.T) {
	for _, action := range []multipoolermanagerdatapb.CatalogTransactionAction{actionPrepare, actionCommit} {
		t.Run(action.String(), func(t *testing.T) {
			env := newCatalogTestEnv(t)
			var term atomic.Int64
			term.Store(1)
			env.pm.stateManager = NewStateManager(env.pm.logger, env.pm.record, func() *clustermetadatapb.ConsensusStatus {
				return leaderAtTerm(term.Load())
			})
			env.pm.stateManager.pgMode = pgmode.Primary
			id := openCatalogTx(t, env)
			term.Store(2)

			_, err := env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, action))
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
			assert.Contains(t, err.Error(), "the catalog primary changed")
			assert.Empty(t, env.queriesMatching("COMMIT"))
			assert.Equal(t, "ROLLBACK", env.queries[len(env.queries)-1])
			assert.Nil(t, env.pm.heldCatalog.held)
		})
	}
}

func TestConcludeCatalogTransaction_AFailedCheckOrCommitEndsTheTransaction(t *testing.T) {
	cases := []struct {
		name    string
		failing string
		action  multipoolermanagerdatapb.CatalogTransactionAction
	}{
		{"prepare finds the snapshot unreadable", "FROM multigres.shard ORDER BY", actionPrepare},
		{"commit finds the snapshot unreadable", "FROM multigres.shard ORDER BY", actionCommit},
		{"the version advance fails", "SET routing_version", actionCommit},
		{"the commit fails", "^COMMIT$", actionCommit},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			hs := env.withHealthStreamer(t, clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
			env.qs.AddQueryPatternWithError(c.failing, errors.New("connection reset"))
			id := openCatalogTx(t, env)

			_, err := env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, c.action))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "connection reset")
			assert.Nil(t, env.pm.heldCatalog.held, "the transaction is over either way")
			assert.Zero(t, hs.getState().RoutingVersion, "nothing is published")
		})
	}
}

// A write outside the held-transaction calls would otherwise leave the
// version the writers were given stale; the catalog_state lock rules it out,
// and the commit checks it.
func TestConcludeCatalogTransaction_VersionMustBeTheOneWritersWereGiven(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expect("SET routing_version", []string{"routing_version", "plan_epoch"}, [][]any{{int64(9), int64(3)}})
	id := openCatalogTx(t, env)

	_, err := env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, actionCommit))
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_INTERNAL, mterrors.Code(err))
	assert.Empty(t, env.queriesMatching("COMMIT"))
}

func TestHeldCatalogTx_ExpiresWhenNobodyConcludesIt(t *testing.T) {
	shortenCatalogTxTimers(t, 50*time.Millisecond, 50*time.Millisecond)
	env := newCatalogTestEnv(t)
	id := openCatalogTx(t, env)

	// find takes the slot's lock, which the expiry releases the slot under,
	// so env.queries is safe to read once find reports the slot free.
	require.Eventually(t, func() bool { return env.pm.heldCatalog.find(id) == nil }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, []string{"ROLLBACK"}, env.queries)

	_, err := env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, actionCommit))
	require.Error(t, err, "the client's transaction cannot commit")
	assert.Equal(t, mtrpcpb.Code_ABORTED, mterrors.Code(err))
	assert.Contains(t, err.Error(), "is not open on this pooler")

	// The next transaction gets the slot.
	resp, err := env.pm.RegisterShardedTable(t.Context(), registerOrders())
	require.NoError(t, err)
	assert.NotEqual(t, id, resp.CatalogTransactionId)
	_, err = env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(resp.CatalogTransactionId, actionRollback))
	require.NoError(t, err)
}

func TestHeldCatalogTx_OneAtATime(t *testing.T) {
	t.Run("a second transaction waits for the first to end", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		first := openCatalogTx(t, env)

		type result struct {
			id  string
			err error
		}
		done := make(chan result, 1)
		go func() {
			resp, err := env.pm.RegisterShardedTable(t.Context(), registerOrders())
			done <- result{resp.GetCatalogTransactionId(), err}
		}()
		select {
		case r := <-done:
			t.Fatalf("the second transaction did not wait: %+v", r)
		case <-time.After(100 * time.Millisecond):
		}

		_, err := env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(first, actionRollback))
		require.NoError(t, err)
		select {
		case r := <-done:
			require.NoError(t, r.err)
			assert.NotEqual(t, first, r.id)
		case <-time.After(5 * time.Second):
			t.Fatal("the second transaction never got the slot")
		}
	})
	t.Run("and gives up when its time runs out, without touching the catalog", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		openCatalogTx(t, env)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_, err := env.pm.RegisterShardedTable(ctx, registerOrders())
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_ABORTED, mterrors.Code(err))
		assert.Contains(t, err.Error(), "another transaction is changing the sharding catalog")
		assert.Empty(t, env.queriesMatching("FOR UPDATE"), "it never began a transaction of its own")
	})
}

func TestWriteHeldCatalog(t *testing.T) {
	noChange := func(context.Context, executor.InternalTx, catalogVersions, int64) (catalogChange, error) {
		return catalogNoSnapshotChange, nil
	}
	t.Run("the writer runs under the lock with the version its change commits at", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		var current catalogVersions
		var next int64
		id, err := env.pm.writeHeldCatalog(t.Context(), "", func(_ context.Context, _ executor.InternalTx, c catalogVersions, n int64) (catalogChange, error) {
			current, next = c, n
			return catalogNoSnapshotChange, nil
		})
		require.NoError(t, err)
		assert.NotEmpty(t, id)
		assert.Equal(t, catalogVersions{routingVersion: 4, planEpoch: 2}, current)
		assert.Equal(t, int64(5), next)
	})
	t.Run("the strongest change of its writers decides what the commit advances", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.expectCatalogRows()
		env.expect("SET routing_version = routing_version \\+ 1, plan_epoch = plan_epoch \\+ 1",
			[]string{"routing_version", "plan_epoch"}, [][]any{{int64(5), int64(3)}})
		id, err := env.pm.writeHeldCatalog(t.Context(), "", func(context.Context, executor.InternalTx, catalogVersions, int64) (catalogChange, error) {
			return catalogInvalidatesPlans, nil
		})
		require.NoError(t, err)
		_, err = env.pm.writeHeldCatalog(t.Context(), id, noChange)
		require.NoError(t, err)

		resp, err := env.pm.ConcludeCatalogTransaction(t.Context(), concludeRequest(id, actionCommit))
		require.NoError(t, err)
		assert.Equal(t, int64(5), resp.RoutingVersion)
		assert.Len(t, env.queriesMatching("plan_epoch = plan_epoch + 1"), 1)
	})
	t.Run("an id this pooler does not hold is refused", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		_, err := env.pm.writeHeldCatalog(t.Context(), "3f0c6c3a-7b0e-4a55-9d0f-0c7d6f1a2b3c", noChange)
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_ABORTED, mterrors.Code(err))
		assert.Empty(t, env.queriesMatching("FOR UPDATE"))
	})
	t.Run("a failed lock frees the slot", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.qs.AddQueryPatternWithError("FROM multigres.catalog_state FOR UPDATE", errors.New("lock timeout"))
		_, err := env.pm.writeHeldCatalog(t.Context(), "", noChange)
		require.Error(t, err)
		assert.Nil(t, env.pm.heldCatalog.held)
	})
	t.Run("a failed begin frees the slot", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.qs.SetBeginError(errors.New("admin pool closed"))
		_, err := env.pm.writeHeldCatalog(t.Context(), "", noChange)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to begin catalog transaction")
		assert.Nil(t, env.pm.heldCatalog.held)
	})
	t.Run("not the elected primary", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.pm.stateManager = NewStateManager(env.pm.logger, env.pm.record, nilConsensusStatus)
		env.pm.stateManager.pgMode = pgmode.Primary
		env.expectPrimary()
		_, err := env.pm.writeHeldCatalog(t.Context(), "", noChange)
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		assert.Nil(t, env.pm.heldCatalog.held)
	})
}

// Closing the manager closes the admin pool, so a transaction held between
// calls is rolled back first.
func TestRollbackHeldCatalogTx(t *testing.T) {
	env := newCatalogTestEnv(t)
	id := openCatalogTx(t, env)

	env.pm.rollbackHeldCatalogTx(t.Context())
	assert.Equal(t, []string{"ROLLBACK"}, env.queries)
	assert.Nil(t, env.pm.heldCatalog.find(id))

	env.pm.rollbackHeldCatalogTx(t.Context()) // nothing held: nothing to do
	assert.Equal(t, []string{"ROLLBACK"}, env.queries)
}
