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

package manager

import (
	"context"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"
)

func ruleOf(term, subterm int64) *clustermetadatapb.RuleNumber {
	return &clustermetadatapb.RuleNumber{CoordinatorTerm: term, LeaderSubterm: subterm}
}

// An ack counts only if it was sent under the rule of the shard's registered
// primary or a newer one; with no registered primary, every ack counts.
func TestFenceAckState_Counts(t *testing.T) {
	ack := fenceAckKey{fenceID: 7, shardID: 41}
	state := func(ackRule, recorded *clustermetadatapb.RuleNumber) fenceAckState {
		st := fenceAckState{acks: map[fenceAckKey]*clustermetadatapb.RuleNumber{ack: ackRule}}
		if recorded != nil {
			st.primaries = map[int64]shardRegistration{41: {rule: recorded}}
		}
		return st
	}
	for name, tc := range map[string]struct {
		ackRule, recorded *clustermetadatapb.RuleNumber
		counts            bool
	}{
		"no registered primary":            {ruleOf(1, 0), nil, true},
		"no registered primary, no rule":   {nil, nil, true},
		"the registered rule":              {ruleOf(2, 0), ruleOf(2, 0), true},
		"a newer term":                     {ruleOf(3, 0), ruleOf(2, 5), true},
		"a newer subterm":                  {ruleOf(2, 1), ruleOf(2, 0), true},
		"an older term: a deposed primary": {ruleOf(1, 9), ruleOf(2, 0), false},
		"an older subterm":                 {ruleOf(2, 0), ruleOf(2, 1), false},
		"no rule against a registered one": {nil, ruleOf(2, 0), false},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.counts, state(tc.ackRule, tc.recorded).counts(7, 41))
		})
	}
	assert.False(t, fenceAckState{}.counts(7, 41), "no ack")
}

// The race the registration closes: the new primary B registered before the
// fence, and the deposed primary A, which the topology still names, acks it
// anyway (here as if from its own read). A's ack does not count; the fence
// commits only on B's, which FenceScopes reaches by B's registered pooler_id.
// A is never refreshed: its rule is older than the registered one.
func TestFenceScopes_AckFromADeposedPrimaryDoesNotCount(t *testing.T) {
	setup := func(t *testing.T, newPrimaryAcks bool) *coordinatorEnv {
		env := newCoordinatorEnv(t)
		env.addPooler(t, "cell2", "orders-0-inf-b", "orders", "0-inf", tgOrders,
			clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA, clustermetadatapb.PoolerServingStatus_SERVING, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE)
		b := string(topoclient.ComponentIDString(&clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell2", Name: "orders-0-inf-b"}))
		env.store.registerPrimary(shardOrders, ruleOf(2, 0), b) // B, before the fence
		var mu sync.Mutex
		calls := 0
		env.client.setRefresh(func(_ context.Context, pooler string, _ *multipoolermanagerdatapb.RefreshCatalogRequest) error {
			if pooler != "orders-0-inf-b" {
				env.store.ackShard(env.shardOf[pooler])
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			calls++
			if calls <= 3 || !newPrimaryAcks {
				// A's ack is in; B cannot ack yet.
				env.store.ackShardUnder(shardOrders, ruleOf(1, 0))
				return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "not drained yet")
			}
			env.store.ackShardUnder(shardOrders, ruleOf(2, 0))
			return nil
		})
		return env
	}
	refreshesOf := func(env *coordinatorEnv, pooler string) int {
		n := 0
		for _, p := range env.client.callsTo() {
			if p == pooler {
				n++
			}
		}
		return n
	}

	t.Run("the fence commits on the new primary's ack", func(t *testing.T) {
		env := setup(t, true)
		o := env.run(t, fence(importOp, "orders", ""))
		require.NoError(t, o.err)
		assert.Greater(t, refreshesOf(env, "orders-0-inf-b"), 3, "refreshed again while only the deposed primary's ack is in")
		assert.Zero(t, refreshesOf(env, "orders-0-inf"), "the deposed primary is not refreshed")
		assert.Equal(t, fenceStateFenced, env.store.fence(whole(tgOrders)).state)
	})
	t.Run("without it, the fence fails at its deadline", func(t *testing.T) {
		env := setup(t, false)
		fenceAckMargin = 50 * time.Millisecond
		o := await(t, env.start(t.Context(), fence(importOp, "orders", ""), 10*time.Millisecond))
		requireRoutingCode(t, o.err, mtrpcpb.Code_DEADLINE_EXCEEDED, "shards [orders/0-inf] did not acknowledge")
		assert.Nil(t, env.store.fence(whole(tgOrders)), "lifted")
	})
}

// When the topology still names the deposed primary A, FenceScopes refreshes
// the registered primary B, found by its pooler_id among the shard's records,
// and commits on B's ack without waiting for the topology to catch up. A is
// never refreshed.
func TestFenceScopes_RefreshesTheRegisteredPrimaryWhileTheTopologyLags(t *testing.T) {
	env := newCoordinatorEnv(t)
	// B's record exists, from before its promotion, and still reads replica.
	env.addPooler(t, "cell2", "orders-0-inf-b", "orders", "0-inf", tgOrders,
		clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA, clustermetadatapb.PoolerServingStatus_SERVING, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE)
	b := string(topoclient.ComponentIDString(&clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell2", Name: "orders-0-inf-b"}))
	env.store.registerPrimary(shardOrders, ruleOf(2, 0), b)
	env.client.setRefresh(func(_ context.Context, pooler string, _ *multipoolermanagerdatapb.RefreshCatalogRequest) error {
		switch pooler {
		case "orders-0-inf-b":
			env.store.ackShardUnder(shardOrders, ruleOf(2, 0))
		case "orders-0-inf":
			env.store.ackShardUnder(shardOrders, ruleOf(1, 0))
		default:
			env.store.ackShard(env.shardOf[pooler])
		}
		return nil
	})

	o := env.run(t, fence(importOp, "orders", ""))
	require.NoError(t, o.err)
	assert.Equal(t, fenceStateFenced, env.store.fence(whole(tgOrders)).state)
	assert.Contains(t, env.client.callsTo(), "orders-0-inf-b")
	assert.NotContains(t, env.client.callsTo(), "orders-0-inf", "the deposed primary is not refreshed")
}

func TestFenceNudgeTarget(t *testing.T) {
	pooler := func(name string, role clustermetadatapb.RoutingRole, rule *clustermetadatapb.RuleNumber) *clustermetadatapb.Multipooler {
		return &clustermetadatapb.Multipooler{
			Id:           &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: name},
			RoutingState: &clustermetadatapb.RoutingState{Role: role, Rule: rule},
		}
	}
	idOf := func(p *clustermetadatapb.Multipooler) string { return string(topoclient.ComponentIDString(p.GetId())) }
	a := pooler("a", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY, ruleOf(1, 0))
	b := pooler("b", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA, nil)
	bPrimary := pooler("b", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY, ruleOf(2, 0))
	c := pooler("c", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY, ruleOf(3, 0))
	for name, tc := range map[string]struct {
		poolers []*clustermetadatapb.Multipooler
		reg     shardRegistration
		want    *clustermetadatapb.Multipooler
	}{
		"no registration: the routing primary":          {[]*clustermetadatapb.Multipooler{a, b}, shardRegistration{}, a},
		"registered under the primary's rule":           {[]*clustermetadatapb.Multipooler{a, b}, shardRegistration{ruleOf(1, 0), idOf(a)}, a},
		"the topology caught up":                        {[]*clustermetadatapb.Multipooler{a, bPrimary}, shardRegistration{ruleOf(2, 0), idOf(b)}, bPrimary},
		"the topology lags: the registered pooler":      {[]*clustermetadatapb.Multipooler{a, b}, shardRegistration{ruleOf(2, 0), idOf(b)}, b},
		"no routing primary: the registered pooler":     {[]*clustermetadatapb.Multipooler{b}, shardRegistration{ruleOf(2, 0), idOf(b)}, b},
		"a newer primary, not registered yet":           {[]*clustermetadatapb.Multipooler{a, b, c}, shardRegistration{ruleOf(2, 0), idOf(b)}, c},
		"the registered pooler is not listed":           {[]*clustermetadatapb.Multipooler{a}, shardRegistration{ruleOf(2, 0), idOf(b)}, nil},
		"a registration with no pooler_id":              {[]*clustermetadatapb.Multipooler{a, b}, shardRegistration{rule: ruleOf(2, 0)}, nil},
		"neither a routing primary nor a listed pooler": {[]*clustermetadatapb.Multipooler{b}, shardRegistration{ruleOf(2, 0), "multipooler-zone1-c"}, nil},
		"no poolers": {nil, shardRegistration{ruleOf(2, 0), idOf(b)}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Same(t, tc.want, fenceNudgeTarget(tc.poolers, true, tc.reg))
		})
	}

	// A partial read, a cell missing: with a registration, the same picks as
	// a complete read; without one, none, since the routing primary of the
	// cells read may be a deposed one whose ack would count.
	for name, tc := range map[string]struct {
		poolers []*clustermetadatapb.Multipooler
		reg     shardRegistration
		want    *clustermetadatapb.Multipooler
	}{
		"the registered pooler is listed":               {[]*clustermetadatapb.Multipooler{a, b}, shardRegistration{ruleOf(2, 0), idOf(b)}, b},
		"only an older routing primary is listed":       {[]*clustermetadatapb.Multipooler{a}, shardRegistration{ruleOf(2, 0), idOf(b)}, nil},
		"the registered rule is the primary's":          {[]*clustermetadatapb.Multipooler{a}, shardRegistration{ruleOf(1, 0), idOf(a)}, a},
		"a newer primary is listed, not the registered": {[]*clustermetadatapb.Multipooler{c}, shardRegistration{ruleOf(2, 0), idOf(b)}, c},
		"no registration: no routing primary pick":      {[]*clustermetadatapb.Multipooler{a, b}, shardRegistration{}, nil},
	} {
		t.Run("partial read: "+name, func(t *testing.T) {
			assert.Same(t, tc.want, fenceNudgeTarget(tc.poolers, false, tc.reg))
		})
	}
}

func TestReadFenceAcksAndShardPrimaries(t *testing.T) {
	tx := newFakeCatalogTx()
	tx.results[selectFenceAcksSQL] = mock.MakeQueryResult([]string{"fence_id", "shard_id", "coordinator_term", "leader_subterm"},
		[][]any{{7, 41, 2, 3}, {7, 42, nil, nil}})
	tx.results[selectShardPrimariesSQL] = mock.MakeQueryResult([]string{"shard_id", "coordinator_term", "leader_subterm", "pooler_id"},
		[][]any{{41, 2, 1, "multipooler-zone1-b"}})

	acks, err := readFenceAcks(context.Background(), tx)
	require.NoError(t, err)
	assert.Equal(t, map[fenceAckKey]*clustermetadatapb.RuleNumber{
		{fenceID: 7, shardID: 41}: ruleOf(2, 3),
		{fenceID: 7, shardID: 42}: nil, // sent under no rule
	}, acks)

	primaries, err := readShardPrimaries(context.Background(), tx)
	require.NoError(t, err)
	assert.Equal(t, map[int64]shardRegistration{41: {rule: ruleOf(2, 1), poolerID: "multipooler-zone1-b"}}, primaries)
}

func TestCheckShardPrimaryRegistration(t *testing.T) {
	valid := func() *multipoolermanagerdatapb.RegisterShardPrimaryRequest {
		return &multipoolermanagerdatapb.RegisterShardPrimaryRequest{
			TablegroupId: 7, Shard: "0-80", ConsensusRule: ruleOf(1, 0), PoolerId: "zone1-pooler",
		}
	}
	require.NoError(t, checkShardPrimaryRegistration(valid()))
	byName := valid()
	byName.TablegroupId, byName.Tablegroup = 0, "default"
	require.NoError(t, checkShardPrimaryRegistration(byName))

	for name, mutate := range map[string]func(r *multipoolermanagerdatapb.RegisterShardPrimaryRequest){
		"no rule":       func(r *multipoolermanagerdatapb.RegisterShardPrimaryRequest) { r.ConsensusRule = nil },
		"no shard":      func(r *multipoolermanagerdatapb.RegisterShardPrimaryRequest) { r.Shard = "" },
		"no tablegroup": func(r *multipoolermanagerdatapb.RegisterShardPrimaryRequest) { r.TablegroupId = 0 },
		"no pooler id":  func(r *multipoolermanagerdatapb.RegisterShardPrimaryRequest) { r.PoolerId = "" },
	} {
		t.Run(name, func(t *testing.T) {
			r := valid()
			mutate(r)
			assert.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(checkShardPrimaryRegistration(r)))
		})
	}
}

// shortRegistrationBackoff makes a failed registration retry quickly.
func shortRegistrationBackoff(t *testing.T) {
	base, maxDelay := catalogReadRetryBase, catalogReadRetryMax
	catalogReadRetryBase, catalogReadRetryMax = 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { catalogReadRetryBase, catalogReadRetryMax = base, maxDelay })
}

// callIndex returns the index of the first call in the log with prefix, or -1.
func callIndex(log []string, prefix string) int {
	for i, c := range log {
		if strings.HasPrefix(c, prefix) {
			return i
		}
	}
	return -1
}

// A routing primary reads its fences only once it is registered as its
// shard's primary, which it does once per rule.
func TestRefreshCatalog_WaitsForTheShardPrimaryRegistration(t *testing.T) {
	t.Run("registers before the first read, once per rule", func(t *testing.T) {
		env := newFenceTestEnv(t, fenceTestCommerceID)
		env.serve(fenceTestSnapshot(7))
		_, err := env.refresh(t, 0)
		require.NoError(t, err)
		_, err = env.refresh(t, 0)
		require.NoError(t, err)

		regs := env.client.GetRegisterShardPrimaryRequests()
		require.Len(t, regs, 1, "registered once for the rule")
		assert.Equal(t, fenceTestCommerceID, regs[0].GetTablegroupId())
		assert.Equal(t, "commerce", regs[0].GetTablegroup())
		assert.Equal(t, "0-80", regs[0].GetShard())
		assert.Equal(t, int64(1), regs[0].GetConsensusRule().GetCoordinatorTerm(), "the rule it is primary under")
		assert.NotEmpty(t, regs[0].GetPoolerId())
		log := env.client.GetCallLog()
		assert.Less(t, callIndex(log, "RegisterShardPrimary("), callIndex(log, "GetRoutingSnapshot("), "registered before the read")
		assert.Equal(t, 2, env.snapshotReads())
	})
	t.Run("a failing registration holds the read until it succeeds", func(t *testing.T) {
		shortRegistrationBackoff(t)
		env := newFenceTestEnv(t, fenceTestCommerceID)
		env.serve(fenceTestSnapshot(7))
		env.client.SetRegisterShardPrimaryError(mterrors.New(mtrpcpb.Code_UNAVAILABLE, "catalog primary unreachable"))
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		_, err := env.pm.RefreshCatalog(ctx, &multipoolermanagerdatapb.RefreshCatalogRequest{})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		assert.Contains(t, err.Error(), "catalog primary unreachable", "names the registration's failure")
		assert.Zero(t, env.snapshotReads(), "no read before the registration")
		env.requireFenced(t)

		env.client.SetRegisterShardPrimaryError(nil)
		_, err = env.refresh(t, 0)
		require.NoError(t, err)
		assert.Equal(t, 1, env.snapshotReads())
		env.requireAdmits(t)
	})
	for _, code := range []mtrpcpb.Code{mtrpcpb.Code_NOT_FOUND, mtrpcpb.Code_UNIMPLEMENTED} {
		t.Run(code.String()+" ends the wait, and the registration keeps being tried", func(t *testing.T) {
			// No catalog or shard yet, or a catalog primary from before the
			// registration.
			shortRegistrationBackoff(t)
			env := newFenceTestEnv(t, fenceTestCommerceID)
			env.serve(fenceTestSnapshot(7))
			env.client.SetRegisterShardPrimaryError(mterrors.ToGRPC(mterrors.New(code, "cannot register")))
			_, err := env.refresh(t, 0)
			require.NoError(t, err)
			assert.Equal(t, 1, env.snapshotReads())
			require.Eventually(t, func() bool { return len(env.client.GetRegisterShardPrimaryRequests()) >= 3 },
				5*time.Second, 5*time.Millisecond, "tried again")

			// Once the catalog can take it, it registers and stops.
			env.client.SetRegisterShardPrimaryError(nil)
			var settled int
			require.Eventually(t, func() bool {
				n := len(env.client.GetRegisterShardPrimaryRequests())
				same := n == settled
				settled = n
				return same
			}, 5*time.Second, 100*time.Millisecond, "stops once registered")
		})
	}
	t.Run("a replica neither registers nor waits", func(t *testing.T) {
		env := newFenceTestEnv(t, fenceTestCommerceID)
		env.pm.stateManager.pgMode = pgmode.InRecovery
		env.serve(fenceTestSnapshot(7))
		_, err := env.refresh(t, 0)
		require.NoError(t, err)
		assert.Empty(t, env.client.GetRegisterShardPrimaryRequests())
		assert.Equal(t, 1, env.snapshotReads())
	})
}

// The registrar registers the pooler when it becomes primary, again under a
// newer rule, never under an older one, and stops when it is no longer
// primary.
func TestShardPrimaryRegistrar(t *testing.T) {
	shortRegistrationBackoff(t)
	env := newFenceTestEnv(t, fenceTestCommerceID)
	registrar := shardPrimaryRegistrar{pm: env.pm}
	primaryUnder := func(rule *clustermetadatapb.RuleNumber) servingstate.State {
		return servingstate.State{
			Routing:       servingstate.RoutingState{Role: servingstate.RoutingRolePrimary, Rule: rule},
			ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING,
		}
	}
	terms := func() []int64 {
		var out []int64
		for _, r := range env.client.GetRegisterShardPrimaryRequests() {
			out = append(out, r.GetConsensusRule().GetCoordinatorTerm())
		}
		return out
	}

	require.NoError(t, registrar.OnStateChange(t.Context(), primaryUnder(ruleOf(2, 0))))
	require.Eventually(t, func() bool { return len(terms()) == 1 }, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, registrar.OnStateChange(t.Context(), primaryUnder(ruleOf(2, 0))))
	require.NoError(t, registrar.OnStateChange(t.Context(), primaryUnder(ruleOf(1, 0))))
	require.NoError(t, registrar.OnStateChange(t.Context(), primaryUnder(ruleOf(3, 0))))
	require.Eventually(t, func() bool { return len(terms()) == 2 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, []int64{2, 3}, terms(), "the same or an older rule registers nothing")

	// A demotion stops a registration that keeps failing.
	env.client.SetRegisterShardPrimaryError(mterrors.New(mtrpcpb.Code_UNAVAILABLE, "unreachable"))
	require.NoError(t, registrar.OnStateChange(t.Context(), primaryUnder(ruleOf(4, 0))))
	require.Eventually(t, func() bool { return len(terms()) > 3 }, 5*time.Second, 5*time.Millisecond, "retried")
	require.NoError(t, registrar.OnStateChange(t.Context(), servingstate.State{
		Routing: servingstate.RoutingState{Role: servingstate.RoutingRoleReplica}, ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING,
	}))
	stopped := len(terms())
	time.Sleep(100 * time.Millisecond)
	assert.LessOrEqual(t, len(terms()), stopped+1, "no retries after the demotion")
}

// The catalog side of RegisterShardPrimary: a write that adds no row is a
// success when a registration under a newer rule holds the shard, and
// NOT_FOUND when the catalog does not hold the shard, so the sender tries
// again.
func TestRegisterShardPrimary_WhenNothingIsWritten(t *testing.T) {
	req := &multipoolermanagerdatapb.RegisterShardPrimaryRequest{
		Tablegroup: constants.DefaultTableGroup, Shard: constants.DefaultShard, ConsensusRule: ruleOf(1, 0), PoolerId: "zone1-pooler",
	}
	setup := func(t *testing.T, shardRows [][]any) *tableGroupTestEnv {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		env.expect("FROM multigres.catalog_state FOR UPDATE", []string{"routing_version", "plan_epoch"}, [][]any{{int64(9), int64(2)}})
		env.expect("^"+regexp.QuoteMeta(registerShardPrimarySQL)+"$", []string{"shard_id"}, nil)
		env.expect("^"+regexp.QuoteMeta(registeredShardSQL)+"$", []string{"shard_id"}, shardRows)
		env.expectCommit()
		return env
	}
	t.Run("a newer rule holds the shard", func(t *testing.T) {
		env := setup(t, [][]any{{int64(1)}})
		_, err := env.pm.RegisterShardPrimary(t.Context(), req)
		require.NoError(t, err)
	})
	t.Run("the shard is not in the catalog", func(t *testing.T) {
		env := setup(t, nil)
		_, err := env.pm.RegisterShardPrimary(t.Context(), req)
		assert.Equal(t, mtrpcpb.Code_NOT_FOUND, mterrors.Code(err), "%v", err)
		assert.Contains(t, err.Error(), "not in the catalog")
	})
}
