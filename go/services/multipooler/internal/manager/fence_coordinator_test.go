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
	"errors"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

// fakeFenceStore is an in-memory fenceStore over a routingCatalog. Its
// writes run the same planning as the catalog's (planFenceChange,
// planFenceCommit, planFenceAbandon), each at the next routing version.
type fakeFenceStore struct {
	mu   sync.Mutex
	cat  *routingCatalog
	acks map[fenceAckKey]bool
	// ackRules are the rules acks were sent under; an ack with none is sent
	// under no rule. primaries are the shards' registered primaries.
	ackRules  map[fenceAckKey]*clustermetadatapb.RuleNumber
	primaries map[int64]shardRegistration
	nextID    int64
	// writes records every write that changed the catalog, in order.
	writes []fakeFenceWrite
	// reads counts readFenceProgress calls.
	reads int
	// readErrs and commitErrs fail the next readFenceProgress and
	// commitFences calls, one each, writing nothing.
	readErrs   []error
	commitErrs []error
	// afterCommit, if set, runs with the call's context after a commit that
	// wrote FENCED, before commitFences returns.
	afterCommit func(ctx context.Context)
}

// fakeFenceWrite is one write of the fake store: what it did, the routing
// version it committed at, and the fence rows it inserted, changed or
// deleted, as they were after it (before it, for a delete).
type fakeFenceWrite struct {
	kind    string
	version int64
	fences  []catalogFence
}

func newFakeFenceStore(fences ...catalogFence) *fakeFenceStore {
	return &fakeFenceStore{
		cat: unfencedCatalog(fences...), acks: map[fenceAckKey]bool{}, nextID: 500,
		ackRules: map[fenceAckKey]*clustermetadatapb.RuleNumber{}, primaries: map[int64]shardRegistration{},
	}
}

func (s *fakeFenceStore) raiseFences(_ context.Context, change fenceChange) (fenceChangeResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change.operationID = canonicalOperationID(change.operationID)
	plan, err := planFenceChange(s.cat, change)
	if err != nil {
		return fenceChangeResult{}, err
	}
	var result fenceChangeResult
	if len(plan.inserts) > 0 {
		next := s.cat.routingVersion + 1
		for _, scope := range plan.inserts {
			s.nextID++
			f := catalogFence{fenceID: s.nextID, operationID: change.operationID, scope: scope, state: fenceStateFencing, version: next}
			s.cat.fences = append(s.cat.fences, f)
			result.awaitedFences = append(result.awaitedFences, f)
		}
		s.cat.routingVersion = next
		s.writes = append(s.writes, fakeFenceWrite{kind: "raise", version: next, fences: slices.Clone(result.awaitedFences)})
	}
	result.awaitedFences = append(result.awaitedFences, plan.pending...)
	result.versions = catalogVersions{routingVersion: s.cat.routingVersion}
	return result, nil
}

func (s *fakeFenceStore) readFenceProgress(_ context.Context, operationID string, fences []catalogFence) (fenceProgress, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	if len(s.readErrs) > 0 {
		err := s.readErrs[0]
		s.readErrs = s.readErrs[1:]
		return fenceProgress{}, err
	}
	return fenceAckProgress(snapshotOf(s.cat), operationID, fences, s.ackState()), nil
}

func (s *fakeFenceStore) commitFences(ctx context.Context, operationID string, fences []catalogFence) (catalogVersions, []*shardingcatalog.Shard, error) {
	s.mu.Lock()
	if len(s.commitErrs) > 0 {
		err := s.commitErrs[0]
		s.commitErrs = s.commitErrs[1:]
		s.mu.Unlock()
		return catalogVersions{}, nil, err
	}
	ids, missing, err := planFenceCommit(snapshotOf(s.cat), operationID, fences, s.ackState())
	if err != nil || len(ids) == 0 {
		defer s.mu.Unlock()
		return catalogVersions{routingVersion: s.cat.routingVersion}, missing, err
	}
	next := s.cat.routingVersion + 1
	var changed []catalogFence
	for _, id := range ids {
		f := catFence(s.cat, id)
		f.state, f.version = fenceStateFenced, next
		changed = append(changed, *f)
	}
	s.cat.routingVersion = next
	s.writes = append(s.writes, fakeFenceWrite{kind: "commit", version: next, fences: changed})
	afterCommit := s.afterCommit
	s.mu.Unlock()
	if afterCommit != nil {
		afterCommit(ctx)
	}
	return catalogVersions{routingVersion: next}, nil, nil
}

func (s *fakeFenceStore) abandonFences(_ context.Context, operationID string, awaited []catalogFence) (catalogVersions, []*shardingcatalog.Fence, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	deleted := planFenceAbandon(snapshotOf(s.cat), operationID, awaited)
	if len(deleted) == 0 {
		return catalogVersions{routingVersion: s.cat.routingVersion}, nil, nil
	}
	var ids []int64
	for _, f := range deleted {
		ids = append(ids, f.ID())
	}
	s.deleteLocked("abandon", ids...)
	return catalogVersions{routingVersion: s.cat.routingVersion}, deleted, nil
}

// catFence returns the fence row of cat with id, or nil.
func catFence(cat *routingCatalog, id int64) *catalogFence {
	for i := range cat.fences {
		if cat.fences[i].fenceID == id {
			return &cat.fences[i]
		}
	}
	return nil
}

// snapshotOf returns cat as a validated snapshot, as loadCatalogSnapshot
// reads it from the catalog tables.
func snapshotOf(cat *routingCatalog) *shardingcatalog.Snapshot {
	p := &shardingcatalogpb.Snapshot{}
	for _, tg := range cat.tablegroups {
		p.Tablegroups = append(p.Tablegroups, &shardingcatalogpb.TableGroup{
			TablegroupId: tg.id, Name: tg.name, State: snapshotTableGroupStates[tg.state],
		})
	}
	for _, sh := range cat.shards {
		kr, err := keyrange.ParseShardName(sh.name)
		if err != nil {
			panic(err)
		}
		p.Shards = append(p.Shards, &shardingcatalogpb.Shard{
			ShardId: sh.id, TablegroupId: sh.tablegroupID, Name: sh.name, KeyRange: kr, State: snapshotShardStates[sh.state],
		})
	}
	for _, f := range cat.fences {
		p.Fences = append(p.Fences, &shardingcatalogpb.Fence{
			FenceId: f.fenceID, OperationId: f.operationID, TablegroupId: f.scope.tablegroupID,
			ShardId: nullableID(f.scope.shardID), State: snapshotFenceStates[f.state], Version: f.version,
		})
	}
	snap, err := shardingcatalog.New(p)
	if err != nil {
		panic(err)
	}
	return snap
}

// deleteLocked deletes fences, and their acks as the cascade does, in one
// write of kind.
func (s *fakeFenceStore) deleteLocked(kind string, ids ...int64) {
	next := s.cat.routingVersion + 1
	var deleted []catalogFence
	s.cat.fences = slices.DeleteFunc(s.cat.fences, func(f catalogFence) bool {
		if slices.Contains(ids, f.fenceID) {
			deleted = append(deleted, f)
			return true
		}
		return false
	})
	for k := range s.acks {
		if slices.Contains(ids, k.fenceID) {
			delete(s.acks, k)
			delete(s.ackRules, k)
		}
	}
	s.cat.routingVersion = next
	s.writes = append(s.writes, fakeFenceWrite{kind: kind, version: next, fences: deleted})
}

// unfence lifts the fence with id, as UnfenceScopes would.
func (s *fakeFenceStore) unfence(id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleteLocked("unfence", id)
}

// ackShard records, as AckFences does, an ack by shardID of every fence
// covering it, sent under no rule.
func (s *fakeFenceStore) ackShard(shardID int64) { s.ackShardUnder(shardID, nil) }

// ackShardUnder is ackShard by a primary under rule.
func (s *fakeFenceStore) ackShardUnder(shardID int64, rule *clustermetadatapb.RuleNumber) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sh := s.cat.shards[shardID]
	for _, f := range s.cat.fences {
		if f.scope.tablegroupID == sh.tablegroupID && (f.scope.shardID == 0 || f.scope.shardID == shardID) {
			k := fenceAckKey{fenceID: f.fenceID, shardID: shardID}
			s.acks[k] = true
			s.ackRules[k] = rule
		}
	}
}

// registerPrimary registers, as RegisterShardPrimary does, pooler as the
// primary of shardID under rule. pooler is a topology component id, or empty.
func (s *fakeFenceStore) registerPrimary(shardID int64, rule *clustermetadatapb.RuleNumber, pooler string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.primaries[shardID] = shardRegistration{rule: rule, poolerID: pooler}
}

// ackState is the store's acks and registered primaries as the catalog reads
// them.
// Caller holds mu.
func (s *fakeFenceStore) ackState() fenceAckState {
	st := ackedBy(s.acks)
	for k, rule := range s.ackRules {
		if _, ok := st.acks[k]; ok {
			st.acks[k] = rule
		}
	}
	st.primaries = s.primaries
	return st
}

// ackedBy is the ack state of acks, each sent under no rule, with no
// registered primaries: every ack counts.
func ackedBy(acks map[fenceAckKey]bool) fenceAckState {
	st := fenceAckState{acks: map[fenceAckKey]*clustermetadatapb.RuleNumber{}}
	for k, ok := range acks {
		if ok {
			st.acks[k] = nil
		}
	}
	return st
}

// fence returns the fence row on scope, or nil.
func (s *fakeFenceStore) fence(scope fenceScope) *catalogFence {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.cat.fenceAt(scope); f != nil {
		c := *f
		return &c
	}
	return nil
}

func (s *fakeFenceStore) writeKinds() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var kinds []string
	for _, w := range s.writes {
		kinds = append(kinds, w.kind)
	}
	return kinds
}

func (s *fakeFenceStore) readCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

// nudgeClient is a FakeClient whose RefreshCatalog records its calls and runs
// refresh, keyed by the pooler's name.
type nudgeClient struct {
	*rpcclient.FakeClient
	mu      sync.Mutex
	calls   []nudgeCall
	refresh func(ctx context.Context, pooler string, req *multipoolermanagerdatapb.RefreshCatalogRequest) error
}

type nudgeCall struct {
	pooler string
	req    *multipoolermanagerdatapb.RefreshCatalogRequest
}

func (c *nudgeClient) RefreshCatalog(ctx context.Context, pooler *clustermetadatapb.Multipooler, req *multipoolermanagerdatapb.RefreshCatalogRequest) (*multipoolermanagerdatapb.RefreshCatalogResponse, error) {
	name := pooler.GetId().GetName()
	c.mu.Lock()
	c.calls = append(c.calls, nudgeCall{pooler: name, req: req})
	refresh := c.refresh
	c.mu.Unlock()
	if refresh != nil {
		if err := refresh(ctx, name, req); err != nil {
			return nil, err
		}
	}
	return &multipoolermanagerdatapb.RefreshCatalogResponse{}, nil
}

func (c *nudgeClient) setRefresh(f func(ctx context.Context, pooler string, req *multipoolermanagerdatapb.RefreshCatalogRequest) error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refresh = f
}

func (c *nudgeClient) callsTo() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, call := range c.calls {
		out = append(out, call.pooler)
	}
	return out
}

func (c *nudgeClient) requests() []*multipoolermanagerdatapb.RefreshCatalogRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*multipoolermanagerdatapb.RefreshCatalogRequest
	for _, call := range c.calls {
		out = append(out, call.req)
	}
	return out
}

// coordinatorEnv is the catalog primary (default/0-inf) with a fake fence
// store over testRoutingCatalog's layout, a routing primary in the topology
// for every shard but its own, and a client whose refreshes ack, by default,
// the refreshed shard at once.
type coordinatorEnv struct {
	*tableGroupTestEnv
	store  *fakeFenceStore
	client *nudgeClient
	// shardOf maps a pooler's name to its shard's catalog id.
	shardOf map[string]int64
}

func newCoordinatorEnv(t *testing.T, fences ...catalogFence) *coordinatorEnv {
	t.Helper()
	shortenFenceTimers(t)
	env := &coordinatorEnv{
		tableGroupTestEnv: newCatalogTestEnv(t),
		store:             newFakeFenceStore(fences...),
		client:            &nudgeClient{FakeClient: rpcclient.NewFakeClient()},
		shardOf:           map[string]int64{},
	}
	env.pm.config.ManagerClient = env.client
	for _, sh := range env.store.cat.shards {
		if sh.tablegroupID != tgDefault {
			env.addPrimary(t, sh, clustermetadatapb.PoolerServingStatus_SERVING)
		}
	}
	env.client.setRefresh(func(_ context.Context, pooler string, _ *multipoolermanagerdatapb.RefreshCatalogRequest) error {
		env.store.ackShard(env.shardOf[pooler])
		return nil
	})
	return env
}

// addPrimary registers a routing primary for sh, in cell2, with serving.
func (env *coordinatorEnv) addPrimary(t *testing.T, sh *catalogShard, serving clustermetadatapb.PoolerServingStatus) {
	t.Helper()
	tg := env.store.cat.tablegroups[sh.tablegroupID].name
	name := tg + "-" + sh.name
	env.addPooler(t, "cell2", name, tg, sh.name, sh.tablegroupID,
		clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY, serving, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE)
	env.shardOf[name] = sh.id
}

// shortenFenceTimers makes FenceScopes poll and refresh again in
// milliseconds, and UnfenceScopes wait its refreshes for less than a second.
func shortenFenceTimers(t *testing.T) {
	t.Helper()
	poll, base, maxDelay, margin, unfence := fenceAckPollInterval, fenceNudgeRetryBase, fenceNudgeRetryMax, fenceAckMargin, unfenceNudgeTimeout
	fenceAckPollInterval, fenceNudgeRetryBase, fenceNudgeRetryMax = 2*time.Millisecond, 2*time.Millisecond, 10*time.Millisecond
	fenceAckMargin = 10 * time.Second
	unfenceNudgeTimeout = 300 * time.Millisecond
	t.Cleanup(func() {
		fenceAckPollInterval, fenceNudgeRetryBase, fenceNudgeRetryMax, fenceAckMargin, unfenceNudgeTimeout = poll, base, maxDelay, margin, unfence
	})
}

// fenceOutcome is what fenceScopes returned.
type fenceOutcome struct {
	versions catalogVersions
	err      error
}

// start runs fenceScopes in the background with drainTimeout.
func (env *coordinatorEnv) start(ctx context.Context, change fenceChange, drainTimeout time.Duration) <-chan fenceOutcome {
	out := make(chan fenceOutcome, 1)
	go func() {
		v, err := env.pm.fenceScopes(ctx, env.store, change, drainTimeout)
		out <- fenceOutcome{versions: v, err: err}
	}()
	return out
}

// run runs fenceScopes with a one-second drain timeout and returns its
// outcome.
func (env *coordinatorEnv) run(t *testing.T, change fenceChange) fenceOutcome {
	t.Helper()
	return await(t, env.start(t.Context(), change, time.Second))
}

func await(t *testing.T, out <-chan fenceOutcome) fenceOutcome {
	t.Helper()
	select {
	case o := <-out:
		return o
	case <-time.After(10 * time.Second):
		t.Fatal("fenceScopes did not return")
		return fenceOutcome{}
	}
}

// awaitReads waits until the store has served n more progress reads than
// from, so a call that is waiting has seen what the test just did.
func (env *coordinatorEnv) awaitReads(t *testing.T, from, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return env.store.readCount() >= from+n }, 5*time.Second, time.Millisecond)
}

// The orders tablegroup of testRoutingCatalog has three shards: 0-inf
// active, and 0-80 and 80-inf preparing.
var ordersShards = []int64{shardOrders, shardO0080, shardO80Inf}

func TestShardNeedsFenceAck(t *testing.T) {
	assert.True(t, shardNeedsFenceAck(shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE))
	assert.True(t, shardNeedsFenceAck(shardingcatalogpb.ShardState_SHARD_STATE_PREPARING), "a preparing shard can have a serving primary")
	assert.False(t, shardNeedsFenceAck(shardingcatalogpb.ShardState_SHARD_STATE_RETIRED))
	assert.True(t, shardNeedsFenceAck(shardingcatalogpb.ShardState_SHARD_STATE_UNSPECIFIED), "a state this binary does not know waits")
}

func TestFenceAckProgress(t *testing.T) {
	orders := fenceRow(7, importOp, tgOrders, 0, fenceStateFencing)
	shard := fenceRow(8, importOp, tgCommerce, shardC0040, fenceStateFencing)
	names := func(p fenceProgress) []string {
		var out []string
		for _, sh := range p.missing {
			out = append(out, shardName(sh))
		}
		return out
	}

	t.Run("a tablegroup fence needs every preparing and active shard", func(t *testing.T) {
		cat := unfencedCatalog(orders, shard)
		p := fenceAckProgress(snapshotOf(cat), importOp, []catalogFence{orders, shard}, ackedBy(map[fenceAckKey]bool{{7, shardOrders}: true}))
		require.NoError(t, p.lifted)
		assert.Equal(t, []string{"orders/0-80", "orders/80-inf", "commerce/0-40"}, names(p))
	})
	t.Run("a retired shard needs none", func(t *testing.T) {
		cat := unfencedCatalog(orders)
		cat.shards[shardO80Inf].state = shardStateRetired
		p := fenceAckProgress(snapshotOf(cat), importOp, []catalogFence{orders}, ackedBy(map[fenceAckKey]bool{{7, shardOrders}: true}))
		assert.Equal(t, []string{"orders/0-80"}, names(p))
	})
	t.Run("the shards are those of the catalog read, not of the raise", func(t *testing.T) {
		cat := unfencedCatalog(orders)
		acks := map[fenceAckKey]bool{{7, shardOrders}: true, {7, shardO0080}: true, {7, shardO80Inf}: true}
		assert.Empty(t, fenceAckProgress(snapshotOf(cat), importOp, []catalogFence{orders}, ackedBy(acks)).missing)
		cat.shards[90] = &catalogShard{id: 90, tablegroupID: tgOrders, name: "80-c0", state: shardStatePreparing}
		assert.Equal(t, []string{"orders/80-c0"}, names(fenceAckProgress(snapshotOf(cat), importOp, []catalogFence{orders}, ackedBy(acks))))
	})
	t.Run("acks of another fence on the scope never count", func(t *testing.T) {
		// Fence 7 was lifted, and 9 raised on the same scope: 7's acks, had
		// they survived, name another fence.
		again := fenceRow(9, importOp, tgOrders, 0, fenceStateFencing)
		cat := unfencedCatalog(again)
		acks := map[fenceAckKey]bool{{7, shardOrders}: true, {7, shardO0080}: true, {7, shardO80Inf}: true}
		assert.Len(t, fenceAckProgress(snapshotOf(cat), importOp, []catalogFence{again}, ackedBy(acks)).missing, 3)
	})
	t.Run("a FENCED fence owes nothing", func(t *testing.T) {
		done := orders
		done.state = fenceStateFenced
		assert.Empty(t, fenceAckProgress(snapshotOf(unfencedCatalog(done)), importOp, []catalogFence{orders}, fenceAckState{}).missing)
	})
	t.Run("a lifted fence fails", func(t *testing.T) {
		p := fenceAckProgress(snapshotOf(unfencedCatalog(shard)), importOp, []catalogFence{orders, shard}, fenceAckState{})
		requireRoutingCode(t, p.lifted, mtrpcpb.Code_FAILED_PRECONDITION,
			`the fence of operation `+importOp+` on tablegroup "orders" was lifted while FenceScopes waited for its acks`)
	})
}

func TestPlanFenceCommit(t *testing.T) {
	orders := fenceRow(7, importOp, tgOrders, 0, fenceStateFencing)
	done := fenceRow(8, importOp, tgSrc, 0, fenceStateFenced)
	all := map[fenceAckKey]bool{{7, shardOrders}: true, {7, shardO0080}: true, {7, shardO80Inf}: true}

	ids, missing, err := planFenceCommit(snapshotOf(unfencedCatalog(orders, done)), importOp, []catalogFence{orders, done}, ackedBy(all))
	require.NoError(t, err)
	assert.Empty(t, missing)
	assert.Equal(t, []int64{7}, ids, "only FENCING fences are written")

	cat := unfencedCatalog(orders)
	delete(all, fenceAckKey{7, shardO80Inf})
	ids, missing, err = planFenceCommit(snapshotOf(cat), importOp, []catalogFence{orders}, ackedBy(all))
	require.NoError(t, err)
	assert.Empty(t, ids)
	require.Len(t, missing, 1)
	assert.Equal(t, int64(shardO80Inf), missing[0].ID())

	_, _, err = planFenceCommit(snapshotOf(unfencedCatalog()), importOp, []catalogFence{orders}, ackedBy(all))
	requireRoutingCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, "was lifted")
}

func TestPlanFenceAbandon(t *testing.T) {
	awaited := []catalogFence{
		fenceRow(6, importOp, tgOrders, shardO0080, fenceStateFencing),
		fenceRow(7, importOp, tgOrders, 0, fenceStateFencing),
		fenceRow(8, importOp, tgSrc, 0, fenceStateFencing),
		fenceRow(9, otherOp, tgCommerce, 0, fenceStateFencing),
		fenceRow(10, importOp, tgDefault, 0, fenceStateFencing),
	}
	cat := unfencedCatalog(
		awaited[1],
		fenceRow(8, importOp, tgSrc, 0, fenceStateFenced),
		awaited[3],
		awaited[4],
	)
	// 6 is gone, 8 was committed by another call and 9 is not the
	// operation's. 7 and 10 are deleted, whichever call raised them.
	deleted := planFenceAbandon(snapshotOf(cat), importOp, awaited)
	var ids []int64
	for _, f := range deleted {
		ids = append(ids, f.ID())
	}
	assert.Equal(t, []int64{7, 10}, ids)
}

func TestFenceScopes_FencedOnlyOnceEveryShardAcked(t *testing.T) {
	env := newCoordinatorEnv(t)
	acked := map[string]bool{}
	var mu sync.Mutex
	env.client.setRefresh(func(_ context.Context, pooler string, _ *multipoolermanagerdatapb.RefreshCatalogRequest) error {
		mu.Lock()
		defer mu.Unlock()
		if acked[pooler] {
			env.store.ackShard(env.shardOf[pooler])
		}
		return nil
	})
	allow := func(pooler string) {
		mu.Lock()
		defer mu.Unlock()
		acked[pooler] = true
	}

	out := env.start(t.Context(), fence(importOp, "orders", ""), time.Second)
	require.Eventually(t, func() bool { return len(env.store.writeKinds()) == 1 }, 5*time.Second, time.Millisecond)
	f := env.store.fence(whole(tgOrders))
	require.NotNil(t, f)
	assert.Equal(t, fenceStateFencing, f.state, "FENCING is written first")
	assert.Equal(t, int64(testRoutingV0+1), f.version)

	for _, pooler := range []string{"orders-0-inf", "orders-0-80"} {
		allow(pooler)
		env.awaitReads(t, env.store.readCount(), 20)
		assert.Equal(t, fenceStateFencing, env.store.fence(whole(tgOrders)).state, "still FENCING with %s acked", pooler)
	}
	allow("orders-80-inf")

	o := await(t, out)
	require.NoError(t, o.err)
	assert.Equal(t, int64(testRoutingV0+2), o.versions.routingVersion)
	assert.Equal(t, []string{"raise", "commit"}, env.store.writeKinds())
	f = env.store.fence(whole(tgOrders))
	assert.Equal(t, fenceStateFenced, f.state)
	assert.Equal(t, int64(testRoutingV0+2), f.version)
	for _, id := range ordersShards {
		assert.True(t, env.store.acks[fenceAckKey{f.fenceID, id}], "shard %d acked", id)
	}
}

func TestFenceScopes_NudgesInParallel(t *testing.T) {
	env := newCoordinatorEnv(t)
	var mu sync.Mutex
	inFlight, most := 0, 0
	all := make(chan struct{})
	env.client.setRefresh(func(ctx context.Context, pooler string, _ *multipoolermanagerdatapb.RefreshCatalogRequest) error {
		mu.Lock()
		inFlight++
		most = max(most, inFlight)
		if inFlight == len(ordersShards) {
			close(all)
		}
		mu.Unlock()
		defer func() {
			mu.Lock()
			inFlight--
			mu.Unlock()
		}()
		// Each refresh returns only once all three are in flight: run one
		// at a time, they would never return.
		select {
		case <-all:
		case <-time.After(5 * time.Second):
			return errors.New("not refreshed in parallel")
		case <-ctx.Done():
			return ctx.Err()
		}
		env.store.ackShard(env.shardOf[pooler])
		if pooler == "orders-0-80" {
			// A refresh that fails, though the shard acked (its background
			// reader got there), does not fail the call.
			return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "pooler unreachable")
		}
		return nil
	})

	out := env.start(t.Context(), fence(importOp, "orders", ""), 7*time.Second)
	o := await(t, out)
	require.NoError(t, o.err)
	assert.Equal(t, len(ordersShards), most)
	assert.ElementsMatch(t, []string{"orders-0-inf", "orders-0-80", "orders-80-inf"}, env.client.callsTo())
	for _, req := range env.client.requests() {
		assert.Equal(t, int64(testRoutingV0+1), req.GetMinRoutingVersion(), "the version the fences were raised at")
		assert.Equal(t, 7*time.Second, req.GetDrainTimeout().AsDuration(), "the call's drain timeout is passed through")
	}
}

// An unmanaged pooler whose postgres is down stays routing primary, with
// DISABLED status, and is refreshed like any other: serving status is not a
// filter.
func TestFenceScopes_DisabledPrimaryRefreshed(t *testing.T) {
	env := newCoordinatorEnv(t)
	require.NoError(t, env.ts.CreateMultipooler(t.Context(), &clustermetadatapb.Multipooler{
		Id:              &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell1", Name: "unmanaged-0-40"},
		ShardRef:        &clustermetadatapb.ShardRef{Database: testTableGroupDB, TableGroup: "commerce", Shard: "0-40"},
		ServingStatus:   clustermetadatapb.PoolerServingStatus_DISABLED,
		LifecycleStatus: &clustermetadatapb.PoolerLifecycle{Status: clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE},
		// A higher rule than the SERVING one's, so it is the routing primary.
		RoutingState: &clustermetadatapb.RoutingState{
			Role: clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY, Rule: &clustermetadatapb.RuleNumber{CoordinatorTerm: 9},
		},
	}))
	env.shardOf["unmanaged-0-40"] = shardC0040

	require.NoError(t, env.run(t, fence(importOp, "commerce", "0-40")).err)
	assert.Equal(t, []string{"unmanaged-0-40"}, env.client.callsTo())
}

func TestFenceScopes_RefreshesAgainUntilAcked(t *testing.T) {
	env := newCoordinatorEnv(t)
	var mu sync.Mutex
	failures := 0
	env.client.setRefresh(func(_ context.Context, pooler string, _ *multipoolermanagerdatapb.RefreshCatalogRequest) error {
		mu.Lock()
		defer mu.Unlock()
		if pooler == "srctg-0-inf" && failures < 3 {
			failures++
			return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "drain incomplete")
		}
		env.store.ackShard(env.shardOf[pooler])
		return nil
	})
	o := env.run(t, fence(importOp, "srctg", ""))
	require.NoError(t, o.err)
	assert.Len(t, env.client.callsTo(), 4, "refreshed until it acked")
}

func TestFenceScopes_CatalogShardRefreshedInProcess(t *testing.T) {
	env := newCoordinatorEnv(t)
	out := env.start(t.Context(), fence(importOp, "default", ""), time.Second)
	// The catalog primary refreshes itself in process; this test manager has
	// no fence gate, so the test acks for it.
	env.awaitReads(t, 0, 3)
	env.store.ackShard(shardDefault)
	require.NoError(t, await(t, out).err)
	assert.Empty(t, env.client.callsTo(), "no RPC to the catalog primary itself")
}

func TestFenceScopes_Deadline(t *testing.T) {
	// The operation already holds a FENCING fence on commerce 0-80, acked,
	// from a call that did not finish.
	held := fenceRow(7, importOp, tgCommerce, shardC0080, fenceStateFencing)
	env := newCoordinatorEnv(t, held)
	env.store.acks[fenceAckKey{7, shardC0080}] = true
	fenceAckMargin = 50 * time.Millisecond
	env.client.setRefresh(func(_ context.Context, pooler string, _ *multipoolermanagerdatapb.RefreshCatalogRequest) error {
		if pooler == "orders-80-inf" {
			return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "unreachable")
		}
		env.store.ackShard(env.shardOf[pooler])
		return nil
	})

	c := fences(importOp, fenceSpec("commerce", "0-80"), fenceSpec("orders", ""))
	o := await(t, env.start(t.Context(), c, 10*time.Millisecond))
	requireRoutingCode(t, o.err, mtrpcpb.Code_DEADLINE_EXCEEDED, "shards [orders/80-inf] did not acknowledge the fences of operation "+importOp)
	assert.NotContains(t, o.err.Error(), "orders/0-inf")
	assert.NotContains(t, o.err.Error(), "FENCING", "nothing is left FENCING")

	assert.Equal(t, []string{"raise", "abandon"}, env.store.writeKinds())
	assert.Nil(t, env.store.fence(whole(tgOrders)), "the fence the call inserted is deleted")
	assert.Nil(t, env.store.fence(onShard(tgCommerce, shardC0080)), "and the one it resumed")
	assert.Empty(t, env.store.acks, "with their acks")

	// Every primary of the lifted fences is refreshed at the cleanup's
	// version, to reopen at once.
	abandoned := env.store.writes[1].version
	var reopened []string
	for _, call := range env.client.calls {
		if call.req.GetMinRoutingVersion() == abandoned {
			reopened = append(reopened, call.pooler)
		}
	}
	assert.ElementsMatch(t, []string{"commerce-0-80", "orders-0-inf", "orders-0-80", "orders-80-inf"}, reopened)
}

// The case a failover of the catalog primary leaves: a call lost the catalog
// primary and left its fences FENCING; the retry resumes them, runs out of
// time, and lifts them all, though it inserted none.
func TestFenceScopes_RetryOfResumedFencesCleansUp(t *testing.T) {
	env := newCoordinatorEnv(t, fenceRow(7, importOp, tgOrders, 0, fenceStateFencing))
	env.store.acks[fenceAckKey{7, shardOrders}] = true
	fenceAckMargin = 50 * time.Millisecond
	env.client.setRefresh(func(context.Context, string, *multipoolermanagerdatapb.RefreshCatalogRequest) error { return nil })

	c := fence(importOp, "orders", "")
	c.expectedRoutingVersion = 1 // stale: a resume does not check it
	o := await(t, env.start(t.Context(), c, 10*time.Millisecond))
	requireRoutingCode(t, o.err, mtrpcpb.Code_DEADLINE_EXCEEDED, "shards [orders/0-80 orders/80-inf] did not acknowledge")
	assert.Equal(t, []string{"abandon"}, env.store.writeKinds(), "nothing raised, the resumed fence lifted")
	assert.Nil(t, env.store.fence(whole(tgOrders)))
}

func TestFenceScopes_CancelledCallerStillCleansUp(t *testing.T) {
	env := newCoordinatorEnv(t)
	env.client.setRefresh(func(context.Context, string, *multipoolermanagerdatapb.RefreshCatalogRequest) error { return nil })
	ctx, cancel := context.WithCancel(t.Context())
	out := env.start(ctx, fence(importOp, "orders", ""), time.Minute)
	require.Eventually(t, func() bool { return len(env.client.callsTo()) > 0 }, 5*time.Second, time.Millisecond)
	cancel()

	o := await(t, out)
	assert.Equal(t, mtrpcpb.Code_CANCELED, mterrors.Code(o.err), "error: %v", o.err)
	assert.Contains(t, o.err.Error(), "ended before shards [orders/0-inf orders/0-80 orders/80-inf] acknowledged")
	assert.Equal(t, []string{"raise", "abandon"}, env.store.writeKinds(), "the cleanup runs on a detached context")
	assert.Nil(t, env.store.fence(whole(tgOrders)))
}

// A call that mixes a scope the operation already holds FENCED with a new
// one, as a migration cutover does when it has kept one side FENCED: only the
// new scope is raised, refreshed and committed, and the FENCED one is never
// touched, not even by the cleanup of a call that fails.
func TestFenceScopes_HeldFencedScopeWithANewOne(t *testing.T) {
	held := fenceRow(7, importOp, tgOrders, 0, fenceStateFenced)
	call := fences(importOp, fenceSpec("orders", ""), fenceSpec("srctg", ""))

	t.Run("only the new scope is raised and committed", func(t *testing.T) {
		env := newCoordinatorEnv(t, held)
		o := env.run(t, call)
		require.NoError(t, o.err)

		require.Len(t, env.store.writes, 2)
		raise, commit := env.store.writes[0], env.store.writes[1]
		assert.Equal(t, "raise", raise.kind)
		require.Len(t, raise.fences, 1)
		assert.Equal(t, whole(tgSrc), raise.fences[0].scope, "only srctg is raised")
		assert.Equal(t, "commit", commit.kind)
		require.Len(t, commit.fences, 1)
		assert.Equal(t, whole(tgSrc), commit.fences[0].scope, "only srctg is committed")
		assert.Equal(t, []string{"srctg-0-inf"}, env.client.callsTo(), "only srctg's shards are refreshed")

		got := env.store.fence(whole(tgOrders))
		require.NotNil(t, got)
		assert.Equal(t, held, *got, "the orders fence keeps its id, state and version")
	})
	t.Run("a cleanup lifts only the new scope", func(t *testing.T) {
		env := newCoordinatorEnv(t, held)
		fenceAckMargin = 50 * time.Millisecond
		env.client.setRefresh(func(context.Context, string, *multipoolermanagerdatapb.RefreshCatalogRequest) error { return nil })

		o := await(t, env.start(t.Context(), call, 10*time.Millisecond))
		requireRoutingCode(t, o.err, mtrpcpb.Code_DEADLINE_EXCEEDED, "shards [srctg/0-inf] did not acknowledge")

		require.Equal(t, []string{"raise", "abandon"}, env.store.writeKinds())
		abandon := env.store.writes[1]
		require.Len(t, abandon.fences, 1)
		assert.Equal(t, whole(tgSrc), abandon.fences[0].scope, "the cleanup deletes only the srctg fence")
		assert.Nil(t, env.store.fence(whole(tgSrc)))
		got := env.store.fence(whole(tgOrders))
		require.NotNil(t, got)
		assert.Equal(t, held, *got, "orders stays FENCED, untouched")
	})
}

func TestFenceScopes_Retries(t *testing.T) {
	t.Run("FENCING fences resume from the acks already written", func(t *testing.T) {
		env := newCoordinatorEnv(t, fenceRow(7, importOp, tgOrders, 0, fenceStateFencing))
		env.store.acks[fenceAckKey{7, shardOrders}] = true
		env.store.acks[fenceAckKey{7, shardO0080}] = true
		c := fence(importOp, "orders", "")
		c.expectedRoutingVersion = 1 // stale: the earlier call's raise advanced it

		o := env.run(t, c)
		require.NoError(t, o.err)
		assert.Equal(t, []string{"commit"}, env.store.writeKinds(), "nothing raised again")
		assert.Equal(t, []string{"orders-80-inf"}, env.client.callsTo(), "only the shard still missing is refreshed")
		assert.Equal(t, fenceStateFenced, env.store.fence(whole(tgOrders)).state)
		assert.Equal(t, int64(7), env.store.fence(whole(tgOrders)).fenceID)
	})
	t.Run("a retry after success is a no-op", func(t *testing.T) {
		env := newCoordinatorEnv(t)
		first := env.run(t, fence(importOp, "orders", ""))
		require.NoError(t, first.err)
		calls := len(env.client.callsTo())

		c := fence(importOp, "orders", "")
		c.expectedRoutingVersion = 1
		o := env.run(t, c)
		require.NoError(t, o.err)
		assert.Equal(t, first.versions, o.versions)
		assert.Equal(t, []string{"raise", "commit"}, env.store.writeKinds(), "the retry wrote nothing")
		assert.Len(t, env.client.callsTo(), calls, "and refreshed nothing")
	})
	t.Run("a call whose scopes are all FENCED writes nothing", func(t *testing.T) {
		env := newCoordinatorEnv(t, fenceRow(7, importOp, tgOrders, 0, fenceStateFenced), fenceRow(8, importOp, tgSrc, 0, fenceStateFenced))
		c := fences(importOp, fenceSpec("orders", ""), fenceSpec("srctg", ""))
		c.expectedRoutingVersion = 1
		o := env.run(t, c)
		require.NoError(t, o.err)
		assert.Equal(t, int64(testRoutingV0), o.versions.routingVersion)
		assert.Empty(t, env.store.writeKinds())
		assert.Empty(t, env.client.callsTo())
	})
	t.Run("a second call during the wait behaves as a retry", func(t *testing.T) {
		env := newCoordinatorEnv(t)
		block := make(chan struct{})
		env.client.setRefresh(func(ctx context.Context, pooler string, _ *multipoolermanagerdatapb.RefreshCatalogRequest) error {
			select {
			case <-block:
			case <-ctx.Done():
				return ctx.Err()
			}
			env.store.ackShard(env.shardOf[pooler])
			return nil
		})
		first := env.start(t.Context(), fence(importOp, "orders", ""), time.Second)
		require.Eventually(t, func() bool { return len(env.store.writeKinds()) == 1 }, 5*time.Second, time.Millisecond)
		second := env.start(t.Context(), fence(importOp, "orders", ""), time.Second)
		env.awaitReads(t, env.store.readCount(), 10)
		close(block)

		a, b := await(t, first), await(t, second)
		require.NoError(t, a.err)
		require.NoError(t, b.err)
		assert.Equal(t, []string{"raise", "commit"}, env.store.writeKinds(), "one raise, one commit between them")
	})
}

func TestFenceScopes_UnfenceDuringWait(t *testing.T) {
	env := newCoordinatorEnv(t)
	env.client.setRefresh(func(context.Context, string, *multipoolermanagerdatapb.RefreshCatalogRequest) error { return nil })
	out := env.start(t.Context(), fence(importOp, "orders", ""), time.Second)
	require.Eventually(t, func() bool { return len(env.client.callsTo()) > 0 }, 5*time.Second, time.Millisecond)
	env.store.unfence(env.store.fence(whole(tgOrders)).fenceID)

	o := await(t, out)
	requireRoutingCode(t, o.err, mtrpcpb.Code_FAILED_PRECONDITION, `on tablegroup "orders" was lifted while FenceScopes waited for its acks`)
	assert.Equal(t, []string{"raise", "unfence"}, env.store.writeKinds(), "the call wrote nothing after the unfence")
}

// A commit that lands as the wait's deadline passes is a success: the
// fences are FENCED, and nothing is cleaned up.
func TestFenceScopes_CommitAtTheDeadlineSucceeds(t *testing.T) {
	env := newCoordinatorEnv(t)
	fenceAckMargin = 50 * time.Millisecond
	env.store.afterCommit = func(ctx context.Context) { <-ctx.Done() }

	o := await(t, env.start(t.Context(), fence(importOp, "orders", ""), 10*time.Millisecond))
	require.NoError(t, o.err)
	assert.Equal(t, []string{"raise", "commit"}, env.store.writeKinds())
	assert.Equal(t, fenceStateFenced, env.store.fence(whole(tgOrders)).state)
}

func TestFenceScopes_CommitErrors(t *testing.T) {
	t.Run("a transient commit error is tried again", func(t *testing.T) {
		env := newCoordinatorEnv(t)
		env.store.commitErrs = []error{
			mterrors.New(mtrpcpb.Code_UNKNOWN, "connection reset"),
			mterrors.New(mtrpcpb.Code_DEADLINE_EXCEEDED, "catalog_state lock wait timed out"),
		}
		o := env.run(t, fence(importOp, "orders", ""))
		require.NoError(t, o.err)
		assert.Equal(t, []string{"raise", "commit"}, env.store.writeKinds())
	})
	t.Run("an invalid catalog fails at once and cleans up", func(t *testing.T) {
		env := newCoordinatorEnv(t)
		env.store.commitErrs = []error{mterrors.New(mtrpcpb.Code_INTERNAL, "the catalog holds an invalid routing snapshot")}
		o := env.run(t, fence(importOp, "orders", ""))
		requireRoutingCode(t, o.err, mtrpcpb.Code_INTERNAL, "the catalog holds an invalid routing snapshot")
		assert.Equal(t, []string{"raise", "abandon"}, env.store.writeKinds())
		assert.Nil(t, env.store.fence(whole(tgOrders)))
	})
	t.Run("losing the catalog primary leaves the fences FENCING", func(t *testing.T) {
		env := newCoordinatorEnv(t)
		env.store.commitErrs = []error{lostCatalogPrimary()}
		o := env.run(t, fence(importOp, "orders", ""))
		requireRoutingCode(t, o.err, mtrpcpb.Code_UNAVAILABLE, "stay FENCING until a retry or an unfence")
		assert.Equal(t, []string{"raise"}, env.store.writeKinds(), "no cleanup can be written")
		assert.Equal(t, fenceStateFencing, env.store.fence(whole(tgOrders)).state)
	})
	t.Run("a primary check that could not complete is tried again", func(t *testing.T) {
		env := newCoordinatorEnv(t)
		env.store.commitErrs = []error{guardrailTimeout()}
		o := env.run(t, fence(importOp, "orders", ""))
		require.NoError(t, o.err)
		assert.Equal(t, []string{"raise", "commit"}, env.store.writeKinds())
	})
}

// The primary check of the ack read: only an observed role change ends the
// wait, without a cleanup; a check that could not complete is tried again.
func TestFenceScopes_ReadPrimaryCheck(t *testing.T) {
	t.Run("a check that could not complete is tried again", func(t *testing.T) {
		env := newCoordinatorEnv(t)
		env.store.readErrs = []error{guardrailTimeout(), guardrailTimeout()}
		o := env.run(t, fence(importOp, "orders", ""))
		require.NoError(t, o.err)
		assert.Equal(t, []string{"raise", "commit"}, env.store.writeKinds())
	})
	t.Run("a role change ends the wait and leaves the fences FENCING", func(t *testing.T) {
		env := newCoordinatorEnv(t)
		env.store.readErrs = []error{lostCatalogPrimary()}
		o := env.run(t, fence(importOp, "orders", ""))
		requireRoutingCode(t, o.err, mtrpcpb.Code_UNAVAILABLE, "stay FENCING until a retry or an unfence")
		assert.Equal(t, []string{"raise"}, env.store.writeKinds(), "no cleanup can be written")
		assert.Equal(t, fenceStateFencing, env.store.fence(whole(tgOrders)).state)
	})
}

// lostCatalogPrimary is the error the catalog's primary check returns once
// this pooler observes it is no longer the catalog primary, as writeCatalog
// and readFenceProgress code it.
func lostCatalogPrimary() error {
	return mterrors.WithCode(&roleMismatchError{message: "the PostgreSQL instance is in standby mode"}, mtrpcpb.Code_UNAVAILABLE)
}

// guardrailTimeout is the error of a primary check whose pg_is_in_recovery
// query timed out: no role was observed. writeCatalog codes it UNAVAILABLE
// all the same.
func guardrailTimeout() error {
	return mterrors.WithCode(mterrors.Wrap(context.DeadlineExceeded, "failed to check recovery status"), mtrpcpb.Code_UNAVAILABLE)
}

// When one of several scopes is lifted during the wait, the call fails and
// lifts the other fences it raised.
func TestFenceScopes_OneOfSeveralScopesLifted(t *testing.T) {
	env := newCoordinatorEnv(t)
	env.client.setRefresh(func(_ context.Context, pooler string, _ *multipoolermanagerdatapb.RefreshCatalogRequest) error {
		if pooler != "orders-80-inf" {
			env.store.ackShard(env.shardOf[pooler])
		}
		return nil
	})
	out := env.start(t.Context(), fences(importOp, fenceSpec("orders", ""), fenceSpec("srctg", "")), time.Second)
	require.Eventually(t, func() bool { return len(env.client.callsTo()) > 0 }, 5*time.Second, time.Millisecond)
	env.store.unfence(env.store.fence(whole(tgSrc)).fenceID)

	o := await(t, out)
	requireRoutingCode(t, o.err, mtrpcpb.Code_FAILED_PRECONDITION, `on tablegroup "srctg" was lifted while FenceScopes waited for its acks`)
	assert.Equal(t, []string{"raise", "unfence", "abandon"}, env.store.writeKinds())
	assert.Nil(t, env.store.fence(whole(tgOrders)), "the other fence the call raised is lifted too")
}

func TestFenceScopes_ShardSetReadAtCheckTime(t *testing.T) {
	env := newCoordinatorEnv(t)
	env.client.setRefresh(func(_ context.Context, pooler string, _ *multipoolermanagerdatapb.RefreshCatalogRequest) error {
		if pooler != "orders-80-inf" {
			env.store.ackShard(env.shardOf[pooler])
		}
		return nil
	})
	out := env.start(t.Context(), fence(importOp, "orders", ""), time.Second)
	env.awaitReads(t, 0, 10)
	// 80-inf never acks; retiring it releases the fence.
	env.store.mu.Lock()
	env.store.cat.shards[shardO80Inf].state = shardStateRetired
	env.store.mu.Unlock()
	require.NoError(t, await(t, out).err)
}

func TestFenceScopes_ReshardScopesAtOneVersionEach(t *testing.T) {
	env := newCoordinatorEnv(t)
	// events reshards from three shards to five: every source and target
	// shard is fenced by one call.
	const tgEvents = 5
	sources := []string{"0-55", "55-aa", "aa-inf"}
	targets := []string{"0-33", "33-66", "66-99", "99-cc", "cc-inf"}
	env.store.cat.tablegroups[tgEvents] = &catalogTablegroup{id: tgEvents, name: "events", state: "active"}
	var scopes []fenceScopeSpec
	for i, name := range append(slices.Clone(sources), targets...) {
		state := shardStateActive
		if i >= len(sources) {
			state = shardStatePreparing
		}
		kr, err := keyrange.ParseShardName(name)
		require.NoError(t, err)
		sh := &catalogShard{id: int64(60 + i), tablegroupID: tgEvents, name: name, state: state, keyRange: kr}
		env.store.cat.shards[sh.id] = sh
		env.addPrimary(t, sh, clustermetadatapb.PoolerServingStatus_SERVING)
		scopes = append(scopes, fenceSpec("events", name))
	}

	o := env.run(t, fences(importOp, scopes...))
	require.NoError(t, o.err)
	require.Len(t, env.store.writes, 2)
	raise, commit := env.store.writes[0], env.store.writes[1]
	assert.Equal(t, "raise", raise.kind)
	assert.Len(t, raise.fences, 8)
	for _, f := range raise.fences {
		assert.Equal(t, fenceStateFencing, f.state)
		assert.Equal(t, raise.version, f.version, "every fence raised at one version")
	}
	assert.Equal(t, "commit", commit.kind)
	assert.Len(t, commit.fences, 8)
	for _, f := range commit.fences {
		assert.Equal(t, fenceStateFenced, f.state)
		assert.Equal(t, commit.version, f.version, "every fence FENCED at one version")
	}
	assert.Equal(t, raise.version+1, commit.version)
	assert.Equal(t, commit.version, o.versions.routingVersion)
}

func TestFenceScopes_RefusedRaiseWaitsForNothing(t *testing.T) {
	env := newCoordinatorEnv(t, fenceRow(7, otherOp, tgOrders, shardO0080, fenceStateFencing))
	o := env.run(t, fence(importOp, "orders", ""))
	requireRoutingCode(t, o.err, mtrpcpb.Code_FAILED_PRECONDITION, "is fenced by operation "+otherOp)
	assert.Empty(t, env.store.writeKinds())
	assert.Empty(t, env.client.callsTo())
}

func TestFenceScopes_DrainTimeoutValidated(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectPrimary()
	began := false
	env.qs.AddQueryPatternWithCallback("^BEGIN$", mock.MakeQueryResult(nil, nil), func(string) { began = true })
	for name, d := range map[string]*durationpb.Duration{
		"negative":         durationpb.New(-time.Second),
		"over the maximum": durationpb.New(11 * time.Minute),
		"malformed":        {Seconds: 1, Nanos: -1},
	} {
		_, err := env.pm.FenceScopes(t.Context(), &multipoolermanagerdatapb.FenceScopesRequest{
			Database: testTableGroupDB, OperationId: importOp, DrainTimeout: d,
			Scopes: []*multipoolermanagerdatapb.FenceScopeSpec{{Tablegroup: "commerce"}},
		})
		requireRoutingCode(t, err, mtrpcpb.Code_INVALID_ARGUMENT, "invalid drain_timeout")
		assert.False(t, began, "%s: refused before any catalog transaction", name)
	}
}

// FenceScopes through the catalog: the raise inserts FENCING, the ack read
// finds every shard acked, and the commit marks the fence FENCED, each write
// under writeCatalog.
func TestFenceScopes_ThroughTheCatalog(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expect("^SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY$", nil, nil)
	// Every read of the acks finds commerce 80-inf's.
	env.expect("^"+regexp.QuoteMeta(selectFenceAcksSQL)+"$", []string{"fence_id", "shard_id", "coordinator_term", "leader_subterm"},
		[][]any{{int64(500), int64(12), int64(1), int64(0)}})
	env.expect("^"+regexp.QuoteMeta(selectShardPrimariesSQL)+"$", []string{"shard_id", "coordinator_term", "leader_subterm", "pooler_id"},
		[][]any{{int64(12), int64(1), int64(0), "multipooler-cell2-commerce-80-inf"}})
	env.expectCatalogWrite(fenceWriteResults([]any{500, importOp, 3, 12, fenceStateFencing, 6}))
	// The raise reads the catalog before its insert, with no fence yet.
	env.qs.PrependQueryPatternOnce("^"+regexp.QuoteMeta(selectFencesSQL)+"$", fenceResult())
	env.expectAdvance(6)

	resp, err := env.pm.FenceScopes(t.Context(), &multipoolermanagerdatapb.FenceScopesRequest{
		Database: testTableGroupDB, OperationId: importOp, ExpectedRoutingVersion: 5,
		Scopes: []*multipoolermanagerdatapb.FenceScopeSpec{{Tablegroup: "commerce", Shard: "80-inf"}},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(6), resp.GetRoutingVersion())
	assert.Len(t, env.queriesMatching("INSERT INTO multigres.admission_fence"), 1)
	marked := env.queriesMatching("UPDATE multigres.admission_fence SET state")
	assert.Len(t, marked, 1, "the commit marks the fence FENCED")
	assert.Len(t, env.queriesMatching("UPDATE multigres.catalog_state"), 2, "one version for the raise, one for the commit")
	assert.NotEmpty(t, env.queriesMatching("FROM multigres.admission_fence_ack"))
}

func TestUnfenceScopes_NudgesTheLiftedShards(t *testing.T) {
	shortenFenceTimers(t)
	env := newCatalogTestEnv(t)
	client := &nudgeClient{FakeClient: rpcclient.NewFakeClient()}
	env.pm.config.ManagerClient = client
	env.addServingPrimary(t, "cell1", "commerce", "0-80", tgCommerce)
	env.addServingPrimary(t, "cell2", "commerce", "80-inf", tgCommerce)
	env.addServingPrimary(t, "cell1", "srctg", "0-inf", tgSrc)
	hang := make(chan struct{})
	defer close(hang)
	client.setRefresh(func(ctx context.Context, pooler string, _ *multipoolermanagerdatapb.RefreshCatalogRequest) error {
		switch pooler {
		case "commerce-80-inf":
			return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "unreachable")
		case "srctg-0-inf":
			<-hang // never answers in time
		}
		return nil
	})
	env.expectCatalogWrite(fenceWriteResults([]any{70, importOp, 3, nil, fenceStateFenced, 4}, []any{71, importOp, 2, nil, fenceStateFenced, 4}))
	env.expectAdvance(6)

	start := time.Now()
	resp, err := env.pm.UnfenceScopes(t.Context(), &multipoolermanagerdatapb.UnfenceScopesRequest{
		Database: testTableGroupDB, OperationId: importOp, ExpectedRoutingVersion: 5,
		Scopes: []*multipoolermanagerdatapb.FenceScopeSpec{{Tablegroup: "commerce"}, {Tablegroup: "srctg"}},
	})
	require.NoError(t, err, "the nudges' failures do not fail the unfence")
	assert.Equal(t, int64(6), resp.GetRoutingVersion())
	assert.Less(t, time.Since(start), 5*time.Second, "a refresh that hangs is waited for only unfenceNudgeTimeout")
	assert.ElementsMatch(t, []string{"commerce-0-80", "commerce-80-inf", "srctg-0-inf"}, client.callsTo())
	for _, req := range client.requests() {
		assert.Equal(t, int64(6), req.GetMinRoutingVersion(), "the version the unfence committed at")
		assert.Nil(t, req.GetDrainTimeout())
	}
}
