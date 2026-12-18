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

package schemacache

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	schemacatalogpb "github.com/multigres/multigres/go/pb/schemacatalog"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
)

const (
	testDB = "postgres"
	// salesTG is the tablegroup the sharding fixtures add next to the default
	// one.
	salesTG = "sales"
)

// shardingFixture describes the tablegroup salesTG of a sharding catalog
// snapshot.
type shardingFixture struct {
	// sharded splits salesTG into the shards 0-80 and 80-inf; otherwise it has
	// the single shard 0-inf.
	sharded bool
	// dropped leaves salesTG out of the snapshot.
	dropped bool
	// shardKeys is the primary shard key columns of tables of salesTG, by
	// table name in the public schema.
	shardKeys map[string][]string
}

// shardingSnapshot builds a valid sharding catalog snapshot with the default
// tablegroup and salesTG as f describes it.
func shardingSnapshot(t *testing.T, f shardingFixture) *shardingcatalog.Snapshot {
	t.Helper()
	active := shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE
	pb := &shardingcatalogpb.Snapshot{
		RoutingVersion: 1,
		Tablegroups: []*shardingcatalogpb.TableGroup{
			{TablegroupId: 1, Name: "default", State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE},
			{TablegroupId: 2, Name: salesTG, State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE},
		},
		Shards: []*shardingcatalogpb.Shard{
			{ShardId: 1, TablegroupId: 1, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: active},
		},
		ShardIndices: []*shardingcatalogpb.ShardIndex{
			{ShardIndexId: 1, Name: "hash", Type: "hash", State: shardingcatalogpb.ShardIndexState_SHARD_INDEX_STATE_ACTIVE},
		},
	}
	if f.dropped {
		pb.Tablegroups = pb.Tablegroups[:1]
		snap, err := shardingcatalog.New(pb)
		require.NoError(t, err)
		return snap
	}
	ranges := []*clustermetadatapb.KeyRange{{}}
	if f.sharded {
		// Listed out of range order, so the source shard is chosen by range
		// and not by position or id.
		ranges = []*clustermetadatapb.KeyRange{{Start: []byte{0x80}}, {End: []byte{0x80}}}
	}
	for i, kr := range ranges {
		pb.Shards = append(pb.Shards, &shardingcatalogpb.Shard{
			ShardId: int64(10 + i), TablegroupId: 2, Name: keyrange.ShardName(kr), KeyRange: kr, State: active,
		})
	}
	id := int64(100)
	for table, columns := range f.shardKeys {
		id++
		pb.Tables = append(pb.Tables, &shardingcatalogpb.Table{TableId: id, SchemaName: "public", TableName: table, TablegroupId: 2})
		if columns == nil {
			continue
		}
		pb.ShardKeys = append(pb.ShardKeys, &shardingcatalogpb.ShardKey{
			ShardKeyId: id, TableId: id, ShardIndexId: 1, Name: "primary",
			Role:    shardingcatalogpb.ShardKeyRole_SHARD_KEY_ROLE_PRIMARY,
			State:   shardingcatalogpb.ShardKeyState_SHARD_KEY_STATE_ACTIVE,
			Columns: columns,
		})
	}
	snap, err := shardingcatalog.New(pb)
	require.NoError(t, err)
	return snap
}

// fakePrimaries answers fetches as the primary pooler of whichever shard is
// asked, and records the shard of each.
type fakePrimaries struct {
	mu       sync.Mutex
	poolerID string
	// rule is the consensus rule the answering pooler is the primary under.
	rule      *clustermetadatapb.RuleNumber
	token     string
	relations []*schemacatalogpb.Relation
	err       error
	shards    []string
	// gate, when set, blocks each fetch until a value is sent or ctx ends.
	gate chan struct{}
}

func (f *fakePrimaries) set(poolerID, token string, relations ...*schemacatalogpb.Relation) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.poolerID, f.token, f.relations, f.err = poolerID, token, relations, nil
}

func (f *fakePrimaries) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakePrimaries) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.shards)
}

func (f *fakePrimaries) fetch(ctx context.Context, shard *clustermetadatapb.ShardRef) (Fetched, error) {
	f.mu.Lock()
	f.shards = append(f.shards, shard.GetShard())
	// The answer is what the primary holds when the read starts.
	poolerID, rule, token, relations, err, gate := f.poolerID, f.rule, f.token, f.relations, f.err, f.gate
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return Fetched{}, ctx.Err()
		}
	}
	if err != nil {
		return Fetched{}, err
	}
	return Fetched{
		PoolerID: poolerID,
		Response: &multipoolermanagerdatapb.GetSchemaCatalogResponse{SchemaToken: token, Relations: relations, ConsensusRule: rule},
	}, nil
}

func table(name string) *schemacatalogpb.Relation {
	return &schemacatalogpb.Relation{
		SchemaName: "public", Name: name,
		Kind:        schemacatalogpb.RelationKind_RELATION_KIND_ORDINARY_TABLE,
		Persistence: schemacatalogpb.RelationPersistence_RELATION_PERSISTENCE_PERMANENT,
		Columns: []*schemacatalogpb.Column{
			{AttributeNumber: 1, Name: "id", TypeOid: 23, TypeModifier: -1, TypeName: "integer", TypeIsBuiltin: true, NotNull: true},
		},
	}
}

func shardOf(tableGroup, shard string) *clustermetadatapb.ShardRef {
	return &clustermetadatapb.ShardRef{Database: testDB, TableGroup: tableGroup, Shard: shard}
}

// harness is a cache over fakes, inside a synctest bubble: synctest.Wait
// returns once every loader is idle, so "nothing was loaded" is exact.
type harness struct {
	cache     *Cache
	primaries *fakePrimaries
}

// newHarness returns a cache that was given the sharding catalog snapshot of
// testDB that sharding describes.
func newHarness(t *testing.T, sharding shardingFixture) *harness {
	t.Helper()
	h := newHarnessWithoutSharding(t)
	h.cache.SetShardingSnapshot(testDB, shardingSnapshot(t, sharding))
	return h
}

// newHarnessWithoutSharding returns a cache that was given no sharding
// catalog snapshot yet.
func newHarnessWithoutSharding(t *testing.T) *harness {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h := &harness{primaries: &fakePrimaries{poolerID: "p1", token: "t1"}}
	h.cache = New(ctx, Options{
		Logger:        slog.New(slog.DiscardHandler),
		Fetch:         h.primaries.fetch,
		ShardingFetch: noShardingFetch,
	})
	return h
}

// status returns the status of the one tablegroup the test loads.
func (h *harness) status(t *testing.T) TableGroupStatus {
	t.Helper()
	groups := h.cache.Status().TableGroups
	require.Len(t, groups, 1)
	return groups[0]
}

func TestCache_TokenTracking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries
		sales := shardOf(salesTG, "0-inf")

		_, ok := catalogOf(c, testDB, salesTG)
		assert.False(t, ok, "nothing is loaded before a primary reports a token")
		assert.Zero(t, generationOf(c, testDB))

		// A replica's report loads nothing, with or without a token.
		c.Observe(sales, "p2", false, nil, "")
		c.Observe(sales, "p2", false, nil, "ignored")
		synctest.Wait()
		assert.Zero(t, p.calls())
		assert.Empty(t, c.Status().TableGroups, "no loader is started for a tablegroup without a primary's token")

		// An empty token from the primary is no signal.
		c.Observe(sales, "p1", true, nil, "")
		synctest.Wait()
		assert.Zero(t, p.calls())

		// The primary's first token loads.
		p.set("p1", "t1", table("a"))
		c.Observe(sales, "p1", true, nil, "t1")
		synctest.Wait()
		assert.Equal(t, 1, p.calls())
		assert.Equal(t, uint64(1), generationOf(c, testDB))
		cat, ok := catalogOf(c, testDB, salesTG)
		require.True(t, ok)
		_, ok = cat.relation("public", "a")
		assert.True(t, ok)
		st := h.status(t)
		assert.True(t, st.Installed)
		assert.Equal(t, "p1", st.SourcePooler)
		assert.Equal(t, "0-inf", st.SourceShard)
		assert.Equal(t, "t1", st.Token)

		// The same token again is nothing.
		c.Observe(sales, "p1", true, nil, "t1")
		synctest.Wait()
		assert.Equal(t, 1, p.calls())

		// A changed token reloads and installs.
		p.set("p1", "t2", table("a"), table("b"))
		c.Observe(sales, "p1", true, nil, "t2")
		synctest.Wait()
		assert.Equal(t, 2, p.calls())
		assert.Equal(t, uint64(2), generationOf(c, testDB))
		cat, _ = catalogOf(c, testDB, salesTG)
		_, ok = cat.relation("public", "b")
		assert.True(t, ok)

		// The primary stops tracking and starts again with the installed
		// token: the cache already holds that pooler's catalog at that token.
		c.Observe(sales, "p1", true, nil, "")
		c.Observe(sales, "p1", true, nil, "t2")
		synctest.Wait()
		assert.Equal(t, 2, p.calls())
		assert.Equal(t, uint64(2), generationOf(c, testDB))
	})
}

// TestCache_Failover: tokens are comparable only within one pooler, so the
// token of a new primary loads once, even when it is the string the old
// primary reported, and the catalog is installed again.
func TestCache_Failover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries
		sales := shardOf(salesTG, "0-inf")

		p.set("p1", "t1", table("a"))
		c.Observe(sales, "p1", true, nil, "t1")
		c.Observe(sales, "p2", false, nil, "")
		synctest.Wait()
		require.Equal(t, 1, p.calls())

		// p1 is demoted and p2 promoted. p2 reports the role before its
		// tracker has a token, then the token.
		p.set("p2", "t1", table("a"))
		c.Observe(sales, "p1", false, nil, "")
		c.Observe(sales, "p2", true, nil, "")
		synctest.Wait()
		assert.Equal(t, 1, p.calls(), "an empty token is no signal, from a new primary either")
		c.Observe(sales, "p2", true, nil, "t1")
		synctest.Wait()
		assert.Equal(t, 2, p.calls())
		st := h.status(t)
		assert.Equal(t, "p2", st.SourcePooler)
		assert.Equal(t, uint64(2), generationOf(c, testDB), "another pooler's token is another token")

		c.Observe(sales, "p2", true, nil, "t1")
		synctest.Wait()
		assert.Equal(t, 2, p.calls())

		// p1 comes back as the primary with the token it had before. The
		// installed catalog is p2's, so this one loads.
		p.set("p1", "t1", table("a"))
		c.Observe(sales, "p2", false, nil, "")
		c.Observe(sales, "p1", true, nil, "t1")
		synctest.Wait()
		assert.Equal(t, 3, p.calls())
		assert.Equal(t, "p1", h.status(t).SourcePooler)
	})
}

// TestCache_UnchangedLoadKeepsGeneration: a report that does not match the
// installed catalog schedules a load, and a load that returns the installed
// token from the installed pooler installs nothing.
func TestCache_UnchangedLoadKeepsGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries
		sales := shardOf(salesTG, "0-inf")

		// The pooler is at t2 and has not reported it yet. The load reads t2.
		p.set("p1", "t2", table("a"))
		c.Observe(sales, "p1", true, nil, "t1")
		synctest.Wait()
		require.Equal(t, 1, p.calls())
		require.Equal(t, "t2", h.status(t).Token)
		before, _ := catalogOf(c, testDB, salesTG)
		loadedAt := h.status(t).LoadedAt

		// Its next report still carries t1.
		time.Sleep(time.Minute)
		c.Observe(sales, "p1", true, nil, "t1")
		synctest.Wait()
		assert.Equal(t, 2, p.calls())
		assert.Equal(t, uint64(1), generationOf(c, testDB))
		after, _ := catalogOf(c, testDB, salesTG)
		assert.Same(t, before, after)
		assert.Equal(t, loadedAt, h.status(t).LoadedAt)

		c.Observe(sales, "p1", true, nil, "t2")
		synctest.Wait()
		assert.Equal(t, 2, p.calls(), "the report that caught up matches the installed catalog")
	})
}

// TestCache_OlderRuleIsNotThePrimary: once a catalog is loaded from a pooler,
// a pooler of the same shard that is the primary under an older consensus
// rule neither schedules a load nor has its answer installed.
func TestCache_OlderRuleIsNotThePrimary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries
		sales := shardOf(salesTG, "0-inf")
		oldRule := &clustermetadatapb.RuleNumber{CoordinatorTerm: 1}
		newRule := &clustermetadatapb.RuleNumber{CoordinatorTerm: 2}

		p.set("p2", "t1", table("a"), table("b"))
		p.rule = newRule
		c.Observe(sales, "p2", true, newRule, "t1")
		synctest.Wait()
		require.Equal(t, 1, p.calls())

		// p1 has not learned that p2 was promoted and keeps reporting as the
		// primary, with a token that changes.
		for _, token := range []string{"t1", "t2", "t3"} {
			c.Observe(sales, "p1", true, oldRule, token)
		}
		synctest.Wait()
		assert.Equal(t, 1, p.calls(), "reports under the older rule schedule nothing")

		// The gateway loses p2 and routes writes to p1, so a load is answered
		// by p1 with its old schema. It is not installed, and not retried.
		p.set("p1", "t9", table("a"))
		p.rule = oldRule
		c.Observe(sales, "p2", true, newRule, "t2")
		synctest.Wait()
		time.Sleep(2 * maxBackoff)
		synctest.Wait()
		assert.Equal(t, 2, p.calls())
		st := h.status(t)
		assert.Equal(t, "p2", st.SourcePooler)
		assert.Equal(t, "t1", st.Token)
		assert.Equal(t, uint64(1), generationOf(c, testDB))

		// p2 is back: its report loads its catalog.
		p.set("p2", "t2", table("a"), table("b"), table("c"))
		p.rule = newRule
		c.Observe(sales, "p2", true, newRule, "t2")
		synctest.Wait()
		assert.Equal(t, 3, p.calls())
		assert.Equal(t, "t2", h.status(t).Token)
		assert.Equal(t, uint64(2), generationOf(c, testDB))
	})
}

// TestCache_RulesOfDifferentShardsDoNotCompare: when the source shard
// changes, the new one's primary replaces the catalog whatever its rule.
func TestCache_RulesOfDifferentShardsDoNotCompare(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries
		highRule := &clustermetadatapb.RuleNumber{CoordinatorTerm: 9}
		lowRule := &clustermetadatapb.RuleNumber{CoordinatorTerm: 1}

		p.set("p1", "t1", table("a"))
		p.rule = highRule
		c.Observe(shardOf(salesTG, "0-inf"), "p1", true, highRule, "t1")
		synctest.Wait()
		require.Equal(t, "0-inf", h.status(t).SourceShard)

		c.SetShardingSnapshot(testDB, shardingSnapshot(t, shardingFixture{sharded: true}))
		p.set("p5", "t1", table("a"))
		p.rule = lowRule
		c.Observe(shardOf(salesTG, "0-80"), "p5", true, lowRule, "t1")
		synctest.Wait()
		st := h.status(t)
		assert.Equal(t, "0-80", st.SourceShard)
		assert.Equal(t, "p5", st.SourcePooler)
		assert.Equal(t, uint64(2), generationOf(c, testDB))
	})
}

// TestCache_SourceShardOnly: a sharded tablegroup is loaded from its source
// shard, on the reports of that shard's primary only.
func TestCache_SourceShardOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{sharded: true})
		c, p := h.cache, h.primaries

		p.set("p1", "t1", table("a"))
		c.Observe(shardOf(salesTG, "80-inf"), "p9", true, nil, "x1")
		synctest.Wait()
		assert.Zero(t, p.calls(), "the report of another shard's primary loads nothing")
		assert.Empty(t, c.Status().TableGroups)

		c.Observe(shardOf(salesTG, "0-80"), "p1", true, nil, "t1")
		synctest.Wait()
		assert.Equal(t, 1, p.calls())
		assert.Equal(t, []string{"0-80"}, p.shards, "the source shard is the first active shard in range order")
		assert.Equal(t, "0-80", h.status(t).SourceShard)

		c.Observe(shardOf(salesTG, "80-inf"), "p9", true, nil, "x2")
		synctest.Wait()
		assert.Equal(t, 1, p.calls())
	})
}

// TestCache_TokenMovesDuringLoad: a response whose token is not the one the
// pooler reports by the time it arrives is installed, and the report that
// arrived during the load causes one more.
func TestCache_TokenMovesDuringLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries
		sales := shardOf(salesTG, "0-inf")
		gate := make(chan struct{})
		p.gate = gate

		p.set("p1", "t1", table("a"))
		c.Observe(sales, "p1", true, nil, "t1")
		synctest.Wait()
		require.Equal(t, 1, p.calls(), "the first load is in flight")

		// The schema changes while the first load, which read t1, is in
		// flight.
		p.set("p1", "t2", table("a"), table("b"))
		c.Observe(sales, "p1", true, nil, "t2")
		gate <- struct{}{}
		synctest.Wait()
		assert.Equal(t, uint64(1), generationOf(c, testDB), "the response read at t1 is installed")
		assert.Equal(t, "t1", h.status(t).Token)
		assert.Equal(t, 2, p.calls(), "and the tablegroup is loaded again")

		gate <- struct{}{}
		synctest.Wait()
		assert.Equal(t, "t2", h.status(t).Token)
		assert.Equal(t, uint64(2), generationOf(c, testDB))
		assert.Equal(t, 2, p.calls())
	})
}

// TestCache_ResponseAheadOfReport: the read can see a schema change before
// the pooler's tracker reports it. The response is installed, and the report
// catching up loads nothing.
func TestCache_ResponseAheadOfReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries
		sales := shardOf(salesTG, "0-inf")

		p.set("p1", "t1", table("a"))
		c.Observe(sales, "p1", true, nil, "t1")
		synctest.Wait()
		require.Equal(t, 1, p.calls())

		// The schema is at t2 on the pooler, which still reports t1. The
		// report of a pooler that is not the installed one schedules the load.
		p.set("p1", "t2", table("a"), table("b"))
		c.Observe(sales, "p9", true, nil, "x1")
		synctest.Wait()
		assert.Equal(t, "t2", h.status(t).Token)
		assert.Equal(t, uint64(2), generationOf(c, testDB))
		assert.Equal(t, 2, p.calls())

		c.Observe(sales, "p1", true, nil, "t2")
		synctest.Wait()
		assert.Equal(t, 2, p.calls(), "the catalog at t2 from p1 is already installed")
		assert.Equal(t, uint64(2), generationOf(c, testDB))
	})
}

// TestCache_Coalescing: reports that arrive while a load is in flight cause
// one more load, however many they are.
func TestCache_Coalescing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries
		sales := shardOf(salesTG, "0-inf")
		gate := make(chan struct{})
		p.gate = gate

		p.set("p1", "t0", table("a"))
		c.Observe(sales, "p1", true, nil, "t0")
		synctest.Wait()
		require.Equal(t, 1, p.calls())

		// The reads answer with the token current when they start; the last
		// change is in place before the burst, so the second load reads it.
		p.set("p1", "t50", table("a"))
		for i := 1; i <= 50; i++ {
			c.Observe(sales, "p1", true, nil, "t"+strings.Repeat("x", i))
		}
		c.Observe(sales, "p1", true, nil, "t50")
		synctest.Wait()
		assert.Equal(t, 1, p.calls(), "one load in flight")

		gate <- struct{}{}
		synctest.Wait()
		assert.Equal(t, 2, p.calls(), "one more load for the whole burst")
		gate <- struct{}{}
		synctest.Wait()
		assert.Equal(t, 2, p.calls())
		assert.Equal(t, "t50", h.status(t).Token)
	})
}

// TestCache_Backoff: a failed load is retried after a wait that doubles up to
// the maximum, and a success resets it.
func TestCache_Backoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries
		sales := shardOf(salesTG, "0-inf")

		p.fail(errors.New("pooler unreachable"))
		start := time.Now()
		c.Observe(sales, "p1", true, nil, "t1")
		synctest.Wait()
		require.Equal(t, 1, p.calls())
		assert.False(t, h.status(t).Installed)

		// The waits are 0.5s, 1s, 2s, 4s, 8s, 16s and then 30s twice.
		retries := []time.Duration{
			500 * time.Millisecond, 1500 * time.Millisecond, 3500 * time.Millisecond, 7500 * time.Millisecond,
			15500 * time.Millisecond, 31500 * time.Millisecond, 61500 * time.Millisecond, 91500 * time.Millisecond,
		}
		for i, at := range retries {
			time.Sleep(time.Until(start.Add(at)) - time.Millisecond)
			synctest.Wait()
			assert.Equal(t, i+1, p.calls(), "no retry before %s", at)
			time.Sleep(time.Millisecond)
			synctest.Wait()
			assert.Equal(t, i+2, p.calls(), "retry at %s", at)
		}

		// A report during the wait does not cut it short, and is served by
		// the retry.
		c.Observe(sales, "p1", true, nil, "t2")
		synctest.Wait()
		assert.Equal(t, 9, p.calls())

		p.set("p1", "t2", table("a"))
		time.Sleep(maxBackoff)
		synctest.Wait()
		assert.Equal(t, 10, p.calls())
		assert.True(t, h.status(t).Installed)
		time.Sleep(2 * maxBackoff)
		synctest.Wait()
		assert.Equal(t, 10, p.calls(), "nothing is retried after a success")

		// The next failure starts from the minimum wait again.
		p.fail(errors.New("pooler unreachable"))
		c.Observe(sales, "p1", true, nil, "t3")
		synctest.Wait()
		assert.Equal(t, 11, p.calls())
		time.Sleep(minBackoff)
		synctest.Wait()
		assert.Equal(t, 12, p.calls())
		assert.True(t, h.status(t).Installed, "a failed load keeps the installed catalog")
	})
}

// TestCache_SourceShardUnknown: a report that arrives before the sharding
// catalog says which shard its tablegroup is loaded from is not dropped. The
// load is retried until the sharding catalog says it.
func TestCache_SourceShardUnknown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarnessWithoutSharding(t)
		c, p := h.cache, h.primaries

		p.set("p1", "t1", table("a"))
		c.Observe(shardOf(salesTG, "0-inf"), "p1", true, nil, "t1")
		synctest.Wait()
		assert.Zero(t, p.calls(), "no sharding catalog snapshot yet")
		assert.False(t, h.status(t).Installed)

		c.SetShardingSnapshot(testDB, shardingSnapshot(t, shardingFixture{}))
		time.Sleep(time.Second)
		synctest.Wait()
		assert.Equal(t, 1, p.calls())
		assert.True(t, h.status(t).Installed)
	})
}

// TestCache_DroppedTableGroup: the catalog of a tablegroup goes with the
// tablegroup, and a load that was in flight when it was dropped is not
// installed.
func TestCache_DroppedTableGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries
		sales := shardOf(salesTG, "0-inf")
		gate := make(chan struct{})

		p.set("p1", "t1", table("a"))
		c.Observe(sales, "p1", true, nil, "t1")
		synctest.Wait()
		require.True(t, h.status(t).Installed)

		// A load is in flight when the sharding catalog drops the tablegroup.
		p.mu.Lock()
		p.gate = gate
		p.mu.Unlock()
		p.set("p1", "t2", table("a"), table("b"))
		c.Observe(sales, "p1", true, nil, "t2")
		synctest.Wait()
		require.Equal(t, 2, p.calls())
		c.SetShardingSnapshot(testDB, shardingSnapshot(t, shardingFixture{dropped: true}))
		_, ok := catalogOf(c, testDB, salesTG)
		assert.False(t, ok, "the catalog is dropped with the tablegroup")
		assert.Empty(t, c.Status().TableGroups, "a dropped tablegroup is not listed")
		assert.Equal(t, uint64(1), generationOf(c, testDB), "a sharding catalog change does not move the generation")

		// The drop cancelled the load in flight and removed the loader, so
		// nothing waits on the gate.
		synctest.Wait()
		c.mu.Lock()
		assert.Empty(t, c.groups, "the loader goes with the tablegroup")
		c.mu.Unlock()
		_, ok = catalogOf(c, testDB, salesTG)
		assert.False(t, ok, "the load of a dropped tablegroup is not installed")
		assert.Equal(t, uint64(1), generationOf(c, testDB))

		// Nothing retries, however long, and a report loads nothing.
		p.mu.Lock()
		p.gate = nil
		p.mu.Unlock()
		time.Sleep(10 * maxBackoff)
		c.Observe(sales, "p1", true, nil, "t3")
		synctest.Wait()
		assert.Equal(t, 2, p.calls(), "a dropped tablegroup is not loaded again")
		assert.Empty(t, c.Status().TableGroups)

		// A snapshot that has the tablegroup again wakes the loader that
		// report started.
		c.SetShardingSnapshot(testDB, shardingSnapshot(t, shardingFixture{}))
		synctest.Wait()
		assert.Equal(t, 3, p.calls())
		cat, ok := catalogOf(c, testDB, salesTG)
		require.True(t, ok)
		assert.Len(t, cat.relations, 2)
		assert.Equal(t, uint64(2), generationOf(c, testDB))
	})
}

// TestCache_TableGroupNotInSnapshotYet: a report for a tablegroup the
// snapshot does not have loads nothing, and the snapshot that has it loads.
func TestCache_TableGroupNotInSnapshotYet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{dropped: true})
		c, p := h.cache, h.primaries

		p.set("p1", "t1", table("a"))
		c.Observe(shardOf(salesTG, "0-inf"), "p1", true, nil, "t1")
		time.Sleep(10 * maxBackoff)
		synctest.Wait()
		assert.Zero(t, p.calls())

		c.SetShardingSnapshot(testDB, shardingSnapshot(t, shardingFixture{}))
		synctest.Wait()
		assert.Equal(t, 1, p.calls())
		_, ok := catalogOf(c, testDB, salesTG)
		assert.True(t, ok)
	})
}

// TestCache_GenerationIsPerDatabase: an install advances the generation of
// its database only, across that database's tablegroups.
func TestCache_GenerationIsPerDatabase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries

		p.set("p1", "t1", table("a"))
		c.Observe(shardOf(salesTG, "0-inf"), "p1", true, nil, "t1")
		synctest.Wait()
		p.set("p2", "t1", table("a"))
		c.Observe(shardOf("default", "0-inf"), "p2", true, nil, "t1")
		synctest.Wait()
		assert.Equal(t, uint64(2), generationOf(c, testDB))

		c.SetShardingSnapshot("other", shardingSnapshot(t, shardingFixture{}))
		p.set("p3", "t1", table("a"))
		c.Observe(&clustermetadatapb.ShardRef{Database: "other", TableGroup: "default", Shard: "0-inf"}, "p3", true, nil, "t1")
		synctest.Wait()
		assert.Equal(t, uint64(1), generationOf(c, "other"))
		assert.Equal(t, uint64(2), generationOf(c, testDB))

		st := c.Status()
		require.Len(t, st.TableGroups, 3)
		assert.Equal(t, "other", st.TableGroups[0].Database, "ordered by database, then tablegroup")
		assert.Equal(t, "default", st.TableGroups[1].TableGroup)
		assert.Equal(t, uint64(2), st.TableGroups[2].DatabaseGeneration)
	})
}

// TestCache_RejectsInvalidResponses: a response with no token, or with a
// relation twice, is a failed load.
func TestCache_RejectsInvalidResponses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, shardingFixture{})
		c, p := h.cache, h.primaries
		sales := shardOf(salesTG, "0-inf")

		p.set("p1", "", table("a"))
		c.Observe(sales, "p1", true, nil, "t1")
		synctest.Wait()
		assert.Equal(t, 1, p.calls())
		assert.False(t, h.status(t).Installed, "a response with no token")

		p.set("p1", "t1", table("a"), table("a"))
		time.Sleep(time.Second)
		synctest.Wait()
		assert.Greater(t, p.calls(), 1, "the failed load is retried")
		assert.False(t, h.status(t).Installed, "a response with a relation twice")
		assert.Zero(t, generationOf(c, testDB))
	})
}

// generationOf returns the database's schema generation, zero before the
// cache has a schema of it.
func generationOf(c *Cache, database string) uint64 {
	if d := c.current(database); d != nil {
		return d.generation
	}
	return 0
}

// findRelation looks a relation up in the database's current schema.
func findRelation(c *Cache, database, schema, name string) (*Relation, error) {
	d, err := c.Database(database)
	if err != nil {
		return nil, err
	}
	return d.FindRelation(schema, name)
}

// catalogOf returns the tablegroup's installed catalog.
func catalogOf(c *Cache, database, tableGroup string) (*catalog, bool) {
	loaded := c.loaded(groupKey{database: database, tableGroup: tableGroup})
	if loaded == nil {
		return nil, false
	}
	return loaded.catalog, true
}
