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

package shardingcatalogcache

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
)

const (
	testDB      = "postgres"
	waitFor     = 5 * time.Second
	waitTick    = 5 * time.Millisecond
	noPoll      = time.Duration(0)
	quietPeriod = 50 * time.Millisecond
)

// snapshotAt is a valid snapshot at routingVersion with the default
// tablegroup and extra tablegroups named in tableGroups, each one shard.
func snapshotAt(routingVersion int64, tableGroups ...string) *shardingcatalogpb.Snapshot {
	s := &shardingcatalogpb.Snapshot{
		RoutingVersion: routingVersion,
		Tablegroups:    []*shardingcatalogpb.TableGroup{{TablegroupId: 1, Name: "default", State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE}},
		Shards: []*shardingcatalogpb.Shard{{
			ShardId: 1, TablegroupId: 1, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE,
		}},
	}
	for i, name := range tableGroups {
		id := int64(i + 2)
		s.Tablegroups = append(s.Tablegroups, &shardingcatalogpb.TableGroup{TablegroupId: id, Name: name, State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_CREATING})
		s.Shards = append(s.Shards, &shardingcatalogpb.Shard{
			ShardId: id, TablegroupId: id, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: shardingcatalogpb.ShardState_SHARD_STATE_PREPARING,
		})
	}
	return s
}

// fakePrimary answers fetches from what its catalog currently holds, serving
// under rule, and records the since of every fetch.
type fakePrimary struct {
	mu      sync.Mutex
	catalog *shardingcatalogpb.Snapshot
	rule    *clustermetadatapb.RuleNumber
	err     error
	calls   []*Position
	// waited records each fetch's waitForFailover.
	waited []bool
	// gate, when set, blocks each fetch until it is closed or ctx ends.
	gate chan struct{}
}

func (f *fakePrimary) set(s *shardingcatalogpb.Snapshot, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.catalog, f.err = s, err
}

// setRule makes the fake serve under a new rule, as after a failover.
func (f *fakePrimary) setRule(term int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rule = rule(term)
}

func (f *fakePrimary) fetch(ctx context.Context, database string, since *Position, waitForFailover bool) (*multipoolermanagerdatapb.GetRoutingSnapshotResponse, error) {
	f.mu.Lock()
	f.calls = append(f.calls, since)
	f.waited = append(f.waited, waitForFailover)
	gate := f.gate
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	v := f.catalog.GetRoutingVersion()
	if since != nil && since.Compare(Position{Rule: f.rule, RoutingVersion: v}) == 0 {
		return &multipoolermanagerdatapb.GetRoutingSnapshotResponse{Unchanged: true, RoutingVersion: v, ConsensusRule: f.rule}, nil
	}
	return &multipoolermanagerdatapb.GetRoutingSnapshotResponse{RoutingVersion: v, Snapshot: f.catalog, ConsensusRule: f.rule}, nil
}

func (f *fakePrimary) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakePrimary) lastSince() *Position {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[len(f.calls)-1]
}

func rule(term int64) *clustermetadatapb.RuleNumber {
	return &clustermetadatapb.RuleNumber{CoordinatorTerm: term}
}

func newTestCache(t *testing.T, f *fakePrimary, poll time.Duration) *Cache {
	t.Helper()
	return New(t.Context(), slog.New(slog.DiscardHandler), f.fetch, poll)
}

func waitForVersion(t *testing.T, c *Cache, want int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		s := c.Snapshot(testDB)
		return s != nil && s.RoutingVersion() == want
	}, waitFor, waitTick, "snapshot never reached routing_version %d", want)
}

func waitForCalls(t *testing.T, f *fakePrimary, want int) {
	t.Helper()
	require.Eventually(t, func() bool { return f.callCount() >= want }, waitFor, waitTick)
}

func TestCache_FirstSightFetches(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(0)}
	c := newTestCache(t, f, noPoll)
	assert.Nil(t, c.Snapshot(testDB), "nothing before the database is seen")

	// The first sight fetches even from a replica's report.
	c.ObserveCatalogShard(testDB, false, nil, 0)
	waitForVersion(t, c, 0)
	assert.Nil(t, f.lastSince(), "no since without a cached snapshot")
	g, ok := c.Snapshot(testDB).TableGroupByName("default")
	require.True(t, ok)
	assert.Equal(t, "0-inf", g.ActiveShards()[0].Name())
	assert.Equal(t, []string{testDB}, c.Databases())
	assert.Nil(t, c.Snapshot("other"))
}

func TestCache_VersionBumpFetches(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(3)}
	c := newTestCache(t, f, noPoll)
	c.ObserveCatalogShard(testDB, true, nil, 3)
	waitForVersion(t, c, 3)
	calls := f.callCount()

	// A report at or below the cached version does not fetch.
	c.ObserveCatalogShard(testDB, true, nil, 3)
	c.ObserveCatalogShard(testDB, true, nil, 2)
	// A replica's report never does, whatever it says.
	c.ObserveCatalogShard(testDB, false, nil, 9)
	time.Sleep(quietPeriod)
	assert.Equal(t, calls, f.callCount())

	f.set(snapshotAt(4, "commerce"), nil)
	c.ObserveCatalogShard(testDB, true, nil, 4)
	waitForVersion(t, c, 4)
	require.NotNil(t, f.lastSince())
	assert.Equal(t, int64(3), f.lastSince().RoutingVersion, "since is the cached position")
	_, ok := c.Snapshot(testDB).TableGroupByName("commerce")
	assert.True(t, ok)
}

func TestCache_PollBackstop(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(1)}
	c := newTestCache(t, f, 20*time.Millisecond)
	c.ObserveCatalogShard(testDB, true, nil, 1)
	waitForVersion(t, c, 1)

	// No health report of the change: the poll finds it.
	f.set(snapshotAt(2, "commerce"), nil)
	waitForVersion(t, c, 2)
}

func TestCache_NeverGoesBackwards(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(5, "commerce")}
	c := newTestCache(t, f, noPoll)
	c.ObserveCatalogShard(testDB, true, nil, 5)
	waitForVersion(t, c, 5)
	installed := c.Snapshot(testDB)

	// A lagging primary serves an older catalog.
	f.set(snapshotAt(4), nil)
	c.ObserveCatalogShard(testDB, true, nil, 6)
	waitForCalls(t, f, 2)
	time.Sleep(quietPeriod)
	assert.Same(t, installed, c.Snapshot(testDB))

	// The same version again is not reinstalled either.
	f.set(snapshotAt(5), nil)
	c.ObserveCatalogShard(testDB, true, nil, 6)
	waitForCalls(t, f, 3)
	time.Sleep(quietPeriod)
	assert.Same(t, installed, c.Snapshot(testDB))
}

func TestCache_ConcurrentTriggersCoalesce(t *testing.T) {
	gate := make(chan struct{})
	f := &fakePrimary{catalog: snapshotAt(1), gate: gate}
	c := newTestCache(t, f, noPoll)
	c.ObserveCatalogShard(testDB, true, nil, 1)
	waitForCalls(t, f, 1) // the first fetch is in flight, blocked on the gate

	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() { c.ObserveCatalogShard(testDB, true, nil, 7) })
	}
	wg.Wait()
	time.Sleep(quietPeriod)
	assert.Equal(t, 1, f.callCount(), "no second fetch while one is in flight")

	f.set(snapshotAt(7), nil)
	close(gate)
	waitForVersion(t, c, 7)
	time.Sleep(quietPeriod)
	// The first fetch installed version 7 already, and the 50 triggers
	// queued one more, which found it unchanged.
	assert.Equal(t, 2, f.callCount())
}

func TestCache_FailedFetchKeepsTheSnapshot(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(2)}
	c := newTestCache(t, f, noPoll)
	c.ObserveCatalogShard(testDB, true, nil, 2)
	waitForVersion(t, c, 2)
	installed := c.Snapshot(testDB)

	f.set(nil, errors.New("no writable pooler"))
	c.ObserveCatalogShard(testDB, true, nil, 3)
	waitForCalls(t, f, 2)
	time.Sleep(quietPeriod)
	assert.Same(t, installed, c.Snapshot(testDB))

	// The next trigger retries.
	f.set(snapshotAt(3), nil)
	c.ObserveCatalogShard(testDB, true, nil, 3)
	waitForVersion(t, c, 3)
}

func TestCache_InvalidSnapshotKeepsTheSnapshot(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(2)}
	c := newTestCache(t, f, noPoll)
	c.ObserveCatalogShard(testDB, true, nil, 2)
	waitForVersion(t, c, 2)
	installed := c.Snapshot(testDB)

	bad := snapshotAt(3)
	bad.Tablegroups = bad.Tablegroups[1:] // no default tablegroup
	bad.Shards = nil
	f.set(bad, nil)
	c.ObserveCatalogShard(testDB, true, nil, 3)
	waitForCalls(t, f, 2)
	time.Sleep(quietPeriod)
	assert.Same(t, installed, c.Snapshot(testDB))
}

func TestCache_NoSnapshotYetRetriesOnAPrimaryReport(t *testing.T) {
	f := &fakePrimary{}
	f.set(nil, errors.New("no writable pooler"))
	c := newTestCache(t, f, noPoll)
	c.ObserveCatalogShard(testDB, false, nil, 0)
	waitForCalls(t, f, 1)
	assert.Nil(t, c.Snapshot(testDB))

	// The primary shows up, reporting the fresh catalog's version 0.
	f.set(snapshotAt(0), nil)
	c.ObserveCatalogShard(testDB, true, nil, 0)
	waitForVersion(t, c, 0)
}

func TestCache_StopsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	f := &fakePrimary{catalog: snapshotAt(1)}
	c := New(ctx, slog.New(slog.DiscardHandler), f.fetch, 10*time.Millisecond)
	c.ObserveCatalogShard(testDB, true, nil, 1)
	waitForVersion(t, c, 1)
	cancel()
	time.Sleep(quietPeriod)
	calls := f.callCount()
	time.Sleep(quietPeriod)
	assert.Equal(t, calls, f.callCount(), "no polls after the context ends")
}

func TestCache_RuleOrdering(t *testing.T) {
	t.Run("a higher rule wins even at a lower version", func(t *testing.T) {
		// The old primary's version 5 was lost in the failover; the new one
		// serves version 4 under a higher rule.
		f := &fakePrimary{catalog: snapshotAt(5, "commerce"), rule: rule(1)}
		c := newTestCache(t, f, noPoll)
		c.ObserveCatalogShard(testDB, true, rule(1), 5)
		waitForVersion(t, c, 5)

		f.set(snapshotAt(4), nil)
		f.setRule(2)
		c.ObserveCatalogShard(testDB, true, rule(2), 4)
		waitForVersion(t, c, 4)
		_, pos := c.Installed(testDB)
		assert.Equal(t, int64(2), pos.Rule.GetCoordinatorTerm())
	})
	t.Run("the same version under a new rule is fetched again", func(t *testing.T) {
		// A lost version reused by the new primary with different contents.
		f := &fakePrimary{catalog: snapshotAt(5), rule: rule(1)}
		c := newTestCache(t, f, noPoll)
		c.ObserveCatalogShard(testDB, true, rule(1), 5)
		waitForVersion(t, c, 5)

		f.set(snapshotAt(5, "commerce"), nil)
		f.setRule(2)
		c.ObserveCatalogShard(testDB, true, rule(2), 5)
		require.Eventually(t, func() bool {
			_, ok := c.Snapshot(testDB).TableGroupByName("commerce")
			return ok
		}, waitFor, waitTick, "the reused version was never refetched")
	})
	t.Run("a lower rule never wins, even at a higher version", func(t *testing.T) {
		f := &fakePrimary{catalog: snapshotAt(5), rule: rule(2)}
		c := newTestCache(t, f, noPoll)
		c.ObserveCatalogShard(testDB, true, rule(2), 5)
		waitForVersion(t, c, 5)
		installed := c.Snapshot(testDB)

		// A former primary that has not learned it was superseded.
		f.set(snapshotAt(9, "commerce"), nil)
		f.setRule(1)
		c.ObserveCatalogShard(testDB, true, rule(1), 9)
		time.Sleep(quietPeriod)
		assert.Equal(t, 1, f.callCount(), "a report from a lower rule does not even fetch")

		// Even if a poll reaches it, its snapshot is refused.
		c.ObserveCatalogShard(testDB, true, rule(3), 0)
		waitForCalls(t, f, 2)
		time.Sleep(quietPeriod)
		assert.Same(t, installed, c.Snapshot(testDB))
	})
}

// The target the wait tests wait on: the default tablegroup's only shard.
const (
	testTableGroup = "default"
	testShard      = "0-inf"
)

// waitResult starts WaitForUnfenced on the test target in the background and
// returns the channel its result arrives on.
func waitResult(ctx context.Context, c *Cache, name string) <-chan error {
	done := make(chan error, 1)
	go func() { done <- c.WaitForUnfenced(ctx, name, testTableGroup, testShard) }()
	return done
}

// requireBlocked checks, after a quiet period, that no wait has returned.
func requireBlocked(t *testing.T, dones ...<-chan error) {
	t.Helper()
	time.Sleep(quietPeriod)
	for _, done := range dones {
		select {
		case err := <-done:
			require.FailNow(t, "WaitForUnfenced returned early", "err: %v", err)
		default:
		}
	}
}

// settle lets the fetches the first observation triggered finish, so a later
// fetch count is only what the test causes.
func settle(t *testing.T, f *fakePrimary) int {
	t.Helper()
	time.Sleep(quietPeriod)
	return f.callCount()
}

func requireReturned(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(waitFor):
		require.FailNow(t, "WaitForUnfenced never returned")
		return nil
	}
}

// fencedAt is snapshotAt with an admission fence on the default tablegroup's
// shard, or on the whole tablegroup when onShard is false.
func fencedAt(routingVersion int64, onShard bool) *shardingcatalogpb.Snapshot {
	s := snapshotAt(routingVersion)
	f := &shardingcatalogpb.Fence{
		FenceId: 1, OperationId: "00000000-0000-0000-0000-000000000001", TablegroupId: 1,
		State: shardingcatalogpb.FenceState_FENCE_STATE_FENCED, Version: routingVersion,
	}
	if onShard {
		shardID := int64(1)
		f.ShardId = &shardID
	}
	s.Fences = []*shardingcatalogpb.Fence{f}
	return s
}

// A newer snapshot that still fences the target does not end the wait; the
// one that lifts the fence does. A fence on the whole tablegroup fences its
// shards too.
func TestWaitForUnfenced_WaitsForTheFenceToLift(t *testing.T) {
	for name, onShard := range map[string]bool{"shard fence": true, "tablegroup fence": false} {
		t.Run(name, func(t *testing.T) {
			f := &fakePrimary{catalog: fencedAt(3, onShard)}
			c := newTestCache(t, f, noPoll)
			c.ObserveCatalogShard(testDB, true, nil, 3)
			waitForVersion(t, c, 3)

			done := waitResult(t.Context(), c, testDB)
			requireBlocked(t, done)
			f.set(fencedAt(4, onShard), nil)
			c.ObserveCatalogShard(testDB, true, nil, 4)
			waitForVersion(t, c, 4)
			requireBlocked(t, done)

			f.set(snapshotAt(5), nil)
			c.ObserveCatalogShard(testDB, true, nil, 5)
			require.NoError(t, requireReturned(t, done))
		})
	}
}

// A snapshot that already shows the target unfenced returns at once: the
// pooler that refused has not caught up with it, and the caller retries. The
// wait still fetches, so a gateway whose snapshot does not show the fence yet
// learns of it.
func TestWaitForUnfenced_AlreadyUnfencedReturnsAtOnceAndFetches(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(6)}
	c := newTestCache(t, f, noPoll)
	c.ObserveCatalogShard(testDB, true, nil, 6)
	waitForVersion(t, c, 6)
	calls := settle(t, f)

	require.NoError(t, c.WaitForUnfenced(t.Context(), testDB, testTableGroup, testShard))
	waitForCalls(t, f, calls+1)

	// The fetch it triggered installs the fence it did not know of, and the
	// next wait waits for the fence to lift.
	f.set(fencedAt(7, true), nil)
	require.NoError(t, c.WaitForUnfenced(t.Context(), testDB, testTableGroup, testShard))
	waitForVersion(t, c, 7)
	done := waitResult(t.Context(), c, testDB)
	requireBlocked(t, done)
	f.set(snapshotAt(8), nil)
	c.ObserveCatalogShard(testDB, true, nil, 8)
	require.NoError(t, requireReturned(t, done))
}

// A database the cache has never seen starts its fetch loop, and the wait
// ends with its first install that does not fence the target.
func TestWaitForUnfenced_UnseenDatabase(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(2)}
	c := newTestCache(t, f, noPoll)
	require.NoError(t, requireReturned(t, waitResult(t.Context(), c, testDB)))
	assert.Equal(t, []string{testDB}, c.Databases())
	assert.Equal(t, int64(2), c.Snapshot(testDB).RoutingVersion())
}

func TestWaitForUnfenced_HonoursItsContext(t *testing.T) {
	f := &fakePrimary{catalog: fencedAt(3, true)}
	c := newTestCache(t, f, noPoll)
	c.ObserveCatalogShard(testDB, true, nil, 3)
	waitForVersion(t, c, 3)

	ctx, cancel := context.WithCancel(t.Context())
	done := waitResult(ctx, c, testDB)
	requireBlocked(t, done)
	cancel()
	assert.ErrorIs(t, requireReturned(t, done), context.Canceled)

	ctx, cancel = context.WithTimeout(t.Context(), quietPeriod)
	defer cancel()
	assert.ErrorIs(t, c.WaitForUnfenced(ctx, testDB, testTableGroup, testShard), context.DeadlineExceeded)
}

// Many waiters on one database are all released by the install that lifts the
// fence.
func TestWaitForUnfenced_ManyWaiters(t *testing.T) {
	f := &fakePrimary{catalog: fencedAt(3, true)}
	c := newTestCache(t, f, noPoll)
	c.ObserveCatalogShard(testDB, true, nil, 3)
	waitForVersion(t, c, 3)

	const n = 50
	var dones []<-chan error
	for range n {
		dones = append(dones, waitResult(t.Context(), c, testDB))
	}
	requireBlocked(t, dones...)

	f.set(snapshotAt(4), nil)
	c.ObserveCatalogShard(testDB, true, nil, 4)
	for _, done := range dones {
		require.NoError(t, requireReturned(t, done))
	}
}

// A fence on another shard, or a target the snapshot does not know, does not
// hold the wait.
func TestWaitForUnfenced_OtherTargetsAreUnfenced(t *testing.T) {
	f := &fakePrimary{catalog: fencedAt(4, true)}
	c := newTestCache(t, f, noPoll)
	c.ObserveCatalogShard(testDB, true, nil, 4)
	waitForVersion(t, c, 4)

	require.NoError(t, c.WaitForUnfenced(t.Context(), testDB, testTableGroup, "80-inf"), "another shard")
	require.NoError(t, c.WaitForUnfenced(t.Context(), testDB, "commerce", testShard), "an unknown tablegroup")

	ctx, cancel := context.WithTimeout(t.Context(), quietPeriod)
	defer cancel()
	assert.ErrorIs(t, c.WaitForUnfenced(ctx, testDB, testTableGroup, testShard), context.DeadlineExceeded, "the fenced shard")
}

// importSnapshot returns a snapshot at routingVersion in which the default
// tablegroup's shard is served by the 0-inf shard of v2, a second tablegroup,
// as during an import from a foreign tablegroup: a shard rule
// default/0-inf -> v2/0-inf.
// Each of fenceDefault and fenceV2 puts an admission fence on that
// tablegroup's shard.
func importSnapshot(routingVersion int64, fenceDefault, fenceV2 bool) *shardingcatalogpb.Snapshot {
	const op = "00000000-0000-0000-0000-000000000001"
	s := snapshotAt(routingVersion)
	s.Tablegroups = append(s.Tablegroups, &shardingcatalogpb.TableGroup{TablegroupId: 2, Name: "v2", State: shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE})
	s.Shards = append(s.Shards, &shardingcatalogpb.Shard{
		ShardId: 2, TablegroupId: 2, Name: "0-inf", KeyRange: &clustermetadatapb.KeyRange{}, State: shardingcatalogpb.ShardState_SHARD_STATE_ACTIVE,
	})
	s.RoutingRules = []*shardingcatalogpb.RoutingRule{{
		RuleId: 1, OperationId: op, Scope: shardingcatalogpb.RoutingRuleScope_ROUTING_RULE_SCOPE_TABLEGROUP,
		FromTablegroupId: 1, ToTablegroupId: 2, ToShardId: new(int64(2)),
	}}
	for i, fence := range []bool{fenceDefault, fenceV2} {
		if !fence {
			continue
		}
		id := int64(i + 1)
		s.Fences = append(s.Fences, &shardingcatalogpb.Fence{
			FenceId: id, OperationId: op, TablegroupId: id, ShardId: new(id),
			State: shardingcatalogpb.FenceState_FENCE_STATE_FENCED, Version: routingVersion,
		})
	}
	return s
}

// A statement planned for a shard that a rule routes elsewhere is refused by
// the poolers of the rule's target, so the wait follows the rule: under
// default/0-inf -> v2/0-inf a wait on default's shard holds while v2's shard
// is fenced, and a fence on default alone, which none of that traffic
// reaches, does not hold it.
func TestWaitForUnfenced_FollowsTheShardRule(t *testing.T) {
	f := &fakePrimary{catalog: importSnapshot(3, false, true)}
	c := newTestCache(t, f, noPoll)
	c.ObserveCatalogShard(testDB, true, nil, 3)
	waitForVersion(t, c, 3)

	done := waitResult(t.Context(), c, testDB)
	requireBlocked(t, done)

	// The switch's fences: both sides, still held.
	f.set(importSnapshot(4, true, true), nil)
	c.ObserveCatalogShard(testDB, true, nil, 4)
	waitForVersion(t, c, 4)
	requireBlocked(t, done)

	// v2 unfenced: default's fence does not hold the wait while the rule
	// sends its traffic to v2.
	f.set(importSnapshot(5, true, false), nil)
	c.ObserveCatalogShard(testDB, true, nil, 5)
	require.NoError(t, requireReturned(t, done))
	require.NoError(t, c.WaitForUnfenced(t.Context(), testDB, testTableGroup, testShard))

	// The cutover deletes the rule: default's own fence holds the wait again,
	// until it is lifted.
	f.set(fencedAt(6, true), nil)
	c.ObserveCatalogShard(testDB, true, nil, 6)
	waitForVersion(t, c, 6)
	done = waitResult(t.Context(), c, testDB)
	requireBlocked(t, done)
	f.set(snapshotAt(7), nil)
	c.ObserveCatalogShard(testDB, true, nil, 7)
	require.NoError(t, requireReturned(t, done))
}

// Await on first use starts following the database and waits for its first
// snapshot; afterwards it returns the cached one without fetching.
func TestCache_AwaitFetchesOnFirstUse(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(2, "commerce")}
	c := newTestCache(t, f, noPoll)

	snap, err := c.Await(t.Context(), testDB)
	require.NoError(t, err)
	require.NotNil(t, snap)
	assert.Equal(t, int64(2), snap.RoutingVersion())
	assert.Equal(t, []string{testDB}, c.Databases())

	calls := f.callCount()
	again, err := c.Await(t.Context(), testDB)
	require.NoError(t, err)
	assert.Same(t, snap, again)
	assert.Equal(t, calls, f.callCount(), "a cached snapshot needs no fetch")
}

// While the cache has no snapshot, a fetch waits out a failover of the
// catalog primary; once it has one, fetches do not.
func TestCache_OnlyAFetchWithoutASnapshotWaitsOutAFailover(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(1)}
	c := newTestCache(t, f, noPoll)
	_, err := c.Await(t.Context(), testDB)
	require.NoError(t, err)

	f.set(snapshotAt(2), nil)
	c.ObserveCatalogShard(testDB, true, nil, 2)
	waitForVersion(t, c, 2)
	f.mu.Lock()
	defer f.mu.Unlock()
	require.GreaterOrEqual(t, len(f.waited), 2)
	assert.True(t, f.waited[0], "the first fetch waits out a failover")
	assert.False(t, f.waited[len(f.waited)-1], "a refresh of a cached snapshot does not")
}

// A failed first fetch fails Await rather than leaving it to guess; the next
// Await fetches again.
func TestCache_AwaitReportsAFailedFetch(t *testing.T) {
	f := &fakePrimary{}
	f.set(nil, errors.New("no writable pooler"))
	c := newTestCache(t, f, noPoll)

	_, err := c.Await(t.Context(), testDB)
	require.ErrorContains(t, err, "no writable pooler")

	f.set(snapshotAt(3), nil)
	snap, err := c.Await(t.Context(), testDB)
	require.NoError(t, err)
	assert.Equal(t, int64(3), snap.RoutingVersion())
}

// Await gives up when its context ends before the first fetch does.
func TestCache_AwaitHonoursItsContext(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(1), gate: make(chan struct{})}
	defer close(f.gate)
	c := newTestCache(t, f, noPoll)

	ctx, cancel := context.WithTimeout(t.Context(), quietPeriod)
	defer cancel()
	_, err := c.Await(ctx, testDB)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// A catalog primary that predates snapshots means the database has no
// catalog: Await returns nil without an error, the cache warns once, and it
// keeps polling. A snapshot that arrives later replaces that state and runs
// the install hooks.
func TestCache_UnimplementedMeansNoCatalog(t *testing.T) {
	f := &fakePrimary{}
	f.set(nil, status.Error(codes.Unimplemented, "unknown method GetRoutingSnapshot"))
	var logs bytes.Buffer
	c := New(t.Context(), slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})), f.fetch, 10*time.Millisecond)
	var installs []string
	var mu sync.Mutex
	c.OnInstall(func(db string) {
		mu.Lock()
		defer mu.Unlock()
		installs = append(installs, db)
	})

	snap, err := c.Await(t.Context(), testDB)
	require.NoError(t, err)
	assert.Nil(t, snap)
	waitForCalls(t, f, 3)
	again, err := c.Await(t.Context(), testDB)
	require.NoError(t, err)
	assert.Nil(t, again)
	assert.Equal(t, 1, strings.Count(logs.String(), "does not serve sharding catalog snapshots"), "warned once: %s", logs.String())

	f.set(snapshotAt(1), nil)
	waitForVersion(t, c, 1)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(installs) == 1
	}, waitFor, waitTick, "a snapshot that replaces the unsupported state runs the hooks")
}

// Install hooks run when a snapshot replaces an earlier one, not for the
// first.
func TestCache_OnInstallRunsOnReplacement(t *testing.T) {
	f := &fakePrimary{catalog: snapshotAt(1)}
	c := newTestCache(t, f, noPoll)
	var mu sync.Mutex
	var installs []string
	c.OnInstall(func(db string) {
		mu.Lock()
		defer mu.Unlock()
		installs = append(installs, db)
	})
	installed := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), installs...)
	}

	_, err := c.Await(t.Context(), testDB)
	require.NoError(t, err)
	assert.Empty(t, installed(), "the first snapshot is not a change")

	// Same version: nothing installed, no hook.
	c.ObserveCatalogShard(testDB, true, nil, 1)
	f.set(snapshotAt(2), nil)
	c.ObserveCatalogShard(testDB, true, nil, 2)
	waitForVersion(t, c, 2)
	require.Eventually(t, func() bool { return len(installed()) == 1 }, waitFor, waitTick)
	assert.Equal(t, []string{testDB}, installed())
}
