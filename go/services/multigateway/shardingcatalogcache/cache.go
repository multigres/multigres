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

// Package shardingcatalogcache keeps the gateway's copy of each database's
// sharding catalog snapshot, fetched from the catalog shard's primary.
//
// Each database has one fetch loop, so fetches are single-flight per
// database. The loop fetches when the database is first seen, when the
// catalog primary's health stream reports a newer snapshot than the cached
// one, and on a backstop poll. A failed fetch keeps the old snapshot and the
// next trigger retries.
//
// Snapshots are ordered by (consensus rule, routing_version): the rule the
// serving primary held, then the version. A routing_version can be lost in a
// failover and reused by the next primary with different contents, but the
// next primary always serves under a higher rule. So a snapshot from a higher
// rule replaces the cached one whatever its version, a lower version within
// the same rule never does, and a snapshot from a lower rule (a former
// primary that has not learned it was superseded) never does.
//
// Entries are never evicted: the cache keeps a database's last good snapshot
// through any outage of its catalog shard. A database dropped and recreated
// under the same name would start its rules over, which the ordering refuses;
// that needs the database's identity, not just its name, once dropping a
// database is supported.
package shardingcatalogcache

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

// FetchFunc asks the catalog primary of database for its snapshot. since is
// the cached snapshot's position, nil when there is none.
type FetchFunc func(ctx context.Context, database string, since *Position) (*multipoolermanagerdatapb.GetShardingCatalogResponse, error)

// Position orders snapshots (see shardingcatalog.Position).
type Position = shardingcatalog.Position

// fetchTimeout bounds one fetch.
const fetchTimeout = 30 * time.Second

// InstallFunc is given each snapshot the cache installs, after Installed
// returns it and before the database's waiters wake (WaitForUnfenced,
// WaitForPlanEpoch). It is called on the database's fetch loop, so the snapshots of
// a database arrive in install order, and the loop fetches nothing more until
// it returns.
type InstallFunc func(database string, snapshot *shardingcatalog.Snapshot)

// Cache holds a snapshot per database.
type Cache struct {
	ctx          context.Context
	logger       *slog.Logger
	fetch        FetchFunc
	pollInterval time.Duration
	onInstall    InstallFunc
	metrics      *metrics

	mu        sync.Mutex
	databases map[string]*database
}

// installed is a snapshot and the position it was served at.
type installed struct {
	position Position
	snapshot *shardingcatalog.Snapshot
}

// database is one database's cached snapshot and its fetch loop.
type database struct {
	name    string
	current atomic.Pointer[installed]
	// wake asks the loop to fetch. It holds at most one request, and a trigger
	// that finds it full is dropped: so however many triggers arrive while a
	// fetch runs, exactly one more fetch follows, and it starts after all of
	// them.
	wake chan struct{}

	// installsMu guards installs, which is closed and replaced on every
	// install to wake the waiters of WaitForUnfenced and WaitForPlanEpoch.
	installsMu sync.Mutex
	installs   chan struct{}
	// notifiedPlanEpoch is the plan_epoch of the newest installed snapshot
	// whose InstallFunc has returned (notifyInstalled), 0 before the first.
	// It trails current by the InstallFunc's run, in which the executor
	// invalidates its plan cache for a new plan_epoch, and it is what
	// a wait for a newer plan_epoch checks (WaitForPlanEpoch, and
	// WaitForUnfenced's plannedEpoch): a statement that waits for a newer
	// plan_epoch then plans again against an invalidated plan cache, and never
	// reuses a plan of the older one. Whether a target is unfenced needs no
	// such wait and is read from current.
	notifiedPlanEpoch atomic.Int64
}

// New returns a cache that fetches with fetch and polls every pollInterval
// (no polling when it is not positive). onInstall, when not nil, is given
// each installed snapshot. Loops stop when ctx ends.
func New(ctx context.Context, logger *slog.Logger, fetch FetchFunc, pollInterval time.Duration, onInstall InstallFunc) *Cache {
	m, err := newMetrics()
	if err != nil {
		logger.WarnContext(ctx, "failed to initialise some sharding catalog metrics", "error", err)
	}
	return &Cache{
		ctx:          ctx,
		logger:       logger,
		fetch:        fetch,
		pollInterval: pollInterval,
		onInstall:    onInstall,
		metrics:      m,
		databases:    make(map[string]*database),
	}
}

// Installed returns the database's current snapshot together with the
// position it was served at, or nil when none has been fetched yet. The
// snapshot is immutable.
func (c *Cache) Installed(name string) (*shardingcatalog.Snapshot, Position) {
	if cur := c.current(name); cur != nil {
		return cur.snapshot, cur.position
	}
	return nil, Position{}
}

// PlanEpoch returns the plan_epoch of the database's installed snapshot, and
// false when none is installed. It fetches nothing, and does not start a
// fetch loop for a database the cache has not seen.
func (c *Cache) PlanEpoch(name string) (int64, bool) {
	if cur := c.current(name); cur != nil {
		return cur.snapshot.PlanEpoch(), true
	}
	return 0, false
}

func (c *Cache) current(name string) *installed {
	c.mu.Lock()
	db := c.databases[name]
	c.mu.Unlock()
	if db == nil {
		return nil
	}
	return db.current.Load()
}

// Databases returns the names of every database the cache has seen.
func (c *Cache) Databases() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	names := make([]string, 0, len(c.databases))
	for name := range c.databases {
		names = append(names, name)
	}
	return names
}

// ObserveCatalogShard records a health update from a pooler of the catalog
// shard of a database. primary is whether the pooler is the live routing
// primary; rule and routingVersion are what it reported (unset from anything
// else). The first observation of a database starts its fetch loop. A fetch
// is triggered when the primary reports a position after the cached
// snapshot's, or when there is a primary and no snapshot yet. Cheap enough to
// call on every health message.
func (c *Cache) ObserveCatalogShard(name string, primary bool, rule *clustermetadatapb.RuleNumber, routingVersion int64) {
	db := c.database(name)
	if !primary {
		return
	}
	cur := db.current.Load()
	if cur == nil || (Position{Rule: rule, RoutingVersion: routingVersion}).Compare(cur.position) > 0 {
		db.trigger()
	}
}

// database returns the entry for name, creating it and starting its loop on
// first sight.
func (c *Cache) database(name string) *database {
	c.mu.Lock()
	defer c.mu.Unlock()
	db, ok := c.databases[name]
	if ok {
		return db
	}
	db = &database{name: name, wake: make(chan struct{}, 1), installs: make(chan struct{})}
	c.databases[name] = db
	db.trigger()
	go c.run(db)
	return db
}

// WaitForUnfenced returns once either of these holds, or with ctx's error
// when ctx ends first:
//
//   - the database's installed snapshot has no admission fence on shard of
//     tableGroup. A tablegroup or shard the snapshot does not know counts as
//     unfenced;
//   - plannedEpoch is not 0, and the installed snapshot's plan_epoch is past
//     it and the InstallFunc has returned for it, as WaitForPlanEpoch waits
//     for plannedEpoch+1.
//
// plannedEpoch is the plan_epoch the refused call claimed, that of the
// snapshot its statement was planned on, 0 when it claimed none. A snapshot
// past it changed a plan-time input, so the statement planned again on it may
// go elsewhere: an operation that moved the rows leaves the shards it moved
// them from fenced, and its snapshot routes to the shards it moved them to.
// So the wait ends on such a snapshot even while the target stays fenced. A
// snapshot of the same plan_epoch plans the statement the same way and does
// not end the wait, and neither does any snapshot for a call that claimed no
// plan_epoch.
//
// It always triggers a fetch, rather than wait for the next health update or
// poll, because the caller was just refused as fenced: either the cached
// snapshot does not show the fence yet, or it already shows the fence lifted
// and the pooler that refused has not caught up. It does not wait for that
// fetch: whenever one of the two already holds, it returns at once, and the
// caller retries with backoff (see executor.runFenced). A caller whose
// snapshot does not show the fence yet is refused again on each retry until
// the fetch installs a snapshot that shows it, after which the wait holds
// them. A database the cache has not seen is treated as ObserveCatalogShard
// treats one: its fetch loop starts, and the wait lasts until its first
// snapshot is installed that does not fence the target or is past
// plannedEpoch. Any number of callers may wait on one database.
func (c *Cache) WaitForUnfenced(ctx context.Context, name, tableGroup, shard string, plannedEpoch int64) error {
	return c.waitFor(ctx, name, func(db *database) bool {
		if cur := db.current.Load(); cur != nil && !fenced(cur.snapshot, tableGroup, shard) {
			return true
		}
		return plannedEpoch != 0 && db.notifiedPlanEpoch.Load() > plannedEpoch
	})
}

// WaitForPlanEpoch returns once the database's installed snapshot has a
// plan_epoch of planEpoch or higher and the InstallFunc has returned for it
// (database.notifiedPlanEpoch), or with ctx's error when ctx ends first.
//
// The caller was just refused by a pooler that has read a snapshot with a
// plan_epoch of planEpoch or higher (MTF03), so, as WaitForUnfenced does, it
// triggers a fetch at once rather than wait for the next health update or
// poll, and returns at once if the installed snapshot is already there: the
// pooler's catalog primary has the newer snapshot, and the fetch installs it. A database the cache has
// not seen starts its fetch loop, and the wait lasts until a snapshot at
// planEpoch or later is installed. Any number of callers may wait on one
// database.
func (c *Cache) WaitForPlanEpoch(ctx context.Context, name string, planEpoch int64) error {
	return c.waitFor(ctx, name, func(db *database) bool {
		return db.notifiedPlanEpoch.Load() >= planEpoch
	})
}

// waitFor triggers a fetch of the database's snapshot and returns once ready
// reports the database's installs have gone far enough, or with ctx's error
// when ctx ends first. It does not wait for the fetch when they already have.
// ready reads what its wait needs: the installed snapshot, or the plan_epoch
// of the newest one notified (database.notifiedPlanEpoch).
func (c *Cache) waitFor(ctx context.Context, name string, ready func(*database) bool) error {
	db := c.database(name)
	db.trigger()
	for {
		// Take the channel before reading the database: an install between
		// the two closes the channel, so it is never missed.
		installs := db.installsChannel()
		if ready(db) {
			return nil
		}
		select {
		case <-installs:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// fenced reports whether snap has an admission fence on shard of tableGroup,
// whether on the shard or on the whole tablegroup, as the pooler decides it
// (shardingcatalog.TableGroup.Fenced).
func fenced(snap *shardingcatalog.Snapshot, tableGroup, shard string) bool {
	g, ok := snap.TableGroupByName(tableGroup)
	return ok && g.Fenced(shard)
}

func (db *database) installsChannel() chan struct{} {
	db.installsMu.Lock()
	defer db.installsMu.Unlock()
	return db.installs
}

// notifyInstalled tells everyone who follows the database's snapshots that
// snap was installed: it gives snap to the cache's InstallFunc, then records
// snap's plan_epoch as notified and wakes every waiter (waitFor). In that
// order, so a statement waiting for a newer plan_epoch, whether woken or
// arriving after the install, sees a plan cache the InstallFunc has already
// invalidated.
func (c *Cache) notifyInstalled(db *database, snap *shardingcatalog.Snapshot) {
	if c.onInstall != nil {
		c.onInstall(db.name, snap)
	}
	db.notifiedPlanEpoch.Store(snap.PlanEpoch())
	db.installsMu.Lock()
	close(db.installs)
	db.installs = make(chan struct{})
	db.installsMu.Unlock()
}

func (db *database) trigger() {
	select {
	case db.wake <- struct{}{}:
	default:
	}
}

// run is the database's fetch loop. It ends with the cache's context.
func (c *Cache) run(db *database) {
	var poll <-chan time.Time
	if c.pollInterval > 0 {
		ticker := time.NewTicker(c.pollInterval)
		defer ticker.Stop()
		poll = ticker.C
	}
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-db.wake:
		case <-poll:
		}
		c.refresh(db)
	}
}

// refresh fetches once and installs the result if it is after the cached
// snapshot.
func (c *Cache) refresh(db *database) {
	ctx, cancel := context.WithTimeout(c.ctx, fetchTimeout)
	defer cancel()
	cur := db.current.Load()
	var since *Position
	if cur != nil {
		since = &cur.position
	}
	resp, err := c.fetch(ctx, db.name, since)
	if err != nil {
		if c.ctx.Err() != nil {
			return
		}
		c.metrics.fetchFailed(ctx, db.name, failureFetch)
		c.logger.WarnContext(ctx, "failed to fetch sharding catalog snapshot; keeping the cached one",
			append([]any{"database", db.name, "error", err}, cachedAttrs(cur)...)...)
		return
	}
	if resp.GetUnchanged() {
		return
	}
	pb := resp.GetSnapshot()
	if pb == nil {
		c.metrics.fetchFailed(ctx, db.name, failureInvalid)
		c.logger.WarnContext(ctx, "catalog primary returned neither a snapshot nor unchanged; keeping the cached one",
			append([]any{"database", db.name}, cachedAttrs(cur)...)...)
		return
	}
	pos := Position{Rule: resp.GetConsensusRule(), RoutingVersion: pb.GetRoutingVersion()}
	// A primary that has not learned it was superseded serves under an older
	// rule, or one that has not caught up an older version under the same
	// rule. The same position means the same contents, so there is nothing to
	// install either.
	if cur != nil && pos.Compare(cur.position) <= 0 {
		if pos.Compare(cur.position) < 0 {
			c.logger.WarnContext(ctx, "ignoring an older sharding catalog snapshot",
				append([]any{"database", db.name, "routing_version", pos.RoutingVersion, "consensus_rule", commonconsensus.FormatRuleNumber(pos.Rule)},
					cachedAttrs(cur)...)...)
		}
		return
	}
	snap, err := shardingcatalog.New(pb)
	if err != nil {
		c.metrics.fetchFailed(ctx, db.name, failureInvalid)
		c.logger.ErrorContext(ctx, "rejected sharding catalog snapshot; keeping the cached one",
			append([]any{"database", db.name, "routing_version", pos.RoutingVersion, "consensus_rule", commonconsensus.FormatRuleNumber(pos.Rule), "error", err},
				cachedAttrs(cur)...)...)
		return
	}
	// The loop is the only writer, so nothing raced this install.
	db.current.Store(&installed{position: pos, snapshot: snap})
	c.notifyInstalled(db, snap)
	c.metrics.installed(ctx, db.name, snap.RoutingVersion())
	c.logger.InfoContext(ctx, "installed sharding catalog snapshot",
		append([]any{
			"database", db.name, "routing_version", snap.RoutingVersion(), "plan_epoch", snap.PlanEpoch(),
			"consensus_rule", commonconsensus.FormatRuleNumber(pos.Rule), "tablegroups", len(snap.TableGroups()),
		}, cachedAttrs(cur)...)...)
}

// cachedAttrs describes the cached snapshot for a log line.
func cachedAttrs(cur *installed) []any {
	if cur == nil {
		return []any{"cached", false}
	}
	return []any{
		"cached_routing_version", cur.position.RoutingVersion,
		"cached_consensus_rule", commonconsensus.FormatRuleNumber(cur.position.Rule),
	}
}
