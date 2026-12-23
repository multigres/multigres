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

// Package schemacache keeps the gateway's copy of the user schema: for each
// tablegroup of each database, its relations with their columns, indexes and
// constraints, loaded from a shard's primary pooler with the
// GetSchemaCatalog manager RPC.
//
// # Freshness
//
// A primary pooler publishes a schema token on its health stream, which
// changes when its schema does. Tokens are opaque and comparable only between
// reports of the same pooler. A tablegroup's catalog is loaded from the
// primary of its source shard: the first active shard in range order, which
// is the only shard of an unsharded tablegroup. A health report schedules a
// load of the pooler's tablegroup when all of these hold:
//
//   - the pooler is a live routing primary, and not of a shard other than
//     the tablegroup's source shard. Reports of other shards and of replicas
//     are ignored. While the sharding catalog does not say which shard the
//     source shard is, a primary of any shard schedules the load, which is
//     retried until the sharding catalog says it;
//   - the token is not empty (an empty token says the pooler is not tracking,
//     which is no information about the schema);
//   - the pooler is not the primary under a consensus rule older than the one
//     the installed catalog's pooler was the primary under. While a failover
//     is under way two poolers can both report as the primary; the one under
//     the older rule is no longer it;
//   - the installed catalog was not loaded from this pooler at this token. So
//     a changed token loads, and so does the token of a pooler the catalog
//     was not loaded from, which is how a failover loads from the new
//     primary.
//
// The source shard is the one the database's sharding catalog snapshot names;
// until the cache is given one, a load fails and is retried.
//
// The cache remembers no reports: each one is compared with the installed
// catalog only. The response of a load carries the token of its own read, and
// is installed unless one of these holds:
//
//   - the installed catalog came from the same pooler at the same token. So a
//     report of a token older than the one the last load read costs one load
//     that installs nothing;
//   - the pooler that answered was the primary under a consensus rule older
//     than the installed catalog's. A load asks the pooler the gateway routes
//     writes to, which is an older primary while the gateway has lost the
//     health stream of the newer one. The catalog never goes back to it. The
//     rule is the one in the response, which the pooler read for that read,
//     and not the one of its last health report.
//
// Consensus rules are compared only between poolers of one shard: a catalog
// loaded from another shard, after the source shard changed, is replaced
// whatever its rule.
//
// Each tablegroup has one loader goroutine, so at most one load is in flight,
// and one wake-up slot, so reports that arrive during a load cause exactly
// one more. A failed load is retried with exponential backoff, and each
// distinct error is logged once.
//
// A tablegroup the sharding catalog snapshot does not have is not loaded and
// not retried. One the snapshot drops loses its catalog and its loader, and a
// load of it in flight is cancelled; a report after it is back starts a new
// loader. One whose primary reports before any snapshot has it gets a loader
// that waits, and the snapshot that has it wakes that loader.
//
// # One shard stands for the tablegroup
//
// Only the source shard is read, and its relations are taken as the
// tablegroup's. That is correct when every shard of a tablegroup has the same
// schema, which DDL applied atomically across the shards guarantees. The
// cache does not check it: until DDL is applied that way, a tablegroup whose
// shards have different schemas is described by its source shard's.
//
// # One DatabaseSchema per database
//
// The cache owns the gateway's sharding catalog cache (shardingcatalogcache,
// Sharding), which pushes each snapshot it installs to this cache
// (SetShardingSnapshot). For each database the cache keeps one
// DatabaseSchema: that snapshot, the catalog of each loaded tablegroup, and
// the generation. A DatabaseSchema is immutable. A load that is installed,
// and a pushed snapshot, each replace the database's DatabaseSchema with a
// new one. A pushed snapshot sets, on every loaded relation of the database,
// what the relation takes from the sharding catalog: its TableGroup, Sharding
// and Global flags. It also drops the catalog of a tablegroup the snapshot
// does not have.
//
// # The executor's catalog
//
// The executor takes a database's DatabaseSchema once per statement, and
// stamps the statement's plan with its plan_epoch (Version), so the
// plan_epoch a plan claims is that of the snapshot it was built from. A
// pushed snapshot with a new plan_epoch calls the hook OnPlanEpochChange
// registers, once the database's DatabaseSchema is the new one; the executor
// invalidates its plan cache there. The waits a refused statement makes
// (WaitForUnfenced, WaitForPlanEpoch) are the sharding catalog cache's, which
// notifies a plan_epoch to waiters only once its push to this cache, hook
// included, has returned.
//
// Without --enable-schema-catalog the gateway reports no schema tokens to the
// cache (Observe), so it loads nothing, and each DatabaseSchema holds only
// the sharding catalog snapshot.
//
// # Lookup
//
// SchemaInformation is the one place a reader asks about the relations of a
// database. The reader takes the database's DatabaseSchema once for a
// statement and asks it for each relation, so everything it learns is of one
// schema and one sharding catalog snapshot. It gives schema and name, and
// does not say which tablegroup: the snapshot says which tablegroup a table
// is in (the default tablegroup, for a table it does not register), and the
// DatabaseSchema has that tablegroup's catalog. The Relation that comes back
// carries both halves: the columns, indexes and constraints loaded from the
// shard, and the sharding catalog's tablegroup, shards and shard keys.
//
// What a reader derived from a DatabaseSchema is current for as long as the
// database's current DatabaseSchema has the same Version. A Version pairs the
// generation below with the plan_epoch of the snapshot.
//
// # Generation
//
// Each database has a generation, a counter local to this gateway that grows
// by one each time a catalog of any tablegroup of the database is installed.
// The counter is per database and not per tablegroup because a statement can read
// relations of several tablegroups of its database, and one number then
// covers them all; it is not global because DDL in one database must not
// discard the plans of every other database the gateway serves.
//
// # Global and shard-local
//
// Each shard enforces its indexes and constraints over its own rows. Global on
// an Index or Constraint says whether what it enforces therefore holds over
// the whole table:
//
//   - in a tablegroup that is not sharded, everything is global;
//   - in a sharded tablegroup, a unique index, primary key or unique
//     constraint is global only when its key columns include every column of
//     the table's primary shard key in the sharding catalog: rows with equal
//     keys then have equal shard keys, live on one shard, and are compared by
//     it. A table with no primary shard key in the sharding catalog has no
//     such guarantee, so all of these are shard-local for it;
//   - NOT NULL and CHECK constraints are global: they hold for a table when
//     they hold for each of its rows;
//   - foreign keys, exclusion constraints and constraint triggers are
//     shard-local;
//   - an index that is not unique enforces nothing and is global.
//
// The flags, like a Relation's TableGroup and Sharding, are set from the
// DatabaseSchema's snapshot: when a catalog is installed, and again on every loaded
// relation when a snapshot is pushed. A pushed snapshot does not advance the
// generation: what changes them is a change of the sharding catalog, which
// advances the Version's plan_epoch.
package schemacache

import (
	"cmp"
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multigateway/shardingcatalogcache"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// SchemaInformation is what the planner asks about a database: the schema of
// its relations and where the sharding catalog places them.
type SchemaInformation interface {
	// Database returns the database's current schema. The caller takes it
	// once for a statement, so that everything it reads is of one moment. The
	// error is UNAVAILABLE when the sharding catalog of the database is not
	// loaded yet.
	Database(name string) (*DatabaseSchema, error)
}

// Version identifies a DatabaseSchema, as far as planning goes: two
// DatabaseSchemas of a database with equal Versions have the same schema and
// the same sharding catalog.
type Version struct {
	// Schema is the database's schema generation: zero before any catalog of
	// the database is installed, and one more with each install.
	Schema uint64
	// PlanEpoch is the plan_epoch of the sharding catalog snapshot.
	PlanEpoch int64
}

// FetchFunc reads the schema catalog from the primary pooler of shard.
type FetchFunc func(ctx context.Context, shard *clustermetadatapb.ShardRef) (Fetched, error)

// Fetched is a schema catalog and the pooler that answered with it.
type Fetched struct {
	// PoolerID is the pooler that answered, which is what the response's
	// token is comparable within.
	PoolerID string
	// Response carries the consensus rule the pooler was the primary under
	// for the read, which is what its catalog is ordered by.
	Response *multipoolermanagerdatapb.GetSchemaCatalogResponse
}

const (
	// loadTimeout bounds one load.
	loadTimeout = 60 * time.Second

	// minBackoff and maxBackoff bound the wait before a failed load is
	// retried, which doubles with each consecutive failure.
	minBackoff = 500 * time.Millisecond
	maxBackoff = 30 * time.Second
)

// Options configures a Cache.
type Options struct {
	Logger *slog.Logger
	// Fetch reads a shard primary's schema catalog. Required.
	Fetch FetchFunc
	// ShardingFetch reads a database's sharding catalog snapshot from its
	// catalog primary, for the sharding catalog cache the Cache owns.
	// Required.
	ShardingFetch shardingcatalogcache.FetchFunc
	// ShardingPollInterval is how often the sharding catalog cache refetches a
	// database's snapshot with no newer version reported (none when not
	// positive).
	ShardingPollInterval time.Duration
}

// Cache holds the schema of each tablegroup and answers lookups with it and
// the sharding catalog together. It implements SchemaInformation.
type Cache struct {
	ctx     context.Context
	logger  *slog.Logger
	fetch   FetchFunc
	metrics *metrics

	mu sync.Mutex
	// groups is every tablegroup with a loader: one a primary reported for,
	// until the sharding catalog drops it.
	groups map[groupKey]*group
	// databases is every database the cache was given a sharding catalog
	// snapshot of.
	databases map[string]*database

	// sharding is the sharding catalog cache, which pushes its snapshots to
	// this one.
	sharding *shardingcatalogcache.Cache
	// onPlanEpochChange is the hook OnPlanEpochChange registered, nil before.
	onPlanEpochChange atomic.Pointer[func()]
}

var _ SchemaInformation = (*Cache)(nil)

type groupKey struct {
	database, tableGroup string
}

// database is one database's current schema and the lock of its writers.
type database struct {
	// current is never nil.
	current atomic.Pointer[DatabaseSchema]
	// mu serializes the writers of current: the loaders of the database's
	// tablegroups, and SetShardingSnapshot.
	mu sync.Mutex
}

// DatabaseSchema is the schema of one database's relations and where the
// sharding catalog places them, at one moment. It never changes: an installed
// load and a new sharding catalog snapshot each produce another one. It is
// safe for concurrent use.
type DatabaseSchema struct {
	name string
	// sharding is the sharding catalog snapshot, never nil. Every relation of
	// tableGroups takes its TableGroup, Sharding and Global flags from it.
	sharding *shardingcatalog.Snapshot
	// generation is the database's schema generation.
	generation uint64
	// tableGroups is the catalog of each loaded tablegroup, by name.
	tableGroups map[string]*loadedCatalog
}

// FindRelation returns the relation with the given schema and name,
// whichever tablegroup it is in: it is looked up in the tablegroup the
// sharding catalog registers the table under, and in the default tablegroup
// when it registers it under none. Names are matched exactly, as PostgreSQL
// stores them: the caller folds case and resolves the search path. The error
// is undefined_table (42P01) when the database has no such relation, and
// UNAVAILABLE when the schema of the relation's tablegroup is not loaded yet.
func (d *DatabaseSchema) FindRelation(schema, name string) (*Relation, error) {
	tableGroup := tableGroupOf(d.sharding, schema, name)
	loaded := d.tableGroups[tableGroup]
	if loaded == nil {
		return nil, mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "the schema of tablegroup %q of database %q is not loaded yet", tableGroup, d.name)
	}
	rel, ok := loaded.catalog.relation(schema, name)
	if !ok {
		return nil, undefinedRelation(schema, name)
	}
	return rel, nil
}

// Version returns the version of the schema.
func (d *DatabaseSchema) Version() Version {
	return Version{Schema: d.generation, PlanEpoch: d.sharding.PlanEpoch()}
}

// Sharding returns the sharding catalog snapshot the relations are placed
// by, for what a reader needs that is not about one relation.
func (d *DatabaseSchema) Sharding() *shardingcatalog.Snapshot {
	return d.sharding
}

// loadedCatalog is the catalog of one load and where it came from. It is
// immutable.
type loadedCatalog struct {
	catalog      *catalog
	sourceShard  string
	sourcePooler string
	// rule is the consensus rule sourcePooler was the primary under.
	rule     *clustermetadatapb.RuleNumber
	token    string
	loadedAt time.Time
}

// group is one tablegroup's loader.
type group struct {
	key groupKey
	// ctx ends when the cache's does, and when stop is called: when the
	// sharding catalog drops the tablegroup.
	ctx  context.Context
	stop context.CancelFunc
	// wake asks the loader to load. It holds at most one request, and a
	// trigger that finds it full is dropped: so however many triggers arrive
	// while a load runs, exactly one more load follows, and it starts after
	// all of them.
	wake chan struct{}
}

// New returns a cache. Loaders stop when ctx ends.
func New(ctx context.Context, opts Options) *Cache {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	m, err := newMetrics()
	if err != nil {
		logger.WarnContext(ctx, "failed to initialise some schema catalog metrics", "error", err)
	}
	c := &Cache{
		ctx:       ctx,
		logger:    logger.With("component", "schema_catalog_cache"),
		fetch:     opts.Fetch,
		metrics:   m,
		groups:    make(map[groupKey]*group),
		databases: make(map[string]*database),
	}
	c.sharding = shardingcatalogcache.New(telemetry.WithTask(ctx, "sharding-catalog"), logger,
		opts.ShardingFetch, opts.ShardingPollInterval, c.SetShardingSnapshot)
	return c
}

// Sharding returns the sharding catalog cache the Cache owns, for what reads
// it directly: the catalog shard's health stream (ObserveCatalogShard) and its
// status page.
func (c *Cache) Sharding() *shardingcatalogcache.Cache {
	return c.sharding
}

// OnPlanEpochChange registers f, which is called each time a database's
// DatabaseSchema becomes one with another plan_epoch than the one it
// replaces, or with the database's first, after it is current. f runs on the
// sharding catalog cache's fetch loop, before the waiters of the new
// plan_epoch return (WaitForPlanEpoch). Snapshots pushed before f is
// registered call nothing.
func (c *Cache) OnPlanEpochChange(f func()) {
	c.onPlanEpochChange.Store(&f)
}

// Snapshot returns the database's installed sharding catalog snapshot, or nil
// when none has been fetched yet (shardingcatalogcache.Cache.Installed). It
// fetches nothing.
func (c *Cache) Snapshot(name string) *shardingcatalog.Snapshot {
	snap, _ := c.sharding.Installed(name)
	return snap
}

// WaitForUnfenced is the sharding catalog cache's
// (shardingcatalogcache.Cache.WaitForUnfenced). When it returns for a
// plan_epoch past plannedEpoch, the snapshot with it has been pushed to this
// cache, and OnPlanEpochChange's hook has returned for it.
func (c *Cache) WaitForUnfenced(ctx context.Context, name, tableGroup, shard string, plannedEpoch int64) error {
	return c.sharding.WaitForUnfenced(ctx, name, tableGroup, shard, plannedEpoch)
}

// WaitForPlanEpoch is the sharding catalog cache's
// (shardingcatalogcache.Cache.WaitForPlanEpoch). It returns only once the
// snapshot with the plan_epoch has been pushed to this cache, and
// OnPlanEpochChange's hook has returned for it.
func (c *Cache) WaitForPlanEpoch(ctx context.Context, name string, planEpoch int64) error {
	return c.sharding.WaitForPlanEpoch(ctx, name, planEpoch)
}

// planEpochChanged calls the OnPlanEpochChange hook, if any.
func (c *Cache) planEpochChanged() {
	if f := c.onPlanEpochChange.Load(); f != nil {
		(*f)()
	}
}

// SetShardingSnapshot gives the cache the database's sharding catalog
// snapshot, which is not nil. The sharding catalog cache calls it with each
// snapshot it installs, in install order. The database's schema is replaced
// by one on the snapshot: every loaded relation takes its TableGroup, Sharding
// and Global flags from it, and the catalog of a tablegroup the snapshot does
// not have is dropped, with its loader when the previous snapshot had the
// tablegroup. When the database's plan_epoch changes, or it is the
// database's first snapshot, the OnPlanEpochChange hook is called once the
// new DatabaseSchema is current. The work is done on the caller's goroutine.
func (c *Cache) SetShardingSnapshot(name string, snapshot *shardingcatalog.Snapshot) {
	c.mu.Lock()
	db := c.databases[name]
	if db == nil {
		db = &database{}
		// No loader of the database is stopped: without a snapshot a load
		// fails and is retried.
		db.current.Store(&DatabaseSchema{name: name, sharding: snapshot, tableGroups: map[string]*loadedCatalog{}})
		c.databases[name] = db
		c.mu.Unlock()
		// Plans built before the database's first snapshot claim no
		// plan_epoch.
		c.planEpochChanged()
		return
	}
	c.mu.Unlock()

	db.mu.Lock()
	cur := db.current.Load()
	next := &DatabaseSchema{
		name:        name,
		sharding:    snapshot,
		generation:  cur.generation,
		tableGroups: make(map[string]*loadedCatalog, len(cur.tableGroups)),
	}
	for tableGroup, loaded := range cur.tableGroups {
		if !next.hasTableGroup(tableGroup) {
			continue
		}
		placed := *loaded
		placed.catalog = loaded.catalog.withPlacement(snapshot, tableGroup)
		next.tableGroups[tableGroup] = &placed
	}
	db.current.Store(next)

	c.mu.Lock()
	for key, g := range c.groups {
		if key.database != name {
			continue
		}
		switch {
		case cur.hasTableGroup(key.tableGroup) && !next.hasTableGroup(key.tableGroup):
			// Dropped: its loader goes with its catalog. A report after the
			// tablegroup is back starts a new one.
			g.stop()
			delete(c.groups, key)
		case next.hasTableGroup(key.tableGroup) && next.tableGroups[key.tableGroup] == nil:
			// A loader that found its tablegroup missing from the snapshot
			// is waiting; this snapshot has it.
			g.trigger()
		}
	}
	c.mu.Unlock()
	db.mu.Unlock()
	if next.sharding.PlanEpoch() != cur.sharding.PlanEpoch() {
		c.planEpochChanged()
	}
}

// hasTableGroup reports whether the sharding catalog snapshot has the
// tablegroup.
func (d *DatabaseSchema) hasTableGroup(tableGroup string) bool {
	_, ok := d.sharding.TableGroupByName(tableGroup)
	return ok
}

// database returns the database with the given name, nil until its first
// sharding catalog snapshot.
func (c *Cache) database(name string) *database {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.databases[name]
}

// current returns the database's current schema, nil until its first sharding
// catalog snapshot.
func (c *Cache) current(name string) *DatabaseSchema {
	if db := c.database(name); db != nil {
		return db.current.Load()
	}
	return nil
}

// loaded returns the tablegroup's installed catalog, nil when none has been
// loaded yet.
func (c *Cache) loaded(key groupKey) *loadedCatalog {
	if v := c.current(key.database); v != nil {
		return v.tableGroups[key.tableGroup]
	}
	return nil
}

// Database implements SchemaInformation.
func (c *Cache) Database(name string) (*DatabaseSchema, error) {
	if d := c.current(name); d != nil {
		return d, nil
	}
	return nil, mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "the sharding catalog of database %q is not loaded yet", name)
}

// Observe takes a health update from a pooler: the shard it serves, whether
// the update is a live report of the routing primary, the consensus rule it is
// the primary under, and the schema token it carries. It schedules a load of
// the pooler's tablegroup when the package comment's conditions hold. It
// takes a mutex for a map lookup and never waits for a load, so it is cheap
// enough to call on every health message.
func (c *Cache) Observe(shard *clustermetadatapb.ShardRef, poolerID string, primary bool, rule *clustermetadatapb.RuleNumber, token string) {
	if !primary || token == "" {
		return
	}
	key := groupKey{database: shard.GetDatabase(), tableGroup: shard.GetTableGroup()}
	// A source shard that is not known yet does not drop the report: the
	// next one may be a heartbeat interval away, and the loader retries
	// sooner than that.
	v := c.current(key.database)
	if v != nil && !v.hasTableGroup(key.tableGroup) {
		// Nothing to load until a snapshot has the tablegroup, which wakes
		// the loader created here.
		c.mu.Lock()
		c.groupLocked(key)
		c.mu.Unlock()
		return
	}
	sourceShard, err := sourceShardOf(v, key)
	if err == nil && sourceShard != shard.GetShard() {
		return
	}
	if v != nil {
		if cur := v.tableGroups[key.tableGroup]; cur != nil {
			if cur.olderPrimary(shard.GetShard(), rule) || (cur.sourcePooler == poolerID && cur.token == token) {
				return
			}
		}
	}
	c.mu.Lock()
	g := c.groupLocked(key)
	c.mu.Unlock()
	g.trigger()
}

// olderPrimary reports whether a pooler that is the primary of shard under
// rule was superseded by the pooler the catalog was loaded from: it is of the
// same shard, under an older rule. Rules of different shards do not compare.
func (l *loadedCatalog) olderPrimary(shard string, rule *clustermetadatapb.RuleNumber) bool {
	return l.sourceShard == shard && consensus.CompareRuleNumbers(rule, l.rule) < 0
}

// groupLocked returns the group for key, creating it and starting its loader
// on first sight. The caller holds c.mu.
func (c *Cache) groupLocked(key groupKey) *group {
	g, ok := c.groups[key]
	if ok {
		return g
	}
	g = &group{key: key, wake: make(chan struct{}, 1)}
	g.ctx, g.stop = context.WithCancel(c.ctx)
	c.groups[key] = g
	go c.run(g)
	return g
}

// stopped reports whether the group's loader was told to end.
func (g *group) stopped() bool {
	select {
	case <-g.ctx.Done():
		return true
	default:
		return false
	}
}

func (g *group) trigger() {
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

// run is the group's loader. It ends with the group's context.
func (c *Cache) run(g *group) {
	// loggedError is the last error logged, so a retry that fails the same
	// way is not logged again.
	loggedError := ""
	for {
		select {
		case <-g.ctx.Done():
			return
		case <-g.wake:
		}
		backoff := minBackoff
		for {
			err := c.load(g, &loggedError)
			if g.ctx.Err() != nil {
				return
			}
			if err == nil {
				break
			}
			timer := time.NewTimer(backoff)
			select {
			case <-g.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			backoff = min(backoff*2, maxBackoff)
			// The retry starts after every trigger that has arrived so far,
			// so it serves them all.
			select {
			case <-g.wake:
			default:
			}
		}
	}
}

// load fetches the group's catalog once and installs it unless it is the
// installed one. loggedError is the loader's last logged error.
func (c *Cache) load(g *group, loggedError *string) error {
	ctx, cancel := context.WithTimeout(g.ctx, loadTimeout)
	defer cancel()

	start := time.Now()
	outcome, err := c.fetchAndInstall(ctx, g)
	if g.ctx.Err() != nil {
		// The loader was stopped during the load, which is no outcome.
		return g.ctx.Err()
	}
	c.metrics.loaded(ctx, g.key, outcome, time.Since(start))
	if err != nil {
		if err.Error() != *loggedError {
			*loggedError = err.Error()
			c.logger.WarnContext(ctx, "failed to load the schema catalog; keeping the installed one and retrying",
				"database", g.key.database, "tablegroup", g.key.tableGroup, "error", err)
		}
		return err
	}
	*loggedError = ""
	return nil
}

// fetchAndInstall is one load. An error is a load to retry. A tablegroup the
// sharding catalog does not have is not one: SetShardingSnapshot wakes the
// loader when a snapshot has it, or has stopped it.
func (c *Cache) fetchAndInstall(ctx context.Context, g *group) (outcome string, err error) {
	v := c.current(g.key.database)
	if v != nil && !v.hasTableGroup(g.key.tableGroup) {
		return outcomeNoTableGroup, nil
	}
	sourceShard, err := sourceShardOf(v, g.key)
	if err != nil {
		return outcomeFailed, err
	}
	fetched, err := c.fetch(ctx, &clustermetadatapb.ShardRef{
		Database: g.key.database, TableGroup: g.key.tableGroup, Shard: sourceShard,
	})
	if err != nil {
		return outcomeFailed, err
	}
	poolerID, resp := fetched.PoolerID, fetched.Response
	token, rule := resp.GetSchemaToken(), resp.GetConsensusRule()
	if token == "" {
		return outcomeFailed, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "pooler %s returned a schema catalog with no token", poolerID)
	}

	// Only this goroutine installs loads of the tablegroup, so the catalog
	// compared here is still its load when the new one is installed below.
	if cur := c.loaded(g.key); cur != nil {
		if cur.olderPrimary(sourceShard, rule) {
			// Not an error to retry: the newer primary's next report loads.
			return outcomeSuperseded, nil
		}
		if cur.sourcePooler == poolerID && cur.token == token {
			return outcomeUnchanged, nil
		}
	}
	cat, err := newCatalog(relationsFromProto(resp.GetRelations()))
	if err != nil {
		return outcomeFailed, mterrors.Wrapf(err, "pooler %s returned an invalid schema catalog", poolerID)
	}
	loaded := &loadedCatalog{
		catalog:      cat,
		sourceShard:  sourceShard,
		sourcePooler: poolerID,
		rule:         rule,
		token:        token,
		loadedAt:     time.Now(),
	}
	// The source shard came from the database's schema, so the database
	// exists.
	db := c.database(g.key.database)
	db.mu.Lock()
	cur := db.current.Load()
	// The sharding catalog may have dropped the tablegroup during the fetch,
	// which stopped this loader; the tablegroup may even be back, with a new
	// loader. Loaders are stopped under db.mu, so this check is exact.
	if g.stopped() || !cur.hasTableGroup(g.key.tableGroup) {
		db.mu.Unlock()
		return outcomeNoTableGroup, nil
	}
	applyPlacement(cat.relations, cur.sharding, g.key.tableGroup)
	next := &DatabaseSchema{
		name:        cur.name,
		sharding:    cur.sharding,
		generation:  cur.generation + 1,
		tableGroups: maps.Clone(cur.tableGroups),
	}
	next.tableGroups[g.key.tableGroup] = loaded
	db.current.Store(next)
	db.mu.Unlock()
	generation := next.generation

	c.metrics.installed(ctx, g.key.database, generation)
	c.logger.InfoContext(ctx, "installed schema catalog",
		"database", g.key.database, "tablegroup", g.key.tableGroup, "shard", sourceShard,
		"pooler_id", poolerID, "schema_token", token, "generation", generation,
		"relations", len(cat.relations))
	return outcomeInstalled, nil
}

// sourceShardOf returns the shard a tablegroup's catalog is loaded from: its
// first active shard in range order in the database's sharding catalog
// snapshot, which is its only shard when it is not sharded. v is nil when the
// database has no snapshot yet.
func sourceShardOf(v *DatabaseSchema, key groupKey) (string, error) {
	if v == nil {
		return "", mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "no sharding catalog snapshot of database %q yet", key.database)
	}
	g, ok := v.sharding.TableGroupByName(key.tableGroup)
	if !ok {
		return "", mterrors.Errorf(mtrpcpb.Code_NOT_FOUND, "tablegroup %q is not in the sharding catalog of database %q", key.tableGroup, key.database)
	}
	active := g.ActiveShards()
	if len(active) == 0 {
		return "", mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "tablegroup %q of database %q has no active shard", key.tableGroup, key.database)
	}
	return active[0].Name(), nil
}

// Status describes the cache for the /debug/schema-catalog endpoint. It shows
// names, kinds, counts and tokens, never data.
type Status struct {
	TableGroups []TableGroupStatus `json:"tablegroups"`
}

// TableGroupStatus is one tablegroup's catalog.
type TableGroupStatus struct {
	Database   string `json:"database"`
	TableGroup string `json:"tablegroup"`
	// Installed is false until a catalog has been loaded.
	Installed bool `json:"installed"`
	// SourceShard and SourcePooler are where the installed catalog was loaded
	// from, and Token the schema token of that load.
	SourceShard  string `json:"source_shard"`
	SourcePooler string `json:"source_pooler"`
	Token        string `json:"token"`
	// DatabaseGeneration is the generation of the tablegroup's database.
	DatabaseGeneration uint64           `json:"database_generation"`
	LoadedAt           time.Time        `json:"loaded_at"`
	Relations          []RelationStatus `json:"relations"`
}

// RelationStatus is one relation of an installed catalog.
type RelationStatus struct {
	Schema      string `json:"schema"`
	Name        string `json:"name"`
	Kind        string `json:"kind"`
	Columns     int    `json:"columns"`
	Indexes     int    `json:"indexes"`
	Constraints int    `json:"constraints"`
}

// Status returns the cache's current state, tablegroups in name order.
func (c *Cache) Status() Status {
	c.mu.Lock()
	keys := slices.Collect(maps.Keys(c.groups))
	c.mu.Unlock()

	out := Status{TableGroups: make([]TableGroupStatus, 0, len(keys))}
	for _, key := range keys {
		tg := TableGroupStatus{Database: key.database, TableGroup: key.tableGroup, Relations: []RelationStatus{}}
		v := c.current(key.database)
		if v != nil {
			if !v.hasTableGroup(key.tableGroup) {
				continue
			}
			tg.DatabaseGeneration = v.generation
		}
		if v != nil && v.tableGroups[key.tableGroup] != nil {
			cur := v.tableGroups[key.tableGroup]
			tg.Installed = true
			tg.SourceShard = cur.sourceShard
			tg.SourcePooler = cur.sourcePooler
			tg.Token = cur.token
			tg.LoadedAt = cur.loadedAt
			for _, rel := range cur.catalog.relations {
				tg.Relations = append(tg.Relations, RelationStatus{
					Schema:      rel.Schema,
					Name:        rel.Name,
					Kind:        rel.Kind.String(),
					Columns:     len(rel.Columns),
					Indexes:     len(rel.Indexes),
					Constraints: len(rel.Constraints),
				})
			}
		}
		out.TableGroups = append(out.TableGroups, tg)
	}
	slices.SortFunc(out.TableGroups, func(a, b TableGroupStatus) int {
		return cmp.Or(cmp.Compare(a.Database, b.Database), cmp.Compare(a.TableGroup, b.TableGroup))
	})
	return out
}
