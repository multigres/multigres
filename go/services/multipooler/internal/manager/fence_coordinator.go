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
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/tools/retry"
)

// ============================================================================
// Raising fences (catalog shard only)
//
// FenceScopes makes a list of scopes FENCED only once the primary of every
// shard in them is drained, in three steps:
//
//  1. Record. One catalog write validates the call (planFenceChange) and
//     inserts a FENCING fence on each scope that has none, all at one routing
//     version V. Scopes the operation holds FENCED are skipped; scopes it
//     holds FENCING, from an earlier call that did not finish, are kept with
//     the acks they already have. A FENCING fence already closes its scope:
//     every pooler that reads it refuses new work (catalog_refresh.go).
//  2. Nudge and wait. Holding no lock, it calls RefreshCatalog(V,
//     drain_timeout) on the routing primary of every shard that still owes an
//     ack, in parallel, and polls the catalog until each has acknowledged its
//     fence (fence_acks.go). A refresh is a hint: its result is only logged,
//     and a shard still missing its ack is refreshed again with backoff,
//     looking its primary up again each time, since a failover may have moved
//     it. When the shard's registered primary (shard_primary.go) registered
//     under a newer rule than the one the topology's primary advertises, the
//     topology has not caught up with a failover, and the registered pooler
//     is refreshed instead (fenceNudgeTarget), even while a cell of the
//     topology cannot be read. Only the acks decide.
//  3. Commit. One catalog write moves every fence of the call to FENCED, at
//     one new version, after checking under the catalog_state lock that each
//     still exists as the operation's FENCING fence and that every shard that
//     needs to has acknowledged it. It does not need the catalog to still be
//     at V: other catalog writes go on meanwhile. A commit that fails is tried
//     again while the wait lasts, unless the failure is final (see below).
//
// An ack row for (fence, shard) means that shard was drained for that fence:
// a pooler acknowledges only a fence it read, by fence_id, and no write ever
// gives a fence row to another operation (planFenceChange), so acks recorded
// for an earlier fence never count for a later one. A shard needs one ack,
// sent under the rule of the shard's registered primary or a newer one
// (shard_primary.go): every later primary of the shard starts with its gate
// unread and refuses work until it reads the fence, and then acknowledges it
// itself, while an ack from a primary deposed before a newer one registered
// does not count. That is also why a pooler that starts or is promoted during
// the wait comes up fenced: it reads the FENCING fence before it admits
// anything. The shards that need an ack are read each time the acks are
// checked, not when the fence was raised (see shardNeedsFenceAck).
//
// The wait is bounded by the drain timeout plus fenceAckMargin, and by the
// caller's context. It also ends early on a final failure: a fence of the call
// lifted meanwhile (UnfenceScopes by the same operation), which fails the call
// with FAILED_PRECONDITION, as a stale expected version does, since the
// catalog changed under the caller; or a catalog that does not validate
// (INTERNAL). A call that ran out of time fails with DEADLINE_EXCEEDED naming
// the shards that did not acknowledge, or with its own context's error.
//
// However the wait ends without a commit, one catalog write then deletes
// every fence of the call that is still FENCING, with its acks: those it
// inserted and those it resumed. Nobody relies on a FENCING fence, since
// only FENCED is ever reported as fenced; a fence another call of the
// operation committed meanwhile is FENCED and stays. The primaries that
// closed for the deleted fences are refreshed, as after an unfence. So a
// failed call leaves none of its scopes FENCING, and the caller's choice is
// the same whatever went wrong: retry, or UnfenceScopes. The cleanup runs on
// a detached context even when the caller's context is what ended: a
// FENCING fence keeps its scope closed to applications, and a caller that
// gave up may never retry, so leaving it would be an outage only an unfence
// ends.
//
// The cleanup cannot run if this pooler observes it is no longer the catalog
// primary (UNAVAILABLE), and can itself fail. Then the fences stay FENCING,
// the error says so, and a retry (against the new catalog primary) resumes
// them from their acks, or an unfence lifts them. A primary check that only
// fails to complete (a slow or broken pg_is_in_recovery query) is not a role
// change: the wait tries it again, as any other transient failure.
//
// A commit that lands is a success, even if the wait's deadline passes just
// after it: the fences are FENCED, and reporting a failure would invite a
// caller to treat a closed scope as open.
//
// Nothing is kept in memory across calls: a retry that finds every fence
// FENCED returns success, and one that finds them FENCING, after a call that
// lost the catalog primary or whose cleanup failed, resumes at step 2 with the
// acks already recorded. A retry after a cleanup raises the fences again, at
// a routing version the raise and the cleanup have moved on, so it must be
// sent with the routing version read again. A second call by the same operation that arrives
// while the first waits is such a retry: it waits on the same fences, and
// whichever commits first makes them FENCED; the other's commit finds them
// FENCED and succeeds without writing. A cleanup deletes only fences still
// FENCING, so it never lifts a fence the other call committed; if it deletes
// fences the other call still waits on, that call fails as for any lifted
// fence, and its own cleanup lifts the rest. Calls of other operations are
// serialized by writeCatalog and refused by the overlap rule, as before.
// ============================================================================

// Timing of FenceScopes and UnfenceScopes. Vars so tests can shorten them.
var (
	// fenceAckMargin is how much longer than the drain timeout FenceScopes
	// waits for the acks: each primary also reads the snapshot and records
	// its ack (catalogReadTimeout each), and a refresh that failed is retried
	// with backoff.
	fenceAckMargin = 30 * time.Second
	// fenceAckPollInterval is how often FenceScopes reads the acks while it
	// waits, besides after each refresh returns.
	fenceAckPollInterval = 250 * time.Millisecond
	// The backoff of the refresh of a shard still missing its ack.
	fenceNudgeRetryBase = 250 * time.Millisecond
	fenceNudgeRetryMax  = 5 * time.Second
	// unfenceNudgeTimeout bounds how long UnfenceScopes waits for the
	// refreshes it sends once the fences are deleted.
	unfenceNudgeTimeout = 5 * time.Second
)

// fenceCleanupTimeout bounds the write that deletes a failed call's fences,
// which runs after the call's own context may have ended.
const fenceCleanupTimeout = 10 * time.Second

// shardNeedsFenceAck reports whether a shard in state must acknowledge a fence
// covering it before the fence is FENCED. A shard needs to when it can have a
// routing primary that read the catalog before the fence and so admits work;
// a shard that cannot does not, since its first primary starts with its gate
// unread and reads the fence before it admits anything.
//
//   - active: it serves its range of the tablegroup's keyspace.
//   - preparing: a shard is preparing from the moment it is recorded until
//     its tablegroup's creation completes, and the creation completes only
//     once every one of its shards has a serving primary (tablegroup_loop.go),
//     so a preparing shard can have a serving primary whose gate read no
//     fence and opened. A rule may also route to it (planRoutingRuleChange).
//     A preparing shard whose primary is not up yet holds the fence back
//     until it is, or until the deadline.
//   - retired: no. A shard is never retired back into service, only active
//     shards partition a tablegroup's keyspace, and no rule may route to a
//     retired shard (planRoutingRuleChange), so the catalog sends it no work,
//     and its poolers may be gone: waiting for one would fail every later
//     fence of its tablegroup.
//
// Any other state needs an ack, so a state this binary does not know waits
// rather than skips.
func shardNeedsFenceAck(state shardingcatalogpb.ShardState) bool {
	return state != shardingcatalogpb.ShardState_SHARD_STATE_RETIRED
}

// fenceProgress is how far the acks of a call's fences have come.
type fenceProgress struct {
	// lifted is set when a fence of the call no longer exists: the operation
	// lifted it during the wait. It is the error the call fails with.
	lifted error
	// missing are the shards that still owe an ack, in fence order and then
	// shard id order. A shard is in the scope of at most one fence of a call,
	// since a call's scopes do not overlap.
	missing []*shardingcatalog.Shard
	// registered maps a shard id to its registered primary, which tells a
	// refresh where to go when the topology lags (fenceNudgeTarget).
	registered map[int64]shardRegistration
}

// fenceAckProgress reports, against snap and the recorded acks, how far the
// acks of fences, the FENCING fences of operationID's call, have come. A
// fence that is already FENCED, committed by another call of the operation,
// owes nothing. The fences are looked up by id, so the acks of another fence
// on the same scope never count.
func fenceAckProgress(snap *shardingcatalog.Snapshot, operationID string, fences []catalogFence, acks fenceAckState) fenceProgress {
	p := fenceProgress{registered: acks.primaries}
	for _, c := range fences {
		f, ok := snap.FenceByID(c.fenceID)
		if !ok || f.OperationID() != operationID {
			if p.lifted == nil {
				p.lifted = mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
					"the fence of operation %s on %s was lifted while FenceScopes waited for its acks",
					operationID, describeSnapshotScope(snap, c.scope))
			}
			continue
		}
		if f.State() == shardingcatalogpb.FenceState_FENCE_STATE_FENCED {
			continue
		}
		for _, sh := range f.Shards() {
			if shardNeedsFenceAck(sh.State()) && !acks.counts(f.ID(), sh.ID()) {
				p.missing = append(p.missing, sh)
			}
		}
	}
	return p
}

// describeSnapshotScope names scope, the scope of a lifted fence, for an
// error message. Its tablegroup, or shard, may be gone from snap since.
func describeSnapshotScope(snap *shardingcatalog.Snapshot, scope fenceScope) string {
	g, ok := snap.TableGroupByID(scope.tablegroupID)
	if !ok {
		return fmt.Sprintf("tablegroup %d", scope.tablegroupID)
	}
	if scope.shardID == 0 {
		return fmt.Sprintf("tablegroup %q", g.Name())
	}
	for _, sh := range g.Shards() {
		if sh.ID() == scope.shardID {
			return fmt.Sprintf("shard %q of tablegroup %q", sh.Name(), g.Name())
		}
	}
	return fmt.Sprintf("shard %d of tablegroup %q", scope.shardID, g.Name())
}

// shardName names a shard as tablegroup/shard, for logs and errors.
func shardName(sh *shardingcatalog.Shard) string {
	return sh.TableGroup().Name() + "/" + sh.Name()
}

// planFenceCommit is the validation of step 3: it returns the fences to move
// to FENCED, or the shards that still owe an ack, in which case nothing is
// written. A lifted fence fails it. The acks it checks were read under the
// catalog_state lock, which every write that adds a shard or deletes a fence
// takes, so a commit is exact: every shard in scope has acknowledged.
func planFenceCommit(snap *shardingcatalog.Snapshot, operationID string, fences []catalogFence, acks fenceAckState) ([]int64, []*shardingcatalog.Shard, error) {
	p := fenceAckProgress(snap, operationID, fences, acks)
	if p.lifted != nil {
		return nil, nil, p.lifted
	}
	if len(p.missing) > 0 {
		return nil, p.missing, nil
	}
	var ids []int64
	for _, c := range fences {
		if f, _ := snap.FenceByID(c.fenceID); f.State() == shardingcatalogpb.FenceState_FENCE_STATE_FENCING {
			ids = append(ids, c.fenceID)
		}
	}
	return ids, nil, nil
}

// planFenceAbandon returns the fences of awaited, the fences of a call that
// cannot finish, to delete: every one that still exists as operationID's
// FENCING fence, whether the call inserted or resumed it. One that another
// call of the operation committed is FENCED and stays.
func planFenceAbandon(snap *shardingcatalog.Snapshot, operationID string, awaited []catalogFence) []*shardingcatalog.Fence {
	var out []*shardingcatalog.Fence
	for _, c := range awaited {
		if f, ok := snap.FenceByID(c.fenceID); ok && f.OperationID() == operationID && f.State() == shardingcatalogpb.FenceState_FENCE_STATE_FENCING {
			out = append(out, f)
		}
	}
	return out
}

// fenceStore is the catalog side of FenceScopes: catalogFenceStore on the
// catalog primary, a fake in tests.
type fenceStore interface {
	// raiseFences is step 1: it validates change and inserts its FENCING
	// fences (changeFences).
	raiseFences(ctx context.Context, change fenceChange) (fenceChangeResult, error)
	// readFenceProgress reads how far the acks of fences have come, holding
	// no lock. It fails with UNAVAILABLE when this pooler is no longer the
	// catalog primary.
	readFenceProgress(ctx context.Context, operationID string, fences []catalogFence) (fenceProgress, error)
	// commitFences is step 3: it moves fences to FENCED once every shard
	// that needs to has acknowledged, and returns the shards that still owe
	// an ack otherwise, writing nothing.
	commitFences(ctx context.Context, operationID string, fences []catalogFence) (catalogVersions, []*shardingcatalog.Shard, error)
	// abandonFences deletes the call's fences planFenceAbandon picks, and
	// returns them as they were before the delete.
	abandonFences(ctx context.Context, operationID string, awaited []catalogFence) (catalogVersions, []*shardingcatalog.Fence, error)
}

// fenceScopes raises change's fences and waits for every shard in scope to
// acknowledge them, as the file comment describes. drainTimeout is the
// resolved drain timeout, which every refresh is sent and which, with
// fenceAckMargin, bounds the wait. It returns the versions at which every
// fence of the call is FENCED.
func (pm *MultipoolerManager) fenceScopes(ctx context.Context, store fenceStore, change fenceChange, drainTimeout time.Duration) (catalogVersions, error) {
	raised, err := store.raiseFences(ctx, change)
	if err != nil {
		return catalogVersions{}, err
	}
	if len(raised.awaitedFences) == 0 {
		return raised.versions, nil
	}
	operationID := canonicalOperationID(change.operationID)
	pm.logger.InfoContext(ctx, "admission fences raised; waiting for acks",
		"operation_id", operationID, "fences", len(raised.awaitedFences),
		"routing_version", raised.versions.routingVersion, "drain_timeout", drainTimeout)

	wait := drainTimeout + fenceAckMargin
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	refresh := &multipoolermanagerdatapb.RefreshCatalogRequest{
		MinRoutingVersion: raised.versions.routingVersion,
		DrainTimeout:      durationpb.New(drainTimeout),
	}
	versions, missing, err := pm.awaitFenceAcks(waitCtx, store, operationID, raised.awaitedFences, refresh)
	if err == nil {
		return versions, nil
	}
	if isRoleMismatch(err) {
		// Not the catalog primary any more: no cleanup can be written here. A
		// retry against the new catalog primary resumes the FENCING fences.
		return catalogVersions{}, mterrors.Wrapf(err, "the fences of operation %s stay FENCING until a retry or an unfence", operationID)
	}

	switch {
	case ctx.Err() != nil:
		err = mterrors.Wrapf(ctx.Err(), "FenceScopes of operation %s ended before %s acknowledged", operationID, describeFenceShards(missing))
	case waitCtx.Err() != nil:
		err = mterrors.Errorf(mtrpcpb.Code_DEADLINE_EXCEEDED,
			"%s did not acknowledge the fences of operation %s within %v", describeFenceShards(missing), operationID, wait)
	}
	return catalogVersions{}, pm.abandonFenceScopes(ctx, store, operationID, raised, err)
}

// abandonFenceScopes runs the cleanup of a call that ended without a commit,
// with err, on a detached context, and returns err, saying so when the
// fences could not be lifted.
func (pm *MultipoolerManager) abandonFenceScopes(ctx context.Context, store fenceStore, operationID string, raised fenceChangeResult, err error) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fenceCleanupTimeout)
	defer cancel()
	lifted, deleted, cleanupErr := store.abandonFences(cleanupCtx, operationID, raised.awaitedFences)
	if cleanupErr != nil {
		pm.logger.WarnContext(ctx, "failed to lift the fences of a FenceScopes that did not finish",
			"operation_id", operationID, "error", cleanupErr)
		return mterrors.Wrapf(err, "and lifting the call's fences failed, so they stay FENCING until a retry or an unfence: %v", cleanupErr)
	}
	pm.logger.InfoContext(ctx, "lifted the fences of a FenceScopes that did not finish",
		"operation_id", operationID, "lifted", len(deleted))
	// The primaries that closed for the lifted fences reopen now, as after an
	// unfence.
	var shards []*shardingcatalog.Shard
	for _, f := range deleted {
		shards = append(shards, f.Shards()...)
	}
	pm.nudgeUnfencedShards(cleanupCtx, shards, lifted.routingVersion)
	return err
}

// describeFenceShards names shards for an error message. No shards means the
// wait never read the acks.
func describeFenceShards(shards []*shardingcatalog.Shard) string {
	if len(shards) == 0 {
		return "the shards in scope (the acks could not be read)"
	}
	names := make([]string, len(shards))
	for i, sh := range shards {
		names[i] = shardName(sh)
	}
	return fmt.Sprintf("shards %v", names)
}

// awaitFenceAcks is step 2 and 3: it refreshes the shards that owe an ack and
// polls until none does, then commits. It returns the commit's versions, or,
// when ctx ends first, ctx's error and the shards last seen missing. A
// refresh still running when it returns is left to end on its own: its RPC
// is bounded by ctx, and an in-process refresh of this pooler by its drain
// timeout.
func (pm *MultipoolerManager) awaitFenceAcks(ctx context.Context, store fenceStore, operationID string, fences []catalogFence, refresh *multipoolermanagerdatapb.RefreshCatalogRequest) (catalogVersions, []*shardingcatalog.Shard, error) {
	type nudge struct {
		running bool
		next    time.Time
		backoff *retry.ExponentialBackoff
	}
	nudges := map[int64]*nudge{}
	returned := make(chan int64)
	var missing []*shardingcatalog.Shard
	var registered map[int64]shardRegistration
	var lastErr string
	for {
		progress, err := store.readFenceProgress(ctx, operationID, fences)
		if err == nil {
			registered = progress.registered
		}
		switch {
		case ctx.Err() != nil:
			return catalogVersions{}, missing, ctx.Err()
		case fenceWaitFinal(err):
			return catalogVersions{}, nil, err
		case err != nil:
			if msg := err.Error(); msg != lastErr {
				pm.logger.WarnContext(ctx, "failed to read the admission fence acks; retrying", "operation_id", operationID, "error", err)
				lastErr = msg
			}
		case progress.lifted != nil:
			return catalogVersions{}, nil, progress.lifted
		case len(progress.missing) == 0:
			versions, stillMissing, err := store.commitFences(ctx, operationID, fences)
			switch {
			case err == nil && len(stillMissing) == 0:
				// Committed: a success even if ctx has ended since.
				pm.logger.InfoContext(ctx, "admission fences acknowledged and FENCED",
					"operation_id", operationID, "fences", len(fences), "routing_version", versions.routingVersion)
				return versions, nil, nil
			case err == nil:
				// A shard joined a scope after the read.
				missing = stillMissing
			case ctx.Err() != nil:
				return catalogVersions{}, missing, ctx.Err()
			case fenceWaitFinal(err):
				return catalogVersions{}, nil, err
			default:
				if msg := err.Error(); msg != lastErr {
					pm.logger.WarnContext(ctx, "failed to commit the admission fences; retrying", "operation_id", operationID, "error", err)
					lastErr = msg
				}
			}
		default:
			missing = progress.missing
		}

		now := time.Now()
		for _, sh := range missing {
			n := nudges[sh.ID()]
			if n == nil {
				n = &nudge{backoff: retry.NewExponentialBackoff(fenceNudgeRetryBase, fenceNudgeRetryMax)}
				nudges[sh.ID()] = n
			}
			if n.running || now.Before(n.next) {
				continue
			}
			n.running = true
			reg := registered[sh.ID()]
			go func() {
				if err := pm.nudgeFenceShard(ctx, sh, reg, refresh); err != nil && ctx.Err() == nil {
					pm.logger.WarnContext(ctx, "failed to refresh the fences of a shard in scope; retrying while it has not acknowledged",
						"operation_id", operationID, "shard", shardName(sh), "error", err)
				}
				select {
				case returned <- sh.ID():
				case <-ctx.Done():
				}
			}()
		}

		select {
		case <-ctx.Done():
			return catalogVersions{}, missing, ctx.Err()
		case id := <-returned:
			n := nudges[id]
			n.running = false
			n.next = time.Now().Add(n.backoff.NextDelay())
		case <-time.After(fenceAckPollInterval):
		}
	}
}

// fenceWaitFinal reports whether err, from a read or the commit of the acks,
// ends the wait rather than being tried again: this pooler observed it is no
// longer the catalog primary (a roleMismatchError: postgres in standby, or a
// routing role other than PRIMARY), the catalog does not validate (INTERNAL),
// or a fence of the call was lifted (FAILED_PRECONDITION). Waiting fixes none
// of them. A primary check that could not complete, such as a timed-out
// pg_is_in_recovery query, is not a role change: it is tried again, like any
// other failure, until the wait ends.
func fenceWaitFinal(err error) bool {
	if isRoleMismatch(err) {
		return true
	}
	switch mterrors.Code(err) {
	case mtrpcpb.Code_INTERNAL, mtrpcpb.Code_FAILED_PRECONDITION:
		return true
	}
	return false
}

// nudgeFenceShard calls RefreshCatalog with req on the pooler of shard that
// fenceNudgeTarget picks, given reg, the shard's registered primary (zero when
// unknown), from the shard's topology records, which it reads again on every
// call.
// The pick ignores serving status: an unmanaged pooler whose postgres is down
// stays routing primary and still answers. The catalog primary refreshes its
// own shard in process.
func (pm *MultipoolerManager) nudgeFenceShard(ctx context.Context, sh *shardingcatalog.Shard, reg shardRegistration, req *multipoolermanagerdatapb.RefreshCatalogRequest) error {
	own := pm.record.ShardRef()
	if sh.TableGroup().Name() == own.GetTableGroup() && sh.Name() == own.GetShard() {
		_, err := pm.RefreshCatalog(ctx, req)
		return err
	}
	if pm.config.ManagerClient == nil {
		return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "this pooler has no client to reach the poolers in scope with")
	}
	// A cell that cannot be read still leaves the records of the others,
	// which may be enough when the shard has a registration
	// (fenceNudgeTarget).
	poolers, listErr := commonconsensus.ShardPoolers(ctx, pm.topoClient, &clustermetadatapb.ShardRef{
		Database: own.GetDatabase(), TableGroup: sh.TableGroup().Name(), Shard: sh.Name(),
	})
	target := fenceNudgeTarget(poolers, listErr == nil, reg)
	switch {
	case target == nil && listErr != nil:
		return listErr
	case target == nil:
		return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "no routing primary of %s/%s/%s is registered",
			own.GetDatabase(), sh.TableGroup().Name(), sh.Name())
	}
	if _, err := pm.config.ManagerClient.RefreshCatalog(ctx, target, req); err != nil {
		return mterrors.Wrapf(mterrors.FromGRPC(err), "pooler %s", topoclient.ComponentIDString(target.GetId()))
	}
	return nil
}

// fenceNudgeTarget picks, among a shard's poolers, the one to refresh, given
// reg, the shard's registered primary (zero when it has none), and complete,
// whether poolers holds every cell's records. Nil when it picks none.
//
// With a registration, only an ack sent under the registered rule or a newer
// one counts (fenceAckState), so refreshing any pooler that can send such an
// ack is safe, whatever was read: the routing primary the records name, if it
// advertises the registered rule or a newer one, and otherwise the registered
// pooler, found by its pooler_id. Then the topology has not caught up with a
// failover: the registered pooler had a record before its promotion, only the
// record's routing state lags. A routing primary under an older rule is never
// picked: it was deposed, and its ack cannot count.
//
// Without a registration, every ack counts, so the pick decides what can be
// committed: a deposed primary that is refreshed acks, while the new one,
// which read before the fence, admits work. Only the routing primary of a
// complete read is picked then (commonconsensus.FindRoutingPrimary's rule),
// as before the registration existed: the routing primary of a partial read
// may be a deposed one whose successor is in a cell that could not be read.
func fenceNudgeTarget(poolers []*clustermetadatapb.Multipooler, complete bool, reg shardRegistration) *clustermetadatapb.Multipooler {
	primary := commonconsensus.RoutingPrimaryOf(poolers)
	if reg.rule == nil {
		if !complete {
			return nil
		}
		return primary
	}
	if primary != nil && commonconsensus.CompareRuleNumbers(primary.GetRoutingState().GetRule(), reg.rule) >= 0 {
		return primary
	}
	return registeredPooler(poolers, reg)
}

// registeredPooler returns the pooler among poolers whose id is reg's
// pooler_id, or nil.
func registeredPooler(poolers []*clustermetadatapb.Multipooler, reg shardRegistration) *clustermetadatapb.Multipooler {
	for _, p := range poolers {
		if string(topoclient.ComponentIDString(p.GetId())) == reg.poolerID {
			return p
		}
	}
	return nil
}

// nudgeUnfencedShards calls RefreshCatalog, at least at version, on the routing
// primary of each of shards, in parallel, so a pooler an unfence reopened
// opens now rather than at its next periodic re-read. Best effort: failures
// are logged, and it returns after unfenceNudgeTimeout whatever is left
// running.
func (pm *MultipoolerManager) nudgeUnfencedShards(ctx context.Context, shards []*shardingcatalog.Shard, version int64) {
	if len(shards) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, unfenceNudgeTimeout)
	defer cancel()
	req := &multipoolermanagerdatapb.RefreshCatalogRequest{MinRoutingVersion: version}
	done := make(chan struct{}, len(shards))
	for _, sh := range shards {
		go func() {
			defer func() { done <- struct{}{} }()
			if err := pm.nudgeFenceShard(ctx, sh, shardRegistration{}, req); err != nil {
				pm.logger.InfoContext(ctx, "failed to refresh the fences of an unfenced shard; it reopens at its next re-read",
					"shard", shardName(sh), "error", err)
			}
		}()
	}
	for range shards {
		select {
		case <-done:
		case <-ctx.Done():
			return
		}
	}
}

// catalogFenceStore is the fenceStore of the catalog primary: the catalog
// itself, through writeCatalog for the writes.
type catalogFenceStore struct {
	pm *MultipoolerManager
}

func (s catalogFenceStore) raiseFences(ctx context.Context, change fenceChange) (fenceChangeResult, error) {
	return s.pm.changeFences(ctx, change)
}

// readFenceProgress reads the catalog and the acks in one read-only
// snapshot, after checking that this pooler is still the catalog
// primary: a demoted one would wait on a catalog no pooler acknowledges to.
// Only an observed role change fails with UNAVAILABLE and ends the wait; a
// check that could not complete returns its own error, which the wait tries
// again.
func (s catalogFenceStore) readFenceProgress(ctx context.Context, operationID string, fences []catalogFence) (fenceProgress, error) {
	pm := s.pm
	if _, err := pm.catalogPrimaryRule(ctx); err != nil {
		if isRoleMismatch(err) {
			return fenceProgress{}, mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
		}
		return fenceProgress{}, mterrors.Wrap(err, "failed to check that this pooler is still the catalog primary")
	}
	qs, err := pm.catalogQueryService()
	if err != nil {
		return fenceProgress{}, err
	}
	execCtx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()
	tx, err := qs.BeginAdmin(execCtx)
	if err != nil {
		return fenceProgress{}, mterrors.Wrap(err, "failed to begin fence ack read")
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Query(execCtx, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"); err != nil {
		return fenceProgress{}, mterrors.Wrap(err, "failed to set fence ack read isolation")
	}
	snap, acks, err := loadFenceAcks(execCtx, tx)
	if err != nil {
		return fenceProgress{}, err
	}
	return fenceAckProgress(snap, operationID, fences, acks), nil
}

func (s catalogFenceStore) commitFences(ctx context.Context, operationID string, fences []catalogFence) (catalogVersions, []*shardingcatalog.Shard, error) {
	var missing []*shardingcatalog.Shard
	versions, err := s.pm.writeCatalog(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, next int64) (catalogChange, error) {
		change, m, err := applyFenceCommit(ctx, tx, next, operationID, fences)
		missing = m
		return change, err
	})
	if err != nil {
		return catalogVersions{}, nil, err
	}
	return versions, missing, nil
}

func (s catalogFenceStore) abandonFences(ctx context.Context, operationID string, awaited []catalogFence) (catalogVersions, []*shardingcatalog.Fence, error) {
	var deleted []*shardingcatalog.Fence
	versions, err := s.pm.writeCatalog(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		change, d, err := applyFenceAbandon(ctx, tx, operationID, awaited)
		deleted = d
		return change, err
	})
	if err != nil {
		return catalogVersions{}, nil, err
	}
	return versions, deleted, nil
}

// loadFenceAcks reads the catalog, as a snapshot, every ack and every
// shard's registered primary, in the caller's transaction.
func loadFenceAcks(ctx context.Context, tx executor.InternalTx) (*shardingcatalog.Snapshot, fenceAckState, error) {
	snap, err := loadCatalogSnapshot(ctx, tx)
	if err != nil {
		return nil, fenceAckState{}, err
	}
	acks, err := readFenceAcks(ctx, tx)
	if err != nil {
		return nil, fenceAckState{}, err
	}
	primaries, err := readShardPrimaries(ctx, tx)
	if err != nil {
		return nil, fenceAckState{}, err
	}
	return snap, fenceAckState{acks: acks, primaries: primaries}, nil
}

// applyFenceCommit is the catalogWriter body of step 3 (planFenceCommit),
// stamping the fences it moves to FENCED with next.
func applyFenceCommit(ctx context.Context, tx executor.InternalTx, next int64, operationID string, fences []catalogFence) (catalogChange, []*shardingcatalog.Shard, error) {
	snap, acks, err := loadFenceAcks(ctx, tx)
	if err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	ids, missing, err := planFenceCommit(snap, operationID, fences, acks)
	if err != nil || len(ids) == 0 {
		return catalogNoSnapshotChange, missing, err
	}
	for _, id := range ids {
		if _, err := tx.QueryArgs(ctx, markFenceFencedSQL, id, fenceStateFenced, next); err != nil {
			return catalogNoSnapshotChange, nil, mterrors.Wrapf(err, "failed to mark admission fence %d FENCED", id)
		}
	}
	return catalogRoutingChange, nil, nil
}

// applyFenceAbandon is the catalogWriter body of the cleanup of a call that
// cannot finish (planFenceAbandon). The deletes take the fences' acks with
// them. It returns the deleted fences.
func applyFenceAbandon(ctx context.Context, tx executor.InternalTx, operationID string, awaited []catalogFence) (catalogChange, []*shardingcatalog.Fence, error) {
	snap, err := loadCatalogSnapshot(ctx, tx)
	if err != nil {
		return catalogNoSnapshotChange, nil, err
	}
	deleted := planFenceAbandon(snap, operationID, awaited)
	for _, f := range deleted {
		if _, err := tx.QueryArgs(ctx, deleteFenceSQL, f.ID()); err != nil {
			return catalogNoSnapshotChange, nil, mterrors.Wrapf(err, "failed to delete admission fence %d", f.ID())
		}
	}
	if len(deleted) == 0 {
		return catalogNoSnapshotChange, nil, nil
	}
	return catalogRoutingChange, deleted, nil
}
