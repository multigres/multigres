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

package executor

import (
	"context"
	"time"

	"github.com/multigres/multigres/go/common/mterrors"
	pgClient "github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/queryservice"
	"github.com/multigres/multigres/go/common/sqltypes"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
	"github.com/multigres/multigres/go/services/multigateway/planner"
	"github.com/multigres/multigres/go/services/multigateway/schemacache"
)

// A pooler whose target an operation has fenced refuses new application work
// with MTF02 before running any of it. The statement's plan, not only its
// targets, may be stale when a fence lifts (a routing switch, a revert, an
// unfence): the catalog the statement was planned against may have changed
// under it. So the executor
// does not wait for a new leader, which a fenced shard never gets: it waits
// until the catalog snapshot no longer fences the target that refused it, or
// until its plan_epoch is past the one the statement was planned under, plans
// the statement again, and runs it again. The second ends the wait of a
// statement whose target stays fenced: an operation that moved the rows away
// leaves the shards it moved them from fenced, so that a gateway behind its
// snapshot reaches only poolers that refuse it, and the snapshot that gateway
// installs next routes the statement to the shards the rows moved to. A
// statement in a transaction
// is retried only while nothing of the transaction has reached a pooler;
// otherwise the client gets the MTF02, which tells it to retry.
//
// A plan also records the plan_epoch of the snapshot installed when planning
// began, and every pooler call it makes carries it. A pooler that has read a
// newer plan_epoch refuses the call with MTF03, before running any of it: a
// change to a plan-time input (a shard key changing in place, a table moving
// between tablegroups, reads switching to another location) was made after
// the statement was planned. The check keeps stale plans out but stops no
// writes, so a change that moves where rows are written is also fenced.
//
// The executor retries MTF03 under the same rules as MTF02, sharing its
// window and backoff: it waits until the installed snapshot's plan_epoch is
// past the one the refused call claimed, plans the statement again, which
// stamps the new plan_epoch, and runs it again. The refusal itself carries
// nothing the executor reads but its code: the claim it made is enough, since
// a pooler refuses only a claim lower than its own. A snapshot that catches up
// only part of the way is refused again, and the next wait is for one past it.

// Catalog is what the executor reads of the sharding catalog: each
// database's current DatabaseSchema, whose snapshot a statement is routed
// against and a plan records the plan_epoch of, the waits of a refused
// statement, and when a plan_epoch changes. It is the gateway's schema catalog
// cache (schemacache.Cache).
type Catalog interface {
	// Database returns the database's current schema and sharding catalog
	// snapshot. It fetches nothing, and fails while the database's snapshot
	// is not loaded yet.
	Database(name string) (*schemacache.DatabaseSchema, error)

	// WaitForUnfenced fetches the database's snapshot and returns once the
	// installed one has no admission fence on shard of tableGroup, or once
	// plannedEpoch is not 0 and WaitForPlanEpoch would return for
	// plannedEpoch+1, or with ctx's error when ctx ends first. plannedEpoch is
	// the plan_epoch the refused call claimed.
	WaitForUnfenced(ctx context.Context, database, tableGroup, shard string, plannedEpoch int64) error

	// WaitForPlanEpoch fetches the database's snapshot and returns once the
	// installed one's plan_epoch is planEpoch or higher and the plan cache has
	// been invalidated for it, or with ctx's error when ctx ends first.
	WaitForPlanEpoch(ctx context.Context, database string, planEpoch int64) error

	// OnPlanEpochChange registers f, called each time a database's
	// DatabaseSchema becomes one with another plan_epoch, or its first, once
	// it is current and before WaitForPlanEpoch's waiters for it return.
	OnPlanEpochChange(f func())
}

// routing is what a statement of the session is routed against now: the
// sharding catalog snapshot of the database's current DatabaseSchema, read
// once here so that the tables the statement names, the plan cache and the
// plan_epoch its pooler calls claim all come from the same snapshot, and the
// session's search path.
//
// A gateway without a catalog (a single pooler, minigres) has one tablegroup:
// there is no snapshot, every statement goes to it, and plans record
// plan_epoch 0 (no claim).
//
// A gateway with a catalog does not route a statement before it has the
// database's first snapshot: until then it cannot tell where the statement's
// tables are, and a guess of the default tablegroup would run a statement for
// a table placed elsewhere on the wrong shard, with no plan_epoch for the
// pooler to refuse. The statement waits for the snapshot, for at most the
// fence window, and is refused with MTF04 when it does not arrive.
func (e *Executor) routing(ctx context.Context, conn *server.Conn, state *handler.MultigatewayConnectionState) (planner.Routing, error) {
	if e.catalog == nil {
		return planner.Routing{}, nil
	}
	database := conn.Database()
	schema, err := e.catalog.Database(database)
	if err != nil {
		if schema, err = e.waitForFirstSnapshot(ctx, database); err != nil {
			return planner.Routing{}, err
		}
	}
	routing := planner.Routing{Snapshot: schema.Sharding()}
	if !routing.SingleDestination() {
		// Otherwise no name is resolved, and the search path is not worked out.
		routing.SearchPath = planner.EffectiveSearchPath(conn.User(), state)
	}
	return routing, nil
}

// waitForFirstSnapshot waits until the catalog has loaded database's first
// snapshot, for at most the fence window, and returns the database's schema.
// It returns MTF04 when the window ends first, and ctx's error when ctx does.
func (e *Executor) waitForFirstSnapshot(ctx context.Context, database string) (*schemacache.DatabaseSchema, error) {
	if e.fenceWaitWindow > 0 {
		waitCtx, cancel := context.WithTimeout(ctx, e.fenceWaitWindow)
		defer cancel()
		// A catalog's plan_epoch starts at 1, so this is its first snapshot.
		werr := e.catalog.WaitForPlanEpoch(waitCtx, database, 1)
		if ctx.Err() != nil {
			return nil, mterrors.FromContext(ctx, werr)
		}
	}
	schema, err := e.catalog.Database(database)
	if err != nil {
		return nil, mterrors.MTF04.New(database)
	}
	return schema, nil
}

// refusedBeforeRunning reports whether err is a pooler's refusal of a call
// before it ran any of it that a re-plan and retry can cure: MTF02 (the
// target is fenced) or MTF03 (the plan predates the pooler's plan_epoch).
func refusedBeforeRunning(err error) bool {
	return mterrors.IsErrorCode(err, mterrors.MTF02.ID, mterrors.MTF03.ID)
}

// Backoff between the runs of a fenced statement. The first retry runs as
// soon as the snapshot shows the fence lifted, or has a newer plan_epoch. A
// pooler refusing again has not caught up with the snapshot that shows the
// fence lifted (it has not read its fences since it started, or has not been
// refreshed since the unfence), or the plan of the newer plan_epoch still
// sends the statement to the fenced target. Each later retry waits twice as
// long, up to the cap, so neither is spun on. The fence window bounds the
// total.
var (
	fenceRetryBaseDelay = 10 * time.Millisecond
	fenceRetryMaxDelay  = 250 * time.Millisecond
)

// Fence retry outcomes, the outcome attribute of mg.executor.fence.wait.duration,
// which records MTF02 and MTF03 retries alike.
const (
	fenceOutcomeServed        = "served"         // a retry reached a pooler that took it
	fenceOutcomeTimeout       = "timeout"        // the fence did not lift, or the plan_epoch not catch up, within the window
	fenceOutcomeCanceled      = "canceled"       // the statement's context ended
	fenceOutcomeInTransaction = "in_transaction" // not retried: its transaction already reached a pooler, or it is pipelined
	fenceOutcomeStreamed      = "streamed"       // not retried: output already reached the client
	fenceOutcomeRan           = "ran"            // not retried: an earlier step already ran on a pooler
)

// runFenced runs attempt, which plans the statement and runs the plan on the
// IExecute and with the callback it is given, and runs it again when a pooler
// refused it as fenced (MTF02) or as planned under an older plan_epoch
// (MTF03) and the statement can safely run again: nothing of the
// session's transaction, if it is in one (explicit, or the implicit one of a
// multi-statement query), has reached a pooler, it is not in an
// extended-protocol pipeline before its Sync, no earlier step of the plan ran
// on a pooler, and nothing has reached the client. A transaction holds no
// reserved connection until its first statement reaches a pooler (BEGIN is
// deferred), so one refused as fenced before then is retried like a statement
// outside a transaction: a new primary that has not read its fences yet does
// not fail the transactions a failover's buffer releases to it. The last two matter for a
// plan with several steps: an earlier step may have run the user's query
// without forwarding its rows (resolve_set_config's resolve), or sent output
// the gateway produced itself, before a later step was refused.
//
// Each retry waits until the snapshot's plan_epoch is past the one the
// refused call claimed (MTF02 and MTF03), or, for MTF02, until the snapshot
// no longer fences the target that refused the last attempt, then runs, the
// first one at once and each later one after a growing backoff
// (fenceRetryBaseDelay, doubling up to fenceRetryMaxDelay). A snapshot of the
// plan_epoch the statement was planned under that still fences the target is
// not worth a retry: the statement would be planned the same way. One of a
// newer plan_epoch is, fenced or not: the plan built on it may have other
// targets. A retry can still meet a pooler that has not caught up with a
// lifted fence, or the fenced target again, which the backoff waits out. The
// waits share one fence window,
// which is the only bound. When the window runs out the last refusal (MTF02
// or MTF03) is returned, which tells the client to retry. Without a catalog
// (see SetCatalog) the statement runs once.
func (e *Executor) runFenced(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
	attempt func(exec engine.IExecute, callback func(context.Context, *sqltypes.Result) error) error,
) error {
	catalog := e.catalog
	if catalog == nil {
		return attempt(e.exec, callback)
	}
	database := conn.Database()
	guard := &attemptGuard{IExecute: e.exec, callback: callback}
	tracked := guard.forward
	err := attempt(guard, tracked)
	if err == nil || !refusedBeforeRunning(err) {
		return err
	}

	start := time.Now()
	var outcome string
	defer func() {
		if e.metrics != nil {
			e.metrics.fenceWaitDuration.Record(ctx, time.Since(start).Seconds(), database, outcome)
		}
	}()
	waitCtx, cancel := context.WithTimeout(ctx, e.fenceWaitWindow)
	defer cancel()
	// waitEnded reports how a wait that ended early ends the statement.
	waitEnded := func(werr error) error {
		if ctx.Err() != nil {
			outcome = fenceOutcomeCanceled
			return mterrors.FromContext(ctx, werr)
		}
		outcome = fenceOutcomeTimeout
		return err
	}
	var delay time.Duration
	for {
		switch {
		case (state != nil && state.Pipelining()) ||
			(conn.IsInTransaction() && (state == nil || state.HasReservedConnection())):
			outcome = fenceOutcomeInTransaction
			return err
		case guard.ran:
			outcome = fenceOutcomeRan
			return err
		case guard.streamed:
			outcome = fenceOutcomeStreamed
			return err
		}
		// The refused attempt may have routed a cancel request to a reserved
		// connection (a session can hold one outside a transaction). Nothing
		// of the statement runs there during the wait, so until the next
		// attempt a cancel request ends the wait through the context.
		conn.ForwardQueryCancel(nil)
		var werr error
		if mterrors.IsErrorCode(err, mterrors.MTF03.ID) {
			e.logger.DebugContext(ctx, "statement was planned under an older catalog; waiting for a newer plan_epoch",
				"database", database, "tablegroup", guard.refusedTableGroup, "shard", guard.refusedShard, "plan_epoch", guard.refusedPlanEpoch)
			werr = catalog.WaitForPlanEpoch(waitCtx, database, guard.refusedPlanEpoch+1)
		} else {
			e.logger.DebugContext(ctx, "statement was fenced; waiting for the fence to lift or a newer plan_epoch",
				"database", database, "tablegroup", guard.refusedTableGroup, "shard", guard.refusedShard, "plan_epoch", guard.refusedPlanEpoch)
			werr = catalog.WaitForUnfenced(waitCtx, database, guard.refusedTableGroup, guard.refusedShard, guard.refusedPlanEpoch)
		}
		if werr != nil {
			return waitEnded(werr)
		}
		if delay > 0 {
			t := time.NewTimer(delay)
			select {
			case <-t.C:
			case <-waitCtx.Done():
				t.Stop()
				return waitEnded(waitCtx.Err())
			}
		}
		delay = min(max(2*delay, fenceRetryBaseDelay), fenceRetryMaxDelay)
		if err = attempt(guard, tracked); err == nil || !refusedBeforeRunning(err) {
			outcome = fenceOutcomeServed
			return err
		}
	}
}

// attemptGuard is the IExecute and callback a fenced statement's attempts run
// on. It records whether any call reached a pooler that took it (ran) and
// whether any output reached the client (streamed), the two things that make
// running the statement again unsafe. A call refused with MTF02 or MTF03 ran
// nothing; any other outcome, an error included, may have. It also records the
// target and plan_epoch of the last call so refused, which the retry waits on.
type attemptGuard struct {
	engine.IExecute
	callback func(context.Context, *sqltypes.Result) error
	ran      bool
	streamed bool

	refusedTableGroup string
	refusedShard      string
	// refusedPlanEpoch is the plan_epoch the last refused call claimed, 0
	// when it claimed none. A pooler refuses with MTF03 only a claim lower
	// than the plan_epoch it knows, so the retry waits for a snapshot past it.
	refusedPlanEpoch int64
}

func (g *attemptGuard) forward(ctx context.Context, res *sqltypes.Result) error {
	g.streamed = true
	return g.callback(ctx, res)
}

// note records the outcome of a call to tableGroup/shard that claimed
// planEpoch (0 for none). Calls on existing reserved connections, which are
// never fenced, pass no target.
func (g *attemptGuard) note(tableGroup, shard string, planEpoch int64, err error) {
	if err == nil || !refusedBeforeRunning(err) {
		g.ran = true
		return
	}
	g.refusedTableGroup, g.refusedShard, g.refusedPlanEpoch = tableGroup, shard, planEpoch
}

func (g *attemptGuard) StreamExecute(ctx context.Context, conn *server.Conn, tableGroup, shard, sql string, eagerParsePreparedStatement *query.PreparedStatement, state *handler.MultigatewayConnectionState, info engine.PlanExecInfo, keepStructured bool, callback func(context.Context, *sqltypes.Result) error) error {
	err := g.IExecute.StreamExecute(ctx, conn, tableGroup, shard, sql, eagerParsePreparedStatement, state, info, keepStructured, callback)
	g.note(tableGroup, shard, info.PlanEpoch, err)
	return err
}

func (g *attemptGuard) PortalStreamExecute(ctx context.Context, tableGroup, shard string, conn *server.Conn, state *handler.MultigatewayConnectionState, portalInfo *preparedstatement.PortalInfo, maxRows int32, includeDescribe bool, info engine.PlanExecInfo, keepStructured bool, callback func(context.Context, *sqltypes.Result) error) error {
	err := g.IExecute.PortalStreamExecute(ctx, tableGroup, shard, conn, state, portalInfo, maxRows, includeDescribe, info, keepStructured, callback)
	g.note(tableGroup, shard, info.PlanEpoch, err)
	return err
}

func (g *attemptGuard) Describe(ctx context.Context, tableGroup, shard string, conn *server.Conn, state *handler.MultigatewayConnectionState, portalInfo *preparedstatement.PortalInfo, preparedStatementInfo *preparedstatement.PreparedStatementInfo) (*query.StatementDescription, error) {
	desc, err := g.IExecute.Describe(ctx, tableGroup, shard, conn, state, portalInfo, preparedStatementInfo)
	g.note(tableGroup, shard, 0, err)
	return desc, err
}

func (g *attemptGuard) ConcludeTransaction(ctx context.Context, conn *server.Conn, state *handler.MultigatewayConnectionState, conclusion multipoolerpb.TransactionConclusion, releasePortalNames []string, releaseAllPortals, chain bool, callback func(context.Context, *sqltypes.Result) error) error {
	err := g.IExecute.ConcludeTransaction(ctx, conn, state, conclusion, releasePortalNames, releaseAllPortals, chain, callback)
	g.note("", "", 0, err)
	return err
}

func (g *attemptGuard) DiscardTempTables(ctx context.Context, conn *server.Conn, state *handler.MultigatewayConnectionState, callback func(context.Context, *sqltypes.Result) error) error {
	err := g.IExecute.DiscardTempTables(ctx, conn, state, callback)
	g.note("", "", 0, err)
	return err
}

func (g *attemptGuard) ReleaseAllReservedConnections(ctx context.Context, conn *server.Conn, state *handler.MultigatewayConnectionState, keepStickyReservations bool) error {
	err := g.IExecute.ReleaseAllReservedConnections(ctx, conn, state, keepStickyReservations)
	g.note("", "", 0, err)
	return err
}

func (g *attemptGuard) CopyInitiate(ctx context.Context, conn *server.Conn, tableGroup, shard, queryStr string, planEpoch int64, state *handler.MultigatewayConnectionState, callback func(context.Context, *sqltypes.Result) error) (int16, []int16, error) {
	format, columnFormats, err := g.IExecute.CopyInitiate(ctx, conn, tableGroup, shard, queryStr, planEpoch, state, callback)
	g.note(tableGroup, shard, planEpoch, err)
	return format, columnFormats, err
}

func (g *attemptGuard) CopySendData(ctx context.Context, conn *server.Conn, tableGroup, shard string, state *handler.MultigatewayConnectionState, data []byte) error {
	err := g.IExecute.CopySendData(ctx, conn, tableGroup, shard, state, data)
	g.note(tableGroup, shard, 0, err)
	return err
}

func (g *attemptGuard) CopyFinalize(ctx context.Context, conn *server.Conn, tableGroup, shard string, state *handler.MultigatewayConnectionState, finalData []byte, callback func(context.Context, *sqltypes.Result) error) error {
	err := g.IExecute.CopyFinalize(ctx, conn, tableGroup, shard, state, finalData, callback)
	g.note(tableGroup, shard, 0, err)
	return err
}

func (g *attemptGuard) CopyAbort(ctx context.Context, conn *server.Conn, tableGroup, shard string, state *handler.MultigatewayConnectionState) error {
	err := g.IExecute.CopyAbort(ctx, conn, tableGroup, shard, state)
	g.note(tableGroup, shard, 0, err)
	return err
}

func (g *attemptGuard) CopyOutInitiate(ctx context.Context, conn *server.Conn, tableGroup, shard, queryStr string, planEpoch int64, state *handler.MultigatewayConnectionState) (int16, []int16, []*mterrors.PgDiagnostic, error) {
	format, columnFormats, notices, err := g.IExecute.CopyOutInitiate(ctx, conn, tableGroup, shard, queryStr, planEpoch, state)
	g.note(tableGroup, shard, planEpoch, err)
	return format, columnFormats, notices, err
}

func (g *attemptGuard) CopyOutStream(ctx context.Context, conn *server.Conn, tableGroup, shard string, state *handler.MultigatewayConnectionState, onMessage func(pgClient.CopyOutMessage) error) (*sqltypes.Result, error) {
	result, err := g.IExecute.CopyOutStream(ctx, conn, tableGroup, shard, state, onMessage)
	g.note(tableGroup, shard, 0, err)
	return result, err
}

func (g *attemptGuard) StreamReplication(ctx context.Context, conn *server.Conn, tableGroup, shard string, state *handler.MultigatewayConnectionState, init *multipoolerpb.StreamReplicationInit) (queryservice.ReplicationStream, error) {
	stream, err := g.IExecute.StreamReplication(ctx, conn, tableGroup, shard, state, init)
	g.note(tableGroup, shard, 0, err)
	return stream, err
}

var _ engine.IExecute = (*attemptGuard)(nil)
