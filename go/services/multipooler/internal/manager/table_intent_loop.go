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
	"fmt"
	"time"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// The sharded table intent loop.
//
// A gateway writes an intent when a client's transaction creates or drops a
// sharded table, and removes it when the transaction ends: it commits the
// intent or aborts it, once (sharded_table_ops.go). An intent whose
// transaction ended without either, because the gateway died, the client's
// connection to the shard broke, or the call failed, would hold the table's
// name and its tablegroup forever. The loop below runs on the catalog primary
// and deletes those.
//
// It does not ask the gateway, which may be gone. The intent names the
// transaction as the shard knows it: the shard, the transaction's id there,
// and when it began there. Every pass asks the primary of each shard that has
// intents what became of their transactions (GetTransactionStatus), and
// decides each intent from the answer alone (decideTableIntent):
//
//   - in progress: a session on the shard is running the transaction. The
//     intent stays.
//   - aborted, never started, or the id is another transaction's now: the
//     transaction did not commit, so the statement's table was never
//     created, or never dropped. The intent is deleted. The last two are
//     what a transaction leaves when the PostgreSQL it ran on stops before
//     anything it wrote reached disk or a standby.
//   - committed, or ended so long ago that PostgreSQL no longer keeps how:
//     the gateway is about to commit the intent, or it never will, and then
//     the shards have a table the catalog lacks, or lack one it has. The loop
//     cannot repair that and does not guess: the intent stays, and once it
//     has stayed for tableIntentCommitGrace an error is logged and it is
//     counted as unresolved. Committing an intent is the gateway's part, and
//     two-phase commit is what closes the window.
//   - anything else, or no answer: the next pass asks again.
//
// The answer is the shard's only if it comes from the shard's primary. A
// deposed primary that has not learned of its successor still answers, and
// would say of a transaction that began after it was deposed that it never
// started. So the intent records the consensus rule the shard was served
// under when its transaction began, and an answer from a pooler that is
// primary under an older rule is discarded.
//
// The rule is no more than that guard. It cannot say whether a transaction
// is still the one the intent names: it changes whenever the shard's cohort
// or durability policy does, with the primary and every open transaction in
// place, and it does not change when the primary's PostgreSQL crashes and
// restarts, which ends every transaction. Nor can the start time of that
// PostgreSQL, which a restart after a crash leaves as it was. What tells the
// transaction is its own start time, which the shard compares with that of
// the session that has the id.
//
// Like the tablegroup loop (tablegroup_loop.go), a pass derives its decisions
// from the catalog and the shards, and so resumes after a failover or restart
// by running again; what it keeps between passes only delays a report. Every
// delete goes through catalogStore.write. The pass reads the intents as the
// tablegroup loop reads its operations, without waiting for them to be
// durable: what it read leaves this pooler only as the transactions it asks
// about, and all it does with the answers is that write.

const (
	// tableIntentInterval is the pass interval. A pass with no intent is one
	// query over an empty table. An intent that outlives its transaction
	// keeps a name and a tablegroup held, which nothing waits for: a few
	// seconds is soon enough.
	tableIntentInterval = 5 * time.Second
	// tableIntentStatusTimeout bounds finding a shard's primary and asking
	// it, so one shard that does not answer does not hold up the others for
	// longer.
	tableIntentStatusTimeout = 5 * time.Second
)

// tableIntentCommitGrace is how long an intent whose transaction has
// committed may stay before it is reported. A gateway commits the shards and
// then the intents, so every intent that commits is seen like this for a
// moment; one that stays this long was left behind. A variable so that tests
// can shorten it.
var tableIntentCommitGrace = 30 * time.Second

// listTableIntentsSQL reads every intent with the shard its transaction is on
// and that shard's registered primary, if it has one.
const listTableIntentsSQL = "SELECT i.intent_id, i.kind, i.schema_name, i.table_name, " +
	"i.shard_id, i.xact_id, i.xact_start_usec, i.coordinator_term, i.leader_subterm, " +
	"t.tablegroup_id, t.name, s.shard_name, " +
	"coalesce(p.pooler_id, ''), coalesce(p.coordinator_term, 0), coalesce(p.leader_subterm, 0) " +
	"FROM multigres.table_intent i " +
	"JOIN multigres.shard s ON s.shard_id = i.shard_id " +
	"JOIN multigres.tablegroup t ON t.tablegroup_id = s.tablegroup_id " +
	"LEFT JOIN multigres.shard_primary p ON p.shard_id = i.shard_id " +
	"ORDER BY i.shard_id, i.intent_id"

// pendingIntent is an intent as the loop reads it: what it is for, its
// transaction, and the rule that transaction's shard was served under.
type pendingIntent struct {
	id     int64
	kind   string
	schema string
	table  string
	txn    intentTransaction
	rule   *clustermetadatapb.RuleNumber
}

// intentShard is a shard with intents: the shard, its registered primary
// (zero when it has none), and the intents of the transactions on it.
type intentShard struct {
	tableGroupID int64
	tableGroup   string
	shard        string
	registration shardRegistration
	intents      []pendingIntent
}

// intentVerdict is what a pass decides about an intent.
type intentVerdict int

const (
	// intentUnchecked: the shard gave no answer the loop can use. The intent
	// stays, and the next pass asks again.
	intentUnchecked intentVerdict = iota
	// intentOpen: the transaction is in progress.
	intentOpen
	// intentOrphaned: the transaction ended without committing. The intent
	// is deleted.
	intentOrphaned
	// intentTransactionEnded: the transaction ended and may have committed. The intent
	// stays: its gateway is committing it, or left it behind.
	intentTransactionEnded
)

// decideTableIntent decides an intent from its shard's answer: the rule the
// answering pooler is primary under, and what it says became of the intent's
// transaction. It also says why, for the log. See the file comment.
func decideTableIntent(intent pendingIntent, rule *clustermetadatapb.RuleNumber, status multipoolermanagerdatapb.TransactionStatus) (intentVerdict, string) {
	if rule == nil || commonconsensus.CompareRuleNumbers(rule, intent.rule) < 0 {
		return intentUnchecked, "the pooler that answered is primary under an older rule than the transaction began under"
	}
	switch status {
	case multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_IN_PROGRESS:
		return intentOpen, "its transaction is in progress"
	case multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_ABORTED:
		return intentOrphaned, "its transaction rolled back"
	case multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_NOT_STARTED:
		return intentOrphaned, "the shard has no transaction of its id: the PostgreSQL its transaction ran on stopped, and nothing of the transaction outlived it"
	case multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_ID_REUSED:
		return intentOrphaned, "its transaction's id is another transaction's now: the PostgreSQL its transaction ran on stopped, and nothing of the transaction outlived it"
	case multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_COMMITTED:
		return intentTransactionEnded, "its transaction committed"
	case multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_FORGOTTEN:
		return intentTransactionEnded, "its transaction ended, and the shard no longer keeps whether it committed"
	case multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_UNKNOWN:
		return intentUnchecked, "the shard could not tell what has its transaction's id"
	}
	return intentUnchecked, fmt.Sprintf("the shard answered with status %s", status)
}

// tableIntentCounts is how many intents a pass found in each state.
type tableIntentCounts struct {
	// open: the transaction is in progress.
	open int
	// committing: the transaction has ended and may have committed, within
	// tableIntentCommitGrace.
	committing int
	// unresolved: the same, for longer.
	unresolved int
	// unchecked: the shard gave no answer the pass could use.
	unchecked int
}

// endedIntents remembers, between the passes of one loop, the intents whose
// transaction has ended and may have committed: since when each has been
// seen so, and whether it has been reported. A pass that could not decide
// such an intent, because its shard gave no answer it could use, leaves what
// is remembered of it as it is: the intent is not counted from the start
// again, or reported a second time, once the shard answers. A loop that
// starts has seen none, so a catalog primary that takes over reports an
// intent left behind one grace period later than the one before it would
// have.
type endedIntents struct {
	since    map[int64]time.Time
	reported map[int64]struct{}
}

// seen records that a pass at now found the intent ended, and says whether
// it has been so for longer than the grace period, and whether this is the
// first pass to find that.
func (e *endedIntents) seen(id int64, now time.Time) (unresolved, report bool) {
	if e.since == nil {
		e.since = make(map[int64]time.Time)
		e.reported = make(map[int64]struct{})
	}
	first, known := e.since[id]
	if !known {
		first = now
		e.since[id] = now
	}
	if now.Sub(first) < tableIntentCommitGrace {
		return false, false
	}
	_, reported := e.reported[id]
	e.reported[id] = struct{}{}
	return true, !reported
}

// keep forgets every intent that is not among ids: the ones the pass that
// just ran found ended, and the ones it could not decide.
func (e *endedIntents) keep(ids map[int64]struct{}) {
	for id := range e.since {
		if _, still := ids[id]; !still {
			delete(e.since, id)
			delete(e.reported, id)
		}
	}
}

// runTableIntents runs a pass immediately and then every tableIntentInterval
// until ctx is cancelled. A pass that could not run, or could not ask some
// shard, is logged when the failure starts, changes and ends, not on every
// pass.
func (pm *MultipoolerManager) runTableIntents(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	var lastErr string
	ended := &endedIntents{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		err := pm.tableIntentsPass(ctx, ended)
		switch msg := errString(err); {
		case msg != "" && msg != lastErr:
			pm.logger.WarnContext(ctx, "sharded table intents pass failed", "error", err)
		case msg == "" && lastErr != "":
			pm.logger.InfoContext(ctx, "sharded table intents pass succeeded again")
		}
		lastErr = errString(err)
		timer.Reset(tableIntentInterval)
	}
}

// tableIntentsPass runs one pass if this pooler is the catalog primary, and
// publishes what it found. A pooler that is not publishes nothing: the counts
// are the primary's to report.
func (pm *MultipoolerManager) tableIntentsPass(ctx context.Context, ended *endedIntents) error {
	if pm.stateManager == nil || pm.stateManager.RoutingRole() != clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY {
		pm.metrics.setTableIntents(nil)
		return nil
	}
	counts, err := pm.reconcileTableIntents(ctx, ended)
	if counts != nil {
		pm.metrics.setTableIntents(counts)
	}
	return err
}

// reconcileTableIntents is one pass: it reads the intents, asks each shard
// that has some what became of their transactions, deletes the intents whose
// transaction did not commit, and reports the ones whose transaction ended
// some other way and that have stayed. It returns how many intents remain in
// each state, nil when the intents could not be read, and the errors that
// kept it from deciding some. A shard that cannot be asked leaves its intents
// for the next pass and does not stop the pass for the others.
func (pm *MultipoolerManager) reconcileTableIntents(ctx context.Context, ended *endedIntents) (*tableIntentCounts, error) {
	shards, err := pm.listTableIntents(ctx)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	counts := &tableIntentCounts{}
	// The intents whose place in ended is kept: the ones found ended, and
	// the ones this pass could not decide.
	remembered := make(map[int64]struct{})
	var orphaned []pendingIntent
	var reasons []string
	var errs []error
	for _, sh := range shards {
		resp, err := pm.shardTransactionStatus(ctx, sh)
		if err != nil {
			counts.unchecked += len(sh.intents)
			for _, intent := range sh.intents {
				remembered[intent.id] = struct{}{}
			}
			errs = append(errs, fmt.Errorf("shard %s of tablegroup %s: %w", sh.shard, sh.tableGroup, err))
			continue
		}
		for i, intent := range sh.intents {
			verdict, why := decideTableIntent(intent, resp.GetConsensusRule(), resp.GetStatuses()[i])
			switch verdict {
			case intentOpen:
				counts.open++
			case intentOrphaned:
				orphaned = append(orphaned, intent)
				reasons = append(reasons, why)
			case intentTransactionEnded:
				remembered[intent.id] = struct{}{}
				unresolved, report := ended.seen(intent.id, now)
				if !unresolved {
					counts.committing++
					continue
				}
				counts.unresolved++
				if report {
					// The shards and the catalog disagree about a table,
					// and nothing here can tell which is right.
					pm.logger.ErrorContext(ctx, "a sharded table intent was left behind by a transaction that may have committed: "+
						"the shards and the catalog may disagree about the table, and the intent keeps its name and tablegroup held until it is removed",
						"intent_id", intent.id, "kind", intent.kind, "schema", intent.schema, "table", intent.table,
						"tablegroup", sh.tableGroup, "shard", sh.shard, "xact_id", intent.txn.xactID, "reason", why)
				}
			default:
				counts.unchecked++
				remembered[intent.id] = struct{}{}
				errs = append(errs, fmt.Errorf("shard %s of tablegroup %s: %s", sh.shard, sh.tableGroup, why))
			}
		}
	}
	ended.keep(remembered)
	if len(orphaned) > 0 {
		if err := pm.deleteOrphanedIntents(ctx, orphaned, reasons); err != nil {
			if !isRoleMismatch(err) {
				errs = append(errs, err)
			}
			// They are still there: the next pass decides them again.
			counts.unchecked += len(orphaned)
		}
	}
	return counts, errors.Join(errs...)
}

// listTableIntents returns the shards that have intents, with their intents,
// in shard order. A row that cannot be read is logged and left out.
func (pm *MultipoolerManager) listTableIntents(ctx context.Context) ([]*intentShard, error) {
	qs, err := pm.catalogQueryService()
	if err != nil {
		return nil, err
	}
	execCtx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()
	res, err := qs.QueryAdminArgs(execCtx, listTableIntentsSQL)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to list the sharded table intents")
	}
	var shards []*intentShard
	for _, row := range res.Rows {
		intent := pendingIntent{rule: &clustermetadatapb.RuleNumber{}}
		sh := &intentShard{}
		var registered clustermetadatapb.RuleNumber
		if err := executor.ScanRow(row, &intent.id, &intent.kind, &intent.schema, &intent.table,
			&intent.txn.shardID, &intent.txn.xactID, &intent.txn.xactStartUsec,
			&intent.rule.CoordinatorTerm, &intent.rule.LeaderSubterm,
			&sh.tableGroupID, &sh.tableGroup, &sh.shard,
			&sh.registration.poolerID, &registered.CoordinatorTerm, &registered.LeaderSubterm); err != nil {
			pm.logger.WarnContext(ctx, "skipping unreadable sharded table intent", "error", err)
			continue
		}
		if sh.registration.poolerID != "" {
			sh.registration.rule = &registered
		}
		// Rows come in shard order, so a shard's intents are together.
		if n := len(shards); n > 0 && shards[n-1].intents[0].txn.shardID == intent.txn.shardID {
			sh = shards[n-1]
		} else {
			shards = append(shards, sh)
		}
		sh.intents = append(sh.intents, intent)
	}
	return shards, nil
}

// shardTransactionStatus asks the primary of sh what became of the
// transactions of its intents. The pooler to ask is picked as a fence picks
// the one to refresh (fenceNudgeTarget): the routing primary the topology
// names, if it advertises the shard's registered rule or a newer one, and
// otherwise the registered pooler, which the topology has not caught up
// with. The pick only has to find a pooler worth asking: whether its answer
// is the shard's is decided from the rule the answer carries
// (decideTableIntent).
func (pm *MultipoolerManager) shardTransactionStatus(ctx context.Context, sh *intentShard) (*multipoolermanagerdatapb.GetTransactionStatusResponse, error) {
	if pm.config.ManagerClient == nil {
		return nil, mterrors.New(mtrpcpb.Code_UNAVAILABLE, "this pooler has no client to reach the shard's primary with")
	}
	ctx, cancel := context.WithTimeout(ctx, tableIntentStatusTimeout)
	defer cancel()
	// A cell that cannot be read still leaves the records of the others,
	// which may be enough when the shard has a registration.
	poolers, listErr := commonconsensus.ShardPoolers(ctx, pm.topoClient, &clustermetadatapb.ShardRef{
		Database: pm.record.ShardRef().GetDatabase(), TableGroup: sh.tableGroup, Shard: sh.shard,
	})
	target := fenceNudgeTarget(poolers, listErr == nil, sh.registration)
	switch {
	case target == nil && listErr != nil:
		return nil, listErr
	case target == nil:
		return nil, mterrors.New(mtrpcpb.Code_UNAVAILABLE, "no routing primary is registered")
	}
	req := &multipoolermanagerdatapb.GetTransactionStatusRequest{
		TablegroupId: sh.tableGroupID, Tablegroup: sh.tableGroup, Shard: sh.shard,
		Transactions: make([]*multipoolermanagerdatapb.TransactionRef, len(sh.intents)),
	}
	for i, intent := range sh.intents {
		req.Transactions[i] = &multipoolermanagerdatapb.TransactionRef{XactId: intent.txn.xactID, XactStartUsec: intent.txn.xactStartUsec}
	}
	resp, err := pm.config.ManagerClient.GetTransactionStatus(ctx, target, req)
	if err != nil {
		return nil, mterrors.Wrapf(mterrors.FromGRPC(err), "pooler %s", topoclient.ComponentIDString(target.GetId()))
	}
	if len(resp.GetStatuses()) != len(sh.intents) {
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "pooler %s answered with %d statuses for %d transactions",
			topoclient.ComponentIDString(target.GetId()), len(resp.GetStatuses()), len(sh.intents))
	}
	return resp, nil
}

// deleteOrphanedIntents deletes intents in one catalog write. An intent a
// gateway removed since the pass read it is already gone, which is the same
// outcome. reasons has, for each intent, why it is deleted.
//
// Deleting a drop intent also deletes the create intent that replaces it
// (replaces_intent_id is ON DELETE CASCADE). In one tablegroup the two name
// the same transaction and are decided alike. Across tablegroups they name
// the transaction on different shards, and until two-phase commit those can
// end differently: the create intent of a transaction that committed on its
// shard is then deleted here without being reported. See "What is not
// covered" in docs/sharding/tablegroup-operations.md.
//
// An intent that went with another is not logged or counted below: its own
// delete finds no row, as it does for one a gateway removed.
func (pm *MultipoolerManager) deleteOrphanedIntents(ctx context.Context, intents []pendingIntent, reasons []string) error {
	deleted := make([]bool, len(intents))
	_, err := pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		wrote := false
		for i, intent := range intents {
			res, err := tx.QueryArgs(ctx, deleteTableIntentSQL, intent.id)
			if err != nil {
				return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to delete the sharded table intent")
			}
			deleted[i] = len(res.Rows) > 0
			wrote = wrote || deleted[i]
		}
		if !wrote {
			return catalogNothingWritten, nil // a gateway removed them since the pass read them
		}
		return catalogNoSnapshotChange, nil
	})
	if err != nil {
		return err
	}
	n := 0
	for i, intent := range intents {
		if !deleted[i] {
			continue
		}
		n++
		pm.logger.InfoContext(ctx, "deleted the sharded table intent of a transaction that did not commit",
			"intent_id", intent.id, "kind", intent.kind, "schema", intent.schema, "table", intent.table,
			"xact_id", intent.txn.xactID, "reason", reasons[i])
	}
	pm.metrics.recordTableIntentsDeleted(ctx, n)
	return nil
}
