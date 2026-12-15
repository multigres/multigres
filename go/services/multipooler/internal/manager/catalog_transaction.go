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
	"sync"
	"time"

	"github.com/google/uuid"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// A held catalog transaction is a catalog write that stays open across RPCs.
//
// writeCatalog (routing_snapshot.go) begins, writes and commits inside one
// call. A sharded CREATE TABLE or DROP TABLE cannot: the statement runs in the
// client's transaction, which also holds the table on every shard of its
// tablegroup, and the catalog row has to commit or roll back with them. So the
// catalog is one more participant of that transaction. The gateway writes
// through RegisterShardedTable and UnregisterShardedTable, each of which runs
// a catalogWriter in the held transaction, and ends it with
// ConcludeCatalogTransaction when the client commits or rolls back.
//
// A held transaction follows writeCatalog's protocol, spread over those calls:
// it takes the catalog_state lock when it opens, before any writer runs;
// committing validates the snapshot it would leave, advances the versions once
// and publishes them. Because the lock is held until the transaction ends, no
// other catalog write proceeds meanwhile. That is deliberate: a tablegroup
// cannot be dropped, and its shards cannot change, under a statement that is
// creating a table in it.
//
// The cost is that an open transaction blocks every other catalog writer,
// each of which gives up after tableGroupOpTimeout. Three things bound it:
//
//   - At most one transaction is held at a time. A second one waits in Go for
//     the first to end, without taking an admin connection, and gives up after
//     tableGroupOpTimeout.
//   - Any error in a writer rolls the transaction back and closes it at once:
//     the client's transaction has failed and can only roll back.
//   - A transaction nobody concludes, because its gateway died or its client
//     sits idle in the transaction, is rolled back after catalogTxMaxAge.
//
// Commit is not atomic with the shards: the gateway commits them first and the
// catalog last. PREPARE narrows what can go wrong in between to a crash of
// this pooler or of the gateway; atomicity proper belongs to two-phase commit.

// catalogTxMaxAge is how long a held catalog transaction may stay open before
// it is rolled back. It bounds how long a client that stops, or a gateway
// that dies, can keep every other catalog write waiting. A variable so that
// tests can shorten it.
var catalogTxMaxAge = 2 * time.Minute

// catalogTxCommitGrace is the least time a prepared transaction is kept open:
// long enough for the gateway to commit the shards and come back to commit
// the catalog.
var catalogTxCommitGrace = 30 * time.Second

// heldCatalogTx is one held catalog transaction.
type heldCatalogTx struct {
	id string
	// released is closed when the transaction has ended, which frees the slot
	// for the next one.
	released chan struct{}

	// mu serializes every use of the transaction: writers, conclusion and
	// expiry. It guards the fields below.
	mu sync.Mutex
	// tx is nil until the transaction has begun and again once it has ended.
	tx executor.InternalTx
	// rule is the consensus rule this pooler was the catalog primary under
	// when the transaction began; its versions are published under it.
	rule *clustermetadatapb.RuleNumber
	// current is the versions the catalog_state lock read.
	current catalogVersions
	// change is the strongest change any writer reported.
	change catalogChange
	// deadline is when expire rolls the transaction back.
	deadline time.Time
	timer    *time.Timer
}

// catalogTxSlot holds the one held catalog transaction of a pooler. Its zero
// value is ready to use.
type catalogTxSlot struct {
	mu   sync.Mutex
	held *heldCatalogTx
}

// claim waits until no transaction is held and installs a new, unbegun one.
// It returns the transaction with its mu held, so that nothing else can use
// it, or end it, before it has begun.
func (s *catalogTxSlot) claim(ctx context.Context) (*heldCatalogTx, error) {
	for {
		s.mu.Lock()
		if s.held == nil {
			held := &heldCatalogTx{id: uuid.NewString(), released: make(chan struct{})}
			held.mu.Lock()
			s.held = held
			s.mu.Unlock()
			return held, nil
		}
		released := s.held.released
		s.mu.Unlock()
		select {
		case <-released:
		case <-ctx.Done():
			return nil, mterrors.Errorf(mtrpcpb.Code_ABORTED,
				"another transaction is changing the sharding catalog; retry once it has ended")
		}
	}
}

// find returns the held transaction with the given id, or nil.
func (s *catalogTxSlot) find(id string) *heldCatalogTx {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held != nil && s.held.id == id {
		return s.held
	}
	return nil
}

// release frees the slot if held still has it.
func (s *catalogTxSlot) release(held *heldCatalogTx) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held == held {
		s.held = nil
		close(held.released)
	}
}

// errCatalogTxNotOpen is the error for a catalog transaction id this pooler
// does not hold. ABORTED tells the gateway that the client's transaction
// cannot commit.
func errCatalogTxNotOpen(id string) error {
	return mterrors.Errorf(mtrpcpb.Code_ABORTED,
		"catalog transaction %s is not open on this pooler: it was rolled back, it expired after %s, or the catalog primary changed",
		id, catalogTxMaxAge)
}

// writeHeldCatalog runs write in the held catalog transaction id, opening one
// when id is empty, and returns the transaction's id. write runs under the
// catalog_state lock, as writeCatalog's writers do, and reports what it
// changed; nothing commits until the transaction is concluded. An error from
// write, or from anything else here, rolls the whole transaction back and
// closes it.
func (pm *MultipoolerManager) writeHeldCatalog(ctx context.Context, id string, write catalogWriter) (string, error) {
	if err := pm.checkTableGroupWriter(ctx); err != nil {
		return "", err
	}
	execCtx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()

	var held *heldCatalogTx
	if id == "" {
		var err error
		if held, err = pm.openHeldCatalogTx(execCtx); err != nil {
			return "", err
		}
	} else {
		if held = pm.heldCatalog.find(id); held == nil {
			return "", errCatalogTxNotOpen(id)
		}
		held.mu.Lock()
		if held.tx == nil {
			held.mu.Unlock()
			return "", errCatalogTxNotOpen(id)
		}
	}
	defer held.mu.Unlock()

	change, err := write(execCtx, held.tx, held.current, held.current.routingVersion+1)
	if err != nil {
		pm.endHeldCatalogTxLocked(ctx, held)
		return "", err
	}
	held.change = max(held.change, change)
	return held.id, nil
}

// openHeldCatalogTx claims the slot, begins a catalog transaction on the admin
// pool and takes the catalog_state lock. ctx bounds all three. It returns the
// transaction with its mu held.
func (pm *MultipoolerManager) openHeldCatalogTx(ctx context.Context) (*heldCatalogTx, error) {
	// The versions are published under the rule this pooler is the primary
	// under when the transaction begins; committing checks that it still is.
	rule, err := pm.catalogPrimaryRule(ctx)
	if err != nil {
		return nil, mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}
	qs, err := pm.catalogQueryService()
	if err != nil {
		return nil, err
	}
	held, err := pm.heldCatalog.claim(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := qs.BeginAdmin(ctx)
	if err != nil {
		pm.endHeldCatalogTxLocked(ctx, held)
		held.mu.Unlock()
		return nil, mterrors.Wrap(err, "failed to begin catalog transaction")
	}
	held.tx = tx
	current, err := lockCatalogState(ctx, tx)
	if err != nil {
		pm.endHeldCatalogTxLocked(ctx, held)
		held.mu.Unlock()
		return nil, err
	}
	held.rule = rule
	held.current = current
	held.deadline = time.Now().Add(catalogTxMaxAge)
	held.timer = time.AfterFunc(catalogTxMaxAge, func() { pm.expireHeldCatalogTx(held) })
	pm.logger.InfoContext(ctx, "opened a held catalog transaction", "catalog_transaction_id", held.id)
	return held, nil
}

// endHeldCatalogTxLocked rolls the transaction back if it is still open and
// frees the slot. held.mu is held. A transaction that has committed is ended
// the same way: Rollback is a no-op on it.
func (pm *MultipoolerManager) endHeldCatalogTxLocked(ctx context.Context, held *heldCatalogTx) {
	if held.timer != nil {
		held.timer.Stop()
	}
	if held.tx != nil {
		// The caller's context may be the reason the transaction is ending.
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tableGroupOpTimeout)
		if err := held.tx.Rollback(rollbackCtx); err != nil {
			pm.logger.WarnContext(ctx, "failed to roll back a held catalog transaction",
				"catalog_transaction_id", held.id, "error", err)
		}
		cancel()
		held.tx = nil
	}
	pm.heldCatalog.release(held)
}

// expireHeldCatalogTx rolls back a transaction that reached its deadline.
func (pm *MultipoolerManager) expireHeldCatalogTx(held *heldCatalogTx) {
	ctx := telemetry.WithTask(pm.shutdownCtx, "catalog-transaction-expiry")
	held.mu.Lock()
	defer held.mu.Unlock()
	if held.tx == nil {
		return
	}
	// Prepare may have moved the deadline after this timer was set.
	if wait := time.Until(held.deadline); wait > 0 {
		held.timer.Reset(wait)
		return
	}
	pm.logger.WarnContext(ctx, "rolling back a held catalog transaction that was not concluded in time",
		"catalog_transaction_id", held.id, "max_age", catalogTxMaxAge)
	pm.endHeldCatalogTxLocked(ctx, held)
}

// ConcludeCatalogTransaction prepares, commits or rolls back a held catalog
// transaction. See the RPC's proto comment.
func (pm *MultipoolerManager) ConcludeCatalogTransaction(ctx context.Context, req *multipoolermanagerdatapb.ConcludeCatalogTransactionRequest) (*multipoolermanagerdatapb.ConcludeCatalogTransactionResponse, error) {
	id := req.GetCatalogTransactionId()
	if id == "" {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a catalog transaction id is required")
	}
	action := req.GetAction()
	switch action {
	case multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_PREPARE,
		multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_COMMIT,
		multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_ROLLBACK:
	default:
		return nil, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "unknown catalog transaction action %s", action)
	}
	rollback := action == multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_ROLLBACK

	held := pm.heldCatalog.find(id)
	if held == nil {
		if rollback {
			return &multipoolermanagerdatapb.ConcludeCatalogTransactionResponse{}, nil
		}
		return nil, errCatalogTxNotOpen(id)
	}
	held.mu.Lock()
	defer held.mu.Unlock()
	if held.tx == nil {
		if rollback {
			return &multipoolermanagerdatapb.ConcludeCatalogTransactionResponse{}, nil
		}
		return nil, errCatalogTxNotOpen(id)
	}
	if rollback {
		pm.endHeldCatalogTxLocked(ctx, held)
		pm.logger.InfoContext(ctx, "rolled back a held catalog transaction", "catalog_transaction_id", id)
		return &multipoolermanagerdatapb.ConcludeCatalogTransactionResponse{}, nil
	}

	execCtx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()
	// A pooler that lost the primary since the transaction began must not
	// commit it: a commit cannot succeed across a demotion, which makes
	// postgres read-only, but one after a later promotion would publish the
	// versions under the wrong rule.
	rule, err := pm.catalogPrimaryRule(execCtx)
	if err == nil && commonconsensus.CompareRuleNumbers(rule, held.rule) != 0 {
		err = mterrors.New(mtrpcpb.Code_UNAVAILABLE, "the catalog primary changed while the catalog transaction was open")
	}
	if err != nil {
		pm.endHeldCatalogTxLocked(ctx, held)
		return nil, mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}

	if action == multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_PREPARE {
		if held.change != catalogNoSnapshotChange {
			if err := validateCatalogWrite(execCtx, held.tx); err != nil {
				pm.endHeldCatalogTxLocked(ctx, held)
				return nil, err
			}
		}
		if grace := time.Now().Add(catalogTxCommitGrace); grace.After(held.deadline) {
			held.deadline = grace
			held.timer.Reset(catalogTxCommitGrace)
		}
		return &multipoolermanagerdatapb.ConcludeCatalogTransactionResponse{}, nil
	}

	versions, err := pm.commitHeldCatalogTxLocked(execCtx, held)
	// Whether or not the commit succeeded, the transaction is over.
	pm.endHeldCatalogTxLocked(ctx, held)
	if err != nil {
		return nil, err
	}
	pm.logger.InfoContext(ctx, "committed a held catalog transaction",
		"catalog_transaction_id", id, "routing_version", versions.routingVersion)
	return &multipoolermanagerdatapb.ConcludeCatalogTransactionResponse{
		RoutingVersion: versions.routingVersion,
		ConsensusRule:  held.rule,
	}, nil
}

// commitHeldCatalogTxLocked commits the transaction as writeCatalog commits a
// write: a change to the snapshot is validated, advances the versions once
// and is published. held.mu is held.
func (pm *MultipoolerManager) commitHeldCatalogTxLocked(ctx context.Context, held *heldCatalogTx) (catalogVersions, error) {
	if held.change == catalogNoSnapshotChange {
		if err := held.tx.Commit(ctx); err != nil {
			return catalogVersions{}, mterrors.Wrap(err, "failed to commit catalog transaction")
		}
		return held.current, nil
	}
	if err := validateCatalogWrite(ctx, held.tx); err != nil {
		return catalogVersions{}, err
	}
	versions, err := advanceCatalogVersions(ctx, held.tx, held.change == catalogInvalidatesPlans)
	if err != nil {
		return catalogVersions{}, err
	}
	if next := held.current.routingVersion + 1; versions.routingVersion != next {
		return catalogVersions{}, mterrors.Errorf(mtrpcpb.Code_INTERNAL,
			"catalog routing_version advanced to %d, not the %d the writers were given", versions.routingVersion, next)
	}
	if err := held.tx.Commit(ctx); err != nil {
		return catalogVersions{}, mterrors.Wrap(err, "failed to commit catalog transaction")
	}
	pm.publishCatalogWrite(held.rule, versions)
	return versions, nil
}

// rollbackHeldCatalogTx rolls back whatever catalog transaction is held, when
// the manager closes. The caller holds pm.mu, which a call that is using the
// transaction may be waiting for, so a transaction in use is left alone: its
// call fails once the admin pool closes, and that ends it.
func (pm *MultipoolerManager) rollbackHeldCatalogTx(ctx context.Context) {
	pm.heldCatalog.mu.Lock()
	held := pm.heldCatalog.held
	pm.heldCatalog.mu.Unlock()
	if held == nil || !held.mu.TryLock() {
		return
	}
	defer held.mu.Unlock()
	pm.endHeldCatalogTxLocked(ctx, held)
}
