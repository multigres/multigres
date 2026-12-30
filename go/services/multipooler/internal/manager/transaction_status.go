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
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// transactionStatusTimeout bounds the queries of GetTransactionStatus.
const transactionStatusTimeout = 5 * time.Second

// transactionHoldersSQL finds, for the transaction ids of $1, a
// comma-separated list, what has each of them now: a row with the id's
// position in the list for every session whose transaction has the id, with
// when that transaction began, and for every prepared transaction that has
// it. An id nothing has gets no row. A session that has the id and shows no
// start time, as one does with track_activities off, gets a row with
// unknownXactStart: it is there, and cannot be told from the transaction
// asked about. pg_stat_activity and pg_prepared_xacts show a transaction's
// 32-bit id, hence the cast: two transactions whose 64-bit ids differ by a
// multiple of 2^32 cannot both be in progress.
//
// The start time is computed as the gateway computed the one it is compared
// with (shardingcatalog.ShardTransactionSQL), over the same timestamp:
// pg_stat_activity.xact_start is transaction_timestamp() of the session's
// transaction.
var transactionHoldersSQL = "SELECT x.ord, coalesce(" + shardingcatalog.XactStartUsecExpr("a.xact_start") + ", 0), false " +
	"FROM unnest(string_to_array($1, ',')) WITH ORDINALITY AS x (id, ord) " +
	"JOIN pg_stat_activity a ON a.backend_xid = x.id::xid8::xid " +
	"UNION ALL SELECT x.ord, 0, true " +
	"FROM unnest(string_to_array($1, ',')) WITH ORDINALITY AS x (id, ord) " +
	"JOIN pg_prepared_xacts p ON p.transaction = x.id::xid8::xid"

// transactionStatusSQL reads how each transaction id of $1, a comma-separated
// list, ended, in the list's order. pg_xact_status raises an error for an id
// PostgreSQL has not given out, and nothing tells whether it has: the
// snapshot's xmax is one past the highest id that has ended, so an id at or
// above it is one of a transaction in progress or one not given out yet,
// which are told apart by whether something has the id
// (transactionHoldersSQL). pg_xact_status returns NULL for a transaction
// that ended so long ago that its status was discarded.
//
// A shard forgets how a transaction ended once vacuum has frozen past its
// id, and an intent whose transaction is forgotten can only be reported,
// not decided. A design that manages the vacuum horizon across shards
// (distributed vacuum) could keep those ids decidable by holding the
// horizon at the oldest transaction an intent names. Whether a leftover
// intent may hold vacuum back is for that design to weigh: today it
// cannot, and the intent is kept and reported instead.
const transactionStatusSQL = "SELECT CASE WHEN x.id::xid8 >= pg_snapshot_xmax(pg_current_snapshot()) THEN '" + xactNotEnded + "' " +
	"ELSE coalesce(pg_xact_status(x.id::xid8), '" + xactForgotten + "') END " +
	"FROM unnest(string_to_array($1, ',')) WITH ORDINALITY AS x (id, ord) ORDER BY x.ord"

// What transactionStatusSQL returns for an id: the three answers of
// pg_xact_status, and one each for an id it has no answer for.
const (
	xactInProgress = "in progress"
	xactCommitted  = "committed"
	xactAborted    = "aborted"
	xactForgotten  = "forgotten"
	xactNotEnded   = "not ended"
)

// unknownXactStart is the start time transactionHoldersSQL gives a session
// that shows none. No transaction asked about has it: a TransactionRef's
// start time is positive.
const unknownXactStart = 0

// xactHolders is what has a transaction id: when the transaction of each
// session that has it began (unknownXactStart for one that does not show
// it), and whether a prepared transaction has it.
type xactHolders struct {
	sessionStarts []int64
	prepared      bool
}

// resolveTransactionStatus says what became of the transaction that had an
// id and began at startUsec, from what has the id now and how
// transactionStatusSQL says the id ended. The holders must have been read
// before the status: a transaction that is found running is in progress
// whatever the status read later says, and one that is not found running
// had ended, or had never run on this PostgreSQL, by the time the status was
// read.
func resolveTransactionStatus(startUsec int64, holders xactHolders, status string) (multipoolermanagerdatapb.TransactionStatus, error) {
	switch {
	case slices.Contains(holders.sessionStarts, startUsec):
		return multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_IN_PROGRESS, nil
	case holders.prepared, slices.Contains(holders.sessionStarts, unknownXactStart):
		// Something has the id that cannot be told from the transaction
		// asked about: a prepared transaction has no session and no start
		// time, and a session may not show its own. Saying that the
		// transaction is gone would be a guess.
		return multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_UNKNOWN, nil
	}
	switch status {
	case xactCommitted:
		return multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_COMMITTED, nil
	case xactAborted:
		return multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_ABORTED, nil
	case xactForgotten:
		return multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_FORGOTTEN, nil
	case xactInProgress, xactNotEnded:
		if len(holders.sessionStarts) > 0 {
			// Another transaction has the id.
			return multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_ID_REUSED, nil
		}
		if status == xactNotEnded {
			// Nothing had the id, and no transaction of it has ended.
			return multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_NOT_STARTED, nil
		}
		// In progress with nothing found to have it: a transaction that
		// began, or ended, between the two reads.
		return multipoolermanagerdatapb.TransactionStatus_TRANSACTION_STATUS_UNKNOWN, nil
	}
	return 0, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "PostgreSQL reported transaction status %q", status)
}

// GetTransactionStatus reports what became of transactions this pooler's
// PostgreSQL ran. See the RPC's proto comment.
//
// The answer is the shard's only when this pooler is its elected primary, so
// any other pooler refuses. A deposed primary that has not learned of its
// successor still answers, which is why the answer carries the rule it is
// primary under: the caller knows a rule the transaction's shard had reached
// and discards an answer from under an older one.
func (pm *MultipoolerManager) GetTransactionStatus(ctx context.Context, req *multipoolermanagerdatapb.GetTransactionStatusRequest) (*multipoolermanagerdatapb.GetTransactionStatusResponse, error) {
	if err := pm.checkReady(); err != nil {
		return nil, err
	}
	txns := req.GetTransactions()
	if len(txns) == 0 {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "no transactions given")
	}
	ids := make([]string, len(txns))
	for i, txn := range txns {
		if txn.GetXactId() <= 0 || txn.GetXactStartUsec() <= 0 {
			return nil, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
				"transaction %d: a transaction is named by its xact_id and its xact_start_usec", i+1)
		}
		ids[i] = strconv.FormatInt(txn.GetXactId(), 10)
	}
	if err := pm.checkOwnShard(req.GetTablegroupId(), req.GetTablegroup(), req.GetShard()); err != nil {
		return nil, err
	}
	rule, err := pm.primaryRule(ctx, "its shard")
	if err != nil {
		return nil, err
	}
	qs := pm.internalQueryService()
	if qs == nil {
		return nil, mterrors.New(mtrpcpb.Code_UNAVAILABLE, "internal query service unavailable to read transaction statuses with")
	}
	execCtx, cancel := context.WithTimeout(ctx, transactionStatusTimeout)
	defer cancel()
	idList := strings.Join(ids, ",")

	// The holders first, then the statuses: see resolveTransactionStatus.
	res, err := qs.QueryAdminArgs(execCtx, transactionHoldersSQL, idList)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read what has the transaction ids")
	}
	holders := make([]xactHolders, len(txns))
	for _, row := range res.Rows {
		var ord, startUsec int64
		var prepared bool
		if err := executor.ScanRow(row, &ord, &startUsec, &prepared); err != nil {
			return nil, mterrors.Wrap(err, "failed to read a transaction holder row")
		}
		if ord < 1 || int(ord) > len(holders) {
			return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "read a holder for transaction %d of %d", ord, len(holders))
		}
		if prepared {
			holders[ord-1].prepared = true
		} else {
			holders[ord-1].sessionStarts = append(holders[ord-1].sessionStarts, startUsec)
		}
	}
	res, err = qs.QueryAdminArgs(execCtx, transactionStatusSQL, idList)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read the transaction statuses")
	}
	if len(res.Rows) != len(txns) {
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "read %d transaction statuses for %d transactions", len(res.Rows), len(txns))
	}
	resp := &multipoolermanagerdatapb.GetTransactionStatusResponse{
		ConsensusRule: rule,
		Statuses:      make([]multipoolermanagerdatapb.TransactionStatus, len(txns)),
	}
	for i, row := range res.Rows {
		var status string
		if err := executor.ScanRow(row, &status); err != nil {
			return nil, mterrors.Wrap(err, "failed to read a transaction status row")
		}
		if resp.Statuses[i], err = resolveTransactionStatus(txns[i].GetXactStartUsec(), holders[i], status); err != nil {
			return nil, err
		}
	}
	return resp, nil
}

// checkOwnShard refuses a call meant for another shard than this pooler's.
// The shard is matched as RegisterShardPrimary matches it: by name, and by
// the tablegroup's catalog id when both sides have one, which tells a
// tablegroup from a dropped one of the same name.
func (pm *MultipoolerManager) checkOwnShard(tableGroupID int64, tableGroup, shard string) error {
	ref := pm.record.ShardRef()
	ownID := pm.record.TableGroupID()
	if tableGroup == ref.GetTableGroup() && shard == ref.GetShard() && (tableGroupID <= 0 || ownID <= 0 || tableGroupID == ownID) {
		return nil
	}
	return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
		"this pooler serves shard %q of tablegroup %q (id %d), not shard %q of tablegroup %q (id %d)",
		ref.GetShard(), ref.GetTableGroup(), ownID, shard, tableGroup, tableGroupID)
}
