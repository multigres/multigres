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

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// ============================================================================
// Admission fence acks (catalog shard only)
//
// An ack (multigres.admission_fence_ack) records that a shard's primary was
// drained for a fence (fence_refresh.go): one row per fence and shard. One ack
// per shard is enough, since every later primary of the shard starts with its
// gate unread and refuses work until it reads the fence. FenceScopes counts
// it only if it was sent under the rule of the shard's registered primary or
// a newer one (fenceAckState, shard_primary.go). Deleting a fence deletes its
// acks (ON DELETE CASCADE), so a missing ack means no guarantee.
// Acks are not in the routing snapshot: recording one takes no catalog_state
// lock and advances no version. FenceScopes reads them, to move a fence to
// FENCED once every shard in its scope has acknowledged it
// (fence_coordinator.go).
//
// Each ack takes a FOR KEY SHARE lock on its fence row before inserting, so a
// concurrent unfence either committed first (the ack is skipped) or waits and
// deletes the ack with the fence: the insert never fails its foreign key. Its
// shard cannot be deleted under it either: shards go only with their
// tablegroup, which is refused while the tablegroup has a fence.
// ============================================================================

const (
	// lockAckedFenceSQL locks the fence an ack names and reports whether the
	// shard is in its scope: the fence's own shard or, for a fence on a whole
	// tablegroup, a shard of that tablegroup. No row means the fence does not
	// exist.
	lockAckedFenceSQL = `SELECT coalesce(f.shard_id = s.shard_id OR (f.shard_id IS NULL AND s.tablegroup_id = f.tablegroup_id), false)
FROM multigres.admission_fence f
LEFT JOIN multigres.shard s ON s.shard_id = $2
WHERE f.fence_id = $1
FOR KEY SHARE OF f`

	// upsertFenceAckSQL records an ack. It replaces an existing one unless
	// that one was sent under a newer consensus rule, so the row names the
	// latest primary to ack (after a failover, the new one) even when an ack
	// from the old primary arrives late. An unmanaged pooler sends no rule
	// (NULL), and its ack always replaces.
	upsertFenceAckSQL = `INSERT INTO multigres.admission_fence_ack AS a (fence_id, shard_id, pooler_id, coordinator_term, leader_subterm)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (fence_id, shard_id) DO UPDATE
	SET pooler_id = EXCLUDED.pooler_id, coordinator_term = EXCLUDED.coordinator_term,
		leader_subterm = EXCLUDED.leader_subterm, acked_at = now()
	WHERE a.coordinator_term IS NULL OR EXCLUDED.coordinator_term IS NULL
		OR (EXCLUDED.coordinator_term, EXCLUDED.leader_subterm) >= (a.coordinator_term, a.leader_subterm)`

	// selectFenceAcksSQL reads every ack, with the rule it was sent under.
	// The table holds at most one row per shard of each fence, and fences are
	// few.
	selectFenceAcksSQL = `SELECT fence_id, shard_id, coordinator_term, leader_subterm FROM multigres.admission_fence_ack`
)

// AckFences records that the sender's shard is drained for each fence. See
// the file comment and the RPC's proto comment for the contract.
func (pm *MultipoolerManager) AckFences(ctx context.Context, req *multipoolermanagerdatapb.AckFencesRequest) (*multipoolermanagerdatapb.AckFencesResponse, error) {
	if err := pm.checkReady(); err != nil {
		return nil, err
	}
	// As GetRoutingSnapshot: a pooler of the catalog shard that is not its
	// elected primary answers UNAVAILABLE, so the sender finds the primary
	// and asks again.
	if err := pm.checkCatalogShard(); err != nil {
		return nil, err
	}
	if _, err := pm.catalogPrimaryRule(ctx); err != nil {
		return nil, mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}
	if err := checkFenceAcks(req.GetAcks()); err != nil {
		return nil, err
	}
	if err := pm.recordFenceAcks(ctx, req.GetAcks()); err != nil {
		return nil, err
	}
	return &multipoolermanagerdatapb.AckFencesResponse{}, nil
}

// checkFenceAcks checks the shape of a list of acks: at least one, each with
// positive ids and a pooler_id.
func checkFenceAcks(acks []*multipoolermanagerdatapb.FenceAck) error {
	if len(acks) == 0 {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "no fence acks")
	}
	for _, a := range acks {
		if a.GetFenceId() <= 0 || a.GetShardId() <= 0 {
			return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
				"a fence ack needs a positive fence_id and shard_id, got fence %d, shard %d", a.GetFenceId(), a.GetShardId())
		}
		if a.GetPoolerId() == "" {
			return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "the ack of fence %d for shard %d has no pooler_id", a.GetFenceId(), a.GetShardId())
		}
	}
	return nil
}

// fenceAckKey names one ack: a fence and a shard in its scope.
type fenceAckKey struct {
	fenceID int64
	shardID int64
}

// readFenceAcks returns every recorded ack, mapped to the consensus rule it
// was sent under (nil for a sender with none), in the caller's transaction.
func readFenceAcks(ctx context.Context, tx executor.InternalTx) (map[fenceAckKey]*clustermetadatapb.RuleNumber, error) {
	result, err := tx.Query(ctx, selectFenceAcksSQL)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read admission fence acks")
	}
	acks := make(map[fenceAckKey]*clustermetadatapb.RuleNumber, len(result.Rows))
	for _, row := range result.Rows {
		var k fenceAckKey
		var term, subterm *int64
		if err := executor.ScanRow(row, &k.fenceID, &k.shardID, &term, &subterm); err != nil {
			return nil, mterrors.Wrap(err, "failed to read admission fence ack")
		}
		var rule *clustermetadatapb.RuleNumber
		if term != nil {
			rule = &clustermetadatapb.RuleNumber{CoordinatorTerm: *term, LeaderSubterm: derefID(subterm)}
		}
		acks[k] = rule
	}
	return acks, nil
}

// fenceAckState is what a check of the acks reads: every recorded ack, with
// the rule it was sent under, and the rule of every shard's registered
// primary (shard_primary.go).
type fenceAckState struct {
	// acks maps each recorded ack to the rule its sender was primary under,
	// nil for a sender with none (an unmanaged pooler).
	acks map[fenceAckKey]*clustermetadatapb.RuleNumber
	// primaryRules maps a shard id to the rule of its registered primary.
	primaryRules map[int64]*clustermetadatapb.RuleNumber
}

// counts reports whether the shard's ack of the fence counts: it is
// recorded, and, when the shard has a registered primary, was sent under that
// primary's rule or a newer one, so an ack from a primary deposed before a
// newer one registered does not count. An ack sent under no rule counts only
// for a shard with no registered primary.
func (st fenceAckState) counts(fenceID, shardID int64) bool {
	rule, acked := st.acks[fenceAckKey{fenceID: fenceID, shardID: shardID}]
	if !acked {
		return false
	}
	recorded, ok := st.primaryRules[shardID]
	if !ok {
		return true
	}
	return rule != nil && commonconsensus.CompareRuleNumbers(rule, recorded) >= 0
}

// recordFenceAcks records acks in one transaction (see the file comment). An
// ack of a fence that no longer exists is skipped. An ack whose shard is not
// in its fence's scope fails the whole call with FAILED_PRECONDITION.
func (pm *MultipoolerManager) recordFenceAcks(ctx context.Context, acks []*multipoolermanagerdatapb.FenceAck) error {
	qs, err := pm.catalogQueryService()
	if err != nil {
		return err
	}
	execCtx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()
	tx, err := qs.BeginAdmin(execCtx)
	if err != nil {
		return mterrors.Wrap(err, "failed to begin fence ack transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, a := range acks {
		if err := pm.recordFenceAck(execCtx, tx, a); err != nil {
			return err
		}
	}
	if err := tx.Commit(execCtx); err != nil {
		return mterrors.Wrap(err, "failed to commit fence acks")
	}
	return nil
}

// recordFenceAck records one ack in tx.
func (pm *MultipoolerManager) recordFenceAck(ctx context.Context, tx executor.InternalTx, a *multipoolermanagerdatapb.FenceAck) error {
	res, err := tx.QueryArgs(ctx, lockAckedFenceSQL, a.GetFenceId(), a.GetShardId())
	if err != nil {
		return mterrors.Wrapf(err, "failed to read admission fence %d", a.GetFenceId())
	}
	if len(res.Rows) == 0 {
		// The fence was lifted: there is nothing left to acknowledge.
		return nil
	}
	var inScope bool
	if err := executor.ScanRow(res.Rows[0], &inScope); err != nil {
		return mterrors.Wrapf(err, "failed to read admission fence %d", a.GetFenceId())
	}
	if !inScope {
		pm.logger.WarnContext(ctx, "refusing a fence ack for a shard outside the fence's scope",
			"fence_id", a.GetFenceId(), "shard_id", a.GetShardId(), "pooler_id", a.GetPoolerId())
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"shard %d is not in the scope of admission fence %d", a.GetShardId(), a.GetFenceId())
	}
	var term, subterm *int64
	if r := a.GetConsensusRule(); r != nil {
		term, subterm = new(r.GetCoordinatorTerm()), new(r.GetLeaderSubterm())
	}
	if _, err := tx.QueryArgs(ctx, upsertFenceAckSQL, a.GetFenceId(), a.GetShardId(),
		a.GetPoolerId(), term, subterm); err != nil {
		return mterrors.Wrapf(err, "failed to record the ack of admission fence %d", a.GetFenceId())
	}
	return nil
}
