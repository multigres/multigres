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

package consensus

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/timeouts"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/tools/pgutil"
)

const (
	// defaultQuorumRefreshAfter is how old a quorum proof may be at decision time before it
	// is refreshed: half the orchestrator's 20s staleness bound, so a decided rule doesn't
	// start out looking stalled.
	//
	// TODO: factor values like this, and the orchestrator's staleness bound it is derived
	// from, into go/common/availability, and eventually pass the availability policy into
	// Promote() so the pooler aligns itself with the orchestrator's expectations.
	defaultQuorumRefreshAfter = 10 * time.Second
	// defaultQuorumRefreshTimeout bounds the refresh, so it can't hold up the decision.
	defaultQuorumRefreshTimeout = 2 * time.Second
	// defaultQuorumWaitTimeout bounds the wait for standbys to be seen holding a
	// proposal. Its commit has already waited for them, so they are normally there.
	defaultQuorumWaitTimeout = 2 * time.Second
	quorumCheckInterval      = 10 * time.Millisecond
)

// quorumProver proves that a quorum holds a rule proposal: it notes a flushed WAL position
// past the proposal, then checks that enough standbys have flushed that far.
//
// It remembers the position, so that lagging standbys can catch up to it over several calls.
type quorumProver struct {
	logger       *slog.Logger
	queryService executor.InternalQueryService
	syncStandby  SyncStandbyManager

	// Fields so tests can shrink them.
	waitTimeout    time.Duration // bounds prove's wait for the standbys
	refreshAfter   time.Duration // prove refreshes a proof older than this
	refreshTimeout time.Duration // bounds that refresh

	mu         sync.Mutex
	remembered *proposalPosition // nil if no proposal was asked about since forget
}

// proposalPosition is a flushed WAL position past a proposal's own WAL.
type proposalPosition struct {
	proposal ruleNumber
	position quorumProof // not a proof until the standbys are checked
}

// quorumProof says that a quorum holds all WAL up to lsn, which covers everything this
// server had flushed by readAt. The quorum may have flushed it earlier and stalled since,
// but then the decision's own commit won't return.
type quorumProof struct {
	lsn    pgutil.LSN
	readAt time.Time // just before lsn was read
}

func newQuorumProver(logger *slog.Logger, qs executor.InternalQueryService, ssm SyncStandbyManager) *quorumProver {
	return &quorumProver{
		logger:         logger,
		queryService:   qs,
		syncStandby:    ssm,
		waitTimeout:    defaultQuorumWaitTimeout,
		refreshAfter:   defaultQuorumRefreshAfter,
		refreshTimeout: defaultQuorumRefreshTimeout,
	}
}

// prove waits until enough standbys to satisfy policy hold the proposal, and returns a
// recent proof of it if the standbys can keep up, or else an older one. If they don't get
// there in time, the error says what they lacked.
//
// It waits because the position it asks for can also be past other sessions' newer WAL. When
// the proposal's commit really was acknowledged, that takes about as long as one more
// acknowledgement.
//
// TODO: also notice the warning PostgreSQL sends when a COMMIT's wait for the standbys was
// cancelled. It arrives after the command tag, and the client's QueryArgs drops it there.
func (q *quorumProver) prove(ctx context.Context, policy consensus.PolicyWithCohort, proposal ruleNumber) (quorumProof, error) {
	waitCtx, cancel := context.WithTimeout(ctx, q.waitTimeout)
	defer cancel()
	past, err := q.positionPastProposal(waitCtx, proposal)
	if err != nil {
		return quorumProof{}, err
	}
	if err := q.awaitFlushed(waitCtx, policy, past.lsn); err != nil {
		return quorumProof{}, err
	}
	return q.refresh(ctx, past, policy), nil
}

// check is prove without the waiting: it looks once, and returns nil if a quorum already
// holds the proposal.
func (q *quorumProver) check(ctx context.Context, policy consensus.PolicyWithCohort, proposal ruleNumber) error {
	past, err := q.positionPastProposal(ctx, proposal)
	if err != nil {
		return err
	}
	return q.syncStandby.CheckFlushed(ctx, policy, past.lsn)
}

// forget drops the remembered position. A position from before a proposal
// is written can't be past it, even if its rule number was used before.
func (q *quorumProver) forget() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.remembered = nil
}

// positionPastProposal returns a flushed WAL position past the proposal's own WAL. The
// caller has seen the proposal's commit return or read the proposal back, so the primary's
// flushed position is past it.
//
// Later calls for the same proposal return the same position, so that lagging standbys can
// reach it. If this server was rewound and its WAL now ends earlier, that end replaces it.
func (q *quorumProver) positionPastProposal(ctx context.Context, proposal ruleNumber) (quorumProof, error) {
	flushed, err := q.flushedPosition(ctx)
	if err != nil {
		return quorumProof{}, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if past := q.remembered; past == nil || past.proposal != proposal || flushed.lsn < past.position.lsn {
		q.remembered = &proposalPosition{proposal: proposal, position: flushed}
	}
	return q.remembered.position, nil
}

// flushedPosition reads how far this server has flushed its WAL. It is a quorum proof only
// once enough standbys are seen to have flushed that far too.
func (q *quorumProver) flushedPosition(ctx context.Context) (quorumProof, error) {
	ctx, cancel := context.WithTimeout(ctx, timeouts.RuleReadTimeout)
	defer cancel()
	readAt := time.Now()
	result, err := q.queryService.QueryAdmin(ctx, "SELECT pg_current_wal_flush_lsn()::text")
	if err != nil {
		return quorumProof{}, mterrors.Wrap(err, "failed to read the flushed WAL position")
	}
	var raw string
	if err := executor.ScanSingleRow(result, &raw); err != nil {
		return quorumProof{}, mterrors.Wrap(err, "failed to read the flushed WAL position")
	}
	lsn, err := pgutil.ParseLSN(raw)
	if err != nil {
		return quorumProof{}, mterrors.Wrap(err, "failed to parse the flushed WAL position")
	}
	return quorumProof{lsn: lsn, readAt: readAt}, nil
}

// awaitFlushed returns nil once enough standbys to satisfy policy have flushed lsn, or, when
// ctx ends, what they still lacked.
func (q *quorumProver) awaitFlushed(ctx context.Context, policy consensus.PolicyWithCohort, lsn pgutil.LSN) error {
	var shortfall error // what the standbys last lacked
	for {
		err := q.syncStandby.CheckFlushed(ctx, policy, lsn)
		switch {
		case err == nil:
			return nil
		case mterrors.Code(err) == mtrpcpb.Code_FAILED_PRECONDITION:
			shortfall = err
		case shortfall != nil && ctx.Err() != nil:
			return shortfall // time ran out during the query; say why it was waiting
		default:
			// Not retried, even if only the query's own limit ran out: a local query that slow
			// means postgres is in trouble, and the monitor can finish the rule later.
			return err
		}
		select {
		case <-ctx.Done():
			return shortfall
		case <-time.After(quorumCheckInterval):
		}
	}
}

// refresh returns proof, or, if it is old enough that the decided rule would start out
// looking stalled, a newer one. A proof is old if the proposal was stuck for a while, because its position is read once and kept (positionPastProposal). Best effort: if
// the standbys lag too much to reach a newer position in time, the older proof stands.
//
// It reads rather than writes. A write that times out waiting for standbys would keep the
// row lock that the decision needs.
func (q *quorumProver) refresh(ctx context.Context, proof quorumProof, policy consensus.PolicyWithCohort) quorumProof {
	if time.Since(proof.readAt) < q.refreshAfter {
		return proof
	}
	refreshCtx, cancel := context.WithTimeout(ctx, q.refreshTimeout)
	defer cancel()
	newer, err := q.flushedPosition(refreshCtx)
	if err == nil {
		err = q.awaitFlushed(refreshCtx, policy, newer.lsn)
	}
	if err != nil {
		q.logger.WarnContext(ctx, "could not refresh the quorum proof before deciding the rule; using the older one", "error", err)
		return proof
	}
	return newer
}
