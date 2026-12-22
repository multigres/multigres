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

// Package dtxcoord is the coordinator of distributed (cross-shard)
// transactions. It runs in the pooler of the coordinator shard's primary,
// records each transaction in multigres.dtx_coordinator, decides it, and
// drives every participant to COMMIT PREPARED or ROLLBACK PREPARED.
package dtxcoord

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/multigres/multigres/go/common/dtx"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/services/multipooler/internal/dtxstore"
	"github.com/multigres/multigres/go/tools/telemetry"
)

const (
	// DefaultCommitTimeout bounds how long the coordinator drives the
	// participants after a decision. Past it, the participants still
	// outstanding are left to recovery.
	DefaultCommitTimeout = 30 * time.Second

	// DefaultPreparingThreshold is how old a PREPARING record must be before
	// ResolveDtx aborts it. It must be longer than the gateway's PREPARE
	// timeout.
	DefaultPreparingThreshold = 60 * time.Second

	// retryInitial and retryMax bound the backoff between attempts to conclude
	// a participant.
	retryInitial = 50 * time.Millisecond
	retryMax     = time.Second
)

// Store is the part of dtxstore.Store the coordinator uses.
type Store interface {
	Insert(ctx context.Context, gid dtx.GID, participants []*clustermetadatapb.ShardRef) error
	Decide(ctx context.Context, gid dtx.GID, to dtxstore.State) (dtxstore.State, error)
	Get(ctx context.Context, gid dtx.GID) (*dtxstore.Record, error)
	Delete(ctx context.Context, gid dtx.GID, expected dtxstore.State) (bool, error)
}

// Concluder runs COMMIT PREPARED or ROLLBACK PREPARED for gid on the current
// primary of shard. A nil error means the prepared transaction is concluded or
// doesn't exist.
type Concluder interface {
	Conclude(ctx context.Context, shard *clustermetadatapb.ShardRef, gid string, conclusion multipoolerpb.TransactionConclusion) error
}

// Config holds what a Coordinator needs.
type Config struct {
	Logger *slog.Logger
	Store  Store
	// Participants concludes the transaction on each participant shard.
	Participants Concluder
	// Self is the shard this pooler serves.
	Self *clustermetadatapb.ShardRef
	// ShardID returns this shard's catalog shard_id. A GID names its
	// coordinator by it.
	ShardID func(ctx context.Context) (int64, error)
	// CommitTimeout and PreparingThreshold are zero for their defaults.
	CommitTimeout      time.Duration
	PreparingThreshold time.Duration
	// Now is time.Now unless a test replaces it.
	Now func() time.Time
}

// Coordinator serves BeginDtx, DecideDtx and ResolveDtx.
type Coordinator struct {
	logger             *slog.Logger
	store              Store
	participants       Concluder
	self               *clustermetadatapb.ShardRef
	shardID            func(ctx context.Context) (int64, error)
	commitTimeout      time.Duration
	preparingThreshold time.Duration
	now                func() time.Time

	mu sync.Mutex
	// inflight holds every GID for which a DecideDtx is running. A GID leaves
	// it when the coordinator stops driving the transaction.
	inflight map[dtx.GID]*decision
}

// decision is one running DecideDtx. Its result is set once, then replied is
// closed; every caller waiting on the same GID gets that result.
type decision struct {
	to      dtxstore.State
	replied chan struct{}
	outcome multipoolerpb.DtxOutcome
	err     error
}

// New returns a Coordinator.
func New(cfg Config) *Coordinator {
	c := &Coordinator{
		logger:             cfg.Logger,
		store:              cfg.Store,
		participants:       cfg.Participants,
		self:               cfg.Self,
		shardID:            cfg.ShardID,
		commitTimeout:      cfg.CommitTimeout,
		preparingThreshold: cfg.PreparingThreshold,
		now:                cfg.Now,
		inflight:           make(map[dtx.GID]*decision),
	}
	if c.commitTimeout <= 0 {
		c.commitTimeout = DefaultCommitTimeout
	}
	if c.preparingThreshold <= 0 {
		c.preparingThreshold = DefaultPreparingThreshold
	}
	if c.now == nil {
		c.now = time.Now
	}
	return c
}

// BeginDtx records the transaction gid as PREPARING, with its participants.
// It returns once the record is written. The gateway rolls back on any error.
func (c *Coordinator) BeginDtx(ctx context.Context, gidText string, participants []*clustermetadatapb.ShardRef) error {
	gid, err := c.ownGID(ctx, gidText)
	if err != nil {
		return err
	}
	if err := c.checkParticipants(participants); err != nil {
		return err
	}
	return c.store.Insert(ctx, gid, participants)
}

// checkParticipants requires a non-empty list of complete, distinct shards
// that includes this one: the coordinator shard is always a participant.
func (c *Coordinator) checkParticipants(participants []*clustermetadatapb.ShardRef) error {
	if len(participants) == 0 {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a distributed transaction needs participants")
	}
	seen := make(map[shardKey]bool, len(participants))
	hasSelf := false
	for _, p := range participants {
		if p.GetDatabase() == "" || p.GetTableGroup() == "" || p.GetShard() == "" {
			return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "participant %v is incomplete", p)
		}
		k := keyOf(p)
		if seen[k] {
			return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "participant %v is listed twice", p)
		}
		seen[k] = true
		hasSelf = hasSelf || k == keyOf(c.self)
	}
	if !hasSelf {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "the participants must include the coordinator shard %v", c.self)
	}
	return nil
}

// DecideDtx decides the transaction gid and drives every participant to the
// decision. The work runs detached from ctx: if the caller gives up, it
// continues, and DecideDtx returns UNAVAILABLE at once.
//
// For COMMIT it replies once every participant committed (COMMITTED), when
// recovery aborted the transaction first (ABORTED), and otherwise UNKNOWN: the
// decision's write didn't return, a participant didn't finish within the commit
// timeout, or the record was gone. For ABORT it replies ABORTED as soon as the
// abort is recorded, and rolls the participants back afterwards. An ABORT that
// finds the transaction committed is FAILED_PRECONDITION.
//
// A DecideDtx for a GID whose decision is already running joins it and gets
// its result.
func (c *Coordinator) DecideDtx(ctx context.Context, gidText string, decision multipoolerpb.DtxDecision) (multipoolerpb.DtxOutcome, error) {
	var to dtxstore.State
	switch decision {
	case multipoolerpb.DtxDecision_DTX_DECISION_COMMIT:
		to = dtxstore.Committed
	case multipoolerpb.DtxDecision_DTX_DECISION_ABORT:
		to = dtxstore.Aborted
	default:
		return 0, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid decision %v", decision)
	}
	gid, err := c.ownGID(ctx, gidText)
	if err != nil {
		return 0, err
	}
	d, err := c.startDecision(ctx, gid, to)
	if err != nil {
		return 0, err
	}
	select {
	case <-d.replied:
		return d.outcome, d.err
	case <-ctx.Done():
		return 0, mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE,
			"deciding %s: caller gave up; the decision continues: %v", gid, context.Cause(ctx))
	}
}

// startDecision returns the running decision for gid, or starts one.
func (c *Coordinator) startDecision(ctx context.Context, gid dtx.GID, to dtxstore.State) (*decision, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d, ok := c.inflight[gid]; ok {
		if d.to != to {
			return nil, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
				"distributed transaction %s is already being decided as %s", gid, d.to)
		}
		return d, nil
	}
	d := &decision{to: to, replied: make(chan struct{})}
	c.inflight[gid] = d
	go c.runDecision(telemetry.WithTask(context.WithoutCancel(ctx), "dtx-decide"), gid, d)
	return d, nil
}

// runDecision records the decision, replies, and concludes every participant.
// It removes gid from the in-flight set when it stops driving the transaction.
func (c *Coordinator) runDecision(ctx context.Context, gid dtx.GID, d *decision) {
	defer func() {
		c.mu.Lock()
		delete(c.inflight, gid)
		c.mu.Unlock()
	}()
	replied := false
	reply := func(outcome multipoolerpb.DtxOutcome, err error) {
		if !replied {
			replied = true
			d.outcome, d.err = outcome, err
			close(d.replied)
		}
	}
	// Whatever happens, a caller is never left waiting.
	defer reply(multipoolerpb.DtxOutcome_DTX_OUTCOME_UNKNOWN, nil)

	state, err := c.store.Decide(ctx, gid, d.to)
	switch {
	case errors.Is(err, dtxstore.ErrNotFound):
		// The transaction finished and its record is gone. After an abort
		// there is nothing left to do; after a commit, which of the two it
		// was can't be told.
		if d.to == dtxstore.Aborted {
			reply(multipoolerpb.DtxOutcome_DTX_OUTCOME_ABORTED, nil)
		}
		return
	case err != nil:
		// The write's result is unknown: leave the transaction to recovery.
		c.logger.WarnContext(ctx, "distributed transaction decision not recorded", "gid", gid.String(), "decision", d.to, "error", err)
		return
	case state != d.to && d.to == dtxstore.Aborted:
		reply(0, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "distributed transaction %s is already committed", gid))
		return
	case state != d.to:
		reply(multipoolerpb.DtxOutcome_DTX_OUTCOME_ABORTED, nil)
		return
	}

	conclusion := multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT
	if d.to == dtxstore.Aborted {
		conclusion = multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK
		// The abort is decided: the gateway need not wait for the rollbacks.
		reply(multipoolerpb.DtxOutcome_DTX_OUTCOME_ABORTED, nil)
	}

	rec, err := c.store.Get(ctx, gid)
	if err != nil {
		c.logger.WarnContext(ctx, "failed to read distributed transaction participants", "gid", gid.String(), "error", err)
		return
	}
	phaseCtx, cancel := context.WithTimeout(ctx, c.commitTimeout)
	defer cancel()
	if !c.concludeAll(phaseCtx, gid, rec.Participants, conclusion) {
		c.logger.WarnContext(ctx, "distributed transaction not concluded on every participant within the commit timeout; left to recovery",
			"gid", gid.String(), "decision", d.to)
		return
	}
	if d.to == dtxstore.Committed {
		reply(multipoolerpb.DtxOutcome_DTX_OUTCOME_COMMITTED, nil)
	}
	if _, err := c.store.Delete(ctx, gid, d.to); err != nil {
		c.logger.WarnContext(ctx, "failed to delete a concluded distributed transaction record", "gid", gid.String(), "error", err)
	}
}

// concludeAll concludes gid on every participant in parallel, retrying each
// until it succeeds or ctx ends. It reports whether every participant
// succeeded.
func (c *Coordinator) concludeAll(ctx context.Context, gid dtx.GID, participants []*clustermetadatapb.ShardRef, conclusion multipoolerpb.TransactionConclusion) bool {
	ok := make([]bool, len(participants))
	var wg sync.WaitGroup
	for i, p := range participants {
		wg.Go(func() {
			ok[i] = c.concludeOne(ctx, gid, p, conclusion)
		})
	}
	wg.Wait()
	for _, done := range ok {
		if !done {
			return false
		}
	}
	return true
}

// concludeOne concludes gid on one participant, retrying with backoff until it
// succeeds or ctx ends. It stops early on an error that retrying won't fix
// before ctx ends (see isPermanent), leaving the participant to recovery.
func (c *Coordinator) concludeOne(ctx context.Context, gid dtx.GID, shard *clustermetadatapb.ShardRef, conclusion multipoolerpb.TransactionConclusion) bool {
	backoff := retryInitial
	for {
		err := c.participants.Conclude(ctx, shard, gid.String(), conclusion)
		if err == nil {
			return true
		}
		if isPermanent(err) {
			c.logger.ErrorContext(ctx, "cannot conclude a distributed transaction on a participant; leaving it to recovery",
				"gid", gid.String(), "shard", shard.String(), "conclusion", conclusion, "error", err)
			return false
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			c.logger.WarnContext(ctx, "failed to conclude a distributed transaction on a participant",
				"gid", gid.String(), "shard", shard.String(), "conclusion", conclusion, "error", err)
			return false
		case <-timer.C:
		}
		backoff = min(2*backoff, retryMax)
	}
}

// isPermanent reports whether a participant's error will still be there when
// the commit timeout ends. INVALID_ARGUMENT means the coordinator built a bad
// request, and UNIMPLEMENTED a participant that runs a pooler too old to
// serve ConcludePrepared, as during a rolling upgrade. Anything else, such as
// UNAVAILABLE while a participant shard fails over, is retried.
func isPermanent(err error) bool {
	switch mterrors.Code(err) {
	case mtrpcpb.Code_INVALID_ARGUMENT, mtrpcpb.Code_UNIMPLEMENTED:
		return true
	default:
		return false
	}
}

// ResolveDtx tells a participant's watchdog how gid ended: COMMITTED,
// ABORTED (also when there is no record), or PENDING while the transaction can
// still be decided. A PREPARING record that is not in flight and older than the
// PREPARING threshold is aborted here.
func (c *Coordinator) ResolveDtx(ctx context.Context, gidText string) (multipoolerpb.DtxResolution, error) {
	gid, err := c.ownGID(ctx, gidText)
	if err != nil {
		return 0, err
	}
	rec, err := c.store.Get(ctx, gid)
	if errors.Is(err, dtxstore.ErrNotFound) {
		return multipoolerpb.DtxResolution_DTX_RESOLUTION_ABORTED, nil
	}
	if err != nil {
		return 0, mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}
	if rec.State != dtxstore.Preparing {
		return resolutionOf(rec.State), nil
	}
	if c.isInflight(gid) || c.now().Sub(rec.CreatedAt) < c.preparingThreshold {
		return multipoolerpb.DtxResolution_DTX_RESOLUTION_PENDING, nil
	}
	state, err := c.store.Decide(ctx, gid, dtxstore.Aborted)
	if errors.Is(err, dtxstore.ErrNotFound) {
		return multipoolerpb.DtxResolution_DTX_RESOLUTION_ABORTED, nil
	}
	if err != nil {
		return 0, mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}
	return resolutionOf(state), nil
}

func resolutionOf(state dtxstore.State) multipoolerpb.DtxResolution {
	if state == dtxstore.Committed {
		return multipoolerpb.DtxResolution_DTX_RESOLUTION_COMMITTED
	}
	return multipoolerpb.DtxResolution_DTX_RESOLUTION_ABORTED
}

func (c *Coordinator) isInflight(gid dtx.GID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.inflight[gid]
	return ok
}

// ownGID parses gidText and checks that it names this shard as its
// coordinator. A GID naming another shard is UNAVAILABLE, so the caller
// refreshes topology and retries: the shard it reached may no longer be the
// one it meant.
func (c *Coordinator) ownGID(ctx context.Context, gidText string) (dtx.GID, error) {
	gid, err := dtx.ParseGID(gidText)
	if err != nil {
		return dtx.GID{}, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid GID %q: %v", gidText, err)
	}
	id, err := c.shardID(ctx)
	if err != nil {
		return dtx.GID{}, mterrors.WithCode(mterrors.Wrap(err, "this shard's catalog shard_id is unknown"), mtrpcpb.Code_UNAVAILABLE)
	}
	if gid.CoordinatorShardID != id {
		return dtx.GID{}, mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE,
			"GID %s names coordinator shard %d, but this pooler serves shard %d", gid, gid.CoordinatorShardID, id)
	}
	return gid, nil
}

// shardKey identifies a shard.
type shardKey struct{ database, tableGroup, shard string }

func keyOf(s *clustermetadatapb.ShardRef) shardKey {
	return shardKey{s.GetDatabase(), s.GetTableGroup(), s.GetShard()}
}
