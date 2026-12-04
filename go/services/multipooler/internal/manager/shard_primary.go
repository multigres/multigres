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
	"sync"
	"time"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"
	"github.com/multigres/multigres/go/tools/retry"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// ============================================================================
// Shard primary registration (catalog shard, and every routing primary)
//
// A routing primary registers itself in the catalog, in
// multigres.shard_primary, under the consensus rule it is primary under
// (RegisterShardPrimary). The catalog keeps, per shard, the registration
// under the newest rule, so the row names the newest primary that has
// registered: after a failover, the old one until the new one registers.
// Every routing primary registers, from the time the pooler starts
// registering in the topology, whether or not it has a fence gate, and
// nothing waits on a fence read for it: the registration is for any reader
// of the catalog that needs a shard's newest primary, and fencing is one.
//
// Fencing needs it to close a race. A promotion resets the new primary's fence gate
// before anyone outside the shard learns of it: the topology record is
// published asynchronously, and FenceScopes finds a shard's primary in the
// topology. So a new primary B could read the catalog, find no fence and open
// its gate while FenceScopes, which raised a fence just after, still finds
// the old primary A. If A was deposed without knowing it, it acks the fence,
// and the fence would be committed FENCED with B open.
//
// So B registers when it becomes primary, and its fence reader reads the
// fences only once that registration has committed (awaitShardPrimary
// Registration, before every fence read). The commit of FenceScopes reads
// the registrations under the catalog_state lock, which a registration also
// takes, and counts a shard's ack only if it was sent under the registered
// rule or a newer one (fenceAckState):
//
//   - B registered and read before the fence was raised: the commit sees B's
//     rule, newer than A's, and A's ack does not count. FenceScopes keeps
//     refreshing the shard's primary, which is B once its record is in the
//     topology, and B acks under its own rule.
//   - B reads after the fence was raised: it sees the fence and never opens.
//   - B has not read yet: its gate is unread and refuses work, so A's ack is
//     safe to count.
//
// A registration that fails is retried until it succeeds or the pooler stops
// being primary; until then the fence reads wait, so the gate stays unread. A
// replica registers nothing, and nor does a pooler with no consensus rule (an
// unmanaged one). A catalog primary on which the catalog was never created
// answers NOT_FOUND, which ends the wait: no fence exists, and a fence read
// takes NOT_FOUND as no fences too. A catalog primary from before
// RegisterShardPrimary answers UNIMPLEMENTED, which ends the wait as well, so
// a rolling upgrade does not keep new primaries closed until the catalog
// primary is upgraded; it leaves the race open for that primary, as before
// the registration existed.
//
// Failover needs no topology for this: the new primary already needs the
// catalog primary to read its fences and open, and it finds it the same way.
// ============================================================================

const (
	// registerShardPrimarySQL registers a shard's primary, replacing the
	// shard's registration unless that one is under a newer rule. The shard
	// is matched as the pooler matches its own fences: by tablegroup id when
	// it has one, else by tablegroup name; a shard the catalog does not hold
	// records nothing.
	registerShardPrimarySQL = `INSERT INTO multigres.shard_primary AS p (shard_id, coordinator_term, leader_subterm, pooler_id)
SELECT s.shard_id, $4, $5, $6
FROM multigres.shard s JOIN multigres.tablegroup t USING (tablegroup_id)
WHERE s.shard_name = $3
	AND (($1::bigint > 0 AND t.tablegroup_id = $1::bigint) OR ($1::bigint <= 0 AND t.name = $2))
ON CONFLICT (shard_id) DO UPDATE
	SET coordinator_term = EXCLUDED.coordinator_term, leader_subterm = EXCLUDED.leader_subterm,
		pooler_id = EXCLUDED.pooler_id, registered_at = now()
	WHERE (EXCLUDED.coordinator_term, EXCLUDED.leader_subterm) >= (p.coordinator_term, p.leader_subterm)`

	// selectShardPrimaryRulesSQL reads every shard's registered rule. The
	// table holds at most one row per shard.
	selectShardPrimaryRulesSQL = `SELECT shard_id, coordinator_term, leader_subterm FROM multigres.shard_primary`
)

// shardPrimaryWaitTimeout bounds how long a fence read waits for the
// registration before it fails. The background fence reader's context has no
// deadline, so without it the reader would report nothing while a
// registration keeps failing, and would wait forever on a registration that a
// demotion stopped, missing the next promotion. A var so tests can shorten it.
var shardPrimaryWaitTimeout = fenceReadTimeout

// RegisterShardPrimary records that the sender is its shard's primary. See
// the file comment and the RPC's proto comment for the contract.
func (pm *MultipoolerManager) RegisterShardPrimary(ctx context.Context, req *multipoolermanagerdatapb.RegisterShardPrimaryRequest) (*multipoolermanagerdatapb.RegisterShardPrimaryResponse, error) {
	if err := pm.checkReady(); err != nil {
		return nil, err
	}
	if err := checkShardPrimaryRegistration(req); err != nil {
		return nil, err
	}
	// catalogBehind updates catalog_state, which the write holds locked, so
	// it runs once the write is over.
	var behind error
	_, err := pm.writeCatalog(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		r := req.GetConsensusRule()
		if _, err := tx.QueryArgs(ctx, registerShardPrimarySQL, req.GetTablegroupId(), req.GetTablegroup(), req.GetShard(),
			r.GetCoordinatorTerm(), r.GetLeaderSubterm(), req.GetPoolerId()); err != nil {
			if mterrors.ExtractSQLSTATE(err) == mterrors.PgSSUndefinedTable {
				behind = err
			}
			return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to register the shard primary")
		}
		return catalogNoSnapshotChange, nil
	})
	switch {
	case behind != nil:
		return nil, pm.catalogBehind(ctx, behind)
	case mterrors.ExtractSQLSTATE(err) == mterrors.PgSSUndefinedTable:
		// catalog_state itself is missing (writeCatalog's lock failed).
		return nil, pm.catalogNeverCreated()
	case err != nil:
		return nil, err
	}
	return &multipoolermanagerdatapb.RegisterShardPrimaryResponse{}, nil
}

// checkShardPrimaryRegistration checks the shape of a registration: a rule, a
// shard, a tablegroup id or name, and a pooler_id.
func checkShardPrimaryRegistration(req *multipoolermanagerdatapb.RegisterShardPrimaryRequest) error {
	switch {
	case req.GetConsensusRule() == nil:
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a shard primary registration needs a consensus_rule")
	case req.GetShard() == "":
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a shard primary registration needs a shard")
	case req.GetTablegroupId() <= 0 && req.GetTablegroup() == "":
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a shard primary registration needs a tablegroup_id or a tablegroup")
	case req.GetPoolerId() == "":
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "a shard primary registration needs a pooler_id")
	}
	return nil
}

// readShardPrimaryRules returns every shard's registered primary rule, by
// shard id, in the caller's transaction.
func readShardPrimaryRules(ctx context.Context, tx executor.InternalTx) (map[int64]*clustermetadatapb.RuleNumber, error) {
	result, err := tx.Query(ctx, selectShardPrimaryRulesSQL)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read the shard primaries")
	}
	rules := make(map[int64]*clustermetadatapb.RuleNumber, len(result.Rows))
	for _, row := range result.Rows {
		var shardID int64
		rule := &clustermetadatapb.RuleNumber{}
		if err := executor.ScanRow(row, &shardID, &rule.CoordinatorTerm, &rule.LeaderSubterm); err != nil {
			return nil, mterrors.Wrap(err, "failed to read a shard primary")
		}
		rules[shardID] = rule
	}
	return rules, nil
}

// shardPrimaryRegistration is this pooler's registration as its shard's
// primary: the rule it registers under and a channel closed once that
// registration has committed. One registration runs at a time, in its own
// goroutine, retrying until it succeeds or is stopped.
type shardPrimaryRegistration struct {
	// startOnce starts the registrar (startShardPrimaryRegistration).
	startOnce sync.Once

	mu sync.Mutex
	// rule is the rule being registered, nil when none is.
	rule *clustermetadatapb.RuleNumber
	// done is closed by the registration of rule once it has committed.
	done chan struct{}
	// cancel stops the registration of rule.
	cancel context.CancelFunc
	// lastErr is the latest failure of the registration of rule, for the
	// error of a fence read that waited on it.
	lastErr error
}

// shardPrimaryRegistrar registers the pooler as its shard's primary whenever
// it becomes routing primary, and stops when it no longer is. It is a
// StateAware component, registered once the pooler starts registering in the
// topology (startShardPrimaryRegistration), whether or not it has a fence
// gate: the registration serves more than fencing.
type shardPrimaryRegistrar struct{ pm *MultipoolerManager }

// OnStateChange starts or stops the registration. It only starts or cancels a
// goroutine, so it never blocks the fan-out.
func (r shardPrimaryRegistrar) OnStateChange(_ context.Context, state servingstate.State) error {
	if state.Routing.Role == servingstate.RoutingRolePrimary && state.Routing.Rule != nil {
		r.pm.registerShardPrimary(state.Routing.Rule)
	} else {
		r.pm.stopShardPrimaryRegistration()
	}
	return nil
}

// startShardPrimaryRegistration starts the registrar once, synced to the
// current state, so a pooler that is already routing primary registers at
// once. It runs from StartTopoRegistration.
func (pm *MultipoolerManager) startShardPrimaryRegistration() {
	pm.shardPrimary.startOnce.Do(func() {
		// OnStateChange of the registrar never fails.
		_ = pm.stateManager.RegisterAndSync(pm.shutdownCtx, shardPrimaryRegistrar{pm: pm})
	})
}

// registerShardPrimary returns the channel closed once this pooler is
// registered as its shard's primary under rule or a newer rule. It starts a
// registration of rule, replacing the running one, unless that one is under
// rule or a newer one.
func (pm *MultipoolerManager) registerShardPrimary(rule *clustermetadatapb.RuleNumber) <-chan struct{} {
	reg := &pm.shardPrimary
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if reg.rule != nil && commonconsensus.CompareRuleNumbers(reg.rule, rule) >= 0 {
		return reg.done
	}
	if reg.cancel != nil {
		reg.cancel()
	}
	ctx, cancel := context.WithCancel(telemetry.WithTask(pm.shutdownCtx, "shard-primary-registration"))
	reg.rule, reg.done, reg.cancel, reg.lastErr = rule, make(chan struct{}), cancel, nil
	go pm.runShardPrimaryRegistration(ctx, rule, reg.done)
	return reg.done
}

// stopShardPrimaryRegistration stops the running registration, if any.
func (pm *MultipoolerManager) stopShardPrimaryRegistration() {
	reg := &pm.shardPrimary
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if reg.cancel != nil {
		reg.cancel()
	}
	reg.rule, reg.done, reg.cancel, reg.lastErr = nil, nil, nil, nil
}

// runShardPrimaryRegistration registers this pooler under rule, with backoff,
// until it succeeds or ctx ends, then closes done. A catalog that was never
// created (NOT_FOUND), which holds no fence to wait for, and a catalog primary
// from before the registration (UNIMPLEMENTED) close done too (see the file
// comment).
func (pm *MultipoolerManager) runShardPrimaryRegistration(ctx context.Context, rule *clustermetadatapb.RuleNumber, done chan struct{}) {
	backoff := retry.NewExponentialBackoff(fenceReadRetryBase, fenceReadRetryMax)
	var lastErr string
	for {
		err := pm.sendShardPrimaryRegistration(ctx, rule)
		switch code := mterrors.Code(err); {
		case err == nil:
			pm.logger.InfoContext(ctx, "registered as the shard's primary in the catalog",
				"consensus_rule", commonconsensus.FormatRuleNumber(rule))
			close(done)
			return
		case code == mtrpcpb.Code_NOT_FOUND || code == mtrpcpb.Code_UNIMPLEMENTED:
			pm.logger.WarnContext(ctx, "the catalog primary cannot register the shard's primary; reading fences without it",
				"consensus_rule", commonconsensus.FormatRuleNumber(rule), "error", err)
			close(done)
			return
		}
		if ctx.Err() != nil {
			return
		}
		pm.shardPrimary.setLastErr(done, err)
		if msg := err.Error(); msg != lastErr {
			pm.logger.WarnContext(ctx, "failed to register as the shard's primary in the catalog; retrying", "error", err)
			lastErr = msg
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff.NextDelay()):
		}
	}
}

// setLastErr records err as the latest failure of the registration whose
// channel is done, if it is still the running one.
func (reg *shardPrimaryRegistration) setLastErr(done chan struct{}, err error) {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if reg.done == done {
		reg.lastErr = err
	}
}

// sendShardPrimaryRegistration registers this pooler under rule on the
// catalog primary, the way readCatalogSnapshot reads it: the catalog primary
// registers in its own catalog in process.
func (pm *MultipoolerManager) sendShardPrimaryRegistration(ctx context.Context, rule *clustermetadatapb.RuleNumber) error {
	ctx, cancel := context.WithTimeout(ctx, fenceReadTimeout)
	defer cancel()
	ref := pm.record.ShardRef()
	req := &multipoolermanagerdatapb.RegisterShardPrimaryRequest{
		TablegroupId:  pm.record.TableGroupID(),
		Tablegroup:    ref.GetTableGroup(),
		Shard:         ref.GetShard(),
		ConsensusRule: rule,
		PoolerId:      string(topoclient.ComponentIDString(pm.serviceID)),
	}
	if pm.isCatalogPrimaryRole() {
		_, err := pm.RegisterShardPrimary(ctx, req)
		return err
	}
	primary, err := pm.findCatalogPrimary(ctx)
	if err != nil {
		return err
	}
	if _, err := pm.config.ManagerClient.RegisterShardPrimary(ctx, primary, req); err != nil {
		return mterrors.Wrapf(mterrors.FromGRPC(err), "catalog primary %s", topoclient.ComponentIDString(primary.GetId()))
	}
	return nil
}

// awaitShardPrimaryRegistration waits, for at most shardPrimaryWaitTimeout, until
// this pooler is registered as its shard's primary under the rule it is
// primary under, when it is routing primary under a rule. A fence read waits
// on it before it reads (see the file comment). It starts the registration
// itself if the state fan-out has not: the rule is derived live, so it can
// be newer than the one the fan-out last saw.
func (pm *MultipoolerManager) awaitShardPrimaryRegistration(ctx context.Context) error {
	if pm.stateManager == nil {
		return nil
	}
	rs := pm.stateManager.RoutingState()
	rule := rs.GetRule()
	if rs.GetRole() != clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY || rule == nil {
		return nil
	}
	done := pm.registerShardPrimary(rule)
	wait, cancel := context.WithTimeout(ctx, shardPrimaryWaitTimeout)
	defer cancel()
	select {
	case <-done:
		return nil
	case <-wait.Done():
	}
	cause := wait.Err()
	pm.shardPrimary.mu.Lock()
	if pm.shardPrimary.done == done && pm.shardPrimary.lastErr != nil {
		cause = pm.shardPrimary.lastErr
	}
	pm.shardPrimary.mu.Unlock()
	return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE,
		"this pooler is not yet registered as its shard's primary under rule %s: %v", commonconsensus.FormatRuleNumber(rule), cause)
}
