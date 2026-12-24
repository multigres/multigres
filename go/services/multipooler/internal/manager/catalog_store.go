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

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/tools/pgutil"
	"github.com/multigres/multigres/go/tools/retry"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// catalogStore runs every write of a catalog table and tells every catalog
// read whether what it read is durable. It has both jobs because the second
// needs the first: a read is durable once the cohort holds the WAL of the last
// write, and only the writer knows where that WAL ends. Every transaction that
// writes a catalog table runs in transact, most of them through write; every
// read that leaves this pooler asks awaitDurable.
//
// Why a read can see a write that is not durable: under synchronous
// replication PostgreSQL shows a commit to other sessions once the synchronous
// standbys have acknowledged it, but a query cancel, a backend termination, or
// a crash that PostgreSQL recovers from in place ends that wait without the
// acknowledgement and leaves the commit visible. Such a commit is lost when
// another pooler becomes leader without it, and a reader that acted on it (a
// pooler that opened its fence gate, a provisioner that removed a tablegroup,
// a gateway that routed on a rule) is not corrected by reading the next
// leader's catalog.
//
// The store keeps two WAL positions:
//
//   - written is at or after the commit of every catalog write that a read on
//     this primary can see. It is taken from PostgreSQL after each transaction
//     that wrote a row and reached its commit, whether the commit succeeded or
//     failed: a write that failed at its commit is the one that may be visible
//     and not durable. A transaction that rolled back, or wrote nothing,
//     leaves it where it was.
//   - durable is the highest position the cohort is known to hold durably
//     under the shard's consensus rule (commonconsensus.DurableLSN). That
//     function is the only definition of durability used here, and it is
//     written in terms of the rule's durability policy, so a new policy needs
//     no change in this file.
//
// A read is durable when durable has reached written, and awaitDurable
// returns at once. Catalog writes are rare, so this is the case for every read
// but those that arrive just after a write.
//
// After a write, and only then, the store asks the cohort for their consensus
// statuses until durable reaches written, then stops. An idle catalog costs
// nothing. A cohort that has lost its quorum still answers reads of the
// catalog as it stood before the quorum was lost, as long as nothing has tried
// to write since.
//
// written is unknown when a pooler starts, each time it becomes the serving
// primary, and after a write whose end position could not be read. The next
// read then takes the current WAL position as written, which is at or after
// every commit it can see, and waits for the cohort to reach it.
//
// While a write is running, reads wait for it to end: until then nothing
// bounds where its commit will land.
//
// A static leader has no cohort and no consensus rule; every commit it can
// read is as durable as it gets, and the store tracks nothing for it.
//
// Every manager has one, made by newCatalogStore.
type catalogStore struct {
	pm *MultipoolerManager

	mu sync.Mutex
	// writing counts the catalog writes that have begun and not ended.
	writing int
	// written is meaningful once writtenKnown is set.
	written      pgutil.LSN
	writtenKnown bool
	durable      pgutil.LSN
	// polling is whether the goroutine that asks the cohort is running.
	polling bool
	// changed is closed and replaced whenever a field above changes, to wake
	// the reads waiting in awaitDurable. Nil until the first wait.
	changed chan struct{}

	// generation is the tenure the fields above describe (see
	// catalogGeneration). A round of asking the cohort, or a read, that began
	// in an earlier one is not finished against what the store learns in this
	// one.
	generation catalogGeneration

	// selfStatus reads this pooler's consensus status and memberStatus asks
	// another member of its cohort for its own. Tests replace them.
	selfStatus   func(ctx context.Context) (*clustermetadatapb.ConsensusStatus, error)
	memberStatus func(ctx context.Context, id *clustermetadatapb.ID) (*clustermetadatapb.ConsensusStatus, error)
}

// catalogGeneration numbers this pooler's tenures as serving primary: forget
// starts a new one each time the pooler becomes it.
type catalogGeneration int

// newCatalogStore returns the catalog store of pm.
func newCatalogStore(pm *MultipoolerManager) *catalogStore {
	c := &catalogStore{pm: pm}
	c.selfStatus = c.readSelfStatus
	c.memberStatus = c.askMember
	return c
}

// catalogPositionTimeout bounds reading this pooler's own consensus status.
// It is a query on the local PostgreSQL, not a network call; asking another
// member is bounded by the topology's remote operation timeout instead.
const catalogPositionTimeout = 2 * time.Second

// Backoff between rounds of asking the cohort. A standby that is streaming
// reaches the leader's position within milliseconds, so the first retry is
// short.
const (
	catalogCohortRetryBase = 10 * time.Millisecond
	catalogCohortRetryMax  = time.Second
)

// tracksDurability reports whether this pooler has a cohort to hold its
// catalog: a static leader does not.
func (c *catalogStore) tracksDurability() bool {
	return c.pm.config == nil || !c.pm.config.StaticLeader
}

// wakeLocked wakes every read waiting in awaitDurable. Caller holds c.mu.
func (c *catalogStore) wakeLocked() {
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
}

// waitLocked returns a channel closed at the next change. Caller holds c.mu.
func (c *catalogStore) waitLocked() <-chan struct{} {
	if c.changed == nil {
		c.changed = make(chan struct{})
	}
	return c.changed
}

// forget drops everything known about this primary's WAL. It is called each
// time the pooler becomes the serving primary: its WAL may have been rewound
// since it last was, and writes of the leader before it are now readable.
func (c *catalogStore) forget() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.written, c.writtenKnown, c.durable = 0, false, 0
	c.generation++
	c.wakeLocked()
}

// beginWrite records that a catalog write is starting, and returns the
// function that records its end. transact calls it before its transaction
// begins and calls the result once the transaction has ended, however it
// ended. committed is whether the transaction wrote a row and reached its
// commit: only then can a read see something new, so only then is the WAL
// position taken and the cohort asked.
func (c *catalogStore) beginWrite() (end func(ctx context.Context, committed bool)) {
	if !c.tracksDurability() {
		return func(context.Context, bool) {}
	}
	c.mu.Lock()
	c.writing++
	c.mu.Unlock()
	return func(ctx context.Context, committed bool) {
		var lsn pgutil.LSN
		var err error
		if committed {
			// The write's own context may be the reason it ended.
			lsn, err = c.position(context.WithoutCancel(ctx))
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.writing--
		c.wakeLocked()
		if !committed {
			return
		}
		if err != nil {
			c.writtenKnown = false
		} else {
			c.written, c.writtenKnown = max(c.written, lsn), true
		}
		c.startPollLocked()
	}
}

// errCatalogNothingToCommit is what a transact body returns to end its
// transaction without committing it and without failing.
var errCatalogNothingToCommit = mterrors.New(mtrpcpb.Code_OK, "nothing to commit")

// transact runs body in a transaction on the admin pool, under timeout, and
// commits it when body returns no error. Every transaction that writes a
// catalog table runs here, so that the store knows where the last one ended.
// body reports whether it wrote any row; a body that cannot tell reports that
// it did. what names the transaction in the errors of beginning and
// committing it.
func (c *catalogStore) transact(ctx context.Context, timeout time.Duration, what string, body func(ctx context.Context, tx executor.InternalTx) (wrote bool, err error)) error {
	qs, err := c.pm.catalogQueryService()
	if err != nil {
		return err
	}
	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// Deferred first, so it runs last: after the transaction has ended.
	committed := false
	end := c.beginWrite()
	defer func() { end(ctx, committed) }()
	tx, err := qs.BeginAdmin(execCtx)
	if err != nil {
		return mterrors.Wrapf(err, "failed to begin %s transaction", what)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	wrote, err := body(execCtx, tx)
	if err != nil {
		if err == errCatalogNothingToCommit { //nolint:errorlint // the sentinel itself, never wrapped
			return nil
		}
		return err
	}
	// Set before the commit is sent: one that fails may still have landed.
	committed = wrote
	if err := tx.Commit(execCtx); err != nil {
		return mterrors.Wrapf(err, "failed to commit %s transaction", what)
	}
	return nil
}

// write runs write in a catalog write transaction on the admin pool, under
// tableGroupOpTimeout. It owns the catalog write protocol described in
// routing_snapshot.go: it locks the catalog_state row before the writer
// touches anything, and when the writer reports a routing change it checks the
// resulting snapshot, advances the versions, commits and publishes them.
//
// It refuses to run unless this pooler is the elected primary of the catalog
// shard, so no writer has to check that itself. A pooler that is not the
// primary is refused with UNAVAILABLE, whatever the reason the check failed:
// a caller that checked first has lost the primary since, which says nothing
// about the catalog, so the caller rediscovers the primary and retries. It
// returns the advanced versions, or for catalogNoSnapshotChange, where nothing
// advances and nothing is published, the current versions unchanged. A writer
// that reports catalogNothingWritten still commits, so that its caller hears
// of success only after the standbys acknowledged the transaction.
func (c *catalogStore) write(ctx context.Context, write catalogWriter) (catalogVersions, error) {
	pm := c.pm
	if err := pm.checkCatalogShard(); err != nil {
		return catalogVersions{}, err
	}
	// The versions are published under the rule this pooler is the primary
	// under when it begins; a commit cannot succeed across a demotion, which
	// makes postgres read-only.
	rule, err := pm.catalogPrimaryRule(ctx)
	if err != nil {
		return catalogVersions{}, mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}
	var versions catalogVersions
	advanced := false
	err = c.transact(ctx, tableGroupOpTimeout, "catalog", func(ctx context.Context, tx executor.InternalTx) (bool, error) {
		current, err := lockCatalogState(ctx, tx)
		if err != nil {
			return false, err
		}
		next := current.routingVersion + 1
		change, err := write(ctx, tx, current, next)
		if err != nil {
			return false, err
		}
		var invalidatePlans bool
		switch change {
		case catalogNothingWritten:
			versions = current
			return false, nil
		case catalogNoSnapshotChange:
			versions = current
			return true, nil
		case catalogRoutingChange:
		case catalogInvalidatesPlans:
			invalidatePlans = true
		default:
			return false, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "unknown catalog change %d", change)
		}
		if err := validateCatalogWrite(ctx, tx); err != nil {
			return false, err
		}
		if versions, err = advanceCatalogVersions(ctx, tx, invalidatePlans); err != nil {
			return false, err
		}
		// The lock held since lockCatalogState makes this hold; check it, since
		// the writer may have recorded next in the rows it wrote.
		if versions.routingVersion != next {
			return false, mterrors.Errorf(mtrpcpb.Code_INTERNAL,
				"catalog routing_version advanced to %d, not the %d the writer was given", versions.routingVersion, next)
		}
		advanced = true
		return true, nil
	})
	if err != nil {
		return catalogVersions{}, err
	}
	if advanced {
		pm.publishCatalogWrite(rule, versions)
	}
	return versions, nil
}

// beginRead is called before a catalog read begins, and its result is passed
// to awaitDurable once the read has returned: the generation the read
// belongs to.
func (c *catalogStore) beginRead() catalogGeneration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.generation
}

// awaitDurable returns once every commit a catalog read could have seen is
// durable. It is called after the read has returned, with what beginRead
// returned before it began, and returns at once unless a catalog write is
// running or the cohort has not yet reached the last one.
//
// It has to come after the read. A check made before it would say nothing
// about a write that became visible between the check and the read. Made
// after, it covers everything the read saw: a write that was visible to the
// read has either ended, and moved written, or is still counted in writing.
//
// It fails with ABORTED when the read began in an earlier generation, that
// is, when this pooler became the serving primary again after the read began:
// what the store knows is then about the WAL of the new tenure, which a
// rewind may have left without what the read saw, so the caller reads again. It fails with UNAVAILABLE when ctx ends first.
func (c *catalogStore) awaitDurable(ctx context.Context, generation catalogGeneration) error {
	if !c.tracksDurability() {
		return nil
	}
	for {
		c.mu.Lock()
		switch {
		case c.generation != generation:
			c.mu.Unlock()
			return mterrors.New(mtrpcpb.Code_ABORTED,
				"this pooler became the catalog primary again during the catalog read; retry")
		case c.writing > 0:
		case !c.writtenKnown:
			c.mu.Unlock()
			lsn, err := c.position(ctx)
			if err != nil {
				return mterrors.WithCode(mterrors.Wrap(err, "the catalog read is not known to be durable"), mtrpcpb.Code_UNAVAILABLE)
			}
			c.mu.Lock()
			// A write that began meanwhile sets written itself when it ends.
			if c.writing == 0 && !c.writtenKnown {
				c.written, c.writtenKnown = max(c.written, lsn), true
			}
			c.mu.Unlock()
			continue
		case c.durable >= c.written:
			c.mu.Unlock()
			return nil
		default:
			c.startPollLocked()
		}
		changed := c.waitLocked()
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE,
				"the catalog read is not known to be durable: the cohort has not acknowledged the last catalog write: %v", context.Cause(ctx))
		case <-changed:
		}
	}
}

// startPollLocked starts the goroutine that asks the cohort, unless it is
// running. Caller holds c.mu.
func (c *catalogStore) startPollLocked() {
	if c.polling {
		return
	}
	c.polling = true
	go c.poll(telemetry.WithTask(c.pm.shutdownCtx, "catalog-durability"))
}

// poll asks the cohort for its durable position until it has reached written,
// and then ends. It also ends when written is unknown and no write is
// running (the next read takes the position and starts it again), and when
// this pooler no longer leads.
func (c *catalogStore) poll(ctx context.Context) {
	backoff := retry.NewExponentialBackoff(catalogCohortRetryBase, catalogCohortRetryMax)
	for {
		c.mu.Lock()
		generation, written := c.generation, c.written
		c.mu.Unlock()
		durable, err := c.cohortDurable(ctx, written)
		c.mu.Lock()
		if err == nil && generation == c.generation && durable > c.durable {
			c.durable = durable
			c.wakeLocked()
		}
		// A pooler that no longer leads has no cohort to ask; a read that
		// still reaches it starts the poll again and fails at its deadline.
		deposed := mterrors.Code(err) == mtrpcpb.Code_FAILED_PRECONDITION
		if deposed || (c.writing == 0 && (!c.writtenKnown || c.durable >= c.written)) {
			c.polling = false
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			c.mu.Lock()
			c.polling = false
			c.mu.Unlock()
			return
		case <-time.After(backoff.NextDelay()):
		}
	}
}

// readSelfStatus is selfStatus: this pooler's consensus status, read from
// PostgreSQL.
func (c *catalogStore) readSelfStatus(ctx context.Context) (*clustermetadatapb.ConsensusStatus, error) {
	if c.pm.consensusMgr == nil {
		return nil, mterrors.New(mtrpcpb.Code_UNAVAILABLE, "this pooler has no consensus state")
	}
	return c.pm.consensusMgr.InconsistentConsensusStatus(ctx)
}

// status returns this pooler's consensus status.
func (c *catalogStore) status(ctx context.Context) (*clustermetadatapb.ConsensusStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, catalogPositionTimeout)
	defer cancel()
	return c.selfStatus(ctx)
}

// position returns this pooler's current WAL position.
func (c *catalogStore) position(ctx context.Context) (pgutil.LSN, error) {
	self, err := c.status(ctx)
	if err != nil {
		return 0, mterrors.Wrap(err, "failed to read this pooler's WAL position")
	}
	return pgutil.ParseLSN(self.GetCurrentPosition().GetLsn())
}

// cohortDurable asks the cohort of the rule this pooler leads under for their
// consensus statuses and returns the position they hold durably. It returns as
// soon as the members that have answered hold target, without waiting for the
// rest: a member that is slow or unreachable does not delay an answer the
// others are enough for. Otherwise it waits for every member, each for at most
// the topology's remote operation timeout, and returns the best position the
// answers give.
func (c *catalogStore) cohortDurable(ctx context.Context, target pgutil.LSN) (pgutil.LSN, error) {
	self, err := c.status(ctx)
	if err != nil {
		return 0, err
	}
	rule := self.GetCurrentPosition().GetPosition().GetDecision()
	if !commonconsensus.RuleNamesLeader(rule, self.GetId()) {
		return 0, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "this pooler is not the leader under its decided rule %s",
			commonconsensus.FormatRuleNumber(rule.GetRuleNumber()))
	}

	// Cancelling on return releases the members still being asked.
	ctx, cancel := context.WithTimeout(ctx, c.pm.topoClient.GetRemoteOperationTimeout())
	defer cancel()
	asked := 0
	// Buffered for every member, so that none blocks once this returns.
	answers := make(chan *clustermetadatapb.ConsensusStatus, len(rule.GetCohortMembers()))
	for _, id := range rule.GetCohortMembers() {
		if commonconsensus.RuleNamesLeader(rule, id) {
			continue
		}
		asked++
		go func() {
			// A member that cannot be found or does not answer holds nothing.
			status, _ := c.memberStatus(ctx, id)
			answers <- status
		}()
	}

	statuses := []*clustermetadatapb.ConsensusStatus{self}
	durable, err := commonconsensus.DurableLSN(rule, statuses)
	for ; asked > 0 && (err != nil || durable < target); asked-- {
		if status := <-answers; status != nil {
			statuses = append(statuses, status)
			durable, err = commonconsensus.DurableLSN(rule, statuses)
		}
	}
	return durable, err
}

// askMember is memberStatus: it finds cohort member id in the topology and
// asks it for its consensus status.
func (c *catalogStore) askMember(ctx context.Context, id *clustermetadatapb.ID) (*clustermetadatapb.ConsensusStatus, error) {
	pm := c.pm
	if pm.config == nil || pm.config.ManagerClient == nil {
		return nil, mterrors.New(mtrpcpb.Code_UNAVAILABLE, "this pooler has no client to ask its cohort with")
	}
	member, err := pm.topoClient.GetMultipooler(ctx, id)
	if err != nil {
		return nil, err
	}
	resp, err := pm.config.ManagerClient.Status(ctx, member.Multipooler, &multipoolermanagerdatapb.StatusRequest{})
	if err != nil {
		return nil, err
	}
	if resp.GetConsensusStatus() == nil {
		return nil, mterrors.New(mtrpcpb.Code_UNAVAILABLE, "the member reported no consensus status")
	}
	return resp.GetConsensusStatus(), nil
}
