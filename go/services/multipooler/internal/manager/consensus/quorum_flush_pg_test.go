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

package consensus

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/tools/executil"
	"github.com/multigres/multigres/go/tools/pgutil"
)

// walReceiver is a pg_receivewal that flushes the test postgres's WAL to disk and
// reports it, as a standby does. Pausing it makes it a standby that is connected but
// acknowledges nothing.
type walReceiver struct {
	t   *testing.T
	cmd *executil.Cmd
}

func startWALReceiver(t *testing.T, appName string) *walReceiver {
	t.Helper()
	r := launchWALReceiver(t, appName, "--synchronous")
	waitForQuery(t, "SELECT count(*)::text FROM pg_stat_replication WHERE state = 'streaming' AND flush_lsn IS NOT NULL AND application_name = '"+appName+"'",
		"1", "the receiver never started streaming")
	return r
}

// launchWALReceiver starts a pg_receivewal without waiting for it to stream. Without
// --synchronous it never reports what it has flushed.
func launchWALReceiver(t *testing.T, appName string, args ...string) *walReceiver {
	t.Helper()
	dir := t.TempDir()
	args = append(args, "--no-loop", "-D", dir,
		"-d", "host="+pgTestFixture.socketDir+" user=postgres application_name="+appName)
	cmd := executil.Command(context.Background(), "pg_receivewal", args...)
	require.NoError(t, cmd.Start())
	// Paused, it would otherwise outlive this process, and hold up the shutdown of postgres.
	runIfTestProcessDies(dir, "pkill", "-KILL", "-f", dir)
	r := &walReceiver{t: t, cmd: cmd}
	t.Cleanup(func() {
		r.resume() // a paused process cannot act on SIGTERM
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, stopped := cmd.Stop(ctx)
		assert.True(t, stopped)
		// Its walsender must be gone before the next test counts standbys.
		waitForQuery(t, "SELECT count(*)::text FROM pg_stat_replication WHERE application_name = '"+appName+"'",
			"0", "the receiver's walsender never exited")
	})
	return r
}

func (r *walReceiver) pause()  { require.NoError(r.t, r.cmd.Suspend()) }
func (r *walReceiver) resume() { require.NoError(r.t, r.cmd.Resume()) }

// startLeaderWithStandbys decides a first rule for cohort, led by its first member, then
// starts a standby for each of standbys. The rule store it returns belongs to that leader, and
// its writes wait for the standbys.
func startLeaderWithStandbys(ctx context.Context, t *testing.T, cohort []*clustermetadatapb.ID, standbys ...*clustermetadatapb.ID) (*ruleStore, []*walReceiver) {
	t.Helper()
	resetRuleStoreTables(ctx, t)
	noStandbys, conn := newTestRuleStore(ctx, t) // so the first rule needs no standbys
	t.Cleanup(func() { conn.Close() })
	_, err := noStandbys.UpdateRule(ctx, NewRuleUpdate(1, testPoolerID(t, "zone1", "coordinator-1"), "promotion", "bootstrap", time.Now()).
		WithLeader(cohort[0]).WithCohort(cohort).WithSkipOutgoingQuorum())
	require.NoError(t, err)

	receivers := make([]*walReceiver, len(standbys))
	for i, id := range standbys {
		receivers[i] = startWALReceiver(t, topoclient.ClusterIDString(id))
	}
	t.Cleanup(func() { resetGUCSettings(t) }) // before the receivers stop
	rs, _ := newTestRuleStoreWithRealSSM(t, cohort[0])
	return rs, receivers
}

// waitForQuery runs a query until it returns want. Unlike a condition of require.Eventually, it
// runs on the test's own goroutine, so a failing query ends the test at once.
func waitForQuery(t *testing.T, sql, want, message string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for got := queryText(t, sql); got != want; got = queryText(t, sql) {
		require.True(t, time.Now().Before(deadline), "%s: want %q, last got %q", message, want, got)
		time.Sleep(20 * time.Millisecond)
	}
}

// queryText runs a query that returns one text value, on a connection of its own.
func queryText(t *testing.T, sql string) string {
	t.Helper()
	return pgTestFixture.queryText(t, sql)
}

func (f *pgPostgresFixture) queryText(t *testing.T, sql string) string {
	t.Helper()
	// Not the test's context: cleanups call this after it has ended.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := f.newClientConn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	results, err := conn.QueryArgs(ctx, sql)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Len(t, results[0].Rows, 1)
	return string(results[0].Rows[0].Values[0])
}

// writeWAL commits something and returns a position past it. The commit does not wait
// for standbys, whatever the current setting.
func writeWAL(t *testing.T) pgutil.LSN {
	t.Helper()
	queryText(t, "SELECT pg_logical_emit_message(false, 'test', 'x', true)::text")
	lsn, err := pgutil.ParseLSN(queryText(t, "SELECT pg_current_wal_flush_lsn()::text"))
	require.NoError(t, err)
	return lsn
}

func flushTestPolicy(t *testing.T, required int32, names ...string) commonconsensus.PolicyWithCohort {
	t.Helper()
	cohort := make([]*clustermetadatapb.ID, len(names))
	for i, name := range names {
		cohort[i] = testPoolerID(t, "zone1", name)
	}
	pc, err := commonconsensus.NewPolicyWithCohort(cohort, &clustermetadatapb.DurabilityPolicy{
		PolicyName: "AT_LEAST_N", QuorumType: clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N, RequiredCount: required,
	})
	require.NoError(t, err)
	return pc
}

// cancelStandbyWaits runs update, cancelling every wait for the standbys until it returns.
// That leaves the rule it writes a proposal. A decision written without checking the standbys
// would wait too, and be cancelled the same way.
func cancelStandbyWaits(t *testing.T, update func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- update() }()
	cancelled := false
	timeout := time.After(10 * time.Second)
	for {
		select {
		case err := <-done:
			require.True(t, cancelled, "the proposal never waited for the standby")
			return err
		case <-timeout:
			require.Fail(t, "the update never returned")
		case <-time.After(10 * time.Millisecond):
			if queryText(t, "SELECT count(pg_cancel_backend(pid))::text FROM pg_stat_activity WHERE wait_event = 'SyncRep'") != "0" {
				cancelled = true
			}
		}
	}
}

// TestCheckQuorumFlushed_PG: only cohort members that have flushed the WAL count, however
// many standbys are connected.
func TestCheckQuorumFlushed_PG(t *testing.T) {
	skipIfNoPG(t)
	ctx := t.Context()
	_, ssm := newTestRuleStoreWithRealSSM(t, testPoolerID(t, "zone1", "leader"))
	eventually := func(pc commonconsensus.PolicyWithCohort, lsn pgutil.LSN) {
		t.Helper()
		require.Eventually(t, func() bool { return ssm.CheckQuorumFlushed(ctx, pc, lsn) == nil }, 10*time.Second, 10*time.Millisecond)
	}
	refused := func(pc commonconsensus.PolicyWithCohort, lsn pgutil.LSN) {
		t.Helper()
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(ssm.CheckQuorumFlushed(ctx, pc, lsn)))
	}
	pair := flushTestPolicy(t, 2, "leader", "standby-1")

	refused(pair, writeWAL(t)) // no standby at all
	require.NoError(t, ssm.CheckQuorumFlushed(ctx, flushTestPolicy(t, 1, "leader", "standby-1"), writeWAL(t)),
		"the primary alone satisfies a policy of one")

	standby := startWALReceiver(t, "zone1_standby-1")
	startWALReceiver(t, "backup") // not a pooler name
	eventually(pair, writeWAL(t))
	refused(flushTestPolicy(t, 3, "leader", "standby-1", "standby-2"), writeWAL(t))

	// Connected and named, but not in the cohort. Nor is the primary, in the second.
	refused(flushTestPolicy(t, 2, "leader", "standby-2"), writeWAL(t))
	refused(flushTestPolicy(t, 2, "standby-1", "standby-2"), writeWAL(t))

	held := writeWAL(t)
	eventually(pair, held)
	standby.pause()
	missing := writeWAL(t)
	refused(pair, missing)
	require.NoError(t, ssm.CheckQuorumFlushed(ctx, pair, held), "what it flushed before still counts")
	standby.resume()
	eventually(pair, missing)
}

// TestCheckQuorumFlushed_PG_NoFlushReportedYet: a standby that was sent the WAL but has not
// reported a flush does not count. A real one is in this state just after it connects.
func TestCheckQuorumFlushed_PG_NoFlushReportedYet(t *testing.T) {
	skipIfNoPG(t)
	_, ssm := newTestRuleStoreWithRealSSM(t, testPoolerID(t, "zone1", "leader"))
	launchWALReceiver(t, "zone1_standby-1")

	lsn := writeWAL(t)
	waitForQuery(t, "SELECT count(*)::text FROM pg_stat_replication WHERE state = 'streaming' AND flush_lsn IS NULL AND sent_lsn >= '"+lsn.String()+"'",
		"1", "the receiver was never sent the WAL")

	err := ssm.CheckQuorumFlushed(t.Context(), flushTestPolicy(t, 2, "leader", "standby-1"), lsn)
	assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
}

// TestCheckQuorumFlushed_PG_DivergedStandby: a standby whose own WAL goes past the point where
// this primary's timeline began reports all of it as flushed when it connects, including
// positions where this primary wrote something else. It does not count.
func TestCheckQuorumFlushed_PG_DivergedStandby(t *testing.T) {
	skipIfNoPG(t)
	newServer := func() *pgPostgresFixture {
		f, err := newPostgresFixture("diverged_pg_test-*")
		require.NoError(t, err)
		t.Cleanup(func() {
			stopSharedPostgres(f)
			os.RemoveAll(f.dataDir)
		})
		return f
	}
	startAsStandby := func(f *pgPostgresFixture) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(f.pgDataDir, "standby.signal"), nil, 0o600))
		require.NoError(t, startPostgres(f))
	}

	// The new primary is a copy of the old one, promoted.
	oldPrimary, newPrimary := newServer(), newServer()
	require.NoError(t, initPostgres(oldPrimary))
	require.NoError(t, startPostgres(oldPrimary))
	stopSharedPostgres(oldPrimary)
	out, err := executil.Command(t.Context(), "cp", "-Rp", oldPrimary.pgDataDir, newPrimary.pgDataDir).CombinedOutput()
	require.NoError(t, err, string(out))
	startAsStandby(newPrimary)
	require.Equal(t, "true", newPrimary.queryText(t, "SELECT pg_promote()::text"))

	// The old one writes more WAL that the new one never has, then follows it.
	require.NoError(t, startPostgres(oldPrimary))
	oldPrimary.queryText(t, "SELECT pg_logical_emit_message(false, 'test', repeat('x', 1000000), true)::text")
	stopSharedPostgres(oldPrimary)
	conf, err := os.OpenFile(filepath.Join(oldPrimary.pgDataDir, "postgresql.auto.conf"), os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = conf.WriteString("primary_conninfo = 'host=" + newPrimary.socketDir + " user=postgres application_name=zone1_standby-1'\n" +
		"wal_retrieve_retry_interval = '100ms'\n") // it reconnects over and over
	require.NoError(t, err)
	require.NoError(t, conf.Close())
	newPrimary.queryText(t, "SELECT pg_logical_emit_message(false, 'test', 'x', true)::text")
	lsn, err := pgutil.ParseLSN(newPrimary.queryText(t, "SELECT pg_current_wal_flush_lsn()::text"))
	require.NoError(t, err)
	startAsStandby(oldPrimary)

	conn, err := newPrimary.newClientConn(t.Context())
	require.NoError(t, err)
	defer conn.Close()
	ssm := newSyncStandbyManager(slog.New(slog.DiscardHandler), &connQueryService{conn: conn}, testPoolerID(t, "zone1", "leader"))
	pair := flushTestPolicy(t, 2, "leader", "standby-1")
	deadline := time.Now().Add(20 * time.Second)
	for seen := 0; seen < 3; time.Sleep(time.Millisecond) {
		err := ssm.CheckQuorumFlushed(t.Context(), pair, lsn)
		require.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err), "%v", err)
		if strings.Contains(err.Error(), "was not sent that WAL") {
			seen++
		}
		require.True(t, time.Now().Before(deadline), "the standby was never seen reporting its own WAL")
	}
}

// TestRuleStorePG_CancelledWaitLeavesTheRuleUndecided: PostgreSQL reports success for a
// commit whose wait for the standbys was cancelled. A rule written by one must stay a
// proposal, and is decided without being written again once the standby holds it.
func TestRuleStorePG_CancelledWaitLeavesTheRuleUndecided(t *testing.T) {
	skipIfNoPG(t)
	ctx := withTestActionLock(t)

	leader, follower := testPoolerID(t, "zone1", "leader"), testPoolerID(t, "zone1", "standby-1")
	coordinator := testPoolerID(t, "zone1", "coordinator-1")
	rs, standbys := startLeaderWithStandbys(ctx, t, []*clustermetadatapb.ID{leader, follower}, follower)
	standby := standbys[0]
	rs.quorum.waitTimeout = 200 * time.Millisecond
	update := func() error {
		_, err := rs.UpdateRule(ctx, NewRuleUpdate(1, coordinator, "config_change", "test", time.Now()))
		return err
	}
	require.NoError(t, update(), "with a working standby the rule is decided")

	standby.pause()
	updateErr := cancelStandbyWaits(t, update)
	require.ErrorContains(t, updateErr, "rule 1.2 stays undecided")

	pos, err := rs.ObservePosition(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(2), pos.GetPosition().GetProposal().GetRuleNumber().GetLeaderSubterm(), "the proposal is visible")
	assert.Equal(t, int64(1), pos.GetPosition().GetDecision().GetRuleNumber().GetLeaderSubterm())
	require.ErrorContains(t, rs.CheckProposalHeldByQuorum(ctx), "zone1_standby-1 has flushed only up to")
	require.ErrorContains(t, rs.DecideOwnStuckProposal(ctx), "stays undecided")

	standby.resume()
	require.Eventually(t, func() bool { return rs.CheckProposalHeldByQuorum(ctx) == nil }, 10*time.Second, 10*time.Millisecond)
	require.NoError(t, rs.DecideOwnStuckProposal(ctx))
	pos, err = rs.ObservePosition(ctx)
	require.NoError(t, err)
	assert.True(t, commonconsensus.IsRuleDecided(pos.GetPosition()))
	assert.Equal(t, int64(2), pos.GetPosition().GetDecision().GetRuleNumber().GetLeaderSubterm())
	require.NoError(t, rs.CheckProposalHeldByQuorum(ctx), "nothing is outstanding")
	require.NoError(t, rs.DecideOwnStuckProposal(ctx), "deciding a decided rule does nothing")
	require.NoError(t, update(), "the leader can change the rule again")
}

// TestRuleStorePG_LaggingStandbyStillDecidesTheRule: a standby that holds a stuck proposal
// but always trails the primary's newest WAL is enough to decide the rule.
func TestRuleStorePG_LaggingStandbyStillDecidesTheRule(t *testing.T) {
	skipIfNoPG(t)
	ctx := withTestActionLock(t)

	leader, follower := testPoolerID(t, "zone1", "leader"), testPoolerID(t, "zone1", "standby-1")
	coordinator := testPoolerID(t, "zone1", "coordinator-1")
	rs, standbys := startLeaderWithStandbys(ctx, t, []*clustermetadatapb.ID{leader, follower}, follower)
	standby := standbys[0]
	rs.quorum.waitTimeout = 200 * time.Millisecond
	policy := flushTestPolicy(t, 2, "leader", "standby-1")

	// Leave a proposal undecided: its commit's wait is cancelled while the standby is paused.
	standby.pause()
	updateErr := cancelStandbyWaits(t, func() error {
		_, err := rs.UpdateRule(ctx, NewRuleUpdate(1, coordinator, "config_change", "test", time.Now()))
		return err
	})
	require.ErrorContains(t, updateErr, "stays undecided")
	require.Error(t, rs.CheckProposalHeldByQuorum(ctx), "the standby does not hold the proposal yet")

	// The standby receives the proposal, then falls behind again.
	proposalFlushed := writeWAL(t)
	standby.resume()
	require.Eventually(t, func() bool { return rs.CheckQuorumFlushed(ctx, policy, proposalFlushed) == nil }, 10*time.Second, 10*time.Millisecond)
	standby.pause()
	newest := writeWAL(t)
	require.Error(t, rs.CheckQuorumFlushed(ctx, policy, newest), "the standby trails the newest WAL")

	require.NoError(t, rs.CheckProposalHeldByQuorum(ctx), "the standby holds the proposal")
	decided := make(chan error, 1)
	go func() { decided <- rs.DecideOwnStuckProposal(ctx) }()
	// The decision's own commit still needs the standby.
	time.Sleep(3 * rs.quorum.waitTimeout)
	standby.resume()
	require.NoError(t, <-decided)
	pos, err := rs.ObservePosition(ctx)
	require.NoError(t, err)
	assert.True(t, commonconsensus.IsRuleDecided(pos.GetPosition()))
}

// TestCheckDurable_PG_WhileAMemberIsBeingAdded: the leader's change to add a standby is stuck,
// but writes go on. Those are durable once the old cohort's quorum holds them too, before
// anyone decides the change.
func TestCheckDurable_PG_WhileAMemberIsBeingAdded(t *testing.T) {
	skipIfNoPG(t)
	ctx := withTestActionLock(t)

	leader, old, added := idAt("leader"), idAt("old"), idAt("added")
	rs, standbys := startLeaderWithStandbys(ctx, t, []*clustermetadatapb.ID{leader, old}, old, added)
	oldStandby := standbys[0]
	rs.quorum.waitTimeout = 200 * time.Millisecond
	cm := newConsensusManager(leader, NewConsensusPromises(t.TempDir(), leader), rs, nil)

	oldStandby.pause()
	err := cancelStandbyWaits(t, func() error {
		_, err := rs.UpdateRule(ctx, NewRuleUpdate(1, testPoolerID(t, "zone1", "coordinator-1"), "cohort_add", "test", time.Now()).
			WithCohort([]*clustermetadatapb.ID{leader, old, added}))
		return err
	})
	require.ErrorContains(t, err, "rule 1.1 stays undecided")
	requireStuck := func() {
		t.Helper()
		pos, err := rs.ObservePosition(ctx)
		require.NoError(t, err)
		require.False(t, commonconsensus.IsRuleDecided(pos.GetPosition()))
	}

	// The added standby holds the later write, which would be enough under the new rule alone.
	written := writeWAL(t)
	require.Eventually(t, func() bool {
		return rs.CheckQuorumFlushed(ctx, flushTestPolicy(t, 2, "leader", "old", "added"), written) == nil
	}, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(cm.CheckDurable(ctx, written)))
	require.Error(t, rs.CheckProposalHeldByQuorum(ctx))
	requireStuck()

	oldStandby.resume()
	require.Eventually(t, func() bool { return cm.CheckDurable(ctx, written) == nil }, 10*time.Second, 10*time.Millisecond)
	require.NoError(t, rs.CheckProposalHeldByQuorum(ctx), "it comes before the write in the WAL")
	requireStuck()

	require.NoError(t, rs.DecideOwnStuckProposal(ctx))
	require.NoError(t, cm.CheckDurable(ctx, written), "deciding the rule changes nothing for it")
}

// hangUpQueryService runs each query on its own connection and drops that connection if the
// context ends first, as the admin pool does. Postgres doesn't notice, so a COMMIT that is
// waiting for standbys keeps waiting, and keeps its row locks.
type hangUpQueryService struct {
	*connQueryService
}

func (s *hangUpQueryService) QueryAdminArgs(ctx context.Context, query string, args ...any) (*sqltypes.Result, error) {
	conn, err := pgTestFixture.newClientConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.ForceClose() })
	defer stop()
	return (&connQueryService{conn: conn}).QueryAdminArgs(ctx, query, args...)
}

// TestRuleStorePG_LagLongerThanTheProofRefresh: a rule that was stuck for a while has an old
// quorum proof. If the standbys lag too much to get a newer one, the rule must still be
// decided, with the old proof.
func TestRuleStorePG_LagLongerThanTheProofRefresh(t *testing.T) {
	skipIfNoPG(t)
	ctx := withTestActionLock(t)

	leader, follower := testPoolerID(t, "zone1", "leader"), testPoolerID(t, "zone1", "standby-1")
	cohort := []*clustermetadatapb.ID{leader, follower}
	base, standbys := startLeaderWithStandbys(ctx, t, cohort, follower)
	standby := standbys[0]
	conn, err := pgTestFixture.newClientConn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	seedStuckProposal(ctx, t, conn, 4, leader, cohort, testBootstrapPolicy())
	rs := NewRuleStore(slog.New(slog.DiscardHandler), &hangUpQueryService{&connQueryService{conn: conn}}, base.syncStandby)
	rs.quorum.refreshAfter = time.Nanosecond
	rs.quorum.refreshTimeout = 200 * time.Millisecond
	var proofs []pgutil.LSN
	rs.onProposalAcked = func(_ context.Context, lsn pgutil.LSN, _ time.Time) { proofs = append(proofs, lsn) }

	// The standby gets the proposal, then falls behind the leader's newer WAL.
	require.Eventually(t, func() bool { return rs.CheckProposalHeldByQuorum(ctx) == nil }, 10*time.Second, 10*time.Millisecond)
	checked := rs.quorum.remembered.position.lsn
	standby.pause()
	writeWAL(t)

	decided := make(chan error, 1)
	go func() { decided <- rs.DecideOwnStuckProposal(ctx) }()
	time.Sleep(3 * rs.quorum.refreshTimeout) // longer than the refresh waits
	standby.resume()
	require.NoError(t, <-decided)
	assert.Equal(t, []pgutil.LSN{checked}, proofs, "the old proof stands")
	pos, err := rs.ObservePosition(ctx)
	require.NoError(t, err)
	assert.True(t, commonconsensus.IsRuleDecided(pos.GetPosition()))
}
