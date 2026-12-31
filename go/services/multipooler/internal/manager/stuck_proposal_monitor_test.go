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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus/consensustest"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
)

// newStuckProposalTestManager returns a manager for the primary self, which has promised
// the term promised unless that is 0.
func newStuckProposalTestManager(t *testing.T, self *clustermetadatapb.ID, rules *fakeRuleStore, promised int64) *MultipoolerManager {
	t.Helper()
	dir := t.TempDir()
	promises := consensus.NewConsensusPromises(dir, self)
	if promised != 0 {
		consensustest.SeedTerm(t, dir, &clustermetadatapb.TermRevocation{
			RevokedBelowTerm: promised,
			OutgoingRule:     &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
		})
		_, err := promises.Load()
		require.NoError(t, err)
	}
	return newTestManager(t, withServiceID(self), withPromises(promises), withRuleStore(rules),
		withRecord(newRecordFromProto(&clustermetadatapb.Multipooler{
			Id: self, Type: clustermetadatapb.PoolerType_PRIMARY,
			RoutingState: &clustermetadatapb.RoutingState{Role: clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY},
		})))
}

// TestDetermineRemedialAction_DecideStuckProposal: only the unrevoked leader that is
// running as a primary finishes a stuck proposal, and only once a quorum holds it.
func TestDetermineRemedialAction_DecideStuckProposal(t *testing.T) {
	self := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "test-pooler"}
	other := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "other-pooler"}
	rule := func(term, subterm int64, leader *clustermetadatapb.ID) *clustermetadatapb.ShardRule {
		return &clustermetadatapb.ShardRule{
			RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: term, LeaderSubterm: subterm},
			LeaderId:      leader,
			CohortMembers: []*clustermetadatapb.ID{self, other},
		}
	}
	tests := []struct {
		name      string
		leader    *clustermetadatapb.ID
		mode      pgmode.Mode
		promised  int64
		hasQuorum bool
		want      bool
	}{
		{name: "leader whose proposal has a quorum", leader: self, mode: pgmode.Primary, hasQuorum: true, want: true},
		{name: "no quorum holds it yet", leader: self, mode: pgmode.Primary},
		{name: "the proposal names another leader", leader: other, mode: pgmode.Primary, hasQuorum: true},
		{name: "postgres is a standby", leader: self, mode: pgmode.InRecovery, hasQuorum: true},
		{name: "a later term was promised", leader: self, mode: pgmode.Primary, promised: 6, hasQuorum: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pos := &clustermetadatapb.PoolerPosition{Position: &clustermetadatapb.RulePosition{
				Decision: rule(5, 0, self), Proposal: rule(5, 1, tt.leader),
			}}
			frs := &fakeRuleStore{pos: pos, stuckProposalHasQuorum: tt.hasQuorum}
			pm := newStuckProposalTestManager(t, self, frs, tt.promised)
			got := pm.determineRemedialAction(t.Context(), postgresState{pgctldAvailable: true, postgresRunning: true, pgMode: tt.mode})
			if tt.want {
				assert.Equal(t, remedialActionDecideStuckProposal, got)
			} else {
				assert.NotEqual(t, remedialActionDecideStuckProposal, got)
			}
		})
	}
}

// TestShouldDecideStuckProposal_DecidedRuleCostsNothing: the usual tick has no proposal, so
// it must neither wait nor query postgres to find that out.
func TestShouldDecideStuckProposal_DecidedRuleCostsNothing(t *testing.T) {
	self := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "test-pooler"}
	frs := &fakeRuleStore{stuckProposalHasQuorum: true, pos: &clustermetadatapb.PoolerPosition{
		Position: &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{
			RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 5}, LeaderId: self, CohortMembers: []*clustermetadatapb.ID{self},
		}},
	}}
	pm := newStuckProposalTestManager(t, self, frs, 0)
	assert.False(t, pm.shouldDecideStuckProposal(t.Context(), postgresState{pgMode: pgmode.Primary}, commonconsensus.ConsensusRoleLeader))
	assert.Zero(t, frs.checkProposalHeldByQuorumCalls)
}

// TestTakeRemedialAction_DecideStuckProposal: orchestrators hear about a decided rule at once,
// and nothing is announced when the decision failed.
func TestTakeRemedialAction_DecideStuckProposal(t *testing.T) {
	self := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "test-pooler"}
	for name, tt := range map[string]struct {
		decideErr      error
		wantBroadcasts int
	}{
		"decided":             {wantBroadcasts: 1},
		"the decision failed": {decideErr: errors.New("boom")},
	} {
		t.Run(name, func(t *testing.T) {
			frs := &fakeRuleStore{decideStuckProposalErr: tt.decideErr}
			pm := newStuckProposalTestManager(t, self, frs, 0)
			pm.healthStreamer = newHealthStreamer(pm.logger, self, "default", "0-inf")
			_, broadcasts := pm.healthStreamer.subscribe()
			lockCtx, err := pm.actionLock.Acquire(t.Context(), "test")
			require.NoError(t, err)
			defer pm.actionLock.Release(lockCtx)

			require.NoError(t, pm.takeRemedialAction(lockCtx, remedialActionDecideStuckProposal, postgresState{pgMode: pgmode.Primary}))
			assert.True(t, frs.decideStuckProposalCalled)
			assert.Len(t, broadcasts, tt.wantBroadcasts)
		})
	}
}

// TestTakeRemedialAction_DecideStuckProposalUpdatesSlots: the cohort change that left the
// proposal stuck never got to its slot updates, so deciding it must make them. That includes
// a decision whose write times out: it can still complete, and then nothing is stuck.
func TestTakeRemedialAction_DecideStuckProposalUpdatesSlots(t *testing.T) {
	for name, decideErr := range map[string]error{"decided": nil, "the decision times out": context.DeadlineExceeded} {
		t.Run(name, func(t *testing.T) { testDecideStuckProposalUpdatesSlots(t, decideErr) })
	}
}

func testDecideStuckProposalUpdatesSlots(t *testing.T, decideErr error) {
	t.Helper()
	pooler := func(name string) *clustermetadatapb.ID {
		return &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: name}
	}
	self := pooler("test-pooler")
	rule := func(subterm int64, cohort ...*clustermetadatapb.ID) *clustermetadatapb.ShardRule {
		return &clustermetadatapb.ShardRule{
			RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 5, LeaderSubterm: subterm},
			LeaderId:   self, CohortMembers: cohort,
		}
	}
	// The stuck proposal removes replica-b.
	frs := &fakeRuleStore{decideStuckProposalErr: decideErr, pos: &clustermetadatapb.PoolerPosition{Position: &clustermetadatapb.RulePosition{
		Decision: rule(0, self, pooler("replica-a"), pooler("replica-b")),
		Proposal: rule(1, self, pooler("replica-a")),
	}}}
	m := mock.NewQueryService()
	m.AddQueryPatternOnce("SELECT EXISTS", mock.MakeQueryResult([]string{"exists"}, [][]any{{true}}))
	m.AddQueryPatternOnce("ALTER SYSTEM SET synchronized_standby_slots = 'mg_replica_a'$", mock.MakeQueryResult(nil, nil))
	expectReloadConfig(m)
	pm, _ := setupManagerWithMockDB(t, m, frs)
	enableSlotBasedReplication(pm)

	lockCtx, err := pm.actionLock.Acquire(t.Context(), "test")
	require.NoError(t, err)
	defer pm.actionLock.Release(lockCtx)

	require.NoError(t, pm.takeRemedialAction(lockCtx, remedialActionDecideStuckProposal, postgresState{pgMode: pgmode.Primary}))
	assert.True(t, frs.decideStuckProposalCalled)
	assert.NoError(t, m.ExpectationsWereMet())
}

// TestShouldDecideStuckProposal_LaterTermPromised: a leader that promised a later term must
// not finish a rule it gave up, even while its role still says leader.
func TestShouldDecideStuckProposal_LaterTermPromised(t *testing.T) {
	self := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "test-pooler"}
	rule := func(subterm int64) *clustermetadatapb.ShardRule {
		return &clustermetadatapb.ShardRule{
			RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 5, LeaderSubterm: subterm},
			LeaderId:   self, CohortMembers: []*clustermetadatapb.ID{self},
		}
	}
	frs := &fakeRuleStore{stuckProposalHasQuorum: true, pos: &clustermetadatapb.PoolerPosition{
		Position: &clustermetadatapb.RulePosition{Decision: rule(0), Proposal: rule(1)},
	}}
	pm := newStuckProposalTestManager(t, self, frs, 6)
	assert.False(t, pm.shouldDecideStuckProposal(t.Context(), postgresState{pgMode: pgmode.Primary}, commonconsensus.ConsensusRoleLeader))
	assert.Zero(t, frs.checkProposalHeldByQuorumCalls)
}

// TestTakeRemedialAction_SlotFailuresDoNotStopTheDecision: slot updates are best-effort, and
// failing to create one doesn't stop the list from being updated either.
func TestTakeRemedialAction_SlotFailuresDoNotStopTheDecision(t *testing.T) {
	self := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "test-pooler"}
	replica := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "replica-a"}
	frs := &fakeRuleStore{pos: &clustermetadatapb.PoolerPosition{Position: &clustermetadatapb.RulePosition{
		Proposal: &clustermetadatapb.ShardRule{
			RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 5}, LeaderId: self,
			CohortMembers: []*clustermetadatapb.ID{self, replica},
		},
	}}}
	m := mock.NewQueryService()
	m.AddQueryPatternOnceWithError("SELECT EXISTS", errors.New("boom"))
	m.AddQueryPatternOnceWithError("ALTER SYSTEM SET synchronized_standby_slots", errors.New("boom"))
	pm, _ := setupManagerWithMockDB(t, m, frs)
	enableSlotBasedReplication(pm)

	lockCtx, err := pm.actionLock.Acquire(t.Context(), "test")
	require.NoError(t, err)
	defer pm.actionLock.Release(lockCtx)
	require.NoError(t, pm.takeRemedialAction(lockCtx, remedialActionDecideStuckProposal, postgresState{pgMode: pgmode.Primary}))
	assert.NoError(t, m.ExpectationsWereMet(), "both slot updates were tried")
	assert.True(t, frs.decideStuckProposalCalled)
}
