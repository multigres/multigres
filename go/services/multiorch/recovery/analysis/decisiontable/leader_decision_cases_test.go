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

package decisiontable

import (
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multiorch/internal/snapshot"
	"github.com/multigres/multigres/go/services/multiorch/recovery/analysis"
)

// situation is where a leader stands in consensus: its WAL rule, a rule it was
// told by RPC, a recruit it accepted, and the shard's rule, set together as one
// consistent scenario.
type situation int

const (
	// It leads: its WAL holds the shard's decided rule naming it.
	sitLeads situation = iota
	// It leads, with its own rule change (e.g. adding a cohort member) proposed
	// in its WAL, waiting on follower acks.
	sitOwnChangePending
	// A failover onto it from another leader: recruited for term 6 and told
	// its rule by Promote, which hasn't written it to its WAL.
	sitToldToTakeOver
	// As sitToldToTakeOver, with the new rule proposed in its WAL.
	sitTakeoverProposed
	// It led term 5, was recruited for term 6, and told it leads again.
	sitRePromoted
	// It led term 5 and accepted another coordinator's recruit for term 6,
	// which hasn't named a new leader yet.
	sitRecruitedByOther
)

var allSituations = []situation{
	sitLeads, sitOwnChangePending, sitToldToTakeOver, sitTakeoverProposed,
	sitRePromoted, sitRecruitedByOther,
}

// postgresState is what the leader reports about its postgres.
type postgresState int

const (
	pgPrimary postgresState = iota
	pgStandby
	// pg_promote is running.
	pgPromoting
	// Running but not answering pg_isready, for leaderCase.silentFor.
	pgSilent
	// Not running.
	pgDown
)

// followerState is what a follower reports about its replication from the
// leader.
type followerState int

const (
	fsStreaming followerState = iota
	// Configured for the leader, but nothing received from it for a long time.
	fsStaleKeepalive
	// Configured for the leader, with no WAL receiver running.
	fsNotStreaming
	// Streaming from some other primary.
	fsOtherPrimary
	// Reports itself cohort-ineligible.
	fsIneligible
	// Not seen by multiorch for a long time.
	fsNotSeen
	// Accepted a recruit for a newer term, leaderCase.recruitAge ago, from a
	// coordinator that hasn't named a leader; replication stopped.
	fsRecruited
	// An earlier leader still running as a primary under its own older rule.
	fsOldLeader
	// A standby with no primary configured.
	fsUnconfigured
)

var allFollowerStates = []followerState{
	fsStreaming, fsStaleKeepalive, fsNotStreaming, fsOtherPrimary, fsIneligible, fsNotSeen,
	fsRecruited, fsOldLeader, fsUnconfigured,
}

// stepDown is how the leader asks to be replaced.
type stepDown int

const (
	stepDownNone stepDown = iota
	// It reports itself cohort-ineligible (e.g. shutting down).
	stepDownIneligible
	// It requests demotion for its current term (e.g. a switchover).
	stepDownRequested
	// It requests demotion for a term it no longer leads.
	stepDownRequestedEarlierTerm
)

// cohortPolicy is the shard's cohort and durability policy.
type cohortPolicy int

const (
	// Three members in one cell; any two must ack.
	policyAny2of3 cohortPolicy = iota
	// Three members in one cell; all must ack.
	policyAll3
	// Five members in one cell; any three must ack.
	policyAny3of5
	// Three members; the leader and follower-1 share a cell, follower-2 is in
	// another, and acks must span two cells.
	policyTwoCells
)

func (p cohortPolicy) String() string {
	switch p {
	case policyAny2of3:
		return "2-of-3"
	case policyAll3:
		return "3-of-3"
	case policyAny3of5:
		return "3-of-5"
	case policyTwoCells:
		return "2-cells"
	}
	panic(fmt.Sprintf("unknown policy %d", int(p)))
}

// followerCount is how many followers the policy's cohort has.
func (p cohortPolicy) followerCount() int {
	if p == policyAny3of5 {
		return 4
	}
	return 2
}

// requiredCount is how many members must confirm a write under p.
func (p cohortPolicy) requiredCount() int {
	switch p {
	case policyAll3, policyAny3of5:
		return 3
	}
	return 2
}

// durabilityPolicy is p as a rule's durability policy.
func (p cohortPolicy) durabilityPolicy() *clustermetadatapb.DurabilityPolicy {
	atLeast := func(n int32) *clustermetadatapb.DurabilityPolicy {
		return &clustermetadatapb.DurabilityPolicy{QuorumType: clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N, RequiredCount: n}
	}
	switch p {
	case policyAny2of3:
		return atLeast(2)
	case policyAll3, policyAny3of5:
		return atLeast(3)
	case policyTwoCells:
		return &clustermetadatapb.DurabilityPolicy{QuorumType: clustermetadatapb.QuorumType_QUORUM_TYPE_MULTI_CELL_AT_LEAST_N, RequiredCount: 2}
	}
	panic(fmt.Sprintf("unknown policy %d", int(p)))
}

// ruleDefect plants a rule that no correct run of the protocol produces.
type ruleDefect int

const (
	defectNone ruleDefect = iota
	// follower-2 holds a different rule with the shard rule's number, naming
	// itself as leader.
	defectSameNumberOtherLeader
	// follower-2 holds the shard rule's number with a different cohort.
	defectSameNumberOtherCohort
	// follower-2 has a proposal outstanding that is older than its decision.
	defectProposalBehindDecision
	// The shard's rule names a leader outside its cohort.
	defectLeaderOutsideCohort
	// The shard's rule lists follower-1 twice.
	defectDuplicateMember
	// The shard's rule requires more confirmations than it has members.
	defectUnsatisfiablePolicy
	// The shard's rule has a durability policy of unknown type.
	defectUnreadablePolicy
)

// neverSeen as leaderReportAge means multiorch holds no report from the leader.
const neverSeen time.Duration = -1

// oldRule is the default rule age: past every grace period.
const oldRule = time.Hour

// leaderCase is one shard state, centered on its leader. healthyLeader gives
// the defaults.
type leaderCase struct {
	leaderReportAge time.Duration // age of multiorch's latest report from the leader, or neverSeen
	situation       situation
	postgres        postgresState
	silentFor       time.Duration // with pgSilent or pgDown: how long since postgres last answered
	ruleAge         time.Duration // age of the shard's highest rule
	stepDown        stepDown
	tombstoned      bool // the leader finished a graceful shutdown
	noLeader        bool // the shard's rule has a cohort but names no leader
	noRuleYet       bool // no pooler holds a rule: the shard was never bootstrapped
	policy          cohortPolicy
	followers       []followerState
	observer        bool          // a pooler outside the cohort streams from the leader
	quorumCommitAge time.Duration // age of the leader's last quorum commit, which streaming followers copy; 0 if none is reported, commitsAsTheyWouldBe by default
	walArriving     bool          // streaming followers report WAL arriving from the leader just now
	keepaliveAge    time.Duration // how long since a stale-keepalive follower last heard from the leader
	notSeenAge      time.Duration // age of multiorch's latest report from a not-seen follower
	recruitAge      time.Duration // how long ago a recruited follower accepted its recruit
	// Set by realistic: replication from the leader has stopped, and a
	// takeover's recruit reached the followers.
	replicationStopped bool
	followersRecruited bool
	defect             ruleDefect
}

// commitsAsTheyWouldBe as quorumCommitAge has realistic derive the age from
// the rest of the case.
const commitsAsTheyWouldBe time.Duration = -1

// realistic applies what follows from the rest of the case, so that no case
// pairs, say, followers still streaming with a leader whose postgres stopped.
// Every case is made realistic before it is built.
func (c leaderCase) realistic() leaderCase {
	// Replication from the leader stops when its postgres does.
	c.replicationStopped = c.postgres == pgDown
	// A takeover's recruit reaches the followers as well as the leader.
	switch c.situation {
	case sitToldToTakeOver, sitTakeoverProposed, sitRePromoted, sitRecruitedByOther:
		c.followersRecruited = true
	}
	if c.quorumCommitAge == commitsAsTheyWouldBe {
		c.quorumCommitAge = c.derivedQuorumCommitAge()
	}
	return c
}

// derivedQuorumCommitAge is the age of the last quorum commit any pooler
// reports: recent when the shard can commit, and otherwise as old as the
// earliest failure that stopped commits.
func (c leaderCase) derivedQuorumCommitAge() time.Duration {
	stopped := time.Duration(0)
	stop := func(age time.Duration) { stopped = max(stopped, age) }
	switch c.postgres {
	case pgPrimary:
	case pgPromoting:
		stop(c.ruleAge)
	case pgSilent, pgDown:
		stop(c.silentFor)
	default:
		stop(longAgo)
	}
	switch c.situation {
	case sitToldToTakeOver, sitTakeoverProposed, sitRePromoted:
		// The new leader's heartbeat starts once its takeover finishes.
		stop(c.ruleAge)
	case sitRecruitedByOther:
		// Accepting the recruit fenced it.
		stop(longAgo)
	}
	if c.noLeader || c.noRuleYet || c.tombstoned {
		stop(longAgo)
	}
	// Followers that can confirm this leader's writes now.
	acking := 1 // the leader
	otherCell := false
	for i, f := range c.followers {
		if f == fsStreaming {
			acking++
			otherCell = otherCell || i == 1
		}
	}
	quorum := acking >= c.policy.requiredCount()
	if c.policy == policyTwoCells {
		quorum = otherCell
	}
	if !quorum {
		lost := longAgo
		if slices.Contains(c.followers, fsStaleKeepalive) {
			lost = c.keepaliveAge
		}
		if slices.Contains(c.followers, fsRecruited) {
			lost = min(lost, c.recruitAge)
		}
		stop(lost)
	}
	if stopped == 0 {
		return time.Second
	}
	return stopped
}

// longAgo is the default age of anything stale: past every threshold.
const longAgo = time.Hour

// healthyLeader is the base case: a leader seen just now, leading by its own
// decided rule as a primary, with both followers streaming under 2-of-3.
func healthyLeader() leaderCase {
	return leaderCase{
		situation:       sitLeads,
		postgres:        pgPrimary,
		ruleAge:         oldRule,
		policy:          policyAny2of3,
		followers:       []followerState{fsStreaming, fsStreaming},
		keepaliveAge:    longAgo,
		quorumCommitAge: commitsAsTheyWouldBe,
		notSeenAge:      longAgo,
		recruitAge:      longAgo,
		silentFor:       longAgo,
	}
}

// seen reports whether multiorch's report from the leader is fresh enough to
// judge it by.
func (c leaderCase) seen() bool {
	return c.leaderReportAge != neverSeen && c.leaderReportAge <= defaultThresholds().leaderReport
}

// ruleYoungerThan reports whether the shard's rule is younger than d.
func (c leaderCase) ruleYoungerThan(d time.Duration) bool { return c.ruleAge < d }

// thresholds are the analyzer's time limits under the default policy.
type thresholds struct {
	leaderReport     time.Duration // a leader report older than this isn't trusted
	followerReport   time.Duration // a follower report older than this isn't trusted
	keepalive        time.Duration // a follower that hasn't heard from the leader for longer isn't streaming
	connectGrace     time.Duration // followers get this long to reach a new leader; promotions are held as long
	pgResponse       time.Duration // postgres silent longer than this is unhealthy
	quorumCommits    time.Duration // quorum commits older than this have stalled
	recruitAbandoned time.Duration // a follower recruited longer ago, with no leader named, is reconnected
}

// decisionTablePolicy is the default availability policy, built once: building
// it reads configuration defaults, which is slow enough to dominate the sweep.
var decisionTablePolicy = analysis.DefaultAvailabilityPolicy()

// decisionTableThresholds is the time limits of decisionTablePolicy.
var decisionTableThresholds = thresholds{
	leaderReport:     decisionTablePolicy.LeaderLivenessFreshness,
	followerReport:   decisionTablePolicy.FollowerStreamFreshness,
	keepalive:        30 * time.Second, // the analyzer's default; the cases report no wal_receiver_status_interval
	connectGrace:     decisionTablePolicy.ConnectReplicasToNewLeaderGrace,
	pgResponse:       decisionTablePolicy.LeaderPostgresResponseThreshold,
	quorumCommits:    decisionTablePolicy.QuorumCommitStaleAfter,
	recruitAbandoned: decisionTablePolicy.RecruitAbandonedAfter,
}

func defaultThresholds() thresholds { return decisionTableThresholds }

// String lists the thresholds for the golden file.
func (th thresholds) String() string {
	return fmt.Sprintf(`leader report trusted for         %s
follower report trusted for       %s
follower keepalive stale after    %s
followers connect, promotion held %s
postgres silent before unhealthy  %s
quorum commits stalled after      %s
recruit abandoned after           %s
`, th.leaderReport, th.followerReport, th.keepalive, th.connectGrace, th.pgResponse, th.quorumCommits, th.recruitAbandoned)
}

// decisionTableNow is fixed so the table is the same on every run.
var decisionTableNow = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

var (
	dtShardRef = &clustermetadatapb.ShardRef{Database: "db", TableGroup: "tg", Shard: "0"}
	dtLeader   = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "leader-1"}
	dtPrior    = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "prior"}
	dtObserver = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "observer"}
)

const (
	dtLeaderHost = "leader-host"
	dtOtherHost  = "other-host"
	dtPort       = 5432
)

// followerIDs are the IDs of c's followers, in order.
func (c leaderCase) followerIDs() []*clustermetadatapb.ID {
	ids := make([]*clustermetadatapb.ID, len(c.followers))
	for i := range c.followers {
		cell := "zone1"
		if c.policy == policyTwoCells && i == 1 {
			cell = "zone2"
		}
		ids[i] = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: cell, Name: fmt.Sprintf("follower-%d", i+1)}
	}
	return ids
}

// ruleMaker builds the case's rules, which share a creation time, cohort and
// policy.
type ruleMaker struct {
	createdAt time.Time
	cohort    []*clustermetadatapb.ID
	policy    *clustermetadatapb.DurabilityPolicy
}

// rule is a rule at term.subterm naming leader, over the shard's cohort plus
// the leader if it is outside it (an earlier leader).
func (m ruleMaker) rule(term, subterm int64, leader *clustermetadatapb.ID) *clustermetadatapb.ShardRule {
	cohort := m.cohort
	if leader != nil && !slices.ContainsFunc(cohort, func(id *clustermetadatapb.ID) bool { return proto.Equal(id, leader) }) {
		cohort = slices.Concat([]*clustermetadatapb.ID{leader}, cohort)
	}
	return &clustermetadatapb.ShardRule{
		RuleNumber:       &clustermetadatapb.RuleNumber{CoordinatorTerm: term, LeaderSubterm: subterm},
		LeaderId:         leader,
		CohortMembers:    cohort,
		DurabilityPolicy: m.policy,
		CreationTime:     timestamppb.New(m.createdAt),
	}
}

// consensusFor returns, for sit: the shard's decided rule, the leader's WAL
// position, the rule it was told by RPC (or nil), and the recruit it accepted
// (or nil).
func (m ruleMaker) consensusFor(sit situation) (shard, wal, told *clustermetadatapb.RulePosition, recruit *clustermetadatapb.TermRevocation) {
	selfAt5, priorAt5, selfAt6 := m.rule(5, 0, dtLeader), m.rule(5, 0, dtPrior), m.rule(6, 0, dtLeader)
	// A failover keeps the outgoing cohort, so a takeover from prior keeps it.
	takeoverFromPrior := m.rule(6, 0, dtLeader)
	takeoverFromPrior.CohortMembers = priorAt5.GetCohortMembers()
	recruitedFor6 := &clustermetadatapb.TermRevocation{
		RevokedBelowTerm: 6,
		OutgoingRule:     &clustermetadatapb.RuleNumber{CoordinatorTerm: 5},
	}
	decided := func(r *clustermetadatapb.ShardRule) *clustermetadatapb.RulePosition {
		return &clustermetadatapb.RulePosition{Decision: r}
	}
	switch sit {
	case sitLeads:
		return decided(selfAt5), decided(selfAt5), nil, nil
	case sitOwnChangePending:
		return decided(selfAt5), &clustermetadatapb.RulePosition{Decision: selfAt5, Proposal: m.rule(5, 1, dtLeader)}, nil, nil
	case sitToldToTakeOver:
		toldTo := &clustermetadatapb.RulePosition{Decision: priorAt5, Proposal: takeoverFromPrior}
		return decided(priorAt5), decided(priorAt5), toldTo, recruitedFor6
	case sitTakeoverProposed:
		toldTo := &clustermetadatapb.RulePosition{Decision: priorAt5, Proposal: takeoverFromPrior}
		return decided(priorAt5), toldTo, toldTo, recruitedFor6
	case sitRePromoted:
		return decided(selfAt5), decided(selfAt5), &clustermetadatapb.RulePosition{Decision: selfAt5, Proposal: selfAt6}, recruitedFor6
	case sitRecruitedByOther:
		return decided(selfAt5), decided(selfAt5), nil, recruitedFor6
	}
	panic(fmt.Sprintf("unknown situation %d", int(sit)))
}

// buildLeaderCase builds the shard snapshot for c.
func buildLeaderCase(c leaderCase) *snapshot.Shard {
	if c.quorumCommitAge == commitsAsTheyWouldBe {
		panic("buildLeaderCase needs a realistic case")
	}
	if len(c.followers) != c.policy.followerCount() {
		panic(fmt.Sprintf("policy %s needs %d followers, got %d", c.policy, c.policy.followerCount(), len(c.followers)))
	}
	now := decisionTableNow
	followerIDs := c.followerIDs()
	m := ruleMaker{
		createdAt: now.Add(-c.ruleAge),
		cohort:    append([]*clustermetadatapb.ID{dtLeader}, followerIDs...),
		policy:    c.policy.durabilityPolicy(),
	}
	shardRule, wal, told, recruit := m.consensusFor(c.situation)
	if c.noLeader {
		// A coordinator newer than any in the situation, that named no leader.
		shardRule = &clustermetadatapb.RulePosition{Decision: m.rule(7, 0, nil)}
	}

	leader := &multiorchdatapb.PoolerHealthState{
		Multipooler: &clustermetadatapb.Multipooler{
			Id: dtLeader, ShardRef: dtShardRef, Hostname: dtLeaderHost,
			PortMap: map[string]int32{"postgres": dtPort},
		},
		Status: &multipoolermanagerdatapb.Status{},
		ConsensusStatus: &clustermetadatapb.ConsensusStatus{
			Id:              dtLeader,
			CurrentPosition: &clustermetadatapb.PoolerPosition{Position: wal, Lsn: "0/1"},
			TermRevocation:  recruit,
		},
	}
	if told != nil {
		leader.ConsensusStatus.ReplicationPrimary = &clustermetadatapb.ReplicationPrimary{Position: told}
	}
	if c.leaderReportAge != neverSeen {
		leader.LastSeen = timestamppb.New(now.Add(-c.leaderReportAge))
		leader.Status.IsInitialized = true
	}
	setCasePostgres(leader, c.postgres, c.silentFor, now)
	setCaseStepDown(leader, c.stepDown, wal)
	setCaseLeaderQuorumCommit(leader, c.quorumCommitAge, now)

	// The shard's rule is the highest any pooler reports; the followers hold it.
	sa := &snapshot.Shard{
		ShardRef:           dtShardRef,
		Now:                now,
		AvailabilityPolicy: decisionTablePolicy,
		Poolers:            []*multiorchdatapb.PoolerHealthState{leader},
	}
	for i, f := range c.followers {
		sa.Poolers = append(sa.Poolers, caseFollower(i, followerIDs[i], f, shardRule, told, recruit, m, c, now))
	}
	if c.situation == sitToldToTakeOver || c.situation == sitTakeoverProposed {
		// The leader it takes over from, gone since the failover began.
		sa.Poolers = append(sa.Poolers, casePrior(shardRule, now))
	}
	if c.observer {
		sa.Poolers = append(sa.Poolers, caseFollower(len(c.followers), dtObserver, fsStreaming, shardRule, nil, nil, m, c, now))
	}
	if c.tombstoned {
		sa.TombstoneIDs = map[topoclient.ComponentID]struct{}{topoclient.ComponentIDString(dtLeader): {}}
	}
	plantDefect(sa, c.defect, m)
	if c.noRuleYet {
		// Every pooler is up, but none holds a rule; the shard bootstraps with
		// the policy configured for it.
		for _, p := range sa.Poolers {
			p.ConsensusStatus = &clustermetadatapb.ConsensusStatus{Id: p.GetMultipooler().GetId()}
		}
		sa.BootstrapDurabilityPolicy = m.policy
	}
	return sa
}

// plantDefect changes sa's rules to show defect: the shard's rule as every
// pooler holds it, or follower-2's own rule.
func plantDefect(sa *snapshot.Shard, defect ruleDefect, m ruleMaker) {
	if defect == defectNone {
		return
	}
	follower2 := sa.Poolers[2]
	self := follower2.GetMultipooler().GetId()
	setFollower2 := func(pos *clustermetadatapb.RulePosition) {
		follower2.ConsensusStatus.CurrentPosition.Position = pos
	}
	// editShardRule edits, once each, the rules the poolers hold or were told as
	// decisions; poolers share them.
	editShardRule := func(edit func(*clustermetadatapb.ShardRule)) {
		edited := map[*clustermetadatapb.ShardRule]bool{}
		for _, p := range sa.Poolers {
			cs := p.GetConsensusStatus()
			for _, d := range []*clustermetadatapb.ShardRule{
				cs.GetCurrentPosition().GetPosition().GetDecision(),
				cs.GetReplicationPrimary().GetPosition().GetDecision(),
			} {
				if d != nil && !edited[d] {
					edited[d] = true
					edit(d)
				}
			}
		}
	}
	switch defect {
	case defectSameNumberOtherLeader:
		setFollower2(&clustermetadatapb.RulePosition{Decision: m.rule(5, 0, self)})
	case defectSameNumberOtherCohort:
		r := m.rule(5, 0, dtLeader)
		r.CohortMembers = r.CohortMembers[:2]
		setFollower2(&clustermetadatapb.RulePosition{Decision: r})
	case defectProposalBehindDecision:
		setFollower2(&clustermetadatapb.RulePosition{Decision: m.rule(5, 0, dtLeader), Proposal: m.rule(4, 0, dtLeader)})
	case defectLeaderOutsideCohort:
		editShardRule(func(r *clustermetadatapb.ShardRule) { r.CohortMembers = r.CohortMembers[1:] })
	case defectDuplicateMember:
		editShardRule(func(r *clustermetadatapb.ShardRule) {
			r.CohortMembers = slices.Concat(r.CohortMembers, r.CohortMembers[1:2])
		})
	case defectUnsatisfiablePolicy:
		editShardRule(func(r *clustermetadatapb.ShardRule) {
			r.DurabilityPolicy = &clustermetadatapb.DurabilityPolicy{QuorumType: clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N, RequiredCount: 4}
		})
	case defectUnreadablePolicy:
		editShardRule(func(r *clustermetadatapb.ShardRule) {
			r.DurabilityPolicy = &clustermetadatapb.DurabilityPolicy{QuorumType: clustermetadatapb.QuorumType_QUORUM_TYPE_UNKNOWN}
		})
	default:
		panic(fmt.Sprintf("unknown rule defect %d", int(defect)))
	}
}

// casePrior is the previous leader, which last reported long ago, before it
// failed, still leading by the rule naming it.
func casePrior(rule *clustermetadatapb.RulePosition, now time.Time) *multiorchdatapb.PoolerHealthState {
	return &multiorchdatapb.PoolerHealthState{
		Multipooler: &clustermetadatapb.Multipooler{Id: dtPrior, ShardRef: dtShardRef},
		LastSeen:    timestamppb.New(now.Add(-longAgo)),
		Status: &multipoolermanagerdatapb.Status{
			IsInitialized:   true,
			PostgresStatus:  multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY,
			PostgresRunning: true,
			PostgresReady:   true,
		},
		LastPostgresReadyTime: timestamppb.New(now.Add(-longAgo)),
		ConsensusStatus: &clustermetadatapb.ConsensusStatus{
			Id:              dtPrior,
			CurrentPosition: &clustermetadatapb.PoolerPosition{Position: rule, Lsn: "0/1"},
		},
	}
}
