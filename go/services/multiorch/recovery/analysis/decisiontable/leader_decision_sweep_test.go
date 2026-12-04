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
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/multigres/multigres/go/services/multiorch/recovery/analysis"
	"github.com/multigres/multigres/go/services/multiorch/recovery/analysis/internal/analysistest"
	"github.com/multigres/multigres/go/services/multiorch/recovery/types"
)

// The sweep is every combination of the main inputs, with each value just
// inside and just outside every threshold, plus the rarer inputs varied over
// a smaller base. Invariants run against all of it, and the golden file counts
// its decisions, so a change anywhere shows up even where no curated row does.

// around is d-1s, d and d+1s.
func around(d time.Duration) []time.Duration {
	return []time.Duration{d - time.Second, d, d + time.Second}
}

// pgVariant is a postgres state and, for pgSilent, how long it has been silent.
type pgVariant struct {
	state     postgresState
	silentFor time.Duration
}

func postgresVariants(th thresholds) []pgVariant {
	vs := []pgVariant{{state: pgPrimary}, {state: pgStandby}, {state: pgPromoting}, {state: pgDown, silentFor: longAgo}}
	for _, d := range around(th.pgResponse) {
		vs = append(vs, pgVariant{state: pgSilent, silentFor: d}, pgVariant{state: pgDown, silentFor: d})
	}
	return vs
}

// followerSets is every multiset of n of the follower states (order doesn't
// matter to the analyzers).
func followerSets(n int, states []followerState) [][]followerState {
	var out [][]followerState
	var rec func(start int, cur []followerState)
	rec = func(start int, cur []followerState) {
		if len(cur) == n {
			out = append(out, append([]followerState(nil), cur...))
			return
		}
		for i := start; i < len(states); i++ {
			rec(i, append(cur, states[i]))
		}
	}
	rec(0, nil)
	return out
}

// replicationStates are the follower states that describe replication from
// the leader; the rest are crossed with a smaller base.
var replicationStates = allFollowerStates[:6]

// axis sets one input of a case to each of its values in turn.
type axis func(c leaderCase) []leaderCase

func vary[T any](values []T, set func(*leaderCase, T)) axis {
	return func(c leaderCase) []leaderCase {
		out := make([]leaderCase, len(values))
		for i, v := range values {
			out[i] = c
			set(&out[i], v)
		}
		return out
	}
}

// cross is base with every combination of the axes' values.
func cross(base leaderCase, axes ...axis) []leaderCase {
	cases := []leaderCase{base}
	for _, a := range axes {
		var next []leaderCase
		for _, c := range cases {
			next = append(next, a(c)...)
		}
		cases = next
	}
	return cases
}

// commitVariant is a quorum-commit age and whether new WAL is arriving.
type commitVariant struct {
	age      time.Duration
	arriving bool
}

// sweepCases is every case the invariants check.
func sweepCases() []leaderCase {
	th := defaultThresholds()
	stalled := th.quorumCommits + time.Second
	reportAges := func(ages ...time.Duration) axis {
		return vary(ages, func(c *leaderCase, v time.Duration) { c.leaderReportAge = v })
	}
	seenOrNot := reportAges(0, neverSeen)
	situations := vary(allSituations, func(c *leaderCase, v situation) { c.situation = v })
	postgres := vary(postgresVariants(th), func(c *leaderCase, v pgVariant) { c.postgres, c.silentFor = v.state, v.silentFor })
	upOrDown := vary([]postgresState{pgPrimary, pgDown}, func(c *leaderCase, v postgresState) { c.postgres = v })
	ruleAges := func(ages ...time.Duration) axis {
		return vary(ages, func(c *leaderCase, v time.Duration) { c.ruleAge = v })
	}
	newOrOld := ruleAges(th.connectGrace-time.Second, oldRule)
	followerPairs := func(states []followerState) axis {
		return vary(followerSets(2, states), func(c *leaderCase, v []followerState) { c.followers = v })
	}
	// Pairs with at least one follower state outside replicationStates.
	otherPairs := slices.DeleteFunc(followerSets(2, allFollowerStates), func(fs []followerState) bool {
		return !slices.ContainsFunc(fs, func(f followerState) bool { return !slices.Contains(replicationStates, f) })
	})
	rare := []edit{
		stepping(stepDownIneligible), stepping(stepDownRequested), stepping(stepDownRequestedEarlierTerm),
		shutDown, noLeader, observer, noRuleYet,
		func(c *leaderCase) { c.policy = policyAll3 },
		func(c *leaderCase) { c.policy = policyTwoCells },
	}

	cases := slices.Concat(
		// The main inputs, fully crossed. Quorum commits: as the case implies
		// (with and without WAL arriving), none reported, stalled, and stalled
		// with WAL still arriving.
		cross(healthyLeader(), reportAges(0, neverSeen, th.leaderReport+time.Second), situations, postgres,
			ruleAges(append(around(th.connectGrace), oldRule)...), followerPairs(replicationStates),
			vary([]commitVariant{{commitsAsTheyWouldBe, false}, {commitsAsTheyWouldBe, true}, {0, false}, {stalled, false}, {stalled, true}},
				func(c *leaderCase, v commitVariant) { c.quorumCommitAge, c.walArriving = v.age, v.arriving })),
		// The followers' keepalive and report-age thresholds, exactly.
		cross(healthyLeader(), seenOrNot, upOrDown, followerPairs(replicationStates),
			vary(around(th.keepalive), func(c *leaderCase, v time.Duration) { c.keepaliveAge = v }),
			vary(around(th.followerReport), func(c *leaderCase, v time.Duration) { c.notSeenAge = v })),
		// The abandoned-recruit threshold, exactly.
		cross(healthyLeader(), seenOrNot, upOrDown,
			vary(allFollowerStates, func(c *leaderCase, v followerState) { c.followers = []followerState{fsRecruited, v} }),
			vary(around(th.recruitAbandoned), func(c *leaderCase, v time.Duration) { c.recruitAge = v })),
		// The report-age and quorum-commit thresholds, exactly.
		cross(healthyLeader(), reportAges(around(th.leaderReport)...), situations, upOrDown, followerPairs(replicationStates),
			vary(around(th.quorumCommits), func(c *leaderCase, v time.Duration) { c.quorumCommitAge = v }),
			vary([]bool{false, true}, func(c *leaderCase, v bool) { c.walArriving = v })),
		// Each rarer input, over a smaller base.
		cross(healthyLeader(), vary(rare, func(c *leaderCase, e edit) { e(c) }), seenOrNot, situations, postgres, newOrOld,
			followerPairs(replicationStates)),
		// The other follower states, paired with every follower state.
		cross(healthyLeader(), seenOrNot, situations, postgres, newOrOld,
			vary(otherPairs, func(c *leaderCase, v []followerState) { c.followers = v })),
		// A five-member cohort.
		cross(healthyLeader(), seenOrNot, postgres, newOrOld,
			vary(followerSets(4, replicationStates), func(c *leaderCase, v []followerState) { c.policy, c.followers = policyAny3of5, v })),
	)
	for i := range cases {
		cases[i] = cases[i].realistic()
	}
	return cases
}

// sweptDecision is a case and what the analyzer decided for it.
type sweptDecision struct {
	c        leaderCase
	problems []types.Problem
	errs     []string
}

var (
	sweepOnce    sync.Once
	sweepResults []sweptDecision
)

// sweep analyzes every sweep case once per test binary.
func sweep(t *testing.T) []sweptDecision {
	t.Helper()
	sweepOnce.Do(func() {
		analyzers := analysis.DefaultAnalyzers(analysistest.ActionFactory{})
		for _, c := range sweepCases() {
			problems, errs := analyzeAllowingErrors(c, analyzers)
			sweepResults = append(sweepResults, sweptDecision{c: c, problems: problems, errs: errs})
		}
	})
	for _, d := range sweepResults {
		if len(d.errs) > 0 {
			t.Fatalf("analyzer failed: %v\n%s", d.errs, describeShard(buildLeaderCase(d.c)))
		}
	}
	return sweepResults
}
