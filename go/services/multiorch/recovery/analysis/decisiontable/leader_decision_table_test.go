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
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/services/multiorch/recovery/analysis"
	"github.com/multigres/multigres/go/services/multiorch/recovery/analysis/internal/analysistest"
	"github.com/multigres/multigres/go/services/multiorch/recovery/types"
	"github.com/multigres/multigres/go/tools/testgolden"
)

// The decision table, testdata/leader_decisions.golden, shows what multiorch's
// analyzers decide for a curated list of shard states, each rendered as the
// shard's rule and what every pooler reported, so a change in behavior shows
// up as a readable diff. Read the golden file first; the code only builds it:
//   - leader_decision_table_test.go: the curated cases, known bugs and the
//     golden test;
//   - leader_decision_cases_test.go: the case model (leaderCase, its defaults
//     and time limits) and how a case becomes a shard snapshot;
//   - leader_decision_inputs_test.go: how each state is encoded in a pooler's
//     report, the only file a report-format change should touch;
//   - leader_decision_render_test.go: how a snapshot is described;
//   - leader_decision_sweep_test.go: every combination of the main inputs,
//     whose decision counts the golden file ends with;
//   - leader_decision_invariants_test.go: properties every decision must have,
//     checked against the sweep.

// knownBug describes a wrong decision the analyzers make today and what it
// should be. A TODO at its fix site quotes it; when a fix changes the
// decision, remove the bug from its cases.
type knownBug string

// knownBugs is every known bug; each must be shown by some case.
var knownBugs []knownBug

func newKnownBug(text string) knownBug {
	b := knownBug(text)
	knownBugs = append(knownBugs, b)
	return b
}

var (
	bugPromotionWithoutBound = newKnownBug("should keep holding with an alert while the promotion runs, then replace the leader once it has run too long: the alert stops after 10s and a hung Promote is waited on with no limit")
	bugStepDownDuringHold    = newKnownBug("should replace the leader immediately: it is stepping down, but is held for its promotion first")
	bugUndecidedExcusesStall = newKnownBug("should replace the leader: its own rule change that never decides excuses stalled writes forever")
	bugNoQuorumCanConfirm    = newKnownBug("should replace the leader: no quorum of its followers can confirm its writes, so it can't commit")
	bugRevokedByFollowers    = newKnownBug("should replace the leader: a revocation set of followers has revoked its term")
	bugFutileFailover        = newKnownBug("should alert ShardStuck, not fail over: any replacement still needs the member that's gone")
	bugStuckFromTooLittle    = newKnownBug("should alert LeaderHealthUnknown, not ShardStuck: too few followers report a problem to prove the shard is stuck")
)

// tableCase is one case of the table.
type tableCase struct {
	title string
	c     leaderCase
	bug   knownBug
	note  string // a decision worth revisiting that isn't clearly wrong
}

// edit changes one input of a case.
type edit func(*leaderCase)

// tc is a case: healthyLeader with edits applied.
func tc(title string, edits ...edit) tableCase {
	c := healthyLeader()
	for _, e := range edits {
		e(&c)
	}
	return tableCase{title: title, c: c.realistic()}
}

// withNote notes why the case's decision is worth revisiting.
func (t tableCase) withNote(note string) tableCase {
	t.note = note
	return t
}

// withBug marks the case as showing a known bug.
func (t tableCase) withBug(b knownBug) tableCase {
	t.bug = b
	return t
}

func seenAgo(d time.Duration) edit         { return func(c *leaderCase) { c.leaderReportAge = d } }
func standing(s situation) edit            { return func(c *leaderCase) { c.situation = s } }
func pg(p postgresState) edit              { return func(c *leaderCase) { c.postgres = p } }
func ruleAge(d time.Duration) edit         { return func(c *leaderCase) { c.ruleAge = d } }
func stepping(s stepDown) edit             { return func(c *leaderCase) { c.stepDown = s } }
func quorumCommitAgo(d time.Duration) edit { return func(c *leaderCase) { c.quorumCommitAge = d } }
func keepaliveAgo(d time.Duration) edit    { return func(c *leaderCase) { c.keepaliveAge = d } }
func notSeenAgo(d time.Duration) edit      { return func(c *leaderCase) { c.notSeenAge = d } }
func recruitedAgo(d time.Duration) edit    { return func(c *leaderCase) { c.recruitAge = d } }

func withDefect(d ruleDefect) edit { return func(c *leaderCase) { c.defect = d } }

func stopped(d time.Duration) edit {
	return func(c *leaderCase) { c.postgres, c.silentFor = pgDown, d }
}

func silent(d time.Duration) edit {
	return func(c *leaderCase) { c.postgres, c.silentFor = pgSilent, d }
}

func followers(fs ...followerState) edit {
	return func(c *leaderCase) { c.followers = fs }
}

func withPolicy(p cohortPolicy) edit {
	return func(c *leaderCase) {
		c.policy = p
		c.followers = slices.Repeat([]followerState{fsStreaming}, p.followerCount())
	}
}

var (
	unseen      edit = func(c *leaderCase) { c.leaderReportAge = neverSeen }
	shutDown    edit = func(c *leaderCase) { c.tombstoned = true }
	noLeader    edit = func(c *leaderCase) { c.noLeader = true }
	observer    edit = func(c *leaderCase) { c.observer = true }
	noRuleYet   edit = func(c *leaderCase) { c.noRuleYet = true }
	walArriving edit = func(c *leaderCase) { c.walArriving = true }
	// promoting is a genuine promotion: told it leads a new term, with
	// pg_promote running and the new rule not yet written.
	promoting edit = func(c *leaderCase) { c.situation, c.postgres = sitToldToTakeOver, pgPromoting }
)

type decisionSection struct {
	title string
	cases []tableCase
}

// decisionSections is the curated table: each input varied on its own, pairs
// of inputs where the analyzer depends on both, and cases just under, at and
// just over each time limit.
func decisionSections() []decisionSection {
	th := defaultThresholds()
	sec := time.Second
	s := func(d time.Duration) string { return shortDuration(d) }
	return []decisionSection{
		{"The leader's postgres", []tableCase{
			tc("a healthy primary"),
			tc("postgres is a standby", pg(pgStandby)),
			tc("postgres became a standby just now, last quorum commit 1s ago", pg(pgStandby), quorumCommitAgo(sec)),
			tc("postgres hasn't answered for "+s(th.pgResponse-sec), silent(th.pgResponse-sec)),
			tc("postgres hasn't answered for "+s(th.pgResponse), silent(th.pgResponse)),
			tc("postgres hasn't answered for "+s(th.pgResponse+sec), silent(th.pgResponse+sec)),
			tc("postgres isn't running", pg(pgDown)),
			tc("postgres stopped 1s ago, last quorum commit 1s ago", stopped(sec), quorumCommitAgo(sec)).
				withNote("fails over at once, though the pooler restarts a stopped postgres within seconds; a short grace might avoid an unneeded failover"),
			tc("postgres stopped "+s(th.pgResponse-sec)+" ago", stopped(th.pgResponse-sec)),
			tc("postgres stopped "+s(th.pgResponse+sec)+" ago", stopped(th.pgResponse+sec)),
			tc("told it leads a new term, pg_promote running "+s(th.connectGrace-sec),
				promoting, ruleAge(th.connectGrace-sec)),
			tc("told it leads a new term, pg_promote running "+s(th.connectGrace),
				promoting, ruleAge(th.connectGrace)).withBug(bugPromotionWithoutBound),
			tc("told it leads a new term, pg_promote running "+s(th.connectGrace+sec),
				promoting, ruleAge(th.connectGrace+sec)).withBug(bugPromotionWithoutBound),
			tc("told it leads a new term, pg_promote running 1h", promoting).withBug(bugPromotionWithoutBound),
		}},
		{"A promotion while quorum commits lag", []tableCase{
			tc("pg_promote running for "+s(th.connectGrace-sec)+", no commit since",
				promoting, ruleAge(th.connectGrace-sec)),
			tc("pg_promote running for "+s(th.connectGrace-sec)+", the old leader's last commit "+s(th.quorumCommits+5*sec)+" ago",
				promoting, ruleAge(th.connectGrace-sec), quorumCommitAgo(th.quorumCommits+5*sec)),
			tc("promoted, new rule proposed "+s(th.quorumCommits-5*sec)+" ago, no commit since",
				standing(sitTakeoverProposed), ruleAge(th.quorumCommits-5*sec)),
			tc("promoted, new rule proposed "+s(th.quorumCommits+5*sec)+" ago, no commit since, new WAL still arriving",
				standing(sitTakeoverProposed), ruleAge(th.quorumCommits+5*sec), walArriving),
			tc("promoted, new rule proposed "+s(th.quorumCommits+5*sec)+" ago, no commit since, no new WAL",
				standing(sitTakeoverProposed), ruleAge(th.quorumCommits+5*sec)),
			tc("new rule decided "+s(th.quorumCommits+5*sec)+" ago, commits stopped "+s(th.quorumCommits+sec)+" ago, new WAL still arriving",
				ruleAge(th.quorumCommits+5*sec), quorumCommitAgo(th.quorumCommits+sec), walArriving),
			tc("told it leads, as a primary, "+s(th.connectGrace-sec)+" ago, no commit since",
				standing(sitToldToTakeOver), ruleAge(th.connectGrace-sec)),
			tc("told it leads, as a primary, "+s(th.quorumCommits+5*sec)+" ago, no commit since",
				standing(sitToldToTakeOver), ruleAge(th.quorumCommits+5*sec)),
			tc("told it leads again, as a primary, "+s(th.quorumCommits+5*sec)+" ago, no commit since",
				standing(sitRePromoted), ruleAge(th.quorumCommits+5*sec)),
		}},
		{"How recently multiorch heard from the leader", []tableCase{
			tc("heard "+s(th.leaderReport-sec)+" ago", seenAgo(th.leaderReport-sec)),
			tc("heard "+s(th.leaderReport)+" ago", seenAgo(th.leaderReport)),
			tc("heard "+s(th.leaderReport+sec)+" ago", seenAgo(th.leaderReport+sec)),
			tc("heard "+s(th.leaderReport+sec)+" ago, when postgres wasn't running", seenAgo(th.leaderReport+sec), pg(pgDown)),
			tc("never heard from", unseen),
		}},
		{"A leader that was told it leads but hasn't finished taking over", []tableCase{
			tc("told it leads a new term, as a primary", standing(sitToldToTakeOver)),
			tc("proposed its new term, as a primary", standing(sitTakeoverProposed)),
			tc("told it leads again at a new term, as a primary", standing(sitRePromoted)),
			tc("told it leads a new term, postgres isn't running", standing(sitToldToTakeOver), pg(pgDown)),
		}},
		{"Where else the leader can stand", []tableCase{
			tc("its own rule change is proposed, waiting on followers", standing(sitOwnChangePending)),
			tc("another coordinator recruited it for a new term and named no leader yet", standing(sitRecruitedByOther)),
		}},
		{"Stepping down", []tableCase{
			tc("says it is leaving the cohort", stepping(stepDownIneligible)),
			tc("says it is leaving the cohort, pg_promote running, rule written "+s(th.connectGrace-sec)+" ago",
				stepping(stepDownIneligible), promoting, ruleAge(th.connectGrace-sec)).withBug(bugStepDownDuringHold),
			tc("said it was leaving the cohort, then went silent", stepping(stepDownIneligible), unseen),
			tc("asks to step down", stepping(stepDownRequested)),
			tc("asks to step down, postgres isn't running", stepping(stepDownRequested), pg(pgDown)),
			tc("asks to step down as leader of an earlier term", stepping(stepDownRequestedEarlierTerm)),
			tc("shut down cleanly", shutDown, unseen),
			tc("the shard's rule names no leader", noLeader),
		}},
		{"Followers of a healthy leader", []tableCase{
			tc("one follower hasn't heard from the leader in 1h", followers(fsStreaming, fsStaleKeepalive)),
			tc("one follower isn't streaming", followers(fsStreaming, fsNotStreaming)),
			tc("one follower streams from another primary", followers(fsStreaming, fsOtherPrimary)),
			tc("one follower is leaving the cohort", followers(fsStreaming, fsIneligible)),
			tc("one follower hasn't reported in 1h", followers(fsStreaming, fsNotSeen)),
			tc("neither follower is streaming", followers(fsNotStreaming, fsNotStreaming)),
			tc("neither follower is streaming, rule written "+s(th.connectGrace-sec)+" ago",
				followers(fsNotStreaming, fsNotStreaming), ruleAge(th.connectGrace-sec)),
			tc("neither follower has reported in 1h", followers(fsNotSeen, fsNotSeen)),
			tc("both followers accepted a recruit for a new term that named no leader", followers(fsRecruited, fsRecruited)),
		}},
		{"Postgres isn't running: can a follower take over?", []tableCase{
			tc("one follower reporting, the other hasn't reported in 1h", pg(pgDown), followers(fsStreaming, fsNotSeen)),
			tc("one follower streams from another primary, the other hasn't reported", pg(pgDown), followers(fsOtherPrimary, fsNotSeen)),
			tc("one follower is leaving the cohort, the other hasn't reported", pg(pgDown), followers(fsIneligible, fsNotSeen)),
			tc("neither follower has reported in 1h", pg(pgDown), followers(fsNotSeen, fsNotSeen)),
			tc("both followers accepted a recruit for a new term that named no leader", pg(pgDown), followers(fsRecruited, fsRecruited)),
		}},
		{"A leader multiorch hasn't heard from: judged by its followers", []tableCase{
			tc("both followers streaming", unseen),
			tc("one follower streaming, one not", unseen, followers(fsStreaming, fsNotStreaming)),
			tc("one follower streaming, one hasn't reported in 1h", unseen, followers(fsStreaming, fsNotSeen)),
			tc("both followers last heard from it "+s(th.keepalive-sec)+" ago", unseen,
				followers(fsStaleKeepalive, fsStaleKeepalive), keepaliveAgo(th.keepalive-sec)),
			tc("both followers last heard from it "+s(th.keepalive)+" ago", unseen,
				followers(fsStaleKeepalive, fsStaleKeepalive), keepaliveAgo(th.keepalive)),
			tc("both followers last heard from it "+s(th.keepalive+sec)+" ago", unseen,
				followers(fsStaleKeepalive, fsStaleKeepalive), keepaliveAgo(th.keepalive+sec)),
			tc("neither follower streaming, rule written "+s(th.connectGrace-sec)+" ago", unseen,
				followers(fsStaleKeepalive, fsNotStreaming), ruleAge(th.connectGrace-sec)),
			tc("neither follower streaming, rule written "+s(th.connectGrace)+" ago", unseen,
				followers(fsStaleKeepalive, fsNotStreaming), ruleAge(th.connectGrace)),
			tc("one follower cut off, one streams from another primary", unseen, followers(fsStaleKeepalive, fsOtherPrimary)).withBug(bugNoQuorumCanConfirm),
			tc("one follower cut off, one last reported "+s(th.followerReport)+" ago", unseen,
				followers(fsStaleKeepalive, fsNotSeen), notSeenAgo(th.followerReport)),
			tc("one follower cut off, one last reported "+s(th.followerReport+sec)+" ago", unseen,
				followers(fsStaleKeepalive, fsNotSeen), notSeenAgo(th.followerReport+sec)).withBug(bugStuckFromTooLittle),
			tc("neither follower has reported in 1h", unseen, followers(fsNotSeen, fsNotSeen)),
			tc("both followers accepted a recruit for a new term that named no leader", unseen, followers(fsRecruited, fsRecruited)).withBug(bugRevokedByFollowers),
		}},
		{"Too little evidence to call the leader stuck", []tableCase{
			tc("one follower's last commit is "+s(th.quorumCommits+5*sec)+" old, the other's is recent",
				followers(fsStreaming, fsStaleKeepalive), keepaliveAgo(th.quorumCommits+5*sec)),
			tc("never heard from the leader; one follower's last commit is "+s(th.quorumCommits+5*sec)+" old, the other's is recent",
				unseen, followers(fsStreaming, fsStaleKeepalive), keepaliveAgo(th.quorumCommits+5*sec)),
			tc("never heard from the leader; one follower's last commit is "+s(th.quorumCommits+5*sec)+" old, the other hasn't reported",
				unseen, followers(fsStaleKeepalive, fsNotSeen), keepaliveAgo(th.quorumCommits+5*sec)).withBug(bugStuckFromTooLittle),
			tc("never heard from the leader; both followers' last commit is "+s(th.quorumCommits+5*sec)+" old",
				unseen, followers(fsStaleKeepalive, fsStaleKeepalive), keepaliveAgo(th.quorumCommits+5*sec)),
			tc("five members, never heard from the leader; two followers cut off, two streaming",
				withPolicy(policyAny3of5), unseen, followers(fsStreaming, fsStreaming, fsNotStreaming, fsNotStreaming)),
			tc("five members, never heard from the leader; three followers cut off, one streaming",
				withPolicy(policyAny3of5), unseen, followers(fsStreaming, fsNotStreaming, fsNotStreaming, fsNotStreaming)),
			tc("five members, never heard from the leader; two followers cut off, two haven't reported",
				withPolicy(policyAny3of5), unseen, followers(fsNotStreaming, fsNotStreaming, fsNotSeen, fsNotSeen)).withBug(bugStuckFromTooLittle),
			tc("five members, never heard from the leader; two followers' last commit is "+s(th.quorumCommits+5*sec)+" old, two haven't reported",
				withPolicy(policyAny3of5), unseen, followers(fsStaleKeepalive, fsStaleKeepalive, fsNotSeen, fsNotSeen),
				keepaliveAgo(th.quorumCommits+5*sec)).withBug(bugStuckFromTooLittle),
			tc("five members, never heard from the leader; three followers' last commit is "+s(th.quorumCommits+5*sec)+" old, one hasn't reported",
				withPolicy(policyAny3of5), unseen, followers(fsStaleKeepalive, fsStaleKeepalive, fsStaleKeepalive, fsNotSeen),
				keepaliveAgo(th.quorumCommits+5*sec)),
		}},
		{"Other cohorts and policies", []tableCase{
			tc("all three must confirm writes", withPolicy(policyAll3)),
			tc("all three must confirm writes, one follower hasn't reported", withPolicy(policyAll3), followers(fsStreaming, fsNotSeen)).withBug(bugFutileFailover),
			tc("all three must confirm writes, never heard from the leader, one follower hasn't reported",
				withPolicy(policyAll3), unseen, followers(fsStreaming, fsNotSeen)),
			tc("all three must confirm writes, never heard from the leader, one follower not streaming",
				withPolicy(policyAll3), unseen, followers(fsStreaming, fsNotStreaming)),
			tc("two cells must confirm writes", withPolicy(policyTwoCells)),
			tc("two cells must confirm writes, the follower in the other cell hasn't reported",
				withPolicy(policyTwoCells), followers(fsStreaming, fsNotSeen)).withBug(bugFutileFailover),
			tc("two cells must confirm writes, postgres isn't running, the follower in the other cell hasn't reported",
				withPolicy(policyTwoCells), pg(pgDown), followers(fsStreaming, fsNotSeen)).withBug(bugFutileFailover),
			tc("five members, any three confirm writes", withPolicy(policyAny3of5)),
			tc("five members, two followers haven't reported", withPolicy(policyAny3of5),
				followers(fsStreaming, fsStreaming, fsNotSeen, fsNotSeen)),
			tc("five members, postgres isn't running, two followers haven't reported", withPolicy(policyAny3of5), pg(pgDown),
				followers(fsStreaming, fsStreaming, fsNotSeen, fsNotSeen)),
			tc("five members, postgres isn't running, three followers haven't reported", withPolicy(policyAny3of5), pg(pgDown),
				followers(fsStreaming, fsNotSeen, fsNotSeen, fsNotSeen)),
		}},
		{"A follower that accepted a recruit no one finished", []tableCase{
			tc("follower-2 accepted it "+s(th.recruitAbandoned-sec)+" ago", followers(fsStreaming, fsRecruited), recruitedAgo(th.recruitAbandoned-sec)),
			tc("follower-2 accepted it "+s(th.recruitAbandoned)+" ago", followers(fsStreaming, fsRecruited), recruitedAgo(th.recruitAbandoned)),
			tc("follower-2 accepted it "+s(th.recruitAbandoned+sec)+" ago", followers(fsStreaming, fsRecruited), recruitedAgo(th.recruitAbandoned+sec)),
			tc("follower-2 accepted it 1h ago, the leader's postgres isn't running", followers(fsStreaming, fsRecruited), pg(pgDown)),
			tc("follower-2 accepted it 1h ago, never heard from the leader", followers(fsStreaming, fsRecruited), unseen),
		}},
		{"An earlier leader still running as a primary", []tableCase{
			tc("follower-2 still leads under an older rule", followers(fsStreaming, fsOldLeader)),
			tc("follower-2 still leads under an older rule, never heard from the current leader", followers(fsStreaming, fsOldLeader), unseen),
		}},
		{"A follower that isn't replicating", []tableCase{
			tc("follower-2 has no primary configured", followers(fsStreaming, fsUnconfigured)),
			tc("follower-2 has no primary configured, the leader's postgres isn't running", followers(fsStreaming, fsUnconfigured), pg(pgDown)),
			tc("follower-2 isn't streaming, rule written "+s(th.connectGrace-sec)+" ago",
				followers(fsStreaming, fsNotStreaming), ruleAge(th.connectGrace-sec)),
		}},
		{"Cohort membership", []tableCase{
			tc("a pooler outside the cohort streams from the leader", observer),
			tc("a pooler outside the cohort streams from the leader, whose postgres isn't running", observer, pg(pgDown)),
			tc("five members, follower-4 is leaving the cohort", withPolicy(policyAny3of5),
				followers(fsStreaming, fsStreaming, fsStreaming, fsIneligible)),
			tc("five members, follower-4 hasn't reported in 1h", withPolicy(policyAny3of5),
				followers(fsStreaming, fsStreaming, fsStreaming, fsNotSeen)),
		}},
		{"A shard that was never bootstrapped", []tableCase{
			tc("every pooler reporting, none holds a rule", noRuleYet),
			tc("only one pooler reporting, none holds a rule", noRuleYet, followers(fsNotSeen, fsNotSeen)),
		}},
		{"Rule states that should be impossible", []tableCase{
			tc("follower-2 holds a different rule with the same number, naming itself", withDefect(defectSameNumberOtherLeader)),
			tc("follower-2 holds the same rule number with a smaller cohort", withDefect(defectSameNumberOtherCohort)),
			tc("follower-2 has a proposal outstanding that is older than its decision", withDefect(defectProposalBehindDecision)),
			tc("the shard's rule names a leader outside its cohort", withDefect(defectLeaderOutsideCohort)),
			tc("the shard's rule lists follower-1 twice", withDefect(defectDuplicateMember)),
			tc("the shard's rule needs 4 confirmations from 3 members", withDefect(defectUnsatisfiablePolicy)),
			tc("the shard's rule has a durability policy of unknown type", withDefect(defectUnreadablePolicy)),
		}},
		{"Writes stalling", []tableCase{
			tc("no pooler reports a quorum commit", quorumCommitAgo(0)),
			tc("last quorum commit 1s ago", quorumCommitAgo(sec)),
			tc("last quorum commit "+s(th.quorumCommits)+" ago", quorumCommitAgo(th.quorumCommits)),
			tc("last quorum commit "+s(th.quorumCommits+sec)+" ago", quorumCommitAgo(th.quorumCommits+sec)),
			tc("last quorum commit "+s(th.quorumCommits+sec)+" ago, new WAL still arriving",
				quorumCommitAgo(th.quorumCommits+sec), walArriving),
			tc("own rule change proposed, last quorum commit "+s(th.quorumCommits+sec)+" ago",
				standing(sitOwnChangePending), quorumCommitAgo(th.quorumCommits+sec)),
			tc("own rule change proposed, last quorum commit "+s(th.quorumCommits+sec)+" ago, new WAL still arriving",
				standing(sitOwnChangePending), quorumCommitAgo(th.quorumCommits+sec), walArriving).withBug(bugUndecidedExcusesStall),
			tc("own rule change proposed "+s(th.connectGrace-sec)+" ago, last quorum commit "+s(th.quorumCommits+sec)+" ago, new WAL still arriving",
				standing(sitOwnChangePending), quorumCommitAgo(th.quorumCommits+sec), walArriving, ruleAge(th.connectGrace-sec)),
			tc("never heard from the leader, followers streaming, last quorum commit "+s(th.quorumCommits+sec)+" ago",
				unseen, quorumCommitAgo(th.quorumCommits+sec)),
			tc("never heard from the leader, one follower cut off, one streams from another primary, last quorum commit "+s(th.quorumCommits+sec)+" ago",
				unseen, followers(fsStaleKeepalive, fsOtherPrimary), quorumCommitAgo(th.quorumCommits+sec)).withBug(bugNoQuorumCanConfirm),
		}},
	}
}

// curatedCases is every case of the table.
func curatedCases() []tableCase {
	var cs []tableCase
	for _, s := range decisionSections() {
		cs = append(cs, s.cases...)
	}
	return cs
}

// analyzeLeader runs only the leader-replacement analyzer on c.
func analyzeLeader(t *testing.T, c leaderCase) []types.Problem {
	t.Helper()
	return analyzeWith(t, c, leaderAnalyzer)
}

var leaderAnalyzer = slices.DeleteFunc(analysis.DefaultAnalyzers(analysistest.ActionFactory{}), func(a analysis.Analyzer) bool {
	_, ok := a.(*analysis.LeaderNeedsReplacementAnalyzer)
	return !ok
})

func analyzeWith(t *testing.T, c leaderCase, analyzers []analysis.Analyzer) []types.Problem {
	t.Helper()
	problems, errs := analyzeAllowingErrors(c, analyzers)
	if len(errs) > 0 {
		require.Empty(t, errs, "%s", describeShard(buildLeaderCase(c)))
	}
	return problems
}

// analyzeAllowingErrors runs analyzers on c, returning their problems, most
// urgent first, and the errors any returned.
func analyzeAllowingErrors(c leaderCase, analyzers []analysis.Analyzer) ([]types.Problem, []string) {
	sa := buildLeaderCase(c)
	var problems []types.Problem
	var errs []string
	for _, a := range analyzers {
		ps, err := a.Analyze(sa)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s failed: %v", a.Name(), err))
		}
		problems = append(problems, ps...)
	}
	for i := range problems {
		problems[i].Description = strings.ReplaceAll(problems[i].Description, sa.ShardRef.String(), "<shard>")
	}
	// Most urgent first; analyzer order breaks ties.
	slices.SortStableFunc(problems, func(a, b types.Problem) int { return int(b.Priority) - int(a.Priority) })
	return problems, errs
}

var (
	durationPattern = regexp.MustCompile(`\b\d+(\.\d+)?(ns|µs|ms|s|m|h)\b`)
	// ShardStuck names the problem it would otherwise act on.
	causePattern       = regexp.MustCompile(`\(Leader\w+\)`)
	componentIDPattern = regexp.MustCompile(`multipooler-zone\d-[\w-]+`)
	poolerNamePattern  = regexp.MustCompile(`\b(leader-1|follower-\d+|observer|prior)\b`)
	rulePattern        = regexp.MustCompile(`\b\d+\.\d+( proposal=\d+\.\d+)?\b`)
)

// messageTemplate is a problem's message with the case's values masked, so
// every occurrence of the same message reads the same.
func messageTemplate(p types.Problem) string {
	m := componentIDPattern.ReplaceAllString(p.Description, "<pooler>")
	m = poolerNamePattern.ReplaceAllString(m, "<pooler>")
	m = causePattern.ReplaceAllString(m, "(<cause>)")
	m = rulePattern.ReplaceAllString(m, "<rule>")
	return durationPattern.ReplaceAllString(m, "<duration>")
}

// problemReasons tags the messages of a problem code that has more than one,
// by a phrase each contains, so a case that switches between them shows up.
var problemReasons = map[types.ProblemCode][]struct{ phrase, tag string }{
	types.ProblemLeaderUnhealthy: {
		{"in recovery", "standby"},
		{"postgres is unhealthy", "postgres"},
	},
	types.ProblemCohortMemberIneligible: {
		{"self-reported INELIGIBLE", "ineligible"},
		{"SHUTDOWN", "shut-down"},
		{"no longer tracked", "untracked"},
	},
	types.ProblemShardRuleStateInvalid: {
		{"different rules numbered", "same-number"},
		{"already decided", "proposal-behind"},
		{"outside its cohort", "leader-outside"},
		{"twice", "duplicate-member"},
		{"can never confirm", "unsatisfiable"},
		{"can't be read", "unreadable-policy"},
	},
	types.ProblemShardStuck: {
		{"needs a new leader", "no-takeover"},
		{"cannot confirm leader progress", "unconfirmed"},
	},
}

// problemLabel is p's code, with its reason tag when the code has several
// messages.
func problemLabel(t *testing.T, p types.Problem) string {
	reasons, ok := problemReasons[p.Code]
	if !ok {
		return string(p.Code)
	}
	for _, r := range reasons {
		if strings.Contains(p.Description, r.phrase) {
			return fmt.Sprintf("%s(%s)", p.Code, r.tag)
		}
	}
	t.Errorf("%s message has no reason tag in problemReasons: %q", p.Code, p.Description)
	return string(p.Code)
}

// problemActions says, per problem code, what multiorch does about it.
var problemActions = map[types.ProblemCode]func(pooler string) string{
	types.ProblemStaleLeader:              func(p string) string { return "demote " + p },
	types.ProblemReplicaRecruitAbandoned:  func(p string) string { return "reconnect " + p + " to the leader" },
	types.ProblemReplicaNotReplicating:    func(p string) string { return "fix replication on " + p },
	types.ProblemCohortMemberIneligible:   func(p string) string { return "remove " + p + " from the cohort" },
	types.ProblemPoolerNotInCohort:        func(p string) string { return "add " + p + " to the cohort" },
	types.ProblemShardNeedsInitialization: func(string) string { return "initialize the shard" },
}

// renderDecision renders what multiorch does about problems, most urgent
// first.
func renderDecision(t *testing.T, problems []types.Problem) string {
	if len(problems) == 0 {
		return "keep"
	}
	var out []string
	for _, p := range problems {
		var verb string
		switch {
		case p.Code.IsFailoverProblem() && p.SkipPreRecheckRefresh:
			verb = "replace the leader immediately"
		case p.Code.IsFailoverProblem():
			verb = "replace the leader"
		case problemActions[p.Code] != nil:
			verb = problemActions[p.Code](p.PoolerID.GetName())
		default:
			verb = "keep, alert"
		}
		out = append(out, fmt.Sprintf("%s [%s]", verb, problemLabel(t, p)))
	}
	return strings.Join(out, "; ")
}

// decisionTableHeader explains the golden file to someone reading it cold.
const decisionTableHeader = `# What multiorch decides to do about a shard, given one moment's reports from
# its poolers. Every check multiorch runs on a shard (the analyzers in this
# package) runs on every case. Written by leader_decision_table_test.go;
# regenerate with: make update-golden
#
# Each case shows the shard's rule, what each pooler last reported, and what
# multiorch does, most urgent first; "keep" means nothing. "replace the
# leader" starts a failover after re-checking with fresh reports, and
# "immediately" skips that re-check. "keep, alert" changes nothing but raises
# the named problem. A rule is written term.subterm. KNOWN BUG marks a
# decision that is wrong today, and says what it should be; NOTE marks one
# worth revisiting.
#
# Time to act after a failure is the time limit below that applies, plus how
# often multiorch polls and the re-check before acting, which aren't modeled
# here.
`

// TestLeaderDecisionTable writes the table and checks it matches the golden
// file. Review a diff there, then regenerate with UPDATE_GOLDEN=1.
func TestLeaderDecisionTable(t *testing.T) {
	var b strings.Builder
	b.WriteString(decisionTableHeader)
	b.WriteString("\n## Time limits\n")
	b.WriteString(defaultThresholds().String())

	templates := map[string]string{}
	note := func(problems []types.Problem) {
		for _, p := range problems {
			label, tmpl := problemLabel(t, p), messageTemplate(p)
			if prev, ok := templates[label]; ok && prev != tmpl {
				t.Errorf("%s has two messages; tag them in problemReasons:\n  %s\n  %s", label, prev, tmpl)
			}
			templates[label] = tmpl
		}
	}

	bugsShown := map[knownBug]bool{}
	for _, s := range decisionSections() {
		fmt.Fprintf(&b, "\n\n## %s\n", s.title)
		for _, tc := range s.cases {
			problems, errs := analyzeAllowingErrors(tc.c, analysis.DefaultAnalyzers(analysistest.ActionFactory{}))
			note(problems)
			fmt.Fprintf(&b, "\n### %s\n%s-> %s\n", tc.title, describeShard(buildLeaderCase(tc.c)), renderDecision(t, problems))
			for _, e := range errs {
				fmt.Fprintf(&b, "   ERROR: %s\n", e)
			}
			if tc.bug != "" {
				fmt.Fprintf(&b, "   KNOWN BUG: %s\n", tc.bug)
				bugsShown[tc.bug] = true
			}
			if tc.note != "" {
				fmt.Fprintf(&b, "   NOTE: %s\n", tc.note)
			}
		}
	}
	for _, bug := range knownBugs {
		require.True(t, bugsShown[bug], "known bug %q is shown by no case", bug)
	}

	swept := sweep(t)
	counts := map[string]int{}
	for _, d := range swept {
		note(d.problems)
		counts[renderDecision(t, d.problems)]++
	}
	fmt.Fprintf(&b, "\n\n## Decisions over all %d generated cases\n", len(swept))
	b.WriteString("# Every combination of the inputs above, so a change in any case shows up\n# here even when no case above covers it.\n")
	for _, decision := range slices.Sorted(maps.Keys(counts)) {
		fmt.Fprintf(&b, "%7d  %s\n", counts[decision], decision)
	}

	b.WriteString("\n## Messages\n")
	for _, label := range slices.Sorted(maps.Keys(templates)) {
		fmt.Fprintf(&b, "%s: %s\n", label, templates[label])
	}
	testgolden.Check(t, filepath.Join("testdata", "leader_decisions.golden"), []byte(b.String()))
}
