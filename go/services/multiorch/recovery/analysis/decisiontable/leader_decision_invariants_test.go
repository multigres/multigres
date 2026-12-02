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
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/services/multiorch/recovery/analysis"
	"github.com/multigres/multigres/go/services/multiorch/recovery/analysis/internal/analysistest"
	"github.com/multigres/multigres/go/services/multiorch/recovery/types"
)

// leaderInvariant is a property every decision must have, checked against
// every sweep case. Each reads only the case's own inputs and the decision,
// never how the analyzer interprets follower reports, so it can't drift into
// a second copy of the analyzer.
type leaderInvariant struct {
	name string
	// applies reports whether the invariant constrains the decision for c.
	applies func(c leaderCase) bool
	// holds reports whether the decision for c, a case it applies to, has the
	// property.
	holds func(c leaderCase, problems []types.Problem) bool
}

// failoverProblem returns the problem that would replace the leader, or nil.
func failoverProblem(problems []types.Problem) *types.Problem {
	for i := range problems {
		if problems[i].Code.IsFailoverProblem() {
			return &problems[i]
		}
	}
	return nil
}

func hasCode(problems []types.Problem, code types.ProblemCode) bool {
	return slices.ContainsFunc(problems, func(p types.Problem) bool { return p.Code == code })
}

func always(leaderCase) bool { return true }

var leaderInvariants = []leaderInvariant{
	{
		// The sweep plants no defects, so this checks for false alerts; the
		// curated cases show the alert firing.
		name:    "rule states are reported invalid only when a case plants a defect",
		applies: always,
		holds: func(c leaderCase, problems []types.Problem) bool {
			return hasCode(problems, types.ProblemShardRuleStateInvalid) == (c.defect != defectNone)
		},
	},
	{
		name:    "only a step-down or a rule naming no leader acts without a fresh report",
		applies: always,
		holds: func(_ leaderCase, problems []types.Problem) bool {
			return !slices.ContainsFunc(problems, func(p types.Problem) bool {
				return p.SkipPreRecheckRefresh && p.Code != types.ProblemLeaderResigned && p.Code != types.ProblemLeaderUnspecified
			})
		},
	},
	{
		name:    "a leader multiorch hasn't heard from isn't judged by its own postgres",
		applies: func(c leaderCase) bool { return !c.seen() },
		holds: func(_ leaderCase, problems []types.Problem) bool {
			return !hasCode(problems, types.ProblemLeaderUnhealthy)
		},
	},
	{
		name: "a promotion holds failover only while its rule is new",
		applies: func(c leaderCase) bool {
			return !c.seen() || !c.ruleYoungerThan(defaultThresholds().connectGrace)
		},
		holds: func(_ leaderCase, problems []types.Problem) bool {
			return !hasCode(problems, types.ProblemLeaderPromotionInProgress)
		},
	},
	{
		name: "a healthy primary leading by its own rule, with writes committing, is kept",
		applies: func(c leaderCase) bool {
			return c.seen() && (c.situation == sitLeads || c.situation == sitOwnChangePending) &&
				c.postgres == pgPrimary && c.quorumCommitAge <= defaultThresholds().quorumCommits &&
				c.stepDown != stepDownIneligible && c.stepDown != stepDownRequested &&
				!c.tombstoned && !c.noLeader && !slices.Contains(c.followers, fsRecruited)
		},
		holds: func(_ leaderCase, problems []types.Problem) bool { return failoverProblem(problems) == nil },
	},
}

// TestLeaderDecisionInvariants checks every invariant against every sweep
// case, and that each applies to at least one, so none passes by checking
// nothing.
func TestLeaderDecisionInvariants(t *testing.T) {
	swept := sweep(t)
	for _, inv := range leaderInvariants {
		t.Run(inv.name, func(t *testing.T) {
			applies := 0
			for _, d := range swept {
				if !inv.applies(d.c) {
					continue
				}
				applies++
				if !inv.holds(d.c, d.problems) {
					t.Errorf("violated -> %s\n%s", renderDecision(t, d.problems), describeShard(buildLeaderCase(d.c)))
				}
			}
			assert.Positive(t, applies, "the invariant applies to no sweep case")
		})
	}
}

// TestUnseenLeaderJudgedByFollowers checks that, without a fresh report from
// the leader, its last report doesn't matter: only its followers decide.
func TestUnseenLeaderJudgedByFollowers(t *testing.T) {
	th := defaultThresholds()
	// The situations in which the followers' rule names the leader, so they
	// stay the same while the leader's own report varies.
	situations := []situation{sitLeads, sitOwnChangePending, sitRePromoted, sitRecruitedByOther}
	for _, fs := range followerSets(2, replicationStates) {
		for _, age := range []time.Duration{th.connectGrace - time.Second, oldRule} {
			base := healthyLeader()
			base.leaderReportAge, base.followers, base.ruleAge = neverSeen, fs, age
			// Made realistic once, for the base: the followers then report the
			// same thing while the leader's own report varies.
			base = base.realistic()
			want := renderDecision(t, analyzeLeader(t, base))
			for _, sit := range situations {
				for _, v := range postgresVariants(th) {
					c := base
					c.situation, c.postgres, c.silentFor = sit, v.state, v.silentFor
					if got := renderDecision(t, analyzeLeader(t, c)); got != want {
						assert.Equal(t, want, got, "%s", describeShard(buildLeaderCase(c)))
					}
				}
			}
		}
	}
}

// TestLeaderDecisionTableCoversEveryOutcome checks that the curated table
// shows every problem an analyzer can report, so adding an outcome means
// adding a case that produces it.
func TestLeaderDecisionTableCoversEveryOutcome(t *testing.T) {
	sources, err := filepath.Glob("../*_analyzer.go")
	require.NoError(t, err)
	referenced := map[string]string{}
	for _, file := range sources {
		src, err := os.ReadFile(file)
		require.NoError(t, err)
		for _, m := range regexp.MustCompile(`types\.Problem([A-Z]\w*)`).FindAllStringSubmatch(string(src), -1) {
			if m[1] != "Code" { // the types.ProblemCode type
				referenced[m[1]] = file
			}
		}
	}
	require.NotEmpty(t, referenced)

	produced := map[string]bool{}
	for _, tc := range curatedCases() {
		problems, _ := analyzeAllowingErrors(tc.c, analysis.DefaultAnalyzers(analysistest.ActionFactory{}))
		for _, p := range problems {
			produced[string(p.Code)] = true
		}
	}
	for code, file := range referenced {
		assert.True(t, produced[code], "%s reports %s, but no case in the decision table produces it; add one", file, code)
	}
}
