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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAppNamesToIDs_InvalidName(t *testing.T) {
	_, err := appNamesToIDs([]string{"zone1_valid", "noseparator"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), `invalid ID "noseparator"`)
}

// mkDecisionRow builds an unvalidatedRuleRow with all core columns set, as a
// real decision row always has.
func mkDecisionRow(coordinatorTerm, leaderSubterm int64, leaderIDStr *string, cohortNames []string, durabilityPolicyName, durabilityQuorumType string, durabilityRequiredCount int64) unvalidatedRuleRow {
	return unvalidatedRuleRow{
		coordinatorTerm:         &coordinatorTerm,
		leaderSubterm:           &leaderSubterm,
		leaderIDStr:             leaderIDStr,
		cohortNames:             cohortNames,
		durabilityPolicyName:    &durabilityPolicyName,
		durabilityQuorumType:    &durabilityQuorumType,
		durabilityRequiredCount: &durabilityRequiredCount,
	}
}

func TestBuildPoolerPosition_LeaderInvalid(t *testing.T) {
	bad := "noseparator"
	_, err := buildPoolerPosition(mkDecisionRow(1, 0, &bad, nil, "AT_LEAST_2", "QUORUM_TYPE_AT_LEAST_N", 2), "", unvalidatedRuleRow{}, "0/0")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to parse leader_id")
}

func TestBuildPoolerPosition_CoordinatorInvalid(t *testing.T) {
	_, err := buildPoolerPosition(mkDecisionRow(1, 0, nil, nil, "AT_LEAST_2", "QUORUM_TYPE_AT_LEAST_N", 2), "noseparator", unvalidatedRuleRow{}, "0/0")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to parse coordinator_id")
}

func TestBuildPoolerPosition_CohortInvalid(t *testing.T) {
	_, err := buildPoolerPosition(mkDecisionRow(1, 0, nil, []string{"noseparator"}, "AT_LEAST_2", "QUORUM_TYPE_AT_LEAST_N", 2), "", unvalidatedRuleRow{}, "0/0")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to parse cohort_members")
}

func TestBuildPoolerPosition_UnknownQuorumType(t *testing.T) {
	_, err := buildPoolerPosition(mkDecisionRow(1, 0, nil, nil, "AT_LEAST_2", "QUORUM_TYPE_BOGUS", 2), "", unvalidatedRuleRow{}, "0/0")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown quorum_type")
}

// TestBuildPoolerPosition_CorruptRow: a row that can't be a real one is an error. It must not
// read as a decided rule, or as one with no proposal.
func TestBuildPoolerPosition_CorruptRow(t *testing.T) {
	good := mkDecisionRow(1, 0, nil, nil, "AT_LEAST_2", "QUORUM_TYPE_AT_LEAST_N", 2)
	partial := mkDecisionRow(1, 1, nil, nil, "AT_LEAST_2", "QUORUM_TYPE_AT_LEAST_N", 2)
	partial.durabilityQuorumType = nil
	for _, tt := range []struct {
		name               string
		decision, proposal unvalidatedRuleRow
		want               string
	}{
		{"no decision", unvalidatedRuleRow{}, unvalidatedRuleRow{}, "current_rule row has no decision"},
		{"part of a proposal", good, partial, "failed to parse proposal: partially populated rule row (4/5 core columns set)"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := buildPoolerPosition(tt.decision, "", tt.proposal, "0/0")
			require.ErrorContains(t, err, tt.want)
		})
	}
}
