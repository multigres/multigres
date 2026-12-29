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
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// unvalidatedRuleRow holds the raw, nullable column values for one rule
// (decision or proposal) as scanned directly from SQL. Nullability here
// tracks the Go scan target, not whether the value is logically optional —
// see validate, the only way to turn this into a usable rule.
type unvalidatedRuleRow struct {
	coordinatorTerm         *int64
	leaderSubterm           *int64
	leaderIDStr             *string
	cohortNames             []string
	durabilityPolicyName    *string
	durabilityQuorumType    *string
	durabilityRequiredCount *int64
	createdAt               *time.Time
}

// validate resolves r into a *clustermetadatapb.ShardRule — the only type
// that can hold a parsed rule past this point, so once validate succeeds,
// callers work with real, non-optional fields (RuleNumber, DurabilityPolicy)
// instead of re-deriving presence from raw nullable columns at each use.
//
// Returns (nil, nil) if r is entirely unpopulated: for a proposal this means
// no pending proposal, since current_rule's proposal_* columns are always
// NULL together (see CreateRuleTables). A row that's only partially
// populated is never treated as absent — that violates the "NULL together"
// invariant and means corrupted state, so it's reported as an error instead
// of silently defaulting the missing columns away.
//
// leader_id is nil-able regardless of decision vs. proposal: the initial
// {0,1} bootstrap decision has no leader yet, and it's not part of the
// "populated together" core — see the set/total check below.
func (r unvalidatedRuleRow) validate() (*clustermetadatapb.ShardRule, error) {
	set := 0
	const total = 5
	for _, isSet := range []bool{
		r.coordinatorTerm != nil,
		r.leaderSubterm != nil,
		r.durabilityPolicyName != nil,
		r.durabilityQuorumType != nil,
		r.durabilityRequiredCount != nil,
	} {
		if isSet {
			set++
		}
	}
	if set == 0 {
		return nil, nil
	}
	if set != total {
		return nil, fmt.Errorf("partially populated rule row (%d/%d core columns set): expected all NULL together or all set together", set, total)
	}

	rule, err := buildShardRule(*r.coordinatorTerm, *r.leaderSubterm, r.leaderIDStr, r.cohortNames,
		*r.durabilityPolicyName, *r.durabilityQuorumType, *r.durabilityRequiredCount)
	if err != nil {
		return nil, err
	}
	if r.createdAt != nil && !r.createdAt.IsZero() {
		rule.CreationTime = timestamppb.New(*r.createdAt)
	}
	return rule, nil
}

// buildShardRule constructs a *clustermetadatapb.ShardRule from raw DB column
// values shared by both the decision and proposal column groups. leaderIDStr is
// an app-name formatted string (e.g. "zone1_pooler-name").
func buildShardRule(
	coordinatorTerm, leaderSubterm int64,
	leaderIDStr *string,
	cohortNames []string,
	durabilityPolicyName, durabilityQuorumType string,
	durabilityRequiredCount int64,
) (*clustermetadatapb.ShardRule, error) {
	rule := &clustermetadatapb.ShardRule{
		RuleNumber: &clustermetadatapb.RuleNumber{
			CoordinatorTerm: coordinatorTerm,
			LeaderSubterm:   leaderSubterm,
		},
	}

	if leaderIDStr != nil {
		id, err := ParseApplicationName(*leaderIDStr)
		if err != nil {
			return nil, mterrors.Wrapf(err, "failed to parse leader_id %q", *leaderIDStr)
		}
		rule.LeaderId = id
	}

	cohortIDs, err := appNamesToIDs(cohortNames)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to parse cohort_members")
	}
	rule.CohortMembers = cohortIDs

	v, ok := clustermetadatapb.QuorumType_value[durabilityQuorumType]
	if !ok {
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "unknown quorum_type %q", durabilityQuorumType)
	}
	rule.DurabilityPolicy = &clustermetadatapb.DurabilityPolicy{
		PolicyName:    durabilityPolicyName,
		QuorumType:    clustermetadatapb.QuorumType(v),
		RequiredCount: int32(durabilityRequiredCount),
	}
	return rule, nil
}

// buildPoolerPosition constructs a *clustermetadatapb.PoolerPosition from raw DB column values.
// coordinatorIDStr is an app-name formatted string, decision-only — a proposal never carries a
// coordinator_id, since it's verified purely by rule number, cohort, and durability policy, not
// coordinator identity.
func buildPoolerPosition(
	decision unvalidatedRuleRow,
	coordinatorIDStr string,
	proposal unvalidatedRuleRow,
	lsn string,
) (*clustermetadatapb.PoolerPosition, error) {
	decisionRule, err := decision.validate()
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to parse decision")
	}
	if decisionRule == nil {
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "current_rule row has no decision")
	}

	if coordinatorIDStr != "" {
		// Coordinator IDs are multiorch, not multipooler — ParseApplicationName
		// is pooler-specific, so decode the cell_name encoding directly.
		cell, name, err := topoclient.SplitClusterID(coordinatorIDStr)
		if err != nil {
			return nil, mterrors.Wrapf(err, "failed to parse coordinator_id %q", coordinatorIDStr)
		}
		decisionRule.CoordinatorId = &clustermetadatapb.ID{
			Component: clustermetadatapb.ID_MULTIORCH,
			Cell:      cell,
			Name:      name,
		}
	}

	proposalRule, err := proposal.validate()
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to parse proposal")
	}

	return &clustermetadatapb.PoolerPosition{
		Position: &clustermetadatapb.RulePosition{Decision: decisionRule, Proposal: proposalRule},
		Lsn:      lsn,
	}, nil
}

// appNamesToIDs converts a slice of app-name formatted strings to proto IDs.
func appNamesToIDs(names []string) ([]*clustermetadatapb.ID, error) {
	ids := make([]*clustermetadatapb.ID, 0, len(names))
	for _, name := range names {
		id, err := ParseApplicationName(name)
		if err != nil {
			return nil, mterrors.Wrapf(err, "invalid ID %q", name)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// ruleHistoryRecord represents a row from multigres.rule_history or multigres.current_rule.
type ruleHistoryRecord struct {
	CoordinatorTerm         int64
	LeaderSubterm           int64
	EventType               string
	LeaderID                *ReplicaID // nil if not set
	CoordinatorID           *string    // informational only; component type is not stored
	WALPosition             *string
	Operation               *string
	Reason                  string
	CohortMembers           []ReplicaID
	AcceptedMembers         []ReplicaID
	DurabilityPolicyName    string
	DurabilityQuorumType    string
	DurabilityRequiredCount int32
	Decided                 bool
	CreatedAt               time.Time
}

// scanRuleHistoryRow scans string-typed DB columns into a ruleHistoryRecord,
// parsing leader_id, cohort_members, and accepted_members into poolerIDs.
// leaderIDStr, cohortNames, and acceptedNames are intermediary scan targets.
func scanRuleHistoryRow(rec *ruleHistoryRecord, leaderIDStr *string, cohortNames, acceptedNames []string) error {
	if leaderIDStr != nil {
		id, err := ParseApplicationName(*leaderIDStr)
		if err != nil {
			return mterrors.Wrapf(err, "failed to parse leader_id %q", *leaderIDStr)
		}
		p := ReplicaID{id: id, appName: *leaderIDStr}
		rec.LeaderID = &p
	}
	cohort, err := ParseReplicaIDStrings(cohortNames)
	if err != nil {
		return mterrors.Wrap(err, "failed to parse cohort_members")
	}
	rec.CohortMembers = cohort

	accepted, err := ParseReplicaIDStrings(acceptedNames)
	if err != nil {
		return mterrors.Wrap(err, "failed to parse accepted_members")
	}
	rec.AcceptedMembers = accepted
	return nil
}
