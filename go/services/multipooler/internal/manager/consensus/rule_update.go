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
	"context"
	"time"

	"github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// RuleUpdateBuilder constructs the parameters for UpdateRule.
// coordinatorID, eventType, reason, and createdAt are always required.
// Fields not set via builder methods retain their current value in current_rule.
type RuleUpdateBuilder struct {
	// required
	termNumber    int64
	coordinatorID *clustermetadatapb.ID
	eventType     string
	reason        string
	createdAt     time.Time

	// optional; nil means keep the existing value in current_rule
	leaderID         *clustermetadatapb.ID
	cohortMembers    []*clustermetadatapb.ID
	durabilityPolicy *clustermetadatapb.DurabilityPolicy

	// history-only optional fields
	walPosition     string
	operation       string
	acceptedMembers []*clustermetadatapb.ID

	skipOutgoingQuorum bool                          // see WithSkipOutgoingQuorum
	previousRule       *clustermetadatapb.RuleNumber // for compare-and-swap; nil means no check
	promotionHook      promotionFn                   // non-nil iff postgres is known to be in recovery
}

// promotionFn is called by UpdateRule after the standby policy is set and
// before the rule history write. It must call pg_promote() and wait for promotion
// to complete. It is provided iff the caller has already verified that postgres
// is in recovery.
type promotionFn func(ctx context.Context) error

// Accessors for the builder's fields. Exposed so callers and tests in other
// packages can inspect a constructed update.
func (b *RuleUpdateBuilder) GetEventType() string                      { return b.eventType }
func (b *RuleUpdateBuilder) GetTermNumber() int64                      { return b.termNumber }
func (b *RuleUpdateBuilder) GetCoordinatorID() *clustermetadatapb.ID   { return b.coordinatorID }
func (b *RuleUpdateBuilder) GetLeaderID() *clustermetadatapb.ID        { return b.leaderID }
func (b *RuleUpdateBuilder) GetCohortMembers() []*clustermetadatapb.ID { return b.cohortMembers }
func (b *RuleUpdateBuilder) GetWALPosition() string                    { return b.walPosition }

func (b *RuleUpdateBuilder) GetDurabilityPolicy() *clustermetadatapb.DurabilityPolicy {
	return b.durabilityPolicy
}
func (b *RuleUpdateBuilder) GetAcceptedMembers() []*clustermetadatapb.ID { return b.acceptedMembers }

// GetPromotionHook returns the promotion hook set on this update, if any. Exposed for tests.
func (b *RuleUpdateBuilder) GetPromotionHook() promotionFn { return b.promotionHook }

// GetSkipOutgoingQuorum reports whether WithSkipOutgoingQuorum was called. Exposed for tests.
func (b *RuleUpdateBuilder) GetSkipOutgoingQuorum() bool { return b.skipOutgoingQuorum }

// GetPreviousRule returns the rule number set via WithPreviousRule, or nil. Exposed for tests.
func (b *RuleUpdateBuilder) GetPreviousRule() *clustermetadatapb.RuleNumber { return b.previousRule }

func NewRuleUpdate(termNumber int64, coordinatorID *clustermetadatapb.ID, eventType, reason string, createdAt time.Time) *RuleUpdateBuilder {
	return &RuleUpdateBuilder{
		termNumber:    termNumber,
		coordinatorID: coordinatorID,
		eventType:     eventType,
		reason:        reason,
		createdAt:     createdAt,
	}
}

func (b *RuleUpdateBuilder) WithLeader(id *clustermetadatapb.ID) *RuleUpdateBuilder {
	b.leaderID = id
	return b
}

func (b *RuleUpdateBuilder) WithCohort(members []*clustermetadatapb.ID) *RuleUpdateBuilder {
	b.cohortMembers = members
	return b
}

func (b *RuleUpdateBuilder) WithWALPosition(pos string) *RuleUpdateBuilder {
	b.walPosition = pos
	return b
}

func (b *RuleUpdateBuilder) WithPromotionHook(fn promotionFn) *RuleUpdateBuilder {
	b.promotionHook = fn
	return b
}

func (b *RuleUpdateBuilder) WithOperation(op string) *RuleUpdateBuilder {
	b.operation = op
	return b
}

func (b *RuleUpdateBuilder) WithAcceptedMembers(members []*clustermetadatapb.ID) *RuleUpdateBuilder {
	b.acceptedMembers = members
	return b
}

func (b *RuleUpdateBuilder) WithDurabilityPolicy(policy *clustermetadatapb.DurabilityPolicy) *RuleUpdateBuilder {
	b.durabilityPolicy = policy
	return b
}

// WithSkipOutgoingQuorum makes the change need only the new cohort's acknowledgement, not the
// old one's. It is for changes a coordinator has certified as safe, or whose old cohort is
// empty (bootstrap).
func (b *RuleUpdateBuilder) WithSkipOutgoingQuorum() *RuleUpdateBuilder {
	b.skipOutgoingQuorum = true
	return b
}

// WithPreviousRule adds a compare-and-swap check: the update only proceeds if number is still
// the current rule's. A nil number matches no rule, so that a caller that doesn't know the
// current rule can't skip the check by accident.
func (b *RuleUpdateBuilder) WithPreviousRule(number *clustermetadatapb.RuleNumber) *RuleUpdateBuilder {
	if number == nil {
		number = &clustermetadatapb.RuleNumber{}
	}
	b.previousRule = number
	return b
}

// validate checks that the caller supplied who made the change and when. Without this, a nil
// coordinatorID would be written as "", which NOT NULL accepts, and a zero createdAt as a
// zero timestamp.
func (b *RuleUpdateBuilder) validate() error {
	if b.coordinatorID == nil {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"UpdateRule requires a non-nil coordinator_id")
	}
	if b.createdAt.IsZero() {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"UpdateRule requires a non-zero created_at")
	}
	return nil
}

// nextRuleNumber returns the number of the rule that update makes out of current: the next
// subterm in the same term, or subterm 0 in a newer one. It fails if WithPreviousRule named
// another rule than current, or if current's term is already newer.
func nextRuleNumber(current *clustermetadatapb.RuleNumber, update *RuleUpdateBuilder) (*clustermetadatapb.RuleNumber, error) {
	if update.previousRule != nil && consensus.CompareRuleNumbers(current, update.previousRule) != 0 {
		return nil, errRuleConflict
	}
	term := current.GetCoordinatorTerm()
	switch {
	case update.termNumber > term:
		return &clustermetadatapb.RuleNumber{CoordinatorTerm: update.termNumber}, nil
	case update.termNumber < term:
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL,
			"rule update rejected for term %d: current rule is at term %d",
			update.termNumber, term)
	default:
		return &clustermetadatapb.RuleNumber{CoordinatorTerm: term, LeaderSubterm: current.GetLeaderSubterm() + 1}, nil
	}
}
