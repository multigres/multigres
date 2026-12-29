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

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

// ruleNumber identifies a specific rule version by coordinator term and subterm.
type ruleNumber struct {
	coordinatorTerm int64
	leaderSubterm   int64
}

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

	force              bool
	skipOutgoingQuorum bool        // skip BuildPolicyTransition; apply incoming GUC directly
	previousRule       *ruleNumber // for compare-and-swap; nil means no check
	promotionHook      promotionFn // non-nil iff postgres is known to be in recovery
}

// promotionFn is called by UpdateRule after the pre-promote GUC is applied and
// before the rule history write. It must call pg_promote() and wait for promotion
// to complete. It is provided iff the caller has already verified that postgres
// is in recovery.
type promotionFn func(ctx context.Context) error

// Accessors for the builder's fields. Exposed so callers and tests in other
// packages can inspect a constructed update.
func (b *RuleUpdateBuilder) GetEventType() string                      { return b.eventType }
func (b *RuleUpdateBuilder) GetReason() string                         { return b.reason }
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

// GetPreviousRule returns the compare-and-swap rule number set via
// WithPreviousRule, and whether one was set at all. Exposed for tests.
func (b *RuleUpdateBuilder) GetPreviousRule() (coordinatorTerm, leaderSubterm int64, ok bool) {
	if b.previousRule == nil {
		return 0, 0, false
	}
	return b.previousRule.coordinatorTerm, b.previousRule.leaderSubterm, true
}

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

func (b *RuleUpdateBuilder) WithForce() *RuleUpdateBuilder {
	b.force = true
	return b
}

// WithSkipOutgoingQuorum instructs UpdateRule to skip BuildPolicyTransition and apply
// the incoming cohort GUC directly (Both = Incoming). Used for coordinator-directed
// changes where the outgoing cohort is empty (bootstrap) or the coordinator has already
// verified the transition is safe, so no dual-ack window is needed.
func (b *RuleUpdateBuilder) WithSkipOutgoingQuorum() *RuleUpdateBuilder {
	b.skipOutgoingQuorum = true
	return b
}

// WithPreviousRule adds a compare-and-swap check: the update only proceeds if the
// current rule matches the given coordinator term and subterm.
func (b *RuleUpdateBuilder) WithPreviousRule(coordinatorTerm, leaderSubterm int64) *RuleUpdateBuilder {
	b.previousRule = &ruleNumber{coordinatorTerm: coordinatorTerm, leaderSubterm: leaderSubterm}
	return b
}
