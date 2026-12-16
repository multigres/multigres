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

package analysis

import (
	"errors"
	"fmt"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multiorch/internal/snapshot"
	"github.com/multigres/multigres/go/services/multiorch/recovery/types"
)

// RuleStateInvalidAnalyzer alerts when poolers report rules that no correct
// run of the consensus protocol produces (see CheckRulesConsistent and
// ValidateShardRule), so a human looks at the shard. It only alerts: the other
// analyzers still act on the shard's highest rule.
type RuleStateInvalidAnalyzer struct {
	factory ActionFactory
}

func (a *RuleStateInvalidAnalyzer) Name() types.CheckName {
	return "RuleStateInvalid"
}

func (a *RuleStateInvalidAnalyzer) RecoveryAction() types.RecoveryAction {
	return a.factory.NewAlertOnlyAction()
}

func (a *RuleStateInvalidAnalyzer) Analyze(sa *snapshot.Shard) ([]types.Problem, error) {
	if a.factory == nil {
		return nil, errors.New("recovery action factory not initialized")
	}
	statuses := make([]*clustermetadatapb.ConsensusStatus, 0, len(sa.Poolers))
	for _, p := range sa.Poolers {
		if cs := p.GetConsensusStatus(); cs != nil {
			statuses = append(statuses, cs)
		}
	}
	rule := sa.HighestIntendedRule().PossiblyUndecidedRule()
	reporter, err := commonconsensus.CheckRulesConsistent(statuses)
	if err == nil {
		reporter, err = rule.GetLeaderId(), commonconsensus.ValidateShardRule(rule)
	}
	if err == nil {
		return nil, nil
	}
	return []types.Problem{{
		Code:        types.ProblemShardRuleStateInvalid,
		CheckName:   a.Name(),
		PoolerID:    reporter,
		ShardRef:    sa.ShardRef,
		Description: fmt.Sprintf("Shard %s rule state is invalid and needs a human: %v", sa.ShardRef, err),
		// Normal until it has run in production without false alerts.
		Priority: types.PriorityNormal,
		// Pooler-scoped so it doesn't hold back fixes that need a healthy
		// leader: it changes no decision.
		Scope:          types.ScopePooler,
		DetectedAt:     sa.Now,
		RecoveryAction: a.factory.NewAlertOnlyAction(),
	}}, nil
}
