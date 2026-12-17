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

// Package analysistest has fakes for testing analyzers. It doesn't import
// analysis, so the analysis package's own tests can use it.
package analysistest

import (
	"context"

	"github.com/multigres/multigres/go/services/multiorch/recovery/actions"
	"github.com/multigres/multigres/go/services/multiorch/recovery/types"
)

// Action is a named recovery action. Analyzers only attach actions to
// problems, so it never runs.
type Action string

func (Action) Execute(context.Context, types.RecheckedProblem) error { return nil }
func (a Action) Metadata() types.RecoveryMetadata {
	return types.RecoveryMetadata{Name: string(a)}
}
func (Action) RequiresHealthyLeader() bool { return false }

// ActionFactory is an analysis.ActionFactory whose actions are only names.
type ActionFactory struct{}

func (ActionFactory) NewShardInitAction() types.RecoveryAction     { return Action("ShardInit") }
func (ActionFactory) NewAppointLeaderAction() types.RecoveryAction { return Action("AppointLeader") }
func (ActionFactory) NewFixReplicationAction() types.RecoveryAction {
	return Action("FixReplication")
}

func (ActionFactory) NewDemoteStaleLeaderAction() types.RecoveryAction {
	return Action("DemoteStaleLeader")
}

func (ActionFactory) NewReconcileCohortAction() types.RecoveryAction {
	return Action("ReconcileCohort")
}

func (ActionFactory) NewReconnectRecruitAbandonedAction() types.RecoveryAction {
	return Action("ReconnectRecruitAbandoned")
}

// The engine recognizes alert-only problems by this name.
func (ActionFactory) NewAlertOnlyAction() types.RecoveryAction {
	return Action(actions.AlertOnlyActionName)
}
