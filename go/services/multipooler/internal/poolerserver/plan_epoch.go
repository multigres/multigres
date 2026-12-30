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

package poolerserver

import (
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/pb/query"
)

// checkPlanEpochLocked refuses a request whose target claims a plan_epoch
// lower than the pooler's known one, with MTF03. The message names the
// pooler's plan_epoch for people; the gateway reads only the code. A
// plan_epoch of 0 makes no claim, since a catalog's plan_epoch starts at 1,
// and is admitted; so is any claim while the pooler knows none (0).
//
// Every change to a plan-time input advances plan_epoch: a shard key changing
// in place, a table moving between tablegroups, reads switching to another
// location. A gateway whose snapshot predates the change plans against the
// old catalog; refusing its requests here, before any work runs, makes it
// plan again. It applies whatever the routing role. It reads only fields
// under s.mu, which the caller holds, and allocates nothing unless it
// refuses.
//
// The check keeps stale plans out; it does not stop writes. Poolers learn a
// new plan_epoch at different moments, so a change that moves where rows are
// written (MoveTables between serving tablegroups) also needs a fence on the
// old location, which stops its writes at a known position for the cutover
// and drains its reserved connections. That is why existing reserved
// connections never reach this check: under that rule, none spans a change
// that moves writes, and refusing one partway through a transaction could not
// undo the statements it already ran.
//
// The known plan_epoch is learned from catalog reads (ApplyCatalogRead).
func (s *QueryPoolerServer) checkPlanEpochLocked(target *query.Target) error {
	if claim := target.GetPlanEpoch(); claim == 0 || claim >= s.planEpoch {
		return nil
	}
	return mterrors.MTF03.New(s.planEpoch)
}
