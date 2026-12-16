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

package multiorch

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/faultinject"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/testpoll"
)

// TestLeaderOwnRuleChangeStuckIsDecided holds a leader's own rule change
// (removing a cohort member) after its proposal is written, until the RPC
// gives up, as when the write times out waiting on followers. The leader's WAL
// is left holding an undecided proposal naming itself at its current term.
// Heartbeats keep committing, so the leader's postgres monitor decides the
// proposal itself, and multiorch must not replace the healthy primary meanwhile.
func TestLeaderOwnRuleChangeStuckIsDecided(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping TestLeaderOwnRuleChangeStuckIsDecided in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: no real postgres binaries available")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
	)
	defer cleanup()
	setup.StartMultiorchs(t.Context(), t)

	leaderName := setup.PrimaryName
	leader := setup.GetPrimary(t)
	require.NotNil(t, leader)
	client, err := shardsetup.NewMultipoolerClient(leader.Multipooler.GrpcPort)
	require.NoError(t, err)
	defer client.Close()

	resp, err := client.Manager.Status(utils.WithShortDeadline(t), &multipoolermanagerdatapb.StatusRequest{})
	require.NoError(t, err)
	decided := resp.GetConsensusStatus().GetCurrentPosition().GetPosition().GetDecision().GetRuleNumber()
	term := decided.GetCoordinatorTerm()

	var standbyName string
	for name := range setup.Multipoolers {
		if name != leaderName {
			standbyName = name
			break
		}
	}

	setup.SetFaults(t, leaderName, fmt.Sprintf("%s delay=10m", faultinject.RuleBeforeDecide))
	t.Cleanup(func() { setup.SetFaults(t, leaderName, "") })

	// The fault holds the rule change until this deadline, then it fails.
	_, err = client.Consensus.UpdateConsensusRule(utils.WithTimeout(t, 5*time.Second), &multipoolermanagerdatapb.UpdateConsensusRuleRequest{
		Operation: multipoolermanagerdatapb.RuleOperation_RULE_OPERATION_COHORT_REMOVE,
		StandbyIds: []*clustermetadatapb.ID{{
			Component: clustermetadatapb.ID_MULTIPOOLER,
			Cell:      setup.CellName,
			Name:      standbyName,
		}},
		ExpectedOutgoingRule: decided,
	})
	require.Equal(t, codes.DeadlineExceeded, status.Code(err), "the held rule change should time out: %v", err)

	// The proposal the held write left behind is the next rule in this term.
	proposed := &clustermetadatapb.RuleNumber{CoordinatorTerm: term, LeaderSubterm: decided.GetLeaderSubterm() + 1}
	position := func() *clustermetadatapb.RulePosition {
		resp, err := client.Manager.Status(utils.WithShortDeadline(t), &multipoolermanagerdatapb.StatusRequest{})
		if err != nil {
			return nil
		}
		return resp.GetConsensusStatus().GetCurrentPosition().GetPosition()
	}
	// Release later writes: multiorch re-adds the removed standby once the
	// change is decided, and that write must not be held too.
	setup.SetFaults(t, leaderName, "")

	require.Eventually(t, func() bool {
		pos := position()
		return commonconsensus.IsRuleDecided(pos) &&
			commonconsensus.CompareRuleNumbers(pos.GetDecision().GetRuleNumber(), proposed) >= 0
	}, utils.ScaleTimeout(30*time.Second), 500*time.Millisecond, "the leader should decide its own stuck rule change")

	// Several multiorch cycles: the leader must keep its term.
	testpoll.Never(t, func() bool {
		pos := position()
		return pos != nil && commonconsensus.PossiblyUndecidedRule(pos).GetRuleNumber().GetCoordinatorTerm() != term
	}, 30*time.Second, time.Second, "multiorch replaced a primary whose own rule change was waiting on followers")
}
