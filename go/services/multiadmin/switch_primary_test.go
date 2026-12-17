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

package multiadmin

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

func makeRoutedPooler(cell, name string, role clustermetadatapb.RoutingRole) *clustermetadatapb.Multipooler {
	p := makePooler(cell, name)
	p.RoutingState = &clustermetadatapb.RoutingState{Role: role}
	return p
}

// statusAtRule reports a decided rule at the given term naming leader.
func statusAtRule(term int64, leader *clustermetadatapb.ID) *multipoolermanagerdatapb.StatusResponse {
	return &multipoolermanagerdatapb.StatusResponse{
		ConsensusStatus: &clustermetadatapb.ConsensusStatus{
			CurrentPosition: &clustermetadatapb.PoolerPosition{
				Position: &clustermetadatapb.RulePosition{
					Decision: &clustermetadatapb.ShardRule{
						RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: term},
						LeaderId:   leader,
					},
				},
			},
		},
	}
}

// leaderStatusAtRule is statusAtRule for the leader, with the given cohort
// members streaming from it.
func leaderStatusAtRule(term int64, leader *clustermetadatapb.ID, streaming ...*clustermetadatapb.ID) *multipoolermanagerdatapb.StatusResponse {
	resp := statusAtRule(term, leader)
	resp.ConsensusStatus.CurrentPosition.Position.Decision.CohortMembers = append([]*clustermetadatapb.ID{leader}, streaming...)
	resp.Status = &multipoolermanagerdatapb.Status{
		PrimaryStatus: &multipoolermanagerdatapb.PrimaryStatus{ConnectedFollowers: streaming},
	}
	return resp
}

// failResign fails ResignLeadership and passes every other call through.
type failResign struct {
	*rpcclient.FakeClient
}

func (f failResign) ResignLeadership(context.Context, *clustermetadatapb.Multipooler, *multipoolermanagerdatapb.ResignLeadershipRequest) (*multipoolermanagerdatapb.ResignLeadershipResponse, error) {
	return nil, status.Error(codes.Unavailable, "pooler unreachable")
}

func TestSwitchPrimary_NoShardRef(t *testing.T) {
	s := newTestServer(t, "cell1")
	_, err := s.SwitchPrimary(t.Context(), &multiadminpb.SwitchPrimaryRequest{})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestSwitchPrimary_NoPrimaryFound(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	// Register a replica only — no primary.
	replica := makeRoutedPooler("cell1", "mp-replica", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, replica))

	_, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
	})
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestSwitchPrimary_IgnoresUnmanagedPoolers(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	// The only primary is unmanaged: its leadership is external, so there is
	// nothing for multigres to resign.
	primary := makeRoutedPooler("cell1", "mp-unmanaged", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	primary.LeadershipMode = clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_UNMANAGED
	replica := makeRoutedPooler("cell1", "mp-replica", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, primary))
	require.NoError(t, s.ts.CreateMultipooler(ctx, replica))

	fc := rpcclient.NewFakeClient()
	s.SetRPCClient(fc)

	_, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
	})
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))
	assert.Empty(t, fc.GetCallLog())
}

func TestSwitchPrimary_NoStandby(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	// Register a primary only — no standby to promote to.
	primary := makeRoutedPooler("cell1", "mp-primary", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	require.NoError(t, s.ts.CreateMultipooler(ctx, primary))

	_, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
	})
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestSwitchPrimary_Success(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	primary := makeRoutedPooler("cell1", "mp-primary", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	replica := makeRoutedPooler("cell1", "mp-replica", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, primary))
	require.NoError(t, s.ts.CreateMultipooler(ctx, replica))

	fc := rpcclient.NewFakeClient()
	primaryKey := topoclient.ComponentIDString(primary.Id)
	fc.SetResignLeadershipResponse(primaryKey, &multipoolermanagerdatapb.ResignLeadershipResponse{
		FlushLsn: "0/2000000",
	})
	fc.SetStatusResponse(primaryKey, leaderStatusAtRule(1, primary.Id, replica.Id))
	fc.SetStatusResponse(topoclient.ComponentIDString(replica.Id), statusAtRule(2, replica.Id))
	s.SetRPCClient(fc)

	resp, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
		Reason:   "unit test",
	})
	require.NoError(t, err)
	assert.Equal(t, "mp-primary", resp.GetOldLeaderId().GetName())
	assert.Equal(t, "mp-replica", resp.GetNewLeaderId().GetName())
}

func TestSwitchPrimary_OldLeaderRenamed(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	primary := makeRoutedPooler("cell1", "mp-primary", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	replica := makeRoutedPooler("cell1", "mp-replica", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, primary))
	require.NoError(t, s.ts.CreateMultipooler(ctx, replica))

	fc := rpcclient.NewFakeClient()
	primaryKey := topoclient.ComponentIDString(primary.Id)
	fc.SetResignLeadershipResponse(primaryKey, &multipoolermanagerdatapb.ResignLeadershipResponse{})
	fc.SetStatusResponse(primaryKey, leaderStatusAtRule(1, primary.Id, replica.Id))
	// The replica follows a newer rule that names the old leader again.
	fc.SetStatusResponse(topoclient.ComponentIDString(replica.Id), statusAtRule(2, primary.Id))
	s.SetRPCClient(fc)

	_, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
	})
	require.Error(t, err)
	assert.Equal(t, codes.Aborted, status.Code(err))
	assert.Contains(t, err.Error(), "was named leader again at term 2")
}

func TestSwitchPrimary_LeaderLedRuleIsNotAFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	s := newTestServer(t, "cell1")

	primary := makeRoutedPooler("cell1", "mp-primary", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	replica := makeRoutedPooler("cell1", "mp-replica", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, primary))
	require.NoError(t, s.ts.CreateMultipooler(ctx, replica))

	fc := rpcclient.NewFakeClient()
	primaryKey := topoclient.ComponentIDString(primary.Id)
	fc.SetResignLeadershipResponse(primaryKey, &multipoolermanagerdatapb.ResignLeadershipResponse{})
	fc.SetStatusResponse(primaryKey, leaderStatusAtRule(1, primary.Id, replica.Id))
	// A leader-led rule (same coordinator term, higher subterm) naming the old
	// leader, e.g. a cohort update: keep waiting rather than fail.
	leaderLed := statusAtRule(1, primary.Id)
	leaderLed.ConsensusStatus.CurrentPosition.Position.Decision.RuleNumber.LeaderSubterm = 1
	fc.SetStatusResponse(topoclient.ComponentIDString(replica.Id), leaderLed)
	s.SetRPCClient(fc)

	_, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
	})
	require.Error(t, err)
	assert.Equal(t, codes.Aborted, status.Code(err), "a subterm bump must not read as re-promotion")
	assert.Contains(t, err.Error(), "no new leader was decided")
}

func TestSwitchPrimary_NoNewLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	s := newTestServer(t, "cell1")

	primary := makeRoutedPooler("cell1", "mp-primary", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	replica := makeRoutedPooler("cell1", "mp-replica", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, primary))
	require.NoError(t, s.ts.CreateMultipooler(ctx, replica))

	fc := rpcclient.NewFakeClient()
	primaryKey := topoclient.ComponentIDString(primary.Id)
	fc.SetResignLeadershipResponse(primaryKey, &multipoolermanagerdatapb.ResignLeadershipResponse{})
	fc.SetStatusResponse(primaryKey, leaderStatusAtRule(1, primary.Id, replica.Id))
	fc.SetStatusResponse(topoclient.ComponentIDString(replica.Id), statusAtRule(1, primary.Id))
	s.SetRPCClient(fc)

	_, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
	})
	require.Error(t, err)
	assert.Equal(t, codes.Aborted, status.Code(err), "not DeadlineExceeded, which a client might retry and resign the new leader")
	assert.Contains(t, err.Error(), "no new leader was decided")
}

// TestSwitchPrimary_BackoffWait verifies that SwitchPrimary waits for the
// coordinator backoff window to expire before calling ResignLeadership when
// the primary reports a very recent TermRevocation.
func TestSwitchPrimary_BackoffWait(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	primary := makeRoutedPooler("cell1", "mp-primary", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	replica := makeRoutedPooler("cell1", "mp-replica", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, primary))
	require.NoError(t, s.ts.CreateMultipooler(ctx, replica))

	fc := rpcclient.NewFakeClient()
	primaryKey := topoclient.ComponentIDString(primary.Id)
	// Report a TermRevocation initiated 3.6 seconds ago so the backoff path
	// triggers but the remaining wait is small (~400 ms + 500 ms jitter).
	primaryStatus := leaderStatusAtRule(1, primary.Id, replica.Id)
	primaryStatus.ConsensusStatus.TermRevocation = &clustermetadatapb.TermRevocation{
		CoordinatorInitiatedAt: timestamppb.New(time.Now().Add(-3600 * time.Millisecond)),
	}
	fc.SetStatusResponse(primaryKey, primaryStatus)
	fc.SetStatusResponse(topoclient.ComponentIDString(replica.Id), statusAtRule(2, replica.Id))
	fc.SetResignLeadershipResponse(primaryKey, &multipoolermanagerdatapb.ResignLeadershipResponse{
		FlushLsn: "0/3000000",
	})
	s.SetRPCClient(fc)

	resp, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
	})
	require.NoError(t, err)
	assert.Equal(t, "mp-primary", resp.GetOldLeaderId().GetName())
}

func TestSwitchPrimary_ResignLeadershipError(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	primary := makeRoutedPooler("cell1", "mp-primary", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	replica := makeRoutedPooler("cell1", "mp-replica", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, primary))
	require.NoError(t, s.ts.CreateMultipooler(ctx, replica))

	fc := rpcclient.NewFakeClient()
	fc.SetStatusResponse(topoclient.ComponentIDString(primary.Id), leaderStatusAtRule(1, primary.Id, replica.Id))
	s.SetRPCClient(failResign{fc})

	_, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
	})
	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Contains(t, err.Error(), "ResignLeadership failed")
}

func TestSwitchPrimary_LeaderUnreachable(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	primary := makeRoutedPooler("cell1", "mp-primary", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	replica := makeRoutedPooler("cell1", "mp-replica", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, primary))
	require.NoError(t, s.ts.CreateMultipooler(ctx, replica))

	fc := rpcclient.NewFakeClient()
	primaryKey := topoclient.ComponentIDString(primary.Id)
	fc.Errors[primaryKey] = status.Error(codes.Unavailable, "pooler unreachable")
	s.SetRPCClient(fc)

	_, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef: &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
	})
	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	for _, call := range fc.GetCallLog() {
		assert.NotContains(t, call, "ResignLeadership", "never resign a leader whose status can't be read")
	}
}

// TestSwitchPrimary_AvoidLeaderAlreadyMoved verifies that a retry naming the
// leader to move off returns the current leader without resigning it.
func TestSwitchPrimary_AvoidLeaderAlreadyMoved(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	oldLeader := makeRoutedPooler("cell1", "mp-old", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	newLeader := makeRoutedPooler("cell1", "mp-new", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	require.NoError(t, s.ts.CreateMultipooler(ctx, oldLeader))
	require.NoError(t, s.ts.CreateMultipooler(ctx, newLeader))

	fc := rpcclient.NewFakeClient()
	s.SetRPCClient(fc)

	resp, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef:      &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
		AvoidLeaderId: oldLeader.Id,
	})
	require.NoError(t, err)
	assert.Equal(t, "mp-old", resp.GetOldLeaderId().GetName())
	assert.Equal(t, "mp-new", resp.GetNewLeaderId().GetName())
	assert.Empty(t, fc.GetCallLog(), "nothing to resign")
}

// TestSwitchPrimary_AvoidLeaderStillLeads verifies that naming the current
// leader as the one to avoid switches over as usual.
func TestSwitchPrimary_AvoidLeaderStillLeads(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	primary := makeRoutedPooler("cell1", "mp-primary", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	replica := makeRoutedPooler("cell1", "mp-replica", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, primary))
	require.NoError(t, s.ts.CreateMultipooler(ctx, replica))

	fc := rpcclient.NewFakeClient()
	fc.SetStatusResponse(topoclient.ComponentIDString(primary.Id), leaderStatusAtRule(1, primary.Id, replica.Id))
	fc.SetStatusResponse(topoclient.ComponentIDString(replica.Id), statusAtRule(2, replica.Id))
	s.SetRPCClient(fc)

	resp, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef:      &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
		AvoidLeaderId: primary.Id,
	})
	require.NoError(t, err)
	assert.Equal(t, "mp-replica", resp.GetNewLeaderId().GetName())
}

// TestSwitchPrimary_AvoidLeaderRetryMidSwitchover verifies that a retry during
// a switchover, after the leader to avoid resigned and before a new one serves,
// waits for the new leader instead of failing with NotFound.
func TestSwitchPrimary_AvoidLeaderRetryMidSwitchover(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	// Neither pooler is routed as primary yet.
	oldLeader := makeRoutedPooler("cell1", "mp-old", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	newLeader := makeRoutedPooler("cell1", "mp-new", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, oldLeader))
	require.NoError(t, s.ts.CreateMultipooler(ctx, newLeader))

	fc := rpcclient.NewFakeClient()
	fc.SetStatusResponse(topoclient.ComponentIDString(oldLeader.Id), statusAtRule(1, oldLeader.Id))
	fc.SetStatusResponse(topoclient.ComponentIDString(newLeader.Id), statusAtRule(2, newLeader.Id))
	s.SetRPCClient(fc)

	resp, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef:      &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
		AvoidLeaderId: oldLeader.Id,
	})
	require.NoError(t, err)
	assert.Equal(t, "mp-old", resp.GetOldLeaderId().GetName())
	assert.Equal(t, "mp-new", resp.GetNewLeaderId().GetName())
	for _, call := range fc.GetCallLog() {
		assert.NotContains(t, call, "ResignLeadership", "the leader already resigned")
	}
}

// TestSwitchPrimary_AvoidLeaderRetryReElected verifies that a retry reports
// Aborted if the leader to avoid was elected again.
func TestSwitchPrimary_AvoidLeaderRetryReElected(t *testing.T) {
	ctx := t.Context()
	s := newTestServer(t, "cell1")

	oldLeader := makeRoutedPooler("cell1", "mp-old", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	other := makeRoutedPooler("cell1", "mp-other", clustermetadatapb.RoutingRole_ROUTING_ROLE_REPLICA)
	require.NoError(t, s.ts.CreateMultipooler(ctx, oldLeader))
	require.NoError(t, s.ts.CreateMultipooler(ctx, other))

	fc := rpcclient.NewFakeClient()
	fc.SetStatusResponse(topoclient.ComponentIDString(oldLeader.Id), statusAtRule(1, oldLeader.Id))
	fc.SetStatusResponse(topoclient.ComponentIDString(other.Id), statusAtRule(1, oldLeader.Id))
	s.SetRPCClient(fc)

	// The decided rule still names the leader to avoid, so the retry waits; then
	// that leader is elected again.
	go func() {
		time.Sleep(200 * time.Millisecond)
		fc.SetStatusResponse(topoclient.ComponentIDString(other.Id), statusAtRule(2, oldLeader.Id))
	}()
	_, err := s.SwitchPrimary(ctx, &multiadminpb.SwitchPrimaryRequest{
		ShardRef:      &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
		AvoidLeaderId: oldLeader.Id,
	})
	require.Error(t, err)
	assert.Equal(t, codes.Aborted, status.Code(err))
	assert.Contains(t, err.Error(), "named leader again at term 2")
}
