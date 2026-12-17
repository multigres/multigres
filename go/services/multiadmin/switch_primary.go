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
	"sync"
	"time"

	"github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/tools/retry"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (s *MultiadminServer) findShardPrimary(ctx context.Context, shardRef *clustermetadatapb.ShardRef) (*clustermetadatapb.Multipooler, bool, error) {
	allPoolers, err := s.findShardPoolers(ctx, shardRef)
	if err != nil {
		return nil, false, err
	}

	var leader *clustermetadatapb.Multipooler
	var hasStandby bool

	for _, p := range allPoolers {
		if p.GetRoutingState().GetRole() == clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY {
			leader = p
		} else {
			hasStandby = true
		}
	}

	if leader != nil {
		return leader, hasStandby, nil
	}

	return nil, false, status.Errorf(codes.NotFound, "no PRIMARY pooler found for shard %s/%s/%s",
		shardRef.GetDatabase(), shardRef.GetTableGroup(), shardRef.GetShard())
}

const (
	// coordinatorBackoffWindow is how long after a recruit a pooler rejects
	// another one (checkRecentTermAcceptance); SwitchPrimary waits it out
	// before quiescing writes.
	coordinatorBackoffWindow = 4 * time.Second
	// newLeaderWait bounds how long SwitchPrimary waits, after the old leader
	// resigns, for multiorch to decide a new one.
	newLeaderWait = 60 * time.Second
	// poolerStatusTimeout bounds each Status call while waiting, so one hung
	// pooler can't use up newLeaderWait.
	poolerStatusTimeout = 2 * time.Second
)

// SwitchPrimary performs a graceful switchover: it quiesces writes on the
// current leader, which then prefers not to lead and restarts as a standby, so
// multiorch replaces it through the normal consensus flow. It returns once a
// decided rule names another leader. It fails if the old leader is named
// again or no new leader appears in time.
func (s *MultiadminServer) SwitchPrimary(ctx context.Context, req *multiadminpb.SwitchPrimaryRequest) (*multiadminpb.SwitchPrimaryResponse, error) {
	if req.GetShardRef() == nil {
		return nil, status.Error(codes.InvalidArgument, "shard_ref is required")
	}
	shardRef := req.GetShardRef()

	leader, hasStandby, err := s.findShardPrimary(ctx, shardRef)
	if avoid := req.GetAvoidLeaderId(); avoid != nil && status.Code(err) == codes.NotFound {
		// A retry mid-switchover: the leader to avoid has resigned and no new
		// one is serving yet.
		return s.resumeSwitchover(ctx, shardRef, avoid)
	}
	if err != nil {
		return nil, err
	}
	if avoid := req.GetAvoidLeaderId(); avoid != nil && !sameMember(leader.Id, avoid) {
		s.logger.InfoContext(ctx, "switch_primary: leadership already moved off the leader to avoid",
			"avoid_leader", topoclient.ClusterIDString(avoid),
			"leader", topoclient.ClusterIDString(leader.Id))
		return &multiadminpb.SwitchPrimaryResponse{
			OldLeaderId: proto.Clone(avoid).(*clustermetadatapb.ID),
			NewLeaderId: proto.Clone(leader.Id).(*clustermetadatapb.ID),
		}, nil
	}
	if !hasStandby {
		return nil, status.Error(codes.FailedPrecondition, "no standby poolers available for promotion")
	}

	leaderStatus, err := s.rpcClient.Status(ctx, leader, &multipoolermanagerdatapb.StatusRequest{})
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "reading leader %s status: %v", topoclient.ClusterIDString(leader.Id), err)
	}
	// A new leader must be decided at a higher coordinator term than this.
	baseline := leaderStatus.GetConsensusStatus().GetCurrentPosition().GetPosition().GetDecision().GetRuleNumber()

	// Wait out the coordinator backoff window before quiescing writes, so the
	// pause doesn't sit while the old primary is still generating WAL.
	if initAt := leaderStatus.GetConsensusStatus().GetTermRevocation().GetCoordinatorInitiatedAt(); initAt != nil {
		if age := time.Since(initAt.AsTime()); age < coordinatorBackoffWindow {
			waitDur := coordinatorBackoffWindow - age + 500*time.Millisecond
			s.logger.InfoContext(ctx, "switch_primary: coordinator backoff active, waiting before quiescing", "wait", waitDur)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(waitDur):
			}
		}
	}

	// Quiesce writes and restart postgres as standby. ResignLeadership
	// transitions to DRAINING (rejecting new queries with MTF01 so the gateway
	// buffers and retries), drains existing write connections, stops postgres
	// cleanly (sending the shutdown-checkpoint WAL to connected standbys), and
	// restarts as a standby for multiorch to act on.
	s.logger.InfoContext(ctx, "switch_primary: resigning current leader",
		"leader", topoclient.ClusterIDString(leader.Id),
		"reason", req.GetReason())
	resignResp, err := s.rpcClient.ResignLeadership(ctx, leader, &multipoolermanagerdatapb.ResignLeadershipRequest{})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "ResignLeadership failed: %v", err)
	}
	s.logger.InfoContext(ctx, "switch_primary: old leader resigned; waiting for a new leader",
		"old_leader", topoclient.ClusterIDString(leader.Id),
		"flush_lsn", resignResp.GetFlushLsn())

	newLeader, err := s.waitForNewLeader(ctx, shardRef, leader.Id, baseline)
	if err != nil {
		return nil, err
	}
	s.logger.InfoContext(ctx, "switch_primary: complete",
		"old_leader", topoclient.ClusterIDString(leader.Id),
		"new_leader", topoclient.ClusterIDString(newLeader))
	return &multiadminpb.SwitchPrimaryResponse{
		OldLeaderId: proto.Clone(leader.Id).(*clustermetadatapb.ID),
		NewLeaderId: newLeader,
	}, nil
}

// resumeSwitchover finishes a switchover off avoid that is already under way:
// it returns the new leader if a decided rule already names one, or waits for
// one at a higher term.
func (s *MultiadminServer) resumeSwitchover(ctx context.Context, shardRef *clustermetadatapb.ShardRef, avoid *clustermetadatapb.ID) (*multiadminpb.SwitchPrimaryResponse, error) {
	rule := consensus.HighestDecidedShardRule(s.shardConsensusStatuses(ctx, shardRef))
	if rule == nil {
		return nil, status.Error(codes.Unavailable, "no pooler in the shard reports a decided rule")
	}
	newLeader := proto.Clone(rule.GetLeaderId()).(*clustermetadatapb.ID)
	if sameMember(newLeader, avoid) {
		var err error
		if newLeader, err = s.waitForNewLeader(ctx, shardRef, avoid, rule.GetRuleNumber()); err != nil {
			return nil, err
		}
	}
	return &multiadminpb.SwitchPrimaryResponse{
		OldLeaderId: proto.Clone(avoid).(*clustermetadatapb.ID),
		NewLeaderId: newLeader,
	}, nil
}

// sameMember compares poolers by cell and name, the parts every source of an
// ID (topology, rules, replication connections) fills in.
func sameMember(a, b *clustermetadatapb.ID) bool {
	return topoclient.ClusterIDString(a) == topoclient.ClusterIDString(b)
}

// waitForNewLeader polls the shard's poolers until a decided rule at a higher
// coordinator term than baseline names a leader, and returns it. It fails with
// Aborted, which clients don't retry blindly, if that rule names oldLeader
// again or none appears within newLeaderWait. Only the coordinator term counts:
// a leader-led rule (a subterm bump, such as a cohort update) is not a new
// election.
func (s *MultiadminServer) waitForNewLeader(ctx context.Context, shardRef *clustermetadatapb.ShardRef, oldLeader *clustermetadatapb.ID, baseline *clustermetadatapb.RuleNumber) (*clustermetadatapb.ID, error) {
	ctx, cancel := context.WithTimeout(ctx, newLeaderWait)
	defer cancel()
	for _, err := range retry.New(100*time.Millisecond, time.Second).Attempts(ctx) {
		if err != nil {
			return nil, status.Errorf(codes.Aborted,
				"old leader %s resigned, but no new leader was decided: %v",
				topoclient.ClusterIDString(oldLeader), err)
		}
		rule := consensus.HighestDecidedShardRule(s.shardConsensusStatuses(ctx, shardRef))
		term := rule.GetRuleNumber().GetCoordinatorTerm()
		if rule == nil || term <= baseline.GetCoordinatorTerm() {
			continue
		}
		if sameMember(rule.GetLeaderId(), oldLeader) {
			return nil, status.Errorf(codes.Aborted,
				"switchover did not move leadership: %s was named leader again at term %d",
				topoclient.ClusterIDString(oldLeader), term)
		}
		return proto.Clone(rule.GetLeaderId()).(*clustermetadatapb.ID), nil
	}
	return nil, ctx.Err() // unreachable: Attempts only stops after yielding an error
}

// shardConsensusStatuses returns the consensus status of every pooler in the
// shard that answers within poolerStatusTimeout, asking them in parallel.
func (s *MultiadminServer) shardConsensusStatuses(ctx context.Context, shardRef *clustermetadatapb.ShardRef) []*clustermetadatapb.ConsensusStatus {
	poolers, err := s.findShardPoolers(ctx, shardRef)
	if err != nil {
		return nil
	}
	statuses := make([]*clustermetadatapb.ConsensusStatus, len(poolers))
	var wg sync.WaitGroup
	for i, p := range poolers {
		wg.Go(func() {
			callCtx, cancel := context.WithTimeout(ctx, poolerStatusTimeout)
			defer cancel()
			if resp, err := s.rpcClient.Status(callCtx, p, &multipoolermanagerdatapb.StatusRequest{}); err == nil {
				statuses[i] = resp.GetConsensusStatus()
			}
		})
	}
	wg.Wait()
	return statuses
}

// findShardPoolers returns the poolers multigres manages for the given shard
// across all cells. An unmanaged pooler's leadership is decided outside
// multigres, so a switchover must never pick it as the leader to resign.
func (s *MultiadminServer) findShardPoolers(ctx context.Context, shardRef *clustermetadatapb.ShardRef) ([]*clustermetadatapb.Multipooler, error) {
	cellNames, err := s.ts.GetCellNames(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to list cells: %v", err)
	}

	var poolers []*clustermetadatapb.Multipooler
	for _, cell := range cellNames {
		opts := &topoclient.GetMultipoolersByCellOptions{
			DatabaseShard: &topoclient.DatabaseShard{
				Database:   shardRef.GetDatabase(),
				TableGroup: shardRef.GetTableGroup(),
				Shard:      shardRef.GetShard(),
			},
		}
		infos, err := s.ts.GetMultipoolersByCell(ctx, cell, opts)
		if err != nil {
			s.logger.WarnContext(ctx, "failed to list poolers in cell", "cell", cell, "error", err)
			continue
		}
		for _, info := range infos {
			if info.Multipooler != nil && topoclient.IsManagedPooler(info.Multipooler) {
				poolers = append(poolers, info.Multipooler)
			}
		}
	}

	if len(poolers) == 0 {
		return nil, status.Errorf(codes.NotFound, "no managed poolers found for shard %s/%s/%s",
			shardRef.GetDatabase(), shardRef.GetTableGroup(), shardRef.GetShard())
	}
	return poolers, nil
}
