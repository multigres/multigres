// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package decisiontable

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiorchdatapb "github.com/multigres/multigres/go/pb/multiorchdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

// How a pooler reports each state of the decision table. When a report's
// format changes, only this file should.

// setCasePostgres reports postgres in state p as a pooler does at now; a
// silent postgres last answered silentFor ago.
func setCasePostgres(h *multiorchdatapb.PoolerHealthState, p postgresState, silentFor time.Duration, now time.Time) {
	s := h.Status
	switch p {
	case pgPrimary, pgStandby:
		s.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY
		if p == pgStandby {
			s.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY
		}
		s.PostgresRunning, s.PostgresReady = true, true
		h.LastPostgresReadyTime = timestamppb.New(now)
	case pgPromoting:
		s.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PROMOTING
		s.PostgresRunning = true
		h.LastPostgresReadyTime = timestamppb.New(now.Add(-time.Second))
	case pgSilent:
		s.PostgresRunning = true
		h.LastPostgresReadyTime = timestamppb.New(now.Add(-silentFor))
	case pgDown:
		h.LastPostgresReadyTime = timestamppb.New(now.Add(-silentFor))
	default:
		panic(fmt.Sprintf("unknown postgres state %d", int(p)))
	}
}

// setCaseStepDown reports how the leader asks to be replaced. A pooler stamps
// a demotion request with the term of the newest rule in its WAL.
func setCaseStepDown(h *multiorchdatapb.PoolerHealthState, s stepDown, wal *clustermetadatapb.RulePosition) {
	term := commonconsensus.PossiblyUndecidedRule(wal).GetRuleNumber().GetCoordinatorTerm()
	switch s {
	case stepDownNone:
	case stepDownIneligible:
		h.AvailabilityStatus = &clustermetadatapb.AvailabilityStatus{
			CohortEligibilityStatus: &clustermetadatapb.CohortEligibilityStatus{
				Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE,
			},
		}
	case stepDownRequested, stepDownRequestedEarlierTerm:
		if s == stepDownRequestedEarlierTerm {
			term--
		}
		h.AvailabilityStatus = &clustermetadatapb.AvailabilityStatus{
			LeadershipStatus: &clustermetadatapb.LeadershipStatus{
				LeaderTerm: term,
				Signal:     clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION,
			},
		}
	default:
		panic(fmt.Sprintf("unknown step-down %d", int(s)))
	}
}

// quorumCommitTime is when the last quorum commit happened, age ago, or nil
// for an age of 0 (none reported).
func quorumCommitTime(age time.Duration, now time.Time) *timestamppb.Timestamp {
	if age == 0 {
		return nil
	}
	return timestamppb.New(now.Add(-age))
}

// setCaseLeaderQuorumCommit reports the leader's last quorum commit.
func setCaseLeaderQuorumCommit(h *multiorchdatapb.PoolerHealthState, age time.Duration, now time.Time) {
	if ts := quorumCommitTime(age, now); ts != nil {
		h.Status.PrimaryStatus = &multipoolermanagerdatapb.PrimaryStatus{QuorumCommitTs: ts}
	}
}

// caseFollower is the index'th follower, in state f. Unless it is an old
// leader, it holds the shard's rule and runs postgres as a standby. In a
// takeover it was recruited too (recruit), and told the new rule (told) once
// the new leader proposed it.
func caseFollower(index int, id *clustermetadatapb.ID, f followerState, rule, told *clustermetadatapb.RulePosition,
	recruit *clustermetadatapb.TermRevocation, m ruleMaker, c leaderCase, now time.Time,
) *multiorchdatapb.PoolerHealthState {
	adjust := f == fsStreaming
	if adjust && c.replicationStopped {
		f = fsNotStreaming
	}
	// A takeover's recruit stops a follower's replication until it is told the
	// new leader, which happens once the leader has proposed its rule.
	recruitedForTakeover := adjust && recruit != nil && c.followersRecruited
	toldNewLeader := recruitedForTakeover && c.situation == sitTakeoverProposed
	h := &multiorchdatapb.PoolerHealthState{
		Multipooler: &clustermetadatapb.Multipooler{Id: id, ShardRef: dtShardRef},
		LastSeen:    timestamppb.New(now),
		Status: &multipoolermanagerdatapb.Status{
			IsInitialized:   true,
			PostgresStatus:  multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_STANDBY,
			PostgresRunning: true,
			PostgresReady:   true,
		},
		LastPostgresReadyTime: timestamppb.New(now),
		ConsensusStatus: &clustermetadatapb.ConsensusStatus{
			Id:              id,
			CurrentPosition: &clustermetadatapb.PoolerPosition{Position: rule, Lsn: "0/1"},
		},
	}
	streaming := &multipoolermanagerdatapb.StandbyReplicationStatus{
		PrimaryConnInfo:    &multipoolermanagerdatapb.PrimaryConnInfo{Host: dtLeaderHost, Port: dtPort},
		LastReceiveLsn:     "0/1",
		WalReceiverStatus:  "streaming",
		LastMsgReceiveTime: timestamppb.New(now),
		QuorumCommitTs:     quorumCommitTime(c.quorumCommitAge, now),
	}
	if c.walArriving {
		streaming.LastReceiveLsnAdvanceTime = timestamppb.New(now)
	}
	notStreaming := &multipoolermanagerdatapb.StandbyReplicationStatus{
		PrimaryConnInfo: &multipoolermanagerdatapb.PrimaryConnInfo{Host: dtLeaderHost, Port: dtPort},
	}
	if recruitedForTakeover {
		rev := proto.Clone(recruit).(*clustermetadatapb.TermRevocation)
		rev.CoordinatorInitiatedAt = timestamppb.New(now.Add(-c.ruleAge))
		h.ConsensusStatus.TermRevocation = rev
		if !toldNewLeader {
			h.Status.ReplicationStatus = &multipoolermanagerdatapb.StandbyReplicationStatus{}
			return h
		}
		h.ConsensusStatus.ReplicationPrimary = &clustermetadatapb.ReplicationPrimary{Position: told}
	} else if f != fsOldLeader && f != fsRecruited && f != fsUnconfigured && f != fsOtherPrimary && rule.GetDecision() != nil {
		// What multiorch told it, as multiorch sends it: the policy carries a
		// description the pooler doesn't store.
		copied := proto.Clone(rule).(*clustermetadatapb.RulePosition)
		copied.GetDecision().GetDurabilityPolicy().Description = "as multiorch sent it"
		h.ConsensusStatus.ReplicationPrimary = &clustermetadatapb.ReplicationPrimary{Position: copied}
	}
	switch f {
	case fsStreaming:
		h.Status.ReplicationStatus = streaming
	case fsStaleKeepalive:
		streaming.LastMsgReceiveTime = timestamppb.New(now.Add(-c.keepaliveAge))
		streaming.LastReceiveLsnAdvanceTime = nil
		// Its copy of the heartbeat is no newer than its last message.
		if age := c.quorumCommitAge; age != 0 {
			streaming.QuorumCommitTs = quorumCommitTime(max(age, c.keepaliveAge), now)
		}
		h.Status.ReplicationStatus = streaming
	case fsNotStreaming:
		h.Status.ReplicationStatus = notStreaming
	case fsOtherPrimary:
		streaming.PrimaryConnInfo.Host = dtOtherHost
		h.Status.ReplicationStatus = streaming
	case fsIneligible:
		h.Status.ReplicationStatus = notStreaming
		h.AvailabilityStatus = &clustermetadatapb.AvailabilityStatus{
			CohortEligibilityStatus: &clustermetadatapb.CohortEligibilityStatus{
				Signal: clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE,
			},
		}
	case fsNotSeen:
		h.LastSeen = timestamppb.New(now.Add(-c.notSeenAge))
		h.Status.ReplicationStatus = notStreaming
	case fsRecruited:
		// Accepting a recruit stops replication.
		h.Status.ReplicationStatus = &multipoolermanagerdatapb.StandbyReplicationStatus{}
		h.ConsensusStatus.TermRevocation = &clustermetadatapb.TermRevocation{
			// A coordinator newer than any in the case.
			RevokedBelowTerm:       rule.GetDecision().GetRuleNumber().GetCoordinatorTerm() + 2,
			OutgoingRule:           rule.GetDecision().GetRuleNumber(),
			CoordinatorInitiatedAt: timestamppb.New(now.Add(-c.recruitAge)),
		}
	case fsOldLeader:
		h.Status.PostgresStatus = multipoolermanagerdatapb.PostgresStatus_POSTGRES_STATUS_PRIMARY
		// Each old leader led its own term, before the situations' terms 4 to 7.
		h.ConsensusStatus.CurrentPosition.Position = &clustermetadatapb.RulePosition{Decision: m.rule(int64(3-index), 0, id)}
	case fsUnconfigured:
		h.Status.ReplicationStatus = &multipoolermanagerdatapb.StandbyReplicationStatus{}
	default:
		panic(fmt.Sprintf("unknown follower state %d", int(f)))
	}
	return h
}
