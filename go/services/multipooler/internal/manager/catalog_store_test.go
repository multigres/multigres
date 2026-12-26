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

package manager

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

// catalogTestStatus is the consensus status of pooler id at lsn, under a rule
// whose cohort is its leader and catalogTestStandby and which needs required
// of them to hold a write. The leader is id, unless id is the standby.
func catalogTestStatus(id *clustermetadatapb.ID, required int32, lsn string) *clustermetadatapb.ConsensusStatus {
	return &clustermetadatapb.ConsensusStatus{
		Id: id,
		CurrentPosition: &clustermetadatapb.PoolerPosition{
			Lsn: lsn,
			Position: &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{
				RuleNumber:    testLeaderRule,
				LeaderId:      catalogTestLeader(id),
				CohortMembers: []*clustermetadatapb.ID{catalogTestLeader(id), catalogTestStandby},
				DurabilityPolicy: &clustermetadatapb.DurabilityPolicy{
					QuorumType: clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N, RequiredCount: required,
				},
			}},
		},
	}
}

// catalogTestLeader is the leader of the rule in id's catalogTestStatus.
func catalogTestLeader(id *clustermetadatapb.ID) *clustermetadatapb.ID {
	if id == catalogTestStandby {
		return testPoolerID
	}
	return id
}

// holdOwnCatalogDurably gives pm, a manager built by hand, its catalog store,
// with a cohort in which it alone holds a write durably, so that every catalog read is durable at once, and the store's
// position read after a write reaches no mock.
func holdOwnCatalogDurably(pm *MultipoolerManager) {
	pm.catalog = newCatalogStore(pm)
	pm.catalog.selfStatus = func(context.Context) (*clustermetadatapb.ConsensusStatus, error) {
		return catalogTestStatus(pm.serviceID, 1, "0/100"), nil
	}
}

var catalogTestStandby = &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell1", Name: "standby"}

// catalogStoreTest drives a catalogStore whose cohort is the leader and one
// standby, both of which must hold a write. The test sets where each one's
// WAL is.
type catalogStoreTest struct {
	env   *tableGroupTestEnv
	store *catalogStore

	mu      sync.Mutex
	leader  string // the leader's WAL position; "" makes reading it fail
	standby string // the standby's; "" leaves it unreachable
	asked   int    // times a member was asked
}

func newCatalogStoreTest(t *testing.T) *catalogStoreTest {
	t.Helper()
	env := newCatalogTestEnv(t)
	env.expectPrimary() // a read is answered only by the catalog primary
	st := &catalogStoreTest{env: env, store: env.pm.catalog, leader: "0/100"}
	st.store.selfStatus = func(context.Context) (*clustermetadatapb.ConsensusStatus, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		if st.leader == "" {
			return nil, errors.New("postgres is not reachable")
		}
		return catalogTestStatus(testPoolerID, 2, st.leader), nil
	}
	st.store.memberStatus = func(context.Context, *clustermetadatapb.ID) (*clustermetadatapb.ConsensusStatus, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		st.asked++
		if st.standby == "" {
			return nil, errors.New("the standby is not reachable")
		}
		return catalogTestStatus(catalogTestStandby, 2, st.standby), nil
	}
	return st
}

func (st *catalogStoreTest) set(leader, standby string) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.leader, st.standby = leader, standby
}

func (st *catalogStoreTest) rounds() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.asked
}

// write runs a catalog write that ends with the leader's WAL at lsn.
func (st *catalogStoreTest) write(t *testing.T, lsn string) {
	t.Helper()
	end := st.store.beginWrite()
	st.mu.Lock()
	st.leader = lsn
	st.mu.Unlock()
	end(t.Context(), true, 0)
}

// requireDurable requires that a read begun in generation is found durable.
func (st *catalogStoreTest) requireDurable(t *testing.T, ctx context.Context, generation catalogGeneration, msgAndArgs ...any) {
	t.Helper()
	_, err := st.store.awaitDurable(ctx, generation)
	require.NoError(t, err, msgAndArgs...)
}

// readFails asserts that a read is refused as not durable.
func (st *catalogStoreTest) readFails(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := st.store.awaitDurable(ctx, st.store.beginRead())
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
}

// idle waits for the store to stop asking the cohort.
func (st *catalogStoreTest) idle(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		st.store.mu.Lock()
		defer st.store.mu.Unlock()
		return !st.store.polling
	}, 5*time.Second, time.Millisecond)
}

// A read is durable once the cohort holds the last catalog write, and from
// then on the store asks nobody.
func TestCatalogStore_ReadIsDurableOnceTheCohortHoldsTheLastWrite(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead(), "the first read takes the position and waits for the cohort")
	st.idle(t)

	asked := st.rounds()
	st.set("0/900", "0/100") // WAL that is not the catalog's moves on
	for range 3 {
		st.requireDurable(t, t.Context(), st.store.beginRead())
	}
	assert.Equal(t, asked, st.rounds(), "an idle catalog asks nobody")
}

// A write the standby has not received is not durable; the store asks until
// it has, then stops.
func TestCatalogStore_ReadWaitsForTheCohortAfterAWrite(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())

	st.write(t, "0/200")
	st.readFails(t)

	done := make(chan error, 1)
	go func() {
		_, err := st.store.awaitDurable(t.Context(), st.store.beginRead())
		done <- err
	}()
	st.set("0/200", "0/200")
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the read was not released when the standby reached the write")
	}
	st.idle(t)
}

// With no quorum, the catalog as it stood before is still readable until
// something tries to write.
func TestCatalogStore_WithoutQuorumReadsLastUntilAWrite(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())
	st.idle(t)

	st.set("0/100", "") // the standby is gone
	st.requireDurable(t, t.Context(), st.store.beginRead())

	st.write(t, "0/200")
	st.readFails(t)
}

// A read waits for a running write to end: nothing bounds where its commit
// will land until then.
func TestCatalogStore_ReadWaitsForARunningWrite(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())

	end := st.store.beginWrite()
	st.readFails(t)

	st.set("0/200", "0/200")
	end(t.Context(), true, 0)
	st.requireDurable(t, t.Context(), st.store.beginRead())
}

// A transaction that rolled back, or wrote nothing, gives the cohort nothing
// new to hold: the position stays where it was and nobody is asked.
func TestCatalogStore_ATransactionThatWroteNothingChangesNothing(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())
	st.idle(t)
	asked := st.rounds()

	end := st.store.beginWrite()
	st.set("0/200", "0/100") // the leader's WAL moved on; the standby is behind
	end(t.Context(), false, 0)

	st.requireDurable(t, t.Context(), st.store.beginRead())
	assert.Equal(t, asked, st.rounds())
}

// write asks the cohort after a writer that wrote a row, and not after one
// that reports it wrote nothing or one that failed.
func TestCatalogStoreWrite_AsksTheCohortOnlyAfterAWrite(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.env.expectLock()
	st.env.expectCommit()
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())
	st.idle(t)
	asked := st.rounds()
	write := func(change catalogChange, err error) error {
		_, werr := st.store.write(t.Context(), func(context.Context, executor.InternalTx, catalogVersions, int64) (catalogChange, error) {
			return change, err
		})
		return werr
	}

	require.NoError(t, write(catalogNothingWritten, nil))
	require.Error(t, write(catalogNoSnapshotChange, errors.New("refused")))
	st.idle(t)
	assert.Equal(t, asked, st.rounds(), "nothing was written")
	assert.Len(t, st.env.queriesMatching("COMMIT"), 1, "a writer that wrote nothing still commits")

	require.NoError(t, write(catalogNoSnapshotChange, nil))
	st.idle(t)
	assert.Greater(t, st.rounds(), asked, "rows outside the snapshot are still a write")
}

// A commit that did not report its outcome may still be running on its
// backend. The store takes the WAL position only once that backend has
// written its commit record, so that the position is not short of the commit.
func TestCatalogStore_WaitsForAnUnconfirmedCommitToBeRecorded(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())
	st.idle(t)

	// The backend is still running COMMIT at the first look, and has written
	// its commit record, moving the WAL to 0/200, by the second.
	running := mock.MakeQueryResult([]string{"?column?"}, [][]any{{int64(1)}})
	st.env.qs.AddQueryPatternOnce("FROM pg_stat_activity", running)
	st.env.qs.AddQueryPatternWithCallback("FROM pg_stat_activity", mock.MakeQueryResult(nil, nil), func(string) {
		st.set("0/200", "0/100")
	})

	end := st.store.beginWrite()
	st.set("0/150", "0/100") // the position before the commit record
	end(t.Context(), true, 4242)

	st.store.mu.Lock()
	written := st.store.written.GetLsn()
	st.store.mu.Unlock()
	assert.Equal(t, "0/200", written)
}

// A write that began before the pooler became primary again does not store
// its position in the new generation: the next read takes it.
func TestCatalogStore_AWriteOfAnEarlierGenerationStoresNothing(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/500", "0/500")
	st.requireDurable(t, t.Context(), st.store.beginRead())
	st.idle(t)

	end := st.store.beginWrite()
	st.store.forget()
	end(t.Context(), true, 0)

	st.store.mu.Lock()
	written := st.store.written
	st.store.mu.Unlock()
	assert.Nil(t, written)
	st.set("0/300", "0/300")
	st.requireDurable(t, t.Context(), st.store.beginRead())
}

// A write whose end position could not be read leaves the position unknown;
// the next read takes it.
func TestCatalogStore_UnreadableWritePositionIsTakenByTheNextRead(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())

	st.write(t, "") // postgres went away with the write
	st.readFails(t)

	st.set("0/300", "0/200")
	st.readFails(t)
	st.set("0/300", "0/300")
	st.requireDurable(t, t.Context(), st.store.beginRead())
}

// Becoming the serving primary forgets what was known about the WAL.
func TestCatalogStore_ForgetsOnBecomingPrimary(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/500", "0/500")
	st.requireDurable(t, t.Context(), st.store.beginRead())
	st.idle(t)

	st.store.forget()
	st.set("0/300", "0/200") // rewound, and the standby is behind
	st.readFails(t)
}

// An answer the cohort gave before the pooler became primary again is not
// stored after it: it describes the WAL of the tenure before.
func TestCatalogStore_ForgetDiscardsACohortAnswerInFlight(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/500", "0/500")
	asking, release := make(chan struct{}), make(chan struct{})
	ask := st.store.memberStatus
	st.store.memberStatus = func(ctx context.Context, id *clustermetadatapb.ID) (*clustermetadatapb.ConsensusStatus, error) {
		status, err := ask(ctx, id)
		select {
		case asking <- struct{}{}:
			<-release
		default:
		}
		return status, err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		_, _ = st.store.awaitDurable(ctx, st.store.beginRead())
	}()

	<-asking // a round holds the answer 0/500
	st.store.forget()
	st.set("0/500", "") // no later round can reach 0/500
	close(release)
	<-done

	st.store.mu.Lock()
	defer st.store.mu.Unlock()
	assert.NotEqual(t, "0/500", st.store.durable.String(), "the answer from before forget was stored")
}

// A read that began before the pooler became primary again is not finished
// against the new tenure's WAL, which may no longer hold what it saw.
func TestCatalogStore_ReadFromAnEarlierGenerationIsAborted(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/500", "0/500")
	generation := st.store.beginRead()
	st.requireDurable(t, t.Context(), generation)

	st.store.forget()
	st.set("0/300", "0/300") // rewound; the new tenure's WAL is durable

	_, err := st.store.awaitDurable(t.Context(), generation)
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_ABORTED, mterrors.Code(err))
	st.requireDurable(t, t.Context(), st.store.beginRead(), "a read of the new tenure is answered")
}

// A leader that has been deposed does not take the new term's WAL for its
// own: the standby's position is ahead in LSN, but on another timeline.
func TestCatalogStore_ALaterTermDoesNotHoldThisLeadersWrite(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())
	st.idle(t)

	st.write(t, "0/200")
	// The standby was recruited for term 2 and now records the new leader's
	// rule, at an LSN past this leader's write.
	st.store.memberStatus = func(context.Context, *clustermetadatapb.ID) (*clustermetadatapb.ConsensusStatus, error) {
		status := catalogTestStatus(catalogTestStandby, 2, "0/900")
		position := status.GetCurrentPosition().GetPosition()
		next := proto.Clone(position.GetDecision()).(*clustermetadatapb.ShardRule)
		next.RuleNumber = &clustermetadatapb.RuleNumber{CoordinatorTerm: position.GetDecision().GetRuleNumber().GetCoordinatorTerm() + 1}
		next.LeaderId = catalogTestStandby
		position.Proposal = next
		status.TermRevocation = &clustermetadatapb.TermRevocation{
			RevokedBelowTerm: next.GetRuleNumber().GetCoordinatorTerm(), OutgoingRule: position.GetDecision().GetRuleNumber(),
		}
		return status, nil
	}
	st.readFails(t)
}

func TestCatalogStore_StaticLeaderTracksNothing(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.store.pm.config.StaticLeader = true
	st.set("", "")
	st.store.beginWrite()(t.Context(), true, 0)
	st.requireDurable(t, t.Context(), st.store.beginRead())
	assert.Zero(t, st.rounds())
}

// A snapshot read is refused until the cohort holds what it read.
func TestGetShardingCatalog_AnswersOnlyWithDurableState(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.env.expectPrimary()
	st.env.expectPrimary() // checked again after the read
	st.env.expectSnapshotRead(7, 2)
	st.env.expectCatalogRows()
	st.set("0/100", "0/50")

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := st.env.pm.GetShardingCatalog(ctx, &multipoolermanagerdatapb.GetShardingCatalogRequest{})
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))

	st.set("0/100", "0/100")
	resp, err := st.env.pm.GetShardingCatalog(t.Context(), &multipoolermanagerdatapb.GetShardingCatalogRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(7), resp.GetRoutingVersion())
}

// A member is asked through the topology and the manager client; one that
// errors, or is not registered, gives no status.
func TestCatalogStore_AskMember(t *testing.T) {
	env := newCatalogTestEnv(t)
	client := rpcclient.NewFakeClient()
	env.pm.config.ManagerClient = client
	member := func(name string) *clustermetadatapb.ID {
		return &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell1", Name: name}
	}
	for _, name := range []string{"answers", "unreachable"} {
		env.addPooler(t, "cell1", name, constants.DefaultTableGroup, constants.DefaultShard, 0,
			clustermetadatapb.RoutingRole_ROUTING_ROLE_UNKNOWN, clustermetadatapb.PoolerServingStatus_SERVING, clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_ACTIVE)
	}
	client.SetStatusResponse(topoclient.ComponentIDString(member("answers")),
		&multipoolermanagerdatapb.StatusResponse{ConsensusStatus: &clustermetadatapb.ConsensusStatus{Id: member("answers")}})
	client.Errors[topoclient.ComponentIDString(member("unreachable"))] = errors.New("unreachable")

	status, err := env.pm.catalog.askMember(t.Context(), member("answers"))
	require.NoError(t, err)
	assert.Equal(t, "answers", status.GetId().GetName())

	for _, name := range []string{"unreachable", "unregistered"} {
		_, err := env.pm.catalog.askMember(t.Context(), member(name))
		require.Error(t, err, name)
	}
}

// A member that does not answer does not delay a read the members that did
// answer are enough for.
func TestCatalogStore_DoesNotWaitForAMemberItDoesNotNeed(t *testing.T) {
	st := newCatalogStoreTest(t)
	third := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "cell1", Name: "third"}
	cohort := func(status *clustermetadatapb.ConsensusStatus) *clustermetadatapb.ConsensusStatus {
		rule := status.GetCurrentPosition().GetPosition().GetDecision()
		rule.CohortMembers = append(rule.CohortMembers, third)
		return status
	}
	st.store.selfStatus = func(context.Context) (*clustermetadatapb.ConsensusStatus, error) {
		return cohort(catalogTestStatus(testPoolerID, 2, "0/100")), nil
	}
	hung := make(chan struct{})
	defer close(hung)
	st.store.memberStatus = func(ctx context.Context, id *clustermetadatapb.ID) (*clustermetadatapb.ConsensusStatus, error) {
		if id.GetName() == third.GetName() {
			select {
			case <-hung:
			case <-ctx.Done():
			}
			return nil, errors.New("no answer")
		}
		return cohort(catalogTestStatus(catalogTestStandby, 2, "0/100")), nil
	}

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	st.requireDurable(t, ctx, st.store.beginRead())
}
