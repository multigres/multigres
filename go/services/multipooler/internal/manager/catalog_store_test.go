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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/tools/pgutil"
	"github.com/multigres/multigres/go/tools/testpoll"
)

// holdOwnCatalogDurably gives pm, a manager built by hand, its catalog store, in which
// every catalog read is durable at once and reading the position reaches no mock.
func holdOwnCatalogDurably(pm *MultipoolerManager) {
	pm.catalog = newCatalogStore(pm)
	pm.catalog.walPosition = func(context.Context) (pgutil.LSN, error) { return 0x100, nil }
	pm.catalog.checkDurable = func(context.Context, pgutil.LSN) error { return nil }
}

// catalogStoreTest drives a catalogStore whose WAL is durable once one standby
// holds it. The test sets where the leader's and the standby's WAL are.
type catalogStoreTest struct {
	env   *tableGroupTestEnv
	store *catalogStore

	mu      sync.Mutex
	leader  string // the leader's WAL position; "" makes reading it fail
	standby string // the standby's; "" when it is not streaming
	asked   int    // how often the store asked whether its WAL is durable
}

func newCatalogStoreTest(t *testing.T) *catalogStoreTest {
	t.Helper()
	env := newCatalogTestEnv(t)
	env.expectPrimary() // a read is answered only by the catalog primary
	st := &catalogStoreTest{env: env, store: env.pm.catalog, leader: "0/100"}
	st.store.walPosition = func(context.Context) (pgutil.LSN, error) {
		st.mu.Lock()
		defer st.mu.Unlock()
		if st.leader == "" {
			return 0, errors.New("postgres is not reachable")
		}
		return pgutil.ParseLSN(st.leader)
	}
	st.store.checkDurable = func(_ context.Context, lsn pgutil.LSN) error {
		st.mu.Lock()
		defer st.mu.Unlock()
		st.asked++
		if held, err := pgutil.ParseLSN(st.standby); err != nil || held < lsn {
			return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "no quorum")
		}
		return nil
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

// requireWritten waits for the store to hold lsn as its last write position.
func (st *catalogStoreTest) requireWritten(t *testing.T, lsn string) {
	t.Helper()
	require.Eventually(t, func() bool {
		st.store.mu.Lock()
		defer st.store.mu.Unlock()
		return st.store.writing == 0 && st.store.written.String() == lsn
	}, 5*time.Second, time.Millisecond)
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

// Other WAL keeps the leader ahead of its standby at all times. A read waits only
// for the last catalog write, not for the standby to catch up.
func TestCatalogStore_ABusyLeaderDoesNotHoldReadsBack(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())

	st.write(t, "0/200")
	st.set("0/900", "0/250")
	st.requireDurable(t, t.Context(), st.store.beginRead())
}

// The cohort's answer is about the write it was asked about. It does not show a
// write that ended in the meantime to be durable.
func TestCatalogStore_AnAnswerDoesNotCoverALaterWrite(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/100", "0/100")
	asking, release := make(chan struct{}), make(chan struct{})
	ask := st.store.checkDurable
	st.store.checkDurable = func(ctx context.Context, lsn pgutil.LSN) error {
		err := ask(ctx, lsn)
		select {
		case asking <- struct{}{}:
			<-release
		default:
		}
		return err
	}
	read := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		_, err := st.store.awaitDurable(ctx, st.store.beginRead())
		read <- err
	}()

	<-asking // a round holds the answer that 0/100 is durable
	st.write(t, "0/200")
	close(release)
	err := <-read
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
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
	// its commit record, moving the WAL to 0/200, by the second. The second
	// look asks for the backend that started when the first one said it did,
	// so that another session given the same process ID is not waited for.
	const started = "2026-01-02 03:04:05.678901+00"
	var looks [][]any
	running := mock.MakeQueryResult([]string{"backend_start"}, [][]any{{started}})
	st.env.qs.AddQueryPatternOnce("FROM pg_stat_activity", running)
	st.env.qs.AddQueryPatternWithArgsCallback("FROM pg_stat_activity", mock.MakeQueryResult(nil, nil), func(_ string, args []any) {
		looks = append(looks, args)
		st.set("0/200", "0/100")
	})

	end := st.store.beginWrite()
	st.set("0/150", "0/100") // the position before the commit record
	end(t.Context(), true, 4242)

	st.requireWritten(t, "0/200")
	require.Len(t, looks, 1)
	assert.Equal(t, []any{int64(4242), started}, looks[0])
}

// A writer whose commit did not report its outcome is not kept waiting for
// its backend: it may hold what is needed to bring PostgreSQL back, as the
// catalog schema write of a bootstrap holds the action lock. While PostgreSQL
// cannot be asked the write still counts as running, which holds the reads.
func TestCatalogStore_UnconfirmedCommitDoesNotHoldItsWriter(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())
	st.idle(t)

	// PostgreSQL is down for the first looks at the backend. Once it is back,
	// the backend is gone and the WAL ends at 0/200.
	for range 3 {
		st.env.qs.AddQueryPatternOnceWithError("FROM pg_stat_activity", errors.New("postgres is not reachable"))
	}
	st.env.qs.AddQueryPatternWithCallback("FROM pg_stat_activity", mock.MakeQueryResult(nil, nil), func(string) {
		st.set("0/200", "0/100")
	})

	end := st.store.beginWrite()
	ended := make(chan struct{})
	go func() {
		end(t.Context(), true, 4242)
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the writer waited for its backend")
	}
	st.store.mu.Lock()
	writing := st.store.writing
	st.store.mu.Unlock()
	assert.Equal(t, 1, writing, "the write counts as running until its backend is accounted for")
	st.readFails(t)

	st.requireWritten(t, "0/200")
	st.readFails(t)
	st.set("0/200", "0/200")
	st.requireDurable(t, t.Context(), st.store.beginRead())
}

// A read that began in one generation is not answered in the next, even when
// the pooler became primary again only while the read was being checked: the
// check that it is still the primary runs outside the store's lock.
func TestCatalogStore_ReadIsAbortedWhenTheGenerationChangesDuringThePrimaryCheck(t *testing.T) {
	env := newCatalogTestEnv(t)
	store := env.pm.catalog
	store.walPosition = func(context.Context) (pgutil.LSN, error) { return pgutil.LSN(0x100), nil }
	store.checkDurable = func(context.Context, pgutil.LSN) error { return nil }
	// The primary check reads pg_is_in_recovery. While it runs, the pooler
	// becomes the serving primary again.
	becamePrimaryAgain := false
	env.qs.AddQueryPatternWithCallback("SELECT pg_is_in_recovery",
		mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"f"}}), func(string) {
			if !becamePrimaryAgain {
				becamePrimaryAgain = true
				store.forget()
			}
		})

	_, err := store.awaitDurable(t.Context(), store.beginRead())
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_ABORTED, mterrors.Code(err))

	_, err = store.awaitDurable(t.Context(), store.beginRead())
	require.NoError(t, err, "a read of the new generation is answered")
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
	assert.Zero(t, written)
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
	ask := st.store.checkDurable
	st.store.checkDurable = func(ctx context.Context, lsn pgutil.LSN) error {
		err := ask(ctx, lsn)
		select {
		case asking <- struct{}{}:
			<-release
		default:
		}
		return err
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
	// The new tenure's WAL ends at the same LSN, but may hold something else there.
	require.NoError(t, st.store.takeWritten(t.Context(), st.store.beginRead()))
	close(release)
	<-done

	testpoll.Never(t, func() bool {
		st.store.mu.Lock()
		defer st.store.mu.Unlock()
		return st.store.durable
	}, 100*time.Millisecond, time.Millisecond, "the answer from before forget was stored")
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

// The migrator takes a migration's shard from the catalog, so it is told no
// shard until the cohort holds what the read saw.
func TestTableGroupShards(t *testing.T) {
	st := newCatalogStoreTest(t)
	for range 4 { // two reads, each checking the primary before and after
		st.env.expectPrimary()
	}
	st.env.expectSnapshotRead(7, 2)
	st.env.expectCatalogRows()
	st.set("0/100", "0/50")

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	shards, err := st.env.pm.tableGroupShards(ctx, "default")
	assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err), "%v", err)
	assert.Empty(t, shards)

	st.set("0/100", "0/100")
	for name, want := range map[string][]string{
		"default":  {"0-inf"},
		"commerce": {"0-80", "80-inf"}, // not its retired shard
		"future":   nil,                // not active
		"missing":  nil,
	} {
		shards, err := st.env.pm.tableGroupShards(t.Context(), name)
		require.NoError(t, err, name)
		assert.Equal(t, want, shards, name)
	}
}

// TestCatalogStore_PollExitRace looks for a read left waiting although the
// standbys hold everything.
//
// Two writes end one after the other while a read waits for them. The first
// write's end starts the poller, which finds the write durable and decides to
// exit. The poller must stop counting as running under the lock it made that
// decision with. If it did so later, a second write that ended in between
// would not start a new poller, and neither would the read if it looked
// before the flag was cleared: nothing would then ask whether the second
// write is durable, and nothing would wake the read.
//
// It is a stress test: a pass does not prove the absence of the race. With
// the flag cleared late it failed within 135,000 iterations on every run.
func TestCatalogStore_PollExitRace(t *testing.T) {
	st := newCatalogStoreTest(t)
	var lsn atomic.Uint64
	lsn.Store(0x100)
	// The leader's WAL moves on with every look, and the standbys always hold
	// all of it: every write is durable as soon as anyone asks.
	st.store.walPosition = func(context.Context) (pgutil.LSN, error) {
		return pgutil.LSN(lsn.Add(0x10)), nil
	}
	st.store.checkDurable = func(context.Context, pgutil.LSN) error { return nil }

	const iterations = 200000
	const readDeadline = 500 * time.Millisecond
	sink := 0
	for i := range iterations {
		endA := st.store.beginWrite()
		endB := st.store.beginWrite()
		read := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(t.Context(), readDeadline)
			defer cancel()
			_, err := st.store.awaitDurable(ctx, st.store.beginRead())
			read <- err
		}()

		endA(t.Context(), true, 0)
		// Vary how long after the first write the second one ends.
		for range i % 400 {
			sink++
		}
		endB(t.Context(), true, 0)

		if err := <-read; err != nil {
			st.store.mu.Lock()
			written, durable, polling, writing := st.store.written, st.store.durable, st.store.polling, st.store.writing
			st.store.mu.Unlock()
			t.Fatalf("iteration %d: a read waited %v and failed although the standbys hold everything: %v\nstore: written=%s durable=%v polling=%v writing=%d",
				i, readDeadline, err, written, durable, polling, writing)
		}
	}
	_ = sink
	t.Logf("no stuck read in %d iterations", iterations)
}
