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

package tablegroup

import (
	"context"
	"database/sql"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// undurableReadTimeout is how long a catalog read is given to be refused. The
// catalog primary holds a read it cannot prove durable until the caller's
// deadline, so the test sets a short one.
const undurableReadTimeout = 3 * time.Second

// TestCatalogReadsAreDurable checks that the catalog primary does not answer
// a catalog read with a write its cohort does not hold.
//
// PostgreSQL shows a commit to other sessions once the synchronous standbys
// have acknowledged it, but a cancelled wait, or a crash recovered in place,
// leaves the commit visible without the acknowledgement. Each subtest makes a
// tablegroup creation visible on the primary that way while the standbys are
// down, and checks that the primary's own postgres shows the tablegroup, so
// the write is there to be read, and that GetShardingCatalog, ListTableGroups
// and GetOperation refuse to answer.
//
// The first two then bring the standbys back and check that the write is
// served once they hold it. The last one loses the primary instead, and
// checks that the leader elected without the write serves a catalog no reader
// was ever shown otherwise.
//
// No multiorch runs until the last subtest starts one, so nothing fails the
// primary over while the standbys are down.
func TestCatalogReadsAreDurable(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end catalog durability test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t,
		shardsetup.WithMultipoolerCount(3),
		shardsetup.WithMultiorchCount(1),
		shardsetup.WithDatabase("postgres"),
	)
	defer cleanup()

	primary := setup.NewPrimaryClient(t)
	defer primary.Close()
	manager := primary.Manager

	// A catalog nothing has written to since the standbys acknowledged it is
	// answered at once.
	fresh := getShardingCatalog(t, manager, nil, nil)
	require.NotNil(t, fresh.GetSnapshot())

	cancelWait := func(t *testing.T, catalog *sql.DB, pid int) {
		var cancelled bool
		require.NoError(t, catalog.QueryRowContext(t.Context(), "SELECT pg_cancel_backend($1)", pid).Scan(&cancelled))
		require.True(t, cancelled, "the commit's backend was not signalled")
	}
	// SIGKILL of one backend makes the postmaster end every other backend and
	// run crash recovery, after which the commit, which is in the WAL, is
	// visible.
	crash := func(t *testing.T, _ *sql.DB, pid int) {
		// The monitor could take postgres for stopped during the recovery, and start it
		// as a standby. Nothing here would promote it again.
		restarts := func(enabled bool) {
			_, err := manager.SetPostgresRestartsEnabled(context.WithoutCancel(t.Context()),
				&multipoolermanagerdatapb.SetPostgresRestartsEnabledRequest{Enabled: enabled})
			require.NoError(t, err)
		}
		restarts(false)
		t.Cleanup(func() { restarts(true) })
		require.NoError(t, syscall.Kill(pid, syscall.SIGKILL))
	}

	t.Run("a commit whose wait for the standbys was cancelled", func(t *testing.T) {
		w := writeWithoutStandbys(t, setup, manager, "cancelled", cancelWait)
		defer w.resumeStandbys()
		w.requireReadsRefused(t)
		w.requireServedOnceStandbysReturn(t)
	})

	t.Run("a commit made visible by a crash recovered in place", func(t *testing.T) {
		w := writeWithoutStandbys(t, setup, manager, "crashed", crash)
		defer w.resumeStandbys()
		w.requireReadsRefused(t)
		w.requireServedOnceStandbysReturn(t)
	})

	t.Run("a failover that drops the write loses nothing a reader was shown", func(t *testing.T) {
		w := writeWithoutStandbys(t, setup, manager, "lost", cancelWait)
		defer w.resumeStandbys()
		w.requireReadsRefused(t)

		// The primary goes away holding the only copy of the write. The
		// standbys come back without it, and one of them is made leader.
		oldPrimary := setup.PrimaryName
		restartOldPrimary := setup.StopPostgres(t, oldPrimary, "immediate")
		defer restartOldPrimary()
		w.resumeStandbys()
		setup.StartMultiorchs(t.Context(), t)
		newPrimaryName := shardsetup.WaitForNewPrimary(t, setup, oldPrimary, utils.ScaleTimeout(120*time.Second))
		newPrimary := setup.GetMultipoolerInstance(newPrimaryName)
		require.NotNil(t, newPrimary)
		shardsetup.WaitForManagerReady(t, newPrimary.Multipooler)
		client := setup.NewClient(t, newPrimaryName)
		defer client.Close()

		var served *multipoolermanagerdatapb.GetShardingCatalogResponse
		require.Eventually(t, func() bool {
			ctx, cancel := context.WithTimeout(t.Context(), undurableReadTimeout)
			defer cancel()
			var err error
			served, err = client.Manager.GetShardingCatalog(ctx, &multipoolermanagerdatapb.GetShardingCatalogRequest{})
			return err == nil
		}, utils.ScaleTimeout(120*time.Second), time.Second, "the new primary never served the catalog")
		assert.NotContains(t, snapshotTableGroups(served), "lost", "the write no standby held is gone")
		assert.Equal(t, snapshotTableGroups(w.before), snapshotTableGroups(served), "the catalog is the one readers were last shown")
		assert.Equal(t, w.before.GetRoutingVersion(), served.GetRoutingVersion(), "the version is the one readers were last shown")
	})
}

// undurableWrite is a tablegroup creation that the primary's postgres shows
// and no standby holds, made by writeWithoutStandbys.
type undurableWrite struct {
	manager multipoolermanagerpb.MultipoolerManagerClient
	name    string
	// opID is the creation's operation, "" when the creation failed before
	// it could say.
	opID string
	// before is the catalog served just before the write.
	before *multipoolermanagerdatapb.GetShardingCatalogResponse
	// resumeStandbys lets the standbys' postgres start again. It may be
	// called more than once.
	resumeStandbys func()
}

// writeWithoutStandbys stops the standbys, creates tablegroup name, whose
// commit then waits for them, and calls expose with the pid of the backend
// that waits, which must make the commit visible on the primary without a
// standby holding it. It returns once the primary's postgres shows the
// tablegroup. The caller must call resumeStandbys.
func writeWithoutStandbys(t *testing.T, setup *shardsetup.ShardSetup, manager multipoolermanagerpb.MultipoolerManagerClient, name string, expose func(t *testing.T, catalog *sql.DB, pid int)) *undurableWrite {
	t.Helper()
	w := &undurableWrite{manager: manager, name: name, before: getShardingCatalog(t, manager, nil, nil)}
	require.NotContains(t, snapshotTableGroups(w.before), name)

	// Every standby holds everything the primary has before any is stopped.
	// A standby that restarts with no leader to stream from reports the start
	// of its WAL segment as its position, so a failover among standbys that
	// hold different amounts of WAL can pick the one that holds less. That is
	// a property of leader selection, not of what this test checks, so the
	// test does not leave the standbys apart.
	catchUp := connectToCatalog(t, setup)
	standbys := len(setup.GetStandbys())
	var reached string
	require.NoError(t, catchUp.QueryRowContext(t.Context(), "SELECT pg_current_wal_lsn()::text").Scan(&reached))
	require.Eventually(t, func() bool {
		var caughtUp int
		err := catchUp.QueryRowContext(t.Context(),
			"SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming' AND flush_lsn >= $1::pg_lsn AND replay_lsn >= $1::pg_lsn", reached).Scan(&caughtUp)
		return err == nil && caughtUp == standbys
	}, utils.ScaleTimeout(120*time.Second), 200*time.Millisecond, "the standbys never caught up with the primary")
	require.NoError(t, catchUp.Close())

	var resume []func()
	for _, standby := range setup.GetStandbys() {
		resume = append(resume, setup.StopPostgres(t, standby.Name, "fast"))
	}
	w.resumeStandbys = func() {
		for _, r := range resume {
			r()
		}
		resume = nil
	}

	// The creation's commit waits for a standby that is not there.
	created := make(chan *multipoolermanagerdatapb.CreateTableGroupResponse, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), utils.ScaleTimeout(30*time.Second))
		defer cancel()
		resp, err := manager.CreateTableGroup(ctx, &multipoolermanagerdatapb.CreateTableGroupRequest{Name: name})
		if err != nil {
			t.Logf("CreateTableGroup %s returned: %v", name, err)
		}
		created <- resp
	}()

	catalog := connectToCatalog(t, setup)
	defer func() { _ = catalog.Close() }()
	var pid int
	require.Eventually(t, func() bool {
		return catalog.QueryRowContext(t.Context(),
			"SELECT pid FROM pg_stat_activity WHERE wait_event = 'SyncRep' AND query = 'COMMIT'").Scan(&pid) == nil
	}, utils.ScaleTimeout(20*time.Second), 50*time.Millisecond, "the creation's commit never waited for a standby")

	expose(t, catalog, pid)

	// The write is on the primary for any read to see. After a crash the
	// connection is gone and postgres takes a moment to accept another.
	require.Eventually(t, func() bool {
		var n int
		err := catalog.QueryRowContext(t.Context(), "SELECT count(*) FROM multigres.tablegroup WHERE name = $1", name).Scan(&n)
		return err == nil && n == 1
	}, utils.ScaleTimeout(30*time.Second), 100*time.Millisecond, "the primary's postgres never showed the tablegroup")
	w.opID = (<-created).GetOperationId()
	return w
}

// requireReadsRefused checks that nothing that leaves the primary shows the
// write.
func (w *undurableWrite) requireReadsRefused(t *testing.T) {
	t.Helper()
	requireRefused := func(what string, call func(ctx context.Context) error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), undurableReadTimeout)
		defer cancel()
		err := call(ctx)
		require.Error(t, err, "%s answered with a write no standby holds", what)
		assert.Contains(t, []codes.Code{codes.Unavailable, codes.DeadlineExceeded}, status.Code(err), "%s: %v", what, err)
	}
	requireRefused("GetShardingCatalog", func(ctx context.Context) error {
		_, err := w.manager.GetShardingCatalog(ctx, &multipoolermanagerdatapb.GetShardingCatalogRequest{})
		return err
	})
	requireRefused("ListTableGroups", func(ctx context.Context) error {
		_, err := w.manager.ListTableGroups(ctx, &multipoolermanagerdatapb.ListTableGroupsRequest{})
		return err
	})
	if w.opID != "" {
		requireRefused("GetOperation", func(ctx context.Context) error {
			_, err := w.manager.GetOperation(ctx, &multipoolermanagerdatapb.GetOperationRequest{OperationId: w.opID})
			return err
		})
	}
}

// requireServedOnceStandbysReturn brings the standbys back and checks that
// the write is served once the cohort holds it.
func (w *undurableWrite) requireServedOnceStandbysReturn(t *testing.T) {
	t.Helper()
	w.resumeStandbys()
	var served *multipoolermanagerdatapb.GetShardingCatalogResponse
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), undurableReadTimeout)
		defer cancel()
		var err error
		served, err = w.manager.GetShardingCatalog(ctx, &multipoolermanagerdatapb.GetShardingCatalogRequest{})
		return err == nil
	}, utils.ScaleTimeout(120*time.Second), time.Second, "the catalog was never served again after the standbys returned")
	assert.Contains(t, snapshotTableGroups(served), w.name)
	assert.Equal(t, w.before.GetRoutingVersion()+1, served.GetRoutingVersion())

	listed, err := w.manager.ListTableGroups(t.Context(), &multipoolermanagerdatapb.ListTableGroupsRequest{})
	require.NoError(t, err)
	assert.True(t, slices.ContainsFunc(listed.GetTableGroups(), func(tg *multipoolermanagerdatapb.TableGroup) bool {
		return tg.GetName() == w.name
	}), "ListTableGroups does not list %s once it is durable", w.name)
}

// snapshotTableGroups returns the names of the tablegroups in a snapshot.
func snapshotTableGroups(resp *multipoolermanagerdatapb.GetShardingCatalogResponse) []string {
	var names []string
	for _, tg := range resp.GetSnapshot().GetTablegroups() {
		names = append(names, tg.GetName())
	}
	return names
}
