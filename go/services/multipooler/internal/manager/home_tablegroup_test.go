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
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/heartbeat"
)

const advanceBothVersionsSQL = "UPDATE multigres.catalog_state SET routing_version = routing_version + 1, plan_epoch = plan_epoch + 1 RETURNING routing_version, plan_epoch"

// expectHome answers the next snapshot read of the home tablegroup with the
// catalog id id, ahead of the environment's default of 0.
func (env *tableGroupTestEnv) expectHome(id int64) {
	env.qs.PrependQueryPatternOnce("^"+regexp.QuoteMeta(snapshotHomeQuery)+"$",
		mock.MakeQueryResult([]string{"home_tablegroup_id"}, [][]any{{id}}))
}

// expectIsHome answers the next drop's check of the home tablegroup with
// "this tablegroup is the home", ahead of the environment's default.
func (env *tableGroupTestEnv) expectIsHome() {
	env.qs.PrependQueryPatternOnce("^"+regexp.QuoteMeta(selectIsHomeTableGroupSQL)+"$",
		mock.MakeQueryResult([]string{"?column?"}, [][]any{{int64(1)}}))
}

// expectSetHome registers the statements of setHomeTableGroupTx: the lookup
// of the tablegroup's name, answered with name (no row when empty), and the
// update, which returns a row when moved is set.
func (env *tableGroupTestEnv) expectSetHome(name string, moved bool) {
	var found, changed [][]any
	if name != "" {
		found = [][]any{{name}}
	}
	if moved {
		changed = [][]any{{int64(1)}}
	}
	env.expect("^"+regexp.QuoteMeta(selectTableGroupNameSQL)+"$", []string{"name"}, found)
	env.expect("^"+regexp.QuoteMeta(setHomeTableGroupSQL)+"$", []string{"?column?"}, changed)
}

func TestSetHomeTableGroup_MovingAdvancesPlanEpoch(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.expectSetHome("v2", true)
	env.expectCatalogRows()
	env.expectAdvanceBoth()
	env.expectCommit()

	v, err := env.pm.setHomeTableGroup(t.Context(), 9)
	require.NoError(t, err)
	assert.Equal(t, catalogVersions{routingVersion: 5, planEpoch: 3}, v, "both versions advance")
	// The move is a snapshot change, so the write is checked before the
	// versions advance, and plan_epoch advances with routing_version.
	assert.Equal(t, []string{
		"SELECT pg_is_in_recovery()",
		"SELECT routing_version, plan_epoch FROM multigres.catalog_state FOR UPDATE",
		selectTableGroupNameSQL,
		setHomeTableGroupSQL,
		snapshotTableGroupsQuery, snapshotShardsQuery, snapshotTablesQuery,
		snapshotShardIndicesQuery, snapshotShardKeysQuery, snapshotShardKeyColumnsQuery, selectFencesSQL, snapshotOperationsQuery,
		advanceBothVersionsSQL,
		"COMMIT",
	}, env.queries)
	assert.Equal(t, [][]any{{int64(9)}}, env.argsOf("SET home_tablegroup_id"))
}

func TestSetHomeTableGroup_TheCurrentHomeChangesNothing(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.expectSetHome("v2", false)
	env.expectCommit()

	v, err := env.pm.setHomeTableGroup(t.Context(), 9)
	require.NoError(t, err)
	assert.Equal(t, catalogVersions{routingVersion: 4, planEpoch: 2}, v, "the versions the lock read, unchanged")
	assert.Empty(t, env.queriesMatching("routing_version + 1"), "nothing advances")
	assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
}

func TestSetHomeTableGroup_BackToDefault(t *testing.T) {
	t.Run("by 0", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.expectSetHome("", true)
		env.expectCatalogRows()
		env.expectAdvanceBoth()
		env.expectCommit()

		_, err := env.pm.setHomeTableGroup(t.Context(), 0)
		require.NoError(t, err)
		assert.Empty(t, env.queriesMatching(selectTableGroupNameSQL), "0 names no tablegroup to look up")
		assert.Equal(t, [][]any{{int64(0)}}, env.argsOf("SET home_tablegroup_id"))
		assert.Len(t, env.queriesMatching("plan_epoch = plan_epoch + 1"), 1)
	})
	t.Run("by the default tablegroup's id", func(t *testing.T) {
		// The default tablegroup as the home is always stored as NULL, so
		// setting it twice, by either spelling, changes nothing the second
		// time.
		env := newCatalogTestEnv(t)
		env.expectLock()
		env.expectSetHome(constants.DefaultTableGroup, false)
		env.expectCommit()

		_, err := env.pm.setHomeTableGroup(t.Context(), 1)
		require.NoError(t, err)
		assert.Equal(t, [][]any{{int64(0)}}, env.argsOf("SET home_tablegroup_id"))
		assert.Empty(t, env.queriesMatching("routing_version + 1"))
	})
}

func TestSetHomeTableGroup_MissingTableGroup(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectLock()
	env.expectSetHome("", false)
	env.expectCommit()

	_, err := env.pm.setHomeTableGroup(t.Context(), 99)
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_NOT_FOUND, mterrors.Code(err))
	assert.Contains(t, err.Error(), "tablegroup 99 does not exist")
	assert.Empty(t, env.queriesMatching("SET home_tablegroup_id"), "nothing is written")
	assert.Empty(t, env.queriesMatching("COMMIT"))
}

func TestSetHomeTableGroup_AnInvalidHomeIsNotCommitted(t *testing.T) {
	// The snapshot check of the catalog write refuses each home the snapshot
	// refuses. In expectCatalogRows, 7 is commerce, which has two active
	// shards, 8 is a tablegroup in a state the snapshot does not know, and
	// 99 does not exist.
	for _, tt := range []struct {
		name string
		home int64
		want string
	}{
		{"sharded", 7, `the home tablegroup "commerce" has 2 active shards, not exactly one`},
		{"not active", 8, `the home tablegroup "future" is TABLE_GROUP_STATE_UNSPECIFIED, not active`},
		{"missing", 99, "the home tablegroup 99 does not exist"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectLock()
			env.expectSetHome("some", true)
			env.expectCatalogRows()
			env.expectHome(tt.home)
			env.expectAdvance(5)
			env.expectCommit()

			_, err := env.pm.setHomeTableGroup(t.Context(), tt.home)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_INTERNAL, mterrors.Code(err))
			assert.Contains(t, err.Error(), "catalog write would leave an invalid routing snapshot")
			assert.Contains(t, err.Error(), tt.want)
			assert.Empty(t, env.queriesMatching("routing_version + 1"), "no version advances")
			assert.Empty(t, env.queriesMatching("COMMIT"), "the move is rolled back")
		})
	}
}

func TestSetHomeTableGroup_OnlyOnTheCatalogPrimary(t *testing.T) {
	env := newTableGroupTestEnv(t, "commerce", "0-80")
	_, err := env.pm.setHomeTableGroup(t.Context(), 9)
	require.Error(t, err)
	assert.Empty(t, env.queries)
}

func TestGetShardingCatalog_CarriesTheHome(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectPrimary()
	env.expectSnapshotRead(12, 3)
	env.expectCatalogRows()

	resp, err := env.pm.GetShardingCatalog(t.Context(), &multipoolermanagerdatapb.GetShardingCatalogRequest{})
	require.NoError(t, err)
	assert.Zero(t, resp.GetSnapshot().GetHomeTablegroupId(), "a NULL home is 0, the default tablegroup")

	env.expectHome(7)
	resp, err = env.pm.GetShardingCatalog(t.Context(), &multipoolermanagerdatapb.GetShardingCatalogRequest{})
	require.NoError(t, err)
	assert.Equal(t, int64(7), resp.GetSnapshot().GetHomeTablegroupId())
}

func TestDropTableGroup_TheHomeIsRefused(t *testing.T) {
	for _, tt := range []struct {
		name string
		drop func(env *tableGroupTestEnv) error
	}{
		{"managed", func(env *tableGroupTestEnv) error {
			env.dropLookup([]any{testTableGroupID, tableGroupStateActive})
			_, err := env.pm.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "commerce"})
			return err
		}},
		{"foreign", func(env *tableGroupTestEnv) error {
			env.dropLookupOn("src", []any{testTableGroupID, tableGroupStateActive})
			_, err := env.pm.DropForeignTableGroup(t.Context(), &multipoolermanagerdatapb.DropForeignTableGroupRequest{Name: "commerce"})
			return err
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newCatalogTestEnv(t)
			env.expectLock()
			env.expectIsHome()
			env.expectTableCount(0)
			env.expect("UPDATE multigres.tablegroup SET state", nil, nil)
			env.expectCommit()

			err := tt.drop(env)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
			assert.Contains(t, err.Error(), `tablegroup "commerce" is the database's home tablegroup and cannot be dropped`)
			assert.Empty(t, env.queriesMatching("UPDATE multigres"), "nothing is changed")
			assert.Empty(t, env.queriesMatching("COMMIT"), "nothing is committed")
		})
	}
}

// failingTx fails the statement failing and answers every other statement as
// its fakeCatalogTx does.
type failingTx struct {
	*fakeCatalogTx
	failing string
}

func (f *failingTx) Query(ctx context.Context, sql string) (*sqltypes.Result, error) {
	return f.QueryArgs(ctx, sql)
}

func (f *failingTx) QueryArgs(ctx context.Context, sql string, args ...any) (*sqltypes.Result, error) {
	if sql == f.failing {
		return nil, errors.New("lock timeout")
	}
	return f.fakeCatalogTx.QueryArgs(ctx, sql, args...)
}

func TestHomeTableGroup_EveryStatementIsChecked(t *testing.T) {
	// Each statement that reads or writes the home can fail, or return a row
	// that does not read; the failure is returned and nothing is reported as
	// changed.
	ctx := t.Context()
	named := func() *fakeCatalogTx {
		tx := newFakeCatalogTx()
		tx.results[selectTableGroupNameSQL] = mock.MakeQueryResult([]string{"name"}, [][]any{{"v2"}})
		return tx
	}
	// unreadable is a result whose one row has no column to scan.
	unreadable := mock.MakeQueryResult(nil, [][]any{{}})

	t.Run("the move's lookup", func(t *testing.T) {
		tx := &failingTx{fakeCatalogTx: named(), failing: selectTableGroupNameSQL}
		change, err := setHomeTableGroupTx(ctx, tx, 9)
		require.ErrorContains(t, err, "failed to look up the home tablegroup: lock timeout")
		assert.Equal(t, catalogNoSnapshotChange, change)
		assert.Empty(t, tx.writes())
	})
	t.Run("the move's lookup returns an unreadable row", func(t *testing.T) {
		tx := named()
		tx.results[selectTableGroupNameSQL] = unreadable
		change, err := setHomeTableGroupTx(ctx, tx, 9)
		require.ErrorContains(t, err, "failed to read the home tablegroup")
		assert.Equal(t, catalogNoSnapshotChange, change)
	})
	t.Run("the move's update", func(t *testing.T) {
		tx := &failingTx{fakeCatalogTx: named(), failing: setHomeTableGroupSQL}
		change, err := setHomeTableGroupTx(ctx, tx, 9)
		require.ErrorContains(t, err, "failed to set the home tablegroup: lock timeout")
		assert.Equal(t, catalogNoSnapshotChange, change)
	})
	t.Run("the drop's check", func(t *testing.T) {
		tx := &failingTx{fakeCatalogTx: newFakeCatalogTx(), failing: selectIsHomeTableGroupSQL}
		require.ErrorContains(t, checkNotHomeTableGroup(ctx, tx, "v2", 9), "failed to read the home tablegroup: lock timeout")
	})
	t.Run("the snapshot's read", func(t *testing.T) {
		tx := &failingTx{fakeCatalogTx: newFakeCatalogTx(), failing: snapshotHomeQuery}
		_, err := loadRoutingSnapshot(ctx, tx)
		require.ErrorContains(t, err, "failed to read the home tablegroup: lock timeout")
	})
	t.Run("the snapshot's read finds no catalog_state row", func(t *testing.T) {
		tx := newFakeCatalogTx()
		tx.results[snapshotHomeQuery] = mock.MakeQueryResult([]string{"home_tablegroup_id"}, nil)
		_, err := loadRoutingSnapshot(ctx, tx)
		require.ErrorContains(t, err, "failed to read the home tablegroup")
	})
}

// TestHomeTableGroup_AgainstPostgres runs the home tablegroup's statements
// against a real postgres holding the catalog as the ensure creates it: the
// move through catalogStore.write, with its snapshot check, the versions it
// advances, and the foreign key that keeps the home's row.
func TestHomeTableGroup_AgainstPostgres(t *testing.T) {
	connect := startTestPostgres(t)
	ctx := t.Context()

	qs := &sessionQueryService{conn: connect()}
	for _, stmt := range []string{
		"CREATE SCHEMA multigres",
		"GRANT USAGE ON SCHEMA multigres TO PUBLIC",
		heartbeat.CreateTableSQL,
		"CREATE ROLE " + heartbeat.ProbeRole,
	} {
		_, err := qs.Query(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	ensurer, _ := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)
	ensurer.qsc = &sessionController{qs: qs}
	require.NoError(t, ensurer.ensureSidecarSchemas(ctx, nil))

	// v2 can be the home; sharded has two active shards and creating is not
	// active, so neither can.
	for _, stmt := range []string{
		`INSERT INTO multigres.tablegroup (name, state) VALUES ('v2', 'active'), ('sharded', 'active'), ('creating', 'creating')`,
		`INSERT INTO multigres.shard (tablegroup_id, shard_name, range_start, range_end, state)
		 SELECT tablegroup_id, '0-inf', NULL::bytea, NULL::bytea, 'active' FROM multigres.tablegroup WHERE name = 'v2'
		 UNION ALL SELECT tablegroup_id, '0-80', NULL, '\x80'::bytea, 'active' FROM multigres.tablegroup WHERE name = 'sharded'
		 UNION ALL SELECT tablegroup_id, '80-inf', '\x80'::bytea, NULL, 'active' FROM multigres.tablegroup WHERE name = 'sharded'
		 UNION ALL SELECT tablegroup_id, '0-inf', NULL, NULL, 'preparing' FROM multigres.tablegroup WHERE name = 'creating'`,
	} {
		_, err := qs.Query(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	idOf := func(name string) int64 {
		t.Helper()
		res, err := qs.QueryArgs(ctx, "SELECT tablegroup_id FROM multigres.tablegroup WHERE name = $1", name)
		require.NoError(t, err)
		var id int64
		require.NoError(t, executor.ScanSingleRow(res, &id))
		return id
	}
	versions := func() catalogVersions {
		t.Helper()
		res, err := qs.Query(ctx, catalogVersionsQuery)
		require.NoError(t, err)
		var v catalogVersions
		require.NoError(t, executor.ScanSingleRow(res, &v.routingVersion, &v.planEpoch))
		return v
	}
	home := func() string {
		t.Helper()
		tx, err := qs.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		snap, err := loadCatalogSnapshot(ctx, tx)
		require.NoError(t, err)
		return snap.Home().Name()
	}

	env := newCatalogTestEnv(t)
	env.pm.qsc = &sessionController{qs: qs}
	v2, start := idOf("v2"), versions()
	require.Equal(t, constants.DefaultTableGroup, home(), "a NULL home is the default tablegroup")

	v, err := env.pm.setHomeTableGroup(ctx, v2)
	require.NoError(t, err)
	assert.Equal(t, catalogVersions{routingVersion: start.routingVersion + 1, planEpoch: start.planEpoch + 1}, v)
	assert.Equal(t, v, versions())
	assert.Equal(t, "v2", home())

	v, err = env.pm.setHomeTableGroup(ctx, v2)
	require.NoError(t, err)
	assert.Equal(t, catalogVersions{routingVersion: start.routingVersion + 1, planEpoch: start.planEpoch + 1}, v, "setting the current home advances nothing")
	assert.Equal(t, v, versions())

	// A home the snapshot refuses is rolled back, with the versions.
	for name, want := range map[string]string{
		"sharded":  `the home tablegroup "sharded" has 2 active shards, not exactly one`,
		"creating": `the home tablegroup "creating" is TABLE_GROUP_STATE_CREATING, not active`,
	} {
		_, err = env.pm.setHomeTableGroup(ctx, idOf(name))
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), want)
		assert.Equal(t, "v2", home(), "the home is unchanged")
		assert.Equal(t, v, versions())
	}
	_, err = env.pm.setHomeTableGroup(ctx, 1<<40)
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_NOT_FOUND, mterrors.Code(err))

	// The drop is refused by name, and the foreign key keeps the row from a
	// delete that skips the check.
	_, err = env.pm.DropTableGroup(ctx, &multipoolermanagerdatapb.DropTableGroupRequest{Name: "v2"})
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	assert.Contains(t, err.Error(), `tablegroup "v2" is the database's home tablegroup and cannot be dropped`)
	tx, err := qs.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.QueryArgs(ctx, "DELETE FROM multigres.shard WHERE tablegroup_id = $1", v2)
	require.NoError(t, err)
	_, err = tx.QueryArgs(ctx, "DELETE FROM multigres.tablegroup WHERE tablegroup_id = $1", v2)
	require.Error(t, err)
	assert.Equal(t, "23503", mterrors.ExtractSQLSTATE(err))
	assert.Contains(t, err.Error(), "catalog_state_home_tablegroup_id_fkey")
	require.NoError(t, tx.Rollback(ctx))

	// Back to the default tablegroup, by its own id and then by 0: one move.
	v, err = env.pm.setHomeTableGroup(ctx, idOf(constants.DefaultTableGroup))
	require.NoError(t, err)
	assert.Equal(t, catalogVersions{routingVersion: start.routingVersion + 2, planEpoch: start.planEpoch + 2}, v)
	assert.Equal(t, constants.DefaultTableGroup, home())
	res, err := qs.Query(ctx, "SELECT home_tablegroup_id IS NULL FROM multigres.catalog_state")
	require.NoError(t, err)
	var isNull bool
	require.NoError(t, executor.ScanSingleRow(res, &isNull))
	assert.True(t, isNull, "the default tablegroup as the home is stored as NULL")
	v, err = env.pm.setHomeTableGroup(ctx, 0)
	require.NoError(t, err)
	assert.Equal(t, catalogVersions{routingVersion: start.routingVersion + 2, planEpoch: start.planEpoch + 2}, v)
}
