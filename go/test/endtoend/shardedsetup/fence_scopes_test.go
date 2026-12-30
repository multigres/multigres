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

package shardedsetup

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/multigres/multigres/go/common/shardingcatalog"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	mdpb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// fenceEnv is what the fence tests drive: the catalog primary's manager and
// its postgres, and an operation that owns the test's fences.
type fenceEnv struct {
	setup   *shardsetup.ShardSetup
	manager multipoolermanagerpb.MultipoolerManagerClient
	catalog *sql.DB
	op      string
}

// newFenceEnv records an unfinished operation for the test. Its cleanup lifts
// every fence the operation still holds and finishes it.
func newFenceEnv(t *testing.T, setup *shardsetup.ShardSetup) *fenceEnv {
	t.Helper()
	client, err := shardsetup.NewMultipoolerClient(setup.GetPrimary(t).Multipooler.GrpcPort)
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	db, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%d user=postgres dbname=postgres sslmode=disable password=%s",
		setup.PostgresSocketDir(t), setup.PostgresPort(t), shardsetup.TestPostgresPassword))
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	env := &fenceEnv{setup: setup, manager: client.Manager, catalog: db, op: uuid.NewString()}
	_, err = db.ExecContext(t.Context(), `INSERT INTO multigres.operation (operation_id, kind, state) VALUES ($1::uuid, 'reshard', 'preparing')`, env.op)
	require.NoError(t, err)
	t.Cleanup(func() {
		env.unfenceAll(t)
		_, err := db.ExecContext(context.Background(), `UPDATE multigres.operation SET state = 'failed' WHERE operation_id = $1::uuid`, env.op)
		assert.NoError(t, err, "cleanup: finish the operation")
	})
	return env
}

// unfenceAll lifts every fence the operation holds. A shard's poolers must be
// unfenced before WaitForServing, which probes them with application queries.
func (env *fenceEnv) unfenceAll(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	snap := env.snapshot(ctx, t)
	var scopes []*mdpb.FenceScopeSpec
	for _, f := range snap.Fences() {
		if f.OperationID() != env.op {
			continue
		}
		scope := &mdpb.FenceScopeSpec{Tablegroup: f.TableGroup().Name()}
		if f.Shard() != nil {
			scope.Shard = f.Shard().Name()
		}
		scopes = append(scopes, scope)
	}
	if len(scopes) == 0 {
		return
	}
	_, err := env.manager.UnfenceScopes(ctx, &mdpb.UnfenceScopesRequest{
		Database: "postgres", OperationId: env.op, ExpectedRoutingVersion: snap.RoutingVersion(), Scopes: scopes,
	})
	assert.NoError(t, err, "unfence")
}

func (env *fenceEnv) snapshot(ctx context.Context, t *testing.T) *shardingcatalog.Snapshot {
	t.Helper()
	resp, err := env.manager.GetShardingCatalog(ctx, &mdpb.GetShardingCatalogRequest{})
	require.NoError(t, err)
	snap, err := shardingcatalog.New(resp.GetSnapshot())
	require.NoError(t, err)
	return snap
}

// fenceRequest fences scopes for the operation, at the current routing
// version, each primary drained within drainTimeout.
func (env *fenceEnv) fenceRequest(t *testing.T, drainTimeout time.Duration, scopes ...*mdpb.FenceScopeSpec) *mdpb.FenceScopesRequest {
	t.Helper()
	return &mdpb.FenceScopesRequest{
		Database: "postgres", OperationId: env.op, Scopes: scopes,
		ExpectedRoutingVersion: env.snapshot(t.Context(), t).RoutingVersion(), DrainTimeout: durationpb.New(drainTimeout),
	}
}

// startFence runs FenceScopes with req in the background, and returns once
// its fence is recorded, FENCING. The channel receives the call's error.
func (env *fenceEnv) startFence(t *testing.T, req *mdpb.FenceScopesRequest) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := env.manager.FenceScopes(context.Background(), req)
		done <- err
	}()
	require.Eventually(t, func() bool { return len(env.fences(t)) == 1 }, 10*time.Second, 100*time.Millisecond, "the fence is FENCING")
	return done
}

// awaitFence returns the error of a FenceScopes started with startFence.
func awaitFence(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(utils.ScaleTimeout(2 * time.Minute)):
		t.Fatal("FenceScopes did not return")
		return nil
	}
}

// fences returns the operation's fences.
func (env *fenceEnv) fences(t *testing.T) []*shardingcatalog.Fence {
	t.Helper()
	var out []*shardingcatalog.Fence
	for _, f := range env.snapshot(t.Context(), t).Fences() {
		if f.OperationID() == env.op {
			out = append(out, f)
		}
	}
	return out
}

// shardPrimary is a multigres.shard_primary row.
type shardPrimary struct {
	term, subterm int64
	poolerID      string
}

// shardPrimaries returns, by shard name, the registered primary of each
// shard of tablegroup that has one.
func (env *fenceEnv) shardPrimaries(t *testing.T, tablegroup string) map[string]shardPrimary {
	t.Helper()
	rows, err := env.catalog.QueryContext(t.Context(), `SELECT s.shard_name, r.coordinator_term, r.leader_subterm, r.pooler_id
FROM multigres.shard_primary r
JOIN multigres.shard s USING (shard_id)
JOIN multigres.tablegroup g USING (tablegroup_id)
WHERE g.name = $1`, tablegroup)
	require.NoError(t, err)
	defer rows.Close()
	out := map[string]shardPrimary{}
	for rows.Next() {
		var shard string
		var r shardPrimary
		require.NoError(t, rows.Scan(&shard, &r.term, &r.subterm, &r.poolerID))
		out[shard] = r
	}
	require.NoError(t, rows.Err())
	return out
}

// setPrimaryTerm overwrites the rule of the registered primary of a shard of
// tablegroup, bypassing the registration's never-lower rule, and returns a
// func that puts the old row back.
func (env *fenceEnv) setPrimaryTerm(t *testing.T, tablegroup, shard string, term int64) (restore func()) {
	t.Helper()
	old := env.shardPrimaries(t, tablegroup)[shard]
	env.putShardPrimary(t, tablegroup, shard, shardPrimary{term: term, poolerID: old.poolerID})
	return func() { env.putShardPrimary(t, tablegroup, shard, old) }
}

// putShardPrimary overwrites the registered primary of a shard of
// tablegroup with p, bypassing the registration's never-lower rule.
func (env *fenceEnv) putShardPrimary(t *testing.T, tablegroup, shard string, p shardPrimary) {
	t.Helper()
	_, err := env.catalog.ExecContext(context.Background(), `UPDATE multigres.shard_primary r
SET coordinator_term = $3, leader_subterm = $4, pooler_id = $5
FROM multigres.shard s JOIN multigres.tablegroup g USING (tablegroup_id)
WHERE r.shard_id = s.shard_id AND g.name = $1 AND s.shard_name = $2`, tablegroup, shard, p.term, p.subterm, p.poolerID)
	require.NoError(t, err)
}

// ackedShards returns, by shard name, the pooler that acknowledged each
// shard of the operation's fences.
func (env *fenceEnv) ackedShards(t *testing.T) map[string]string {
	t.Helper()
	rows, err := env.catalog.QueryContext(t.Context(), `SELECT s.shard_name, a.pooler_id
FROM multigres.admission_fence_ack a
JOIN multigres.admission_fence f USING (fence_id)
JOIN multigres.shard s ON s.shard_id = a.shard_id
WHERE f.operation_id = $1::uuid`, env.op)
	require.NoError(t, err)
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var shard, pooler string
		require.NoError(t, rows.Scan(&shard, &pooler))
		out[shard] = pooler
	}
	require.NoError(t, rows.Err())
	return out
}

// logMark is a position in a pooler's log, to look for what it logs after.
type logMark struct {
	path   string
	offset int64
}

func markLog(t *testing.T, inst *shardsetup.MultipoolerInstance) logMark {
	t.Helper()
	info, err := os.Stat(inst.Multipooler.LogFile)
	require.NoError(t, err)
	return logMark{path: inst.Multipooler.LogFile, offset: info.Size()}
}

// logged reports whether the log holds msg after the mark.
func (m logMark) logged(t *testing.T, msg string) bool {
	t.Helper()
	data, err := os.ReadFile(m.path)
	require.NoError(t, err)
	return int64(len(data)) > m.offset && strings.Contains(string(data[m.offset:]), msg)
}

// requireReopened requires each pooler to log that its fence gate opened
// after its mark, well before the 30-second re-read a fenced pooler would
// otherwise reopen on.
func requireReopened(t *testing.T, marks map[string]logMark) {
	t.Helper()
	for name, m := range marks {
		require.Eventually(t, func() bool { return m.logged(t, "fence gate opened") }, 10*time.Second, 100*time.Millisecond,
			"%s reopened at once", name)
	}
}

func TestFenceScopes_TableGroupFencedOnceEveryShardAcks(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	env := newFenceEnv(t, setup)
	customer := setup.TableGroup(t, "customer")

	resp, err := env.manager.FenceScopes(t.Context(), env.fenceRequest(t, 10*time.Second, &mdpb.FenceScopeSpec{Tablegroup: "customer"}))
	require.NoError(t, err)
	fences := env.fences(t)
	require.Len(t, fences, 1)
	assert.Equal(t, shardingcatalogpb.FenceState_FENCE_STATE_FENCED, fences[0].State())
	assert.Equal(t, resp.GetRoutingVersion(), fences[0].Version())

	// Every shard's primary acknowledged, before FenceScopes returned.
	acks := env.ackedShards(t)
	require.Len(t, acks, len(customer.Shards))
	for _, sh := range customer.Shards {
		assert.Contains(t, acks[sh.Name], sh.Primary(t).Name, "the primary of %s acknowledged", sh)
	}

	// A retry is a no-op, whatever its expected version.
	again, err := env.manager.FenceScopes(t.Context(), &mdpb.FenceScopesRequest{
		Database: "postgres", OperationId: env.op, Scopes: []*mdpb.FenceScopeSpec{{Tablegroup: "customer"}},
	})
	require.NoError(t, err)
	assert.Equal(t, resp.GetRoutingVersion(), again.GetRoutingVersion())

	// Unfencing deletes the acks and reopens every primary at once.
	marks := map[string]logMark{}
	for _, sh := range customer.Shards {
		marks[sh.String()] = markLog(t, sh.Primary(t))
	}
	_, err = env.manager.UnfenceScopes(t.Context(), &mdpb.UnfenceScopesRequest{
		Database: "postgres", OperationId: env.op, ExpectedRoutingVersion: resp.GetRoutingVersion(),
		Scopes: []*mdpb.FenceScopeSpec{{Tablegroup: "customer"}},
	})
	require.NoError(t, err)
	assert.Empty(t, env.fences(t))
	assert.Empty(t, env.ackedShards(t), "unfencing deletes the acks")
	requireReopened(t, marks)
}

// Every shard's routing primary registers itself as the shard's primary in
// the catalog, under its consensus rule.
func TestFenceScopes_PrimariesRegisterInTheCatalog(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	env := newFenceEnv(t, setup)
	for _, tg := range []string{"commerce", "customer"} {
		primaries := env.shardPrimaries(t, tg)
		for _, sh := range setup.TableGroup(t, tg).Shards {
			r, ok := primaries[sh.Name]
			require.True(t, ok, "%s has a registered primary", sh)
			assert.Contains(t, r.poolerID, sh.RefreshPrimary(t).Name, "%s: its current primary", sh)
			assert.Positive(t, r.term, "%s: a managed primary's rule", sh)
		}
	}
}

// An ack sent under an older rule than the shard's registered primary's does
// not count: here the registered rule is raised above the current primary's,
// as a newer primary's registration would raise it, and the fence never
// commits.
func TestFenceScopes_AckUnderAnOlderRuleDoesNotCount(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	env := newFenceEnv(t, setup)
	defer env.setPrimaryTerm(t, "customer", "0-40", 1_000_000)()

	done := env.startFence(t, env.fenceRequest(t, time.Second, &mdpb.FenceScopeSpec{Tablegroup: "customer", Shard: "0-40"}))
	require.Eventually(t, func() bool { return env.ackedShards(t)["0-40"] != "" }, 20*time.Second, 200*time.Millisecond,
		"the current primary acknowledges")
	err := awaitFence(t, done)
	require.Error(t, err)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err), "%v", err)
	assert.Contains(t, err.Error(), "customer/0-40", "its ack, under an older rule, does not count")
	assert.Empty(t, env.fences(t), "the fence is lifted")
}

// RegisterShardPrimary against the real catalog: a registration under an
// older rule than the shard's never replaces it, one under a newer rule
// does, and a shard the catalog does not hold answers NOT_FOUND.
func TestRegisterShardPrimary_NeverLowersTheRule(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	env := newFenceEnv(t, setup)
	const tg, sh = "customer", "0-40"
	cur, ok := env.shardPrimaries(t, tg)[sh]
	require.True(t, ok, "%s/%s has a registered primary", tg, sh)
	t.Cleanup(func() { env.putShardPrimary(t, tg, sh, cur) })
	register := func(shard string, term, subterm int64, pooler string) error {
		_, err := env.manager.RegisterShardPrimary(t.Context(), &mdpb.RegisterShardPrimaryRequest{
			Tablegroup: tg, Shard: shard, PoolerId: pooler,
			ConsensusRule: &clustermetadatapb.RuleNumber{CoordinatorTerm: term, LeaderSubterm: subterm},
		})
		return err
	}

	require.NoError(t, register(sh, cur.term, cur.subterm-1, "older-subterm"))
	require.NoError(t, register(sh, cur.term-1, cur.subterm+1000, "older-term"))
	assert.Equal(t, cur, env.shardPrimaries(t, tg)[sh], "an older rule changes nothing")

	require.NoError(t, register(sh, cur.term, cur.subterm, "same-rule"))
	assert.Equal(t, shardPrimary{term: cur.term, subterm: cur.subterm, poolerID: "same-rule"}, env.shardPrimaries(t, tg)[sh],
		"the same rule replaces it")
	require.NoError(t, register(sh, cur.term+1, 0, "newer"))
	assert.Equal(t, shardPrimary{term: cur.term + 1, poolerID: "newer"}, env.shardPrimaries(t, tg)[sh], "a newer rule replaces it")

	err := register("ff-ffff", cur.term+2, 0, "no-shard")
	assert.Equal(t, codes.NotFound, status.Code(err), "%v", err)
}

// A primary that cannot be reached never acknowledges: FenceScopes fails at
// its deadline, lifts the fence it raised, and reopens the shards that did
// acknowledge.
func TestFenceScopes_UnreachablePrimaryFailsAtDeadline(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	env := newFenceEnv(t, setup)
	down := setup.Shard(t, "commerce", "80-inf")
	up := setup.Shard(t, "commerce", "0-80")
	primary := down.RefreshPrimary(t)

	// Stop the shard's multiorch first, so it does not fail the shard over
	// to a pooler that would acknowledge, then the primary's pooler.
	down.Multiorch.TerminateGracefully(t.Logf, 10*time.Second)
	_, stopped := primary.Multipooler.Process.Kill(t.Context())
	require.True(t, stopped, "the primary's pooler exited")
	// Heal in a defer, not a cleanup: WaitForServing needs the test's
	// context, which is cancelled before cleanups run. The other tests that
	// heal a shard unfence it first; this one's fence is already lifted.
	//
	// Multiorch starts only once the shard reports a quorum commit made after
	// the pooler restarted. The pooler was down for longer than multiorch's
	// quorum-commit staleness threshold, so a multiorch started earlier
	// replaces the leader, and WaitForServing can return before that failover
	// begins, leaving it to run into the next test.
	defer func() {
		restarted := time.Now()
		require.NoError(t, primary.Multipooler.Start(setup.Context(), t))
		shardsetup.WaitForManagerReady(t, primary.Multipooler)
		down.WaitForQuorumCommitAfter(t, restarted, 30*time.Second)
		require.NoError(t, down.Multiorch.Start(setup.Context(), t))
		down.WaitForServing(t, utils.ScaleTimeout(2*time.Minute))
	}()

	upMark := markLog(t, up.RefreshPrimary(t))
	start := time.Now()
	_, err := env.manager.FenceScopes(t.Context(), env.fenceRequest(t, time.Second, &mdpb.FenceScopeSpec{Tablegroup: "commerce"}))
	require.Error(t, err)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err), "%v", err)
	assert.Contains(t, err.Error(), "commerce/80-inf")
	assert.NotContains(t, err.Error(), "commerce/0-80", "0-80's primary acknowledged")
	assert.GreaterOrEqual(t, time.Since(start), 30*time.Second, "the wait is the drain timeout plus the margin")

	assert.Empty(t, env.fences(t), "the scope is left unfenced")
	assert.Empty(t, env.ackedShards(t), "with the fence's acks")
	requireReopened(t, map[string]logMark{up.String(): upMark})
}

// A failover during FenceScopes completes through the new primary's ack.
func TestFenceScopes_FailoverDuringWait(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	env := newFenceEnv(t, setup)
	sh := setup.Shard(t, "commerce", "0-80")
	old := sh.RefreshPrimary(t)

	// The old primary's pooler is gone, so it cannot acknowledge, and its
	// postgres too, so multiorch elects another primary.
	_, stopped := old.Multipooler.Process.Kill(t.Context())
	require.True(t, stopped, "the old primary's pooler exited")
	defer func() {
		env.unfenceAll(t)
		require.NoError(t, old.Multipooler.Start(setup.Context(), t))
		shardsetup.WaitForManagerReady(t, old.Multipooler)
		sh.WaitForServing(t, utils.ScaleTimeout(2*time.Minute))
	}()
	done := env.startFence(t, env.fenceRequest(t, 60*time.Second, &mdpb.FenceScopeSpec{Tablegroup: "commerce", Shard: "0-80"}))
	sh.KillPostgres(t, old.Name)
	newPrimary := sh.WaitForNewPrimary(t, old.Name, utils.ScaleTimeout(60*time.Second))

	require.NoError(t, awaitFence(t, done))
	assert.Equal(t, shardingcatalogpb.FenceState_FENCE_STATE_FENCED, env.fences(t)[0].State())
	assert.Contains(t, env.ackedShards(t)["0-80"], newPrimary, "the new primary acknowledged")
	assert.Contains(t, env.shardPrimaries(t, "commerce")["0-80"].poolerID, newPrimary,
		"the new primary registered as the shard's primary")
}

// A pooler that starts during FenceScopes reads the FENCING fence before it
// admits anything, and acknowledges it.
func TestFenceScopes_PoolerStartingDuringWait(t *testing.T) {
	skipUnlessIntegration(t)
	setup := getSharedSetup(t)
	env := newFenceEnv(t, setup)
	sh := setup.Shard(t, "customer", "40-80")
	primary := sh.RefreshPrimary(t)
	_, stopped := primary.Multipooler.Process.Kill(t.Context())
	require.True(t, stopped, "the primary's pooler exited")
	restarted := false
	defer func() {
		env.unfenceAll(t)
		if !restarted {
			require.NoError(t, primary.Multipooler.Start(setup.Context(), t))
		}
		sh.WaitForServing(t, utils.ScaleTimeout(2*time.Minute))
	}()

	done := env.startFence(t, env.fenceRequest(t, 30*time.Second, &mdpb.FenceScopeSpec{Tablegroup: "customer"}))
	assert.Equal(t, shardingcatalogpb.FenceState_FENCE_STATE_FENCING, env.fences(t)[0].State())

	mark := markLog(t, primary)
	require.NoError(t, primary.Multipooler.Start(setup.Context(), t))
	restarted = true
	require.NoError(t, awaitFence(t, done))
	assert.True(t, mark.logged(t, "acknowledged admission fences"), "the restarted pooler acknowledged")
	assert.Contains(t, env.ackedShards(t)["40-80"], primary.Name)
	assert.Equal(t, shardingcatalogpb.FenceState_FENCE_STATE_FENCED, env.fences(t)[0].State())
}
