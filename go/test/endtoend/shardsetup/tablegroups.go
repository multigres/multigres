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

package shardsetup

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/testtiming"
)

// A sharded test cluster is the catalog shard (default/0-inf, what every
// single-shard field of ShardSetup describes) plus provisioned tablegroups.
// The provisioner here stands in for the Kubernetes operator: for each shard of
// a tablegroup recorded in the catalog it starts poolers carrying the
// tablegroup's catalog id and a multiorch that bootstraps the shard. The
// catalog primary's completion loop then sees every shard serving and
// activates the tablegroup.
//
// A provisioned shard's multiorch runs for the life of the setup, unlike the
// catalog shard's, which SetupTest starts and stops around each test. Clean
// state for a provisioned shard is therefore "serving": one primary, every
// other pooler a replica streaming from it with WAL replay running, and the
// multiorch up. Whatever primary multiorch elected is accepted, so a test may
// fail a provisioned shard over as long as it lets the shard heal before it
// ends (ProvisionedShard.WaitForServing).

// DefaultPoolersPerShard is the number of poolers the provisioner starts per
// shard when a TableGroupSpec leaves PoolersPerShard unset.
const DefaultPoolersPerShard = 2

// ProvisionerName is the provisioner the test provisioner claims tablegroup ids
// as in topology.
const ProvisionerName = "e2e-provisioner"

// provisionTimeout bounds bringing provisioned shards to serving: starting
// their poolers and bootstrapping each shard with its multiorch.
const provisionTimeout = 4 * time.Minute

// TableGroupSpec is a tablegroup to create and provision.
type TableGroupSpec struct {
	// Name is the tablegroup name.
	Name string
	// Shards is the shard layout, e.g. "0-80", "80-inf". Empty means a
	// single 0-inf shard.
	Shards []string
	// PoolersPerShard is how many poolers each shard gets; 0 means
	// DefaultPoolersPerShard. A shard that must survive losing its primary
	// needs 3 under the default AT_LEAST_2 durability policy.
	PoolersPerShard int
}

// WithTableGroup creates the tablegroup name with the given shards once the
// catalog shard is up, provisions DefaultPoolersPerShard poolers and a
// multiorch per shard, and waits until the tablegroup is ACTIVE (and, with a
// gateway, until the gateway has installed it). Several compose; their shards
// are provisioned together.
func WithTableGroup(name string, shards ...string) SetupOption {
	return WithTableGroupSpec(TableGroupSpec{Name: name, Shards: shards})
}

// WithTableGroupSpec is WithTableGroup with every setting of TableGroupSpec.
func WithTableGroupSpec(spec TableGroupSpec) SetupOption {
	return func(c *SetupConfig) {
		c.TableGroups = append(c.TableGroups, spec)
	}
}

// provisionConfig is what the provisioner takes from the setup's
// configuration for the processes it starts.
type provisionConfig struct {
	multipoolerExtraArgs            []string
	logLevel                        string
	requireFailureSafeInitialCohort bool
}

// ProvisionedTableGroup is a tablegroup the provisioner started shards for.
type ProvisionedTableGroup struct {
	// ID is the tablegroup's catalog id.
	ID   int64
	Name string
	// Shards are the tablegroup's shards in canonical (range) order.
	Shards []*ProvisionedShard
}

// Shard returns the shard named name, or nil.
func (g *ProvisionedTableGroup) Shard(name string) *ProvisionedShard {
	for _, sh := range g.Shards {
		if sh.Name == name {
			return sh
		}
	}
	return nil
}

// ProvisionedShard is one shard of a provisioned tablegroup: its poolers and
// its multiorch.
type ProvisionedShard struct {
	TableGroup string
	// Name is the shard name, e.g. "0-80".
	Name     string
	KeyRange *clustermetadatapb.KeyRange
	// Multipoolers are the shard's poolers by name.
	Multipoolers map[string]*MultipoolerInstance
	// Multiorch watches only this shard and runs for the life of the setup.
	Multiorch *ProcessInstance
	// PrimaryName is the primary last observed; Primary and Replicas read it
	// without an RPC. It is updated at the start of every test
	// (validateCleanState) and by TryFindPrimary, RefreshPrimary,
	// WaitForNewPrimary and WaitForServing. After a failover the test does
	// not wait for, call RefreshPrimary. Cleanups do not rely on it: they find
	// the primary with findPrimaryPostgres.
	PrimaryName string
}

// String names the shard as tablegroup/shard.
func (sh *ProvisionedShard) String() string {
	return sh.TableGroup + "/" + sh.Name
}

// provisionedShards returns every provisioned shard, ordered by tablegroup
// name and then range.
func (s *ShardSetup) provisionedShards() []*ProvisionedShard {
	if s == nil {
		return nil
	}
	names := make([]string, 0, len(s.TableGroups))
	for name := range s.TableGroups {
		names = append(names, name)
	}
	slices.Sort(names)
	var shards []*ProvisionedShard
	for _, name := range names {
		shards = append(shards, s.TableGroups[name].Shards...)
	}
	return shards
}

// TableGroup returns the provisioned tablegroup name. It fails the test if
// there is none.
func (s *ShardSetup) TableGroup(t *testing.T, name string) *ProvisionedTableGroup {
	t.Helper()
	g, ok := s.TableGroups[name]
	if !ok {
		t.Fatalf("tablegroup %q was not provisioned", name)
	}
	return g
}

// Shard returns shard of the provisioned tablegroup tableGroup. It fails the
// test if there is none.
func (s *ShardSetup) Shard(t *testing.T, tableGroup, shard string) *ProvisionedShard {
	t.Helper()
	sh := s.TableGroup(t, tableGroup).Shard(shard)
	if sh == nil {
		t.Fatalf("tablegroup %q has no shard %q", tableGroup, shard)
	}
	return sh
}

// AddTableGroup is WithTableGroup on an existing setup. The tablegroup lives
// for the rest of the setup, so in a shared setup give it a name no other test
// uses.
func (s *ShardSetup) AddTableGroup(t *testing.T, name string, shards ...string) *ProvisionedTableGroup {
	t.Helper()
	return s.AddTableGroups(t, TableGroupSpec{Name: name, Shards: shards})[0]
}

// AddTableGroups creates every spec's tablegroup on the catalog primary,
// provisions all their shards together, and waits until every creation is
// done and, when the setup has a gateway, until the gateway has installed the
// resulting catalog. It returns the tablegroups in spec order.
func (s *ShardSetup) AddTableGroups(t *testing.T, specs ...TableGroupSpec) []*ProvisionedTableGroup {
	t.Helper()
	start := time.Now()
	primary := s.NewPrimaryClient(t)
	defer primary.Close()
	ctx := t.Context()

	// ops is each creation's operation id, by tablegroup name.
	ops := map[string]string{}
	for _, spec := range specs {
		resp, err := primary.Manager.CreateTableGroup(ctx, &multipoolermanagerdatapb.CreateTableGroupRequest{
			Name: spec.Name, Shards: spec.Shards,
		})
		require.NoError(t, err, "CreateTableGroup %s", spec.Name)
		require.False(t, resp.GetAlreadyExists(), "tablegroup %s already exists", spec.Name)
		ops[spec.Name] = resp.GetOperationId()
	}

	listed, err := primary.Manager.ListTableGroups(ctx, &multipoolermanagerdatapb.ListTableGroupsRequest{})
	require.NoError(t, err)
	byName := map[string]*multipoolermanagerdatapb.TableGroup{}
	for _, tg := range listed.GetTableGroups() {
		byName[tg.GetName()] = tg
	}
	reqs := make([]provisionRequest, len(specs))
	for i, spec := range specs {
		tg, ok := byName[spec.Name]
		require.True(t, ok, "tablegroup %s is not listed after its creation", spec.Name)
		reqs[i] = provisionRequest{tableGroup: tg, poolersPerShard: spec.PoolersPerShard}
	}
	groups := s.provision(t, reqs)

	timeout := utils.ScaleTimeout(provisionTimeout)
	for name, op := range ops {
		var last *multipoolermanagerdatapb.Operation
		if !assert.Eventually(t, func() bool {
			resp, err := primary.Manager.GetOperation(ctx, &multipoolermanagerdatapb.GetOperationRequest{OperationId: op})
			if err != nil {
				return false
			}
			last = resp.GetOperation()
			return last.GetState() == multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE
		}, timeout, 500*time.Millisecond) {
			t.Fatalf("creation of tablegroup %s never completed; last operation state: %v", name, last)
		}
	}
	snap, err := primary.Manager.GetShardingCatalog(ctx, &multipoolermanagerdatapb.GetShardingCatalogRequest{})
	require.NoError(t, err)
	states := map[string]shardingcatalogpb.TableGroupState{}
	for _, tg := range snap.GetSnapshot().GetTablegroups() {
		states[tg.GetName()] = tg.GetState()
	}
	for _, spec := range specs {
		require.Equal(t, shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE, states[spec.Name], "tablegroup %s", spec.Name)
	}
	s.WaitForGatewayRoutingVersion(t, snap.GetRoutingVersion())
	names := make([]string, len(specs))
	for i, spec := range specs {
		names[i] = spec.Name
	}
	testtiming.Record(t, "tablegroups active: "+strings.Join(names, ","), time.Since(start), timeout)
	t.Logf("AddTableGroups: %v active at routing_version %d after %s", names, snap.GetRoutingVersion(), time.Since(start).Round(time.Millisecond))
	return groups
}

// ProvisionTableGroup is the test provisioner: it claims tg's id in topology as
// ProvisionerName, starts poolersPerShard poolers (0 means
// DefaultPoolersPerShard) and a multiorch for each of its shards, and waits
// until every shard serves. It does not wait for the catalog to activate the
// tablegroup; AddTableGroups does.
func (s *ShardSetup) ProvisionTableGroup(t *testing.T, tg *multipoolermanagerdatapb.TableGroup, poolersPerShard int) *ProvisionedTableGroup {
	t.Helper()
	return s.provision(t, []provisionRequest{{tableGroup: tg, poolersPerShard: poolersPerShard}})[0]
}

// RemoveTableGroup tears the provisioned tablegroup name down the way the
// operator does for a DROPPING one: it stops each shard's multiorch and
// poolers, deletes the poolers' records from topology (a multiorch deregisters
// itself on a graceful stop; a pooler record stays until the provisioner
// deletes it, which is what the drop waits on), and releases the claim last.
// The tablegroup leaves ShardSetup.TableGroups, so Cleanup and the clean-state
// checks no longer cover it.
func (s *ShardSetup) RemoveTableGroup(t *testing.T, name string) {
	t.Helper()
	g := s.TableGroup(t, name)
	for _, sh := range g.Shards {
		if sh.Multiorch != nil {
			sh.Multiorch.TerminateGracefully(t.Logf, 5*time.Second)
		}
		terminateMultipoolers(t.Logf, sh.Multipoolers)
	}
	for _, sh := range g.Shards {
		for _, inst := range sh.poolerList() {
			id := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: s.CellName, Name: inst.Name}
			require.NoError(t, s.TopoServer.UnregisterMultipooler(t.Context(), id), "delete the record of %s", inst.Name)
		}
	}
	require.NoError(t, s.TopoServer.ReleaseTableGroupProvisioning(t.Context(), s.database, g.ID))
	delete(s.TableGroups, name)
}

type provisionRequest struct {
	tableGroup      *multipoolermanagerdatapb.TableGroup
	poolersPerShard int
}

// provision provisions every request's shards together: it creates all their
// processes, starts them concurrently, and waits until every shard serves.
func (s *ShardSetup) provision(t *testing.T, reqs []provisionRequest) []*ProvisionedTableGroup {
	t.Helper()
	start := time.Now()
	if s.TableGroups == nil {
		s.TableGroups = map[string]*ProvisionedTableGroup{}
	}

	groups := make([]*ProvisionedTableGroup, 0, len(reqs))
	var poolers []*MultipoolerInstance
	var shards []*ProvisionedShard
	for _, req := range reqs {
		tg := req.tableGroup
		if _, dup := s.TableGroups[tg.GetName()]; dup {
			t.Fatalf("tablegroup %q is already provisioned", tg.GetName())
		}
		count := req.poolersPerShard
		if count == 0 {
			count = DefaultPoolersPerShard
		}
		require.NoError(t, s.TopoServer.ClaimTableGroupProvisioning(t.Context(), s.database, &clustermetadatapb.TableGroupProvisionClaim{
			Provisioner: ProvisionerName, TablegroupId: tg.GetTablegroupId(), TablegroupName: tg.GetName(),
		}), "claim tablegroup %s", tg.GetName())

		g := &ProvisionedTableGroup{ID: tg.GetTablegroupId(), Name: tg.GetName()}
		// Recorded before anything starts, so Cleanup stops whatever did.
		s.TableGroups[g.Name] = g
		for _, shard := range tg.GetShards() {
			kr, err := keyrange.ParseShardName(shard)
			require.NoError(t, err, "shard %s of %s", shard, g.Name)
			sh := &ProvisionedShard{
				TableGroup: g.Name, Name: shard, KeyRange: kr,
				Multipoolers: map[string]*MultipoolerInstance{},
			}
			for i := range count {
				name := fmt.Sprintf("%s-%d-%s-%d", g.Name, g.ID, shard, i)
				inst := s.newMultipoolerInstance(t, name, utils.GetFreePort(t), utils.GetFreePort(t), utils.GetFreePort(t))
				inst.Multipooler.ExtraArgs = append(inst.Multipooler.ExtraArgs,
					"--table-group", g.Name,
					"--shard", shard,
					"--tablegroup-id", strconv.FormatInt(g.ID, 10),
				)
				inst.Multipooler.ExtraArgs = append(inst.Multipooler.ExtraArgs, s.provisionConfig.multipoolerExtraArgs...)
				inst.Multipooler.LogLevel = s.provisionConfig.logLevel
				sh.Multipoolers[name] = inst
				poolers = append(poolers, inst)
			}
			sh.Multiorch = s.newMultiorchInstance(t, fmt.Sprintf("orch-%s-%d-%s", g.Name, g.ID, shard),
				[]string{fmt.Sprintf("%s/%s/%s", s.database, g.Name, shard)},
				&SetupConfig{
					CellName:                        s.CellName,
					RequireFailureSafeInitialCohort: s.provisionConfig.requireFailureSafeInitialCohort,
					LogLevel:                        s.provisionConfig.logLevel,
				})
			g.Shards = append(g.Shards, sh)
			shards = append(shards, sh)
		}
		groups = append(groups, g)
	}

	// Process lifetimes are the setup's, not the test's: a shared setup is
	// built inside its first test.
	var eg errgroup.Group
	for _, inst := range poolers {
		eg.Go(func() error {
			if err := inst.Pgctld.Start(s.runningCtx, t); err != nil {
				return mterrors.Wrapf(err, "start pgctld %s", inst.Name)
			}
			if err := inst.Multipooler.Start(s.runningCtx, t); err != nil {
				return mterrors.Wrapf(err, "start multipooler %s", inst.Name)
			}
			return nil
		})
	}
	require.NoError(t, eg.Wait())
	// The poolers are already starting concurrently; these waits overlap.
	for _, inst := range poolers {
		WaitForManagerReady(t, inst.Multipooler)
	}
	for _, sh := range shards {
		require.NoError(t, sh.Multiorch.Start(s.runningCtx, t), "start multiorch for %s", sh)
	}
	timeout := utils.ScaleTimeout(provisionTimeout)
	for _, sh := range shards {
		sh.WaitForServing(t, timeout)
	}
	testtiming.Record(t, fmt.Sprintf("provision %d shards", len(shards)), time.Since(start), timeout)
	t.Logf("provision: %d shards serving after %s", len(shards), time.Since(start).Round(time.Millisecond))
	return groups
}

// poolerList returns the shard's poolers ordered by name.
func (sh *ProvisionedShard) poolerList() []*MultipoolerInstance {
	names := make([]string, 0, len(sh.Multipoolers))
	for name := range sh.Multipoolers {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]*MultipoolerInstance, 0, len(names))
	for _, name := range names {
		out = append(out, sh.Multipoolers[name])
	}
	return out
}

// Primary returns the primary last observed. It fails the test if none has
// been.
func (sh *ProvisionedShard) Primary(t *testing.T) *MultipoolerInstance {
	t.Helper()
	inst, ok := sh.Multipoolers[sh.PrimaryName]
	if !ok {
		t.Fatalf("shard %s has no known primary", sh)
	}
	return inst
}

// Replicas returns every pooler other than the primary last observed, ordered
// by name.
func (sh *ProvisionedShard) Replicas() []*MultipoolerInstance {
	var out []*MultipoolerInstance
	for _, inst := range sh.poolerList() {
		if inst.Name != sh.PrimaryName {
			out = append(out, inst)
		}
	}
	return out
}

// TryFindPrimary asks every pooler of the shard for its status and records the
// one that reports itself an initialized PRIMARY. It does not fail the test,
// so it suits poll callbacks.
func (sh *ProvisionedShard) TryFindPrimary(t *testing.T) (*MultipoolerInstance, bool) {
	t.Helper()
	for _, r := range fetchPoolerStatuses(t, sh.poolerList()) {
		if r.Err == nil && r.Status.GetIsInitialized() && r.Status.GetPoolerType() == clustermetadatapb.PoolerType_PRIMARY {
			sh.PrimaryName = r.Name
			return sh.Multipoolers[r.Name], true
		}
	}
	return nil, false
}

// RefreshPrimary is TryFindPrimary that fails the test when no pooler is the
// primary.
func (sh *ProvisionedShard) RefreshPrimary(t *testing.T) *MultipoolerInstance {
	t.Helper()
	inst, ok := sh.TryFindPrimary(t)
	if !ok {
		t.Fatalf("shard %s has no primary", sh)
	}
	return inst
}

// ConnectPostgres opens a superuser connection to the named pooler's postgres
// over its Unix socket, bypassing the pooler. It is closed when the test ends.
func (sh *ProvisionedShard) ConnectPostgres(t *testing.T, name string) *sql.DB {
	t.Helper()
	inst, ok := sh.Multipoolers[name]
	require.True(t, ok, "shard %s has no pooler %s", sh, name)
	return connectPostgres(t, inst)
}

// PrimaryDB is ConnectPostgres to the primary last observed.
func (sh *ProvisionedShard) PrimaryDB(t *testing.T) *sql.DB {
	t.Helper()
	return connectPostgres(t, sh.Primary(t))
}

// connectPostgres opens a superuser connection to inst's postgres over its
// Unix socket. It is closed when the test ends.
func connectPostgres(t *testing.T, inst *MultipoolerInstance) *sql.DB {
	t.Helper()
	db, err := openPostgres(t.Context(), inst)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// openPostgres is connectPostgres for callers without a live test context,
// such as cleanup functions. The caller closes the connection.
func openPostgres(ctx context.Context, inst *MultipoolerInstance) (*sql.DB, error) {
	db, err := sql.Open("postgres", fmt.Sprintf("host=%s port=%d user=%s dbname=postgres sslmode=disable password=%s",
		filepath.Join(inst.Pgctld.PoolerDir, "pg_sockets"), inst.Pgctld.PgPort, constants.DefaultPostgresUser, TestPostgresPassword))
	if err != nil {
		return nil, mterrors.Wrapf(err, "open postgres of %s", inst.Name)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, mterrors.Wrapf(err, "connect to postgres of %s", inst.Name)
	}
	return db, nil
}

// findPrimaryPostgres returns a superuser connection to the postgres of the
// shard's primary, and the primary's name. It asks each pooler's postgres
// whether it is in recovery instead of asking the poolers, so it works in a
// t.Cleanup function, after t.Context is cancelled, and does not trust
// PrimaryName. It polls until exactly one postgres is out of recovery or ctx
// ends. The caller closes the connection.
func (sh *ProvisionedShard) findPrimaryPostgres(ctx context.Context) (*sql.DB, string, error) {
	for {
		var primaries []string
		var primaryDB *sql.DB
		for _, inst := range sh.poolerList() {
			db, ok := openIfPrimary(ctx, inst)
			if !ok {
				continue
			}
			primaries = append(primaries, inst.Name)
			if primaryDB != nil {
				_ = primaryDB.Close()
			}
			primaryDB = db
		}
		if len(primaries) == 1 {
			return primaryDB, primaries[0], nil
		}
		if primaryDB != nil {
			_ = primaryDB.Close()
		}
		select {
		case <-ctx.Done():
			return nil, "", mterrors.Wrapf(ctx.Err(), "shard %s has %d postgres instances out of recovery %v, want 1", sh, len(primaries), primaries)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// openIfPrimary returns a connection to inst's postgres when it answers and is
// out of recovery. A postgres that is down or restarting is not the primary.
func openIfPrimary(ctx context.Context, inst *MultipoolerInstance) (*sql.DB, bool) {
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	db, err := openPostgres(probeCtx, inst)
	if err != nil {
		return nil, false
	}
	var inRecovery bool
	if err := db.QueryRowContext(probeCtx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil || inRecovery {
		_ = db.Close()
		return nil, false
	}
	return db, true
}

// KillPostgres sends SIGKILL to the named pooler's postgres, as
// ShardSetup.KillPostgres does on the catalog shard.
func (sh *ProvisionedShard) KillPostgres(t *testing.T, name string) {
	t.Helper()
	inst, ok := sh.Multipoolers[name]
	require.True(t, ok, "shard %s has no pooler %s", sh, name)
	killPostgres(t, inst)
}

// WaitForNewPrimary waits until a pooler other than oldPrimary is the shard's
// primary, records it, and returns its name.
func (sh *ProvisionedShard) WaitForNewPrimary(t *testing.T, oldPrimary string, timeout time.Duration) string {
	t.Helper()
	start := time.Now()
	name := EventuallyPoolersCondition(t, sh.poolerList(), timeout, time.Second,
		func(statuses []PoolerStatusResult) (string, bool, string) {
			for _, r := range statuses {
				if r.Name == oldPrimary || r.Err != nil {
					continue
				}
				if r.Status.GetIsInitialized() && r.Status.GetPoolerType() == clustermetadatapb.PoolerType_PRIMARY && r.Status.GetPostgresReady() {
					return r.Name, true, ""
				}
			}
			return "", false, fmt.Sprintf("shard %s has no new primary yet (old primary: %s)", sh, oldPrimary)
		}, "shard %s elected no new primary within %s", sh, timeout)
	testtiming.Record(t, "failover: "+sh.String(), time.Since(start), utils.ScaleTimeout(timeout))
	sh.PrimaryName = name
	return name
}

// WaitForServing waits until the shard is in its clean state (see
// checkServing) and records its primary.
func (sh *ProvisionedShard) WaitForServing(t *testing.T, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		primary, err := sh.checkServing(ctx)
		cancel()
		if err == nil {
			sh.PrimaryName = primary
			t.Logf("shard %s serving, primary %s", sh, primary)
			return
		}
		if lastErr == nil || err.Error() != lastErr.Error() {
			t.Logf("shard %s not serving yet: %v", sh, err)
		}
		lastErr = err
		if time.Now().After(deadline) {
			t.Fatalf("shard %s did not serve within %s: %v", sh, timeout, lastErr)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// WaitForQuorumCommitAfter waits until every pooler of the shard reports a
// quorum commit time later than since: the primary from its own heartbeat
// writer, each replica from the heartbeat row it replicated.
//
// Call it between restarting the primary's pooler and starting the shard's
// multiorch. The heartbeat writer stops with the pooler, so the shard's quorum
// commit time is as old as the outage, and a restarted writer reports a new
// one only on its second write. A multiorch that sees a quorum commit time
// older than its staleness threshold replaces the leader, although the leader
// is healthy.
func (sh *ProvisionedShard) WaitForQuorumCommitAfter(t *testing.T, since time.Time, timeout time.Duration) {
	t.Helper()
	EventuallyPoolersCondition(t, sh.poolerList(), timeout, 500*time.Millisecond,
		func(statuses []PoolerStatusResult) (struct{}, bool, string) {
			for _, r := range statuses {
				if r.Err != nil {
					return struct{}{}, false, fmt.Sprintf("shard %s pooler %s: status: %v", sh, r.Name, r.Err)
				}
				ts := r.Status.GetPrimaryStatus().GetQuorumCommitTs()
				if r.Status.GetPoolerType() != clustermetadatapb.PoolerType_PRIMARY {
					ts = r.Status.GetReplicationStatus().GetQuorumCommitTs()
				}
				if ts == nil {
					return struct{}{}, false, fmt.Sprintf("shard %s pooler %s reports no quorum commit time yet", sh, r.Name)
				}
				if !ts.AsTime().After(since) {
					return struct{}{}, false, fmt.Sprintf("shard %s pooler %s reports quorum commit time %s, want one after %s",
						sh, r.Name, ts.AsTime().Format(time.RFC3339Nano), since.UTC().Format(time.RFC3339Nano))
				}
			}
			return struct{}{}, true, ""
		}, "shard %s reported no quorum commit after %v within %s", sh, since, timeout)
}

// WaitForReplicasCaughtUp waits until every replica has replayed the primary's
// WAL up to its current position, so a read on a replica sees what the
// primary committed before the call.
func (sh *ProvisionedShard) WaitForReplicasCaughtUp(t *testing.T) {
	t.Helper()
	var lsn string
	require.NoError(t, sh.PrimaryDB(t).QueryRowContext(t.Context(), "SELECT pg_current_wal_lsn()::text").Scan(&lsn))
	for _, inst := range sh.Replicas() {
		db := connectPostgres(t, inst)
		require.Eventually(t, func() bool {
			var caughtUp bool
			err := db.QueryRowContext(t.Context(), "SELECT coalesce(pg_last_wal_replay_lsn() >= $1::pg_lsn, false)", lsn).Scan(&caughtUp)
			return err == nil && caughtUp
		}, utils.ScaleTimeout(30*time.Second), 100*time.Millisecond, "replica %s of %s never replayed up to %s", inst.Name, sh, lsn)
	}
}

// Contains reports whether the routing identifier id falls in the shard's
// key range: start <= id < end, bytewise, with an empty bound unbounded.
func (sh *ProvisionedShard) Contains(id []byte) bool {
	start, end := sh.KeyRange.GetStart(), sh.KeyRange.GetEnd()
	return bytes.Compare(start, id) <= 0 && (len(end) == 0 || bytes.Compare(id, end) < 0)
}

// poolerState is what checkServing reads from one pooler.
type poolerState struct {
	status       *multipoolermanagerdatapb.Status
	inRecovery   string
	replayPaused string
}

// readPoolerState reads inst's manager status and its postgres's recovery
// state.
func readPoolerState(ctx context.Context, inst *MultipoolerInstance) (*poolerState, error) {
	client, err := NewMultipoolerClient(inst.Multipooler.GrpcPort)
	if err != nil {
		return nil, mterrors.Wrapf(err, "%s: connect", inst.Name)
	}
	defer client.Close()
	resp, err := client.Manager.Status(ctx, &multipoolermanagerdatapb.StatusRequest{})
	if err != nil {
		return nil, mterrors.Wrapf(err, "%s: status", inst.Name)
	}
	st := &poolerState{status: resp.GetStatus()}
	if st.inRecovery, err = QueryStringValue(ctx, client.Pooler, "SELECT pg_is_in_recovery()"); err != nil {
		return nil, mterrors.Wrapf(err, "%s: pg_is_in_recovery", inst.Name)
	}
	if st.inRecovery == "t" {
		if st.replayPaused, err = QueryStringValue(ctx, client.Pooler, "SELECT pg_is_wal_replay_paused()"); err != nil {
			return nil, mterrors.Wrapf(err, "%s: pg_is_wal_replay_paused", inst.Name)
		}
	}
	return st, nil
}

// checkServing returns the shard's primary when the shard is in its clean
// state: exactly one pooler is an initialized PRIMARY out of recovery, and
// every other pooler is a REPLICA in recovery, with WAL replay running, that
// the primary reports as a connected follower.
func (sh *ProvisionedShard) checkServing(ctx context.Context) (string, error) {
	states := map[string]*poolerState{}
	var primaries []string
	for _, inst := range sh.poolerList() {
		st, err := readPoolerState(ctx, inst)
		if err != nil {
			return "", mterrors.Wrapf(err, "shard %s", sh)
		}
		states[inst.Name] = st
		if st.status.GetIsInitialized() && st.status.GetPoolerType() == clustermetadatapb.PoolerType_PRIMARY {
			primaries = append(primaries, inst.Name)
		}
	}
	if len(primaries) != 1 {
		return "", mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "shard %s has %d primaries %v, want 1", sh, len(primaries), primaries)
	}
	primary := primaries[0]
	pst := states[primary]
	if pst.inRecovery != "f" || !pst.status.GetPostgresReady() {
		return "", mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "shard %s primary %s: pg_is_in_recovery=%s postgres_ready=%v",
			sh, primary, pst.inRecovery, pst.status.GetPostgresReady())
	}
	followers := map[string]bool{}
	for _, id := range pst.status.GetPrimaryStatus().GetConnectedFollowers() {
		followers[id.GetName()] = true
	}
	for name, st := range states {
		if name == primary {
			continue
		}
		switch {
		case st.status.GetPoolerType() != clustermetadatapb.PoolerType_REPLICA:
			return "", mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "shard %s pooler %s is %s, want REPLICA", sh, name, st.status.GetPoolerType())
		case st.inRecovery != "t":
			return "", mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "shard %s replica %s: pg_is_in_recovery=%s", sh, name, st.inRecovery)
		case st.replayPaused != "f":
			return "", mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "shard %s replica %s: pg_is_wal_replay_paused=%s", sh, name, st.replayPaused)
		case !followers[name]:
			return "", mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "shard %s replica %s is not a connected follower of %s", sh, name, primary)
		}
	}
	return primary, nil
}

// validateCleanState checks the shard's clean state: its multiorch is running
// and the shard serves (checkServing). It records the primary, which may have
// changed since the last test: multiorch is free to fail the shard over.
func (sh *ProvisionedShard) validateCleanState(ctx context.Context) error {
	if sh.Multiorch == nil || !sh.Multiorch.IsRunningOrZombie() {
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "multiorch of shard %s is not running (a provisioned shard's multiorch runs for the life of the setup)", sh)
	}
	primary, err := sh.checkServing(ctx)
	if err != nil {
		return err
	}
	sh.PrimaryName = primary
	return nil
}

// resetToCleanState restarts the shard's multiorch if it is not running and
// resumes WAL replay on every pooler that is not the primary. Multiorch repairs
// anything else.
func (sh *ProvisionedShard) resetToCleanState(ctx context.Context, t *testing.T, runningCtx context.Context) {
	t.Helper()
	if sh.Multiorch != nil && !sh.Multiorch.IsRunningOrZombie() {
		if err := sh.Multiorch.Start(runningCtx, t); err != nil {
			t.Logf("Reset: failed to restart multiorch of %s: %v", sh, err)
		} else {
			t.Logf("Reset: restarted multiorch of %s", sh)
		}
	}
	sh.TryFindPrimary(t)
	for _, inst := range sh.Replicas() {
		client, err := NewMultipoolerClient(inst.Multipooler.GrpcPort)
		if err != nil {
			t.Logf("Reset: failed to connect to %s: %v", inst.Name, err)
			continue
		}
		_, _ = client.Pooler.ExecuteQuery(ctx, "SELECT pg_wal_replay_resume()", 0)
		client.Close()
	}
}
