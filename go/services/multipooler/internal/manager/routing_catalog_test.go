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

package manager

import (
	"context"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

const (
	importOp = "11111111-1111-1111-1111-111111111111"
	otherOp  = "22222222-2222-2222-2222-222222222222"
)

// Tablegroup and shard ids of testRoutingCatalog.
const (
	tgDefault  = 1
	tgSrc      = 2
	tgCommerce = 3
	tgOrders   = 4

	shardDefault  = 1  // default 0-inf, active
	shardSrc      = 2  // srctg 0-inf, active
	shardC0080    = 11 // commerce 0-80, active
	shardC80Inf   = 12 // commerce 80-inf, active
	shardC0040    = 13 // commerce 0-40, preparing
	shardC4080    = 14 // commerce 40-80, preparing
	shardOrders   = 41 // orders 0-inf, active
	shardO0080    = 42 // orders 0-80, preparing
	shardO80Inf   = 43 // orders 80-inf, preparing
	testRoutingV0 = 5
)

// testRoutingCatalog is a catalog with no fences: the default tablegroup,
// srctg, commerce (two active shards and a split of the first in preparation)
// and orders (one active shard and a split in preparation). operation is
// unfinished.
func testRoutingCatalog() *routingCatalog {
	cat := &routingCatalog{
		routingVersion: testRoutingV0,
		tablegroups: map[int64]*catalogTablegroup{
			tgDefault:  {id: tgDefault, name: "default", state: "active"},
			tgSrc:      {id: tgSrc, name: "srctg", state: "active"},
			tgCommerce: {id: tgCommerce, name: "commerce", state: "active"},
			tgOrders:   {id: tgOrders, name: "orders", state: "active"},
		},
		shards:    map[int64]*catalogShard{},
		operation: &routingOperation{state: "preparing"},
	}
	for _, s := range []*catalogShard{
		{id: shardDefault, tablegroupID: tgDefault, name: "0-inf", state: "active"},
		{id: shardSrc, tablegroupID: tgSrc, name: "0-inf", state: "active"},
		{id: shardC0080, tablegroupID: tgCommerce, name: "0-80", state: "active"},
		{id: shardC80Inf, tablegroupID: tgCommerce, name: "80-inf", state: "active"},
		{id: shardC0040, tablegroupID: tgCommerce, name: "0-40", state: "preparing"},
		{id: shardC4080, tablegroupID: tgCommerce, name: "40-80", state: "preparing"},
		{id: shardOrders, tablegroupID: tgOrders, name: "0-inf", state: "active"},
		{id: shardO0080, tablegroupID: tgOrders, name: "0-80", state: "preparing"},
		{id: shardO80Inf, tablegroupID: tgOrders, name: "80-inf", state: "preparing"},
	} {
		kr, err := keyrange.ParseShardName(s.name)
		if err != nil {
			panic(err)
		}
		s.keyRange = kr
		cat.shards[s.id] = s
	}
	return cat
}

// fenceRow is a stored fence of op, whose operation is unfinished, on shard
// (0 for the whole tablegroup) of tablegroup.
func fenceRow(id int64, op string, tablegroup, shard int64, state string) catalogFence {
	return catalogFence{
		fenceID: id, operationID: op, scope: fenceScope{tablegroupID: tablegroup, shardID: shard},
		state: state, version: testRoutingV0,
	}
}

func requireRoutingCode(t *testing.T, err error, code mtrpcpb.Code, contains string) {
	t.Helper()
	require.Error(t, err)
	assert.Equal(t, code, mterrors.Code(err), "error: %v", err)
	assert.Contains(t, err.Error(), contains)
}

// fakeRoutingTx answers the routing catalog's reads from canned results and
// records every statement with its arguments.
type fakeRoutingTx struct {
	results map[string]*sqltypes.Result
	calls   []fakeRoutingCall
	// insertedFences counts insertFenceSQL calls, each of which returns fence
	// id 500 plus its count.
	insertedFences int64
}

type fakeRoutingCall struct {
	sql  string
	args []any
}

func (f *fakeRoutingTx) Query(ctx context.Context, sql string) (*sqltypes.Result, error) {
	return f.QueryArgs(ctx, sql)
}

func (f *fakeRoutingTx) QueryArgs(_ context.Context, sql string, args ...any) (*sqltypes.Result, error) {
	f.calls = append(f.calls, fakeRoutingCall{sql: sql, args: args})
	if sql == insertFenceSQL {
		f.insertedFences++
		return mock.MakeQueryResult([]string{"fence_id"}, [][]any{{500 + f.insertedFences}}), nil
	}
	if r, ok := f.results[sql]; ok {
		return r, nil
	}
	return mock.MakeQueryResult(nil, nil), nil
}

func (f *fakeRoutingTx) Commit(context.Context) error   { return nil }
func (f *fakeRoutingTx) Rollback(context.Context) error { return nil }

// writes returns the recorded statements after the catalog reads.
func (f *fakeRoutingTx) writes() []fakeRoutingCall {
	var out []fakeRoutingCall
	for _, c := range f.calls {
		switch c.sql {
		case selectTablegroupsSQL, selectShardsSQL, selectOperationSQL, selectFencesSQL, selectFenceAcksSQL, selectShardPrimariesSQL,
			snapshotTableGroupsQuery, snapshotShardsQuery, snapshotTablesQuery, snapshotShardIndicesQuery,
			snapshotShardKeysQuery, snapshotShardKeyColumnsQuery:
			continue
		}
		out = append(out, c)
	}
	return out
}

// testRoutingCurrent is the catalog versions the fence write tests write at,
// as writeCatalog would pass them.
var testRoutingCurrent = catalogVersions{routingVersion: 5, planEpoch: 2}

// newFakeRoutingTx returns the catalog reads of a catalog with the default
// tablegroup, srctg and a two-shard commerce, and the import operation with
// FENCED fences on all three tablegroups.
func newFakeRoutingTx() *fakeRoutingTx {
	return &fakeRoutingTx{results: routingCatalogResults()}
}

// routingCatalogResults returns newFakeRoutingTx's canned results, keyed by
// the query that reads them.
func routingCatalogResults() map[string]*sqltypes.Result {
	return map[string]*sqltypes.Result{
		selectTablegroupsSQL: mock.MakeQueryResult([]string{"tablegroup_id", "name", "state"}, [][]any{
			{1, "default", "active"}, {2, "srctg", "active"}, {3, "commerce", "active"},
		}),
		selectShardsSQL: mock.MakeQueryResult([]string{"shard_id", "tablegroup_id", "shard_name", "state"}, [][]any{
			{1, 1, "0-inf", "active"},
			{2, 2, "0-inf", "active"},
			{11, 3, "0-80", "active"},
			{12, 3, "80-inf", "active"},
		}),
		// The same layout, as loadRoutingSnapshot reads it.
		snapshotTableGroupsQuery: mock.MakeQueryResult([]string{"tablegroup_id", "name", "state"}, [][]any{
			{1, "default", "active"}, {2, "srctg", "active"}, {3, "commerce", "active"},
		}),
		snapshotShardsQuery: mock.MakeQueryResult([]string{"shard_id", "tablegroup_id", "shard_name", "range_start", "range_end", "state"}, [][]any{
			{1, 1, "0-inf", "", "", "active"},
			{2, 2, "0-inf", "", "", "active"},
			{11, 3, "0-80", "", "80", "active"},
			{12, 3, "80-inf", "80", "", "active"},
		}),
		selectOperationSQL: mock.MakeQueryResult([]string{"state"}, [][]any{{"preparing"}}),
		selectFencesSQL: fenceResult(
			[]any{100, importOp, 1, nil, fenceStateFenced, 5},
			[]any{101, importOp, 2, nil, fenceStateFenced, 5},
			[]any{102, importOp, 3, nil, fenceStateFenced, 5},
		),
	}
}

// fenceResult is selectFencesSQL's result with the given rows.
func fenceResult(rows ...[]any) *sqltypes.Result {
	return mock.MakeQueryResult([]string{
		"fence_id", "operation_id", "tablegroup_id", "shard_id", "state", "version",
	}, rows)
}

// expectCatalogWrite registers writeCatalog's catalog primary check, the
// catalog_state lock at testRoutingCurrent, the routing catalog's reads
// answered from results, the fence writes, the snapshot reads writeCatalog
// validates the write with, and COMMIT, all recorded in env.queries.
func (env *tableGroupTestEnv) expectCatalogWrite(results map[string]*sqltypes.Result) {
	env.expectPrimary()
	env.expect("FROM multigres.catalog_state FOR UPDATE", []string{"routing_version", "plan_epoch"},
		[][]any{{testRoutingCurrent.routingVersion, testRoutingCurrent.planEpoch}})
	for sql, res := range results {
		env.qs.AddQueryPatternWithArgsCallback("^"+regexp.QuoteMeta(sql)+"$", res, func(q string, args []any) {
			env.queries = append(env.queries, q)
			env.args = append(env.args, args)
		})
	}
	env.expect("^"+regexp.QuoteMeta(insertFenceSQL)+"$", []string{"fence_id"}, [][]any{{int64(500)}})
	env.expect("^"+regexp.QuoteMeta(markFenceFencedSQL)+"$", nil, nil)
	env.expect("^"+regexp.QuoteMeta(deleteFenceSQL)+"$", nil, nil)
	env.expect("^"+regexp.QuoteMeta(snapshotTableGroupsQuery)+"$", []string{"tablegroup_id", "name", "state"}, [][]any{
		{int64(1), "default", "active"}, {int64(2), "srctg", "active"}, {int64(3), "commerce", "active"},
	})
	env.expect("^"+regexp.QuoteMeta(snapshotShardsQuery)+"$", []string{"shard_id", "tablegroup_id", "shard_name", "range_start", "range_end", "state"}, [][]any{
		{int64(1), int64(1), "0-inf", "", "", "active"},
		{int64(2), int64(2), "0-inf", "", "", "active"},
		{int64(11), int64(3), "0-80", "", "80", "active"},
		{int64(12), int64(3), "80-inf", "80", "", "active"},
	})
	for _, q := range []string{snapshotTablesQuery, snapshotShardIndicesQuery, snapshotShardKeysQuery, snapshotShardKeyColumnsQuery} {
		env.expect("^"+regexp.QuoteMeta(q)+"$", nil, nil)
	}
	env.expectCommit()
}

func TestLoadRoutingCatalog(t *testing.T) {
	tx := newFakeRoutingTx()
	cat, err := loadRoutingCatalog(context.Background(), tx, testRoutingCurrent, importOp)
	require.NoError(t, err)

	for _, c := range tx.calls {
		assert.NotContains(t, c.sql, "catalog_state", "writeCatalog owns the catalog_state lock and versions")
	}
	assert.Equal(t, int64(5), cat.routingVersion)
	assert.Equal(t, "srctg", cat.tablegroups[2].name)
	assert.Equal(t, "0-80", keyrange.ShardName(cat.shards[11].keyRange))
	assert.Equal(t, "80-inf", keyrange.ShardName(cat.shards[12].keyRange))
	assert.Equal(t, &routingOperation{state: "preparing"}, cat.operation)
	assert.Len(t, cat.fences, 3)
}

func TestLoadRoutingCatalog_RejectsANonCanonicalShardName(t *testing.T) {
	tx := newFakeRoutingTx()
	tx.results[selectShardsSQL] = mock.MakeQueryResult([]string{"shard_id", "tablegroup_id", "shard_name", "state"}, [][]any{
		{11, 3, "00-80", "active"},
	})
	_, err := loadRoutingCatalog(context.Background(), tx, testRoutingCurrent, importOp)
	require.ErrorContains(t, err, "shard 11 has an invalid name")
}

// An operation id that is not a uuid never reaches the ::uuid cast.
func TestLoadRoutingCatalog_InvalidOperationID(t *testing.T) {
	tx := newFakeRoutingTx()
	cat, err := loadRoutingCatalog(context.Background(), tx, testRoutingCurrent, "nope")
	require.NoError(t, err)
	assert.Nil(t, cat.operation)
	for _, c := range tx.calls {
		assert.NotEqual(t, selectOperationSQL, c.sql)
	}
}

func TestCheckOperationID(t *testing.T) {
	require.NoError(t, checkOperationID(importOp))
	requireRoutingCode(t, checkOperationID("nope"), mtrpcpb.Code_INVALID_ARGUMENT, `invalid operation id "nope"`)
}
