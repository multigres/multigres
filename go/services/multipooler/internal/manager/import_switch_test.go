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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// switchResults returns the reads of a switch of importOp, which imports
// from srctg (catalog id 2) into default (catalog id 1), FENCED on both by
// shardingCatalogResults (fences 100 and 101). homeID is the stored home, 0
// for default; nameOf is the name the home's id reads as.
func switchResults(homeID int64, nameOf string) map[string]*sqltypes.Result {
	r := shardingCatalogResults()
	r[selectImportOperationSourceSQL] = importOperationResult(importOperationKind, importStatePreparing)
	r[selectTableGroupIDSQL] = mock.MakeQueryResult([]string{"tablegroup_id"}, [][]any{{1}})
	r[snapshotHomeQuery] = mock.MakeQueryResult([]string{"home_tablegroup_id"}, [][]any{{homeID}})
	r[selectOperationFenceStateSQL] = mock.MakeQueryResult([]string{"state"}, [][]any{{fenceStateFenced}})
	r[moveTableGroupMembersSQL] = mock.MakeQueryResult([]string{"?column?"}, [][]any{{1}})
	r[selectTableGroupNameSQL] = mock.MakeQueryResult([]string{"name"}, [][]any{{nameOf}})
	r[setHomeTableGroupSQL] = mock.MakeQueryResult([]string{"?column?"}, [][]any{{1}})
	return r
}

// callsOf returns the arguments of each call tx made with sql.
func callsOf(tx *fakeCatalogTx, sql string) [][]any {
	var out [][]any
	for _, c := range tx.calls {
		if c.sql == sql {
			out = append(out, c.args)
		}
	}
	return out
}

func TestSwitchImportHome(t *testing.T) {
	t.Run("to the target", func(t *testing.T) {
		tx := &fakeCatalogTx{results: switchResults(2, "default")}
		change, _, err := switchImportHome(context.Background(), tx, testRoutingCurrent, 6, importOp, migration.ImportSideTarget, []string{"public.orders"})
		require.NoError(t, err)
		assert.Equal(t, catalogInvalidatesPlans, change)
		assert.Equal(t, [][]any{{importOp, int64(2)}}, callsOf(tx, selectOperationFenceStateSQL), "the source must be FENCED")
		assert.Equal(t, [][]any{{int64(100)}}, callsOf(tx, deleteFenceSQL), "the target's fence is lifted")
		assert.Equal(t, [][]any{{[]string{"public"}, []string{"orders"}, int64(2), int64(1)}}, callsOf(tx, moveTableGroupMembersSQL),
			"the tables move from the source to default")
		assert.Equal(t, [][]any{{int64(0)}}, callsOf(tx, setHomeTableGroupSQL), "default is the home")
	})
	t.Run("back to the source", func(t *testing.T) {
		tx := &fakeCatalogTx{results: switchResults(0, "srctg")}
		_, _, err := switchImportHome(context.Background(), tx, testRoutingCurrent, 6, importOp, migration.ImportSideSource, []string{"public.orders"})
		require.NoError(t, err)
		assert.Equal(t, [][]any{{importOp, int64(1)}}, callsOf(tx, selectOperationFenceStateSQL), "default must be FENCED")
		assert.Equal(t, [][]any{{int64(101)}}, callsOf(tx, deleteFenceSQL), "the source's fence is lifted")
		assert.Equal(t, [][]any{{[]string{"public"}, []string{"orders"}, int64(1), int64(2)}}, callsOf(tx, moveTableGroupMembersSQL))
		assert.Equal(t, [][]any{{int64(2)}}, callsOf(tx, setHomeTableGroupSQL), "the source is the home again")
	})
}

func TestSwitchImportHome_Refused(t *testing.T) {
	tests := []struct {
		name     string
		mutate   func(map[string]*sqltypes.Result)
		contains string
	}{
		{
			name: "the other side is not the home",
			mutate: func(r map[string]*sqltypes.Result) {
				r[snapshotHomeQuery] = mock.MakeQueryResult([]string{"home_tablegroup_id"}, [][]any{{0}})
			},
			contains: `"srctg" is not the home tablegroup`,
		},
		{
			name: "the other side is not fenced",
			mutate: func(r map[string]*sqltypes.Result) {
				r[selectOperationFenceStateSQL] = mock.MakeQueryResult([]string{"state"}, nil)
			},
			contains: `"srctg" is not FENCED by it`,
		},
		{
			name: "a table is not on the other side",
			mutate: func(r map[string]*sqltypes.Result) {
				r[moveTableGroupMembersSQL] = mock.MakeQueryResult([]string{"?column?"}, nil)
			},
			contains: `0 of the import's 1 tables are members of "srctg"`,
		},
		{
			name: "the import is finished",
			mutate: func(r map[string]*sqltypes.Result) {
				r[selectImportOperationSourceSQL] = importOperationResult(importOperationKind, opStateFailed)
			},
			contains: "can no longer switch",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := switchResults(2, "default")
			tt.mutate(r)
			tx := &fakeCatalogTx{results: r}
			_, _, err := switchImportHome(context.Background(), tx, testRoutingCurrent, 6, importOp, migration.ImportSideTarget, []string{"public.orders"})
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err), "error: %v", err)
			assert.Contains(t, err.Error(), tt.contains)
			assert.Empty(t, callsOf(tx, setHomeTableGroupSQL), "the home does not move")
		})
	}
}

func TestCompleteImportOperation(t *testing.T) {
	t.Run("switched", func(t *testing.T) {
		tx := &fakeCatalogTx{results: switchResults(0, "default")}
		change, _, err := completeImportOperation(context.Background(), tx, testRoutingCurrent, 6, importOp)
		require.NoError(t, err)
		assert.Equal(t, catalogRoutingChange, change)
		assert.Equal(t, [][]any{{int64(101)}}, callsOf(tx, deleteFenceSQL), "the source's fence is lifted")
		assert.Equal(t, [][]any{{importOp}}, callsOf(tx, deleteOperationFencesSQL))
		assert.Equal(t, [][]any{{importOp, opStateDone}}, callsOf(tx, completeImportOperationSQL), "the operation ends done")
		assert.Empty(t, callsOf(tx, setHomeTableGroupSQL), "default stays the home")
		assert.Empty(t, callsOf(tx, moveTableGroupMembersSQL), "the tables stay in default")
	})
	t.Run("not switched", func(t *testing.T) {
		tx := &fakeCatalogTx{results: switchResults(2, "default")}
		_, _, err := completeImportOperation(context.Background(), tx, testRoutingCurrent, 6, importOp)
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
		assert.Contains(t, err.Error(), "has not switched to its target")
		assert.Empty(t, callsOf(tx, completeImportOperationSQL))
	})
	t.Run("already done", func(t *testing.T) {
		r := switchResults(0, "default")
		r[selectImportOperationSourceSQL] = importOperationResult(importOperationKind, opStateDone)
		tx := &fakeCatalogTx{results: r}
		change, _, err := completeImportOperation(context.Background(), tx, testRoutingCurrent, 6, importOp)
		require.NoError(t, err, "a retry completes")
		assert.Equal(t, catalogNoSnapshotChange, change)
		assert.Empty(t, callsOf(tx, completeImportOperationSQL))
	})
	t.Run("cancelled", func(t *testing.T) {
		r := switchResults(0, "default")
		r[selectImportOperationSourceSQL] = importOperationResult(importOperationKind, opStateFailed)
		tx := &fakeCatalogTx{results: r}
		_, _, err := completeImportOperation(context.Background(), tx, testRoutingCurrent, 6, importOp)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "was cancelled")
	})
}

// Fencing and lifting the source's fence act on the tablegroup this read
// names, so it is refused until the cohort holds what it saw.
func TestImportSideTableGroup_AnswersOnlyWithDurableState(t *testing.T) {
	st := newCatalogStoreTest(t)
	st.env.expect("^"+regexp.QuoteMeta(selectImportOperationSourceSQL)+"$",
		[]string{"kind", "state", "tablegroup_id", "name"}, [][]any{{importOperationKind, importStatePreparing, int64(7), "legacy"}})
	st.set("0/100", "0/50")

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := st.env.pm.importSideTableGroup(ctx, testOpID, migration.ImportSideSource)
	require.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err), "%v", err)

	st.set("0/100", "0/100")
	name, err := st.env.pm.importSideTableGroup(t.Context(), testOpID, migration.ImportSideSource)
	require.NoError(t, err)
	require.Equal(t, "legacy", name)
}
