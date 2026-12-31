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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
)

const routingTestDatabase = "db1"

// newRoutingTestManager returns a manager of routingTestDatabase's shard
// tableGroup/shard whose role is PRIMARY, with postgres out of recovery, when
// primary is set, and its mock query service.
func newRoutingTestManager(t *testing.T, tableGroup, shard string, primary bool) (*MultipoolerManager, *mock.QueryService) {
	t.Helper()
	pm, m := newTestManagerWithMock(t, tableGroup, shard)
	pm.record = newRecordFromProto(&clustermetadatapb.Multipooler{
		Id:       pm.serviceID,
		ShardRef: &clustermetadatapb.ShardRef{Database: routingTestDatabase, TableGroup: tableGroup, Shard: shard},
	})
	pm.stateManager = NewStateManager(pm.logger, pm.record, selfLeaderConsensusStatus)
	inRecovery := "t"
	if primary {
		pm.stateManager.pgMode = pgmode.Primary
		inRecovery = "f"
	}
	m.AddQueryPattern("^SELECT pg_is_in_recovery\\(\\)$", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{inRecovery}}))
	return pm, m
}

func TestCheckCatalogCaller(t *testing.T) {
	tests := []struct {
		name       string
		tableGroup string
		primary    bool
		// demoting leaves the routing role PRIMARY with postgres in recovery,
		// as while a demotion is under way.
		demoting bool
		database string
		code     mtrpcpb.Code
	}{
		{name: "catalog primary", tableGroup: constants.DefaultTableGroup, primary: true, database: routingTestDatabase},
		{name: "no database", tableGroup: constants.DefaultTableGroup, primary: true, code: mtrpcpb.Code_INVALID_ARGUMENT},
		{name: "another database", tableGroup: constants.DefaultTableGroup, primary: true, database: "db2", code: mtrpcpb.Code_INVALID_ARGUMENT},
		{name: "catalog standby", tableGroup: constants.DefaultTableGroup, database: routingTestDatabase, code: mtrpcpb.Code_UNAVAILABLE},
		{name: "primary of another tablegroup", tableGroup: "tg1", primary: true, database: routingTestDatabase, code: mtrpcpb.Code_UNAVAILABLE},
		{name: "catalog primary being demoted", tableGroup: constants.DefaultTableGroup, primary: true, demoting: true, database: routingTestDatabase, code: mtrpcpb.Code_UNAVAILABLE},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pm, m := newRoutingTestManager(t, tt.tableGroup, constants.DefaultShard, tt.primary)
			if tt.demoting {
				m.PrependQueryPatternOnce("^SELECT pg_is_in_recovery\\(\\)$", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"t"}}))
			}
			err := pm.checkCatalogCaller(context.Background(), tt.database)
			if tt.code == mtrpcpb.Code_OK {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Equal(t, tt.code, mterrors.Code(err), "error: %v", err)
		})
	}
}

// A pooler whose routing role is still PRIMARY but whose postgres is already
// in recovery, as during a demotion, answers UNAVAILABLE, like any other
// pooler that is not the catalog primary, so the caller retries on the new
// primary rather than treating it as a refused change. catalogStore.write answers
// the same if the demotion lands after this check (TestWriteCatalog).
func TestFenceRPCs_DemotedMidRequestIsUnavailable(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expect("SELECT pg_is_in_recovery", []string{"pg_is_in_recovery"}, [][]any{{"t"}})

	_, err := env.pm.UnfenceScopes(t.Context(), &multipoolermanagerdatapb.UnfenceScopesRequest{
		Database: testTableGroupDB, OperationId: importOp,
		Scopes: []*multipoolermanagerdatapb.FenceScopeSpec{{Tablegroup: "commerce"}}, ExpectedRoutingVersion: 5,
	})
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err), "error: %v", err)
	assert.Equal(t, []string{"SELECT pg_is_in_recovery()"}, env.queries, "refused before anything is locked")
}
