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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerservicepb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/tools/pgutil"
)

func requireMetadataCode(t *testing.T, want mtrpcpb.Code, err error) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, want, mterrors.Code(err), "%v", err)
}

func newMetadataManager(t *testing.T, poolerType clustermetadatapb.PoolerType, tablegroup string) *MultipoolerManager {
	t.Helper()
	initial := newTestMultipooler(poolerType, clustermetadatapb.PoolerServingStatus_SERVING)
	initial.ShardRef = &clustermetadatapb.ShardRef{Database: "db", TableGroup: tablegroup, Shard: constants.DefaultShard}
	cfg := &Config{}
	if tablegroup != constants.DefaultTableGroup {
		// A pooler of another tablegroup is an unmanaged one.
		initial.LeadershipMode = clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_UNMANAGED
		cfg.ExternalBackend = &ExternalBackend{Host: "db.example.com", Port: 5432, Database: "db"}
	}
	pm, err := NewMultipoolerManager(newTestLogger(), initial, cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		pm.cancel()
		pm.shutdownCancel()
	})
	return pm
}

// TestTableGroupConnectionIsAnsweredFromTheCatalog: what the default primary answers is the
// connection of a foreign tablegroup, or that the tablegroup is managed, as the catalog says.
func TestTableGroupConnectionIsAnsweredFromTheCatalog(t *testing.T) {
	const conninfo = `{"host":["h"],"port":[5432],"dbname":"db","user":"u","password":"pw","sslmode":"prefer"}`
	answer := func(t *testing.T, row *sqltypes.Result, readErr error) (*multipoolerservicepb.GetBackingConnectionResponse, error) {
		// The answer is given only by the catalog primary, once it is durable.
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		pm, qs := env.pm, env.qs
		if readErr != nil {
			qs.AddQueryPatternWithError(tableGroupConnectionQuery, readErr)
		} else {
			qs.AddQueryPattern(tableGroupConnectionQuery, row)
		}
		return pm.tableGroupConnection(t.Context(), 7)
	}

	t.Run("a foreign tablegroup", func(t *testing.T) {
		resp, err := answer(t, tableGroupRow(tableGroupStateActive, "src", conninfo), nil)
		require.NoError(t, err)
		require.Equal(t, "src", resp.GetConnection().GetName())
		require.Equal(t, []string{"h"}, resp.GetConnection().GetHosts())
		require.False(t, resp.GetManaged())
	})
	t.Run("a managed tablegroup has no connection", func(t *testing.T) {
		resp, err := answer(t, tableGroupRow(tableGroupStateActive, "", ""), nil)
		require.NoError(t, err)
		require.True(t, resp.GetManaged())
		require.Nil(t, resp.GetConnection())
	})
	t.Run("a tablegroup that does not exist", func(t *testing.T) {
		_, err := answer(t, mock.MakeQueryResult([]string{"state", "name", "conninfo"}, nil), nil)
		requireMetadataCode(t, mtrpcpb.Code_NOT_FOUND, err)
	})
	t.Run("a failed read", func(t *testing.T) {
		_, err := answer(t, nil, errors.New("catalog down"))
		require.ErrorContains(t, err, "catalog down")
	})
	t.Run("an unusable stored connection keeps its code", func(t *testing.T) {
		_, err := answer(t, tableGroupRow(tableGroupStateActive, "src", `{"host":["h"],"password":"pw","future":true}`), nil)
		requireMetadataCode(t, mtrpcpb.Code_FAILED_PRECONDITION, err)
	})
	t.Run("a tablegroup whose catalog write is not durable is not answered", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		env.expectPrimary()
		pm, qs := env.pm, env.qs
		qs.AddQueryPattern(tableGroupConnectionQuery, tableGroupRow(tableGroupStateActive, "src", conninfo))
		pm.catalog.checkDurable = func(context.Context, pgutil.LSN) error {
			return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "no standby holds it")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		_, err := pm.tableGroupConnection(ctx, 7)
		requireMetadataCode(t, mtrpcpb.Code_UNAVAILABLE, err)
	})
	t.Run("a request without a tablegroup id is refused before any query", func(t *testing.T) {
		pm, qs := newTestManagerWithMock(t, constants.DefaultTableGroup, "0-inf")
		for _, id := range []int64{0, -1} {
			_, err := pm.tableGroupConnection(t.Context(), id)
			requireMetadataCode(t, mtrpcpb.Code_INVALID_ARGUMENT, err)
		}
		require.Zero(t, qs.AdminQueryCount(), "no query was run")
	})
}

// TestMetadataIsServedOnlyByTheDefaultPrimary: a replica, and a pooler of another tablegroup,
// answer UNAVAILABLE, which a caller retries after rediscovering the default primary; a
// request for another database is INVALID_ARGUMENT.
func TestMetadataIsServedOnlyByTheDefaultPrimary(t *testing.T) {
	req := &multipoolerservicepb.GetBackingConnectionRequest{Database: "db", TablegroupId: 7}
	_, err := newMetadataManager(t, clustermetadatapb.PoolerType_REPLICA, constants.DefaultTableGroup).GetBackingConnection(t.Context(), req)
	requireMetadataCode(t, mtrpcpb.Code_UNAVAILABLE, err)
	_, err = newMetadataManager(t, clustermetadatapb.PoolerType_REPLICA, "migrateTG").GetBackingConnection(t.Context(), req)
	requireMetadataCode(t, mtrpcpb.Code_UNAVAILABLE, err)
	_, err = newMetadataManager(t, clustermetadatapb.PoolerType_REPLICA, constants.DefaultTableGroup).GetBackingConnection(t.Context(), &multipoolerservicepb.GetBackingConnectionRequest{Database: "other", TablegroupId: 7})
	requireMetadataCode(t, mtrpcpb.Code_INVALID_ARGUMENT, err)
}
