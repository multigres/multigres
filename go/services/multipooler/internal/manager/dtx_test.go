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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// The fence-test env serves commerce/0-80, whose catalog id is
// fenceTestShard0080.
func TestDtxShardID(t *testing.T) {
	t.Run("read from the catalog once, then cached", func(t *testing.T) {
		env := newFenceTestEnv(t, fenceTestCommerceID)
		env.serve(fenceTestSnapshot(3))

		id, err := env.pm.dtxShardID(t.Context())
		require.NoError(t, err)
		assert.Equal(t, fenceTestShard0080, id)

		// The catalog primary is unreachable now, but the id is cached.
		env.client.SetError(env.catalog, status.Error(codes.Unavailable, "connection refused"))
		id, err = env.pm.dtxShardID(t.Context())
		require.NoError(t, err)
		assert.Equal(t, fenceTestShard0080, id)
	})

	t.Run("filled by the fence read, without a read of its own", func(t *testing.T) {
		env := newFenceTestEnv(t, fenceTestCommerceID)
		env.serve(fenceTestSnapshot(3))
		_, err := env.refresh(t, 0)
		require.NoError(t, err)
		reads := env.snapshotReads()

		id, err := env.pm.dtxShardID(t.Context())
		require.NoError(t, err)
		assert.Equal(t, fenceTestShard0080, id)
		assert.Equal(t, reads, env.snapshotReads(), "dtxShardID read the catalog again")
	})

	t.Run("an unreadable catalog is UNAVAILABLE", func(t *testing.T) {
		env := newFenceTestEnv(t, fenceTestCommerceID)
		env.client.SetError(env.catalog, status.Error(codes.Unavailable, "connection refused"))
		_, err := env.pm.dtxShardID(t.Context())
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
	})

	t.Run("a shard the catalog doesn't hold is UNAVAILABLE", func(t *testing.T) {
		env := newFenceTestEnv(t, fenceTestCommerceID)
		env.pm.record = newRecordFromProto(&clustermetadatapb.Multipooler{
			ShardRef:     &clustermetadatapb.ShardRef{Database: testTableGroupDB, TableGroup: "commerce", Shard: "40-80"},
			TablegroupId: fenceTestCommerceID,
		})
		env.serve(fenceTestSnapshot(3))
		_, err := env.pm.dtxShardID(t.Context())
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		assert.Zero(t, env.pm.dtxShardIDCache.Load(), "nothing is cached")
	})
}
