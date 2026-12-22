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

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/dtxcoord"
	"github.com/multigres/multigres/go/services/multipooler/internal/dtxstore"
	"github.com/multigres/multigres/go/services/multipooler/internal/poolerserver"
)

// dtxDeps returns what the distributed transaction coordinator needs.
func (pm *MultipoolerManager) dtxDeps() poolerserver.DtxDeps {
	return poolerserver.DtxDeps{
		Config: dtxcoord.Config{
			Logger:  pm.logger,
			Store:   dtxstore.New(pm.qsc.InternalQueryService()),
			Self:    pm.record.ShardRef(),
			ShardID: pm.dtxShardID,
		},
		Topo:   pm.topoClient,
		Client: pm.config.ManagerClient,
	}
}

// dtxShardID returns this shard's catalog shard_id, which a GID names its
// coordinator by. The id is cached for the pooler's lifetime: a shard's id
// never changes. Every successful catalog read in refreshCatalog fills the
// cache, and a primary does one before it admits any request, so this
// normally reads nothing. Otherwise it reads the catalog snapshot itself. It
// fails with UNAVAILABLE while the catalog can't be read or doesn't hold this
// shard.
func (pm *MultipoolerManager) dtxShardID(ctx context.Context) (int64, error) {
	if id := pm.dtxShardIDCache.Load(); id > 0 {
		return id, nil
	}
	read, err := pm.readCatalog(ctx)
	if err != nil {
		return 0, mterrors.WithCode(mterrors.Wrap(err, "failed to read the catalog"), mtrpcpb.Code_UNAVAILABLE)
	}
	if read.shardID == 0 {
		return 0, mterrors.New(mtrpcpb.Code_UNAVAILABLE, "the catalog does not hold this pooler's shard")
	}
	pm.dtxShardIDCache.Store(read.shardID)
	return read.shardID, nil
}
