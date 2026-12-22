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

package dtxcoord

import (
	"context"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
)

// LocalConcluder concludes gid on this pooler's own shard.
type LocalConcluder func(ctx context.Context, gid string, conclusion multipoolerpb.TransactionConclusion) error

// participants is the Concluder a pooler uses: its own shard directly, any
// other shard through ConcludePrepared on that shard's current primary pooler,
// found in the topology.
type participants struct {
	self   *clustermetadatapb.ShardRef
	local  LocalConcluder
	topo   topoclient.Store
	client rpcclient.MultipoolerClient
}

// NewParticipants returns the Concluder for a pooler serving self.
func NewParticipants(self *clustermetadatapb.ShardRef, local LocalConcluder, topo topoclient.Store, client rpcclient.MultipoolerClient) Concluder {
	return &participants{self: self, local: local, topo: topo, client: client}
}

func (p *participants) Conclude(ctx context.Context, shard *clustermetadatapb.ShardRef, gid string, conclusion multipoolerpb.TransactionConclusion) error {
	if keyOf(shard) == keyOf(p.self) {
		return p.local(ctx, gid, conclusion)
	}
	if p.topo == nil || p.client == nil {
		return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "this pooler has no client to reach other shards with")
	}
	primary, err := commonconsensus.FindRoutingPrimary(ctx, p.topo, shard)
	if err != nil {
		return err
	}
	_, err = p.client.ConcludePrepared(ctx, primary, &multipoolerpb.ConcludePreparedRequest{
		Target:     &query.Target{ShardRef: shard, Mode: query.Mode_MODE_WRITABLE},
		Gid:        gid,
		Conclusion: conclusion,
	})
	if err != nil {
		return mterrors.FromGRPC(err)
	}
	return nil
}
