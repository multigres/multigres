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
package multiadmin

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/constants"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
)

// The sharding catalog and fence RPCs are thin forwarders to the primary of
// the database's default tablegroup, which holds the database's catalog and
// validates every request itself. multiadmin holds no routing state.

// catalogPrimary returns the pooler that holds database's catalog: the leader
// of its default tablegroup.
func (s *MultiadminServer) catalogPrimary(ctx context.Context, database string) (*clustermetadatapb.Multipooler, error) {
	if database == "" {
		return nil, status.Error(codes.InvalidArgument, "database is required")
	}
	pooler, err := s.findPooler(ctx, database, constants.DefaultTableGroup, constants.DefaultShard, true, false)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "no catalog primary for database %q: %v", database, err)
	}
	return pooler, nil
}

// GetShardingCatalog reads the whole sharding catalog from the database's
// catalog primary. The request names no version it already holds, so the
// primary always answers with the full snapshot.
func (s *MultiadminServer) GetShardingCatalog(ctx context.Context, req *multiadminpb.GetShardingCatalogRequest) (*shardingcatalogpb.Snapshot, error) {
	pooler, err := s.catalogPrimary(ctx, req.GetDatabase())
	if err != nil {
		return nil, err
	}
	resp, err := s.rpcClient.GetRoutingSnapshot(ctx, pooler, &multipoolermanagerdatapb.GetRoutingSnapshotRequest{})
	if err != nil {
		return nil, err
	}
	if resp.GetSnapshot() == nil {
		return nil, status.Errorf(codes.Internal, "the catalog primary of database %q returned no snapshot", req.GetDatabase())
	}
	return resp.GetSnapshot(), nil
}

// FenceScopes forwards to the database's catalog primary.
func (s *MultiadminServer) FenceScopes(ctx context.Context, req *multipoolermanagerdatapb.FenceScopesRequest) (*multipoolermanagerdatapb.FenceScopesResponse, error) {
	pooler, err := s.catalogPrimary(ctx, req.GetDatabase())
	if err != nil {
		return nil, err
	}
	return s.rpcClient.FenceScopes(ctx, pooler, req)
}

// UnfenceScopes forwards to the database's catalog primary.
func (s *MultiadminServer) UnfenceScopes(ctx context.Context, req *multipoolermanagerdatapb.UnfenceScopesRequest) (*multipoolermanagerdatapb.UnfenceScopesResponse, error) {
	pooler, err := s.catalogPrimary(ctx, req.GetDatabase())
	if err != nil {
		return nil, err
	}
	return s.rpcClient.UnfenceScopes(ctx, pooler, req)
}
