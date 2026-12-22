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

package poolerserver

import (
	"context"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/dtxcoord"
)

// DtxDeps is what the distributed transaction coordinator needs from the
// pooler's manager.
type DtxDeps struct {
	// Config configures the coordinator. Its Participants is filled in by
	// EnableDtx.
	Config dtxcoord.Config
	// Topo and Client reach the other participant shards' primaries.
	Topo   topoclient.Store
	Client rpcclient.MultipoolerClient
}

// EnableDtx makes this pooler serve BeginDtx, DecideDtx and ResolveDtx. Until
// it is called they return UNAVAILABLE. Its own shard is concluded through
// ConcludePrepared, as any other participant would be.
func (s *QueryPoolerServer) EnableDtx(deps DtxDeps) {
	cfg := deps.Config
	self := cfg.Self
	local := func(ctx context.Context, gid string, conclusion multipoolerpb.TransactionConclusion) error {
		return s.ConcludePrepared(ctx, &query.Target{ShardRef: self, Mode: query.Mode_MODE_WRITABLE}, gid, conclusion)
	}
	cfg.Participants = dtxcoord.NewParticipants(self, local, deps.Topo, deps.Client)
	s.dtxCoordinator.Store(dtxcoord.New(cfg))
}

// BeginDtx records a distributed transaction as PREPARING. See
// dtxcoord.Coordinator.BeginDtx.
func (s *QueryPoolerServer) BeginDtx(ctx context.Context, target *query.Target, gid string, participants []*clustermetadatapb.ShardRef) error {
	c, adm, err := s.admitDtx(target, "BeginDtx")
	if err != nil {
		return err
	}
	defer adm.Done()
	return c.BeginDtx(ctx, gid, participants)
}

// DecideDtx decides a distributed transaction. See
// dtxcoord.Coordinator.DecideDtx. The decision outlives the request, and with
// it the request's admission.
func (s *QueryPoolerServer) DecideDtx(ctx context.Context, target *query.Target, gid string, decision multipoolerpb.DtxDecision) (multipoolerpb.DtxOutcome, error) {
	c, adm, err := s.admitDtx(target, "DecideDtx")
	if err != nil {
		return 0, err
	}
	defer adm.Done()
	return c.DecideDtx(ctx, gid, decision)
}

// ResolveDtx tells a participant how a distributed transaction ended. See
// dtxcoord.Coordinator.ResolveDtx.
func (s *QueryPoolerServer) ResolveDtx(ctx context.Context, target *query.Target, gid string) (multipoolerpb.DtxResolution, error) {
	c, adm, err := s.admitDtx(target, "ResolveDtx")
	if err != nil {
		return 0, err
	}
	defer adm.Done()
	return c.ResolveDtx(ctx, gid)
}

// admitDtx admits a coordinator request: a WRITABLE target, a pooler that
// serves the coordinator, and admission as that shard's primary. A pooler
// that can't serve it returns UNAVAILABLE, so the caller refreshes topology and
// retries.
func (s *QueryPoolerServer) admitDtx(target *query.Target, method string) (*dtxcoord.Coordinator, Admission, error) {
	// A nil target would skip the pooler's target check, and with it the
	// check that this pooler is the primary.
	if target == nil || target.GetMode() != query.Mode_MODE_WRITABLE {
		return nil, Admission{}, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "%s needs a WRITABLE target", method)
	}
	c := s.dtxCoordinator.Load()
	if c == nil {
		return nil, Admission{}, mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "this pooler does not coordinate distributed transactions")
	}
	adm, err := s.StartRequest(target, RequestSingleQuery)
	if err != nil {
		return nil, Admission{}, mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "not serving %s: %v", method, err)
	}
	return c, adm, nil
}
