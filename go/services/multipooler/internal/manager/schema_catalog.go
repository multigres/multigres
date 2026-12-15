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
	"time"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/schematracker"
)

// schemaCatalogTimeout bounds one read of the user schema.
const schemaCatalogTimeout = 30 * time.Second

// GetSchemaCatalog returns the user schema of this pooler's database and the
// schema token of the same read. See the RPC's proto comment.
//
// The read and the token come from schematracker.ReadCatalog, which computes
// the token as the schema tracker does, so a gateway can compare the token
// here with the ones this pooler publishes on its health stream.
func (pm *MultipoolerManager) GetSchemaCatalog(ctx context.Context, _ *multipoolermanagerdatapb.GetSchemaCatalogRequest) (*multipoolermanagerdatapb.GetSchemaCatalogResponse, error) {
	if err := pm.checkReady(); err != nil {
		return nil, err
	}
	// Only the elected primary of the shard answers. A pooler in any other
	// role is refused with FAILED_PRECONDITION; a failure to read the recovery
	// state is UNAVAILABLE, since it says nothing about the role.
	rule, err := pm.primaryRule(ctx, "its shard")
	if err != nil {
		if isRoleMismatch(err) {
			return nil, err
		}
		return nil, mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}
	qs := pm.internalQueryService()
	if qs == nil {
		return nil, mterrors.New(mtrpcpb.Code_UNAVAILABLE, "internal query service unavailable for the schema catalog")
	}
	ctx, cancel := context.WithTimeout(ctx, schemaCatalogTimeout)
	defer cancel()
	token, relations, err := schematracker.ReadCatalog(ctx, qs)
	if err != nil {
		return nil, err
	}
	return &multipoolermanagerdatapb.GetSchemaCatalogResponse{SchemaToken: token, Relations: relations, ConsensusRule: rule}, nil
}
