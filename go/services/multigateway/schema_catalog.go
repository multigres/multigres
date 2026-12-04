// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package multigateway

import (
	"context"
	"encoding/json"
	"net/http"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multigateway/poolergateway"
	"github.com/multigres/multigres/go/services/multigateway/schemacache"
)

// fetchSchemaCatalog reads the schema catalog from the writable pooler of
// shard, over the gateway's existing connection to it, and returns that
// pooler's id and consensus rule with the response. It is the schema catalog
// cache's FetchFunc.
//
// The catalog is read with a manager RPC and not on the query path: a query
// runs as the user of a client connection, and the cache's loader has none.
func fetchSchemaCatalog(ctx context.Context, pg *poolergateway.PoolerGateway, shard *clustermetadatapb.ShardRef) (schemacache.Fetched, error) {
	primary, err := shardPrimary(pg, shard, "shard "+shard.GetTableGroup()+"/"+shard.GetShard())
	if err != nil {
		return schemacache.Fetched{}, err
	}
	resp, err := primary.client.GetSchemaCatalog(ctx, &multipoolermanagerdatapb.GetSchemaCatalogRequest{})
	if err != nil {
		return schemacache.Fetched{}, err
	}
	return schemacache.Fetched{PoolerID: primary.poolerID, Rule: primary.rule, Response: resp}, nil
}

// handleSchemaCatalog serves /debug/schema-catalog as JSON: for each
// tablegroup the catalog the gateway holds and where it was loaded from. It
// shows names, kinds and counts only.
func (mg *Multigateway) handleSchemaCatalog(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(mg.schemaCatalog.Status()); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}
