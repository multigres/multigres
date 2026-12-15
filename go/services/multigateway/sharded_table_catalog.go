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

	"github.com/multigres/multigres/go/common/shardingcatalog"
	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/poolergateway"
	"github.com/multigres/multigres/go/services/multigateway/shardingcatalogcache"
)

// shardedTableCatalog implements engine.ShardedTableCatalog. Its writes are
// calls to the pooler manager service on the catalog shard's writable pooler,
// over the gateway's existing connection to it; its reads are the gateway's
// sharding catalog cache.
//
// A catalog transaction lives on the pooler that opened it. Every call of a
// transaction goes to whichever pooler is the catalog primary at the time, so
// after a failover the calls reach a pooler that does not know the
// transaction, which refuses them: the transaction was rolled back with the
// old primary's connections.
type shardedTableCatalog struct {
	// client returns a manager client for the catalog shard's writable pooler
	// of the database.
	client func(database string) (multipoolermanagerpb.MultipoolerManagerClient, error)
	cache  *shardingcatalogcache.Cache
}

var _ engine.ShardedTableCatalog = (*shardedTableCatalog)(nil)

func newShardedTableCatalog(pg *poolergateway.PoolerGateway, cache *shardingcatalogcache.Cache) *shardedTableCatalog {
	return &shardedTableCatalog{
		client: func(database string) (multipoolermanagerpb.MultipoolerManagerClient, error) {
			return catalogPrimaryClient(pg, database)
		},
		cache: cache,
	}
}

func (c *shardedTableCatalog) RegisterShardedTable(ctx context.Context, database string, req *multipoolermanagerdatapb.RegisterShardedTableRequest) (*multipoolermanagerdatapb.RegisterShardedTableResponse, error) {
	client, err := c.client(database)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, tableGroupAdminCallTimeout)
	defer cancel()
	return client.RegisterShardedTable(ctx, req)
}

func (c *shardedTableCatalog) UnregisterShardedTable(ctx context.Context, database string, req *multipoolermanagerdatapb.UnregisterShardedTableRequest) (*multipoolermanagerdatapb.UnregisterShardedTableResponse, error) {
	client, err := c.client(database)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, tableGroupAdminCallTimeout)
	defer cancel()
	return client.UnregisterShardedTable(ctx, req)
}

func (c *shardedTableCatalog) ConcludeCatalogTransaction(ctx context.Context, database string, req *multipoolermanagerdatapb.ConcludeCatalogTransactionRequest) (*multipoolermanagerdatapb.ConcludeCatalogTransactionResponse, error) {
	client, err := c.client(database)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, tableGroupAdminCallTimeout)
	defer cancel()
	return client.ConcludeCatalogTransaction(ctx, req)
}

func (c *shardedTableCatalog) Snapshot(database string) *shardingcatalog.Snapshot {
	snapshot, _ := c.cache.Installed(database)
	return snapshot
}

func (c *shardedTableCatalog) WaitForSnapshot(ctx context.Context, database string, at shardingcatalog.Position) error {
	return c.cache.WaitForPosition(ctx, database, at)
}
