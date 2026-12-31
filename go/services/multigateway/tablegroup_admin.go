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
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/constants"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	querypb "github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/poolergateway"
)

// tableGroupAdminCallTimeout bounds one RPC to the catalog primary. Each is a
// short catalog transaction or read; the statement's own wait loop retries.
const tableGroupAdminCallTimeout = 30 * time.Second

// foreignTableGroupTablesCallTimeout bounds AlterForeignTableGroupTables,
// which first dials the external database and resolves its tables. The
// catalog primary bounds that resolution itself, below this.
const foreignTableGroupTablesCallTimeout = 90 * time.Second

// tableGroupAdmin implements engine.TableGroupAdmin by calling the pooler
// manager service on the catalog shard's writable pooler, over the gateway's
// existing connection to it. GetOperation goes to the same pooler, so a
// statement never reads a replica that lags its own write.
type tableGroupAdmin struct {
	// client returns a manager client for the catalog shard's writable pooler
	// of the database.
	client func(database string) (multipoolermanagerpb.MultipoolerManagerClient, error)
}

var _ engine.TableGroupAdmin = (*tableGroupAdmin)(nil)

func newTableGroupAdmin(pg *poolergateway.PoolerGateway) *tableGroupAdmin {
	return &tableGroupAdmin{client: func(database string) (multipoolermanagerpb.MultipoolerManagerClient, error) {
		return catalogPrimaryClient(pg, database)
	}}
}

// catalogPrimaryClient returns a manager client for the writable pooler of
// the catalog shard of database, over the gateway's existing connection to it.
func catalogPrimaryClient(pg *poolergateway.PoolerGateway, database string) (multipoolermanagerpb.MultipoolerManagerClient, error) {
	primary, err := shardPrimary(pg, &clustermetadatapb.ShardRef{
		Database:   database,
		TableGroup: constants.DefaultTableGroup,
		Shard:      constants.DefaultShard,
	}, "the catalog shard")
	return primary.client, err
}

// primaryPooler is the writable pooler of a shard, as the gateway routes to it.
type primaryPooler struct {
	client   multipoolermanagerpb.MultipoolerManagerClient
	poolerID string
}

// shardPrimary returns the writable pooler of shard, with a manager client
// over the gateway's existing connection to it. what names the shard in the
// error when there is none.
func shardPrimary(pg *poolergateway.PoolerGateway, shard *clustermetadatapb.ShardRef, what string) (primaryPooler, error) {
	conn, err := pg.GetConnection(&querypb.Target{ShardRef: shard, Mode: querypb.Mode_MODE_WRITABLE})
	if err != nil {
		return primaryPooler{}, status.Errorf(codes.Unavailable, "no writable pooler for %s of database %q: %v", what, shard.GetDatabase(), err)
	}
	if conn == nil {
		return primaryPooler{}, status.Errorf(codes.Unavailable, "no writable pooler for %s of database %q", what, shard.GetDatabase())
	}
	client, err := conn.ManagerClient()
	if err != nil {
		return primaryPooler{}, status.Error(codes.Unimplemented, err.Error())
	}
	return primaryPooler{client: client, poolerID: string(conn.ID())}, nil
}

func (a *tableGroupAdmin) CreateTableGroup(ctx context.Context, database string, req *multipoolermanagerdatapb.CreateTableGroupRequest) (*multipoolermanagerdatapb.CreateTableGroupResponse, error) {
	c, err := a.client(database)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, tableGroupAdminCallTimeout)
	defer cancel()
	return c.CreateTableGroup(ctx, req)
}

func (a *tableGroupAdmin) CreateForeignTableGroup(ctx context.Context, database string, req *multipoolermanagerdatapb.CreateForeignTableGroupRequest) (*multipoolermanagerdatapb.CreateForeignTableGroupResponse, error) {
	c, err := a.client(database)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, tableGroupAdminCallTimeout)
	defer cancel()
	return c.CreateForeignTableGroup(ctx, req)
}

func (a *tableGroupAdmin) DropTableGroup(ctx context.Context, database string, req *multipoolermanagerdatapb.DropTableGroupRequest) (*multipoolermanagerdatapb.DropTableGroupResponse, error) {
	c, err := a.client(database)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, tableGroupAdminCallTimeout)
	defer cancel()
	return c.DropTableGroup(ctx, req)
}

func (a *tableGroupAdmin) DropForeignTableGroup(ctx context.Context, database string, req *multipoolermanagerdatapb.DropForeignTableGroupRequest) (*multipoolermanagerdatapb.DropForeignTableGroupResponse, error) {
	c, err := a.client(database)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, tableGroupAdminCallTimeout)
	defer cancel()
	return c.DropForeignTableGroup(ctx, req)
}

func (a *tableGroupAdmin) AlterForeignTableGroupTables(ctx context.Context, database string, req *multipoolermanagerdatapb.AlterForeignTableGroupTablesRequest) (*multipoolermanagerdatapb.AlterForeignTableGroupTablesResponse, error) {
	c, err := a.client(database)
	if err != nil {
		return nil, err
	}
	// ADD dials the external database and resolves its tables before it
	// writes, so it gets the longer bound.
	ctx, cancel := context.WithTimeout(ctx, foreignTableGroupTablesCallTimeout)
	defer cancel()
	return c.AlterForeignTableGroupTables(ctx, req)
}

func (a *tableGroupAdmin) GetOperation(ctx context.Context, database, operationID string) (*multipoolermanagerdatapb.Operation, error) {
	c, err := a.client(database)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, tableGroupAdminCallTimeout)
	defer cancel()
	resp, err := c.GetOperation(ctx, &multipoolermanagerdatapb.GetOperationRequest{OperationId: operationID})
	if err != nil {
		return nil, err
	}
	return resp.GetOperation(), nil
}
