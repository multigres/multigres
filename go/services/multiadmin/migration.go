// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package multiadmin

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	"github.com/multigres/multigres/go/tools/netutil"
)

// These RPCs are thin forwarders: the migration coordinator lives inside
// multipooler, so multiadmin resolves the shard's current leader multipooler
// and forwards the migration RPC to its Migrator service. multiadmin holds no
// migration state.
//
// A database's connections and the migrations that use them live on its
// catalog shard, the default tablegroup's single shard. Every RPC is routed
// there (catalogShardOf): CreateMigration by its target's database, the
// others by the request's database.

// leaderMigrationClient dials the Migrator service on target's leader pooler.
func (s *MultiadminServer) leaderMigrationClient(ctx context.Context, target *clustermetadatapb.ShardRef) (migratorpb.MigratorClient, func(), error) {
	pooler, err := s.findPoolerForMigration(ctx, target)
	if err != nil {
		return nil, nil, status.Errorf(codes.Unavailable, "no leader pooler for migration: %v", err)
	}
	addr := netutil.JoinHostPort(pooler.Hostname, pooler.PortMap["grpc"])
	conn, err := s.migrationDialer(ctx, addr)
	if err != nil {
		return nil, nil, status.Errorf(codes.Unavailable, "dial pooler %s: %v", addr, err)
	}
	return migratorpb.NewMigratorClient(conn), func() { _ = conn.Close() }, nil
}

// catalogShardOf returns the catalog shard of database: the single shard of
// its default tablegroup. An empty database means the cluster's only
// database; with none or several, the caller must name one. field names the
// request's database field in that error. A named database that does not
// exist is NOT_FOUND, so a misspelled name is not retried as unavailable.
func (s *MultiadminServer) catalogShardOf(ctx context.Context, database, field string) (*clustermetadatapb.ShardRef, error) {
	if database == "" {
		names, err := s.ts.GetDatabaseNames(ctx)
		if err != nil {
			return nil, status.Errorf(codes.Unavailable, "list databases: %v", err)
		}
		switch len(names) {
		case 0:
			return nil, status.Error(codes.FailedPrecondition, "the cluster has no database")
		case 1:
			database = names[0]
		default:
			return nil, status.Errorf(codes.InvalidArgument, "%s is required: the cluster has %d databases", field, len(names))
		}
	} else if _, err := s.ts.GetDatabase(ctx, database); err != nil {
		if errors.Is(err, &topoclient.TopoError{Code: topoclient.NoNode}) {
			return nil, status.Errorf(codes.NotFound, "database %q does not exist", database)
		}
		return nil, status.Errorf(codes.Unavailable, "get database %q: %v", database, err)
	}
	return &clustermetadatapb.ShardRef{
		Database:   database,
		TableGroup: constants.DefaultTableGroup,
		Shard:      constants.DefaultShard,
	}, nil
}

// forwardMigration forwards one RPC to the leader Migrator of database's
// catalog shard (see catalogShardOf).
func forwardMigration[Req, Resp any](
	ctx context.Context,
	s *MultiadminServer,
	call func(migratorpb.MigratorClient, context.Context, Req, ...grpc.CallOption) (Resp, error),
	req Req,
	database string,
) (Resp, error) {
	target, err := s.catalogShardOf(ctx, database, "database")
	if err != nil {
		var zero Resp
		return zero, err
	}
	return forwardMigrationTo(ctx, s, call, req, target)
}

// forwardMigrationTo forwards one RPC to the leader Migrator of target.
func forwardMigrationTo[Req, Resp any](
	ctx context.Context,
	s *MultiadminServer,
	call func(migratorpb.MigratorClient, context.Context, Req, ...grpc.CallOption) (Resp, error),
	req Req,
	target *clustermetadatapb.ShardRef,
) (Resp, error) {
	var zero Resp
	c, closer, err := s.leaderMigrationClient(ctx, target)
	if err != nil {
		return zero, err
	}
	defer closer()
	return call(c, ctx, req)
}

// CreateMigration forwards to Multigres Migrator on the catalog shard of the
// migration's target database, where its connection is. The Migrator runs a
// migration against the Postgres of the pooler it lands on, so a target that
// names another tablegroup or shard is refused rather than recorded on the
// catalog shard under a target it does not serve. The request is forwarded with
// the resolved catalog shard as its target, so the Migrator records the
// database even when the caller left it out.
func (s *MultiadminServer) CreateMigration(ctx context.Context, req *migratorpb.CreateMigrationRequest) (*migratorpb.CreateMigrationResponse, error) {
	target := req.GetMigration().GetTarget()
	if tg := target.GetTableGroup(); tg != "" && tg != constants.DefaultTableGroup {
		return nil, status.Errorf(codes.InvalidArgument,
			"migration target tablegroup %q is not supported: a migration's target is the %s tablegroup", tg, constants.DefaultTableGroup)
	}
	if shard := target.GetShard(); shard != "" && shard != constants.DefaultShard {
		return nil, status.Errorf(codes.InvalidArgument,
			"migration target shard %q is not supported: a migration's target is shard %s", shard, constants.DefaultShard)
	}
	catalog, err := s.catalogShardOf(ctx, target.GetDatabase(), "target database")
	if err != nil {
		return nil, err
	}
	// Clone, so the caller's request is left as it was.
	resolved := proto.CloneOf(req)
	if resolved.Migration == nil {
		resolved.Migration = &migratorpb.MigrationRecord{}
	}
	resolved.Migration.Target = catalog
	return forwardMigrationTo(ctx, s, migratorpb.MigratorClient.CreateMigration, resolved, catalog)
}

// SetMigrationDirection forwards to the leader multipooler.
func (s *MultiadminServer) SetMigrationDirection(ctx context.Context, req *migratorpb.SetMigrationDirectionRequest) (*migratorpb.SetMigrationDirectionResponse, error) {
	return forwardMigration(ctx, s, migratorpb.MigratorClient.SetMigrationDirection, req, req.GetDatabase())
}

// GetMigration forwards to Multigres Migrator.
func (s *MultiadminServer) GetMigration(ctx context.Context, req *migratorpb.GetMigrationRequest) (*migratorpb.GetMigrationResponse, error) {
	return forwardMigration(ctx, s, migratorpb.MigratorClient.GetMigration, req, req.GetDatabase())
}

// GetMigrationJournal forwards to Multigres Migrator.
func (s *MultiadminServer) GetMigrationJournal(ctx context.Context, req *migratorpb.GetMigrationJournalRequest) (*migratorpb.GetMigrationJournalResponse, error) {
	return forwardMigration(ctx, s, migratorpb.MigratorClient.GetMigrationJournal, req, req.GetDatabase())
}

// ListMigrations forwards to Multigres Migrator.
func (s *MultiadminServer) ListMigrations(ctx context.Context, req *migratorpb.ListMigrationsRequest) (*migratorpb.ListMigrationsResponse, error) {
	return forwardMigration(ctx, s, migratorpb.MigratorClient.ListMigrations, req, req.GetDatabase())
}

// DropMigration forwards to Multigres Migrator.
func (s *MultiadminServer) DropMigration(ctx context.Context, req *migratorpb.DropMigrationRequest) (*migratorpb.DropMigrationResponse, error) {
	return forwardMigration(ctx, s, migratorpb.MigratorClient.DropMigration, req, req.GetDatabase())
}

// ReseedReverseLink forwards to Multigres Migrator.
func (s *MultiadminServer) ReseedReverseLink(ctx context.Context, req *migratorpb.ReseedReverseLinkRequest) (*migratorpb.ReseedReverseLinkResponse, error) {
	return forwardMigration(ctx, s, migratorpb.MigratorClient.ReseedReverseLink, req, req.GetDatabase())
}

// CreateConnection forwards to Multigres Migrator.
func (s *MultiadminServer) CreateConnection(ctx context.Context, req *migratorpb.CreateConnectionRequest) (*migratorpb.CreateConnectionResponse, error) {
	return forwardMigration(ctx, s, migratorpb.MigratorClient.CreateConnection, req, req.GetDatabase())
}

// GetConnection forwards to Multigres Migrator and redacts the password:
// multiadmin's gRPC surface is unauthenticated. The Migrator can't redact
// itself because SHOW CONNECTION needs the full DSN.
func (s *MultiadminServer) GetConnection(ctx context.Context, req *migratorpb.GetConnectionRequest) (*migratorpb.GetConnectionResponse, error) {
	resp, err := forwardMigration(ctx, s, migratorpb.MigratorClient.GetConnection, req, req.GetDatabase())
	if err != nil {
		return nil, err
	}
	redactConnectionDSN(resp.GetConnection())
	return resp, nil
}

// ListConnections forwards to Multigres Migrator, then redacts every returned
// connection's password.
func (s *MultiadminServer) ListConnections(ctx context.Context, req *migratorpb.ListConnectionsRequest) (*migratorpb.ListConnectionsResponse, error) {
	resp, err := forwardMigration(ctx, s, migratorpb.MigratorClient.ListConnections, req, req.GetDatabase())
	if err != nil {
		return nil, err
	}
	for _, c := range resp.GetConnections() {
		redactConnectionDSN(c)
	}
	return resp, nil
}

// redactConnectionDSN blanks the password in c's DSN in place, reading the string as written
// (backingconn.ParseDSN: no environment, password file or service file).
func redactConnectionDSN(c *migratorpb.Connection) {
	if c == nil || c.Dsn == "" {
		return
	}
	conn, err := backingconn.ParseDSN(c.Dsn)
	if err != nil {
		c.Dsn = ""
		return
	}
	c.Dsn = fmt.Sprintf("host=%s port=%d dbname=%s user=%s", strings.Join(conn.Hosts, ","), conn.Port(), conn.Database, conn.User)
}

// DropConnection forwards to Multigres Migrator.
func (s *MultiadminServer) DropConnection(ctx context.Context, req *migratorpb.DropConnectionRequest) (*migratorpb.DropConnectionResponse, error) {
	return forwardMigration(ctx, s, migratorpb.MigratorClient.DropConnection, req, req.GetDatabase())
}
