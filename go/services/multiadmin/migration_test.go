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
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	"github.com/multigres/multigres/go/tools/prototest"
)

// fakeMigratorServer is a bufconn-served Migrator that records the last request
// per RPC and returns a canned response, so the multiadmin forwarders can be
// driven end to end without a live multipooler.
type fakeMigratorServer struct {
	migratorpb.UnimplementedMigratorServer
	create     *migratorpb.CreateMigrationRequest
	direction  *migratorpb.SetMigrationDirectionRequest
	get        *migratorpb.GetMigrationRequest
	journal    *migratorpb.GetMigrationJournalRequest
	list       *migratorpb.ListMigrationsRequest
	drop       *migratorpb.DropMigrationRequest
	reseed     *migratorpb.ReseedReverseLinkRequest
	createConn *migratorpb.CreateConnectionRequest
	getConn    *migratorpb.GetConnectionRequest
	listConn   *migratorpb.ListConnectionsRequest
	dropConn   *migratorpb.DropConnectionRequest
}

func (f *fakeMigratorServer) CreateMigration(_ context.Context, in *migratorpb.CreateMigrationRequest) (*migratorpb.CreateMigrationResponse, error) {
	f.create = in
	return &migratorpb.CreateMigrationResponse{Migration: &migratorpb.MigrationRecord{Name: in.GetMigration().GetName()}}, nil
}

func (f *fakeMigratorServer) SetMigrationDirection(_ context.Context, in *migratorpb.SetMigrationDirectionRequest) (*migratorpb.SetMigrationDirectionResponse, error) {
	f.direction = in
	return &migratorpb.SetMigrationDirectionResponse{Migration: &migratorpb.MigrationRecord{Id: in.GetRef().GetId()}}, nil
}

func (f *fakeMigratorServer) GetMigration(_ context.Context, in *migratorpb.GetMigrationRequest) (*migratorpb.GetMigrationResponse, error) {
	f.get = in
	return &migratorpb.GetMigrationResponse{}, nil
}

func (f *fakeMigratorServer) GetMigrationJournal(_ context.Context, in *migratorpb.GetMigrationJournalRequest) (*migratorpb.GetMigrationJournalResponse, error) {
	f.journal = in
	return &migratorpb.GetMigrationJournalResponse{}, nil
}

func (f *fakeMigratorServer) ListMigrations(_ context.Context, in *migratorpb.ListMigrationsRequest) (*migratorpb.ListMigrationsResponse, error) {
	f.list = in
	return &migratorpb.ListMigrationsResponse{}, nil
}

func (f *fakeMigratorServer) DropMigration(_ context.Context, in *migratorpb.DropMigrationRequest) (*migratorpb.DropMigrationResponse, error) {
	f.drop = in
	return &migratorpb.DropMigrationResponse{Migration: &migratorpb.MigrationRecord{Id: in.GetRef().GetId()}}, nil
}

func (f *fakeMigratorServer) ReseedReverseLink(_ context.Context, in *migratorpb.ReseedReverseLinkRequest) (*migratorpb.ReseedReverseLinkResponse, error) {
	f.reseed = in
	return &migratorpb.ReseedReverseLinkResponse{Migration: &migratorpb.MigrationRecord{Id: in.GetRef().GetId()}}, nil
}

func (f *fakeMigratorServer) CreateConnection(_ context.Context, in *migratorpb.CreateConnectionRequest) (*migratorpb.CreateConnectionResponse, error) {
	f.createConn = in
	return &migratorpb.CreateConnectionResponse{Connection: &migratorpb.Connection{Name: in.GetConnection().GetName()}}, nil
}

// fakeConnectionDSN is a stand-in for a stored connection's full, unredacted
// DSN, carrying a password the forwarder must never return to the caller.
const fakeConnectionDSN = "host=src.example.com port=5432 user=postgres password=supersecret dbname=postgres"

func (f *fakeMigratorServer) GetConnection(_ context.Context, in *migratorpb.GetConnectionRequest) (*migratorpb.GetConnectionResponse, error) {
	f.getConn = in
	return &migratorpb.GetConnectionResponse{Connection: &migratorpb.Connection{Id: in.GetRef().GetId(), Dsn: fakeConnectionDSN}}, nil
}

func (f *fakeMigratorServer) ListConnections(_ context.Context, in *migratorpb.ListConnectionsRequest) (*migratorpb.ListConnectionsResponse, error) {
	f.listConn = in
	return &migratorpb.ListConnectionsResponse{Connections: []*migratorpb.Connection{{Id: 1, Dsn: fakeConnectionDSN}}}, nil
}

func (f *fakeMigratorServer) DropConnection(_ context.Context, in *migratorpb.DropConnectionRequest) (*migratorpb.DropConnectionResponse, error) {
	f.dropConn = in
	return &migratorpb.DropConnectionResponse{}, nil
}

// startFakeMigrator serves fakeMigratorServer over an in-process bufconn and
// returns a dialer that reaches it (ignoring the requested target address).
func startFakeMigrator(t *testing.T) (func(context.Context, string) (*grpc.ClientConn, error), *fakeMigratorServer) {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	fake := &fakeMigratorServer{}
	migratorpb.RegisterMigratorServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	dialer := func(_ context.Context, _ string) (*grpc.ClientConn, error) {
		return grpc.NewClient(
			"passthrough:///bufnet",
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
	}
	return dialer, fake
}

// registerDatabase records database in the global topology, so a forwarder
// called without a database resolves to it.
func registerDatabase(t *testing.T, s *MultiadminServer, database string) {
	t.Helper()
	require.NoError(t, s.ts.CreateDatabase(t.Context(), database, &clustermetadatapb.Database{Name: database}))
}

// registerPrimaryPooler records database db1 and adds a PRIMARY-routed pooler
// on its catalog shard (db1/default/0-inf, per makePooler) for the forwarders
// to resolve.
func registerPrimaryPooler(t *testing.T, s *MultiadminServer) {
	t.Helper()
	registerDatabase(t, s, "db1")
	p := makeRoutedPooler("cell1", "leader", clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
	require.NoError(t, s.ts.CreateMultipooler(t.Context(), p))
}

func TestMultiadminMigrationForwarders(t *testing.T) {
	ctx := t.Context()
	server := newTestServer(t, "cell1")
	registerPrimaryPooler(t, server)
	dialer, fake := startFakeMigrator(t)
	server.migrationDialer = dialer

	t.Run("CreateMigration", func(t *testing.T) {
		resp, err := server.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{Migration: &migratorpb.MigrationRecord{Name: "m1"}})
		require.NoError(t, err)
		assert.Equal(t, "m1", resp.GetMigration().GetName())
		require.NotNil(t, fake.create)
		assert.Equal(t, "m1", fake.create.GetMigration().GetName())
	})
	t.Run("SetMigrationDirection", func(t *testing.T) {
		_, err := server.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{Ref: idRef(1), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_EXPORT})
		require.NoError(t, err)
		assert.Equal(t, int64(1), fake.direction.GetRef().GetId())
		assert.Equal(t, migratorpb.MigrationDirection_MIGRATION_DIRECTION_EXPORT, fake.direction.GetDirection())
	})
	t.Run("GetMigration", func(t *testing.T) {
		_, err := server.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(1)})
		require.NoError(t, err)
		require.NotNil(t, fake.get)
	})
	t.Run("GetMigrationJournal", func(t *testing.T) {
		_, err := server.GetMigrationJournal(ctx, &migratorpb.GetMigrationJournalRequest{Id: 1})
		require.NoError(t, err)
		require.NotNil(t, fake.journal)
		assert.Equal(t, int64(1), fake.journal.GetId())
	})
	t.Run("ListMigrations", func(t *testing.T) {
		_, err := server.ListMigrations(ctx, &migratorpb.ListMigrationsRequest{})
		require.NoError(t, err)
		require.NotNil(t, fake.list)
	})
	t.Run("DropMigration", func(t *testing.T) {
		_, err := server.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(1)})
		require.NoError(t, err)
		assert.Equal(t, int64(1), fake.drop.GetRef().GetId())
	})
	t.Run("ReseedReverseLink", func(t *testing.T) {
		_, err := server.ReseedReverseLink(ctx, &migratorpb.ReseedReverseLinkRequest{Ref: idRef(1)})
		require.NoError(t, err)
		assert.Equal(t, int64(1), fake.reseed.GetRef().GetId())
	})
	t.Run("CreateConnection", func(t *testing.T) {
		resp, err := server.CreateConnection(ctx, &migratorpb.CreateConnectionRequest{Connection: &migratorpb.Connection{Name: "c1"}})
		require.NoError(t, err)
		assert.Equal(t, "c1", resp.GetConnection().GetName())
		require.NotNil(t, fake.createConn)
		assert.Equal(t, "c1", fake.createConn.GetConnection().GetName())
	})
	t.Run("GetConnection", func(t *testing.T) {
		resp, err := server.GetConnection(ctx, &migratorpb.GetConnectionRequest{Ref: connIDRef(1)})
		require.NoError(t, err)
		require.NotNil(t, fake.getConn)
		assert.Equal(t, int64(1), fake.getConn.GetRef().GetId())
		assert.NotContains(t, resp.GetConnection().GetDsn(), "supersecret", "GetConnection must redact the password")
	})
	t.Run("ListConnections", func(t *testing.T) {
		resp, err := server.ListConnections(ctx, &migratorpb.ListConnectionsRequest{})
		require.NoError(t, err)
		require.NotNil(t, fake.listConn)
		require.Len(t, resp.GetConnections(), 1)
		assert.NotContains(t, resp.GetConnections()[0].GetDsn(), "supersecret", "ListConnections must redact the password")
	})
	t.Run("DropConnection", func(t *testing.T) {
		_, err := server.DropConnection(ctx, &migratorpb.DropConnectionRequest{Ref: connIDRef(1)})
		require.NoError(t, err)
		assert.Equal(t, int64(1), fake.dropConn.GetRef().GetId())
	})
}

// TestCreateMigration_RoutesByTarget covers CreateMigration's routing: it
// must resolve the catalog shard of the migration's target database, not just
// any registered pooler, and fail when that database has no pooler even
// though another database does.
func TestCreateMigration_RoutesByTarget(t *testing.T) {
	ctx := t.Context()
	server := newTestServer(t, "cell1")
	registerPrimaryPooler(t, server) // db1/default/0-inf, per makePooler.
	dialer, fake := startFakeMigrator(t)
	server.migrationDialer = dialer

	t.Run("matching target resolves", func(t *testing.T) {
		req := &migratorpb.CreateMigrationRequest{Migration: &migratorpb.MigrationRecord{
			Name:   "m1",
			Target: &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "default", Shard: "0-inf"},
		}}
		_, err := server.CreateMigration(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, fake.create)
	})
	t.Run("the resolved database is forwarded, and no shard", func(t *testing.T) {
		// The Migrator refuses a target that names a shard.
		want := &clustermetadatapb.ShardRef{Database: "db1"}
		for _, target := range []*clustermetadatapb.ShardRef{nil, {}, {Database: "db1"}} {
			fake.create = nil
			req := &migratorpb.CreateMigrationRequest{Migration: &migratorpb.MigrationRecord{Name: "m1", ConnectionName: "src", Target: target}}
			before := proto.CloneOf(req)
			_, err := server.CreateMigration(ctx, req)
			require.NoError(t, err)
			prototest.RequireEqual(t, want, fake.create.GetMigration().GetTarget())
			assert.Equal(t, "src", fake.create.GetMigration().GetConnectionName())
			prototest.RequireEqual(t, before, req)
		}
		// A request with no migration at all still names the target.
		_, err := server.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{})
		require.NoError(t, err)
		prototest.RequireEqual(t, want, fake.create.GetMigration().GetTarget())
	})
	t.Run("mismatched target finds no pooler", func(t *testing.T) {
		registerDatabase(t, server, "other-db")
		req := &migratorpb.CreateMigrationRequest{Migration: &migratorpb.MigrationRecord{
			Name:   "m2",
			Target: &clustermetadatapb.ShardRef{Database: "other-db", TableGroup: "default", Shard: "0-inf"},
		}}
		_, err := server.CreateMigration(ctx, req)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no leader pooler")
	})
	t.Run("an unknown target database is not found", func(t *testing.T) {
		req := &migratorpb.CreateMigrationRequest{Migration: &migratorpb.MigrationRecord{
			Name:   "m2",
			Target: &clustermetadatapb.ShardRef{Database: "no-such-db", TableGroup: "default", Shard: "0-inf"},
		}}
		_, err := server.CreateMigration(ctx, req)
		require.Error(t, err)
		assert.Equal(t, codes.NotFound, status.Code(err))
		assert.Contains(t, err.Error(), `database "no-such-db" does not exist`)
	})
	t.Run("the rest of the target is the Migrator's to check", func(t *testing.T) {
		// The catalog shard's Migrator refuses another tablegroup and any shard;
		// multiadmin routes by the database alone and forwards the target as is.
		target := &clustermetadatapb.ShardRef{Database: "db1", TableGroup: "orders", Shard: "0-80"}
		fake.create = nil
		req := &migratorpb.CreateMigrationRequest{Migration: &migratorpb.MigrationRecord{Name: "m3", Target: target}}
		_, err := server.CreateMigration(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, fake.create)
		prototest.RequireEqual(t, target, fake.create.GetMigration().GetTarget())
	})
}

// TestRedactConnectionDSN: non-secret fields survive, the password doesn't, and
// an unparseable DSN is blanked.
func TestRedactConnectionDSN(t *testing.T) {
	t.Run("nil connection is a no-op", func(t *testing.T) {
		redactConnectionDSN(nil)
	})
	t.Run("empty DSN is left alone", func(t *testing.T) {
		// A listing's way of saying the stored connection cannot be read.
		c := &migratorpb.Connection{Id: 2, Name: "bad", OwnerRole: "bob"}
		redactConnectionDSN(c)
		assert.Empty(t, c.GetDsn())
		assert.Equal(t, "bad", c.GetName())
		assert.Equal(t, int64(2), c.GetId())
		assert.Equal(t, "bob", c.GetOwnerRole())
	})
	t.Run("password stripped, other fields kept", func(t *testing.T) {
		c := &migratorpb.Connection{Dsn: fakeConnectionDSN}
		redactConnectionDSN(c)
		assert.NotContains(t, c.GetDsn(), "supersecret")
		assert.Contains(t, c.GetDsn(), "src.example.com")
		assert.Contains(t, c.GetDsn(), "postgres")
	})
	t.Run("a service file the DSN names is not read", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "services")
		require.NoError(t, os.WriteFile(file, []byte("[s]\nhost=elsewhere.example.com\nuser=other\n"), 0o600))
		c := &migratorpb.Connection{Dsn: "host=src.example.com port=5432 user=postgres dbname=postgres service=s servicefile=" + file}
		redactConnectionDSN(c)
		assert.Equal(t, "host=src.example.com port=5432 dbname=postgres user=postgres", c.GetDsn())
	})
	t.Run("unparseable DSN is blanked rather than passed through", func(t *testing.T) {
		c := &migratorpb.Connection{Dsn: "not a valid conninfo \x00"}
		redactConnectionDSN(c)
		assert.Empty(t, c.GetDsn())
	})
}

// idRef builds a MigrationRef addressed by id, for tests.
func idRef(id int64) *migratorpb.MigrationRef {
	return &migratorpb.MigrationRef{Ref: &migratorpb.MigrationRef_Id{Id: id}}
}

func connIDRef(id int64) *migratorpb.ConnectionRef {
	return &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Id{Id: id}}
}

// callAllForwarders invokes every migration and connection forwarder without
// naming a database and returns the errors, so a shared failure mode can be
// asserted across all of them.
func callAllForwarders(ctx context.Context, s *MultiadminServer) []error {
	return callAllForwardersFor(ctx, s, "")
}

// callAllForwardersFor is callAllForwarders with every request naming
// database (CreateMigration through its target).
func callAllForwardersFor(ctx context.Context, s *MultiadminServer, database string) []error {
	var target *clustermetadatapb.ShardRef
	if database != "" {
		target = &clustermetadatapb.ShardRef{Database: database, TableGroup: "default", Shard: "0-inf"}
	}
	return []error{
		firstErr(s.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{Migration: &migratorpb.MigrationRecord{Name: "m1", Target: target}})),
		firstErr(s.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{Ref: idRef(1), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_EXPORT, Database: database})),
		firstErr(s.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(1), Database: database})),
		firstErr(s.GetMigrationJournal(ctx, &migratorpb.GetMigrationJournalRequest{Id: 1, Database: database})),
		firstErr(s.ListMigrations(ctx, &migratorpb.ListMigrationsRequest{Database: database})),
		firstErr(s.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(1), Database: database})),
		firstErr(s.ReseedReverseLink(ctx, &migratorpb.ReseedReverseLinkRequest{Ref: idRef(1), Database: database})),
		firstErr(s.CreateConnection(ctx, &migratorpb.CreateConnectionRequest{Connection: &migratorpb.Connection{Name: "c1"}, Database: database})),
		firstErr(s.GetConnection(ctx, &migratorpb.GetConnectionRequest{Ref: connIDRef(1), Database: database})),
		firstErr(s.ListConnections(ctx, &migratorpb.ListConnectionsRequest{Database: database})),
		firstErr(s.DropConnection(ctx, &migratorpb.DropConnectionRequest{Ref: connIDRef(1), Database: database})),
	}
}

// firstErr discards a forwarder's response value, keeping only its error.
func firstErr[T any](_ T, err error) error { return err }

// TestMultiadminMigrationNoLeader covers the error path shared by every
// forwarder: when the database's catalog shard has no leader pooler,
// leaderMigrationClient fails and each RPC returns Unavailable.
func TestMultiadminMigrationNoLeader(t *testing.T) {
	server := newTestServer(t, "cell1")
	registerDatabase(t, server, "db1")
	for _, err := range callAllForwarders(t.Context(), server) {
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no leader pooler")
	}
}

// TestMultiadminMigrationDialError covers the branch where a primary pooler is
// found but dialing it fails.
func TestMultiadminMigrationDialError(t *testing.T) {
	server := newTestServer(t, "cell1")
	registerPrimaryPooler(t, server)
	server.migrationDialer = func(context.Context, string) (*grpc.ClientConn, error) {
		return nil, assert.AnError
	}
	for _, err := range callAllForwarders(t.Context(), server) {
		require.Error(t, err)
		assert.Contains(t, err.Error(), "dial pooler")
	}
}

// TestMultiadminMigrationNoDatabase: with no database named and none in the
// cluster, every forwarder refuses before looking for a pooler.
func TestMultiadminMigrationNoDatabase(t *testing.T) {
	server := newTestServer(t, "cell1")
	for _, err := range callAllForwarders(t.Context(), server) {
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Contains(t, err.Error(), "the cluster has no database")
	}
}

// TestMultiadminMigration_DeletedDatabaseIsNotCounted: a deleted database
// whose shard init claim is still in the topology is not one of the
// cluster's databases, so a request that names none goes to the one left.
func TestMultiadminMigration_DeletedDatabaseIsNotCounted(t *testing.T) {
	ctx := t.Context()
	server := newTestServer(t, "cell1")
	registerPrimaryPooler(t, server)
	dialer, fake := startFakeMigrator(t)
	server.migrationDialer = dialer

	registerDatabase(t, server, "db0")
	ref := &clustermetadatapb.ShardRef{Database: "db0", TableGroup: "default", Shard: "0-inf"}
	id := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIORCH, Cell: "cell1", Name: "orch"}
	_, _, err := server.ts.ClaimShardInitialization(ctx, ref, id, nil)
	require.NoError(t, err)
	require.NoError(t, server.ts.DeleteDatabase(ctx, "db0", false))

	for _, err := range callAllForwarders(ctx, server) {
		require.NoError(t, err)
	}
	assert.Equal(t, "db1", fake.create.GetMigration().GetTarget().GetDatabase())
}

// TestMultiadminMigration_RoutesToCatalogShard: every forwarder reaches the
// leader of the database's catalog shard (its default tablegroup), never the
// primary of another tablegroup or a foreign tablegroup's unmanaged pooler,
// whatever their consensus rules. A request that names no database is routed
// to the cluster's only database, and refused once there are several.
func TestMultiadminMigration_RoutesToCatalogShard(t *testing.T) {
	ctx := t.Context()
	server := newTestServer(t, "cell1")
	registerDatabase(t, server, "db1")

	withRule := func(name, tableGroup string, port, term int32) *clustermetadatapb.Multipooler {
		p := makeRoutedPooler("cell1", name, clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY)
		p.ShardRef.TableGroup = tableGroup
		p.PortMap["grpc"] = port
		p.RoutingState.Rule = &clustermetadatapb.RuleNumber{CoordinatorTerm: int64(term)}
		return p
	}
	catalog := withRule("catalog", "default", 9001, 1)
	orders := withRule("orders", "orders", 9002, 7)
	foreign := withRule("foreign", "legacy", 9003, 9)
	foreign.LeadershipMode = clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_UNMANAGED
	for _, p := range []*clustermetadatapb.Multipooler{catalog, orders, foreign} {
		require.NoError(t, server.ts.CreateMultipooler(ctx, p))
	}

	dial, _ := startFakeMigrator(t)
	var dialed []string
	server.migrationDialer = func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
		dialed = append(dialed, addr)
		return dial(ctx, addr)
	}
	catalogAddr := "localhost:9001"

	t.Run("named database", func(t *testing.T) {
		dialed = nil
		for _, err := range callAllForwardersFor(ctx, server, "db1") {
			require.NoError(t, err)
		}
		require.Len(t, dialed, 11)
		for _, addr := range dialed {
			assert.Equal(t, catalogAddr, addr)
		}
	})
	t.Run("an unknown database is not found", func(t *testing.T) {
		dialed = nil
		for _, err := range callAllForwardersFor(ctx, server, "dbx") {
			require.Error(t, err)
			assert.Equal(t, codes.NotFound, status.Code(err))
			assert.Contains(t, err.Error(), `database "dbx" does not exist`)
		}
		assert.Empty(t, dialed)
	})
	t.Run("the only database", func(t *testing.T) {
		dialed = nil
		for _, err := range callAllForwarders(ctx, server) {
			require.NoError(t, err)
		}
		require.Len(t, dialed, 11)
		for _, addr := range dialed {
			assert.Equal(t, catalogAddr, addr)
		}
	})
	t.Run("several databases need a name", func(t *testing.T) {
		registerDatabase(t, server, "db2")
		dialed = nil
		for _, err := range callAllForwarders(ctx, server) {
			require.Error(t, err)
			assert.Equal(t, codes.InvalidArgument, status.Code(err))
			assert.Contains(t, err.Error(), "database is required: the cluster has 2 databases")
		}
		assert.Empty(t, dialed)
		// CreateMigration names its own field, the target's database.
		_, err := server.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{Migration: &migratorpb.MigrationRecord{Name: "m"}})
		assert.Contains(t, err.Error(), "target database is required: the cluster has 2 databases")
		for _, err := range callAllForwardersFor(ctx, server, "db1") {
			require.NoError(t, err)
		}
	})
}
