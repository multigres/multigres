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

package multipooler

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolerservicepb "github.com/multigres/multigres/go/pb/multipoolerservice"
)

// fastRetries makes the wait for the catalog retry quickly so failure paths run in milliseconds.
func fastRetries(t *testing.T) {
	t.Helper()
	oldT, oldB, oldM := bootstrapAttemptTimeout, bootstrapBackoffBase, bootstrapBackoffMax
	bootstrapAttemptTimeout, bootstrapBackoffBase, bootstrapBackoffMax = time.Second, time.Millisecond, 2*time.Millisecond
	t.Cleanup(func() {
		bootstrapAttemptTimeout, bootstrapBackoffBase, bootstrapBackoffMax = oldT, oldB, oldM
	})
}

// protoSource is a source that answers with a fixed reply of the default primary.
type protoSource struct {
	reply *multipoolerservicepb.BackingConnection
}

func (p protoSource) ShardConnection(context.Context, int64, string) (*backingconn.Conn, bool, error) {
	return backingconn.FromProto(p.reply), false, nil
}

// What the default primary replied is used only if a pooler can front it, and the verdict is
// given once: a reply is read as it is, and fetchConnection is where it is refused.
func TestAReplyIsValidatedOnce(t *testing.T) {
	reply := &multipoolerservicepb.BackingConnection{
		Name: "src", Hosts: []string{"a.example.com", "b.example.com"}, Ports: []int32{5432}, Database: "app", User: "alice",
		Password: "pw", SslMode: "prefer",
	}
	_, _, err := fetchConnection(t.Context(), protoSource{reply}, 7, "0-inf")
	require.ErrorContains(t, err, "more than one server")
	require.Equal(t, 1, strings.Count(err.Error(), "more than one server"), "validated once: %v", err)
}

func TestRetryBootstrapWaitsAndIsCancellationAware(t *testing.T) {
	fastRetries(t)

	attempts := 0
	require.NoError(t, retryBootstrap(t.Context(), func(ctx context.Context) error {
		_, ok := ctx.Deadline()
		require.True(t, ok, "each attempt is time-bounded")
		attempts++
		if attempts < 50 {
			return errors.New("default primary temporarily unavailable")
		}
		return nil
	}, func(int, error) {}))
	require.Equal(t, 50, attempts, "it does not give up")

	ctx, cancel := context.WithCancel(t.Context())
	attempts = 0
	err := retryBootstrap(ctx, func(context.Context) error { attempts++; cancel(); return errors.New("down") }, func(int, error) {})
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "down", "the last failure is reported with the cancellation")
	require.Equal(t, 1, attempts)
}

// fakeDefaultPrimary serves GetBackingConnection and records the requests.
type fakeDefaultPrimary struct {
	multipoolerservicepb.UnimplementedMultipoolerServiceServer
	reply func(req *multipoolerservicepb.GetBackingConnectionRequest) (*multipoolerservicepb.GetBackingConnectionResponse, error)

	mu       sync.Mutex
	requests []*multipoolerservicepb.GetBackingConnectionRequest
}

func (f *fakeDefaultPrimary) GetBackingConnection(_ context.Context, req *multipoolerservicepb.GetBackingConnectionRequest) (*multipoolerservicepb.GetBackingConnectionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, req)
	return f.reply(req)
}

func startFakeDefaultPrimary(t *testing.T, ts topoclient.Store, reply func(*multipoolerservicepb.GetBackingConnectionRequest) (*multipoolerservicepb.GetBackingConnectionResponse, error)) *fakeDefaultPrimary {
	t.Helper()
	fake := &fakeDefaultPrimary{reply: reply}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	multipoolerservicepb.RegisterMultipoolerServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	require.NoError(t, ts.CreateMultipooler(t.Context(), &clustermetadatapb.Multipooler{
		Id:       &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "default-primary"},
		Hostname: "127.0.0.1",
		PortMap:  map[string]int32{"grpc": int32(lis.Addr().(*net.TCPAddr).Port)},
		ShardRef: &clustermetadatapb.ShardRef{Database: "db", TableGroup: "default", Shard: "0-inf"},
		RoutingState: &clustermetadatapb.RoutingState{
			Role: clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY,
			Rule: &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
		},
	}))
	return fake
}

var insecureTransport = grpc.WithTransportCredentials(insecure.NewCredentials())

type reply = func(*multipoolerservicepb.GetBackingConnectionRequest) (*multipoolerservicepb.GetBackingConnectionResponse, error)

// served answers that the shard is served by a good connection.
func served(*multipoolerservicepb.GetBackingConnectionRequest) (*multipoolerservicepb.GetBackingConnectionResponse, error) {
	return &multipoolerservicepb.GetBackingConnectionResponse{Connection: &multipoolerservicepb.BackingConnection{
		Name: "src", Hosts: []string{"db.example.com"}, Ports: []int32{5432}, Database: "db", User: "alice", Password: "pw", SslMode: "disable",
	}}, nil
}

// poolerOf is a pooler of shard 0-inf of tablegroup 5 that asks the default primary of ts.
func poolerOf(t *testing.T, ts topoclient.Store) *resolveFixture {
	t.Helper()
	f := newResolveFixture(t, nil, false, "--tablegroup-id=5")
	f.mp.ts = ts
	return f
}

// TestTheDefaultPrimaryIsAskedByShard: the pooler asks the default primary of its database how its
// shard is served, by the tablegroup's id and its own shard, and the reply is a connection or that
// the shard is managed.
func TestTheDefaultPrimaryIsAskedByShard(t *testing.T) {
	for name, tc := range map[string]struct {
		reply       reply
		wantMode    clustermetadatapb.LeadershipMode
		wantBacking bool
	}{
		"a connection": {served, clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_UNMANAGED, true},
		"managed": {func(*multipoolerservicepb.GetBackingConnectionRequest) (*multipoolerservicepb.GetBackingConnectionResponse, error) {
			return &multipoolerservicepb.GetBackingConnectionResponse{Managed: true}, nil
		}, clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_CONSENSUS, false},
	} {
		t.Run(name, func(t *testing.T) {
			fastRetries(t)
			ts, _ := memorytopo.NewServerAndFactory(t.Context(), "zone1")
			defer ts.Close()
			fake := startFakeDefaultPrimary(t, ts, tc.reply)

			got, err := poolerOf(t, ts).resolve(t.Context())
			require.NoError(t, err)
			require.Equal(t, tc.wantMode, got.mode)
			require.Equal(t, tc.wantBacking, got.backing != nil)
			if tc.wantBacking {
				require.Equal(t, "db.example.com", got.backing.Host())
				require.Equal(t, "src", got.backing.Name)
			}

			fake.mu.Lock()
			defer fake.mu.Unlock()
			require.Len(t, fake.requests, 1)
			require.Equal(t, "db", fake.requests[0].GetDatabase())
			require.EqualValues(t, 5, fake.requests[0].GetTablegroupId())
			require.Equal(t, "0-inf", fake.requests[0].GetShard())
		})
	}
}

// TestThePoolerKeepsWaitingForADefaultPrimaryThatCannotAnswer: with a default primary that says a
// shard is unknown, or none in topology at all, the pooler keeps asking and never starts: in
// particular it is never managed for want of an answer. Any other failure is waited out the same
// way (TestAPoolerWaitsForTheCatalogAndNeverGuessesManaged).
func TestThePoolerKeepsWaitingForADefaultPrimaryThatCannotAnswer(t *testing.T) {
	fastRetries(t)
	t.Run("not found", func(t *testing.T) {
		ts, _ := memorytopo.NewServerAndFactory(t.Context(), "zone1")
		defer ts.Close()
		fake := startFakeDefaultPrimary(t, ts, func(*multipoolerservicepb.GetBackingConnectionRequest) (*multipoolerservicepb.GetBackingConnectionResponse, error) {
			return nil, status.Error(codes.NotFound, "no such tablegroup")
		})
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		got, err := poolerOf(t, ts).resolve(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "did not say how shard 0-inf of tablegroup 5 is served")
		require.Zero(t, got.mode, "no mode, and in particular not a managed one")
		fake.mu.Lock()
		defer fake.mu.Unlock()
		require.Greater(t, len(fake.requests), 2, "it kept asking")
	})

	t.Run("no default primary in topology", func(t *testing.T) {
		ts, _ := memorytopo.NewServerAndFactory(t.Context(), "zone1")
		defer ts.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		got, err := poolerOf(t, ts).resolve(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Zero(t, got.mode)
	})
}

// TestInsecureCredentialTransportIsWarnedAbout: a password fetched over a gRPC transport without
// TLS is warned about, the password is not logged, and a connection without a password or over
// TLS is not warned about.
func TestInsecureCredentialTransportIsWarnedAbout(t *testing.T) {
	for name, tc := range map[string]struct {
		password string
		tls      bool
		warns    bool
	}{
		"password, no TLS": {"s3cret", false, true},
		"password, TLS":    {"s3cret", true, false},
		"no password, TLS": {"", true, false},
	} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, nil))
			warnInsecureCredentialTransport(t.Context(), logger, &backingconn.Conn{Name: "src", Password: tc.password}, tc.tls)
			require.Equal(t, tc.warns, buf.Len() > 0)
			require.NotContains(t, buf.String(), "s3cret")
			if tc.warns {
				require.Contains(t, buf.String(), `"connection":"src"`)
			}
		})
	}
}

// TestInitLeavesNoRecordWhenItStopsBeforeTheServerRuns: a first start learns from the catalog that
// it is unmanaged, but its record is published once its server runs, with every pooler's, not
// while it comes up: a gateway dials a pooler as soon as it is in the topology, and one that
// finds the gRPC port closed backs off for seconds. A pooler that stops before that leaves no
// record, and learns how it is managed from the catalog again.
func TestInitLeavesNoRecordWhenItStopsBeforeTheServerRuns(t *testing.T) {
	fastRetries(t)
	ts, _ := memorytopo.NewServerAndFactory(t.Context(), "zone1")
	t.Cleanup(func() { _ = ts.Close() })
	// A CA bundle that is not there is a TLS setting the pooler cannot use, which stops Init
	// before the manager starts.
	startFakeDefaultPrimary(t, ts, func(req *multipoolerservicepb.GetBackingConnectionRequest) (*multipoolerservicepb.GetBackingConnectionResponse, error) {
		resp, _ := served(req)
		resp.Connection.SslMode = "verify-full"
		resp.Connection.SslRootCert = "/nonexistent/ca.pem"
		return resp, nil
	})
	id := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "ext"}

	require.ErrorContains(t, initWithCatalog(t, &defaultPrimarySource{ts: ts, database: "db", transport: insecureTransport}, ts), "/nonexistent/ca.pem")

	_, err := ts.GetMultipooler(t.Context(), id)
	require.True(t, errors.Is(err, &topoclient.TopoError{Code: topoclient.NoNode}), "a pooler that never ran leaves no record: %v", err)
}
