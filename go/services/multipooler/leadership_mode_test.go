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
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/servenv"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/tools/telemetry"
	"github.com/multigres/multigres/go/tools/viperutil"
)

// newTestMultipooler builds a Multipooler with just enough servenv wiring for flag and
// configuration tests; it is never started.
func newTestMultipooler() *Multipooler {
	reg := viperutil.NewRegistry()
	grpcServer := servenv.NewGrpcServer(reg)
	return NewMultipooler(telemetry.NewTelemetry(), reg, servenv.ProcessResources{
		ServEnv:         servenv.NewServEnv(reg),
		GrpcServer:      grpcServer,
		QueryGrpcServer: grpcServer,
	}, "/", false)
}

func TestValidateBackendFlags(t *testing.T) {
	none := func(string) bool { return false }
	only := func(name string) func(string) bool { return func(n string) bool { return n == name } }

	// Managed poolers may set any of the local-postgres flags.
	require.NoError(t, validateBackendFlags(false, none))
	require.NoError(t, validateBackendFlags(false, only("pg-port")))

	// An unmanaged pooler has no pgctld, no local postgres and no backups: every flag that
	// belongs to them is refused, the ones pgctld's Status is adopted into included.
	require.NoError(t, validateBackendFlags(true, none))
	for _, name := range managedPostgresFlags() {
		require.ErrorContains(t, validateBackendFlags(true, only(name)), "--"+name, name)
	}
	require.ElementsMatch(t, []string{
		"socket-file", "pooler-dir", "pg-port", "pgctld-addr", "pgbackrest-port",
		"pgbackrest-cert-file", "pgbackrest-key-file", "pgbackrest-ca-file", "pgbackrest-cipher-key-file",
	}, managedPostgresFlags())
}

// TestManagedPostgresFlagsAreRegisteredFlags: the list is of real flags, so that renaming one
// cannot leave it silently unchecked.
func TestManagedPostgresFlagsAreRegisteredFlags(t *testing.T) {
	mp := newTestMultipooler()
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	mp.RegisterFlags(flags)
	for _, name := range managedPostgresFlags() {
		require.NotNil(t, flags.Lookup(name), name)
	}
}

// endpointConn is a connection to the one server host:port, with no host when host is empty.
func endpointConn(name, host string, port int, database, user string) *backingconn.Conn {
	c := &backingconn.Conn{Name: name, Ports: []int{port}, Database: database, User: user, Password: "pw", SSLMode: "prefer"}
	if host != "" {
		c.Hosts = []string{host}
	}
	return c
}

// fakeSource answers every question the same way, and counts them.
type fakeSource struct {
	conn    *backingconn.Conn
	managed bool
	err     error
	asked   []int64
}

func (f *fakeSource) TableGroupConnection(_ context.Context, tablegroupID int64) (*backingconn.Conn, bool, error) {
	f.asked = append(f.asked, tablegroupID)
	return f.conn, f.managed, f.err
}

// TestAnAnswerIsUsedOnlyIfTheSourceGaveAUsableOne: whatever the source is, an answer that says
// nothing, or both a connection and managed, is refused, and a refusal is not taken for managed. A
// connection a pooler cannot front is refused too (see TestAReplyIsValidatedOnce).
func TestAnAnswerIsUsedOnlyIfTheSourceGaveAUsableOne(t *testing.T) {
	good := endpointConn("src", "db.example.com", 5432, "app", "u")
	got, managed, err := fetchConnection(t.Context(), &fakeSource{conn: good}, 7)
	require.NoError(t, err)
	require.False(t, managed)
	require.Same(t, good, got)

	got, managed, err = fetchConnection(t.Context(), &fakeSource{managed: true}, 7)
	require.NoError(t, err)
	require.True(t, managed)
	require.Nil(t, got)

	_, managed, err = fetchConnection(t.Context(), &fakeSource{}, 7)
	require.ErrorContains(t, err, "neither", "a source that says nothing")
	require.False(t, managed)

	_, managed, err = fetchConnection(t.Context(), &fakeSource{conn: good, managed: true}, 7)
	require.ErrorContains(t, err, "returned a connection for a managed tablegroup", "both")
	require.False(t, managed)

	incomplete := *good
	incomplete.User = ""
	_, managed, err = fetchConnection(t.Context(), &fakeSource{conn: &incomplete}, 7)
	require.ErrorIs(t, err, errInvalidBackingConnection, "a connection with no user")
	require.False(t, managed)

	withCredentials := *good
	withCredentials.Hosts = []string{"alice@db.example.com"}
	_, managed, err = fetchConnection(t.Context(), &fakeSource{conn: &withCredentials}, 7)
	require.ErrorIs(t, err, errInvalidBackingConnection, "credentials in the host")
	require.False(t, managed)

	_, managed, err = fetchConnection(t.Context(), &fakeSource{err: errors.New("unavailable")}, 7)
	require.ErrorContains(t, err, "unavailable")
	require.False(t, managed, "a failed read is not managed")
}

// resolveFixture is a pooler under test with a topology and a source of tablegroup connections.
type resolveFixture struct {
	mp      *Multipooler
	ts      topoclient.Store
	factory *memorytopo.Factory
	id      *clustermetadatapb.ID
}

func newResolveFixture(t *testing.T, source connectionSource, static bool, args ...string) *resolveFixture {
	t.Helper()
	ts, factory := memorytopo.NewServerAndFactory(t.Context(), "zone1")
	t.Cleanup(func() { _ = ts.Close() })
	mp := newTestMultipooler()
	mp.ts = ts
	mp.staticLeader = static
	mp.connections = source
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	mp.RegisterFlags(flags)
	require.NoError(t, flags.Parse(append([]string{"--database=db", "--cell=zone1", "--service-id=ext", "--table-group=migrateTG", "--shard=0-inf"}, args...)))
	return &resolveFixture{mp: mp, ts: ts, factory: factory, id: &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "ext"}}
}

func (f *resolveFixture) resolve(ctx context.Context) (leadership, error) {
	return f.mp.resolveLeadership(ctx, f.mp.senv.GetLogger(), f.id)
}

// TestResolveLeadership: a pooler learns how it is managed from its own topology record, else
// from its shard's catalog row; a static leader and a pooler of the default tablegroup are managed
// without a lookup, and a pooler of another tablegroup must have its catalog id.
func TestResolveLeadership(t *testing.T) {
	const (
		consensus   = clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_CONSENSUS
		static      = clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_STATIC
		unmanaged   = clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_UNMANAGED
		unspecified = clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_UNSPECIFIED
		unknown     = clustermetadatapb.LeadershipMode(99)
	)
	external := endpointConn("src", "db.example.com", 5432, "db", "u")
	for name, tc := range map[string]struct {
		source     *fakeSource
		static     bool
		tableGroup string
		id         string
		record     *clustermetadatapb.LeadershipMode
		want       clustermetadatapb.LeadershipMode
		wantAsked  int
		wantErr    string
	}{
		"the default tablegroup is managed, without a lookup":           {source: &fakeSource{conn: external}, tableGroup: "default", id: "5", want: consensus},
		"a static leader is managed, without a lookup":                  {source: &fakeSource{conn: external}, static: true, tableGroup: "migrateTG", id: "5", want: static},
		"a static leader needs no catalog id":                           {source: &fakeSource{conn: external}, static: true, tableGroup: "migrateTG", id: "0", want: static},
		"a tablegroup with no catalog id is refused":                    {source: &fakeSource{conn: external}, tableGroup: "migrateTG", id: "0", wantErr: "--tablegroup-id must be set"},
		"a managed record does not excuse a missing catalog id":         {source: &fakeSource{conn: external}, tableGroup: "migrateTG", id: "0", record: new(consensus), wantErr: "--tablegroup-id must be set"},
		"a legacy record is managed, without a lookup":                  {source: &fakeSource{conn: external}, tableGroup: "migrateTG", id: "5", record: new(unspecified), want: consensus},
		"a static record is managed, without a lookup":                  {source: &fakeSource{conn: external}, tableGroup: "migrateTG", id: "5", record: new(static), want: consensus},
		"an unknown recorded mode is not managed, so it asks":           {source: &fakeSource{conn: external}, tableGroup: "migrateTG", id: "5", record: new(unknown), want: unmanaged, wantAsked: 1},
		"an unknown recorded mode the catalog calls managed is refused": {source: &fakeSource{managed: true}, tableGroup: "migrateTG", id: "5", record: new(unknown), wantAsked: 1, wantErr: "cannot start as"},
		"a foreign tablegroup is unmanaged":                             {source: &fakeSource{conn: external}, tableGroup: "migrateTG", id: "5", want: unmanaged, wantAsked: 1},
		"a managed tablegroup is managed":                               {source: &fakeSource{managed: true}, tableGroup: "migrateTG", id: "5", want: consensus, wantAsked: 1},
		"a managed record is managed, without a lookup":                 {source: &fakeSource{conn: external}, tableGroup: "migrateTG", id: "5", record: new(consensus), want: consensus},
		"an unmanaged record reads its connection":                      {source: &fakeSource{conn: external}, tableGroup: "migrateTG", id: "5", record: new(unmanaged), want: unmanaged, wantAsked: 1},
		"an unmanaged record the catalog calls managed is refused":      {source: &fakeSource{managed: true}, tableGroup: "migrateTG", id: "5", record: new(unmanaged), wantAsked: 1, wantErr: "cannot start as"},
		"an unmanaged record with no catalog id is refused":             {source: &fakeSource{conn: external}, tableGroup: "migrateTG", id: "0", record: new(unmanaged), wantErr: "--tablegroup-id must be set"},
		"an unmanaged record of the default tablegroup is refused":      {source: &fakeSource{conn: external}, tableGroup: "default", id: "5", record: new(unmanaged), wantErr: "with a shard in the catalog"},
		"an unmanaged record of a static leader is refused":             {source: &fakeSource{conn: external}, static: true, tableGroup: "migrateTG", id: "5", record: new(unmanaged), wantErr: "with a shard in the catalog"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newResolveFixture(t, tc.source, tc.static, "--tablegroup-id="+tc.id, "--table-group="+tc.tableGroup)
			if tc.record != nil {
				require.NoError(t, f.ts.CreateMultipooler(t.Context(), &clustermetadatapb.Multipooler{Id: f.id, LeadershipMode: *tc.record}))
			}
			got, err := f.resolve(t.Context())
			require.Len(t, tc.source.asked, tc.wantAsked)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got.mode)
			if tc.want == unmanaged {
				require.Same(t, external, got.backing)
			} else {
				require.Nil(t, got.backing)
			}
			if tc.wantAsked > 0 {
				require.Equal(t, int64(5), tc.source.asked[0], "asked by the tablegroup id")
			}
		})
	}
}

// TestAnUnmanagedRecordRefusesManagedPostgresFlagsBeforeAskingTheCatalog: a record that says
// unmanaged settles the mode, so a flag of a pgctld-managed postgres is refused without waiting
// for the default primary, which may never answer.
func TestAnUnmanagedRecordRefusesManagedPostgresFlagsBeforeAskingTheCatalog(t *testing.T) {
	source := &fakeSource{err: errors.New("default primary unavailable")}
	f := newResolveFixture(t, source, false, "--tablegroup-id=5", "--pg-port=5432")
	require.NoError(t, f.ts.CreateMultipooler(t.Context(), &clustermetadatapb.Multipooler{
		Id: f.id, LeadershipMode: clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_UNMANAGED,
	}))

	_, err := f.resolve(t.Context())
	require.ErrorContains(t, err, "--pg-port")
	require.Empty(t, source.asked, "the catalog is not asked")
}

// TestThePoolerAsksByTableGroupOnly: a foreign tablegroup is not sharded, so the connection is
// looked up by the tablegroup alone, whatever shard the pooler is started for.
func TestThePoolerAsksByTableGroupOnly(t *testing.T) {
	source := &fakeSource{managed: true}
	f := newResolveFixture(t, source, false, "--tablegroup-id=5", "--shard=80-inf")
	got, err := f.resolve(t.Context())
	require.NoError(t, err)
	require.Equal(t, clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_CONSENSUS, got.mode)
	require.Equal(t, []int64{5}, source.asked)
}

// TestAnUnreadableRecordDoesNotDecideTheMode: a pooler that cannot read its own record goes by
// its shard, as a pooler with no record does.
func TestAnUnreadableRecordDoesNotDecideTheMode(t *testing.T) {
	f := newResolveFixture(t, &fakeSource{}, false, "--tablegroup-id=0", "--table-group=default")
	f.factory.SetError(errors.New("topology unreachable"))
	got, err := f.resolve(t.Context())
	require.NoError(t, err)
	require.Equal(t, clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_CONSENSUS, got.mode)
}

// TestAnUnreadableRecordOfACatalogedTablegroupAsksTheCatalog: a pooler that cannot read its own
// record goes by the catalog, as a pooler with no record does, and never settles for managed.
func TestAnUnreadableRecordOfACatalogedTablegroupAsksTheCatalog(t *testing.T) {
	source := &fakeSource{conn: endpointConn("src", "db.example.com", 5432, "db", "u")}
	f := newResolveFixture(t, source, false, "--tablegroup-id=5")
	f.factory.SetError(errors.New("topology unreachable"))
	got, err := f.resolve(t.Context())
	require.NoError(t, err)
	require.Equal(t, clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_UNMANAGED, got.mode)
	require.Equal(t, []int64{5}, source.asked)
}

// TestABadClientTLSConfigRefusesThePooler: a pooler that dials the default primary builds its
// transport from the --multipooler-grpc-* flags, and a configuration that cannot be built is an
// error at once, not a wait.
func TestABadClientTLSConfigRefusesThePooler(t *testing.T) {
	f := newResolveFixture(t, nil, false, "--tablegroup-id=5", "--multipooler-grpc-require-tls=true")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := f.resolve(ctx)
	require.ErrorContains(t, err, "default primary transport")
	require.NoError(t, ctx.Err(), "refused, not waited out")
}

// TestAPoolerWaitsForTheCatalogAndNeverGuessesManaged: while the catalog cannot be read, the
// pooler keeps asking; it starts as soon as the catalog answers, and never as a managed pooler for
// want of one. An answer that asking again does not change stops it at once.
func TestAPoolerWaitsForTheCatalogAndNeverGuessesManaged(t *testing.T) {
	fastRetries(t)
	external := endpointConn("src", "db.example.com", 5432, "db", "u")

	t.Run("it answers after a few failures", func(t *testing.T) {
		source := &flakySource{failures: 5, conn: external}
		f := newResolveFixture(t, source, false, "--tablegroup-id=5")
		got, err := f.resolve(t.Context())
		require.NoError(t, err)
		require.Equal(t, clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_UNMANAGED, got.mode)
		require.Equal(t, 6, source.calls)
	})

	t.Run("an answer that cannot change is not waited out", func(t *testing.T) {
		for name, failure := range map[string]error{
			"a tablegroup being dropped":       mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "tablegroup 5 is being dropped"),
			"a refused request":                status.Error(codes.InvalidArgument, "tablegroup id is required"),
			"a connection no pooler can front": fmt.Errorf("%w: more than one server", errInvalidBackingConnection),
		} {
			t.Run(name, func(t *testing.T) {
				source := &fakeSource{err: failure}
				f := newResolveFixture(t, source, false, "--tablegroup-id=5")
				got, err := f.resolve(t.Context())
				require.ErrorIs(t, err, failure)
				require.ErrorContains(t, err, "did not say how tablegroup 5 is served")
				require.Zero(t, got.mode, "no mode, and in particular not a managed one")
				require.Len(t, source.asked, 1, "it asked once")
			})
		}
	})
}

// flakySource fails a number of times, then answers with conn.
type flakySource struct {
	failures int
	conn     *backingconn.Conn
	calls    int
}

func (f *flakySource) TableGroupConnection(context.Context, int64) (*backingconn.Conn, bool, error) {
	f.calls++
	if f.calls <= f.failures {
		return nil, false, errors.New("default primary unavailable")
	}
	return f.conn, false, nil
}

// TestInitRefusesAShardItCannotServeBeforeAskingTheCatalog: a bad shard name and a missing
// one are refused before the pooler registers anything or asks how its shard is served: a
// pooler that exits on them leaves no topology record behind.
func TestInitRefusesAShardItCannotServeBeforeAskingTheCatalog(t *testing.T) {
	for _, tc := range []struct {
		name       string
		tableGroup string
		shard      string
		tgID       string
		wantErr    string
	}{
		{"bad shard name", "migrateTG", "foo", "5", "foo"},
		{"no shard", "migrateTG", "", "5", "shard is required"},
		{"no tablegroup", "", "0-inf", "5", "table group is required"},
		{"negative tablegroup id", "migrateTG", "0-inf", "-1", "must not be negative"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts, _ := memorytopo.NewServerAndFactory(t.Context(), "zone1")
			t.Cleanup(func() { _ = ts.Close() })
			source := &fakeSource{}
			mp := newTestMultipooler()
			mp.connections = source
			flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
			mp.RegisterFlags(flags)
			require.NoError(t, flags.Parse([]string{
				"--database=db", "--cell=zone1", "--service-id=ext",
				"--table-group=" + tc.tableGroup, "--shard=" + tc.shard, "--tablegroup-id=" + tc.tgID,
			}))
			err := mp.Init(t.Context(), ts)
			require.ErrorContains(t, err, tc.wantErr)
			require.Empty(t, source.asked, "the catalog is not asked")
			registered, err := ts.GetMultipoolersByCell(t.Context(), "zone1", nil)
			require.NoError(t, err)
			require.Empty(t, registered, "nothing is registered")
		})
	}
}

// initWithCatalog runs Init for a pooler of tablegroup 5 whose catalog answers with source.
func initWithCatalog(t *testing.T, source connectionSource, ts topoclient.Store, extraArgs ...string) error {
	t.Helper()
	mp := newTestMultipooler()
	mp.connections = source
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	mp.RegisterFlags(flags)
	require.NoError(t, flags.Parse(append([]string{
		"--database=db", "--cell=zone1", "--service-id=ext",
		"--table-group=migrateTG", "--shard=0-inf", "--tablegroup-id=5",
	}, extraArgs...)))
	return mp.Init(t.Context(), ts)
}

func registeredPoolers(t *testing.T, ts topoclient.Store) []*topoclient.MultipoolerInfo {
	t.Helper()
	registered, err := ts.GetMultipoolersByCell(t.Context(), "zone1", nil)
	require.NoError(t, err)
	return registered
}

// TestAPoolerRefusesABackingConnectionThatServesAnotherDatabase: the pooler advertises
// --database to the cluster and dials the connection's, so the two must agree, and a pooler
// whose connection serves another database refuses to start, before it registers anywhere.
func TestAPoolerRefusesABackingConnectionThatServesAnotherDatabase(t *testing.T) {
	ts, _ := memorytopo.NewServerAndFactory(t.Context(), "zone1")
	t.Cleanup(func() { _ = ts.Close() })
	err := initWithCatalog(t, &fakeSource{conn: endpointConn("src", "db.example.com", 5432, "other", "u")}, ts)
	require.EqualError(t, err, `backing connection "src" serves database "other", which does not match --database "db"`)
	require.Empty(t, registeredPoolers(t, ts), "nothing is registered")
}

// TestTheManagedPostgresFlagsAreRefusedWhenTheCatalogSaysUnmanaged: whether a pooler is
// unmanaged is only known once the catalog has said so, and the flags of a pgctld-managed
// postgres are refused then, before the pooler registers.
func TestTheManagedPostgresFlagsAreRefusedWhenTheCatalogSaysUnmanaged(t *testing.T) {
	ts, _ := memorytopo.NewServerAndFactory(t.Context(), "zone1")
	t.Cleanup(func() { _ = ts.Close() })
	external := endpointConn("src", "db.example.com", 5432, "db", "u")
	err := initWithCatalog(t, &fakeSource{conn: external}, ts, "--pg-port=5432")
	require.ErrorContains(t, err, "--pg-port")
	require.ErrorContains(t, err, "unmanaged")
	require.Empty(t, registeredPoolers(t, ts))
}

func TestWALCommandWrappersOptIn(t *testing.T) {
	mp := newTestMultipooler()
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	mp.RegisterFlags(flags)
	require.Equal(t, "false", flags.Lookup("wal-command-wrappers").DefValue)
	require.NoError(t, flags.Parse([]string{"--wal-command-wrappers"}))
	require.True(t, mp.walCommandWrappers.Get())
}
