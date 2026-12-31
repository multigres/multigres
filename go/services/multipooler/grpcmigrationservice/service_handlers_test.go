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

package grpcmigrationservice

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// fakeCoordinatorProvider implements migrationCoordinatorProvider directly,
// letting a test supply either a real *migration.Coordinator (built against a
// mock query service — see newTestService) or a fixed error, without needing a
// real *manager.MultipoolerManager or a Postgres connection.
type fakeCoordinatorProvider struct {
	coord *migration.Coordinator
	err   error
}

func (f *fakeCoordinatorProvider) MigrationCoordinatorIfPrimary(context.Context) (*migration.Coordinator, error) {
	return f.coord, f.err
}

// newTestService builds a migrationService backed by a real *migration.Coordinator
// (the same orchestration code the real service uses), itself backed by a mock
// query service — so these tests exercise the real request/response mapping and
// error translation (toGRPC, migToProto, ...) without a real Postgres or
// multipooler manager.
func newTestService(t *testing.T) (*migrationService, *mock.QueryService) {
	t.Helper()
	qs := mock.NewQueryService()
	coord := migration.NewCoordinator(qs, slog.New(slog.DiscardHandler), fakeImportCatalog{},
		func(context.Context, string) ([]string, error) { return []string{constants.DefaultShard}, nil },
		func(string) (string, error) { return "host=target dbname=app", nil })
	return &migrationService{manager: &fakeCoordinatorProvider{coord: coord}}, qs
}

// fakeImportCatalog resolves every source tablegroup to the connection "src"
// and the table public.orders, and runs the caller's writes without a catalog.
type fakeImportCatalog struct{}

func (fakeImportCatalog) ResolveImportSource(context.Context, string) (migration.ImportSource, error) {
	return migration.ImportSource{ConnectionName: "src", Tables: []string{"public.orders"}}, nil
}

func (fakeImportCatalog) CreateImport(ctx context.Context, _, _ string, _, _ int64, _ []string, write func(context.Context, executor.InternalTx) error) error {
	return write(ctx, nil)
}

func (fakeImportCatalog) FenceImport(context.Context, string, migration.ImportSide, time.Duration) error {
	return nil
}

func (fakeImportCatalog) UnfenceImport(context.Context, string, migration.ImportSide) error {
	return nil
}

func (fakeImportCatalog) SwitchImport(ctx context.Context, _ string, _ migration.ImportSide, _ []string, write func(context.Context, executor.InternalTx) error) error {
	return write(ctx, nil)
}

func (fakeImportCatalog) CompleteImport(ctx context.Context, _ string, write func(context.Context, executor.InternalTx) error) error {
	return write(ctx, nil)
}

func (fakeImportCatalog) CancelImport(ctx context.Context, _, _ string, write func(context.Context, executor.InternalTx) error) error {
	return write(ctx, nil)
}

// migrationRow builds one row in selectMigrationSQL's column order (see
// migration.store_test.go's selectRow, which this mirrors — that helper is
// unexported in a different package, so this is a deliberate duplicate, not a
// shared one). Phase CREATED means liveStatus's SubscriptionStatus/lag probe
// never runs (see Coordinator.liveStatus), so no additional query needs to be
// mocked for GetMigration/ListMigrations to work against this row.
func migrationRow(id int64, name string) *sqltypes.Row {
	return &sqltypes.Row{Values: []sqltypes.Value{
		sqltypes.Value(strconv.FormatInt(id, 10)), // migration_id
		sqltypes.Value("CREATED"),                 // migration_phase
		sqltypes.Value(name),                      // migration_name
		sqltypes.Value("42"),                      // connection_id
		sqltypes.Value("d"),                       // (migration_target).database
		sqltypes.Value("0"),                       // (migration_target).shard
		sqltypes.Value("default"),                 // (migration_target).table_group
		sqltypes.Value("0"),                       // sequence_margin
		sqltypes.Value("true"),                    // copy_data
		sqltypes.Value("IMPORT"),                  // direction
		sqltypes.Value("[]"),                      // quiesce_roles
		sqltypes.Value("true"),                    // public_had_connect
		sqltypes.Value("false"),                   // quiesce_applied
		sqltypes.Value("{}"),                      // quiesce_role_conn_limits
		sqltypes.Value("{}"),                      // quiesce_roles_had_connect
		sqltypes.Value(""),                        // last_error
		sqltypes.Value(""),                        // reverse_link_error
		sqltypes.Value("2026-01-01T00:00:00Z"),    // created_at
		nil,                                       // streaming_since
		sqltypes.Value(""),                        // owner_role
		sqltypes.Value(""),                        // operation_id
		sqltypes.Value(""),                        // source_tablegroup
		sqltypes.Value(""),                        // source_shard
		sqltypes.Value("[]"),                      // created_schemas
		sqltypes.Value(`["public.orders"]`),       // tables
		nil,                                       // copy_recovery (NULL)
	}}
}

// selectMigrationPattern matches Store.loadCacheLocked's one-shot full-table
// read (see selectMigrationSQL): GetMigration/ListMigrations/GetMigrationJournal
// all populate the same in-memory cache from this single query.
const selectMigrationPattern = `(?s)SELECT m\.migration_id.*FROM multigres\.migration m`

func TestGetMigration(t *testing.T) {
	t.Run("found", func(t *testing.T) {
		svc, qs := newTestService(t)
		qs.AddQueryPattern(selectMigrationPattern, &sqltypes.Result{Rows: []*sqltypes.Row{migrationRow(1, "nightly")}})

		resp, err := svc.GetMigration(context.Background(), &migratorpb.GetMigrationRequest{
			Ref: &migratorpb.MigrationRef{Ref: &migratorpb.MigrationRef_Id{Id: 1}},
		})
		require.NoError(t, err)
		assert.Equal(t, "nightly", resp.GetMigration().GetName())
		assert.Equal(t, migratorpb.MigrationPhase_MIGRATION_PHASE_CREATED, resp.GetStatus().GetPhase())
	})

	t.Run("not found maps to NotFound", func(t *testing.T) {
		svc, qs := newTestService(t)
		qs.AddQueryPattern(selectMigrationPattern, mock.MakeQueryResult(nil, nil))

		_, err := svc.GetMigration(context.Background(), &migratorpb.GetMigrationRequest{
			Ref: &migratorpb.MigrationRef{Ref: &migratorpb.MigrationRef_Id{Id: 99}},
		})
		require.Error(t, err)
		assert.Equal(t, codes.NotFound, status.Code(err))
	})
}

func TestListMigrations(t *testing.T) {
	svc, qs := newTestService(t)
	qs.AddQueryPattern(selectMigrationPattern, &sqltypes.Result{Rows: []*sqltypes.Row{migrationRow(1, "a"), migrationRow(2, "b")}})

	resp, err := svc.ListMigrations(context.Background(), &migratorpb.ListMigrationsRequest{})
	require.NoError(t, err)
	assert.ElementsMatch(t, []int64{1, 2}, resp.GetIds())
}

func TestGetMigrationJournal(t *testing.T) {
	svc, qs := newTestService(t)
	qs.AddQueryPattern(selectMigrationPattern, &sqltypes.Result{Rows: []*sqltypes.Row{migrationRow(1, "nightly")}})
	qs.AddQueryPattern(`FROM multigres\.migration_journal`, mock.MakeQueryResult(
		[]string{"seq", "migration_id", "migration_name", "event", "phase", "direction", "from_lsn", "to_lsn", "last_error", "detail", "created_at"},
		[][]any{
			{int64(1), int64(1), "nightly", "CREATE", "CREATED", "IMPORT", "", "", "", "", "2026-01-01T00:00:00Z"},
		},
	))

	resp, err := svc.GetMigrationJournal(context.Background(), &migratorpb.GetMigrationJournalRequest{Id: 1})
	require.NoError(t, err)
	require.Len(t, resp.GetEntries(), 1)
	assert.Equal(t, "nightly", resp.GetEntries()[0].GetMigrationName())
}

func TestCreateConnection(t *testing.T) {
	svc, qs := newTestService(t)
	qs.AddQueryPattern(`INSERT INTO multigres\.connections`, mock.MakeQueryResult(nil, nil))

	resp, err := svc.CreateConnection(context.Background(), &migratorpb.CreateConnectionRequest{
		Connection: &migratorpb.Connection{Name: "src", Dsn: "host=h dbname=app user=u password=p"},
	})
	require.NoError(t, err)
	assert.Equal(t, "src", resp.GetConnection().GetName())
}

// A connection is checked when it is created: the dsn is stored as the structure that was
// validated, and a malformed one is the caller's error.
func TestCreateConnectionValidatesAndNormalizes(t *testing.T) {
	svc, qs := newTestService(t)
	qs.AddQueryPattern(`INSERT INTO multigres\.connections`, mock.MakeQueryResult(nil, nil))

	resp, err := svc.CreateConnection(context.Background(), &migratorpb.CreateConnectionRequest{
		Connection: &migratorpb.Connection{Name: "src", Dsn: "postgres://alice:pw@db.example.com:5432/app?sslmode=require"},
	})
	require.NoError(t, err)
	assert.Equal(t,
		`dbname='app' host='db.example.com' password='pw' port='5432' sslmode='require' user='alice'`,
		resp.GetConnection().GetDsn(), "the dsn is the canonical rendering of what was validated")

	// A connection that is not valid is the caller's error, and no value of it is in the message.
	svc, _ = newTestService(t)
	_, err = svc.CreateConnection(context.Background(), &migratorpb.CreateConnectionRequest{
		Connection: &migratorpb.Connection{Name: "src", Dsn: "host=h dbname=app password=pw morepw"},
	})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
	assert.NotContains(t, err.Error(), "pw")
}

// storedInfo is the conninfo column of a stored connection.
const storedInfo = `{"host":["h"],"port":[5432],"dbname":"app","user":"u","password":"p","sslmode":"require"}`

func TestGetConnection(t *testing.T) {
	t.Run("found", func(t *testing.T) {
		svc, qs := newTestService(t)
		qs.AddQueryPattern(`FROM multigres\.connections WHERE connection_id`, mock.MakeQueryResult(
			[]string{"connection_id", "name", "dsn", "owner_role", "created_at", "conninfo"},
			[][]any{{int64(1), "src", "host=h", "", "2026-01-01T00:00:00Z", storedInfo}},
		))

		resp, err := svc.GetConnection(context.Background(), &migratorpb.GetConnectionRequest{
			Ref: &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Id{Id: 1}},
		})
		require.NoError(t, err)
		assert.Equal(t, "src", resp.GetConnection().GetName())
	})

	t.Run("not found maps to NotFound", func(t *testing.T) {
		svc, qs := newTestService(t)
		qs.AddQueryPattern(`FROM multigres\.connections WHERE connection_id`, mock.MakeQueryResult(nil, nil))

		_, err := svc.GetConnection(context.Background(), &migratorpb.GetConnectionRequest{
			Ref: &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Id{Id: 99}},
		})
		require.Error(t, err)
		assert.Equal(t, codes.NotFound, status.Code(err))
	})
}

// TestAConnectionWithAnUnreadableConnInfoIsFailedPrecondition: a stored conninfo that this version cannot
// read is a fact about the row, so Get answers FAILED_PRECONDITION naming the connection, and never
// repeats a value of the conninfo, which holds the password.
func TestAConnectionWithAnUnreadableConnInfoIsFailedPrecondition(t *testing.T) {
	const conninfo = `{"host":["h"],"password":"s3cr3t","future":true}`
	svc, qs := newTestService(t)
	qs.AddQueryPattern(`FROM multigres\.connections WHERE connection_id`, mock.MakeQueryResult(
		[]string{"connection_id", "name", "dsn", "owner_role", "created_at", "conninfo"},
		[][]any{{int64(1), "src", "host=h", "", "2026-01-01T00:00:00Z", conninfo}},
	))
	_, err := svc.GetConnection(context.Background(), &migratorpb.GetConnectionRequest{
		Ref: &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Id{Id: 1}},
	})
	require.Error(t, err)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	assert.Contains(t, err.Error(), `connection "src"`)
	assert.NotContains(t, err.Error(), "s3cr3t")
}

// One connection that cannot be read does not keep the others from being listed: it is listed
// with the columns that read fine (id, name, owner, creation time) and an empty dsn, and nothing
// derived from what is stored.
func TestListConnectionsListsAConnectionThatCannotBeReadWithAnEmptyDSN(t *testing.T) {
	for name, unreadable := range map[string]string{
		"no conninfo":           "",
		"a conninfo not read":   `{"host":["h"],"password":"s3cr3t","future":true}`,
		"a conninfo not a JSON": `not json s3cr3t`,
	} {
		t.Run(name, func(t *testing.T) {
			svc, qs := newTestService(t)
			qs.AddQueryPattern(`FROM multigres\.connections$`, mock.MakeQueryResult(
				[]string{"connection_id", "name", "dsn", "owner_role", "created_at", "conninfo"},
				[][]any{
					{int64(1), "good", "host=h", "alice", "2026-01-01T00:00:00Z", storedInfo},
					{int64(2), "bad", "host=h password=s3cr3t", "bob", "2026-01-01T00:00:00Z", unreadable},
				},
			))
			resp, err := svc.ListConnections(context.Background(), &migratorpb.ListConnectionsRequest{})
			require.NoError(t, err)
			require.Len(t, resp.GetConnections(), 2)

			good, bad := resp.GetConnections()[0], resp.GetConnections()[1]
			assert.Equal(t, "good", good.GetName())
			assert.Equal(t, "alice", good.GetOwnerRole())
			assert.Contains(t, good.GetDsn(), "host='h'")

			assert.Empty(t, bad.GetDsn(), "nothing derived from the dsn or the conninfo is listed")
			assert.Equal(t, &migratorpb.Connection{
				Id: 2, Name: "bad", OwnerRole: "bob", CreatedAt: timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
			}, bad, "the columns that read fine are listed")
		})
	}
}

func TestListConnections(t *testing.T) {
	svc, qs := newTestService(t)
	qs.AddQueryPattern(`SELECT connection_id, name, dsn, owner_role, created_at, coalesce\(conninfo::text, ''\)\s*FROM multigres\.connections$`, mock.MakeQueryResult(
		[]string{"connection_id", "name", "dsn", "owner_role", "created_at", "conninfo"},
		[][]any{
			{int64(1), "a", "host=h1", "", "2026-01-01T00:00:00Z", storedInfo},
			{int64(2), "b", "host=h2", "", "2026-01-01T00:00:00Z", storedInfo},
		},
	))

	resp, err := svc.ListConnections(context.Background(), &migratorpb.ListConnectionsRequest{})
	require.NoError(t, err)
	require.Len(t, resp.GetConnections(), 2)
}

func TestDropConnection(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		svc, qs := newTestService(t)
		qs.AddQueryPattern(`FROM multigres\.connections WHERE connection_id`, mock.MakeQueryResult(
			[]string{"connection_id", "name", "dsn", "owner_role", "created_at", "conninfo"},
			[][]any{{int64(1), "src", "host=h", "", "2026-01-01T00:00:00Z", storedInfo}},
		))
		qs.AddQueryPattern(`DELETE FROM multigres\.connections`, mock.MakeQueryResult([]string{"deleted", "referenced"}, [][]any{{true, false}}))

		_, err := svc.DropConnection(context.Background(), &migratorpb.DropConnectionRequest{
			Ref: &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Id{Id: 1}},
		})
		require.NoError(t, err)
	})

	t.Run("a connection that a migration references maps to FailedPrecondition", func(t *testing.T) {
		svc, qs := newTestService(t)
		qs.AddQueryPattern(`FROM multigres\.connections WHERE connection_id`, mock.MakeQueryResult(
			[]string{"connection_id", "name", "dsn", "owner_role", "created_at", "conninfo"},
			[][]any{{int64(1), "src", "host=h", "", "2026-01-01T00:00:00Z", storedInfo}},
		))
		qs.AddQueryPattern(`DELETE FROM multigres\.connections`, mock.MakeQueryResult([]string{"deleted", "referenced"}, [][]any{{false, true}}))

		_, err := svc.DropConnection(context.Background(), &migratorpb.DropConnectionRequest{
			Ref: &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Id{Id: 1}},
		})
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Contains(t, err.Error(), "referenced by a migration")
	})

	t.Run("missing without IfExists maps to NotFound", func(t *testing.T) {
		svc, qs := newTestService(t)
		qs.AddQueryPattern(`FROM multigres\.connections WHERE connection_id`, mock.MakeQueryResult(nil, nil))

		_, err := svc.DropConnection(context.Background(), &migratorpb.DropConnectionRequest{
			Ref: &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Id{Id: 99}},
		})
		require.Error(t, err)
		assert.Equal(t, codes.NotFound, status.Code(err))
	})

	t.Run("missing with IfExists is a no-op success", func(t *testing.T) {
		svc, qs := newTestService(t)
		qs.AddQueryPattern(`FROM multigres\.connections WHERE connection_id`, mock.MakeQueryResult(nil, nil))

		_, err := svc.DropConnection(context.Background(), &migratorpb.DropConnectionRequest{
			Ref:      &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Id{Id: 99}},
			IfExists: true,
		})
		require.NoError(t, err)
	})
}

// TestMigrationService_MissingConnectionsTable: connections are rows of
// multigres.connections, which exists on the catalog shard only. On any other shard
// the table is undefined, PostgreSQL says 42P01, and each handler that reads or writes
// a connection answers FAILED_PRECONDITION saying where connections live. The text is
// also true on the catalog shard, where the same error means the catalog ensure has
// not completed.
func TestMigrationService_MissingConnectionsTable(t *testing.T) {
	svc, qs := newTestService(t)
	qs.AddQueryPatternWithError(`multigres\.connections`, &mterrors.PgDiagnostic{
		MessageType: 'E', Severity: "ERROR", Code: mterrors.PgSSUndefinedTable,
		Message: `relation "multigres.connections" does not exist`,
	})
	// CreateMigration first checks that no migration exists.
	qs.AddQueryPattern(selectMigrationPattern, mock.MakeQueryResult(nil, nil))
	ctx := context.Background()

	cases := map[string]func() error{
		"CreateMigration": func() error {
			_, err := svc.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{Migration: &migratorpb.MigrationRecord{
				SourceTablegroup: "v2",
				Target:           &clustermetadatapb.ShardRef{Database: "app", TableGroup: "default", Shard: "0-inf"},
				Objects:          &migratorpb.SelectionObject{Object: &migratorpb.SelectionObject_All{All: true}},
			}})
			return err
		},
		"CreateConnection": func() error {
			_, err := svc.CreateConnection(ctx, &migratorpb.CreateConnectionRequest{
				Connection: &migratorpb.Connection{Name: "src", Dsn: "host=src dbname=app user=u password=p"},
			})
			return err
		},
		"GetConnection": func() error {
			_, err := svc.GetConnection(ctx, &migratorpb.GetConnectionRequest{
				Ref: &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Name{Name: "src"}},
			})
			return err
		},
		"ListConnections": func() error {
			_, err := svc.ListConnections(ctx, &migratorpb.ListConnectionsRequest{})
			return err
		},
		"DropConnection": func() error {
			_, err := svc.DropConnection(ctx, &migratorpb.DropConnectionRequest{
				Ref: &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Id{Id: 1}},
			})
			return err
		},
	}
	for name, call := range cases {
		t.Run(name, func(t *testing.T) {
			err := call()
			require.Error(t, err)
			assert.Equal(t, codes.FailedPrecondition, status.Code(err))
			assert.Equal(t, errNoConnectionsTableMsg, status.Convert(err).Message())
			assert.Contains(t, err.Error(), "catalog shard (tablegroup default, shard 0-inf)")
			assert.NotContains(t, err.Error(), "not on the catalog shard")
		})
	}
}

// TestMigrationService_PrimaryGateError covers the one thing every handler in
// this file does identically: when the pooler is not (yet) the shard primary,
// MigrationCoordinatorIfPrimary fails and the handler must return that error
// (through toGRPC) without touching anything else. Table-driven so adding a
// eleventh handler later without covering this path here fails loudly (the new
// case has to be added for the table to reflect it).
func TestMigrationService_PrimaryGateError(t *testing.T) {
	wantErr := errors.New("not primary")
	svc := &migrationService{manager: &fakeCoordinatorProvider{err: wantErr}}
	ctx := context.Background()

	cases := map[string]func() error{
		"CreateMigration": func() error {
			_, err := svc.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{})
			return err
		},
		"GetMigration": func() error {
			_, err := svc.GetMigration(ctx, &migratorpb.GetMigrationRequest{})
			return err
		},
		"ListMigrations": func() error {
			_, err := svc.ListMigrations(ctx, &migratorpb.ListMigrationsRequest{})
			return err
		},
		"GetMigrationJournal": func() error {
			_, err := svc.GetMigrationJournal(ctx, &migratorpb.GetMigrationJournalRequest{})
			return err
		},
		"DropMigration": func() error {
			_, err := svc.DropMigration(ctx, &migratorpb.DropMigrationRequest{})
			return err
		},
		"ReseedReverseLink": func() error {
			_, err := svc.ReseedReverseLink(ctx, &migratorpb.ReseedReverseLinkRequest{})
			return err
		},
		"SetMigrationDirection": func() error {
			_, err := svc.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{})
			return err
		},
		"CreateConnection": func() error {
			_, err := svc.CreateConnection(ctx, &migratorpb.CreateConnectionRequest{})
			return err
		},
		"GetConnection": func() error {
			_, err := svc.GetConnection(ctx, &migratorpb.GetConnectionRequest{})
			return err
		},
		"ListConnections": func() error {
			_, err := svc.ListConnections(ctx, &migratorpb.ListConnectionsRequest{})
			return err
		},
		"DropConnection": func() error {
			_, err := svc.DropConnection(ctx, &migratorpb.DropConnectionRequest{})
			return err
		},
	}
	for name, call := range cases {
		t.Run(name, func(t *testing.T) {
			err := call()
			require.Error(t, err)
			assert.Contains(t, err.Error(), "not primary")
		})
	}
}
