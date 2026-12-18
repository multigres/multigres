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

package tablegroup

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	validator "github.com/pb33f/libopenapi-validator"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/multigres/multigres/go/common/constants"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/test/utils/openapitest"
)

// provisionTimeout bounds waiting for provisioned shards to serve: starting
// two poolers per shard and bootstrapping the shard with multiorch.
var provisionTimeout = utils.ScaleTimeout(4 * time.Minute)

func TestTableGroupCreation(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end tablegroup test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("skipping: PostgreSQL binaries not found")
	}

	setup, cleanup := shardsetup.NewIsolated(t, shardsetup.WithMultiadmin())
	defer cleanup()
	primary := setup.NewPrimaryClient(t)
	defer primary.Close()
	manager := primary.Manager
	prov := newProvisioner(t, setup)

	var op string
	var tg *multipoolermanagerdatapb.TableGroup

	t.Run("records the intent", func(t *testing.T) {
		resp, err := manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{
			Name:   "commerce",
			Shards: []string{"80-inf", "0-80"},
		})
		require.NoError(t, err)
		op = resp.GetOperationId()
		require.NoError(t, uuid.Validate(op), "operation id %q is not a UUID", op)
		assert.Positive(t, resp.GetTablegroupId())
		assert.False(t, resp.GetAlreadyExists())

		got := getOperation(t, manager, op)
		assert.Equal(t, multipoolermanagerdatapb.OperationKind_OPERATION_KIND_CREATE_TABLEGROUP, got.GetKind())
		assert.Equal(t, multipoolermanagerdatapb.OperationState_OPERATION_STATE_CREATING, got.GetState())
		assert.Equal(t, resp.GetTablegroupId(), got.GetTablegroupId())
		assert.Equal(t, "commerce", got.GetTablegroupName())
		assert.Equal(t, int32(2), got.GetShardsDesired())
		assert.Zero(t, got.GetShardsServing())

		tg = prov.find(t, "commerce")
		require.NotNil(t, tg, "commerce is not desired")
		assert.Equal(t, resp.GetTablegroupId(), tg.GetTablegroupId())
		assert.Equal(t, shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_CREATING, tg.GetState())
		assert.Equal(t, []string{"0-80", "80-inf"}, tg.GetShards(), "shards are listed in canonical order")
	})

	t.Run("a repeat joins the creation", func(t *testing.T) {
		require.NotEmpty(t, op)
		for _, ifNotExists := range []bool{false, true} {
			resp, err := manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{
				Name: "commerce", Shards: []string{"0-80", "80-inf"}, IfNotExists: ifNotExists,
			})
			require.NoError(t, err)
			assert.Equal(t, op, resp.GetOperationId())
		}
		_, err := manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce"})
		requireCode(t, err, codes.FailedPrecondition)
		// IF NOT EXISTS ignores the layout, as PostgreSQL ignores the definition.
		resp, err := manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce", IfNotExists: true})
		require.NoError(t, err)
		assert.Equal(t, op, resp.GetOperationId())
	})

	t.Run("concurrent creations of a new name share one operation", func(t *testing.T) {
		const callers = 4
		ops := make(chan string, callers)
		errs := make(chan error, callers)
		for range callers {
			go func() {
				resp, err := manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{
					Name: "analytics", Shards: []string{"0-inf"},
				})
				if err != nil {
					errs <- err
					return
				}
				ops <- resp.GetOperationId()
			}()
		}
		seen := map[string]bool{}
		for range callers {
			select {
			case err := <-errs:
				require.NoError(t, err)
			case id := <-ops:
				seen[id] = true
			}
		}
		assert.Len(t, seen, 1, "every caller joins the same creation")
	})

	t.Run("rejects invalid requests", func(t *testing.T) {
		for _, tc := range []struct {
			req  *multipoolermanagerdatapb.CreateTableGroupRequest
			code codes.Code
		}{
			{&multipoolermanagerdatapb.CreateTableGroupRequest{Name: "Commerce"}, codes.InvalidArgument},
			{&multipoolermanagerdatapb.CreateTableGroupRequest{Name: "gap", Shards: []string{"0-40", "80-inf"}}, codes.InvalidArgument},
			{&multipoolermanagerdatapb.CreateTableGroupRequest{Name: constants.DefaultTableGroup}, codes.AlreadyExists},
		} {
			_, err := manager.CreateTableGroup(t.Context(), tc.req)
			requireCode(t, err, tc.code)
		}
		_, err := manager.GetOperation(t.Context(), &multipoolermanagerdatapb.GetOperationRequest{OperationId: "not-a-uuid"})
		requireCode(t, err, codes.InvalidArgument)
		_, err = manager.GetOperation(t.Context(), &multipoolermanagerdatapb.GetOperationRequest{OperationId: uuid.NewString()})
		requireCode(t, err, codes.NotFound)
		assert.Len(t, prov.desired(t), 2, "rejected requests leave the catalog unchanged")
	})

	t.Run("a replica of the catalog shard refuses every operation", func(t *testing.T) {
		require.NotEmpty(t, op)
		replica := setup.NewClient(t, replicaName(t, setup))
		defer replica.Close()
		ctx := t.Context()
		_, err := replica.Manager.GetOperation(ctx, &multipoolermanagerdatapb.GetOperationRequest{OperationId: op})
		requireCode(t, err, codes.FailedPrecondition)
		_, err = replica.Manager.ListTableGroups(ctx, &multipoolermanagerdatapb.ListTableGroupsRequest{})
		requireCode(t, err, codes.FailedPrecondition)
		_, err = replica.Manager.CreateTableGroup(ctx, &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "elsewhere"})
		requireCode(t, err, codes.FailedPrecondition)
	})

	// The cluster is isolated to this test, so nothing here is cleaned up.
	t.Run("a tablegroup served by an external postgres", func(t *testing.T) {
		// The fixture goes around the pooler, to the primary postgres.
		admin, err := pgx.Connect(t.Context(), fmt.Sprintf("host=127.0.0.1 port=%d user=postgres password=%s dbname=postgres sslmode=disable",
			setup.PrimaryPgctld(t).PgPort, shardsetup.TestPostgresPassword))
		require.NoError(t, err)
		t.Cleanup(func() { _ = admin.Close(context.Background()) })
		_, err = admin.Exec(t.Context(), `INSERT INTO multigres.connections (name, dsn, conninfo) VALUES
			('ext-src', 'not read', '{"host":["db.example.com"],"port":[5432],"dbname":"postgres","user":"app","password":"secret","sslmode":"require"}')`)
		require.NoError(t, err)

		foreign := func(connection string, ifNotExists bool) *multipoolermanagerdatapb.CreateForeignTableGroupRequest {
			return &multipoolermanagerdatapb.CreateForeignTableGroupRequest{Name: "external", Connection: connection, IfNotExists: ifNotExists}
		}
		// The other refusals are unit tests of the catalog write; this is the real lookup.
		_, err = manager.CreateForeignTableGroup(t.Context(), foreign("nope", false))
		requireCode(t, err, codes.NotFound)
		assert.Nil(t, prov.find(t, "external"), "a rejected request leaves the catalog unchanged")

		// A caller whose role may not use the connection is told it does not exist, by the
		// server's own pg_has_role.
		_, err = admin.Exec(t.Context(), `CREATE ROLE ext_owner; CREATE ROLE ext_stranger;
			INSERT INTO multigres.connections (name, dsn, conninfo, owner_role)
			SELECT 'ext-owned', dsn, conninfo, 'ext_owner' FROM multigres.connections WHERE name = 'ext-src'`)
		require.NoError(t, err)
		_, err = manager.CreateForeignTableGroup(t.Context(), &multipoolermanagerdatapb.CreateForeignTableGroupRequest{
			Name: "external", Connection: "ext-owned", CallerRole: "ext_stranger",
		})
		requireCode(t, err, codes.NotFound)
		assert.Nil(t, prov.find(t, "external"), "a rejected request leaves the catalog unchanged")

		resp, err := manager.CreateForeignTableGroup(t.Context(), foreign("ext-src", false))
		require.NoError(t, err)
		assert.Positive(t, resp.GetTablegroupId())

		// The tablegroup has one 0-inf shard, and its foreign_tablegroup row names the connection.
		var shards []string
		rows, err := admin.Query(t.Context(), `SELECT shard_name FROM multigres.shard WHERE tablegroup_id = $1`, resp.GetTablegroupId())
		require.NoError(t, err)
		shards, err = pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		assert.Equal(t, []string{constants.DefaultShard}, shards)
		var servedBy string
		require.NoError(t, admin.QueryRow(t.Context(), `SELECT c.name FROM multigres.foreign_tablegroup f
			JOIN multigres.connections c ON c.connection_id = f.connection_id
			WHERE f.tablegroup_id = $1`, resp.GetTablegroupId()).Scan(&servedBy))
		assert.Equal(t, "ext-src", servedBy)

		// The provisioner learns the connection from the desired list, and the list is valid
		// against the published OpenAPI contract.
		listed := prov.find(t, "external")
		require.NotNil(t, listed)
		assert.Equal(t, "ext-src", listed.GetConnection())
		assert.Equal(t, []string{"0-inf"}, listed.GetShards())
		assert.Empty(t, prov.find(t, "analytics").GetConnection(), "a managed tablegroup has none")

		// A repeat has to be of the same kind and connection, with or without IF NOT EXISTS,
		// which ignores the definition otherwise.
		again, err := manager.CreateForeignTableGroup(t.Context(), foreign("ext-src", false))
		require.NoError(t, err)
		assert.Equal(t, resp.GetOperationId(), again.GetOperationId())
		_, err = manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "external"})
		requireCode(t, err, codes.FailedPrecondition)
		_, err = manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "external", IfNotExists: true})
		requireCode(t, err, codes.FailedPrecondition)
		again, err = manager.CreateForeignTableGroup(t.Context(), foreign("ext-src", true))
		require.NoError(t, err)
		assert.Equal(t, resp.GetOperationId(), again.GetOperationId())

		// The connection serves this tablegroup only: another name on it is refused, and the
		// catalog's unique connection_id refuses a second row written around the manager.
		_, err = manager.CreateForeignTableGroup(t.Context(), &multipoolermanagerdatapb.CreateForeignTableGroupRequest{
			Name: "external-two", Connection: "ext-src", IfNotExists: true,
		})
		requireCode(t, err, codes.FailedPrecondition)
		assert.Contains(t, err.Error(), `connection "ext-src" already serves foreign tablegroup "external"`)
		assert.Nil(t, prov.find(t, "external-two"), "a rejected request leaves the catalog unchanged")
		_, err = admin.Exec(t.Context(), `INSERT INTO multigres.foreign_tablegroup (tablegroup_id, connection_id)
			SELECT t.tablegroup_id, f.connection_id FROM multigres.tablegroup t, multigres.foreign_tablegroup f
			WHERE t.name = 'analytics' AND f.tablegroup_id = $1`, resp.GetTablegroupId())
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		assert.Equal(t, "23505", pgErr.Code, "unique_violation")

		// DROP TABLEGROUP does not drop a foreign tablegroup, and says what does.
		_, err = manager.DropTableGroup(t.Context(), &multipoolermanagerdatapb.DropTableGroupRequest{Name: "external"})
		requireCode(t, err, codes.InvalidArgument)
		assert.Contains(t, err.Error(), `tablegroup "external" is a foreign tablegroup`)
		assert.NotNil(t, prov.find(t, "external"), "a refused drop leaves the tablegroup")

		// A connection a foreign tablegroup uses cannot be dropped from under it: the migrator reports
		// the foreign key as the connection being in use.
		conn, err := grpc.NewClient(fmt.Sprintf("localhost:%d", setup.GetMultipoolerInstance(setup.PrimaryName).Multipooler.GrpcPort),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		migrator := migratorpb.NewMigratorClient(conn)
		dropConnection := func() error {
			_, err := migrator.DropConnection(t.Context(), &migratorpb.DropConnectionRequest{
				Ref: &migratorpb.ConnectionRef{Ref: &migratorpb.ConnectionRef_Name{Name: "ext-src"}},
			})
			return err
		}
		err = dropConnection()
		requireCode(t, err, codes.FailedPrecondition)
		assert.Contains(t, err.Error(), "connection is referenced by a migration or a foreign tablegroup")

		// DROP FOREIGN TABLEGROUP cancels the creation; no provisioner claimed it, so the
		// tablegroup, its shard and its foreign_tablegroup row are deleted, which releases the
		// connection.
		_, err = manager.DropForeignTableGroup(t.Context(), &multipoolermanagerdatapb.DropForeignTableGroupRequest{Name: "external"})
		require.NoError(t, err)
		require.Eventually(t, func() bool { return prov.find(t, "external") == nil },
			provisionTimeout, time.Second, "the cancelled creation was never deleted")
		require.NoError(t, dropConnection(), "the dropped tablegroup no longer holds the connection")
	})

	// An import copies the source's schemas into default only, so no managed
	// tablegroup is created while one is unfinished.
	t.Run("an unfinished import refuses a new managed tablegroup", func(t *testing.T) {
		admin, err := pgx.Connect(t.Context(), fmt.Sprintf("host=127.0.0.1 port=%d user=postgres password=%s dbname=postgres sslmode=disable",
			setup.PrimaryPgctld(t).PgPort, shardsetup.TestPostgresPassword))
		require.NoError(t, err)
		t.Cleanup(func() { _ = admin.Close(context.Background()) })
		_, err = admin.Exec(t.Context(), `INSERT INTO multigres.connections (name, dsn, conninfo) VALUES
			('import-src', 'not read', '{"host":["db.example.com"],"port":[5432],"dbname":"postgres","user":"app","password":"secret","sslmode":"require"}'),
			('import-src-two', 'not read', '{"host":["db2.example.com"],"port":[5432],"dbname":"postgres","user":"app","password":"secret","sslmode":"require"}')`)
		require.NoError(t, err)
		_, err = manager.CreateForeignTableGroup(t.Context(), &multipoolermanagerdatapb.CreateForeignTableGroupRequest{
			Name: "import-source", Connection: "import-src",
		})
		require.NoError(t, err)
		// An import reads through the foreign tablegroup's connection. EXPORTING,
		// so the pooler does not hold serving for the migration.
		const insertImport = `INSERT INTO multigres.migration (migration_id, migration_name, migration_phase, migration_target, connection_id)
			SELECT $1, $2, 'EXPORTING', ROW('postgres', 'default', '0-inf')::multigres.shard_ref, connection_id
			FROM multigres.connections WHERE name = 'import-src'`
		_, err = admin.Exec(t.Context(), insertImport, 9001, "shop-import")
		require.NoError(t, err)

		_, err = manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "imported"})
		requireCode(t, err, codes.FailedPrecondition)
		assert.Contains(t, err.Error(), `cannot create tablegroup "imported" while import "shop-import" is unfinished`)
		assert.Nil(t, prov.find(t, "imported"), "a rejected request leaves the catalog unchanged")

		// A foreign tablegroup is still allowed.
		_, err = manager.CreateForeignTableGroup(t.Context(), &multipoolermanagerdatapb.CreateForeignTableGroupRequest{
			Name: "import-source-two", Connection: "import-src-two",
		})
		require.NoError(t, err)

		// Finishing the import frees the name.
		_, err = admin.Exec(t.Context(), `DELETE FROM multigres.migration WHERE migration_id = 9001`)
		require.NoError(t, err)

		// An import whose insert is in flight is seen: the creation waits on
		// the connection row the insert's foreign key holds, and reads the
		// migration once the insert commits.
		writer, err := admin.Begin(t.Context())
		require.NoError(t, err)
		t.Cleanup(func() { _ = writer.Rollback(context.Background()) })
		_, err = writer.Exec(t.Context(), insertImport, 9002, "late-import")
		require.NoError(t, err)
		created := make(chan error, 1)
		go func() {
			_, err := manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "imported"})
			created <- err
		}()
		observer, err := pgx.Connect(t.Context(), fmt.Sprintf("host=127.0.0.1 port=%d user=postgres password=%s dbname=postgres sslmode=disable",
			setup.PrimaryPgctld(t).PgPort, shardsetup.TestPostgresPassword))
		require.NoError(t, err)
		t.Cleanup(func() { _ = observer.Close(context.Background()) })
		require.Eventually(t, func() bool {
			var waiting bool
			err := observer.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE wait_event_type = 'Lock' AND query LIKE '%FOR UPDATE OF c%')`).Scan(&waiting)
			return err == nil && waiting
		}, utils.ScaleTimeout(30*time.Second), 100*time.Millisecond, "the creation never waited on the connection")
		require.NoError(t, writer.Commit(t.Context()))
		select {
		case err := <-created:
			requireCode(t, err, codes.FailedPrecondition)
			assert.Contains(t, err.Error(), `while import "late-import" is unfinished`)
		case <-time.After(utils.ScaleTimeout(30 * time.Second)):
			require.FailNow(t, "the creation kept waiting after the insert committed")
		}
		assert.Nil(t, prov.find(t, "imported"), "a rejected request leaves the catalog unchanged")

		_, err = admin.Exec(t.Context(), `DELETE FROM multigres.migration WHERE migration_id = 9002`)
		require.NoError(t, err)
		resp, err := manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "imported"})
		require.NoError(t, err)
		assert.False(t, resp.GetAlreadyExists())
	})

	t.Run("provisioned shards complete the creation", func(t *testing.T) {
		require.NotNil(t, tg)
		setup.ProvisionTableGroup(t, tg, shardsetup.DefaultPoolersPerShard)
		claim, err := setup.TopoServer.GetTableGroupProvisionClaim(t.Context(), "postgres", tg.GetTablegroupId())
		require.NoError(t, err, "the provisioner claims the id before it provisions")
		assert.Equal(t, shardsetup.ProvisionerName, claim.GetProvisioner())
		require.Eventually(t, func() bool {
			return getOperation(t, manager, op).GetShardsServing() == 2
		}, provisionTimeout, time.Second, "the provisioned shards never served")

		// The completion loop sees every shard serving and activates the tablegroup.
		require.Eventually(t, func() bool {
			return getOperation(t, manager, op).GetState() == multipoolermanagerdatapb.OperationState_OPERATION_STATE_DONE
		}, provisionTimeout, time.Second, "the creation never completed")
		got := getOperation(t, manager, op)
		assert.Equal(t, int32(2), got.GetShardsServing())
		assert.Empty(t, got.GetLastError())
		active := prov.find(t, "commerce")
		require.NotNil(t, active)
		assert.Equal(t, shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE, active.GetState())
		assert.Equal(t, []string{"0-80", "80-inf"}, active.GetShards())

		// Repeating the creation of an active tablegroup is a conflict, or a
		// no-op with IF NOT EXISTS.
		_, err = manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce", Shards: []string{"0-80", "80-inf"}})
		requireCode(t, err, codes.AlreadyExists)
		resp, err := manager.CreateTableGroup(t.Context(), &multipoolermanagerdatapb.CreateTableGroupRequest{Name: "commerce", IfNotExists: true})
		require.NoError(t, err)
		assert.True(t, resp.GetAlreadyExists())
		assert.Equal(t, tg.GetTablegroupId(), resp.GetTablegroupId())

		// The catalog shows the shards active and the routing version advanced.
		rows, err := primary.Pooler.ExecuteQuery(t.Context(),
			"SELECT count(*) FROM multigres.shard WHERE state = 'active' AND tablegroup_id = "+strconv.FormatInt(tg.GetTablegroupId(), 10), 1)
		require.NoError(t, err)
		require.Len(t, rows.Rows, 1)
		assert.Equal(t, "2", string(rows.Rows[0].Values[0]))
		rows, err = primary.Pooler.ExecuteQuery(t.Context(), "SELECT routing_version FROM multigres.catalog_state", 1)
		require.NoError(t, err)
		require.Len(t, rows.Rows, 1)
		assert.NotEqual(t, "0", string(rows.Rows[0].Values[0]))
	})
}

func getOperation(t *testing.T, manager multipoolermanagerpb.MultipoolerManagerClient, id string) *multipoolermanagerdatapb.Operation {
	t.Helper()
	resp, err := manager.GetOperation(t.Context(), &multipoolermanagerdatapb.GetOperationRequest{OperationId: id})
	require.NoError(t, err)
	return resp.GetOperation()
}

func requireCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	require.Error(t, err)
	assert.Equal(t, code, status.Code(err), err.Error())
}

// replicaName returns a pooler of the catalog shard other than its primary.
func replicaName(t *testing.T, setup *shardsetup.ShardSetup) string {
	t.Helper()
	for name := range setup.Multipoolers {
		if name != setup.PrimaryName {
			return name
		}
	}
	t.Fatal("the catalog shard has no replica")
	return ""
}

// provisioner stands in for the Kubernetes operator's view of the catalog: it
// reads desired tablegroups from multiadmin's REST API. Provisioning and
// teardown are shardsetup's (ShardSetup.ProvisionTableGroup and
// RemoveTableGroup).
type provisioner struct {
	setup    *shardsetup.ShardSetup
	contract validator.Validator
}

func newProvisioner(t *testing.T, setup *shardsetup.ShardSetup) *provisioner {
	return &provisioner{setup: setup, contract: openapitest.Validator(t)}
}

// desired reads ListDesiredTableGroups over REST, validating the response
// against the published OpenAPI contract the operator builds on.
func (p *provisioner) desired(t *testing.T) []*multipoolermanagerdatapb.TableGroup {
	t.Helper()
	url := fmt.Sprintf("http://localhost:%d/api/v1/databases/postgres/tablegroups", p.setup.MultiadminHttpPort)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	valid, failures := p.contract.ValidateHttpResponse(req, resp)
	require.True(t, valid, "ListDesiredTableGroups violates OpenAPI: %+v", failures)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
	out := &multiadminpb.ListDesiredTableGroupsResponse{}
	require.NoError(t, protojson.Unmarshal(body, out), string(body))
	return out.GetTableGroups()
}

func (p *provisioner) find(t *testing.T, name string) *multipoolermanagerdatapb.TableGroup {
	t.Helper()
	for _, tg := range p.desired(t) {
		if tg.GetName() == name {
			return tg
		}
	}
	return nil
}
