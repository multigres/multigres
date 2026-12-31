// Copyright 2025 Supabase, Inc.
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
	"errors"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/queryservice"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
	"github.com/multigres/multigres/go/services/multipooler/internal/poolerserver"
	"github.com/multigres/multigres/go/services/multipooler/internal/pubsub"
	"github.com/multigres/multigres/go/services/multipooler/internal/servingstate"
	"github.com/multigres/multigres/go/services/multipooler/internal/shardref"
	"github.com/multigres/multigres/go/services/multipooler/internal/tableschema"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mockPoolerController implements poolerserver.PoolerController for testing.
type mockPoolerController struct {
	queryService *mock.QueryService
}

func (m *mockPoolerController) Open(context.Context) error { return nil }
func (m *mockPoolerController) Close() error               { return nil }
func (m *mockPoolerController) IsHealthy() error           { return nil }
func (m *mockPoolerController) IsServing() bool            { return true }
func (m *mockPoolerController) OnStateChange(context.Context, servingstate.State) error {
	return nil
}

func (m *mockPoolerController) StartRequest(*query.Target, poolerserver.RequestKind) (poolerserver.Admission, error) {
	return poolerserver.Admission{}, nil
}

func (m *mockPoolerController) EnableFenceGate()                    {}
func (m *mockPoolerController) EnsureDrained(context.Context) error { return nil }
func (m *mockPoolerController) FenceEpoch() uint64                  { return 0 }
func (m *mockPoolerController) CatalogReadState() (time.Time, bool, uint64) {
	return time.Time{}, false, 0
}

func (m *mockPoolerController) FenceClosedOnPrimary(uint64) bool { return false }

func (m *mockPoolerController) FenceGateChanged() <-chan struct{} {
	return nil
}

func (m *mockPoolerController) ApplyCatalogRead(context.Context, poolerserver.CatalogRead, time.Duration) error {
	return nil
}

// FenceDrainTimeout resolves as a pooler with no drain grace period does.
func (m *mockPoolerController) FenceDrainTimeout(requested time.Duration) time.Duration {
	if requested > 0 {
		return requested
	}
	return 30 * time.Second
}

func (m *mockPoolerController) AwaitStateChange(context.Context, servingstate.RoutingRole, clustermetadatapb.PoolerServingStatus) {
}
func (m *mockPoolerController) Executor() (queryservice.QueryService, error) { return nil, nil }
func (m *mockPoolerController) InternalQueryService() executor.InternalQueryService {
	return m.queryService
}
func (m *mockPoolerController) RegisterGRPCServices()                {}
func (m *mockPoolerController) SetPubSubListener(_ *pubsub.Listener) {}
func (m *mockPoolerController) PubSubListener() *pubsub.Listener     { return nil }

var _ poolerserver.PoolerController = (*mockPoolerController)(nil)

// newTestManagerWithMock creates a test MultipoolerManager with a mock query service
func newTestManagerWithMock(t *testing.T, tableGroup, shard string) (*MultipoolerManager, *mock.QueryService) {
	logger := slog.New(slog.DiscardHandler)
	mockQueryService := mock.NewQueryService()

	// Create a memorytopo store for tests that need topoClient (e.g., GetRemoteOperationTimeout)
	ctx := context.Background()
	topoStore := memorytopo.NewServer(ctx, "test-cell")
	t.Cleanup(func() { _ = topoStore.Close() })

	multipooler := &clustermetadatapb.Multipooler{
		ShardRef: &clustermetadatapb.ShardRef{
			TableGroup: tableGroup,
			Shard:      shard,
		},
	}

	svcID := &clustermetadatapb.ID{Cell: "test-cell", Name: "test-pooler"}
	svcPoolerID, err := consensus.NewReplicaID(svcID)
	if err != nil {
		panic(err)
	}

	pm := &MultipoolerManager{
		logger:          logger,
		qsc:             &mockPoolerController{queryService: mockQueryService},
		topoClient:      topoStore,
		config:          &Config{},
		record:          newRecordFromProto(multipooler),
		serviceID:       svcID,
		servicePoolerID: svcPoolerID,
		consensusMgr: consensus.NewManagerForTesting(
			t, svcID,
			consensus.NewConsensusPromises("", svcID),
			consensus.NewRuleStore(logger, mockQueryService, noopSyncStandbyManager{}),
			nil,
		),
	}

	pm.shutdownCtx = t.Context()
	holdOwnCatalogDurably(pm)
	return pm, mockQueryService
}

// addShardRefEnsure registers the queries shardref.Ensure runs on a shard with
// neither the legacy multigres.shard_key composite nor multigres.shard_ref.
// They are not consumed, since createSidecarSchema ensures shard_ref twice
// (createMigrationTable and ensureShardSchema); the mock reports the type
// as absent both times.
func addShardRefEnsure(m *mock.QueryService, record func(string)) {
	m.AddQueryPatternWithCallback(regexp.QuoteMeta(shardref.CheckLegacyTypeSQL),
		mock.MakeQueryResult([]string{"legacy", "current"}, [][]any{{false, false}}), record)
	m.AddQueryPatternWithCallback(regexp.QuoteMeta(shardref.CheckTypeSQL), mock.MakeQueryResult(nil, nil), record)
	m.AddQueryPatternWithCallback(regexp.QuoteMeta(shardref.CreateTypeSQL), mock.MakeQueryResult(nil, nil), record)
}

// addMigrationTableCreate registers the migration coordinator's state DDL that
// createSidecarSchema runs on every shard (createMigrationTable).
func addMigrationTableCreate(m *mock.QueryService) {
	m.AddQueryPatternOnce("CREATE TABLE IF NOT EXISTS multigres.migration ", mock.MakeQueryResult(nil, nil))
	m.AddQueryPatternOnce("CREATE TABLE IF NOT EXISTS multigres.migration_tables", mock.MakeQueryResult(nil, nil))
	m.AddQueryPatternOnce("CREATE TABLE IF NOT EXISTS multigres.migration_journal", mock.MakeQueryResult(nil, nil))
	m.AddQueryPatternOnce("CREATE INDEX IF NOT EXISTS migration_journal_migration_id_idx", mock.MakeQueryResult(nil, nil))
}

// currentMigrationColumns is the column list of an up-to-date multigres.migration,
// so the store's upgrade finds nothing to add.
var currentMigrationColumns = [][]any{
	{"migration_id"},
	{"owner_role"},
	{"quiesce_roles"},
	{"public_had_connect"},
	{"quiesce_applied"},
	{"quiesce_role_conn_limits"},
	{"quiesce_roles_had_connect"},
	{"copy_recovery"},
}

// A tenure checks for missing objects without comparing view definitions.
func addTenureMigrationEnsure(m *mock.QueryService) {
	for _, stmt := range []string{migration.CreateMigrationSQL, migration.CreateMigrationTablesSQL, migration.CreateMigrationJournalSQL, migration.AddConnectionForeignKeySQL} {
		m.AddQueryPatternOnce(exactPattern(stmt), mock.MakeQueryResult(nil, nil))
	}
	for range 4 {
		m.AddQueryPatternOnce(`^DO \$migration_schema\$`, mock.MakeQueryResult(nil, nil))
	}
	m.AddQueryPatternOnce(exactPattern(tableschema.ColumnNamesSQL), mock.MakeQueryResult([]string{"attname"}, currentMigrationColumns))
	m.AddQueryPatternOnce(connectionsProbePattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{true}}))
}

// addCatalogMigrationEnsure registers the migration store's EnsureSchema that
// ensureShardSchema runs on the catalog shard after the catalog
// (ensureCatalogMigrationSchema), with multigres.connections present. A
// non-nil fkErr fails the foreign key statement, and the ensure stops there.
func addCatalogMigrationEnsure(m *mock.QueryService, fkErr error) {
	for _, stmt := range []string{
		migration.CreateMigrationSQL, migration.CreateMigrationTablesSQL, migration.CreateMigrationJournalSQL,
	} {
		m.AddQueryPatternOnce(exactPattern(stmt), mock.MakeQueryResult(nil, nil))
	}
	for _, stmt := range []string{migration.MigrationNameUniqueIndexSQL, migration.MigrationJournalMigrationIndexSQL} {
		m.AddQueryPatternOnce(regexp.QuoteMeta(stmt), mock.MakeQueryResult(nil, nil))
	}
	m.AddQueryPatternOnce(exactPattern(tableschema.ColumnNamesSQL), mock.MakeQueryResult([]string{"attname"}, currentMigrationColumns))
	m.AddQueryPatternOnce(connectionsProbePattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{true}}))
	if fkErr != nil {
		m.AddQueryPatternOnceWithError(exactPattern(migration.AddConnectionForeignKeySQL), fkErr)
		return
	}
	m.AddQueryPatternOnce(exactPattern(migration.AddConnectionForeignKeySQL), mock.MakeQueryResult(nil, nil))
	m.AddQueryPatternOnce(regexp.QuoteMeta(migration.CreateStatMigrationViewSQL), mock.MakeQueryResult(nil, nil))
	m.AddQueryPatternOnce(regexp.QuoteMeta(migration.GrantStatMigrationSQL), mock.MakeQueryResult(nil, nil))
}

// catalogDefinitionReadPattern matches the read ensureShardSchema's fast path
// makes, and catalogDefinitionWritePattern the hash write after a full ensure.
var (
	catalogDefinitionReadPattern  = exactPattern(catalogDefinitionSQL)
	catalogDefinitionWritePattern = exactPattern(recordCatalogDefinitionSQL)
)

// addCatalogFullEnsure registers what ensureShardSchema runs around a full
// ensure of a catalog with no catalog_state: the fast path's read failing on
// the missing table, then the hash write. The catalog and migration schema
// statements are registered separately (addFreshCatalogEnsure,
// addCatalogMigrationEnsure).
func addCatalogFullEnsure(m *mock.QueryService) {
	addCatalogDefinitionMissing(m)
	m.AddQueryPatternOnce(catalogDefinitionWritePattern, mock.MakeQueryResult(nil, nil))
}

// addCatalogDefinitionMissing registers the fast path's read failing, once,
// because catalog_state does not exist.
func addCatalogDefinitionMissing(m *mock.QueryService) {
	m.AddQueryPatternOnceWithError(catalogDefinitionReadPattern,
		mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedTable, `relation "multigres.catalog_state" does not exist`, ""))
}

// backendVpidCheckPattern matches createBackendVpidTable's read before it
// writes.
var backendVpidCheckPattern = exactPattern(backendVpidInPlaceSQL)

// addBackendVpidMissing registers createBackendVpidTable's check finding no
// table, once, so the DDL runs.
func addBackendVpidMissing(m *mock.QueryService) {
	m.AddQueryPatternOnce(backendVpidCheckPattern, mock.MakeQueryResult([]string{"coalesce"}, nil))
}

// The patterns of sidecar_state: the read of schemaStateCurrent, and the
// creation of the table, the format write and the hash write of a full
// ensure.
var (
	sidecarStateReadPattern       = exactPattern(sidecarStateSQL)
	sidecarStateCreatePattern     = exactPattern(createSidecarStateSQL)
	sidecarFormatWritePattern     = exactPattern(recordSidecarFormatSQL)
	sidecarDefinitionWritePattern = exactPattern(recordSidecarDefinitionSQL)
)

// sidecarStateResult is the read of a state row finding one with format and
// hash (nil for no hash).
func sidecarStateResult(format int, hash any) *sqltypes.Result {
	return mock.MakeQueryResult([]string{"format_version", "definition_hash"}, [][]any{{format, hash}})
}

// addSidecarStateMissing registers schemaStateCurrent's read failing, once,
// because sidecar_state does not exist.
func addSidecarStateMissing(m *mock.QueryService) {
	m.AddQueryPatternOnceWithError(sidecarStateReadPattern,
		mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedTable, `relation "multigres.sidecar_state" does not exist`, ""))
}

// addSidecarFullEnsure registers what ensureShardSchema runs around a full
// ensure of a shard with no sidecar_state, each once: the read of
// schemaStateCurrent failing on the missing table, then the hash write. The
// sidecar helpers and the transaction are registered separately.
func addSidecarFullEnsure(m *mock.QueryService) {
	addSidecarStateMissing(m)
	m.AddQueryPatternOnce(sidecarDefinitionWritePattern, mock.MakeQueryResult(nil, nil))
}

// addOtherShardSchemaTransaction registers what ensureSchemaTransaction runs
// on a shard other than the catalog shard that has no sidecar_state, each
// once: the lock, the probe, and the creation and format write of
// sidecar_state. No schemaMigration applies to such a shard.
func addOtherShardSchemaTransaction(m *mock.QueryService) {
	addCatalogLock(m)
	addSidecarStateAbsent(m)
	addSidecarStateRecord(m)
}

// addSidecarsInPlace registers, without consuming them, the reads the
// serving-primary hook's ensure makes on a catalog shard whose schema is
// current, so a transition to serving primary writes nothing: the two state
// rows and the probe grant. It also registers the reads of the sidecar
// helpers finding everything in place, which the ensure makes when a test
// registers another state first: a pattern a test registered before it takes
// precedence.
func addSidecarsInPlace(m *mock.QueryService) {
	m.AddQueryPattern(sidecarStateReadPattern, sidecarStateResult(latestSchemaFormat(), catalogShardDefinitionHash))
	addSidecarReadsInPlace(m, nil)
}

// addSidecarReadsInPlace registers, without consuming them, the reads
// ensureShardSchema makes on a catalog shard besides the read of
// sidecar_state, each finding what it looks for in place: those of the
// sidecar helpers, the probe grant and catalog_state. record, when not nil,
// is called with each one that runs.
func addSidecarReadsInPlace(m *mock.QueryService, record func(string)) {
	m.AddQueryPatternWithCallback(regexp.QuoteMeta(shardref.CheckLegacyTypeSQL),
		mock.MakeQueryResult([]string{"legacy", "current"}, [][]any{{false, true}}), record)
	m.AddQueryPatternWithCallback(regexp.QuoteMeta(shardref.CheckTypeSQL),
		mock.MakeQueryResult([]string{"typtype", "relkind"}, [][]any{{"c", "c"}}), record)
	m.AddQueryPatternWithCallback(backendVpidCheckPattern, mock.MakeQueryResult([]string{"coalesce"}, [][]any{{true}}), record)
	m.AddQueryPatternWithCallback(heartbeatColumnsPattern, heartbeatColumnsInPlace(), record)
	m.AddQueryPatternWithCallback(probeGrantPattern, mock.MakeQueryResult(nil, nil), record)
	m.AddQueryPatternWithCallback(catalogDefinitionReadPattern,
		mock.MakeQueryResult([]string{"format_version", "definition_hash"}, [][]any{{latestSchemaFormat(), catalogShardDefinitionHash}}), record)
}

// heartbeatColumnsPattern matches upgradeHeartbeatTable's read of the table's columns.
var heartbeatColumnsPattern = exactPattern(tableschema.ColumnNamesSQL)

// heartbeatColumnsInPlace is that read finding every column, so the upgrade writes nothing.
func heartbeatColumnsInPlace() *sqltypes.Result {
	return mock.MakeQueryResult([]string{"attname"},
		[][]any{{"shard_id"}, {"leader_id"}, {"ts"}, {"quorum_commit_lsn"}, {"quorum_commit_ts"}})
}

// probeGrantPattern matches grantHeartbeatToProbe's statement.
const probeGrantPattern = "GRANT SELECT ON TABLE multigres.heartbeat TO multigres_probe"

func TestCreateSidecarSchema(t *testing.T) {
	tests := []struct {
		name          string
		tableGroup    string
		setupMock     func(m *mock.QueryService)
		expectError   bool
		errorContains string
	}{
		{
			name:       "successful schema creation for default tablegroup",
			tableGroup: constants.DefaultTableGroup,
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("CREATE SCHEMA multigres", mock.MakeQueryResult(nil, nil))
				addSidecarFullEnsure(m)
				m.AddQueryPatternOnce("CREATE TABLE multigres.heartbeat", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE UNLOGGED TABLE IF NOT EXISTS multigres.backend_vpid", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce(heartbeatColumnsPattern, heartbeatColumnsInPlace())
				m.AddQueryPatternOnce(probeGrantPattern, mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE IF NOT EXISTS multigres.pgbackrest_repos", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.current_rule", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("INSERT INTO multigres.current_rule", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.rule_history", mock.MakeQueryResult(nil, nil))
				addBackendVpidMissing(m)
				addCatalogFullEnsure(m)
				addFreshCatalogEnsure(m)
				addShardRefEnsure(m, nil)
				addMigrationTableCreate(m)
				addCatalogMigrationEnsure(m, nil)
			},
			expectError: false,
		},
		{
			name:       "pgbackrest_repos table creation fails",
			tableGroup: constants.DefaultTableGroup,
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("CREATE SCHEMA multigres", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.heartbeat", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnceWithError("CREATE TABLE IF NOT EXISTS multigres.pgbackrest_repos", errors.New("table creation failed"))
			},
			expectError:   true,
			errorContains: "failed to create pgbackrest_repos table",
		},
		{
			name:       "schema creation fails",
			tableGroup: constants.DefaultTableGroup,
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnceWithError("CREATE SCHEMA multigres", errors.New("permission denied"))
			},
			expectError:   true,
			errorContains: "failed to create multigres schema",
		},
		{
			name:       "heartbeat table creation fails",
			tableGroup: constants.DefaultTableGroup,
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("CREATE SCHEMA multigres", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnceWithError("CREATE TABLE multigres.heartbeat", errors.New("table creation failed"))
			},
			expectError:   true,
			errorContains: "failed to create heartbeat table",
		},
		{
			name:       "current_rule table creation fails",
			tableGroup: constants.DefaultTableGroup,
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("CREATE SCHEMA multigres", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.heartbeat", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE IF NOT EXISTS multigres.pgbackrest_repos", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnceWithError("CREATE TABLE multigres.current_rule", errors.New("table creation failed"))
			},
			expectError:   true,
			errorContains: "failed to create current_rule table",
		},
		{
			name:       "current_rule initialization fails",
			tableGroup: constants.DefaultTableGroup,
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("CREATE SCHEMA multigres", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.heartbeat", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE IF NOT EXISTS multigres.pgbackrest_repos", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.current_rule", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnceWithError("INSERT INTO multigres.current_rule", errors.New("insert failed"))
			},
			expectError:   true,
			errorContains: "failed to initialize current_rule",
		},
		{
			name:       "rule_history table creation fails",
			tableGroup: constants.DefaultTableGroup,
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("CREATE SCHEMA multigres", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.heartbeat", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE IF NOT EXISTS multigres.pgbackrest_repos", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.current_rule", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("INSERT INTO multigres.current_rule", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnceWithError("CREATE TABLE multigres.rule_history", errors.New("table creation failed"))
			},
			expectError:   true,
			errorContains: "failed to create rule_history table",
		},
		{
			name:       "catalog schema ensure fails",
			tableGroup: constants.DefaultTableGroup,
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("CREATE SCHEMA multigres", mock.MakeQueryResult(nil, nil))
				addSidecarStateMissing(m)
				m.AddQueryPatternOnce("CREATE TABLE multigres.heartbeat", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE IF NOT EXISTS multigres.pgbackrest_repos", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.current_rule", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("INSERT INTO multigres.current_rule", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.rule_history", mock.MakeQueryResult(nil, nil))
				addShardRefEnsure(m, nil)
				addMigrationTableCreate(m)
				addBackendVpidMissing(m)
				m.AddQueryPatternOnce("CREATE UNLOGGED TABLE IF NOT EXISTS multigres.backend_vpid", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce(heartbeatColumnsPattern, heartbeatColumnsInPlace())
				addCatalogDefinitionMissing(m)
				addCatalogLock(m)
				m.AddQueryPatternOnce(catalogStatePresentPattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{false}}))
				addSidecarStateAbsent(m)
				addSidecarStateCreated(m)
				m.AddQueryPatternOnceWithError("^DROP TABLE IF EXISTS multigres.shard", errors.New("drop failed"))
			},
			expectError:   true,
			errorContains: "failed to apply schema format 1 migration",
		},
		{
			name:       "migration schema ensure fails",
			tableGroup: constants.DefaultTableGroup,
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("CREATE SCHEMA multigres", mock.MakeQueryResult(nil, nil))
				addSidecarStateMissing(m)
				m.AddQueryPatternOnce("CREATE TABLE multigres.heartbeat", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE UNLOGGED TABLE IF NOT EXISTS multigres.backend_vpid", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce(heartbeatColumnsPattern, heartbeatColumnsInPlace())
				m.AddQueryPatternOnce("CREATE TABLE IF NOT EXISTS multigres.pgbackrest_repos", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.current_rule", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("INSERT INTO multigres.current_rule", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.rule_history", mock.MakeQueryResult(nil, nil))
				addBackendVpidMissing(m)
				addCatalogDefinitionMissing(m)
				addFreshCatalogEnsure(m)
				addShardRefEnsure(m, nil)
				addMigrationTableCreate(m)
				addCatalogMigrationEnsure(m, errors.New("add constraint failed"))
			},
			expectError:   true,
			errorContains: "failed to ensure migration schema",
		},
		{
			name:       "non-catalog shard skips catalog schema",
			tableGroup: "commerce",
			setupMock: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("CREATE SCHEMA multigres", mock.MakeQueryResult(nil, nil))
				addSidecarFullEnsure(m)
				addOtherShardSchemaTransaction(m)
				m.AddQueryPatternOnce("CREATE TABLE multigres.heartbeat", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE UNLOGGED TABLE IF NOT EXISTS multigres.backend_vpid", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce(heartbeatColumnsPattern, heartbeatColumnsInPlace())
				m.AddQueryPatternOnce(probeGrantPattern, mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE IF NOT EXISTS multigres.pgbackrest_repos", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.current_rule", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("INSERT INTO multigres.current_rule", mock.MakeQueryResult(nil, nil))
				m.AddQueryPatternOnce("CREATE TABLE multigres.rule_history", mock.MakeQueryResult(nil, nil))
				addBackendVpidMissing(m)
				addShardRefEnsure(m, nil)
				addMigrationTableCreate(m)
			},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pm, mockQueryService := newTestManagerWithMock(t, tt.tableGroup, constants.DefaultShard)

			tt.setupMock(mockQueryService)

			ctx := context.Background()
			err := pm.createSidecarSchema(ctx, testBootstrapPolicy())

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorContains != "" {
					assert.Contains(t, err.Error(), tt.errorContains)
				}
			} else {
				assert.NoError(t, err)
			}
			assert.NoError(t, mockQueryService.ExpectationsWereMet())
		})
	}
}

// TestCreateSidecarSchema_CatalogTablesOnlyOnCatalogShard verifies that every
// shard gets the shard-local sidecar tables, but only the catalog shard
// (default/0-inf) runs the catalog schema ensure and then the migrator's schema
// that depends on it, both as part of ensureShardSchema, after every other
// bootstrap step.
func TestCreateSidecarSchema_CatalogTablesOnlyOnCatalogShard(t *testing.T) {
	shardLocal := []string{
		"CREATE SCHEMA multigres",
		"CREATE TABLE multigres.heartbeat",
		"CREATE TABLE IF NOT EXISTS multigres.pgbackrest_repos",
		"CREATE TABLE multigres.current_rule",
		"INSERT INTO multigres.current_rule",
		"CREATE TABLE multigres.rule_history",
		"CREATE UNLOGGED TABLE IF NOT EXISTS multigres.backend_vpid",
	}
	catalogRef := regexp.MustCompile(`multigres\.(catalog_state|tablegroup|tablegroup_table|shard|shard_index|shard_key|shard_key_column|operation)\b|converge the catalog`)

	tests := []struct {
		name        string
		tableGroup  string
		shard       string
		wantCatalog bool
	}{
		{name: "catalog shard", tableGroup: constants.DefaultTableGroup, shard: constants.DefaultShard, wantCatalog: true},
		{name: "non-default tablegroup", tableGroup: "commerce", shard: "0-80", wantCatalog: false},
		{name: "non-default tablegroup full range", tableGroup: "commerce", shard: constants.DefaultShard, wantCatalog: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pm, mockQueryService := newTestManagerWithMock(t, tt.tableGroup, tt.shard)

			var queries []string
			record := func(q string) { queries = append(queries, q) }
			addShardRefEnsure(mockQueryService, record)
			addCatalogDefinitionMissing(mockQueryService)
			mockQueryService.AddQueryPatternWithCallback(catalogStatePresentPattern,
				mock.MakeQueryResult([]string{"exists"}, [][]any{{false}}), record)
			mockQueryService.AddQueryPatternWithCallback(sidecarStatePresentPattern,
				mock.MakeQueryResult([]string{"exists"}, [][]any{{false}}), record)
			mockQueryService.AddQueryPatternWithCallback(connectionsProbePattern,
				mock.MakeQueryResult([]string{"exists"}, [][]any{{true}}), record)
			mockQueryService.AddQueryPatternWithCallback(".*", mock.MakeQueryResult(nil, nil), record)

			require.NoError(t, pm.createSidecarSchema(context.Background(), testBootstrapPolicy()))

			indexOf := func(want string) int {
				return slices.IndexFunc(queries, func(q string) bool { return strings.Contains(q, want) })
			}
			for _, want := range shardLocal {
				assert.GreaterOrEqual(t, indexOf(want), 0, "expected shard-local statement %q", want)
			}
			// backend_vpid (ensureShardSchema) runs after every other
			// bootstrap step.
			vpid := indexOf("multigres.backend_vpid")
			for _, want := range shardLocal[:len(shardLocal)-1] {
				assert.Less(t, indexOf(want), vpid, "ensureShardSchema must run after %q", want)
			}

			grant := indexOf(probeGrantPattern)
			assert.Greater(t, grant, vpid, "the probe grant must run as part of ensureShardSchema")
			assert.Greater(t, grant, indexOf("CREATE TABLE multigres.heartbeat"), "the probe grant needs the heartbeat table")

			firstCatalog := slices.IndexFunc(queries, catalogRef.MatchString)
			fkey := slices.Index(queries, migration.AddConnectionForeignKeySQL)
			view := indexOf(migration.CreateStatMigrationViewSQL)
			if !tt.wantCatalog {
				assert.Equal(t, -1, firstCatalog, "non-catalog shard must not touch catalog tables: %v", queries)
				assert.Equal(t, -1, fkey, "non-catalog shard must not add the connections foreign key")
				assert.Equal(t, -1, view, "non-catalog shard must not create stat_migration")
				return
			}
			// The catalog ensure runs inside ensureShardSchema, after
			// backend_vpid, and applies the format 1 migration, converges the
			// catalog and inserts the seed rows.
			assert.Greater(t, firstCatalog, vpid, "catalog ensure must run as part of ensureShardSchema")
			for _, stmt := range slices.Concat(schemaMigrations[0].statements, []string{convergeCatalogStubSQL}, catalogSeed) {
				assert.Contains(t, queries, stmt)
			}
			// The migrator's foreign key into multigres.connections and its
			// stat_migration view come right after the catalog commits, so a
			// bootstrap has them before its first backup.
			commit := slices.Index(queries, "COMMIT")
			require.GreaterOrEqual(t, commit, 0, "catalog ensure must commit")
			assert.Greater(t, fkey, commit, "foreign key must be added after the catalog: %v", queries)
			assert.Greater(t, view, fkey, "stat_migration must be created after the foreign key: %v", queries)
			// The definition hash is recorded in both rows once everything
			// it covers is in place, and the probe grant follows.
			assert.Contains(t, queries[len(queries)-4], migration.GrantStatMigrationSQL)
			assert.Equal(t, []string{recordSidecarDefinitionSQL, recordCatalogDefinitionSQL}, queries[len(queries)-3:len(queries)-1])
			assert.Equal(t, grant, len(queries)-1)
		})
	}
}

func TestCreateBackendVpidTableDDL(t *testing.T) {
	pm, mockQueryService := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)
	addBackendVpidMissing(mockQueryService)

	seen := false
	mockQueryService.AddQueryPatternWithCallback("CREATE UNLOGGED TABLE IF NOT EXISTS multigres.backend_vpid", mock.MakeQueryResult(nil, nil), func(q string) {
		seen = true
		assert.Contains(t, q, "ALTER TABLE multigres.backend_vpid SET")
		assert.Contains(t, q, "autovacuum_vacuum_scale_factor = 0")
		assert.Contains(t, q, "autovacuum_vacuum_threshold = 100")
		assert.Contains(t, q, "autovacuum_analyze_scale_factor = 0")
		assert.Contains(t, q, "autovacuum_analyze_threshold = 100")
		assert.Contains(t, q, "REVOKE ALL PRIVILEGES ON TABLE multigres.backend_vpid FROM PUBLIC")
		assert.Contains(t, q, "GRANT SELECT ON TABLE multigres.backend_vpid TO PUBLIC")
		assert.NotContains(t, q, "GRANT SELECT, INSERT")
		assert.NotContains(t, q, "UPDATE, DELETE ON multigres.backend_vpid TO PUBLIC")
	})

	err := pm.createBackendVpidTable(context.Background())
	assert.NoError(t, err)
	assert.True(t, seen, "backend_vpid DDL should run")
}

// A heartbeat table that cannot be upgraded fails the ensure, which keeps the pooler from
// serving as the primary, and stops the steps after it.
func TestEnsureShardSchema_HeartbeatUpgradeFailureBlocks(t *testing.T) {
	pm, m := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)
	// Another binary's hash, so the full ensure runs.
	m.AddQueryPatternOnce(sidecarStateReadPattern, sidecarStateResult(latestSchemaFormat(), "another binary's hash"))
	m.AddQueryPatternOnceWithError(heartbeatColumnsPattern, errors.New("connection reset"))
	addSidecarsInPlace(m)
	var recorded bool
	m.AddQueryPatternWithCallback(sidecarDefinitionWritePattern, mock.MakeQueryResult(nil, nil), func(string) { recorded = true })

	err := pm.ensureShardSchema(t.Context(), nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to upgrade the heartbeat table")
	assert.Contains(t, err.Error(), "connection reset")
	assert.False(t, recorded, "a failed sidecar step records no state")
	assert.NoError(t, m.ExpectationsWereMet())
}

// Without a query service the heartbeat upgrade fails, which fails the ensure.
func TestUpgradeHeartbeatTableWithoutQueryService(t *testing.T) {
	pm, _ := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)
	pm.qsc = nil

	err := pm.upgradeHeartbeatTable(t.Context())

	require.Error(t, err)
	assert.Contains(t, err.Error(), "internal query service unavailable")
}

// A failed probe grant must not stop the rest of the ensure. The catalog shard
// has steps after the grant, so it shows whether they still ran.
func TestEnsureShardSchema_ProbeGrantFailureDoesNotBlock(t *testing.T) {
	pm, mockQueryService := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)

	var queries []string
	record := func(q string) { queries = append(queries, q) }
	addShardRefEnsure(mockQueryService, record)
	addCatalogDefinitionMissing(mockQueryService)
	mockQueryService.AddQueryPatternOnceWithError(probeGrantPattern, errors.New("grant failed"))
	mockQueryService.AddQueryPatternWithCallback(catalogStatePresentPattern,
		mock.MakeQueryResult([]string{"exists"}, [][]any{{false}}), record)
	mockQueryService.AddQueryPatternWithCallback(sidecarStatePresentPattern,
		mock.MakeQueryResult([]string{"exists"}, [][]any{{false}}), record)
	mockQueryService.AddQueryPatternWithCallback(connectionsProbePattern,
		mock.MakeQueryResult([]string{"exists"}, [][]any{{true}}), record)
	mockQueryService.AddQueryPatternWithCallback(".*", mock.MakeQueryResult(nil, nil), record)

	require.NoError(t, pm.ensureShardSchema(context.Background(), nil))
	require.NoError(t, mockQueryService.ExpectationsWereMet(), "the grant should have been attempted")
	assert.Equal(t, recordCatalogDefinitionSQL, queries[len(queries)-1],
		"the full ensure completed, and recorded its hash, before the grant that failed")
}

// TestCreateBackendVpidTable_WritesOnlyWhenNotInPlace checks that
// createBackendVpidTable, which runs on every transition to serving primary,
// writes only when the table is missing or lacks the storage options or grant
// it gives it: its ALTER, REVOKE and GRANT rewrite the table's catalog row even
// when they change nothing.
func TestCreateBackendVpidTable_WritesOnlyWhenNotInPlace(t *testing.T) {
	tests := []struct {
		name      string
		rows      [][]any
		wantWrite bool
	}{
		{name: "missing", rows: nil, wantWrite: true},
		{name: "without the options or grant", rows: [][]any{{false}}, wantWrite: true},
		{name: "in place", rows: [][]any{{true}}, wantWrite: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pm, mockQueryService := newTestManagerWithMock(t, constants.DefaultTableGroup, constants.DefaultShard)
			mockQueryService.AddQueryPattern(backendVpidCheckPattern, mock.MakeQueryResult([]string{"coalesce"}, tt.rows))
			calls := 0
			mockQueryService.AddQueryPatternWithCallback("CREATE UNLOGGED TABLE IF NOT EXISTS multigres.backend_vpid",
				mock.MakeQueryResult(nil, nil), func(string) { calls++ })

			for range 3 {
				require.NoError(t, pm.createBackendVpidTable(context.Background()))
			}
			if tt.wantWrite {
				assert.Equal(t, 3, calls)
			} else {
				assert.Zero(t, calls)
			}
		})
	}
}
