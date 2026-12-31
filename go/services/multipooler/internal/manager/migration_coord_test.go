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

package manager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/tableschema"
)

func TestRunMigrationReconcile(t *testing.T) {
	for _, tt := range []struct {
		name          string
		inRecovery    []bool
		probeError    bool
		probeCode     mtrpcpb.Code
		wantReconcile int
	}{
		{name: "standby skips quietly", inRecovery: []bool{true, true, true}},
		{name: "primary reconciles", inRecovery: []bool{false, false, false}, wantReconcile: 3},
		{name: "promotion resumes reconciliation", inRecovery: []bool{true, false, false}, wantReconcile: 2},
		{name: "demotion stops reconciliation", inRecovery: []bool{false, true, true}, wantReconcile: 1},
		{name: "failed recovery probe remains visible", probeError: true, probeCode: mtrpcpb.Code_UNAVAILABLE},
		{name: "failed precondition probe remains visible", probeError: true, probeCode: mtrpcpb.Code_FAILED_PRECONDITION},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pm, qs := newTestManagerWithMock(t, "default", "0-inf")
				t.Cleanup(func() { require.NoError(t, pm.topoClient.Close()) })
				var logs syncBuffer
				pm.logger = slog.New(slog.NewTextHandler(&logs, nil))
				// Schema setup is covered separately; count only eligibility probes
				// and reconciliation attempts here.
				pm.migrationSchemaEnsured = true
				if tt.probeError {
					qs.AddQueryPatternWithError("SELECT pg_is_in_recovery", mterrors.New(tt.probeCode, "recovery probe unavailable"))
				} else {
					for _, inRecovery := range tt.inRecovery {
						qs.AddQueryPatternOnce("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{inRecovery}}))
					}
				}
				// Fail the load so the coordinator retries it on every eligible tick.
				// This also verifies that actual reconciliation failures stay visible.
				qs.AddQueryPatternWithError("FROM multigres.migration", errors.New("migration load unavailable"))
				ctx, cancel := context.WithCancel(t.Context())
				go pm.runMigrationReconcile(ctx, 10*time.Millisecond)
				time.Sleep(35 * time.Millisecond)
				cancel()
				synctest.Wait()

				require.Equal(t, 3+tt.wantReconcile, qs.AdminQueryCount(), "standby and failed probes must not reach migration queries")
				require.NoError(t, qs.ExpectationsWereMet())
				assert.NotContains(t, logs.String(), "primary operation called on standby instance")
				if tt.probeError {
					assert.Contains(t, logs.String(), "recovery probe unavailable")
					assert.Contains(t, logs.String(), "operation=migration_reconcile")
				} else {
					assert.NotContains(t, logs.String(), "level=ERROR")
				}
				if tt.wantReconcile == 0 {
					assert.Nil(t, pm.migrationCoord, "ineligible ticks must not create a coordinator")
				} else {
					assert.Contains(t, logs.String(), "migration reconcile pass failed")
					assert.Contains(t, logs.String(), "migration load unavailable")
				}
			})
		})
	}
}

// TestRunMigrationReconcile_StandbyDoesNotUpgradeTheMigrationTable: the migration table's
// upgrade writes, so it runs only on a primary. On a standby no tick reads the table's
// columns or alters it, and the schema stays unensured for the primary tenure that follows.
func TestRunMigrationReconcile_StandbyDoesNotUpgradeTheMigrationTable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pm, qs := newTestManagerWithMock(t, "default", "0-inf")
		t.Cleanup(func() { require.NoError(t, pm.topoClient.Close()) })
		require.False(t, pm.migrationSchemaEnsured)
		for range 3 {
			qs.AddQueryPatternOnce("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{true}}))
		}
		ctx, cancel := context.WithCancel(t.Context())
		go pm.runMigrationReconcile(ctx, 10*time.Millisecond)
		time.Sleep(35 * time.Millisecond)
		cancel()
		synctest.Wait()

		require.Equal(t, 3, qs.AdminQueryCount(), "only the recovery probes ran: no column read, no ALTER")
		assert.False(t, pm.migrationSchemaEnsured)
		assert.Nil(t, pm.migrationCoord)
		require.NoError(t, qs.ExpectationsWereMet())
	})
}

func TestMigrationCoordinatorIfPrimary_StandbyStillRejected(t *testing.T) {
	pm, qs := newTestManagerWithMock(t, "default", "0-inf")
	t.Cleanup(func() { require.NoError(t, pm.topoClient.Close()) })
	var logs syncBuffer
	pm.logger = slog.New(slog.NewTextHandler(&logs, nil))
	qs.AddQueryPattern("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{true}}))

	coord, err := pm.MigrationCoordinatorIfPrimary(t.Context())

	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	assert.Nil(t, coord)
	assert.Nil(t, pm.migrationCoord)
	assert.Equal(t, 1, qs.AdminQueryCount())
	assert.True(t, isRoleMismatch(err))
	assert.Empty(t, logs.String(), "a stale migration RPC must be rejected without logging")
}

// managerWithAdvertiseConfig builds a minimal manager for exercising
// targetConnInfo: a record whose topo Hostname is a cluster-internal pod FQDN
// (the address the EXPORT reverse subscription must NOT advertise) plus the
// migration advertise config and slot-feature getter under test. connPoolMgr is
// left nil, so PgUser falls back to the default superuser and the password is
// empty — enough to assert the host/port/user the conninfo advertises.
func managerWithAdvertiseConfig(advertiseHost string, advertisePort int, slotEnabled bool) *MultipoolerManager {
	record := newRecordFromProto(&clustermetadatapb.Multipooler{
		Id:       &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "pooler-1"},
		Hostname: "multipooler-zone1-0.multipooler-zone1.default.svc.cluster.local",
		PortMap:  map[string]int32{"postgres": 6432},
	})
	return &MultipoolerManager{
		logger: newTestLogger(),
		record: record,
		config: &Config{
			MigrationTargetAdvertiseHost: advertiseHost,
			MigrationTargetAdvertisePort: advertisePort,
			SlotBasedReplicationEnabled:  func() bool { return slotEnabled },
		},
	}
}

func TestTargetConnInfo_AdvertisesGatewayAddress(t *testing.T) {
	pm := managerWithAdvertiseConfig("gateway.example.com", 5433, true)

	conninfo, err := pm.targetConnInfo("appdb")
	require.NoError(t, err)

	// Advertises the configured gateway address, not the pooler's topo Hostname.
	// Values are quoted (host/user/password/dbname): see
	// TestTargetConnInfo_QuotesValuesAgainstInjection for why.
	assert.Contains(t, conninfo, "host='gateway.example.com'")
	assert.Contains(t, conninfo, "port=5433")
	assert.Contains(t, conninfo, "user='postgres'")
	assert.Contains(t, conninfo, "dbname='appdb'")
	assert.NotContains(t, conninfo, pm.record.Hostname())
	assert.NotContains(t, conninfo, "6432") // never the pooler's own postgres port
}

func TestTargetConnInfo_ZeroPortUsesGatewayDefault(t *testing.T) {
	pm := managerWithAdvertiseConfig("gateway.example.com", 0, true)

	conninfo, err := pm.targetConnInfo("appdb")
	require.NoError(t, err)
	assert.Contains(t, conninfo, fmt.Sprintf("port=%d", defaultGatewayPostgresPort))
}

// TestTargetConnInfo_QuotesValuesAgainstInjection is the regression test for
// the finding this guards against: TargetDatabase comes from the migration
// row (Migration.TargetDatabase), which an unauthenticated multiadmin caller
// controls (see CreateMigrationRequest). Interpolated unquoted, a database
// name containing a space could inject an extra keyword=value pair — e.g.
// redirecting the whole conninfo (which also carries the real target
// superuser password) to an attacker-controlled host.
func TestTargetConnInfo_QuotesValuesAgainstInjection(t *testing.T) {
	pm := managerWithAdvertiseConfig("gateway.example.com", 5433, true)

	conninfo, err := pm.targetConnInfo("appdb host=attacker.org sslmode=disable")
	require.NoError(t, err)

	// Parse with a real libpq-conninfo parser (not substring matching, which
	// can't distinguish "appears in the text" from "parsed as its own
	// keyword=value pair"): the injected host=attacker.org must land inside
	// dbname's value, never override the real, trusted host.
	cfg, err := pgx.ParseConfig(conninfo)
	require.NoError(t, err)
	assert.Equal(t, "gateway.example.com", cfg.Host, "the real gateway host must win, not the one injected via dbname")
	assert.Equal(t, "appdb host=attacker.org sslmode=disable", cfg.Database, "the injection attempt must parse as part of dbname's literal value")
}

func TestTargetConnInfo_UnsetHostFailsFast(t *testing.T) {
	pm := managerWithAdvertiseConfig("", 0, true)

	_, err := pm.targetConnInfo("appdb")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--migration-target-advertise-host")
}

func TestTargetConnInfo_SlotFeatureOffFailsFast(t *testing.T) {
	pm := managerWithAdvertiseConfig("gateway.example.com", 5432, false)

	_, err := pm.targetConnInfo("appdb")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--enable-slot-based-replication")
}

const migrationUpgradeAlterPattern = `^ALTER TABLE ` + constants.MultigresSchema + `\.migration ADD COLUMN IF NOT EXISTS owner_role `

func TestMigrationCoordinatorIfPrimary_EnsureFailure(t *testing.T) {
	pm, qs := newTestManagerWithMock(t, "default", "0-inf")
	qs.AddQueryPattern("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"recovery"}, [][]any{{false}}))
	addShardRefEnsure(qs, nil)
	qs.AddQueryPattern(exactPattern(tableschema.ColumnNamesSQL), mock.MakeQueryResult([]string{"attname"}, [][]any{{"migration_id"}}))
	failed := errors.New("DDL unavailable")
	qs.AddQueryPatternWithError(migrationUpgradeAlterPattern, failed)
	qs.AddQueryPattern(".*", mock.MakeQueryResult(nil, nil))
	coord, err := pm.MigrationCoordinatorIfPrimary(t.Context())
	require.ErrorIs(t, err, failed)
	require.Nil(t, coord)
	require.False(t, pm.migrationSchemaEnsured)
}

func TestMigrationReconcileEnsuresBeforeLoading(t *testing.T) {
	for _, tc := range []struct {
		name, tableGroup string
		failUpgrade      bool
		want             []string
	}{
		{"catalog primary", "default", false, []string{"upgrade", "load"}},
		{"non-catalog primary upgrades but never loads", "commerce", false, []string{"upgrade"}},
		{"failed upgrade prevents load", "default", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pm, qs := newTestManagerWithMock(t, tc.tableGroup, "0-inf")
				t.Cleanup(func() { require.NoError(t, pm.topoClient.Close()) })
				qs.AddQueryPattern("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"recovery"}, [][]any{{false}}))
				addShardRefEnsure(qs, nil)
				qs.AddQueryPattern(exactPattern(tableschema.ColumnNamesSQL), mock.MakeQueryResult([]string{"attname"}, [][]any{{"migration_id"}}))
				empty := mock.MakeQueryResult(nil, nil)
				var calls []string
				if tc.failUpgrade {
					qs.AddQueryPatternOnceWithError(migrationUpgradeAlterPattern, errors.New("DDL unavailable"))
				} else {
					qs.AddQueryPatternWithCallback(migrationUpgradeAlterPattern, empty, func(string) { calls = append(calls, "upgrade") })
				}
				qs.AddQueryPattern(connectionsProbePattern, mock.MakeQueryResult([]string{"exists"}, [][]any{{tc.tableGroup == "default"}}))
				qs.AddQueryPatternWithCallback("^SELECT m.migration_id, m.migration_phase", empty, func(string) { calls = append(calls, "load") })
				qs.AddQueryPattern(".*", empty)
				ctx, cancel := context.WithCancel(t.Context())
				go pm.runMigrationReconcile(ctx, time.Second)
				time.Sleep(1500 * time.Millisecond)
				cancel()
				synctest.Wait()
				require.Equal(t, tc.want, calls)
				require.NoError(t, qs.ExpectationsWereMet())
				require.Equal(t, !tc.failUpgrade, pm.migrationSchemaEnsured)
			})
		})
	}
}
