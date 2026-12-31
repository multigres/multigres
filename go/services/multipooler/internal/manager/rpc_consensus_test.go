// Copyright 2025 Supabase, Inc.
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

package manager

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/multigres/multigres/go/cmd/pgctld/testutil"
	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/servenv"
	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus/consensustest"
	"github.com/multigres/multigres/go/tools/telemetry"
	"github.com/multigres/multigres/go/tools/viperutil"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	consensusdatapb "github.com/multigres/multigres/go/pb/consensusdata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
)

// recruitTS is a fixed coordinator_initiated_at timestamp used in Recruit test cases.
var recruitTS = timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

// ruleCreatedTS is a distinct timestamp used for ShardRule.CreationTime in
// Promote test cases. Kept different from recruitTS on purpose: if any code
// path reads one field but stores the other, the assertion catches it.
var ruleCreatedTS = timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))

// Reaching Ready includes fsynced config writes, which can take seconds on a loaded CI runner.
const managerReadyTimeout = 30 * time.Second

func requireManagerReady(t *testing.T, pm *MultipoolerManager) {
	t.Helper()
	require.Eventually(t, func() bool {
		return pm.GetState() == ManagerStateReady
	}, managerReadyTimeout, 10*time.Millisecond, "manager should reach Ready state")
}

func setupManagerWithMockDB(t *testing.T, mockQueryService *mock.QueryService, rules consensus.RuleStorer) (*MultipoolerManager, string) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ts, _ := memorytopo.NewServerAndFactory(ctx, "zone1")
	t.Cleanup(func() { ts.Close() })

	pgctldAddr, cleanupPgctld := testutil.StartMockPgctldServer(t, &testutil.MockPgCtldService{})
	t.Cleanup(cleanupPgctld)

	// Create the database in topology with backup location
	database := "testdb"
	addDatabaseToTopo(t, ts, database)

	serviceID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-pooler",
	}
	multipooler := &clustermetadatapb.Multipooler{
		Id:            serviceID,
		Hostname:      "localhost",
		PortMap:       map[string]int32{"grpc": 8080},
		Type:          clustermetadatapb.PoolerType_PRIMARY,
		ServingStatus: clustermetadatapb.PoolerServingStatus_SERVING,
		// A PRIMARY record must name itself as leader (the record invariant).
		RoutingState: &clustermetadatapb.RoutingState{Role: clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY},
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   database,
			TableGroup: constants.DefaultTableGroup,
			Shard:      constants.DefaultShard,
		},
	}
	require.NoError(t, ts.CreateMultipooler(ctx, multipooler))

	tmpDir := t.TempDir()
	multipooler.PoolerDir = tmpDir
	config := &Config{
		TopoClient: ts,
		PgctldAddr: pgctldAddr,
	}
	// Build through the real constructor with the mock query service and fake
	// rule store injected, so the consensus manager (promises rooted at tmpDir
	// via PoolerDir, rule store = the fake) is wired correctly from the start.
	pm, err := NewMultipoolerManagerForTesting(
		t, logger, multipooler, config,
		withMockController(&mockPoolerController{queryService: mockQueryService}),
		withFakeRules(rules),
	)
	require.NoError(t, err)
	t.Cleanup(func() { pm.ShutdownForTest(context.Background()) })

	// Every transition to serving primary ensures the sidecar schemas first;
	// report them in place, so it only reads.
	addSidecarsInPlace(mockQueryService)

	senv := servenv.NewServEnv(viperutil.NewRegistry())
	pm.Start(senv)

	requireManagerReady(t, pm)

	// Create the pg_data directory to simulate initialized data directory
	pgDataDir := tmpDir + "/pg_data"
	err = os.MkdirAll(pgDataDir, 0o755)
	require.NoError(t, err)
	// Create PG_VERSION file to mark it as initialized
	err = os.WriteFile(pgDataDir+"/PG_VERSION", []byte("18\n"), 0o644)
	require.NoError(t, err)
	err = os.WriteFile(pgDataDir+"/postgresql.auto.conf", nil, 0o600)
	require.NoError(t, err)
	t.Setenv(constants.PgDataDirEnvVar, pgDataDir)

	return pm, tmpDir
}

// ============================================================================
// Recruit Tests
// ============================================================================

// expectStandbyRecruitMocks sets up mock expectations for the standby Recruit path:
// saves primary_conninfo, disconnects receiver, and waits for replay to complete.
func expectStandbyRecruitMocks(m *mock.QueryService, lsn string, savedConnInfo string) {
	replStatusCols := []string{"replay_lsn", "receive_lsn", "is_paused", "pause_state", "last_xact_replay_ts", "primary_conninfo", "status", "last_msg_receive_time", "wal_receiver_status_interval", "wal_receiver_timeout"}
	replStatusRow := [][]any{{lsn, lsn, false, "not paused", nil, "", nil, nil, nil, nil}}

	// queryReplayProgress reads replay_lsn, receive_lsn, is_paused, and the startup
	// wait event in one query; waitForReplayComplete compares the LSNs in Go.
	// Since the receiver is stopped before this runs, replay == receive here (and
	// no startup wait event), so it is caught up on the first poll.
	progressCols := []string{"replay_lsn", "receive_lsn", "is_paused", "wait_event_type", "wait_event"}
	progressRow := [][]any{{lsn, lsn, false, nil, nil}}

	// isPrimary check
	m.AddQueryPatternOnce("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"t"}}))
	// readPrimaryConnInfo: return nil (NULL) when no conninfo saved, or the value when set
	var connInfoRow [][]any
	if savedConnInfo == "" {
		connInfoRow = [][]any{{nil}}
	} else {
		connInfoRow = [][]any{{savedConnInfo}}
	}
	m.AddQueryPatternOnce("current_setting.*primary_conninfo", mock.MakeQueryResult([]string{"current_setting"}, connInfoRow))
	// pauseReplication: resetPrimaryConnInfo
	m.AddQueryPatternOnce("ALTER SYSTEM RESET primary_conninfo", mock.MakeQueryResult(nil, nil))
	expectReloadConfig(m)
	// waitForReceiverDisconnect
	m.AddQueryPatternOnce("SELECT COUNT.*pg_stat_wal_receiver", mock.MakeQueryResult([]string{"count", "status", "primary_conninfo"}, [][]any{{int64(0), "", ""}}))
	// queryReplicationStatus (from waitForReceiverDisconnect)
	m.AddQueryPatternOnce("pg_last_wal_replay_lsn", mock.MakeQueryResult(replStatusCols, replStatusRow))
	// resetRestoreCommand: this pooler is becoming a cohort member again
	m.AddQueryPatternOnce("ALTER SYSTEM RESET restore_command", mock.MakeQueryResult(nil, nil))
	expectReloadConfig(m)
	// stopRestoreCommand goes through the mock pgctld gRPC server, not the SQL mock;
	// its default response (nothing found running) requires no setup here.
	// waitForReplayComplete: checkNoWALSource confirms primary_conninfo is empty.
	// Its query is identical to readPrimaryConnInfo's, so this anchored pattern is
	// a second AddQueryPatternOnce (readPrimaryConnInfo consumed the first match
	// above; this one is consumed here).
	m.AddQueryPatternOnce(`^SELECT current_setting\('primary_conninfo', true\)`, mock.MakeQueryResult(
		[]string{"primary_conninfo", "restore_command"}, [][]any{{"", ""}},
	))
	// queryReplayProgress (the only query with pg_stat_activity) reports
	// replay == receive, so signal 1 fires on the first poll.
	m.AddQueryPatternOnce("pg_stat_activity", mock.MakeQueryResult(progressCols, progressRow))
	// Final queryReplicationStatus after replay confirmed caught up
	m.AddQueryPatternOnce("pg_last_wal_replay_lsn", mock.MakeQueryResult(replStatusCols, replStatusRow))
}

// makeRulePosition builds a minimal PoolerPosition with the given coordinator term,
// used to control what fakeRuleStore returns without running postgres queries.
func makeRulePosition(coordinatorTerm int64) *clustermetadatapb.PoolerPosition {
	return &clustermetadatapb.PoolerPosition{
		Position: &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{
			RuleNumber: &clustermetadatapb.RuleNumber{
				CoordinatorTerm: coordinatorTerm,
			},
		}},
		Lsn: "16/B374D848",
	}
}

func TestRecruit(t *testing.T) {
	coordinatorA := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "coordinator-a",
	}
	coordinatorB := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "coordinator-b",
	}

	tests := []struct {
		name                       string
		initialRevocation          *clustermetadatapb.TermRevocation
		ruleStore                  *fakeRuleStore
		req                        *consensusdatapb.RecruitRequest
		setupMocks                 func(*mock.QueryService)
		makeFilesystemReadOnly     bool
		expectError                bool
		expectErrContains          string
		expectPersistedTerm        int64
		expectPersistedCoordinator string
	}{
		{
			name:                       "NilTermRevocation",
			initialRevocation:          &clustermetadatapb.TermRevocation{RevokedBelowTerm: 3},
			ruleStore:                  &fakeRuleStore{},
			req:                        &consensusdatapb.RecruitRequest{TermRevocation: nil},
			setupMocks:                 func(m *mock.QueryService) {},
			expectError:                true,
			expectErrContains:          "term_revocation is required",
			expectPersistedTerm:        3,
			expectPersistedCoordinator: "",
		},
		{
			name:              "SanityCheckRejects_EqualCoordinatorTerm",
			initialRevocation: &clustermetadatapb.TermRevocation{RevokedBelowTerm: 3},
			ruleStore:         &fakeRuleStore{pos: makeRulePosition(5)},
			req: &consensusdatapb.RecruitRequest{
				TermRevocation: &clustermetadatapb.TermRevocation{
					RevokedBelowTerm:       5,
					AcceptedCoordinatorId:  coordinatorA,
					CoordinatorInitiatedAt: recruitTS,
					OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 4},
				},
			},
			setupMocks:                 func(m *mock.QueryService) {},
			expectError:                true,
			expectErrContains:          "is not revoked by outgoing_rule",
			expectPersistedTerm:        3,
			expectPersistedCoordinator: "",
		},
		{
			name:              "SanityCheckRejects_HigherCoordinatorTerm",
			initialRevocation: &clustermetadatapb.TermRevocation{RevokedBelowTerm: 3},
			ruleStore:         &fakeRuleStore{pos: makeRulePosition(7)},
			req: &consensusdatapb.RecruitRequest{
				TermRevocation: &clustermetadatapb.TermRevocation{
					RevokedBelowTerm:       5,
					AcceptedCoordinatorId:  coordinatorA,
					CoordinatorInitiatedAt: recruitTS,
					OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 4},
				},
			},
			setupMocks:                 func(m *mock.QueryService) {},
			expectError:                true,
			expectErrContains:          "is not revoked by outgoing_rule",
			expectPersistedTerm:        3,
			expectPersistedCoordinator: "",
		},
		{
			name:              "StandbySuccess_NewTerm",
			initialRevocation: &clustermetadatapb.TermRevocation{RevokedBelowTerm: 3},
			// Non-nil pos so getCachedConsensusStatus returns a populated ConsensusStatus.
			ruleStore: &fakeRuleStore{pos: makeRulePosition(0)},
			req: &consensusdatapb.RecruitRequest{
				TermRevocation: &clustermetadatapb.TermRevocation{
					RevokedBelowTerm:       7,
					AcceptedCoordinatorId:  coordinatorA,
					CoordinatorInitiatedAt: recruitTS,
					OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
				},
			},
			setupMocks: func(m *mock.QueryService) {
				expectStandbyRecruitMocks(m, "0/2000000", "")
			},
			expectError:                false,
			expectPersistedTerm:        7,
			expectPersistedCoordinator: "coordinator-a",
		},
		{
			name: "StandbySuccess_Idempotent",
			initialRevocation: &clustermetadatapb.TermRevocation{
				RevokedBelowTerm:       7,
				AcceptedCoordinatorId:  coordinatorA,
				CoordinatorInitiatedAt: recruitTS,
				OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
			},
			ruleStore: &fakeRuleStore{pos: makeRulePosition(0)},
			req: &consensusdatapb.RecruitRequest{
				TermRevocation: &clustermetadatapb.TermRevocation{
					RevokedBelowTerm:       7,
					AcceptedCoordinatorId:  coordinatorA,
					CoordinatorInitiatedAt: recruitTS,
					OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
				},
			},
			setupMocks: func(m *mock.QueryService) {
				expectStandbyRecruitMocks(m, "0/3000000", "")
			},
			expectError:                false,
			expectPersistedTerm:        7,
			expectPersistedCoordinator: "coordinator-a",
		},
		{
			name: "StandbyReject_DifferentCoordinator",
			initialRevocation: &clustermetadatapb.TermRevocation{
				RevokedBelowTerm:      7,
				AcceptedCoordinatorId: coordinatorA,
			},
			// WAL check passes; rejection is caught by the stored-term check.
			ruleStore: &fakeRuleStore{pos: makeRulePosition(1)},
			req: &consensusdatapb.RecruitRequest{
				TermRevocation: &clustermetadatapb.TermRevocation{
					RevokedBelowTerm:       7,
					AcceptedCoordinatorId:  coordinatorB,
					CoordinatorInitiatedAt: recruitTS,
					OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
				},
			},
			// ValidateRevocation rejects at step 1 — postgres is never touched.
			setupMocks:                 func(m *mock.QueryService) {},
			expectError:                true,
			expectErrContains:          "already accepted term 7 from coordinator",
			expectPersistedTerm:        7,
			expectPersistedCoordinator: "coordinator-a",
		},
		{
			name:              "StandbyReject_OlderTerm",
			initialRevocation: &clustermetadatapb.TermRevocation{RevokedBelowTerm: 10},
			// WAL check passes; rejection is caught by the stored-term check.
			ruleStore: &fakeRuleStore{pos: makeRulePosition(2)},
			req: &consensusdatapb.RecruitRequest{
				TermRevocation: &clustermetadatapb.TermRevocation{
					RevokedBelowTerm:       5,
					AcceptedCoordinatorId:  coordinatorA,
					CoordinatorInitiatedAt: recruitTS,
					OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 2},
				},
			},
			// ValidateRevocation rejects at step 1 — postgres is never touched.
			setupMocks:                 func(m *mock.QueryService) {},
			expectError:                true,
			expectErrContains:          "already accepted term 10 > requested 5",
			expectPersistedTerm:        10,
			expectPersistedCoordinator: "",
		},
		{
			name:              "PersistFailure_FilesystemReadOnly",
			initialRevocation: &clustermetadatapb.TermRevocation{RevokedBelowTerm: 3},
			ruleStore:         &fakeRuleStore{pos: makeRulePosition(2)},
			req: &consensusdatapb.RecruitRequest{
				TermRevocation: &clustermetadatapb.TermRevocation{
					RevokedBelowTerm:       7,
					AcceptedCoordinatorId:  coordinatorA,
					CoordinatorInitiatedAt: recruitTS,
					OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 2},
				},
			},
			setupMocks: func(m *mock.QueryService) {
				expectStandbyRecruitMocks(m, "0/7000000", "")
			},
			makeFilesystemReadOnly:     true,
			expectError:                true,
			expectErrContains:          "failed to persist term revocation",
			expectPersistedTerm:        3,
			expectPersistedCoordinator: "",
		},
		{
			// Primary node where demoteToStandbyLocked fails because there are no
			// postgres mocks for the demotion queries. Exercises the isPrimary=true
			// branch in Recruit and verifies that nothing is persisted on failure.
			name:              "PrimaryReject_DemotionFails",
			initialRevocation: &clustermetadatapb.TermRevocation{RevokedBelowTerm: 3},
			ruleStore:         &fakeRuleStore{pos: makeRulePosition(0)},
			req: &consensusdatapb.RecruitRequest{
				TermRevocation: &clustermetadatapb.TermRevocation{
					RevokedBelowTerm:       7,
					AcceptedCoordinatorId:  coordinatorA,
					CoordinatorInitiatedAt: recruitTS,
					OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
				},
			},
			setupMocks: func(m *mock.QueryService) {
				// isPrimary returns false for pg_is_in_recovery (not in recovery = primary).
				m.AddQueryPatternOnce("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"f"}}))
				// No further mocks — demoteToStandbyLocked fails on its first query.
			},
			expectError:                true,
			expectErrContains:          "failed to stop replication during recruit",
			expectPersistedTerm:        3,
			expectPersistedCoordinator: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()

			mockQueryService := mock.NewQueryService()
			tt.setupMocks(mockQueryService)

			pm, tmpDir := setupManagerWithMockDB(t, mockQueryService, tt.ruleStore)

			consensustest.SeedTerm(t, tmpDir, tt.initialRevocation)
			_, err := pm.consensusMgr.Promises().Load()
			require.NoError(t, err)

			if tt.makeFilesystemReadOnly {
				require.NoError(t, os.Chmod(tmpDir, 0o555))
				t.Cleanup(func() { _ = os.Chmod(tmpDir, 0o755) })
			}

			resp, err := pm.Recruit(ctx, tt.req)

			if tt.expectError {
				require.Error(t, err)
				if tt.expectErrContains != "" {
					assert.Contains(t, err.Error(), tt.expectErrContains)
				}
				assert.Nil(t, resp)
			} else {
				require.NoError(t, err)
				require.NotNil(t, resp)
				// ConsensusStatus should reflect the newly persisted revocation.
				require.NotNil(t, resp.ConsensusStatus)
				require.NotNil(t, resp.ConsensusStatus.TermRevocation)
				assert.Equal(t, tt.expectPersistedTerm, resp.ConsensusStatus.TermRevocation.GetRevokedBelowTerm())
				// The coordinator reads the availability signals from the response.
				require.NotNil(t, resp.AvailabilityStatus)
				require.NotNil(t, resp.AvailabilityStatus.CohortEligibilityStatus)
			}

			// Verify persisted state matches expectations regardless of success/failure.
			persisted := pm.consensusMgr.Promises().GetInconsistentRevocation()
			assert.Equal(t, tt.expectPersistedTerm, persisted.GetRevokedBelowTerm())
			assert.Equal(t, tt.expectPersistedCoordinator, persisted.GetAcceptedCoordinatorId().GetName())

			assert.NoError(t, mockQueryService.ExpectationsWereMet())
		})
	}

	t.Run("SuspectedDivergence_DoesNotBlockRecruit", func(t *testing.T) {
		// suspectedDivergence is intentionally not a Recruit gate: a node still
		// pending a rewind may participate so multiorch can always form
		// quorum. The actual rewind happens at SetPrimary.
		mockQueryService := mock.NewQueryService()
		pm, _ := setupManagerWithMockDB(t, mockQueryService, &fakeRuleStore{pos: makeRulePosition(0)})
		seedLockCtx, err := pm.actionLock.Acquire(t.Context(), "test-seed")
		require.NoError(t, err)
		_, err = pm.consensusMgr.SetSuspectedDivergence(seedLockCtx, true)
		require.NoError(t, err)
		pm.actionLock.Release(seedLockCtx)

		req := &consensusdatapb.RecruitRequest{
			TermRevocation: &clustermetadatapb.TermRevocation{
				RevokedBelowTerm:       7,
				AcceptedCoordinatorId:  &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "coord"},
				CoordinatorInitiatedAt: recruitTS,
				OutgoingRule:           &clustermetadatapb.RuleNumber{},
			},
		}
		_, err = pm.Recruit(t.Context(), req)
		// We don't require success here (the minimal mock setup doesn't
		// satisfy the full Recruit path); we only assert that suspectedDivergence
		// is no longer the reason for rejection.
		if err != nil {
			assert.NotContains(t, err.Error(), "rewind pending",
				"suspectedDivergence should no longer block Recruit")
		}
	})

	// rulePositionWithLSN builds a minimal PoolerPosition like makeRulePosition,
	// but with a caller-chosen LSN instead of makeRulePosition's fixed one, for
	// tests that need to control the LSN relative to a seeded floor.
	rulePositionWithLSN := func(coordinatorTerm int64, lsn string) *clustermetadatapb.PoolerPosition {
		pos := makeRulePosition(coordinatorTerm)
		pos.Lsn = lsn
		return pos
	}

	t.Run("PositionFloor_RejectsBelowFloor", func(t *testing.T) {
		mockQueryService := mock.NewQueryService()
		expectStandbyRecruitMocks(mockQueryService, "0/1000", "")
		pm, tmpDir := setupManagerWithMockDB(t, mockQueryService, &fakeRuleStore{pos: rulePositionWithLSN(0, "0/1000")})
		consensustest.SeedTerm(t, tmpDir, &clustermetadatapb.TermRevocation{RevokedBelowTerm: 3})
		_, err := pm.consensusMgr.Promises().Load()
		require.NoError(t, err)
		seedRecruitFloor(t, pm, &clustermetadatapb.LsnPosition{Lsn: "0/2000"})

		req := &consensusdatapb.RecruitRequest{
			TermRevocation: &clustermetadatapb.TermRevocation{
				RevokedBelowTerm:       7,
				AcceptedCoordinatorId:  coordinatorA,
				CoordinatorInitiatedAt: recruitTS,
				OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
			},
		}
		resp, err := pm.Recruit(t.Context(), req)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "has not caught up to its recruit position floor")
		assert.Nil(t, resp)
	})

	t.Run("PositionFloor_AppliesToObserverToo", func(t *testing.T) {
		// pos names no cohort members (this pooler is an observer), but the
		// floor applies unconditionally — no cohort-member/observer exemption.
		mockQueryService := mock.NewQueryService()
		pm, tmpDir := setupManagerWithMockDB(t, mockQueryService, &fakeRuleStore{pos: rulePositionWithLSN(0, "0/1000")})
		consensustest.SeedTerm(t, tmpDir, &clustermetadatapb.TermRevocation{RevokedBelowTerm: 3})
		_, err := pm.consensusMgr.Promises().Load()
		require.NoError(t, err)
		seedRecruitFloor(t, pm, &clustermetadatapb.LsnPosition{Lsn: "0/2000"})

		req := &consensusdatapb.RecruitRequest{
			TermRevocation: &clustermetadatapb.TermRevocation{
				RevokedBelowTerm:       7,
				AcceptedCoordinatorId:  coordinatorA,
				CoordinatorInitiatedAt: recruitTS,
				OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
			},
		}
		resp, err := pm.Recruit(t.Context(), req)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "has not caught up to its recruit position floor")
		assert.Nil(t, resp)
	})

	t.Run("PositionFloor_SucceedsAndOmitsFloorOnceCaughtUp", func(t *testing.T) {
		mockQueryService := mock.NewQueryService()
		expectStandbyRecruitMocks(mockQueryService, "0/3000", "")
		pm, tmpDir := setupManagerWithMockDB(t, mockQueryService, &fakeRuleStore{pos: rulePositionWithLSN(0, "0/3000")})
		consensustest.SeedTerm(t, tmpDir, &clustermetadatapb.TermRevocation{RevokedBelowTerm: 3})
		_, err := pm.consensusMgr.Promises().Load()
		require.NoError(t, err)
		seedRecruitFloor(t, pm, &clustermetadatapb.LsnPosition{Lsn: "0/2000"})

		req := &consensusdatapb.RecruitRequest{
			TermRevocation: &clustermetadatapb.TermRevocation{
				RevokedBelowTerm:       7,
				AcceptedCoordinatorId:  coordinatorA,
				CoordinatorInitiatedAt: recruitTS,
				OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
			},
		}
		resp, err := pm.Recruit(t.Context(), req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		// Not cleared in storage (no explicit clearing in this design), but
		// omitted from the built ConsensusStatus since current position
		// already clears it — see ConsensusManager.recruitPositionFloorIfOutstanding.
		assert.Nil(t, resp.ConsensusStatus.GetRecruitBlockedUntil(),
			"a satisfied floor should be omitted from ConsensusStatus")
	})

	t.Run("PositionFloor_EarlyExitSkipsStopReplication", func(t *testing.T) {
		// Zero query mocks registered: if the early, pre-stop-replication
		// floor check (using preStatus) didn't short-circuit before any SQL
		// runs, stopReplicationForRecruit would fail with "no matching query
		// pattern" instead of the expected floor-rejection error.
		mockQueryService := mock.NewQueryService()
		pm, tmpDir := setupManagerWithMockDB(t, mockQueryService, &fakeRuleStore{pos: rulePositionWithLSN(0, "0/1000")})
		consensustest.SeedTerm(t, tmpDir, &clustermetadatapb.TermRevocation{RevokedBelowTerm: 3})
		_, err := pm.consensusMgr.Promises().Load()
		require.NoError(t, err)
		seedRecruitFloor(t, pm, &clustermetadatapb.LsnPosition{Lsn: "0/2000"})

		req := &consensusdatapb.RecruitRequest{
			TermRevocation: &clustermetadatapb.TermRevocation{
				RevokedBelowTerm:       7,
				AcceptedCoordinatorId:  coordinatorA,
				CoordinatorInitiatedAt: recruitTS,
				OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 1},
			},
		}
		resp, err := pm.Recruit(t.Context(), req)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "has not caught up to its recruit position floor")
		assert.Nil(t, resp)
	})
}

// expectStandbyReadyMocks adds the mock responses for the standby-state
// precondition check at the start of Promote(): postgres must be in recovery
// and primary_conninfo must be empty.
func expectStandbyReadyMocks(m *mock.QueryService) {
	m.AddQueryPatternOnce("SELECT pg_is_in_recovery",
		mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"t"}}))
	m.AddQueryPatternOnce("current_setting.*primary_conninfo",
		mock.MakeQueryResult([]string{"current_setting"}, [][]any{{nil}}))
}

// expectLeaderPromoteMocks sets up the postgres query expectations for the leader
// Promote path: check recovery state, pg_promote, wait for promotion, reset conninfo,
// reload config. The WAL position is read from the rule store's cached LSN
// (via beforeStatus.GetCurrentPosition().GetLsn()), not from a separate pg_current_wal_lsn query.
func expectLeaderPromoteMocks(m *mock.QueryService) {
	expectLeaderPromoteMocksWithUnlogged(m, nil)
}

// expectLeaderPromoteMocksWithUnlogged is expectLeaderPromoteMocks plus the
// dropUnloggedTablesAfterPromotion catalog query, which returns the given fully
// qualified unlogged table names (none when nil). Callers that pass user tables
// must also register the matching DROP TABLE patterns.
func expectLeaderPromoteMocksWithUnlogged(m *mock.QueryService, unloggedTables []string) {
	expectStandbyReadyMocks(m)
	// checkPromotionState: postgres is still in recovery (standby before promotion)
	m.AddQueryPatternOnce("SELECT pg_is_in_recovery",
		mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"t"}}))
	// promoteStandbyToPrimary: call pg_promote()
	m.AddQueryPatternOnce("SELECT pg_promote", mock.MakeQueryResult(nil, nil))
	// waitForPromotionComplete: poll until pg_is_in_recovery returns false
	m.AddQueryPatternOnce("SELECT pg_is_in_recovery",
		mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"f"}}))
	// resetPrimaryConnInfo: clear conninfo + reload
	m.AddQueryPatternOnce("ALTER SYSTEM RESET primary_conninfo", mock.MakeQueryResult(nil, nil))
	expectReloadConfig(m)
	// resetRestoreCommand: clear restore_command + reload
	m.AddQueryPatternOnce("ALTER SYSTEM RESET restore_command", mock.MakeQueryResult(nil, nil))
	expectReloadConfig(m)
	// dropUnloggedTablesAfterPromotion: list unlogged tables to inspect.
	rows := make([][]any, len(unloggedTables))
	for i, tbl := range unloggedTables {
		rows[i] = []any{tbl}
	}
	m.AddQueryPatternOnce("relpersistence = 'u'", mock.MakeQueryResult([]string{"format"}, rows))
}

func TestPromote(t *testing.T) {
	// selfID matches the service ID created by setupManagerWithMockDB
	selfID := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-pooler",
	}
	coordinatorA := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "coordinator-a",
	}
	coordinatorB := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "coordinator-b",
	}
	otherPooler := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "other-pooler",
	}

	// recruitedTerm simulates a node that has been recruited for term 7 by coordinatorA.
	recruitedTerm := &clustermetadatapb.TermRevocation{
		RevokedBelowTerm:       7,
		AcceptedCoordinatorId:  coordinatorA,
		CoordinatorInitiatedAt: recruitTS,
		OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 0, LeaderSubterm: 1},
	}
	validProposedRule := &clustermetadatapb.ShardRule{
		RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: 7},
		CohortMembers: []*clustermetadatapb.ID{selfID, otherPooler},
		CoordinatorId: coordinatorA,
		CreationTime:  ruleCreatedTS,
	}

	makeLeaderReq := func() *consensusdatapb.PromoteRequest {
		return &consensusdatapb.PromoteRequest{
			Proposal: &consensusdatapb.CoordinatorProposal{
				TermRevocation: recruitedTerm,
				ProposalLeader: &clustermetadatapb.PoolerAddress{
					Id:           selfID,
					Host:         "pg-primary.internal",
					PostgresPort: 5432,
				},
				ProposedTransition: &clustermetadatapb.RulePosition{Proposal: validProposedRule},
			},
		}
	}

	makeReplicaReq := func() *consensusdatapb.PromoteRequest {
		return &consensusdatapb.PromoteRequest{
			Proposal: &consensusdatapb.CoordinatorProposal{
				TermRevocation: recruitedTerm,
				ProposalLeader: &clustermetadatapb.PoolerAddress{
					Id:           otherPooler,
					Host:         "pg-primary.internal",
					PostgresPort: 5432,
				},
				ProposedTransition: &clustermetadatapb.RulePosition{Proposal: validProposedRule},
			},
		}
	}

	tests := []struct {
		name              string
		initialTerm       *clustermetadatapb.TermRevocation
		ruleStore         *fakeRuleStore
		req               *consensusdatapb.PromoteRequest
		setupMocks        func(*mock.QueryService)
		preRun            func(*testing.T, *MultipoolerManager)
		expectError       bool
		expectErrContains string
		postCheck         func(*testing.T, *MultipoolerManager, *fakeRuleStore)
	}{
		{
			name:              "NilProposal",
			initialTerm:       recruitedTerm,
			ruleStore:         &fakeRuleStore{},
			req:               &consensusdatapb.PromoteRequest{},
			setupMocks:        func(m *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "proposal is required",
		},
		{
			name:        "NilTermRevocation",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{},
			req: &consensusdatapb.PromoteRequest{
				Proposal: &consensusdatapb.CoordinatorProposal{
					ProposalLeader:     &clustermetadatapb.PoolerAddress{Id: selfID, PostgresPort: 5432},
					ProposedTransition: &clustermetadatapb.RulePosition{Proposal: validProposedRule},
				},
			},
			setupMocks:        func(m *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "proposal.term_revocation is required",
		},
		{
			name:        "NilProposalLeader",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{},
			req: &consensusdatapb.PromoteRequest{
				Proposal: &consensusdatapb.CoordinatorProposal{
					TermRevocation:     recruitedTerm,
					ProposedTransition: &clustermetadatapb.RulePosition{Proposal: validProposedRule},
				},
			},
			setupMocks:        func(m *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "proposal.proposal_leader is required",
		},
		{
			// proposal_leader is present but its id is missing. The handler must
			// reject before any postgres work — it can't know who to promote.
			name:        "NilProposalLeaderId",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{},
			req: &consensusdatapb.PromoteRequest{
				Proposal: &consensusdatapb.CoordinatorProposal{
					TermRevocation:     recruitedTerm,
					ProposalLeader:     &clustermetadatapb.PoolerAddress{PostgresPort: 5432},
					ProposedTransition: &clustermetadatapb.RulePosition{Proposal: validProposedRule},
				},
			},
			setupMocks:        func(m *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "proposal.proposal_leader.id is required",
		},
		{
			name:        "ZeroPostgresPort",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{},
			req: &consensusdatapb.PromoteRequest{
				Proposal: &consensusdatapb.CoordinatorProposal{
					TermRevocation:     recruitedTerm,
					ProposalLeader:     &clustermetadatapb.PoolerAddress{Id: selfID},
					ProposedTransition: &clustermetadatapb.RulePosition{Proposal: validProposedRule},
				},
			},
			setupMocks:        func(m *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "proposal.proposal_leader.postgres_port is required",
		},
		{
			name:        "NilProposedRule",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{},
			req: &consensusdatapb.PromoteRequest{
				Proposal: &consensusdatapb.CoordinatorProposal{
					TermRevocation: recruitedTerm,
					ProposalLeader: &clustermetadatapb.PoolerAddress{Id: selfID, PostgresPort: 5432},
				},
			},
			setupMocks:        func(m *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "proposal.proposed_rule is required",
		},
		{
			name:              "TermNotRecruited_StoredLower",
			initialTerm:       &clustermetadatapb.TermRevocation{RevokedBelowTerm: 3},
			ruleStore:         &fakeRuleStore{pos: makeRulePosition(0)},
			req:               makeLeaderReq(),
			setupMocks:        func(m *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "must Recruit before Promote",
		},
		{
			// Stored term (10) is newer than the proposal's term (7): also rejected.
			name:              "TermNotRecruited_StoredHigher",
			initialTerm:       &clustermetadatapb.TermRevocation{RevokedBelowTerm: 10},
			ruleStore:         &fakeRuleStore{pos: makeRulePosition(0)},
			req:               makeLeaderReq(),
			setupMocks:        func(m *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "already accepted term 10 > requested 7",
		},
		{
			// The revocation must revoke ALL terms below the rule being promoted.
			// Here the node was recruited for term 7 (revocation revokes below 7)
			// but the proposal would install a rule at term 9, leaving terms [7,9)
			// non-revoked — so a stale committed rule in that range could be
			// misread as a live leader. Reject.
			name:        "RevocationDoesNotCoverRuleTerm",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{pos: makeRulePosition(0)},
			req: &consensusdatapb.PromoteRequest{
				Proposal: &consensusdatapb.CoordinatorProposal{
					TermRevocation: recruitedTerm, // revokes below 7
					ProposalLeader: &clustermetadatapb.PoolerAddress{Id: selfID, Host: "pg-primary.internal", PostgresPort: 5432},
					ProposedTransition: &clustermetadatapb.RulePosition{Proposal: &clustermetadatapb.ShardRule{
						RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: 9},
						CohortMembers: []*clustermetadatapb.ID{selfID, otherPooler},
						CoordinatorId: coordinatorA,
						CreationTime:  ruleCreatedTS,
					}},
				},
			},
			setupMocks:        func(m *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "must revoke all rules below the new term",
		},
		{
			name:        "WrongCoordinator",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{pos: makeRulePosition(0)},
			req: &consensusdatapb.PromoteRequest{
				Proposal: &consensusdatapb.CoordinatorProposal{
					TermRevocation: &clustermetadatapb.TermRevocation{
						RevokedBelowTerm:       7,
						AcceptedCoordinatorId:  coordinatorB,
						CoordinatorInitiatedAt: recruitTS,
						OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 0, LeaderSubterm: 1},
					},
					ProposalLeader:     &clustermetadatapb.PoolerAddress{Id: selfID, PostgresPort: 5432},
					ProposedTransition: &clustermetadatapb.RulePosition{Proposal: validProposedRule},
				},
			},
			setupMocks:        func(m *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "already accepted term 7 from coordinator",
		},
		{
			name:        "WALAheadOfTerm",
			initialTerm: recruitedTerm,
			// fakeRuleStore returns a position with coordinator_term == 7:
			// ValidateRevocation rejects because committed rule term >= revoked_below_term.
			ruleStore:         &fakeRuleStore{pos: makeRulePosition(7)},
			req:               makeLeaderReq(),
			setupMocks:        func(m *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "is not revoked by outgoing_rule",
		},
		{
			name:        "LeaderSuccess",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{pos: makeRulePosition(0)},
			req:         makeLeaderReq(),
			setupMocks: func(m *mock.QueryService) {
				expectLeaderPromoteMocks(m)
			},
			// Verify the promotion was recorded with the right coordinator term and WAL
			// position, and that the health streamer was updated for write traffic.
			preRun: func(t *testing.T, pm *MultipoolerManager) {
				// Pre-set so we can verify clearResignedLeaderAtTerm ran.
				lockCtx, err := pm.actionLock.Acquire(t.Context(), "test-seed")
				require.NoError(t, err)
				require.NoError(t, pm.consensusMgr.SetResignedLeaderAtTerm(lockCtx, &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 7}}}))
				pm.actionLock.Release(lockCtx)
			},
			postCheck: func(t *testing.T, pm *MultipoolerManager, rs *fakeRuleStore) {
				update := rs.assertPromoteRecorded(t)
				assert.Equal(t, int64(7), update.GetTermNumber())
				assert.True(t, proto.Equal(coordinatorA, update.GetCoordinatorID()))
				assert.True(t, proto.Equal(selfID, update.GetLeaderID()))
				assert.Len(t, update.GetCohortMembers(), 2)
				// walPosition comes from beforeStatus.GetCurrentPosition().GetLsn(),
				// which is the rule store's cached LSN at the time of the Promote call.
				assert.Equal(t, makeRulePosition(0).Lsn, update.GetWALPosition())
				assert.Nil(t, update.GetDurabilityPolicy())
				assert.Empty(t, update.GetAcceptedMembers())

				// The CAS baseline must come from the revocation's own
				// outgoing_rule (what the coordinator asserted at Recruit
				// time), not a local read — see rpc_consensus.go's
				// WithPreviousRule call.
				previous := update.GetPreviousRule()
				require.NotNil(t, previous, "Promote should set a previous-rule CAS")
				assert.Zero(t, commonconsensus.CompareRuleNumbers(recruitedTerm.GetOutgoingRule(), previous))
				assert.False(t, update.GetSkipOutgoingQuorum())

				state := pm.healthStreamer.getState()
				require.NotNil(t, state.RoutingState)
				assert.Equal(t, clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY, state.RoutingState.GetRole())
				assert.Equal(t, int64(7), state.RoutingState.GetRule().GetCoordinatorTerm())

				assert.Equal(t, int64(0), pm.consensusMgr.ResignedLeaderAtTerm(), "clearResignedLeaderAtTerm should have cleared the term")

				// ReplicationPrimary should advertise this pooler as the primary
				// at the proposalLeader's host/port. Coordinators reading this
				// pooler's health stream see (self, host, port).
				rp := pm.consensusMgr.GetReplicationPrimary()
				require.NotNil(t, rp)
				require.NotNil(t, rp.GetPrimary())
				assert.True(t, proto.Equal(selfID, rp.GetPrimary().GetId()))
				assert.Equal(t, "pg-primary.internal", rp.GetPrimary().GetHost())
				assert.Equal(t, int32(5432), rp.GetPrimary().GetPostgresPort())
			},
		},
		{
			name:        "LeaderSkipsOutgoingQuorum",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{pos: makeRulePosition(0)},
			req: func() *consensusdatapb.PromoteRequest {
				req := makeLeaderReq()
				req.Proposal.SkipOutgoingQuorum = true
				return req
			}(),
			setupMocks: func(m *mock.QueryService) {
				expectLeaderPromoteMocks(m)
			},
			postCheck: func(t *testing.T, _ *MultipoolerManager, rs *fakeRuleStore) {
				assert.True(t, rs.assertPromoteRecorded(t).GetSkipOutgoingQuorum())
			},
		},
		{
			// GUC application (syncStandby.SetPolicy inside UpdateRule) fails before
			// pg_promote is called. Promote must return an error without promoting, since
			// a misconfigured GUC would allow the primary to accept writes without the
			// required sync acknowledgment. GUC application now lives inside UpdateRule,
			// so we simulate the failure via fakeRuleStore.updateErr.
			name:        "LeaderGUCFailure",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{pos: makeRulePosition(0), updateErr: errors.New("pre-promote GUC: GUC write failed")},
			req:         makeLeaderReq(),
			setupMocks: func(m *mock.QueryService) {
				expectStandbyReadyMocks(m)
				// checkPromotionState: standby. UpdateRule then fails (no pg_promote called).
				m.AddQueryPatternOnce("SELECT pg_is_in_recovery",
					mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"t"}}))
			},
			expectError:       true,
			expectErrContains: "promote failed: could not write rule",
		},
		{
			// postgres is already primary (not in recovery): the standby-state
			// precondition check rejects the proposal. The coordinator must
			// re-Recruit before calling Promote again.
			name:        "LeaderAlreadyPromoted",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{pos: makeRulePosition(0)},
			req:         makeLeaderReq(),
			setupMocks: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("SELECT pg_is_in_recovery",
					mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"f"}}))
			},
			expectError:       true,
			expectErrContains: "not in standby mode",
		},
		{
			// primary_conninfo is set (Promote may have already succeeded):
			// caught by the standby-state precondition check.
			name:        "PromoteFails_PrimaryConninfoSet",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{pos: makeRulePosition(0)},
			req:         makeLeaderReq(),
			setupMocks: func(m *mock.QueryService) {
				m.AddQueryPatternOnce("SELECT pg_is_in_recovery",
					mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"t"}}))
				m.AddQueryPatternOnce("current_setting.*primary_conninfo",
					mock.MakeQueryResult([]string{"current_setting"}, [][]any{{"host=primary port=5432"}}))
			},
			expectError:       true,
			expectErrContains: "primary_conninfo is set",
		},
		{
			// proposal_leader is some other pooler: Promote is leader-only, so
			// it must reject this and direct the coordinator to use
			// SetPrimary for followers. The identity check runs before any
			// postgres queries, so no mocks are needed.
			name:              "RejectedWhenNotDesignatedLeader",
			initialTerm:       recruitedTerm,
			ruleStore:         &fakeRuleStore{pos: makeRulePosition(0)},
			req:               makeReplicaReq(),
			setupMocks:        func(_ *mock.QueryService) {},
			expectError:       true,
			expectErrContains: "non-leaders should be told via SetPrimary",
		},
		{
			// DurabilityPolicy is structurally invalid (RequiredCount=0 violates
			// AT_LEAST_N's invariant). syncConfigFromProposedRule fails before
			// any postgres GUCs are written; Promote must propagate the error.
			name:        "InvalidDurabilityPolicy",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{pos: makeRulePosition(0)},
			req: &consensusdatapb.PromoteRequest{
				Proposal: &consensusdatapb.CoordinatorProposal{
					TermRevocation: recruitedTerm,
					ProposalLeader: &clustermetadatapb.PoolerAddress{
						Id:           selfID,
						Host:         "pg-primary.internal",
						PostgresPort: 5432,
					},
					ProposedTransition: &clustermetadatapb.RulePosition{Proposal: &clustermetadatapb.ShardRule{
						RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: 7},
						CohortMembers: []*clustermetadatapb.ID{selfID, otherPooler},
						CoordinatorId: coordinatorA,
						CreationTime:  ruleCreatedTS,
						DurabilityPolicy: &clustermetadatapb.DurabilityPolicy{
							QuorumType:    clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N,
							RequiredCount: 0,
						},
					}},
				},
			},
			setupMocks: func(m *mock.QueryService) {
				expectStandbyReadyMocks(m)
				// checkPromotionState: standby.
				m.AddQueryPatternOnce("SELECT pg_is_in_recovery",
					mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"t"}}))
			},
			expectError:       true,
			expectErrContains: "durability policy has missing or invalid fields",
		},
		{
			// fakeRuleStore.updateErrAfterHook returns an error after the postgres
			// promote has already happened. Promote must propagate that error
			// rather than mark the promotion successful — the rule write is
			// the durability gate, and a failure here means the new primary
			// hasn't satisfied sync replication.
			//
			// This also exercises the promotionHook clearing resignation
			// before the failure: postCheck confirms resignation is
			// re-established rather than lost (see rpc_consensus.go's defer
			// in promoteLocked). Uses a custom revocation at outgoing term 3
			// (rather than the shared recruitedTerm/makeLeaderReq, both fixed
			// at outgoing term 0) so beforeStatus's decided position is
			// non-zero: term 0 is indistinguishable from "not resigned" (see
			// ConsensusManager.LeadershipStatus), so a term-0 baseline would
			// pass this check without actually exercising it.
			name:        "UpdateRuleFails",
			initialTerm: recruitedTerm,
			ruleStore: &fakeRuleStore{
				pos:                makeRulePosition(3),
				updateErrAfterHook: errors.New("rule store offline"),
			},
			req: &consensusdatapb.PromoteRequest{
				Proposal: &consensusdatapb.CoordinatorProposal{
					TermRevocation: &clustermetadatapb.TermRevocation{
						RevokedBelowTerm:       7,
						AcceptedCoordinatorId:  coordinatorA,
						CoordinatorInitiatedAt: recruitTS,
						OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 3},
					},
					ProposalLeader:     &clustermetadatapb.PoolerAddress{Id: selfID, Host: "pg-primary.internal", PostgresPort: 5432},
					ProposedTransition: &clustermetadatapb.RulePosition{Proposal: validProposedRule},
				},
			},
			setupMocks: func(m *mock.QueryService) {
				expectLeaderPromoteMocks(m)
			},
			expectError:       true,
			expectErrContains: "promote failed: could not write rule",
			postCheck: func(t *testing.T, pm *MultipoolerManager, rs *fakeRuleStore) {
				status := pm.consensusMgr.LeadershipStatus()
				require.NotNil(t, status, "resignation must be re-set after a failed promote")
				assert.Equal(t, int64(3), status.LeaderTerm)
				assert.Equal(t, clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION, status.Signal)
			},
		},
		{
			// Slot-based replication enabled: a follower physical-slot failure
			// inside manageLogicalFailoverSlots must abort the promotion before
			// pg_promote is ever called. No pg_promote-related mocks are
			// registered here, so reaching that code would fail the mock
			// expectations check below and prove the abort.
			name:        "LeaderSlotManagementFailure",
			initialTerm: recruitedTerm,
			ruleStore:   &fakeRuleStore{pos: makeRulePosition(0)},
			req:         makeLeaderReq(),
			setupMocks: func(m *mock.QueryService) {
				expectStandbyReadyMocks(m)
				// checkPromotionState: standby.
				m.AddQueryPatternOnce("SELECT pg_is_in_recovery",
					mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"t"}}))
				// manageLogicalFailoverSlots: ensureFollowerPhysicalSlots fails
				// checking the one follower's slot (self is skipped).
				m.AddQueryPatternOnceWithError("SELECT EXISTS", errors.New("boom"))
			},
			preRun: func(t *testing.T, pm *MultipoolerManager) {
				enableSlotBasedReplication(pm)
			},
			expectError:       true,
			expectErrContains: "ensure physical slot",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()

			mockQueryService := mock.NewQueryService()
			tt.setupMocks(mockQueryService)

			pm, tmpDir := setupManagerWithMockDB(t, mockQueryService, tt.ruleStore)

			consensustest.SeedTerm(t, tmpDir, tt.initialTerm)
			_, err := pm.consensusMgr.Promises().Load()
			require.NoError(t, err)

			if tt.preRun != nil {
				tt.preRun(t, pm)
			}

			resp, err := pm.Promote(ctx, tt.req)

			if tt.expectError {
				require.Error(t, err)
				if tt.expectErrContains != "" {
					assert.Contains(t, err.Error(), tt.expectErrContains)
				}
				assert.Nil(t, resp)
			} else {
				require.NoError(t, err)
				require.NotNil(t, resp)
				require.NotNil(t, resp.ConsensusStatus)
			}
			if tt.postCheck != nil {
				tt.postCheck(t, pm, tt.ruleStore)
			}

			require.Eventually(t, func() bool {
				return mockQueryService.ExpectationsWereMet() == nil
			}, time.Second, time.Millisecond, "mock expectations not met after promotion")
		})
	}
}

// TestPromote_LogicalFailoverMetricGating verifies that
// mg.pooler.logical_failover.duration/count are recorded only when
// slot-based replication is enabled for the promotion — with the flag off,
// manageLogicalFailoverSlots is a near-instant no-op and must not emit a
// misleading status=success sample.
func TestPromote_LogicalFailoverMetricGating(t *testing.T) {
	selfID := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "test-pooler"}
	coordinatorA := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "coordinator-a"}
	otherPooler := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "other-pooler"}

	recruitedTerm := &clustermetadatapb.TermRevocation{
		RevokedBelowTerm:       7,
		AcceptedCoordinatorId:  coordinatorA,
		CoordinatorInitiatedAt: recruitTS,
		OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 0, LeaderSubterm: 1},
	}
	req := &consensusdatapb.PromoteRequest{
		Proposal: &consensusdatapb.CoordinatorProposal{
			TermRevocation: recruitedTerm,
			ProposalLeader: &clustermetadatapb.PoolerAddress{Id: selfID, Host: "pg-primary.internal", PostgresPort: 5432},
			ProposedTransition: &clustermetadatapb.RulePosition{Proposal: &clustermetadatapb.ShardRule{
				RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: 7},
				CohortMembers: []*clustermetadatapb.ID{selfID, otherPooler},
				CoordinatorId: coordinatorA,
				CreationTime:  ruleCreatedTS,
			}},
		},
	}

	// collectMetricNames returns the set of OTel metric names that have at
	// least one recorded data point (a synchronous instrument that was never
	// Record/Add-ed to does not appear in a collection at all).
	collectMetricNames := func(t *testing.T, reader interface {
		Collect(ctx context.Context, rm *metricdata.ResourceMetrics) error
	},
	) map[string]bool {
		t.Helper()
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(t.Context(), &rm))
		names := map[string]bool{}
		for _, sm := range rm.ScopeMetrics {
			for _, mm := range sm.Metrics {
				names[mm.Name] = true
			}
		}
		return names
	}

	t.Run("not recorded when slot-based replication is disabled", func(t *testing.T) {
		setup := telemetry.SetupTestTelemetry(t)
		require.NoError(t, setup.Telemetry.InitTelemetry(t.Context(), "test-multipooler"))

		m := mock.NewQueryService()
		expectLeaderPromoteMocks(m)
		pm, tmpDir := setupManagerWithMockDB(t, m, &fakeRuleStore{pos: makeRulePosition(0)})
		consensustest.SeedTerm(t, tmpDir, recruitedTerm)
		_, err := pm.consensusMgr.Promises().Load()
		require.NoError(t, err)

		// Slot-based replication is left disabled (the default).
		_, err = pm.Promote(t.Context(), req)
		require.NoError(t, err)

		names := collectMetricNames(t, setup.MetricReader)
		assert.False(t, names["mg.pooler.logical_failover.duration"],
			"duration must not be recorded when slot-based replication is disabled")
		assert.False(t, names["mg.pooler.logical_failover.count"],
			"count must not be recorded when slot-based replication is disabled")
	})

	t.Run("recorded when slot-based replication is enabled", func(t *testing.T) {
		setup := telemetry.SetupTestTelemetry(t)
		require.NoError(t, setup.Telemetry.InitTelemetry(t.Context(), "test-multipooler"))

		m := mock.NewQueryService()
		expectLeaderPromoteMocks(m)
		// manageLogicalFailoverSlots: ensureFollowerPhysicalSlots (one follower,
		// self skipped), setSynchronizedStandbySlots, then the advisory
		// unready-slot check (all ready).
		m.AddQueryPatternOnce("SELECT EXISTS", mock.MakeQueryResult([]string{"exists"}, [][]any{{false}}))
		m.AddQueryPatternOnce("pg_create_physical_replication_slot", mock.MakeQueryResult(nil, nil))
		m.AddQueryPatternOnce("ALTER SYSTEM SET synchronized_standby_slots", mock.MakeQueryResult(nil, nil))
		expectReloadConfig(m)
		m.AddQueryPatternOnce("string_agg", mock.MakeQueryResult([]string{"count", "names"}, [][]any{{"0", ""}}))

		pm, tmpDir := setupManagerWithMockDB(t, m, &fakeRuleStore{pos: makeRulePosition(0)})
		consensustest.SeedTerm(t, tmpDir, recruitedTerm)
		_, err := pm.consensusMgr.Promises().Load()
		require.NoError(t, err)
		enableSlotBasedReplication(pm)

		_, err = pm.Promote(t.Context(), req)
		require.NoError(t, err)

		names := collectMetricNames(t, setup.MetricReader)
		assert.True(t, names["mg.pooler.logical_failover.duration"],
			"duration must be recorded when slot-based replication is enabled")
		assert.True(t, names["mg.pooler.logical_failover.count"],
			"count must be recorded when slot-based replication is enabled")
	})
}

// TestPromoteDropsUnloggedTables verifies the post-promotion unlogged-table
// sweep: user tables are dropped, backend_vpid is preserved, and a drop blocked
// by a dependency is logged without failing the promotion.
func TestPromoteDropsUnloggedTables(t *testing.T) {
	selfID := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "test-pooler"}
	coordinatorA := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "coordinator-a"}
	otherPooler := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "other-pooler"}

	recruitedTerm := &clustermetadatapb.TermRevocation{
		RevokedBelowTerm:       7,
		AcceptedCoordinatorId:  coordinatorA,
		CoordinatorInitiatedAt: recruitTS,
		OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 0, LeaderSubterm: 1},
	}
	req := &consensusdatapb.PromoteRequest{
		Proposal: &consensusdatapb.CoordinatorProposal{
			TermRevocation: recruitedTerm,
			ProposalLeader: &clustermetadatapb.PoolerAddress{Id: selfID, Host: "pg-primary.internal", PostgresPort: 5432},
			ProposedTransition: &clustermetadatapb.RulePosition{Proposal: &clustermetadatapb.ShardRule{
				RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: 7},
				CohortMembers: []*clustermetadatapb.ID{selfID, otherPooler},
				CoordinatorId: coordinatorA,
				CreationTime:  ruleCreatedTS,
			}},
		},
	}

	runPromote := func(t *testing.T, setupMocks func(*mock.QueryService)) (*mock.QueryService, error) {
		m := mock.NewQueryService()
		setupMocks(m)
		pm, tmpDir := setupManagerWithMockDB(t, m, &fakeRuleStore{pos: makeRulePosition(0)})
		consensustest.SeedTerm(t, tmpDir, recruitedTerm)
		_, err := pm.consensusMgr.Promises().Load()
		require.NoError(t, err)
		_, err = pm.Promote(t.Context(), req)
		return m, err
	}

	t.Run("drops user tables and preserves backend vpid", func(t *testing.T) {
		var mu sync.Mutex
		var dropped []string
		m, err := runPromote(t, func(m *mock.QueryService) {
			expectLeaderPromoteMocksWithUnlogged(m, []string{"public.foo", "public.bar", "multigres.backend_vpid"})
			m.AddQueryPatternWithCallback("DROP TABLE ", mock.MakeQueryResult(nil, nil), func(q string) {
				mu.Lock()
				dropped = append(dropped, strings.TrimPrefix(q, "DROP TABLE "))
				mu.Unlock()
			})
		})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(dropped) == 2
		}, time.Second, 10*time.Millisecond, "expected user-created unlogged tables to be dropped")
		mu.Lock()
		assert.ElementsMatch(t, []string{"public.foo", "public.bar"}, dropped)
		assert.NotContains(t, dropped, "multigres.backend_vpid")
		mu.Unlock()
		assert.NoError(t, m.ExpectationsWereMet())
	})

	t.Run("dependency-blocked drop does not fail promotion", func(t *testing.T) {
		m, err := runPromote(t, func(m *mock.QueryService) {
			expectLeaderPromoteMocksWithUnlogged(m, []string{"public.has_view"})
			m.AddQueryPatternWithError(`DROP TABLE public\.has_view`,
				errors.New("cannot drop table public.has_view because other objects depend on it"))
		})
		require.NoError(t, err, "best-effort drop must not fail the promotion")
		assert.NoError(t, m.ExpectationsWereMet())
	})

	// Regression for the TestUnloggedTablesAfterFailover flake: the async sweep
	// must run on a manager-lifetime context, not the promotion request context.
	// gRPC cancels the request context the instant Promote() returns, so a sweep
	// bound to it aborts every DROP with "context canceled" and leaves the (already
	// emptied) unlogged tables in place. Here we cancel the request context right
	// after Promote returns and assert the DROP still sees a live context.
	t.Run("sweep survives cancellation of the promotion request context", func(t *testing.T) {
		reqCtx, cancelReq := context.WithCancel(context.Background())
		proceed := make(chan struct{})
		dropCtxErr := make(chan error, 1)

		m := mock.NewQueryService()
		expectLeaderPromoteMocksWithUnlogged(m, []string{"public.foo"})
		m.AddQueryPatternWithContextCallback(`DROP TABLE public\.foo`,
			mock.MakeQueryResult(nil, nil),
			func(ctx context.Context, _ string) {
				<-proceed // block until the caller has canceled the request context
				dropCtxErr <- ctx.Err()
			})

		pm, tmpDir := setupManagerWithMockDB(t, m, &fakeRuleStore{pos: makeRulePosition(0)})
		consensustest.SeedTerm(t, tmpDir, recruitedTerm)
		_, err := pm.consensusMgr.Promises().Load()
		require.NoError(t, err)

		_, err = pm.Promote(reqCtx, req)
		require.NoError(t, err)

		// Mimic gRPC tearing down the request context once the RPC returns, then
		// unblock the sweep so it issues its DROP under the (now-canceled) request
		// context's shadow.
		cancelReq()
		close(proceed)

		select {
		case ctxErr := <-dropCtxErr:
			assert.NoError(t, ctxErr,
				"unlogged-table sweep ran on the canceled request context instead of a manager-lifetime one")
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for the post-promotion unlogged-table drop")
		}
	})
}

func TestAvailabilityStatus(t *testing.T) {
	t.Run("buildAvailabilityStatus publishes cohort eligibility with no leadership status when no resignation is set", func(t *testing.T) {
		pm := newTestManager(t)
		av := pm.buildAvailabilityStatus()
		require.NotNil(t, av)
		assert.Nil(t, av.LeadershipStatus)
		require.NotNil(t, av.CohortEligibilityStatus)
		assert.Equal(t, clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_ELIGIBLE, av.CohortEligibilityStatus.Signal)
	})

	t.Run("resignedLeaderAtTerm set adds a LeadershipStatus alongside cohort eligibility", func(t *testing.T) {
		pm := newTestManager(t, withResignedLeaderAtTerm(7))
		av := pm.buildAvailabilityStatus()
		require.NotNil(t, av)
		require.NotNil(t, av.LeadershipStatus)
		assert.Equal(t, int64(7), av.LeadershipStatus.LeaderTerm)
		assert.Equal(t, clustermetadatapb.LeadershipSignal_LEADERSHIP_SIGNAL_REQUESTING_DEMOTION, av.LeadershipStatus.Signal)
		require.NotNil(t, av.CohortEligibilityStatus)
		assert.Equal(t, clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_ELIGIBLE, av.CohortEligibilityStatus.Signal)
	})

	t.Run("no resignation -> no LeadershipStatus but keeps cohort eligibility", func(t *testing.T) {
		pm := newTestManager(t)
		av := pm.buildAvailabilityStatus()
		require.NotNil(t, av)
		assert.Nil(t, av.LeadershipStatus)
		require.NotNil(t, av.CohortEligibilityStatus)
	})

	t.Run("SetCohortEligibility flips the signal", func(t *testing.T) {
		pm := newTestManager(t)
		lockCtx, err := pm.actionLock.Acquire(t.Context(), "test")
		require.NoError(t, err)
		require.NoError(t, pm.consensusMgr.SetCohortEligibility(lockCtx, clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE))
		pm.actionLock.Release(lockCtx)
		av := pm.buildAvailabilityStatus()
		require.NotNil(t, av)
		require.NotNil(t, av.CohortEligibilityStatus)
		assert.Equal(t, clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE, av.CohortEligibilityStatus.Signal)
	})

	t.Run("suspectedDivergence is published", func(t *testing.T) {
		pm := newTestManager(t)
		assert.False(t, pm.buildAvailabilityStatus().SuspectedDivergence, "defaults to false")
		lockCtx, err := pm.actionLock.Acquire(t.Context(), "test-seed")
		require.NoError(t, err)
		_, err = pm.consensusMgr.SetSuspectedDivergence(lockCtx, true)
		require.NoError(t, err)
		pm.actionLock.Release(lockCtx)
		assert.True(t, pm.buildAvailabilityStatus().SuspectedDivergence, "reflects the in-memory flag")
	})
}

// TestRecruitRejectsWhileCohortIneligible verifies that a node advertising
// COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE (raised on a deliberate exit such as
// graceful shutdown) refuses recruitment with FAILED_PRECONDITION, so a leaving
// node is never pulled into a new term — regardless of whether the coordinator
// observed the eligibility signal on the health stream in time.
func TestRecruitRejectsWhileCohortIneligible(t *testing.T) {
	pm := newTestManager(t)

	lockCtx, err := pm.actionLock.Acquire(t.Context(), "seed-ineligible")
	require.NoError(t, err)
	require.NoError(t, pm.consensusMgr.SetCohortEligibility(lockCtx,
		clustermetadatapb.CohortEligibilitySignal_COHORT_ELIGIBILITY_SIGNAL_INELIGIBLE))
	pm.actionLock.Release(lockCtx)

	// A non-nil TermRevocation is required to reach the eligibility guard (the
	// nil-revocation check precedes it); its contents are irrelevant because the
	// guard rejects before any revocation validation.
	_, err = pm.Recruit(t.Context(), &consensusdatapb.RecruitRequest{
		TermRevocation: &clustermetadatapb.TermRevocation{RevokedBelowTerm: 7},
	})
	require.Error(t, err)
	require.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
	require.ErrorContains(t, err, "cohort-ineligible")
}

// TestSetResignedLeaderAtTerm_BroadcastsOnChange verifies that setting the
// resignation term broadcasts to subscribers on change so the coordinator
// sees the signal without waiting for the next periodic snapshot, and does
// NOT broadcast when the value is unchanged (idempotent calls are cheap).
func TestSetResignedLeaderAtTerm_BroadcastsOnChange(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	id := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "test"}
	streamer := newHealthStreamer(logger, id, "tg", "0")
	pm := &MultipoolerManager{
		actionLock:   actionlock.NewActionLock(),
		consensusMgr: consensus.NewManagerForTesting(t, id, consensus.NewConsensusPromises("", id), &fakeRuleStore{}, streamer),
	}

	// Subscribe so we can observe broadcasts.
	_, ch := streamer.subscribe()
	drain := func() int {
		n := 0
		for {
			select {
			case <-ch:
				n++
			default:
				return n
			}
		}
	}
	drain() // discard the initial state delivered by subscribe.

	lockCtx, err := pm.actionLock.Acquire(t.Context(), "test")
	require.NoError(t, err)
	defer pm.actionLock.Release(lockCtx)

	require.NoError(t, pm.consensusMgr.SetResignedLeaderAtTerm(lockCtx, &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 5}}}))
	assert.Equal(t, 1, drain(), "first call should broadcast on change from 0 to 5")

	require.NoError(t, pm.consensusMgr.SetResignedLeaderAtTerm(lockCtx, &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 5}}}))
	assert.Equal(t, 0, drain(), "repeating the same value should NOT broadcast")

	require.NoError(t, pm.consensusMgr.SetResignedLeaderAtTerm(lockCtx, &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 7}}}))
	assert.Equal(t, 1, drain(), "changing to a new term should broadcast")

	require.NoError(t, pm.consensusMgr.SetResignedLeaderAtTerm(lockCtx, &clustermetadatapb.RulePosition{Decision: &clustermetadatapb.ShardRule{RuleNumber: &clustermetadatapb.RuleNumber{CoordinatorTerm: 0}}}))
	assert.Equal(t, 1, drain(), "clearing the term is also a change and should broadcast")
}

// resignRecordingPgctldClient records the REQUESTING_DEMOTION term that was
// published when pgctld was asked to restart postgres as a standby. With
// restartHangs set, Restart blocks until the caller's deadline expires, like a
// pgctld that doesn't answer in time.
type resignRecordingPgctldClient struct {
	mockPgctldClient
	pm                    *MultipoolerManager
	restartHangs          bool
	resignedTermAtRestart int64
}

func (c *resignRecordingPgctldClient) Restart(ctx context.Context, req *pgctldpb.RestartRequest, opts ...grpc.CallOption) (*pgctldpb.RestartResponse, error) {
	c.resignedTermAtRestart = c.pm.consensusMgr.ResignedLeaderAtTerm()
	if c.restartHangs {
		c.restartCalled = true
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return c.mockPgctldClient.Restart(ctx, req, opts...)
}

// TestResignLeadership_PublishesDemotionAfterRestart verifies REQUESTING_DEMOTION
// is published only once postgres has been restarted as a standby, and still is
// when clearing restore_command or the restart fails, so multiorch can go ahead
// with the election. Publishing it before the restart lets the election's
// Recruit disconnect the standbys before the old leader's shutdown checkpoint WAL
// reaches them.
func TestResignLeadership_PublishesDemotionAfterRestart(t *testing.T) {
	self := newLeaderAddress("test-pooler", "localhost", 5432)
	tests := []struct {
		name        string
		leader      *clustermetadatapb.PoolerAddress // leader of the rule at term 5
		resetErr    error
		restartErr  error
		restartHang bool // Restart blocks until the RPC deadline expires
		wantErr     string
		wantRestart bool
		wantTerm    int64 // published REQUESTING_DEMOTION term
	}{
		{
			name:        "restart succeeds",
			leader:      self,
			wantRestart: true,
			wantTerm:    5,
		},
		{
			name:        "restart fails",
			leader:      self,
			restartErr:  errors.New("restart failed"),
			wantErr:     "failed to restart postgres as standby during resign",
			wantRestart: true,
			wantTerm:    5,
		},
		{
			// The ResignLeadership caller's deadline expires while pgctld is
			// still restarting postgres.
			name:        "deadline expires during restart",
			leader:      self,
			restartHang: true,
			wantErr:     "context deadline exceeded",
			wantRestart: true,
			wantTerm:    5,
		},
		{
			name:     "clearing restore_command fails",
			leader:   self,
			resetErr: errors.New("reset failed"),
			wantErr:  "failed to clear restore_command before resign restart",
			wantTerm: 5,
		},
		{
			// A primary the rule doesn't name as leader has no leadership to
			// resign, so nothing is published.
			name:        "not the rule's leader",
			leader:      newLeaderAddress("other-pooler", "other-host", 5432),
			wantRestart: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := mock.NewQueryService()
			// The primary guardrail, the demotion state and its WAL position each
			// read the recovery state before the restart; afterwards postgres is a
			// standby.
			for range 3 {
				m.AddQueryPatternOnce("SELECT pg_is_in_recovery",
					mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"f"}}))
			}
			m.AddQueryPattern("SELECT pg_is_in_recovery",
				mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{"t"}}))
			m.AddQueryPattern("SELECT pg_current_wal_lsn",
				mock.MakeQueryResult([]string{"pg_current_wal_lsn"}, [][]any{{"0/3000000"}}))
			// No write connections to drain or terminate.
			m.AddQueryPattern("FROM pg_stat_activity", mock.MakeQueryResult([]string{"pid"}, nil))
			if tt.resetErr != nil {
				m.AddQueryPatternOnceWithError("ALTER SYSTEM RESET restore_command", tt.resetErr)
			} else {
				m.AddQueryPatternOnce("ALTER SYSTEM RESET restore_command", mock.MakeQueryResult(nil, nil))
				expectReloadConfig(m)
			}
			// After the restart: waitForDatabaseConnection and the replay position.
			m.AddQueryPattern("^SELECT 1$", mock.MakeQueryResult(nil, nil))
			m.AddQueryPattern("SELECT pg_last_wal_replay_lsn",
				mock.MakeQueryResult([]string{"pg_last_wal_replay_lsn"}, [][]any{{"0/3000000"}}))

			rules := &fakeRuleStore{pos: &clustermetadatapb.PoolerPosition{
				Position: &clustermetadatapb.RulePosition{Decision: ruleAtTermForLeader(tt.leader, 5)},
				Lsn:      "0/3000000",
			}}
			pm, _ := setupManagerWithMockDB(t, m, rules)
			pgctld := &resignRecordingPgctldClient{pm: pm}
			pgctld.restartError = tt.restartErr
			pgctld.restartHangs = tt.restartHang
			pm.pgctldClient = pgctld

			ctx := t.Context()
			if tt.restartHang {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
			}
			resp, err := pm.ResignLeadership(ctx, &multipoolermanagerdatapb.ResignLeadershipRequest{})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, "0/3000000", resp.GetFlushLsn())
			}
			require.NoError(t, m.ExpectationsWereMet())

			assert.Equal(t, tt.wantRestart, pgctld.restartCalled, "whether postgres was restarted as a standby")
			assert.Zero(t, pgctld.resignedTermAtRestart, "REQUESTING_DEMOTION must not be published before postgres restarts")
			assert.Equal(t, tt.wantTerm, pm.consensusMgr.ResignedLeaderAtTerm(), "REQUESTING_DEMOTION term published")
		})
	}
}

// TestWaitForReplayComplete covers the WAL-replay completion check used during
// standby Recruit. Completion is decided by two positive signals only:
// replay_lsn >= receive_lsn, or the startup process idle in an end-of-WAL wait.
// Every other state (stalled I/O, recovery conflict, running) means keep waiting.
func TestWaitForReplayComplete(t *testing.T) {
	// queryReplayProgress reads all of this in one query; it is the only query
	// containing pg_stat_activity, so tests match it on that. Row order is
	// replay_lsn, receive_lsn, is_paused, wait_event_type, wait_event.
	progressCols := []string{"replay_lsn", "receive_lsn", "is_paused", "wait_event_type", "wait_event"}
	replStatusCols := []string{"replay_lsn", "receive_lsn", "is_paused", "pause_state", "last_xact_replay_ts", "primary_conninfo", "status", "last_msg_receive_time", "wal_receiver_status_interval", "wal_receiver_timeout"}
	replStatusRow := func(replay, receive string) [][]any {
		return [][]any{{replay, receive, false, "not paused", nil, "", nil, nil, nil, nil}}
	}

	t.Run("CaughtUpReturnsImmediately", func(t *testing.T) {
		m := mock.NewQueryService()
		pm, _ := setupManagerWithMockDB(t, m, &fakeRuleStore{})
		// checkNoWALSource precondition: no WAL source configured.
		m.AddQueryPattern(`^SELECT current_setting\('primary_conninfo', true\)`, mock.MakeQueryResult(
			[]string{"primary_conninfo", "restore_command"}, [][]any{{"", ""}},
		))
		// replay == receive (caught up), so signal 1 fires on the first poll. The
		// progress query is registered before the status query because both contain
		// pg_last_wal_replay_lsn; only the progress query contains pg_stat_activity.
		m.AddQueryPatternOnce("pg_stat_activity", mock.MakeQueryResult(progressCols, [][]any{{"0/5000000", "0/5000000", false, nil, nil}}))
		m.AddQueryPatternOnce("pg_last_wal_replay_lsn", mock.MakeQueryResult(replStatusCols, replStatusRow("0/5000000", "0/5000000")))

		status, err := pm.waitForReplayComplete(t.Context())
		require.NoError(t, err)
		require.Equal(t, "0/5000000", status.LastReplayLsn)
		require.NoError(t, m.ExpectationsWereMet())
	})

	t.Run("EndOfWalWaitCompletesBelowReceive", func(t *testing.T) {
		m := mock.NewQueryService()
		pm, _ := setupManagerWithMockDB(t, m, &fakeRuleStore{})
		// checkNoWALSource precondition: no WAL source configured.
		m.AddQueryPattern(`^SELECT current_setting\('primary_conninfo', true\)`, mock.MakeQueryResult(
			[]string{"primary_conninfo", "restore_command"}, [][]any{{"", ""}},
		))
		// Replay never reaches receive_lsn (trailing incomplete record). The startup
		// process idle in an end-of-WAL wait is the positive completion signal;
		// it must be observed on 2 consecutive polls.
		m.AddQueryPattern("pg_stat_activity", mock.MakeQueryResult(progressCols, [][]any{{"0/4000000", "0/5000000", false, "Timeout", "RecoveryRetrieveRetryInterval"}}))
		m.AddQueryPattern("pg_last_wal_replay_lsn", mock.MakeQueryResult(replStatusCols, replStatusRow("0/4000000", "0/4000018")))

		status, err := pm.waitForReplayComplete(t.Context())
		require.NoError(t, err)
		require.Equal(t, "0/4000000", status.LastReplayLsn)
	})

	t.Run("IoStallDoesNotComplete", func(t *testing.T) {
		m := mock.NewQueryService()
		pm, _ := setupManagerWithMockDB(t, m, &fakeRuleStore{})
		// checkNoWALSource precondition: no WAL source configured.
		m.AddQueryPattern(`^SELECT current_setting\('primary_conninfo', true\)`, mock.MakeQueryResult(
			[]string{"primary_conninfo", "restore_command"}, [][]any{{"", ""}},
		))
		// Replay frozen below receive_lsn while the startup process is stalled on
		// I/O. This is NOT completion: the wait must run to the deadline and error,
		// never mistaking the frozen LSN for "done".
		m.AddQueryPattern("pg_stat_activity", mock.MakeQueryResult(progressCols, [][]any{{"0/4000000", "0/5000000", false, "IO", "DataFileRead"}}))

		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		_, err := pm.waitForReplayComplete(ctx)
		require.Error(t, err)
		require.Contains(t, err.Error(), "timeout")
	})

	t.Run("RecoveryConflictDoesNotComplete", func(t *testing.T) {
		m := mock.NewQueryService()
		pm, _ := setupManagerWithMockDB(t, m, &fakeRuleStore{})
		// checkNoWALSource precondition: no WAL source configured.
		m.AddQueryPattern(`^SELECT current_setting\('primary_conninfo', true\)`, mock.MakeQueryResult(
			[]string{"primary_conninfo", "restore_command"}, [][]any{{"", ""}},
		))
		// A recovery conflict (not paused) also keeps replay frozen below receive;
		// it must not be accepted as complete.
		m.AddQueryPattern("pg_stat_activity", mock.MakeQueryResult(progressCols, [][]any{{"0/4000000", "0/5000000", false, "IPC", "RecoveryConflictSnapshot"}}))

		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		_, err := pm.waitForReplayComplete(ctx)
		require.Error(t, err)
		require.Contains(t, err.Error(), "timeout")
	})

	t.Run("NullReceiveAndWaitEventDoesNotComplete", func(t *testing.T) {
		m := mock.NewQueryService()
		pm, _ := setupManagerWithMockDB(t, m, &fakeRuleStore{})
		// checkNoWALSource precondition: no WAL source configured.
		m.AddQueryPattern(`^SELECT current_setting\('primary_conninfo', true\)`, mock.MakeQueryResult(
			[]string{"primary_conninfo", "restore_command"}, [][]any{{"", ""}},
		))
		// A NULL receive LSN (receiver never ran) leaves hasReceive false, and the
		// NULL wait event means the startup process is running/uninstrumented:
		// both inconclusive, never "done".
		m.AddQueryPattern("pg_stat_activity", mock.MakeQueryResult(progressCols, [][]any{{"0/4000000", nil, false, nil, nil}}))

		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		_, err := pm.waitForReplayComplete(ctx)
		require.Error(t, err)
		require.Contains(t, err.Error(), "timeout")
	})

	t.Run("PausedReplayIsError", func(t *testing.T) {
		m := mock.NewQueryService()
		pm, _ := setupManagerWithMockDB(t, m, &fakeRuleStore{})
		// checkNoWALSource precondition: no WAL source configured.
		m.AddQueryPattern(`^SELECT current_setting\('primary_conninfo', true\)`, mock.MakeQueryResult(
			[]string{"primary_conninfo", "restore_command"}, [][]any{{"", ""}},
		))
		m.AddQueryPattern("pg_stat_activity", mock.MakeQueryResult(progressCols, [][]any{{"0/4000000", "0/4000000", true, nil, nil}}))

		_, err := pm.waitForReplayComplete(t.Context())
		require.Error(t, err)
		require.Contains(t, err.Error(), "paused")
	})

	t.Run("RestoreCommandSetIsError", func(t *testing.T) {
		m := mock.NewQueryService()
		pm, _ := setupManagerWithMockDB(t, m, &fakeRuleStore{})
		// restore_command set: recovery could pull more WAL from the archive, so an
		// end-of-WAL wait would not mean done. A cohort member must advance only by
		// streaming from the leader; callers (e.g. restartAsStandbyLocked) clear it
		// before this runs, so checkNoWALSource rejects it if still set.
		m.AddQueryPattern(`^SELECT current_setting\('primary_conninfo', true\)`, mock.MakeQueryResult(
			[]string{"primary_conninfo", "restore_command"}, [][]any{{"", "pgbackrest archive-get %f %p"}},
		))

		_, err := pm.waitForReplayComplete(t.Context())
		require.Error(t, err)
		require.Contains(t, err.Error(), "restore_command is set")
	})

	t.Run("PrimaryConnInfoSetIsError", func(t *testing.T) {
		m := mock.NewQueryService()
		pm, _ := setupManagerWithMockDB(t, m, &fakeRuleStore{})
		// primary_conninfo set: the receiver could stream more WAL. checkNoWALSource
		// rejects it up front.
		m.AddQueryPattern(`^SELECT current_setting\('primary_conninfo', true\)`, mock.MakeQueryResult(
			[]string{"primary_conninfo", "restore_command"}, [][]any{{"host=primary port=5432", ""}},
		))

		_, err := pm.waitForReplayComplete(t.Context())
		require.Error(t, err)
		require.Contains(t, err.Error(), "primary_conninfo is set")
	})

	t.Run("NotInRecoveryIsError", func(t *testing.T) {
		m := mock.NewQueryService()
		pm, _ := setupManagerWithMockDB(t, m, &fakeRuleStore{})
		m.AddQueryPattern(`^SELECT current_setting\('primary_conninfo', true\)`, mock.MakeQueryResult(
			[]string{"primary_conninfo", "restore_command"}, [][]any{{"", ""}},
		))
		// No startup process row: queryReplayProgress's pg_stat_activity select
		// returns zero rows, which means the server is not in recovery.
		m.AddQueryPattern("pg_stat_activity", mock.MakeQueryResult(progressCols, nil))

		_, err := pm.waitForReplayComplete(t.Context())
		require.Error(t, err)
		require.Contains(t, err.Error(), "not in recovery")
	})
}

// A promoted standby must grant the probe read access to the heartbeat table
// itself. Its open skipped the grant while it was in recovery, and nothing else
// runs the grant until the next open.
func TestPromoteGrantsHeartbeatToProbe(t *testing.T) {
	selfID := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "test-pooler"}
	coordinatorA := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "coordinator-a"}
	otherPooler := &clustermetadatapb.ID{Component: clustermetadatapb.ID_MULTIPOOLER, Cell: "zone1", Name: "other-pooler"}

	recruitedTerm := &clustermetadatapb.TermRevocation{
		RevokedBelowTerm:       7,
		AcceptedCoordinatorId:  coordinatorA,
		CoordinatorInitiatedAt: recruitTS,
		OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 0, LeaderSubterm: 1},
	}
	req := &consensusdatapb.PromoteRequest{
		Proposal: &consensusdatapb.CoordinatorProposal{
			TermRevocation: recruitedTerm,
			ProposalLeader: &clustermetadatapb.PoolerAddress{Id: selfID, Host: "pg-primary.internal", PostgresPort: 5432},
			ProposedTransition: &clustermetadatapb.RulePosition{Proposal: &clustermetadatapb.ShardRule{
				RuleNumber:    &clustermetadatapb.RuleNumber{CoordinatorTerm: 7},
				CohortMembers: []*clustermetadatapb.ID{selfID, otherPooler},
				CoordinatorId: coordinatorA,
				CreationTime:  ruleCreatedTS,
			}},
		},
	}

	runPromote := func(t *testing.T, grantErr error) (*mock.QueryService, error) {
		m := mock.NewQueryService()
		expectLeaderPromoteMocks(m)
		m.AddQueryPatternOnce(heartbeatColumnsPattern, heartbeatColumnsInPlace())
		if grantErr != nil {
			m.AddQueryPatternOnceWithError(probeGrantPattern, grantErr)
		} else {
			m.AddQueryPatternOnce(probeGrantPattern, mock.MakeQueryResult(nil, nil))
		}
		pm, tmpDir := setupManagerWithMockDB(t, m, &fakeRuleStore{pos: makeRulePosition(0)})
		consensustest.SeedTerm(t, tmpDir, recruitedTerm)
		_, err := pm.consensusMgr.Promises().Load()
		require.NoError(t, err)
		_, err = pm.Promote(t.Context(), req)
		return m, err
	}

	// Promote starts the unlogged-table sweep in a goroutine that can still be
	// running when it returns, and expectLeaderPromoteMocks expects its query, so
	// wait for the expectations rather than checking once.
	expectationsMet := func(t *testing.T, m *mock.QueryService, msg string) {
		t.Helper()
		require.Eventually(t, func() bool {
			return m.ExpectationsWereMet() == nil
		}, 30*time.Second, 10*time.Millisecond, msg)
	}

	t.Run("grants on promotion", func(t *testing.T) {
		m, err := runPromote(t, nil)
		require.NoError(t, err)
		expectationsMet(t, m, "promotion should grant the probe read access")
	})

	t.Run("failed grant does not fail promotion", func(t *testing.T) {
		m, err := runPromote(t, errors.New("grant failed"))
		require.NoError(t, err, "the probe is optional, so a failed grant must not fail the promotion")
		expectationsMet(t, m, "promotion should attempt the grant")
	})
}
