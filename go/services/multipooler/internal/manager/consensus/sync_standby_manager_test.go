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

package consensus

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
)

// ssmTestPrimary is the local pooler in sync standby manager tests.
var ssmTestPrimary = &clustermetadatapb.ID{Cell: "zone1", Name: "primary"}

// newTestSSM creates a postgresqlSyncStandbyManager backed by the given mock query service.
func newTestSSM(mockQS *mock.QueryService) *postgresqlSyncStandbyManager {
	return newSyncStandbyManager(slog.New(slog.DiscardHandler), mockQS, ssmTestPrimary)
}

// withTestActionLock returns a context that satisfies actionlock.AssertActionLockHeld.
func withTestActionLock(t *testing.T) context.Context {
	t.Helper()
	lock := actionlock.NewActionLock()
	ctx, err := lock.Acquire(t.Context(), "test")
	require.NoError(t, err)
	t.Cleanup(func() { lock.Release(ctx) })
	return ctx
}

// ssmTestStandbyNames is the synchronous_standby_names value for ssmTestPolicyWithCohort.
// It lists the primary too; postgres ignores its own entry.
const ssmTestStandbyNames = `ANY 1 ("zone1_primary", "zone1_standby-1")`

// ssmTestCohort returns the primary and one standby for use in sync standby manager tests.
func ssmTestCohort() []*clustermetadatapb.ID {
	return []*clustermetadatapb.ID{ssmTestPrimary, {Cell: "zone1", Name: "standby-1"}}
}

// ssmTestPolicyWithCohort returns a PolicyWithCohort that produces:
//
//	synchronous_commit = 'on'
//	synchronous_standby_names = 'ANY 1 ("zone1_primary", "zone1_standby-1")'
func ssmTestPolicyWithCohort() commonconsensus.PolicyWithCohort {
	return commonconsensus.PolicyWithCohort{
		Policy: commonconsensus.AtLeastNPolicy{N: 2},
		Cohort: ssmTestCohort(),
	}
}

func addSetPolicyExpectations(m *mock.QueryService) {
	m.AddQueryPatternOnce("ALTER SYSTEM SET synchronous_commit", mock.MakeQueryResult(nil, nil))
	m.AddQueryPatternOnce("ALTER SYSTEM SET synchronous_standby_names", mock.MakeQueryResult(nil, nil))
	expectReloadConfig(m)
}

func TestSetPolicy_SkipsQueriesWhenCached(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)

	// Pre-seed cache with the exact values ssmTestPolicy() + ssmTestCohort() would produce.
	ssm.lastSyncCommit = "on"
	ssm.lastStandbyNames = ssmTestStandbyNames

	ctx := withPriorRuleWritesDrained(withTestActionLock(t))
	err := ssm.SetPolicy(ctx, ssmTestPolicyWithCohort())
	require.NoError(t, err)
	// No queries should have been issued — cache already held the correct values.
	assert.NoError(t, mockQS.ExpectationsWereMet())
}

func TestSetPolicy_AppliesWhenCacheMisses(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	addSetPolicyExpectations(mockQS)

	ctx := withPriorRuleWritesDrained(withTestActionLock(t))
	require.NoError(t, ssm.SetPolicy(ctx, ssmTestPolicyWithCohort()))
	require.NoError(t, mockQS.ExpectationsWereMet())

	assert.Equal(t, "on", ssm.lastSyncCommit)
	assert.Equal(t, ssmTestStandbyNames, ssm.lastStandbyNames)
}

func TestSetPolicy_SecondCallHitsCache(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)

	// First call writes; second call hits cache and issues no queries.
	addSetPolicyExpectations(mockQS)
	ctx := withPriorRuleWritesDrained(withTestActionLock(t))
	require.NoError(t, ssm.SetPolicy(ctx, ssmTestPolicyWithCohort()))
	require.NoError(t, mockQS.ExpectationsWereMet())

	// Second call: no new expectations, no queries should be issued.
	require.NoError(t, ssm.SetPolicy(ctx, ssmTestPolicyWithCohort()))
	assert.NoError(t, mockQS.ExpectationsWereMet())
}

func TestSetPolicy_ErrorLeavesCache(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	mockQS.AddQueryPatternOnceWithError("ALTER SYSTEM SET synchronous_commit", errors.New("postgres is down"))

	ctx := withPriorRuleWritesDrained(withTestActionLock(t))
	err := ssm.SetPolicy(ctx, ssmTestPolicyWithCohort())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "postgres is down")
	require.NoError(t, mockQS.ExpectationsWereMet())

	// Cache must still be empty so the next call re-applies.
	assert.Empty(t, ssm.lastSyncCommit)
	assert.Empty(t, ssm.lastStandbyNames)
}

func TestClear_ResetsAndInvalidatesCache(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	mockQS.AddQueryPatternOnce("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{true}}))
	mockQS.AddQueryPatternOnce("ALTER SYSTEM RESET synchronous_standby_names", mock.MakeQueryResult(nil, nil))
	expectReloadConfig(mockQS)

	// Pre-seed cache to verify it gets cleared.
	ssm.lastSyncCommit = "on"
	ssm.lastStandbyNames = ssmTestStandbyNames

	require.NoError(t, ssm.Clear(withTestActionLock(t)))
	require.NoError(t, mockQS.ExpectationsWereMet())

	assert.Empty(t, ssm.lastSyncCommit)
	assert.Empty(t, ssm.lastStandbyNames)
}

func TestClear_RefusedOnPrimary(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	mockQS.AddQueryPatternOnce("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{false}}))

	err := ssm.Clear(withTestActionLock(t))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not in recovery mode")
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestClear_ResetFails(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	mockQS.AddQueryPatternOnce("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{true}}))
	mockQS.AddQueryPatternOnceWithError("ALTER SYSTEM RESET synchronous_standby_names", errors.New("permission denied"))

	err := ssm.Clear(withTestActionLock(t))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "permission denied")
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestClear_ReloadFails(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	mockQS.AddQueryPatternOnce("SELECT pg_is_in_recovery", mock.MakeQueryResult([]string{"pg_is_in_recovery"}, [][]any{{true}}))
	mockQS.AddQueryPatternOnce("ALTER SYSTEM RESET synchronous_standby_names", mock.MakeQueryResult(nil, nil))
	expectReloadConfigFailure(mockQS, errors.New("reload failed"))

	err := ssm.Clear(withTestActionLock(t))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "reload failed")
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestSetPolicy_NoEligibleStandbys(t *testing.T) {
	// AtLeastNPolicy{N: 1} produces a config with empty SyncStandbyIDs (the leader
	// is durable on its own). SetPolicy must refuse — callers should use Clear.
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	pc := commonconsensus.PolicyWithCohort{
		Policy: commonconsensus.AtLeastNPolicy{N: 1},
		Cohort: ssmTestCohort(),
	}

	ctx := withPriorRuleWritesDrained(withTestActionLock(t))
	err := ssm.SetPolicy(ctx, pc)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no eligible standbys")
	// No ALTER SYSTEM queries should have been issued.
	assert.NoError(t, mockQS.ExpectationsWereMet())
}

func TestSetPolicy_ComputeGUCFails(t *testing.T) {
	// AtLeastNPolicy{N: 3} requires 2 standbys, but the cohort only has 1 →
	// BuildSyncReplicationConfig returns a FAILED_PRECONDITION error.
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	pc := commonconsensus.PolicyWithCohort{
		Policy: commonconsensus.AtLeastNPolicy{N: 3},
		Cohort: ssmTestCohort(),
	}

	ctx := withPriorRuleWritesDrained(withTestActionLock(t))
	err := ssm.SetPolicy(ctx, pc)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "insufficient cohort members")
}

func TestSetPolicy_SetStandbyNamesFails(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	mockQS.AddQueryPatternOnce("ALTER SYSTEM SET synchronous_commit", mock.MakeQueryResult(nil, nil))
	mockQS.AddQueryPatternOnceWithError("ALTER SYSTEM SET synchronous_standby_names", errors.New("standby names rejected"))

	ctx := withPriorRuleWritesDrained(withTestActionLock(t))
	err := ssm.SetPolicy(ctx, ssmTestPolicyWithCohort())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "standby names rejected")
	require.NoError(t, mockQS.ExpectationsWereMet())

	// Cache must still be empty so the next call re-applies.
	assert.Empty(t, ssm.lastSyncCommit)
	assert.Empty(t, ssm.lastStandbyNames)
}

func TestSetPolicy_ReloadFails(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	mockQS.AddQueryPatternOnce("ALTER SYSTEM SET synchronous_commit", mock.MakeQueryResult(nil, nil))
	mockQS.AddQueryPatternOnce("ALTER SYSTEM SET synchronous_standby_names", mock.MakeQueryResult(nil, nil))
	expectReloadConfigFailure(mockQS, errors.New("reload exploded"))

	ctx := withPriorRuleWritesDrained(withTestActionLock(t))
	err := ssm.SetPolicy(ctx, ssmTestPolicyWithCohort())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "reload exploded")
	require.NoError(t, mockQS.ExpectationsWereMet())

	// Cache must still be empty: the ALTER SYSTEM writes landed in
	// postgresql.auto.conf but were never reloaded, so postmaster is still
	// running the previous GUC values.
	assert.Empty(t, ssm.lastSyncCommit)
	assert.Empty(t, ssm.lastStandbyNames)
}

func TestClear_RequiresActionLock(t *testing.T) {
	ssm := newTestSSM(mock.NewQueryService())
	err := ssm.Clear(t.Context())
	assert.EqualError(t, err, "context does not hold an action lock")
}

func TestClear_RecoveryCheckScanError(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	// Return an empty result so ScanSingleRow has no row to scan.
	mockQS.AddQueryPatternOnce("SELECT pg_is_in_recovery", mock.MakeQueryResult(nil, nil))

	err := ssm.Clear(withTestActionLock(t))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not scan pg_is_in_recovery")
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestClear_RecoveryCheckFails(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	mockQS.AddQueryPatternOnceWithError("SELECT pg_is_in_recovery", errors.New("connection refused"))

	err := ssm.Clear(withTestActionLock(t))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not verify recovery mode")
	assert.Contains(t, err.Error(), "connection refused")
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestSetPolicy_RequiresActionLock(t *testing.T) {
	ssm := newTestSSM(mock.NewQueryService())
	ctx := withPriorRuleWritesDrained(t.Context())
	err := ssm.SetPolicy(ctx, ssmTestPolicyWithCohort())
	assert.EqualError(t, err, "SetPolicy: context does not hold an action lock")
}

func TestSetPolicy_RequiresPriorRuleWritesDrained(t *testing.T) {
	ssm := newTestSSM(mock.NewQueryService())
	err := ssm.SetPolicy(withTestActionLock(t), ssmTestPolicyWithCohort())
	assert.EqualError(t, err, "SetPolicy: SetPolicy requires prior rule writes to be drained (call readCurrentRuleLocked first)")
}

func TestNeedsApply_TrueWhenCacheColdAndPostgresEmpty(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	// postgres returns empty/default GUC values; policy wants non-empty
	mockQS.AddQueryPatternOnce("SELECT current_setting", mock.MakeQueryResult(
		[]string{"current_setting", "current_setting"},
		[][]any{{"on", ""}},
	))
	needs, err := ssm.NeedsApply(t.Context(), ssmTestPolicyWithCohort())
	require.NoError(t, err)
	assert.True(t, needs)
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestNeedsApply_FalseWhenPostgresMatchesPolicy(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	mockQS.AddQueryPatternOnce("SELECT current_setting", mock.MakeQueryResult(
		[]string{"current_setting", "current_setting"},
		[][]any{{"on", ssmTestStandbyNames}},
	))
	needs, err := ssm.NeedsApply(t.Context(), ssmTestPolicyWithCohort())
	require.NoError(t, err)
	assert.False(t, needs)
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestNeedsApply_WarmsCacheWhenPostgresAlreadyCorrect(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	// Cache is cold; postgres already has the desired values.
	mockQS.AddQueryPatternOnce("SELECT current_setting", mock.MakeQueryResult(
		[]string{"current_setting", "current_setting"},
		[][]any{{"on", ssmTestStandbyNames}},
	))
	needs, err := ssm.NeedsApply(t.Context(), ssmTestPolicyWithCohort())
	require.NoError(t, err)
	assert.False(t, needs)
	// Cache should now be warm so SetPolicy can skip ALTER SYSTEM.
	assert.Equal(t, "on", ssm.lastSyncCommit)
	assert.Equal(t, ssmTestStandbyNames, ssm.lastStandbyNames)
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestNeedsApply_TrueAndUpdatesCacheOnDrift(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	// Cache agrees with policy; postgres has been reset behind our back.
	ssm.lastSyncCommit = "on"
	ssm.lastStandbyNames = ssmTestStandbyNames
	mockQS.AddQueryPatternOnce("SELECT current_setting", mock.MakeQueryResult(
		[]string{"current_setting", "current_setting"},
		[][]any{{"on", ""}},
	))
	needs, err := ssm.NeedsApply(t.Context(), ssmTestPolicyWithCohort())
	require.NoError(t, err)
	assert.True(t, needs)
	// Cache is updated to reflect actual postgres state (not the stale desired
	// value), so SetPolicy will see cache != desired and re-apply.
	assert.Equal(t, "on", ssm.lastSyncCommit)
	assert.Empty(t, ssm.lastStandbyNames)
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestNeedsApply_ComputeGUCFails(t *testing.T) {
	ssm := newTestSSM(mock.NewQueryService())
	pc := commonconsensus.PolicyWithCohort{
		Policy: commonconsensus.AtLeastNPolicy{N: 3},
		Cohort: ssmTestCohort(),
	}

	needs, err := ssm.NeedsApply(t.Context(), pc)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "insufficient cohort members")
	assert.False(t, needs)
}

func TestNeedsApply_FallsBackToCacheOnQueryError(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	ssm.lastSyncCommit = "on"
	ssm.lastStandbyNames = ssmTestStandbyNames
	mockQS.AddQueryPatternOnceWithError("SELECT current_setting", errors.New("postgres down"))
	// Cache matches policy, so fallback returns false (no apply needed).
	needs, err := ssm.NeedsApply(t.Context(), ssmTestPolicyWithCohort())
	require.NoError(t, err)
	assert.False(t, needs)
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestNeedsApply_FallsBackToCacheOnScanError(t *testing.T) {
	// Parallel to FallsBackToCacheOnQueryError: when postgres returns a row
	// of the wrong shape (e.g. one column instead of two), ScanSingleRow
	// errors and NeedsApply falls back to the cache rather than failing.
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	ssm.lastSyncCommit = "on"
	ssm.lastStandbyNames = ssmTestStandbyNames
	// Return one column instead of the expected two — ScanSingleRow rejects.
	mockQS.AddQueryPatternOnce("SELECT current_setting", mock.MakeQueryResult(
		[]string{"current_setting"},
		[][]any{{"on"}},
	))
	needs, err := ssm.NeedsApply(t.Context(), ssmTestPolicyWithCohort())
	require.NoError(t, err)
	assert.False(t, needs)
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestNeedsApply_TrueWhenCacheColdAndQueryFails(t *testing.T) {
	mockQS := mock.NewQueryService()
	ssm := newTestSSM(mockQS)
	// Cache is cold (no prior write); postgres is unreachable so we can't
	// detect drift directly. Cache != desired, so fallback returns true.
	mockQS.AddQueryPatternOnceWithError("SELECT current_setting", errors.New("postgres down"))
	needs, err := ssm.NeedsApply(t.Context(), ssmTestPolicyWithCohort())
	require.NoError(t, err)
	assert.True(t, needs)
	require.NoError(t, mockQS.ExpectationsWereMet())
}

func TestSyncCommitString(t *testing.T) {
	tests := []struct {
		level multipoolermanagerdatapb.SynchronousCommitLevel
		want  string
	}{
		{multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_OFF, "off"},
		{multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_LOCAL, "local"},
		{multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_REMOTE_WRITE, "remote_write"},
		{multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_ON, "on"},
		{multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_REMOTE_APPLY, "remote_apply"},
	}
	for _, tt := range tests {
		got, err := syncCommitString(tt.level)
		require.NoError(t, err)
		assert.Equal(t, tt.want, got)
	}

	_, err := syncCommitString(multipoolermanagerdatapb.SynchronousCommitLevel(999))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown synchronous_commit level")
}

// TestCheckQuorumFlushed_SaysWhatEachMemberLacks: every way of not holding the WAL has its own
// explanation, and none of them counts toward the quorum.
func TestCheckQuorumFlushed_SaysWhatEachMemberLacks(t *testing.T) {
	const name = "zone1_standby-1"
	columns := []string{"in_recovery", "application_name", "state", "flush_lsn", "sent", "flushed"}
	holds := []any{false, name, "streaming", "0/200", true, true}
	catchup := []any{false, name, "catchup", "0/100", false, false}
	for _, tt := range []struct {
		title string
		rows  [][]any
		want  string // "" if it counts
	}{
		{"holds it", [][]any{holds}, ""},
		{"holds it while shutting down", [][]any{{false, name, "stopping", "0/200", true, true}}, ""},
		{"not connected", [][]any{{false, nil, nil, nil, false, false}}, "zone1_standby-1 is not connected"},
		{"another client is connected", [][]any{{false, "backup", "streaming", "0/200", true, true}}, "zone1_standby-1 is not connected"},
		{"catching up", [][]any{catchup}, "zone1_standby-1 is connected but in state catchup"},
		{"no flush reported", [][]any{{false, name, "streaming", nil, true, false}}, "zone1_standby-1 has not reported a flush yet"},
		{"behind", [][]any{{false, name, "streaming", "0/100", true, false}}, "zone1_standby-1 has flushed only up to 0/100"},
		{"diverged", [][]any{{false, name, "streaming", "0/300", false, true}}, "zone1_standby-1 has flushed up to 0/300 but was not sent that WAL"},
		{"reconnected, stale row first", [][]any{catchup, holds}, ""},
		{"reconnected, stale row last", [][]any{holds, catchup}, ""},
	} {
		t.Run(tt.title, func(t *testing.T) {
			mockQS := mock.NewQueryService()
			mockQS.AddQueryPattern("FROM .* pg_stat_replication", mock.MakeQueryResult(columns, tt.rows))
			ssm := newSyncStandbyManager(slog.New(slog.DiscardHandler), mockQS, testPoolerID(t, "zone1", "leader"))

			err := ssm.CheckQuorumFlushed(t.Context(), flushTestPolicy(t, 2, "leader", "standby-1"), 0x200)
			if tt.want == "" {
				require.NoError(t, err)
				return
			}
			assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err))
			require.ErrorContains(t, err, tt.want)
			assert.NotContains(t, err.Error(), "zone1_leader", "the primary holds its own WAL")
		})
	}
}

func TestCheckQuorumFlushed_QueryAndScanFailures(t *testing.T) {
	pc := flushTestPolicy(t, 2, "leader", "standby-1")
	mockQS := mock.NewQueryService()
	mockQS.AddQueryPatternOnceWithError("FROM .* pg_stat_replication", errors.New("postgres is down"))
	mockQS.AddQueryPatternOnce("FROM .* pg_stat_replication", mock.MakeQueryResult([]string{"in_recovery"}, [][]any{{false}}))
	ssm := newSyncStandbyManager(slog.New(slog.DiscardHandler), mockQS, testPoolerID(t, "zone1", "leader"))

	require.ErrorContains(t, ssm.CheckQuorumFlushed(t.Context(), pc, 0x200), "postgres is down")
	require.ErrorContains(t, ssm.CheckQuorumFlushed(t.Context(), pc, 0x200), "not enough columns")
}

// TestCheckQuorumFlushed_InRecovery: a standby cannot vouch for WAL, even under a policy that a
// primary alone would satisfy.
func TestCheckQuorumFlushed_InRecovery(t *testing.T) {
	mockQS := mock.NewQueryService()
	mockQS.AddQueryPattern("FROM .* pg_stat_replication", mock.MakeQueryResult(
		[]string{"in_recovery", "application_name", "state", "flush_lsn", "sent", "flushed"},
		[][]any{{true, "zone1_standby-1", "streaming", "0/200", true, true}}))
	ssm := newSyncStandbyManager(slog.New(slog.DiscardHandler), mockQS, testPoolerID(t, "zone1", "leader"))

	for _, required := range []int32{1, 2} {
		err := ssm.CheckQuorumFlushed(t.Context(), flushTestPolicy(t, required, "leader", "standby-1"), 0x200)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
	}
}
