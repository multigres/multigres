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
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/timeouts"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	"github.com/multigres/multigres/go/tools/pgutil"
)

// SyncStandbyManager owns all writes to the synchronous_standby_names GUC.
// Nobody sets the GUC directly; they ask this service to do it. This
// centralisation ensures the ordering of GUC changes relative to WAL writes is
// always correct for the transition type (add vs remove vs promotion).
type SyncStandbyManager interface {
	// SetPolicy computes and applies the Postgres GUC for the given policy.
	// pc.Cohort is the full participant set (leader included). Returns an error if
	// the policy produces no eligible standbys; use Clear instead in that case.
	//
	// ctx must carry either a ruleRowLock token (from lockCurrentRule on a
	// primary) or a prePromote token (from lockCurrentRule on a standby), both
	// of which are set automatically by ruleStore.UpdateRule.
	SetPolicy(ctx context.Context, pc commonconsensus.PolicyWithCohort) error

	// Clear resets synchronous_standby_names to its default (empty) value and
	// invalidates the in-memory cache. It must only be called after postgres has
	// entered recovery mode (pg_is_in_recovery() = true); calling it on a primary
	// would allow commits to proceed without standby acknowledgment.
	Clear(ctx context.Context) error

	// NeedsApply returns true if the given policy would produce GUC strings that
	// differ from what postgres currently has. It first checks the in-memory cache;
	// when the cache matches the desired state it validates against the live
	// postgres value to catch external GUC changes (e.g. manual ALTER SYSTEM).
	// Safe to call without holding the action lock.
	NeedsApply(ctx context.Context, pc commonconsensus.PolicyWithCohort) (bool, error)

	// CheckFlushed returns nil if enough of pc's cohort to satisfy its policy has
	// flushed this primary's WAL up to lsn, and a FAILED_PRECONDITION error saying what
	// each other member lacks if not. It fails with UNAVAILABLE in recovery.
	// It asks which standbys hold the WAL, not whether a COMMIT returned: COMMIT also
	// succeeds when its wait was cancelled, or ran under an older standby list.
	//
	// It trusts what synchronous replication trusts: that application_name identifies
	// a standby, and that a standby stops replicating before it promises a new term.
	// A standby whose WAL diverged before lsn doesn't count, unless it did so on a timeline
	// with the same number as this primary's.
	CheckFlushed(ctx context.Context, pc commonconsensus.PolicyWithCohort, lsn pgutil.LSN) error
}

// postgresqlSyncStandbyManager implements SyncStandbyManager against a live
// PostgreSQL instance. It is the sole writer of synchronous_commit and
// synchronous_standby_names; the in-memory cache is therefore always consistent
// with what was last applied.
type postgresqlSyncStandbyManager struct {
	logger  *slog.Logger
	qs      executor.InternalQueryService
	localID *clustermetadatapb.ID // identity of the local pooler (always the primary when SetPolicy is called)

	mu               sync.Mutex
	lastSyncCommit   string // serialised GUC string ("on", "remote_apply", …); empty = unknown
	lastStandbyNames string // serialised GUC string ("FIRST 1 (…)"); empty = unknown
}

func newSyncStandbyManager(logger *slog.Logger, qs executor.InternalQueryService, localID *clustermetadatapb.ID) *postgresqlSyncStandbyManager {
	return &postgresqlSyncStandbyManager{logger: logger, qs: qs, localID: localID}
}

func (s *postgresqlSyncStandbyManager) exec(ctx context.Context, sql string) error {
	_, err := s.qs.QueryAdmin(ctx, sql)
	return err
}

func (s *postgresqlSyncStandbyManager) setSynchronousCommit(ctx context.Context, level multipoolermanagerdatapb.SynchronousCommitLevel) error {
	val, err := syncCommitString(level)
	if err != nil {
		return err
	}
	execCtx, cancel := context.WithTimeout(ctx, timeouts.PostgresConfigTimeout)
	defer cancel()
	s.logger.InfoContext(ctx, "setting synchronous_commit", "value", val)
	if err := s.exec(execCtx, fmt.Sprintf("ALTER SYSTEM SET synchronous_commit = '%s'", val)); err != nil {
		s.logger.ErrorContext(ctx, "failed to set synchronous_commit", "error", err)
		return mterrors.Wrap(err, "failed to set synchronous_commit")
	}
	return nil
}

func (s *postgresqlSyncStandbyManager) setStandbyNames(ctx context.Context, method multipoolermanagerdatapb.SynchronousMethod, numSync int32, names []ReplicaID) error {
	value, err := BuildSynchronousStandbyNamesValue(method, numSync, names)
	if err != nil {
		return err
	}
	s.logger.InfoContext(ctx, "setting synchronous_standby_names", "value", value)
	execCtx, cancel := context.WithTimeout(ctx, timeouts.PostgresConfigTimeout)
	defer cancel()
	sql := "ALTER SYSTEM SET synchronous_standby_names = " + ast.QuoteStringLiteral(value)
	if err := s.exec(execCtx, sql); err != nil {
		s.logger.ErrorContext(ctx, "failed to set synchronous_standby_names", "error", err)
		return mterrors.Wrap(err, "failed to set synchronous_standby_names")
	}
	return nil
}

func (s *postgresqlSyncStandbyManager) reloadConfig(ctx context.Context) error {
	if err := ReloadPostgresConfig(ctx, s.logger, s.qs); err != nil {
		return err
	}
	// ReloadPostgresConfig confirms postmaster has re-read the config, but pooled
	// backends pick up SIGHUP asynchronously. Sleep briefly so the next WAL write
	// is unlikely to land on a backend still using the old GUC values.
	select {
	case <-time.After(10 * time.Millisecond):
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// computedGUC holds the GUC strings and the config needed to apply them.
// A zero wantCommit means the policy produced no eligible standbys.
type computedGUC struct {
	cfg          *commonconsensus.SyncReplicationConfig
	standbyNames []ReplicaID
	wantCommit   string
	wantStandby  string
}

// standbyAppNames renders standby IDs as their PostgreSQL application_names,
// for logging alongside the GUC values that reference them.
func standbyAppNames(standbys []ReplicaID) []string {
	names := make([]string, len(standbys))
	for i, r := range standbys {
		names[i] = r.AppName()
	}
	return names
}

// computeGUC derives the expected GUC state for the current policy.
// Returns a zero computedGUC (wantCommit == "") when the policy produces no
// eligible standbys; the caller should use Clear in that case.
func (s *postgresqlSyncStandbyManager) computeGUC(pc commonconsensus.PolicyWithCohort) (computedGUC, error) {
	cfg, err := pc.Policy.BuildSyncReplicationConfig(pc.Cohort, s.localID)
	if err != nil {
		return computedGUC{}, fmt.Errorf("build GUC config: %w", err)
	}
	standbyNames, err := ValidateSyncReplicationParams(int32(cfg.NumSync), cfg.SyncStandbyIDs)
	if err != nil {
		return computedGUC{}, err
	}
	if len(standbyNames) == 0 {
		return computedGUC{}, nil
	}
	wantCommit, err := syncCommitString(cfg.SyncCommit)
	if err != nil {
		return computedGUC{}, err
	}
	wantStandby, err := BuildSynchronousStandbyNamesValue(cfg.SyncMethod, int32(cfg.NumSync), standbyNames)
	if err != nil {
		return computedGUC{}, err
	}
	return computedGUC{cfg: cfg, standbyNames: standbyNames, wantCommit: wantCommit, wantStandby: wantStandby}, nil
}

// NeedsApply returns true if the given policy would produce GUC strings that
// differ from what postgres currently has. Safe to call without the action lock.
//
// It queries postgres directly so it can detect GUC changes made outside this
// manager (e.g. manual ALTER SYSTEM). On any query failure it falls back to the
// in-memory cache, which is reliable because this manager is the sole writer of
// these GUCs.
func (s *postgresqlSyncStandbyManager) NeedsApply(ctx context.Context, pc commonconsensus.PolicyWithCohort) (bool, error) {
	g, err := s.computeGUC(pc)
	if err != nil {
		return false, err
	}

	// Query postgres for the live GUC values.
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := s.qs.QueryAdmin(queryCtx, "SELECT current_setting('synchronous_commit'), current_setting('synchronous_standby_names')")
	if err != nil {
		// Fall back to cache: unreachable postgres means we can't detect drift,
		// but the cache is trustworthy since we own all writes to these GUCs.
		s.mu.Lock()
		unchanged := s.lastSyncCommit == g.wantCommit && s.lastStandbyNames == g.wantStandby
		s.mu.Unlock()
		return !unchanged, nil
	}
	var pgCommit, pgStandby string
	if scanErr := executor.ScanSingleRow(result, &pgCommit, &pgStandby); scanErr != nil {
		s.mu.Lock()
		unchanged := s.lastSyncCommit == g.wantCommit && s.lastStandbyNames == g.wantStandby
		s.mu.Unlock()
		return !unchanged, nil
	}

	// Update the cache to reflect confirmed postgres state so SetPolicy
	// skips redundant ALTER SYSTEM calls (e.g. after a process restart).
	s.mu.Lock()
	s.lastSyncCommit = pgCommit
	s.lastStandbyNames = pgStandby
	s.mu.Unlock()

	if pgCommit == g.wantCommit && pgStandby == g.wantStandby {
		return false, nil
	}

	s.logger.InfoContext(ctx, "NeedsApply: GUC drift detected", //nolint:sloglint // message intentionally starts with an operation name or proper noun
		"synchronous_commit_actual", pgCommit,
		"synchronous_commit_want", g.wantCommit,
		"synchronous_standby_names_actual", pgStandby,
		"synchronous_standby_names_want", g.wantStandby,
	)
	return true, nil
}

// standbyWALSQL compares what each connected standby was sent and has flushed with $1.
// The two are compared separately because flush_lsn is NULL until the standby first
// reports, and LEAST would ignore the NULL.
//
// The join gives a row even when no standby is connected, to say whether this postgres is
// in recovery.
const standbyWALSQL = `SELECT pg_is_in_recovery(), application_name, state, flush_lsn::text,
       COALESCE(sent_lsn >= $1::pg_lsn, false), COALESCE(flush_lsn >= $1::pg_lsn, false)
FROM (SELECT 1) AS one LEFT JOIN pg_stat_replication ON true`

// standbyWAL is a row of standbyWALSQL.
type standbyWAL struct {
	inRecovery bool   // this postgres, not the standby
	appName    string // empty if no standby is connected
	state      string
	flushLSN   *string // nil until the standby first reports
	sent       bool
	flushed    bool
}

// shortfall says why the standby does not hold the WAL asked about, or returns "" if it does.
func (w standbyWAL) shortfall() string {
	switch {
	// The states whose acknowledgements synchronous replication itself accepts.
	case w.state != "streaming" && w.state != "stopping":
		return "is connected but in state " + w.state
	case w.flushLSN == nil:
		return "has not reported a flush yet"
	case !w.flushed:
		return "has flushed only up to " + *w.flushLSN
	// flush_lsn is only a position: a standby whose WAL diverged before this primary's
	// timeline began reports the end of its own WAL. What it was sent stops at the fork,
	// unless both servers' promotions picked the same timeline number: PostgreSQL then sees
	// no fork, and this doesn't either.
	// TODO: tell those apart, for example by making timeline numbers unique.
	case !w.sent:
		return "has flushed up to " + *w.flushLSN + " but was not sent that WAL, so its own may have diverged"
	}
	return ""
}

// CheckFlushed implements SyncStandbyManager.
func (s *postgresqlSyncStandbyManager) CheckFlushed(ctx context.Context, pc commonconsensus.PolicyWithCohort, lsn pgutil.LSN) error {
	// The usual limit here for a quick query to the local postgres.
	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	result, err := s.qs.QueryAdminArgs(queryCtx, standbyWALSQL, lsn.String())
	if err != nil {
		return mterrors.Wrap(err, "failed to query which standbys flushed the WAL")
	}

	// The primary holds its own WAL. PostgreSQL sends WAL to a standby only after flushing it
	// here, so a standby that was sent lsn shows that this primary has flushed it too.
	holders := []*clustermetadatapb.ID{s.localID}
	// Why each connected standby does not hold it, by application_name; "" if it does.
	shortfalls := map[string]string{topoclient.ClusterIDString(s.localID): ""}
	for _, row := range result.StructuredRows() {
		var w standbyWAL
		if err := executor.ScanRow(row, &w.inRecovery, &w.appName, &w.state, &w.flushLSN, &w.sent, &w.flushed); err != nil {
			return mterrors.Wrap(err, "failed to read a standby's replication state")
		}
		// Its standbys, if any, replicate another primary's WAL through it.
		if w.inRecovery {
			return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "this pooler's postgres is in recovery, not a primary")
		}
		// Other replication clients, such as backups, have names that don't parse.
		standby, err := ParseApplicationName(w.appName)
		if err != nil {
			continue
		}
		shortfall := w.shortfall()
		if shortfall == "" {
			holders = append(holders, standby)
		}
		// A standby that reconnected can have a stale row too: one that holds the WAL wins.
		if previous, seen := shortfalls[w.appName]; !seen || previous != "" {
			shortfalls[w.appName] = shortfall
		}
	}
	if err := pc.SatisfiedBy(holders); err != nil {
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "WAL up to %s has not reached a quorum: %v%s",
			lsn, err, describeShortfalls(pc.Cohort, shortfalls))
	}
	return nil
}

// describeShortfalls lists why each cohort member that does not hold the WAL doesn't.
func describeShortfalls(cohort []*clustermetadatapb.ID, shortfalls map[string]string) string {
	var out strings.Builder
	for _, member := range cohort {
		name := topoclient.ClusterIDString(member)
		shortfall, connected := shortfalls[name]
		if !connected {
			shortfall = "is not connected"
		}
		if shortfall != "" {
			out.WriteString("; " + name + " " + shortfall)
		}
	}
	return out.String()
}

// SetPolicy computes the Postgres GUC configuration for the given durability policy and applies it.
// Uses an in-memory cache of the last-written GUC strings to skip ALTER SYSTEM calls when the
// desired values haven't changed. This is safe because postgresqlSyncStandbyManager is the sole
// writer of synchronous_commit and synchronous_standby_names.
func (s *postgresqlSyncStandbyManager) SetPolicy(ctx context.Context, pc commonconsensus.PolicyWithCohort) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return fmt.Errorf("SetPolicy: %w", err)
	}

	if err := assertPriorRuleWritesDrained(ctx); err != nil {
		return fmt.Errorf("SetPolicy: %w", err)
	}

	g, err := s.computeGUC(pc)
	if err != nil {
		return fmt.Errorf("SetPolicy: %w", err)
	}
	if g.wantCommit == "" {
		return errors.New("SetPolicy: policy produced no eligible standbys; use Clear to reset synchronous_standby_names")
	}

	s.mu.Lock()
	unchanged := s.lastSyncCommit == g.wantCommit && s.lastStandbyNames == g.wantStandby
	s.mu.Unlock()
	if unchanged {
		return nil
	}

	s.logger.InfoContext(ctx, "configuring synchronous replication",
		"policy", pc.Policy.Description(),
		"synchronous_commit", g.wantCommit,
		"standbys", standbyAppNames(g.standbyNames),
	)

	if err := s.setSynchronousCommit(ctx, g.cfg.SyncCommit); err != nil {
		return err
	}
	if err := s.setStandbyNames(ctx, g.cfg.SyncMethod, int32(g.cfg.NumSync), g.standbyNames); err != nil {
		return err
	}
	if err := s.reloadConfig(ctx); err != nil {
		return err
	}

	s.mu.Lock()
	s.lastSyncCommit = g.wantCommit
	s.lastStandbyNames = g.wantStandby
	s.mu.Unlock()
	return nil
}

// Clear resets synchronous_standby_names to its default value and invalidates the
// in-memory cache. Called during demotion so that commits do not block on standbys
// that are no longer connected to this node.
func (s *postgresqlSyncStandbyManager) Clear(ctx context.Context) error {
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		return err
	}

	// Safety: clearing synchronous_standby_names on a primary would allow commits
	// to proceed without standby acknowledgment, violating durability guarantees.
	checkCtx, checkCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer checkCancel()
	result, err := s.qs.QueryAdmin(checkCtx, "SELECT pg_is_in_recovery()")
	if err != nil {
		return fmt.Errorf("clear: could not verify recovery mode: %w", err)
	}
	var inRecovery bool
	if err := executor.ScanSingleRow(result, &inRecovery); err != nil {
		return fmt.Errorf("clear: could not scan pg_is_in_recovery result: %w", err)
	}
	if !inRecovery {
		return errors.New("clear: postgres is not in recovery mode — refusing to clear synchronous_standby_names on a primary")
	}

	execCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.exec(execCtx, "ALTER SYSTEM RESET synchronous_standby_names"); err != nil {
		return fmt.Errorf("clear: failed to reset synchronous_standby_names: %w", err)
	}
	if err := s.reloadConfig(ctx); err != nil {
		return fmt.Errorf("clear: %w", err)
	}
	s.mu.Lock()
	s.lastSyncCommit = ""
	s.lastStandbyNames = ""
	s.mu.Unlock()
	return nil
}

// syncCommitString converts a SynchronousCommitLevel enum to the PostgreSQL GUC string.
func syncCommitString(level multipoolermanagerdatapb.SynchronousCommitLevel) (string, error) {
	switch level {
	case multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_OFF:
		return "off", nil
	case multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_LOCAL:
		return "local", nil
	case multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_REMOTE_WRITE:
		return "remote_write", nil
	case multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_ON:
		return "on", nil
	case multipoolermanagerdatapb.SynchronousCommitLevel_SYNCHRONOUS_COMMIT_REMOTE_APPLY:
		return "remote_apply", nil
	default:
		return "", fmt.Errorf("unknown synchronous_commit level: %v", level)
	}
}
