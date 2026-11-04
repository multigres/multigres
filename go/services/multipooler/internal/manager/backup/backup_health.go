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

package backup

import (
	"context"
	"strings"
	"sync"
	"time"

	commonbackup "github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	multipoolermanagerdata "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
)

// Bounded readiness reasons reported by the readiness gauge and status page.
// Keeping this set small keeps metric cardinality bounded.
const (
	// ReadyReasonUnknown is the reason before the first poll completes.
	ReadyReasonUnknown                = "unknown"
	ReadyReasonWALCommandUnrecognized = "wal_command_unrecognized"
	ReadyReasonWALWrapperUnverified   = "wal_wrapper_unverified"
	ReadyReasonWALWrapperUnavailable  = "wal_wrapper_unavailable"
	// ReadyReasonOK means backups can run: repo reachable, stanza present,
	// archiving configured and not failing, restore configured.
	ReadyReasonOK = "ok"
	// ReadyReasonStanzaMissing means the stanza has not been created yet.
	ReadyReasonStanzaMissing = "stanza_missing"
	// ReadyReasonRepoUnreachable means the repo could not be reached.
	ReadyReasonRepoUnreachable = "repo_unreachable"
	// ReadyReasonArchivingFailing means WAL archiving is failing.
	ReadyReasonArchivingFailing = "archiving_failing"
	// ReadyReasonArchiveCommandUnset means archive_command is empty (primary).
	ReadyReasonArchiveCommandUnset = "archive_command_unset"
	// ReadyReasonArchiveModeOff means archive_mode is not on/always (primary).
	ReadyReasonArchiveModeOff = "archive_mode_off"
	// ReadyReasonRestoreCommandUnset means restore_command is empty.
	ReadyReasonRestoreCommandUnset = "restore_command_unset"
	// ReadyReasonDisabled means backup config has not been loaded.
	ReadyReasonDisabled = "disabled"
)

// HealthTracker holds the latest backup/restore-health snapshot, refreshed by the
// poller and read by OTel gauge callbacks + the status page. All fields are
// guarded by mu; the poller does its pgbackrest/SQL I/O OUTSIDE the lock and
// only takes mu to copy results in, so callbacks never block on I/O.
//
// A single mutex (rather than per-field atomics, à la pgctld) is used
// deliberately: this is a cold path, and one lock gives consistent group
// snapshots (independent atomics can be read torn — e.g. completeCount updated
// but lastSuccessStop not yet) and naturally holds the string fail fields.
type HealthTracker struct {
	mu sync.Mutex

	// Repo-derived (set by the poller from `pgbackrest info`).
	lastSuccessStop time.Time // stop time of newest COMPLETE backup; zero if none
	completeCount   int64

	// Readiness, derived passively each poll from `pgbackrest info`
	// (repo/stanza) + pg_settings (archive/restore config). No active probe.
	ready  bool
	reason string // one of the ReadyReason* constants

	// WAL archive backlog (primary only), measured by the archiver poller on its
	// own faster ticker — see constants.ArchiverPollInterval.
	archiverOnPrimary   bool      // true once the archiver was read on a primary
	lastArchived        time.Time // zero if unknown / not primary
	oldestPending       time.Time // ready-time of oldest unarchived segment; zero if caught up
	pendingCount        int64     // completed segments awaiting archive; 0 if caught up
	archiveLagSeconds   float64   // backlog as measured at archiverRefreshedAt, not derived later
	archivingFailing    bool      // the most recent archive attempt failed
	archiverRefreshedAt time.Time // last successful archiver read; zero before the first one

	// Updated inline by the Backup() RPC.
	failuresSinceSuccess int64
	inProgressStart      time.Time // zero when no backup running
	leaseHeld            bool

	// Updated around the actual pgBackRest restore command, excluding manager
	// setup and PostgreSQL startup/reopening after the restore.
	restoreInProgressStart time.Time // zero when no restore command running

	// Last failure detail for the status page.
	lastFailErr string
	lastFailAt  time.Time

	// lastRefresh is when the poller last completed a refresh cycle (the
	// freshness of everything above). Zero before the first poll.
	lastRefresh time.Time
}

// NewHealthTracker constructs a tracker with sane pre-poll defaults.
func NewHealthTracker() *HealthTracker {
	return &HealthTracker{reason: ReadyReasonUnknown}
}

// Snapshot is a plain-value, lock-free view of the tracker state for the gauge
// callback and the status page. Ages are derived from the timestamps at read
// time so they stay accurate between polls.
type Snapshot struct {
	LastSuccessStop        time.Time // zero if no COMPLETE backup
	CompleteCount          int64
	Ready                  bool
	Reason                 string
	ArchiverOnPrimary      bool      // true once the archiver was read on a primary
	LastArchived           time.Time // zero if unknown / not primary
	OldestPending          time.Time // ready-time of oldest unarchived segment; zero if caught up
	PendingCount           int64     // completed segments awaiting archive; 0 if caught up
	ArchiveLagSeconds      float64   // backlog as measured at ArchiverRefreshedAt
	ArchivingFailing       bool      // the most recent archive attempt failed
	ArchiverRefreshedAt    time.Time // last successful archiver read; zero before the first one
	FailuresSinceSuccess   int64
	InProgressStart        time.Time // zero when no backup running
	RestoreInProgressStart time.Time // zero when no restore command running
	LeaseHeld              bool
	LastFailErr            string
	LastFailAt             time.Time
	LastRefresh            time.Time // when the poller last refreshed; zero before first poll
}

// ArchiverFresh reports whether the archiver reading is recent enough to act on.
// Past constants.ArchiverStaleAfter the reading describes a state that may no
// longer hold, so consumers must treat it as unknown rather than as fact.
func (s Snapshot) ArchiverFresh(now time.Time) bool {
	return !s.ArchiverRefreshedAt.IsZero() && now.Sub(s.ArchiverRefreshedAt) <= constants.ArchiverStaleAfter
}

// Snapshot reads all tracker state into a plain value under a single lock — one
// consistent read for both the gauge callback and the status page.
func (t *HealthTracker) Snapshot() Snapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	reason := t.reason
	if reason == "" {
		reason = ReadyReasonUnknown
	}
	return Snapshot{
		LastSuccessStop:        t.lastSuccessStop,
		CompleteCount:          t.completeCount,
		Ready:                  t.ready,
		Reason:                 reason,
		ArchiverOnPrimary:      t.archiverOnPrimary,
		LastArchived:           t.lastArchived,
		OldestPending:          t.oldestPending,
		PendingCount:           t.pendingCount,
		ArchiveLagSeconds:      t.archiveLagSeconds,
		ArchivingFailing:       t.archivingFailing,
		ArchiverRefreshedAt:    t.archiverRefreshedAt,
		FailuresSinceSuccess:   t.failuresSinceSuccess,
		InProgressStart:        t.inProgressStart,
		RestoreInProgressStart: t.restoreInProgressStart,
		LeaseHeld:              t.leaseHeld,
		LastFailErr:            t.lastFailErr,
		LastFailAt:             t.lastFailAt,
		LastRefresh:            t.lastRefresh,
	}
}

// applyRepoInfo stores the repo-derived state computed by the poller.
func (t *HealthTracker) applyRepoInfo(lastSuccessStop time.Time, completeCount int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lastSuccessStop = lastSuccessStop
	t.completeCount = completeCount
}

// applyReadiness stores the readiness state computed by the poller.
func (t *HealthTracker) applyReadiness(ready bool, reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ready = ready
	t.reason = reason
}

// archiverState is one reading of the WAL archive backlog. lagSeconds is
// computed when the reading is taken rather than derived from oldestPending
// later: the backlog drops to zero as soon as its oldest segment is archived,
// so subtracting oldestPending from a live clock would report a queue that has
// already drained, and keep growing while it does so.
type archiverState struct {
	onPrimary     bool
	lastArchived  time.Time
	oldestPending time.Time
	pendingCount  int64
	lagSeconds    float64
	failing       bool
	measuredAt    time.Time
}

// applyArchiver stores one archiver reading. On a standby (which does not
// archive) the caller passes a state with onPrimary false, and the backlog
// gauges stop being emitted.
func (t *HealthTracker) applyArchiver(st archiverState) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.archiverOnPrimary = st.onPrimary
	t.lastArchived = st.lastArchived
	t.oldestPending = st.oldestPending
	t.pendingCount = st.pendingCount
	t.archiveLagSeconds = st.lagSeconds
	t.archivingFailing = st.failing
	t.archiverRefreshedAt = st.measuredAt
}

// SetLeaseHeld records whether this pooler currently holds the backup lease.
func (t *HealthTracker) SetLeaseHeld(held bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.leaseHeld = held
}

// markRefreshed records that the poller just completed a refresh cycle.
func (t *HealthTracker) markRefreshed() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lastRefresh = time.Now()
}

// BackupStarted records that a backup is now in progress. Called inline by the
// Backup() RPC alongside the attempts counter.
func (t *HealthTracker) BackupStarted() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.inProgressStart = time.Now()
}

// RestoreStarted records that the pgBackRest restore command is running.
func (t *HealthTracker) RestoreStarted() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.restoreInProgressStart = time.Now()
}

// RestoreFinished clears the restore timer on either success or failure.
func (t *HealthTracker) RestoreFinished() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.restoreInProgressStart = time.Time{}
}

// BackupSucceeded records a successful backup: clears the in-progress timer and
// resets the failure streak.
func (t *HealthTracker) BackupSucceeded() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.inProgressStart = time.Time{}
	t.failuresSinceSuccess = 0
}

// BackupFailed records a failed backup: clears the in-progress timer, increments
// the failure streak, and records the failure detail for the status page.
func (t *HealthTracker) BackupFailed(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.inProgressStart = time.Time{}
	t.failuresSinceSuccess++
	if err != nil {
		t.lastFailErr = err.Error()
		t.lastFailAt = time.Now()
	}
}

// RunHealthPoller refreshes the backup-health snapshot on a ticker until ctx is
// cancelled. It is meant to be launched as a goroutine by the manager; it
// returns when ctx is done, so cancelling the manager context stops the poller
// (no leak). An initial refresh runs immediately so the snapshot is populated
// without waiting a full interval.
func (e *Engine) RunHealthPoller(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = constants.BackupHealthPollInterval
	}
	// The archive backlog cannot be extrapolated between polls, so it gets its own
	// faster ticker instead of inheriting the repo-paced interval. Clamped so an
	// explicitly shortened interval (tests) still drives both.
	archiverInterval := min(constants.ArchiverPollInterval, interval)

	e.refreshArchiverNow(ctx)
	e.refreshHealth(ctx)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	archiverTicker := time.NewTicker(archiverInterval)
	defer archiverTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.refreshHealth(ctx)
		case <-archiverTicker.C:
			e.refreshArchiverNow(ctx)
		}
	}
}

// RefreshHealthNow performs a full one-off backup-health refresh, including the
// readiness checks that issue pg queries (role, pg_settings, pg_stat_archiver).
// The manager calls it from the service layer once bootstrap completes so the
// gauges/status page reflect post-bootstrap state without waiting a poll tick.
//
// It is deliberately NOT used in the backup path — see RefreshRepoNow.
func (e *Engine) RefreshHealthNow(ctx context.Context) {
	e.refreshArchiverNow(ctx)
	e.refreshHealth(ctx)
}

// RefreshRepoNow refreshes only the repo-derived gauges (last-backup age +
// complete count) from `pgbackrest info`. The manager calls it right after a
// backup completes so the just-created backup is reflected immediately on the
// pooler that took it, rather than waiting for the next poll tick.
//
// It is intentionally kept separate from (and narrower than) RefreshHealthNow —
// it must NOT issue the readiness pg queries — for two reasons:
//
//  1. It runs inside the Backup() path's defer while the action lock AND the
//     distributed backup lease are still held; limiting it to a single
//     `pgbackrest info` keeps that critical section short.
//  2. The cluster's first backup is created through this same path
//     (backupLocked), which in unit tests runs against a strict mock query
//     service with one-shot expectations. Issuing pg_is_in_recovery /
//     pg_settings / pg_stat_archiver here would race with and consume those
//     mocks, breaking unrelated consensus tests.
//
// A backup changes only repo state (a new backup), not role/config/archiver
// readiness, so skipping the readiness refresh here loses nothing — the next
// poll re-derives it.
func (e *Engine) RefreshRepoNow(ctx context.Context) {
	e.refreshFromRepo(ctx)
	e.health.markRefreshed()
}

// refreshHealth recomputes the whole health snapshot for one tick. It derives
// readiness passively — `pgbackrest info` (repo/stanza, which it also uses for
// the age/count gauges) plus cheap pg_settings reads — so it never runs an
// active probe like `pgbackrest check` that would force WAL/checkpoint I/O on
// the primary.
func (e *Engine) refreshHealth(ctx context.Context) {
	// Record refresh completion on every poll, whatever path it takes.
	defer e.health.markRefreshed()

	walReason := ""
	if e.settings.WALReadiness != nil {
		walReason = e.settings.WALReadiness(ctx)
	}
	// Disabled: backup config not loaded from topology yet.
	if _, err := e.requireBackupConfig(); err != nil {
		if walReason == "" {
			walReason = ReadyReasonDisabled
		}
		e.health.applyReadiness(false, walReason)
		return
	}

	// pgMode is the physical recovery mode: it gates the archive_command /
	// archive_mode readiness checks and the WAL-archive-lag gauge, since only a
	// primary (out of recovery) archives WAL.
	//
	// TODO: consider whether these checks should instead key off the routing role
	// (writability). Physical mode is correct today — a deposed primary still out
	// of recovery keeps archiving until it is demoted — but revisit if backup
	// readiness should track routing writability instead.
	pgMode := e.resolveRole(ctx)
	reachable, repoReason := e.refreshFromRepo(ctx)
	configReason := e.checkBackupSettings(ctx, pgMode)

	// Archiving health comes from the archiver poller's most recent reading, which
	// runs on its own ticker, rather than from a query issued here. A reading that
	// has aged out is unknown, not a verdict: acting on it would pin readiness to
	// whatever archiving looked like when the archiver query last succeeded.
	snap := e.health.Snapshot()
	archivingFailing := snap.ArchivingFailing && snap.ArchiverFresh(time.Now())
	reason := resolveReadiness(reachable, repoReason, configReason, archivingFailing)
	// Inventory warnings must not mask an unreachable repository or failing archiver.
	if walReason != "" && reason == ReadyReasonOK {
		reason = walReason
	}
	e.health.applyReadiness(reason == ReadyReasonOK, reason)
}

// resolveRole returns the local postgres recovery mode, defaulting to primary
// when the role is unknown so a real archiving issue on an actual primary is
// never suppressed.
func (e *Engine) resolveRole(ctx context.Context) pgmode.Mode {
	fn := e.roleProvider()
	if fn == nil {
		return pgmode.Primary
	}
	mode, err := fn(ctx)
	if err != nil {
		e.logger.DebugContext(ctx, "backup health: role check failed; assuming primary", "error", err)
		return pgmode.Primary
	}
	return mode
}

// refreshFromRepo runs `pgbackrest info` once: it updates the age/count gauges
// and returns the repo reachability classification for readiness. On a
// transient repo failure it leaves the cached age/count untouched (so the
// gauges don't thrash to zero) and reports repo_unreachable.
func (e *Engine) refreshFromRepo(ctx context.Context) (reachable bool, reason string) {
	configPath, err := e.requireConfigPath()
	if err != nil {
		// pgbackrest.conf not generated yet (topology not loaded).
		e.logger.DebugContext(ctx, "backup health: config path not set; repo unreachable", "error", err)
		return false, ReadyReasonRepoUnreachable
	}

	output, err := e.runInfoCmd(ctx, configPath)
	if err != nil {
		if isStanzaMissing(output) {
			// Stanza not created yet: there are genuinely no backups.
			e.health.applyRepoInfo(time.Time{}, 0)
			return false, ReadyReasonStanzaMissing
		}
		e.logger.DebugContext(ctx, "backup health: pgbackrest info failed; keeping cached age/count", "error", err)
		return false, ReadyReasonRepoUnreachable
	}

	infoData, err := commonbackup.DecodeInfo(output)
	if err != nil {
		e.logger.DebugContext(ctx, "backup health: failed to parse pgbackrest info; keeping cached age/count", "error", err)
		return false, ReadyReasonRepoUnreachable
	}
	// `info` always exits 0 and always attaches the correct status code, even
	// when a repository can't be evaluated (e.g. a cipher-key mismatch) — but
	// getting here means the JSON above happened to decode (see decodeInfo for
	// when it doesn't). The failure still shows up as backup:[] with no decode
	// error, so it must not be read as "zero backups" — that would report
	// readiness as reachable for a repo we actually can't read.
	if err := commonbackup.RepoStatusError(infoData); err != nil {
		e.logger.DebugContext(ctx, "backup health: repo status error; keeping cached age/count", "error", err)
		return false, ReadyReasonRepoUnreachable
	}

	var completeCount int64
	var lastSuccessStop time.Time
	for _, b := range e.parseBackups(ctx, infoData) {
		if b.GetStatus() != multipoolermanagerdata.BackupMetadata_COMPLETE {
			continue
		}
		completeCount++
		if ts := b.GetStopTimestamp(); ts != nil {
			if stop := ts.AsTime(); stop.After(lastSuccessStop) {
				lastSuccessStop = stop
			}
		}
	}
	e.health.applyRepoInfo(lastSuccessStop, completeCount)
	return true, ""
}

// checkBackupSettings reads the PostgreSQL settings relevant to backup
// readiness (cheap pg_settings reads, no forced I/O) and classifies them. It
// returns "" when the settings are fine or cannot be read (we don't block
// readiness on a transient query failure).
func (e *Engine) checkBackupSettings(ctx context.Context, pgMode pgmode.Mode) string {
	fn := e.settingsProvider()
	if fn == nil {
		return ""
	}
	settings, err := fn(ctx)
	if err != nil {
		e.logger.DebugContext(ctx, "backup health: settings query failed; skipping config readiness check", "error", err)
		return ""
	}
	return classifyBackupSettings(settings, pgMode)
}

// classifyBackupSettings maps PostgreSQL backup-related settings to a bounded
// readiness reason, or "" when they are fine. It is role-aware: archive_command
// and archive_mode are only meaningful on a primary (only it archives WAL),
// while restore_command is required on any node that may recover/restore.
func classifyBackupSettings(s PGSettings, pgMode pgmode.Mode) string {
	if pgMode.OutOfRecovery() {
		if strings.TrimSpace(s.ArchiveCommand) == "" {
			return ReadyReasonArchiveCommandUnset
		}
		if !archiveModeEnabled(s.ArchiveMode) {
			return ReadyReasonArchiveModeOff
		}
	}
	if strings.TrimSpace(s.RestoreCommand) == "" {
		return ReadyReasonRestoreCommandUnset
	}
	return ""
}

// archiveModeEnabled reports whether archive_mode permits archiving.
func archiveModeEnabled(mode string) bool {
	switch strings.TrimSpace(strings.ToLower(mode)) {
	case "on", "always":
		return true
	default:
		return false
	}
}

// resolveReadiness combines the repo, config, and archiving signals into a
// single bounded reason, worst-first: an unreachable repo or missing stanza
// dominates a config problem, which dominates an archiving failure.
func resolveReadiness(reachable bool, repoReason, configReason string, archivingFailing bool) string {
	if !reachable {
		return repoReason
	}
	if configReason != "" {
		return configReason
	}
	if archivingFailing {
		return ReadyReasonArchivingFailing
	}
	return ReadyReasonOK
}

// refreshArchiver measures the WAL archive backlog from pg_stat_archiver and
// the archive_status directory. Only a primary archives WAL, so on a standby it
// clears the reading and the backlog gauges stop being emitted.
//
// The backlog is measured here rather than derived at scrape time because it is
// a queue depth, not an age: it collapses to zero when the oldest pending
// segment is archived. On a query failure the previous reading is left in place
// but not refreshed, so constants.ArchiverStaleAfter retires it and alerting
// sees a gap instead of a value climbing on its own.
func (e *Engine) refreshArchiver(ctx context.Context, pgMode pgmode.Mode) {
	if !pgMode.OutOfRecovery() {
		e.health.applyArchiver(archiverState{measuredAt: time.Now()})
		return
	}

	fn := e.archiverStatsProvider()
	if fn == nil {
		return
	}
	stats, err := fn(ctx)
	if err != nil {
		// The role check assumes primary when it cannot tell, so a node whose
		// postgres is down fails this read on every tick. Warn once per streak.
		if e.archiverQueryFailing.CompareAndSwap(false, true) {
			e.logger.WarnContext(ctx, "backup health: pg_stat_archiver query failed; archive backlog gauges will go stale", "error", err)
		} else {
			e.logger.DebugContext(ctx, "backup health: pg_stat_archiver query still failing", "error", err)
		}
		return
	}
	e.archiverQueryFailing.Store(false)

	now := time.Now()
	var lag float64
	if !stats.OldestPending.IsZero() {
		lag = now.Sub(stats.OldestPending).Seconds()
	}
	e.health.applyArchiver(archiverState{
		onPrimary:     true,
		lastArchived:  stats.LastArchived,
		oldestPending: stats.OldestPending,
		pendingCount:  stats.PendingCount,
		lagSeconds:    lag,
		failing:       stats.FailedCount > 0 && stats.LastFailed.After(stats.LastArchived),
		measuredAt:    now,
	})
}

// refreshArchiverNow takes a single archiver reading, resolving the local role
// first since only a primary archives WAL.
func (e *Engine) refreshArchiverNow(ctx context.Context) {
	e.refreshArchiver(ctx, e.resolveRole(ctx))
}
