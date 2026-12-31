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
	"sync"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
	"github.com/multigres/multigres/go/tools/pgutil"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// migrationReconcileInterval is the period of the migration reconcile poller.
// The poller is the safety-net timer trigger; it also picks up a migration on
// a newly promoted primary within one interval.
const migrationReconcileInterval = 10 * time.Second

// StartMigrationCoordinator opts this manager into the Multigres Migrator migration
// coordinator: openLocked will launch the reconcile poller, and the migration
// gRPC service can drive migrations via MigrationCoordinatorIfPrimary. Called by
// the service layer at registration, mirroring StartBackupHealth.
func (pm *MultipoolerManager) StartMigrationCoordinator() {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	if pm.migrationEnabled {
		return
	}
	pm.migrationEnabled = true
	// Launch the poller now. StartMigrationCoordinator runs from the delayed gRPC
	// registration, which fires after the initial Open/openLocked, so openLocked
	// already ran with migrationEnabled=false and did not start the poller.
	// openLocked relaunches it on later re-opens on the fresh ctx.
	pm.startMigrationReconcilePollerLocked()
}

// startMigrationReconcilePollerLocked launches the migration reconcile poller
// on the current pm.ctx. Caller must hold pm.mu. Invoked from
// StartMigrationCoordinator on initial enable and from openLocked on every
// re-open.
func (pm *MultipoolerManager) startMigrationReconcilePollerLocked() {
	go pm.runMigrationReconcile(telemetry.WithTask(pm.ctx, "migration-reconcile"), migrationReconcileInterval)
}

// defaultGatewayPostgresPort is the multigateway's default Postgres-protocol
// listen port, used as the advertise port when
// --migration-target-advertise-port is 0. It mirrors the gateway default
// rather than importing the gateway config package, since a services/
// package must not depend on another service.
const defaultGatewayPostgresPort = 5432

// targetConnInfo builds a libpq conninfo the external source uses to reach the
// Multigres shard for the EXPORT-direction reverse subscription. It advertises
// the gateway address, not this pooler's topo Hostname: the gateway's
// replication tunnel proxies the stream to the shard's current primary and
// re-pins it across failover, so the subscription survives target failover
// without an ALTER SUBSCRIPTION CONNECTION. The pooler's own Hostname is a
// cluster-internal pod FQDN an outside source cannot resolve.
//
// EXPORT preconditions are enforced here so a set-direction to EXPORT fails
// fast with an actionable error instead of emitting an unreachable conninfo
// that only fails later at CREATE SUBSCRIPTION: the advertise host must be
// set, and slot-based replication must be enabled, since CREATE SUBSCRIPTION
// requests a non-temporary slot by default.
//
// Credentials are the resolved Postgres superuser; returns an error if the
// password is unavailable. v1 uses sslmode=disable; a TLS reverse path and a
// dedicated role are follow-ups.
func (pm *MultipoolerManager) targetConnInfo(database string) (string, error) {
	host := ""
	port := defaultGatewayPostgresPort
	if pm.config != nil {
		host = pm.config.MigrationTargetAdvertiseHost
		if pm.config.MigrationTargetAdvertisePort != 0 {
			port = pm.config.MigrationTargetAdvertisePort
		}
	}
	if host == "" {
		return "", errors.New("EXPORT requires --migration-target-advertise-host set to a gateway address reachable from the source")
	}
	if !pm.slotBasedReplicationEnabled() {
		return "", errors.New("EXPORT requires slot-based replication (--enable-slot-based-replication, on the gateway) enabled: CREATE SUBSCRIPTION requests a non-temporary slot, which the gateway's replication tunnel admits only when that feature is on")
	}
	user := constants.DefaultPostgresUser
	var password string
	if pm.connPoolMgr != nil {
		user = pm.connPoolMgr.PgUser()
		pw, ok := pm.connPoolMgr.PgPassword()
		if !ok {
			return "", errors.New("Postgres password not resolved for target conninfo")
		}
		password = pw
	}
	// database comes from the migration row, which an operator, or via
	// multiadmin's currently-unauthenticated gRPC surface any reachable caller,
	// controls. Every value here is quoted so an embedded space can never inject
	// an extra keyword=value pair that redirects this conninfo, which also
	// carries the real target superuser password, to an attacker-controlled
	// endpoint.
	return fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		pgutil.QuoteConnInfoValue(host), port, pgutil.QuoteConnInfoValue(user),
		pgutil.QuoteConnInfoValue(password), pgutil.QuoteConnInfoValue(database)), nil
}

// tableGroupShards returns the names of the active shards of the active
// tablegroup tableGroup, in keyspace order, and none when there is no such
// tablegroup. It reads the catalog through GetShardingCatalog, so it answers
// only with durable state, and only on the catalog primary.
func (pm *MultipoolerManager) tableGroupShards(ctx context.Context, tableGroup string) ([]string, error) {
	resp, err := pm.GetShardingCatalog(ctx, &multipoolermanagerdatapb.GetShardingCatalogRequest{})
	if err != nil {
		return nil, mterrors.Wrapf(err, "failed to read the shards of tablegroup %q", tableGroup)
	}
	snapshot, err := shardingcatalog.New(resp.GetSnapshot())
	if err != nil {
		return nil, mterrors.Wrapf(err, "failed to read the shards of tablegroup %q", tableGroup)
	}
	tg, ok := snapshot.TableGroupByName(tableGroup)
	if !ok || tg.State() != shardingcatalogpb.TableGroupState_TABLE_GROUP_STATE_ACTIVE {
		return nil, nil
	}
	active := tg.ActiveShards()
	names := make([]string, len(active))
	for i, shard := range active {
		names[i] = shard.Name()
	}
	return names, nil
}

// migrationCoordinator lazily builds the coordinator from the admin query
// service. Returns nil if the query service is not available yet.
func (pm *MultipoolerManager) migrationCoordinator() *migration.Coordinator {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	if pm.migrationCoord == nil {
		qs := pm.internalQueryService()
		if qs == nil {
			return nil
		}
		pm.migrationCoord = migration.NewCoordinator(qs, pm.logger, pm, pm.tableGroupShards, pm.targetConnInfo)
	}
	return pm.migrationCoord
}

// MigrationCoordinatorIfPrimary returns the migration coordinator only when
// this pooler is the shard primary. Migration operations mutate replication
// state and must run on the primary; a standby returns FAILED_PRECONDITION so
// the caller re-resolves the current primary and retries. It ensures the
// migration table exists on first use.
func (pm *MultipoolerManager) MigrationCoordinatorIfPrimary(ctx context.Context) (*migration.Coordinator, error) {
	if err := pm.checkPrimaryGuardrails(ctx); err != nil {
		return nil, err
	}
	coord := pm.migrationCoordinator()
	if coord == nil {
		return nil, errors.New("migration coordinator not available: query service not open")
	}
	if err := pm.ensureMigrationSchema(ctx, coord); err != nil {
		return nil, err
	}
	return coord, nil
}

// forgetMigrationState makes the next migration call on this pooler start from
// what postgres holds rather than from what the coordinator remembers. The
// coordinator outlives role changes, and what it remembers is only right for
// the primary tenure it was read in; see Coordinator.ForgetCachedMigrations.
// Called on every promotion, before pg_promote, so nothing read on this node
// before it became primary can survive into its tenure: the coordinator is
// gated to a postgres that is out of recovery, so it cannot reload the cache
// until the promotion has landed.
func (pm *MultipoolerManager) forgetMigrationState() {
	pm.mu.Lock()
	coord := pm.migrationCoord
	pm.migrationSchemaEnsured = false
	pm.mu.Unlock()
	pm.migrationReconcileLog.reset()
	if coord != nil {
		coord.ForgetCachedMigrations()
	}
}

// Consecutive failed attempts are tracked separately for serving transitions
// and tenures. An RPC retry cannot clear or mask a blocked serving transition.
const schemaFailureAlertEvery = 3

func (pm *MultipoolerManager) reportMigrationEnsure(ctx context.Context, failures *atomic.Uint64, path string, err error) error {
	if err == nil {
		failures.Store(0)
		return nil
	}
	if n := failures.Add(1); n%schemaFailureAlertEvery == 0 {
		pm.logger.ErrorContext(ctx, "migration schema upgrade still pending", "path", path, "attempts", n, "error", err)
	}
	return err
}

// ensureMigrationSchema runs EnsureSchema at most once per primary tenure
// (forgetMigrationState resets it on promotion). The schema is normally
// created at shard bootstrap and replicated in, and on the catalog shard
// ensureSidecarSchemas re-ensures it before the pooler serves as the primary
// (see ensureCatalogMigrationSchema); this covers the other shards bootstrapped
// before a table existed. Primary-only, since the caller has already passed
// primary guardrails.
//
// EnsureSchema reports ErrNoConnectionsTable when multigres.connections is
// absent. Off the catalog shard that is the normal state, and the schema is
// ensured. On the catalog shard it means the catalog ensure has not completed,
// so it is retried on the next call rather than leaving stat_migration
// uncreated. Return the ensure error so RPCs and the reconcile tick stop before reading.
func (pm *MultipoolerManager) ensureMigrationSchema(ctx context.Context, coord *migration.Coordinator) error {
	pm.mu.Lock()
	ensured := pm.migrationSchemaEnsured
	pm.mu.Unlock()
	if ensured {
		return nil
	}
	attempt, cancel := context.WithTimeout(ctx, migrationSchemaTimeout)
	defer cancel()
	if err := coord.EnsureSchema(attempt); err != nil {
		if !errors.Is(err, migration.ErrNoConnectionsTable) || pm.isCatalogShard() {
			return pm.reportMigrationEnsure(ctx, &pm.tenureSchemaFailures, "primary tenure", err)
		}
	}
	pm.mu.Lock()
	pm.migrationSchemaEnsured = true
	pm.mu.Unlock()
	return pm.reportMigrationEnsure(ctx, &pm.tenureSchemaFailures, "primary tenure", nil)
}

// errMigrationCoordinatorNotReady means the query service is not up yet, so
// the tick is skipped without touching the poller's error history.
var errMigrationCoordinatorNotReady = errors.New("migration coordinator not ready")

// runMigrationReconcileOnce is one tick of the reconcile poller. If this
// pooler is the primary of the catalog shard it ensures the migration schema
// and advances in-flight migrations, which is what picks a migration up on a
// newly promoted primary. It does nothing off the catalog shard, where
// migrations are not supported, and returns a role mismatch on a standby.
//
// It does not log the outcome. The error covers everything that went wrong in
// the tick, and the results are the per-migration outcomes of a successful
// listing. A schema failure ends the tick before anything is read.
func (pm *MultipoolerManager) runMigrationReconcileOnce(ctx context.Context) (map[int64]migration.ReconcileResult, error) {
	if err := pm.checkPrimaryGuardrails(ctx); err != nil {
		return nil, err
	}
	coord := pm.migrationCoordinator()
	if coord == nil {
		return nil, errMigrationCoordinatorNotReady
	}

	if err := pm.ensureMigrationSchema(ctx, coord); err != nil {
		return nil, err
	}
	if !pm.isCatalogShard() {
		// Migrations run on the catalog shard: their connections live in
		// multigres.connections, which exists there only.
		return nil, nil
	}
	return coord.Reconcile(ctx)
}

// migrationReconcileLog remembers what the reconcile poller last reported, so
// a failure that persists across ticks is logged once when it starts or
// changes, and once at info when it clears. It is reset on promotion so a
// failure that outlives a primary tenure logs afresh in the next one.
type migrationReconcileLog struct {
	mu sync.Mutex
	// generation counts resets, so a tick that started before one cannot report
	// into the next tenure.
	generation  uint64
	lastErr     string
	lastResults map[int64]migration.ReconcileResult
}

func (l *migrationReconcileLog) reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.resetLocked()
}

func (l *migrationReconcileLog) resetLocked() {
	l.generation++
	l.lastErr, l.lastResults = "", nil
}

// current returns the generation a tick must capture before it starts.
func (l *migrationReconcileLog) current() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.generation
}

// report logs the outcome of one tick that started in the given generation. A
// tick from an earlier generation is dropped, a tick that was skipped because
// the coordinator is not ready leaves the history alone, and a role mismatch
// ends the tenure, so it resets it.
func (l *migrationReconcileLog) report(ctx context.Context, logger *slog.Logger, generation uint64, results map[int64]migration.ReconcileResult, err error) {
	if errors.Is(err, errMigrationCoordinatorNotReady) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if generation != l.generation {
		return
	}
	if isRoleMismatch(err) {
		l.resetLocked()
		return
	}

	msg := errString(err)
	switch {
	case msg != "" && msg != l.lastErr:
		logger.WarnContext(ctx, "migration reconcile pass failed",
			"operation", "migration_reconcile", "error", err)
	case msg == "" && l.lastErr != "":
		logger.InfoContext(ctx, "migration reconcile pass succeeded again")
	}
	l.lastErr = msg

	if results == nil {
		return // nothing was listed this tick
	}
	for id, result := range results {
		prev := l.lastResults[id]
		switch {
		case result.Err != nil && (prev.Err == nil ||
			prev.Phase != result.Phase || errString(prev.Err) != errString(result.Err)):
			logger.WarnContext(ctx, "reconcile migration failed",
				"migration", id, "phase", result.Phase, "error", result.Err)
		case result.Err == nil && prev.Err != nil:
			logger.InfoContext(ctx, "reconcile migration succeeded again",
				"migration", id, "phase", result.Phase)
		}
	}
	l.lastResults = results
}

// runMigrationReconcile is the reconcile poller: it runs a tick on every
// interval and logs what changed since the last one.
func (pm *MultipoolerManager) runMigrationReconcile(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		generation := pm.migrationReconcileLog.current()
		results, err := pm.runMigrationReconcileOnce(ctx)
		pm.migrationReconcileLog.report(ctx, pm.logger, generation, results, err)
	}
}
