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
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/backup"
	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/eventlog"
	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/servenv"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/common/timeouts"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/services/multipooler/internal/connpoolmanager"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/heartbeat"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/actionlock"
	backupengine "github.com/multigres/multigres/go/services/multipooler/internal/manager/backup"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
	"github.com/multigres/multigres/go/services/multipooler/internal/pgmode"
	"github.com/multigres/multigres/go/services/multipooler/internal/poolerserver"
	"github.com/multigres/multigres/go/services/multipooler/internal/pubsub"
	"github.com/multigres/multigres/go/services/multipooler/internal/replicationstats"
	"github.com/multigres/multigres/go/services/multipooler/internal/schematracker"
	"github.com/multigres/multigres/go/tools/ctxutil"
	"github.com/multigres/multigres/go/tools/grpccommon"
	"github.com/multigres/multigres/go/tools/retry"
	"github.com/multigres/multigres/go/tools/telemetry"
	"github.com/multigres/multigres/go/tools/timer"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
)

// ManagerState represents the state of the MultipoolerManager
type ManagerState string

const (
	// ManagerStateStarting indicates the manager is starting and loading the multipooler record
	ManagerStateStarting ManagerState = "starting"
	// ManagerStateReady indicates the manager has successfully loaded the multipooler record
	ManagerStateReady ManagerState = "ready"
	// ManagerStateError indicates the manager failed to load the multipooler record
	ManagerStateError ManagerState = "error"
)

// MultipoolerManager manages the pooler lifecycle and PostgreSQL operations
type MultipoolerManager struct {
	logger     *slog.Logger
	metrics    *managerMetrics
	config     *Config
	topoClient topoclient.Store
	// Deprecated: use servicePoolerID instead.
	serviceID       *clustermetadatapb.ID
	servicePoolerID consensus.ReplicaID
	replTracker     *heartbeat.ReplTracker
	pubsubListener  *pubsub.Listener
	replStats       *replicationstats.Tracker
	schemaTracker   *schematracker.Tracker
	pgctldClient    pgctldpb.PgCtldClient

	// catalog tracks the catalog shard's catalog writes and proves its reads
	// durable (catalog_store.go).
	catalog *catalogStore

	// connPoolMgr manages all connection pools (admin, regular, reserved)
	connPoolMgr connpoolmanager.PoolManager

	// qsc is the query service controller
	// This controller handles query serving while the manager orchestrates lifecycle,
	// topology, consensus, and replication operations.
	qsc poolerserver.PoolerController

	// actionLock is there to run only one action at a time.
	// This lock can be held for long periods of time (hours),
	// like in the case of a restore. This lock must be obtained
	// first before other mutexes.
	actionLock *actionlock.ActionLock

	// Multipooler record from topology and startup state

	// mu is the mutex for the manager's state. It must be held for the
	// following:
	// - Reading state
	// - Changing state. This can cause the lock to be held for long periods
	//   of time, particularly when updating external systems (e.g. the topo)
	//   to match the manager's state.
	mu sync.Mutex

	isOpen bool
	// record owns the local Multipooler topology entry: reads, writes, and
	// eventually-consistent publishing to etcd. Type and ServingStatus are
	// exclusively written through record.Mutate (today only by StateManager);
	// the remaining fields are immutable after construction and exposed via
	// typed accessors that read without locking.
	record       *poolerRecord
	state        ManagerState
	stateError   error
	consensusMgr *consensus.ConsensusManager
	topoLoaded   bool
	ctx          context.Context
	cancel       context.CancelFunc
	loadTimeout  time.Duration

	// shutdownCtx is cancelled at the end of GracefulShutdown to signal
	// long-lived subscribers (currently the health-stream gRPC handlers via
	// SubscribeHealth) that they should disconnect immediately rather than
	// wait for their own context to be cancelled. This unblocks
	// grpcServer.GracefulStop, which would otherwise wait for the stream
	// handlers to return on their own.
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc

	// readyChan is closed when state becomes Ready or Error, to broadcast to all waiters.
	// Unbuffered is safe here because we only close() the channel (which never blocks
	// and broadcasts to all receivers) rather than sending to it.
	readyChan chan struct{}

	// pgpassPath is the path to the libpq password file written at startup.
	// Passed via PGPASSFILE to pgbackrest commands so the password is not
	// exposed in the process environment.
	pgpassPath string

	// pgMonitorRetryInterval is the interval between auto-restore retry attempts.
	// Defaults to 1 second. Can be set to a shorter duration for testing.
	pgMonitorRetryInterval time.Duration

	// initialized tracks whether this pooler has been fully initialized.
	// Once true, stays true for the lifetime of the manager.
	initialized bool

	// Leader-resignation and cohort-eligibility state now live on consensusMgr
	// (consensus.ConsensusManager), alongside the term promises and rule store.

	// pgMonitor manages the PostgreSQL monitoring loop. See periodicRunner.
	pgMonitor periodicRunner

	// promotionInProgress is set while pg_promote() has been called but postgres has not yet
	// transitioned to primary mode. Cleared when promotion completes (success or failure).
	// Reported in the health status so multiorch can suppress spurious PrimaryIsDead detection.
	promotionInProgress atomic.Bool

	// postgresRestartsDisabled suppresses auto-restart of a stopped PostgreSQL instance.
	// When set, the monitor continues to run and detect problems but skips the start action.
	// False by default (restarts enabled); tests and demos set it during controlled failovers.
	postgresRestartsDisabled atomic.Bool

	// walReceiverManuallyStopped is set by StopReplication when it clears
	// primary_conninfo (RECEIVER_ONLY / REPLAY_AND_RECEIVER modes). It tells
	// the postgres monitor not to "self-heal" the cleared conninfo back to
	// the recorded primary — the admin/test explicitly asked replication to
	// stop. While set, this pooler publishes COHORT_ELIGIBILITY_INELIGIBLE
	// in its status so the coordinator does not try to include it in the
	// cohort. Cleared by SetPrimary and demoteStalePrimaryLocked —
	// anything that re-establishes a primary
	// link is interpreted as the admin signal expiring. Not persisted; a
	// process restart implicitly clears it.
	walReceiverManuallyStopped atomic.Bool

	// standbyStuckSince debounces the monitor's self-detection of a diverged
	// standby. It holds the UnixNano of the first tick on which this standby was
	// observed unable to stream from its correctly-recorded leader (0 = not
	// currently stuck). Only once the condition has persisted past
	// standbyStuckDivergenceThreshold does the monitor conclude the WAL has
	// diverged and set suspectedDivergence, so a transient reconnect does not
	// trigger a needless stop+rewind. Reset the moment streaming resumes or the
	// stuck preconditions no longer hold.
	standbyStuckSince atomic.Int64

	// leaderReachableFn, when non-nil, overrides the divergence gate's leader
	// liveness dial (standbyStuckDiverged -> leaderReachable). Tests set it because
	// they have no real leader postgres to TCP-dial; production leaves it nil to
	// use the default net.Dialer.
	leaderReachableFn func(host string, port int32) bool

	// pgMonitorLastLoggedReason tracks the last logged reason in the monitor to avoid duplicate logs.
	pgMonitorLastLoggedReason string

	// Unrecoverable-postgres (FATAL-loop) classifier state. All fields are touched
	// only from the single-goroutine monitor iteration (monitorPostgresIteration
	// and its callees under the action lock), so they need no synchronisation.
	// The durable verdict itself is published on the pooler record as
	// LIFECYCLE_QUARANTINED — the record is the source of truth.
	//
	// unrecoverableTimeout is how long postgres may continuously fail to recover
	// before the pooler quarantines itself. It is the primary gate. 0 disables it.
	unrecoverableTimeout time.Duration
	// unrecoverableMinAttempts is the floor of genuine failed recovery attempts
	// required alongside the timeout. <= 0 falls back to
	// defaultUnrecoverableMinAttempts (see trackRecoveryOutcome).
	unrecoverableMinAttempts int
	// unrecoverableFailedAttempts counts consecutive failed recovery attempts in
	// the current streak (reset to 0 whenever postgres is observed running); it
	// backs the minimum-attempts floor so we never quarantine on too few attempts.
	unrecoverableFailedAttempts int
	// unrecoverableFirstFailureAt anchors the timeout: elapsed since the first
	// failure in the current streak is compared against unrecoverableTimeout.
	unrecoverableFirstFailureAt time.Time
	// nowFn returns the current time; overridable in tests so the timeout gate is
	// deterministic. nil means time.Now (see now()).
	nowFn func() time.Time

	// stateManager coordinates serving state transitions across components
	// (query service, heartbeat tracker) and updates the multipooler record.
	stateManager *StateManager

	// backup is the pgBackRest engine. The manager orchestrates lifecycle and
	// owns the gRPC handlers, delegating the pgBackRest steps to the engine.
	backup *backupengine.Engine

	// backupHealthEnabled records whether the service layer opted this manager
	// into the background backup-health poller (via StartBackupHealth). When
	// set, openLocked (re)launches the poller on every open so it survives
	// Pause/resume cycles, which recreate pm.ctx. RPC/consensus unit tests that
	// never call StartBackupHealth leave this false, so they don't spin up
	// background pg queries. Guarded by pm.mu.
	backupHealthEnabled bool

	// tableGroupOpsEnabled records whether the service layer opted this manager
	// into the tablegroup completion loop (via StartTableGroupOperations).
	// Like backupHealthEnabled: openLocked relaunches the loop on every open.
	// Guarded by pm.mu.
	tableGroupOpsEnabled bool

	// healthStreamer streams health state to subscribers.
	// Owns all health-related state and provides typed update methods.
	healthStreamer *healthStreamer

	// migrationEnabled records whether the service layer opted this manager into
	// the Multigres Migrator migration coordinator. When set, openLocked launches
	// the reconcile poller on the fresh context so it survives Pause/resume;
	// tests that never opt in leave it false and spin up no background migration
	// work. Guarded by pm.mu.
	migrationEnabled bool

	// migrationCoord is the lazily-constructed Multigres Migrator coordinator,
	// built from the admin query service on first use. It is active only on the
	// primary; callers gate via MigrationCoordinatorIfPrimary. Both fields
	// guarded by pm.mu.
	migrationCoord         *migration.Coordinator
	migrationSchemaEnsured bool
	tenureSchemaFailures   atomic.Uint64
	catalogSchemaFailures  atomic.Uint64

	// migrationReconcileLog is what the reconcile poller last logged. It locks
	// internally.
	migrationReconcileLog migrationReconcileLog

	// fenceGateEnabled is set unless the pooler has nothing to fence (a
	// static leader: Minigres). It arms the query server's fence gate and
	// enables the catalog reader (catalog_refresh.go). Immutable.
	fenceGateEnabled bool
	// catalogReadsOnce starts the background catalog reader once.
	catalogReadsOnce sync.Once
	// fenceAcks is what this pooler has acknowledged in its current fence
	// gate epoch (catalog_refresh.go).
	fenceAcks fenceAckSet
	// shardPrimary is this pooler's registration as its shard's primary in
	// the catalog, made whenever it is routing primary; its catalog reads wait
	// for it (shard_primary.go).
	shardPrimary shardPrimaryRegistration

	// migrationImportHold is the migration serving gate, stored as a
	// migrationHoldState: held when an active migration on this shard is in
	// the IMPORT direction, so this pooler must not serve client queries
	// until it is activated. The zero value is migrationHoldUnknown, distinct
	// from migrationHoldNotHeld, so callers can tell "never successfully
	// read" from "confirmed clear" instead of conflating the two into a
	// single false. Refreshed from the replicated multigres.migration table
	// by the postgres monitor, so it holds on primary and standbys alike and
	// survives failover, and read by the serving-state drift check. Atomic so
	// the monitor reads it without pm.mu.
	migrationImportHold atomic.Int32
}

// promotionState tracks which parts of the promotion are complete
type promotionState struct {
	pgMode     pgmode.Mode
	currentLSN string
}

// demotionState tracks which parts of the demotion are complete
type demotionState struct {
	routingState *clustermetadatapb.RoutingState
	isReadOnly   bool   // default_transaction_read_only = on
	finalLSN     string // Captured LSN before demotion
}

// NewMultipoolerManager creates a new MultipoolerManager instance
func NewMultipoolerManager(logger *slog.Logger, multipooler *clustermetadatapb.Multipooler, config *Config) (*MultipoolerManager, error) {
	return NewMultipoolerManagerWithTimeout(logger, multipooler, config, 5*time.Minute)
}

// registerAndSyncStateAware is swappable in tests to exercise the failure
// path of syncing a late-registered StateAware component.
var registerAndSyncStateAware = func(ctx context.Context, stateManager *StateManager, component StateAware) error {
	return stateManager.RegisterAndSync(ctx, component)
}

// NewMultipoolerManagerWithTimeout creates a new MultipoolerManager instance with a custom load timeout
func NewMultipoolerManagerWithTimeout(logger *slog.Logger, multipooler *clustermetadatapb.Multipooler, config *Config, loadTimeout time.Duration) (*MultipoolerManager, error) {
	return newMultipoolerManager(logger, multipooler, config, loadTimeout, overrides{})
}

// overrides carries test-only injections for the constructor core. Its zero
// value is the production path; tests populate it via NewMultipoolerManagerForTesting.
type overrides struct {
	// qsc, when non-nil, replaces the query-pooler server the constructor would
	// otherwise build (so tests can supply a mock query service). The consensus
	// rule store is built over qsc.InternalQueryService(), so injecting a mock
	// here also points the rule store at the mock.
	qsc poolerserver.PoolerController
	// consensusMgr, when non-nil, replaces the ConsensusManager the constructor
	// would otherwise build (so tests can supply one with a fake rule store).
	consensusMgr *consensus.ConsensusManager
	// pgMonitor, when non-nil, replaces the timer.PeriodicRunner the
	// constructor would otherwise build (see periodicRunner).
	pgMonitor periodicRunner
}

// periodicRunner is the subset of *timer.PeriodicRunner's API the manager
// uses to drive the postgres monitor loop. Abstracted so
// NewMultipoolerManagerForTesting can inject a no-op implementation that
// never actually ticks — see that constructor for why.
type periodicRunner interface {
	StartWithOptions(callback func(ctx context.Context), opts ...timer.StartOption) bool
	Stop()
}

// newMultipoolerManager is the constructor core shared by the production
// constructors and the test constructor. ov is the zero value in production.
func newMultipoolerManager(logger *slog.Logger, multipooler *clustermetadatapb.Multipooler, config *Config, loadTimeout time.Duration, ov overrides) (*MultipoolerManager, error) {
	// Validate required multipooler fields
	if multipooler == nil {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "multipooler is required")
	}
	// Fail before constructing any management clients for modes this manager
	// does not understand: every managed mode, and unmanaged.
	unmanaged := !topoclient.IsManagedPooler(multipooler)
	if unmanaged && multipooler.GetLeadershipMode() != clustermetadatapb.LeadershipMode_LEADERSHIP_MODE_UNMANAGED {
		return nil, mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "leadership mode is not supported by this manager")
	}
	if multipooler.GetShardRef().GetTableGroup() == "" {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "TableGroup is required")
	}
	if multipooler.GetShardRef().GetShard() == "" {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "Shard is required")
	}
	if multipooler.Id == nil {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "Multipooler.Id is required")
	}
	svcPoolerID, err := consensus.NewReplicaID(multipooler.Id)
	if err != nil {
		return nil, mterrors.Wrap(err, "invalid Multipooler.Id")
	}

	// An unmanaged pooler fronts an external database, never the default cohort that
	// holds cluster metadata: it would take over the whole shard as far as
	// gateways and the orchestrator are concerned.
	if unmanaged {
		if err := validateUnmanagedTableGroup(multipooler.GetShardRef().GetTableGroup()); err != nil {
			return nil, err
		}
	}
	// The external backend is what an unmanaged pooler dials and probes, and only an
	// unmanaged pooler has one: deciding it here keeps the mode the one thing that says
	// which kind of pooler this is.
	if err := validateUnmanagedConfig(unmanaged, multipooler.GetShardRef().GetDatabase(), config); err != nil {
		return nil, err
	}
	// Fail fast on a tablegroup/shard this pooler cannot serve.
	if err := keyrange.ValidateTableGroupAndShard(multipooler.GetShardRef().GetTableGroup(), multipooler.GetShardRef().GetShard()); err != nil {
		return nil, mterrors.Wrap(err, "invalid tablegroup/shard")
	}

	record, err := newPoolerRecord(logger, config.TopoClient, multipooler)
	if err != nil {
		return nil, mterrors.Wrap(err, "invalid initial pooler record")
	}

	ctx, cancel := context.WithCancel(context.TODO())

	// Create pgctld gRPC client
	var pgctldClient pgctldpb.PgCtldClient
	if !unmanaged && config.PgctldAddr != "" {
		conn, err := grpccommon.NewClient(config.PgctldAddr, grpccommon.WithDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())))
		if err != nil {
			logger.ErrorContext(ctx, "failed to create pgctld gRPC client", "error", err, "addr", config.PgctldAddr)
			// Continue without client - operations that need it will fail gracefully
		} else {
			rawClient := pgctldpb.NewPgCtldClient(conn)
			pgctldClient = NewProtectedPgctldClient(rawClient)
			logger.InfoContext(ctx, "created pgctld gRPC client", "addr", config.PgctldAddr)
		}
	}

	// Create connection pool manager from config
	var connPoolMgr connpoolmanager.PoolManager
	if config.ConnPoolConfig != nil {
		connPoolMgr = config.ConnPoolConfig.NewManager(logger)
	}

	monitorRetryInterval := 5 * time.Second
	monitorRunner := ov.pgMonitor
	if monitorRunner == nil {
		monitorRunner = timer.NewPeriodicRunner(telemetry.WithTask(ctx, "postgres-monitor"), monitorRetryInterval)
	}

	metrics, metricsErr := newManagerMetrics()
	if metricsErr != nil {
		logger.ErrorContext(ctx, "failed to register manager metrics", "error", metricsErr)
	}

	pm := &MultipoolerManager{
		logger:                 logger.With("pooler_name", multipooler.Id.GetName()),
		metrics:                metrics,
		config:                 config,
		topoClient:             config.TopoClient,
		serviceID:              multipooler.Id,
		servicePoolerID:        svcPoolerID,
		record:                 record,
		actionLock:             actionlock.NewActionLock(),
		state:                  ManagerStateStarting,
		loadTimeout:            loadTimeout,
		pgMonitorRetryInterval: monitorRetryInterval,

		unrecoverableTimeout:     config.PostgresUnrecoverableTimeout,
		unrecoverableMinAttempts: config.PostgresUnrecoverableMinAttempts,
		pgctldClient:             pgctldClient,
		connPoolMgr:              connPoolMgr,
		readyChan:                make(chan struct{}),
		pgMonitor:                monitorRunner,
		fenceGateEnabled:         !config.StaticLeader,
		healthStreamer:           newHealthStreamer(logger, multipooler.Id, multipooler.GetShardRef().GetTableGroup(), multipooler.GetShardRef().GetShard()),
		// We create a dummy context because some unit tests need them.
		// These will be overwritten when Open gets called.
		ctx:    ctx,
		cancel: cancel,
	}
	pm.catalog = newCatalogStore(pm)

	// Apply the configured health-stream staleness override (zero is ignored,
	// keeping the built-in default). Set before serving so the very first
	// broadcast already advertises the override.
	pm.healthStreamer.SetRecommendedStalenessTimeout(config.HealthStreamStalenessTimeout)

	// shutdownCtx is independent of ctx: ctx is recreated on every Open(),
	// while shutdownCtx exists for the lifetime of the manager and is
	// cancelled exactly once, by GracefulShutdown. Background root is
	// intentional: this ctx must outlive any Open()/Close() cycle so
	// long-lived stream subscribers can keep watching it.
	pm.shutdownCtx, pm.shutdownCancel = context.WithCancel(ctxutil.Detach(ctx))

	// Create the query service controller with the pool manager.
	// Get the drain grace period from connpool config (0 means use default).
	var drainGracePeriod time.Duration
	if config.ConnPoolConfig != nil {
		drainGracePeriod = config.ConnPoolConfig.DrainGracePeriod()
	}
	if ov.qsc != nil {
		pm.qsc = ov.qsc
	} else {
		pm.qsc = poolerserver.NewQueryPoolerServer(logger, connPoolMgr, multipooler.Id, multipooler.GetShardRef().GetTableGroup(), multipooler.GetShardRef().GetShard(), pm, drainGracePeriod, config.BackendVpidTrackingEnabled,
			// An unmanaged pooler's database is not Multigres's: its drains
			// end the work left without killing backends (see poolerserver
			// drain.go).
			!unmanaged)
	}
	// Armed before anything is served, so a primary admits no application
	// work until it has read its fences (see catalog_refresh.go).
	if pm.fenceGateEnabled {
		pm.qsc.EnableFenceGate()
	}

	// ConsensusManager owns its own wiring (durable promise store + rule store +
	// sync-standby manager). LoadPromises loads the persisted term from disk on
	// the consensus-enabled path; a missing file means term=0 (new node), and
	// only an actual read/parse error fails the constructor. A test may inject a
	// pre-built ConsensusManager (e.g. with a fake rule store) instead.
	if unmanaged {
		// External databases do not participate in consensus.
	} else if ov.consensusMgr != nil {
		pm.consensusMgr = ov.consensusMgr
	} else {
		pm.consensusMgr, err = consensus.NewConsensusManager(consensus.Deps{
			Logger:       pm.logger,
			QueryService: pm.qsc.InternalQueryService(),
			PoolerDir:    pm.record.PoolerDir(),
			ID:           multipooler.Id,
			Broadcaster:  pm.healthStreamer,
			LoadPromises: config.ConsensusEnabled,
			StaticLeader: config.StaticLeader,
			// A decided rule follows a proposal a sync standby already acked, which is
			// as good a proof the leader can commit as a heartbeat.
			OnProposalAcked: pm.writeHeartbeatForAckedProposal,
		})
		if err != nil {
			cancel()
			return nil, err
		}
	}

	// The health streamer must wait for the query server to update its type before
	// broadcasting SERVING transitions, so the gateway doesn't discover the new
	// primary before the pooler is ready to accept requests for that type.
	pm.healthStreamer.SetQueryServer(pm.qsc)

	// Create the serving state manager with the query service and health streamer as initial components.
	// The ReplTracker is registered later when heartbeat is started.
	consensusStatus := func() *clustermetadatapb.ConsensusStatus { return nil }
	if pm.consensusMgr != nil {
		consensusStatus = pm.consensusMgr.CachedConsensusStatus
	}
	pm.stateManager = NewStateManager(logger, pm.record, consensusStatus, pm.qsc, pm.healthStreamer)
	pm.stateManager.SetBeforeServingPrimary(pm.beforeServingPrimary)
	if stateAwareConnPoolMgr, ok := connPoolMgr.(StateAware); ok {
		if err := registerAndSyncStateAware(ctx, pm.stateManager, stateAwareConnPoolMgr); err != nil {
			cancel()
			return nil, fmt.Errorf("failed to sync connection pool metrics state: %w", err)
		}
	}

	// An unmanaged pooler has no backup engine: backups belong to whoever owns
	// the external PostgreSQL.
	if unmanaged {
		return pm, nil
	}

	// Construct the pgBackRest engine. It owns all pgBackRest interaction and its
	// own metrics. The pgbackrest.conf path, pgpass file, and repo config are
	// supplied later (SetConfigPath / SetPgpassPath / SetBackupConfig) once
	// topology and the backup location have loaded.
	pm.backup = backupengine.NewEngine(pm.logger, pm.runLongCommand, pm.record, backupengine.Settings{
		WALReadiness:  pm.walCommandReadiness,
		PgpassPath:    pm.pgpassPath,
		PgDataDir:     postgresDataDir(),
		NoBackupLease: config.StaticLeader,
	})
	// Wire the backup-health poller to the manager's pg connection: role
	// (only a primary archives WAL), pg_stat_archiver (WAL archive lag), and
	// the backup-relevant settings (archive/restore config).
	pm.backup.SetRoleProvider(pm.postgresMode)
	pm.backup.SetArchiverStatsProvider(pm.archiverStats)
	pm.backup.SetPGSettingsProvider(pm.backupSettings)

	return pm, nil
}

// internalQueryService returns the InternalQueryService for executing queries via the connection pool.
func (pm *MultipoolerManager) internalQueryService() executor.InternalQueryService {
	if pm.qsc == nil {
		return nil
	}
	return pm.qsc.InternalQueryService()
}

// DoUpdateRule applies a rule update to the manager's rule store and returns
// the new position. This is used by the gRPC handler to implement rule updates
// via the API.
func (pm *MultipoolerManager) DoUpdateRule(ctx context.Context, update *consensus.RuleUpdateBuilder) (*clustermetadatapb.PoolerPosition, error) {
	ruleWriteCtx, ruleWriteSpan := telemetry.Tracer().Start(ctx, "consensus/rule-write")
	defer ruleWriteSpan.End()
	return pm.consensusMgr.Rules().UpdateRule(ruleWriteCtx, update)
}

// adminQuery executes a query on the admin (true-superuser) pool via the
// InternalQueryService's QueryAdmin method. Every manager query is
// control-plane work (recovery probes, replication and consensus control,
// promotion, sidecar schema), which must not queue behind saturated user
// pools — so these admin-pool helpers are the only query path the manager has.
func (pm *MultipoolerManager) adminQuery(ctx context.Context, sql string) (*sqltypes.Result, error) {
	queryService := pm.internalQueryService()
	if queryService == nil {
		return nil, errors.New("internal query service not available")
	}
	return queryService.QueryAdmin(ctx, sql)
}

// adminExec executes a command that doesn't return rows on the admin
// (true-superuser) pool.
func (pm *MultipoolerManager) adminExec(ctx context.Context, sql string) error {
	_, err := pm.adminQuery(ctx, sql)
	return err
}

// adminQueryArgs executes a parameterized query on the admin (true-superuser)
// pool and returns the result. Parameterization helps prevent SQL injection.
func (pm *MultipoolerManager) adminQueryArgs(ctx context.Context, sql string, args ...any) (*sqltypes.Result, error) {
	queryService := pm.internalQueryService()
	if queryService == nil {
		return nil, errors.New("internal query service not available")
	}
	return queryService.QueryAdminArgs(ctx, sql, args...)
}

// adminExecArgs executes a parameterized command that doesn't return rows on
// the admin (true-superuser) pool.
func (pm *MultipoolerManager) adminExecArgs(ctx context.Context, sql string, args ...any) error {
	_, err := pm.adminQueryArgs(ctx, sql, args...)
	return err
}

// Open opens the database connections and starts background operations, then
// transitions the pooler to SERVING. This is the entry point for first-time
// startup; resume-from-Pause goes through openLocked directly so it can
// restore the pre-Pause serving state rather than blindly setting SERVING.
//
// This operation is infallible — if connection pools fail to open, queries
// will fail gracefully at query time rather than preventing the manager
// from opening. Open is idempotent and safe to call multiple times.
//
// ctx must carry an action lock. The state transition publishes through
// pm.record.Mutate, which asserts the lock.
func (pm *MultipoolerManager) Open(ctx context.Context) {
	// An unmanaged pooler starts closed; its monitor opens it once the backend is ready.
	if pm.IsUnmanaged() {
		pm.openLocked(ctx, clustermetadatapb.PoolerServingStatus_DISABLED)
		return
	}
	pm.openLocked(ctx, clustermetadatapb.PoolerServingStatus_SERVING)
}

// IsUnmanaged reports whether this pooler fronts an external PostgreSQL. The
// mode is immutable for the lifetime of the process.
func (pm *MultipoolerManager) IsUnmanaged() bool {
	return pm.record.unmanaged()
}

// openLocked is the shared implementation of Open and Pause's resume. It
// brings up connections and background goroutines, then transitions to the
// caller-supplied target serving status. Open uses SERVING; resume passes
// the serving status that was current immediately before the Pause so the
// pre-Pause state is restored faithfully (important for stale-primary
// demote, which Pauses while the pooler is intentionally DISABLED and
// must not be flipped back to SERVING by resume).
func (pm *MultipoolerManager) openLocked(ctx context.Context, targetServingStatus clustermetadatapb.PoolerServingStatus) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	if pm.isOpen {
		return
	}

	pm.ctx, pm.cancel = context.WithCancel(context.TODO())

	pm.openConnectionsLocked()
	pm.logger.InfoContext(pm.ctx, "MultipoolerManager opened database connection") //nolint:sloglint // message intentionally starts with an operation name or proper noun

	// The postgres monitor belongs to a managed postgres: it repairs, restarts and rewinds
	// it. An external endpoint is only observed (a failed probe withdraws readiness). The
	// sidecar schemas are not ensured here: the StateManager ensures them before a managed
	// pooler serves as the primary (see beforeServingPrimary), which the transition below or
	// the monitor's next drift fix reaches once postgres is known to be out of recovery; an
	// external endpoint gets none.
	if pm.IsUnmanaged() {
		pm.pgMonitor.StartWithOptions(func(ctx context.Context) { pm.checkExternalReadiness(ctx) }, timer.WithFastStart())
	} else {
		pm.startPostgresMonitorPollerLocked()
	}

	pm.isOpen = true

	// Relaunch the backup-health poller on the fresh context when the service
	// layer has opted in (see StartBackupHealth). closeLocked cancels pm.ctx,
	// which stops the previous poller goroutine; without this, a Pause/resume
	// cycle (pg_rewind, restart-as-standby, stale-primary demote) would leave
	// the passive backup-health gauges frozen for the rest of the process.
	if pm.backupHealthEnabled {
		pm.startBackupHealthPollerLocked()
	}

	// Relaunch the tablegroup completion loop on the fresh context when the
	// service layer has opted in (see StartTableGroupOperations). It runs
	// passes only while this pooler is the catalog primary.
	if pm.tableGroupOpsEnabled {
		pm.startTableGroupOperationsLocked()
	}

	// Relaunch the migration reconcile poller on the fresh context when the
	// service layer has opted in. It is a no-op on standbys and drives in-flight
	// migrations on the primary.
	if pm.migrationEnabled {
		pm.startMigrationReconcilePollerLocked()
	}

	// Seed the migration serving gate from the replicated multigres.migration
	// table before publishing the target status: without this, a pooler
	// restarting mid-IMPORT would publish targetServingStatus unreconciled,
	// based solely on migrationImportHold's zero value (migrationHoldUnknown,
	// which reads as not-held), and only self-correct on the next
	// postgres-monitor tick — which can't run any earlier than this anyway,
	// since its first step requires manager readiness that hasn't been
	// reached yet at this point in startup. A few quick, local retries give
	// this first read a real chance to land rather than leaving the gate
	// unresolved on a single transient hiccup; safe to call here since
	// openConnectionsLocked has already run.
	pm.resolveMigrationHoldBeforeServing(ctx)

	// Start health heartbeat goroutine and transition to the target status.
	// Mutate notifies all components (query service, heartbeat, health streamer)
	// and Mutates the record. The publisher (if running, started by
	// StartTopoRegistration) picks it up and writes to etcd. Only the serving
	// status changes here; the role is left as the record already holds it.
	go pm.runHealthHeartbeat(telemetry.WithTask(pm.ctx, "health-heartbeat"), timeouts.DefaultHealthHeartbeatInterval)
	if pm.refreshesCatalogVersions() {
		go pm.runCatalogVersionRefresh(telemetry.WithTask(pm.ctx, "catalog-version-refresh"), catalogVersionRefreshInterval)
	}
	if err := pm.stateManager.Mutate(ctx, func(s *servingStateMutation) {
		s.ServingStatus = targetServingStatus
		s.applyHold(observedHold(false, pm.migrationServingHold()))
	}); err != nil {
		pm.logger.ErrorContext(ctx, "failed to transition serving status on open", "target", targetServingStatus, "error", err)
	}
}

// Pause temporarily closes the manager for maintenance operations that require
// exclusive database access (e.g., pg_rewind). Returns a resume function that
// MUST be called to reopen the manager.
//
// The resume function is safe to call multiple times (idempotent). This allows
// using both defer and explicit calls:
//
//	resume := pm.Pause(ctx)
//	defer resume(ctx)  // Guarantees cleanup
//	// ... perform maintenance ...
//	resume(ctx)        // Explicit resume at the right time
//	// defer will call resume(ctx) again safely
//
// ctx passed to Pause must carry an action lock; the close state transition
// publishes through pm.record.Mutate. The ctx passed to resume must also
// carry an action lock (typically the same handler's lock — it does not
// have to be the same context value, but the lock must still be held).
//
// Pause records the serving status at the time of the call and resume
// restores it. This matters during stale-primary demote, which Pauses
// while the pooler is intentionally DISABLED: a hard-coded
// "resume → SERVING" would publish a transient (PRIMARY, SERVING) to etcd
// between the Pause and the subsequent ChangeType to REPLICA, which the
// gateway would briefly cache as the new primary.
//
// Note: Pause() cancels the manager's context, but openLocked creates a fresh one.
func (pm *MultipoolerManager) Pause(ctx context.Context) (resume func(context.Context)) {
	// TODO: AssertActionLockHeld will itself panic once we add panic recovery in
	// key places; until then, panic here rather than silently proceeding without
	// the lock.
	if err := actionlock.AssertActionLockHeld(ctx); err != nil {
		panic(err)
	}

	preServingStatus := pm.record.ServingStatus()
	if !pm.closeLocked(ctx, "paused") {
		pm.logger.ErrorContext(ctx, "MultipoolerManager: Pause() called on already-closed manager") //nolint:sloglint // message intentionally starts with an operation name or proper noun
	}

	return func(resumeCtx context.Context) {
		pm.openLocked(resumeCtx, preServingStatus)
	}
}

// ShutdownForTest tears down the manager. Test-only: production shutdown
// flows through Multipooler.Shutdown → StopTopoRegistration, which holds
// the action lock from the surrounding senv lifecycle. Tests construct
// managers ad hoc and need a one-call cleanup.
//
// Cleans up in the same order production does: stops the publisher and
// cancels toporeg retries (no-op if StartTopoRegistration was never
// called), then closes the manager. This prevents the publisher
// goroutine from outliving the topo client and panicking on its next
// publish.
//
// ctx must NOT be cancelled — the action-lock acquire short-circuits on a
// cancelled ctx. From t.Cleanup (where t.Context() is already cancelled),
// pass context.Background() or ctxutil.Detach(t.Context()) instead.
//
// Safe to call multiple times and safe to call even if never opened.
func (pm *MultipoolerManager) ShutdownForTest(ctx context.Context) {
	pm.StopTopoRegistration(ctx)

	lockCtx, err := pm.actionLock.Acquire(ctx, "ShutdownForTest")
	if err != nil {
		pm.logger.ErrorContext(ctx, "ShutdownForTest: action lock acquire failed", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		return
	}
	defer pm.actionLock.Release(lockCtx)

	pm.pgMonitor.Stop()
	pm.closeLocked(lockCtx, "shutdown")

	// A manager that was never opened still owns the context the constructor made, and
	// anything started on it before Open (the migration reconcile poller) runs until it is
	// cancelled. Cancelling is idempotent, so it is safe after a close that already did.
	pm.mu.Lock()
	pm.cancel()
	pm.mu.Unlock()
}

// closeLocked performs the actual close operation. Returns true if the manager
// was open and is now closed, false if it was already closed. Caller should NOT
// hold pm.mu - this function acquires it. Always cancels the context - Open() will
// create a fresh one if reopened.
//
// closeLocked does NOT stop the postgres monitor: Pause keeps it running (the
// action lock neuters it for the maintenance window), and a terminal teardown
// stops it directly before calling closeLocked (ShutdownForTest), outside pm.mu,
// since Stop() joins a callback that needs pm.mu.
//
// ctx must carry an action lock. The state transition (DISABLED) publishes
// through pm.record.Mutate.
func (pm *MultipoolerManager) closeLocked(ctx context.Context, logMessage string) bool {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	if !pm.isOpen {
		return false
	}

	// Transition to DISABLED before closing resources. This notifies all
	// components: query service rejects queries, heartbeat stops, health
	// streamer broadcasts DISABLED to subscribers. The publisher (if
	// running) picks up the Mutate and writes DISABLED to etcd —
	// pausing the manager intentionally still reflects in topology so
	// callers see the pooler is not serving queries.
	if err := pm.stateManager.Mutate(ctx, func(s *servingStateMutation) {
		s.ServingStatus = clustermetadatapb.PoolerServingStatus_DISABLED
	}); err != nil {
		pm.logger.WarnContext(ctx, "failed to transition to DISABLED during close", "error", err)
	}

	pm.closeConnectionsLocked(false /* forReopen */)
	pm.cancel()
	pm.isOpen = false
	pm.logger.InfoContext(ctx, "MultipoolerManager: "+logMessage)
	return true
}

// startHeartbeat starts the replication tracker and syncs it to the current serving state.
// The heartbeat writer/reader mode is determined by the multipooler record (the source of truth),
// not by querying the database directly. If the type later changes (e.g., via promotion or
// topology load), StateManager.Mutate will notify the replTracker.
func (pm *MultipoolerManager) startHeartbeat(ctx context.Context, shardID []byte, poolerID string) error {
	// Create the replication tracker using the executor's InternalQueryService.
	// A static leader writes the heartbeat row once per start instead of every
	// interval: it has no replica to measure lag from it and no coordinator to
	// check its quorum-commit proof, but the availability probe needs the row.
	newTracker := heartbeat.NewReplTracker
	if pm.config.StaticLeader {
		newTracker = heartbeat.NewReplTrackerWriteOnce
	}
	pm.replTracker = newTracker(pm.qsc.InternalQueryService(), pm.logger, shardID, poolerID, pm.config.HeartbeatIntervalMs)

	// Register with StateManager and sync to current state. This ensures the
	// heartbeat writer starts for PRIMARY or the reader starts for REPLICA,
	// based on whatever state the StateManager currently holds.
	return pm.stateManager.RegisterAndSync(ctx, pm.replTracker)
}

// startReplicationStats starts the reserved-connection replication-stats
// poller and syncs it to the current serving state. Like the heartbeat
// writer, it only produces data while this pooler is the writable leader —
// only the primary has active logical-replication walsenders in
// pg_stat_replication — so replicationstats.Tracker internally wraps the
// poller in a leader-only switch, the same shape heartbeat.ReplTracker uses
// for its writer/reader pair.
func (pm *MultipoolerManager) startReplicationStats(ctx context.Context) error {
	metrics, err := replicationstats.NewMetrics()
	if err != nil {
		pm.logger.WarnContext(ctx, "failed to initialise some replicationstats metrics", "error", err)
	}
	pm.replStats = replicationstats.NewTracker(pm.qsc.InternalQueryService(), metrics, pm.logger, pm.config.ReplicationStatsPollIntervalMs)
	return pm.stateManager.RegisterAndSync(ctx, pm.replStats)
}

// startSchemaTracker starts computing the schema token and syncs it to the
// current serving state. The token is computed only while this pooler is the
// writable leader, since only the primary accepts DDL, and is published on the
// health stream so the gateway can tell when to reload its catalog cache.
func (pm *MultipoolerManager) startSchemaTracker(ctx context.Context) error {
	pm.schemaTracker = schematracker.NewTracker(pm.qsc.InternalQueryService(), pm.logger, pm.config.SchemaTokenInterval, func(token string) {
		if pm.healthStreamer != nil {
			pm.healthStreamer.SetSchemaToken(token)
		}
	})
	return pm.stateManager.RegisterAndSync(ctx, pm.schemaTracker)
}

// ensurePubSubListener starts the LISTEN/NOTIFY listener unless it runs.
func (pm *MultipoolerManager) ensurePubSubListener() {
	if pm.pubsubListener != nil {
		return
	}
	if err := pm.startPubSubListener(context.TODO()); err != nil {
		pm.logger.Error("failed to start PubSub listener", "error", err)
	}
}

// startPubSubListener creates the shared LISTEN/NOTIFY listener and registers
// it with the state manager. The listener runs only when PRIMARY+SERVING.
func (pm *MultipoolerManager) startPubSubListener(ctx context.Context) error {
	if pm.connPoolMgr == nil {
		return nil
	}
	pubsubMetrics, err := pubsub.NewPubSubMetrics()
	if err != nil {
		pm.logger.WarnContext(ctx, "failed to initialise some pubsub metrics", "error", err)
	}
	pm.pubsubListener = pubsub.NewListener(pm.connPoolMgr, pm.logger, pubsubMetrics)
	pm.qsc.SetPubSubListener(pm.pubsubListener)
	return pm.stateManager.RegisterAndSync(ctx, pm.pubsubListener)
}

// QueryServiceControl returns the query service controller.
// This follows the TabletManager pattern of exposing the controller.
func (pm *MultipoolerManager) QueryServiceControl() poolerserver.PoolerController {
	return pm.qsc
}

// openConnectionsLocked opens database connections and initializes connection-related components.
// This operation is infallible - connection pool failures are handled gracefully at query time.
// Caller must hold pm.mu.
// This is symmetric to closeConnectionsLocked and used by both Open() and reopenConnections().
func (pm *MultipoolerManager) openConnectionsLocked() {
	// Open connection pool manager
	if pm.connPoolMgr != nil {
		pgPort := int(pm.record.Port("postgres"))
		connConfig := &connpoolmanager.ConnectionConfig{
			SocketFile: pm.config.SocketFilePath,
			Port:       pgPort,
			Database:   pm.record.ShardRef().GetDatabase(),
		}
		// When no Unix socket is configured, fall back to a TCP dial against
		// the multipooler's own hostname. Postgres is colocated with pgctld on
		// the same host, so the multipooler's hostname always points at it.
		if connConfig.SocketFile == "" {
			connConfig.Host = pm.record.Hostname()
		}
		// An unmanaged pooler dials the external endpoint over TCP; pgctld's
		// socket and the pooler's own hostname are irrelevant to it.
		if pm.IsUnmanaged() {
			connConfig.SocketFile = ""
			connConfig.Host = pm.config.ExternalBackend.Host
			connConfig.Port = pm.config.ExternalBackend.Port
			connConfig.Database = pm.config.ExternalBackend.Database
		}
		// Apply libpq-style TLS settings on the multipooler → postgres leg.
		// TLS is honored only on TCP dials; Unix-socket connections always run
		// plaintext, matching libpq behavior.
		//
		// Both ParseSSLMode and BuildTLSConfig already ran successfully during
		// startup validation (multipooler.Init → ConnPoolConfig.ValidatePGSSL),
		// so any error here would indicate the cert files were tampered with
		// after startup. Treat that as fatal-by-strict: keep the requested
		// sslMode but leave TLSConfig nil, which makes every dial fail
		// explicitly at negotiateSSL with "TLS config is nil but sslmode
		// requested SSL" rather than silently downgrading to plaintext.
		if connConfig.SocketFile == "" {
			sslMode, err := pm.config.ConnPoolConfig.PgSSLMode()
			if err != nil {
				pm.logger.ErrorContext(pm.ctx, "invalid --pg-client-sslmode at pool open; dials will fail", "error", err)
				connConfig.SSLMode = client.SSLModeVerifyFull // strict sentinel; any TCP dial errors out
				connConfig.TLSConfig = nil
			} else {
				tlsCfg, err := client.BuildTLSConfig(sslMode, pm.config.ConnPoolConfig.PgSSLRootCert(), connConfig.Host)
				if err != nil {
					pm.logger.ErrorContext(pm.ctx, "failed to build PG client TLS config at pool open; dials will fail in TLS-required modes", "error", err, "sslmode", sslMode)
					tlsCfg = nil
				}
				connConfig.SSLMode = sslMode
				connConfig.TLSConfig = tlsCfg
			}
			// libpq-style sslnegotiation (postgres | direct). Validated during
			// startup (ValidatePGSSL); a post-startup parse failure here keeps
			// the default (postgres) and the per-dial ValidateSSLNegotiation
			// check in client.startup surfaces any residual inconsistency.
			sslNegotiation, err := pm.config.ConnPoolConfig.PgSSLNegotiation()
			if err != nil {
				pm.logger.ErrorContext(pm.ctx, "invalid --pg-client-sslnegotiation at pool open; using default \"postgres\"", "error", err)
				sslNegotiation = client.SSLNegotiationPostgres
			}
			connConfig.SSLNegotiation = sslNegotiation
		}
		pm.connPoolMgr.Open(pm.ctx, connConfig)
		pm.logger.Info("connection pool manager opened")
	}

	// An unmanaged pooler must not create sidecar schema, heartbeat rows or any
	// other object on the external database, and it has no replication or
	// logical-slot machinery to poll. The LISTEN/NOTIFY listener does run: it only issues
	// LISTEN on pooled connections.
	if pm.IsUnmanaged() {
		pm.ensurePubSubListener()
		return
	}

	// Create sidecar schema and start heartbeat before opening query service controller
	// This ensures the schema exists before queries can be served
	if pm.replTracker == nil {
		pm.logger.Info("MultipoolerManager: Starting database heartbeat") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		ctx := context.TODO()
		// TODO: populate shard ID
		shardID := []byte("0") // default shard ID

		// Use the multipooler name from serviceID as the pooler ID
		poolerID := pm.serviceID.Name

		// Schema creation is now handled by multiorch during bootstrap initialization
		// Do not auto-create schema when connecting to postgres

		if err := pm.startHeartbeat(ctx, shardID, poolerID); err != nil {
			pm.logger.ErrorContext(ctx, "failed to start heartbeat", "error", err)
			// Don't fail the connection if heartbeat fails
		}
	}

	// Start PubSub listener for LISTEN/NOTIFY support.
	pm.ensurePubSubListener()

	// Start the replication-stats poller (reserved connection metrics for
	// logical replication), alongside heartbeat/pubsub.
	if pm.replStats == nil {
		if err := pm.startReplicationStats(context.TODO()); err != nil {
			pm.logger.Error("failed to start replication stats poller", "error", err)
		}
	}

	if pm.schemaTracker == nil {
		if err := pm.startSchemaTracker(context.TODO()); err != nil {
			pm.logger.Error("failed to start schema tracker", "error", err)
		}
	}
}

// closeConnectionsLocked closes the connection pool manager and query service controller
// without canceling the main context. Caller must hold pm.mu.
// This is used by reopenConnections() during auto-restore to avoid canceling
// the startup context that WaitUntilReady is waiting on.
//
// When forReopen is true the pool manager is closed via CloseForReopen, which
// marks the close as transient so connection requests racing the immediately
// following openConnectionsLocked wait for it and retry instead of failing with
// a closed-pool error.
func (pm *MultipoolerManager) closeConnectionsLocked(forReopen bool) {
	// Each of these is unregistered before it is closed. openConnectionsLocked
	// registers a fresh instance, so one left registered would be restarted by
	// the next fan-out: every reopen during a pg_rewind loop then leaves another
	// heartbeat writer that starts at the next promotion, all upserting the same
	// row.
	if pm.replTracker != nil {
		pm.stateManager.Unregister(pm.replTracker)
		pm.replTracker.Close()
		pm.replTracker = nil
	}

	if pm.pubsubListener != nil {
		pm.stateManager.Unregister(pm.pubsubListener)
		pm.pubsubListener.Stop()
		pm.pubsubListener = nil
	}

	if pm.replStats != nil {
		pm.stateManager.Unregister(pm.replStats)
		pm.replStats.Close()
		pm.replStats = nil
	}

	if pm.schemaTracker != nil {
		pm.stateManager.Unregister(pm.schemaTracker)
		pm.schemaTracker.Close()
		pm.schemaTracker = nil
	}

	// Close connection pool manager
	if pm.connPoolMgr != nil {
		if forReopen {
			pm.connPoolMgr.CloseForReopen()
		} else {
			pm.connPoolMgr.Close()
		}
	}
}

// reopenConnections closes and reopens database connections without canceling
// the manager's context. This is used to refresh stale connection pool file
// descriptors after PostgreSQL has been restarted, without disrupting contexts
// derived from pm.ctx (e.g., during auto-restore at startup).
func (pm *MultipoolerManager) reopenConnections(_ context.Context) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	// forReopen=true: CloseForReopen marks a reopen window so in-flight
	// connection requests wait for openConnectionsLocked below and retry,
	// instead of leaking a transient closed-pool error to clients.
	pm.closeConnectionsLocked(true /* forReopen */)
	pm.openConnectionsLocked()
}

// GetState returns the current state of the manager
func (pm *MultipoolerManager) GetState() ManagerState {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	return pm.state
}

// GetStateAndError returns the current manager state and error (used for testing)
func (pm *MultipoolerManager) GetStateAndError() (ManagerState, error) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	return pm.state, pm.stateError
}

// getPgCtldClient returns the pgctld gRPC client
func (pm *MultipoolerManager) getPgCtldClient() pgctldpb.PgCtldClient {
	return pm.pgctldClient
}

// shardRef returns a ShardRef identifying this pooler's shard.
func (pm *MultipoolerManager) shardRef() *clustermetadatapb.ShardRef {
	return pm.record.ShardRef()
}

// BackupStatusSnapshot returns a consistent snapshot of the backup-health
// tracker for the status page.
func (pm *MultipoolerManager) BackupStatusSnapshot() backupengine.Snapshot {
	if pm.backup == nil {
		return backupengine.Snapshot{}
	}
	return pm.backup.Health().Snapshot()
}

// ReplicationStatsStatus returns the replicationstats poller's current
// health and latest polled connections, for the status page. Returns the
// zero value (closed, no connections) if the poller hasn't started yet —
// e.g. during early startup, or on a standby, where it never runs.
func (pm *MultipoolerManager) ReplicationStatsStatus() replicationstats.PollerStatus {
	if pm.replStats == nil {
		return replicationstats.PollerStatus{}
	}
	return pm.replStats.Poller().Status()
}

// checkReady returns an error if the manager is not in Ready state
func (pm *MultipoolerManager) checkReady() error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	switch pm.state {
	case ManagerStateReady:
		return nil
	case ManagerStateStarting:
		return mterrors.New(mtrpcpb.Code_UNAVAILABLE, "manager is still starting up")
	case ManagerStateError:
		return mterrors.Wrap(pm.stateError, "manager is in error state")
	default:
		return mterrors.New(mtrpcpb.Code_INTERNAL, fmt.Sprintf("manager is in unknown state: %s", pm.state))
	}
}

// roleMismatchError identifies a valid role observation that does not permit
// the requested operation. It is distinct from a failed role probe, even if
// that failure happens to carry the same RPC code.
type roleMismatchError struct {
	message string
}

func (e *roleMismatchError) Error() string { return e.message }

func (e *roleMismatchError) ErrorCode() mtrpcpb.Code { return mtrpcpb.Code_FAILED_PRECONDITION }

func isRoleMismatch(err error) bool {
	var mismatch *roleMismatchError
	return errors.As(err, &mismatch)
}

// checkReplicaGuardrails verifies that PostgreSQL is in recovery mode (a standby),
// the authoritative precondition for replication-related operations. The physical
// recovery state — not the topology PoolerType label — is what governs whether a
// standby replication op is valid, so a demoted-but-not-yet-relabeled pooler
// (still labeled PRIMARY, already in recovery) is correctly treated as a standby.
// It only validates; callers decide whether a rejection warrants a log.
func (pm *MultipoolerManager) checkReplicaGuardrails(ctx context.Context) error {
	// Guardrail: Check if the PostgreSQL instance is in recovery (standby mode)
	pgMode, err := pm.postgresMode(ctx)
	if err != nil {
		return mterrors.Wrap(err, "failed to check recovery status")
	}

	if pgMode.OutOfRecovery() {
		return &roleMismatchError{message: fmt.Sprintf("operation not allowed: the PostgreSQL instance is not in standby mode (service_id: %s)", pm.serviceID.String())}
	}

	return nil
}

// checkPrimaryGuardrails verifies that PostgreSQL is not in recovery mode.
// This is the canonical guardrail for primary-only operations.
// It only validates; callers decide whether a rejection warrants a log.
func (pm *MultipoolerManager) checkPrimaryGuardrails(ctx context.Context) error {
	pgMode, err := pm.postgresMode(ctx)
	if err != nil {
		return mterrors.Wrap(err, "failed to check recovery status")
	}

	if !pgMode.OutOfRecovery() {
		return &roleMismatchError{message: fmt.Sprintf("operation not allowed: the PostgreSQL instance is in standby mode (service_id: %s)", pm.serviceID.String())}
	}

	return nil
}

// setStateError sets the manager state to error with the given error message
// Must be called without holding the mutex
func (pm *MultipoolerManager) setStateError(err error) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.state = ManagerStateError
	pm.stateError = err
	pm.logger.Error("manager state changed", "state", ManagerStateError, "error", err.Error())

	// Signal that we've reached a terminal state
	select {
	case <-pm.readyChan:
		// Already closed
	default:
		close(pm.readyChan)
	}
}

// checkAndSetReady checks if all required resources are loaded and sets state to ready if so
// Must be called without holding the mutex
func (pm *MultipoolerManager) checkAndSetReady() {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	if pm.topoLoaded {
		pm.state = ManagerStateReady
		pm.logger.Info("manager state changed", "state", ManagerStateReady, "service_id", pm.serviceID.String())

		// Signal that we've reached ready state
		select {
		case <-pm.readyChan:
			// Already closed
		default:
			close(pm.readyChan)
		}
	}
}

// loadConfigFromTopo loads the global database entry (for backup location)
// from topology and wires up the local backup config. The cell-local
// multipooler record is owned by pm.record — registration of our own entry
// is handled by StartTopoRegistration, so this function does not re-read it.
func (pm *MultipoolerManager) loadShardConfigFromGlobalTopo() {
	if pm.serviceID == nil {
		pm.setStateError(errors.New("ServiceID cannot be nil"))
		return
	}
	database := pm.record.ShardRef().GetDatabase()
	if database == "" {
		pm.setStateError(errors.New("database name not set in multipooler"))
		return
	}

	timeoutCtx, timeoutCancel := context.WithTimeout(telemetry.WithTask(pm.ctx, "shard-config-load"), pm.loadTimeout)
	defer timeoutCancel()

	r := retry.New(100*time.Millisecond, 30*time.Second)
	for _, err := range r.Attempts(timeoutCtx) {
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				pm.setStateError(fmt.Errorf("timeout loading database %s from topology after %v", database, pm.loadTimeout))
			} else {
				pm.setStateError(errors.New("manager context cancelled while loading database from topology"))
			}
			return
		}

		ctx, cancel := context.WithTimeout(pm.ctx, 5*time.Second)
		db, err := pm.topoClient.GetDatabase(ctx, database)
		cancel()
		fromTopo := err == nil
		if errors.Is(err, &topoclient.TopoError{Code: topoclient.NoNode}) {
			// The topology answered that the database does not exist (for
			// example, it was deleted): never serve it from a copy.
			continue // Will retry with backoff
		}
		if !fromTopo {
			// The topology is unreachable: a static leader starts from its
			// copy of the record instead.
			cached, cacheErr := pm.loadDatabaseCache()
			if cacheErr != nil {
				pm.logger.WarnContext(timeoutCtx, "cannot use the copy of the database record", "error", cacheErr)
			}
			if cached == nil {
				continue // Will retry with backoff
			}
			pm.logger.WarnContext(timeoutCtx, "database record unavailable from topology; using the copy kept by this static leader", "database", database, "error", err)
			db = cached
		}

		// Validate and parse backup configuration
		backupConfig, err := backup.NewConfig(db.BackupLocation)
		if err != nil {
			pm.setStateError(fmt.Errorf("invalid backup_location: %w", err))
			return
		}

		// Verify we can compute the full backup path
		_, err = backupConfig.FullPath(database, pm.record.ShardRef().GetTableGroup(), pm.record.ShardRef().GetShard())
		if err != nil {
			pm.setStateError(fmt.Errorf("failed to compute backup path: %w", err))
			return
		}
		// Give every shard but the catalog shard its own repository.
		backupConfig, err = backupConfig.ForShard(pm.record.ShardRef().GetTableGroup(), pm.record.TableGroupID(), pm.record.ShardRef().GetShard())
		if err != nil {
			pm.setStateError(fmt.Errorf("failed to scope backup repository: %w", err))
			return
		}
		// Refuse to serve if this pooler directory used to back up to a
		// different shard repository (see checkBackupRepositoryScope).
		if err := pm.checkBackupRepositoryScope(backupConfig.RepositoryScope()); err != nil {
			pm.setStateError(err)
			return
		}

		// Validate the initial repo's cipher before the conf is written: the
		// cipher is fixed at stanza-create time, so it must be in the very
		// first rendered conf or the repo is permanently unencrypted. When
		// encryption is required and no usable key is present, refuse to
		// serve — never fall back to an unencrypted repo.
		if _, cipherDeclared := pm.config.BackupCipherKeys[backup.InitialRepoGeneration]; len(pm.config.BackupCipherKeys) > 0 && !cipherDeclared {
			pm.setStateError(fmt.Errorf("backup cipher key file declares no key for generation %d (the initial repository)", backup.InitialRepoGeneration))
			return
		}
		if err := requireInitialRepoEncryptionError(db.BackupLocation, pm.config.BackupCipherKeys); err != nil {
			pm.setStateError(err)
			return
		}
		// Repo rotation does not exist yet: the only generation a repository
		// can have is the initial one, so an authoritative pointer naming any
		// other generation is invalid configuration, not a hint to honor.
		if gen := backupConfig.AuthoritativeGeneration(); gen != backup.InitialRepoGeneration {
			pm.setStateError(fmt.Errorf("authoritative_generation %d is not supported: only the initial generation %d exists", gen, backup.InitialRepoGeneration))
			return
		}

		// Generate pgbackrest client config now that we have backup location.
		// pgctld already validates the pgbackrest version at startup; we don't
		// need to repeat the check here, since pgctld and multipooler are
		// co-located and share the same pgbackrest binary.
		pgPort := int(pm.record.Port("postgres"))
		socketDir := constants.PostgresSocketDir(pm.record.PoolerDir())
		pg1User := constants.DefaultPostgresUser
		pg1Password := os.Getenv(constants.PgPasswordEnvVar)
		if pm.connPoolMgr != nil {
			pg1User = pm.connPoolMgr.PgUser()
			// PgPassword() returns the password resolved at startup (file →
			// env) and an ok flag. !ok means ResolvePgPassword never ran
			// successfully — surface that via setStateError so the manager
			// goroutine bails out cleanly instead of writing an empty pgpass
			// file that fails auth later.
			pw, ok := pm.connPoolMgr.PgPassword()
			if !ok {
				pm.setStateError(errors.New("pgbackrest pgpass: postgres password not resolved (ResolvePgPassword must run before pgbackrest setup)"))
				return
			}
			pg1Password = pw
		}
		// The conf is rendered from the repository set. There is no database
		// to read multigres.pgbackrest_repos from yet (the conf must exist
		// before postgres does), so this renders the conventional
		// generation-1 row — the same value the bootstrap seeds into the
		// table. Repo lifecycle operations re-render from the table itself.
		configPath, err := backup.WriteClientConfig(backup.ClientConfigOpts{
			PoolerDir:     pm.record.PoolerDir(),
			Pg1Port:       pgPort,
			Pg1SocketPath: socketDir,
			Pg1Path:       postgresDataDir(),
			Pg1User:       pg1User,
		}, backupConfig,
			[]backup.PgBackRestRepo{backup.InitialPgBackRestRepo(pm.config.BackupCipherKeys)},
			pm.config.BackupCipherKeys)
		if err != nil {
			pm.setStateError(fmt.Errorf("failed to generate pgbackrest client config: %w", err))
			return
		}
		pm.logger.Info("generated pgbackrest client config", "path", configPath)

		// Write a pgpass file so pgbackrest can authenticate against PostgreSQL
		// without exposing the password via PGPASSWORD in the process
		// environment. The pgbackrest/ directory is guaranteed to exist after
		// WriteClientConfig. A pgpass file is required for pgbackrest to work
		// with password authentication, and we cannot use a ephemeral file in a
		// temp directory because pgbackrest needs to be able to read it after
		// we exec (and the temp file would be cleaned up when closed).
		pgpassPath, err := backup.WritePgpassFile(pm.record.PoolerDir(), pg1User, pg1Password)
		if err != nil {
			pm.setStateError(err)
			return
		}

		if fromTopo {
			pm.saveDatabaseCache(db)
		}

		pm.mu.Lock()
		pm.pgpassPath = pgpassPath
		pm.topoLoaded = true
		pm.mu.Unlock()

		// Feed the resolved config to the backup engine.
		pm.backup.SetBackupConfig(backupConfig)
		pm.backup.SetConfigPath(configPath)
		pm.backup.SetPgpassPath(pgpassPath)

		// Note: restoring from backup (for replicas) happens in a separate goroutine

		pm.checkAndSetReady()
		return
	}
}

// pgpassFilePath returns the path to the libpq password file written at
// startup, or "" if it has not been set yet. Reads under pm.mu because the
// value is populated asynchronously by loadShardConfigFromGlobalTopo.
func (pm *MultipoolerManager) pgpassFilePath() string {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	return pm.pgpassPath
}

// checkDemotionState checks the current state to determine what steps remain
func (pm *MultipoolerManager) checkDemotionState(ctx context.Context) (*demotionState, error) {
	state := &demotionState{}

	// Check topology state
	pm.mu.Lock()
	state.routingState = pm.record.RoutingState()
	servingStatus := pm.record.ServingStatus()
	pm.mu.Unlock()

	// Check if PostgreSQL is in recovery mode (canonical way to check if read-only)
	pgMode, err := pm.postgresMode(ctx)
	if err != nil {
		pm.logger.ErrorContext(ctx, "failed to check recovery status", "error", err)
		return nil, mterrors.Wrap(err, "failed to check recovery status")
	}
	state.isReadOnly = !pgMode.OutOfRecovery()

	// Capture current LSN
	state.finalLSN, err = pm.getWALPosition(ctx)
	if err != nil {
		pm.logger.ErrorContext(ctx, "failed to get LSN", "error", err)
		return nil, mterrors.Wrap(err, "failed to get LSN")
	}

	pm.logger.InfoContext(ctx, "checked demotion state",
		"routing_role", state.routingState.GetRole().String(),
		"is_read_only", state.isReadOnly,
		"postgres_mode", pgMode.String(),
		"serving_status", servingStatus.String())

	return state, nil
}

// restartPostgresAsStandby restarts PostgreSQL as a standby server
// This creates standby.signal and restarts PostgreSQL via pgctld
//
// TODO: require callers to declare whether this restart is a "clean" or
// "unexpected" demote. A clean demote (graceful failover handoff, known
// consistent WAL) should leave suspectedDivergence=false. An unexpected demote
// (crash, external pg_demote, monitor-driven restart after an unknown
// shutdown) should set suspectedDivergence=true so that the next standby-side
// operation (SetPrimary's standby branch, remedialActionFixPrimaryConnInfo,
// or self-rewind detection) routes through pg_rewind dry-run before
// trusting local WAL. Today the only setter is demoteToStandbyLocked,
// which leaves several transition paths under-defended.
func (pm *MultipoolerManager) restartPostgresAsStandby(ctx context.Context, state *demotionState) error {
	if state.isReadOnly {
		pm.logger.InfoContext(ctx, "Postgres already running as standby, skipping") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		return nil
	}

	if pm.pgctldClient == nil {
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "pgctld client not initialized")
	}

	pm.logger.InfoContext(ctx, "restarting Postgres as standby")
	req := &pgctldpb.RestartRequest{
		Mode:      "fast",
		Timeout:   nil, // Use default timeout
		Port:      0,   // Use default port
		ExtraArgs: nil,
		AsStandby: true, // Create standby.signal before restart
	}

	resp, err := pm.pgctldClient.Restart(ctx, req)
	if err != nil {
		return mterrors.Wrap(err, "failed to restart as standby")
	}

	// Fresh instance, and this node is a standby again from here on. The demote
	// caller marks suspected divergence right after, which closes the
	// stuck-standby gate anyway, but the resign caller does not.
	pm.resetStandbyStuckDebounce()

	// Reopen connections after restart
	pm.reopenConnections(ctx)

	// Wait for database connection to be ready after restart
	if err := pm.waitForDatabaseConnection(ctx); err != nil {
		return mterrors.Wrap(err, "failed to connect to database after restart")
	}

	// Verify server is in recovery mode (standby)
	pgMode, err := pm.postgresMode(ctx)
	if err != nil {
		return mterrors.Wrap(err, "failed to verify standby status")
	}

	if pgMode.OutOfRecovery() {
		return mterrors.New(mtrpcpb.Code_INTERNAL, "server not in recovery mode after restart as standby")
	}

	pm.logger.InfoContext(ctx, "Postgres is now running as a standby", //nolint:sloglint // message intentionally starts with an operation name or proper noun
		"pid", resp.Pid,
		"message", resp.Message)

	return nil
}

// getActiveWriteConnections returns connections that are performing write operations
func (pm *MultipoolerManager) getActiveWriteConnections(ctx context.Context) ([]int32, error) {
	// Query for connections doing write operations
	// Note: this is temporary, we can refactor this once we
	// have the query pool. Thinking that we should have a
	// specific user for the write pool and we can kill all connections
	// associated with that user.
	sql := `
		SELECT pid
		FROM pg_stat_activity
		WHERE pid != pg_backend_pid()
		  AND datname IS NOT NULL
		  AND backend_type = 'client backend'
		  AND state = 'active'
		  AND query NOT ILIKE 'SELECT%'
		  AND query NOT ILIKE 'SHOW%'
		  AND query NOT ILIKE 'BEGIN%'
		  AND query NOT ILIKE 'COMMIT%'
		  AND query NOT ILIKE 'ROLLBACK%'
		  AND query != '<IDLE>'`

	result, err := pm.adminQuery(ctx, sql)
	if err != nil {
		return nil, err
	}

	var pids []int32
	if result != nil {
		for _, row := range result.StructuredRows() {
			pid, err := executor.GetInt32(row, 0)
			if err != nil {
				return nil, fmt.Errorf("failed to parse pid: %w", err)
			}
			pids = append(pids, pid)
		}
	}

	return pids, nil
}

// terminateWriteConnections terminates connections performing write operations
func (pm *MultipoolerManager) terminateWriteConnections(ctx context.Context) (int32, error) {
	pids, err := pm.getActiveWriteConnections(ctx)
	if err != nil {
		pm.logger.ErrorContext(ctx, "failed to get active write connections", "error", err)
		return 0, mterrors.Wrap(err, "failed to get active write connections")
	}

	if len(pids) == 0 {
		pm.logger.InfoContext(ctx, "no active write connections to terminate")
		return 0, nil
	}

	pm.logger.WarnContext(ctx, "terminating connections still performing writes after drain",
		"count", len(pids),
		"pids", pids)

	// Terminate each write connection
	for _, pid := range pids {
		if err := pm.adminExecArgs(ctx, "SELECT pg_terminate_backend($1)", pid); err != nil {
			pm.logger.WarnContext(ctx, "failed to terminate write connection", "pid", pid, "error", err)
		}
	}

	return int32(len(pids)), nil
}

// drainWriteActivity monitors for write activity during emergency demotion.
// During the drain, it monitors for write activity every 100ms.
// If 2 consecutive checks show no writes, exits early.
func (pm *MultipoolerManager) drainWriteActivity(ctx context.Context, drainTimeout time.Duration) error {
	// Monitor for write activity during drain
	pm.logger.InfoContext(ctx, "monitoring for write activity during drain", "duration", drainTimeout)
	drainCtx, cancel := context.WithTimeout(ctx, drainTimeout)
	defer cancel()

	monitorTicker := time.NewTicker(100 * time.Millisecond)
	defer monitorTicker.Stop()

	consecutiveNoWrites := 0
	drainComplete := false

	for !drainComplete {
		select {
		case <-drainCtx.Done():
			pm.logger.InfoContext(ctx, "drain timeout completed")
			drainComplete = true

		case <-monitorTicker.C:
			// Check for write activity
			pids, err := pm.getActiveWriteConnections(ctx)
			if err != nil {
				pm.logger.WarnContext(ctx, "failed to check for write activity during drain", "error", err)
				consecutiveNoWrites = 0 // Reset on error
			} else if len(pids) > 0 {
				pm.logger.WarnContext(ctx, "detected write activity during drain",
					"count", len(pids),
					"pids", pids)
				consecutiveNoWrites = 0 // Reset counter
			} else {
				// No writes detected
				consecutiveNoWrites++
				if consecutiveNoWrites >= 2 {
					pm.logger.InfoContext(ctx, "no write activity detected for 2 consecutive checks, exiting drain early")
					drainComplete = true
				}
			}
		}
	}

	return nil
}

// checkPromotionState checks the current state to determine what steps remain
func (pm *MultipoolerManager) checkPromotionState(ctx context.Context) (*promotionState, error) {
	state := &promotionState{}

	// Check PostgreSQL promotion state
	mode, err := pm.postgresMode(ctx)
	if err != nil {
		pm.logger.ErrorContext(ctx, "failed to check recovery status", "error", err)
		return nil, mterrors.Wrap(err, "failed to check recovery status")
	}
	state.pgMode = mode

	if state.pgMode.OutOfRecovery() {
		// Get current primary LSN
		state.currentLSN, err = pm.getPrimaryLSN(ctx)
		if err != nil {
			pm.logger.ErrorContext(ctx, "failed to get current LSN", "error", err)
			return nil, err
		}
	}

	pm.logger.InfoContext(ctx, "checked promotion state",
		"postgres_mode", state.pgMode.String())

	return state, nil
}

// promoteStandbyToPrimary calls pg_promote() and waits for promotion to complete.
// promotedPosition is the position being promoted to; it scopes the async
// post-promotion checkpoint's rewind-ready mark (as the full expected
// position, not just the term) so a later re-promotion can't inherit a stale
// mark.
func (pm *MultipoolerManager) promoteStandbyToPrimary(ctx context.Context, state *promotionState, promotedPosition *clustermetadatapb.RulePosition) error {
	// Ahead of the early return too: a retry after a promotion that failed past
	// pg_promote must still start the new tenure with nothing remembered.
	pm.forgetMigrationState()

	// Return early if already promoted
	if state.pgMode.OutOfRecovery() {
		pm.logger.InfoContext(ctx, "Postgres already promoted, skipping") //nolint:sloglint // message intentionally starts with an operation name or proper noun
		return nil
	}

	ctx, span := telemetry.Tracer().Start(ctx, "consensus/pg-promote")
	defer span.End()

	// Call pg_promote() to promote standby to primary
	pm.logger.InfoContext(ctx, "Postgres promotion needed") //nolint:sloglint // message intentionally starts with an operation name or proper noun
	pm.logger.InfoContext(ctx, "calling pg_promote() to promote standby to primary")
	pm.promotionInProgress.Store(true)

	// Broadcast immediately so subscribers (multiorch) see PROMOTING server
	// status before the periodic health stream interval fires. Without this,
	// the flag may be set and cleared within a single interval, making it
	// invisible to subscribers. We reset the promotionInProgress flag and
	// broadcast again after promotion completes to ensure the full window is
	// visible.
	pm.broadcastHealth()

	// TODO: this defer fires before configureReplicationAfterPromotion and
	// rules.UpdateRule in the caller, so multiorch sees PRIMARY status while sync
	// replication is not yet configured and rule history has not been written. If
	// we want the PROMOTING window to cover the full promotion path (including the
	// sync standby ack gate), the defer should move to the caller instead.
	defer func() {
		pm.promotionInProgress.Store(false)
		pm.broadcastHealth()
	}()

	if err := pm.adminExec(ctx, "SELECT pg_promote()"); err != nil {
		pm.logger.ErrorContext(ctx, "failed to call pg_promote()", "error", err)
		return mterrors.Wrap(err, "failed to promote standby")
	}

	// Wait for promotion to complete: pg_is_in_recovery()=false AND postgres_ready=true.
	// Keeping promotionInProgress set until postgres_ready ensures multiorch suppresses
	// PrimaryIsDead for the full window — including the gap between pg_is_in_recovery()=false
	// and postgres actually accepting connections.
	pm.logger.InfoContext(ctx, "waiting for promotion to complete")
	if err := pm.waitForPromotionComplete(ctx); err != nil {
		return err
	}

	// Checkpoint onto the new timeline so the control file advertises it, making
	// this node a safe pg_rewind source. PostgreSQL's post-promotion checkpoint is
	// lazy (a background CHECKPOINT_END_OF_RECOVERY), so right after promotion the
	// control file's "Latest checkpoint's TimeLineID" still reflects the OLD
	// timeline; a follower that pg_rewinds against this node would copy that stale
	// TLI into its own minRecoveryPoint and FATAL on startup.
	//
	// Run it asynchronously: a checkpoint can be slow (proportional to dirty
	// buffers since the last one) and must not block the failover path. This is
	// safe because a diverged follower's rewind is gated on this node advertising
	// rewind_ready. On completion we mark rewind_ready for the term we promoted to
	// (the atomic term check skips it if a newer term has since replaced the
	// record); the postgres monitor is the backstop that marks within ~100ms once
	// it observes the completed checkpoint.
	checkpointCtx := telemetry.WithTask(pm.ctx, "post-promotion-checkpoint")
	go func() {
		if err := pm.adminExec(checkpointCtx, "CHECKPOINT"); err != nil {
			pm.logger.WarnContext(checkpointCtx, "async post-promotion checkpoint failed; rewind-readiness will be delayed until Postgres's own checkpoint completes", "error", err)
			return
		}
		if pm.consensusMgr.MarkSelfRewindReady(pm.serviceID, promotedPosition) {
			pm.logger.InfoContext(checkpointCtx, "post-promotion checkpoint complete; advertising rewind-ready",
				"position", commonconsensus.FormatRulePosition(promotedPosition))
			pm.broadcastHealth()
		}
	}()

	// Promotion supersedes any pending rewind from a prior emergency demotion:
	// the consensus protocol picked this node as the new leader at a higher
	// term, so its WAL is by definition the rule going forward. Clear the
	// flag so the postgres monitor and other operations resume.
	if changed, err := pm.consensusMgr.SetSuspectedDivergence(ctx, false); err != nil {
		pm.logger.ErrorContext(ctx, "failed to clear suspected divergence before promotion", "error", err)
	} else if changed {
		pm.logger.InfoContext(ctx, "cleared suspectedDivergence before promotion")
	}

	// Clear primary_conninfo after promotion to prevent accidental replication on restart
	if err := pm.resetPrimaryConnInfo(ctx); err != nil {
		pm.logger.WarnContext(ctx, "failed to clear primary_conninfo after promotion", "error", err)
		// Log but don't fail - promotion already succeeded
	}

	// Clear restore_command on becoming primary. pgbackrest's initial "restore
	// --type=standby" wrote it into postgresql.auto.conf and nothing has cleared
	// it since; a promoted node must not carry it forward. This is the
	// root-cause reset: a primary with a clean auto.conf means pg_rewind on a
	// rejoining follower won't copy restore_command back over, and this node
	// won't resume archive playback if it is later restarted as a standby.
	if err := pm.resetRestoreCommand(ctx); err != nil {
		pm.logger.WarnContext(ctx, "failed to clear restore_command after promotion", "error", err)
		// Log but don't fail - promotion already succeeded
	}

	// Use the manager-lifetime context, not the request ctx: this goroutine
	// outlives the promotion RPC, and the request ctx is canceled the moment
	// that RPC returns. With the request ctx the DROPs race RPC completion and
	// fail with "context canceled", leaving the unlogged tables in place.
	// Mirrors the async checkpoint above.
	sweepCtx := telemetry.WithTask(pm.ctx, "unlogged-table-sweep")
	go func() {
		// After a failover PostgreSQL resets user-created unlogged tables to empty.
		// Best-effort drop them asynchronously so clients get a clear "relation does
		// not exist" error and rebuild instead of silently reading an empty table.
		pm.dropUnloggedTablesAfterPromotion(sweepCtx)
	}()

	// The sidecar schemas, including the unlogged backend_vpid table and the
	// probe's grant, are ensured by the transition to serving primary that
	// follows (see beforeServingPrimary), not here.

	return nil
}

// dropUnloggedTablesAfterPromotion best-effort drops user-created unlogged tables
// on the freshly promoted primary.
//
// Unlogged table data is never replicated to standbys, so on promotion PostgreSQL
// resets these tables to empty. Leaving them in place would silently present an empty
// table to clients; dropping them instead surfaces a clear "relation does not exist"
// error that signals clients to rebuild the table (and everything derived from it)
// from scratch.
//
// The drop is best effort and deliberately avoids CASCADE: a table referenced by a
// view or function cannot be dropped without CASCADE, and we never want to destroy
// dependent user objects. Such tables are left as-is (empty), and every failure is
// logged but never fails the promotion.
func (pm *MultipoolerManager) dropUnloggedTablesAfterPromotion(ctx context.Context) {
	// format('%I.%I', ...) returns a properly quoted, fully qualified identifier, so
	// the name is safe to interpolate into the DROP statement below.
	const listSQL = `
		SELECT format('%I.%I', n.nspname, c.relname)
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relpersistence = 'u'
		  AND c.relkind = 'r'
		  AND n.nspname NOT IN ('pg_catalog', 'information_schema')`

	result, err := pm.adminQuery(ctx, listSQL)
	if err != nil {
		pm.logger.WarnContext(ctx, "failed to list unlogged tables after promotion; skipping drop", "error", err)
		return
	}
	if result == nil || len(result.StructuredRows()) == 0 {
		return
	}

	for _, row := range result.StructuredRows() {
		name, err := executor.GetString(row, 0)
		if err != nil {
			pm.logger.WarnContext(ctx, "failed to parse unlogged table name after promotion; skipping", "error", err)
			continue
		}
		// PostgreSQL already resets this unlogged table on promotion; keep it for
		// VPID tracking and isolation lock-wait probes. The sweep can list the
		// tables before the serving transition has created it (see
		// beforeServingPrimary); then it is not listed, and there is nothing
		// to keep.
		if name == "multigres.backend_vpid" {
			continue
		}
		if err := pm.adminExec(ctx, "DROP TABLE "+name); err != nil {
			pm.logger.WarnContext(ctx, "best-effort drop of unlogged table after promotion failed; table left empty",
				"table", name, "error", err)
			continue
		}
		pm.logger.InfoContext(ctx, "dropped unlogged table after promotion", "table", name)
	}
}

// waitForPromotionComplete polls until postgres has left recovery mode AND is
// accepting connections. Keeping promotionInProgress set for the full window
// ensures LeaderNeedsReplacementAnalyzer suppresses re-elections until the new
// primary is actually serving. The caller's context controls the timeout.
func (pm *MultipoolerManager) waitForPromotionComplete(ctx context.Context) error {
	if err := pm.waitUntilOutOfRecovery(ctx); err != nil {
		return err
	}
	return pm.waitUntilPostgresReady(ctx)
}

// waitUntilOutOfRecovery polls pg_is_in_recovery() until postgres leaves
// recovery mode. This covers the end-of-recovery checkpoint that pg_promote()
// triggers; the checkpoint flushes dirty pages from WAL replay and can take
// tens of seconds on a recently-restored node.
func (pm *MultipoolerManager) waitUntilOutOfRecovery(ctx context.Context) error {
	eventlog.Emit(ctx, pm.logger, eventlog.Started, eventlog.PromotionWalReplay{})
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			eventlog.Emit(ctx, pm.logger, eventlog.Failed, eventlog.PromotionWalReplay{}, "error", ctx.Err())
			pm.logger.ErrorContext(ctx, "context cancelled waiting for postgres to leave recovery mode", "error", ctx.Err())
			return mterrors.New(mtrpcpb.Code_DEADLINE_EXCEEDED,
				fmt.Sprintf("promotion wait cancelled: %v", ctx.Err()))
		case <-ticker.C:
			pgMode, err := pm.postgresMode(ctx)
			if err != nil {
				pm.logger.ErrorContext(ctx, "failed to check recovery status during promotion", "error", err)
				eventlog.Emit(ctx, pm.logger, eventlog.Failed, eventlog.PromotionWalReplay{}, "error", err)
				return mterrors.Wrap(err, "failed to check recovery status")
			}
			if pgMode.OutOfRecovery() {
				pm.logger.InfoContext(ctx, "postgres left recovery mode, waiting for connections to be accepted")
				eventlog.Emit(ctx, pm.logger, eventlog.Success, eventlog.PromotionWalReplay{})
				return nil
			}
		}
	}
}

// waitUntilPostgresReady polls pg_isready until postgres accepts connections.
func (pm *MultipoolerManager) waitUntilPostgresReady(ctx context.Context) error {
	eventlog.Emit(ctx, pm.logger, eventlog.Started, eventlog.PromotionPostgresReady{})
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			eventlog.Emit(ctx, pm.logger, eventlog.Failed, eventlog.PromotionPostgresReady{}, "error", ctx.Err())
			pm.logger.ErrorContext(ctx, "context cancelled waiting for postgres to accept connections", "error", ctx.Err())
			return mterrors.New(mtrpcpb.Code_DEADLINE_EXCEEDED,
				fmt.Sprintf("promotion wait cancelled: %v", ctx.Err()))
		case <-ticker.C:
			if pm.isPostgresReady(ctx) {
				pm.logger.InfoContext(ctx, "promotion completed successfully - node is now primary and accepting connections")
				eventlog.Emit(ctx, pm.logger, eventlog.Success, eventlog.PromotionPostgresReady{})
				return nil
			}
		}
	}
}

// ReplicationLag returns the current replication lag from the heartbeat reader
func (pm *MultipoolerManager) ReplicationLag(ctx context.Context) (time.Duration, error) {
	if err := pm.checkReady(); err != nil {
		return 0, err
	}

	if pm.replTracker == nil {
		return 0, mterrors.New(mtrpcpb.Code_UNAVAILABLE, "replication tracker not initialized")
	}

	return pm.replTracker.HeartbeatReader().Status()
}

// Start initializes the MultipoolerManager
func (pm *MultipoolerManager) Start(senv *servenv.ServEnv) {
	// Open performs a state transition that publishes through pm.record.Mutate,
	// which requires an action lock. At startup no other actions are running,
	// so Acquire should always succeed; an error here would indicate a coding
	// bug (typically re-entrance) and we surface it loudly.
	// TODO: This should be managed by a proper state manager (like tm_state.go)
	lockCtx, err := pm.actionLock.Acquire(pm.ctx, "Start")
	if err != nil {
		pm.logger.ErrorContext(pm.ctx, "failed to acquire action lock for Start — re-entrance bug?", "error", err)
		return
	}
	pm.Open(lockCtx)
	pm.actionLock.Release(lockCtx)

	// Start loading multipooler record from topology asynchronously. The load
	// only resolves the backup location, which an unmanaged pooler does not use.
	if pm.IsUnmanaged() {
		pm.mu.Lock()
		pm.topoLoaded = true
		pm.mu.Unlock()
		pm.checkAndSetReady()
	} else {
		go pm.loadShardConfigFromGlobalTopo()
	}

	senv.OnRunE(func() error {
		// Block until manager is ready or error before registering gRPC services
		// Use load timeout from manager configuration
		waitCtx, cancel := context.WithTimeout(pm.ctx, pm.loadTimeout)
		defer cancel()

		pm.logger.Info("waiting for manager to reach ready state before registering gRPC services")
		if err := pm.WaitUntilReady(waitCtx); err != nil {
			pm.logger.Error("manager failed to reach ready state during startup", "error", err)
			return fmt.Errorf("manager failed to reach ready state: %w", err)
		}
		pm.logger.Info("manager reached ready state, will register gRPC services")

		pm.logger.Info("multipooler manager started")
		pm.qsc.RegisterGRPCServices()
		pm.logger.Info("query service controller registered")

		// Register manager gRPC services
		pm.registerGRPCServices()
		pm.logger.Info("multipooler manager gRPC services registered")
		return nil
	})
}

// StartBackupHealth opts this manager into the background backup-health poller
// and launches it. Once the manager reaches its ready state, it captures an
// initial snapshot so the gauges/status page reflect post-bootstrap state
// without waiting a poll interval.
//
// The poller is bound to the open/close lifecycle (pm.ctx), not the manager
// lifetime: closeLocked cancels pm.ctx and openLocked recreates it, so the
// poller is paused during maintenance (e.g. pg_rewind, when the connection
// pool is closed) and relaunched on resume. Setting backupHealthEnabled makes
// openLocked restart the poller on every subsequent open.
//
// This is invoked by the multipooler service rather than from Start() so that
// manager RPC/consensus unit tests, which drive Start() directly against a
// strict mock DB, do not spin up background health queries (pg_is_in_recovery,
// pg_settings, pg_stat_archiver) that would race with their query expectations.
//
// Idempotent: only the first call takes effect. A second call is a no-op so a
// double wire-up cannot leak a duplicate poller goroutine (openLocked owns
// relaunch from here on).
func (pm *MultipoolerManager) StartBackupHealth() {
	if pm.IsUnmanaged() {
		return
	}
	pm.mu.Lock()
	defer pm.mu.Unlock()
	if pm.backupHealthEnabled {
		return
	}
	pm.backupHealthEnabled = true
	pm.startBackupHealthPollerLocked()
}

// startBackupHealthPollerLocked launches the backup-health poller goroutine on
// the current pm.ctx, plus a one-shot goroutine that captures an initial
// snapshot once the manager is ready. Both stop when pm.ctx is cancelled.
//
// Caller must hold pm.mu (read of pm.ctx). Invoked from StartBackupHealth (first
// launch) and from openLocked on every reopen when backupHealthEnabled is set.
func (pm *MultipoolerManager) startBackupHealthPollerLocked() {
	ctx := pm.ctx
	go pm.backup.RunHealthPoller(telemetry.WithTask(ctx, "backup-health-poller"), 0)
	refreshCtx := telemetry.WithTask(ctx, "backup-health-initial-refresh")
	go func() {
		if err := pm.WaitUntilReady(refreshCtx); err != nil {
			return // ctx cancelled before ready (shutdown); nothing to refresh
		}
		pm.backup.RefreshHealthNow(refreshCtx)
	}()
}

// startPostgresMonitorPollerLocked launches the postgres monitor/auto-recovery
// poller on the current pm.ctx. prevState persists between ticks so that
// broadcastHealth fires only on transitions in postgres running state, not
// every tick.
//
// WithFastStart runs the first iteration immediately rather than after one
// interval, so we promptly detect anything that changed in postgres while we
// were disconnected (e.g. recovery mode flipping, or a restore from backup
// rewriting rules) instead of advertising stale state for a full interval.
//
// Caller must hold pm.mu (read of pm.ctx). Invoked from openLocked on every
// open/reopen.
func (pm *MultipoolerManager) startPostgresMonitorPollerLocked() {
	prevState := postgresState{}
	pm.pgMonitor.StartWithOptions(func(ctx context.Context) {
		if newState, err := pm.monitorPostgresIteration(ctx); err == nil {
			// Broadcast postgres health transitions so orchestrators learn
			// about changes immediately without waiting for the next 30-second
			// heartbeat. This is especially important for:
			//   - postgres going down: allows PrimaryIsDeadAnalyzer to detect failure promptly
			//   - postgres coming back up: allows FixReplication to see IsInitialized=true quickly
			if !postgresStateEqual(newState, prevState) {
				pm.logger.InfoContext(ctx, "MonitorPostgres: postgres state changed, broadcasting health", //nolint:sloglint // message intentionally starts with an operation name or proper noun
					"postgres_running", newState.postgresRunning,
					"postgres_ready", newState.postgresReady)
				pm.broadcastHealth()
			}
			// Transition lifecycle STARTING → ACTIVE once postgres is up
			// and responding. markPoolerActive is idempotent (short-circuits
			// when already ACTIVE) so calling it every tick is cheap, and
			// it retries the topology write on the next tick if it fails.
			// The transition is monotonic per boot: once ACTIVE, postgres
			// going down doesn't flip the lifecycle back to STARTING —
			// runtime health is communicated via Status.PostgresReady /
			// PostgresStatus, not via Lifecycle.
			if newState.postgresRunning {
				pm.markPoolerActive(ctx)
			}
			prevState = newState
		}
	}, timer.WithFastStart())
	pm.logger.InfoContext(pm.ctx, "MonitorPostgres enabled successfully") //nolint:sloglint // message intentionally starts with an operation name or proper noun
}

// StartTopoRegistration starts the publisher goroutine and kicks off the
// pooler's initial topology registration via toporeg.Register (with async
// retry + alarm). The publisher runs from here until StopTopoRegistration —
// manager open/close cycles (Pause / resume) do not affect it, so the
// topology entry continues to reflect state changes throughout.
//
// Wire alarm to the service's status page so registration failures are
// surfaced to operators. Idempotent: only the first call takes effect.
func (pm *MultipoolerManager) StartTopoRegistration(alarm func(string)) {
	pm.record.Register(pm.shutdownCtx, alarm)
	pm.startShardPrimaryRegistration()
	pm.startCatalogReads()
}

// StopTopoRegistration transitions the pooler to its shutdown topology
// state (Type=UNKNOWN, ServingStatus=DISABLED, LifecycleStatus=SHUTDOWN),
// stops the publisher with a final publish, and cancels the toporeg retry
// goroutine. Safe to call even if StartTopoRegistration was never invoked.
//
// Caller controls the deadline via ctx. ctx should NOT inherit from
// pm.shutdownCtx, which GracefulShutdown cancels — by the time OnClose
// fires, that would block the shutdown write. Pass a detached, bounded ctx.
//
// Type is set to UNKNOWN. LifecycleStatus=LIFECYCLE_SHUTDOWN
// is the authoritative shutdown signal — administrative views and the
// orchestrator key off it, not off Type. It is what the orchestrator's pooler
// watcher reacts to in order to close the per-pooler health stream; without
// it, the orchestrator would dial the dead address for ~4 h until
// forgetLongUnseenInstances tore down the cache entry. The entry itself is
// left in place; the 4 h bookkeeping handles eventual cleanup. On restart the
// pooler re-registers with PoolerType_REPLICA and
// LifecycleStatus=LIFECYCLE_STARTING, and the orchestrator promotes as
// usual.
//
// Does not require the manager's action lock — record.Unregister stops the
// publisher before applying the finalize callback, so no other goroutine
// can publish over our shutdown state regardless of locking.
func (pm *MultipoolerManager) StopTopoRegistration(ctx context.Context) {
	pm.record.Unregister(ctx, func(s *MutablePoolerRecordState) {
		s.RoutingState = nil
		s.ServingStatus = clustermetadatapb.PoolerServingStatus_DISABLED
		s.LifecycleStatus = &clustermetadatapb.PoolerLifecycle{
			Status:  clustermetadatapb.PoolerLifecycleStatus_LIFECYCLE_SHUTDOWN,
			Reason:  "pooler shutdown",
			Updated: timestamppb.Now(),
		}
	})
}

// WaitUntilReady blocks until the manager reaches Ready or Error state, or
// the context is cancelled. Returns nil if Ready, or an error if Error state
// or context cancelled. This should be called after Start() to ensure
// initialization is complete before accepting RPC requests.
//
// Thread-safety: This method waits on a channel that is closed when the state
// changes to Ready or Error, allowing efficient notification without polling.
func (pm *MultipoolerManager) WaitUntilReady(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return fmt.Errorf("waiting for manager ready cancelled: %w", ctx.Err())
	case <-pm.readyChan:
		// State has changed to Ready or Error, check which one
		pm.mu.Lock()
		state := pm.state
		stateError := pm.stateError
		pm.mu.Unlock()

		switch state {
		case ManagerStateReady:
			pm.logger.InfoContext(ctx, "manager is ready")
			return nil
		case ManagerStateError:
			pm.logger.ErrorContext(ctx, "manager failed to initialize", "error", stateError)
			return fmt.Errorf("manager is in error state: %w", stateError)
		default:
			// This shouldn't happen - channel was closed but state isn't terminal
			return fmt.Errorf("unexpected state after ready signal: %s", state)
		}
	}
}

// PoolerRecord returns a copy of the pooler's topology record, without the
// topology.
func (pm *MultipoolerManager) PoolerRecord() *clustermetadatapb.Multipooler {
	return pm.record.Snapshot()
}
