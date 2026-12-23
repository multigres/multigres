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

// Package multipooler provides multipooler functionality.
package multipooler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/spf13/pflag"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/queryservice"
	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/servenv"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/services/multipooler/grpcmanagerservice"
	"github.com/multigres/multigres/go/services/multipooler/grpcmigrationservice"
	"github.com/multigres/multigres/go/services/multipooler/grpcpoolerservice"
	"github.com/multigres/multigres/go/services/multipooler/internal/connpoolmanager"
	"github.com/multigres/multigres/go/services/multipooler/internal/grpcconsensusservice"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager"
	"github.com/multigres/multigres/go/services/multipooler/internal/schematracker"
	"github.com/multigres/multigres/go/services/multipooler/localpoolerservice"
	"github.com/multigres/multigres/go/tools/ctxutil"
	"github.com/multigres/multigres/go/tools/telemetry"
	"github.com/multigres/multigres/go/tools/viperutil"

	"github.com/multigres/multigres/go/tools/grpccommon"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
)

// defaultPostgresUnrecoverableTimeout enables the unrecoverable-postgres
// classifier by default with a 5m budget: postgres must fail to
// start/rewind/restore continuously for this long (and across at least
// defaultPostgresUnrecoverableMinAttempts attempts) before the pooler
// quarantines itself for replacement. 5m is long enough that transient faults
// self-heal first, but short enough that a genuinely unrecoverable node (e.g. a
// diverged standby left with an invalid checkpoint that PANICs on every start)
// stops FATAL-looping and signals for replacement instead of silently running
// the shard one member short of durability.
//
// Quarantining disables the node's restarts and marks it cohort-INELIGIBLE, so
// it is only fully resolved where an actor provisions a replacement (the
// operator-side Layer 2 remediation). A deployment without such an actor still
// benefits — the node stops looping and raises a clear terminal signal — but the
// shard sits short until a human re-seeds it; such deployments can opt out by
// setting --postgres-unrecoverable-timeout=0.
const defaultPostgresUnrecoverableTimeout = 5 * time.Minute

// Bounds for --postgres-unrecoverable-min-attempts: must be at least 2 (a floor
// of 1 would defeat its purpose) and less than 10 (the timeout is the real gate;
// a large floor would just delay a genuine quarantine).
const (
	// defaultPostgresUnrecoverableMinAttempts is the flag default; it shares the
	// single source of truth in the constants package with the manager-side
	// fallback used when the flag is unset (e.g. in tests).
	defaultPostgresUnrecoverableMinAttempts = constants.DefaultUnrecoverableMinAttempts
	minPostgresUnrecoverableMinAttempts     = 2
	maxPostgresUnrecoverableMinAttempts     = 10 // exclusive upper bound
)

// validateUnrecoverableMinAttempts enforces the [min, max) bounds on the
// --postgres-unrecoverable-min-attempts flag.
func validateUnrecoverableMinAttempts(n int) error {
	if n < minPostgresUnrecoverableMinAttempts || n >= maxPostgresUnrecoverableMinAttempts {
		return fmt.Errorf("--postgres-unrecoverable-min-attempts must be >= %d and < %d, got %d",
			minPostgresUnrecoverableMinAttempts, maxPostgresUnrecoverableMinAttempts, n)
	}
	return nil
}

// managerClientConnections bounds the cached connections of the manager-RPC
// client: a pooler only ever calls its database's catalog primary.
const managerClientConnections = 4

// Multipooler represents the main multipooler instance with all configuration and state
type Multipooler struct {
	// backingConnection names the connection an unmanaged pooler fronts. Setting
	// it makes the pooler unmanaged (see leadershipModeFor).
	backingConnection   viperutil.Value[string]
	pgctldAddr          viperutil.Value[string]
	cell                viperutil.Value[string]
	database            viperutil.Value[string]
	tableGroup          viperutil.Value[string]
	tableGroupID        viperutil.Value[int64]
	shard               viperutil.Value[string]
	serviceID           viperutil.Value[string]
	socketFilePath      viperutil.Value[string]
	poolerDir           viperutil.Value[string]
	pgPort              viperutil.Value[int]
	heartbeatIntervalMs viperutil.Value[int]
	// healthStreamStalenessTimeout overrides the staleness window this pooler
	// advertises to the gateway in its health stream (RecommendedStalenessTimeout).
	// Zero keeps the built-in default (see health_provider.go). Lower values let
	// tests detect a frozen pooler quickly instead of waiting the full window.
	healthStreamStalenessTimeout viperutil.Value[time.Duration]
	// standbyStuckDivergenceThreshold overrides how long a standby must stay
	// unable to stream from the recorded leader before the monitor concludes its
	// WAL diverged. Zero keeps the built-in default. Lower values let tests reach
	// the verdict without waiting the full window.
	standbyStuckDivergenceThreshold viperutil.Value[time.Duration]
	// migrationTargetAdvertiseHost/Port is the gateway address advertised to an
	// external source in the EXPORT-direction reverse subscription's CONNECTION.
	// It must point at the multigateway, whose replication=database tunnel
	// proxies the stream to the current primary and survives failover, not this
	// pooler's cluster-internal topo Hostname, which an external/standalone
	// source cannot resolve. Port 0 selects the gateway's default Postgres
	// protocol port.
	migrationTargetAdvertiseHost   viperutil.Value[string]
	migrationTargetAdvertisePort   viperutil.Value[int]
	replicationStatsPollIntervalMs viperutil.Value[int]
	schemaTokenInterval            viperutil.Value[time.Duration]
	// pgBackRest TLS certificate paths for client authentication to primary's pgBackRest server
	pgBackRestCertFile               viperutil.Value[string]
	pgBackRestKeyFile                viperutil.Value[string]
	pgBackRestCAFile                 viperutil.Value[string]
	pgBackRestPort                   viperutil.Value[int]
	pgBackRestCipherKeyFile          viperutil.Value[string]
	walCommandWrappers               viperutil.Value[bool]
	backendVpidTrackingEnabled       viperutil.Value[bool]
	postgresUnrecoverableTimeout     viperutil.Value[time.Duration]
	postgresUnrecoverableMinAttempts viperutil.Value[int]
	// slotBasedReplicationEnabled gates slot-based physical replication
	// (per-follower physical slots, primary_slot_name, synchronized_standby_slots).
	// Dynamic so it can be toggled at runtime as a rollout kill-switch; default
	// false keeps the current slot-less behavior.
	slotBasedReplicationEnabled viperutil.Value[bool]
	// flagSet is saved at RegisterFlags time so resolvers can distinguish an
	// explicitly-set-but-empty flag from an unset one (pflag.Flag.Changed),
	// which viperutil.Get cannot.
	flagSet *pflag.FlagSet
	// reg is the registry the values above were configured against, saved so
	// explicitness checks can also see keys written in the loaded config file
	// (Registry.InStaticConfig) — a config file sets neither Flag.Changed nor
	// an env var.
	reg *viperutil.Registry
	// GrpcServer is the grpc server
	grpcServer *servenv.GrpcServer
	// queryGrpcServer serves the query service over gRPC
	// (ProcessResources.QueryGrpcServer). Nil in minigres, where it is served
	// only in-process, through localServer.
	queryGrpcServer *servenv.GrpcServer
	// localServer serves the pooler to callers in this process (minigres's
	// gateway) without gRPC; see LocalPoolerService.
	localServer *localpoolerservice.Server

	// sequencedShutdown is ProcessResources.SequencedShutdown: main calls
	// GracefulShutdown itself instead of the multipooler registering it.
	sequencedShutdown bool

	// Senv is the serving environment
	senv      *servenv.ServEnv
	telemetry *telemetry.Telemetry
	// connPoolConfig holds connection pool configuration (manager created inside MultipoolerManager)
	connPoolConfig *connpoolmanager.Config
	// managerClientConfig configures the client this pooler reads its
	// admission fences from the catalog primary with (TLS, etc.). Nil for a
	// static leader, which has nothing to fence: its settings are not even
	// created, so they cannot clash with a gateway's in the same process.
	managerClientConfig *rpcclient.ConnConfig
	// connections is where an unmanaged pooler gets its backing connection from.
	connections connectionSource

	// ts is set from Init's ts argument. Owned by whoever constructed this
	// Multipooler (cmd/multipooler standalone, or cmd/minigres sharing it with
	// a multigateway): they open it and close it, never Shutdown.
	ts            topoclient.Store
	poolerManager *manager.MultipoolerManager
	serverStatus  Status

	// resolvedSocketFilePath is the postgres socket path actually in use —
	// derived from the (possibly pgctld-adopted) pooler-dir and pg-port when
	// --socket-file was unset. Stored so the /status page reports the live
	// value rather than the raw flag. Set once during Init.
	resolvedSocketFilePath string

	// statusPath is where the status page is served, given by main: "/" when
	// the multipooler owns the process, under its service name when it shares
	// the HTTP server with other components.
	statusPath string
	// staticLeader makes the multipooler its shard's leader without consensus,
	// given by main — independent of whether the process is shared (Minigres
	// always sets it; a standalone multipooler never does, but process sharing
	// and static leadership are different axes in principle).
	staticLeader bool
}

// NewMultipooler creates a new Multipooler instance. reg is the settings
// registry the multipooler configures its own settings on; a configuration
// file or MT_* environment variable reaches a setting only through the
// registry the process loads it into, so a standalone process passes the same
// registry its servenv uses. resources are the process's shared servenv and
// gRPC server — the caller (cmd/multipooler for a standalone process,
// cmd/minigres for one shared with a multigateway) owns and constructs them;
// the multipooler never creates its own. statusPath is where the status page is served ("/" when the multipooler
// owns the process, under its service name when it shares the HTTP server).
// staticLeader makes the multipooler its shard's leader without consensus
// (Minigres); independent of whether resources are shared, in principle.
func NewMultipooler(telemetry *telemetry.Telemetry, reg *viperutil.Registry, resources servenv.ProcessResources, statusPath string, staticLeader bool) *Multipooler {
	if reg == nil {
		panic("multipooler: reg is required")
	}
	mp := &Multipooler{
		reg:         reg,
		connections: unconfiguredSource{},
		pgctldAddr: viperutil.Configure(reg, "pgctld-addr", viperutil.Options[string]{
			Default:  "localhost:15200",
			FlagName: "pgctld-addr",
			Dynamic:  false,
		}),
		cell: viperutil.Configure(reg, "cell", viperutil.Options[string]{
			Default:  "",
			FlagName: "cell",
			Dynamic:  false,
			EnvVars:  []string{"MT_CELL"},
		}),
		database: viperutil.Configure(reg, "database", viperutil.Options[string]{
			Default:  constants.DefaultPostgresDatabase,
			FlagName: "database",
			EnvVars:  []string{constants.PgDatabaseEnvVar},
			Dynamic:  false,
		}),
		tableGroup: viperutil.Configure(reg, "table-group", viperutil.Options[string]{
			Default:  "",
			FlagName: "table-group",
			Dynamic:  false,
		}),
		shard: viperutil.Configure(reg, "shard", viperutil.Options[string]{
			Default:  "",
			FlagName: "shard",
			Dynamic:  false,
		}),
		tableGroupID: viperutil.Configure(reg, "tablegroup-id", viperutil.Options[int64]{
			Default:  0,
			FlagName: "tablegroup-id",
			Dynamic:  false,
		}),
		serviceID: viperutil.Configure(reg, "service-id", viperutil.Options[string]{
			Default:  "",
			FlagName: "service-id",
			Dynamic:  false,
			EnvVars:  []string{"MT_SERVICE_ID"},
		}),
		backingConnection: viperutil.Configure(reg, "backing-connection", viperutil.Options[string]{
			Default:  "",
			FlagName: "backing-connection",
			Dynamic:  false,
		}),
		socketFilePath: viperutil.Configure(reg, "socket-file", viperutil.Options[string]{
			Default:  "",
			FlagName: "socket-file",
			Dynamic:  false,
		}),
		poolerDir: viperutil.Configure(reg, "pooler-dir", viperutil.Options[string]{
			Default:  "",
			FlagName: "pooler-dir",
			Dynamic:  false,
		}),
		pgPort: viperutil.Configure(reg, "pg-port", viperutil.Options[int]{
			Default:  5432,
			FlagName: "pg-port",
			Dynamic:  false,
		}),
		heartbeatIntervalMs: viperutil.Configure(reg, "heartbeat-interval-milliseconds", viperutil.Options[int]{
			Default:  1000,
			FlagName: "heartbeat-interval-milliseconds",
			Dynamic:  false,
		}),
		healthStreamStalenessTimeout: viperutil.Configure(reg, "health-stream-staleness-timeout", viperutil.Options[time.Duration]{
			Default:  0,
			FlagName: "health-stream-staleness-timeout",
			Dynamic:  false,
		}),
		standbyStuckDivergenceThreshold: viperutil.Configure(reg, "standby-stuck-divergence-threshold", viperutil.Options[time.Duration]{
			Default:  0,
			FlagName: "standby-stuck-divergence-threshold",
			Dynamic:  false,
		}),
		migrationTargetAdvertiseHost: viperutil.Configure(reg, "migration-target-advertise-host", viperutil.Options[string]{
			Default:  "",
			FlagName: "migration-target-advertise-host",
			Dynamic:  false,
		}),
		migrationTargetAdvertisePort: viperutil.Configure(reg, "migration-target-advertise-port", viperutil.Options[int]{
			Default:  0,
			FlagName: "migration-target-advertise-port",
			Dynamic:  false,
		}),
		replicationStatsPollIntervalMs: viperutil.Configure(reg, "replication-stats-poll-interval-milliseconds", viperutil.Options[int]{
			Default:  10000,
			FlagName: "replication-stats-poll-interval-milliseconds",
			Dynamic:  false,
		}),
		schemaTokenInterval: viperutil.Configure(reg, "schema-token-interval", viperutil.Options[time.Duration]{
			Default:  schematracker.DefaultInterval,
			FlagName: "schema-token-interval",
			Dynamic:  false,
		}),
		pgBackRestCertFile: viperutil.Configure(reg, "pgbackrest-cert-file", viperutil.Options[string]{
			Default:  "/certs/pgbackrest.crt",
			FlagName: "pgbackrest-cert-file",
			Dynamic:  false,
		}),
		pgBackRestKeyFile: viperutil.Configure(reg, "pgbackrest-key-file", viperutil.Options[string]{
			Default:  "/certs/pgbackrest.key",
			FlagName: "pgbackrest-key-file",
			Dynamic:  false,
		}),
		pgBackRestCAFile: viperutil.Configure(reg, "pgbackrest-ca-file", viperutil.Options[string]{
			Default:  "/certs/ca.crt",
			FlagName: "pgbackrest-ca-file",
			Dynamic:  false,
		}),
		pgBackRestPort: viperutil.Configure(reg, "pgbackrest-port", viperutil.Options[int]{
			Default:  8432,
			FlagName: "pgbackrest-port",
			Dynamic:  false,
		}),
		pgBackRestCipherKeyFile: viperutil.Configure(reg, "pgbackrest-cipher-key-file", viperutil.Options[string]{
			Default:  "",
			FlagName: "pgbackrest-cipher-key-file",
			EnvVars:  []string{backup.CipherKeyFileEnvVar},
			Dynamic:  false,
		}),
		// Ship the executables for one release before enabling conversion by default.
		walCommandWrappers: viperutil.Configure(reg, "wal-command-wrappers", viperutil.Options[bool]{
			Default:  false,
			FlagName: "wal-command-wrappers",
			EnvVars:  []string{"MT_WAL_COMMAND_WRAPPERS"},
			Dynamic:  false,
		}),
		backendVpidTrackingEnabled: viperutil.Configure(reg, "backend-vpid-tracking-enabled", viperutil.Options[bool]{
			Default:  false,
			FlagName: "backend-vpid-tracking-enabled",
			Dynamic:  false,
		}),
		postgresUnrecoverableTimeout: viperutil.Configure(reg, "postgres-unrecoverable-timeout", viperutil.Options[time.Duration]{
			Default:  defaultPostgresUnrecoverableTimeout,
			FlagName: "postgres-unrecoverable-timeout",
			Dynamic:  false,
		}),
		postgresUnrecoverableMinAttempts: viperutil.Configure(reg, "postgres-unrecoverable-min-attempts", viperutil.Options[int]{
			Default:  defaultPostgresUnrecoverableMinAttempts,
			FlagName: "postgres-unrecoverable-min-attempts",
			Dynamic:  false,
		}),
		slotBasedReplicationEnabled: viperutil.Configure(reg, "enable-slot-based-replication", viperutil.Options[bool]{
			Default:  false,
			FlagName: "enable-slot-based-replication",
			Dynamic:  true,
			EnvVars:  []string{"MT_ENABLE_SLOT_BASED_REPLICATION"},
		}),
		telemetry:      telemetry,
		connPoolConfig: connpoolmanager.NewConfig(reg),
		serverStatus: Status{
			Title: "Multipooler",
			Links: []Link{
				{"Config", "Server configuration details", "/config"},
				{"Live", "URL for liveness check", "/live"},
				{"Ready", "URL for readiness check", "/ready"},
			},
		},
	}
	if err := resources.Validate(); err != nil {
		panic(fmt.Sprintf("multipooler: invalid ProcessResources: %v", err))
	}
	mp.senv = resources.ServEnv
	mp.grpcServer = resources.GrpcServer
	mp.queryGrpcServer = resources.QueryGrpcServer
	mp.localServer = localpoolerservice.NewServer()
	mp.sequencedShutdown = resources.SequencedShutdown
	mp.statusPath = statusPath
	mp.staticLeader = staticLeader
	if !staticLeader {
		mp.managerClientConfig = rpcclient.NewConnConfig(reg)
	}
	mp.senv.InitServiceMap("grpc", "pooler")
	mp.senv.InitServiceMap("grpc", "poolermanager")
	mp.senv.InitServiceMap("grpc", "consensus")
	mp.senv.InitServiceMap("grpc", "migration")
	return mp
}

// consensusEnabled reports whether the pooler takes part in consensus: whether
// the consensus service is registered and the manager runs with consensus. A
// static leader never does, whatever --service-map says: a coordinator's
// Recruit would demote a pooler that promotes itself back.
func (mp *Multipooler) consensusEnabled() bool {
	return !mp.staticLeader && mp.grpcServer.CheckServiceMap("consensus", mp.senv)
}

// RegisterFlags registers all multipooler flags with the given FlagSet
func (mp *Multipooler) RegisterFlags(flags *pflag.FlagSet) {
	flags.String("backing-connection", mp.backingConnection.Default(), "Name of the connection of an external postgres to front. Setting it makes this an unmanaged pooler: no pgctld, backups or consensus")
	flags.String("pgctld-addr", mp.pgctldAddr.Default(), "Address of pgctld gRPC service")
	flags.String("cell", mp.cell.Default(), "cell to use")
	flags.String("database", mp.database.Default(), "database name this multipooler serves (overrides "+constants.PgDatabaseEnvVar+" env var)")
	flags.String("table-group", mp.tableGroup.Default(), "table group this multipooler serves (required)")
	flags.String("shard", mp.shard.Default(), "shard this multipooler serves (required)")
	flags.Int64("tablegroup-id", mp.tableGroupID.Default(), "catalog id of the table group this multipooler serves, as reported by ListDesiredTableGroups; 0 when unknown (the default table group, or one configured outside the catalog)")
	flags.String("service-id", mp.serviceID.Default(), "optional service ID (if empty, a random ID will be generated)")
	flags.String("socket-file", mp.socketFilePath.Default(), "PostgreSQL Unix socket file path. If unset, derived as <pooler-dir>/pg_sockets/.s.PGSQL.<pg-port> when --pooler-dir is set; set explicitly to empty (--socket-file='') to force a TCP connection")
	flags.String("pooler-dir", mp.poolerDir.Default(), "pooler directory path")
	flags.Int("pg-port", mp.pgPort.Default(), "PostgreSQL port number")
	flags.Int("heartbeat-interval-milliseconds", mp.heartbeatIntervalMs.Default(), "interval in milliseconds between heartbeat writes")
	flags.Duration("health-stream-staleness-timeout", mp.healthStreamStalenessTimeout.Default(), "staleness window advertised to the gateway health stream; 0 keeps the built-in default")
	flags.Duration("standby-stuck-divergence-threshold", mp.standbyStuckDivergenceThreshold.Default(), "how long a standby must stay unable to stream from the recorded leader before its WAL is treated as diverged; 0 keeps the built-in default")
	flags.String("migration-target-advertise-host", mp.migrationTargetAdvertiseHost.Default(), "gateway address advertised to an external source in the Migrator EXPORT-direction reverse subscription (must be a multigateway reachable from the source, not this pooler's cluster-internal hostname); required for EXPORT")
	flags.Int("migration-target-advertise-port", mp.migrationTargetAdvertisePort.Default(), "Postgres-facing port paired with --migration-target-advertise-host; 0 selects the gateway's default Postgres protocol port")
	flags.Int("replication-stats-poll-interval-milliseconds", mp.replicationStatsPollIntervalMs.Default(), "interval in milliseconds between logical-replication connection metrics polls")
	flags.Duration("schema-token-interval", mp.schemaTokenInterval.Default(), "how often the primary recomputes the schema token it reports on the health stream, which tells the gateway the schema changed")
	flags.String("pgbackrest-cert-file", mp.pgBackRestCertFile.Default(), "TLS client certificate for connecting to primary's pgBackRest server")
	flags.String("pgbackrest-key-file", mp.pgBackRestKeyFile.Default(), "TLS client key for connecting to primary's pgBackRest server")
	flags.String("pgbackrest-ca-file", mp.pgBackRestCAFile.Default(), "TLS CA certificate for validating primary's pgBackRest server")
	flags.Int("pgbackrest-port", mp.pgBackRestPort.Default(), "pgBackRest TLS server port")
	flags.String("pgbackrest-cipher-key-file", mp.pgBackRestCipherKeyFile.Default(), "Path to a JSON file mapping backup repository generation to cipher passphrase, e.g. {\"1\": \"<passphrase>\"} (env: "+backup.CipherKeyFileEnvVar+"). When set, the initial repository is encrypted at stanza creation.")
	flags.Bool("wal-command-wrappers", mp.walCommandWrappers.Default(), "Write and migrate to standalone WAL commands when pgctld reports support. Enable only after all postgres images and rollback targets contain the executables.")
	flags.Bool("backend-vpid-tracking-enabled", mp.backendVpidTrackingEnabled.Default(), "Track active gateway virtual pid to PostgreSQL backend pid mappings in multigres.backend_vpid")
	flags.Duration("postgres-unrecoverable-timeout", mp.postgresUnrecoverableTimeout.Default(), "How long postgres may continuously fail to start/rewind/restore before the pooler quarantines itself for replacement. Default 5m; set 0 to disable (do so where no actor replaces quarantined nodes).")
	flags.Int("postgres-unrecoverable-min-attempts", mp.postgresUnrecoverableMinAttempts.Default(), "Minimum consecutive failed postgres start/rewind/restore attempts required alongside --postgres-unrecoverable-timeout before quarantining. Must be >= 2 and < 10.")
	flags.Bool("enable-slot-based-replication", mp.slotBasedReplicationEnabled.Default(), "Enable slot-based physical replication (per-follower physical replication slots, primary_slot_name, synchronized_standby_slots) for logical-slot failover. Dynamic (runtime-toggleable); default off keeps the slot-less posture.")

	viperutil.BindFlags(
		flags,
		mp.backingConnection,
		mp.pgctldAddr,
		mp.cell,
		mp.database,
		mp.tableGroup,
		mp.tableGroupID,
		mp.shard,
		mp.serviceID,
		mp.socketFilePath,
		mp.poolerDir,
		mp.pgPort,
		mp.heartbeatIntervalMs,
		mp.healthStreamStalenessTimeout,
		mp.standbyStuckDivergenceThreshold,
		mp.migrationTargetAdvertiseHost,
		mp.migrationTargetAdvertisePort,
		mp.replicationStatsPollIntervalMs,
		mp.schemaTokenInterval,
		mp.pgBackRestCertFile,
		mp.pgBackRestKeyFile,
		mp.pgBackRestCAFile,
		mp.pgBackRestPort,
		mp.pgBackRestCipherKeyFile,
		mp.walCommandWrappers,
		mp.backendVpidTrackingEnabled,
		mp.postgresUnrecoverableTimeout,
		mp.postgresUnrecoverableMinAttempts,
		mp.slotBasedReplicationEnabled,
	)
	mp.flagSet = flags

	mp.connPoolConfig.RegisterFlags(flags)
	if mp.managerClientConfig != nil {
		mp.managerClientConfig.RegisterFlags(flags)
	}
}

// resolvePgBackRestCipherKeys loads the backup cipher key file if one is
// configured. Same principles as the postgres password file: an explicitly
// configured path is authoritative — an empty path, unreadable file, or
// invalid content fails startup, never a silent fallthrough to "no keys".
// Returns nil keys when no key file is configured.
func (mp *Multipooler) resolvePgBackRestCipherKeys() (backup.CipherKeys, error) {
	path, explicit := mp.pgBackRestCipherKeyFilePath()
	if !explicit {
		return nil, nil
	}
	if path == "" {
		return nil, errors.New("backup cipher key file path is set to the empty string; unset it or provide a path")
	}
	return backup.LoadCipherKeys(path)
}

// pgBackRestCipherKeyFilePath reports the configured key file path and whether it
// was explicitly set. Flag and env are checked directly (pflag.Flag.Changed /
// os.LookupEnv) so an explicitly-empty value is distinguishable from an unset
// one; a value from a viperutil config file is honored last.
func (mp *Multipooler) pgBackRestCipherKeyFilePath() (string, bool) {
	if mp.flagSet != nil {
		if f := mp.flagSet.Lookup("pgbackrest-cipher-key-file"); f != nil && f.Changed {
			return f.Value.String(), true
		}
	}
	if v, ok := os.LookupEnv(backup.CipherKeyFileEnvVar); ok {
		return v, true
	}
	if v := mp.pgBackRestCipherKeyFile.Get(); v != "" {
		return v, true
	}
	return "", false
}

// resolveLeadershipMode derives the leadership mode from --backing-connection
// and whether this is a static leader, and checks that the backend flags agree
// with it.
func (mp *Multipooler) resolveLeadershipMode() (clustermetadatapb.LeadershipMode, error) {
	if err := validateBackendFlags(mp.backingConnection.Get(), mp.flagExplicitlySet); err != nil {
		return 0, err
	}
	return leadershipModeFor(mp.backingConnection.Get(), mp.staticLeader)
}

// Init initializes the multipooler. If any services fail to start,
// or if some connections fail, it launches goroutines that retry
// until successful. ts is the process's already-open topology store (main
// opens it, after parsing flags, before calling Init).
func (mp *Multipooler) Init(startCtx context.Context, ts topoclient.Store) error {
	startCtx, span := telemetry.Tracer().Start(startCtx, "Init")
	defer span.End()

	if ts == nil {
		return errors.New("topology store is not open: main must open it before Init")
	}
	mp.ts = ts

	// main has already resolved and applied the service ID (see
	// ServiceIdentity/servenv.Init), so this is never empty here.
	serviceID := mp.serviceID.Get()
	cell := mp.cell.Get()

	// Get the configured logger
	logger := mp.senv.GetLogger()

	logger.InfoContext(
		startCtx, "multipooler starting up",
		"pgctld_addr", mp.pgctldAddr.Get(),
		"cell", mp.cell.Get(),
		"database", mp.database.Get(),
		"table_group", mp.tableGroup.Get(),
		"shard", mp.shard.Get(),
		"http_port", mp.senv.GetHTTPPort(),
		"grpc_port", mp.grpcServer.Port(),
	)

	if mp.database.Get() == "" {
		return errors.New("database is required")
	}

	mode, err := mp.resolveLeadershipMode()
	if err != nil {
		return err
	}
	unmanaged := !topoclient.IsManagedLeadershipMode(mode)

	// A tablegroup and shard this pooler cannot serve are refused here, before anything is
	// fetched or dialed.
	tableGroup, shard := mp.tableGroup.Get(), mp.shard.Get()
	if tableGroup == "" {
		return errors.New("table group is required")
	}
	if shard == "" {
		return errors.New("shard is required")
	}
	if err := keyrange.ValidateTableGroupAndShard(tableGroup, shard); err != nil {
		return err
	}
	if mp.tableGroupID.Get() < 0 {
		return errors.New("tablegroup-id must not be negative")
	}
	// The shard name was validated above, so this should never fail.
	keyRange, err := keyrange.ParseShardName(shard)
	if err != nil {
		return err
	}
	if unmanaged {
		if err := manager.ValidateUnmanagedTableGroup(tableGroup); err != nil {
			return err
		}
	}

	// The pooler's topology record, built once from what is known now.
	multipooler := topoclient.NewMultipooler(serviceID, cell, mp.senv.GetHostname())
	multipooler.PortMap["grpc"] = int32(mp.grpcServer.Port())
	multipooler.PortMap["http"] = int32(mp.senv.GetHTTPPort())
	multipooler.ShardRef = &clustermetadatapb.ShardRef{
		Database:   mp.database.Get(),
		TableGroup: tableGroup,
		Shard:      shard,
	}
	multipooler.TablegroupId = mp.tableGroupID.Get()
	multipooler.KeyRange = keyRange
	multipooler.ServingStatus = clustermetadatapb.PoolerServingStatus_DISABLED
	multipooler.LeadershipMode = mode

	// An unmanaged pooler takes its endpoint and credentials from the named backing
	// connection, and has no pgctld, no data directory and no backups. A managed one takes the
	// admin password from its own configuration, manages backup keys, and adopts the
	// configuration pgctld owns (postgres port, pooler dir, pgBackRest port and cert paths)
	// from its Status RPC, unless explicitly configured here: pgctld is the process that
	// actually applies these values, so adopting them removes a class of hand-balanced flag
	// duplication.
	var (
		externalBackend *manager.ExternalBackend
		cipherKey       backup.CipherKeys
		adopted         adoptedPgctldValues
	)
	if unmanaged {
		backing, err := fetchBackingConnection(startCtx, mp.connections, mp.backingConnection.Get())
		if err != nil {
			return fmt.Errorf("resolve backing connection: %w", err)
		}

		// The endpoint of an unmanaged pooler is set here and nowhere else: the record
		// publishes its port, the TLS validation below checks its host, and the manager
		// dials, probes and serves from it, so they can never disagree.
		externalBackend = &manager.ExternalBackend{Host: backing.Host(), Port: backing.Port(), Database: backing.Database}
		if err := checkBackingDatabase(mp.backingConnection.Get(), externalBackend, mp.database.Get()); err != nil {
			return err
		}
		mp.connPoolConfig.SetBackingCredentials(backing.User, backing.Password, backing.SSLMode, backing.SSLRootCert, backing.SSLNegotiation)
		multipooler.PortMap["postgres"] = int32(externalBackend.Port)
	} else {
		if err := mp.connPoolConfig.ResolvePgPassword(); err != nil {
			return fmt.Errorf("resolve admin password: %w", err)
		}
		cipherKey, err = mp.resolvePgBackRestCipherKeys()
		if err != nil {
			return fmt.Errorf("resolve backup cipher keys: %w", err)
		}
		if os.Getenv(constants.PgDataDirEnvVar) == "" {
			return errors.New("PGDATA environment variable is required")
		}
		adopted, err = mp.adoptPgctldValues(startCtx, logger)
		if err != nil {
			return err
		}
		multipooler.PortMap["postgres"] = int32(adopted.pgPort)
		multipooler.PortMap["pgbackrest"] = int32(adopted.pgBackRestPort)
		multipooler.PoolerDir = adopted.poolerDir
		multipooler.PgDataDir = os.Getenv(constants.PgDataDirEnvVar)
	}

	// Resolve the postgres socket path: an unset --socket-file derives it from
	// pooler-dir + pg-port (the same formula pgctld uses to configure
	// unix_socket_directories), so co-located deployments need not repeat it.
	// An unmanaged pooler always dials TCP.
	socketFilePath := ""
	if !unmanaged {
		socketFilePath = resolveSocketFilePath(mp.socketFilePath.Get(), mp.flagExplicitlySet("socket-file"), adopted.poolerDir, adopted.pgPort)
		if socketFilePath != mp.socketFilePath.Get() {
			logger.InfoContext(startCtx, "derived postgres socket file from pooler-dir and pg-port", "socket_file", socketFilePath)
		}
	}
	mp.resolvedSocketFilePath = socketFilePath

	// Validate libpq-style sslmode + sslrootcert before any pool opens. A typo
	// or missing CA bundle should fail startup rather than silently downgrading
	// the multipooler → postgres dials to plaintext.
	pgHost := ""
	switch {
	case externalBackend != nil:
		pgHost = externalBackend.Host
	case socketFilePath == "":
		pgHost = mp.senv.GetHostname()
	}
	if err := mp.connPoolConfig.ValidatePGSSL(pgHost); err != nil {
		return err
	}

	if err := requireUnchangedManagement(startCtx, mp.ts, multipooler.Id, mode, logger); err != nil {
		return err
	}

	minAttempts := mp.postgresUnrecoverableMinAttempts.Get()
	if err := validateUnrecoverableMinAttempts(minAttempts); err != nil {
		return err
	}

	// An unmanaged pooler never takes part in consensus.
	consensusEnabled := mp.consensusEnabled() && !unmanaged

	// The client the pooler reads its admission fences from the catalog
	// primary with. A static leader has nothing to fence and gets none.
	var managerClient rpcclient.MultipoolerClient
	if mp.managerClientConfig != nil {
		transportCreds, err := mp.managerClientConfig.TransportCredentials(logger)
		if err != nil {
			return fmt.Errorf("failed to configure multipooler TLS: %w", err)
		}
		managerClient = rpcclient.NewMultipoolerClient(managerClientConnections, transportCreds)
	}

	logger.InfoContext(startCtx, "initializing MultipoolerManager")
	poolerManager, err := manager.NewMultipoolerManager(logger, multipooler, &manager.Config{
		SocketFilePath:                  socketFilePath,
		TopoClient:                      mp.ts,
		HeartbeatIntervalMs:             mp.heartbeatIntervalMs.Get(),
		HealthStreamStalenessTimeout:    mp.healthStreamStalenessTimeout.Get(),
		StandbyStuckDivergenceThreshold: mp.standbyStuckDivergenceThreshold.Get(),
		MigrationTargetAdvertiseHost:    mp.migrationTargetAdvertiseHost.Get(),
		MigrationTargetAdvertisePort:    mp.migrationTargetAdvertisePort.Get(),
		ReplicationStatsPollIntervalMs:  mp.replicationStatsPollIntervalMs.Get(),
		SchemaTokenInterval:             mp.schemaTokenInterval.Get(),
		PgctldAddr:                      mp.pgctldAddr.Get(),
		ConsensusEnabled:                consensusEnabled,
		ConnPoolConfig:                  mp.connPoolConfig,
		WALCommandWrappers:              mp.walCommandWrappers.Get(),
		BackendVpidTrackingEnabled:      mp.backendVpidTrackingEnabled.Get() && !unmanaged,
		SlotBasedReplicationEnabled:     mp.slotBasedReplicationEnabled.Get,
		// pgBackRest TLS certificate paths for connecting to primary's pgBackRest server
		PgBackRestCertFile: adopted.pgBackRestCertFile,
		PgBackRestKeyFile:  adopted.pgBackRestKeyFile,
		PgBackRestCAFile:   adopted.pgBackRestCAFile,
		BackupCipherKeys:   cipherKey,

		PostgresUnrecoverableTimeout:     mp.postgresUnrecoverableTimeout.Get(),
		PostgresUnrecoverableMinAttempts: minAttempts,

		StaticLeader: mp.staticLeader,

		ExternalBackend: externalBackend,
		ManagerClient:   managerClient,
	})
	if err != nil {
		return fmt.Errorf("failed to create multipooler: %w", err)
	}

	// Start the MultipoolerManager
	poolerManager.Start(mp.senv)
	// Launch the background backup-health poller (service-level concern, kept
	// out of manager.Start so RPC unit tests don't run background DB queries).
	poolerManager.StartBackupHealth()
	// Launch the tablegroup completion loop on the catalog shard, a
	// service-level concern for the same reason.
	poolerManager.StartTableGroupOperations()
	grpcmanagerservice.RegisterPoolerManagerServices(mp.senv, mp.grpcServer)
	// An unmanaged pooler registers no consensus RPCs: consensusEnabled is false for it, and
	// the service answers Unimplemented.
	if consensusEnabled {
		grpcconsensusservice.RegisterConsensusServices(mp.senv, mp.grpcServer)
	}
	if mp.queryGrpcServer != nil {
		grpcpoolerservice.RegisterPoolerServices(mp.senv, mp.queryGrpcServer)
	}
	localpoolerservice.RegisterPoolerServices(mp.localServer)
	grpcmigrationservice.RegisterMigrationServices(mp.senv, mp.grpcServer)

	mp.senv.HTTPHandleFunc(mp.statusPath, mp.handleIndex)

	// Register /ready probe: ready iff this pooler's own gRPC control plane is
	// accepting connections. Postgres health is intentionally excluded — a
	// pooler whose postgres is down must stay reachable (control RPCs, health
	// stream) and must NOT be pulled from Service endpoints / DNS, so readiness
	// reflects only whether the gRPC server is serving. Postgres liveness is
	// signalled out-of-band via the health stream, not this probe.
	grpcSocketPath := mp.grpcServer.SocketFile()
	grpcBindAddress := mp.grpcServer.BindAddress()
	grpcPort := mp.grpcServer.Port()
	mp.senv.RegisterReadyCheck(func() error {
		if !grpcAccepting(grpcSocketPath, grpcBindAddress, grpcPort) {
			return errors.New("grpc not accepting")
		}
		return nil
	})

	// Kick off the pooler's topology lifecycle once the server serves.
	// Initial registration (with retry + alarm), the eventually-consistent
	// publisher, and the shutdown unregister on close all live behind
	// StartTopoRegistration / StopTopoRegistration on the manager.
	//
	// Registration waits for the gRPC server to serve, which servenv does after the
	// run hooks: a pooler in the topology is found, and dialed at once, and a dial that
	// finds the port closed backs off for seconds. A pooler that shuts down before it
	// serves never registered, and StopTopoRegistration then has nothing to undo.
	mp.poolerManager = poolerManager
	if !mp.sequencedShutdown {
		mp.senv.OnTermSync(mp.GracefulShutdown)
	}
	mp.senv.OnServing(func() {
		poolerManager.StartTopoRegistration(func(s string) {
			mp.serverStatus.mu.Lock()
			defer mp.serverStatus.mu.Unlock()
			mp.serverStatus.InitError = s
		})
	})

	mp.senv.OnClose(func() {
		// Detach from startCtx so a cancelled startup ctx doesn't block
		// the shutdown write, while preserving any trace/telemetry
		// values. Bounded by onCloseTimeout (senv flag, defaults short)
		// implicitly — senv enforces it on the OnClose hook duration.
		ctx, cancel := context.WithTimeout(ctxutil.Detach(startCtx), 10*time.Second)
		defer cancel()
		mp.Shutdown(ctx)
	})
	return nil
}

// GracefulShutdown stops serving and stops PostgreSQL: the local query service
// refuses new calls and waits for running ones, then the manager drains the
// pools and stops PostgreSQL. It runs on SIGTERM, as an OnTermSync hook unless
// main runs it itself (ProcessResources.SequencedShutdown), once what calls
// the pooler has stopped.
func (mp *Multipooler) GracefulShutdown() {
	mp.localServer.Stop()
	mp.poolerManager.Shutdown()
}

// LocalPoolerService returns the pooler for callers in this process, such as
// minigres's gateway: its query service, credential lookup and health, the
// same code the gRPC service uses, called directly. Calls are refused as
// unavailable before the pooler registers its services and once shutdown
// begins.
func (mp *Multipooler) LocalPoolerService() queryservice.Pooler {
	return mp.localServer
}

// Database returns the configured database name.
func (mp *Multipooler) Database() string {
	return mp.database.Get()
}

// Record returns a copy of the multipooler's topology record, without the
// topology. Requires Init.
func (mp *Multipooler) Record() *clustermetadatapb.Multipooler {
	if mp.poolerManager == nil {
		panic("multipooler: Record called before Init")
	}
	return mp.poolerManager.PoolerRecord()
}

// ServiceIdentity returns the identity the multipooler reports when it
// initializes its own servenv. ServiceInstanceID is the configured service ID
// and may be empty. A caller that owns a shared servenv (see WithServEnv) can
// use it to initialize that servenv with the pooler's cell and shard.
func (mp *Multipooler) ServiceIdentity() servenv.ServiceIdentity {
	return servenv.ServiceIdentity{
		ServiceName:       constants.ServiceMultipooler,
		ServiceInstanceID: mp.serviceID.Get(),
		Cell:              mp.cell.Get(),
		Shard:             mp.shard.Get(),
		Database:          mp.database.Get(),
		TableGroup:        mp.tableGroup.Get(),
	}
}

func (mp *Multipooler) RunDefault() error {
	return mp.senv.RunDefault(mp.grpcServer)
}

func (mp *Multipooler) Shutdown(ctx context.Context) {
	mp.senv.GetLogger().InfoContext(ctx, "multipooler shutting down")
	if mp.poolerManager != nil {
		mp.poolerManager.StopTopoRegistration(ctx)
	}
}

// flagExplicitlySet reports whether the named flag was explicitly configured:
// set on the command line, even to its default or an empty value
// (pflag.Flag.Changed), or present as a key in the loaded config file
// (Registry.InStaticConfig) — distinctions viperutil's Get cannot make. The
// flag name must equal the value's viper key, behind the registry's prefix
// if any, for the config-file check to apply. False when RegisterFlags has not run (e.g. minimal test setups) and
// no config file mentions the key.
func (mp *Multipooler) flagExplicitlySet(name string) bool {
	if mp.flagSet != nil {
		if f := mp.flagSet.Lookup(name); f != nil && f.Changed {
			return true
		}
	}
	// A config file writing e.g. `socket-file: ""` is as deliberate as
	// --socket-file='' and must equally force the TCP path.
	return mp.reg != nil && mp.reg.InStaticConfig(mp.reg.Key(name))
}

// resolveSocketFilePath returns the postgres socket path the pooler should
// dial. An explicitly set --socket-file wins, including one explicitly set to
// empty, which forces a TCP dial. When the flag is untouched and a pooler
// directory is configured, the path is derived from pooler-dir + pg-port —
// the same formula pgctld uses for unix_socket_directories, so the two can
// never disagree. With neither, empty is returned and the pooler dials TCP.
func resolveSocketFilePath(configured string, explicitlySet bool, poolerDir string, pgPort int) string {
	if configured != "" || explicitlySet || poolerDir == "" {
		return configured
	}
	return constants.PostgresSocketFilePath(poolerDir, pgPort)
}

// pgctldAdoptTimeout bounds how long Init waits for pgctld's Status when at
// least one adoptable value was not explicitly configured. pgctld is
// colocated and normally up within seconds. Init runs before the servenv
// HTTP server binds, so during this window liveness probes get no answer;
// the timeout must stay comfortably below a default kubelet kill
// (initialDelay 10s + 3x10s failures = ~40s) so a clear error — not a probe
// kill — is what lands in the logs when pgctld never comes up.
const pgctldAdoptTimeout = 30 * time.Second

// adoptedPgctldValues are the settings pgctld owns that the multipooler
// adopts from its Status RPC instead of redeclaring: the postgres port and
// pooler directory (pgctld is the process that applies both), and the
// pgBackRest port and TLS material paths (pgctld serves that endpoint).
type adoptedPgctldValues struct {
	pgPort             int
	poolerDir          string
	pgBackRestPort     int
	pgBackRestCertFile string
	pgBackRestKeyFile  string
	pgBackRestCAFile   string
}

// flagValues returns the flag-configured values, used both as the
// no-adoption-needed fast path and as the per-value explicit override.
func (mp *Multipooler) flagValues() adoptedPgctldValues {
	return adoptedPgctldValues{
		pgPort:             mp.pgPort.Get(),
		poolerDir:          mp.poolerDir.Get(),
		pgBackRestPort:     mp.pgBackRestPort.Get(),
		pgBackRestCertFile: mp.pgBackRestCertFile.Get(),
		pgBackRestKeyFile:  mp.pgBackRestKeyFile.Get(),
		pgBackRestCAFile:   mp.pgBackRestCAFile.Get(),
	}
}

// resolveAdoptedValues merges the flag-configured values with a pgctld
// StatusResponse: an explicitly configured flag wins; otherwise the Status
// value is adopted when pgctld reports one, and the flag default is kept when
// it does not (e.g. pgBackRest not configured on pgctld).
func resolveAdoptedValues(flags adoptedPgctldValues, explicit map[string]bool, status *pgctldpb.StatusResponse) adoptedPgctldValues {
	out := flags
	if !explicit["pg-port"] && status.GetPort() > 0 {
		out.pgPort = int(status.GetPort())
	}
	if !explicit["pooler-dir"] && status.GetPoolerDir() != "" {
		out.poolerDir = status.GetPoolerDir()
	}
	if !explicit["pgbackrest-port"] && status.GetPgbackrestPort() > 0 {
		out.pgBackRestPort = int(status.GetPgbackrestPort())
	}
	if certDir := status.GetPgbackrestCertDir(); certDir != "" {
		certFile, keyFile, caFile := constants.PgBackRestCertFiles(certDir)
		if !explicit["pgbackrest-cert-file"] {
			out.pgBackRestCertFile = certFile
		}
		if !explicit["pgbackrest-key-file"] {
			out.pgBackRestKeyFile = keyFile
		}
		if !explicit["pgbackrest-ca-file"] {
			out.pgBackRestCAFile = caFile
		}
	}
	return out
}

// adoptPgctldValues resolves the pgctld-owned settings. When every adoptable
// flag is explicitly configured the flag values are returned without dialing
// pgctld. Otherwise pgctld's Status is polled (it answers regardless of
// postgres state, including before initdb) until pgctldAdoptTimeout.
//
// On timeout the outcome depends on what needed adopting. pg-port and
// pooler-dir are identity: their defaults match no particular deployment, so
// proceeding without them would be a silent misconfiguration — Init fails
// with a clear error. The pgBackRest values have workable defaults and the
// manager explicitly supports running with pgctld unavailable (degraded, so
// multiorch keeps visibility), so a pgBackRest-only adoption falls back to
// the flag values with a warning instead of refusing to start.
func (mp *Multipooler) adoptPgctldValues(ctx context.Context, logger *slog.Logger) (adoptedPgctldValues, error) {
	requiredFlags, optionalFlags := pgctldRequiredFlags, pgctldOptionalFlags
	explicit := make(map[string]bool, len(requiredFlags)+len(optionalFlags))
	allExplicit, requiredExplicit := true, true
	for _, name := range requiredFlags {
		explicit[name] = mp.flagExplicitlySet(name)
		allExplicit = allExplicit && explicit[name]
		requiredExplicit = requiredExplicit && explicit[name]
	}
	for _, name := range optionalFlags {
		explicit[name] = mp.flagExplicitlySet(name)
		allExplicit = allExplicit && explicit[name]
	}
	if allExplicit {
		return mp.flagValues(), nil
	}

	addr := mp.pgctldAddr.Get()
	conn, err := grpccommon.NewClient(addr, grpccommon.WithDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())))
	if err != nil {
		return adoptedPgctldValues{}, fmt.Errorf("adopt config from pgctld: create client for %s: %w", addr, err)
	}
	defer conn.Close()
	client := pgctldpb.NewPgCtldClient(conn)

	deadlineCtx, cancel := context.WithTimeout(ctx, pgctldAdoptTimeout)
	defer cancel()
	var status *pgctldpb.StatusResponse
	for {
		status, err = client.Status(deadlineCtx, &pgctldpb.StatusRequest{})
		if err == nil {
			break
		}
		select {
		case <-deadlineCtx.Done():
			if !requiredExplicit {
				return adoptedPgctldValues{}, fmt.Errorf("adopt config from pgctld at %s: %w (set --pg-port and --pooler-dir explicitly to start without pgctld); last error: %w", addr, context.Cause(deadlineCtx), err)
			}
			logger.WarnContext(ctx, "pgctld unreachable; keeping flag values for pgBackRest settings and starting degraded",
				"pgctld_addr", addr, "error", err)
			return mp.flagValues(), nil
		case <-time.After(500 * time.Millisecond):
		}
	}

	adopted := resolveAdoptedValues(mp.flagValues(), explicit, status)
	if !explicit["pooler-dir"] && status.GetPoolerDir() == "" {
		// Every pgctld that has the pooler_dir Status field reports it
		// (non-empty is constructor-enforced), so an empty value means an
		// older pgctld. This must fail, not warn: the pooler directory
		// anchors durable per-instance state — consensus promise files,
		// backup configuration, recovery sentinels — and an empty value
		// makes those paths resolve relative to the working directory,
		// which co-located poolers share, so instances would overwrite each
		// other's durable consensus terms. Rolling upgrades are unaffected:
		// a manifest written for the older pooler necessarily passes
		// --pooler-dir explicitly (that pooler required it), so adoption is
		// never triggered until the flag is deliberately removed — which
		// must wait until pgctld is upgraded.
		return adoptedPgctldValues{}, fmt.Errorf("pgctld at %s did not report pooler_dir (older pgctld?); upgrade pgctld before removing --pooler-dir, or set --pooler-dir explicitly", addr)
	}
	logger.InfoContext(ctx, "adopted configuration from pgctld",
		"pgctld_addr", addr,
		"pg_port", adopted.pgPort,
		"pooler_dir", adopted.poolerDir,
		"pgbackrest_port", adopted.pgBackRestPort,
	)
	return adopted, nil
}
