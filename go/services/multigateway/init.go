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

// multigateway is the top-level proxy that masquerades as a PostgreSQL server,
// handling client connections and routing queries to multipooler instances.

// Package multigateway provides multigateway functionality.
package multigateway

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/pgprotocol/pid"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/queryservice"
	"github.com/multigres/multigres/go/common/rpcclient"
	"github.com/multigres/multigres/go/common/servenv"
	"github.com/multigres/multigres/go/common/servenv/toporeg"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	querypb "github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/auth"
	"github.com/multigres/multigres/go/services/multigateway/buffer"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/executor"
	"github.com/multigres/multigres/go/services/multigateway/handler"
	"github.com/multigres/multigres/go/services/multigateway/handler/queryregistry"
	"github.com/multigres/multigres/go/services/multigateway/poolergateway"
	"github.com/multigres/multigres/go/services/multigateway/scatterconn"
	"github.com/multigres/multigres/go/services/multigateway/schemacache"
	"github.com/multigres/multigres/go/services/multigateway/shardingcatalogcache"
	"github.com/multigres/multigres/go/tools/ctxutil"
	"github.com/multigres/multigres/go/tools/telemetry"
	"github.com/multigres/multigres/go/tools/viperutil"
)

type Multigateway struct {
	cell viperutil.Value[string]
	// serviceID string
	serviceID viperutil.Value[string]
	// pgPort is the PostgreSQL protocol listen port
	pgPort viperutil.Value[int]
	// pgBindAddress is the address to bind the PostgreSQL listener to
	pgBindAddress viperutil.Value[string]
	// pgTLSCertFile is the path to the TLS certificate file for PostgreSQL SSL connections.
	pgTLSCertFile viperutil.Value[string]
	// pgTLSKeyFile is the path to the TLS private key file for PostgreSQL SSL connections.
	pgTLSKeyFile        viperutil.Value[string]
	pgTrustedProxyCIDRs viperutil.Value[[]string]
	pgTLSOffload        viperutil.Value[bool]
	// pgRequireSSL rejects plaintext client connections; requires cert + key.
	pgRequireSSL viperutil.Value[bool]
	// slotBasedReplicationEnabled gates admitting non-temporary logical failover
	// slots in the replication preamble (default off, dynamic/reloadable).
	slotBasedReplicationEnabled viperutil.Value[bool]
	// keepTransactionOnGatewayRejection, when enabled, leaves an open explicit
	// transaction in-block after a gateway policy rejection (feature_not_supported)
	// instead of aborting it. Off by default so clients see PostgreSQL's contract
	// (any wire error aborts the transaction); opt-in for pg_regress and associated
	// suites (default off, dynamic/reloadable).
	keepTransactionOnGatewayRejection viperutil.Value[bool]
	// clusterViewsEnabled serves multigres.multigateways and
	// multigres.multipoolers from this gateway. Off by default: the names are
	// then ordinary unknown relations to the backend.
	clusterViewsEnabled viperutil.Value[bool]
	// tableGroupDDLEnabled executes CREATE and DROP TABLEGROUP. Off by
	// default: only a cluster whose provisioner creates tablegroups from the
	// catalog can complete them, so elsewhere the statements are rejected.
	// nil with a single pooler, which has no shards to add.
	tableGroupDDLEnabled viperutil.Value[bool]
	// shardingCatalogPollInterval is the backstop poll of each database's
	// sharding catalog snapshot. nil with a single pooler, which has no
	// catalog to follow.
	shardingCatalogPollInterval viperutil.Value[time.Duration]
	// schemaCatalogEnabled loads and follows the user schema of every
	// tablegroup (schemacache). Off by default: nothing reads the schemas
	// yet.
	// nil with a single pooler, whose manager service the gateway cannot
	// call.
	schemaCatalogEnabled viperutil.Value[bool]
	// schemaCatalog caches each database's sharding catalog snapshot, in the
	// sharding catalog cache it owns, and, with schemaCatalogEnabled, each
	// tablegroup's user relations. nil with a single pooler.
	schemaCatalog *schemacache.Cache
	// poolerGateway manages connections to poolers and owns the lifecycle
	// of the underlying pooler cache (topology watch + per-pooler health
	// streams + per-pooler connection riders).
	poolerGateway *poolergateway.PoolerGateway
	// grpcServer is the grpc server
	grpcServer *servenv.GrpcServer
	// pgListener is the PostgreSQL protocol listener
	pgListener *server.Listener
	// pgHandler is the PostgreSQL protocol handler
	pgHandler *handler.MultigatewayHandler
	// replicaConfig holds the replica-reads settings; nil with a single pooler.
	replicaConfig *replicaConfig
	// pgReplicaListener is the optional replica-reads listener
	pgReplicaListener *server.Listener
	// cancelManager handles cross-gateway query cancellation
	cancelManager *CancelManager
	// scatterConn coordinates query execution across poolers
	scatterConn *scatterconn.ScatterConn
	// executor handles query execution and routing
	executor *executor.Executor
	// buffer holds requests during PRIMARY failovers
	buffer *buffer.Buffer
	// bufferConfig holds buffer configuration; nil with a single pooler.
	bufferConfig *buffer.Config
	// statementTimeout is the default statement execution timeout
	statementTimeout viperutil.Value[time.Duration]
	// authenticationTimeout bounds the PG startup phase (SSL handshake,
	// StartupMessage, SCRAM exchange). Equivalent to PostgreSQL's
	// authentication_timeout GUC.
	authenticationTimeout viperutil.Value[time.Duration]
	// planCacheMemory is the maximum memory (bytes) for the plan cache (0 disables)
	planCacheMemory viperutil.Value[int]
	// queryMetricsMemory is the maximum memory (bytes) for per-query-shape metrics
	// tracking (0 disables fingerprint labeling and the registry RPCs).
	queryMetricsMemory viperutil.Value[int]
	// queryMetricsSQLMaxBytes is the maximum bytes of representative normalized
	// SQL stored per tracked fingerprint.
	queryMetricsSQLMaxBytes viperutil.Value[int]
	// queryLogSampleRate is the 1/N sampling rate for normal-path query logs.
	queryLogSampleRate viperutil.Value[uint64]
	// queryRegistry tracks per-fingerprint query statistics; shared across
	// primary and replica handlers so metrics aggregate to the same bucket.
	queryRegistry *queryregistry.Registry
	// senv is the serving environment
	senv *servenv.ServEnv
	// reg is the viper registry backing senv's config, kept directly so
	// CobraPreRunE can subscribe its own reload notification (see
	// viperutil.NotifyConfigReload) before senv's LoadConfig starts
	// watching it — NotifyConfigReload panics if called any later.
	reg *viperutil.Registry
	// configReloaded is subscribed to config-reload notifications in
	// CobraPreRunE (before mg.executor exists) but only consumed starting in
	// Init, once mg.executor is safely assigned — see CobraPreRunE's doc
	// comment for why the consumer can't start any earlier.
	configReloaded chan struct{}
	// connConfig holds RPC client configuration (TLS, etc.) for multipooler
	// connections and cancel forwarding; nil with a single pooler.
	connConfig *rpcclient.ConnConfig
	// ts is set from Init's ts argument. Owned by whoever constructed this
	// Multigateway (cmd/multigateway standalone, or cmd/minigres sharing it
	// with a multipooler): they open it and close it, never Shutdown.
	ts topoclient.Store
	// gatewayID is this gateway's topology ID, set once its record is built
	// in Init. multigres.multigateways uses it to flag the serving gateway.
	gatewayID    *clustermetadatapb.ID
	tr           *toporeg.TopoReg
	serverStatus Status
	// prefixLost is set when a re-assertion finds this gateway's PID
	// prefix claim held by another gateway (possible only after the claim
	// expired during a topology outage). A live gateway cannot safely
	// renumber, so the loss is fatal: it fails the readiness check (to
	// drain new connections) and triggers shutdownOnPrefixLoss.
	prefixLost atomic.Bool
	// leaderServed is set the first time a pooler's health stream reports
	// it is the leader, PRIMARY and SERVING: from then on writes can be
	// routed. See LeaderServed.
	leaderServed atomic.Bool
	// shutdownOnPrefixLoss initiates the gateway's graceful shutdown when
	// its PID prefix claim is lost; the supervisor then restarts the
	// process, which claims a fresh prefix. A field so tests can observe
	// the trigger instead of terminating the test process.
	shutdownOnPrefixLoss func()
	// shutdownCtx is cancelled during Shutdown to propagate cancellation
	// to all long-running goroutines (health streams, discovery, etc.)
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc

	// statusPath is where the status page is served, given by main: "/" when
	// the multigateway owns the process, under its service name when it
	// shares the HTTP server with other components.
	statusPath string

	// localPooler, when set, is the only pooler the multigateway uses (see
	// poolergateway.LocalPooler). nil in Multigres.
	localPooler *poolergateway.LocalPooler

	// sequencedShutdown is ProcessResources.SequencedShutdown: main calls
	// Shutdown itself instead of the multigateway registering it.
	sequencedShutdown bool
}

// singlePooler reports whether the multigateway serves the only pooler of its
// database and is the only gateway its clients reach: it has a local pooler
// (minigres).
func (mg *Multigateway) singlePooler() bool {
	return mg.localPooler != nil
}

// NewMultigateway creates a new Multigateway instance. reg is the settings
// registry the multigateway configures its own settings on; a configuration
// file or MT_* environment variable reaches a setting only through the
// registry the process loads it into, so a standalone process passes the same
// registry its servenv uses. resources are the process's shared servenv and
// gRPC server — the caller (cmd/multigateway for
// a standalone process, cmd/minigres for one shared with a multipooler) owns
// and constructs them; the multigateway never creates its own. statusPath is
// where the status page is served ("/" when the multigateway owns the
// process, under its service name when it shares the HTTP server).
// localPooler is the pooler in the same process, the only one the multigateway
// then uses (minigres); nil uses every pooler in the topology (Multigres).
// With a local pooler, what needs several poolers or gateways is off: replica
// reads, failover buffering, the multipooler gRPC TLS settings,
// cross-gateway cancel forwarding and tablegroup DDL. Their flags are not
// registered.
func NewMultigateway(reg *viperutil.Registry, resources servenv.ProcessResources, statusPath string, localPooler *poolergateway.LocalPooler) *Multigateway {
	if reg == nil {
		panic("multigateway: reg is required")
	}
	mg := &Multigateway{
		cell: viperutil.Configure(reg, "cell", viperutil.Options[string]{
			Default:  "",
			FlagName: "cell",
			Dynamic:  false,
			EnvVars:  []string{"MT_CELL"},
		}),
		serviceID: viperutil.Configure(reg, "service-id", viperutil.Options[string]{
			Default:  "",
			FlagName: "service-id",
			Dynamic:  false,
			EnvVars:  []string{"MT_SERVICE_ID"},
		}),
		pgPort: viperutil.Configure(reg, "pg-port", viperutil.Options[int]{
			Default:  5432,
			FlagName: "pg-port",
			Dynamic:  false,
			EnvVars:  []string{"MT_PG_PORT"},
		}),
		pgBindAddress: viperutil.Configure(reg, "pg-bind-address", viperutil.Options[string]{
			Default:  "0.0.0.0",
			FlagName: "pg-bind-address",
			Dynamic:  false,
			EnvVars:  []string{"MT_PG_BIND_ADDRESS"},
		}),
		statementTimeout: viperutil.Configure(reg, "statement-timeout", viperutil.Options[time.Duration]{
			Default:  30 * time.Second,
			FlagName: "statement-timeout",
			Dynamic:  false,
			EnvVars:  []string{"MT_STATEMENT_TIMEOUT"},
		}),
		authenticationTimeout: viperutil.Configure(reg, "authentication-timeout", viperutil.Options[time.Duration]{
			Default:  60 * time.Second,
			FlagName: "authentication-timeout",
			Dynamic:  false,
			EnvVars:  []string{"MT_AUTHENTICATION_TIMEOUT"},
		}),
		planCacheMemory: viperutil.Configure(reg, "plan-cache-memory", viperutil.Options[int]{
			Default:  4 * 1024 * 1024, // 4 MB
			FlagName: "plan-cache-memory",
			Dynamic:  false,
			EnvVars:  []string{"MT_PLAN_CACHE_MEMORY"},
		}),
		queryMetricsMemory: viperutil.Configure(reg, "query-metrics-memory", viperutil.Options[int]{
			Default:  8 * 1024 * 1024, // 8 MB; 0 disables per-query tracking
			FlagName: "query-metrics-memory",
			Dynamic:  false,
			EnvVars:  []string{"MT_QUERY_METRICS_MEMORY"},
		}),
		queryMetricsSQLMaxBytes: viperutil.Configure(reg, "query-metrics-sql-max-bytes", viperutil.Options[int]{
			Default:  4096,
			FlagName: "query-metrics-sql-max-bytes",
			Dynamic:  false,
			EnvVars:  []string{"MT_QUERY_METRICS_SQL_MAX_BYTES"},
		}),
		queryLogSampleRate: viperutil.Configure(reg, "query-log-sample-rate", viperutil.Options[uint64]{
			Default:  0,
			FlagName: "query-log-sample-rate",
			Dynamic:  false,
			EnvVars:  []string{"MT_QUERY_LOG_SAMPLE_RATE"},
		}),
		pgTrustedProxyCIDRs: viperutil.Configure(reg, "pg-trusted-proxy-cidrs", viperutil.Options[[]string]{
			Default: []string{}, FlagName: "pg-trusted-proxy-cidrs", Dynamic: false,
			EnvVars: []string{"MT_PG_TRUSTED_PROXY_CIDRS"},
		}),
		pgTLSOffload: viperutil.Configure(reg, "pg-tls-offload", viperutil.Options[bool]{
			Default: false, FlagName: "pg-tls-offload", Dynamic: false,
			EnvVars: []string{"MT_PG_TLS_OFFLOAD"},
		}),
		pgTLSCertFile: viperutil.Configure(reg, "pg-tls-cert-file", viperutil.Options[string]{
			Default:  "",
			FlagName: "pg-tls-cert-file",
			Dynamic:  false,
			EnvVars:  []string{"MT_PG_TLS_CERT_FILE"},
		}),
		pgTLSKeyFile: viperutil.Configure(reg, "pg-tls-key-file", viperutil.Options[string]{
			Default:  "",
			FlagName: "pg-tls-key-file",
			Dynamic:  false,
			EnvVars:  []string{"MT_PG_TLS_KEY_FILE"},
		}),
		pgRequireSSL: viperutil.Configure(reg, "pg-require-ssl", viperutil.Options[bool]{
			Default:  false,
			FlagName: "pg-require-ssl",
			Dynamic:  false,
			EnvVars:  []string{"MT_PG_REQUIRE_SSL"},
		}),
		slotBasedReplicationEnabled: viperutil.Configure(reg, "enable-slot-based-replication", viperutil.Options[bool]{
			Default:  false,
			FlagName: "enable-slot-based-replication",
			Dynamic:  true,
			EnvVars:  []string{"MT_ENABLE_SLOT_BASED_REPLICATION"},
		}),
		keepTransactionOnGatewayRejection: viperutil.Configure(reg, "keep-transaction-on-gateway-rejection", viperutil.Options[bool]{
			Default:  false,
			FlagName: "keep-transaction-on-gateway-rejection",
			Dynamic:  true,
			EnvVars:  []string{"MT_KEEP_TRANSACTION_ON_GATEWAY_REJECTION"},
		}),
		clusterViewsEnabled: viperutil.Configure(reg, "enable-cluster-views", viperutil.Options[bool]{
			Default:  false,
			FlagName: "enable-cluster-views",
			Dynamic:  false,
			EnvVars:  []string{"MT_ENABLE_CLUSTER_VIEWS"},
		}),
		reg: reg,
		serverStatus: Status{
			Title: "Multigateway",
			Links: []Link{
				{"Config", "Server configuration details", "/config"},
				{"Live", "URL for liveness check", "/live"},
				{"Ready", "URL for readiness check", "/ready"},
			},
		},
	}
	if err := resources.Validate(); err != nil {
		panic(fmt.Sprintf("multigateway: invalid ProcessResources: %v", err))
	}
	mg.senv = resources.ServEnv
	mg.grpcServer = resources.GrpcServer
	mg.sequencedShutdown = resources.SequencedShutdown
	mg.statusPath = statusPath
	mg.localPooler = localPooler
	// Settings are not even created with a single pooler, so their environment
	// variables cannot turn the features on.
	if !mg.singlePooler() {
		mg.replicaConfig = newReplicaConfig(reg)
		mg.bufferConfig = buffer.NewConfig(reg)
		mg.connConfig = rpcclient.NewConnConfig(reg)
		mg.tableGroupDDLEnabled = viperutil.Configure(reg, "enable-tablegroup-ddl", viperutil.Options[bool]{
			Default:  false,
			FlagName: "enable-tablegroup-ddl",
			Dynamic:  false,
			EnvVars:  []string{"MT_ENABLE_TABLEGROUP_DDL"},
		})
		mg.shardingCatalogPollInterval = viperutil.Configure(reg, "sharding-catalog-poll-interval", viperutil.Options[time.Duration]{
			Default:  10 * time.Second,
			FlagName: "sharding-catalog-poll-interval",
			Dynamic:  false,
			EnvVars:  []string{"MT_SHARDING_CATALOG_POLL_INTERVAL"},
		})
		mg.schemaCatalogEnabled = viperutil.Configure(reg, "enable-schema-catalog", viperutil.Options[bool]{
			Default:  false,
			FlagName: "enable-schema-catalog",
			Dynamic:  false,
			EnvVars:  []string{"MT_ENABLE_SCHEMA_CATALOG"},
		})
	}
	mg.shutdownOnPrefixLoss = func() { mg.senv.InitiateShutdown() }

	return mg
}

// SchemaCatalog returns what the planner asks about user relations (their
// schema, and where the sharding catalog places them), or nil with a single
// pooler. Without --enable-schema-catalog it holds no relations. Nothing on
// the query path reads it yet.
func (mg *Multigateway) SchemaCatalog() schemacache.SchemaInformation {
	if mg.schemaCatalog == nil {
		return nil
	}
	return mg.schemaCatalog
}

// Executor returns the query executor for this multigateway.
func (mg *Multigateway) Executor() *executor.Executor {
	return mg.executor
}

// LeaderServed reports whether the gateway has seen a leader pooler serving
// at least once since it started, so it has been able to route queries. It
// stays true if the leader later stops serving.
func (mg *Multigateway) LeaderServed() bool {
	return mg.leaderServed.Load()
}

// ServiceIdentity returns the identity the multigateway reports when main
// initializes the process's servenv.
func (mg *Multigateway) ServiceIdentity() servenv.ServiceIdentity {
	return servenv.ServiceIdentity{
		ServiceName:       constants.ServiceMultigateway,
		ServiceInstanceID: mg.serviceID.Get(),
		Cell:              mg.cell.Get(),
	}
}

// ServEnv returns the serving environment for this multigateway.
func (mg *Multigateway) ServEnv() *servenv.ServEnv {
	return mg.senv
}

func (mg *Multigateway) RegisterFlags(fs *pflag.FlagSet) {
	fs.String("cell", mg.cell.Default(), "cell to use")
	fs.String("service-id", mg.serviceID.Default(), "optional service ID (if empty, a random ID will be generated)")
	fs.Int("pg-port", mg.pgPort.Default(), "PostgreSQL protocol listen port")
	fs.String("pg-bind-address", mg.pgBindAddress.Default(), "address to bind the PostgreSQL listener to")
	fs.Duration("statement-timeout", mg.statementTimeout.Default(), "Default statement execution timeout. 0 disables.")
	fs.Duration("authentication-timeout", mg.authenticationTimeout.Default(), "Maximum time allowed to complete client authentication (SSL handshake, startup message, SCRAM). Negative disables; 0 uses the protocol default of 60s.")
	fs.StringSlice("pg-trusted-proxy-cidrs", mg.pgTrustedProxyCIDRs.Default(), "optional proxy CIDR restriction for PostgreSQL PROXY v2 headers; empty trusts any TCP peer")
	fs.Bool("pg-tls-offload", mg.pgTLSOffload.Default(), "accept TLS without ALPN after a trusted PROXY v2 address header. Requires TLS; proxy CIDRs are optional.")
	fs.String("pg-tls-cert-file", mg.pgTLSCertFile.Default(), "path to TLS certificate file for PostgreSQL SSL connections")
	fs.String("pg-tls-key-file", mg.pgTLSKeyFile.Default(), "path to TLS private key file for PostgreSQL SSL connections")
	fs.Bool("pg-require-ssl", mg.pgRequireSSL.Default(), "require TLS for all client PostgreSQL connections; multigateway fails to start if no cert/key is configured. CancelRequest still permitted over plaintext.")
	fs.Bool("enable-slot-based-replication", mg.slotBasedReplicationEnabled.Default(), "admit non-temporary logical replication slots registered for failover (slot-based replication). Default off.")
	fs.Bool("keep-transaction-on-gateway-rejection", mg.keepTransactionOnGatewayRejection.Default(), "leave an open explicit transaction in-block after a gateway policy rejection (feature_not_supported) instead of aborting it. Off by default so clients see PostgreSQL's contract that any wire error aborts the transaction; intended for pg_regress and compatibility test suites.")
	fs.Bool("enable-cluster-views", mg.clusterViewsEnabled.Default(), "serve the read-only cluster views multigres.multigateways and multigres.multipoolers from this gateway. Default off; a reference to either name is then an unknown relation to the backend.")
	fs.Int("plan-cache-memory", mg.planCacheMemory.Default(), "maximum memory in bytes for the query plan cache; 0 disables caching")
	fs.Int("query-metrics-memory", mg.queryMetricsMemory.Default(), "memory budget (bytes) for per-query-shape metrics tracking; 0 disables per-query metrics and the registry RPC")
	fs.Int("query-metrics-sql-max-bytes", mg.queryMetricsSQLMaxBytes.Default(), "maximum bytes of representative normalized SQL stored per tracked fingerprint")
	fs.Uint64("query-log-sample-rate", mg.queryLogSampleRate.Default(), "1/N sampling rate for normal-path per-query logs. Normal queries log at DEBUG, so visibility also requires --log-level=debug. 0 disables sampling (level alone governs); 1 emits every query; N>1 emits every Nth.")
	viperutil.BindFlags(
		fs,
		mg.cell,
		mg.serviceID,
		mg.pgPort,
		mg.pgBindAddress,
		mg.statementTimeout,
		mg.authenticationTimeout,
		mg.pgTLSCertFile,
		mg.pgTrustedProxyCIDRs,
		mg.pgTLSOffload,
		mg.pgTLSKeyFile,
		mg.pgRequireSSL,
		mg.slotBasedReplicationEnabled,
		mg.keepTransactionOnGatewayRejection,
		mg.clusterViewsEnabled,
		mg.planCacheMemory,
		mg.queryMetricsMemory,
		mg.queryMetricsSQLMaxBytes,
		mg.queryLogSampleRate,
	)
	mg.replicaConfig.registerFlags(fs)
	if mg.tableGroupDDLEnabled != nil {
		fs.Bool("enable-tablegroup-ddl", mg.tableGroupDDLEnabled.Default(), "execute CREATE TABLEGROUP and DROP TABLEGROUP from this gateway. Enable only where a provisioner creates tablegroups from the sharding catalog (the Kubernetes operator); without one a creation can never complete. Default off; the statements are then rejected as not supported.")
		viperutil.BindFlags(fs, mg.tableGroupDDLEnabled)
	}
	if mg.shardingCatalogPollInterval != nil {
		fs.Duration("sharding-catalog-poll-interval", mg.shardingCatalogPollInterval.Default(), "how often to refetch each database's sharding catalog snapshot from the catalog primary when no newer version has been reported on its health stream. 0 disables the poll.")
		viperutil.BindFlags(fs, mg.shardingCatalogPollInterval)
	}
	if mg.schemaCatalogEnabled != nil {
		fs.Bool("enable-schema-catalog", mg.schemaCatalogEnabled.Default(), "load the user schema (relations, columns, indexes, constraints) of every tablegroup from its primary pooler and reload it when the pooler's schema token changes. Default off: nothing reads the catalog yet.")
		viperutil.BindFlags(fs, mg.schemaCatalogEnabled)
	}
	if mg.bufferConfig != nil {
		mg.bufferConfig.RegisterFlags(fs)
	}
	if mg.connConfig != nil {
		mg.connConfig.RegisterFlags(fs)
	}
}

// Init initializes the multigateway. If any services fail to start,
// or if some connections fail, it launches goroutines that retry
// until successful. ts is the process's already-open topology store (main
// opens it, after parsing flags, before calling Init).
func (mg *Multigateway) Init(ctx context.Context, ts topoclient.Store) error {
	if ts == nil {
		return errors.New("topology store is not open: main must open it before Init")
	}
	mg.ts = ts

	// main has already resolved and applied the service ID (see
	// ServiceIdentity/servenv.Init), so this is never empty here.
	serviceID := mg.serviceID.Get()
	cell := mg.cell.Get()

	logger := mg.senv.GetLogger()

	// This doesn't change
	mg.serverStatus.LocalCell = mg.cell.Get()
	mg.serverStatus.ServiceID = mg.serviceID.Get()

	// Create a service-lifetime context cancelled on shutdown.
	mg.shutdownCtx, mg.shutdownCancel = context.WithCancel(ctx)

	if mg.bufferConfig != nil {
		if err := mg.bufferConfig.Validate(); err != nil {
			return fmt.Errorf("buffer config: %w", err)
		}
		if mg.bufferConfig.Enabled.Get() {
			mg.buffer = buffer.New(mg.shutdownCtx, mg.bufferConfig, logger)
			logger.InfoContext(ctx, "failover buffering enabled")
		}
	}

	// Build transport credentials for multipooler gRPC connections. Without
	// connConfig (single pooler) they are insecure and unused: the local
	// pooler brings its own dial options.
	poolerTransportCreds, err := mg.connConfig.TransportCredentials(logger)
	if err != nil {
		return fmt.Errorf("failed to configure multipooler TLS: %w", err)
	}

	// Wire LISTEN/NOTIFY notification manager.
	// Uses a lazy client getter that resolves the primary pooler connection
	// from the load balancer at subscribe time (after pooler discovery), and
	// the gateway's leader-serving hook to reopen streams after a failover.
	notifMetrics, notifMetricsErr := poolergateway.NewNotificationMetrics()
	if notifMetricsErr != nil {
		logger.WarnContext(ctx, "failed to initialise some notification metrics", "error", notifMetricsErr)
	}
	notifMgr := poolergateway.NewNotificationManager(
		func() queryservice.Pooler {
			conn, err := mg.poolerGateway.GetConnection(&querypb.Target{
				ShardRef: &clustermetadatapb.ShardRef{
					Database:   constants.DefaultPostgresDatabase,
					TableGroup: constants.DefaultTableGroup,
					Shard:      constants.DefaultShard,
				},
				Mode: querypb.Mode_MODE_WRITABLE,
			})
			if err != nil || conn == nil {
				return nil
			}
			return conn.Pooler()
		},
		logger,
		notifMetrics,
	)

	onLeaderServing := func(sk *clustermetadatapb.ShardRef) {
		mg.leaderServed.Store(true)
		notifMgr.OnLeaderServing(sk)
	}

	// The schema catalog cache holds each database's schema with its sharding
	// catalog snapshot: the one catalog the executor reads (executor.Catalog).
	// It owns the sharding catalog cache, which follows the catalog primary's
	// health stream and fetches through the pooler gateway, which exists by
	// the time the first health update arrives, and pushes every snapshot it
	// installs to it. With --enable-schema-catalog it also follows the schema
	// tokens of primaries and loads each tablegroup's schema through the
	// pooler gateway; without it, it loads nothing. A gateway with no sharding
	// catalog (minigres) has neither.
	var onCatalogShardHealth func(string, bool, *clustermetadatapb.RuleNumber, int64)
	var onSchemaTokenHealth func(*clustermetadatapb.ShardRef, string, bool, *clustermetadatapb.RuleNumber, string)
	if mg.shardingCatalogPollInterval != nil {
		mg.schemaCatalog = schemacache.New(telemetry.WithTask(mg.shutdownCtx, "schema-catalog"), schemacache.Options{
			Logger: logger,
			Fetch: func(ctx context.Context, shard *clustermetadatapb.ShardRef) (schemacache.Fetched, error) {
				return fetchSchemaCatalog(ctx, mg.poolerGateway, shard)
			},
			ShardingFetch: func(ctx context.Context, database string, since *shardingcatalogcache.Position) (*multipoolermanagerdatapb.GetShardingCatalogResponse, error) {
				client, err := catalogPrimaryClient(mg.poolerGateway, database)
				if err != nil {
					return nil, err
				}
				req := &multipoolermanagerdatapb.GetShardingCatalogRequest{}
				if since != nil {
					req.SinceVersion = &since.RoutingVersion
					req.SinceConsensusRule = since.Rule
				}
				return client.GetShardingCatalog(ctx, req)
			},
			ShardingPollInterval: mg.shardingCatalogPollInterval.Get(),
		})
		onCatalogShardHealth = mg.schemaCatalog.Sharding().ObserveCatalogShard
		if mg.schemaCatalogEnabled != nil && mg.schemaCatalogEnabled.Get() {
			onSchemaTokenHealth = mg.schemaCatalog.Observe
			logger.InfoContext(ctx, "schema catalog loading enabled")
		}
	}

	mg.poolerGateway = poolergateway.NewPoolerGateway(poolergateway.PoolerGatewayOpts{
		OnLeaderServing:      onLeaderServing,
		OnCatalogShardHealth: onCatalogShardHealth,
		OnSchemaTokenHealth:  onSchemaTokenHealth,
		Ctx:                  mg.shutdownCtx,
		Source:               mg.ts,
		LocalCell:            mg.cell.Get(),
		Logger:               logger,
		DialOpt:              poolerTransportCreds,
		LocalPooler:          mg.localPooler,
		Buffer:               mg.buffer,
		LowLag:               mg.replicaConfig.LowLag(),
		HighTolerance:        mg.replicaConfig.HighTolerance(),
	})
	logger.InfoContext(ctx, "pooler cache started", "local_cell", mg.cell.Get())

	// Initialize ScatterConn for query coordination
	mg.scatterConn = scatterconn.NewScatterConn(mg.poolerGateway, logger)

	// Initialize the executor for query routing
	// Pass ScatterConn as the IExecute implementation
	mg.executor = executor.NewExecutor(mg.scatterConn, logger, mg.planCacheMemory.Get())
	// A fenced statement waits on the sharding catalog cache, for at most
	// --buffer-window whether or not failover buffering is enabled: a fence is
	// not a failover, and needs no buffer. A single pooler (minigres) has
	// nothing to fence, and no retry.
	// A plan_epoch change invalidates the plan cache (SetCatalog). Snapshots
	// the catalog installed before the executor existed invalidate nothing:
	// the plan cache starts empty.
	if mg.schemaCatalog != nil {
		mg.executor.SetCatalog(mg.schemaCatalog, mg.bufferConfig.Window.Get())
		mg.executor.SetShardingCatalog(mg.schemaCatalog)
	}
	mg.executor.SetSlotBasedReplicationEnabled(mg.slotBasedReplicationEnabled.Get)
	if mg.clusterViewsEnabled.Get() {
		mg.executor.SetClusterViewSource(mg)
		logger.InfoContext(ctx, "cluster views enabled")
	}
	if mg.tableGroupDDLEnabled != nil && mg.tableGroupDDLEnabled.Get() {
		mg.executor.SetTableGroupAdmin(newTableGroupAdmin(mg.poolerGateway))
		logger.InfoContext(ctx, "tablegroup DDL enabled")
	}
	// Started only now that mg.executor is assigned — see CobraPreRunE's doc
	// comment, which subscribes mg.configReloaded, for why the consumer
	// can't start any earlier.
	go func() {
		for range mg.configReloaded {
			mg.executor.InvalidatePlanCache()
		}
	}()

	// Initialize gateway-wide OTel metrics up front so the credential
	// provider and listener can share the same sink. Failures here are
	// non-fatal: the auth and TLS code paths tolerate a nil/noop recorder
	// and we don't want metric init to block startup.
	gatewayMetrics, err := NewGatewayMetrics()
	if err != nil {
		logger.WarnContext(ctx, "failed to initialize gateway metrics", "error", err)
	}

	// Create the credential provider for SCRAM authentication and the
	// replication-role gate. A single GetAuthCredentials RPC feeds both,
	// so admitting a replication connection never costs two pooler hops.
	credentialProvider := auth.NewPoolerCredentialProvider(mg.poolerGateway, gatewayMetrics)

	// Build TLS config if cert and key files are provided.
	certFile := mg.pgTLSCertFile.Get()
	keyFile := mg.pgTLSKeyFile.Get()
	requireSSL := mg.pgRequireSSL.Get()
	pgTLSConfig, err := buildPGTLSConfig(certFile, keyFile)
	if err != nil {
		return err
	}
	if requireSSL && pgTLSConfig == nil {
		return errors.New("--pg-require-ssl=true requires --pg-tls-cert-file and --pg-tls-key-file")
	}
	if pgTLSConfig != nil {
		logger.InfoContext(ctx, "TLS configured for Postgres listener",
			"cert_file", certFile, "key_file", keyFile, "require_ssl", requireSSL)
	}

	// Build the full gateway record. All info (hostname, ports) is available
	// after servenv.Init(). PidPrefix is assigned during registration below.
	multigateway := topoclient.NewMultigateway(serviceID, cell, mg.senv.GetHostname())
	mg.gatewayID = multigateway.Id
	multigateway.PortMap["grpc"] = int32(mg.grpcServer.Port())
	multigateway.PortMap["http"] = int32(mg.senv.GetHTTPPort())
	multigateway.PortMap["postgres"] = int32(mg.pgPort.Get())
	if replicaPort := mg.replicaConfig.Port(); replicaPort > 0 {
		multigateway.PortMap["postgres_replica"] = int32(replicaPort)
	}

	if mg.singlePooler() {
		// The only gateway forwards no cancel requests, so it claims no PID
		// prefix (connection IDs are used as-is) and its record is only for
		// Multiadmin: register in the background, so startup and serving do
		// not wait for the topology. A failure is logged and retried.
		mg.tr = toporeg.Register(
			func(ctx context.Context) error { return mg.ts.RegisterMultigateway(ctx, multigateway, true) },
			func(ctx context.Context) error { return mg.ts.UnregisterMultigateway(ctx, multigateway.Id) },
			func(string) {},
			toporeg.WithReassert(),
		)
	} else if err := mg.registerWithPrefix(multigateway); err != nil {
		return err
	}
	pidPrefix := multigateway.PidPrefix
	logger.InfoContext(ctx, "registered gateway", "pid_prefix", pidPrefix)

	// Construct the per-query-shape metrics registry. Shared across primary
	// and replica handlers so a query hitting either listener aggregates to
	// the same stats bucket.
	// Start from DefaultConfig so SampleInterval / TrendWindowSamples are
	// populated; only the operator-tunable size knobs come from flags.
	registryCfg := queryregistry.DefaultConfig()
	registryCfg.MaxMemoryBytes = mg.queryMetricsMemory.Get()
	registryCfg.MaxSQLLength = mg.queryMetricsSQLMaxBytes.Get()
	mg.queryRegistry = queryregistry.New(registryCfg)
	if err := mg.queryRegistry.RegisterMetrics(); err != nil {
		logger.WarnContext(ctx, "failed to register query info metric", "error", err)
	}

	queryLogSampleRate := mg.queryLogSampleRate.Get()

	// Create and start PostgreSQL protocol listener
	mg.pgHandler = handler.NewMultigatewayHandler(mg.executor, logger, mg.statementTimeout.Get())
	mg.pgHandler.SetQueryRegistry(mg.queryRegistry)
	mg.pgHandler.SetNormalQueryLogSampleRate(queryLogSampleRate)
	mg.pgHandler.SetSlotBasedReplicationEnabled(mg.slotBasedReplicationEnabled.Get)
	mg.pgHandler.SetKeepTransactionOnGatewayRejection(mg.keepTransactionOnGatewayRejection.Get)

	mg.pgHandler.SetNotificationManager(notifMgr, notifMetrics.NotificationDropped)

	// Wire the migration/connection DDL interface. The migrator service is
	// hosted on the shard primary multipooler, so resolve it via the same
	// failover-following path LISTEN/NOTIFY uses. Named connections persist in
	// the shard's Postgres, not on the gateway, so they survive restarts and
	// are shared across replicas.
	mg.executor.SetMigrationBackend(&engine.MigrationBackend{
		Client: func() migratorpb.MigratorClient {
			conn, err := mg.poolerGateway.GetConnection(&querypb.Target{
				ShardRef: &clustermetadatapb.ShardRef{
					Database:   constants.DefaultPostgresDatabase,
					TableGroup: constants.DefaultTableGroup,
					Shard:      constants.DefaultShard,
				},
				Mode: querypb.Mode_MODE_WRITABLE,
			})
			if err != nil || conn == nil {
				return nil
			}
			return conn.MigratorClient()
		},
		TargetDatabase:   constants.DefaultPostgresDatabase,
		TargetTableGroup: constants.DefaultTableGroup,
	})

	pgAddr := fmt.Sprintf("%s:%d", mg.pgBindAddress.Get(), mg.pgPort.Get())
	mg.pgListener, err = server.NewListener(server.ListenerConfig{
		Address:               pgAddr,
		Handler:               mg.pgHandler,
		GatewayID:             pidPrefix,
		CredentialProvider:    credentialProvider,
		TLSConfig:             pgTLSConfig,
		TrustedProxyCIDRs:     mg.pgTrustedProxyCIDRs.Get(),
		TLSOffload:            mg.pgTLSOffload.Get(),
		RequireTLS:            requireSSL,
		AuthenticationTimeout: mg.authenticationTimeout.Get(),
		AuthMetrics:           gatewayMetrics,
		Logger:                logger,
	})
	if err != nil {
		return fmt.Errorf("failed to create PostgreSQL listener on port %d: %w", mg.pgPort.Get(), err)
	}

	// Optionally create a second listener for replica-reads connections.
	var replicaCancelFn func(pid, secret uint32) bool
	if replicaPort := mg.replicaConfig.Port(); replicaPort > 0 {
		replicaHandler := handler.NewMultigatewayHandler(mg.executor, logger, mg.statementTimeout.Get())
		replicaHandler.SetTargetReplica(true)
		replicaHandler.SetQueryRegistry(mg.queryRegistry)
		replicaHandler.SetNormalQueryLogSampleRate(queryLogSampleRate)
		replicaHandler.SetSlotBasedReplicationEnabled(mg.slotBasedReplicationEnabled.Get)
		replicaHandler.SetKeepTransactionOnGatewayRejection(mg.keepTransactionOnGatewayRejection.Get)
		replicaAddr := fmt.Sprintf("%s:%d", mg.pgBindAddress.Get(), replicaPort)
		mg.pgReplicaListener, err = server.NewListener(server.ListenerConfig{
			Address:               replicaAddr,
			Handler:               replicaHandler,
			GatewayID:             pidPrefix,
			CredentialProvider:    credentialProvider,
			TLSConfig:             pgTLSConfig,
			TrustedProxyCIDRs:     mg.pgTrustedProxyCIDRs.Get(),
			TLSOffload:            mg.pgTLSOffload.Get(),
			RequireTLS:            requireSSL,
			AuthenticationTimeout: mg.authenticationTimeout.Get(),
			AuthMetrics:           gatewayMetrics,
			Logger:                logger,
		})
		if err != nil {
			return fmt.Errorf("failed to create replica PostgreSQL listener on port %d: %w", replicaPort, err)
		}
		replicaCancelFn = mg.pgReplicaListener.CancelLocalConnection
		lowLag := mg.replicaConfig.LowLag()
		highTolerance := mg.replicaConfig.HighTolerance()
		if lowLag > 0 || highTolerance > 0 {
			logger.InfoContext(ctx, "replica replication lag thresholds configured",
				"low_lag_ms", lowLag.Milliseconds(), "high_tolerance_ms", highTolerance.Milliseconds())
		}
	}

	// Register client connection metrics. The gatewayMetrics instance was
	// constructed earlier so the credential provider and listeners share it.
	if gatewayMetrics != nil {
		var replicaConnCount func() int
		if mg.pgReplicaListener != nil {
			replicaConnCount = mg.pgReplicaListener.ConnectionCount
		}
		if err := gatewayMetrics.RegisterClientConnectionsCallback(mg.pgListener.ConnectionCount, replicaConnCount); err != nil {
			logger.WarnContext(ctx, "failed to register client connections callback", "error", err)
		}
	}

	// Set up cross-gateway cancel request handling.
	// The cancel manager routes to the correct listener based on the connection
	// type (primary vs replica) carried in the cancel request / gRPC forward.
	// The only gateway has no other gateway to forward to; without a cancel
	// handler the listener cancels its own connections.
	if !mg.singlePooler() {
		mg.cancelManager = NewCancelManager(
			mg.pgListener.CancelLocalConnection,
			replicaCancelFn,
			pidPrefix,
			mg.ts,
			logger,
			poolerTransportCreds,
		)
		mg.pgListener.SetCancelHandler(mg.cancelManager.ForListener(false))
		if mg.pgReplicaListener != nil {
			mg.pgReplicaListener.SetCancelHandler(mg.cancelManager.ForListener(true))
		}
	}
	// Register gRPC services via OnRun because grpcServer.Server is only
	// created in servenv.Run() (after Create()), which runs after Init().
	managerServer := NewManagerServer(mg.queryRegistry, mg.pgHandler)
	mg.senv.OnRun(func() {
		if mg.cancelManager != nil {
			mg.cancelManager.RegisterWithGRPCServer(mg.grpcServer.Server)
		}
		managerServer.RegisterWithGRPCServer(mg.grpcServer.Server)
	})

	// Start the PostgreSQL listener in a goroutine
	go func() {
		logger.InfoContext(ctx, "Postgres listener starting", "port", mg.pgPort.Get()) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		if err := mg.pgListener.Serve(); err != nil {
			logger.ErrorContext(ctx, "Postgres listener error", "error", err) //nolint:sloglint // message intentionally starts with an operation name or proper noun
		}
	}()

	// Start the replica listener if configured.
	if mg.pgReplicaListener != nil {
		go func() {
			replicaPort := mg.replicaConfig.Port()
			logger.InfoContext(ctx, "replica Postgres listener starting", "port", replicaPort)
			if err := mg.pgReplicaListener.Serve(); err != nil {
				logger.ErrorContext(ctx, "replica Postgres listener error", "error", err)
			}
		}()
	}

	logger.InfoContext(
		ctx, "multigateway starting up",
		"http_port", mg.senv.GetHTTPPort(),
		"grpc_port", mg.grpcServer.Port(),
		"pg_port", mg.pgPort.Get(),
		"pg_replica_port", mg.replicaConfig.Port(),
		"pid_prefix", pidPrefix,
	)

	mg.senv.HTTPHandleFunc(mg.statusPath, mg.handleIndex)
	if mg.schemaCatalog != nil {
		mg.senv.HTTPHandleFunc("/debug/sharding-catalog", servenv.RequireBearerAuth(mg.grpcServer.AuthPlugin, mg.handleShardingCatalog))
		// The schema catalog page shows loaded schemas, which only
		// --enable-schema-catalog loads.
		if mg.schemaCatalogEnabled != nil && mg.schemaCatalogEnabled.Get() {
			mg.senv.HTTPHandleFunc("/debug/schema-catalog", servenv.RequireBearerAuth(mg.grpcServer.AuthPlugin, mg.handleSchemaCatalog))
		}
	}

	// The gateway is ready only when all conditions are met:
	// 1. No init errors (topology registration succeeded)
	// 2. At least one pooler has been discovered (can actually serve queries)
	// 3. It still holds its PID prefix claim. A lost claim also initiates
	//    the gateway's own graceful shutdown (see refreshPrefixClaim);
	//    failing readiness here drains new connections during that window.
	mg.senv.RegisterReadyCheck(func() error {
		mg.serverStatus.mu.Lock()
		defer mg.serverStatus.mu.Unlock()
		if len(mg.serverStatus.InitError) > 0 {
			return errors.New(mg.serverStatus.InitError)
		}
		if mg.poolerGateway.PoolerCount() == 0 {
			return errors.New("no poolers discovered")
		}
		if mg.prefixLost.Load() {
			return errors.New("PID prefix claim lost to another gateway; restart required to claim a fresh prefix")
		}
		return nil
	})

	if !mg.sequencedShutdown {
		mg.senv.OnClose(func() {
			// servenv stops waiting for this hook after --onclose-timeout and
			// the process exits, so Shutdown has to be done by then.
			closeCtx, cancel := context.WithTimeout(ctxutil.Detach(ctx), mg.senv.OnCloseTimeout())
			defer cancel()
			mg.Shutdown(closeCtx)
		})
	}
	return nil
}

func (mg *Multigateway) RunDefault() error {
	return mg.senv.RunDefault(mg.grpcServer)
}

// CobraPreRunE loads config (via senv) and, before doing so, subscribes to
// config-reload notifications on mg.configReloaded so a dynamic flag change
// can invalidate the plan cache. This is required, not just convenient: a
// plan accepted while a dynamic flag (e.g. enable-slot-based-replication)
// allowed it stays valid in the cache — served on later cache hits without
// re-running analysis — until something invalidates it, so a reload that
// changes such a flag must invalidate the cache or a stale accept/reject
// decision keeps being served. This subscription is the whole mechanism, so
// it depends on the notification covering every way a dynamic value changes,
// which NotifyConfigReload's contract guarantees.
//
// The subscription is registered here because NotifyConfigReload must run
// before senv's LoadConfig starts watching (it panics otherwise), but
// mg.executor doesn't exist yet at this point — it's created in Init, which
// runs after CobraPreRunE returns. The consumer goroutine is therefore
// started in Init, right after mg.executor is assigned, not here: reading
// mg.executor from a goroutine started before that assignment would race
// Init's write to it, and a reload landing in that window would be read off
// the channel and dropped (no executor to invalidate yet) rather than ever
// being retried. Starting the goroutine after the assignment, on the same
// goroutine that performed it, makes both problems structurally impossible
// instead of guarding against them.
//
// mg.configReloaded is buffered by 1: NotifyConfigReload's send is
// non-blocking (its own doc comment says as much), so an unbuffered channel
// would silently drop a reload that lands while the consumer is already
// mid-invalidation — a real scenario, since a single config-file save often
// fires more than one fsnotify event. Invalidation is unconditional and
// idempotent, so nothing is lost by coalescing a burst into fewer
// invalidations; the buffer only needs to survive the vanishingly short
// window between one dequeue and the next, not an unbounded backlog.
//
// The channel is deliberately never closed. NotifyConfigReload's underlying
// watcher goroutine lives for the process's lifetime with no way to
// unregister a subscriber, so closing mg.configReloaded during shutdown
// could race a send from that goroutine — sending on a closed channel
// panics, unlike sending on one nobody is listening to anymore, which the
// non-blocking send already handles cleanly. Leaving the consumer goroutine
// blocked on an open, unclosed channel at process exit is harmless: nothing
// waits on it, and the OS reclaims it with the rest of the process.
func (mg *Multigateway) CobraPreRunE(cmd *cobra.Command) error {
	mg.configReloaded = make(chan struct{}, 1)
	viperutil.NotifyConfigReload(mg.reg, mg.configReloaded)
	return nil
}

// shutdownReserve is the part of Shutdown's time kept for what comes after the
// sessions' drain: server.ShutdownNoticeGrace, then closing the poolers'
// connections.
const shutdownReserve = server.ShutdownNoticeGrace + time.Second

// drainContext returns the context that bounds the sessions' drain. It ends
// shutdownReserve before ctx does, or halfway to ctx's deadline if that is
// closer than twice the reserve.
func drainContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return context.WithCancel(ctx)
	}
	return context.WithDeadline(ctx, deadline.Add(-min(shutdownReserve, time.Until(deadline)/2)))
}

// Shutdown stops the multigateway. It stops accepting client connections and
// ends the open sessions with admin_shutdown: idle ones at once, busy ones when
// their query or transaction ends or, at the latest, shortly before ctx's
// deadline (see server.Listener.Shutdown).
func (mg *Multigateway) Shutdown(ctx context.Context) {
	mg.senv.GetLogger().InfoContext(ctx, "multigateway shutting down")

	// Stop both listeners at once, so that neither keeps accepting connections
	// while the other drains.
	drainCtx, cancel := drainContext(ctx)
	defer cancel()
	var listeners sync.WaitGroup
	if mg.pgListener != nil {
		listeners.Go(func() {
			if err := mg.pgListener.Shutdown(drainCtx); err != nil {
				mg.senv.GetLogger().ErrorContext(ctx, "error closing Postgres listener", "error", err)
			} else {
				mg.senv.GetLogger().InfoContext(ctx, "Postgres listener stopped") //nolint:sloglint // message intentionally starts with an operation name or proper noun
			}
		})
	}
	if mg.pgReplicaListener != nil {
		listeners.Go(func() {
			if err := mg.pgReplicaListener.Shutdown(drainCtx); err != nil {
				mg.senv.GetLogger().ErrorContext(ctx, "error closing replica Postgres listener", "error", err)
			} else {
				mg.senv.GetLogger().InfoContext(ctx, "replica Postgres listener stopped")
			}
		})
	}
	listeners.Wait()

	// Cancel the service-lifetime context so health stream goroutines stop
	// promptly, before we close the underlying gRPC connections. Only once
	// the client connections above have ended: until then the gateway must
	// keep routing their queries to the poolers.
	if mg.shutdownCancel != nil {
		mg.shutdownCancel()
	}

	// Close cancel manager's gRPC connections
	if mg.cancelManager != nil {
		mg.cancelManager.Close()
	}

	// Close executor (plan cache cleanup)
	if mg.executor != nil {
		mg.executor.Close()
	}

	// Close per-query-shape metrics registry.
	if mg.queryRegistry != nil {
		mg.queryRegistry.Close()
	}

	// Stop failover buffer
	if mg.buffer != nil {
		mg.buffer.Shutdown()
	}

	// Close pooler gateway: shuts down the cache, which in turn closes
	// per-pooler connections and cancels per-pooler health-stream goroutines.
	if mg.poolerGateway != nil {
		if err := mg.poolerGateway.Close(); err != nil {
			mg.senv.GetLogger().ErrorContext(ctx, "error closing pooler gateway", "error", err)
		} else {
			mg.senv.GetLogger().InfoContext(ctx, "pooler gateway closed")
		}
	}

	mg.tr.Unregister()
}

// registerWithPrefix registers the gateway in topo with a unique PID prefix
// for cross-gateway cancel routing, blocking startup until it succeeds. The
// prefix is claimed atomically before the record is written; the claim file,
// not the record, is what makes the prefix exclusively ours. Each process
// claims fresh — a restarted gateway has no live connections whose cancel
// routing could be worth preserving.
func (mg *Multigateway) registerWithPrefix(multigateway *clustermetadatapb.Multigateway) error {
	regCtx, regCancel := context.WithTimeout(context.TODO(), 10*time.Second)
	defer regCancel()
	var err error
	mg.tr, err = toporeg.RegisterSynchronous(
		regCtx,
		func(ctx context.Context) error {
			if multigateway.PidPrefix == 0 {
				prefix, err := mg.claimUnusedPrefix(ctx, multigateway.Id)
				if err != nil {
					return err
				}
				multigateway.PidPrefix = prefix
			} else if err := mg.refreshPrefixClaim(ctx, multigateway.PidPrefix, multigateway.Id); err != nil {
				return err
			}
			return mg.ts.RegisterMultigateway(ctx, multigateway, true)
		},
		// The prefix claim is deliberately NOT released here: lease expiry
		// is its only release path, so a gateway can never delete a claim
		// that has passed to another gateway (e.g. when a prefix-lost
		// restart shuts this process down after a competitor legitimately
		// claimed the prefix).
		func(ctx context.Context) error { return mg.ts.UnregisterMultigateway(ctx, multigateway.Id) },
		toporeg.WithReassert(),
	)
	if err != nil {
		return fmt.Errorf("failed to register gateway: %w", err)
	}
	return nil
}

// claimUnusedPrefix atomically claims a PID prefix for this gateway and
// returns it. Ownership is decided by ClaimGatewayPrefix's atomic create —
// two gateways racing for the same candidate cannot both win, so there is no
// post-registration collision check.
//
// The scan of gateway records is a mixed-version courtesy: gateways from
// before prefix claims advertise a prefix without holding a claim file, so
// their prefixes are avoided by reading their records. Once the whole fleet
// writes claim files the scan narrows nothing — a claimed prefix fails the
// atomic claim regardless.
func (mg *Multigateway) claimUnusedPrefix(ctx context.Context, id *clustermetadatapb.ID) (uint32, error) {
	usedPrefixes := make(map[uint32]bool)
	// A cell may not have gateways yet: skip it.
	gateways, err := listMultigateways(ctx, mg.ts, func(string, error) error { return nil })
	if err != nil {
		return 0, fmt.Errorf("getting cell names: %w", err)
	}
	for _, gw := range gateways {
		if p := gw.GetPidPrefix(); p > 0 {
			usedPrefixes[p] = true
		}
	}

	unused := make([]uint32, 0, pid.MaxPrefix-len(usedPrefixes))
	for prefix := uint32(1); prefix <= pid.MaxPrefix; prefix++ {
		if !usedPrefixes[prefix] {
			unused = append(unused, prefix)
		}
	}

	// Claim random candidates until one wins. Losing a claim race
	// (NodeExists) just means another gateway got there first — remove the
	// candidate and try another.
	for len(unused) > 0 {
		i := rand.IntN(len(unused))
		candidate := unused[i]
		unused[i] = unused[len(unused)-1]
		unused = unused[:len(unused)-1]

		err := mg.ts.ClaimGatewayPrefix(ctx, candidate, id)
		if err == nil {
			return candidate, nil
		}
		if !errors.Is(err, &topoclient.TopoError{Code: topoclient.NodeExists}) {
			return 0, fmt.Errorf("claiming PID prefix %d: %w", candidate, err)
		}
	}
	return 0, fmt.Errorf("no available PID prefix (all %d prefixes in use)", pid.MaxPrefix)
}

// refreshPrefixClaim re-asserts ownership of the gateway's claimed PID
// prefix. NodeExists means the claim expired during a topology outage and
// another gateway took the prefix — that loss is fatal: a live gateway
// cannot renumber (its prefix is baked into the listeners and cancel
// manager, and clients hold PIDs stamped with it), so the only repair is a
// fresh process claiming a fresh prefix. On first detection the gateway
// fails its readiness check (draining new connections) and initiates its
// own graceful shutdown; the supervisor — Kubernetes restartPolicy,
// systemd, docker-compose — restarts the process regardless of probe
// configuration. Any other error is transient and left to the next
// re-assertion.
func (mg *Multigateway) refreshPrefixClaim(ctx context.Context, prefix uint32, id *clustermetadatapb.ID) error {
	err := mg.ts.ClaimGatewayPrefix(ctx, prefix, id)
	if errors.Is(err, &topoclient.TopoError{Code: topoclient.NodeExists}) {
		if mg.prefixLost.CompareAndSwap(false, true) {
			servenv.GetLogger().ErrorContext(ctx,
				"PID prefix claim lost to another gateway; shutting down so a fresh process claims a fresh prefix",
				"pid_prefix", prefix)
			mg.shutdownOnPrefixLoss()
		}
		return fmt.Errorf("PID prefix %d claim lost to another gateway", prefix)
	}
	return err
}

// buildPGTLSConfig validates TLS flag combinations and loads the certificate.
// Returns nil if neither cert nor key file is configured (plaintext mode).
func buildPGTLSConfig(certFile, keyFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	if certFile == "" {
		return nil, errors.New("--pg-tls-key-file requires --pg-tls-cert-file")
	}
	if keyFile == "" {
		return nil, errors.New("--pg-tls-cert-file requires --pg-tls-key-file")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load TLS certificate: %w", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
		NextProtos:   []string{protocol.ALPNProtocol}, // PG 17 ALPN forward compatibility
	}, nil
}
