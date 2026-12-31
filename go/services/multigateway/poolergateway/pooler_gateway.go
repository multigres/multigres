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

// Package poolergateway handles selection and communication with multipooler instances.
// It is responsible for:
// - Selecting healthy poolers for a given tablegroup via loadBalancer
// - Providing QueryService instances for query execution
//
// This is analogous to Vitess's TabletGateway component.
package poolergateway

// TODO: Add PoolerGateway integration tests that verify end-to-end query routing
// through loadBalancer to poolerConnection. Currently the selection logic is
// tested via loadBalancer unit tests.

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/pgsettings"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/queryservice"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/common/topoclient"
	"github.com/multigres/multigres/go/common/topoclient/poolerwatch"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/buffer"
)

// A Gateway is the query processing module for each shard,
// which is used by ScatterConn.
type Gateway interface {
	// the query service that this Gateway wraps around
	queryservice.QueryService

	// QueryServiceByID returns a QueryService
	QueryServiceByID(ctx context.Context, id *clustermetadatapb.ID, target *query.Target) (queryservice.QueryService, error)

	// StreamReplication opens a pinned replication tunnel to the PRIMARY pooler
	// for the init's target, sends the Init, awaits Ready, and returns the live
	// bidi stream. Unlike the query path it is not buffered across failover: a
	// replication stream is pinned to one pooler for its lifetime.
	StreamReplication(ctx context.Context, init *multipoolerpb.StreamReplicationInit) (queryservice.ReplicationStream, error)
}

// modeRequiresLeader reports whether a mode must route to the consensus
// leader. WRITABLE always does; CONSISTENT does today (the future
// optimization to a caught-up sync standby is a routing-side change and
// won't change this predicate's meaning). INCONSISTENT and UNSPECIFIED
// can use a follower.
func modeRequiresLeader(m query.Mode) bool {
	return m == query.Mode_MODE_WRITABLE || m == query.Mode_MODE_CONSISTENT
}

// errorAction classifies whether an error should trigger buffering.
type errorAction int

const (
	actionFail   errorAction = iota // Pass through error to caller
	actionBuffer                    // Buffer and retry after failover
)

const transactionReadOnlyOptionName = "transaction_read_only"

// classifyError determines whether an error is eligible for failover buffering.
// MTF02 (a fenced target) never is: no new leader ends a fence, so the
// executor waits for routing that lifts it and retries instead, in every mode.
// Nor is MTF03 (a plan older than the pooler's plan_epoch): the executor waits
// for a newer catalog snapshot and plans again.
// Only PRIMARY traffic is buffered, and only for:
//   - no writable primary in the gateway's current routing view
//   - MTF01: multipooler is not serving — a planned failover, or another hold
//   - an internal pre-execution marker from backend acquisition
//   - 25006, or the exact 0A000 BEGIN READ WRITE recovery rejection, when the
//     request is safe to replay: a single autocommit query, or the first
//     statement of a deferred explicit transaction that was not READ ONLY.
func classifyError(err error, target *query.Target, retryReadOnlyError bool) errorAction {
	if !modeRequiresLeader(target.GetMode()) {
		return actionFail
	}
	if isNoWritablePrimaryError(err) || mterrors.IsErrorCode(err, mterrors.MTF01.ID) || mterrors.IsPreExecutionUnavailable(err) {
		return actionBuffer
	}
	if retryReadOnlyError && (mterrors.IsErrorCode(err, mterrors.PgSSReadOnlyTransaction) || isReadWriteDuringRecoveryError(err)) {
		return actionBuffer
	}
	return actionFail
}

// PoolerGateway selects and manages connections to multipooler instances.
type PoolerGateway struct {
	// loadBalancer manages pooler connections and selects connections for queries.
	loadBalancer *loadBalancer

	// buffer holds requests during PRIMARY failovers. nil if buffering is disabled.
	buffer *buffer.Buffer

	// cache owns the pooler discovery lifecycle (topology watch, per-pooler
	// health streams, and per-pooler *poolerConnection riders). Closing the
	// gateway shuts the cache down, which tears down everything in turn.
	cache *poolerwatch.PoolerCache[*poolerConnection]

	// logger for debugging
	logger *slog.Logger
}

// PoolerGatewayOpts groups the construction parameters for a PoolerGateway.
type PoolerGatewayOpts struct {
	// Ctx is the service-lifetime context; cancelled on shutdown. Required.
	Ctx context.Context
	// Source is the topology source for the pooler cache. Required.
	Source topoclient.Store
	// LocalCell is the cell where this gateway runs. Required.
	LocalCell string
	// Logger is used for all diagnostic logging. Required.
	Logger *slog.Logger
	// DialOpt configures transport credentials for pooler gRPC connections.
	// Required.
	DialOpt grpc.DialOption
	// Buffer is the failover buffer. When non-nil, it is drained when a new
	// consensus leader reports SERVING. Optional.
	Buffer *buffer.Buffer
	// OnLeaderServing is called, after the buffer drain, on every health
	// update in which the elected leader attests PRIMARY and SERVING. The
	// notification manager uses it to reopen streams after a leader change.
	// Optional.
	OnLeaderServing func(*clustermetadatapb.ShardRef)
	// LowLag is the preferred replication-lag threshold for replicas.
	LowLag time.Duration
	// HighTolerance is the absolute maximum replication lag for replicas.
	HighTolerance time.Duration
	// LocalPooler, when set, is the only pooler the gateway uses: every other
	// pooler in the topology is ignored. minigres sets it. Optional.
	LocalPooler *LocalPooler
	// OnCatalogShardHealth is called on every health update from a pooler of
	// a database's catalog shard (the default tablegroup's 0-inf shard), after
	// the load balancer has processed it. primary is whether the update is a
	// live report of the routing primary; rule and routingVersion are the
	// consensus rule it is primary under and the sharding catalog version it
	// carries, both unset unless primary. Optional.
	OnCatalogShardHealth func(database string, primary bool, rule *clustermetadatapb.RuleNumber, routingVersion int64)
	// OnSchemaTokenHealth is called on every health update from any pooler,
	// after the load balancer has processed it, with:
	//   - the shard the pooler serves;
	//   - the pooler's id (topoclient.ComponentIDString). Tokens are
	//     comparable only between updates of the same pooler;
	//   - whether the update is a live report of the routing primary,
	//     classified as for OnCatalogShardHealth, and the consensus rule it is
	//     the primary under, unset unless primary;
	//   - the schema token the pooler last reported, empty when it is not
	//     tracking its schema. An update that reports a stream error carries
	//     the token of the last successful report.
	// It runs on the pooler's health stream goroutine and must not block.
	// Optional.
	OnSchemaTokenHealth func(shard *clustermetadatapb.ShardRef, poolerID string, primary bool, rule *clustermetadatapb.RuleNumber, token string)
}

// LocalPooler is the pooler running in the same process as the gateway: the
// only pooler of its database, with the gateway as the only one in front of it.
type LocalPooler struct {
	// ID returns the pooler's topology ID. It is read when poolers are
	// discovered, after flags are parsed.
	ID func() *clustermetadatapb.ID
	// Record, when set, returns the pooler's record, read when the gateway
	// starts. The gateway then learns of its pooler from it instead of the
	// topology: the fields it uses (ID, shard) never change, and role and
	// serving status come from the health stream. Optional.
	Record func() *clustermetadatapb.Multipooler
	// Service is the pooler's query service, credential lookup, health,
	// notifications and replication, which the gateway calls directly: it
	// opens no gRPC connection to the local pooler.
	Service queryservice.Pooler
}

// isLocal reports whether pooler is the local pooler.
func (l *LocalPooler) isLocal(pooler *clustermetadatapb.Multipooler) bool {
	id, local := pooler.GetId(), l.ID()
	return id.GetComponent() == local.GetComponent() && id.GetCell() == local.GetCell() && id.GetName() == local.GetName()
}

// NewPoolerGateway constructs a PoolerGateway along with its underlying
// pooler cache and load balancer.
func NewPoolerGateway(opts PoolerGatewayOpts) *PoolerGateway {
	// The gateway finds poolers in the topology, unless it is given its local
	// pooler's record: then it uses that pooler and does not watch the topology.
	var filter func(*clustermetadatapb.Multipooler) bool
	source := opts.Source
	var poolers []*clustermetadatapb.Multipooler
	if opts.LocalPooler != nil {
		filter = opts.LocalPooler.isLocal
		if opts.LocalPooler.Record != nil {
			source = nil
			poolers = []*clustermetadatapb.Multipooler{opts.LocalPooler.Record()}
		}
	}
	cache := poolerwatch.New(opts.Ctx, poolerwatch.Config[*poolerConnection]{
		Source:  source,
		Poolers: poolers,
		Filter:  filter,
		// LastReachedTimestamp is a no-op under the gateway's current
		// zero-grace config — entries are evicted at the NoNode moment —
		// but wiring it now means raising the grace to a non-zero value
		// later is a one-line config change. Today this returns the
		// connection's LastResponse, which is bumped only on a successful
		// health update; broadening to count error responses too is a
		// follow-up shared with orch.
		LastReachedTimestamp: func(c *poolerConnection) time.Time {
			if c == nil {
				return time.Time{}
			}
			h := c.Health()
			if h == nil {
				return time.Time{}
			}
			return h.LastResponse
		},
		Logger: opts.Logger,
	})

	var onLeaderServing func(*clustermetadatapb.ShardRef)
	if opts.Buffer != nil || opts.OnLeaderServing != nil {
		onLeaderServing = func(sk *clustermetadatapb.ShardRef) {
			if opts.Buffer != nil {
				opts.Buffer.StopBuffering(sk)
			}
			if opts.OnLeaderServing != nil {
				opts.OnLeaderServing(sk)
			}
		}
	}

	lb := newLoadBalancer(loadBalancerOpts{
		Ctx:             opts.Ctx,
		LocalCell:       opts.LocalCell,
		Logger:          opts.Logger,
		DialOpt:         opts.DialOpt,
		LowLag:          opts.LowLag,
		HighTolerance:   opts.HighTolerance,
		OnLeaderServing: onLeaderServing,
		Cache:           cache,
	})

	onHealthUpdate := lb.onPoolerHealthUpdate
	if opts.OnCatalogShardHealth != nil || opts.OnSchemaTokenHealth != nil {
		onHealthUpdate = func(conn *poolerConnection) {
			lb.onPoolerHealthUpdate(conn)
			if opts.OnCatalogShardHealth != nil {
				if database, primary, rule, version, ok := catalogShardHealth(conn); ok {
					opts.OnCatalogShardHealth(database, primary, rule, version)
				}
			}
			if opts.OnSchemaTokenHealth != nil {
				if shard, poolerID, primary, rule, token := schemaTokenHealth(conn); shard != nil {
					opts.OnSchemaTokenHealth(shard, poolerID, primary, rule, token)
				}
			}
		}
	}

	// Start pooler discovery. The cache owns the per-pooler *poolerConnection
	// rider: OnLive constructs the connection, OnUpdate refreshes topology
	// metadata, and OnGone closes it. Routing leadership and buffer drain come
	// only from health-stream state; a topology update must not re-evaluate stale
	// health and falsely drain the buffer. ShutdownGrace/MissingGracePeriod are zero —
	// load balancing wants immediate visibility into membership changes.
	cache.Start(poolerwatch.Hooks[*poolerConnection]{
		OnLive: func(p *clustermetadatapb.Multipooler, _ *poolerConnection) *poolerConnection {
			conn, err := newPoolerConnection(opts.Ctx, p, opts.Logger, opts.DialOpt, opts.LocalPooler, onHealthUpdate)
			if err != nil {
				opts.Logger.ErrorContext(opts.Ctx, "failed to create pooler connection",
					"pooler_id", topoclient.ComponentIDString(p.Id), "error", err)
				return nil
			}
			return conn
		},
		OnUpdate: func(prev, curr *clustermetadatapb.Multipooler, conn *poolerConnection) {
			if conn == nil {
				return
			}
			conn.applyTopologyUpdate(prev, curr)
		},
		OnGone: func(p *clustermetadatapb.Multipooler, conn *poolerConnection, _ poolerwatch.GoneReason) {
			if conn != nil {
				if err := conn.Shutdown(); err != nil {
					opts.Logger.ErrorContext(opts.Ctx, "error closing pooler connection",
						"pooler_id", topoclient.ComponentIDString(p.Id), "error", err)
				}
			}
			lb.onPoolerGone(p)
		},
	})

	return &PoolerGateway{
		loadBalancer: lb,
		buffer:       opts.Buffer,
		cache:        cache,
		logger:       opts.Logger,
	}
}

// catalogShardHealth classifies a health update for OnCatalogShardHealth. ok
// is false for a pooler outside a catalog shard. primary is the same live
// routing-primary rule the load balancer applies (see onPoolerHealthUpdate);
// rule and version are the reported consensus rule and routing_version, both
// unset unless primary.
func catalogShardHealth(conn *poolerConnection) (database string, primary bool, rule *clustermetadatapb.RuleNumber, version int64, ok bool) {
	ref := conn.PoolerInfo().GetShardRef()
	if ref.GetTableGroup() != constants.DefaultTableGroup || ref.GetShard() != constants.DefaultShard {
		return "", false, nil, 0, false
	}
	health := conn.Health()
	if health == nil {
		return "", false, nil, 0, false
	}
	primary = isLiveRoutingPrimary(health)
	if primary {
		rule = health.RoutingState.GetRule()
		version = health.RoutingVersion
	}
	return ref.GetDatabase(), primary, rule, version, true
}

// isLiveRoutingPrimary is the rule the health callbacks classify a primary
// by: the last health update was a successful report, and it advertises the
// PRIMARY routing role.
func isLiveRoutingPrimary(health *poolerHealth) bool {
	return health.LastError == nil &&
		health.RoutingState.GetRole() == clustermetadatapb.RoutingRole_ROUTING_ROLE_PRIMARY
}

// schemaTokenHealth classifies a health update for OnSchemaTokenHealth. shard
// is nil, and there is nothing to report, when the connection has no health
// yet.
func schemaTokenHealth(conn *poolerConnection) (shard *clustermetadatapb.ShardRef, poolerID string, primary bool, rule *clustermetadatapb.RuleNumber, token string) {
	health := conn.Health()
	if health == nil {
		return nil, "", false, nil, ""
	}
	primary = isLiveRoutingPrimary(health)
	if primary {
		rule = health.RoutingState.GetRule()
	}
	return conn.PoolerInfo().GetShardRef(), string(conn.ID()), primary, rule, health.SchemaToken
}

// isSingleQuery reports whether a request is a single autocommit query — no
// existing reserved connection and not about to create one. Such queries can be
// served on a pooler that is draining for a planned failover, so they skip the
// proactive failover-buffer block (see withBuffering). It mirrors the pooler's
// own classification (poolerserver.admissionKind); each caller computes
// willReserve from the signal it carries (reservation options, portal MaxRows).
func isSingleQuery(reservedConnID uint64, willReserve bool) bool {
	return reservedConnID == 0 && !willReserve
}

func retryReadOnlyError(reservedConnID uint64, willReserve bool, reservationOptions *query.ReservationOptions, options *query.ExecuteOptions) bool {
	if isSingleQuery(reservedConnID, willReserve) {
		return !defaultTransactionReadOnly(options)
	}
	if reservedConnID != 0 || reservationOptions.GetBeginQuery() == "" || !protoutil.HasTransactionReason(reservationOptions.GetReasons()) {
		return false
	}
	readOnly, explicitMode, ok := beginQueryReadOnlyMode(reservationOptions.GetBeginQuery())
	if !ok {
		return false
	}
	if explicitMode {
		return !readOnly
	}
	return !defaultTransactionReadOnly(options)
}

func beginQueryReadOnlyMode(beginQuery string) (readOnly bool, explicitMode bool, ok bool) {
	stmts, err := parser.ParseSQL(beginQuery)
	if err != nil || len(stmts) != 1 {
		return false, false, false
	}
	tx, ok := stmts[0].(*ast.TransactionStmt)
	if !ok || !ast.IsBeginStatement(tx) {
		return false, false, false
	}
	if tx.Options == nil {
		return false, false, true
	}
	for _, opt := range tx.Options.Items {
		def, ok := opt.(*ast.DefElem)
		if !ok || def.Defname != transactionReadOnlyOptionName {
			continue
		}
		b, ok := def.Arg.(*ast.Boolean)
		if !ok {
			return false, false, false
		}
		readOnly = b.BoolVal
		explicitMode = true
	}
	return readOnly, explicitMode, true
}

func defaultTransactionReadOnly(options *query.ExecuteOptions) bool {
	value, ok := options.GetSessionSettings()[pgsettings.CanonicalGUCName("default_transaction_read_only")]
	if !ok {
		return false
	}
	readOnly, ok := sqltypes.ParseBool(value)
	return ok && readOnly
}

// withBuffering wraps a query execution with failover buffering. It handles:
//  1. Proactive buffering — if the shard is already known to be failing over,
//     the request waits before sending any query (avoids a wasted round-trip).
//  2. Reactive buffering on GetConnection error — if no PRIMARY is in topology.
//  3. Reactive buffering on query error — if the PRIMARY is demoted mid-query.
//
// The inner function receives the poolerConnection and executes the actual
// operation. Callers capture multi-return results via closure variables.
// On retry, the loop iterates so inner runs against a fresh connection from
// the new PRIMARY. Retries are capped at constants.MaxBufferingRetries.
//
// Callback safety on retry: inner receives a fresh poolerConnection on each
// attempt, so callers must not carry over connection-specific state between
// retries. For streaming callbacks this is safe because the error codes that
// trigger buffering fire before any data is streamed:
//   - MTF01/pre-execution unavailable: returned before query execution begins
//   - 25006/recovery 0A000: retried only for single autocommit queries or a
//     deferred read-write transaction's first statement, before any output
//
// The gateway handler executes individual statements (not multi-statement
// batches), so the callback is never invoked with partial results before a
// buffer-triggering error.
func (pg *PoolerGateway) withBuffering(
	ctx context.Context,
	target *query.Target,
	singleQuery bool,
	retryReadOnlyError bool,
	inner func(conn *poolerConnection) error,
) error {
	bufferedOnce := false
	// Buffer operations are keyed on the target's full ShardRef
	// (database + tableGroup + shard) — no need to copy field-by-field.
	sk := target.GetShardRef()

	var err error
	for range constants.MaxBufferingRetries + 1 {
		if pg.buffer != nil && !bufferedOnce && modeRequiresLeader(target.GetMode()) {
			var retryDone buffer.RetryDoneFunc
			var bufErr error
			if err == nil {
				// Proactive: first attempt, check if shard is already buffering.
				//
				// Single autocommit queries skip the proactive block: a pooler
				// draining for a planned failover can still serve them during the
				// first drain stage, so we send them through and only buffer
				// reactively (below) if they actually bounce with MTF01. New
				// transactions/reservations keep the proactive block — the pooler
				// rejects them throughout the drain, so a wasted round-trip is
				// pointless.
				if !singleQuery {
					retryDone, bufErr = pg.buffer.WaitIfAlreadyBuffering(ctx, sk)
				}
			} else {
				// Reactive: after a buffer-worthy error, wait for failover to end.
				retryDone, bufErr = pg.buffer.WaitForFailoverEnd(ctx, sk)
			}
			if bufErr != nil {
				return bufErr
			}
			if retryDone != nil {
				// Hold the drain slot until all bounded retries finish. This keeps
				// DrainConcurrency as backpressure if the new primary fails again.
				defer retryDone()
				bufferedOnce = true
			}
		}

		var conn *poolerConnection
		conn, err = pg.loadBalancer.getConnection(target)
		if err != nil {
			if classifyError(err, target, retryReadOnlyError) == actionBuffer {
				continue
			}
			pg.recordUnbufferedFailure(ctx, sk, err)
			return translatePreExecutionUnavailable(err)
		}

		pg.logger.DebugContext(ctx, "selected pooler for target",
			"tablegroup", target.GetShardRef().GetTableGroup(),
			"shard", target.GetShardRef().GetShard(),
			"mode", target.GetMode().String(),
			"pooler_id", conn.ID())

		err = inner(conn)
		if err != nil {
			if classifyError(err, target, retryReadOnlyError) == actionBuffer {
				continue
			}
			pg.recordUnbufferedFailure(ctx, sk, err)
		}
		return translatePreExecutionUnavailable(err)
	}
	return translatePreExecutionUnavailable(err)
}

// isClientDrivenFailure reports whether err is a cancellation or timeout the
// client (or its deadline) caused. These are not classification gaps: during
// a failover, requests waiting out the buffer window are EXPECTED to hit
// their own deadlines, and buffering could never have saved them — recording
// them would flood the alarm exactly when it matters. Covers both the raw
// context sentinels (Code CANCELED / DEADLINE_EXCEEDED) and the 57014
// query_canceled diagnostics FromGRPC synthesizes for gRPC-level
// cancellation and deadline statuses.
func isClientDrivenFailure(err error) bool {
	switch mterrors.Code(err) {
	case mtrpcpb.Code_CANCELED, mtrpcpb.Code_DEADLINE_EXCEEDED:
		return true
	}
	return mterrors.IsErrorCode(err, mterrors.PgSSQueryCanceled)
}

// recordUnbufferedFailure feeds the buffer's classification-gap alarm: an
// error classifyError passed through as actionFail while the shard's buffer
// was active. The buffer itself checks the shard state so idle-shard failures
// (ordinary query errors) cost one map lookup and record nothing. MTF02 and
// MTF03 are no gap: a fence or a stale plan is not a failover, and the
// executor retries them.
func (pg *PoolerGateway) recordUnbufferedFailure(ctx context.Context, sk *clustermetadatapb.ShardRef, err error) {
	if pg.buffer == nil || isClientDrivenFailure(err) || mterrors.IsErrorCode(err, mterrors.MTF02.ID, mterrors.MTF03.ID) {
		return
	}
	pg.buffer.RecordUnbufferedFailure(ctx, sk, mterrors.Code(err).String())
}

// QueryServiceByID implements Gateway.
// It returns a QueryService for a specific pooler ID.
// This is used for reserved connections where queries must be routed to a specific
// pooler instance (e.g., for session affinity with prepared statements and portals).
func (pg *PoolerGateway) QueryServiceByID(ctx context.Context, id *clustermetadatapb.ID, target *query.Target) (queryservice.QueryService, error) {
	// Get connection by pooler ID
	conn, err := pg.loadBalancer.getConnectionByID(id)
	if err != nil {
		return nil, err
	}

	pg.logger.DebugContext(ctx, "got connection by pooler ID",
		"pooler_id", conn.ID(),
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard())

	// Return the connection's QueryService
	return conn.QueryService(), nil
}

// StreamExecute implements queryservice.QueryService.
func (pg *PoolerGateway) StreamExecute(
	ctx context.Context,
	target *query.Target,
	sql string,
	options *query.ExecuteOptions,
	reservationOptions *query.ReservationOptions,
	callback func(context.Context, *sqltypes.Result) error,
) (*query.ReservedState, error) {
	var state *query.ReservedState
	// StreamExecute creates a reservation only when ReservationOptions is set.
	willReserve := reservationOptions != nil
	err := pg.withBuffering(ctx, target,
		isSingleQuery(options.GetReservedConnectionId(), willReserve),
		retryReadOnlyError(options.GetReservedConnectionId(), willReserve, reservationOptions, options),
		func(conn *poolerConnection) error {
			var err error
			state, err = conn.QueryService().StreamExecute(ctx, target, sql, options, reservationOptions, callback)
			return err
		})
	return state, err
}

// ExecuteQuery implements queryservice.QueryService.
// This should be used sparingly only when we know the result set is small,
// otherwise StreamExecute should be used.
func (pg *PoolerGateway) ExecuteQuery(ctx context.Context, target *query.Target, sql string, options *query.ExecuteOptions) (*sqltypes.Result, *query.ReservedState, error) {
	var result *sqltypes.Result
	var state *query.ReservedState
	// ExecuteQuery cannot create a reservation.
	err := pg.withBuffering(ctx, target,
		isSingleQuery(options.GetReservedConnectionId(), false),
		retryReadOnlyError(options.GetReservedConnectionId(), false, nil, options),
		func(conn *poolerConnection) error {
			var err error
			result, state, err = conn.QueryService().ExecuteQuery(ctx, target, sql, options)
			return err
		})
	return result, state, err
}

// PortalStreamExecute implements queryservice.QueryService.
func (pg *PoolerGateway) PortalStreamExecute(
	ctx context.Context,
	target *query.Target,
	preparedStatement *query.PreparedStatement,
	portal *query.Portal,
	options *query.ExecuteOptions,
	portalOptions *multipoolerpb.PortalExecuteOptions,
	reservationOptions *query.ReservationOptions,
	callback func(context.Context, *sqltypes.Result) error,
) (*query.ReservedState, error) {
	var state *query.ReservedState
	// A portal reserves a connection as a suspendable cursor (MaxRows > 0) or when
	// it carries reservation reasons (e.g. a deferred BEGIN folded into the first
	// portal); only a fetch-all portal with no reasons is a single query — mirrors
	// the pooler's classification and the executor's reserve decision.
	portalReserves := options.GetMaxRows() > 0 || reservationOptions.GetReasons() != 0
	err := pg.withBuffering(ctx, target,
		isSingleQuery(options.GetReservedConnectionId(), portalReserves),
		retryReadOnlyError(options.GetReservedConnectionId(), portalReserves, reservationOptions, options),
		func(conn *poolerConnection) error {
			var err error
			state, err = conn.QueryService().PortalStreamExecute(ctx, target, preparedStatement, portal, options, portalOptions, reservationOptions, callback)
			return err
		})
	return state, err
}

// Describe implements queryservice.QueryService.
func (pg *PoolerGateway) Describe(
	ctx context.Context,
	target *query.Target,
	preparedStatement *query.PreparedStatement,
	portal *query.Portal,
	options *query.ExecuteOptions,
) (*query.StatementDescription, error) {
	var desc *query.StatementDescription
	// Describe never creates a reservation.
	err := pg.withBuffering(ctx, target,
		isSingleQuery(options.GetReservedConnectionId(), false),
		retryReadOnlyError(options.GetReservedConnectionId(), false, nil, options),
		func(conn *poolerConnection) error {
			var err error
			desc, err = conn.QueryService().Describe(ctx, target, preparedStatement, portal, options)
			return err
		})
	return desc, err
}

// CopyReady implements queryservice.QueryService.
// It initiates a COPY FROM STDIN operation and returns format information.
func (pg *PoolerGateway) CopyReady(
	ctx context.Context,
	target *query.Target,
	copyQuery string,
	options *query.ExecuteOptions,
	reservationOptions *query.ReservationOptions,
) (int16, []int16, *query.ReservedState, error) {
	var (
		format     int16
		colFormats []int16
		state      *query.ReservedState
	)
	err := pg.withBuffering(ctx, target, false, false, func(conn *poolerConnection) error {
		var err error
		format, colFormats, state, err = conn.QueryService().CopyReady(ctx, target, copyQuery, options, reservationOptions)
		return err
	})
	return format, colFormats, state, err
}

// CopyOutReady implements queryservice.QueryService.
// It initiates a COPY ... TO STDOUT operation and returns format information
// plus any pre-CopyOutResponse notices.
func (pg *PoolerGateway) CopyOutReady(
	ctx context.Context,
	target *query.Target,
	copyQuery string,
	options *query.ExecuteOptions,
	reservationOptions *query.ReservationOptions,
) (int16, []int16, []*mterrors.PgDiagnostic, *query.ReservedState, error) {
	var (
		format     int16
		colFormats []int16
		notices    []*mterrors.PgDiagnostic
		state      *query.ReservedState
	)
	err := pg.withBuffering(ctx, target, false, false, func(conn *poolerConnection) error {
		var err error
		format, colFormats, notices, state, err = conn.QueryService().CopyOutReady(ctx, target, copyQuery, options, reservationOptions)
		return err
	})
	return format, colFormats, notices, state, err
}

// CopyOutStream implements queryservice.QueryService.
// Pumps CopyData / NoticeResponse frames from the multipooler back through
// the supplied callback until RESULT/ERROR.
//
// Uses loadBalancer.GetConnection directly rather than withBuffering — same
// as CopySendData / CopyFinalize for the FROM-STDIN data phase. The stream
// has already been established by CopyOutReady and lives on a specific
// poolerConnection's grpcQueryService.copyStreams map keyed by the
// reserved connection ID; routing this call through withBuffering's
// proactive failover check (which may stall, retry, and land on a
// different poolerConnection) would only surface a confusing
// "no active COPY stream for reserved connection X" error in place of
// the real failure. Failover during a live COPY stream is a connection-level
// failure that the executor's CopyOutStream handles via
// IsConnectionDead → Release(ReleaseError).
func (pg *PoolerGateway) CopyOutStream(
	ctx context.Context,
	target *query.Target,
	options *query.ExecuteOptions,
	onMessage func(client.CopyOutMessage) error,
) (*sqltypes.Result, *query.ReservedState, error) {
	conn, err := pg.loadBalancer.getConnection(target)
	if err != nil {
		return nil, nil, err
	}

	pg.logger.DebugContext(ctx, "selected pooler for target",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"pooler_id", conn.ID())

	return conn.QueryService().CopyOutStream(ctx, target, options, onMessage)
}

// Close tears down the pooler cache: stops the topology watch, fires
// OnGone for every entry (which closes per-pooler connections + cancels
// per-pooler health stream goroutines), waits for everything to exit.
func (pg *PoolerGateway) Close() error {
	pg.cache.Shutdown()
	return nil
}

// PoolerCount returns the number of poolers currently tracked by the cache.
// Used by readiness checks.
func (pg *PoolerGateway) PoolerCount() int { return pg.cache.Len() }

// CellStatuses returns per-cell topology snapshot for the status page.
func (pg *PoolerGateway) CellStatuses() []poolerwatch.CellStatus {
	return pg.cache.CellStatuses()
}

// LeadershipForID returns the consensus leadership role of the connected
// pooler with the given ID, or empty string if the gateway is not
// connected to it.
func (pg *PoolerGateway) LeadershipForID(id topoclient.ComponentID) string {
	conn, ok := pg.cache.GetRider(id)
	if !ok || conn == nil {
		return ""
	}
	return pg.loadBalancer.leadershipFor(conn)
}

// Ensure PoolerGateway implements Gateway
var _ Gateway = (*PoolerGateway)(nil)

// GetAuthCredentials fetches authentication credentials from an available pooler.
// It uses withBuffering so that auth requests are buffered during planned failovers,
// just like query execution.
func (pg *PoolerGateway) GetAuthCredentials(ctx context.Context, req *multipoolerpb.GetAuthCredentialsRequest) (*multipoolerpb.GetAuthCredentialsResponse, error) {
	target := &query.Target{
		ShardRef: &clustermetadatapb.ShardRef{
			Database:   req.GetDatabase(),
			TableGroup: "default", // TODO: discover the auth tablegroup from cluster config
			Shard:      constants.DefaultShard,
		},
		Mode: query.Mode_MODE_WRITABLE,
	}

	var resp *multipoolerpb.GetAuthCredentialsResponse
	err := pg.withBuffering(ctx, target, false, false, func(conn *poolerConnection) error {
		var err error
		resp, err = conn.pooler.GetAuthCredentials(ctx, req)
		// Authentication has no query side effects. A generic UNAVAILABLE from
		// the selected pooler is therefore safe to turn into the same typed
		// pre-execution signal used by query connection acquisition.
		if mterrors.Code(err) == mtrpcpb.Code_UNAVAILABLE {
			return mterrors.MarkPreExecutionUnavailable(err)
		}
		return err
	})
	if err != nil {
		if mterrors.IsErrorCode(err, mterrors.PgSSCannotConnectNow) {
			return nil, err
		}

		// Failover and backend outages happen before pg_authid is read, so 57P03
		// does not reveal whether the role exists. Keep other errors opaque.
		if isCredentialSourceUnavailable(err) {
			return nil, newUnavailablePgError(
				"database is temporarily unavailable; please retry",
				"credential lookup unavailable: %v",
				err,
			)
		}
	}
	return resp, err
}

// GetConnection selects a poolerConnection matching the target. External
// entry point for callers that need to dispatch directly to a pooler
// (e.g. the LISTEN/NOTIFY manager). Query routing inside the gateway uses
// the load balancer through withBuffering.
func (pg *PoolerGateway) GetConnection(target *query.Target) (*poolerConnection, error) {
	return pg.loadBalancer.getConnection(target)
}

// CopySendData implements queryservice.QueryService.
// It sends a chunk of data for an active COPY operation.
func (pg *PoolerGateway) CopySendData(
	ctx context.Context,
	target *query.Target,
	data []byte,
	options *query.ExecuteOptions,
) error {
	// Get a connection matching the target
	conn, err := pg.loadBalancer.getConnection(target)
	if err != nil {
		return err
	}

	pg.logger.DebugContext(ctx, "selected pooler for target",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"pooler_id", conn.ID())

	// Delegate to the pooler's QueryService
	return conn.QueryService().CopySendData(ctx, target, data, options)
}

// CopyFinalize implements queryservice.QueryService.
// It completes a COPY operation, sending final data and returning the result.
func (pg *PoolerGateway) CopyFinalize(
	ctx context.Context,
	target *query.Target,
	finalData []byte,
	options *query.ExecuteOptions,
) (*sqltypes.Result, *query.ReservedState, error) {
	// Get a connection matching the target
	conn, err := pg.loadBalancer.getConnection(target)
	if err != nil {
		return nil, nil, err
	}

	pg.logger.DebugContext(ctx, "selected pooler for target",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"pooler_id", conn.ID())

	// Delegate to the pooler's QueryService
	return conn.QueryService().CopyFinalize(ctx, target, finalData, options)
}

// CopyAbort implements queryservice.QueryService.
// It aborts a COPY operation.
func (pg *PoolerGateway) CopyAbort(
	ctx context.Context,
	target *query.Target,
	errorMsg string,
	options *query.ExecuteOptions,
) (*query.ReservedState, error) {
	// Get a connection matching the target
	conn, err := pg.loadBalancer.getConnection(target)
	if err != nil {
		return nil, err
	}

	pg.logger.DebugContext(ctx, "selected pooler for target",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"pooler_id", conn.ID())

	// Delegate to the pooler's QueryService
	return conn.QueryService().CopyAbort(ctx, target, errorMsg, options)
}

// ConcludeTransaction implements queryservice.QueryService.
// It concludes a transaction with COMMIT or ROLLBACK.
func (pg *PoolerGateway) ConcludeTransaction(
	ctx context.Context,
	target *query.Target,
	options *query.ExecuteOptions,
	conclusion multipoolerpb.TransactionConclusion,
	releasePortalNames []string,
	releaseAllPortals bool,
	chain bool,
	rollbackSessionSettings map[string]string,
) (*sqltypes.Result, *query.ReservedState, error) {
	// Get a connection matching the target
	conn, err := pg.loadBalancer.getConnection(target)
	if err != nil {
		return nil, nil, err
	}

	pg.logger.DebugContext(ctx, "selected pooler for target",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"pooler_id", conn.ID())

	// Delegate to the pooler's QueryService
	return conn.QueryService().ConcludeTransaction(ctx, target, options, conclusion, releasePortalNames, releaseAllPortals, chain, rollbackSessionSettings)
}

// DiscardTempTables implements queryservice.QueryService.
// It sends DISCARD TEMP on a reserved connection and removes the temp table reason.
func (pg *PoolerGateway) DiscardTempTables(
	ctx context.Context,
	target *query.Target,
	options *query.ExecuteOptions,
) (*sqltypes.Result, *query.ReservedState, error) {
	// Get a connection matching the target
	conn, err := pg.loadBalancer.getConnection(target)
	if err != nil {
		return nil, nil, err
	}

	pg.logger.DebugContext(ctx, "selected pooler for target",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"pooler_id", conn.ID())

	// Delegate to the pooler's QueryService
	return conn.QueryService().DiscardTempTables(ctx, target, options)
}

// ReleaseReservedConnection implements queryservice.QueryService.
func (pg *PoolerGateway) ReleaseReservedConnection(
	ctx context.Context,
	target *query.Target,
	options *query.ExecuteOptions,
	keepStickyReservations bool,
) (*query.ReservedState, error) {
	// Get a connection matching the target
	conn, err := pg.loadBalancer.getConnection(target)
	if err != nil {
		return nil, err
	}

	pg.logger.DebugContext(ctx, "selected pooler for target",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"pooler_id", conn.ID())

	return conn.QueryService().ReleaseReservedConnection(ctx, target, options, keepStickyReservations)
}

// CancelReservedConnection implements queryservice.QueryService. A reserved
// connection lives on one pooler, so callers that know which (see
// QueryServiceByID) should ask that pooler directly, as ScatterConn does.
func (pg *PoolerGateway) CancelReservedConnection(
	ctx context.Context,
	target *query.Target,
	options *query.ExecuteOptions,
) (bool, error) {
	// Get a connection matching the target
	conn, err := pg.loadBalancer.getConnection(target)
	if err != nil {
		return false, err
	}

	return conn.QueryService().CancelReservedConnection(ctx, target, options)
}

// StreamReplication implements queryservice.QueryService.
//
// All replication routes to the shard's PRIMARY (consensus leader) in v1: the
// init's target is cloned with its mode forced to WRITABLE, and that
// mode-forced clone is used both to pick the leader's connection via
// getConnection and as the Target actually sent to the pooler. The pooler's
// own leader-freshness check (checkTargetLocked) only fires for
// WRITABLE/CONSISTENT targets, so the outbound Target must carry that mode,
// not just the local routing decision — otherwise a caller whose original
// target was e.g. INCONSISTENT (a replica-port connection) could have its
// stream admitted onto a pooler that was the leader when getConnection ran
// but has since been demoted. The target and init protos are cloned rather
// than mutated in place — init belongs to the caller and may be reused.
//
// Routes via loadBalancer.getConnection directly, NOT withBuffering: a
// replication stream is pinned to one pooler for its lifetime, so there is
// nothing to retry onto. A failover mid-stream is a connection-level failure
// the caller handles by tearing the tunnel down, exactly as CopyOutStream
// treats a live COPY stream.
func (pg *PoolerGateway) StreamReplication(
	ctx context.Context,
	init *multipoolerpb.StreamReplicationInit,
) (queryservice.ReplicationStream, error) {
	target, _ := proto.Clone(init.GetTarget()).(*query.Target)
	if target == nil {
		target = &query.Target{}
	}
	target.Mode = query.Mode_MODE_WRITABLE

	conn, err := pg.loadBalancer.getConnection(target)
	if err != nil {
		return nil, err
	}

	pg.logger.DebugContext(ctx, "selected pooler for replication target",
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.Mode.String(),
		"pooler_id", conn.ID())

	outInit, _ := proto.Clone(init).(*multipoolerpb.StreamReplicationInit)
	outInit.Target = target

	return conn.QueryService().StreamReplication(ctx, outInit)
}
