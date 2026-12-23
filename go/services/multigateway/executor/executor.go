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

package executor

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/queryservice"
	"github.com/multigres/multigres/go/common/sqltypes"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
	"github.com/multigres/multigres/go/services/multigateway/plancache"
	"github.com/multigres/multigres/go/services/multigateway/planner"
)

const (
	// TODO(GuptaManan100): Remove this and use discovery to find the table group and use that.
	DefaultTableGroup = "default"
)

// Executor is the query execution engine for multigateway.
// It handles query planning, routing to appropriate multipooler instances,
// and result streaming back to clients.
//
// The Executor depends only on the IExecute interface, not on concrete
// implementations like ScatterConn. This makes it easy to test by passing
// mock implementations.
type Executor struct {
	planner   *planner.Planner
	exec      engine.IExecute
	logger    *slog.Logger
	planCache *plancache.PlanCache

	// catalog and fenceWaitWindow drive the retry of a statement a pooler
	// refused (see runFenced and SetCatalog); plans record the plan_epoch of
	// the catalog's DatabaseSchema.
	catalog         Catalog
	fenceWaitWindow time.Duration

	metrics *executorMetrics
}

// SetSlotBasedReplicationEnabled wires the dynamic getter that gates
// admitting a non-temporary logical failover replication slot created via
// plain SQL. Must be called before connections are accepted. A nil getter
// (the default) keeps the feature off, rejecting every non-temporary slot as
// before. See planner.Planner.SetSlotBasedReplicationEnabled.
//
// The executor only forwards the getter; the planner is what reads it, at
// plan time. A plan admitted under this (or any other dynamic,
// plan-affecting) flag then stays cached and gets served on later hits
// without re-running analysis, so the plan cache is the one place a flipped
// flag could still be acted on. Invalidating it is the config-reload
// handler's job (see InvalidatePlanCache and its caller in Init), which is
// driven by the same notification that makes the new value live.
func (e *Executor) SetSlotBasedReplicationEnabled(enabled func() bool) {
	e.planner.SetSlotBasedReplicationEnabled(enabled)
}

// SetClusterViewSource wires the source of the cluster views
// (multigres.multigateways, multigres.multipoolers). See
// planner.Planner.SetClusterViewSource.
func (e *Executor) SetClusterViewSource(source engine.ClusterViewSource) {
	e.planner.SetClusterViewSource(source)
}

// SetTableGroupAdmin enables CREATE and DROP TABLEGROUP; see
// Planner.SetTableGroupAdmin.
func (e *Executor) SetTableGroupAdmin(admin engine.TableGroupAdmin) {
	e.planner.SetTableGroupAdmin(admin)
}

// SetCatalog sets the catalog statements are routed against, a refused
// statement waits on and plans record the plan_epoch of, and window, which
// bounds the total wait of one statement, including its wait for the
// database's first snapshot (see routing), and has the catalog invalidate the plan cache on every
// plan_epoch change (InvalidatePlanCache). A window that is not positive
// means a refused statement is retried once, and only when the installed
// snapshot already shows its fence lifted, or its plan_epoch caught up. Must
// be called before connections are accepted. Without it statements run once
// and plans record plan_epoch 0: a gateway with a single pooler (minigres)
// has nothing an operation could fence or move.
func (e *Executor) SetCatalog(catalog Catalog, window time.Duration) {
	e.catalog = catalog
	e.fenceWaitWindow = window
	catalog.OnPlanEpochChange(e.InvalidatePlanCache)
}

// InvalidatePlanCache discards every cached plan, so the next request for
// any statement is re-planned from scratch. Call this whenever a dynamic
// flag that affects planning decisions (e.g. enable-slot-based-replication)
// changes value — see SetSlotBasedReplicationEnabled.
//
// The catalog also calls it when a database's plan_epoch changes, once the
// database's DatabaseSchema with the new plan_epoch is current (SetCatalog
// registers it, Catalog.OnPlanEpochChange): every cached plan of the database
// was built under another plan_epoch, and a change is rare enough that the
// other databases' plans can go too. A plan built before the invalidation
// never enters the cache after it: the planner reads the cache's epoch, then
// the plan_epoch, and Put drops a plan read under an older cache epoch. If
// the planner read the invalidated epoch, the DatabaseSchema it was
// invalidated for was already current, so it read that plan_epoch too.
func (e *Executor) InvalidatePlanCache() {
	e.planCache.Invalidate()
}

// NewExecutor creates a new executor instance.
// The IExecute parameter provides the execution backend (typically ScatterConn).
// planCacheMemory controls the maximum memory in bytes for the plan cache (0 disables caching).
func NewExecutor(exec engine.IExecute, logger *slog.Logger, planCacheMemory int) *Executor {
	txnMetrics, err := engine.NewTransactionMetrics()
	if err != nil {
		logger.Warn("failed to initialise some transaction metrics", "error", err)
	}
	metrics, err := newExecutorMetrics()
	if err != nil {
		logger.Warn("failed to initialise some executor metrics", "error", err)
	}
	return &Executor{
		planner:   planner.NewPlanner(DefaultTableGroup, logger, txnMetrics),
		exec:      exec,
		logger:    logger,
		planCache: plancache.New(planCacheMemory),
		metrics:   metrics,
	}
}

// SetMigrationBackend wires the migration/connection DDL backend into the
// planner so the gateway can intercept and serve those statements.
func (e *Executor) SetMigrationBackend(b *engine.MigrationBackend) {
	e.planner.SetMigrationBackend(b)
}

// SetShardingCatalog sets the snapshots that tell the planner a migration is
// importing into a database, during which a schema change is refused. Must
// be called before connections are accepted.
func (e *Executor) SetShardingCatalog(catalog planner.CatalogSource) {
	e.planner.SetShardingCatalog(catalog)
}

// StreamExecute executes a query and streams results back via the callback function.
//
// For cacheable statements (SELECT, INSERT, UPDATE, DELETE), the executor
// normalizes the query (replacing literals with $1, $2, ... placeholders)
// and checks the plan cache. On a cache hit, the cached plan is reused with
// the current query's bind variables. On a miss, the query is planned using
// the normalized SQL/AST, and the resulting plan is cached for future reuse.
//
// The callback function is invoked for each chunk of results. For large result sets,
// the callback may be invoked multiple times with partial results.
func (e *Executor) StreamExecute(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	queryStr string,
	astStmt ast.Stmt,
	callback func(ctx context.Context, res *sqltypes.Result) error,
) (*handler.ExecuteResult, error) {
	logQueryStr := ast.LogSafeQuery(queryStr, astStmt)
	e.logger.DebugContext(ctx, "executing query",
		"query", logQueryStr,
		"user", conn.User(),
		"database", conn.Database(),
		"connection_id", conn.ConnectionID())

	var result *handler.ExecuteResult
	err := e.runFenced(ctx, conn, state, callback, func(exec engine.IExecute, callback func(context.Context, *sqltypes.Result) error) error {
		planStart := time.Now()
		plan, bindVars, cacheHit, normalizedSQL, fingerprint, err := e.resolvePlan(ctx, queryStr, astStmt, conn, state)
		planTime := time.Since(planStart)
		if err != nil {
			e.logger.ErrorContext(ctx, "query planning failed",
				"query", logQueryStr,
				"error", err)
			result = &handler.ExecuteResult{
				PlanTime:      planTime,
				NormalizedSQL: normalizedSQL,
				Fingerprint:   fingerprint,
			}
			return err
		}

		result = &handler.ExecuteResult{
			TablesUsed:    plan.TablesUsed,
			PlanType:      plan.Type,
			PlanTime:      planTime,
			CacheHit:      cacheHit,
			NormalizedSQL: normalizedSQL,
			Fingerprint:   fingerprint,
		}

		err = plan.StreamExecute(ctx, exec, conn, state, bindVars, callback)
		if err != nil {
			e.logger.ErrorContext(ctx, "query execution failed",
				"query", logQueryStr,
				"plan", plan.String(),
				"error", err)
		}
		return err
	})
	return result, err
}

// resolvePlan obtains a query plan, using the plan cache when possible.
// Returns the plan, bind variables extracted during normalization (nil if none),
// whether the plan was a cache hit, the normalized SQL string (empty for
// non-cacheable statements), a stable fingerprint hash of that normalized SQL,
// and any planning error.
func (e *Executor) resolvePlan(
	ctx context.Context,
	queryStr string,
	astStmt ast.Stmt,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
) (*engine.Plan, []*ast.A_Const, bool, string, string, error) {
	// A unsafe connection is kept off the shared plan cache: its
	// planning depends on the per-connection opt-out (accept/reject decisions and
	// the ReasonUnsafeConnection pin), so a plan built for it must never be served to
	// another connection. Route it through the non-cacheable path with State, like
	// any other statement whose plan depends on live connection state.
	//
	// Both epochs are read before planning, the cache's first (see
	// InvalidatePlanCache for why that order).
	epochAtPlan := e.planCache.Epoch()
	routing, err := e.routing(ctx, conn, state)
	if err != nil {
		return nil, nil, false, "", "", err
	}
	planEpoch := routing.PlanEpoch()
	if !isCacheable(astStmt) || conn.UnsafeConnection() {
		plan, err := e.planner.Plan(queryStr, astStmt, conn, planner.PlanOptions{State: state, Routing: routing})
		if err != nil {
			return nil, nil, false, "", "", err
		}
		plan.ExecInfo.PlanEpoch = planEpoch
		e.logger.DebugContext(ctx, "query plan created (non-cacheable)",
			"plan", plan.String(),
			"tablegroup", plan.GetTableGroup())
		return plan, nil, false, "", "", nil
	}

	// Normalize: replace literals with $1, $2, ... placeholders.
	// If the query has no literals, NormalizedSQL equals the original SQL
	// and BindValues is empty — the plan is still cached by its SQL string.
	normResult := ast.Normalize(astStmt)
	normalizedSQL := normResult.NormalizedSQL
	fingerprint := normResult.Fingerprint()
	cacheKey := buildCacheKey(conn.Database(), normalizedSQL, routing)
	var bindVars []*ast.A_Const
	if normResult.WasNormalized() {
		bindVars = normResult.BindValues
	}

	// Cache hit
	if cachedPlan, ok := e.cachedPlan(ctx, cacheKey, planEpoch); ok {
		e.logger.DebugContext(ctx, "plan cache hit",
			"normalized_query", normalizedSQL)
		return cachedPlan, bindVars, true, normalizedSQL, fingerprint, nil
	}

	// Cache miss — plan with normalized SQL/AST and cache the result.
	//
	// The epoch is captured before planning, not read fresh at Put: planning
	// may read live, mutable state (e.g. a dynamic feature flag such as
	// enable-slot-based-replication) that Invalidate() is the designated
	// response to changing. If a reload bumps the epoch while this plan
	// (built under the pre-reload state) is still in flight, stamping with
	// the captured epoch — now behind the current one — means the entry is
	// immediately stale on the next Get, instead of Put silently caching a
	// decision made under a policy that no longer holds. A plan_epoch change
	// invalidates the cache the same way (InvalidatePlanCache), and the plan
	// carries the plan_epoch read before planning, so its pooler calls are
	// refused with MTF03 if one changed while it was built.
	plan, err := e.planner.Plan(normalizedSQL, normResult.NormalizedAST, conn, planner.PlanOptions{Routing: routing})
	if err != nil {
		return nil, nil, false, normalizedSQL, fingerprint, err
	}
	plan.ExecInfo.PlanEpoch = planEpoch

	e.planCache.Put(cacheKey, plan, epochAtPlan)
	e.logger.DebugContext(ctx, "plan cache miss, planned and cached",
		"normalized_query", normalizedSQL,
		"plan", plan.String())
	return plan, bindVars, false, normalizedSQL, fingerprint, nil
}

// isCacheable returns true if the statement type is eligible for plan caching.
// Only DML statements that go through planDefault() are cacheable.
func isCacheable(stmt ast.Stmt) bool {
	switch stmt.NodeTag() {
	case ast.T_SelectStmt:
		ss, ok := stmt.(*ast.SelectStmt)
		if !ok {
			return true
		}
		// Exclude SELECT INTO — temp-table variants use a different primitive
		// (TempTableRoute), and non-temp variants are DDL-like (they create a
		// table), so caching their plans is not useful.
		if ss.LeafIntoClause() != nil {
			return false
		}
		// Exclude a recognized multigres.stat_migration query: normalizing it
		// would replace its migration_name/migration_id literal filter with a
		// $1 bind parameter before the planner's IsStatMigrationSelect ever
		// sees it, which that recognizer treats as unsupported and silently
		// falls back to ordinary (gated) routing — defeating the whole point
		// of the bypass (checking migration progress while NOT_SERVING).
		if engine.IsStatMigrationSelect(ss) {
			return false
		}
		return true
	case ast.T_InsertStmt, ast.T_UpdateStmt, ast.T_DeleteStmt:
		return true
	default:
		return false
	}
}

// PortalStreamExecute executes a portal and streams results back via the callback function.
func (e *Executor) PortalStreamExecute(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	portalInfo *preparedstatement.PortalInfo,
	maxRows int32,
	includeDescribe bool,
	callback func(ctx context.Context, res *sqltypes.Result) error,
) (*handler.ExecuteResult, error) {
	e.logger.DebugContext(ctx, "executing portal",
		"portal", portalInfo.Portal.Name,
		"max_rows", maxRows,
		"user", conn.User(),
		"database", conn.Database(),
		"connection_id", conn.ConnectionID())

	var result *handler.ExecuteResult
	err := e.runFenced(ctx, conn, state, callback, func(exec engine.IExecute, callback func(context.Context, *sqltypes.Result) error) error {
		var err error
		result, err = e.portalAttempt(ctx, exec, conn, state, portalInfo, maxRows, includeDescribe, callback)
		return err
	})
	return result, err
}

// portalAttempt plans the portal's statement and runs the plan once on exec.
func (e *Executor) portalAttempt(
	ctx context.Context,
	exec engine.IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	portalInfo *preparedstatement.PortalInfo,
	maxRows int32,
	includeDescribe bool,
	callback func(ctx context.Context, res *sqltypes.Result) error,
) (*handler.ExecuteResult, error) {
	planStart := time.Now()
	plan, cacheHit, normalizedSQL, fingerprint, err := e.resolvePortalPlan(ctx, portalInfo, conn, state)
	planTime := time.Since(planStart)
	if err != nil {
		e.logger.ErrorContext(ctx, "portal query planning failed",
			"query", ast.LogSafeQuery(portalInfo.PreparedStatementInfo.Query, portalInfo.PreparedStatementInfo.AstStmt()), "error", err)
		return &handler.ExecuteResult{
			PlanTime:      planTime,
			NormalizedSQL: normalizedSQL,
			Fingerprint:   fingerprint,
		}, err
	}

	// Hand off to the plan, which delegates to its root primitive's
	// PortalStreamExecute. Each primitive owns its portal-mode behavior:
	// Route reissues the portal to the multipooler, Sequence iterates children
	// (so a Route can forward first and a silent ApplySessionState child can
	// track only after backend success), and gateway-local primitives ignore
	// portalInfo and run their StreamExecute logic. A plain Route reissuing the
	// portal is exactly what a raw forward to the multipooler would do, so
	// non-routable utility statements need no special-casing here.
	err = plan.PortalStreamExecute(ctx, exec, conn, state, portalInfo, maxRows, includeDescribe, callback)
	if err != nil {
		e.logger.ErrorContext(ctx, "portal query execution failed",
			"query", ast.LogSafeQuery(portalInfo.PreparedStatementInfo.Query, portalInfo.PreparedStatementInfo.AstStmt()),
			"plan", plan.String(), "error", err)
	}
	return &handler.ExecuteResult{
		TablesUsed:    plan.TablesUsed,
		PlanType:      plan.Type,
		PlanTime:      planTime,
		CacheHit:      cacheHit,
		NormalizedSQL: normalizedSQL,
		Fingerprint:   fingerprint,
	}, err
}

// resolvePortalPlan obtains a query plan for a portal, mirroring resolvePlan but
// for the extended protocol. The portal query already carries $1, $2, ...
// placeholders, so there is nothing to normalize: the AST's SqlString() is used
// once per prepared statement as the cache key's SQL portion. This produces the
// same canonical form as the simple protocol path, so both protocols share
// cache entries regardless of casing or whitespace in the original query text.
//
// Returns the plan, whether it was a cache hit, the normalized SQL (empty for
// non-cacheable statements), a fingerprint of that SQL, and any planning error.
func (e *Executor) resolvePortalPlan(
	ctx context.Context,
	portalInfo *preparedstatement.PortalInfo,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
) (*engine.Plan, bool, string, string, error) {
	astStmt := portalInfo.PreparedStatementInfo.AstStmt()

	// Non-cacheable statements (SET/SHOW, LISTEN/NOTIFY, DISCARD, temp/unlogged
	// DDL, transactions, cursors, PREPARE/EXECUTE/DEALLOCATE, plain DDL, ...) are
	// planned directly. Plan produces a gateway-local primitive where the
	// statement needs special handling and a plain Route otherwise — and a Route
	// in portal mode forwards the portal to the multipooler, which is what
	// non-routable statements want anyway.
	//
	// A unsafe connection is also forced down this path (mirroring resolvePlan):
	// its plan is built with the unsafe-statement rejections suppressed, so it
	// must never enter the shared cache where a normal connection could receive it
	// as a database-wide hit — that would bypass analyzeStatement's function
	// blocklist (e.g. a cached SELECT dblink(...) served to another client).
	//
	// Both epochs are read before planning, the cache's first — see the
	// matching comment in resolvePlan.
	epochAtPlan := e.planCache.Epoch()
	routing, err := e.routing(ctx, conn, state)
	if err != nil {
		return nil, false, "", "", err
	}
	planEpoch := routing.PlanEpoch()
	if !isCacheable(astStmt) || conn.UnsafeConnection() {
		plan, err := e.planner.Plan(portalInfo.PreparedStatementInfo.Query, astStmt, conn, planner.PlanOptions{State: state, Routing: routing})
		if err != nil {
			return nil, false, "", "", err
		}
		plan.ExecInfo.PlanEpoch = planEpoch
		e.logger.DebugContext(ctx, "portal plan created (non-cacheable)",
			"plan", plan.String())
		return plan, false, "", "", nil
	}

	normalizedSQL, fingerprint := portalInfo.PreparedStatementInfo.CanonicalSQLAndFingerprint()
	cacheKey := buildCacheKey(conn.Database(), normalizedSQL, routing)

	if cachedPlan, ok := e.cachedPlan(ctx, cacheKey, planEpoch); ok {
		e.logger.DebugContext(ctx, "portal plan cache hit", "query", normalizedSQL)
		return cachedPlan, true, normalizedSQL, fingerprint, nil
	}

	// Cacheable DML is planned with the same PlanOptions as on the simple path
	// (no session state, only what it is routed against), so the cached entry
	// is shared safely across protocols.
	plan, err := e.planner.Plan(normalizedSQL, astStmt, conn, planner.PlanOptions{Routing: routing})
	if err != nil {
		return nil, false, normalizedSQL, fingerprint, err
	}
	plan.ExecInfo.PlanEpoch = planEpoch

	e.planCache.Put(cacheKey, plan, epochAtPlan)
	e.logger.DebugContext(ctx, "portal plan cache miss, planned and cached",
		"query", normalizedSQL, "plan", plan.String())
	return plan, false, normalizedSQL, fingerprint, nil
}

// buildCacheKey constructs the plan cache key from the database name, the
// normalized SQL, and how the session's search path resolves unqualified table
// names (planner.Routing.CacheKey). Including the database prevents
// cross-database plan reuse (different databases may have different schemas
// and routing). The search path part keeps two sessions whose paths resolve a
// name to different tablegroups from sharing a plan; it is empty while the
// catalog places no table outside the default tablegroup, when every plan
// routes there whatever the path.
//
// The key does not say which catalog snapshot a plan was built against: that
// is checked when a plan is read (see cachedPlan).
func buildCacheKey(database, normalizedSQL string, routing planner.Routing) string {
	return database + "\x00" + normalizedSQL + routing.CacheKey()
}

// cachedPlan returns the cached plan under key, when it was built under
// planEpoch, the plan_epoch of the snapshot this statement is routed against.
//
// A plan depends on where the catalog places the tables it names, and every
// catalog write that changes a plan-time input advances plan_epoch. So a plan
// built under another plan_epoch is never served: it is treated as a miss, and
// the plan built in its place replaces it. The catalog empties the cache when
// a database's plan_epoch changes (see SetCatalog), but only after the
// snapshot with the new plan_epoch is readable here; this check covers the
// time in between, and a statement that read its snapshot just before a newer
// one was installed and would otherwise be handed a plan of the newer one.
func (e *Executor) cachedPlan(ctx context.Context, key string, planEpoch int64) (*engine.Plan, bool) {
	plan, ok := e.planCache.Get(ctx, key)
	if !ok || plan.ExecInfo.PlanEpoch != planEpoch {
		return nil, false
	}
	return plan, true
}

// Describe returns metadata about a prepared statement or portal.
func (e *Executor) Describe(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	portalInfo *preparedstatement.PortalInfo,
	preparedStatementInfo *preparedstatement.PreparedStatementInfo,
) (*query.StatementDescription, error) {
	e.logger.DebugContext(ctx, "describe",
		"user", conn.User(),
		"database", conn.Database(),
		"connection_id", conn.ConnectionID())

	// SHOW multigres.server_version is a gateway-only pseudo-variable with no backing
	// postgres GUC. Answer Describe locally rather than forwarding it, which the
	// backend would reject as an unrecognized configuration parameter. Execute
	// is already served locally via the planner (planVariableShowStmt).
	stmt := describeAST(portalInfo, preparedStatementInfo)
	if stmt != nil && engine.IsMultigresServerVersionShow(stmt) {
		return engine.MultigresServerVersionShowDescription(), nil
	}

	// Tablegroup DDL is not PostgreSQL syntax, so the backend would answer
	// Describe with a syntax error, and drivers that describe before executing
	// would fail. It takes no parameters and returns no rows, so the answer is
	// an empty description: ParameterDescription with no parameters, then
	// NoData, as PostgreSQL sends for CREATE TABLE. Notices and the command tag
	// come at Execute.
	if stmt != nil && ast.IsTableGroupDDL(stmt) {
		return &query.StatementDescription{}, nil
	}

	// Migration/connection DDL and SHOW CONNECTION[S] are not PostgreSQL syntax
	// either, for the same reason (SHOW CONNECTIONS, the bare plural, is an
	// exception: it parses as an ordinary SHOW of a GUC that doesn't exist, so
	// Parse succeeds on a real backend regardless — see IsShowConnections).
	// SHOW CONNECTION[S] returns rows, so it needs its own fixed column
	// metadata; everything else in the family (CREATE/ALTER/DROP MIGRATION,
	// CREATE/DROP CONNECTION) takes no parameters and returns no rows, exactly
	// like tablegroup DDL above.
	if stmt != nil {
		if engine.IsShowConnections(stmt) {
			if engine.RequestsNonTextResultFormat(portalInfo) {
				return nil, mterrors.NewFeatureNotSupported("binary result format is not supported for SHOW CONNECTION[S]")
			}
			return engine.ShowConnectionsDescription(), nil
		}
		if ast.IsMigrationDDL(stmt) {
			return &query.StatementDescription{}, nil
		}
		// multigres.stat_migration is a real view, so a query against it that
		// doesn't match the recognized pseudo-view shape falls through to
		// ordinary routing below — the backend can describe the real view.
		if ss, ok := stmt.(*ast.SelectStmt); ok {
			if desc, ok := engine.StatMigrationSelectDescription(ss); ok {
				if engine.RequestsNonTextResultFormat(portalInfo) {
					return nil, mterrors.NewFeatureNotSupported("binary result format is not supported for multigres.stat_migration queries")
				}
				return desc, nil
			}
		}
	}

	// A statement reading a cluster view (multigres.multipoolers, ...) names a
	// relation the backend doesn't have. Describe the statement with each view
	// folded to its empty, typed subquery instead: same columns, no data, and
	// the backend can describe it. Execute folds the live rows separately.
	psi := preparedStatementInfo
	if portalInfo != nil {
		psi = portalInfo.PreparedStatementInfo
	}
	if stmt != nil && e.planner.ClusterViewsEnabled() && engine.MayReferenceClusterView(psi.GetQuery()) && engine.ContainsClusterView(stmt) {
		stubSQL, err := engine.ClusterViewDescribeSQL(stmt)
		if err != nil {
			return nil, err
		}
		stubPSI, err := preparedstatement.NewPreparedStatementInfo(&query.PreparedStatement{
			Name:       psi.GetName(),
			Query:      stubSQL,
			ParamTypes: psi.GetParamTypes(),
		})
		if err != nil {
			return nil, err
		}
		if portalInfo != nil {
			portalInfo = preparedstatement.NewPortalInfo(stubPSI, portalInfo.Portal)
		} else {
			preparedStatementInfo = stubPSI
		}
	}

	// Describe goes to the tablegroup the statement's tables are in, as its
	// Execute does, and a statement Execute would refuse is refused here.
	// Without a statement (an empty one) that is the home tablegroup. Inside a
	// transaction it is described on the transaction's shard, or refused, by
	// the rule its Execute follows (engine.TransactionTarget).
	routing, err := e.routing(ctx, conn, state)
	if err != nil {
		return nil, err
	}
	tableGroup, shard, namesTables, err := e.planner.RouteTarget(stmt, conn, routing)
	if err != nil {
		return nil, err
	}
	if tableGroup, shard, err = engine.TransactionTarget(conn, state, tableGroup, shard, namesTables); err != nil {
		return nil, err
	}
	return e.exec.Describe(ctx, tableGroup, shard, conn, state, portalInfo, preparedStatementInfo)
}

// clusterViewPrepareSQL returns sql with every cluster view folded over an
// empty snapshot, or sql unchanged when it references none (or fails to
// parse — the backend then reports the syntax error as before). A statement
// the planner would reject (a write to a view, a definition over one) is
// rejected with the same error.
func clusterViewPrepareSQL(sql string) (string, error) {
	if !engine.MayReferenceClusterView(sql) {
		return sql, nil
	}
	stmts, _ := parser.ParseSQL(sql) // unparsable: let the backend report it
	if len(stmts) != 1 {
		return sql, nil
	}
	if err := planner.CheckClusterViewStatement(stmts[0]); err != nil {
		return "", err
	}
	if !engine.ContainsClusterView(stmts[0]) {
		return sql, nil
	}
	return engine.ClusterViewDescribeSQL(stmts[0])
}

// describeAST returns the parsed statement being described, from whichever of
// the portal or prepared-statement info the caller supplied (exactly one is
// non-nil: portal for Describe('P'), statement for Describe('S')). Returns nil
// when neither carries an AST (e.g. an empty statement).
func describeAST(portalInfo *preparedstatement.PortalInfo, preparedStatementInfo *preparedstatement.PreparedStatementInfo) ast.Stmt {
	switch {
	case portalInfo != nil:
		return portalInfo.AstStmt()
	case preparedStatementInfo != nil:
		return preparedStatementInfo.AstStmt()
	default:
		return nil
	}
}

// PrepareInTransaction materializes a fresh named backend statement at client
// Parse time. The carrier is the StreamExecute reservation path with
// eager_parse_prepared_statement set; the multipooler replays any deferred
// BEGIN and then prepares the consolidated statement, so validation and locks
// belong to the client's transaction. ForceReparse re-Parses a stale shared
// backend statement so a fresh client Parse reflects the current catalog.
func (e *Executor) PrepareInTransaction(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	queryStr string,
	paramTypes []uint32,
) error {
	// The backend can't prepare a statement naming a cluster view; prepare the
	// Describe stub (views folded over an empty snapshot) instead. Execute
	// forwards the portal with the folded statement text, which the pooler
	// prepares separately, so the stub only has to parse and describe
	// correctly. A statement the gateway would reject at planning time is
	// rejected here too, so the client gets the gateway's error rather than a
	// backend error that aborts the transaction. With the views off the text
	// goes to the backend as written.
	if e.planner.ClusterViewsEnabled() {
		var err error
		if queryStr, err = clusterViewPrepareSQL(queryStr); err != nil {
			return err
		}
	}
	// Tablegroup DDL is not PostgreSQL syntax and never runs on a backend;
	// Execute rejects it inside a transaction block, as PostgreSQL rejects
	// CREATE DATABASE, rather than failing the Parse with a syntax error.
	if isTableGroupDDLText(queryStr) {
		return nil
	}
	// Migration/connection DDL and SHOW CONNECTION[S] are not PostgreSQL syntax
	// either, and never run on a backend: Execute answers them entirely at the
	// gateway (engine.MigrationDDL), the same way tablegroup DDL does above.
	if isMigrationDDLText(queryStr) {
		return nil
	}
	// A parse refused as fenced is retried like an Execute (see runFenced),
	// under the same rule: only while the session holds no reserved
	// connection, so the parse is what opens the transaction on a pooler and,
	// refused at admission, ran nowhere. A parse on a target the transaction
	// already holds a reserved connection on runs on that connection, which
	// is always admitted and never refused as fenced.
	//
	// The statement is prepared on the tablegroup its tables are in, where its
	// Execute will run. Each attempt routes it again, against the snapshot
	// installed then, and claims that snapshot's plan_epoch.
	ps := &query.PreparedStatement{Query: queryStr, ParamTypes: paramTypes, ForceReparse: true}
	return e.runFenced(ctx, conn, state, func(context.Context, *sqltypes.Result) error { return nil },
		func(exec engine.IExecute, callback func(context.Context, *sqltypes.Result) error) error {
			tableGroup, shard, info, err := e.prepareTarget(ctx, conn, state, queryStr)
			if err != nil {
				return err
			}
			return exec.StreamExecute(ctx, conn, tableGroup, shard, "", ps, state, info, false, callback)
		})
}

// prepareTarget returns where the statement text of a Parse inside a
// transaction is prepared, and the PlanExecInfo of that request. The text is
// parsed only when its tables can send it somewhere; text that is not exactly
// one statement goes where a statement naming no table does, and the backend
// there reports it.
func (e *Executor) prepareTarget(ctx context.Context, conn *server.Conn, state *handler.MultigatewayConnectionState, queryStr string) (tableGroup, shard string, info engine.PlanExecInfo, err error) {
	routing, err := e.routing(ctx, conn, state)
	if err != nil {
		return "", "", info, err
	}
	info.PlanEpoch = routing.PlanEpoch()
	var stmt ast.Stmt
	if !routing.SingleDestination() {
		// Unparsable text is left to the backend to report.
		if stmts, _ := parser.ParseSQL(queryStr); len(stmts) == 1 {
			stmt = stmts[0]
		}
	}
	tableGroup, shard, info.BoundTarget, err = e.planner.RouteTarget(stmt, conn, routing)
	return tableGroup, shard, info, err
}

// isTableGroupDDLText reports whether queryStr is a single tablegroup DDL
// statement. The substring check skips the parse for everything else.
func isTableGroupDDLText(queryStr string) bool {
	if !strings.Contains(strings.ToLower(queryStr), "tablegroup") {
		return false
	}
	stmts, err := parser.ParseSQL(queryStr)
	return err == nil && len(stmts) == 1 && ast.IsTableGroupDDL(stmts[0])
}

// isMigrationDDLText reports whether queryStr is a single migration/connection
// DDL or SHOW CONNECTION[S] statement. The substring check skips the parse for
// everything else.
func isMigrationDDLText(queryStr string) bool {
	lower := strings.ToLower(queryStr)
	if !strings.Contains(lower, "migration") && !strings.Contains(lower, "connection") {
		return false
	}
	stmts, err := parser.ParseSQL(queryStr)
	return err == nil && len(stmts) == 1 && ast.IsMigrationDDL(stmts[0])
}

// StreamReplication routes a logical-replication connection to the PRIMARY
// pooler for the default tablegroup/shard and returns the live bidi stream.
// Replication bypasses query planning entirely, so this just forwards to the
// execution backend with the default routing target.
func (e *Executor) StreamReplication(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	init *multipoolerpb.StreamReplicationInit,
) (queryservice.ReplicationStream, error) {
	e.logger.DebugContext(ctx, "stream replication",
		"user", conn.User(),
		"database", conn.Database(),
		"connection_id", conn.ConnectionID())

	return e.exec.StreamReplication(ctx, conn, e.planner.GetDefaultTableGroup(), constants.DefaultShard, state, init)
}

// ReleaseAll releases all reserved connections, regardless of reservation
// reason, including sticky ones (see protoutil.ReasonSetSeed) — this is a
// real client disconnect, so nothing about the connection's session is worth
// preserving. Delegates to ReleaseAllReservedConnections which calls
// ReleaseReservedConnection on the multipooler for each reserved connection.
// The multipooler handles rollback, COPY abort, and portal release internally.
// Used for connection cleanup when a client disconnects.
func (e *Executor) ReleaseAll(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
) error {
	return e.exec.ReleaseAllReservedConnections(ctx, conn, state, false)
}

// Close shuts down the executor, releasing resources such as the plan cache.
func (e *Executor) Close() {
	e.planCache.Close()
}

// Ensure Executor implements handler.Executor interface.
var _ handler.Executor = (*Executor)(nil)
