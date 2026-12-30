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

// Package planner handles query planning for multigateway.
// It analyzes SQL queries and creates execution plans with appropriate primitives.
package planner

import (
	"fmt"
	"log/slog"
	"strings"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/services/multigateway/engine"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// Planner is responsible for creating query execution plans.
type Planner struct {
	// defaultTableGroup is the tablegroup to use when routing queries.
	// For Phase 1, all queries are routed to this tablegroup.
	defaultTableGroup string

	logger *slog.Logger

	// txnMetrics is injected into TransactionPrimitive at creation time
	// for recording transaction duration and count.
	txnMetrics *engine.TransactionMetrics

	// slotBasedReplicationEnabled reports, read live, whether the
	// slot-based-replication feature is on. When true, a non-temporary
	// logical replication slot created via plain SQL (e.g.
	// pg_create_logical_replication_slot) with a literal failover=true is
	// admitted instead of rejected (see rejectNonTemporaryReplicationSlot).
	// Dynamic so it tracks config reloads; nil reads as disabled. Set via
	// SetSlotBasedReplicationEnabled. Mirrors
	// handler.MultigatewayHandler.SetSlotBasedReplicationEnabled, which gates
	// the same feature for the replication-protocol preamble.
	slotBasedReplicationEnabled func() bool

	// clusterViews supplies the rows of the gateway's cluster views
	// (multigres.multigateways, multigres.multipoolers) at execution time.
	// Set via SetClusterViewSource; nil (the default) keeps the views off, and
	// every statement naming one is forwarded to the backend unchanged.
	clusterViews engine.ClusterViewSource

	// tableGroups executes CREATE and DROP TABLEGROUP against the catalog
	// primary. Set via SetTableGroupAdmin; nil (the default) means the
	// cluster has no provisioner for tablegroups, and the statements are
	// rejected rather than recorded and left waiting forever.
	tableGroups engine.TableGroupAdmin

	// migration backs the gateway migration/connection DDL interface. It is
	// injected after construction via SetMigrationBackend; when nil the DDL
	// statements still plan but fail at execution with a clear error.
	migration *engine.MigrationBackend

	// catalog gives the sharding catalog snapshots that tell the planner a
	// migration is importing into a database, during which a schema change
	// is refused (see checkImportDDL). Set via SetShardingCatalog; nil (the
	// default, and a single pooler's) refuses nothing.
	catalog CatalogSource
}

// SetMigrationBackend wires the migration/connection DDL backend into the
// planner.
func (p *Planner) SetMigrationBackend(b *engine.MigrationBackend) {
	p.migration = b
}

// planMigrationDDL plans one of the gateway migration/connection DDL statements.
func (p *Planner) planMigrationDDL(sql string, stmt ast.Stmt) (*engine.Plan, error) {
	return engine.NewPlan(ast.LogSafeQuery(sql, stmt), engine.NewMigrationDDL(sql, stmt, p.migration)), nil
}

// NewPlanner creates a new query planner.
func NewPlanner(defaultTableGroup string, logger *slog.Logger, txnMetrics *engine.TransactionMetrics) *Planner {
	return &Planner{
		defaultTableGroup: defaultTableGroup,
		logger:            logger,
		txnMetrics:        txnMetrics,
	}
}

// SetSlotBasedReplicationEnabled wires the dynamic getter that gates
// admitting a non-temporary logical failover replication slot created via
// plain SQL. Must be called before connections are accepted. A nil getter
// (the default) keeps the feature off, rejecting every non-temporary slot as
// before.
func (p *Planner) SetSlotBasedReplicationEnabled(enabled func() bool) {
	p.slotBasedReplicationEnabled = enabled
}

// SetClusterViewSource wires the source the cluster views read from and so
// turns the views on (see --enable-cluster-views). Must be called before
// connections are accepted. Left nil, the views are off: a reference to
// multigres.multipoolers is an ordinary unknown relation to the backend.
func (p *Planner) SetClusterViewSource(source engine.ClusterViewSource) {
	p.clusterViews = source
}

// SetTableGroupAdmin enables CREATE and DROP TABLEGROUP, executed through
// admin. Must be called before connections are accepted.
func (p *Planner) SetTableGroupAdmin(admin engine.TableGroupAdmin) {
	p.tableGroups = admin
}

// ClusterViewsEnabled reports whether the gateway serves the cluster views.
func (p *Planner) ClusterViewsEnabled() bool {
	return p.clusterViews != nil
}

// admitsFailoverSlots reports whether the planner should admit a
// non-temporary logical replication slot created with failover=true,
// reading the dynamic gate live.
func (p *Planner) admitsFailoverSlots() bool {
	return p.slotBasedReplicationEnabled != nil && p.slotBasedReplicationEnabled()
}

// PlanOptions carries planning inputs for a single Plan call.
//
// The fields are per-statement routing signals that Plan derives from analyzing
// the statement (e.g. its expression tree) and threads into the routing
// builders, which fold them into the plan they produce. Grouping them keeps
// builder signatures stable as new signals are added; the zero value means "no
// special routing". Planning does not depend on the query protocol: the plan
// cache is shared across the simple and extended protocols (keyed by database,
// normalized SQL and how the search path resolves names, see
// Routing.CacheKey), and protocol differences live in a plan's
// PortalStreamExecute vs StreamExecute, never in its content.
type PlanOptions struct {
	// PinForAdvisoryLock indicates the statement acquires a session-level
	// advisory lock, so its route must keep the backend pinned for the lock's
	// lifetime (AdvisoryLockRoute rather than a plain Route). Derived by Plan.
	PinForAdvisoryLock bool

	// PinForLogicalReplicationSlot indicates the statement creates a logical
	// replication slot via pg_create_logical_replication_slot(...), so its
	// route must keep the backend pinned for the session's lifetime. Derived
	// by Plan.
	PinForLogicalReplicationSlot bool

	// PinForSetSeed indicates the statement calls setseed(...), so its route
	// must keep the backend pinned for the session's lifetime (see
	// protoutil.ReasonSetSeed). Derived by Plan.
	PinForSetSeed bool

	// RecheckForAdvisoryLock indicates the statement touches session-level
	// advisory locks (an acquire or a release), so the multipooler should
	// re-probe pg_locks afterward and unpin if none remain. It is a superset of
	// PinForAdvisoryLock: every acquire also wants a recheck (to catch a failed
	// pg_try_advisory_lock), and a bare release wants only the recheck. Derived
	// by Plan.
	RecheckForAdvisoryLock bool

	// RewriteCurrentSetting indicates the statement has a gateway-managed
	// current_setting call that must be rewritten to return the gateway value.
	// Derived by Plan from analysis.NeedsCurrentSettingRewrite so the routing
	// builders can gate the rewrite without re-walking the tree.
	RewriteCurrentSetting bool

	// Routing is the catalog snapshot and search path the statement is routed
	// against (see Routing). Unlike the fields above it is an input, set by the
	// caller, and it is set on the cacheable path too: a cached plan is valid
	// only for the plan_epoch of the snapshot it was built against, and the
	// plan cache key carries how the search path resolves names
	// (Routing.CacheKey). The zero value routes everything to the default
	// tablegroup.
	Routing Routing

	// target is where the statement is sent. Plan resolves it from Routing
	// before dispatch, so every planner it dispatches to reads it set.
	target routeTarget

	// State is the connection's session state. It exists for planning
	// functions whose plan shape depends on per-connection runtime state
	// rather than the statement's own AST, currently only
	// planVariableSetStmt's in-transaction SET gate, which reads
	// State.PendingBeginQuery to tell whether an earlier statement in the same
	// transaction has already run. nil is safe: it behaves like the signal is
	// unavailable.
	//
	// Only the non-cacheable VariableSetStmt dispatch reads State, so it never
	// needs populating on the cacheable path. State-conditional planning must
	// stay off any plan that can be served from the cache to a different
	// connection.
	State *handler.MultigatewayConnectionState
}

// Plan creates an execution plan for the given SQL query and AST.
//
// The planner analyzes the AST to determine query type and creates
// appropriate primitives. Uses PostgreSQL's utility.c dispatch pattern
// with switch on NodeTag for extensibility.
//
// Plan serves both query protocols identically. Both share the same dispatch
// and the same plan cache — the resulting plan's PortalStreamExecute /
// StreamExecute methods own the protocol-specific execution, so a Route, a
// gateway-local primitive, or a Sequence all behave correctly on either path.
//
// Supported statement types:
// - VariableSetStmt: SET/RESET commands → ApplySessionState
// - Regular queries: Route only
//
// Future phases will add more statement handlers for:
// - TransactionStmt: BEGIN/COMMIT/ROLLBACK
// - SelectStmt: Query optimization and sharding
// - InsertStmt/UpdateStmt/DeleteStmt: Write operations
func (p *Planner) Plan(
	sql string,
	stmt ast.Stmt,
	conn *server.Conn,
	opts PlanOptions,
) (*engine.Plan, error) {
	p.logger.Debug("planning query",
		"query", ast.LogSafeQuery(sql, stmt),
		"user", conn.User(),
		"database", conn.Database(),
		"default_tablegroup", p.defaultTableGroup,
		"statement_type", stmt.NodeTag())

	// unsafeConnection is the per-connection opt-out. It suppresses the
	// unsafe-statement rejections and pins+quarantines the backend. Because it
	// varies per connection, a statement planned under it must never be served
	// from the shared plan cache to another connection — the executor keeps
	// unsafe-connection sessions off the cache (see resolvePlan), so reading it
	// here stays sound.
	unsafeConnection := conn != nil && conn.UnsafeConnection()

	// Analyze the statement before dispatch: reject unsupported constructs
	// (Tier 2 statement types and blocklisted/misplaced FuncCalls) and gather
	// the planning signals — tracked set_config calls, advisory-lock pinning —
	// that the routing builders need. Running here (not in the executor) means
	// the plan cache short-circuits this whole pass: a cached plan is by
	// construction already analyzed and safe. The normalizer is configured to
	// preserve literals inside set_config calls so its args remain A_Const at
	// this point.
	analysis, err := analyzeStatement(stmt, unsafeConnection, p.admitsFailoverSlots())
	if err != nil {
		return nil, err
	}

	// A schema change is refused while a migration imports into the database.
	// No statement that changes the schema is cached (see isCacheable), so
	// this runs every time one is executed.
	if conn != nil {
		drop, err := p.checkImportDDL(stmt, conn.Database(), opts.State)
		if err != nil {
			return nil, err
		}
		if drop != nil {
			sql, stmt = drop.SqlString(), drop
		}
	}

	// Handle wrapped EXECUTE forms (EXPLAIN EXECUTE / CREATE TABLE AS EXECUTE)
	// before normal dispatch. The inner ExecuteStmt names a gateway-managed
	// prepared statement (e.g. "p") the backend session never sees;
	// tryUnwrapWrappedExecute substitutes the EXECUTE arguments into the prepared
	// body and splices the result in place of the ExecuteStmt, so `EXPLAIN EXECUTE
	// p(5)` runs as `EXPLAIN SELECT ...` — an ordinary query. See execute_unwrap.go.
	//
	// This runs on both protocols: on the extended protocol the resulting Route
	// forwards the rewritten SQL in place of the client's prepared statement.
	// An EXECUTE argument that is itself a bound parameter ($N) is rejected,
	// since arguments are substituted at plan time without the portal's values.
	if unwrappedPlan, err := p.tryUnwrapWrappedExecute(sql, stmt, conn, opts.Routing); err != nil {
		return nil, err
	} else if unwrappedPlan != nil {
		// A wrapped CREATE UNLOGGED TABLE ... AS EXECUTE returns here before the
		// main dispatch, so attach the failover warning on this path too.
		p.maybeWrapStatementWarning(sql, stmt, unwrappedPlan)
		unwrappedPlan.TablesUsed = ast.ExtractTablesUsed(stmt)
		unwrappedPlan.Type = planType(unwrappedPlan.Primitive, unwrappedPlan.ExecInfo)
		return unwrappedPlan, nil
	}

	// Fold the per-statement routing signals derived from the expression
	// analysis onto opts. These ride on ordinary queries that may simultaneously
	// do other things the planner tracks (e.g. set_config), so rather than
	// diverting to a dedicated path, the options are threaded into the normal
	// routing builders (planDefault / planSelectStmt), which fold them into
	// whatever plan they would otherwise produce.
	opts.PinForAdvisoryLock = analysis.AcquiresSessionAdvisoryLock
	opts.RecheckForAdvisoryLock = analysis.AcquiresSessionAdvisoryLock || analysis.ReleasesSessionAdvisoryLock
	opts.PinForLogicalReplicationSlot = analysis.CreatesLogicalReplicationSlot
	opts.PinForSetSeed = analysis.CallsSetSeed
	opts.RewriteCurrentSetting = analysis.NeedsCurrentSettingRewrite

	// Writes to a cluster view and definitions persisted over one are
	// rejected before dispatch; see CheckClusterViewStatement.
	if p.ClusterViewsEnabled() && engine.MayReferenceClusterView(sql) {
		if err := CheckClusterViewStatement(stmt); err != nil {
			return nil, err
		}
	}

	// Resolve where the statement runs from the tables it names. Statements
	// that keep a path of their own (see routesByTables) get the fallback.
	if opts.target, err = p.targetFor(stmt, conn, opts.Routing); err != nil {
		return nil, err
	}

	// Dispatch to appropriate planner function based on statement type
	// This follows PostgreSQL's utility.c pattern with switch on node tag
	var plan *engine.Plan

	switch stmt.NodeTag() {
	case ast.T_VariableSetStmt:
		plan, err = p.planVariableSetStmt(sql, stmt.(*ast.VariableSetStmt), conn, opts.State, opts.target)

	case ast.T_CopyStmt:
		plan, err = p.planCopyStmt(sql, stmt.(*ast.CopyStmt), opts)

	case ast.T_TransactionStmt:
		plan, err = p.planTransactionStmt(sql, stmt.(*ast.TransactionStmt), opts.target)

	case ast.T_VariableShowStmt:
		plan, err = p.planVariableShowStmt(sql, stmt.(*ast.VariableShowStmt), conn, opts.target)

	case ast.T_CreateConnectionStmt, ast.T_DropConnectionStmt,
		ast.T_ShowConnectionsStmt, ast.T_CreateMigrationStmt, ast.T_AlterMigrationStmt,
		ast.T_DropMigrationStmt:
		plan, err = p.planMigrationDDL(sql, stmt)

	case ast.T_PrepareStmt:
		plan, err = p.planPrepareStmt(sql, stmt.(*ast.PrepareStmt), opts)

	case ast.T_ExecuteStmt:
		plan, err = p.planExecuteStmt(sql, stmt.(*ast.ExecuteStmt), conn, opts)

	case ast.T_DeallocateStmt:
		plan, err = p.planDeallocateStmt(sql, stmt.(*ast.DeallocateStmt), opts.target)

	case ast.T_ListenStmt:
		return p.planListenStmt(sql, stmt.(*ast.ListenStmt))

	case ast.T_UnlistenStmt:
		return p.planUnlistenStmt(sql, stmt.(*ast.UnlistenStmt))

	case ast.T_NotifyStmt:
		return p.planNotifyStmt(sql)

	case ast.T_DiscardStmt:
		return p.planDiscardStmt(sql, stmt.(*ast.DiscardStmt), conn, opts.target)

	case ast.T_CreateStmt:
		if cs := stmt.(*ast.CreateStmt); cs.Relation != nil && cs.Relation.RelPersistence == ast.RELPERSISTENCE_TEMP {
			if err := p.noClusterView(sql, stmt); err != nil {
				return nil, err
			}
			return p.planTempTableCreation(sql, opts)
		}
		plan, err = p.planDefault(sql, stmt, conn, opts)

	case ast.T_CreateTableAsStmt:
		if cs := stmt.(*ast.CreateTableAsStmt); cs.Into != nil && cs.Into.Rel != nil && cs.Into.Rel.RelPersistence == ast.RELPERSISTENCE_TEMP {
			if err := p.noClusterView(sql, stmt); err != nil {
				return nil, err
			}
			return p.planTempTableCreation(sql, opts)
		}
		plan, err = p.planDefault(sql, stmt, conn, opts)

	case ast.T_CreateSeqStmt:
		// Temp sequences are session-scoped like temp tables: nextval/currval
		// on later statements must land on the same backend connection.
		if cs := stmt.(*ast.CreateSeqStmt); cs.Sequence != nil && cs.Sequence.RelPersistence == ast.RELPERSISTENCE_TEMP {
			if err := p.noClusterView(sql, stmt); err != nil {
				return nil, err
			}
			return p.planTempTableCreation(sql, opts)
		}
		plan, err = p.planDefault(sql, stmt, conn, opts)

	case ast.T_SelectStmt:
		ss := stmt.(*ast.SelectStmt)
		if into := ss.LeafIntoClause(); into != nil && into.Rel != nil && into.Rel.RelPersistence == ast.RELPERSISTENCE_TEMP {
			if err := p.noClusterView(sql, stmt); err != nil {
				return nil, err
			}
			return p.planTempTableCreation(sql, opts)
		}
		// multigres.stat_migration is a real Postgres view, so any query against it
		// would also resolve correctly through ordinary routing; the bypass below is
		// purely an optimization for the common "check status" shapes, not a
		// correctness requirement. Ordinary routing is held by the serving gate like
		// any other query, which defeats the one reason to query it: checking
		// migration progress while the target is NOT_SERVING, exactly when an
		// operator most wants to see it. A recognized shape answers directly via the
		// migrator RPC instead, bypassing the gate the same way CREATE/ALTER/DROP
		// MIGRATION already do; anything else falls through to planSelectStmt and the
		// real view.
		if p.migration != nil && engine.IsStatMigrationSelect(ss) {
			plan, err = p.planMigrationDDL(sql, stmt)
			break
		}
		plan, err = p.planSelectStmt(sql, ss, conn, analysis.SetConfigs, analysis.DynamicSetConfig, opts)

	case ast.T_ViewStmt:
		if vs := stmt.(*ast.ViewStmt); vs.View != nil && vs.View.RelPersistence == ast.RELPERSISTENCE_TEMP {
			if err := p.noClusterView(sql, stmt); err != nil {
				return nil, err
			}
			return p.planTempTableCreation(sql, opts)
		}
		plan, err = p.planDefault(sql, stmt, conn, opts)

	case ast.T_DeclareCursorStmt:
		dcs := stmt.(*ast.DeclareCursorStmt)
		if dcs.Options&ast.CURSOR_OPT_HOLD != 0 {
			if err := p.noClusterView(sql, stmt); err != nil {
				return nil, err
			}
			return p.planHoldCursorDeclare(sql, dcs, opts)
		}
		plan, err = p.planDefault(sql, stmt, conn, opts)

	case ast.T_ClosePortalStmt:
		return p.planClosePortalStmt(sql, stmt.(*ast.ClosePortalStmt), opts.target)

	case ast.T_CreateTableGroupStmt:
		return p.planCreateTableGroup(sql, stmt.(*ast.CreateTableGroupStmt))

	case ast.T_CreateForeignTableGroupStmt:
		return p.planCreateForeignTableGroup(sql, stmt.(*ast.CreateForeignTableGroupStmt))

	case ast.T_AlterForeignTableGroupStmt:
		return p.planAlterForeignTableGroup(sql, stmt.(*ast.AlterForeignTableGroupStmt))

	case ast.T_DropStmt:
		if ds := stmt.(*ast.DropStmt); ds.RemoveType == ast.OBJECT_TABLEGROUP || ds.RemoveType == ast.OBJECT_FOREIGN_TABLEGROUP {
			return p.planDropTableGroup(sql, ds)
		}
		plan, err = p.planDefault(sql, stmt, conn, opts)

	default:
		// Default: simple route to PostgreSQL
		plan, err = p.planDefault(sql, stmt, conn, opts)
	}

	if err != nil {
		return nil, err
	}

	if plan, err = p.wrapClusterViews(sql, stmt, plan); err != nil {
		return nil, err
	}

	p.maybeWrapStatementWarning(sql, stmt, plan)

	plan.ExecInfo.BoundTarget = boundToTarget(opts.target, plan.ExecInfo)
	plan.TablesUsed = ast.ExtractTablesUsed(stmt)
	plan.Type = planType(plan.Primitive, plan.ExecInfo)

	return plan, nil
}

// boundToTarget reports whether a statement must run on the target its plan
// names (see engine.PlanExecInfo.BoundTarget): it names tables, which are
// there, or it creates or uses session state, which the gateway keeps on the
// home tablegroup (a temporary table, a WITH HOLD cursor, a session
// advisory lock, a replication slot, the random seed). NOTIFY is bound where
// it is planned. Every other statement names nothing that
// ties it to a shard, and inside a transaction it runs where the transaction
// does.
func boundToTarget(target routeTarget, info engine.PlanExecInfo) bool {
	return target.namesTables ||
		engine.StatementReservesBackend(info) ||
		info.RecheckAdvisoryLocks
}

// maybeWrapStatementWarning prepends a WARNING notice to plan when stmt has
// pooling/replication semantics the user should know about at CREATE time:
// UNLOGGED relations (contents lost on failover) and ON login event triggers
// (fire per pooled backend, not per client session). Such statements route
// normally; the warning points the user at the relevant doc. The caller
// recomputes plan.Type afterwards.
func (p *Planner) maybeWrapStatementWarning(sql string, stmt ast.Stmt, plan *engine.Plan) {
	var warning engine.Primitive
	switch {
	case isUnloggedCreate(stmt):
		warning = engine.NewUnloggedTableWarning(sql)
	case isUnloggedSequenceCreate(stmt):
		warning = engine.NewUnloggedSequenceWarning(sql)
	case isLoginEventTriggerCreate(stmt):
		warning = engine.NewLoginEventTriggerWarning(sql)
	default:
		return
	}
	plan.Primitive = engine.NewSequence([]engine.Primitive{warning, plan.Primitive})
}

// isLoginEventTriggerCreate reports whether stmt is CREATE EVENT TRIGGER ... ON
// login. The parser lowercases the unquoted event name; EqualFold also covers
// the quoted "LOGIN" spelling.
func isLoginEventTriggerCreate(stmt ast.Stmt) bool {
	s, ok := stmt.(*ast.CreateEventTrigStmt)
	return ok && strings.EqualFold(s.EventName, "login")
}

// isUnloggedCreate reports whether stmt creates an UNLOGGED table, across the
// plain CREATE TABLE, CREATE TABLE AS, and SELECT INTO forms.
func isUnloggedCreate(stmt ast.Stmt) bool {
	switch s := stmt.(type) {
	case *ast.CreateStmt:
		return s.Relation != nil && s.Relation.RelPersistence == ast.RELPERSISTENCE_UNLOGGED
	case *ast.CreateTableAsStmt:
		return s.Into != nil && s.Into.Rel != nil && s.Into.Rel.RelPersistence == ast.RELPERSISTENCE_UNLOGGED
	case *ast.SelectStmt:
		into := s.LeafIntoClause()
		return into != nil && into.Rel != nil && into.Rel.RelPersistence == ast.RELPERSISTENCE_UNLOGGED
	}
	return false
}

// isUnloggedSequenceCreate reports whether stmt is CREATE UNLOGGED SEQUENCE.
func isUnloggedSequenceCreate(stmt ast.Stmt) bool {
	s, ok := stmt.(*ast.CreateSeqStmt)
	return ok && s.Sequence != nil && s.Sequence.RelPersistence == ast.RELPERSISTENCE_UNLOGGED
}

// checkTempSchemaQualifiedCreate rejects CREATE-type statements whose target is
// schema-qualified into the temporary namespace without the TEMP keyword
// (CREATE TABLE pg_temp.t, CREATE FUNCTION/DOMAIN/TYPE pg_temp.x ...).
// PostgreSQL resolves the persistence of such
// objects during parse analysis, not in the raw grammar this AST mirrors, so
// keyword-based temp detection (RELPERSISTENCE_TEMP) never sees them — the
// object would be created as a genuine temp table on an arbitrary pooled
// backend and be invisible to the session's next statement. CREATE TEMP TABLE
// pg_temp.t stays allowed: the keyword routes it through planTempTableCreation.
// pg_temp_N (a concrete backend namespace, meaningless to a pooled client) is
// covered by the prefix match. Runs pre-dispatch via analyzeStatement, wrapped
// EXPLAIN [ANALYZE] forms included.
func checkTempSchemaQualifiedCreate(stmt ast.Stmt) error {
	if es, ok := stmt.(*ast.ExplainStmt); ok {
		if inner, ok := es.Query.(ast.Stmt); ok {
			stmt = inner
		}
	}
	// Relations carry a RangeVar (whose TEMP keyword exempts them); functions,
	// domains, and types carry a qualified-name NodeList and have no TEMP
	// spelling at all — pg_temp qualification is their only temp-creating form.
	var rel *ast.RangeVar
	var qualified *ast.NodeList
	switch s := stmt.(type) {
	case *ast.CreateStmt:
		rel = s.Relation
	case *ast.CreateTableAsStmt:
		if s.Into != nil {
			rel = s.Into.Rel
		}
	case *ast.CreateSeqStmt:
		rel = s.Sequence
	case *ast.ViewStmt:
		rel = s.View
	case *ast.SelectStmt:
		if into := s.LeafIntoClause(); into != nil {
			rel = into.Rel
		}
	case *ast.CreateForeignTableStmt:
		// A distinct type wrapping CreateStmt — the exact-type case above
		// never matches it. pg_temp qualification is its only temp form.
		if s.Base != nil {
			rel = s.Base.Relation
		}
	case *ast.CreateFunctionStmt:
		qualified = s.FuncName
	case *ast.CreateDomainStmt:
		qualified = s.Domainname
	case *ast.CompositeTypeStmt:
		rel = s.Typevar
	case *ast.CreateEnumStmt:
		qualified = s.TypeName
	case *ast.CreateRangeStmt:
		qualified = s.TypeName
	case *ast.CreateStatsStmt:
		qualified = s.DefNames
	case *ast.CreateOpClassStmt:
		qualified = s.OpClassName
	case *ast.CreateOpFamilyStmt:
		qualified = s.OpFamilyName
	case *ast.CreateConversionStmt:
		qualified = s.ConversionName
	case *ast.DefineStmt:
		// Covers CREATE OPERATOR / AGGREGATE / COLLATION / base TYPE and the
		// text-search object family in one case.
		qualified = s.DefNames
	default:
		return nil
	}

	schema := ""
	switch {
	case rel != nil:
		if rel.RelPersistence == ast.RELPERSISTENCE_TEMP {
			return nil
		}
		schema = rel.SchemaName
	case qualified != nil && qualified.Len() >= 2:
		if s, ok := qualified.Items[qualified.Len()-2].(*ast.String); ok {
			schema = s.SVal
		}
	}
	if strings.HasPrefix(strings.ToLower(schema), "pg_temp") {
		return mterrors.NewFeatureNotSupported(
			"creating objects in pg_temp via schema qualification is not supported under connection pooling; use CREATE TEMP/TEMPORARY instead",
		)
	}
	return nil
}

// planTempTableCreation creates a plan that routes through a reserved
// connection with ReasonTempTable. The reservation ensures the temp table
// persists across queries on the same session.
//
// A temporary table lives on the home tablegroup: the catalog does not
// place it, so every later statement that names it is sent there. A statement
// that creates one from tables of another tablegroup is refused.
func (p *Planner) planTempTableCreation(sql string, opts PlanOptions) (*engine.Plan, error) {
	p.logger.Debug("planning temp table creation", "sql", sql)
	target := opts.target
	if err := p.requireFallbackTableGroup(target, opts.Routing, "a temporary table cannot be created from tables"); err != nil {
		return nil, err
	}
	plan := engine.NewPlan(sql, engine.NewRoute(target.tableGroup, target.shard, sql, nil))
	// The temp-table reservation is a static property of the plan: it routes as
	// a plain Route, but ExecInfo.TempTable tells the executor to reserve a
	// connection with ReasonTempTable.
	plan.ExecInfo.TempTable = true
	plan.ExecInfo.BoundTarget = boundToTarget(target, plan.ExecInfo)
	plan.Type = engine.PlanTypeTempTableRoute
	return plan, nil
}

// requireFallbackTableGroup refuses, with 0A000, a statement whose tables are
// outside the fallback tablegroup when the statement leaves session state
// behind: later statements that use that state name no table of the
// tablegroup, so they would be sent to the fallback one and not find it.
func (p *Planner) requireFallbackTableGroup(target routeTarget, routing Routing, what string) error {
	fallback, err := p.fallbackTarget(routing)
	if err != nil || target.tableGroup == fallback.tableGroup {
		return err
	}
	return mterrors.NewFeatureNotSupported(fmt.Sprintf(
		"%s of tablegroup %q: it is kept on the %q tablegroup", what, target.tableGroup, fallback.tableGroup))
}

// planHoldCursorDeclare creates a plan for `DECLARE ... WITH HOLD` cursors.
// WITH HOLD promotes the cursor to session-level state that must survive
// COMMIT; the cursor name is pinned on the reserved backend connection via
// ReasonPortal so the multipooler does not return the backend to the pool
// when the surrounding transaction commits.
//
// The cursor outlives its transaction, and FETCH and CLOSE name no table, so
// a WITH HOLD cursor over tables outside the home tablegroup is refused.
func (p *Planner) planHoldCursorDeclare(sql string, stmt *ast.DeclareCursorStmt, opts PlanOptions) (*engine.Plan, error) {
	p.logger.Debug("planning DECLARE WITH HOLD cursor",
		"cursor", stmt.PortalName, "sql", sql)
	target := opts.target
	if err := p.requireFallbackTableGroup(target, opts.Routing, "a WITH HOLD cursor cannot read tables"); err != nil {
		return nil, err
	}
	route := engine.NewHoldCursorRoute(target.tableGroup, target.shard, sql, stmt.PortalName)
	plan := engine.NewPlan(sql, route)
	// The cursor name to pin is known at plan time, so it rides on the cached
	// plan's ExecInfo; HoldCursorRoute forwards it to the reservation.
	plan.ExecInfo.PinPortals = []string{stmt.PortalName}
	plan.ExecInfo.BoundTarget = boundToTarget(target, plan.ExecInfo)
	plan.Type = engine.PlanTypeHoldCursorRoute
	return plan, nil
}

// planClosePortalStmt creates a plan for `CLOSE <name>` / `CLOSE ALL`. The
// CloseCursorRoute forwards the CLOSE to PostgreSQL on the existing reserved
// backend and, when the named cursor was a `WITH HOLD` pin, asks the
// multipooler to drop the corresponding entry from the reserved
// connection's portal set. target is the home tablegroup's shard, where
// planHoldCursorDeclare pinned the cursor.
func (p *Planner) planClosePortalStmt(sql string, stmt *ast.ClosePortalStmt, target routeTarget) (*engine.Plan, error) {
	p.logger.Debug("planning CLOSE cursor", "cursor", stmt.PortalName, "sql", sql)
	var route *engine.CloseCursorRoute
	if stmt.PortalName == "" {
		route = engine.NewCloseAllCursorRoute(target.tableGroup, target.shard, sql)
	} else {
		route = engine.NewCloseCursorRoute(target.tableGroup, target.shard, sql, stmt.PortalName)
	}
	plan := engine.NewPlan(sql, route)
	plan.Type = engine.PlanTypeCloseCursorRoute
	return plan, nil
}

// planDefault creates a simple route plan for queries without special handling.
// This is the fallback for most SQL statements. Advisory-lock pinning and
// logical-replication-slot pinning, when the statement touches either, ride on
// the plan's ExecInfo (see execInfoFromOpts) rather than a dedicated routing
// primitive.
func (p *Planner) planDefault(sql string, stmt ast.Stmt, conn *server.Conn, opts PlanOptions) (*engine.Plan, error) {
	prim, err := p.routePrimitive(sql, stmt, opts)
	if err != nil {
		return nil, err
	}
	plan := engine.NewPlan(sql, prim)
	plan.ExecInfo = execInfoFromOpts(opts)

	p.logger.Debug("created default route plan",
		"plan", plan.String(),
		"tablegroup", opts.target.tableGroup)
	return plan, nil
}

// applyRouteRewrites applies opts.RewriteCurrentSetting if required, in a
// single place both route-building paths (routePrimitive and planSelectStmt)
// share, so a second rewrite that also needs to run at this layer only needs
// to be added here once rather than in both callers in lockstep.
//
// A gateway-managed current_setting call is rewritten out so it returns the
// gateway-owned value (see rewriteGatewayManagedCurrentSetting); reads
// carries the synthetic value slots a GatewayManagedValueRoute must fill
// from gateway state at execute time.
//
// stmt may already be a rewritten clone from an earlier, caller-specific pass
// (planSelectStmt's gateway-managed set_config rewrite runs before this).
// rewrote is false, and routeAST == stmt, when the rewrite didn't apply — it
// is set only when the rewrite is actually required, so the common case
// never walks the tree here.
func applyRouteRewrites(stmt ast.Stmt, opts PlanOptions) (routeAST ast.Stmt, reads []engine.GatewayManagedSettingRead, rewrote bool, err error) {
	routeAST = stmt
	if opts.RewriteCurrentSetting {
		rewritten, csReads, err := rewriteGatewayManagedCurrentSetting(routeAST)
		if err != nil {
			return nil, nil, false, err
		}
		if rewritten != nil {
			routeAST, reads, rewrote = rewritten, csReads, true
		}
	}
	return routeAST, reads, rewrote, nil
}

// routePrimitive builds the leading Route for a query, applying whichever
// rewrites analysis flagged as required (see applyRouteRewrites). If no
// rewrite applies, this is a plain Route over the original statement;
// otherwise the Route is built from the rewritten AST's own deparse and
// wrapped in a GatewayManagedValueRoute when there are synthetic value slots
// to fill at execute time.
func (p *Planner) routePrimitive(sql string, stmt ast.Stmt, opts PlanOptions) (engine.Primitive, error) {
	routeAST, reads, rewrote, err := applyRouteRewrites(stmt, opts)
	if err != nil {
		return nil, err
	}
	target := opts.target
	if !rewrote {
		return engine.NewRoute(target.tableGroup, target.shard, sql, stmt), nil
	}
	route := engine.NewRoute(target.tableGroup, target.shard, routeAST.SqlString(), routeAST)
	if len(reads) > 0 {
		return engine.NewGatewayManagedValueRoute(route, nil, reads), nil
	}
	return route, nil
}

// execInfoFromOpts derives the plan-level reservation directives for a
// statement from the per-call PlanOptions the analysis pass already computed.
//
// Advisory locks: tracked on RecheckForAdvisoryLock (the superset): an
// acquire wants both a pin and a recheck, a bare release wants only the
// recheck — so the pin is carried separately and a release does not reserve a
// connection.
//
// Logical replication slot creation and setseed(...): acquire-only, no
// recheck; they mirror TempTable rather than the advisory-lock pattern (see
// PlanExecInfo.LogicalReplicationSlot's and PlanExecInfo.SetSeed's doc
// comments for why).
//
// The zero value (no advisory, no slot creation, no setseed) is the common case.
func execInfoFromOpts(opts PlanOptions) engine.PlanExecInfo {
	return engine.PlanExecInfo{
		AdvisoryLock:           opts.PinForAdvisoryLock,
		RecheckAdvisoryLocks:   opts.RecheckForAdvisoryLock,
		LogicalReplicationSlot: opts.PinForLogicalReplicationSlot,
		SetSeed:                opts.PinForSetSeed,
	}
}

// SetDefaultTableGroup updates the default tablegroup for routing.
// This allows dynamic configuration changes.
func (p *Planner) SetDefaultTableGroup(tableGroup string) {
	p.defaultTableGroup = tableGroup
	p.logger.Info("default tablegroup updated", "tablegroup", tableGroup)
}

// GetDefaultTableGroup returns the current default tablegroup.
func (p *Planner) GetDefaultTableGroup() string {
	return p.defaultTableGroup
}

// planType returns the observability label for a plan. Temp-table and
// advisory-lock routing no longer have dedicated primitive types — they are a
// plain Route plus ExecInfo — so the label for a Route is refined from the
// plan's ExecInfo to preserve the previous TempTableRoute / AdvisoryLockRoute
// labels in spans and query logs.
func planType(p engine.Primitive, info engine.PlanExecInfo) string {
	if _, ok := p.(*engine.Route); ok {
		switch {
		case info.TempTable:
			return engine.PlanTypeTempTableRoute
		case info.LogicalReplicationSlot:
			return engine.PlanTypeLogicalReplicationSlotRoute
		case info.SetSeed:
			return engine.PlanTypeSetSeedRoute
		case info.AdvisoryLock || info.RecheckAdvisoryLocks:
			return engine.PlanTypeAdvisoryLockRoute
		}
	}
	return primitiveName(p)
}

// primitiveName returns a short string identifying the primitive type.
// Used for observability (span attributes and query logs).
func primitiveName(p engine.Primitive) string {
	switch p.(type) {
	case *engine.Route:
		return engine.PlanTypeRoute
	case *engine.HoldCursorRoute:
		return engine.PlanTypeHoldCursorRoute
	case *engine.CloseCursorRoute:
		return engine.PlanTypeCloseCursorRoute
	case *engine.ClusterViewRoute:
		return engine.PlanTypeClusterViewRoute
	case *engine.TransactionPrimitive:
		return engine.PlanTypeTransaction
	case *engine.CopyStatement:
		return engine.PlanTypeCopyStatement
	case *engine.ApplySessionState:
		return engine.PlanTypeApplySessionState
	case *engine.ResolveTrackSetConfig:
		return engine.PlanTypeResolveTrackSetConfig
	case *engine.GatewaySessionState:
		return engine.PlanTypeGatewaySessionState
	case *engine.GatewayShowVariable:
		return engine.PlanTypeGatewayShowVariable
	case *engine.ListenNotifyPrimitive:
		return engine.PlanTypeListenNotify
	case *engine.Sequence:
		return engine.PlanTypeSequence
	case *engine.TableGroupDDL, *engine.ForeignTableGroupTables:
		return engine.PlanTypeTableGroupDDL
	default:
		return engine.PlanTypeUnknown
	}
}

// planListenStmt creates a ListenNotify primitive for LISTEN.
func (p *Planner) planListenStmt(sql string, stmt *ast.ListenStmt) (*engine.Plan, error) {
	return engine.NewPlan(sql, engine.NewListenPrimitive(stmt.Conditionname, sql)), nil
}

// planUnlistenStmt creates a ListenNotify primitive for UNLISTEN.
func (p *Planner) planUnlistenStmt(sql string, stmt *ast.UnlistenStmt) (*engine.Plan, error) {
	if stmt.Conditionname == "*" || stmt.Conditionname == "" {
		return engine.NewPlan(sql, engine.NewUnlistenAllPrimitive(sql)), nil
	}
	return engine.NewPlan(sql, engine.NewUnlistenPrimitive(stmt.Conditionname, sql)), nil
}

// planNotifyStmt routes NOTIFY to the default table group as a regular query.
// The gateway listens for notifications on the default tablegroup only, so
// NOTIFY is bound to it: in a transaction that runs on another tablegroup it
// is refused rather than delivered where nobody listens.
func (p *Planner) planNotifyStmt(sql string) (*engine.Plan, error) {
	plan := engine.NewPlan(sql, engine.NewRoute(p.defaultTableGroup, constants.DefaultShard, sql, nil))
	plan.ExecInfo.BoundTarget = true
	return plan, nil
}
