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

package engine

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/pgsettings"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// ApplySessionState records a SET/RESET in the gateway's local session-settings
// tracker. The pool propagates the tracked settings to a backend on the next
// query via ApplySettings, so the change survives pool rotation.
//
// This primitive does NOT validate against PostgreSQL — it only records state.
// Validation is the planner's job: a real `SET var = value` is planned as
// Sequence[ValidateSetting, ApplySessionState] (see planner.planVariableSetStmt).
// The ValidateSetting step runs set_config(..., is_local := true) on a backend so
// an invalid name/value errors at SET time (but leaves no backend state behind),
// and this primitive runs only if that succeeded — recording the setting and
// emitting CommandComplete("SET"). A silent variant of this primitive is also
// used for `SELECT set_config(...)` (see planner.planSelectStmt), where the
// paired Route owns the client response.
//
// RESET/RESET ALL run through this primitive directly (no backend round-trip):
// the variable is removed from SessionSettings, and on the next query the merged
// settings (SessionSettings overlaid on StartupParams) fall back to the
// startup/default value.
type ApplySessionState struct {
	// VariableStmt is the SET/RESET statement from the AST.
	VariableStmt *ast.VariableSetStmt

	// Query is the original SQL string.
	Query string

	// SilentTracking, when true, updates SessionSettings but does NOT invoke
	// the callback. Used inside a Sequence where a sibling primitive (like
	// Route) owns the client-facing result — if both called back, the client
	// would see a stray CommandComplete after the real row data. This is
	// the shape a `SELECT set_config(...)` plan takes: a Route sends the query
	// to PG and streams the result first, then silent tracking records the state.
	SilentTracking bool

	// BindRefs, when non-nil, marks this primitive as a deferred-resolution
	// set_config(): name, value, and/or is_local are resolved at execute
	// time before SessionSettings is updated. Nil-valued fields use the
	// literal already in VariableStmt.Name / Args[0] / VariableStmt.IsLocal.
	//
	// Two resolution sources, one per protocol path:
	//   - PortalStreamExecute decodes the portal's wire-protocol Bind values
	//     (extended-protocol `SELECT set_config($1, ...)`).
	//   - StreamExecute resolves against the normalizer-extracted bindVars
	//     (simple protocol: ast.Normalize parameterizes the value of a
	//     set_config(..., true) call, so the cached plan for a gateway-managed
	//     variable carries a ValueParam that must be re-resolved from each
	//     execution's literals — never baked into the plan).
	//
	// Set automatically by NewApplySessionStateFromBind.
	BindRefs *BoundSetConfigRefs

	// FlatValue is set when VariableStmt was synthesized from a set_config()
	// call, whose value argument is already the flat string PostgreSQL stores.
	// It is then tracked as written. The arguments of a real SET are
	// flattened as PostgreSQL flattens them (see FlattenSetArgs), which quotes
	// the elements of a list setting such as search_path.
	//
	// Set automatically by NewApplySessionStateFromBind. The planner sets it
	// on the primitive of a set_config() call with literal arguments.
	FlatValue bool
}

// setValue returns the value the statement assigns, as PostgreSQL stores it.
func (s *ApplySessionState) setValue() string {
	quote := !s.FlatValue && pgsettings.IsListQuoteGUC(s.VariableStmt.Name)
	return flattenArgs(s.VariableStmt.Args, quote)
}

// BoundSetConfigRefs carries the ParamRef-to-portal-bind mapping for a
// set_config(...) call whose name, value, or is_local was supplied as a
// wire-protocol bound parameter. Each *ast.ParamRef field is the parser-
// produced ParamRef for the corresponding set_config slot, or nil when
// that slot was already a literal in the AST.
//
// is_local literals don't need to be carried here: they are baked into the
// synthetic VariableStmt at plan time, so IsLocalParam == nil means "use
// VariableStmt.IsLocal" — false for a literal-false call, true only for a
// gateway-managed set_config(..., true), which the planner tracks as a
// transaction-local override (an ordinary literal-true call produces no
// setConfigCall at all). Both execute paths fall back to that field.
type BoundSetConfigRefs struct {
	NameParam    *ast.ParamRef
	ValueParam   *ast.ParamRef
	IsLocalParam *ast.ParamRef
}

// NewApplySessionState creates a new ApplySessionState primitive.
func NewApplySessionState(sql string, stmt *ast.VariableSetStmt) *ApplySessionState {
	return &ApplySessionState{
		VariableStmt: stmt,
		Query:        sql,
	}
}

// NewApplySessionStateSilent creates an ApplySessionState that updates the
// tracker without emitting anything to the client. Intended for use inside a
// Sequence where a Route primitive owns the client-facing response — see
// planner.planSelectStmt for the `SELECT set_config(...), * FROM t` case.
func NewApplySessionStateSilent(sql string, stmt *ast.VariableSetStmt) *ApplySessionState {
	return &ApplySessionState{
		VariableStmt:   stmt,
		Query:          sql,
		SilentTracking: true,
	}
}

// NewApplySessionStateFromBind creates a silent ApplySessionState whose
// name, value, or is_local will be resolved from the portal's Bind values
// at execute time. The synthetic VariableStmt holds bind-placeholder
// strings (e.g. "__bind_$1__") in the slots that refs marks as bound; the
// placeholders are overwritten at execute time and exist only to keep
// SqlString-based debug output structurally valid.
//
// Always silent: a bound set_config is only emitted as part of the
// Sequence[Route, ApplySessionState] plan, where the Route owns the
// client-facing CommandComplete. Its value is set_config's flat string
// (FlatValue).
func NewApplySessionStateFromBind(sql string, stmt *ast.VariableSetStmt, refs *BoundSetConfigRefs) *ApplySessionState {
	return &ApplySessionState{
		VariableStmt:   stmt,
		Query:          sql,
		SilentTracking: true,
		BindRefs:       refs,
		FlatValue:      true,
	}
}

// PortalStreamExecute handles SET/RESET on the extended-protocol path.
//
// Two modes:
//   - BindRefs == nil: the primitive carries literal arguments only, so the
//     portal's binds are irrelevant; delegate to StreamExecute. This is the
//     simple/literal SET/RESET shape and the
//     `SELECT set_config('lit', 'lit', false)` Sequence step.
//   - BindRefs != nil: name/value/is_local must be decoded from the
//     portal's wire-protocol Bind values before SessionSettings is updated.
//     Reached only via the `SELECT set_config($1, ...)` Sequence step.
func (s *ApplySessionState) PortalStreamExecute(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	portalInfo *preparedstatement.PortalInfo,
	_ int32,
	_ bool,
	info PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	if s.BindRefs != nil {
		// No reported-settings wrapping here: a bound set_config is always a
		// silent tracker (NewApplySessionStateFromBind), so applyTracked returns
		// before the callback and the paired Route owns the client response.
		return s.executeSetWithBinds(ctx, conn, state, portalInfo, callback)
	}
	// Forward info so StreamExecute can attach any GUC_REPORT values a preceding
	// ValidateSetting captured — this is the branch a real SET takes.
	return s.StreamExecute(ctx, exec, conn, state, nil, info, callback)
}

// setConfigParamResolver is the small protocol-specific layer for resolving
// bound set_config(...) arguments. The executeSetWithResolvedParams helper owns
// the shared is_local -> name -> GMV guard -> value -> applyTracked flow, while
// each caller supplies how ParamRefs are decoded for its protocol path.
// resolveText reports a NULL bind via isNull rather than an error: set_config
// is not STRICT, so a NULL value resets the parameter (see resolveSetConfig).
type setConfigParamResolver struct {
	resolveBool func(ref *ast.ParamRef, what string) (bool, error)
	resolveText func(ref *ast.ParamRef, what string) (value string, isNull bool, err error)
}

// executeSetWithBinds resolves name/value/is_local from the portal's binds
// and conditionally updates SessionSettings.
//
// Errors (NULL bind, unsupported OID, out-of-range ParamRef) propagate up
// through the Sequence, which aborts before the Route fires.
func (s *ApplySessionState) executeSetWithBinds(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	portalInfo *preparedstatement.PortalInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	return s.executeSetWithResolvedParams(ctx, conn, state, portalSetConfigResolver(portalInfo), callback)
}

func portalSetConfigResolver(portalInfo *preparedstatement.PortalInfo) setConfigParamResolver {
	return setConfigParamResolver{
		resolveBool: func(ref *ast.ParamRef, what string) (bool, error) {
			return preparedstatement.DecodeBindAsBool(portalInfo, ref, what)
		},
		resolveText: func(ref *ast.ParamRef, what string) (string, bool, error) {
			return preparedstatement.DecodeBindAsTextOrNull(portalInfo, ref, what)
		},
	}
}

// executeSetWithNormalizedBinds is StreamExecute's counterpart to
// executeSetWithBinds: it resolves the bound set_config slots from the
// normalizer-extracted bindVars instead of a portal's wire-protocol Bind
// values. Reached on the simple-protocol cacheable path, where ast.Normalize
// parameterizes the value of a gateway-managed set_config(..., true) call —
// the plan is cached by its normalized SQL, so every execution must
// re-resolve the value from that execution's literals.
func (s *ApplySessionState) executeSetWithNormalizedBinds(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	bindVars []*ast.A_Const,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	return s.executeSetWithResolvedParams(ctx, conn, state, normalizedSetConfigResolver(bindVars), callback)
}

func normalizedSetConfigResolver(bindVars []*ast.A_Const) setConfigParamResolver {
	return setConfigParamResolver{
		resolveBool: func(ref *ast.ParamRef, what string) (bool, error) {
			c, err := normalizedBindConst(bindVars, ref, what)
			if err != nil {
				return false, err
			}
			if c.Isnull {
				return false, mterrors.NewFeatureNotSupported(fmt.Sprintf("%s ($%d) cannot be NULL", what, ref.Number))
			}
			b, ok := c.Val.(*ast.Boolean)
			if !ok {
				return false, mterrors.NewFeatureNotSupported(fmt.Sprintf(
					"%s ($%d) must be a boolean literal", what, ref.Number))
			}
			return b.BoolVal, nil
		},
		resolveText: func(ref *ast.ParamRef, what string) (string, bool, error) {
			c, err := normalizedBindConst(bindVars, ref, what)
			if err != nil {
				return "", false, err
			}
			if c.Isnull {
				return "", true, nil
			}
			return extractConstValue(c), false, nil
		},
	}
}

type resolvedSetConfig struct {
	name        string
	value       string
	isLocal     bool
	shouldTrack bool

	// isReset marks a resolved call whose value came back NULL. set_config is
	// not STRICT: PostgreSQL clears the parameter and returns the restored
	// default, so the tracker must REMOVE the entry rather than write a value
	// — otherwise pool replay would keep asserting the stale one. Only set
	// alongside shouldTrack.
	isReset bool
}

// noteUntrackedLocalSetting records, for a set_config(..., true) the gateway
// forwards without tracking its value, what the gateway can no longer know
// until the transaction ends. Today that is search_path, which unqualified
// table names are routed with (see
// handler.MultigatewayConnectionState.MarkSearchPathSetLocally). Outside a
// transaction a local setting lasts only for its own statement and nothing is
// recorded.
func noteUntrackedLocalSetting(conn *server.Conn, state *handler.MultigatewayConnectionState, resolved resolvedSetConfig) {
	if !resolved.isLocal || state == nil || conn == nil || !conn.IsInTransaction() {
		return
	}
	if strings.EqualFold(resolved.name, "search_path") {
		state.MarkSearchPathSetLocally()
	}
}

// resolveSetConfig owns the protocol-independent set_config bind flow: resolve
// is_local first because it decides whether tracking happens at all, resolve
// name next so the gateway-managed guard can run, and resolve the value only
// when a tracker write will actually fire.
func (s *ApplySessionState) resolveSetConfig(resolver setConfigParamResolver) (resolvedSetConfig, error) {
	// is_local resolves from the bound value when present; otherwise it falls
	// back to the literal baked into the synthetic VariableStmt (true only for a
	// gateway-managed set_config(..., true) — see planner.syntheticSetStmt).
	isLocal := s.VariableStmt.IsLocal
	if s.BindRefs.IsLocalParam != nil {
		b, err := resolver.resolveBool(s.BindRefs.IsLocalParam, "set_config is_local argument")
		if err != nil {
			return resolvedSetConfig{}, err
		}
		isLocal = b
	}

	name := s.VariableStmt.Name
	if s.BindRefs.NameParam != nil {
		v, isNull, err := resolver.resolveText(s.BindRefs.NameParam, "set_config name argument")
		if err != nil {
			return resolvedSetConfig{}, err
		}
		if isNull {
			// PostgreSQL rejects a NULL name too ("SET requires parameter
			// name"), so this is a rejection either way — no fidelity lost.
			return resolvedSetConfig{}, mterrors.NewFeatureNotSupported(
				"set_config name argument cannot be NULL")
		}
		name = v
		// A parameter-bound name resolving to a gateway-managed variable is
		// invisible to the planner's rewrite, so the paired Route runs the
		// set_config on the backend. That is safe only when it runs
		// transaction-locally and reverts:
		//   - is_local=true runs verbatim (transaction-scoped), so it reverts and
		//     never persists on a pooled backend. Allowed: this resolution falls
		//     through to the tracker, prepareTrackedSetActionWithExchange applies
		//     the value to gateway state (so SHOW and the gateway's own deadline
		//     enforcement stay correct), and PostgreSQL returns the same canonical
		//     value the client sees. This is PostgREST's role-setting form
		//     set_config($1, $2, true) with $1='statement_timeout'.
		//   - is_local=false would, on a *pinned* session, run verbatim on the
		//     reserved backend and persist there — no cross-client leak (the
		//     backend is dedicated), but a later gateway-intercepted change would
		//     not reach it, so it could drift. Forcing the reverted route there
		//     needs cross-primitive plumbing we don't have yet, so fail closed for
		//     now; a literal name is the supported spelling for a session-scoped
		//     change. Relax when session-scoped dynamic-name GMVs are needed.
		if handler.IsGatewayManagedVariable(name) && !isLocal {
			return resolvedSetConfig{}, mterrors.NewFeatureNotSupported(
				fmt.Sprintf("set_config with a parameter-bound name resolving to gateway-managed variable %q is only supported with is_local=true; use a literal name for a session-scoped change", name))
		}
		// Unlike a gateway-managed variable, a bound name that resolves to a
		// cluster-restricted GUC (synchronous_commit) IS still rejected: the
		// plan-time guard only sees literal names, so the resolved name is
		// re-checked here, during the Sequence's prepare phase — before the paired
		// Route reaches the backend.
		if err := pgsettings.RestrictedGUCError(name); err != nil {
			return resolvedSetConfig{}, err
		}
	}

	// search_path is value-restricted: pg_temp in it would silently taint the
	// pooled backend (see pgsettings.RejectTempSchemaSearchPath). Checked here —
	// before the transaction-scoped early return below — because with a bound
	// name or value this is the first point where both are known, and an error
	// aborts the Sequence before the paired Route reaches the backend.
	if strings.EqualFold(name, "search_path") {
		value := s.setValue()
		valueIsNull := false
		if s.BindRefs.ValueParam != nil {
			v, isNull, err := resolver.resolveText(s.BindRefs.ValueParam, "set_config value argument")
			if err != nil {
				return resolvedSetConfig{}, err
			}
			value, valueIsNull = v, isNull
		}
		// A NULL value resets search_path to its default. That default is
		// server/admin configuration — the same value a freshly dialed backend
		// starts with — never a client-supplied string, so there is nothing
		// here that could smuggle in pg_temp and nothing to vet.
		if !valueIsNull {
			if err := pgsettings.RejectTempSchemaSearchPath(value); err != nil {
				return resolvedSetConfig{}, err
			}
		}
	}

	// A transaction-scoped set_config of an ordinary (non-gateway-managed)
	// variable is owned by PostgreSQL via the paired Route — the gateway
	// tracks nothing and can skip resolving the value. Gateway-managed
	// variables fall through so the transaction-local override is applied to
	// gateway state.
	if isLocal && !handler.IsGatewayManagedVariable(name) {
		return resolvedSetConfig{name: name, isLocal: true, shouldTrack: false}, nil
	}

	value := s.setValue()
	if s.BindRefs.ValueParam != nil {
		v, isNull, err := resolver.resolveText(s.BindRefs.ValueParam, "set_config value argument")
		if err != nil {
			return resolvedSetConfig{}, err
		}
		if isNull {
			// set_config(name, NULL, false) resets the parameter. Gateway-managed
			// variables are excluded: the gateway owns their value, and there is
			// no per-variable reset primitive for them — fail closed rather than
			// leave gateway state guessing (RESET <name> is the supported form).
			if handler.IsGatewayManagedVariable(name) {
				return resolvedSetConfig{}, mterrors.NewFeatureNotSupported(fmt.Sprintf(
					"set_config(%q, NULL, ...) is not supported under connection pooling; use RESET %s", name, name))
			}
			return resolvedSetConfig{name: name, isLocal: isLocal, shouldTrack: true, isReset: true}, nil
		}
		value = v
	}

	return resolvedSetConfig{
		name:        name,
		value:       value,
		isLocal:     isLocal,
		shouldTrack: true,
	}, nil
}

// executeSetWithResolvedParams resolves bound set_config slots and applies the
// resulting tracker update immediately.
func (s *ApplySessionState) executeSetWithResolvedParams(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	resolver setConfigParamResolver,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	resolved, err := s.resolveSetConfig(resolver)
	if err != nil {
		return err
	}
	if !resolved.shouldTrack {
		noteUntrackedLocalSetting(conn, state, resolved)
		return nil
	}
	if resolved.isReset {
		// Bound value resolved to NULL: PostgreSQL cleared the parameter, so
		// drop the tracked entry instead of writing one. A bound set_config is
		// always a silent tracker (the paired Route owns the client response),
		// so there is no callback to emit here.
		resetTrackedSessionVariable(state, resolved.name)
		return nil
	}
	return s.applyTracked(ctx, conn, state, resolved.name, resolved.value, resolved.isLocal, callback)
}

// normalizedBindConst returns the normalizer-extracted literal that ref
// points at. ParamRef numbers are 1-based positions into bindVars (the
// normalizer mints them from a single counter; ast.ReconstructSQL uses the
// same mapping for the Route's SQL reconstruction). An out-of-range
// reference means the statement carried a user-typed $N the normalizer
// never extracted a literal for — invalid in the simple protocol, so fail here
// before any gateway state is written.
func normalizedBindConst(bindVars []*ast.A_Const, ref *ast.ParamRef, what string) (*ast.A_Const, error) {
	idx := ref.Number - 1 // ParamRef is 1-based
	if idx < 0 || idx >= len(bindVars) {
		return nil, mterrors.NewFeatureNotSupported(fmt.Sprintf(
			"%s references parameter $%d but the statement carries %d normalized literal(s)",
			what, ref.Number, len(bindVars)))
	}
	c := bindVars[idx]
	if c == nil {
		return nil, mterrors.NewFeatureNotSupported(fmt.Sprintf("%s ($%d) cannot be NULL", what, ref.Number))
	}
	// A NULL literal is returned as-is (c.Isnull); each caller applies its own
	// NULL policy — resolveBool still rejects, resolveText maps it to a reset.
	return c, nil
}

func (s *ApplySessionState) prepareStreamSilentTrackingAction(
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	bindVars []*ast.A_Const,
	exchange *SequenceExchange,
) (silentTrackingAction, bool, error) {
	if !s.SilentTracking {
		return silentTrackingAction{}, false, nil
	}
	return s.prepareSilentTrackingAction(conn, state, exchange, func() (resolvedSetConfig, error) {
		if s.BindRefs != nil {
			return s.resolveSetConfig(normalizedSetConfigResolver(bindVars))
		}
		return resolvedSetConfig{
			name:        s.VariableStmt.Name,
			value:       s.setValue(),
			isLocal:     s.VariableStmt.IsLocal,
			shouldTrack: true,
		}, nil
	})
}

func (s *ApplySessionState) preparePortalSilentTrackingAction(
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	portalInfo *preparedstatement.PortalInfo,
	exchange *SequenceExchange,
) (silentTrackingAction, bool, error) {
	if !s.SilentTracking {
		return silentTrackingAction{}, false, nil
	}
	return s.prepareSilentTrackingAction(conn, state, exchange, func() (resolvedSetConfig, error) {
		if s.BindRefs != nil {
			return s.resolveSetConfig(portalSetConfigResolver(portalInfo))
		}
		return resolvedSetConfig{
			name:        s.VariableStmt.Name,
			value:       s.setValue(),
			isLocal:     s.VariableStmt.IsLocal,
			shouldTrack: true,
		}, nil
	})
}

func (s *ApplySessionState) prepareSilentTrackingAction(
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	exchange *SequenceExchange,
	resolveSet func() (resolvedSetConfig, error),
) (silentTrackingAction, bool, error) {
	switch s.VariableStmt.Kind {
	case ast.VAR_SET_VALUE:
		resolved, err := resolveSet()
		if err != nil {
			return silentTrackingAction{}, true, err
		}
		if !resolved.shouldTrack {
			noteUntrackedLocalSetting(conn, state, resolved)
			return silentTrackingAction{apply: func() {}}, true, nil
		}
		if resolved.isReset {
			// Bound value resolved to NULL: PostgreSQL cleared the parameter,
			// so mirror the RESET branch below and drop the tracked entry.
			name := resolved.name
			return silentTrackingAction{
				apply: func() { resetTrackedSessionVariable(state, name) },
			}, true, nil
		}
		action, err := prepareTrackedSetActionWithExchange(conn, state, resolved.name, resolved.value, resolved.isLocal, exchange)
		if err != nil {
			return silentTrackingAction{}, true, err
		}
		return silentTrackingAction{apply: action}, true, nil
	case ast.VAR_SET_DEFAULT, ast.VAR_RESET:
		// RESET removes the setting from the physical backend. Record that actual
		// state, not the gateway's startup fallback: the next checkout will then
		// reapply any client startup value before executing its query.
		name := s.VariableStmt.Name
		return silentTrackingAction{
			apply: func() { resetTrackedSessionVariable(state, name) },
		}, true, nil
	case ast.VAR_RESET_ALL:
		return silentTrackingAction{
			apply: func() {
				resetAllSessionVariablesPreservingRoleAuth(state)
				state.ResetGatewayManagedVariables()
			},
		}, true, nil
	default:
		return silentTrackingAction{}, true, mterrors.NewFeatureNotSupported(fmt.Sprintf("SET/RESET kind %d is not supported", s.VariableStmt.Kind))
	}
}

// StreamExecute handles the SET/RESET command.
//
// bindVars are the literals the normalizer extracted on the simple-protocol
// cacheable path. A BindRefs primitive must resolve its bound slots from
// them: the cached plan was minted from the normalized AST, so its synthetic
// VariableStmt carries `__bind_$N__` placeholders — applying those (or any
// first-seen literal) would corrupt gateway state on every cache hit that
// carries different literals.
func (s *ApplySessionState) StreamExecute(
	ctx context.Context,
	_ IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	bindVars []*ast.A_Const,
	info PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	callback = withReportedSettings(info, callback)
	switch s.VariableStmt.Kind {
	case ast.VAR_SET_VALUE:
		if s.BindRefs != nil {
			return s.executeSetWithNormalizedBinds(ctx, conn, state, bindVars, callback)
		}
		return s.executeSet(ctx, conn, state, info, callback)
	case ast.VAR_SET_DEFAULT:
		return s.executeSetDefault(ctx, state, callback)
	case ast.VAR_RESET, ast.VAR_RESET_ALL:
		return s.executeReset(ctx, state, callback)
	default:
		return mterrors.NewFeatureNotSupported(fmt.Sprintf("SET/RESET kind %d is not supported", s.VariableStmt.Kind))
	}
}

// executeSet handles SET commands: update local state and return a synthetic
// response.
//
// The value recorded into SessionSettings is PostgreSQL's own confirmed value
// when available: a preceding ValidateSetting in the same Sequence (the
// Sequence[ValidateSetting, ApplySessionState] plan for a SET outside a
// transaction) captures set_config's canonical return and leaves it on
// info.Exchange.ConfirmedValue. That is PostgreSQL's actual resolved value
// (e.g. DateStyle 'ISO' resolves to 'ISO, MDY'), not necessarily what the
// client typed, and it is what must be replayed onto a backend on pool
// rotation. Falls back to the client's literal when there is no preceding
// ValidateSetting (e.g. a plan built without one) so this primitive still
// works standalone.
//
// Two modes:
//   - SilentTracking: update state, no callback (a sibling primitive in a
//     Sequence will respond — used for SELECT set_config(...) plans).
//   - default: update state and emit CommandComplete "SET" (real SET stmt).
func (s *ApplySessionState) executeSet(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	info PlanExecInfo,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	value := s.setValue()
	if info.Exchange != nil && info.Exchange.HasConfirmedValue {
		value = info.Exchange.ConfirmedValue
	}
	return s.applyTracked(ctx, conn, state, s.VariableStmt.Name, value, s.VariableStmt.IsLocal, callback)
}

// withReportedSettings wraps callback so the SET's CommandComplete result also
// carries the GUC_REPORT values a preceding ValidateSetting captured on the
// Sequence exchange (set_config's canonical value for a reportable GUC). The
// wire server relays them to the client as ParameterStatus after CommandComplete,
// mirroring PostgreSQL, so the client learns the new effective value.
//
// It attaches to the result that carries the "SET" CommandTag — the SET's
// completion — and is a no-op when nothing was captured (non-reportable GUC, or
// a plan with no ValidateSetting), so ordinary SETs are unaffected.
func withReportedSettings(info PlanExecInfo, callback func(context.Context, *sqltypes.Result) error) func(context.Context, *sqltypes.Result) error {
	if info.Exchange == nil || len(info.Exchange.ReportedSettings) == 0 {
		return callback
	}
	reported := info.Exchange.ReportedSettings
	return func(ctx context.Context, result *sqltypes.Result) error {
		if result != nil && result.CommandTag != "" && result.ParameterStatus == nil {
			result.ParameterStatus = reported
		}
		return callback(ctx, result)
	}
}

// applyTracked records a tracked SET / set_config into the right place:
// gateway-managed variables (e.g. statement_timeout) go to gateway-local
// state, everything else to SessionSettings. Routing GMVs away from
// SessionSettings keeps SHOW consistent and prevents the value from being
// replayed to a backend on pool rotation.
//
// A real `SET <gmv> = ...` is planned as GatewaySessionState, not this
// primitive, so the gateway-managed branch here is reached only via
// `SELECT set_config('<gmv>', ...)`.
//
// SET LOCAL of a gateway-managed variable issued outside a transaction is a
// no-op in PostgreSQL (the change is scoped to the implicit single-statement
// transaction). We mirror that and skip the gateway override, otherwise it
// would leak for the connection's lifetime — no COMMIT/ROLLBACK fires to clear
// it. This matches GatewaySessionState's SET LOCAL guard.
func (s *ApplySessionState) applyTracked(
	ctx context.Context,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	name, value string,
	isLocal bool,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	action, err := prepareTrackedSetAction(conn, state, name, value, isLocal)
	if err != nil {
		return err
	}
	action()

	if s.SilentTracking {
		return nil
	}

	return callback(ctx, &sqltypes.Result{
		CommandTag: "SET",
	})
}

// prepareTrackedSetAction validates and captures a non-failing state update for
// a tracked SET / set_config. Callers can run this before a client-visible Route
// and invoke the returned action only after PostgreSQL accepts the statement.
func prepareTrackedSetAction(conn *server.Conn, state *handler.MultigatewayConnectionState, name, value string, isLocal bool) (func(), error) {
	return prepareTrackedSetActionWithExchange(conn, state, name, value, isLocal, nil)
}

// prepareTrackedSetActionWithExchange is prepareTrackedSetAction for silent
// trackers running inside a Sequence: at APPLY time — after the preceding
// Route has executed — the action prefers the canonical GUC_REPORT value the
// Route captured onto the exchange over the client's literal. The distinction
// matters for composite GUCs with relative literals: SET datestyle = 'dmy' on
// a backend at 'German, YMD' really produces 'German, DMY', and PostgreSQL's
// ParameterStatus reports exactly that; tracking the bare 'dmy' would drop
// the style component on the next pool-rotation replay. The lookup is keyed
// by the GUC's ParameterStatus display name, so an unrelated reported value
// on the same result can never be mistaken for this variable's. Non-reportable
// GUCs and gateway-managed variables always track the literal (validated
// values in the latter case).
func prepareTrackedSetActionWithExchange(conn *server.Conn, state *handler.MultigatewayConnectionState, name, value string, isLocal bool, exchange *SequenceExchange) (func(), error) {
	// Backstop for every tracked-settings path: a value that reaches
	// SessionSettings is replayed onto every pooled backend the session
	// touches, so search_path is vetted at this funnel even when the caller's
	// resolver already checked it. Untracked passthrough shapes (is_local=true
	// on an ordinary GUC) never come through here and are guarded in their
	// resolvers instead (resolveSetConfig, resolvePreparedSetConfig,
	// prepareTrackActions).
	if strings.EqualFold(name, "search_path") {
		if err := pgsettings.RejectTempSchemaSearchPath(value); err != nil {
			return nil, err
		}
	}

	inTransaction := conn != nil && conn.IsInTransaction()
	skipLeakyLocal := isLocal && !inTransaction && handler.IsGatewayManagedVariable(name)
	if skipLeakyLocal {
		return func() {}, nil
	}

	if handler.IsGatewayManagedVariable(name) {
		// Validate the value now (mirrors PostgreSQL's set-time validation) before
		// building the apply/preview closures. The registry dispatches to the right
		// typed setter for every gateway-managed variable, so no per-variable switch
		// is needed here.
		if _, err := handler.GatewayManagedCanonicalValue(name, value); err != nil {
			return nil, err
		}
		return func() {
			// name is gateway-managed and the value validated above, so this cannot
			// return the not-managed/invalid error paths.
			_, _ = state.ApplyGatewayManagedVariable(name, value, isLocal)
		}, nil
	}

	action := func() {
		v := value
		if exchange != nil {
			if display, reportable := pgsettings.ReportableGUCName(name); reportable {
				if canonical, ok := exchange.ReportedSettings[display]; ok {
					v = canonical
				}
			}
		}
		applyTrackedSessionVariable(state, name, v)
	}
	return action, nil
}

func applyTrackedSessionVariable(state *handler.MultigatewayConnectionState, name, value string) {
	switch pgsettings.CanonicalGUCName(name) {
	case "session_authorization":
		// PostgreSQL sets both session_user and current_user when session
		// authorization changes. Any prior SET ROLE is cleared and must not be
		// replayed after the new session authorization.
		state.SetSessionVariable("session_authorization", value)
		state.ResetSessionVariable("role")
	case "role":
		// PostgreSQL's role GUC treats the literal value "none" as RESET ROLE
		// (check_role compares the value string), regardless of whether it arrived
		// through SET ROLE 'none', generic SET role = none, or set_config().
		if value == "none" {
			state.ResetSessionVariable("role")
		} else {
			state.SetSessionVariable("role", value)
		}
	default:
		state.SetSessionVariable(name, value)
	}
}

func resetTrackedSessionVariable(state *handler.MultigatewayConnectionState, name string) {
	switch pgsettings.CanonicalGUCName(name) {
	case "session_authorization":
		// RESET SESSION AUTHORIZATION restores the original session user and also
		// clears the active role.
		state.ResetSessionVariable("session_authorization")
		state.ResetSessionVariable("role")
	case "role":
		state.ResetSessionVariable("role")
	default:
		state.ResetSessionVariable(name)
	}
}

func resetAllSessionVariablesPreservingRoleAuth(state *handler.MultigatewayConnectionState) {
	sessionAuth, hasSessionAuth := state.GetSessionVariable("session_authorization")
	role, hasRole := state.GetSessionVariable("role")
	state.ResetAllSessionVariables()
	if hasSessionAuth {
		state.SetSessionVariable("session_authorization", sessionAuth)
	}
	if hasRole {
		state.SetSessionVariable("role", role)
	}
}

func (s *ApplySessionState) executeSetDefault(
	ctx context.Context,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	resetTrackedSessionVariable(state, s.VariableStmt.Name)

	if s.SilentTracking {
		return nil
	}
	return callback(ctx, &sqltypes.Result{CommandTag: "SET"})
}

// executeReset handles RESET/RESET ALL: update state, return synthetic response.
//
// Two modes (mirrors executeSet):
//   - SilentTracking: update state, no callback. No current planner path
//     produces a silent RESET, but gating defensively prevents a future
//     caller from emitting a stray CommandComplete("RESET") into the
//     protocol stream ahead of a sibling primitive's real response.
//   - default: update state and emit CommandComplete "RESET".
func (s *ApplySessionState) executeReset(
	ctx context.Context,
	state *handler.MultigatewayConnectionState,
	callback func(context.Context, *sqltypes.Result) error,
) error {
	switch s.VariableStmt.Kind {
	case ast.VAR_RESET:
		// RESET variable
		resetTrackedSessionVariable(state, s.VariableStmt.Name)

	case ast.VAR_RESET_ALL:
		// PostgreSQL RESET ALL does not reset role or session_authorization
		// (GUC_NO_RESET_ALL). Preserve those replay entries while clearing every
		// ordinary session setting.
		resetAllSessionVariablesPreservingRoleAuth(state)
		// Also reset gateway-managed variables that live outside SessionSettings.
		state.ResetGatewayManagedVariables()
	default:
		return mterrors.NewFeatureNotSupported(fmt.Sprintf("RESET kind %d is not supported", s.VariableStmt.Kind))
	}

	if s.SilentTracking {
		return nil
	}

	// Return synthetic CommandComplete
	return callback(ctx, &sqltypes.Result{
		CommandTag: "RESET",
	})
}

// GetTableGroup returns empty string — SET/RESET are local-only and don't target a tablegroup.
func (s *ApplySessionState) GetTableGroup() string {
	return ""
}

// GetQuery returns the original SQL string.
func (s *ApplySessionState) GetQuery() string {
	return s.Query
}

// String returns a string representation for debugging.
func (s *ApplySessionState) String() string {
	return fmt.Sprintf("ApplySessionState(%s)", s.VariableStmt.SqlString())
}

// FlattenSetArgs converts the arguments of SET name = args to the flat string
// PostgreSQL stores for the setting, as its flatten_set_variable_args does:
// the arguments joined with ", ". For a setting whose value is a list of
// identifiers (pgsettings.IsListQuoteGUC: search_path and a few others), each
// argument is quoted as an identifier where it needs it, so that
// SET search_path = "MySchema", public is stored as "MySchema", public and
// SET search_path = 'a, b' as the one schema "a, b". Without the quotes
// PostgreSQL, splitting the stored string again, would fold MySchema to
// myschema and read 'a, b' as two schemas.
func FlattenSetArgs(name string, args *ast.NodeList) string {
	return flattenArgs(args, pgsettings.IsListQuoteGUC(name))
}

// flattenArgs joins SET arguments with ", ". With quote, each string or
// identifier argument is quoted as one element of a list of identifiers.
func flattenArgs(args *ast.NodeList, quote bool) string {
	if args == nil || args.Len() == 0 {
		return ""
	}

	var values []string
	for _, arg := range args.Items {
		var value string
		isString := false
		switch v := arg.(type) {
		case *ast.A_Const:
			value = extractConstValue(v)
			_, isString = v.Val.(*ast.String)
		case *ast.String:
			value, isString = v.SVal, true
		case *ast.Integer:
			value = strconv.Itoa(v.IVal)
		default:
			value = arg.SqlString()
		}
		// Only a string or identifier argument is quoted; a number is not.
		if quote && isString {
			value = pgsettings.QuoteListElement(value)
		}
		values = append(values, value)
	}

	return strings.Join(values, ", ")
}

// extractConstValue extracts string value from A_Const node.
func extractConstValue(aConst *ast.A_Const) string {
	if aConst == nil || aConst.Val == nil {
		return ""
	}

	switch val := aConst.Val.(type) {
	case *ast.String:
		return val.SVal
	case *ast.Integer:
		return strconv.Itoa(val.IVal)
	case *ast.Float:
		return val.FVal
	default:
		return aConst.SqlString()
	}
}

// Ensure ApplySessionState implements Primitive interface.
var _ Primitive = (*ApplySessionState)(nil)
