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

package planner

import (
	"strings"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/services/multigateway/engine"
)

// planVariableShowStmt plans SHOW commands.
// Gateway-managed variables are returned directly without a PostgreSQL round-trip.
// All other variables are routed to PostgreSQL via planDefault.
func (p *Planner) planVariableShowStmt(
	sql string,
	stmt *ast.VariableShowStmt,
	conn *server.Conn,
	target routeTarget,
) (*engine.Plan, error) {
	// Canonicalize to the lowercase GUC name. PostgreSQL lowercases unquoted
	// identifiers in the parser, but a quoted name (e.g. SHOW "Statement_Timeout")
	// preserves case. isGatewayManagedVariable already compares
	// case-insensitively; passing the lowercased name to the primitive keeps
	// the executor's case-sensitive switch from missing it (which would panic)
	// and matches the column label PostgreSQL returns.
	name := strings.ToLower(stmt.Name)

	// multigres.server_version is a gateway-only pseudo-variable that reports the
	// multigateway build identity. It has no backing PostgreSQL GUC, so answer
	// it here rather than falling through to planDefault (which postgres would
	// reject as an unrecognized configuration parameter).
	if name == constants.MultigresServerVersionVariable {
		p.logger.Debug("planning SHOW multigres.server_version")
		return engine.NewPlan(sql, engine.NewGatewayShowVersion(sql)), nil
	}

	// `SHOW CONNECTIONS` lists the stored connection objects. It parses as a
	// plain SHOW of a GUC that doesn't exist, so intercept it here and route it
	// to the migration DDL primitive; the bare plural has no dedicated grammar,
	// to avoid keyword collisions with ordinary identifiers. Migration status has
	// no SHOW form of its own; that is handled by the planner's stat_migration
	// routing instead.
	if name == engine.ShowConnectionsVariable {
		return engine.NewPlan(sql, engine.NewMigrationDDL(sql, ast.NewShowConnectionsStmt(""), p.migration)), nil
	}

	if !isGatewayManagedVariable(name) {
		return p.planDefault(sql, stmt, conn, PlanOptions{target: target})
	}

	p.logger.Debug("planning SHOW gateway-managed variable", "variable", name)
	primitive := engine.NewGatewayShowVariable(sql, name)
	plan := engine.NewPlan(sql, primitive)
	return plan, nil
}
