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
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/services/multigateway/engine"
)

// planTransactionStmt creates a plan for transaction control statements.
//
// Supported statements:
//   - BEGIN/START TRANSACTION: Deferred execution (sets state, no backend call)
//   - COMMIT: Releases reserved connections with commit
//   - ROLLBACK: Releases reserved connections with rollback
//   - SAVEPOINT, RELEASE, ROLLBACK TO: Pass through to backend; on success,
//     update the gateway's savepoint stack so SessionSettings and gateway-managed
//     variables track PostgreSQL's GUC stack semantics.
func (p *Planner) planTransactionStmt(
	sql string,
	stmt *ast.TransactionStmt,
	target routeTarget,
) (*engine.Plan, error) {
	p.logger.Debug("planning transaction statement",
		"kind", stmt.Kind.String(),
		"savepoint", stmt.SavepointName,
		"sql", sql)

	// A prepared transaction outlives its session, and COMMIT PREPARED and
	// ROLLBACK PREPARED name nothing that says where it is. So they always go
	// to the default tablegroup, wherever the home is, and PREPARE TRANSACTION
	// is planned for it too: the primitive refuses to prepare a transaction
	// that runs anywhere else.
	tableGroup := target.tableGroup
	switch stmt.Kind {
	case ast.TRANS_STMT_PREPARE, ast.TRANS_STMT_COMMIT_PREPARED, ast.TRANS_STMT_ROLLBACK_PREPARED:
		tableGroup = p.defaultTableGroup
	}
	primitive := engine.NewTransactionPrimitive(stmt.Kind, stmt.SavepointName, stmt.Chain, sql, tableGroup, p.txnMetrics)
	plan := engine.NewPlan(sql, primitive)

	p.logger.Debug("created transaction plan",
		"plan", plan.String(),
		"kind", stmt.Kind.String())

	return plan, nil
}
