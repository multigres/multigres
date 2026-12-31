// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package planner

import (
	"fmt"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/services/multigateway/engine"
)

// errTableGroupDDLDisabled rejects tablegroup DDL on a gateway with no
// tablegroup admin. Without a provisioner the catalog would record the intent
// and the statement would wait until the creation timed out.
func errTableGroupDDLDisabled() error {
	return mterrors.NewFeatureNotSupported("tablegroup DDL is not enabled on this cluster")
}

func (p *Planner) planCreateTableGroup(sql string, stmt *ast.CreateTableGroupStmt) (*engine.Plan, error) {
	if p.tableGroups == nil {
		return nil, errTableGroupDDLDisabled()
	}
	var shards []string
	if stmt.Shards != nil {
		for _, item := range stmt.Shards.Items {
			if s, ok := item.(*ast.String); ok {
				shards = append(shards, s.SVal)
			}
		}
	}
	prim := engine.NewCreateTableGroup(p.tableGroups, sql, stmt.Name, shards, stmt.IfNotExists)
	return p.tableGroupPlan(sql, prim), nil
}

func (p *Planner) planCreateForeignTableGroup(sql string, stmt *ast.CreateForeignTableGroupStmt) (*engine.Plan, error) {
	if p.tableGroups == nil {
		return nil, errTableGroupDDLDisabled()
	}
	prim := engine.NewCreateForeignTableGroup(p.tableGroups, sql, stmt.Name, stmt.Connection, stmt.IfNotExists)
	return p.tableGroupPlan(sql, prim), nil
}

func (p *Planner) planDropTableGroup(sql string, stmt *ast.DropStmt) (*engine.Plan, error) {
	if p.tableGroups == nil {
		return nil, errTableGroupDDLDisabled()
	}
	foreign := stmt.RemoveType == ast.OBJECT_FOREIGN_TABLEGROUP
	statement := "DROP " + stmt.RemoveType.String()
	name, ok := dropTableGroupName(stmt)
	if stmt.Behavior == ast.DropCascade {
		rejection := mterrors.NewFeatureNotSupported(statement + " ... CASCADE is not supported; drop or move the tablegroup's tables first")
		if foreign && ok {
			rejection.Hint = "Run ALTER FOREIGN TABLEGROUP " + ast.QuoteIdentifier(name) +
				" DROP ALL TABLES first; the external database's tables are not touched."
		}
		return nil, rejection
	}
	if !ok {
		return nil, mterrors.NewFeatureNotSupported(statement + " takes exactly one tablegroup name")
	}
	prim := engine.NewDropTableGroup(p.tableGroups, sql, name, foreign, stmt.MissingOk)
	return p.tableGroupPlan(sql, prim), nil
}

// dropTableGroupName returns the single name the grammar puts in a DROP
// [FOREIGN] TABLEGROUP: one list holding one string.
func dropTableGroupName(stmt *ast.DropStmt) (string, bool) {
	if stmt.Objects == nil || stmt.Objects.Len() != 1 {
		return "", false
	}
	names, ok := stmt.Objects.Items[0].(*ast.NodeList)
	if !ok || names.Len() != 1 {
		return "", false
	}
	s, ok := names.Items[0].(*ast.String)
	if !ok {
		return "", false
	}
	return s.SVal, true
}

// planAlterForeignTableGroup plans ALTER FOREIGN TABLEGROUP. Only ADD TABLES
// IN SCHEMA and DROP ALL TABLES are supported for now.
func (p *Planner) planAlterForeignTableGroup(sql string, stmt *ast.AlterForeignTableGroupStmt) (*engine.Plan, error) {
	if p.tableGroups == nil {
		return nil, errTableGroupDDLDisabled()
	}
	if stmt.Action == ast.AlterForeignTableGroupDropTables {
		if !stmt.AllTables {
			return nil, mterrors.NewFeatureNotSupported(
				"ALTER FOREIGN TABLEGROUP ... DROP TABLE and DROP TABLES IN SCHEMA are not supported; use DROP ALL TABLES")
		}
		return p.tableGroupPlan(sql, engine.NewDropAllForeignTableGroupTables(p.tableGroups, sql, stmt.Name)), nil
	}
	schemas, err := addTablesInSchemas(stmt)
	if err != nil {
		return nil, err
	}
	return p.tableGroupPlan(sql, engine.NewForeignTableGroupTables(p.tableGroups, sql, stmt.Name, schemas)), nil
}

// addTablesInSchemas returns the schemas of ALTER FOREIGN TABLEGROUP ... ADD
// TABLES IN SCHEMA, the only ADD form supported. A schema named twice is
// passed on twice; the catalog primary selects it once.
func addTablesInSchemas(stmt *ast.AlterForeignTableGroupStmt) ([]string, error) {
	const useSchemas = "; use ADD TABLES IN SCHEMA"
	if stmt.AllTables || stmt.Objects == nil {
		return nil, mterrors.NewFeatureNotSupported("ALTER FOREIGN TABLEGROUP ... ADD ALL TABLES is not supported" + useSchemas)
	}
	schemas := make([]string, 0, len(stmt.Objects.Items))
	for _, item := range stmt.Objects.Items {
		obj, ok := item.(*ast.PublicationObjSpec)
		if !ok {
			return nil, fmt.Errorf("unexpected ALTER FOREIGN TABLEGROUP object %T", item)
		}
		switch obj.PubObjType {
		case ast.PUBLICATIONOBJ_TABLES_IN_SCHEMA:
			schemas = append(schemas, obj.Name)
		case ast.PUBLICATIONOBJ_TABLES_IN_CUR_SCHEMA:
			// The gateway session's current schema says nothing about the
			// external database.
			return nil, mterrors.NewFeatureNotSupported(
				"ALTER FOREIGN TABLEGROUP ... ADD TABLES IN SCHEMA CURRENT_SCHEMA is not supported; name the schema")
		default:
			return nil, mterrors.NewFeatureNotSupported("ALTER FOREIGN TABLEGROUP ... ADD TABLE is not supported" + useSchemas)
		}
	}
	return schemas, nil
}

func (p *Planner) tableGroupPlan(sql string, prim engine.Primitive) *engine.Plan {
	plan := engine.NewPlan(sql, prim)
	plan.Type = planType(plan.Primitive, plan.ExecInfo)
	return plan
}
