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

package ast

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// Deparsing of parsed statements is covered by the parser round-trip tests
// in testdata/sharding_cases.json; this covers what those cannot reach.
func TestTableGroupStmts(t *testing.T) {
	create := NewCreateTableGroupStmt("g", nil, false)
	assert.Equal(t, "CREATE TABLEGROUP", create.StatementType())
	assert.Equal(t, "CREATE TABLEGROUP g", create.SqlString())

	foreign := NewCreateForeignTableGroupStmt("g", "ext", false)
	assert.Equal(t, "CREATE FOREIGN TABLEGROUP", foreign.StatementType())
	assert.Equal(t, "CREATE FOREIGN TABLEGROUP g CONNECTION ext", foreign.SqlString())
	assert.Equal(t, `CREATE FOREIGN TABLEGROUP IF NOT EXISTS g CONNECTION "Source DB"`, NewCreateForeignTableGroupStmt("g", "Source DB", true).SqlString())

	alter := NewAlterTableGroupRename("g", "h")
	assert.Equal(t, "ALTER TABLEGROUP", alter.StatementType())
	assert.Equal(t, "ALTER TABLEGROUP g RENAME TO h", alter.SqlString())

	alter.Action = AlterTableGroupAction(99)
	assert.Equal(t, "ALTER TABLEGROUP g", alter.SqlString())

	members := NewAlterForeignTableGroupTables("g", AlterForeignTableGroupAddTables, true, nil)
	assert.Equal(t, "ALTER FOREIGN TABLEGROUP", members.StatementType())
	assert.Equal(t, "ALTER FOREIGN TABLEGROUP g ADD ALL TABLES", members.SqlString())
	assert.Equal(t, "ALTER FOREIGN TABLEGROUP g DROP ALL TABLES",
		NewAlterForeignTableGroupTables("g", AlterForeignTableGroupDropTables, true, nil).SqlString())
	// Built directly with an empty list: deparsed as the form that re-parses.
	assert.Equal(t, "ALTER FOREIGN TABLEGROUP g DROP ALL TABLES",
		NewAlterForeignTableGroupTables("g", AlterForeignTableGroupDropTables, false, NewNodeList()).SqlString())

	assert.Equal(t, "T_AlterForeignTableGroupStmt", members.NodeTag().String())
	assert.True(t, EqualsStmt(members, CloneRefOfAlterForeignTableGroupStmt(members)))
	assert.True(t, EqualsRefOfAlterForeignTableGroupStmt(members, members))
	assert.False(t, EqualsRefOfAlterForeignTableGroupStmt(members, nil))
	assert.False(t, EqualsStmt(members, NewAlterForeignTableGroupTables("g", AlterForeignTableGroupDropTables, true, nil)))
	assert.False(t, EqualsStmt(members, create), "a statement of another type")

	assert.True(t, IsTableGroupDDL(create))
	assert.True(t, IsTableGroupDDL(members))
	assert.True(t, IsTableGroupDDL(foreign))
	assert.True(t, IsTableGroupDDL(&DropStmt{RemoveType: OBJECT_FOREIGN_TABLEGROUP}))
	assert.False(t, IsTableGroupDDL(&DropStmt{RemoveType: OBJECT_TABLE}))
}
