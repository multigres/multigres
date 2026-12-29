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

package manager

import (
	_ "embed"
	"strings"

	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// sidecarDeclaration is the per-shard sidecar as plain DDL, one script of
// statements in dependency order: what every shard has in the multigres
// schema (see sidecar_declared.sql). Nothing applies it.
//
//go:embed sidecar_declared.sql
var sidecarDeclaration string

// shardDeclaration returns the multigres schema of a shard as plain DDL, one
// script of statements in dependency order. Nothing applies it.
//
// A shard other than the catalog shard has sidecarDeclaration. The catalog
// shard has, in this order:
//
//  1. sidecarDeclaration;
//  2. catalogDeclaration, the sharding catalog;
//  3. what needs both multigres.migration (1) and multigres.connections
//     (2): the foreign key from migration.connection_id to connections, then
//     the stat_migration view and PUBLIC's SELECT on it.
//
// The foreign key is an ALTER TABLE ... ADD CONSTRAINT, not part of
// migration's CREATE TABLE, for two reasons: connections is created after
// migration, and the constraint is NOT VALID, which PostgreSQL takes only in
// ALTER TABLE.
//
// The script is composed here rather than kept as a third file that repeats
// the first two, so that each statement has one source: the two embedded
// files for (1) and (2), and for (3) the constants the migration store runs
// (migration.ConnectionForeignKeySQL, migration.CreateStatMigrationViewSQL,
// migration.GrantStatMigrationSQL).
//
// TODO: make this script the one thing every shard converges its multigres
// schema to, in this order, in place of createSidecarSchema,
// ensureSidecarSchemas and the catalog's own convergence of
// catalogDeclaration. The statements of (3) then move to the end of
// pg_catalog_declared.sql: that file is no longer run alone, so
// multigres.migration exists wherever it runs. The catalog's definition hash
// must then cover sidecar_declared.sql too.
func shardDeclaration(catalogShard bool) string {
	if !catalogShard {
		return sidecarDeclaration
	}
	return strings.Join([]string{
		sidecarDeclaration,
		catalogDeclaration,
		migration.ConnectionForeignKeySQL + ";",
		migration.CreateStatMigrationViewSQL + ";",
		migration.GrantStatMigrationSQL + ";",
	}, "\n")
}
