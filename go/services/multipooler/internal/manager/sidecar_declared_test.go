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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/schemadiff"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus"
)

// sidecarScratchSchema is the schema these tests run a declaration into to
// introspect it. It exists only inside a transaction they roll back.
const sidecarScratchSchema = "multigres_sidecar_declared"

// missingMigrationNameKey is one of the statements a strict diff returns for
// a shard other than the catalog shard that createSidecarSchema and
// ensureShardSchema set up and whose primary has not yet run the migration
// store's ensure, the only code that creates the index and the columns
// CreateMigrationSQL lacks.
const missingMigrationNameKey = "CREATE UNIQUE INDEX migration_name_key ON migration USING btree (migration_name) WHERE migration_name IS NOT NULL"

// TestSidecarDeclaration_Requalifies requires schemadiff.Requalify to take
// every statement of both declarations.
func TestSidecarDeclaration_Requalifies(t *testing.T) {
	for _, catalogShard := range []bool{false, true} {
		stmts, err := schemadiff.Requalify(shardDeclaration(catalogShard), constants.MultigresSchema, sidecarScratchSchema)
		require.NoError(t, err, "catalog shard: %v", catalogShard)
		require.NotEmpty(t, stmts)
	}
}

// sidecarTestManager returns a manager of a shard of tableGroup whose every
// query, the rule store's included, runs on qs.
func sidecarTestManager(t *testing.T, qs *sessionQueryService, tableGroup string) *MultipoolerManager {
	t.Helper()
	pm, _ := newTestManagerWithMock(t, tableGroup, constants.DefaultShard)
	pm.qsc = &sessionController{qs: qs}
	pm.consensusMgr = consensus.NewManagerForTesting(t, pm.serviceID,
		consensus.NewConsensusPromises("", pm.serviceID),
		consensus.NewRuleStore(pm.logger, qs, noopSyncStandbyManager{}), nil)
	return pm
}

// bootstrapSidecar sets a shard up as its bootstrapping primary does, with
// the two calls that primary makes:
//
//   - createSidecarSchema runs once in a shard's life, at bootstrap. It
//     creates the schema and the tables that have existed since the first
//     release (heartbeat, pgbackrest_repos, the rule tables, the migrator's
//     tables), with plain CREATE statements that fail on a shard that has
//     them, and ends by calling ensureShardSchema.
//   - ensureShardSchema runs on every transition to serving primary. It
//     is idempotent, and creates or upgrades what a shard bootstrapped by an
//     older release lacks: the shard_ref type, backend_vpid, heartbeat's
//     newer columns and, on the catalog shard, the catalog and what depends
//     on it.
//
// The second call here is that of the transition to serving primary, on a
// shard the first call already ensured.
func bootstrapSidecar(t *testing.T, pm *MultipoolerManager) {
	t.Helper()
	require.NoError(t, pm.createSidecarSchema(t.Context(), testBootstrapPolicy()))
	require.NoError(t, pm.ensureShardSchema(t.Context(), nil))
}

// sidecarDiff returns the statements of a strict schemadiff.Diff (one that
// keeps nothing extra) from the live multigres schema to what declaration
// declares, or the error of that Diff.
func sidecarDiff(t *testing.T, qs *sessionQueryService, declaration string) ([]string, error) {
	t.Helper()
	ctx := t.Context()
	tx, err := qs.BeginAdmin(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback(ctx)) }()

	declared, err := schemadiff.IntrospectDeclared(ctx, tx, declaration, constants.MultigresSchema, sidecarScratchSchema)
	require.NoError(t, err)
	live, err := schemadiff.Introspect(ctx, tx, constants.MultigresSchema)
	require.NoError(t, err)
	changes, err := schemadiff.Diff(live, declared, schemadiff.Options{})
	if err != nil {
		return nil, err
	}
	var stmts []string
	for _, c := range changes {
		stmts = append(stmts, c.SQL)
	}
	return stmts, nil
}

// strictSidecarDiff returns the statements of sidecarDiff, which must not
// fail.
func strictSidecarDiff(t *testing.T, qs *sessionQueryService, declaration string) []string {
	t.Helper()
	stmts, err := sidecarDiff(t, qs, declaration)
	require.NoError(t, err)
	return stmts
}

// requireConvergesFromEmpty requires schemadiff.Converge to bring an empty
// multigres schema to declaration, a strict diff to be empty afterwards, and
// backend_vpid to be as createBackendVpidTable leaves it.
func requireConvergesFromEmpty(t *testing.T, qs *sessionQueryService, declaration string) {
	t.Helper()
	ctx := t.Context()
	dropSidecar(t, qs)
	require.NoError(t, qs.QueryMultiStatement(ctx, "CREATE SCHEMA multigres"))
	tx, err := qs.BeginAdmin(ctx)
	require.NoError(t, err)
	changes, err := schemadiff.Converge(ctx, tx, constants.MultigresSchema, declaration, sidecarScratchSchema)
	require.NoError(t, err)
	require.NotEmpty(t, changes)
	require.NoError(t, tx.Commit(ctx))
	require.Empty(t, strictSidecarDiff(t, qs, declaration))

	// createBackendVpidTable finds the storage options and the grant it
	// gives backend_vpid, and so writes nothing.
	res, err := qs.QueryAdmin(ctx, backendVpidInPlaceSQL)
	require.NoError(t, err)
	require.Len(t, res.Rows, 1)
	require.Equal(t, "t", string(res.Rows[0].Values[0]))
}

// dropSidecar drops the multigres schema, so that a subtest starts without
// the one the subtest before it made.
func dropSidecar(t *testing.T, qs *sessionQueryService) {
	t.Helper()
	require.NoError(t, qs.QueryMultiStatement(t.Context(), "DROP SCHEMA IF EXISTS multigres CASCADE"))
}

// TestSidecarDeclaration_RegularShard requires a shard other than the catalog
// shard, set up by the imperative path, to have exactly what
// sidecarDeclaration declares.
func TestSidecarDeclaration_RegularShard(t *testing.T) {
	qs := &sessionQueryService{conn: startTestPostgres(t)()}
	ctx := t.Context()
	exec := func(t *testing.T, sql string) {
		t.Helper()
		require.NoError(t, qs.QueryMultiStatement(ctx, sql))
	}
	// ensureServing runs what a serving primary runs after its bootstrap: the
	// ensure of the transition, then the migration store's ensure of the
	// primary tenure.
	ensureServing := func(t *testing.T, pm *MultipoolerManager) {
		t.Helper()
		require.NoError(t, pm.ensureShardSchema(ctx, nil))
		require.NoError(t, pm.ensureMigrationSchema(ctx, pm.migrationCoordinator()))
	}

	t.Run("bootstrapped", func(t *testing.T) {
		dropSidecar(t, qs)
		pm := sidecarTestManager(t, qs, "commerce")
		bootstrapSidecar(t, pm)
		// createSidecarSchema and ensureShardSchema do not create
		// migration_name_key off the catalog shard: only the migration
		// store's ensure does, once per primary tenure.
		require.Contains(t, strictSidecarDiff(t, qs, shardDeclaration(false)), missingMigrationNameKey)
		require.NoError(t, pm.ensureMigrationSchema(ctx, pm.migrationCoordinator()))
		require.Empty(t, strictSidecarDiff(t, qs, shardDeclaration(false)))
	})

	t.Run("heartbeat without its newer columns", func(t *testing.T) {
		dropSidecar(t, qs)
		pm := sidecarTestManager(t, qs, "commerce")
		bootstrapSidecar(t, pm)
		// A shard of that release has no sidecar_state either, so the next
		// ensure is a full one.
		exec(t, `DROP TABLE multigres.heartbeat;
			CREATE TABLE multigres.heartbeat (
				shard_id BYTEA PRIMARY KEY,
				leader_id TEXT NOT NULL,
				ts BIGINT NOT NULL
			);
			DROP TABLE multigres.sidecar_state`)
		require.Subset(t, strictSidecarDiff(t, qs, shardDeclaration(false)), []string{
			"ALTER TABLE heartbeat ADD COLUMN quorum_commit_lsn pg_lsn",
			"ALTER TABLE heartbeat ADD COLUMN quorum_commit_ts timestamp with time zone",
		})
		ensureServing(t, pm)
		require.Empty(t, strictSidecarDiff(t, qs, shardDeclaration(false)))
	})

	t.Run("legacy shard_key composite type", func(t *testing.T) {
		dropSidecar(t, qs)
		pm := sidecarTestManager(t, qs, "commerce")
		bootstrapSidecar(t, pm)
		// A shard of that release has no sidecar_state either, so the next
		// ensure is a full one.
		exec(t, "ALTER TYPE multigres.shard_ref RENAME TO shard_key; DROP TABLE multigres.sidecar_state")
		// The diff cannot make this change: it would have to drop a type.
		_, err := sidecarDiff(t, qs, shardDeclaration(false))
		require.ErrorContains(t, err, "type shard_key, which the target schema does not have, would have to be dropped")

		ensureServing(t, pm)
		require.Empty(t, strictSidecarDiff(t, qs, shardDeclaration(false)))
	})

	t.Run("converged from an empty schema", func(t *testing.T) {
		requireConvergesFromEmpty(t, qs, shardDeclaration(false))
	})
}

// TestSidecarDeclaration_CatalogShard requires the catalog shard, set up by
// the imperative path, to have exactly what shardDeclaration(true) declares.
func TestSidecarDeclaration_CatalogShard(t *testing.T) {
	qs := &sessionQueryService{conn: startTestPostgres(t)()}

	t.Run("bootstrapped", func(t *testing.T) {
		dropSidecar(t, qs)
		pm := sidecarTestManager(t, qs, constants.DefaultTableGroup)
		bootstrapSidecar(t, pm)
		require.Empty(t, strictSidecarDiff(t, qs, shardDeclaration(true)))
	})

	t.Run("converged from an empty schema", func(t *testing.T) {
		requireConvergesFromEmpty(t, qs, shardDeclaration(true))
	})
}
