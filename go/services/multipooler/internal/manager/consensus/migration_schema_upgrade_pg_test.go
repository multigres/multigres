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

package consensus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// originalMigrationTableSQL is multigres.migration as shards bootstrapped before the
// fence-and-quiesce change created it, without the owner_role and quiesce_* columns.
const originalMigrationTableSQL = `CREATE TABLE multigres.migration (
	migration_id BIGINT PRIMARY KEY,
	migration_name TEXT NULL,
	created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	migration_phase TEXT NOT NULL,
	migration_target multigres.shard_ref NOT NULL,
	connection_id BIGINT NOT NULL,
	sequence_margin BIGINT NOT NULL DEFAULT 0,
	copy_data BOOLEAN NOT NULL DEFAULT true,
	skip_schema_copy BOOLEAN NOT NULL DEFAULT false,
	direction TEXT NOT NULL DEFAULT 'IMPORT',
	last_error TEXT NOT NULL DEFAULT '',
	reverse_link_error TEXT NOT NULL DEFAULT '',
	streaming_since TIMESTAMPTZ NULL
)`

// beginCountingQS counts the transactions the store begins. The upgrade's ALTER runs in
// one, so a current table must begin none.
type beginCountingQS struct {
	*connQueryService
	began int
}

func (q *beginCountingQS) BeginAdmin(ctx context.Context) (executor.InternalTx, error) {
	q.began++
	return q.connQueryService.BeginAdmin(ctx)
}

// TestMigrationSchemaUpgradePG runs the migration store's EnsureSchema against real
// Postgres, on a multigres.migration an older release created.
func TestMigrationSchemaUpgradePG(t *testing.T) {
	skipIfNoPG(t)
	ctx := withTestActionLock(t)

	conn, err := pgTestFixture.newClientConn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	exec := func(sql string) {
		t.Helper()
		_, err := conn.Query(ctx, sql)
		require.NoError(t, err, sql)
	}
	scalar := func(sql string) string {
		t.Helper()
		results, err := conn.QueryArgs(ctx, sql)
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.Len(t, results[0].Rows, 1)
		return string(results[0].Rows[0].Values[0])
	}
	ensure := func() {
		t.Helper()
		err := migration.NewStore(&connQueryService{conn: conn}).EnsureSchema(ctx)
		if !errors.Is(err, migration.ErrNoConnectionsTable) {
			require.NoError(t, err)
		}
	}
	columns := func() string {
		return scalar(`SELECT string_agg(attname, ',' ORDER BY attname) FROM pg_attribute
			WHERE attrelid = 'multigres.migration'::regclass AND attnum > 0 AND NOT attisdropped`)
	}
	reset := func(create string) {
		exec(`DROP TABLE IF EXISTS multigres.migration_journal`)
		exec(`DROP TABLE IF EXISTS multigres.migration_tables`)
		exec(`DROP TABLE IF EXISTS multigres.migration CASCADE`)
		if create != "" {
			exec(create)
		}
	}
	t.Cleanup(func() { reset("") })

	reset("")
	ensure()
	current := columns()

	t.Run("adds the missing columns to an older table and keeps its row", func(t *testing.T) {
		reset(originalMigrationTableSQL)
		exec(`INSERT INTO multigres.migration (migration_id, migration_phase, migration_target, connection_id)
			VALUES (7, 'CREATED', ROW('postgres', 'default', '0-inf'), 1)`)

		ensure()

		assert.Equal(t, current, columns(), "an upgraded table has the columns of a fresh one")
		assert.Equal(t, "CREATED", scalar(`SELECT migration_phase FROM multigres.migration WHERE migration_id = 7`))
		assert.Equal(t, "|[]|t|f|{}|{}", scalar(`SELECT concat_ws('|', owner_role, quiesce_roles, public_had_connect,
			quiesce_applied, quiesce_role_conn_limits, quiesce_roles_had_connect) FROM multigres.migration`),
			"existing rows take each column's default")
	})

	t.Run("the store's migration query works on the upgraded table", func(t *testing.T) {
		reset(originalMigrationTableSQL)
		ensure()

		store := migration.NewStore(&connQueryService{conn: conn})
		_, err := store.List(ctx)
		require.NoError(t, err)
	})

	t.Run("does not alter a current table", func(t *testing.T) {
		reset("")
		ensure()

		qs := &beginCountingQS{connQueryService: &connQueryService{conn: conn}}
		for range 2 {
			err := migration.NewStore(qs).EnsureSchema(ctx)
			if !errors.Is(err, migration.ErrNoConnectionsTable) {
				require.NoError(t, err)
			}
		}

		assert.Zero(t, qs.began, "no ALTER ran: ADD COLUMN IF NOT EXISTS locks the table even when it changes nothing")
		assert.Equal(t, current, columns())
	})

	t.Run("gives up waiting for a lock", func(t *testing.T) {
		reset(originalMigrationTableSQL)
		before := columns()
		blocker, err := pgTestFixture.newClientConn(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = blocker.Close() })
		_, err = blocker.Query(ctx, `BEGIN`)
		require.NoError(t, err)
		_, err = blocker.Query(ctx, `LOCK TABLE multigres.migration IN ACCESS SHARE MODE`)
		require.NoError(t, err)
		t.Cleanup(func() { _, _ = blocker.Query(ctx, `ROLLBACK`) })

		done := make(chan error, 1)
		start := time.Now()
		go func() { done <- migration.NewStore(&connQueryService{conn: conn}).EnsureSchema(ctx) }()
		select {
		case err = <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("the upgrade kept waiting for the lock instead of giving up")
		}

		require.Error(t, err, "a reader holding the table must make the upgrade fail")
		assert.NotErrorIs(t, err, migration.ErrNoConnectionsTable, "the upgrade ran and failed, it was not skipped")
		assert.ErrorContains(t, err, "lock timeout", "the lock timeout ended the wait, not the context")
		assert.Less(t, time.Since(start), 5*time.Second)
		assert.Equal(t, before, columns(), "a failed upgrade adds nothing")
	})
}
