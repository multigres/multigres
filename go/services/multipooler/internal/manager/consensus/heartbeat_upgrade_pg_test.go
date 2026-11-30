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
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/services/multipooler/internal/heartbeat"
	"github.com/multigres/multigres/go/tools/pgutil"
)

// originalHeartbeatTableSQL is the table as the first release created it, before the
// quorum_commit_* columns.
const originalHeartbeatTableSQL = `CREATE TABLE multigres.heartbeat (
	shard_id BYTEA PRIMARY KEY,
	leader_id TEXT NOT NULL,
	ts BIGINT NOT NULL
)`

// TestHeartbeatUpgradePG runs heartbeat.UpgradeSchema against real Postgres.
func TestHeartbeatUpgradePG(t *testing.T) {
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
	upgrade := func() error {
		return heartbeat.UpgradeSchema(ctx, &connQueryService{conn: conn})
	}
	columns := func() string {
		return scalar(`SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute
			WHERE attrelid = 'multigres.heartbeat'::regclass AND attnum > 0 AND NOT attisdropped`)
	}
	reset := func(create string) {
		exec(`DROP TABLE IF EXISTS multigres.heartbeat`)
		if create != "" {
			exec(create)
		}
	}
	t.Cleanup(func() { reset(heartbeat.CreateTableSQL) })

	t.Run("adds the columns to an older table and keeps its row", func(t *testing.T) {
		reset(originalHeartbeatTableSQL)
		exec(`INSERT INTO multigres.heartbeat VALUES ('\x30', 'old-leader', 1)`)

		require.NoError(t, upgrade())

		assert.Equal(t, "shard_id,leader_id,ts,quorum_commit_lsn,quorum_commit_ts", columns())
		assert.Equal(t, "old-leader", scalar(`SELECT leader_id FROM multigres.heartbeat`))
		assert.Equal(t, "true", scalar(`SELECT (quorum_commit_lsn IS NULL AND quorum_commit_ts IS NULL)::text FROM multigres.heartbeat`),
			"existing rows get NULL, which the Writer and Reader read as no value yet")
	})

	t.Run("the writer works on the upgraded table", func(t *testing.T) {
		reset(originalHeartbeatTableSQL)
		require.NoError(t, upgrade())

		writer := heartbeat.NewWriter(&connQueryService{conn: conn}, slog.New(slog.DiscardHandler), []byte("0"), "pooler-1", 1000)
		lsn, err := pgutil.ParseLSN("0/16B3748")
		require.NoError(t, err)
		require.NoError(t, writer.WriteProven(ctx, lsn, time.Now()))
		assert.Equal(t, "pooler-1", scalar(`SELECT leader_id FROM multigres.heartbeat`))
		assert.Equal(t, "0/16B3748", scalar(`SELECT quorum_commit_lsn::text FROM multigres.heartbeat`))
	})

	t.Run("does not touch a current table", func(t *testing.T) {
		reset(heartbeat.CreateTableSQL)
		oid := scalar(`SELECT 'multigres.heartbeat'::regclass::oid::text`)
		xminBefore := scalar(`SELECT xmin::text FROM pg_class WHERE oid = 'multigres.heartbeat'::regclass`)

		require.NoError(t, upgrade())
		require.NoError(t, upgrade())

		assert.Equal(t, oid, scalar(`SELECT 'multigres.heartbeat'::regclass::oid::text`))
		assert.Equal(t, xminBefore, scalar(`SELECT xmin::text FROM pg_class WHERE oid = 'multigres.heartbeat'::regclass`),
			"the table's catalog row is unchanged, so the upgrade wrote nothing")
		assert.Equal(t, "shard_id,leader_id,ts,quorum_commit_lsn,quorum_commit_ts", columns())
	})

	t.Run("does nothing where the table is absent", func(t *testing.T) {
		reset("")
		require.NoError(t, upgrade())
		assert.Equal(t, "false", scalar(`SELECT (to_regclass('multigres.heartbeat') IS NOT NULL)::text`))
	})

	t.Run("gives up waiting for a lock", func(t *testing.T) {
		reset(originalHeartbeatTableSQL)
		blocker, err := pgTestFixture.newClientConn(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = blocker.Close() })
		_, err = blocker.Query(ctx, `BEGIN`)
		require.NoError(t, err)
		_, err = blocker.Query(ctx, `LOCK TABLE multigres.heartbeat IN ACCESS SHARE MODE`)
		require.NoError(t, err)
		t.Cleanup(func() { _, _ = blocker.Query(ctx, `ROLLBACK`) })

		start := time.Now()
		err = upgrade()
		require.Error(t, err, "a reader holding the table must make the upgrade fail, not hang")
		assert.Less(t, time.Since(start), 10*time.Second)
	})
}
