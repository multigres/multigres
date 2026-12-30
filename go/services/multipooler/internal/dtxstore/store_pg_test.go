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

package dtxstore

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/dtx"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multipooler/internal/shardref"
	testutils "github.com/multigres/multigres/go/test/utils"
)

// connQuerier runs the store's queries on one connection.
type connQuerier struct{ conn *client.Conn }

func (q connQuerier) QueryAdmin(ctx context.Context, sql string) (*sqltypes.Result, error) {
	return firstResult(q.conn.Query(ctx, sql))
}

func (q connQuerier) QueryAdminArgs(ctx context.Context, sql string, args ...any) (*sqltypes.Result, error) {
	return firstResult(q.conn.QueryArgs(ctx, sql, args...))
}

func firstResult(results []*sqltypes.Result, err error) (*sqltypes.Result, error) {
	if err != nil {
		return nil, err
	}
	if len(results) != 1 {
		return nil, fmt.Errorf("got %d results, want 1", len(results))
	}
	return results[0], nil
}

// newPGStore starts a PostgreSQL with the multigres schema, the shard_ref type
// and the dtx_coordinator table, and returns a store on it and the connection.
func newPGStore(t *testing.T) (*Store, *client.Conn) {
	connect := testutils.StartTestPostgres(t)
	conn := connect()
	ctx := t.Context()
	_, err := conn.Query(ctx, "CREATE SCHEMA multigres")
	require.NoError(t, err)
	_, err = conn.Query(ctx, shardref.CreateTypeSQL)
	require.NoError(t, err)

	s := New(connQuerier{conn: conn})
	require.NoError(t, s.EnsureSchema(ctx))
	return s, conn
}

func newTestGID(t *testing.T) dtx.GID {
	gid, err := dtx.NewGID(7)
	require.NoError(t, err)
	return gid
}

func TestStorePG(t *testing.T) {
	s, conn := newPGStore(t)
	ctx := t.Context()

	t.Run("EnsureSchema is a no-op once the table exists", func(t *testing.T) {
		require.NoError(t, s.EnsureSchema(ctx))
	})

	t.Run("insert then get keeps participants in order", func(t *testing.T) {
		gid := newTestGID(t)
		// Names with array and composite syntax characters check the encoding.
		participants := []*clustermetadatapb.ShardRef{
			shardRef("db", "tg1", "80-inf"),
			shardRef("db", "tg1", "0-80"),
			shardRef(`we,ird"db`, `t{g}`, `(s) \x`),
		}
		before := time.Now().Add(-time.Minute)

		require.NoError(t, s.Insert(ctx, gid, participants))

		rec, err := s.Get(ctx, gid)
		require.NoError(t, err)
		assert.Equal(t, gid, rec.GID)
		assert.Equal(t, Preparing, rec.State)
		assert.True(t, rec.CreatedAt.After(before), "created_at %v", rec.CreatedAt)
		require.Len(t, rec.Participants, len(participants))
		for i := range participants {
			assert.True(t, proto.Equal(participants[i], rec.Participants[i]), "participant %d: got %v", i, rec.Participants[i])
		}
	})

	t.Run("a duplicate GID is rejected", func(t *testing.T) {
		gid := newTestGID(t)
		ps := []*clustermetadatapb.ShardRef{shardRef("db", "tg", "0-inf")}
		err := s.Insert(ctx, gid, ps)
		require.NoError(t, err)
		err = s.Insert(ctx, gid, ps)
		require.Error(t, err)
	})

	t.Run("the first decision wins", func(t *testing.T) {
		gid := newTestGID(t)
		err := s.Insert(ctx, gid, []*clustermetadatapb.ShardRef{shardRef("db", "tg", "0-inf")})
		require.NoError(t, err)

		state, err := s.Decide(ctx, gid, Committed)
		require.NoError(t, err)
		assert.Equal(t, Committed, state)

		// A later abort finds the commit.
		state, err = s.Decide(ctx, gid, Aborted)
		require.NoError(t, err)
		assert.Equal(t, Committed, state)

		rec, err := s.Get(ctx, gid)
		require.NoError(t, err)
		assert.Equal(t, Committed, rec.State)
	})

	t.Run("deciding a missing record", func(t *testing.T) {
		_, err := s.Decide(ctx, newTestGID(t), Aborted)
		assert.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("delete only in the expected state", func(t *testing.T) {
		gid := newTestGID(t)
		err := s.Insert(ctx, gid, []*clustermetadatapb.ShardRef{shardRef("db", "tg", "0-inf")})
		require.NoError(t, err)

		_, err = s.Delete(ctx, gid, Aborted)
		require.NoError(t, err)
		_, err = s.Get(ctx, gid)
		require.NoError(t, err, "a PREPARING record must survive a delete")

		_, err = s.Decide(ctx, gid, Aborted)
		require.NoError(t, err)
		deleted, err := s.Delete(ctx, gid, Committed)
		require.NoError(t, err)
		assert.False(t, deleted, "wrong state")

		deleted, err = s.Delete(ctx, gid, Aborted)
		require.NoError(t, err)
		assert.True(t, deleted)
		_, err = s.Get(ctx, gid)
		assert.ErrorIs(t, err, ErrNotFound)

		deleted, err = s.Delete(ctx, gid, Aborted)
		require.NoError(t, err)
		assert.False(t, deleted, "already deleted")
	})

	t.Run("the table rejects an unknown state", func(t *testing.T) {
		_, err := conn.QueryArgs(ctx,
			`INSERT INTO multigres.dtx_coordinator (gid, participants, state) VALUES ($1, '{}', 'DONE')`,
			dtx.GID{CoordinatorShardID: 7, TxnID: uuid.New()}.String())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "check constraint")
	})
}
