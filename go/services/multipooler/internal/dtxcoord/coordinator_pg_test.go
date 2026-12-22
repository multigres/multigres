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

package dtxcoord

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/dtx"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/services/multipooler/internal/dtxstore"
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

// connConcluder concludes every participant on one PostgreSQL, the way
// ConcludePrepared does: a missing prepared transaction counts as concluded.
type connConcluder struct{ conn *client.Conn }

func (c connConcluder) Conclude(ctx context.Context, _ *clustermetadatapb.ShardRef, gid string, conclusion multipoolerpb.TransactionConclusion) error {
	stmt := "COMMIT PREPARED "
	if conclusion == multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK {
		stmt = "ROLLBACK PREPARED "
	}
	_, err := c.conn.Query(ctx, stmt+ast.QuoteStringLiteral(gid))
	var diag *mterrors.PgDiagnostic
	if errors.As(err, &diag) && diag.Code == mterrors.PgSSUndefinedObject {
		return nil
	}
	return err
}

// TestCoordinatorPG runs a one-shard transaction through BeginDtx, PREPARE and
// DecideDtx against a real PostgreSQL, with the real store.
func TestCoordinatorPG(t *testing.T) {
	connect := testutils.StartTestPostgres(t, "max_prepared_transactions=10")
	ctx := t.Context()
	setup := connect()
	for _, stmt := range []string{"CREATE SCHEMA multigres", shardref.CreateTypeSQL, "CREATE TABLE t (x int)"} {
		_, err := setup.Query(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	store := dtxstore.New(connQuerier{conn: connect()})
	require.NoError(t, store.EnsureSchema(ctx))
	c := New(Config{
		Logger:       slog.New(slog.DiscardHandler),
		Store:        store,
		Participants: connConcluder{conn: connect()},
		Self:         self,
		ShardID:      func(context.Context) (int64, error) { return ownShardID, nil },
	})

	query := func(sql string) string {
		t.Helper()
		res, err := setup.Query(ctx, sql)
		require.NoError(t, err, sql)
		require.Len(t, res, 1)
		require.Len(t, res[0].Rows, 1)
		return string(res[0].Rows[0].Values[0])
	}
	run := func(t *testing.T, value int, decision multipoolerpb.DtxDecision) dtx.GID {
		gid, err := dtx.NewGID(ownShardID)
		require.NoError(t, err)
		require.NoError(t, c.BeginDtx(ctx, gid.String(), []*clustermetadatapb.ShardRef{self}))

		participant := connect()
		_, err = participant.Query(ctx, fmt.Sprintf("BEGIN; INSERT INTO t VALUES (%d); PREPARE TRANSACTION %s",
			value, ast.QuoteStringLiteral(gid.String())))
		require.NoError(t, err)

		outcome, err := c.DecideDtx(ctx, gid.String(), decision)
		require.NoError(t, err)
		if decision == commit {
			assert.Equal(t, committed, outcome)
		} else {
			assert.Equal(t, aborted, outcome)
		}
		// The coordinator finishes in the background on the store's
		// connection; wait until it has, before cleanup closes it.
		require.Eventually(t, func() bool {
			return !c.isInflight(gid) &&
				query("SELECT count(*) FROM multigres.dtx_coordinator") == "0" &&
				query("SELECT count(*) FROM pg_prepared_xacts") == "0"
		}, 5*time.Second, 10*time.Millisecond, "the record and the prepared transaction are gone")
		return gid
	}

	t.Run("commit", func(t *testing.T) {
		run(t, 1, commit)
		assert.Equal(t, "1", query("SELECT count(*) FROM t WHERE x = 1"))
	})

	t.Run("abort", func(t *testing.T) {
		run(t, 2, abort)
		assert.Equal(t, "0", query("SELECT count(*) FROM t WHERE x = 2"))
	})
}
