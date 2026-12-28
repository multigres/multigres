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

package shardsetup

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/multigres/multigres/go/common/shardingcatalog"
	mdpb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
)

// TestFencedStatementRunsWhereItsTableMoved: a statement a fenced tablegroup
// refuses does not wait for that fence to lift once the gateway installs a
// snapshot with a newer plan_epoch. An operation that moves rows leaves where
// it moved them from fenced until its cleanup, so the gateway plans the
// statement again on the newer snapshot, and the tablegroup the table moved
// to serves it.
//
// No operation moves a table yet, so the test writes the move's catalog change
// itself: it fences the source tablegroup, lets a statement on the table be
// refused and wait, and then removes the table's placement, which moves it to
// the default tablegroup, while the source stays fenced. Each tablegroup's
// table holds a row naming it, so the row the statement returns says where it
// ran.
func TestFencedStatementRunsWhereItsTableMoved(t *testing.T) {
	if testing.Short() {
		t.Skip("requires built binaries, etcd and PostgreSQL")
	}
	ctx := t.Context()
	s := getSharedSetup(t)

	source := s.AddTableGroup(t, "fencemove-source")
	const (
		table  = "fencemove_t"
		target = "default"
	)
	admin := s.ConnectPrimaryAdmin(t)
	sourceDB := source.Shards[0].PrimaryDB(t)
	for where, exec := range map[string]func(ctx context.Context, stmt string) error{
		source.Name: func(ctx context.Context, stmt string) error { _, err := sourceDB.ExecContext(ctx, stmt); return err },
		target:      func(ctx context.Context, stmt string) error { _, err := admin.Exec(ctx, stmt); return err },
	} {
		for _, stmt := range []string{
			"CREATE TABLE public." + table + " (id int PRIMARY KEY, served_by text NOT NULL)",
			"INSERT INTO public." + table + " VALUES (1, '" + where + "')",
			"GRANT ALL ON public." + table + " TO PUBLIC",
		} {
			require.NoError(t, exec(ctx, stmt), "%s: %s", where, stmt)
		}
		t.Cleanup(func() { _ = exec(context.Background(), "DROP TABLE IF EXISTS public."+table) })
	}
	source.Shards[0].WaitForReplicasCaughtUp(t)
	placeTables(t, s, map[string]int64{table: source.ID})

	conn, err := pgx.Connect(ctx, GetTestUserDSN("localhost", s.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	const query = "SELECT served_by FROM " + table + " WHERE id = 1"
	var where string
	require.NoError(t, conn.QueryRow(ctx, query).Scan(&where))
	require.Equal(t, source.Name, where, "before the fence the source tablegroup serves the table")

	// An unfinished operation fences the source tablegroup.
	catalog := s.NewPrimaryClient(t)
	t.Cleanup(func() { catalog.Close() })
	snapshot := func(ctx context.Context) *shardingcatalog.Snapshot {
		resp, err := catalog.Manager.GetShardingCatalog(ctx, &mdpb.GetShardingCatalogRequest{})
		require.NoError(t, err)
		snap, err := shardingcatalog.New(resp.GetSnapshot())
		require.NoError(t, err)
		return snap
	}
	sourceFenced := func(ctx context.Context) bool {
		g, ok := snapshot(ctx).TableGroupByName(source.Name)
		require.True(t, ok)
		return g.Fenced(source.Shards[0].Name)
	}
	op := uuid.NewString()
	_, err = admin.Exec(ctx, `INSERT INTO multigres.operation (operation_id, kind, state) VALUES ($1::uuid, 'reshard', 'preparing')`, op)
	require.NoError(t, err)
	scopes := []*mdpb.FenceScopeSpec{{Tablegroup: source.Name}}
	// Registered after placeTables' cleanup, so it runs first: the tablegroup
	// lives on in the shared setup and must not stay fenced.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if sourceFenced(ctx) {
			_, err := catalog.Manager.UnfenceScopes(ctx, &mdpb.UnfenceScopesRequest{
				Database: "postgres", OperationId: op, ExpectedRoutingVersion: snapshot(ctx).RoutingVersion(), Scopes: scopes,
			})
			assert.NoError(t, err, "cleanup: unfence")
		}
		_, err := admin.Exec(ctx, `UPDATE multigres.operation SET state = 'failed' WHERE operation_id = $1::uuid`, op)
		assert.NoError(t, err, "cleanup: finish the operation")
	})
	fenced, err := catalog.Manager.FenceScopes(ctx, &mdpb.FenceScopesRequest{
		Database: "postgres", OperationId: op, Scopes: scopes,
		ExpectedRoutingVersion: snapshot(ctx).RoutingVersion(), DrainTimeout: durationpb.New(5 * time.Second),
	})
	require.NoError(t, err)
	require.True(t, sourceFenced(ctx))
	// The gateway plans the statement on the snapshot that fences its target,
	// so only the snapshot of the move can end its wait.
	s.WaitForGatewayRoutingVersion(t, fenced.GetRoutingVersion())

	// The statement is refused by the fenced source and waits. The gateway's
	// window for it is its --buffer-window, 10s in this setup.
	type result struct {
		where string
		err   error
	}
	done := make(chan result, 1)
	go func() {
		var r result
		r.err = conn.QueryRow(ctx, query).Scan(&r.where)
		done <- r
	}()
	select {
	case r := <-done:
		require.FailNow(t, "the statement did not wait on the fenced tablegroup", "served by %q, err %v", r.where, r.err)
	case <-time.After(time.Second):
	}

	// The move: the table's placement is removed, so it belongs to the
	// default tablegroup, which advances routing_version and plan_epoch. The
	// source stays fenced.
	//
	// The test writes the catalog with SQL, behind the catalog primary's
	// back, so the gateway hears of the new version only after that pooler's
	// next reread of catalog_state, up to 5s later (a write through the pooler
	// is published at once). That still leaves the statement inside its 10s
	// window, and it is served only if its wait ended inside it: at the
	// window's end the gateway returns the MTF02.
	moved := time.Now()
	version, err := s.catalogTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `DELETE FROM multigres.tablegroup_table
			WHERE schema_name = 'public' AND table_name = $1`, table)
		return err
	})
	require.NoError(t, err)
	s.requireCatalogSnapshot(ctx, t, version)

	select {
	case r := <-done:
		require.NoError(t, r.err)
		assert.Equal(t, target, r.where, "the statement runs where its table moved")
		t.Logf("the statement was served %s after the move", time.Since(moved).Round(time.Millisecond))
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the statement never returned")
	}
	require.True(t, sourceFenced(ctx), "the source tablegroup was fenced throughout")
	for _, f := range snapshot(ctx).Fences() {
		if f.OperationID() == op {
			assert.Equal(t, shardingcatalogpb.FenceState_FENCE_STATE_FENCED, f.State())
		}
	}
}
