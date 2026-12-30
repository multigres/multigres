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
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/datum"
	"github.com/multigres/multigres/go/common/parser/pgoid"
	"github.com/multigres/multigres/go/common/shardindex"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/test/utils"
)

// ShardedTable is a table RegisterShardedTable placed in a provisioned
// tablegroup with a primary shard key.
type ShardedTable struct {
	TableGroup string
	Schema     string
	Name       string
	// KeyColumns are the primary shard key's columns, in key order.
	KeyColumns []string
	// IndexName is the hash shard index the key uses.
	IndexName  string
	TableID    int64
	ShardKeyID int64
	// RoutingVersion is the routing_version the registration committed at.
	// Pass it to WaitForGatewayRoutingVersion.
	RoutingVersion int64
}

// QualifiedName is the table's schema-qualified, quoted name.
func (tbl *ShardedTable) QualifiedName() string {
	return pq.QuoteIdentifier(tbl.Schema) + "." + pq.QuoteIdentifier(tbl.Name)
}

// RegisterShardedTable creates a table in the provisioned tablegroup tableGroup
// with a primary shard key on keyColumns through the hash shard index
// indexName, and removes it again when the test ends.
//
// It runs ddl, the table's CREATE TABLE statement, on every shard's primary
// and waits for the replicas to replay it. It then records the table in the
// sharding catalog (see registerShardedTableInCatalog) and checks that the
// catalog primary serves a valid snapshot containing it.
//
// Call it from a test, not from a shared setup's constructor: the table is
// unregistered and dropped by the calling test's cleanup, so tests sharing a
// setup do not leak tables into each other. Give tables names no other test of
// the package uses.
func (s *ShardSetup) RegisterShardedTable(t *testing.T, tableGroup, schema, table, ddl string, keyColumns []string, indexName string) *ShardedTable {
	t.Helper()
	g := s.TableGroup(t, tableGroup)
	require.NotEmpty(t, keyColumns, "a primary shard key needs at least one column")

	tbl := &ShardedTable{TableGroup: tableGroup, Schema: schema, Name: table, KeyColumns: keyColumns, IndexName: indexName}
	// Registered before any CREATE, so a CREATE that fails on a later shard
	// still drops the table on the shards before it, and before the catalog
	// cleanup, so it runs after the catalog rows are removed.
	t.Cleanup(func() { s.dropShardedTable(t, g, tbl) })
	for _, sh := range g.Shards {
		_, err := sh.PrimaryDB(t).ExecContext(t.Context(), ddl)
		require.NoError(t, err, "create %s on the primary of %s", tbl.QualifiedName(), sh)
	}
	for _, sh := range g.Shards {
		sh.WaitForReplicasCaughtUp(t)
	}

	createdIndex := s.registerShardedTableInCatalog(t, g, tbl)
	t.Cleanup(func() { s.unregisterShardedTable(t, tbl, createdIndex) })

	snap := s.requireCatalogSnapshot(t.Context(), t, tbl.RoutingVersion)
	got, ok := snap.Table(schema, table)
	require.True(t, ok, "the snapshot at routing_version %d has no table %s", tbl.RoutingVersion, tbl.QualifiedName())
	require.Equal(t, tbl.TableID, got.ID())
	require.Equal(t, tableGroup, got.TableGroup().Name())
	key := got.PrimaryShardKey()
	require.NotNil(t, key, "%s has no active primary shard key in the snapshot", tbl.QualifiedName())
	require.Equal(t, tbl.ShardKeyID, key.ID())
	require.Equal(t, keyColumns, key.Columns())
	require.Equal(t, indexName, key.ShardIndex().Name())
	require.Equal(t, shardindex.HashType, key.ShardIndex().Type())
	params, err := shardindex.ParseParams(key.ShardIndex().Params())
	require.NoError(t, err)
	_, err = shardindex.New(key.ShardIndex().Type(), key.ShardIndex().Name(), params)
	require.NoError(t, err, "the snapshot's shard index does not build")
	t.Logf("RegisterShardedTable: %s in %s keyed by %v via %s at routing_version %d",
		tbl.QualifiedName(), tableGroup, keyColumns, indexName, tbl.RoutingVersion)
	return tbl
}

// The functions from here to the end of the section are the only place that
// writes the sharding catalog directly.
//
// THIS IS A STAND-IN for table and shard-key DDL, which does not exist yet.
// It bypasses the catalog primary's catalogStore.write and writes the catalog tables
// over a superuser connection to the catalog primary's postgres, following the
// rules catalogStore.write enforces: lock the catalog_state row first, write the
// rows, advance routing_version and plan_epoch once, all in one transaction;
// then check the served snapshot. Unlike catalogStore.write, it validates only after
// committing (see "Stand-ins to remove" in the package doc for what that
// means for a shared setup). Replace it with the DDL once that exists (see "Stand-ins to remove" in the
// package doc).
//
// The catalog primary publishes its own writes on its health stream at once.
// A direct write is not its own, so it reaches gateways through the primary's
// periodic catalog_state reread (catalogVersionRefreshInterval, 5s), or the
// gateway's poll, whichever comes first.

// catalogTx runs write in one transaction on the catalog primary's postgres:
// it locks catalog_state, runs write, advances routing_version and plan_epoch
// (every table or shard-key change can change how a query is planned), and
// commits. It returns the routing_version committed.
func (s *ShardSetup) catalogTx(ctx context.Context, write func(tx *sql.Tx) error) (int64, error) {
	db, err := openPostgres(ctx, s.GetMultipoolerInstance(s.PrimaryName))
	if err != nil {
		return 0, err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, mterrors.Wrap(err, "begin catalog transaction")
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "SELECT 1 FROM multigres.catalog_state FOR UPDATE"); err != nil {
		return 0, mterrors.Wrap(err, "lock catalog_state")
	}
	if err := write(tx); err != nil {
		return 0, err
	}
	var version int64
	if err := tx.QueryRowContext(ctx,
		"UPDATE multigres.catalog_state SET routing_version = routing_version + 1, plan_epoch = plan_epoch + 1 RETURNING routing_version",
	).Scan(&version); err != nil {
		return 0, mterrors.Wrap(err, "advance catalog versions")
	}
	if err := tx.Commit(); err != nil {
		return 0, mterrors.Wrap(err, "commit catalog transaction")
	}
	return version, nil
}

// registerShardedTableInCatalog records tbl in the catalog: the hash shard
// index (reused when one of that name exists, which must then be an active
// hash index without parameters), the tablegroup_table row, and an active
// primary shard key with its columns. It fills in tbl's ids and routing
// version, and reports whether it created the shard index.
func (s *ShardSetup) registerShardedTableInCatalog(t *testing.T, g *ProvisionedTableGroup, tbl *ShardedTable) (createdIndex bool) {
	t.Helper()
	ctx := t.Context()
	version, err := s.catalogTx(ctx, func(tx *sql.Tx) error {
		var state string
		if err := tx.QueryRowContext(ctx, "SELECT state FROM multigres.tablegroup WHERE tablegroup_id = $1", g.ID).Scan(&state); err != nil {
			return mterrors.Wrapf(err, "read tablegroup %s", g.Name)
		}
		if state != "active" {
			return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "tablegroup %s is %s, not active", g.Name, state)
		}

		var indexID int64
		err := tx.QueryRowContext(ctx, `INSERT INTO multigres.shard_index (name, type, params, state)
			VALUES ($1, $2, '{}', 'active') ON CONFLICT (name) DO NOTHING RETURNING shard_index_id`,
			tbl.IndexName, shardindex.HashType).Scan(&indexID)
		switch {
		case err == nil:
			createdIndex = true
		case errors.Is(err, sql.ErrNoRows):
			var typ, params, state string
			if err := tx.QueryRowContext(ctx, "SELECT shard_index_id, type, params::text, state FROM multigres.shard_index WHERE name = $1",
				tbl.IndexName).Scan(&indexID, &typ, &params, &state); err != nil {
				return mterrors.Wrapf(err, "read shard index %s", tbl.IndexName)
			}
			if typ != shardindex.HashType || params != "{}" || state != "active" {
				return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
					"shard index %s exists as type %s, params %s, state %s; want an active hash index without parameters",
					tbl.IndexName, typ, params, state)
			}
		default:
			return mterrors.Wrapf(err, "create shard index %s", tbl.IndexName)
		}

		if err := tx.QueryRowContext(ctx, `INSERT INTO multigres.tablegroup_table (schema_name, table_name, tablegroup_id)
			VALUES ($1, $2, $3) RETURNING table_id`, tbl.Schema, tbl.Name, g.ID).Scan(&tbl.TableID); err != nil {
			return mterrors.Wrapf(err, "insert %s into tablegroup %s", tbl.QualifiedName(), g.Name)
		}
		if err := tx.QueryRowContext(ctx, `INSERT INTO multigres.shard_key (table_id, shard_index_id, name, role, state)
			VALUES ($1, $2, 'primary', 'primary', 'active') RETURNING shard_key_id`, tbl.TableID, indexID).Scan(&tbl.ShardKeyID); err != nil {
			return mterrors.Wrapf(err, "insert the primary shard key of %s", tbl.QualifiedName())
		}
		for i, column := range tbl.KeyColumns {
			if _, err := tx.ExecContext(ctx, `INSERT INTO multigres.shard_key_column (shard_key_id, position, column_name)
				VALUES ($1, $2, $3)`, tbl.ShardKeyID, i+1, column); err != nil {
				return mterrors.Wrapf(err, "insert shard key column %s of %s", column, tbl.QualifiedName())
			}
		}
		return nil
	})
	require.NoError(t, err, "register %s in the catalog", tbl.QualifiedName())
	tbl.RoutingVersion = version
	return createdIndex
}

// unregisterShardedTable removes what registerShardedTableInCatalog wrote: the
// table's shard keys and its tablegroup_table row, and the shard index when
// the registration created it and no other shard key uses it. It runs from
// test cleanup, after the test's context is cancelled.
func (s *ShardSetup) unregisterShardedTable(t *testing.T, tbl *ShardedTable, createdIndex bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	version, err := s.catalogTx(ctx, func(tx *sql.Tx) error {
		stmts := []string{
			"DELETE FROM multigres.shard_key_column WHERE shard_key_id IN (SELECT shard_key_id FROM multigres.shard_key WHERE table_id = $1)",
			"DELETE FROM multigres.shard_key WHERE table_id = $1",
			"DELETE FROM multigres.tablegroup_table WHERE table_id = $1",
		}
		for _, stmt := range stmts {
			if _, err := tx.ExecContext(ctx, stmt, tbl.TableID); err != nil {
				return mterrors.Wrapf(err, "unregister %s", tbl.QualifiedName())
			}
		}
		if createdIndex {
			if _, err := tx.ExecContext(ctx, `DELETE FROM multigres.shard_index i WHERE i.name = $1
				AND NOT EXISTS (SELECT 1 FROM multigres.shard_key k WHERE k.shard_index_id = i.shard_index_id)`, tbl.IndexName); err != nil {
				return mterrors.Wrapf(err, "remove shard index %s", tbl.IndexName)
			}
		}
		return nil
	})
	require.NoError(t, err)
	snap := s.requireCatalogSnapshot(ctx, t, version)
	_, ok := snap.Table(tbl.Schema, tbl.Name)
	require.False(t, ok, "%s is still in the catalog after it was unregistered", tbl.QualifiedName())
	t.Logf("unregistered %s at routing_version %d", tbl.QualifiedName(), version)
}

// End of the direct catalog writes.

// dropShardedTable drops tbl on every shard's primary, found by asking
// postgres (findPrimaryPostgres) rather than trusting PrimaryName, which is
// stale after a failover the test did not wait for. It runs from test
// cleanup.
func (s *ShardSetup) dropShardedTable(t *testing.T, g *ProvisionedTableGroup, tbl *ShardedTable) {
	t.Helper()
	for _, sh := range g.Shards {
		func() {
			ctx, cancel := context.WithTimeout(context.Background(), utils.ScaleTimeout(60*time.Second))
			defer cancel()
			db, primary, err := sh.findPrimaryPostgres(ctx)
			require.NoError(t, err, "find the primary of %s to drop %s", sh, tbl.QualifiedName())
			defer db.Close()
			_, err = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+tbl.QualifiedName())
			require.NoError(t, err, "drop %s on %s primary %s", tbl.QualifiedName(), sh, primary)
		}()
	}
}

// DropTableIfExists drops the table on the shard's primary, if it is there.
// Like dropShardedTable it finds the primary by asking postgres, so it suits
// the cleanup of a test that creates a table on the shards itself.
func (sh *ProvisionedShard) DropTableIfExists(t *testing.T, qualifiedName string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), utils.ScaleTimeout(60*time.Second))
	defer cancel()
	db, primary, err := sh.findPrimaryPostgres(ctx)
	require.NoError(t, err, "find the primary of %s to drop %s", sh, qualifiedName)
	defer db.Close()
	_, err = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+qualifiedName)
	require.NoError(t, err, "drop %s on %s primary %s", qualifiedName, sh, primary)
}

// requireCatalogSnapshot fetches the catalog primary's snapshot, fails the test
// unless it validates (shardingcatalog.New) and is at routing_version
// minVersion or later, and returns it.
func (s *ShardSetup) requireCatalogSnapshot(ctx context.Context, t *testing.T, minVersion int64) *shardingcatalog.Snapshot {
	t.Helper()
	pb := s.CatalogSnapshot(ctx, t)
	require.GreaterOrEqual(t, pb.GetRoutingVersion(), minVersion, "the catalog primary serves an older routing_version")
	snap, err := shardingcatalog.New(pb)
	require.NoError(t, err, "the catalog primary serves an invalid snapshot at routing_version %d", pb.GetRoutingVersion())
	return snap
}

// CatalogSnapshot returns the routing snapshot the catalog primary serves.
func (s *ShardSetup) CatalogSnapshot(ctx context.Context, t *testing.T) *shardingcatalogpb.Snapshot {
	t.Helper()
	client, err := NewMultipoolerClient(s.GetPrimary(t).Multipooler.GrpcPort)
	require.NoError(t, err)
	defer client.Close()
	resp, err := client.Manager.GetShardingCatalog(ctx, &multipoolermanagerdatapb.GetShardingCatalogRequest{})
	require.NoError(t, err, "GetShardingCatalog on the catalog primary")
	require.NotNil(t, resp.GetSnapshot())
	return resp.GetSnapshot()
}

// HashRoutingID returns the routing identifier the built-in hash shard index
// gives key: int8send(hashint8extended(key, HashSeed)).
func HashRoutingID(t *testing.T, key int64) []byte {
	t.Helper()
	idx, err := shardindex.New(shardindex.HashType, shardindex.HashType, nil)
	require.NoError(t, err)
	id, err := idx.(shardindex.Hashing).Hash(shardindex.Value{Type: pgoid.INT8OID, Datum: datum.Int64GetDatum(key)})
	require.NoError(t, err)
	return id
}

// ShardForKey returns the shard of the provisioned tablegroup tableGroup that
// a row whose hash shard key is key belongs to.
func (s *ShardSetup) ShardForKey(t *testing.T, tableGroup string, key int64) *ProvisionedShard {
	t.Helper()
	id := HashRoutingID(t, key)
	for _, sh := range s.TableGroup(t, tableGroup).Shards {
		if sh.Contains(id) {
			return sh
		}
	}
	t.Fatalf("no shard of %s contains routing identifier %x", tableGroup, id)
	return nil
}

// InsertShardedRows inserts rows into tbl, each through the primary of the
// shard its key belongs to. columns names the values of each row and must
// include tbl's single key column, whose values must be integers. It returns
// how many rows went to each shard, by shard name.
//
// It stands in for writing through the gateway, which does not route to
// provisioned tablegroups yet. Remove it once it does (see "Stand-ins to
// remove" in the package doc).
func (s *ShardSetup) InsertShardedRows(t *testing.T, tbl *ShardedTable, columns []string, rows ...[]any) map[string]int {
	t.Helper()
	require.Len(t, tbl.KeyColumns, 1, "InsertShardedRows places rows by a single-column hash key")
	keyAt := -1
	quoted := make([]string, len(columns))
	params := make([]string, len(columns))
	for i, c := range columns {
		if c == tbl.KeyColumns[0] {
			keyAt = i
		}
		quoted[i] = pq.QuoteIdentifier(c)
		params[i] = fmt.Sprintf("$%d", i+1)
	}
	require.GreaterOrEqual(t, keyAt, 0, "columns %v do not include the key column %s", columns, tbl.KeyColumns[0])
	//nolint:gosec // G201: the identifiers are quoted and the values are parameters.
	stmt := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", tbl.QualifiedName(), strings.Join(quoted, ", "), strings.Join(params, ", "))

	perShard := map[string]int{}
	dbs := map[*ProvisionedShard]*sql.DB{}
	for _, row := range rows {
		require.Len(t, row, len(columns))
		sh := s.ShardForKey(t, tbl.TableGroup, toInt64(t, row[keyAt]))
		db, ok := dbs[sh]
		if !ok {
			db = sh.PrimaryDB(t)
			dbs[sh] = db
		}
		_, err := db.ExecContext(t.Context(), stmt, row...)
		require.NoError(t, err, "insert into %s on %s", tbl.QualifiedName(), sh)
		perShard[sh.Name]++
	}
	return perShard
}

// toInt64 converts an integer key value to int64.
func toInt64(t *testing.T, v any) int64 {
	t.Helper()
	switch n := v.(type) {
	case int:
		return int64(n)
	case int16:
		return int64(n)
	case int32:
		return int64(n)
	case int64:
		return n
	}
	t.Fatalf("key value %v (%T) is not an integer", v, v)
	return 0
}
