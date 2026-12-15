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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/parser"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/parser/datum"
	"github.com/multigres/multigres/go/common/parser/pgoid"
	"github.com/multigres/multigres/go/common/shardindex"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	shardingcatalogpb "github.com/multigres/multigres/go/pb/shardingcatalog"
	"github.com/multigres/multigres/go/test/utils"
)

// ShardedTable is a sharded table CreateShardedTable made in a provisioned
// tablegroup.
type ShardedTable struct {
	TableGroup string
	Schema     string
	Name       string
	// KeyColumns are the primary shard key's columns, in key order.
	KeyColumns []string
	// IndexName is the shard index the key uses.
	IndexName  string
	TableID    int64
	ShardKeyID int64
	// RoutingVersion is a routing_version at which the catalog has the
	// table. Pass it to WaitForGatewayRoutingVersion.
	RoutingVersion int64
}

// QualifiedName is the table's schema-qualified, quoted name.
func (tbl *ShardedTable) QualifiedName() string {
	return pq.QuoteIdentifier(tbl.Schema) + "." + pq.QuoteIdentifier(tbl.Name)
}

// CreateShardedTable runs ddl through the setup's gateway and drops the table
// again, through the gateway, when the test ends. ddl is a CREATE TABLE with
// a schema-qualified name, a PRIMARY SHARD KEY and the TABLEGROUP of a
// provisioned tablegroup:
//
//	CREATE TABLE public.orders (id bigint PRIMARY KEY, PRIMARY SHARD KEY (id)) TABLEGROUP commerce
//
// The gateway creates the table on every shard of the tablegroup and records
// it in the sharding catalog; CreateShardedTable checks both. The setup needs
// a gateway started with --enable-tablegroup-ddl
// (WithMultigatewayExtraArgs).
//
// Call it from a test, not from a shared setup's constructor: the table is
// dropped by the calling test's cleanup, so tests sharing a setup do not leak
// tables into each other. Give tables names no other test of the package
// uses.
func (s *ShardSetup) CreateShardedTable(t *testing.T, ddl string) *ShardedTable {
	t.Helper()
	require.NotNil(t, s.Multigateway, "CreateShardedTable runs its statement through a gateway")
	stmts, err := parser.ParseSQL(ddl)
	require.NoError(t, err, "parse %s", ddl)
	require.Len(t, stmts, 1)
	create, ok := stmts[0].(*ast.CreateStmt)
	require.True(t, ok, "not a CREATE TABLE: %s", ddl)
	keys := ast.PrimaryShardKeys(create.TableElts)
	require.Len(t, keys, 1, "a sharded table has one PRIMARY SHARD KEY: %s", ddl)
	require.NotEmpty(t, create.Relation.SchemaName, "name the table's schema: %s", ddl)

	tbl := &ShardedTable{
		TableGroup: create.TableGroup, Schema: create.Relation.SchemaName, Name: create.Relation.RelName,
		KeyColumns: keys[0].ColumnNames(),
	}
	g := s.TableGroup(t, tbl.TableGroup)

	db, err := sql.Open("postgres", GetTestUserDSN("localhost", s.MultigatewayPgPort, "sslmode=disable", "connect_timeout=5"))
	require.NoError(t, err)
	t.Cleanup(func() {
		defer db.Close()
		s.dropShardedTable(t, db, tbl)
	})
	_, err = db.ExecContext(t.Context(), ddl)
	require.NoError(t, err, "create %s through the gateway", tbl.QualifiedName())

	for _, sh := range g.Shards {
		var exists bool
		require.NoError(t, sh.PrimaryDB(t).QueryRowContext(t.Context(), "SELECT to_regclass($1) IS NOT NULL", tbl.QualifiedName()).Scan(&exists))
		require.True(t, exists, "%s was not created on the primary of %s", tbl.QualifiedName(), sh)
	}

	snap := s.requireCatalogSnapshot(t.Context(), t, 0)
	got, ok := snap.Table(tbl.Schema, tbl.Name)
	require.True(t, ok, "the snapshot at routing_version %d has no table %s", snap.RoutingVersion(), tbl.QualifiedName())
	require.Equal(t, tbl.TableGroup, got.TableGroup().Name())
	key := got.PrimaryShardKey()
	require.NotNil(t, key, "%s has no active primary shard key in the snapshot", tbl.QualifiedName())
	require.Equal(t, tbl.KeyColumns, key.Columns())
	params, err := shardindex.ParseParams(key.ShardIndex().Params())
	require.NoError(t, err)
	_, err = shardindex.New(key.ShardIndex().Type(), key.ShardIndex().Name(), params)
	require.NoError(t, err, "the snapshot's shard index does not build")
	tbl.TableID, tbl.ShardKeyID, tbl.IndexName, tbl.RoutingVersion = got.ID(), key.ID(), key.ShardIndex().Name(), snap.RoutingVersion()
	t.Logf("CreateShardedTable: %s in %s keyed by %v via %s at routing_version %d",
		tbl.QualifiedName(), tbl.TableGroup, tbl.KeyColumns, tbl.IndexName, tbl.RoutingVersion)
	return tbl
}

// dropShardedTable drops tbl through the gateway and checks that the catalog
// no longer has it. It runs from test cleanup, after the test's context is
// cancelled, and retries: a test that failed a shard over may end before the
// gateway routes to the shard's new primary.
func (s *ShardSetup) dropShardedTable(t *testing.T, gateway *sql.DB, tbl *ShardedTable) {
	t.Helper()
	deadline := time.Now().Add(utils.ScaleTimeout(60 * time.Second))
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, err := gateway.ExecContext(ctx, "DROP TABLE IF EXISTS "+tbl.QualifiedName())
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			require.NoError(t, err, "drop %s through the gateway", tbl.QualifiedName())
		}
		time.Sleep(time.Second)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	snap := s.requireCatalogSnapshot(ctx, t, 0)
	_, ok := snap.Table(tbl.Schema, tbl.Name)
	require.False(t, ok, "%s is still in the catalog after it was dropped", tbl.QualifiedName())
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
	resp, err := client.Manager.GetRoutingSnapshot(ctx, &multipoolermanagerdatapb.GetRoutingSnapshotRequest{})
	require.NoError(t, err, "GetRoutingSnapshot on the catalog primary")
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
