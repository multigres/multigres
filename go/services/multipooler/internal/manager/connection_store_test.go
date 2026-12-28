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
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerservicepb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

// servedRow is the row the catalog gives for a tablegroup: its state, and the name and conninfo of the connection of its foreign tablegroup (empty for a managed
// tablegroup).
// The connection is the one a libpq string names, completed as CREATE CONNECTION stores it.
func servedRow(state, name, dsn string) *sqltypes.Result {
	var conninfo string
	if dsn != "" {
		conn, err := backingconn.ParseDSN(dsn)
		if err != nil {
			panic(err)
		}
		conn.Complete()
		data, err := json.Marshal(conn)
		if err != nil {
			panic(err)
		}
		conninfo = string(data)
	}
	return tableGroupRow(state, name, conninfo)
}

func tableGroupRow(tableGroupState, name, conninfo string) *sqltypes.Result {
	return mock.MakeQueryResult(
		[]string{"state", "name", "conninfo"},
		[][]any{{tableGroupState, name, conninfo}})
}

// tableGroupConnectionQuery is the read of one tablegroup, keyed by its id.
var tableGroupConnectionQuery = "^" + regexp.QuoteMeta(selectCatalogConnectionSQL) + "$"

// TestTableGroupConnectionIsReadFromTheCatalog: how a tablegroup is served is its row and the
// connection of its foreign_tablegroup row, read with one query and no shard, and the connection's
// conninfo is the connection.
func TestTableGroupConnectionIsReadFromTheCatalog(t *testing.T) {
	read := func(t *testing.T, row *sqltypes.Result) (*mock.QueryService, *connectionStore) {
		pm, qs := newTestManagerWithMock(t, constants.DefaultTableGroup, "0-inf")
		qs.AddQueryPattern(tableGroupConnectionQuery, row)
		return qs, newConnectionStore(pm)
	}
	t.Run("a foreign tablegroup", func(t *testing.T) {
		qs, store := read(t, servedRow(tableGroupStateActive, "src", "postgres://u:p@h:5432/db"))
		conn, found, err := store.TableGroupConnection(t.Context(), 7)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, "src", conn.GetName())
		require.Equal(t, []string{"h"}, conn.GetHosts())
		require.Equal(t, []int32{5432}, conn.GetPorts())
		require.Equal(t, "u", conn.GetUser())
		require.EqualValues(t, 1, qs.AdminQueryCount(), "one query, nothing created")
	})
	t.Run("a managed tablegroup has no connection", func(t *testing.T) {
		_, store := read(t, servedRow(tableGroupStateCreating, "", ""))
		conn, found, err := store.TableGroupConnection(t.Context(), 7)
		require.NoError(t, err)
		require.True(t, found)
		require.Nil(t, conn)
	})
	t.Run("no such tablegroup", func(t *testing.T) {
		_, store := read(t, mock.MakeQueryResult(nil, nil))
		conn, found, err := store.TableGroupConnection(t.Context(), 7)
		require.NoError(t, err)
		require.False(t, found)
		require.Nil(t, conn)
	})
	t.Run("a tablegroup being dropped is served to no one", func(t *testing.T) {
		_, store := read(t, servedRow(tableGroupStateDropping, "src", "postgres://u:p@h:5432/db"))
		_, found, err := store.TableGroupConnection(t.Context(), 7)
		require.False(t, found)
		require.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err), "%v", err)
	})
	t.Run("a failure of the read is passed on as it is", func(t *testing.T) {
		pm, qs := newTestManagerWithMock(t, constants.DefaultTableGroup, "0-inf")
		qs.AddQueryPatternWithError(tableGroupConnectionQuery, errors.New("some other failure"))
		_, found, err := newConnectionStore(pm).TableGroupConnection(t.Context(), 7)
		require.False(t, found)
		require.ErrorContains(t, err, "some other failure")
	})
	t.Run("a lost connection to the database is UNAVAILABLE, which the caller retries", func(t *testing.T) {
		pm, qs := newTestManagerWithMock(t, constants.DefaultTableGroup, "0-inf")
		qs.AddQueryPatternWithError(tableGroupConnectionQuery,
			&mterrors.PgDiagnostic{Code: "08006", Message: "connection failure"})
		_, found, err := newConnectionStore(pm).TableGroupConnection(t.Context(), 7)
		require.False(t, found)
		require.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err), "%v", err)
		require.ErrorContains(t, err, "read tablegroup 7")
	})
	t.Run("a catalog that is not set up yet is UNAVAILABLE, which the caller waits out", func(t *testing.T) {
		pm, qs := newTestManagerWithMock(t, constants.DefaultTableGroup, "0-inf")
		qs.AddQueryPatternWithError(tableGroupConnectionQuery,
			&mterrors.PgDiagnostic{Code: mterrors.PgSSUndefinedTable, Message: `relation "multigres.tablegroup" does not exist`})
		_, found, err := newConnectionStore(pm).TableGroupConnection(t.Context(), 7)
		require.False(t, found)
		require.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err), "%v", err)
		require.ErrorContains(t, err, "the catalog is not set up yet")
	})
	t.Run("no query service is UNAVAILABLE, not an unknown error", func(t *testing.T) {
		store := &connectionStore{queryService: func() executor.InternalQueryService { return nil }}
		_, found, err := store.TableGroupConnection(t.Context(), 7)
		require.False(t, found)
		require.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err), "%v", err)
	})
}

// A connection is served from its stored conninfo, and only the conninfo.
func TestTableGroupConnectionIsServedFromTheStoredConnInfo(t *testing.T) {
	read := func(t *testing.T, row *sqltypes.Result) (*multipoolerservicepb.BackingConnection, error) {
		pm, qs := newTestManagerWithMock(t, constants.DefaultTableGroup, "0-inf")
		qs.AddQueryPattern(tableGroupConnectionQuery, row)
		conn, found, err := newConnectionStore(pm).TableGroupConnection(t.Context(), 7)
		if err == nil {
			require.True(t, found)
		}
		return conn, err
	}
	stored := func(conninfo string) *sqltypes.Result {
		return tableGroupRow(tableGroupStateActive, "src", conninfo)
	}

	t.Run("a conninfo", func(t *testing.T) {
		conn, err := read(t, stored(
			`{"host":["db.example.com"],"port":[6543],"dbname":"app","user":"alice","password":"pw","sslmode":"verify-full","sslrootcert":"/ca.pem"}`))
		require.NoError(t, err)
		require.Equal(t, "src", conn.GetName())
		require.Equal(t, []string{"db.example.com"}, conn.GetHosts())
		require.Equal(t, []int32{6543}, conn.GetPorts())
		require.Equal(t, "alice", conn.GetUser())
		require.Equal(t, "pw", conn.GetPassword())
		require.Equal(t, "verify-full", conn.GetSslMode())
		require.Equal(t, "/ca.pem", conn.GetSslRootCert())
	})
	t.Run("a connection that is not valid is refused", func(t *testing.T) {
		_, err := read(t, stored(`{"host":["h"],"port":[5432],"dbname":"app","user":"u","sslmode":"prefer"}`))
		require.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err), "%v", err)
		require.Equal(t, 1, strings.Count(err.Error(), `connection "src"`), "named once: %v", err)
	})
	t.Run("a connection a pooler cannot front is refused by the rules of the pooler", func(t *testing.T) {
		for name, conninfo := range map[string]string{
			"a parameter it does not carry": `{"host":["h"],"port":[5432],"dbname":"app","user":"u","password":"p","sslmode":"prefer","params":{"application_name":"x"}}`,
			"more than one server":          `{"host":["a","b"],"port":[5432],"dbname":"app","user":"u","password":"p","sslmode":"prefer"}`,
		} {
			t.Run(name, func(t *testing.T) {
				_, err := read(t, stored(conninfo))
				require.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err), "%v", err)
				require.Equal(t, 1, strings.Count(err.Error(), `connection "src"`), "named once: %v", err)
			})
		}
	})
	t.Run("a conninfo this version cannot read is refused, never read as less", func(t *testing.T) {
		_, err := read(t, stored(`{"host":["h"],"password":"s3cr3t","future":true}`))
		require.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err), "%v", err)
		require.NotContains(t, err.Error(), "s3cr3t")
	})
}

// connectionFromColumns serves a connection read by its columns, for a foreign tablegroup, by the
// rules GetBackingConnection serves one by: every refusal is FAILED_PRECONDITION, naming the
// connection once and no value of it.
func TestConnectionFromColumns(t *testing.T) {
	const secret = "s3cr3t"
	t.Run("a connection a pooler can front", func(t *testing.T) {
		conn, err := connectionFromColumns("src", `{"host":["h"],"port":[5432],"dbname":"app","user":"u","password":"`+secret+`","sslmode":"prefer"}`)
		require.NoError(t, err)
		require.Equal(t, "src", conn.GetName())
		require.Equal(t, []string{"h"}, conn.GetHosts())
		require.Equal(t, "app", conn.GetDatabase())
	})
	for name, tc := range map[string]struct {
		conninfo string
		msg      string
	}{
		"no conninfo":                    {"", "stored connection cannot be read"},
		"an undecodable conninfo":        {"{", "stored connection cannot be read"},
		"a conninfo of a later version":  {`{"host":["h"],"password":"` + secret + `","future":true}`, "stored connection cannot be read"},
		"a connection that is not valid": {`{"host":["h"],"port":[5432],"dbname":"app","user":"u","sslmode":"prefer"}`, "invalid connection"},
		"more than one server":           {`{"host":["a","b"],"port":[5432],"dbname":"app","user":"u","password":"` + secret + `","sslmode":"prefer"}`, "more than one server"},
		"a parameter it does not carry":  {`{"host":["h"],"port":[5432],"dbname":"app","user":"u","password":"` + secret + `","sslmode":"prefer","params":{"application_name":"x"}}`, "application_name"},
	} {
		t.Run(name+" is refused", func(t *testing.T) {
			_, err := connectionFromColumns("src", tc.conninfo)
			require.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err), "%v", err)
			require.ErrorContains(t, err, tc.msg)
			require.Equal(t, 1, strings.Count(err.Error(), `connection "src"`), "%v", err)
			require.NotContains(t, err.Error(), secret)
		})
	}
}
