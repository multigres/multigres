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
	"regexp"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/dtx"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

// These tests cover what the PostgreSQL tests in store_pg_test.go can't show:
// that EnsureSchema writes nothing when the table exists, and that invalid
// input is refused before any query runs.

var testGID = dtx.GID{CoordinatorShardID: 42, TxnID: uuid.MustParse("3f9c2a1e-7b4d-4c8e-9a51-0d2e6f8b1c47")}

func shardRef(db, tg, shard string) *clustermetadatapb.ShardRef {
	return &clustermetadatapb.ShardRef{Database: db, TableGroup: tg, Shard: shard}
}

func pattern(sql string) string { return "^" + regexp.QuoteMeta(sql) + "$" }

func TestEnsureSchemaWritesNothingWhenTheTableExists(t *testing.T) {
	m := mock.NewQueryService()
	m.AddQueryPattern(pattern(TableExistsSQL), mock.MakeQueryResult([]string{"exists"}, [][]any{{"t"}}))
	// No pattern for CreateTableSQL: running it would fail the call.

	require.NoError(t, New(m).EnsureSchema(t.Context()))
}

func TestInsertRejectsInvalidParticipants(t *testing.T) {
	for name, ps := range map[string][]*clustermetadatapb.ShardRef{
		"none":           nil,
		"nil entry":      {shardRef("db", "tg", "0-inf"), nil},
		"empty shard":    {shardRef("db", "tg", "")},
		"empty tg":       {shardRef("db", "", "0-inf")},
		"empty database": {shardRef("", "tg", "0-inf")},
	} {
		t.Run(name, func(t *testing.T) {
			m := mock.NewQueryService() // no patterns: any query fails the test
			err := New(m).Insert(t.Context(), testGID, ps)
			require.Error(t, err)
			assert.Zero(t, m.AdminQueryCount())
		})
	}
}

func TestDecideRejectsInvalidTarget(t *testing.T) {
	for _, to := range []State{Preparing, "", "committed"} {
		m := mock.NewQueryService()
		_, err := New(m).Decide(t.Context(), testGID, to)
		require.Error(t, err, "Decide(%q)", to)
		assert.Zero(t, m.AdminQueryCount())
	}
}

func TestDeleteRefusesAPreparingRecord(t *testing.T) {
	m := mock.NewQueryService()
	_, err := New(m).Delete(t.Context(), testGID, Preparing)
	require.Error(t, err)
	assert.Zero(t, m.AdminQueryCount())
}
