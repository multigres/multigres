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

package heartbeat

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
	"github.com/multigres/multigres/go/services/multipooler/internal/tableschema"
)

// UpgradeSchema adds both quorum-commit columns to the original three-column table, on
// multigres.heartbeat.
func TestUpgradeSchema(t *testing.T) {
	qs := mock.NewQueryService()
	qs.AddQueryPatternOnce("^"+regexp.QuoteMeta(tableschema.ColumnNamesSQL)+"$",
		mock.MakeQueryResult([]string{"attname"}, [][]any{{"shard_id"}, {"leader_id"}, {"ts"}}))
	qs.AddQueryPatternOnce("SET LOCAL lock_timeout", mock.MakeQueryResult(nil, nil))
	qs.AddQueryPatternOnce("^ALTER TABLE multigres.heartbeat ADD COLUMN IF NOT EXISTS quorum_commit_lsn pg_lsn$", mock.MakeQueryResult(nil, nil))
	qs.AddQueryPatternOnce("^ALTER TABLE multigres.heartbeat ADD COLUMN IF NOT EXISTS quorum_commit_ts TIMESTAMPTZ$", mock.MakeQueryResult(nil, nil))

	require.NoError(t, UpgradeSchema(t.Context(), qs))
	assert.NoError(t, qs.ExpectationsWereMet())
}
