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

package consensus

import (
	"errors"
	"testing"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCreateRuleTables_RequiresPolicyAndBootstrapID: nothing is created without them.
func TestCreateRuleTables_RequiresPolicyAndBootstrapID(t *testing.T) {
	unset := testBootstrapPolicy()
	unset.QuorumType = clustermetadatapb.QuorumType_QUORUM_TYPE_UNKNOWN
	for _, tt := range []struct {
		name   string
		policy *clustermetadatapb.DurabilityPolicy
		id     *clustermetadatapb.ID
		want   string
	}{
		{"no policy", nil, testBootstrapID(), "durability policy required"},
		{"policy without a quorum type", unset, testBootstrapID(), "invalid durability policy"},
		{"no bootstrap ID", testBootstrapPolicy(), nil, "bootstrapID is required"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := mock.NewQueryService()
			err := newMockRuleStore(m).CreateRuleTables(t.Context(), tt.policy, tt.id)
			require.ErrorContains(t, err, tt.want)
			assert.Zero(t, m.AdminQueryCount())
		})
	}
}

// writeAndAwaitQuorumPattern matches writeAndAwaitQuorum's no-op write.
const writeAndAwaitQuorumPattern = `(?s)SET proposal_created_at = proposal_created_at.*RETURNING 1`

func TestWriteAndAwaitQuorum(t *testing.T) {
	newStore := func(configure func(*mock.QueryService)) *ruleStore {
		mockQueryService := mock.NewQueryService()
		configure(mockQueryService)
		return newMockRuleStore(mockQueryService)
	}

	t.Run("succeeds once the write returns", func(t *testing.T) {
		rs := newStore(func(qs *mock.QueryService) {
			qs.AddQueryPattern(writeAndAwaitQuorumPattern, mock.MakeQueryResult(
				[]string{"?column?"}, [][]any{{int64(1)}}))
		})
		err := rs.tables.writeAndAwaitQuorum(t.Context(), testRuleNumber(4, 1))
		require.NoError(t, err)
	})

	t.Run("a query error is wrapped", func(t *testing.T) {
		rs := newStore(func(qs *mock.QueryService) {
			qs.AddQueryPatternWithError(writeAndAwaitQuorumPattern, errors.New("connection reset"))
		})
		err := rs.tables.writeAndAwaitQuorum(t.Context(), testRuleNumber(4, 1))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "the no-op write to the proposal failed")
		assert.Contains(t, err.Error(), "connection reset")
	})

	t.Run("no row means the proposal changed under us", func(t *testing.T) {
		rs := newStore(func(qs *mock.QueryService) {
			qs.AddQueryPattern(writeAndAwaitQuorumPattern, mock.MakeQueryResult(
				[]string{"?column?"}, [][]any{}))
		})
		err := rs.tables.writeAndAwaitQuorum(t.Context(), testRuleNumber(4, 1))
		assert.ErrorIs(t, err, errRuleConflict)
	})
}
