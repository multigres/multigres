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

package shardindex

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
)

func TestForPrimaryShardKey(t *testing.T) {
	t.Run("the built-in hash index on one column", func(t *testing.T) {
		index, err := ForPrimaryShardKey("hash", HashType, "{}", 1)
		require.NoError(t, err)
		assert.Equal(t, HashType, index.Type())
		_, typed := index.(TypeChecking)
		assert.True(t, typed, "the caller checks the key column's type with it")
	})
	t.Run("a single-column index is refused more columns", func(t *testing.T) {
		_, err := ForPrimaryShardKey("hash", HashType, "{}", 2)
		var diag *mterrors.PgDiagnostic
		require.ErrorAs(t, err, &diag)
		assert.Equal(t, mterrors.PgSSFeatureNotSupported, diag.Code)
		assert.Equal(t, `shard index "hash" takes one column, not 2`, diag.Message)
	})
	t.Run("a type this binary does not have", func(t *testing.T) {
		_, err := ForPrimaryShardKey("by_region", "acme.region", "{}", 1)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "acme.region")
	})
	t.Run("parameters that are not a JSON object of strings", func(t *testing.T) {
		_, err := ForPrimaryShardKey("hash", HashType, "[1]", 1)
		require.Error(t, err)
	})
	t.Run("parameters the type does not take", func(t *testing.T) {
		_, err := ForPrimaryShardKey("hash", HashType, `{"function": "xxhash64"}`, 1)
		require.Error(t, err)
	})
}
