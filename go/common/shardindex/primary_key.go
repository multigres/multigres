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
	"fmt"

	"github.com/multigres/multigres/go/common/mterrors"
)

// ForPrimaryShardKey builds the shard index name from its catalog row (its
// type and its parameters as text) and checks that it can back a primary shard
// key of that many columns: the type is registered in this binary, a value
// maps to at most one routing identifier, and a single-column index gets
// exactly one column. Shard-key DDL calls it on both sides: the gateway before
// it runs the statement, and the catalog primary before it records the key.
func ForPrimaryShardKey(name, typ, params string, columns int) (ShardIndex, error) {
	parsed, err := ParseParams(params)
	if err != nil {
		return nil, err
	}
	index, err := New(typ, name, parsed)
	if err != nil {
		return nil, err
	}
	if !index.IsUnique() {
		return nil, mterrors.NewPgError("ERROR", mterrors.PgSSInvalidTableDefinition,
			fmt.Sprintf("shard index %q cannot back a primary shard key", name),
			"A primary shard key places rows, which needs a shard index that maps a value to one place.")
	}
	if _, single := index.(SingleColumn); single && columns != 1 {
		return nil, mterrors.NewPgError("ERROR", mterrors.PgSSFeatureNotSupported,
			fmt.Sprintf("shard index %q takes one column, not %d", name, columns), "")
	}
	return index, nil
}
