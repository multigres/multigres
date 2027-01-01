// Copyright 2027 Supabase, Inc.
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

package shardingcatalog

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The statement and the expression are a contract between the gateway, which
// reads a transaction's identity, and the pooler, which is asked about it
// later: a change to either text has to be a deliberate one.
func TestShardTransactionSQL(t *testing.T) {
	assert.Equal(t,
		"SELECT pg_current_xact_id()::text::bigint, (extract(epoch FROM transaction_timestamp()) * 1000000)::bigint",
		ShardTransactionSQL)
	assert.Equal(t, "(extract(epoch FROM a.xact_start) * 1000000)::bigint", XactStartUsecExpr("a.xact_start"))
}
