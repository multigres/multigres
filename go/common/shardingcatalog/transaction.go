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

import "fmt"

// xactStartUsecFormat is when a transaction began, in microseconds since the
// Unix epoch, of the timestamptz %s. extract(epoch) of a timestamptz is a
// numeric with six decimals, so the product is exact.
const xactStartUsecFormat = "(extract(epoch FROM %s) * 1000000)::bigint"

// XactStartUsecExpr returns the SQL expression for when a transaction began,
// in microseconds since the Unix epoch, given the SQL expression of its start
// as a timestamptz: transaction_timestamp() in the transaction itself, or
// pg_stat_activity.xact_start of its session, which is the same timestamp.
// Everything that reads a transaction's start time uses it, so that the
// numbers compare equal.
func XactStartUsecExpr(timestamp string) string {
	return fmt.Sprintf(xactStartUsecFormat, timestamp)
}

// ShardTransactionSQL is the statement a gateway runs in a client's
// transaction on a shard to read the identity it gives
// BeginShardedTableChange (ShardTransaction): the transaction's id and when
// it began. The shard's pooler compares the same start-time expression when
// it is asked what became of the transaction (GetTransactionStatus), so the
// gateway must use this statement and not a time of its own: a start time
// that differs reads as another transaction's, and the intent of a running
// transaction is then deleted. Both functions are open to any role.
//
// A later change could have the shard's pooler return the identity itself,
// on the response to opening the transaction there, so that the gateway
// only forwards it and the consensus rule comes from the shard too. That
// belongs with the gateway's side of the DDL.
var ShardTransactionSQL = "SELECT pg_current_xact_id()::text::bigint, " + XactStartUsecExpr("transaction_timestamp()")
