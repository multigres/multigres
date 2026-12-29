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

package engine

import (
	"fmt"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// TransactionTarget returns the tablegroup and shard a request for
// tableGroup/shard runs on, which inside a transaction is the shard the
// transaction runs on.
//
// A transaction runs on one shard: the one its first statement to reach a
// pooler opened it on (BEGIN is deferred until then). A reserved connection on
// a second shard would be a second PostgreSQL transaction, started with a
// plain BEGIN rather than the client's, and committed separately from the
// first: nothing makes the two atomic. So a request for another shard is
// refused with 0A000 when it is bound to its target (it names tables, or
// session state, that are there; see PlanExecInfo.BoundTarget), and is sent to
// the transaction's shard when it is not: SAVEPOINT, SET LOCAL and other
// statements that name no table belong to the transaction wherever it runs.
// The same holds for the implicit transaction of a multi-statement query or an
// extended-protocol pipeline.
//
// Outside a transaction, and in one that has not reached a pooler yet, the
// request runs on the target it names.
//
// Every request that runs, describes or prepares a statement on a shard goes
// through it: ScatterConn for the execute paths, which every primitive
// reaches, and the callers that know whether the statement is bound for
// Describe and COPY, whose requests do not carry a PlanExecInfo.
func TransactionTarget(conn *server.Conn, state *handler.MultigatewayConnectionState, tableGroup, shard string, bound bool) (string, string, error) {
	if conn == nil || state == nil || !conn.IsInTransaction() {
		return tableGroup, shard, nil
	}
	txn := state.TransactionShard()
	if txn == nil || (txn.GetTableGroup() == tableGroup && txn.GetShard() == shard) {
		return tableGroup, shard, nil
	}
	if !bound {
		return txn.GetTableGroup(), txn.GetShard(), nil
	}
	return "", "", mterrors.NewFeatureNotSupported(fmt.Sprintf(
		"a transaction cannot span tablegroups: it runs on tablegroup %q (shard %s), and this statement is for tablegroup %q (shard %s)",
		txn.GetTableGroup(), txn.GetShard(), tableGroup, shard))
}
