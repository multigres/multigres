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

package engine

import (
	"context"
	"errors"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/shardingcatalog"
	"github.com/multigres/multigres/go/common/sqltypes"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multigateway/handler"
)

// A sharded CREATE TABLE or DROP TABLE changes two things: the table on every
// shard of its tablegroup, in the session's transaction on each, and the
// sharding catalog, in a transaction the catalog primary holds open for the
// session (the catalog transaction; see the multipooler's
// catalog_transaction.go). The two end together, with the session's
// transaction:
//
//   - COMMIT asks the catalog primary to check that the catalog transaction
//     can still commit (PREPARE), commits the shards, and then commits the
//     catalog transaction.
//   - ROLLBACK, a failed statement and a closed connection roll it back.
//
// That is not atomic: a failure between the shards' commit and the catalog's
// leaves tables on the shards that the catalog does not know, or the reverse
// for a drop. The PREPARE step makes the window small, and running the
// statement again with IF NOT EXISTS (a create) or IF EXISTS (a drop) repairs
// it. Two-phase commit across the catalog and the shards will close the
// window.

// ShardedTableCatalog is the sharding catalog as sharded table DDL uses it:
// the catalog primary's calls that record a table, and the gateway's own copy
// of the catalog. database names the database whose catalog it is. Errors of
// the three calls are gRPC status errors from the pooler.
type ShardedTableCatalog interface {
	RegisterShardedTable(ctx context.Context, database string, req *multipoolermanagerdatapb.RegisterShardedTableRequest) (*multipoolermanagerdatapb.RegisterShardedTableResponse, error)
	UnregisterShardedTable(ctx context.Context, database string, req *multipoolermanagerdatapb.UnregisterShardedTableRequest) (*multipoolermanagerdatapb.UnregisterShardedTableResponse, error)
	ConcludeCatalogTransaction(ctx context.Context, database string, req *multipoolermanagerdatapb.ConcludeCatalogTransactionRequest) (*multipoolermanagerdatapb.ConcludeCatalogTransactionResponse, error)

	// Snapshot returns the gateway's copy of the database's sharding catalog,
	// or nil when it has none yet. It shows committed state only.
	Snapshot(database string) *shardingcatalog.Snapshot

	// WaitForSnapshot waits until the gateway's copy of the catalog is at
	// least as recent as at.
	WaitForSnapshot(ctx context.Context, database string, at shardingcatalog.Position) error
}

const (
	// catalogConcludeTimeout bounds a commit or rollback of the catalog
	// transaction that has to run whatever became of the statement's context:
	// the shards are already committed, or the session is going away.
	catalogConcludeTimeout = 30 * time.Second

	// catalogSnapshotWait is how long COMMIT waits for the gateway's copy of
	// the catalog to show what the transaction changed, so that the session's
	// next statement is planned against it. The wait is a courtesy: when it
	// runs out, the statement still succeeds.
	catalogSnapshotWait = 5 * time.Second
)

func discardResults(context.Context, *sqltypes.Result) error { return nil }

// concludeCatalog sends one conclusion of the catalog transaction id.
func concludeCatalog(
	ctx context.Context,
	catalog ShardedTableCatalog,
	database, id string,
	action multipoolermanagerdatapb.CatalogTransactionAction,
) (*multipoolermanagerdatapb.ConcludeCatalogTransactionResponse, error) {
	return catalog.ConcludeCatalogTransaction(ctx, database, &multipoolermanagerdatapb.ConcludeCatalogTransactionRequest{
		CatalogTransactionId: id,
		Action:               action,
	})
}

// rollbackCatalogTransaction rolls back the session's catalog transaction, if
// it has one, and forgets it. The call is best effort and does not depend on
// ctx still being live: a rollback that does not arrive is made up for by the
// catalog primary, which rolls a transaction back when it has been open for
// too long.
func rollbackCatalogTransaction(ctx context.Context, catalog ShardedTableCatalog, conn *server.Conn, state *handler.MultigatewayConnectionState) {
	id := state.ClearCatalogTransaction()
	if id == "" || catalog == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), catalogConcludeTimeout)
	defer cancel()
	_, _ = concludeCatalog(ctx, catalog, conn.Database(), id,
		multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_ROLLBACK)
}

// RollbackCatalogTransaction rolls back the catalog transaction of a session
// that is ending, as rollbackCatalogTransaction does.
func RollbackCatalogTransaction(ctx context.Context, catalog ShardedTableCatalog, conn *server.Conn, state *handler.MultigatewayConnectionState) {
	rollbackCatalogTransaction(ctx, catalog, conn, state)
}

// prepareCatalogTransaction has the catalog primary check that the session's
// catalog transaction can still commit, before the shards are committed.
func prepareCatalogTransaction(ctx context.Context, catalog ShardedTableCatalog, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
	if catalog == nil {
		return mterrors.NewPgError("ERROR", mterrors.PgSSInternalError,
			"the transaction changed sharded tables, but the statement ending it cannot reach the sharding catalog", "")
	}
	_, err := concludeCatalog(ctx, catalog, conn.Database(), state.CatalogTransactionID(),
		multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_PREPARE)
	if err != nil {
		return tableGroupAdminError(err)
	}
	return nil
}

// commitCatalogTransaction commits the session's catalog transaction, if it
// has one, after the shards have committed, and forgets it. It then waits,
// for a bounded time, for the gateway's copy of the catalog to show the
// commit.
//
// The commit does not depend on ctx still being live: the shards are
// committed, so a cancelled statement must not leave the catalog behind. An
// error means the catalog and the shards may now disagree.
func commitCatalogTransaction(ctx context.Context, catalog ShardedTableCatalog, conn *server.Conn, state *handler.MultigatewayConnectionState) error {
	id := state.ClearCatalogTransaction()
	if id == "" {
		return nil
	}
	if catalog == nil {
		// prepareCatalogTransaction refuses this before the shards commit.
		return catalogCommitFailedError(errors.New("the sharding catalog cannot be reached"))
	}
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), catalogConcludeTimeout)
	resp, err := concludeCatalog(commitCtx, catalog, conn.Database(), id,
		multipoolermanagerdatapb.CatalogTransactionAction_CATALOG_TRANSACTION_ACTION_COMMIT)
	cancel()
	if err != nil {
		return catalogCommitFailedError(tableGroupAdminError(err))
	}
	waitCtx, cancel := context.WithTimeout(ctx, catalogSnapshotWait)
	defer cancel()
	_ = catalog.WaitForSnapshot(waitCtx, conn.Database(), shardingcatalog.Position{
		Rule:           resp.GetConsensusRule(),
		RoutingVersion: resp.GetRoutingVersion(),
	})
	return nil
}

// catalogCommitFailedError is the error of a transaction whose shards
// committed and whose catalog transaction then did not, or may not have.
func catalogCommitFailedError(cause error) error {
	message := cause.Error()
	var d *mterrors.PgDiagnostic
	if errors.As(cause, &d) {
		message = d.Message
	}
	out := mterrors.NewPgError("ERROR", mterrors.PgSSInternalError,
		"the transaction committed on the shards, but its sharded table changes may not be recorded in the sharding catalog: "+message, "")
	out.Hint = shardedTableRepairHint
	return out
}

// shardCommitFailedError is the error of a transaction that changed sharded
// tables and whose commit failed on the shards. Its catalog transaction was
// rolled back; a shard that did commit now disagrees with the catalog.
func shardCommitFailedError(cause error) error {
	var d *mterrors.PgDiagnostic
	if !errors.As(cause, &d) {
		return cause
	}
	hinted := *d
	if hinted.Hint == "" {
		hinted.Hint = "The transaction's sharded table changes were not recorded in the sharding catalog. " +
			"If the commit reached some of the shards, " + shardedTableRepairSteps
	}
	return &hinted
}

// The repair of a transaction that ended on the shards and in the catalog in
// different ways is to run its statements again. CREATE TABLE IF NOT EXISTS
// records the table and creates it on the shards that lack it; DROP TABLE IF
// EXISTS removes it from the catalog and from the shards that still have it.
const (
	shardedTableRepairSteps = "run CREATE TABLE IF NOT EXISTS again for each sharded table the transaction created, " +
		"and DROP TABLE IF EXISTS for each one it dropped."
	shardedTableRepairHint = "To repair, " + shardedTableRepairSteps
)

// abortCommit ends a COMMIT that cannot go ahead: it rolls the transaction
// back everywhere, as ROLLBACK does, and returns cause.
func (t *TransactionPrimitive) abortCommit(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	cause error,
) error {
	rollback := *t
	rollback.Kind = ast.TRANS_STMT_ROLLBACK
	rollback.Chain = false
	// What stopped the COMMIT may be the statement's context ending. The
	// rollback has to reach the shards anyway, or their transactions stay
	// open under connections the gateway no longer tracks.
	rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), catalogConcludeTimeout)
	defer cancel()
	_ = rollback.executeRollback(rollbackCtx, exec, conn, state, discardResults)
	return cause
}

// prepareCatalogCommit runs before COMMIT touches anything, when the
// transaction has an open catalog transaction. A transaction that already
// failed rolls the catalog transaction back, as PostgreSQL will roll back the
// shards. Otherwise the catalog primary checks that the catalog transaction
// can commit; when it cannot, the whole transaction is rolled back and the
// error returned, as a COMMIT that fails in PostgreSQL ends its transaction.
func (t *TransactionPrimitive) prepareCatalogCommit(
	ctx context.Context,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
) error {
	if state.CatalogTransactionID() == "" {
		return nil
	}
	if conn.TxnStatus() == protocol.TxnStatusFailed {
		rollbackCatalogTransaction(ctx, t.catalog, conn, state)
		return nil
	}
	if !hasTransactionReservation(state) {
		// The catalog transaction records tables the session's transaction
		// changed on the shards. With no transaction open on any shard there
		// is nothing to commit them with.
		return t.abortCommit(ctx, exec, conn, state, mterrors.NewPgError("ERROR", mterrors.PgSSInternalError,
			"the transaction changed sharded tables, but it is no longer open on any shard", ""))
	}
	if err := prepareCatalogTransaction(ctx, t.catalog, conn, state); err != nil {
		return t.abortCommit(ctx, exec, conn, state, err)
	}
	return nil
}

// runShardedDDL runs body, which changes sharded tables, in the session's
// transaction. Outside a transaction block the statement gets a transaction
// of its own, begun and ended as BEGIN and COMMIT would: the body's changes
// to the shards and to the catalog commit together, or not at all.
//
// Inside a transaction block, an error of body fails the transaction, whatever
// the error was, and rolls its catalog transaction back at once: the catalog
// primary ends the catalog transaction on any error, so what the transaction
// did before can no longer be committed. The one exception is a fence
// refusal (MTF02) the executor retries, which has done nothing.
func runShardedDDL(
	ctx context.Context,
	catalog ShardedTableCatalog,
	exec IExecute,
	conn *server.Conn,
	state *handler.MultigatewayConnectionState,
	body func() error,
) error {
	if conn.TxnStatus() != protocol.TxnStatusIdle {
		err := body()
		if err != nil {
			rollbackCatalogTransaction(ctx, catalog, conn, state)
			// A fence refused the statement's first call before the
			// transaction reached any backend: nothing has happened, and the
			// executor runs the statement again once the fence lifts. Failing
			// the transaction here would outlast that retry.
			retried := mterrors.IsErrorCode(err, mterrors.MTF02.ID) && !state.HasReservedConnection()
			if !retried && conn.TxnStatus() == protocol.TxnStatusInBlock {
				conn.SetTxnStatus(protocol.TxnStatusFailed)
			}
		}
		return err
	}

	control := func(kind ast.TransactionStmtKind, sql string) *TransactionPrimitive {
		return NewTransactionPrimitive(kind, "", false, sql, constants.DefaultTableGroup, nil).WithShardedTableCatalog(catalog)
	}
	if err := control(ast.TRANS_STMT_BEGIN, "BEGIN").executeBegin(ctx, conn, state, discardResults); err != nil {
		return err
	}
	if err := body(); err != nil {
		// The statement's context may be what failed it. The rollback has to
		// reach the shards anyway, or their connections stay reserved.
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), catalogConcludeTimeout)
		defer cancel()
		_ = control(ast.TRANS_STMT_ROLLBACK, "ROLLBACK").executeRollback(rollbackCtx, exec, conn, state, discardResults)
		return err
	}
	return control(ast.TRANS_STMT_COMMIT, "COMMIT").executeCommit(ctx, exec, conn, state, discardResults)
}
