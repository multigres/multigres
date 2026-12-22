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

package poolerserver

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/multigres/multigres/go/common/dtx"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/admin"
)

// SQLSTATEs PostgreSQL returns for COMMIT PREPARED and ROLLBACK PREPARED.
const (
	// sqlstatePreparedNotFound: "prepared transaction with identifier ... does
	// not exist" (undefined_object). The transaction is already concluded.
	sqlstatePreparedNotFound = mterrors.PgSSUndefinedObject
	// sqlstatePreparedBusy: "prepared transaction with identifier ... is busy"
	// (object_not_in_prerequisite_state). Another backend holds it, for
	// example a PREPARE or a conclusion still waiting for its standbys.
	sqlstatePreparedBusy = mterrors.PgSSObjectNotInPrerequisiteState
)

// ConcludePrepared runs COMMIT PREPARED or ROLLBACK PREPARED for a distributed
// transaction on this pooler's PostgreSQL. A coordinator calls it on every
// participant once the transaction is decided.
//
// It returns nil when the prepared transaction is concluded, or doesn't exist
// (already concluded). It returns UNAVAILABLE, so the caller retries, when this
// pooler isn't admitting work as the target's primary, when the prepared
// transaction is busy, when its standbys didn't confirm the conclusion, and
// when the caller gave up before PostgreSQL finished. It returns
// INVALID_ARGUMENT for a malformed request.
//
// Once sent, the statement is never cancelled, even when the caller gives up:
// a cancelled commit still commits locally, but without waiting for its
// standbys, so cancelling it would make a non-durable commit look done.
func (s *QueryPoolerServer) ConcludePrepared(ctx context.Context, target *query.Target, gid string, conclusion multipoolerpb.TransactionConclusion) error {
	sql, err := concludePreparedSQL(target, gid, conclusion)
	if err != nil {
		return err
	}

	adm, err := s.StartRequest(target, RequestSingleQuery)
	if err != nil {
		return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "not concluding %s: %v", gid, err)
	}
	if s.poolManager == nil {
		adm.Done()
		return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "not concluding %s: no connection pool", gid)
	}
	return concludePrepared(ctx, s.logger, s.acquireAdminSession, gid, sql, adm.Done)
}

// concludePreparedSQL validates a ConcludePrepared request and returns the
// statement to run.
func concludePreparedSQL(target *query.Target, gid string, conclusion multipoolerpb.TransactionConclusion) (string, error) {
	// A nil target would skip the pooler's target check, and with it the
	// check that this pooler is the primary.
	if target == nil || target.GetMode() != query.Mode_MODE_WRITABLE {
		return "", mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "ConcludePrepared needs a WRITABLE target")
	}
	// Only GIDs this system generated, so a client's own prepared transaction
	// is never touched. The strict parse also makes the GID safe to quote.
	if _, err := dtx.ParseGID(gid); err != nil {
		return "", mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid GID %q: %v", gid, err)
	}
	switch conclusion {
	case multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_COMMIT:
		return "COMMIT PREPARED " + ast.QuoteStringLiteral(gid), nil
	case multipoolerpb.TransactionConclusion_TRANSACTION_CONCLUSION_ROLLBACK:
		return "ROLLBACK PREPARED " + ast.QuoteStringLiteral(gid), nil
	default:
		return "", mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid conclusion %v for %s", conclusion, gid)
	}
}

// adminSession is one admin connection, borrowed for one statement.
type adminSession interface {
	// Query runs sql with the simple query protocol.
	Query(ctx context.Context, sql string) ([]*sqltypes.Result, error)
	// Release returns the connection to its pool.
	Release()
}

// acquireAdminSession borrows a connection from the admin pool: a superuser
// connection to the shard's database, the one the transaction was prepared in.
func (s *QueryPoolerServer) acquireAdminSession(ctx context.Context) (adminSession, error) {
	pooled, err := s.poolManager.GetAdminConn(ctx)
	if err != nil {
		return nil, err
	}
	return pooledAdminSession{pooled: pooled}, nil
}

// pooledAdminSession is an adminSession on a connection from the admin pool.
type pooledAdminSession struct {
	pooled admin.PooledConn
}

func (p pooledAdminSession) Query(ctx context.Context, sql string) ([]*sqltypes.Result, error) {
	return p.pooled.Conn.StatelessQuery(ctx, sql)
}

func (p pooledAdminSession) Release() {
	p.pooled.Recycle()
}

// concludePrepared borrows an admin connection while the caller waits, then
// runs sql on it without ever cancelling it, and maps the result.
//
// The wait for a connection is bounded by ctx. The statement is not: it runs on
// a context that ctx's end doesn't reach, so it finishes in PostgreSQL even if
// the caller gives up, and done (which ends the request's admission) runs only
// then. If ctx ends first, concludePrepared returns UNAVAILABLE at once and the
// outcome is logged when the statement finishes.
func concludePrepared(ctx context.Context, logger *slog.Logger, acquire func(context.Context) (adminSession, error), gid, sql string, done func()) error {
	session, err := acquire(ctx)
	if err != nil {
		done()
		return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "not concluding %s: no admin connection: %v", gid, err)
	}

	finished := make(chan error, 1)
	callerGone := make(chan struct{})
	go func() {
		defer done()
		defer session.Release()
		results, err := session.Query(context.WithoutCancel(ctx), sql)
		err = concludeOutcome(gid, results, err)
		finished <- err
		select {
		case <-callerGone:
			if err != nil {
				logger.WarnContext(ctx, "prepared transaction conclusion finished after the caller gave up", "gid", gid, "error", err)
			} else {
				logger.InfoContext(ctx, "prepared transaction concluded after the caller gave up", "gid", gid)
			}
		default:
		}
	}()

	select {
	case err := <-finished:
		return err
	case <-ctx.Done():
		close(callerGone)
		return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "concluding %s: caller gave up; the statement keeps running: %v", gid, context.Cause(ctx))
	}
}

// concludeOutcome maps the result of COMMIT PREPARED or ROLLBACK PREPARED.
func concludeOutcome(gid string, results []*sqltypes.Result, err error) error {
	if err != nil {
		var diag *mterrors.PgDiagnostic
		if errors.As(err, &diag) {
			switch diag.Code {
			case sqlstatePreparedNotFound:
				return nil
			case sqlstatePreparedBusy:
				return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "prepared transaction %s is busy", gid)
			}
		}
		return err
	}
	for _, r := range results {
		for _, n := range r.Notices {
			if isUnreplicatedCommitWarning(n) {
				return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE,
					"prepared transaction %s concluded locally, but its standbys didn't confirm it: %s", gid, n.Message)
			}
		}
	}
	return nil
}

// isUnreplicatedCommitWarning reports whether n is PostgreSQL's warning that a
// commit's wait for its synchronous standbys was cancelled: the transaction is
// committed locally but might not be on any standby. PostgreSQL gives it no
// specific SQLSTATE, so it is recognized by its detail text, which assumes
// English messages (lc_messages).
func isUnreplicatedCommitWarning(n *mterrors.PgDiagnostic) bool {
	return n != nil && n.Severity == "WARNING" &&
		strings.HasPrefix(n.Detail, "The transaction has already committed locally")
}
