// Copyright 2025 Supabase, Inc.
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

package executor

import (
	"context"
	"errors"
	"fmt"

	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/reserved"
)

// errTxFinished is returned when a query is issued on an InternalTx that has
// already been committed or rolled back.
var errTxFinished = errors.New("transaction already finished")

// InternalQueryService provides a simplified query interface for internal
// multipooler components. It exposes two families of methods over two connection
// pools:
//
//   - Query / QueryArgs / QueryMultiStatement / Begin run on the regular pool (as
//     the configured PgUser). Use only for internal work that may safely share
//     capacity — and queue behind — user traffic.
//   - QueryAdmin / QueryAdminArgs / QueryAdminMultiStatement run on the admin
//     (true-superuser) pool. Use for all control-plane work: recovery probes,
//     replication and consensus control, promotion, and the locked-down
//     multigres sidecar schema. Control-plane queries must never starve on a
//     saturated regular pool — that is exactly the failover moment they exist
//     for — so everything the manager, consensus, and heartbeat components run
//     goes through these methods.
//
// Choosing the pool at the call site keeps the required isolation visible where
// the query is written.
type InternalQueryService interface {
	// Query executes a query on the regular pool and returns the result.
	Query(ctx context.Context, query string) (*sqltypes.Result, error)

	// QueryArgs executes a query with arguments on the regular pool and returns
	// the result. This is a convenience method that accepts Go values as arguments
	// and converts them to the appropriate text format for PostgreSQL.
	// Supported argument types: nil, string, []byte, int, int32, int64, *int64, uint32, uint64,
	// float32, float64, bool, and time.Time.
	QueryArgs(ctx context.Context, query string, args ...any) (*sqltypes.Result, error)

	// QueryMultiStatement executes a multi-statement query (e.g. "BEGIN; ...; COMMIT;")
	// on the regular pool using the simple query protocol. Unlike Query, it does
	// not require exactly one result set.
	QueryMultiStatement(ctx context.Context, query string) error

	// QueryAdmin executes a query on the admin (true-superuser) pool and returns
	// the single result. Use for recovery probes and the multigres sidecar schema.
	QueryAdmin(ctx context.Context, query string) (*sqltypes.Result, error)

	// QueryAdminArgs is QueryAdmin with arguments; it accepts the same Go argument
	// types as QueryArgs.
	QueryAdminArgs(ctx context.Context, query string, args ...any) (*sqltypes.Result, error)

	// QueryAdminMultiStatement is QueryMultiStatement on the admin pool. Use for
	// the multigres schema DDL that grants privileges alongside CREATE.
	QueryAdminMultiStatement(ctx context.Context, query string) error

	// QueryAdminNoQueryText is QueryAdmin without recording the SQL text in
	// tracing spans. Use only when the query text itself carries a secret
	// that QueryAdmin's blanket IncludeQueryText would otherwise attach to the
	// span in plaintext (e.g. CREATE SUBSCRIPTION's quoted CONNECTION conninfo,
	// which may hold a password).
	QueryAdminNoQueryText(ctx context.Context, query string) (*sqltypes.Result, error)

	// Begin starts a transaction on a reserved connection and returns a handle
	// for issuing queries within it. Reserved connections are the mechanism for
	// holding a backend outside the regular pool's checkout/recycle cycle, which
	// is exactly what a multi-statement transaction needs: every query run
	// through the returned InternalTx executes on the same backend inside a
	// single PostgreSQL transaction, so results from one statement can drive the
	// next and the whole sequence commits or rolls back atomically.
	//
	// The reserved connection is held for the lifetime of the transaction. The
	// caller MUST call Commit or Rollback exactly once to release it; the
	// idiomatic pattern is to defer Rollback (a no-op once Commit succeeds):
	//
	//	tx, err := qs.Begin(ctx)
	//	if err != nil {
	//	    return err
	//	}
	//	defer tx.Rollback(ctx)
	//	if _, err := tx.Query(ctx, "..."); err != nil {
	//	    return err
	//	}
	//	return tx.Commit(ctx)
	Begin(ctx context.Context) (InternalTx, error)

	// BeginAdmin is Begin on the admin pool.
	BeginAdmin(ctx context.Context) (InternalTx, error)
}

// InternalTx is a handle to an in-progress transaction held on a reserved
// connection. It is returned by InternalQueryService.Begin. All queries issued
// through it run on the same backend inside one PostgreSQL transaction.
//
// InternalTx is not safe for concurrent use: callers must serialize access, the
// same as they would for a single database connection.
type InternalTx interface {
	// Query executes a query within the transaction and returns its single result.
	Query(ctx context.Context, query string) (*sqltypes.Result, error)

	// QueryArgs executes a parameterized query within the transaction. It accepts
	// the same Go argument types as InternalQueryService.QueryArgs.
	QueryArgs(ctx context.Context, query string, args ...any) (*sqltypes.Result, error)

	// Commit commits the transaction and releases the reserved connection. The
	// InternalTx must not be used afterward.
	Commit(ctx context.Context) error

	// Rollback rolls back the transaction and releases the reserved connection.
	// It is a no-op if the transaction was already committed or rolled back, so
	// it is safe to defer unconditionally.
	Rollback(ctx context.Context) error
}

// Compile-time check that genericTx implements InternalTx.
var _ InternalTx = (*genericTx)(nil)

// Compile-time check that Executor implements InternalQueryService.
var _ InternalQueryService = (*Executor)(nil)

// pooledQueryConn is the subset of a borrowed pool connection the internal query
// helpers use. Both *regular.Conn and *admin.Conn satisfy it, which lets the
// regular and admin query methods share the run* helpers below and differ only
// in the borrower they pass.
type pooledQueryConn interface {
	StatelessQuery(ctx context.Context, sql string) ([]*sqltypes.Result, error)
	StatelessQueryArgs(ctx context.Context, sql string, args ...any) ([]*sqltypes.Result, error)
}

// connBorrower acquires a pool connection and returns it with a release function
// the caller must invoke when finished. The Query/QueryAdmin pairs differ only in
// which borrower they pass: borrowRegular (per-user regular pool) vs borrowAdmin
// (admin true-superuser pool).
type connBorrower func(ctx context.Context) (conn pooledQueryConn, release func(), err error)

// borrowRegular borrows a connection from the per-user regular pool as the
// configured PgUser. Routine internal work uses this path so it does not exhaust
// the small admin pool reserved for control-plane operations.
func (e *Executor) borrowRegular(ctx context.Context) (pooledQueryConn, func(), error) {
	conn, err := e.poolManager.GetRegularConn(ctx, e.poolManager.PgUser(), nil, nil)
	if err != nil {
		return nil, nil, err
	}
	return conn.Conn, conn.Recycle, nil
}

// withInternalQueryTracing enables SQL text in trace spans for internal queries
// (safe - no user data, and they use system functions).
func withInternalQueryTracing(ctx context.Context) context.Context {
	return client.WithQueryTracing(ctx, client.QueryTracingConfig{IncludeQueryText: true})
}

// runSingleQuery runs a query on a borrowed connection and returns its single
// result set, erroring if the query did not produce exactly one.
func runSingleQuery(ctx context.Context, borrow connBorrower, queryStr string) (*sqltypes.Result, error) {
	ctx = withInternalQueryTracing(ctx)
	conn, release, err := borrow(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	results, err := conn.StatelessQuery(ctx, queryStr)
	if err != nil {
		return nil, err
	}
	if len(results) != 1 {
		return nil, errors.New("unexpected number of results")
	}
	return results[0], nil
}

// runSingleQueryNoQueryText is runSingleQuery without SQL-text tracing, for a
// query whose text itself carries a secret (see QueryAdminNoQueryText's doc
// comment on InternalQueryService).
func runSingleQueryNoQueryText(ctx context.Context, borrow connBorrower, queryStr string) (*sqltypes.Result, error) {
	ctx = client.WithQueryTracing(ctx, client.QueryTracingConfig{IncludeQueryText: false})
	conn, release, err := borrow(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	results, err := conn.StatelessQuery(ctx, queryStr)
	if err != nil {
		return nil, err
	}
	if len(results) != 1 {
		return nil, errors.New("unexpected number of results")
	}
	return results[0], nil
}

// runSingleQueryArgs is runSingleQuery for a parameterized query.
func runSingleQueryArgs(ctx context.Context, borrow connBorrower, sql string, args ...any) (*sqltypes.Result, error) {
	ctx = withInternalQueryTracing(ctx)
	conn, release, err := borrow(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	results, err := conn.StatelessQueryArgs(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	if len(results) != 1 {
		return nil, errors.New("unexpected number of results")
	}
	return results[0], nil
}

// runMultiStatement runs a multi-statement query on a borrowed connection using
// the simple query protocol, without checking the number of result sets.
func runMultiStatement(ctx context.Context, borrow connBorrower, queryStr string) error {
	ctx = withInternalQueryTracing(ctx)
	conn, release, err := borrow(ctx)
	if err != nil {
		return err
	}
	defer release()

	_, err = conn.StatelessQuery(ctx, queryStr)
	return err
}

// Query implements InternalQueryService for simple internal queries on the
// regular pool.
func (e *Executor) Query(ctx context.Context, queryStr string) (*sqltypes.Result, error) {
	return runSingleQuery(ctx, e.borrowRegular, queryStr)
}

// QueryMultiStatement implements InternalQueryService for multi-statement queries
// on the regular pool.
func (e *Executor) QueryMultiStatement(ctx context.Context, queryStr string) error {
	return runMultiStatement(ctx, e.borrowRegular, queryStr)
}

// QueryArgs implements InternalQueryService for simple parameterized queries on
// the regular pool. It accepts Go values as arguments and converts them to the
// appropriate text format for PostgreSQL. Supported argument types: nil, string,
// []byte, int, int32, int64, *int64, uint32, uint64, float32, float64, bool, and
// time.Time.
func (e *Executor) QueryArgs(ctx context.Context, sql string, args ...any) (*sqltypes.Result, error) {
	return runSingleQueryArgs(ctx, e.borrowRegular, sql, args...)
}

// Begin implements InternalQueryService. It reserves a connection (via the
// reserved pool, the mechanism for holding a backend outside normal pooling)
// and starts a transaction on it, returning a handle that owns the reserved
// connection until Commit or Rollback is called.
//
// The connection stays in use from here to its release, so the inactivity
// timeout does not apply to it: nothing looks it up by ID, so nothing would
// otherwise show that the transaction is active.
func (e *Executor) Begin(ctx context.Context) (InternalTx, error) {
	// Enable SQL text in trace spans for internal queries (safe - no user data).
	ctx = client.WithQueryTracing(ctx, client.QueryTracingConfig{
		IncludeQueryText: true,
	})

	// Internal callers connect as the configured superuser and need no session
	// settings or SCRAM passthrough keys.
	//
	// The done function is discarded on purpose: the handle holds the
	// connection until Commit or Rollback releases it, with no idle time in
	// between that the inactivity timeout could measure, so the connection
	// stays in use for its whole life. WithoutDone tells the pool so.
	reservedConn, _, err := e.poolManager.NewReservedConn(ctx, nil, e.poolManager.PgUser(), nil, nil, reserved.WithoutDone())
	if err != nil {
		return nil, fmt.Errorf("failed to create reserved connection: %w", err)
	}

	// Begin runs "BEGIN" and records ReasonTransaction on the reservation. If it
	// fails no transaction state was established; release frees the connection
	// (tainting it if the failure closed the socket).
	if err := reservedConn.Begin(ctx); err != nil {
		reservedConn.Release(reserved.ReleaseError, nil)
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}

	return &genericTx{
		conn: reservedConn,
		onRelease: func(outcome txOutcome, err error) {
			switch {
			case err != nil:
				// The op itself failed: the connection's state is no longer
				// known to be clean, so release it as an error (which taints
				// it) rather than recycling.
				reservedConn.Release(reserved.ReleaseError, nil)
			case outcome == txCommitted:
				reservedConn.Release(reserved.ReleaseCommit, nil)
			default:
				reservedConn.Release(reserved.ReleaseRollback, nil)
			}
		},
	}, nil
}

// txConn is the subset of a transaction-capable connection genericTx needs.
// *reserved.Conn (the regular pool's reserved connection, used by Begin) and
// *admin.TxConn (used by BeginAdmin) both satisfy it natively.
type txConn interface {
	Query(ctx context.Context, sql string) ([]*sqltypes.Result, error)
	QueryArgs(ctx context.Context, sql string, args ...any) ([]*sqltypes.Result, error)
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// txOutcome names which end of the transaction genericTx reached, passed to
// onRelease alongside any error.
type txOutcome int

const (
	txCommitted txOutcome = iota
	txRolledBack
)

// genericTx is the shared InternalTx implementation for both Begin (regular
// pool) and BeginAdmin (admin pool). onRelease is called exactly once, after
// Commit or Rollback resolves, so each pool can apply its own release
// semantics.
type genericTx struct {
	conn      txConn
	onRelease func(outcome txOutcome, err error)

	// finished is set once the transaction has been committed or rolled back.
	// Further queries on a finished tx are rejected.
	finished bool
}

// BackendPID returns the process ID of the PostgreSQL backend the transaction
// runs on, 0 when its connection does not say. It is not part of InternalTx:
// a caller that needs it, to find a backend whose commit it could not see end,
// asks for it by this method.
func (tx *genericTx) BackendPID() uint32 {
	if conn, ok := tx.conn.(interface{ ProcessID() uint32 }); ok {
		return conn.ProcessID()
	}
	return 0
}

// Query implements InternalTx.
func (tx *genericTx) Query(ctx context.Context, queryStr string) (*sqltypes.Result, error) {
	if tx.finished {
		return nil, errTxFinished
	}
	ctx = client.WithQueryTracing(ctx, client.QueryTracingConfig{
		IncludeQueryText: true,
	})

	results, err := tx.conn.Query(ctx, queryStr)
	if err != nil {
		return nil, err
	}
	if len(results) != 1 {
		return nil, errors.New("unexpected number of results")
	}
	return results[0], nil
}

// QueryArgs implements InternalTx.
func (tx *genericTx) QueryArgs(ctx context.Context, sql string, args ...any) (*sqltypes.Result, error) {
	if tx.finished {
		return nil, errTxFinished
	}
	ctx = client.WithQueryTracing(ctx, client.QueryTracingConfig{
		IncludeQueryText: true,
	})

	results, err := tx.conn.QueryArgs(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	if len(results) != 1 {
		return nil, errors.New("unexpected number of results")
	}
	return results[0], nil
}

// Commit implements InternalTx.
func (tx *genericTx) Commit(ctx context.Context) error {
	if tx.finished {
		return errTxFinished
	}
	tx.finished = true
	ctx = client.WithQueryTracing(ctx, client.QueryTracingConfig{
		IncludeQueryText: true,
	})

	err := tx.conn.Commit(ctx)
	tx.onRelease(txCommitted, err)
	if err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}
	return nil
}

// Rollback implements InternalTx. It is a no-op once the transaction is
// finished, so callers can defer it unconditionally alongside Commit.
func (tx *genericTx) Rollback(ctx context.Context) error {
	if tx.finished {
		return nil
	}
	tx.finished = true
	ctx = client.WithQueryTracing(ctx, client.QueryTracingConfig{
		IncludeQueryText: true,
	})

	err := tx.conn.Rollback(ctx)
	tx.onRelease(txRolledBack, err)
	if err != nil {
		return fmt.Errorf("failed to rollback transaction: %w", err)
	}
	return nil
}
