# Reserved Connection Lifecycle and Loss

## Overview

A reserved connection pins one PostgreSQL backend to one client session for as
long as some reservation reason holds (transaction, temp table, portal, COPY,
session advisory lock, `setseed`, unsafe connection, ...). Other docs cover how
a reservation is _created_ ([Transaction Handling](./transaction_design.md),
[Connection Pooling](./connection_pooling.md)). This doc covers the other half:

- how a reservation ends, and whether its backend is reused or closed;
- what happens when a reservation is lost underneath a session, and what the
  client sees.

Code: `go/services/multipooler/internal/pools/reserved/` (pool and release),
`go/services/multipooler/internal/executor/executor.go` (per-RPC decisions),
`go/services/multigateway/scatterconn/reservation_loss.go` (gateway reaction).

## Who decides what

The multipooler is the authority on whether a reservation still exists. Every
query-path RPC returns a `query.ReservedState`
(`reserved_connection_id`, `pooler_id`, `reservation_reasons`):

- a non-zero `reserved_connection_id` means the connection is still reserved,
  for exactly the returned reasons (the gateway stores them as returned, it
  does not OR them with what it had);
- zero means the reservation is gone, and the gateway clears its `ShardState`
  for that target (`ScatterConn.applyReservedState`).

The gateway never releases a reservation by forgetting it. It ends one only
through an RPC: `ConcludeTransaction`, `DiscardTempTables`,
`ReleaseReservedConnection`, or a statement whose completion removes the last
reason.

## Release: reuse or close

`reserved.Conn.Release(reason, gatewaySessionSettings)` removes the connection
from the pool's active map and then either recycles the backend or closes it
(`reserved.Pool.release`). The backend is **closed** (tainted) when any of
these hold:

- the release reason indicates uncertain backend state
  (`ReleaseReason.preventsReuse`): `ReleaseError`, `ReleaseKill`, and the
  defined-but-currently-unused `ReleaseTimeout`;
- the connection is marked close-on-release:
  - a temp-table statement succeeded on it (`MarkTempTainted`). `DISCARD TEMP`
    does not clear the mark;
  - it was reserved with `ReasonUnsafeConnection` (marked when the reason is
    added, even if the statement fails);
- a release cleanup hook fails (the backend-vpid row cleanup, when
  `--backend-vpid-tracking-enabled` is set);
- PostgreSQL reports the backend inside a transaction (the status in its last
  `ReadyForQuery`) on a release that would otherwise be clean. Every clean
  release follows a transaction that ended, so this is a caller that took an
  error for the end of a transaction. A `COMMIT` or `ROLLBACK` that fails does
  not always end one: a cancel request that reaches it before PostgreSQL
  starts the command fails it with `57014` and leaves the transaction open.
  `ConcludeTransaction` rolls such a transaction back itself; this check keeps
  the backend from another session if anything is left of it.

Otherwise the release is **clean** (`ReleaseCommit`, `ReleaseRollback`,
`ReleasePortalComplete`, `ReleaseAdvisoryUnlock`, `ReleaseUnreserved`,
`ReleaseStatementError`): the gateway's session-settings map is stamped onto
the connection as its settings label, with no SQL, and the backend goes back
into the reserved pool's underlying pool in the matching settings bucket.

| Release reason          | Typical cause                                                        | Backend |
| ----------------------- | -------------------------------------------------------------------- | ------- |
| `ReleaseCommit`         | `COMMIT` removed the last reason                                     | reused  |
| `ReleaseRollback`       | `ROLLBACK`, or `ReleaseReservedConnection` cleanup succeeded         | reused  |
| `ReleasePortalComplete` | portal or COPY finished                                              | reused  |
| `ReleaseAdvisoryUnlock` | last session advisory lock released (`pg_locks` probe)               | reused  |
| `ReleaseUnreserved`     | took the reserved path but ended with no reason; reset before reuse  | reused  |
| `ReleaseStatementError` | statement failed with a clean PostgreSQL error and no reason remains | reused  |
| `ReleaseError`          | connection-level or indeterminate failure, failed cleanup            | closed  |
| `ReleaseTimeout`        | inactivity killer reaped an idle reservation                         | closed  |
| `ReleaseKill`           | `KillConnection`, drain force-close                                  | closed  |

Releases are counted in `mg.pooler.txn.outcomes` /
`mg.pooler.txn.duration` for transactions; a connection released while still
in a transaction is recorded as an abort.

## Ways a reservation is lost

"Lost" means the pooler no longer holds the reservation although the gateway
did not ask to end it.

- **Inactivity timeout.** A reserved connection that stays idle for
  `--connpool-user-reserved-inactivity-timeout` (default 30s) is killed. Idle
  means that no operation is running on it. A connection is _in use_ from the
  moment an operation creates it (`reserved.Pool.NewConn`) or looks it up by ID
  (`reserved.Pool.Get`) until that operation returns and calls the `done`
  function it was given with the connection, and the timeout starts afresh when
  the operation ends. The timeout therefore bounds
  the gap between operations and never the length of one: a statement, a
  `COMMIT` or a COPY stream that runs for longer than the timeout is not killed
  by it. A background `idleKiller` scans at 1/10th of the timeout and kills idle
  connections past their expiry with `pg_terminate_backend()` through the admin
  pool. A lookup of such a connection that the killer has not reached yet also
  fails. Logical-replication connections have no inactivity timeout.

  A running operation is bounded by what bounded it before: the gateway's
  statement timeout, which cancels the request and with it the statement on the
  backend, a cancel request from the client, and a drain. That holds for
  every step of a `COPY ... FROM STDIN` too (start, each chunk of data, finish,
  abort): PostgreSQL stops the COPY wherever it is and rolls it back. A cancel
  request for a statement on a reserved connection does not cancel the request:
  the gateway has the pooler signal the backend (`CancelReservedConnection`,
  `reserved.Pool.CancelRunning`), which neither marks the connection in use nor
  ends the reservation, and the operation returns PostgreSQL's error. A client
  that only disconnects is noticed when the gateway next reads from or writes
  to it. Each chunk the client sends in a COPY is its own operation, so a
  client that sends nothing for longer than the timeout in the middle of a COPY
  is still reaped.

  In use is a count, not a lock. A second operation that arrives while one is
  running is let through, as it was before in-use tracking existed, and the
  connection stays in use until both have returned. The gateway sends one
  request at a time for a session, but its cleanup on client disconnect can
  arrive while a cancelled statement is still unwinding on the pooler.
  `mg.pooler.reserved.overlapping_operations` counts how often that happens.

- **Graceful drain exceeded its grace period.** On a not-serving transition the
  pooler force-closes every reserved connection that outlives
  `--connpool-drain-grace-period` (see
  [Graceful Drain](./graceful_drain_design.md)).
- **Dead backend.** PostgreSQL terminated the backend, crashed, or the socket
  broke. The executor releases the reservation with `ReleaseError` when an
  operation on it fails with a connection-dead error (`reservedConnError`).
- **Pooler gone.** The pooler left the topology. The gateway's
  `QueryServiceByID` lookup of the owning pooler fails with `UNAVAILABLE`
  before any RPC is sent; a statement fails with that error, and
  `ConcludeTransaction`, `DiscardTempTables` and connection release treat it
  as a lost reservation.
- **Pool manager reopen.** After a PostgreSQL restart the pooler closes and
  reopens all pools, which drops every reserved connection.

## What the pooler returns

When a request names a `reserved_connection_id` the pooler no longer holds, the
executor returns `mterrors.NewReservedConnectionTerminated` and no reserved
state:

```text
ERROR:  reserved connection terminated; please retry
SQLSTATE: 40001 (serialization_failure)
```

The pooler cannot say why the reservation is gone, or what it held, so the
message names no cause. When the backend died mid-operation and PostgreSQL
sent a diagnostic before closing (for example its own `57P01`), that diagnostic
is returned instead (`reservedConnTerminatedError`).

`40001` is deliberate: it is not `MTF01`, so the gateway does not buffer or
retry it (the transaction no longer exists), and clients and ORMs treat it as
"retry the whole transaction".

A PostgreSQL-level error that leaves the backend healthy is **not** a loss.
The executor returns the error together with the surviving reserved state, and
the gateway keeps the reservation. In particular, a statement that fails inside
an explicit transaction keeps the transaction's reservation, so the client's
`ROLLBACK` reaches the same backend.

## What the gateway does

`ScatterConn.applyReservedStateOnError` compares the state the RPC returned
with what the gateway was tracking:

- **The reservation held only a transaction** (or a portal owned by that
  transaction). The error is passed to the client, the `ShardState` is cleared,
  and a session that was in a transaction block moves to the failed state, so
  the client must `ROLLBACK` and can then retry.
- **The reservation held session state.** A retry cannot bring that state
  back, and the next statement would silently run on a fresh backend without
  it: an advisory lock another session can now take, a temp table that no
  longer shadows a permanent one. The gateway ends the client session instead:

  ```text
  FATAL:  terminating connection because the backend holding its session state was lost
  DETAIL: Lost session state: <reasons>.
  SQLSTATE: 57P01 (admin_shutdown)
  ```

  If the cause is already `FATAL`, it is returned unchanged. The gateway logs
  `ending session: reserved connection holding session state was lost` with the
  lost reasons and the cause's SQLSTATE.

Session state here means these reasons (`sessionStateReasons`): temp table,
logical replication, session advisory lock, `setseed`, unsafe connection. A
portal counts when it is not owned by a transaction, or when the session has
any `WITH HOLD` cursor open.

A reservation that disappears **without** an error was released on purpose
(`COMMIT`, an advisory unlock, a closed cursor) and loses nothing.

One release comes **with** an error and still loses nothing: a `COMMIT` that
PostgreSQL answers with an error (a deferred constraint, a cancel request)
rolled the transaction back, and the pooler gives the backend up if nothing
else holds it. The `WITH HOLD` cursors declared in that transaction were
closed by the rollback, so they are not counted. A `WITH HOLD` cursor from
before the transaction survives a rollback, and losing the backend loses it.

## Operational notes

- Sessions that hold a reservation and then idle (a temp table, a session
  advisory lock, an open transaction) are terminated after the inactivity
  timeout. Raise `--connpool-user-reserved-inactivity-timeout` for workloads
  that legitimately idle while pinned. A long-running statement is not idle and
  needs no such change. The flag has no value that turns the timeout off: zero
  selects the default.
- The pooler logs each reservation it reaps as
  `reserved connection killed after inactivity timeout`, with how long the
  connection had been idle and what it was reserved for.
- `mg.pooler.reserved.active_by_reason` shows what is holding reserved
  connections; `mg.pooler.drain.force_closed` counts reservations lost to a
  drain timeout.
- `mg.pooler.reserved.longest_in_use` is how long, in seconds, the reserved
  connection in use the longest has been in use, and
  `mg.pooler.reserved.in_use_connections` is how many are in use. A reservation
  in use is never reaped for inactivity, so a `longest_in_use` that only grows
  means an operation is stuck or its use was never ended. The pooler also logs
  `reserved connection in use for a long time` once a connection has been in
  use for 10 minutes. Neither counts the pubsub `LISTEN` connection or
  logical-replication tunnels, which are in use for as long as they exist.
- Client retry logic should handle `40001` by replaying the transaction and
  `57P01` by reconnecting.

## Tests

- `go/services/multigateway/scatterconn/` unit tests cover `lostSessionState`
  and the error translation.
- `go/test/endtoend/queryserving/reservation_loss_test.go`,
  `reserved_conn_error_recovery_test.go`, `temp_table_timeout_test.go` and
  `transaction_failover_test.go` cover the end-to-end behaviour.
- `reserved_inuse_test.go` in `go/services/multipooler/internal/pools/reserved/`
  and `executor_inuse_test.go` in `go/services/multipooler/internal/executor/`
  cover in-use tracking;
  `go/test/endtoend/queryserving/pgbouncertests/reserved_conn_test.go` covers
  the inactivity timeout end to end, including operations that outlast it.
