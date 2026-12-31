# Query Cancellation

## Overview

Multigres supports cross-gateway query cancellation so that a client
can cancel a running query even when the cancel request arrives at a
different gateway than the one executing the query. In PostgreSQL's
protocol, cancel requests are sent on a brand-new TCP connection with
no guarantee it reaches the same server, a fundamental challenge in a
multi-gateway deployment.

Key capabilities:

- **Virtual PIDs** that encode a gateway prefix, enabling stateless
  routing of cancel requests to the correct gateway
- **Cross-gateway forwarding** via gRPC when a cancel request arrives
  at a gateway that does not own the connection
- **Best-effort semantics** matching PostgreSQL's cancel protocol — no
  response, no retries, no guarantee of cancellation
- **SQLSTATE `57014` compatibility** with distinct messages for user
  cancel vs statement timeout
- **Secret key authentication** preventing unauthorized cancellation
  of arbitrary queries
- **Replica-reads listener support**: a gateway that runs a separate
  listener on `--pg-replica-port` registers a second cancel function
  (`replicaCancelFn` on `CancelManager`); cancel requests targeting
  connections accepted on that listener are routed identically to
  primary-listener cancels

## Background

PostgreSQL's `CancelRequest` protocol works as follows:

1. During connection startup, the backend sends a `BackendKeyData`
   message containing a **process ID** (PID) and a **secret key**.
2. To cancel a running query, the client opens a **separate TCP
   connection** and sends a `CancelRequest` message with the saved PID
   and secret key.
3. The server looks up the connection by PID, verifies the secret key,
   and signals the backend process.
4. The cancel connection is **always closed immediately**, there is no
   response indicating success or failure.
5. Cancellation is **best-effort**: the query may complete before the
   signal is processed, or the signal may be lost entirely.

In a single-server deployment the PID is the actual PostgreSQL backend
process ID. In Multigres, clients connect to gateways that proxy to
pooled backend connections, so real backend PIDs are not meaningful to
clients. The gateway must synthesize virtual PIDs that allow routing
cancel requests back to the correct gateway and connection.

## Architecture

```text
                      Client
                        │
                        │ CancelRequest(virtual PID, secret key)
                        │ (new TCP connection)
                        │
                        ▼
        ┌───────────────────────────────────┐
        │       Gateway A (receiver)        │
        │                                   │
        │  1. Decode prefix from virtual PID│
        │  2. Is prefix == my prefix?       │
        └──────────┬───────────┬────────────┘
                   │           │
              YES  │           │  NO
                   │           │
                   ▼           ▼
             ┌─────────┐  ┌──────────────────┐
             │  Local   │  │  Lookup prefix   │
             │  cancel  │  │  in cache        │
             └────┬─────┘  └────────┬─────────┘
                  │                 │
                  │                 ▼
                  │     ┌───────────────────────┐
                  │     │  Forward via gRPC     │
                  │     └───────────┬───────────┘
                  │                 │
                  │                 ▼
                  │     ┌───────────────────────┐
                  │     │  Gateway B (owner)    │
                  │     │                       │
                  │     │  gRPC CancelQuery     │
                  │     │  → local cancel       │
                  │     └───────────┬───────────┘
                  │                 │
                  ▼                 ▼
            ┌───────────────────────────┐
            │  Verify secret key        │
            │  Cancel query context     │
            │  (errQueryCanceled)       │
            └─────────────┬─────────────┘
                          │
                          ▼
            Query handler observes ctx.Done()
            → returns SQLSTATE 57014 to client
```

The cancel TCP connection is closed immediately after dispatching,
regardless of outcome, matching PostgreSQL's protocol behavior.

## PID Encoding

Gateways do not own real PostgreSQL backend PIDs, a pooled backend
connection may be shared across many client sessions. Instead, each
gateway assigns **virtual PIDs** that encode two pieces of information
in a single 32-bit integer:

```text
┌─────────────────────────────────────────────┐
│              32-bit Virtual PID             │
├─────────┬────────────────┬──────────────────┤
│  Bit 31 │  Bits 20–30    │  Bits 0–19       │
│  (zero) │  Gateway       │  Local Connection│
│         │  Prefix        │  ID              │
├─────────┼────────────────┼──────────────────┤
│  0      │  0–2,047       │  0–1,048,575     │
└─────────┴────────────────┴──────────────────┘
```

<!-- markdownlint-disable MD013 -->

| Field               | Bits | Range       | Purpose                                       |
| ------------------- | ---- | ----------- | --------------------------------------------- |
| Reserved (zero)     | 1    | 0           | Keeps PID positive as PostgreSQL signed Int32 |
| Gateway prefix      | 11   | 1–2,047     | Identifies which gateway owns the connection  |
| Local connection ID | 20   | 0–1,048,575 | Identifies the connection within that gateway |

<!-- markdownlint-enable MD013 -->

This gives a capacity of ~2K gateways × ~1M concurrent connections
per gateway, which is well beyond practical deployment sizes. Bit 31
is kept clear so that PIDs are always positive when interpreted as
PostgreSQL's signed Int32, avoiding negative PIDs in monitoring tools
and client libraries (pgAdmin, Datadog, pgx, lib/pq, PgBouncer).

**Prefix assignment:** When a gateway registers in the topology, it
selects a random unused prefix from the available range, then verifies
no collision exists. On restart, it reuses its previously registered
prefix. The prefix is stored in the topology alongside the gateway's
hostname and gRPC port, making it discoverable by other gateways.

**Why virtual PIDs?** The encoding enables **stateless routing**, any
gateway that receives a cancel request can determine the owning
gateway purely from the PID value, without maintaining a global
connection registry or contacting a coordination service.

## Cross-Gateway Routing

When a cancel request arrives, the cancel manager extracts the
11-bit prefix and compares it to its own. If they match, the cancel
is handled locally. Otherwise, the request must be forwarded.

### Prefix cache

Each gateway maintains a **prefix cache** mapping gateway prefixes to
gRPC addresses. The cache is designed for the read-heavy cancel path:

- **Lock-free reads:** The cache is stored behind an atomic pointer.
  Cancel requests read the current map without acquiring any lock.
- **Atomic replacement:** Rebuilds produce a new map and swap it in
  with a single atomic store. No partial updates are visible.
- **Lazy rebuild on miss:** If a cancel request references an unknown
  prefix (e.g., a newly added gateway), the cache is rebuilt
  immediately from the topology before retrying.
- **Periodic refresh:** A background goroutine rebuilds the cache
  every 5 minutes to pick up topology changes proactively.

The cache is built by scanning all cells in the topology for
registered gateways and extracting their PID prefix and gRPC port.

### Forwarding

Once the target gateway's gRPC address is resolved from the prefix
cache, the cancel manager forwards the request via gRPC:

```text
CancelQueryRequest {
    process_id:  <original virtual PID>
    secret_key:  <original secret key>
}
```

The receiving gateway's gRPC handler invokes the same local cancel
logic, look up the connection by PID, verify the secret key, and
cancel the query context.

**Best-effort semantics:** Forwarding does not retry on failure. If
the target gateway is unreachable or the connection has already
closed, the cancel is silently dropped. This matches PostgreSQL's
cancel semantics where cancellation is never guaranteed.

**gRPC connection management:** Connections to peer gateways are
cached and reused. An idle timeout automatically closes unused
connections, so gateways that rarely forward cancels do not hold
open long-lived connections.

## Query Context Cancellation

When a cancel request reaches the owning gateway and passes secret
key verification, the system cancels the query through Go's context
cancellation:

1. **Query start:** Before executing a query, the connection creates a
   child context with `context.WithCancelCause`. The cancel function
   is stored on the connection.
2. **Cancel signal:** The cancel handler calls the stored cancel
   function with a query-canceled sentinel error as the cause.
3. **Handler observes cancellation:** The query handler sees
   `ctx.Done()` and returns. The connection checks the context's
   cancel cause to determine the appropriate error.
4. **gRPC propagation:** Because the query context is the same context
   passed through gRPC to the multipooler, the cancellation
   propagates automatically. The multipooler's backend connection
   observes the cancelled context and cancels the running statement
   with `pg_cancel_backend()` issued over the admin pool
   (`regular.Conn.handleContextCancellation`). If the cancel cannot
   be delivered, or the statement has not unwound 2 seconds after it
   was (`postCancelDrainGrace`), the backend socket is force-closed.
5. **Cleanup:** After each query, the cancel function is cleared
   (via defer) so that late-arriving cancel requests for a completed
   query are harmless no-ops.

This design means there is no window where a cancel request can
affect a _subsequent_ query on the same connection, the cancel
function only exists for the duration of the active query.

### Statements on a reserved connection

Cancelling the context abandons the request to the multipooler, and
with it the reserved connection the statement ran on. For a session
in a transaction that would lose the transaction: the client could
not `ROLLBACK TO SAVEPOINT` and carry on, as it can in PostgreSQL. A
session holding temporary tables would lose them.

So when the statement in flight runs on a reserved connection, the
cancel takes another path and the query context is left alone:

1. **Route:** Each request the execution layer sends for a statement
   (`ScatterConn.routeCancel`) tells the connection how a cancel
   reaches it, with `Conn.ForwardQueryCancel`. For a request on a
   reserved connection that is a function that asks the multipooler
   holding it to cancel; for any other request it is nothing, and a
   cancel cancels the context as above. The route ends when the
   request returns. A statement that goes on in the gateway after it
   (a fenced statement waiting to be run again, `CREATE TABLEGROUP`
   waiting for the new tablegroup after its privilege check) runs
   nothing on the backend then, and a cancel ends it through the
   context. The one route that outlives its request is a COPY's: the
   request that starts a COPY leaves it set, because the backend is
   in the COPY until the request that ends it (`COPY ... FROM STDIN`
   waits for the client's data in between).
2. **Cancel signal:** The cancel handler calls the route, outside the
   connection's cancel mutex. The gateway sends the unary
   `CancelReservedConnection` RPC, naming the reserved connection, to
   the multipooler that holds it. The RPC never travels on the
   reusable execute stream, which is busy with the statement.
3. **Multipooler:** The reserved pool looks the connection up without
   marking it in use or waiting for the operation running on it, and
   sends `pg_cancel_backend()` for its backend over the admin pool
   (`reserved.Pool.CancelRunning`). If that call fails, PostgreSQL may
   still act on it later, so the backend is closed when the
   reservation ends instead of going back to the pool.
4. **The statement ends:** PostgreSQL ends the statement with `57014`.
   The statement's own request returns that error and the reservation
   state, and the gateway keeps the reservation.
5. **Fallback:** If the cancel cannot be forwarded (a multipooler that
   does not have the RPC yet during a rolling upgrade, no answer
   within 5 seconds, a reservation the multipooler no longer holds),
   the gateway cancels the query context, as above.

The guarantees are PostgreSQL's, and no stronger:

- **A cancel never reaches another session.** The RPC names the
  reserved connection, which belongs to one session for as long as it
  is reserved. On the multipooler, a released backend does not go back
  to the pool while a cancel for it is on its way to PostgreSQL:
  release, kill and the idle killer all wait for it.
- **A late cancel can reach the session's next statement, or
  nothing.** A cancel that arrives after its statement has ended finds
  the same backend running the session's next statement, which it
  cancels, or idle, where PostgreSQL ignores it. PostgreSQL behaves
  the same when a cancel request loses the race with the end of its
  statement.
- **An early cancel can be lost.** The gateway forwards a cancel from
  the moment it sends the statement's request. If the cancel reaches
  the backend before the statement does, PostgreSQL finds the backend
  idle and drops it; the multipooler still answers that it signaled
  the backend, so the gateway does nothing more, and the statement
  runs. A cancel sent to PostgreSQL just before a statement is lost
  the same way. The client can send another.
- **A cancel can land on `COMMIT` or `ROLLBACK`.** A late cancel can
  reach the backend after it has read the command and before it
  starts it. PostgreSQL then answers `57014` and leaves the
  transaction open and failed, as for any other statement. The
  gateway reports a failed `COMMIT` or `ROLLBACK` to the client as a
  transaction that is over, so the multipooler rolls the transaction
  back itself before the backend is used again, and closes the
  backend if it is still inside the transaction after that. It reads
  this from the transaction status PostgreSQL reports with the error,
  not from the error. The client sees the error and is outside a
  transaction; against PostgreSQL directly it would still have to
  send `ROLLBACK`.
- **A cancel can stop a `COMMIT` that is running.** `COMMIT` does real
  work for an unread `WITH HOLD` cursor: PostgreSQL runs the cursor's
  query to its end to keep the rows. A cancel during that work ends
  the `COMMIT` with `57014`, rolls the transaction back and closes
  the cursor, and the backend is idle. The gateway names the
  `WITH HOLD` cursors declared in the transaction on every `COMMIT`,
  and the multipooler drops their pins when the `COMMIT` ended as a
  rollback, as it does after a `ROLLBACK`. Without that the backend
  would stay reserved for a cursor that no longer exists, and the
  gateway would end the session when that reservation timed out. The
  same holds for a `COMMIT` that fails on a deferred constraint.
- **`COPY ... FROM STDIN` waiting for data.** PostgreSQL does not act
  on a cancel while it waits for the client's next `CopyData`: it
  raises the cancel when the next row arrives, and drops it if the
  client ends the data first. The gateway forwards the cancel and
  behaves the same.
- **No time limit.** A statement that does not react to the cancel
  (PostgreSQL checks for it only at certain points) keeps running, as
  it does in PostgreSQL. The statement timeout still bounds it.

A statement that _creates_ the reservation (the first statement of a
transaction to reach a multipooler) has no reserved connection to
name yet, so its cancel cancels the context. Nothing is lost: that
connection holds no savepoint before its first statement, and the
client's only move after the cancel is to end the transaction. A
reservation the session holds on another target is not touched.

A cancel that arrives while the statement is between requests, or
before its first one, also cancels the context. A statement or portal
execution that then finds its context ended before it sends its
request on a reserved connection does not send it: it returns the
cancel error and the session keeps the reservation, on which nothing
ran. The other requests (`COMMIT`, `ROLLBACK`, `DISCARD TEMP`, the
steps of a COPY) are sent as before, fail without the multipooler's
answer, and the session drops the reservation, as it did before
cancels were forwarded.

One `ROLLBACK` is not the client's and does not run on the
statement's context: the one the gateway sends itself to end an
implicit transaction (a multi-statement simple query, or pipelined
statements up to a `Sync`) after one of its statements failed. When
the failure is a cancel between two of those statements, the
context has ended, and a `ROLLBACK` sent with it would never reach
the multipooler: the gateway would forget the backend with its
transaction still open, and other sessions would wait on its locks
until the multipooler reaped it. That `ROLLBACK` runs on a context
that keeps the caller's identity and drops the cancellation, bounded
at 5 seconds. The client still gets the cancel error.

`DISCARD TEMP` on a reserved connection is cancelled like any other
statement, but the multipooler closes the backend after any error on
it, so the session's other state on that backend is lost with it.
This also predates forwarded cancels.

A client that disconnects is not a cancel request: the gateway
notices when it next reads from or writes to the client, and releases
the session's reservations then.

## Error Handling

Both query cancellation and statement timeout produce SQLSTATE
`57014`, matching PostgreSQL's `query_canceled` error class. The
message text distinguishes the cause:

<!-- markdownlint-disable MD013 -->

| Cause             | SQLSTATE | Message                                        |
| ----------------- | -------- | ---------------------------------------------- |
| Cancel request    | `57014`  | `canceling statement due to user request`      |
| Statement timeout | `57014`  | `canceling statement due to statement timeout` |

<!-- markdownlint-enable MD013 -->

**Priority:** When a cancel request and a statement timeout race
(both can trigger on the same query), the cancel cause takes
priority. The error resolution logic checks for the cancel sentinel
in the context cause first, and only falls back to deadline-exceeded
handling if no explicit cancel was issued. This ensures that a user
who explicitly cancelled a query sees "user request" rather than a
potentially confusing timeout message.

## Future Work

- **Cancel metrics:** Instrument cancel request counts, forwarding
  latency, and success/failure rates for observability.
- **Rate limiting:** Protect against cancel request floods that could
  be used to probe virtual PIDs or overload the prefix cache rebuild
  path.
