# Distributed Transactions

## Overview

A transaction that writes to more than one shard is a distributed transaction.
Without coordination, the gateway would commit it by sending `COMMIT` to each
shard in turn. A gateway crash, a network partition or a shard failure partway
through would leave some shards committed and others rolled back, with nothing
recording which.

Multigres commits distributed transactions atomically with PostgreSQL
two-phase commit (2PC). Every participant shard prepares the transaction under
one global transaction identifier (GID). One participant, the coordinator
shard, records the decision in a table. Every participant is then committed or
rolled back to match that record. Applications don't change anything: they send
`COMMIT` as usual.

Key capabilities:

- All shards commit, or all roll back, for every transaction that touched more
  than one shard.
- Transparent to applications: no new syntax, and single-shard transactions
  keep today's path.
- The outcome is recorded in PostgreSQL on the coordinator shard, not in etcd,
  so committing depends only on the shards being available.
- Automatic recovery when a gateway, a pooler or a shard's PostgreSQL fails
  mid-commit.

Distributed transactions are being built in stages and are not enabled yet:
the gateway does not start a distributed transaction.

## Background

PostgreSQL's two-phase commit has three statements:

- `PREPARE TRANSACTION 'gid'` ends the current transaction without committing
  it. Its changes and locks are written to disk and survive a restart until a
  later statement concludes it.
- `COMMIT PREPARED 'gid'` commits it.
- `ROLLBACK PREPARED 'gid'` rolls it back.

A prepared transaction is no longer tied to the session that prepared it. Any
session connected to the same database, as the same user or a superuser, can
conclude it. `pg_prepared_xacts` lists every prepared transaction on the
server. A GID is a string of up to 199 bytes, compared exactly.

Because prepared transactions outlive connection drops and failovers, the
coordinator's record decides the outcome no matter what failed.

## Architecture

```text
Client
  │ COMMIT
  ▼
Multigateway
  │  - decides whether 2PC is needed
  │  - generates the GID
  │  - sends PREPARE TRANSACTION over the session's reserved connections
  │  - keeps no 2PC state and never recovers
  │
  ├── BeginDtx / DecideDtx ──► Coordinator pooler (coordinator shard primary)
  │                              │  - owns multigres.dtx_coordinator
  │                              │  - makes the decision (compare-and-set)
  │                              │  - drives every participant to it
  │                              │  - sweeps its own records
  │                              │
  │                              └── ConcludePrepared ──► Participant poolers
  │
  └── PREPARE TRANSACTION ──► every participant, coordinator shard included

Participant pooler (every shard primary)
     - runs COMMIT PREPARED / ROLLBACK PREPARED for ConcludePrepared
     - watchdog: asks the coordinator about old prepared transactions (ResolveDtx)
```

- **Participant.** Every shard with an open transaction for the session at
  `COMMIT`, including the coordinator shard.
- **Coordinator shard.** The first shard that received a statement in the
  transaction. Its catalog `shard_id` is part of the GID.
- **Coordinator pooler.** The multipooler on the coordinator shard's primary.
  It serves `BeginDtx`, `DecideDtx` and `ResolveDtx`, and is the only process
  that writes the transaction's record.
- **Gateway.** Owns the client session and its reserved connections. It tells
  the coordinator pooler when to record and when to decide, but the outcome is
  never decided in the gateway.

## Commit Flow

When `COMMIT` arrives and the transaction has an open transaction on exactly
one shard, the gateway sends a normal `COMMIT`. With more than one shard:

1. The gateway checks the session restrictions (see
   [Known Limitations](#known-limitations)). If one applies, it rolls back and
   returns an error. Nothing has been prepared.
2. The gateway generates the GID, naming the coordinator shard.
3. The gateway calls `BeginDtx(gid, participants)`. The coordinator pooler
   inserts a `PREPARING` record and replies once the insert commits. If this
   fails for any reason, including a refusal or an insert whose result is
   unknown, the gateway does not retry. It rolls back every participant and
   returns the rolled-back error (see [Client errors](#client-errors)). Nothing
   is prepared yet, so rolling back is safe even when the insert's result is
   unknown; a leftover record is aborted by the sweeper.
4. The gateway sends `PREPARE TRANSACTION 'gid'` to every participant in
   parallel, over the reserved connections it already holds. Once a PREPARE
   has ended, successful or not, the backend goes back to the pool.
5. If every PREPARE succeeded, the gateway calls `DecideDtx(gid, COMMIT)`:
   1. The coordinator moves the record from `PREPARING` to `COMMITTED` with a
      compare-and-set. This is the commit point.
   2. It calls `ConcludePrepared(gid, COMMIT)` on every participant's current
      primary in parallel, and runs `COMMIT PREPARED` itself for its own shard.
   3. Once every participant has committed, it replies and deletes the record.
   4. The gateway returns `CommandComplete` to the client.
6. If any PREPARE failed, the gateway calls `DecideDtx(gid, ABORT)`:
   1. The coordinator moves the record to `ABORTED` and replies at once.
   2. The gateway returns an error to the client (see
      [Client errors](#client-errors)).
   3. The coordinator rolls back every participant in the background, then
      deletes the record.

A multi-shard commit waits for a standby four times in a row before the client
gets its reply: the record insert, the PREPAREs (in parallel), the decision and
`COMMIT PREPARED` (in parallel). A single-shard commit waits once. Each step
also adds a round trip.

### When the decision is already made

If `DecideDtx`'s compare-and-set changes no row, the coordinator reads the
record and acts on what it finds:

- `COMMITTED`: a repeated `DecideDtx(COMMIT)`. It continues the commit, or
  joins the one already running for that GID, and returns its result.
- `ABORTED`: recovery aborted the transaction first. The client gets the
  rolled-back error.
- No record: the transaction finished and its record was deleted. The
  coordinator can't tell how, so it returns "outcome unknown".

A `DecideDtx(ABORT)` that finds the record `COMMITTED` is refused. It can only
happen if a gateway sent both decisions.

### Outcome unknown

`DecideDtx(COMMIT)` has three results for the gateway:

- **Committed:** return `CommandComplete`.
- **Aborted:** return the rolled-back error (see
  [Client errors](#client-errors)).
- **Anything else:** an "outcome unknown" reply, an RPC error, an unreachable
  coordinator or the gateway's own timeout. The gateway returns the same error
  it returns today when a single-shard `COMMIT` loses its connection after the
  commit was sent. It never follows up with an abort, because the commit may
  already have won. Recovery finishes the transaction.

The coordinator replies "outcome unknown" when the result of a record write
isn't known, or when a participant hasn't committed by the commit timeout. A
transaction past its commit point stays committed: the remaining participants
are committed by recovery.

### Client errors

The client must be able to tell a transaction that was rolled back, which is
safe to retry, from one whose outcome is unknown, which is not.

| Case                                                                                   | Error                                                |
| -------------------------------------------------------------------------------------- | ---------------------------------------------------- |
| `BeginDtx` failed, a PREPARE timed out or lost its pooler, or the record was `ABORTED` | `40001`: the distributed transaction was rolled back |
| A PREPARE failed with an error from PostgreSQL, such as a deferred constraint          | PostgreSQL's error, unchanged                        |
| A session restriction applies                                                          | An error naming the restriction                      |
| Outcome unknown                                                                        | The lost-connection error                            |

`40001` (`serialization_failure`) is the code most drivers and frameworks
already retry on, and retrying is safe: no participant committed.

### Timeouts and cancellation

- **Record writes** are never cancelled. The coordinator waits up to 5 seconds
  for each one. Past that, the admin connection is closed without a cancel, so
  PostgreSQL still finishes the write, and its result counts as unknown.
- **`COMMIT PREPARED` and `ROLLBACK PREPARED`** are never cancelled either. The
  **commit timeout** bounds how long the coordinator drives participants after
  a decision. Participants still outstanding when it expires are left to the
  sweeper.
- **PREPARE** is bounded by the gateway's PREPARE timeout. A PREPARE that
  times out counts as failed, and a failed PREPARE always leads to an abort.
  When the request ends, the participant pooler cancels the PREPARE as it does
  any statement, and returns the backend to the pool only after the statement
  has ended. A cancel that arrives after the PREPARE finished reaches an idle
  backend, and PostgreSQL ignores it, so it can't reach the next statement.
  PREPARE runs with `SET LOCAL synchronous_commit = on`.
- While a multi-shard `COMMIT` is running, the gateway doesn't forward client
  cancel requests to the session's backends.

## Which Statements Use 2PC

2PC is a commit-time rule. The gateway uses it whenever a transaction has open
transactions on more than one shard at `COMMIT`, however the statements reached
those shards.

- **Explicit `BEGIN ... COMMIT`** touching more than one shard: 2PC.
- **Simple-query batch** (`S1; S2; ...` without `BEGIN`) touching more than
  one shard: 2PC. The gateway already wraps the batch in an implicit
  transaction, and its `COMMIT` takes the 2PC path.
- **Autocommit statement that writes to more than one shard:** run as an
  implicit transaction, so its `COMMIT` takes the 2PC path.
- **Autocommit statement the planner can prove read-only:** no 2PC. Only a
  plain `SELECT` that calls no volatile function counts as read-only.
- **`COMMIT AND CHAIN`:** 2PC, then the gateway starts the chained transaction
  lazily on whichever shards the next statements reach. If the commit fails or
  its outcome is unknown, no new transaction starts.
- **`ROLLBACK AND CHAIN`:** no 2PC. Each shard rolls back on its own.

Inside a transaction, a shard that only served reads is still a participant.

Savepoints work across shards. The gateway sends a savepoint to a shard only
before that shard's next statement, and sends every pending savepoint to a
shard that joins mid-transaction. Every participant therefore holds the same
savepoint structure, and `ROLLBACK TO SAVEPOINT` and `RELEASE SAVEPOINT` go
only to the shards that have the savepoint.

## GID Format

```text
multigres:<coordinator_shard_id>:<uuid>
```

For example, `multigres:42:3f9c2a1e-7b4d-4c8e-9a51-0d2e6f8b1c47`.

- `coordinator_shard_id` is the coordinator shard's `shard_id` in the sharding
  catalog (`multigres.shard.shard_id`). Any pooler that finds a prepared
  transaction can tell which shard holds its record. The catalog never reuses
  a `shard_id`, so a GID can't come to name a different shard.
- `uuid` is a random version 4 UUID, generated for each transaction.

The longest GID is 66 bytes. `dtx.ParseGID` accepts only the exact text that
`GID.String` produces, so each transaction has exactly one GID text.

## Coordinator Record

Every shard has the table, because any shard can be a coordinator:

```sql
CREATE TABLE IF NOT EXISTS multigres.dtx_coordinator (
    gid          text                  PRIMARY KEY,
    participants multigres.shard_ref[] NOT NULL,
    state        text                  NOT NULL CHECK (state IN ('PREPARING', 'COMMITTED', 'ABORTED')),
    created_at   timestamptz           NOT NULL DEFAULT now()
)
```

`participants` holds each participant's full shard reference, so the
coordinator can drive every participant without reading the sharding catalog.

The pooler creates the table when it becomes a shard's primary, and only if it
doesn't exist, so promotion writes nothing in the common case. If the table
can't be created, the pooler doesn't serve as primary. The table has no
`PUBLIC` grant: only the admin pool can reach it.

```text
PREPARING ──> COMMITTED
          └─> ABORTED
```

The protocol relies on these rules:

1. **The record comes first.** It is committed before any PREPARE is sent, so
   every prepared transaction with a `multigres:` GID once had a record.
2. **Every state change is a compare-and-set** from `PREPARING`. Exactly one of
   a commit and an abort can win, and a decided record never changes again.
3. **Deletion is the last step.** A decided record is deleted only after every
   participant has concluded. "Prepared transaction does not exist" counts as
   concluded; "prepared transaction is busy" does not and is retried.
4. **Only the shard's primary pooler writes or answers for the table.** The
   coordinator RPCs are refused unless the pooler is its shard's current
   primary and the GID names its own shard. A caller treats a refusal like an
   unreachable coordinator and retries after refreshing topology.
5. **Only a successful write counts as written.** A write that errors, or
   hasn't returned when the coordinator stops waiting, has an unknown result.
   The coordinator replies "outcome unknown" and leaves it to recovery.

From rules 1 and 3: a prepared transaction without a record was never
committed, so rolling it back is always safe.

## Reserved Prefix

The `multigres:` prefix belongs to Multigres. The gateway refuses a GID that
starts with it in `PREPARE TRANSACTION`, `COMMIT PREPARED` and
`ROLLBACK PREPARED`, so a client can neither create a transaction that looks
like one of Multigres's nor conclude one. The check runs on the decoded string,
so an escaped spelling is refused too. It is exact and case-sensitive, like
PostgreSQL's GID comparison.

```text
ERROR:  prepared transaction identifier "multigres:7:abc" is reserved
DETAIL:  Identifiers starting with "multigres:" are used by Multigres for cross-shard transactions.
```

The SQLSTATE is `42501` (`insufficient_privilege`).

## Failure Handling

The record's state decides every outcome. In protocol order:

| Where it fails                              | What happens                                                                              |
| ------------------------------------------- | ----------------------------------------------------------------------------------------- |
| Gateway, before `BeginDtx`                  | Reserved connections roll back. No 2PC state exists.                                      |
| Gateway, between `BeginDtx` and `DecideDtx` | The sweeper aborts the `PREPARING` record after the threshold and rolls back every shard. |
| Gateway, after sending `DecideDtx`          | The coordinator finishes on its own. The client sees a lost connection.                   |
| Coordinator, during `BeginDtx`              | The gateway rolls back. A leftover record is aborted by the sweeper.                      |
| A participant fails or times out in PREPARE | The gateway aborts. A late PREPARE finds no record, and the watchdog rolls it back.       |
| Coordinator, decision write result unknown  | "Outcome unknown". The sweeper acts on whatever state the record has.                     |
| A participant during `COMMIT PREPARED`      | "Outcome unknown" after the commit timeout. The sweeper commits the rest.                 |
| A participant fails over after PREPARE      | `ConcludePrepared` is retried against the new primary.                                    |
| The coordinator shard fails over            | The new primary's pooler sweeps every record on promotion.                                |

## Recovery

The gateway performs no recovery. Recovery runs in the multipooler, in two
places.

### Coordinator sweeper

Runs on every shard's primary over that shard's own records: on startup, on
promotion and on a timer. It skips every GID for which a `DecideDtx` is running
in this pooler.

- `COMMITTED`: commit every participant, retrying without limit, then delete.
- `ABORTED`: roll back every participant, then delete.
- `PREPARING`: once older than the PREPARING threshold, compare-and-set to
  `ABORTED`, roll back every participant, then delete. A slow gateway's
  `DecideDtx(COMMIT)` that arrives later loses the compare-and-set, and the
  client gets a rolled-back error.

### Participant watchdog

Runs on every shard's primary. It scans `pg_prepared_xacts` for `multigres:`
GIDs older than its threshold and asks the coordinator shard named in each GID
with `ResolveDtx`:

- `COMMITTED`: run `COMMIT PREPARED`.
- `ABORTED`, or no record: run `ROLLBACK PREPARED`.
- `PENDING`: the transaction can still be decided. Ask again later.

A `PREPARING` record that isn't being decided and is older than the PREPARING
threshold is aborted by `ResolveDtx` itself. If the coordinator can't be
reached, the watchdog retries with backoff and never decides on its own.

The sweeper covers every transaction that has a record. The watchdog covers a
prepared transaction without one, such as a PREPARE that landed after the
abort, and is a second path when the coordinator is slow.

The PREPARING threshold must be longer than the gateway's PREPARE timeout, and
the watchdog threshold at least the PREPARING threshold.

## Known Limitations

- **Read isolation across shards.** `COMMIT PREPARED` lands on each shard at a
  slightly different moment, and other sessions may see one shard's changes
  before another's. The committing session always sees its own writes, because
  it gets its reply only after every shard has committed.
- **Cross-shard deadlocks** are not detected. A cycle is broken when a waiting
  statement hits its statement timeout.
- **Session restrictions.** PostgreSQL can't prepare a transaction that used
  temporary objects, created a `WITH HOLD` cursor or ran `NOTIFY`. A
  multi-shard `COMMIT` is refused with an error when the session has a temp
  table reservation or an open `WITH HOLD` cursor, or the transaction ran
  `NOTIFY`. `LISTEN` and `UNLISTEN` are not affected.
- **Read-only participants.** A shard that only served reads still prepares and
  commits, holding its locks until `COMMIT PREPARED`.
- **Client 2PC inside a multi-shard transaction** is not supported.
- **DDL** in a multi-shard transaction is not addressed.
- **`max_prepared_transactions`** must be above zero, with headroom above
  `max_connections`, on every primary and standby. Prepared transactions also
  hold back VACUUM until they are concluded.
