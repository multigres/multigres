# Distributed transactions (two-phase commit)

## Motivation

Multigres is a horizontal scale-out layer for PostgreSQL. Applications that write to multiple
shards in a single transaction currently have no atomicity guarantee. The gateway commits
each shard sequentially with no coordination. A gateway crash, network partition, or shard
failure at the wrong moment produces a split-brain data state that the system cannot detect
or recover without manual intervention.

For users who need cross-shard write correctness, this is a hard blocker.

---

## Problem

An application runs a transaction that writes to two shards, for example updating a user
record on shard A and inserting an order record on shard B. The application sends `COMMIT`.
The gateway commits shard A successfully, then crashes before committing shard B. The result
is a partial commit: shard A has the new user record, shard B does not have the order. The
system has no way to detect this split or recover it automatically.

This is not a rare edge case. Any gateway crash, network partition, or shard timeout during
the commit window produces the same outcome. The application received an error (or no
response), retried, and now has duplicate data on shard A and missing data on shard B.

This design defines how Multigres commits a transaction atomically across all shards that
participated in it. The application sees nothing different: it sends `COMMIT` as usual. The
gateway detects that the transaction touched more than one shard and runs a two-phase commit
protocol before replying to the client.

---

## Scope

**In scope for this design:**

- Atomic commit across shards (all shards commit, or all shards roll back).
- Transparent to applications.
- Automatic recovery when a gateway, a multipooler, or a shard's PostgreSQL fails
  mid-commit.
- Admin tooling to inspect and resolve prepared transactions.

**Out of scope:**

- Read isolation across shards. While the commit phase runs, `COMMIT PREPARED` lands on each
  shard at a slightly different moment, and other sessions may observe partial state in
  that window. This is a known accepted gap and will be handled separately. The committing
  session itself always sees its own writes, because the client gets its reply only after
  every shard has committed.
- Cross-shard deadlock detection. Statement timeouts provide eventual resolution.
  ([MUL-2227: RFC: Distributed Deadlock Detection](https://linear.app/supabase/issue/MUL-2227/rfc-distributed-deadlock-detection)).
- Application-driven cross-shard `PREPARE TRANSACTION 'gid'` (explicit 2PC from client code).
  This is a separate use case and a separate design.
- Optimization to track DML-only shards vs. read-only shards. Every shard with an open
  transaction for the session at `COMMIT` is a participant. DML-only filtering is a future
  optimization.
- Permanent loss of a shard's data. A shard's data survives any single failure through
  synchronous replication; losing every copy of a shard is not a case this design handles.
- Query routing. This design does not depend on how statements reach shards (see
  [Relationship to Routing](#relationship-to-routing)).

---

## Background: PostgreSQL PREPARE TRANSACTION

PostgreSQL has built-in 2PC support via `PREPARE TRANSACTION 'gid'`,
`COMMIT PREPARED 'gid'`, and `ROLLBACK PREPARED 'gid'`. The prepared transaction is durable
(written to WAL) and survives a PostgreSQL restart. It is visible in `pg_prepared_xacts`
until resolved.

PostgreSQL's 2PC works as the resource manager in the classic 2PC pattern. Multigres adds
the coordinator role: deciding when to prepare, when to commit, and how to recover.

Key PostgreSQL behaviors that the design depends on:

- A prepared transaction holds all its locks until `COMMIT PREPARED` or `ROLLBACK PREPARED`.
- A prepared transaction survives PostgreSQL restart, and it is replicated to standbys, so
  it also survives a failover.
- `PREPARE TRANSACTION` and `COMMIT PREPARED` wait for the synchronous standby exactly like
  an ordinary `COMMIT`.
- `COMMIT PREPARED` and `ROLLBACK PREPARED` on a GID that does not exist return an error.
  The protocol treats that error as "already resolved".
- `COMMIT PREPARED` and `ROLLBACK PREPARED` can run on any connection, but only as the user
  who prepared the transaction or as a superuser.
- If a backend waiting for the synchronous standby receives a query cancel, PostgreSQL stops
  waiting and returns success with a WARNING: "The transaction has already committed locally,
  but might not have been replicated to the standby." The write may then be lost in a
  failover (see [Durability Requirements](#durability-requirements)).
- PostgreSQL puts no time limit on the wait for the synchronous standby. Once the commit or
  prepare record is in WAL, only three things end the wait: the standby acknowledges, the
  backend gets a cancel request (a client cancel, `pg_cancel_backend`), or the backend is
  terminated (`pg_terminate_backend`, shutdown). A cancel returns the WARNING above. A
  termination closes the connection without it. Timeouts do not end the wait: PostgreSQL
  disables `statement_timeout` and `transaction_timeout` (PostgreSQL 17 and later) before a
  transaction commits or prepares, and the wait checks only for a cancel or a termination. A
  cancel that arrives before the WAL record is written, for example while deferred
  constraints are checked, is a clean error and the transaction rolls back.
- A write can also be committed without the standby having it, with no WARNING at all: when
  PostgreSQL crashes and restarts during the wait, the write is visible after recovery. And
  the WARNING does not always reach the caller: Multigres's PostgreSQL client drops a notice
  that arrives after CommandComplete, which is where it arrives for a statement sent with the
  extended query protocol, whose commit happens at Sync. This affects every commit in
  Multigres, not only 2PC (see [Durability Requirements](#durability-requirements)).
- Closing the client socket does not end the wait. The backend notices a dead client only
  when it next reads from the socket, unless `client_connection_check_interval` is set.
- While the preparing backend still waits for the standby, it holds the prepared transaction.
  `COMMIT PREPARED` or `ROLLBACK PREPARED` from another session fails with "prepared
  transaction with identifier ... is busy" until the wait ends.
- PostgreSQL refuses to prepare a transaction that operated on temporary objects, created a
  WITH HOLD cursor, or executed LISTEN, UNLISTEN, or NOTIFY (including `pg_notify()`). The
  rule is about what that transaction did, not the session. PostgreSQL returns an error at
  PREPARE time.
- Session-level GUC changes (non-LOCAL SET) inside a transaction persist through PREPARE on
  the backend. Multigateway's virtual session state promotes or reverts them based on the
  outcome of the 2PC commit (see [GUC State Handling](#guc-state-handling)).

---

## Roles

- **Gateway.** Owns the client session and its reserved connections. At `COMMIT` it decides
  whether 2PC is needed, asks the coordinator pooler to open a coordinator record, and sends
  `PREPARE TRANSACTION` to every participant over the reserved connections it already holds,
  then tells the coordinator pooler the result with `DecideDtx`. The gateway keeps no 2PC
  state and never performs recovery.
- **Coordinator shard.** The first shard that received a statement in the transaction. Its
  catalog `shard_id` is embedded in the GID.
- **Coordinator pooler.** The multipooler on the coordinator shard's primary. It owns the
  coordinator record, makes the commit decision, drives `COMMIT PREPARED` or
  `ROLLBACK PREPARED` on every participant, and runs recovery for every record on its shard.
- **Participant.** Every shard with an open transaction for the session at `COMMIT`,
  including the coordinator shard.

---

## Protocol

### Normal commit path (single shard)

No change. If the transaction has an open transaction on exactly one shard, the gateway sends
a normal `COMMIT`. PostgreSQL handles it. No 2PC involved.

### Normal commit path (multi-shard)

When `COMMIT` arrives from the client and the transaction has open transactions on more than
one shard:

```
1.  Gateway checks for incompatible session features.
    If any shard has an active temp table reservation or open WITH HOLD cursor, or the
    transaction ran NOTIFY: return error to client. Transaction is rolled back. No PREPARE
    sent. (See Session Restrictions.)

2.  Gateway generates the GID.
    Format: multigres:<coordinator_shard_id>:<uuid_v4>
    The coordinator shard is the first shard that received a statement in this transaction.
    The GID names the coordinator shard by its catalog shard_id (see GID Format).

3.  Gateway calls BeginDtx(gid, participants) on the coordinator pooler.
    The coordinator pooler inserts the coordinator record (state=PREPARING) in its own local
    transaction and replies once that write commits.
    If this call fails: return error to client and roll back every participant. No PREPARE
    was sent.

4.  Gateway sends PREPARE TRANSACTION 'gid' to every participant, including the coordinator
    shard, in parallel, over the session's reserved connections. Each request is:
        SET LOCAL synchronous_commit = on;
        PREPARE TRANSACTION 'gid'
    After a successful PREPARE the reserved connection's transaction reason is cleared and
    the backend returns to the pool. After a PREPARE that returned an error, PostgreSQL has
    already rolled that shard's transaction back, and the connection is released the same
    way.

    The gateway waits for each PREPARE up to its PREPARE timeout. A PREPARE that has not
    answered by then counts as failed. The participant pooler then cancels the backend, as it
    does for any statement whose request has ended. That is safe because a PREPARE that timed
    out always leads to ABORT (see Durability Requirements).

5a. All participants succeed PREPARE:
    - Gateway calls DecideDtx(gid, COMMIT) on the coordinator pooler.
    - Coordinator pooler runs the compare-and-set
        UPDATE ... SET state = 'COMMITTED' WHERE gid = $1 AND state = 'PREPARING'
      This is the commit point. It counts only if exactly one row changed and the write
      committed.
    - Coordinator pooler sends COMMIT PREPARED 'gid' to every participant's current primary
      in parallel and waits for every acknowledgement.
    - Coordinator pooler replies to the gateway, then deletes the record in the background.
    - Gateway returns CommandComplete to the client.

5b. Any participant fails PREPARE:
    - Gateway calls DecideDtx(gid, ABORT) on the coordinator pooler.
    - Coordinator pooler runs the compare-and-set
        UPDATE ... SET state = 'ABORTED' WHERE gid = $1 AND state = 'PREPARING'
    - Coordinator pooler replies to the gateway as soon as the compare-and-set succeeds.
      The abort is decided at that point.
    - Gateway returns error to client.
    - Coordinator pooler sends ROLLBACK PREPARED 'gid' to every participant in the
      background, then deletes the record. Rollbacks it cannot finish within its commit
      timeout, for example one that keeps answering "busy", are left to the sweeper.
```

If the compare-and-set in step 5a changes no row, the record has already left PREPARING. The
coordinator pooler re-reads it and acts on what it finds:

- **COMMITTED:** a duplicate or retried `DecideDtx(COMMIT)`. The coordinator continues the
  commit phase (or joins the one already running for that GID) and replies with its result.
- **ABORTED:** recovery aborted the transaction first. The coordinator returns an abort error
  and the gateway returns an error saying the transaction was rolled back.
- **No record:** the transaction finished and its record was deleted. An abort deletes the
  record only after every participant rolled back, and a commit only after every participant
  committed, so the coordinator cannot tell which. It returns "outcome unknown".

`DecideDtx(ABORT)` follows the same pattern: if its compare-and-set changes no row and the
record is already ABORTED or missing, the abort proceeds or is already done; if the record
is COMMITTED, the coordinator returns an error, which cannot happen unless the gateway sent
both decisions.

If a participant does not acknowledge `COMMIT PREPARED` before the coordinator's commit
timeout, the transaction is still committed: the decision is durable. The coordinator replies
to the gateway with an "outcome unknown" result and the gateway returns the same error it
returns today when a single-shard `COMMIT` loses its backend connection after the commit was
sent. Recovery finishes the remaining participants. The gateway's timeout on `DecideDtx` must
be longer than the coordinator's commit timeout, so that a normal commit phase finishes
before the gateway gives up.

The coordinator's **commit timeout** bounds how long the coordinator drives participants
after a decision: sending `COMMIT PREPARED` after a commit, or `ROLLBACK PREPARED` after an
abort. It does not bound the record writes (`BeginDtx`'s insert and the compare-and-set),
which are never cancelled and have their own wait limit (see
[Durability Requirements](#durability-requirements)). When the
commit timeout expires, the coordinator hands the remaining participants to the sweeper.

The gateway treats `DecideDtx(COMMIT)` as having three possible results:

- **Success:** return CommandComplete.
- **Definite abort** (the coordinator found the record ABORTED): return the rolled-back error.
- **Anything else:** "outcome unknown". This covers the coordinator's "outcome unknown"
  reply, an RPC error, an unreachable coordinator, and the gateway's own timeout, for example
  while the compare-and-set waits for a missing standby. The gateway returns the
  lost-connection error. It never follows up with `DecideDtx(ABORT)`, because the commit may
  already have won. It may retry `DecideDtx(COMMIT)` within its timeout, since a repeat is
  handled safely (see above).

### Commit flow: happy path

```mermaid
sequenceDiagram
    participant C as Client
    participant GW as Gateway
    participant CP as Coordinator Pooler
    participant PS as Participant Shards

    C->>GW: COMMIT
    GW->>GW: detect multi-shard, check session restrictions, generate GID

    GW->>CP: BeginDtx(gid, participants)
    CP->>CP: INSERT record (state=PREPARING)
    CP-->>GW: OK

    par prepare phase (over reserved connections)
        GW->>CP: PREPARE TRANSACTION 'gid' (coordinator shard)
        GW->>PS: PREPARE TRANSACTION 'gid'
    end
    CP-->>GW: OK
    PS-->>GW: OK

    GW->>CP: DecideDtx(gid, COMMIT)
    Note over CP: commit point: CAS PREPARING -> COMMITTED
    par commit phase
        CP->>CP: COMMIT PREPARED 'gid'
        CP->>PS: COMMIT PREPARED 'gid'
    end
    PS-->>CP: OK
    CP-->>GW: OK
    GW->>C: CommandComplete

    CP->>CP: DELETE record (async)
```

### Commit flow: PREPARE failure

```mermaid
sequenceDiagram
    participant C as Client
    participant GW as Gateway
    participant CP as Coordinator Pooler
    participant PS as Participant Shards

    C->>GW: COMMIT
    GW->>CP: BeginDtx(gid, participants)
    CP-->>GW: OK

    par prepare phase
        GW->>CP: PREPARE TRANSACTION 'gid' (coordinator shard)
        GW->>PS: PREPARE TRANSACTION 'gid'
    end
    CP-->>GW: OK
    PS-->>GW: ERROR

    GW->>CP: DecideDtx(gid, ABORT)
    Note over CP: CAS PREPARING -> ABORTED
    CP-->>GW: OK
    GW->>C: error

    par rollback phase (background)
        CP->>CP: ROLLBACK PREPARED 'gid'
        CP->>PS: ROLLBACK PREPARED 'gid' (not found = done, busy = retry)
    end
    CP->>CP: DELETE record
```

### Which statements use 2PC

2PC is a commit-time rule: the gateway uses it whenever a transaction has open transactions
on more than one shard at `COMMIT`, regardless of how the statements reached those shards.

| Case                                                                              | Behavior                                                                                                                                                                                                                                                                                                                                                                                          |
| --------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Explicit `BEGIN ... COMMIT` touching more than one shard                          | 2PC                                                                                                                                                                                                                                                                                                                                                                                               |
| Simple-query batch (`S1; S2; ...` without BEGIN) touching more than one shard     | 2PC. The gateway already wraps the batch in a synthetic BEGIN/COMMIT, and that COMMIT takes the 2PC path. The last statement's CommandComplete is held until the commit finishes, as today.                                                                                                                                                                                                       |
| Single autocommit statement that writes to more than one shard                    | The gateway runs it as an implicit transaction (`BEGIN`, statement, `COMMIT`), and the COMMIT takes the 2PC path. Single-shard autocommit statements keep today's path.                                                                                                                                                                                                                           |
| Autocommit statement that the planner can prove read-only, on more than one shard | No 2PC. A statement counts as read-only only if it is a plain SELECT that calls no volatile function: a function body can write, and the planner cannot see inside it. Any other multi-shard autocommit statement is wrapped as an implicit transaction, as above. Inside an explicit transaction, a read still makes its shard a participant, and the COMMIT uses 2PC if there is more than one. |
| `COMMIT AND CHAIN` touching more than one shard                                   | 2PC, then the gateway keeps the session in a transaction block and sets the pending BEGIN to the inherited characteristics. The new transaction starts lazily on whichever shards the next statements reach. If the 2PC fails or returns "outcome unknown", no new transaction is started.                                                                                                        |
| `ROLLBACK AND CHAIN`                                                              | No 2PC. Each shard runs its own chained rollback, as today.                                                                                                                                                                                                                                                                                                                                       |

`PREPARE TRANSACTION` cannot chain, so the multi-shard path never uses the pooler's
`CommitAndChain`.

### Savepoints in multi-shard transactions

Savepoints work in multi-shard transactions. The design rests on one rule: every shard
participating in the transaction always holds the same savepoint structure as every other
shard. The gateway enforces this rule as the transaction progresses.

**Creating a savepoint**

When the client issues `SAVEPOINT sp1`, the gateway does not forward it to any shard
immediately. It records sp1 as a pending savepoint. The savepoint is only sent to a shard
when that shard receives its next query and flushed just before the query is forwarded. This
avoids unnecessary round trips. If a shard receives no further queries before sp1 is
released or the transaction rolls back to sp1, the shard never needs to know sp1 existed.

**A new shard joining after savepoints exist**

When a query routes to a shard for the first time, the gateway flushes all pending
savepoints to that shard in creation order before sending the query. This applies equally
to shards that existed before the savepoints were created (not yet flushed) and to brand
new shards joining mid-transaction.

The semantics are correct: the shard's participation begins at or after the savepoint, so
rolling back to that savepoint should undo all of the shard's work. The flushed savepoint
at the start of the shard's real activity ensures exactly that.

**Rolling back to a savepoint**

`ROLLBACK TO SAVEPOINT sp` is forwarded only to shards where sp has already been flushed.
Shards where sp is still pending had no queries after sp was created, so they have nothing
to undo; the gateway skips them. Each shard that does receive the rollback independently
reverts to its local savepoint state.

Shards that roll back to a point that undoes all their work remain part of the transaction
and still participate in the two-phase commit at commit time. A shard with no net changes
prepares and commits an empty transaction, which PostgreSQL handles correctly.

**Releasing a savepoint**

`RELEASE SAVEPOINT sp` is forwarded only to shards where sp has already been flushed.
For shards where sp is still pending, the gateway simply clears it from the pending list;
those shards never knew sp existed and do not need to release it.

**Scenario: shard joins mid-transaction with nested savepoints**

```
BEGIN
  write to shard A           -- shard A joins; pending savepoints: []
  SAVEPOINT sp1              -- pending savepoints: [sp1]; nothing sent to shard A yet
  write to shard A           -- gateway flushes sp1 to shard A, then sends the write
                             -- shard A savepoint stack: [sp1]
  SAVEPOINT sp2              -- pending savepoints: [sp2]; sp1 already flushed to shard A
  write to shard B           -- shard B joins; gateway flushes [sp1, sp2] to shard B,
                             -- then sends the write
                             -- shard B savepoint stack: [sp1, sp2]
  write to shard B           -- sp2 already flushed; sent directly
  ROLLBACK TO SAVEPOINT sp1  -- sp1 is flushed on both shards; gateway sends to both
                             -- shard A reverts to sp1 state
                             -- shard B reverts to sp1 state, undoing all its work
  write to shard A
COMMIT                       -- both shards participate in 2PC
                             -- shard B has no net changes; empty prepare and commit (safe)
```

**At COMMIT**

No special savepoint handling at commit time. All shards that participated in the
transaction go through the two-phase commit protocol regardless of how much work
remains after any savepoint rollbacks. The coordinator does not attempt to exclude
shards with no net changes. The cost of an empty prepare and commit (see
[Write Set Tracking](#write-set-tracking)) is accepted in exchange for a uniform participant
set.

---

## Write Set Tracking

The participant set is the set of shards with an open transaction for the session at
`COMMIT`. The gateway already keeps one entry per shard in
`MultigatewayConnectionState.ShardStates`, each with its own reserved connection. The
participants are the entries whose reservation carries the transaction reason.

This is over-inclusive: a shard that received only SELECT statements may hold a reservation
and therefore participate in PREPARE. This is safe, but not free. PREPARE on a read-only
transaction still assigns a transaction ID, writes a WAL record, waits for the synchronous
standby, takes a `max_prepared_transactions` slot, and holds the transaction's locks
(including the share locks of its reads, which block DDL) until `COMMIT PREPARED`. DML-only
tracking is a future optimization.

The coordinator shard is the first shard that received a statement in the transaction. The
order of `ShardStates` is not reliable for this (`ClearReservedConnection` reorders entries),
so the gateway records the coordinator shard in its own field when the first reservation of a
transaction is made, and clears it at `COMMIT` or `ROLLBACK`.

---

## Coordinator Record

### Schema

```sql
CREATE TABLE multigres.dtx_coordinator (
    gid          TEXT        PRIMARY KEY,
    participants multigres.shard_ref[] NOT NULL,
    state        TEXT        NOT NULL CHECK (state IN ('PREPARING', 'COMMITTED', 'ABORTED')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

The multipooler creates this table in the `multigres` schema on every shard, alongside its
other `multigres` tables. A record is only written on the shard chosen as coordinator for a
given transaction. `participants` holds each participant's full shard reference (database,
tablegroup, shard), as the gateway passes it in `BeginDtx`. The coordinator can therefore
drive every participant of its own records without reading the sharding catalog.

### Location

The record is stored on the coordinator shard. The GID carries the coordinator shard's
catalog `shard_id`, so a participant finds the coordinator by resolving that ID (from its
cache, or the sharding catalog on a miss) and then the shard's current primary through
topology (see [GID Format](#gid-format)).

### Why a PostgreSQL table, not etcd

The coordinator record must be available whenever the data shards are available. Using etcd
(the control plane) would couple data-plane commit availability to control-plane availability.
A 2PC commit that blocks because etcd is down is worse than a 2PC commit that blocks because
a shard is down. The coordinator record lives in PostgreSQL because that is where the
transaction data lives: the same durability guarantee covers both.

### Rules

The design relies on five rules.

1. **The record comes first.** The record is inserted and committed before any PREPARE is
   sent. So any prepared transaction with a `multigres:` GID
   once had a record.
2. **Every state change is a compare-and-set.** The only transitions are
   PREPARING to COMMITTED (only by the coordinator pooler, on `DecideDtx(COMMIT)`) and
   PREPARING to ABORTED (by the coordinator pooler on `DecideDtx(ABORT)`, or by recovery).
   Exactly one of a commit and an abort can win.
3. **Deletion is the last step.** A COMMITTED record is deleted only after every participant
   has acknowledged `COMMIT PREPARED`. An ABORTED record is deleted only after every
   participant has acknowledged `ROLLBACK PREPARED`. "Prepared transaction does not exist"
   counts as acknowledged in both cases. "Prepared transaction is busy" does not: the
   preparing backend is still waiting for its standby, and the step is retried.
4. **Only the shard primary's pooler writes or answers for the table.** PostgreSQL enforces
   this for writes, because a standby is read-only. A pooler on a demoted primary can never
   win a compare-and-set. Reads need the same rule, because "no record" leads to a rollback
   and a lagging standby may not have the record yet. So `BeginDtx`, `DecideDtx`, and
   `ResolveDtx` are refused unless the pooler is its shard's current primary and the GID's
   `shard_id` is its own shard. A caller treats a refusal like an unreachable coordinator and
   retries after refreshing topology.
5. **Only a successful write counts as written.** A record write counts as written only when
   it returns success. A connection error, a result carrying the "committed locally" WARNING
   where the coordinator sees it, or a write that has not returned when the coordinator stops
   waiting counts as unknown: the coordinator stops driving that
   transaction, replies "outcome unknown", and leaves it to recovery. It does not re-read the
   record to find out.

From rules 1 and 3: **a prepared transaction whose record is missing was never committed, so
rolling it back is always safe.** This covers a PREPARE that arrives late, after the
coordinator has already aborted the transaction and deleted its record.

---

## GID Format

```
multigres:<coordinator_shard_id>:<uuid_v4>

multigres:42:3f9c2a1e-7b4d-4c8e-9a51-0d2e6f8b1c47
```

- `coordinator_shard_id` is the coordinator shard's `shard_id` from the sharding catalog
  (`multigres.shard.shard_id`), written in decimal. Every shard has a row, including the
  default tablegroup's shard.
- The ID is unique within a database. That is enough, because a transaction never spans
  databases and every shard belongs to exactly one database.
- The catalog assigns it from an identity column, so a retired shard's ID is never given to a
  different shard. A GID can never point at the wrong shard.
- `uuid_v4` is generated fresh per transaction by the gateway.
- A GID is at most 66 bytes (10 for the prefix, up to 19 for a `bigint`, 1 separator, 36 for
  the UUID), well within PostgreSQL's 200-byte GID limit.

To act on a GID, a pooler resolves the `shard_id` to the shard's tablegroup and name, then to
the shard's current primary pooler through topology. The sharding catalog lives on a single
catalog shard, which may be neither the coordinator nor a participant. So that recovery does
not depend on that shard, every pooler caches the mapping from `shard_id` to shard. The cache
never needs invalidating, because an ID is never reused for a different shard. Only a cache
miss reads the catalog. The mapping is used in two directions:

- The gateway maps the coordinator shard to its `shard_id` on every 2PC commit, to build the
  GID. It keeps the same kind of cache. A cache miss while the catalog shard is unavailable
  fails the commit before `BeginDtx`, and the transaction is rolled back.
- The participant watchdog maps the GID's `shard_id` back to a shard, to find the
  coordinator.

The coordinator never needs it: it reads its participants from the record.

### Reserved prefix

The `multigres:` prefix is reserved for the system. The gateway rejects
`PREPARE TRANSACTION`, `COMMIT PREPARED`, and `ROLLBACK PREPARED` from clients whose GID
starts with `multigres:`, with SQLSTATE `42501` (insufficient_privilege). The check is an
exact, case-sensitive prefix match on the parsed GID, matching how PostgreSQL compares GIDs.

Without this check:

- A client could run `ROLLBACK PREPARED` (or `COMMIT PREPARED`) on a system transaction after
  the coordinator decided the opposite. With this design the participant's prepared
  transaction is owned by the client's database user, so PostgreSQL allows it, and
  `pg_prepared_xacts` shows the GID to everyone. The transaction would be split silently.
- A client's own prepared transaction named under the prefix would be found by recovery,
  get no record, and be rolled back.

`COMMIT PREPARED` and `ROLLBACK PREPARED` cannot run inside a transaction block, and none of
the three statements can run inside a function, so each one reaches the gateway as a
top-level statement it can inspect. Operators connecting directly to PostgreSQL are
superusers and outside what the gateway can enforce.

Recovery acts only on GIDs that parse completely: the prefix, a decimal `shard_id` that exists
in the sharding catalog, and a UUID. Anything else under the prefix is logged and left
alone, never rolled back automatically.

---

## Durability Requirements

The protocol assumes that a successful PREPARE and a successful record write are not lost in
a failover. Rule 3 depends on it: if a participant's PREPARE could vanish, its
`COMMIT PREPARED` would return "does not exist", recovery would count it as done, and the
transaction would be split with no error anywhere.

2PC relies on the same durability as every other commit in Multigres:

- The supported durability policies (`AT_LEAST_2`, `MULTI_CELL_AT_LEAST_2`) keep at least one
  synchronous standby with `synchronous_commit = on`.
- Clients cannot lower `synchronous_commit`. It is a restricted setting, blocked through SET,
  ALTER ROLE, ALTER DATABASE, `set_config`, and connection startup parameters.

This design adds the following:

- **The coordinator's writes are never cancelled.**
  - The coordinator pooler runs record writes, `COMMIT PREPARED`, and `ROLLBACK PREPARED` with
    no statement timeout and never cancels them. When it stops waiting, it drops the wait
    without cancelling the backend, which finishes on its own.
  - The coordinator waits for each record write up to a configurable limit, 5 seconds by
    default. Past it, the admin connection is closed, never cancelled, so PostgreSQL still
    finishes the write, and the write's result counts as unknown (rule 5).
- **PREPARE is bounded and may be cancelled.**
  - PREPARE runs with `SET LOCAL synchronous_commit = on` in the same round trip. That also
    covers a function body that lowered `synchronous_commit` at runtime, which the planner
    cannot see. The gateway generates the statement itself and sends it directly to the
    pooler, so the restricted-setting check, which applies only to client statements, does
    not see it.
  - PostgreSQL would wait for a missing standby forever, so the gateway bounds the PREPARE
    phase with its own PREPARE timeout. A PREPARE that times out counts as failed and the
    gateway calls `DecideDtx(ABORT)`.
  - When the request ends, the participant pooler cancels the backend as it does for any
    statement. That is safe for PREPARE because a PREPARE that did not succeed always leads
    to ABORT. A cancel before the prepare record is written rolls the transaction back. A
    cancel during the wait for the standby leaves a prepared transaction that may exist only
    on this primary. `ROLLBACK PREPARED` removes it, or, if a failover lost it, finds it
    missing, which counts as done. Either way the shard ends rolled back.
  - While a multi-shard `COMMIT` is in progress, the gateway does not forward client cancel
    requests to the session's backends, and does not apply the session's statement deadline
    to the PREPARE requests.

Termination is not a problem. On shutdown or demotion PostgreSQL closes the connection. A
PREPARE then counts as failed, and a record write counts as unknown (rule 5).

### Known limitation: a successful commit that the standbys don't have

A successful result does not prove that the standbys have a write. A cancelled wait for the
standby, a crash and restart during that wait, or a lost WARNING all look like success (see
[Background](#background-postgresql-prepare-transaction)). If a failover then promotes a
standby that never received the write, the write is gone. This is a general Multigres issue: an ordinary single-shard
`COMMIT` has the same exposure today. This design does not fix it, and 2PC gets the durability
every Multigres commit gets.

For 2PC the consequence is worse than one lost transaction, because it can split a
transaction across shards:

- A participant's PREPARE is lost after it reported success. Its `COMMIT PREPARED` then
  returns "does not exist", which counts as done (rule 3). That shard's writes are gone while
  the other shards committed.
- The coordinator's COMMITTED record is lost after some participants committed. Recovery
  finds no record and rolls the remaining participants back.

Both need a rare combination: a cancel or a crash during the wait for the standby, followed
by a failover to a standby without the write. The "committed locally" WARNING, where the
pooler sees it, is treated as not done, which narrows the window but does not close it. The
general fix, when Multigres has one, covers 2PC too. Until then, detecting a lost prepare
(see [Future Work](#future-work)) is the way to notice a split.

---

## Failure Modes

The coordinator record is the single source of truth for every outcome. Prepared transactions
outlive connection drops and failovers, so whatever failed, the record's state decides the
result.

The rows follow the protocol in order: `BeginDtx`, PREPARE all, `DecideDtx`, COMMIT PREPARED
all, reply, delete.

| Where it fails                                               | State left behind                                                                        | Recovery                                                                                                                                                                                                                                                                                           |
| ------------------------------------------------------------ | ---------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Gateway, before `BeginDtx`                                   | Open transactions on reserved connections                                                | Reserved connections are released or time out and roll back. No 2PC state exists.                                                                                                                                                                                                                  |
| Gateway, after `BeginDtx`, before `DecideDtx`                | PREPARING record, some or all participants prepared                                      | Coordinator sweeper aborts the record once it is older than the PREPARING threshold, then rolls back every participant.                                                                                                                                                                            |
| Gateway, after `DecideDtx` was sent                          | Coordinator is running the decision                                                      | Coordinator finishes on its own; its work is not tied to the gateway's request. The client sees a lost connection.                                                                                                                                                                                 |
| Coordinator pooler or PostgreSQL, before the insert succeeds | No record, or a PREPARING record with no PREPAREs                                        | `BeginDtx` fails; the gateway rolls back and returns an error. A leftover record is aborted by the sweeper.                                                                                                                                                                                        |
| Any participant during PREPARE, or PREPARE times out         | PREPARING record, some participants prepared, possibly one still waiting for its standby | Gateway calls `DecideDtx(ABORT)`. A rollback that finds the prepared transaction busy is retried until the waiting backend finishes. If the gateway also failed, the sweeper aborts after the threshold. A PREPARE that lands late finds no record and is rolled back by the participant watchdog. |
| Coordinator, compare-and-set to COMMITTED not acknowledged   | PREPARING or COMMITTED, unknown which                                                    | The coordinator stops driving the transaction and replies "outcome unknown" (rule 5). The GID leaves the in-flight set, and the sweeper acts on the record's state.                                                                                                                                |
| After COMMITTED, during COMMIT PREPARED                      | COMMITTED record, some participants still prepared                                       | Coordinator replies "outcome unknown" after its timeout; the gateway returns the lost-connection error. The sweeper commits the remaining participants.                                                                                                                                            |
| Participant PostgreSQL fails over after PREPARE              | Prepared transaction on its new primary                                                  | `COMMIT PREPARED` or `ROLLBACK PREPARED` is retried against the new primary.                                                                                                                                                                                                                       |
| Participant pooler fails before its PREPARE                  | Reserved connection lost, transaction rolled back                                        | PREPARE fails; the gateway aborts and returns an error.                                                                                                                                                                                                                                            |
| Coordinator shard fails over at any point                    | Records replicated to the new primary                                                    | The new primary's pooler sweeps every record on promotion: COMMITTED and ABORTED immediately, PREPARING once past the threshold.                                                                                                                                                                   |

See [Appendix: Failure Mode Detail](#appendix-failure-mode-detail) for the reasoning behind
each row.

---

## Recovery

The gateway performs no recovery. Recovery runs in two places, both in the multipooler.

### Coordinator sweeper

Runs in the pooler on every shard's primary, over that shard's own `multigres.dtx_coordinator`
table.

**When it runs:** on pooler startup, on promotion to primary, and on a timer.

**In-flight set:** the pooler tracks, in memory, every GID for which it is currently running
`DecideDtx`. The sweeper skips those GIDs. A GID leaves the set when the coordinator stops
driving it: when the commit or rollback phase finishes, when the coordinator's commit
timeout expires with participants still outstanding, or when a record write's result is
unknown (rule 5). From then on the sweeper owns it. After a restart or promotion the set is
empty.

**What it does with each record:**

- **COMMITTED:** send `COMMIT PREPARED` to every participant's current primary, retrying with
  backoff without limit, then delete the record. Acts immediately if the GID is not in flight.
- **ABORTED:** send `ROLLBACK PREPARED` to every participant, then delete the record. Acts
  immediately if the GID is not in flight.
- **PREPARING:** act only once the record is older than the PREPARING threshold. Between
  `BeginDtx` and `DecideDtx` the gateway drives the transaction, and the coordinator cannot
  tell whether a `DecideDtx` is still coming, so the threshold applies even right after a
  restart. Once past it: compare-and-set to ABORTED, then roll back every participant, then
  delete the record. If a slow gateway's `DecideDtx(COMMIT)` arrives afterwards, it loses the
  compare-and-set and the client gets a rolled-back error. That outcome is safe.

`COMMIT PREPARED` and `ROLLBACK PREPARED` go to each participant shard's _current_ primary,
found through topology. The coordinator calls `ConcludePrepared(gid, COMMIT|ROLLBACK)` on that
shard's primary pooler, which runs the statement locally over a privileged admin connection
(see [Component Changes](#multipooler-participant)). For the coordinator's own shard it runs
the statement directly. "Prepared transaction does not exist" counts as done. "Prepared
transaction is busy" means a PREPARE that the gateway gave up on is still waiting for its
standby; it is retried with backoff, like an unreachable shard.

### Participant watchdog

Runs in the pooler on every shard's primary. It periodically scans `pg_prepared_xacts` for
GIDs with the `multigres:` prefix older than the watchdog threshold, and for each one calls
`ResolveDtx(gid)` on the coordinator pooler named in the GID. The coordinator answers:

- **COMMITTED:** the watchdog runs `COMMIT PREPARED` locally.
- **ABORTED, or no record:** the watchdog runs `ROLLBACK PREPARED` locally.
- **PREPARING, in flight or younger than the PREPARING threshold:** PENDING; the watchdog
  asks again later.
- **PREPARING, not in flight and older than the threshold:** the coordinator runs the
  compare-and-set to ABORTED itself and answers ABORTED.
- **Coordinator unreachable, or the pooler refuses because it is not the coordinator shard's
  current primary:** the watchdog retries with exponential backoff (capped) and
  never decides on its own. The prepared transaction keeps its locks until the coordinator
  shard is back.

The sweeper already covers every transaction that has a record. The watchdog covers
prepared transactions that have no record (a late PREPARE), and acts as a second path when
the coordinator is slow.

### Thresholds

Both thresholds are configurable. The PREPARING threshold must be longer than the gateway's
PREPARE timeout, so the sweeper never aborts a transaction whose gateway is still waiting on
PREPARE. The watchdog threshold should be at least the PREPARING threshold, so that the
watchdog does not ask about transactions the coordinator would answer PENDING for. Defaults
are to be tuned during implementation.

### Cross-shard deadlock

No cross-shard deadlock detection. If a cross-shard cycle forms, the transactions wait until
their statement timeouts fire. Cycles form while statements are running, before any PREPARE,
so the statement timeout of a waiting statement breaks the cycle: the gateway rolls that
transaction back and its locks are released. The other transaction can then proceed.

The practical effect is that cross-shard deadlocks resolve in `statement_timeout` seconds
rather than immediately. This is acceptable for v1.

---

## Session Restrictions

The following session states are incompatible with the 2PC path. The gateway checks these
conditions before calling `BeginDtx` and rejects the COMMIT with a clear error if any is true:

| Restriction                                    | Reason                                                                                                                                              |
| ---------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| Any shard has an active temp table reservation | PostgreSQL rejects PREPARE TRANSACTION if the transaction operated on temporary objects                                                             |
| Any open WITH HOLD cursor                      | PostgreSQL rejects PREPARE TRANSACTION if the transaction created a WITH HOLD cursor                                                                |
| The transaction ran a `NOTIFY` statement       | PostgreSQL rejects PREPARE TRANSACTION after NOTIFY. The gateway routes NOTIFY to the default shard, so it reaches a backend inside the transaction |

The first two checks are deliberately broader than PostgreSQL's rule, which is about what this
transaction did. The gateway cannot tell whether the transaction touched a temp table or
created the cursor, so in v1 any temp-table reservation or open hold cursor in the session
blocks the 2PC path. Multigres already tracks temp table reservations and hold cursors in
`MultigatewayConnectionState`; the gateway adds a per-transaction flag for NOTIFY.

LISTEN and UNLISTEN are not restricted. The gateway buffers them in its own session state and
applies them itself at COMMIT, so they never reach a backend inside the transaction.

`pg_notify()` called from a function or trigger is invisible to the gateway. It surfaces as a
PREPARE failure on that shard: the gateway aborts the transaction and returns PostgreSQL's
error.

---

## GUC State Handling

Multigateway maintains a virtual session state for every client connection. Because backend
connections are pooled and not owned by any client, multigateway tracks all GUC changes
the client makes and replays the current session GUC state onto each backend before
forwarding a query. This is the same mechanism that makes connection pooling transparent
to applications in the single-shard case.

The same infrastructure handles GUC state in multi-shard transactions.

**During a transaction.** A session-level `SET` is recorded in virtual session state as
"applied in this transaction." When a new shard joins mid-transaction, multigateway flushes
the full current GUC state to that shard's backend before its first query, in the same way
it flushes pending savepoints. This ensures every shard in the transaction sees the same
GUC state as the client intends.

**At COMMIT.** When `DecideDtx(COMMIT)` returns success, multigateway promotes the
in-transaction GUC changes to permanent in the virtual session state. Future queries replay
the updated state to whatever backend they land on.

**At ROLLBACK, or a failed COMMIT.** When the client rolls back, or the 2PC commit returns an
abort error, multigateway reverts the in-transaction GUC changes in virtual session state.

**Outcome unknown.** When the 2PC commit returns "outcome unknown", multigateway reverts the
in-transaction GUC changes, even though the transaction may have committed. This matches what
it does today when a single-shard `COMMIT` loses its backend connection.

In each case the backend's local GUC state may differ momentarily from the virtual session
state. Multigateway's replay before the next query corrects it.

**Backend GUC contamination.** After `PREPARE TRANSACTION`, the backend that did the PREPARE
retains its session-level GUC state. When multipooler returns that backend to the pool, the
next query to arrive via multigateway will have the correct GUC state replayed before
execution. The backend's dirty state is overwritten; it never surfaces to other clients.

`SET LOCAL` works identically to the single-shard case: it reverts at the end of the
transaction block, which in the 2PC path happens at `PREPARE TRANSACTION` time on each
shard. The `SET LOCAL synchronous_commit` that the gateway sends with PREPARE reverts the
same way.

---

## Relationship to Routing

2PC does not depend on table placement or sharded routing. It is triggered at `COMMIT` by
the number of shards with an open transaction, however the statements reached them. With
today's planner every statement goes to the default tablegroup's single shard, so no
transaction reaches two shards and the 2PC path stays dormant until routing can produce one.
Shipping it does not change any current behavior.

Statements that join tables from two tablegroups belong to routing and cross-shard query
planning, not to this design. Autocommit statements that write to more than one shard use 2PC
as soon as routing can produce them (see [Which statements use 2PC](#which-statements-use-2pc)).

### Testing before routing lands

End-to-end tests need real multi-shard transactions before the planner can produce them. The
gateway gets a test routing directive in a SQL comment, for example
`/* mg:tablegroup=orders_tg */`, that sends a statement to that tablegroup's shard. It only
works behind a gateway flag that is off by default, and is rejected when the flag is off.
Once table placement lands, tests move to real routing and the directive is removed. Unit
tests use a fake executor with several shard states and need no flag.

The 2PC path itself can also sit behind a flag while it is new, as a kill switch.

---

## Deployment Requirements

### max_prepared_transactions

PostgreSQL defaults `max_prepared_transactions` to 0. Enabling 2PC requires a non-zero
value and a PostgreSQL restart. `max_connections` is a floor, not a full answer: prepared
transactions outlive their sessions, because the backend returns to the pool at PREPARE, and
orphans pile up while a coordinator shard is unavailable. The value needs headroom above
`max_connections` for those. Standbys must use a
value at least as large as the primary's, or they cannot replay prepared transactions.

Provisioning this setting is tracked separately. Multigres does not set it today, which
already affects single-shard client `PREPARE TRANSACTION`.

### VACUUM and transaction ID wraparound

A prepared transaction holds its transaction XID open. VACUUM cannot advance the oldest
horizon past a prepared transaction's XID. An orphaned prepared transaction can stall
autovacuum across the entire database. In extreme cases PostgreSQL refuses commands that
need a new transaction ID, to prevent XID wraparound.

Mitigations:

1. The participant watchdog and the coordinator sweeper resolve orphans after their
   thresholds. Resolution takes at most the watchdog threshold plus a coordinator failover,
   except in these cases: the coordinator shard cannot elect a primary; the coordinator or a
   participant shard has a primary but no synchronous standby, so the abort compare-and-set,
   `COMMIT PREPARED`, or `ROLLBACK PREPARED` waits indefinitely; a participant's prepared
   transaction stays "busy" because its backend is still waiting for a missing standby; or the
   watchdog's `shard_id` lookup misses its cache while the catalog shard is unavailable.
2. The multipooler exposes a health metric: `max_prepared_xact_age` per shard.
   Alert when this exceeds 10 minutes.
3. Admin tooling (see below) provides a manual resolution path.

---

## v1 Restrictions

To keep the first version tractable, the following are explicitly restricted:

- No temp tables, WITH HOLD cursors, or NOTIFY in multi-shard transactions. See session
  restrictions section.
- Explicit `PREPARE TRANSACTION 'gid'` from the client is not supported while a multi-shard
  transaction is active. The gateway returns an error. Single-shard client 2PC keeps working,
  except for GIDs under the reserved prefix.

These restrictions exist because each involves per-shard state that the coordinator does not
know how to unify, revert, or coordinate across shards. They can be lifted individually in
future iterations.

---

## Alternatives Considered

### Gateway as coordinator

The first draft of this design had the gateway write the coordinator record, run every phase,
and recover on restart by scanning `pg_prepared_xacts` on every shard. Rejected:

- The GID did not identify the owning gateway, so a restarting gateway rolled back PREPARING
  transactions that a healthy gateway was still committing.
- A gateway that timed out on the update to COMMITTED rolled back the other participants,
  although the update may have committed with only its acknowledgement lost.
- A restarting gateway could not start while any shard was unreachable.
- The watchdog had no defined gateway to notify.

Moving the decision and recovery to the coordinator shard's primary pooler ties ownership to
consensus: only the current primary can write the record.

### Coordinator pooler sends PREPARE

The coordinator pooler could send PREPARE to the other participants itself, saving one
gateway round trip. Rejected for v1: it requires a pooler to drive another client's reserved
connection on a different pooler, which needs a new RPC, addressing by pooler instance,
an authorization model for that call, and ordering rules with the gateway's own use of the
connection. Recovery is identical in both designs, so this can be added later if the round
trip matters.

### Reply after committing only the coordinator shard

The first draft replied to the client after `COMMIT PREPARED` on the coordinator shard and
committed the others asynchronously. Rejected: the committing session's next statement could
read old rows on a shard that had not committed yet.

### Not preparing the coordinator shard

The coordinator shard could commit its data and the decision in one local transaction instead
of preparing, removing durable writes from the critical path. Rejected: preparing every
participant keeps them uniform, so every in-flight transaction is visible in
`pg_prepared_xacts` on every shard it touched, which keeps recovery simple.

### Store coordinator records in etcd

Rejected. The data plane should not depend on the control plane. A failure with etcd
unavailable would leave prepared transactions permanently stuck on all shards. Storing the
coordinator record in a PostgreSQL table on the coordinator shard ties coordinator
availability to data availability, which is the right coupling.

### Wait-for graph at gateway for cross-shard deadlock detection

Rejected. Requires continuous polling of `pg_locks` on all shards and cross-shard correlation.
False positives kill healthy transactions. Implementation complexity is high. Statement
timeouts give the same eventual correctness with no detection infrastructure.

### Opt-in 2PC via connection parameter

Rejected. Transparent automatic 2PC is simpler for applications and avoids a class of bugs
where developers forget to set the parameter on cross-shard transactions.

### Use XA transactions

Not applicable. PostgreSQL does not support XA natively. XA is a MySQL/Java-ecosystem
standard. PostgreSQL's `PREPARE TRANSACTION` provides equivalent resource-manager semantics
with better documentation and tooling in the PostgreSQL ecosystem.

---

## Future Work

- **Detecting a lost prepare.** "Prepared transaction does not exist" cannot tell "already
  committed" from "lost". The gateway could read `txid_current()` on each participant before
  `BeginDtx` and pass the xids in that call, so the record stores them from the start. When
  `COMMIT PREPARED` returns "does not exist", the coordinator would check `txid_status(xid)`
  and raise an alert unless it is `committed`.
  This detects a split; it does not prevent or repair one. Deferred past v1.
- **Dropping the PREPARING write.** Because a missing record already means "roll back", the
  coordinator could insert only the decision (COMMITTED or ABORTED, with the primary key
  arbitrating between them). This removes one durable write from the critical path, at the
  cost of the sweeper losing the participant list for abandoned transactions.
- **Coordinator pooler sends PREPARE**, as above.
- **DML-only participant tracking.**

---

## Open Questions

1. **Read isolation (explicitly deferred).** Serializable cross-shard reads require a
   global snapshot point. This is a separate design.

2. **Multi-shard schema changes.** DDL (`CREATE TABLE`, `ALTER TABLE`) inside a multi-shard
   transaction is not addressed. DDL locking semantics are different from DML, and
   PREPARE TRANSACTION does not work for all DDL scenarios.

---

## Appendix: Failure Mode Detail

### Key property: prepared transactions outlive connection drops

Once `PREPARE TRANSACTION` is flushed to WAL and acknowledged by the synchronous standby, the
prepared transaction stays in `pg_prepared_xacts` through any number of pooler restarts,
connection resets, and failovers. Only `COMMIT PREPARED` or `ROLLBACK PREPARED` removes it.
Ordinary (non-prepared) transactions roll back on connection drop as usual. This property is
what makes 2PC recoverable.

### Gateway fails before BeginDtx

No record and no prepared transactions exist. The reserved connections are released, or time
out, and their transactions roll back. Nothing to recover.

### Gateway fails between BeginDtx and DecideDtx

The record is PREPARING, and any subset of participants may be prepared. Nobody is driving
the transaction. Once the record is older than the PREPARING threshold, the coordinator
sweeper (or a `ResolveDtx` call from a participant watchdog) runs the compare-and-set to
ABORTED, rolls back every participant, and deletes the record. Participants that never
prepared answer "does not exist", which counts as done.

The compare-and-set makes this safe even if the gateway was only slow, not dead: its
`DecideDtx(COMMIT)` then changes no row, and the client gets a rolled-back error.

### Gateway fails after sending DecideDtx

The coordinator pooler runs the decision on its own context, not the incoming request's, so
the gateway's failure does not interrupt it. The transaction commits (or aborts) normally.
The client sees a lost connection and does not learn the outcome, which is the same as
losing the connection after `COMMIT` on a single PostgreSQL.

### Coordinator fails during BeginDtx

If the insert did not return success, `BeginDtx` returns an error and the gateway rolls back. A
record that was committed anyway has no prepared transactions behind it; the sweeper aborts
it after the threshold and deletes it.

### A participant fails during PREPARE

The gateway sees the error and calls `DecideDtx(ABORT)`. If the participant's PREPARE was
flushed before the failure, the prepared transaction is on that shard (or its new primary)
and `ROLLBACK PREPARED` removes it. If the record has already been deleted when a late
PREPARE lands, the participant watchdog finds a prepared transaction with no record and rolls
it back.

### Compare-and-set to COMMITTED not acknowledged

The coordinator does not know whether the decision was written. Following rule 5, it stops
driving the transaction, removes the GID from its in-flight set, and replies "outcome
unknown"; the gateway returns the lost-connection error. It does not re-read the record or
retry the compare-and-set itself. The sweeper picks the record up: COMMITTED and ABORTED
records immediately, a record still PREPARING once past the threshold. If the coordinator
shard failed over, the new primary's sweeper does the same with the replicated record.

### A participant does not answer COMMIT PREPARED

The decision is COMMITTED. The coordinator retries until its commit timeout,
then replies "outcome unknown"; the gateway returns the lost-connection error. The sweeper
keeps sending `COMMIT PREPARED` to that shard's current primary with backoff, without limit,
until it is acknowledged, and only then deletes the record. A participant failover does not
change this: the prepared transaction was replicated, so the new primary has it.

### Coordinator shard fails over

All records are replicated. The new primary's pooler starts with an empty in-flight set and
sweeps every record: COMMITTED and ABORTED immediately, PREPARING after the threshold.
The demoted pooler can no longer write the table, so it cannot win any compare-and-set.

---

## Admin Tooling

New subcommand on the `multigres` CLI:

```bash
# List all in-flight or stuck prepared transactions across all shards
multigres 2pc list [--cluster <cluster>] [--older-than <duration>]

# Show the coordinator record and per-shard prepared state for a GID
multigres 2pc show --gid <gid>

# Manually resolve a stuck prepared transaction
multigres 2pc resolve --gid <gid> --action commit|rollback
```

`multigres 2pc resolve` goes through the coordinator record when it exists: it applies the
same compare-and-set from PREPARING as the protocol, and refuses if the record already holds
the opposite decision. It then drives every participant listed in the record. If no record
exists, it can only roll back: it scans `pg_prepared_xacts` on every shard for the GID and
sends `ROLLBACK PREPARED`, because a missing record means the transaction was never
committed.

---

## Component Changes

### multigateway: handler and engine

- Detect a multi-shard transaction at COMMIT time (more than one `ShardStates` entry with an
  open transaction) and run the commit protocol above. Keep the single-shard path unchanged.
- Record the coordinator shard in its own field when the first reservation of a transaction
  is made; clear it at COMMIT or ROLLBACK.
- Run the session restriction checks before `BeginDtx`.
- Send PREPARE with `SET LOCAL synchronous_commit = on`. A PREPARE that returns an error
  counts as failed.
- Hold back client cancel requests during a multi-shard COMMIT, and do not apply the session's
  statement deadline to PREPARE.
- Bound the PREPARE phase with a configurable PREPARE timeout; a PREPARE that times out
  counts as failed.
- Map the coordinator shard's `ShardRef` to its catalog `shard_id` for the GID, through a
  cache that never expires. Pass the participants to `BeginDtx` as `ShardRef`s.
- Track whether the transaction ran a `NOTIFY` statement.
- Wrap multi-shard autocommit statements as implicit transactions unless the planner can
  prove them read-only (a plain SELECT with no volatile function calls).
- Support `COMMIT AND CHAIN` across shards: 2PC, then a lazy chained BEGIN.
- Reject client `PREPARE TRANSACTION`, `COMMIT PREPARED`, and `ROLLBACK PREPARED` whose GID
  starts with `multigres:`.
- Test routing directive behind a flag that is off by default.

### multipooler: coordinator

- New RPCs: `BeginDtx(gid, participants)`, `DecideDtx(gid, COMMIT|ABORT)`, `ResolveDtx(gid)`.
- Create `multigres.dtx_coordinator`.
- Refuse `BeginDtx`, `DecideDtx`, and `ResolveDtx` unless the pooler is its shard's current
  primary and the GID's `shard_id` is its own shard (rule 4).
- Run `DecideDtx` on its own context, detached from the incoming request, with an in-memory
  in-flight set of GIDs.
- Run record writes, `COMMIT PREPARED`, and `ROLLBACK PREPARED` without statement timeouts and
  never cancel them. Count a record write as done only when it returns success (rule 5).
- Coordinator sweeper: on startup, on promotion, and on a timer.

### multipooler: participant

- New RPC: `ConcludePrepared(gid, COMMIT|ROLLBACK)`, called by a coordinator pooler. It runs
  `COMMIT PREPARED` or `ROLLBACK PREPARED` on a privileged admin connection, with no statement
  timeout, and never cancels it, including when the caller gives up. It returns success for
  a concluded transaction and for "prepared transaction does not exist". The "committed
  locally" WARNING returns an error, so the coordinator retries.
- Return an error for a PREPARE whose result carries the "committed locally" WARNING, so the
  gateway counts it as failed. It accepts only GIDs that parse completely under the `multigres:`
  prefix, and only on a primary.
- Treat "prepared transaction is busy" as not done, in `ConcludePrepared` and in the
  watchdog, and retry.

### multipooler: participant watchdog

- Periodic scan of `pg_prepared_xacts` for `multigres:` GIDs older than the watchdog
  threshold, resolved through `ResolveDtx` on the coordinator.
- Act only on GIDs that parse completely.
- Expose `max_prepared_xact_age` as a health metric.

### go/common: pooler client

- Add `ConcludePrepared` (and later `ResolveDtx`) to the pooler-to-pooler client in
  `go/common/rpcclient`, which already keeps one cached connection per pooler for the
  consensus and manager services. The query service is served on the same gRPC port.
- Topology lookup of a shard's current primary pooler, for `ConcludePrepared` and
  `ResolveDtx`.
- Resolve a catalog `shard_id` to its shard through a per-pooler cache that never expires,
  reading the sharding catalog only on a miss. Used by the participant watchdog to find the
  coordinator named in a GID.
- Each pooler learns its own shard's catalog `shard_id`, which the rule 4 check needs. Today
  a pooler record carries only `tablegroup_id`, which is zero for the default tablegroup.

### pgctld

- Provision `max_prepared_transactions` on the primary and all standbys (tracked separately).

### multigres CLI

- Add `2pc` subcommand with `list`, `show`, and `resolve`.
