# Failover Buffering

## Overview

During planned PRIMARY failovers, there is a window where the old
primary has stopped serving but the new primary hasn't started yet.
Without buffering, every in-flight and new query during this window
fails with an error visible to the application.

Failover buffering holds PRIMARY queries in the gateway during this
window and retries them once a new primary is available, achieving
zero application-visible errors during planned failovers.

Key capabilities:

- **Zero-downtime planned failovers**: queries are transparently
  held and retried — applications see no errors
- **Global FIFO eviction**: when the buffer is full, the oldest
  request globally is evicted (not per-shard), ensuring fair resource
  usage across shards
- **Per-shard independence**: each shard has its own state machine so
  failovers on different shards don't interfere with each other
- **Health-stream-driven**: buffering stops when the streaming health
  check from the new primary reports SERVING

## Background

Multigres uses a multigateway → multipooler → PostgreSQL architecture.
When the orchestrator demotes a primary (e.g., during a planned
failover), the multipooler transitions to `NOT_SERVING` and starts
returning `MTF01` ("planned failover in progress") errors. The
gateway uses these errors to trigger buffering.

Buffering stops when the gateway's streaming health check from the
new primary reports it as serving. This is a direct signal from the
pooler itself — no topology propagation delay.

## Architecture

```text
                         Client
                           │
                           ▼
┌──────────────────────────────────────────────────────────┐
│                     Multigateway                         │
│                                                          │
│  PoolerGateway.withBuffering()                           │
│  ┌────────────────────────────────────────────────────┐  │
│  │ 1. Proactive: WaitIfAlreadyBuffering()             │  │
│  │    (skip round-trip if shard is already failing)    │  │
│  │                                                    │  │
│  │ 2. GetConnection → Execute query                   │  │
│  │                                                    │  │
│  │ 3. Reactive: classifyError()                       │  │
│  │    no-primary, MTF01, safe 25006/0A000             │  │
│  │    → WaitForFailoverEnd()                          │  │
│  │    (buffer and wait for new primary)               │  │
│  └────────────────────────────────────────────────────┘  │
│                                                          │
│  Buffer (global FIFO queue + per-shard state machines)   │
│  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐        │
│  │ shard 0     │ │ shard 1     │ │ shard 2     │        │
│  │ IDLE →      │ │ BUFFERING → │ │ IDLE        │        │
│  │ BUFFERING → │ │ DRAINING →  │ │             │        │
│  │ DRAINING →  │ │ IDLE        │ │             │        │
│  │ IDLE        │ │             │ │             │        │
│  └─────────────┘ └─────────────┘ └─────────────┘        │
│                                                          │
│  LoadBalancer                                            │
│  ┌────────────────────────────────────────────────────┐  │
│  │ onPoolerHealthUpdate()                             │  │
│  │   new primary detected → OnLeaderServing()         │  │
│  │   → buffer.StopBuffering(shard)                    │  │
│  └────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────┘
                           │ gRPC
                           ▼
              ┌───────────────────────┐
              │ Multipooler           │
              │                       │
              │ StartRequest()        │
              │ → MTF01 if NOT_SERVING│
              │ → MTF01 if draining   │
              │ → MTF01 if not the    │
              │   routing primary     │
              │                       │
              │ StreamPoolerHealth()  │
              │ → ServingStatus       │
              │ → RoutingState        │
              └───────────────────────┘
```

## Design

### Error Classification

The gateway's `classifyError` determines whether an error should
trigger buffering. Only leader-routed queries are buffered:

| Error                              | Source                             | Meaning                                                                        |
| ---------------------------------- | ---------------------------------- | ------------------------------------------------------------------------------ |
| no writable primary                | gateway routing                    | No leader is currently available                                               |
| `MTF01`                            | multipooler `StartRequest()`       | Pooler is not serving, is draining, or is not the writable routing primary     |
| internal pre-execution unavailable | multipooler connection acquisition | PostgreSQL was unavailable before query execution or reservation state changed |
| `25006`                            | PostgreSQL                         | Replay-safe request hit a primary that has already been demoted                |
| exact recovery `0A000`             | PostgreSQL                         | A deferred `BEGIN READ WRITE` reached a standby before its first statement     |

`MTF02` (a fenced target) and `MTF03` (a stale plan), below, are
deliberately absent: they are never buffered.

`25006` and recovery `0A000` are replay-safe only for a single autocommit
query or for the first statement of a deferred explicit transaction that was
not declared `READ ONLY`. Other occurrences pass through to the application.
The pre-execution marker is safe by construction: the multipooler emits it only
before the request can change backend state. It remains internal across gRPC;
clients receive the original PostgreSQL diagnostic, or `57P03` when the cause
was a transport failure.

### Buffering Loop

`PoolerGateway.withBuffering()` wraps every query execution in a
retry loop (capped at `MaxBufferingRetries`):

1. **Proactive check**: call `WaitIfAlreadyBuffering()` — if the
   shard is already known to be failing over, wait before sending
   any query (avoids a wasted round-trip). Single autocommit queries
   skip this step: a pooler draining for a planned failover still
   serves them in its first drain stage (see
   [Graceful Drain](./graceful_drain_design.md)), so they are sent
   and buffered only reactively if they bounce
2. **Get connection**: `loadBalancer.getConnection(target)`
3. **Execute**: run the query on the connection
4. **Classify error**: for a buffer-worthy availability error, call
   `WaitForFailoverEnd()` and retry

### Per-Shard State Machine

Each shard has an independent state machine:

```text
IDLE ──────────► BUFFERING ──────────► DRAINING ──────────► IDLE
     first retryable      StopBuffering()       all entries
     error arrives        (health stream        retried
                           detects new primary)
```

- **IDLE**: no failover in progress. Requests pass through normally.
- **BUFFERING**: failover detected. New requests are queued in the
  global FIFO. A timing guard (`MinTimeBetweenFailovers`) prevents
  rapid re-entry.
- **DRAINING**: a primary has been observed. Buffered entries are extracted
  and retried with configurable concurrency (`DrainConcurrency`). A subsequent
  failure is a new incident and remains subject to `MinTimeBetweenFailovers`.

### Global FIFO Queue

All shards share a single FIFO queue backed by a weighted semaphore
for capacity management. When the buffer is full:

1. The oldest entry globally is evicted (receives `MTB01`)
2. Its semaphore slot is transferred to the new entry

This design ensures fair resource usage: a shard with many buffered
requests doesn't starve other shards of buffer capacity.

### Stopping Buffering via Streaming Health Checks

Each `PoolerConnection` in the gateway maintains a streaming health
check (`StreamPoolerHealth` RPC) to the multipooler it connects to.
When the shard's elected routing primary self-reports `PRIMARY` and
`SERVING` on its health stream, the load balancer invokes the drain callback
(`OnLeaderServing`), which calls `buffer.StopBuffering()` for that shard. Topology-only updates do not
trigger drains because their corresponding health snapshot may still be stale.

This approach has several advantages:

- **Direct signal**: the health stream comes from the pooler itself,
  not via etcd propagation
- **Lower latency**: no topology watch delay
- **Consistent**: the same mechanism that determines query routing
  (the health-fed routing-primary set, see
  [Load Balancing](./load_balancing.md)) also stops buffering

### Eviction and Safety Rails

Several mechanisms prevent unbounded buffering:

| Mechanism             | Error        | Trigger                                                   |
| --------------------- | ------------ | --------------------------------------------------------- |
| Buffer full           | `MTB01`      | Global queue at capacity — oldest entry evicted           |
| Per-request window    | `MTB02`      | Individual request buffered longer than `Window`          |
| Max failover duration | retry result | Entire shard force-drained after `MaxFailoverDuration`    |
| Gateway shutdown      | `MTB03`      | Gateway is shutting down — all entries evicted            |
| Timing guard          | (no buffer)  | `MinTimeBetweenFailovers` not elapsed since last failover |

### Fenced Targets (`MTF02`)

While an operation moves a target's data, its poolers can be fenced: they
refuse new application work so that two placements of the same data never take
writes at once. A primary pooler refuses fenced work with `MTF02` before
running any of it, once it has read the fence from the catalog (see
[how poolers enforce fences](../sharding/admission_fences.md#how-poolers-enforce-fences)).
It stays `SERVING` while fenced, so nothing in the health stream changes and
the failover buffer is not involved. A pooler also refuses with `MTF02` until
it has read its fences, after it starts and each time it becomes primary, so a
failover's buffered statements can meet a new primary that has not read them
yet; they are retried like any other fenced statement, below.

A fenced shard never gets a new leader, so `MTF02` does not go through the
failover buffer. Lifting a fence can change the statement's plan, not only
its targets. So the executor retries a fenced statement in every mode:

1. Wait until the sharding catalog cache's snapshot no longer has an admission
   fence on the target that refused it, on its shard or its whole tablegroup,
   or until its `plan_epoch` is past the one the refused call claimed
   (`shardingcatalogcache.Cache.WaitForUnfenced`). The newer `plan_epoch`
   ends the wait while the target stays fenced, because the statement planned
   again may go to another target: where an operation moved rows from stays
   fenced until its cleanup. A call that claimed no `plan_epoch` waits for
   the fence to lift only. The wait always triggers a fetch but doesn't wait
   for it: a gateway whose snapshot predates the fence retries against the
   refusing pooler, with the backoff, until the fetch installs a snapshot
   that shows the fence, and then waits.
2. Plan the statement again, on the newest snapshot.
3. Run it again: the first retry at once, each later one after a backoff that
   starts at 10ms and doubles up to 250ms.

The snapshot can show a fence lifted while the pooler still refuses: the
pooler has not read its fences since it started, or has not been refreshed
since the unfence. The backoff waits for it to catch up rather than for a
catalog change, which may never come. The plan of a newer `plan_epoch` can
also send the statement to the fenced target again; that retry is refused,
and its wait is for the fence to lift or for a `plan_epoch` past that one.

Inside an explicit transaction, the gateway sends a Parse to the backend at
once, as PostgreSQL does. A Parse refused as fenced is retried under the same
rule as an Execute: only while the session holds no reserved connection, so
the Parse is what opens the transaction on a pooler and, refused at admission,
ran nowhere.

A statement is not run again when the session is in a transaction, explicit or
implicit (a multi-statement query), that has already reached a pooler (it holds
a reserved connection), when it is in an extended-protocol pipeline before its
Sync, when an earlier step of its plan already ran on a pooler (for example
the resolve query of a dynamic `set_config`), or when output has already
reached the client. The client then gets the `MTF02`, which tells
it to retry.

The waits of one statement share one `--buffer-window`, whether or not
`--buffer-enabled` is set, and that is the only bound. When the window runs
out, the statement fails with the last `MTF02`. A single
pooler (minigres) has nothing to fence, so its gateway never retries. Work on
an existing reserved connection is never fenced, since the pooler always admits
it.
`mg.executor.fence.wait.duration` records each fenced statement's wait and its
outcome.

### Stale Plans (`MTF03`)

A change to a plan-time input in the sharding catalog invalidates plans: a
shard key changing in place, a table moving between tablegroups, or reads
switching to another location. Every such change advances the catalog's
`plan_epoch`. A
plan records the `plan_epoch` of the database's catalog snapshot installed when
planning began, and every pooler call it makes carries it in
`Target.plan_epoch`. A pooler learns the `plan_epoch` from the snapshots its
catalog reads apply, and refuses a new request whose `plan_epoch` is lower with
`MTF03`, before running any of it, on a primary and a replica alike. The
error's message names the pooler's `plan_epoch` for operators; the gateway
reads only its code. A catalog's `plan_epoch` starts at 1, so a request whose
`plan_epoch` is 0 claims none and is never refused: nothing was planned, the
gateway has no snapshot for the database, or the gateway predates the field.
Nor is work on an existing reserved connection.

The `plan_epoch` check keeps stale plans out; it does not stop writes. Poolers
learn a new `plan_epoch` at different moments, so while they catch up, a
gateway with the old `plan_epoch` can still write to the old location and one
with the new `plan_epoch` to the new. A change that moves where rows are
written, such as MoveTables between serving tablegroups, also fences the old
location: the fence stops its writes at a known position, so the new location
catches up before it takes writes, and its drain ends every reserved connection
there. So no reserved connection spans such a change, which is why the check
can exempt them. A change that moves no writes needs only the `plan_epoch`:
an old plan for it is wrong, but writes nothing to the wrong place.

| Change                                                     | Fence | `plan_epoch`                    |
| ---------------------------------------------------------- | ----- | ------------------------------- |
| Split, merge, whole-tablegroup move, revert                | Yes   | No                              |
| MoveTables between serving tablegroups                     | Yes   | Yes                             |
| Shard key changing in place, with no data movement         | No    | Yes                             |
| Reads switching to another location                        | No    | Yes                             |
| Catalog-only change (create or drop a table, a tablegroup) | No    | If it changes a plan-time input |

A split, merge or whole-tablegroup move needs no `plan_epoch`, since plans name
tablegroups and shards are resolved when the plan runs, and the source stays
fenced until cleanup.

The executor retries `MTF03` exactly as it retries `MTF02`, under the same
rules and sharing the same window and backoff, except for what it waits on:
until the cache has installed a snapshot whose `plan_epoch` is past the one
the refused request claimed (`shardingcatalogcache.Cache.WaitForPlanEpoch`,
which triggers a fetch at once, and returns at once when the installed
snapshot is already past it). A pooler refuses only a claim lower than its own
`plan_epoch`, so that is enough: a snapshot that catches up only part of the
way is refused again, and the next wait is for one past it. The statement is then planned again, under the new
`plan_epoch`. The executor reads the sharding catalog through the schema
catalog cache (`schemacache.Cache`), which owns the sharding catalog cache:
a plan records the `plan_epoch` of the database's `DatabaseSchema`, the
snapshot the plan was built from. When a snapshot with another `plan_epoch`
becomes the database's `DatabaseSchema`, the schema catalog cache invalidates
the whole plan cache (`OnPlanEpochChange`, `Executor.InvalidatePlanCache`)
before the waiting statements return, so the retry finds no plan of the older
`plan_epoch`. A plan built while the snapshot was installed never enters the
cache after the invalidation: the executor reads the plan cache's epoch and
then the `plan_epoch` before planning, and the cache drops a plan read under
an older cache epoch.

## Configuration

| Flag                                  | Default | Description                                                                                                                                           |
| ------------------------------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--buffer-enabled`                    | `false` | Enable failover buffering                                                                                                                             |
| `--buffer-window`                     | `10s`   | Max time a single request stays buffered, or waits for routing past a fence (`MTF02`) or a newer `plan_epoch` (`MTF03`), even with buffering disabled |
| `--buffer-size`                       | `1000`  | Max total buffered requests (global across all shards)                                                                                                |
| `--buffer-max-failover-duration`      | `20s`   | Force-stop buffering if failover exceeds this                                                                                                         |
| `--buffer-min-time-between-failovers` | `1m`    | Min gap between failovers per shard                                                                                                                   |
| `--buffer-drain-concurrency`          | `1`     | Parallel retries during drain phase                                                                                                                   |

## Testing

- **`buffer/buffer_test.go`**: unit tests for buffering lifecycle,
  global eviction, window timeout, max failover duration, timing
  guard, multi-shard independence, and retry completion signaling
- **`poolergateway/pooler_gateway_test.go`**: unit tests for
  `classifyError` and `withBuffering` retry loop
- **`test/endtoend/queryserving/buffer_test.go`**: end-to-end
  integration test that runs continuous writes through a
  multigateway, triggers a planned failover, and asserts zero
  failed writes
