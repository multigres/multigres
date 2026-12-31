# Multigres Migrator: table-migration coordinator via logical replication

> **Name.** This feature is the **Multigres Migrator**. There is no separate binary, process, or topo type: it is a
> gRPC service (`Migrator`, `proto/migratorservice.proto`) registered directly on multipooler's existing gRPC server
> (`grpcmigrationservice.RegisterMigrationServices`) and driven by the migration coordinator package
> (`go/services/multipooler/internal/migration`) that runs inside the shard's current primary multipooler.

## Overview

Multigres needs a first-class tool to **move tables from one shard to another**, and to **onboard an on-prem Postgres
database into a multigres cluster** with minimal setup for the on-prem operator. Today none of this exists: the codebase
has physical-replication/consensus primitives and a gateway-side logical-replication tunnel, but no
publication/subscription-driven table-migration mechanism and no migration workflow object.

This document describes _Multigres Migrator_: a shard-scoped coordinator, running inside each shard's multipooler
process, that drives a single logical-replication stream per migration. It connects to the source using a plain DSN,
so it can connect to any Postgres source reachable by a standard connection string.

Multiadmin is a thin front door. It forwards the operator's commands to the migration RPCs on the current primary
multipooler of the database's catalog shard, where the database's connections and migrations live. The workflow runs through catch-up and a symmetric direction switch (a
data-consistency barrier plus a reverse stream that flips whichever direction is active, so re-running it is the
undo).

## Background

Multigres Migrator builds on stock [Postgres logical
replication](https://www.postgresql.org/docs/current/logical-replication.html) rather than an owned change-capture/apply-loop
component. The rest of this document covers how the feature actually works: the prototype that validated the approach, the
Postgres behaviors the design accounts for, and why replication slots — not the control plane — hold the replication state.

### Prototype

The prototype validated the single-stream happy path end-to-end:

1. copy schema (`pg_dump --schema-only`)
2. create publication
3. create subscription (initial `COPY` plus stream)
4. wait for catch-up
5. quiesce plus advance sequences plus flip direction
6. teardown

The run was validated with a no-data-loss demonstration under concurrent insert/update/delete load, verified by
full-table identity (row count plus content checksum) between source and target.

### Postgres behaviors the design accounts for

These are behaviors of Postgres logical replication that the coordinator works with internally — implementation
concerns, not settings the operator configures or requirements the migrated application must meet:

- **Autocommit is used for the control**: `CREATE`/`DROP SUBSCRIPTION` cannot run inside a transaction block. Since this
  is for the administrative connection, it does not affect the application.
- **DDL is not replicated**: the target schema must exist before subscribing. The schema is copied as part of the
  initialization using `pg_dump --schema-only`.
- **Sequences are not replicated**: after a switch the new-source identity counters are still at their start value, so
  it is necessary to call `setval` past the max before that side takes writes.
- **Subscription `CONNECTION` is target-evaluated**: the conninfo must be usable by the target's Postgres to reach the
  source, and it must remain valid across a source-primary failover.
- **A switch needs a quiesce plus lag-zero barrier** so both sides are byte-identical at a known LSN, which makes the
  reverse subscription safe with `copy_data=false`.

### Replication slots

A migration hinges on a **logical replication slot** on the source, so it is worth being precise about what a slot is
and why its state cannot be checkpointed anywhere except the Postgres server that owns it.

A logical replication slot is a small piece of durable server state that maintains two invariants against that specific
Postgres instance:

- **`restart_lsn`** — the oldest WAL the slot might still need. As long as the slot exists, the server **must not
  recycle WAL** at or after `restart_lsn`. This is what guarantees the change stream can resume without gaps.
- **`catalog_xmin`** — the oldest transaction id whose catalog rows must be retained. As long as the slot exists,
  **`VACUUM` must not remove catalog tuples** newer than `catalog_xmin`, because logical decoding needs the historical
  catalog to interpret WAL records (which column types/names were in effect at the time). This is what guarantees WAL
  from `restart_lsn` onward is still _decodable_.

Both values are established when the slot is created and both only ever move **forward** as the consumer confirms
progress. A slot is therefore a live reservation over the retained WAL and a held-back catalog horizon that exist only
inside one Postgres instance.

In contrast to MySQL, there are restrictions on what you can do with a slot:

- You can create a slot using `pg_create_logical_replication_slot()` or over the walsender protocol. The walsender form
  can additionally export a snapshot aligned exactly to the consistent point of a slot. Creation has **no LSN or xmin
  parameter**: you get the consistent point the server computes, never one you choose.
- You can advance a slot **forward only** using `pg_replication_slot_advance()` to skip changes you don't need. It
  **cannot move backward**.
- You can inspect the state of slots using `pg_replication_slots` and `pg_stat_replication_slots` views, but you cannot
  change the values of any slots.
- You can consume or peek at the contents of a slot using `pg_logical_slot_get_changes` or
  `pg_logical_slot_peek_changes` functions. You can also start streaming changes through the walsender protocol.
- You can copy a slot using `pg_copy_logical_replication_slot()`, which duplicates an existing slot position, but only
  within the same instance.
- You can drop a slot using `pg_drop_replication_slot()`, which releases the retained WAL and the catalog-xmin hold.
- You can also set up slots to be synchronized with the standbys by setting the `failover` option; the slot-sync worker
  then mirrors the slot to the physical standbys, letting it survive a promotion.

In particular, there are a few things that you cannot do:

- There is no API to construct a slot at a chosen position. You have to create the slot before any activity that you
  need to replicate.
- There is no API to read the internal state of a slot, persist it elsewhere, and later recreate the slot at that state.
  (But you can copy a slot locally.)
- `pg_replication_slot_advance` is **forward-only**, so you cannot create-then-rewind to a saved position either.

There is a good reason for this. The values in `pg_replication_slots` are not the actual state; they are just _pointers
into_ a state that exists only on the owning server, which is simultaneously retaining the WAL from `restart_lsn` and
holding back `VACUUM` at `catalog_xmin` so the events in the WAL remain decodable. If you copied those values into topo,
a control-plane database, or a file, that copy would be inert: dropping the slot releases the reservation, so by the
time you tried to use the copy the server may have recycled the WAL and vacuumed away the catalog rows the values point
at — and there is no API that accepts those values to reconstruct a slot in any case (creation always starts a fresh
consistent point). The reservation and the thing reserved are inseparable, and both live inside one Postgres instance
and its physical replicas.

As a consequence, and in contrast to VReplication, the Multigres Migrator never stashes slot positions in the control
plane and reinstates them. Source-shard failover safety rests entirely on Postgres features and a lost or dropped slot
means re-establishing the stream from scratch. This is why the design leans on failover slots plus the quiesce+lag-zero
barrier, and never on saving and restoring slot state.

## Design decisions

1. **Multigres Migrator runs inside the multipooler**, not as its own service or Deployment (see _[Component
   summary](#component-summary-implementation)_). The coordinator runs on the primary multipooler of the target shard.
   Its state is persisted in the target's Postgres, so a primary failover inside the shard does not strand a migration:
   the new primary's coordinator picks it up.
2. **Multigres Migrator drives the target through that primary multipooler's migration RPCs.** Callers reach it through
   multiadmin, which routes each call to the database's catalog shard and finds that shard's current leader pooler
   from topology (`findPoolerForMigration`), or through the gateway's SQL statements. It reuses multipooler's connection management, replication-connection primitive, and
   leader-election signals rather than pinning to a backend.
3. **The source is always reached by a DSN, stored in a separate, named Connection.** A `Connection`
   (`multigres.connections` on the catalog shard — created with `CREATE CONNECTION <name> ...` over gateway SQL, or
   `CreateConnectionRequest` over gRPC) holds the source DSN, and a foreign tablegroup
   (`CREATE FOREIGN TABLEGROUP <name> CONNECTION <connection>`) wraps it. A migration names that tablegroup
   (`FROM <name>` / `source_tablegroup`/`--from`) rather than supplying source details itself, takes the tablegroup's
   registered tables, and reads its DSN from the connection that serves it (reported back as `connection_name`).
   Connections are immutable, and a migration's connection is fixed when it is created. For a **multigres-shard source**
   the stored DSN targets that shard's **gateway**, which routes to the current source primary and re-pins across a
   source-primary failover; for an **on-prem/standalone Postgres** (no shard/pooler) the DSN connects directly (incl.
   TLS) — the "logical replication between non-multinode instances" path. Either way the coordinator never resolves or
   re-points the source primary itself, so a source failover needs no `ALTER SUBSCRIPTION ... CONNECTION`. The
   connection records an `owner_role` (the gateway SQL-authenticated role that created it). On the gateway's SQL path,
   only a role that has the owner's privileges (`pg_has_role(..., 'USAGE')`) may use the connection in a migration.
   `SHOW CONNECTION[S]`, `DROP CONNECTION` and `multigres.stat_migration` do not check ownership yet. The gRPC path
   carries no SQL role and is not checked.
4. **multiadmin is a thin user-facing front door** that forwards operator operations to the Multigres Migrator on
   the database's catalog shard; it holds no workflow state and runs no phase engine. A migration's target is that
   catalog shard today, so it is the same pooler that runs the migration.
5. **Scope = stream + observe + a symmetric direction switch that gates application work**: quiesce → drain-to-lag-zero → journal
   handoff LSNs → `setval` sequences on the new source → tear down the current path → establish the reverse path
   (`copy_data=false`) → lift or raise the target's fence. One operator verb, `set-migration-direction` (EXPORT = go live, IMPORT = roll
   back), drives the one symmetric flip, so "undo" is just calling it again with the other direction. The target does
   not serve client queries until the switch to EXPORT (see _[The import fence](#the-import-fence)_). `pause`/`resume` and
   failure-resume are deferred (Roadmap).
6. **`copy_data` is optional** at subscription setup — create a subscription without the initial copy so data can be
   seeded by other means. Shipped with documentation on how to use it.
7. **The source connection supports TLS/encryption** (`sslmode` up to `verify-full`, `sslrootcert`, `sslnegotiation`).
   Other than `sslrootcert`, parameters that make the dialing side read a local file are refused, client certificates
   and keys included (see `backingconn/params.go`).
8. **Publication creation is unconditional today**: Multigres Migrator always creates the source publication itself;
   there is no option yet to skip it for a pre-created one.
9. **Migration validation checks replica identity** at create/start time: reject tables with no usable replica identity
   for `UPDATE`/`DELETE`; warn when a table uses `REPLICA IDENTITY FULL` (works, but expensive). Selection is
   whole-table/whole-schema only today (see _[Options](#options-for-create-migration)_ and _Roadmap_); once row/column
   filtering ships, the same validation will need to extend to checking that every filter column is covered by the
   replica identity, since a publication replicating `UPDATE`/`DELETE` can only filter on replica-identity columns.
10. Excludes gateway **query/traffic routing** and **VDiff** — both shipped with documentation describing what they
    require and the manual options today.

## Migration lifecycle

Single state machine. The migration record lives in a `multigres.migration` row on the target Postgres itself
(`go/services/multipooler/internal/migration/store.go`), reconciled by the migration coordinator running inside the
shard's current primary multipooler. It tracks an `active_direction` (which side is currently the publisher); one RPC,
`SetMigrationDirection(ref, direction)`, sets it. **Whether the target takes application work follows `active_direction`:
while IMPORT (Multigres is the subscriber being populated) an admission fence keeps application work out; switching to
EXPORT is what lifts it** (see _[The import fence](#the-import-fence)_). "Source-side work" below is the
source-side SQL — executed over a DSN to the source shard's gateway (multigres source) or directly to the server
(non-multigres source).

The workflow at a glance, with each state's serving status annotated (`IMPORTING` and `EXPORTING` are the steady-state
streaming phase in the IMPORT and EXPORT directions):

```mermaid
stateDiagram-v2
    state "Migration: CREATED<br/>Target: fenced" as Created
    state "Migration: VALIDATING<br/>Target: fenced" as Validating
    state "Migration: SCHEMA_COPY<br/>Target: fenced" as SchemaCopy
    state "Migration: CREATE_PUBLICATION<br/>Target: fenced" as CreatePublication
    state "Migration: COPYING<br/>Target: fenced" as Copying
    state "Migration: IMPORTING<br/>Target: fenced" as Importing
    state "Migration: EXPORTING<br/>Target: not fenced" as Exporting
    state "Migration: SWITCHING_TO_EXPORT<br/>Target: fenced" as SwitchingToExport
    state "Migration: SWITCHING_TO_IMPORT<br/>Target: fenced" as SwitchingToImport
    state "Migration: COMPLETING<br/>Target: fenced" as Completing
    state "Migration: FAILED<br/>Target: fenced" as Failed

    [*] --> Created: CreateMigration
    Created --> Validating: SetMigrationDirection(IMPORT)
    Validating --> SchemaCopy
    SchemaCopy --> CreatePublication
    CreatePublication --> Copying
    Copying --> Importing: caught up
    Importing --> SwitchingToExport: SetMigrationDirection(EXPORT)
    SwitchingToExport --> Exporting: drain barrier complete
    Exporting --> SwitchingToImport: SetMigrationDirection(IMPORT)
    SwitchingToImport --> Importing: drain barrier complete
    Exporting --> Completing: DropMigration
    Importing --> Completing: DropMigration
    Completing --> [*]: row deleted
    Exporting --> [*]: DropMigration force
    Importing --> [*]: DropMigration force
    Created --> [*]: DropMigration force
    Validating --> Failed: error
    SchemaCopy --> Failed: error
    CreatePublication --> Failed: error
    Copying --> Failed: error
    Failed --> [*]: DropMigration force

    note right of Importing
        active_direction = IMPORT
        SetMigrationDirection(EXPORT) drains to lag zero, flips direction, then serving ON
    end note
    note right of Exporting
        active_direction = EXPORT
        the app cuts over; SetMigrationDirection(IMPORT) turns serving OFF then flips direction back
    end note
```

- **`CREATED`** — `create-migration` records config as a row in `multigres.migration` on the target only, no other
  database changes. Stage/validate before touching either DB.
- **`VALIDATING`** — on the first `set-migration-direction --direction=import` call (there is no separate start
  verb — setting IMPORT on a migration still short of `COPYING` is what runs the setup pipeline): source/target
  reachable, tables exist, source `wal_level=logical`, and each table has a usable replica identity — reject a table
  with no PK/unique index and no explicit replica identity; warn on `REPLICA IDENTITY FULL`.
- **`SCHEMA_COPY`** — for an import from a foreign tablegroup, copy the schemas its tables are in, whole:
  `pg_dump --schema-only --schema=…` of those schemas, owners and privileges included, rewritten statement by statement
  (`dump_rewrite.go`: psql meta-commands go; a schema that exists on the target keeps its own `CREATE SCHEMA`, owner,
  comment and privileges; the `pg_attver` column option that some minor releases record, and that a server that does not
  know it refuses, is removed), then applied on the target as one transaction, followed by `RESET ALL` so the dump's
  session settings do not stay on the pooled connection. The schemas must be absent on the target or empty but for
  extension members and objects PostgreSQL made alongside another one (`pg_depend` `e` and `i`); `CREATE MIGRATION`
  checks that and applies the dump in a transaction it rolls back, and the setup checks the schemas again before the
  drain. The schemas the import creates are recorded (`created_schemas`) before the apply, and `DROP MIGRATION … FORCE`
  drops them; a setup that stopped after recording them is not resumed. The copy drops no table and changes nothing in
  the definitions. The copy keeps owners and privileges, and the target runs no sanitizer on what it applied: the
  subscription's apply worker runs each table's triggers and defaults as the table's owner.
- **`CREATE_PUBLICATION`** — `CREATE PUBLICATION` on the source `FOR TABLE <tables>` (plus optional `WHERE`/column
  list). Skipped if publication pre-created.
- **`COPYING`** — `CREATE SUBSCRIPTION` on the target. `copy_data` optional: `true` = stock tablesync initial `COPY`;
  `false` = no copy (seeded out-of-band). If copying, poll `pg_subscription_rel.srsubstate` until all `r`.
- **`IMPORTING`** — the steady-state streaming phase in the IMPORT direction (`active_direction = IMPORT`); report lag
  from the source's `pg_stat_replication`. **The target does not serve client queries in this state** (see _[Serving
  gate](#serving-gate)_) even once caught up — going live is the explicit switch to EXPORT, not a side effect of
  catching up.
- **`IMPORTING` ⇄ `EXPORTING`** (operator: `set-migration-direction --direction=export` / `--direction=import`) —
  the switch passes through a transient phase, `SWITCHING_TO_EXPORT` (`IMPORTING`→`EXPORTING`) or
  `SWITCHING_TO_IMPORT` (`EXPORTING`→`IMPORTING`), while it flips the active direction and, with it, serving: 1)
  quiesce current source; 2) drain to lag zero; 3) journal a handoff entry (drained-to LSN, new-source LSN, direction,
  timestamp); 4) `setval` new-source sequences past max; 5) drop current sub (drops slot) plus publication; 6)
  establish reverse path (`CREATE PUBLICATION` on new source, `CREATE SUBSCRIPTION` with `copy_data=false` on new
  target); 7) re-enable writes on new source; flip `active_direction` and leave `SWITCHING_TO_*`. Switching to EXPORT
  (`SWITCHING_TO_EXPORT`→`EXPORTING`) turns serving **on** only after the drain barrier (step 2) confirms the target
  has every event; switching to IMPORT (`EXPORTING`→`SWITCHING_TO_IMPORT`) turns serving **off** first, then drains
  back.
- **Drop (from any phase, including `FAILED`)** — `drop-migration` drops sub/pub/slot idempotently on both sides and
  deletes the migration row; there is no `DROPPED` phase. The journal is retained for audit. The default drop first
  passes through a transient `COMPLETING` phase, a
  **quiesce+drain barrier** so no in-flight change is lost: it requires the migration to be caught up
  (`IMPORTING`/`EXPORTING`), sets the current source read-only, waits for the target to reach the source's LSN,
  advances the new writer's sequences, and only then tears down and deletes the row — leaving the shard standalone and
  write-safe. A crash mid-`COMPLETING` resumes the same teardown on restart rather than reverting. `--wait` first
  blocks until the migration catches up (bounding the read-only window), then runs the same barrier. `--force` skips
  the whole barrier (no quiesce, no drain, no sequence advance, no `COMPLETING`) and removes the migration from any
  phase directly — the abandon path, which can leave an incompletely-copied or PK-unsafe target. A default drop is
  thus safe from either `IMPORTING` (source frozen read-only, a one-way cutover) or `EXPORTING`; only a not-caught-up
  or never-started migration needs `--wait` or `--force`.

Notes:

- **One symmetric primitive, one verb.** `SetMigrationDirection(ref, direction)` is the only operator verb for every
  direction change: the first call (`IMPORT`, from `CREATED`) begins the migration's pipeline, a later `EXPORT` call is
  the cutover, and a later `IMPORT` call is the rollback — same symmetric flip with an explicit target each time.
  Setting the direction the migration is already in is a no-op (not an error): calling `EXPORT` on an already-EXPORTING
  migration, or `IMPORT` on an already-IMPORTING one, just returns the current status, so "undo" is simply calling it
  again with the other direction and there is nothing to guard against re-issuing the same call twice. Each flip relies
  on the quiesce+lag-zero barrier making both sides identical, so `copy_data=false` is always safe. (`active_direction`
  stays IMPORT/EXPORT in the record and status views, matching the direction values the one verb takes.)
- **The source quiesce at the cutover to EXPORT is a best-effort hard barrier, not just read-only.**
  `default_transaction_read_only` alone is not airtight: it only defaults _new_ transactions, an in-flight transaction
  still commits, and a client can override it (`BEGIN … READ WRITE`, `SET … = off`). Because the source becomes a
  subscriber, any write it takes after the barrier is captured by nothing and diverges (logical replication never
  reconciles a local write on a subscriber). So switching to EXPORT quiesces the source hard, in this order: (1) record
  the pre-revoke `CONNECT` state (PUBLIC's, plus each named role's own grant and `CONNECTION LIMIT`) in the migration
  record, so a restore never grants more than existed before; (2) grant `CONNECT` directly to the migrator's own role,
  so it can always reconnect, then revoke `CONNECT` on the database from PUBLIC and from the roles named in
  `quiesce_roles`, and set each named role's `CONNECTION LIMIT` to 0 (which also covers `CONNECT` inherited through a
  group role); (3) `ALTER SYSTEM SET default_transaction_read_only = on` and reload, cluster-wide, to freeze anything
  still connected; (4) `pg_terminate_backend` every remaining `client backend` and wait for them to exit (never
  walsenders/apply workers, never the migrator's connections, which carry a distinct `application_name`); only then (5)
  capture the barrier LSN and wait for `confirmed_flush ≥ LSN`. Terminating (rather than only blocking) is what makes
  the captured LSN final. The `CONNECT` grants are restored when the migration is switched back to IMPORT or torn down.
  Only the named-role fencing is opt-in; the PUBLIC revoke, the read-only default and the termination apply to every
  cutover. The `quiesce_roles` are validated at create time and again at the cutover, before anything is revoked.

  This barrier is best effort. It stops the writers an operator is expected to have named and the ordinary ones, but it
  does not guarantee that no write can reach the source, and it is not a substitute for stopping application writes
  before the cutover. In particular it does not stop:
  - a role that can still connect and was not named in `quiesce_roles` (it holds its own `CONNECT` grant, or inherits
    one from a group): it can reconnect after the termination and override the read-only default;
  - superusers, and the migrator's own role (applications that connect as that role are not fenced), which bypass
    `CONNECT` and `CONNECTION LIMIT`;
  - roles with a role- or database-level `default_transaction_read_only` setting, which takes precedence over the
    `ALTER SYSTEM` value;
  - writers that are not client backends: logical-replication apply workers writing into the source, background
    workers, and prepared transactions committed after the barrier.

  `CONNECTION LIMIT` is a role-level, instance-wide attribute, so a named role is also capped on every other database on
  the instance until it is restored. If the cutover fails after the revoke, the source is un-fenced before the migration
  is marked FAILED: `CONNECT` and the connection limits are restored and the read-only default is lifted. The revoke is
  also verified, because `GRANT` and `REVOKE ... ON DATABASE` by a role that is neither a superuser nor the database
  owner only raise a warning, so the migrator's role must be one of the two or the cutover fails. A failed restore does
  not fail an already-completed switch or drop; it is logged and recorded as a `QUIESCE_RESTORE_FAILED` journal entry.
  If an un-fence fails, for example because the source cannot be reached, the reconcile loop retries it every 10 s
  while the migration is `IMPORTING`, and dropping the migration retries it too.

  The cluster-wide read-only barrier stays up through the switch itself — the switch's own catalog work (e.g.
  `DROP PUBLICATION`) uses only a session-local override, not a full un-quiesce — and only lifts once the reverse
  subscription actually attaches on the target side, the first point a source write is safe to let through; lifting it
  any earlier would let a stale client reconnect and commit a write the reverse stream could never capture. Until
  then, the read-only GUC and the revoked `CONNECT` are what keep the app out of the source (best effort, as above);
  switching back to IMPORT resets the GUC and restores `CONNECT`. Switching back to IMPORT (EXPORT→IMPORT) needs no
  GUC on the target: the target's postgres is reachable only through the pooler, so its hard guarantee is the import's
  fence — switching to IMPORT waits until the fence has drained the pooler (`FenceImportTarget`, as the initial setup
  pipeline does) before the target becomes a subscriber.
  A graceful drop keeps the source a standalone primary, so it uses only the soft read-only drain (no terminate, no
  CONNECT fence).

- **Why the reverse path is built at switch time, not pre-armed.** A tempting alternative is to create the subscriptions
  and publications for _both_ directions up front and just `ENABLE`/`DISABLE` them at the switch. This works for
  publications — they are stateless metadata (a table set plus optional filter), hold no slot or position, and drive no
  data until a subscription consumes them, so pre-creating both is free. It does **not** work for the reverse
  **subscription**, because a subscription owns a replication slot on its publisher and a _disabled_ subscription's slot
  still exists but never advances: it pins `restart_lsn` (the publisher must retain all WAL from that point → unbounded
  WAL growth) and holds back `catalog_xmin` (VACUUM cannot reclaim catalog tuples → catalog bloat). The reverse slot
  lives on the migration **target** — the node already absorbing the entire forward stream — so an idle reverse
  subscription would pin every byte of WAL the target produces for the whole migration. It is also the
  [created-but-never-consumed failover slot](https://www.postgresql.org/docs/current/logical-replication-failover.html)
  hazard: an unconsumed slot's frozen `catalog_xmin` makes it look temporary and it is dropped on failover, so
  pre-arming does not even survive the event it exists for. Hence the reverse slot is created at **switch time**, not
  ahead of it — but it must exist a moment _before_ serving turns on, so it captures the writes the app makes to the
  target the instant it can connect (`copy_data=false` can't backfill them). The subscription can't create the slot
  then: its connection dials the target through the gateway, which refuses it until `EXPORTING`. So `switchTo` creates
  the reverse slot explicitly on the target and `pg_replication_slot_advance`s it to the handoff LSN, and the reverse
  subscription attaches with `create_slot = false` once serving is on. The idle window is only the few seconds between
  slot creation and the subscription attaching after the `EXPORTING` commit, so the WAL-pinning cost is negligible.
  `ENABLE`/`DISABLE` is reserved for short-lived pause/resume within the _active_ direction (Roadmap), where the same "a
  long disable re-accumulates WAL" caveat applies. (Both directions _enabled at once_ — active-active via PG16+ `origin
= none` to break the loop — is a different model with concurrent-write conflict handling and is deliberately out of
  scope: the migrator keeps a single writer via the quiesce barrier.)
- MVP = one source → one target, a set of whole tables, single subscription/slot (no chunking; large-table copy uses
  stock tablesync — resumable chunked copy is a Roadmap item).
- **Reverse stream across a major version (rollback to an older source).** A common shape is onboarding an older source
  (PG15 is the oldest source an import supports; CREATE MIGRATION refuses an older one) onto a newer Multigres target (PG17+) and keeping the reverse stream armed
  so the old server stays a warm rollback. The reverse direction then has a _newer publisher → older subscriber_, which
  stock logical replication supports: negotiation is subscriber-driven (the older subscriber only knows protocol
  versions up to its own, so it requests that and the newer publisher serves it), no new `pgoutput` message types were
  added between PG15 and PG17, and every newer wire feature (parallel-apply protocol v4, binary initial sync, `origin`
  filtering) is gated so an old subscriber never receives it. The constraints to respect: (1) creating the reverse
  **subscription runs on the old server**, so it needs a superuser DSN there when that version predates the
  `pg_create_subscription` role (PG16) — on PG15 this means IMPORT (the common direction, source as publisher only)
  works with a plain `REPLICATION`-capable role, but arming the reverse EXPORT subscription needs a superuser DSN for
  that source specifically. Applying as a superuser is unsafe there; see
  _[Fail-back from a PostgreSQL 15 source](#fail-back-from-a-postgresql-15-source)_. (2)
  Use the default **text** format, not `binary` — no built-in type's binary `send` format changes across majors, but
  binary demands an exact type match, fails outright for any type the older subscriber lacks a binary `recv` for, and is
  fragile for OID-embedding composite/`record` columns; text is version-robust. (3) Sequences and DDL still do not
  replicate (see the switch's `setval` step) — on an actual failback, advance the old
  server's sequences past max first, and keep schema changes off the tested platform or apply them to both sides, or the
  old subscriber's apply worker stalls. (4) Do not leave both directions streaming at once across versions: the
  loop-breaker (`origin = none`) is PG16+, so a pre-PG16 subscriber cannot suppress echoed changes — keep a single
  active direction (the quiesce+switch model). Parallel apply and binary initial sync are simply unavailable on the old
  side (a degradation, not a failure).
- **Detecting EXPORT-capability on a PG15 source must not probe for a role that doesn't exist yet.** The
  `pg_create_subscription` role itself is PG16+, and `pg_has_role(current_user, 'pg_create_subscription', 'MEMBER')`
  raises a hard error for a nonexistent role name rather than returning false — so the membership check only runs
  inside a `CASE WHEN server_version_num >= 160000` branch, which Postgres guarantees short-circuits (unlike a plain
  `AND`/`OR`, where evaluation order isn't guaranteed). This is what lets `capabilities()` read version + role info in
  one round-trip against any supported source version without erroring out on PG15.
- A switch makes the new target correct and write-ready and keeps the new standby (old source) current, so the next
  switch back is always safe. It does not move client writes — that is gateway routing (out of scope).

## The import fence

A migration exists to move data **into** Multigres, so the target shard must take no application work until it holds a
complete, caught-up copy. An admission fence on the default tablegroup, the target, keeps it out (see
[admission fences](../sharding/admission_fences.md)):

- **IMPORT: fenced.** The catalog write that creates the import raises the fence, `FENCING`, and makes the source the
  database's home tablegroup. So clients cannot change the target while a migration is staged against it, and the
  gateway sends their statements to the source.
- **EXPORT: not fenced.** The switch to EXPORT lifts the fence in the catalog write that makes `default` the home.
  The same write fences nothing new: the switch fenced the source before it, and the source stays fenced while the
  import exports. `DROP MIGRATION … FORCE` of an import that imports lifts the fence too, and leaves the source the
  home.

**What a fence does.** The pooler keeps serving: the fence refuses application statements on the primary with `MTF02`
and lets through what an import needs, such as a login's credential lookup. Replication and the migrator's own
statements do not pass through the gate. A gateway that planned a statement by an older snapshot waits for a newer one
and plans it again, so it moves to the source.

**Mechanism.** The fence is a row in `multigres.admission_fence`, owned by the import's operation, so it survives a
pooler restart and a failover: a promoted primary reads the fences before it admits anything. The first
`SetMigrationDirection(IMPORT)` calls `FenceImport` on the target after its read-only checks and before it creates anything on
the target. It returns once the primary has drained the work it admitted before the fence and acknowledged it, and the
fence is `FENCED`. So no client write lands in a shard the initial copy is about to fill. If the drain does not finish
in time, the setup fails and the fence it waited for is lifted; calling it again raises the fence again. The home stays
the source meanwhile.

## Switching an import

`PHASE EXPORT` switches an import to its target: `default` becomes the home and serves, and the source follows it
through the reverse link. `PHASE IMPORT` switches it back. Each switch keeps one rule: at every catalog version at
least one side is fenced by the import, so no snapshot shows both sides open.

**The switch to EXPORT**, after the readiness gate:

1. Record `SWITCHING_TO_EXPORT`.
2. Fence the source tablegroup and wait until its unmanaged pooler has drained and acknowledged. New statements
   get `MTF02`, and the gateway buffers them.
3. Quiesce the source hard: revoke `CONNECT`, set it read-only, end its client backends. This catches clients that
   reach the source directly.
4. Take a barrier LSN on the source, and wait until the forward slot confirms it.
5. Advance the target's sequences.
6. Disable the forward subscription and detach it from its slot. The slot stays on the source.
7. **Drop the detached forward subscription. Its commit is the point of no return.**
8. Build the reverse side on the target: the publication, and the reverse slot at the handoff LSN.
9. In one catalog write: move the import's tables from the source to `default`, make `default` the home, lift the
   fence on `default`, and record `EXPORTING`. The plan epoch advances, so the gateway plans buffered statements
   again, for `default`.
10. Attach the reverse subscription on the source, and drop the forward slot there.

**The switch back** is the mirror: fence `default`, drain the reverse link to a barrier, advance the source's
sequences, detach and drop the reverse subscription (the point of no return), drop the reverse slot, create the
forward subscription without a copy, restore the source's `CONNECT`, and in one catalog write move the tables back,
make the source the home, and lift its fence. It first checks that the login roles still have the same SCRAM
verifier on both sides.

**Why the drop is of a detached subscription.** A plain `DROP SUBSCRIPTION` drops the slot on the publisher before
its own transaction commits, and that drop does not roll back. A crash in between would leave a subscription with no
slot. Detached first, the drop changes only the subscriber's catalog, in one transaction. So while the subscription
exists, its slot exists too.

**Failure and recovery.** A failure before the point of no return undoes the switch: the old link is attached to its
slot again and enabled, the source's quiesce is undone, the fence the switch raised is lifted, and the old streaming
phase is recorded. The side that served serves again. If the source cannot be reached to undo its quiesce, the undo
still completes, so that the import can be dropped, and the reconcile loop retries the source. A failure after the point rolls forward: the phase stays
`SWITCHING_*`, both sides stay fenced, and the reconcile loop finishes the switch. After a crash, the reconcile loop
decides by the old subscription: if it exists, it undoes; if not, it finishes. The marker is in the same database as
the phase. A switch retried after it stopped between the detach and the drop attaches the link again before its
barrier.

**Bounded by the buffer window.** The gateway buffers the statements the fence holds for its `--buffer-window`, 10 s
by default. The switch fences with its own bounds: each primary drains within 3 s, and the whole fence is given up
after 5 s. A transaction open longer fails the fence, and the switch undoes itself before a buffered statement fails.
These bounds are constants: the pooler does not know the gateway's window.

**Completing and cancelling.** `DROP MIGRATION` of an import that exports completes it, graceful or `FORCE`: the
reverse link and the export side are torn down, and one catalog write ends the operation `done`, deletes its fences
and deletes the migration row. The tables stay in `default`, and the source keeps its selectors. Before the switch,
or after a switch back, a graceful drop is refused and `FORCE` cancels the import. No drop runs during a switch, not
even `FORCE`: the switch finishes or undoes itself first. If the source is lost for good during a switch back, the
switch can neither finish nor undo, and the import cannot be dropped.

## Migrator operation sequences

These sequences trace the **current implementation**: the migrator coordinator, the manager (postgres monitor +
fences + reconcile poller), and the query pooler run as services inside a single **multipooler**, with migration state in
the replicated `multigres.migration` table and `multiadmin` forwarding the operator RPCs. There is one diagram per
operator action. A `Note over POOL` on the pooler lifeline marks whether the target is fenced;
migrator SQL runs on the local Postgres over the admin pool, and the source is reached over its DSN.

### CreateMigration

```mermaid
sequenceDiagram
    autonumber
    participant OP as Operator
    participant GW as Gateway
    box transparent multipooler
        participant MIG as migrator
        participant MGR as manager
        participant POOL as pooler
    end
    participant TGT as Target PG
    Note over POOL: not fenced
    OP->>GW: CREATE MIGRATION accounts FROM v2 INTO default
    GW->>MIG: forward to migrator (MODE_WRITABLE)
    MIG->>MGR: resolve v2's connection (catalog)
    MIG->>MGR: create the import, with the migration row
    MGR->>TGT: one catalog transaction: INSERT multigres.operation (import),<br/>its fence on default (FENCING), the source as home,<br/>multigres.migration (phase=CREATED)
    MGR->>POOL: read the fences again
    Note over POOL: fenced (a migration exists)
    MIG-->>OP: phase=CREATED
```

Creating a migration **fences** the shard in the same catalog write, so clients cannot change the database while a
migration is staged against it. The first `SetMigrationDirection(IMPORT)` waits until the fence has drained the shard
before it creates anything there (see _[The import fence](#the-import-fence)_). `CREATE MIGRATION` is also drivable via `mg` / multiadmin (the RPC
front door, which works at every phase).

A migration is an import from a foreign tablegroup into the default tablegroup, the catalog shard, so the migration
row lives in the same database as the catalog. The coordinator creates it inside the catalog write that creates the
import's operation (`ImportCatalog` in `ports.go`, served by the manager): the two commit or roll back together.
`DROP MIGRATION … FORCE` tears the replication link down first, then deletes the row in the catalog write that moves
the operation to `failed`; if the pooler fails between the two, the row stays and the drop can be run again. The
write that creates the import also makes its source the database's home tablegroup, so the gateway serves the source
while the import runs, and cancelling it leaves the source the home. `PHASE EXPORT` switches the home
to `default`, and a drop after it completes the import (see _[Switching an import](#switching-an-import)_).

### SetMigrationDirection

`SetMigrationDirection(ref, direction)` is the single operator verb for every direction change — there is no separate
start/activate/deactivate RPC. What it does depends on the migration's current state: a not-yet-started migration
(target `IMPORT`) runs the initial setup pipeline below; a caught-up `IMPORTING` migration (target `EXPORT`) runs the
cutover; a caught-up `EXPORTING` migration (target `IMPORT`) runs the rollback; and setting the direction the migration
is already in is a no-op. The three sequences below show each of those state-dependent behaviors in turn.

#### Initial setup (first `SetMigrationDirection(IMPORT)` call)

```mermaid
sequenceDiagram
    autonumber
    participant OP as Operator
    participant APP as App
    participant GW as Gateway
    box transparent multipooler
        participant MIG as migrator
        participant MGR as manager
        participant POOL as pooler
    end
    participant TGT as Target PG
    participant SRC as Source PG
    Note over MGR: postgres-monitor (~5s) and reconcile poller (~10s) run from pooler registration
    Note over POOL: fenced since CREATE MIGRATION
    APP->>SRC: app still writing to source (direct)
    OP->>MIG: SetMigrationDirection(IMPORT) (via multiadmin)
    MIG->>TGT: UPDATE multigres.migration (phase=VALIDATING)
    MIG->>SRC: validate source (replica identity, wal_level)
    Note over MIG,POOL: fence barrier, before any destructive step
    MIG->>MGR: FenceImportTarget()
    MGR->>POOL: wait until drained and acknowledged (blocks)
    MGR->>TGT: UPDATE multigres.admission_fence (state=FENCED)
    MIG->>TGT: DROP TABLE target tables
    MIG->>SRC: pg_dump --schema-only
    MIG->>TGT: apply schema DDL
    MIG->>SRC: CREATE PUBLICATION
    MIG->>TGT: CREATE SUBSCRIPTION (copy_data=true)
    TGT->>SRC: START_REPLICATION SLOT ... LOGICAL (target apply worker)
    SRC-->>TGT: initial COPY plus change stream
    MIG->>TGT: UPDATE multigres.migration (phase=COPYING) then return
    Note over MGR,MIG: reconcile poller tick (~10s)
    MGR->>MIG: reconcile
    MIG->>TGT: read pg_subscription_rel then UPDATE phase=IMPORTING when caught up
```

This call waits for the fence before `DROP TABLE` / `CREATE SUBSCRIPTION`. The pooler has drained its application work
and admits none before streaming begins — there is no window in which a client can write to the target. The fence stays
until the import ends; the ~10s reconcile poller advances `COPYING` →
`IMPORTING` once the copy catches up. Streaming is Postgres-to-Postgres: `CREATE SUBSCRIPTION` starts the target's apply
worker, which issues `START_REPLICATION` to the source walsender — the migrator does not carry the stream.

#### Cutover to EXPORT (`SetMigrationDirection(EXPORT)` from a caught-up `IMPORTING` migration)

```mermaid
sequenceDiagram
    autonumber
    participant OP as Operator
    participant APP as App
    participant GW as Gateway
    box transparent multipooler
        participant MIG as migrator
        participant MGR as manager
        participant POOL as pooler
    end
    participant TGT as Target PG
    participant SRC as Source PG
    Note over POOL: fenced (IMPORTING)
    Note over OP,APP: before the cutover, operator repoints the app to the target
    OP->>APP: change app DSN to target (gateway)
    APP-xGW: write, buffered or refused MTF02 (still IMPORTING)
    OP->>MIG: SetMigrationDirection(EXPORT) (via multiadmin)
    MIG->>TGT: UPDATE phase=SWITCHING_TO_EXPORT (write-ahead intent)
    Note over MIG,SRC: drain barrier, make both sides identical (lag-0)
    MIG->>SRC: quiesce source, SET read-only (cluster-wide)
    MIG->>TGT: wait target consumed to source LSN (lag-0)
    Note over MIG,TGT: reverse the link; source stays read-only cluster-wide throughout
    MIG->>SRC: session-local read-only override (for this connection's own DROP PUBLICATION only)
    MIG->>TGT: setval sequences past max
    MIG->>TGT: DROP SUBSCRIPTION (forward)
    MIG->>SRC: DROP PUBLICATION (forward)
    MIG->>TGT: CREATE PUBLICATION (reverse)
    MIG->>TGT: create reverse slot and advance to handoff LSN (before serving)
    MIG->>TGT: UPDATE phase=EXPORTING (commit)
    Note over MIG,SRC: only now, immediately before the reverse subscription attaches
    MIG->>SRC: un-quiesce source cluster-wide, terminate any reconnected client
    MIG->>SRC: CREATE SUBSCRIPTION (reverse, create_slot=false)
    SRC-xGW: START_REPLICATION refused, retried until the fence is lifted
    MGR->>POOL: lift the fence
    Note over POOL: not fenced
    SRC->>GW: START_REPLICATION (retry succeeds)
    GW->>TGT: gateway proxies to target primary walsender
    TGT-->>GW: reverse changes
    GW-->>SRC: reverse changes
    Note over OP,APP: app resumes, shard now serving
    APP->>GW: retry succeeds, app writes
    GW->>TGT: route via primary pooler
```

Crash-safe: `SWITCHING_TO_EXPORT` is the write-ahead intent, so a crash resumes the switch via reconcile. The drain
barrier makes both sides identical; the reverse slot is pre-created and advanced to the handoff LSN before serving turns
on, so it captures every post-switch target write and the reverse subscription attaches with `create_slot=false` —
nothing is lost. The reverse subscription's `CONNECTION` is the gateway advertise host, so the source's
`START_REPLICATION` terminates at the gateway and is rejected with `57P03` until the pooler flips to serving (the retry
window); then the gateway proxies to the target primary walsender and the reverse stream flows back through the tunnel.

##### Cutover readiness gate and gateway buffering

The cutover has a brief window — quiesce the source, drain the residual lag to zero under the read-only barrier, flip
the direction, turn serving on — during which the target pooler is not yet serving. Rather than refuse client queries
with `57P03` in that window, the gateway **buffers** them (its planned-failover buffer, `buffer-enabled`,
`buffer-window` ~10s, `buffer-max-failover-duration` ~20s) and replays them once the target serves, so an application
already pointed at the gateway sees no error and loses no write. Two mechanisms make that safe:

1. **Readiness gate before the barrier.** `SetMigrationDirection(EXPORT)` takes `max_lag_bytes` and
   `wait_timeout_seconds`. Before it quiesces the source it polls the live replication lag —
   `pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)` on the source slot — and proceeds only once the lag is
   at or below `max_lag_bytes`. If the lag does not fall in `wait_timeout_seconds` it fails with a precondition error
   (`ErrNotReady` → gRPC `FAILED_PRECONDITION`) and leaves the migration in the IMPORT direction — no cutover, no
   serving change. Bounding the residual before the source goes read-only keeps the subsequent drain-to-zero short, so
   the whole cutover fits the buffer window.

2. **Prompt lift of the fence.** The switch must lift the target's fence as soon as `applySwitch` commits `EXPORTING`,
   and have the primary read its fences again at once rather than at its next periodic read. Prompt admission is what
   lets the gateway run the statements it buffers inside its window; a slow lift risks the buffer timing out and
   refusing them. The same lift unblocks the reverse subscription, which the source can only attach once the target
   admits it. The catalog write that switches the import lifts it, and this pooler reads its fences again at once.

**The buffer-window / threshold relationship.** The cutover wall-clock is `T_drain + T_flip + T_serve`.
`T_flip + T_serve` are a handful of catalog operations plus the synchronous flip (a fixed budget). `T_drain` scales with
the residual lag at quiesce time, which the readiness gate bounds. So `max_lag_bytes` must be small enough that
`T_drain` plus that fixed budget stays under `buffer-window`; otherwise the buffer overflows and queries are refused
mid-cutover. The coordinator documents a recommended ceiling (`MaxActivateMaxLagBytes`, in step with the gateway buffer
window) but does **not** enforce it: whether a threshold is too large depends on the gateway buffer window, which the
coordinator cannot observe across services, and the CLI / multiadmin path bypasses the gateway entirely — so a hard
refuse would be guessing. Keeping `max_lag_bytes` at or below the recommended ceiling is the operator's responsibility.
The default (`DefaultActivateMaxLagBytes`) is well under the ceiling, so a caught-up `IMPORTING` stream (lag ~0) cuts
over immediately. A zero-error cutover also requires the gateway to have buffering enabled (`buffer-enabled`); with it
off, queries in the window fall back to the current `57P03` refuse behavior.

**SQL surface.** `ALTER MIGRATION <name> PHASE EXPORT WHEN (lag_bytes < 8388608) WITH (wait_timeout = '30s')` threads
the readiness threshold through `WHEN`'s condition (the `max_lag_bytes` field, renamed to match the general
`field OP constant` shape `WHEN` also uses for `DROP MIGRATION`) and `wait_timeout` through `WITH`, both via the
gateway. `wait_timeout` accepts a duration string or bare integer seconds. The `mg` / multiadmin path exposes the same
two parameters as `--max-lag-bytes` / `--wait-timeout` on `set-migration-direction --direction=export`.

**Observing lag.** So an operator can pick a threshold, migration status surfaces the live lag:
`SELECT lag_bytes, lag_seconds FROM multigres.stat_migration WHERE migration_name = '<name>'`
(and `get-migration` / the API `Migration` message) reports `lag_bytes` and `lag_seconds`, measured on the current
publisher — the source in IMPORT, the target in EXPORT. `lag_bytes` is the same `pg_current_wal_lsn() -
confirmed_flush_lsn` measure the readiness gate compares against `max_lag_bytes`, and `lag_seconds` is the walsender's
`replay_lag`. Both read live on each status call (best-effort: 0 when not streaming or the publisher is unreachable).

#### Rollback to IMPORT (`SetMigrationDirection(IMPORT)` from a caught-up `EXPORTING` migration)

```mermaid
sequenceDiagram
    autonumber
    participant OP as Operator
    participant APP as App
    participant GW as Gateway
    box transparent multipooler
        participant MIG as migrator
        participant MGR as manager
        participant POOL as pooler
    end
    participant TGT as Target PG
    participant SRC as Source PG
    Note over POOL: not fenced (EXPORTING)
    APP->>GW: app writes to target
    TGT-->>SRC: reverse stream (via tunnel)
    Note over OP,APP: operator quiesces the app (stop writes) before rolling back
    OP->>APP: stop writes, quiesce
    OP->>MIG: SetMigrationDirection(IMPORT) (via multiadmin)
    MIG->>TGT: UPDATE phase=SWITCHING_TO_IMPORT (write-ahead intent)
    MIG->>MGR: FenceImportTarget()
    MGR->>POOL: raise the fence, wait until drained
    Note over POOL: fenced
    Note over MIG,TGT: drain barrier, reverse stream to lag-0
    MIG->>TGT: wait reverse slot confirmed to target LSN (lag-0)
    Note over MIG,SRC: reverse the link
    MIG->>SRC: setval sequences past max
    MIG->>SRC: DROP SUBSCRIPTION (reverse)
    MIG->>TGT: DROP PUBLICATION (reverse)
    MIG->>TGT: DROP reverse slot
    MIG->>SRC: CREATE PUBLICATION (forward)
    MIG->>TGT: CREATE SUBSCRIPTION (forward, copy_data=false)
    MIG->>TGT: UPDATE phase=IMPORTING (commit)
    TGT->>SRC: START_REPLICATION SLOT ... LOGICAL (direct, target apply worker)
    SRC-->>TGT: change stream (copy_data=false)
    Note over OP,APP: operator repoints the app to the source
    OP->>APP: change app DSN to source (direct)
    APP->>SRC: app writes to source (direct)
```

The mirror of the cutover. `SWITCHING_TO_IMPORT` is the write-ahead intent; the drain barrier brings the reverse stream
to lag-0, then the link is rebuilt source → target with `copy_data=false` and the target's apply worker reconnects
**directly** to the source (no gateway tunnel). The target cannot be set read-only — it would fight the pooler — so app
writes are stopped by quiescing the app first; the pooler then goes `DRAINING` via the ~5s monitor. No-data-loss on
rollback is therefore the operator's responsibility (quiesce before rolling back), not a synchronous barrier.

### DropMigration

```mermaid
sequenceDiagram
    autonumber
    participant OP as Operator
    box transparent multipooler
        participant MIG as migrator
        participant MGR as manager
        participant POOL as pooler
    end
    participant TGT as Target PG
    participant SRC as Source PG
    Note over POOL: fenced (active import)
    OP->>MIG: DropMigration (via multiadmin)
    alt default (graceful) requires IMPORTING or EXPORTING
        MIG->>TGT: read status, require caught up (--wait blocks)
        MIG->>TGT: UPDATE phase=COMPLETING
        MIG->>SRC: drain, quiesce publisher and wait lag-0
        MIG->>TGT: setval sequences (surviving writer)
        MIG->>TGT: DROP SUBSCRIPTION (subscriber)
        MIG->>SRC: DROP PUBLICATION and slot (publisher)
    else force, from any phase, skip drain
        MIG->>TGT: DROP SUBSCRIPTION or PUBLICATION IF EXISTS
        MIG->>SRC: DROP IF EXISTS (source best-effort)
    end
    MGR->>TGT: one catalog transaction: operation failed, fence deleted,<br/>source stays the home, DELETE multigres.migration row
    MGR->>POOL: read the fences again
    Note over POOL: not fenced (standalone)
```

Graceful drop requires a caught-up state, `IMPORTING` or `EXPORTING` (`--wait` blocks until then): it drains to lag-0 and advances the
surviving writer's sequences before teardown, leaving the standby consistent. `--force` skips the drain and tears down
from any phase with `DROP … IF EXISTS` (source best-effort, as it may be unreachable during an abort) to abort a stuck
migration. Either way, the write that deletes the migration row lifts the fence, and the shard serves
standalone again. (Shown from IMPORT; an `EXPORTING` migration has no fence.)

## Source replication user

The stream connects to the source as a dedicated role, and that role needs more than the `REPLICATION` attribute. So the
initial `COPY` can read every published table and the coordinator can create the publication, the role needs, at
minimum:

- **`REPLICATION`** attribute — mandatory; a walsender / `replication=database` connection is refused without it.
- **`pg_read_all_data`** (or explicit `SELECT` on every migrated table) — so the initial `COPY` is not blocked by RLS or
  missing table grants.
- **`CREATE` on the source database** — the coordinator always creates the publication itself today; there is no
  option yet to skip this for a pre-created one.
- plus `wal_level = logical` on the server and a `pg_hba` / network path that accepts a replication connection over TLS.

Creating this role is a source-side setup step run on an **admin connection** (the role that administers the source),
before `CREATE_PUBLICATION`; the migration's own source DSN (stored in the Connection it references — see _[Design
decisions](#design-decisions)_, item 3) then authenticates as the newly provisioned role. For a **non-multigres /
on-prem source** the operator supplies an admin DSN (or pre-creates the role and stores only its credentials in the
Connection); for a **multigres-shard source** the admin DSN targets the source shard's gateway (see _Architecture_).

**Managed Supabase sources (v2/v3).** Supabase already ships a purpose-built logical-replication consumer,
`supabase_etl_admin` (`LOGIN REPLICATION BYPASSRLS`, `pg_read_all_data`, `CREATE ON DATABASE`), so there are two
options:

- **Reuse `supabase_etl_admin` (preferred where available).** It already carries exactly the attributes above and is
  provisioned and rotated by the Supabase platform — the replication-sources endpoint runs an idempotent `DO` block as
  the customer `postgres` role to create/alter it and store its credentials. The Migrator just consumes those
  credentials; nothing to create. Caveats: it is shared with Supabase Pipelines/ETL (coordinate slot and publication
  names to avoid collisions), and older v2 projects predating the baked-in role may not have it.
- **Self-provision a dedicated role.** Connect as `postgres` and create/alter a Migrator-owned role mirroring
  `supabase_etl_admin`'s grants, which keeps the migration isolated from Pipelines. This works on **v3 / PG16+**, where
  the demoted `postgres` keeps `CREATEROLE`, `REPLICATION`, and `BYPASSRLS` and holds `pg_read_all_data` `WITH ADMIN
OPTION`, so a non-superuser can confer those attributes.

On **v2 / PG15** a non-superuser `CREATEROLE` cannot confer `REPLICATION`, so either reuse `supabase_etl_admin` or have
the role provisioned out of band (platform-side, or as a superuser); the Migrator then only consumes its credentials.

## Fail-back from a PostgreSQL 15 source

While a migration is `EXPORTING`, the source keeps a subscription to the target, so it can take writes back. On
PostgreSQL 15 that subscription has two properties that matter for security:

- Only a superuser can create or own a subscription, so EXPORT needs a superuser DSN for the source.
- The apply worker runs every change as the subscription's owner. Triggers, defaults and index expressions on the
  migrated tables run with that role's privileges. If a superuser owns the subscription, the owner of any migrated table
  can run code as a superuser.

PostgreSQL 16 changed both. A member of `pg_create_subscription` can create a subscription, and apply runs as the table
owner. On 16 and later the subscription stays with the source DSN's role.

### Create, then demote

On 15, Multigres hands the subscription to a dedicated apply role, `mt_failback_<migration id>`:

1. Before a switch to EXPORT quiesces the source, and before a reseed drops the old link, Multigres checks the migrated
   tables. They must all have one owner. That owner must not be a superuser or belong to one, directly or through other
   roles. It must have `USAGE` on each table's schema and `INSERT`, `UPDATE`, `DELETE` and `TRUNCATE` on each table,
   because apply needs them. No table may force row-level security: the apply role is then subject to the table's
   policies, and 15 refuses to copy or apply into it. Otherwise the request is refused and nothing changes. Creating the
   migration runs the same check and logs a warning, since the switch can come long after the IMPORT.
2. It creates the apply role, or resets an existing one: `LOGIN`, `NOSUPERUSER`, no other attributes, no password, and a
   member of the table owner only. It grants the role `CONNECT` on the source database directly, because the quiesce
   revokes it from `PUBLIC`.
3. In one transaction it makes the role a superuser, creates the subscription, hands it to the role, and removes the
   superuser attribute. The role is a superuser for the hand-over because 15 only lets a superuser own a subscription.
   Multigres then checks that the role owns the subscription, cannot act as a superuser, including through a role it
   belongs to, and can log in and connect. If the check fails, the transaction rolls back and nothing is created. No
   other session ever sees the role as a superuser.
4. The apply worker starts at commit and reads its owner then, so it starts as the demoted role. A crash before commit
   leaves no subscription, and the reconcile creates it again.

Apply then runs as a member of the table owner, so a trigger on a migrated table can do what the table owner can do and
no more. Code that apply runs, such as triggers and the functions they call, has only the table owner's privileges, so it
fails if it needs more. Multigres cannot check that in advance.

The apply role belongs to Multigres. Changing it by hand can stop apply.

A switch back to IMPORT drops the subscription and then the role, and so does dropping the migration. The role's
remaining objects go to the table owner first, never to a superuser.

### Tables that superusers own

When superusers own every migrated table, directly or through a role they belong to, Multigres creates no apply role.
The subscription stays with the superuser that Multigres connects as. Code on those tables can already run as a
superuser, so applying as one gives it nothing new, and only a superuser can alter the subscription. This matches 16,
where apply runs as the table owner. A migration whose tables are owned by superusers and by other roles is refused:
applying as a superuser would run the other owners' code as one, and an apply role that belongs to a superuser can
become one.

### Subscriptions from earlier versions

A reverse subscription created by an earlier Multigres version is owned by the superuser. Unless superusers own all the
tables, Multigres logs a warning for it once. Switching to IMPORT and back to EXPORT recreates it under the apply role,
without a copy.

### Remaining risk: the subscription's connection

The apply role owns the subscription, so SQL that runs as that role can issue `ALTER SUBSCRIPTION`. Apply runs as the
role, so a trigger on a migrated table can do this, and so can a client that logs in as the role. On 15 nothing requires
a subscription owned by a role that is not a superuser to use a password (`password_required` is 16+). The role can
point the subscription's connection at any server and role, including a superuser on the source itself. If `pg_hba.conf`
trusts local or loopback connections for a superuser, the subscription connects as that superuser with no password. With
a publication and slot that already exist, it can then copy data the role cannot read.

Multigres does not close this, because the trust lines are the source operator's configuration. Before enabling
fail-back on PostgreSQL 15, the operator does one of the following:

- Remove the `trust` lines for superusers from `pg_hba.conf`, both for local sockets and for loopback addresses.
- Install, as a superuser, an event trigger that refuses `ALTER SUBSCRIPTION` and `DROP SUBSCRIPTION` from any role that
  is not a superuser:

```sql
CREATE SCHEMA subscription_guard;
REVOKE ALL ON SCHEMA subscription_guard FROM PUBLIC;
CREATE FUNCTION subscription_guard.refuse_subscription_ddl() RETURNS event_trigger
  LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog AS $$
BEGIN
  IF NOT (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user) THEN
    RAISE EXCEPTION 'only a superuser may alter or drop a subscription'
      USING ERRCODE = 'insufficient_privilege';
  END IF;
END $$;
CREATE EVENT TRIGGER refuse_subscription_ddl ON ddl_command_start
  WHEN TAG IN ('ALTER SUBSCRIPTION', 'DROP SUBSCRIPTION')
  EXECUTE FUNCTION subscription_guard.refuse_subscription_ddl();
ALTER EVENT TRIGGER refuse_subscription_ddl ENABLE ALWAYS;
```

The function must be `SECURITY INVOKER`. As `SECURITY DEFINER`, `current_user` inside it is the superuser that owns it,
and the check never fires. `ENABLE ALWAYS` makes it fire inside the apply worker as well, which runs with
`session_replication_role = replica`. Multigres connects as a superuser on 15, so the guard does not block it. A test
runs this SQL on PostgreSQL 15 to check that it refuses the apply role, from a client and from a trigger during apply,
and still lets Multigres create and drop the subscription.

## Architecture

The source is always reached by a **DSN** — there is no source multipooler in the loop. When the **source is a multigres
shard**, the DSN points at that shard's **gateway**: both the source-side control SQL (`pg_dump`, `CREATE PUBLICATION`,
quiesce, LSN reads) and the subscription's replication stream ride the gateway's Postgres / `replication=database`
tunnel, which routes to the current primary and **re-pins across a source-primary failover**. When the **source is a
plain on-prem/standalone Postgres** — a primary goal of this project — the DSN connects **directly** to it. Either way
the migration never resolves or re-points the source primary itself: the gateway (or the fixed on-prem endpoint) is the
stable address, so a source failover needs no `ALTER SUBSCRIPTION … CONNECTION`. The target side is identical in both
cases (driven through the target primary multipooler). (Caveat: `pg_dump` needs a session pinned to one backend for a
consistent snapshot, so the gateway must not transaction-pool that session — see _Why multipooler, not multigateway_.)

**Source is a multigres shard (reached via its gateway):**

```mermaid
flowchart TD
    op[Operator or API client] -->|workflow ops| MA[multiadmin front door]
    MA -->|resolve catalog shard primary, forward migration RPC| MPt[target primary multipooler<br/>runs the Migrator service + coordinator]
    MPt -->|owns and persists| ROW[(multigres.migration row<br/>on target Postgres)]
    MPt -->|manages connection| PGT[(target Postgres)]
    MPt -.->|source SQL via DSN — pg_dump, publication, quiesce, LSN| MGS[source multigateway]
    PGT -.->|subscription CONNECTION to source gateway| MGS
    MGS -.->|routes to current primary, re-pins on failover| PGS[(source Postgres)]
```

**Source is an on-prem / standalone Postgres (no pooler):** the coordinator has no source multipooler to call, so it
runs the source-side SQL over a **direct DSN** to the Postgres server itself. The target subscription still connects
straight to that source Postgres. Nothing is installed on the source host.

```mermaid
flowchart TD
    op[Operator or API client] -->|workflow ops| MA[multiadmin front door]
    MA -->|resolve catalog shard primary, forward migration RPC| MPt[target primary multipooler<br/>runs the Migrator service + coordinator]
    MPt -->|owns and persists| ROW[(multigres.migration row<br/>on target Postgres)]
    MPt -->|manages connection| PGT[(target Postgres)]
    MPt -.->|direct DSN incl TLS — publication lag quiesce pg_dump| PGS[(on-prem source Postgres)]
    PGT -.->|subscription CONNECTION reaches source directly| PGS
```

- **The migration coordinator is not a separate service** — it is the `go/services/multipooler/internal/migration`
  package, reconciling whichever migrations target that shard, running inside the shard's current primary multipooler
  process. Callers (multiadmin, the gateway's DDL path) resolve the shard's current primary the same way they already
  do for other pooler traffic, then call the `Migrator` gRPC service that multipooler registers alongside its existing
  pooler/manager services. It persists migration state as rows in `multigres.migration` / `multigres.migration_journal`
  / `multigres.connections` on the target Postgres itself (`go/services/multipooler/internal/migration/store.go`), so
  the state survives a target-primary failover the same way any other target-side catalog data does — via physical
  replication to the new primary, no separate topo write path.
- **multipooler** gains a small set of migration RPCs (below), implemented in
  `go/services/multipooler/grpcmigrationservice`. It executes them locally against its own Postgres using the
  connections it already manages — an autocommit/admin connection for publication/subscription DDL and status, and
  `NewLogicalReplicationConn` where a replication-protocol session is required. Because these run on the shard's current
  primary, a failover simply means the newly-promoted primary's own coordinator picks up and resumes any in-flight
  migration.
- **The source is always a DSN.** For a multigres-shard source the DSN targets that shard's **gateway**, which routes to
  the current source primary and re-pins across failover; for an on-prem/standalone Postgres the DSN connects directly.
  Either way the coordinator opens a libpq connection (incl. TLS) for `CREATE PUBLICATION`, lag, quiesce, sequence-max,
  and `pg_dump`, and the target subscription's `CONNECTION` uses the same source endpoint. Everything target-side is
  unchanged.
- **multiadmin** stays a thin front door: it resolves the current primary multipooler of the database's catalog
  shard and forwards the migration RPC to its `Migrator` client; multiadmin itself holds no migration state
  (`go/services/multiadmin/migration.go`).

### Deployment and call paths

The multipooler and Postgres run together in one pod. The multipooler container hosts three services on one gRPC server
— the **pooler** (query serving), the **migrator** (migration coordinator), and the **manager** (postgres monitor,
fences, reconcile) — and the **pgctld** container manages the Postgres process; the two containers share PGDATA
and the unix sockets under `/data/pg_sockets`.

```mermaid
flowchart LR
    App["App / client"]
    mg["mg CLI"]
    GW["multigateway"]
    MA["multiadmin"]

    subgraph POD["Multigres target pod (StatefulSet)"]
        subgraph MP["multipooler container — one gRPC server"]
            POOL["pooler service<br/>query serving"]
            MIG["migrator service<br/>migration coordinator"]
            MGR["manager service<br/>monitor, fences, reconcile"]
        end
        subgraph PGC["pgctld container"]
            PGCTL["pgctld"]
            PGT[("Postgres target")]
        end
    end

    SRC[("Source PG<br/>v2 / on-prem")]

    App -->|client SQL| GW
    mg -->|migration CLI| MA
    GW -->|queries| POOL
    GW -->|migration DDL| MIG
    MA -->|migration RPCs| MIG
    POOL -->|query pool, socket| PGT
    MIG -->|admin pool, socket| PGT
    MGR -->|manage| PGCTL
    MGR -.->|monitor| PGT
    MIG -.->|DSN: pg_dump, CREATE PUBLICATION, quiesce| SRC
    SRC -.->|logical replication stream| PGT
```

The gateway routes ordinary client SQL to the **pooler** service and migration DDL (`CREATE MIGRATION`, `ALTER MIGRATION
…`, `SHOW` / `DROP MIGRATION`) to the **migrator** service — a separate per-shard gRPC service aimed at the primary,
gated on _being primary_ rather than on serving status, so it stays reachable while the shard is non-serving. `mg`
reaches the same migrator service through multiadmin. The migrator drives the local Postgres over the admin-pool socket
and the source over its DSN (direct for on-prem/v2, or via the source shard's gateway).

**v2 source (roadmap).** To migrate a non-Kubernetes v2 source and let the gateway fail an application over to it, a
multipooler is deployed **beside the v2 Postgres** — its pooler service fronts v2 for the gateway, connecting to v2 over
a local socket and SCRAM. The call split above is what makes that placement work: the gateway can route app traffic to
the v2-side pooler while migration control still flows to the migrator co-located with the target.

### Why multipooler, not multigateway

multigateway is a **cluster-level, multi-shard client-query router** (one gateway fronts many shards: it keeps a
cluster-wide pooler cache and routes by shard key, with per-shard failover buffering). That is the right abstraction for
client queries and the wrong one for shard-targeted replication administration:

- **Replication administration needs capabilities outside routed client queries.** `CREATE`/`DROP SUBSCRIPTION` must run
  in autocommit (never inside a transaction); slot administration and the admin/superuser session live on one stable
  backend (multipooler has `NewLogicalReplicationConn` and the autocommit admin path); `pg_dump --schema-only` is a
  libpq client doing many catalog queries against one stable backend and does not funnel cleanly through gateway
  routing. This is about the _control plane_; the gateway does carry the replication _stream_ (see the note below).
- **Blast radius / hot path.** One gateway carries all client traffic for many shards; running migration DDL and bulk
  `COPY` through it loads and endangers the latency-sensitive query path. multipooler is per-shard and already owns the
  Postgres connection.
- **Reuse of existing primitives and failover.** multipooler manages connections (`connpoolmanager`, admin conn,
  `NewLogicalReplicationConn`), has the LSN/replication helpers (`pg_replication.go`), and participates in leader
  election. Running the coordinator inside multipooler means callers resolve the current primary pooler the same way
  they already do for other traffic, and the newly-promoted primary's own coordinator simply resumes the migration —
  no separate re-targeting logic.
- **Defined contract, not "hope it passes through."** RPCs make the supported operations explicit and testable; a
  gateway path would require verifying which replication statements survive routing/parsing and risks silently
  mishandling them.
- **Credentials and connections stay where they belong.** Putting the SQL in multipooler means callers (multiadmin, the
  gateway) need only an ordinary pooler gRPC client, with no Postgres wire handling of their own; the coordinator reuses
  multipooler's existing connection management rather than opening a parallel path.

**The gateway does carry replication, though — it is the data-plane transport.** multigateway has a
`replication=database` tunnel (`HandleReplicationStream`) that proxies a replication stream byte-for-byte to the shard's
**current primary**, re-pinning across failover. That is orthogonal to the control plane above: the coordinator still
runs the administration (autocommit DDL, `pg_dump`, slot lifecycle) on the primary multipooler, but when **Multigres is
the publisher** (EXPORT direction), the external subscriber points its `CONNECTION` at the gateway, which tunnels to the
primary's walsender and follows failover without a `CONNECTION` change. So the reverse-subscription conninfo
(`targetConnInfo`) should advertise the **gateway** address, not a pooler's — and, because `CREATE SUBSCRIPTION`
requests a non-temporary slot, the gateway admits it only when the slot-based-replication (failover-slots) feature is
enabled.

### Failover handling

- **Mid-operation primary change.** There is no separate entity to re-resolve anything: the coordinator runs inside
  every multipooler in the shard's HA group, and each instance's reconcile loop acts only while its own pooler is
  primary. When the primary changes, the old instance simply stops being called (or steps down mid-tick), and the
  newly-promoted instance's reconcile loop picks up the migration row it inherited via physical replication and
  continues the current phase idempotently (phases are designed to be safe to re-run).
- **Source-shard failover.** A multigres-shard source's publication **slot** must survive failover, which depends on
  multigres **failover slots** (the existing logical-slot-failover work) — a called-out dependency. The subscription's
  `CONNECTION` and the coordinator's own control DSN both point at the source shard's **gateway**, which re-pins to
  the new primary across failover — so there is no `ALTER SUBSCRIPTION ... CONNECTION` and no source-primary
  re-resolution to do. (An on-prem source has a single fixed endpoint, so the same holds trivially.)
- **Target-shard failover (IMPORT direction).** `pg_subscription` and the subscription's replication origin are
  catalog/WAL state within the target shard's HA group (physical replication), so they survive a target-primary
  failover; the newly-promoted primary's own coordinator reconciles on its next tick and resumes monitoring locally.
- **Target-shard failover (EXPORT direction).** The reverse slot the switch pre-creates on the target (`switchTo`,
  `target.CreateLogicalSlot`) is, unlike `pg_subscription`, not catalog/WAL state — a plain logical slot lives only in
  the owning instance's local slot files. `CreateLogicalSlot` always requests `failover := true`, so with
  **`--enable-slot-based-replication`** enabled the slot is normally synced to standbys and survives a target-primary
  failover (the same failover-slots machinery as the source-shard case above). But even a failover-marked slot is
  PostgreSQL-internally temporary until it has actually been synced and persisted — a failover landing in that window
  drops it outright, and without the flag at all the slot is lost on every target failover. Either way, the coordinator
  self-heals: `ensureReverseExportLink` (called on every reconcile tick and on becoming primary) checks the slot's
  health directly, and if it is missing, still temporary, or invalidated, drops the stale subscription and reseeds the
  reverse stream from a fresh full copy (`copy_data = true`) rather than trying to resume it — resuming into a
  recreated slot would silently skip everything since the failover (see
  [`logical_slot_failover_design.md`](../ha/logical_slot_failover_design.md) §4.4.1 on why reconstruct-and-resume is
  unsafe). No manual drop/re-migrate is needed; the cost is a re-copy, not downtime or data loss.

**Target primary fails (the newly-promoted primary's own coordinator resumes):**

```mermaid
sequenceDiagram
    autonumber
    participant MPt as target primary multipooler — old<br/>(coordinator reconciling)
    participant PGT as target Postgres (HA group)
    participant MPt2 as target primary multipooler — new<br/>(coordinator reconciling)
    Note over MPt,PGT: streaming — old primary's coordinator reconciling on its tick loop
    MPt--xMPt: pooler steps down / dies mid-tick
    Note over PGT,MPt2: target-primary failover — physical replication already carries the migration row
    MPt2->>PGT: next reconcile tick: read own pg_subscription and origin locally
    PGT-->>MPt2: subscription present, apply resumed, lag
    Note over MPt2,PGT: no data lost — subscription and origin are within-cluster catalog and WAL state;<br/>no cross-pooler RPC was needed to notice or resume
```

**Source primary fails (gateway re-pins; failover slot preserved):**

```mermaid
sequenceDiagram
    autonumber
    participant PGT as target Postgres
    participant MGS as source multigateway
    participant PGS2 as source Postgres — new primary
    Note over PGS2: source primary fails over — the failover slot is promoted on the new source primary
    Note over MGS: gateway re-pins to the new source primary — the CONNECTION endpoint never changes
    PGT->>MGS: subscription reconnects — CONNECTION points at the gateway
    MGS->>PGS2: tunnel to the new primary walsender
    PGS2-->>MGS: resume from confirmed_flush_lsn — preserved slot
    MGS-->>PGT: change stream — no gap
    Note over PGT,PGS2: no ALTER SUBSCRIPTION and no source re-resolution — the gateway absorbs the failover
```

### Failover during a direction switch (crash-safe switch)

The direction switch (`SetMigrationDirection` toward either direction) drives a non-atomic sequence — drain, then
**drop the current subscription**, drop the current publication, create the reverse publication, and **create the
reverse subscription**. A target-primary failover in the middle of that sequence must not wedge the migration, so the
switch is made crash-safe by treating the migration row as a **write-ahead intent log**.

**Directional phases record the intent.** The steady and switching phases carry the direction: `IMPORTING` / `EXPORTING`
for the caught-up steady states, and `SWITCHING_TO_IMPORT` / `SWITCHING_TO_EXPORT` for the transient roll-back /
cutover. `SetMigrationDirection` persists `SWITCHING_TO_<target>` in one committed row update **before** touching either
database; that directional phase _is_ the recorded intent, so a promoted standby knows which way the switch was heading.
(Because the phase carries direction, `active_direction` is derived from it rather than stored — one source of truth.)

**The steps are idempotent and resumable.** Every step is safe to re-run (`DROP … IF EXISTS`, existence-checked
`CREATE`), and the drain runs only while the current subscription still exists — once it has been dropped, the barrier
already held. On the promoted primary, `reconcileLocked` sees the `SWITCHING_TO_*` row and rolls the switch forward to
completion: `SWITCHING_TO_EXPORT` → `EXPORTING`, `SWITCHING_TO_IMPORT` → `IMPORTING`. Roll-forward is safe because the
drain established a byte-identical barrier before any drop.

**The EXPORT reverse slot is pre-created; the subscription attaches to it after the `EXPORTING` commit.** In the
IMPORT→EXPORT cutover the reverse subscription runs on the external source and dials the target _through the gateway_,
which serves only once the migration is `EXPORTING`. That creates a bind: the subscription can't be created during
`SWITCHING_TO_EXPORT` (the gateway rejects the connection with a transient `database is temporarily unavailable; please
retry`, SQLSTATE `57P03`/`08006`, that can't clear until the phase advances — a deadlock), but creating it _after_
serving turns on would miss the writes the app makes to the target in the window before it attaches (`copy_data=false`
can't backfill). The fix splits slot from subscription: `switchTo` pre-creates the reverse **slot** on the target — a
local operation, no gateway, so no deadlock — and `pg_replication_slot_advance`s it to the current LSN (the handoff
point, past the switch's own catalog WAL). The slot then captures every subsequent target write. `applySwitch` commits
`EXPORTING`, and only then does `retryReverseExportLink` create the **subscription** on the source with
`create_slot=false` attached to that slot, retrying the transient not-yet-serving window. Because the slot — not the
subscription — is what captures changes, and it exists before serving turns on, no write is lost regardless of when the
subscription attaches. `reconcileLocked` re-attaches idempotently if it finds a migration already `EXPORTING` with the
subscription missing (a crash between the commit and the attach). The EXPORT→IMPORT (roll-back) reverse subscription
dials the external source directly (no gateway), so it creates its own slot inline in `switchTo` before the `IMPORTING`
commit; the roll-back also drops the pre-created reverse slot on the target, which `create_slot=false` leaves behind.

```mermaid
sequenceDiagram
    autonumber
    participant OP as Operator
    participant MP1 as target primary multipooler (old)
    participant PGT as target Postgres (HA)
    participant MP2 as standby then new primary
    OP->>MP1: SetMigrationDirection(EXPORT) (IMPORT to EXPORT)
    MP1->>PGT: persist phase = SWITCHING_TO_EXPORT (intent, before acting)
    Note over PGT,MP2: sidecar row + catalog changes replicate physically to the standby
    MP1->>PGT: drain to barrier, then DROP SUBSCRIPTION
    Note over MP1: crash — before the reverse link is created
    Note over PGT,MP2: target-primary failover
    MP2->>MP2: reconcile sees SWITCHING_TO_EXPORT, rolls the switch forward (idempotent)
    MP2->>PGT: create reverse publication + slot (advance to handoff), commit EXPORTING, then attach subscription (create_slot=false)
    Note over MP2: recovered — the pre-created slot captured the gap writes, so the reverse link loses nothing
```

**WAL ordering makes the intent durable.** The row and the `pg_subscription` / `pg_publication` catalog live in the
**same target Postgres**, so they share one WAL: committing the intent before the catalog change guarantees that if the
promoted standby can see the drop, it can also see the intent. Source-side steps are a different WAL, but they are
re-driven idempotently, so their ordering does not matter.

**The fence follows the import.** The target's fence belongs to the import's operation, not to a phase: it is raised with
the operation, and lifted when the import is cancelled (see _[The import fence](#the-import-fence)_).

**Enough state to recover.** Recreating a subscription on resume needs its full conninfo. The IMPORT subscription's
conninfo is the row's `source_dsn` (stored with password in the superuser-only sidecar, redacted only in projections and
logs); the EXPORT reverse subscription's conninfo is rebuilt from `targetConnInfo` (coordinator config). Both survive a
restart, so no additional credential state is required.

### Migration workflow and source addressing

The end-to-end IMPORT setup and the direction switches are shown per operator action in _[Migrator operation
sequences](#migrator-operation-sequences)_. The only architectural variable those diagrams abstract over is how the
**source** is reached, which depends on the source shape:

- **On-prem / standalone source** — the coordinator opens a **direct DSN** to the source Postgres for the read-only
  control SQL (`pg_dump`, `CREATE PUBLICATION`, quiesce, LSN reads), and the target subscription's `CONNECTION` dials
  that source directly. Nothing is deployed on the source host — the on-prem onboarding path.
- **Multigres-shard source** — the same source-side steps go over a **DSN to the source shard's gateway**, which routes
  to the current source primary and re-pins across a source failover. The target side is identical.

`SetMigrationDirection(EXPORT)` (cutover) and `SetMigrationDirection(IMPORT)` (rollback) are the symmetric direction
switches — see the _[SetMigrationDirection](#setmigrationdirection)_ sequences and _[Failover during a direction
switch](#failover-during-a-direction-switch-crash-safe-switch)_ for the crash-safe resume.

### Options (for `create-migration`)

- `--from <tablegroup>` — the foreign tablegroup this migration imports from; it must be active. The migration reads
  its source from the stored Connection that serves it (its DSN, full libpq options incl. TLS). Create both first
  with gateway SQL, `CREATE CONNECTION <name> ...` and `CREATE FOREIGN TABLEGROUP <name> CONNECTION <connection>`
  (there are no CLI commands for these yet).
- `--target-database <name>`, `--target-table-group <name>` (optional; only the default tablegroup). There is no shard
  flag: the migration takes its shard from the tablegroup.
- `--name <name>` — optional, unique per target database; addresses the migration in place of the generated id.
- There is no table selection: a migration takes all the foreign tablegroup's tables, the ones
  `ALTER FOREIGN TABLEGROUP ... ADD TABLES IN SCHEMA` registered.
- `--copy-data=true|false`
- `--quiesce-roles <list>` — source application roles fenced at the cutover to EXPORT (see above).

## Multiadmin changes

multiadmin is the operator entry point. Command names follow the verb-first kebab convention already in the tree
(`list-backups`, `expire-backups`, `verify-backups`); RPC names follow the `GetBackups`/`Backup` verb-first style.
create and the first direction-set are split — create records config only; setting IMPORT begins moving data.

**Where migration objects are persisted:** as rows in `multigres.migration`/`multigres.migration_journal`/
`multigres.connections` on the Postgres of the database's catalog shard, written and owned by the coordinator running
inside that shard's current primary multipooler. multiadmin stores nothing — `GetMigration`/`ListMigrations` are
forwards to the catalog shard's current primary, which reads its own local rows.

### CLI commands

Each command forwards to the multiadmin RPC in parentheses; the trailing arrow is the phase transition it causes.

- **`create-migration`** — record config, and create the import's catalog operation (no changes to
  either database's data); see Options for source addressing. The foreign tablegroup it imports from (`--from`) must
  already exist and be active — there is no CLI command to create one yet; create it first with gateway SQL
  `CREATE FOREIGN TABLEGROUP`. (`CreateMigration`) → `CREATED`.
- **`set-migration-direction --direction=import`** — on a not-yet-started migration, begin it: validate → schema
  copy → publication → subscription → catch-up, landing in `IMPORTING`, **not serving**; on an `EXPORTING`
  migration, the rollback (see below). (`SetMigrationDirection`) `CREATED` → `IMPORTING`, or `EXPORTING` →
  `IMPORTING`.
- **`get-migration` / `list-migrations`** — status: phase, `active_direction`, serving, copy progress (`srsubstate`),
  lag, journal. (`GetMigration` fetches one by id/name; `ListMigrations` lists all, then the CLI fetches each one's
  full status) read-only.
- **`set-migration-direction --direction=export`** — go live: wait until lag is within `--max-lag-bytes` (up to
  `--wait-timeout`), drain to lag zero, flip `active_direction` to EXPORT, and turn serving **on** synchronously so the
  gateway buffer replays queries held during the cutover. Requires the current direction to be IMPORT and a caught-up
  `IMPORTING` state; if the lag does not fall in time it fails with a precondition error and stays IMPORT.
  (`SetMigrationDirection`) `IMPORTING` → `EXPORTING` (serving).
- **`drop-migration`** — drop sub/pub/slot both sides and delete the workflow (idempotent). Default performs a
  quiesce+drain barrier (requires caught-up; freezes the current source, drains to its LSN, advances sequences) leaving
  a standalone write-safe shard; `--wait` blocks until caught up first; `--force` skips the barrier and removes it from
  any phase. (`DropMigration`) → the migration row is deleted.

Naming note: `set-migration-direction` is the one verb for every direction change — there is no separate
start/cutover/rollback command, matching the single `SetMigrationDirection` RPC and the SQL surface's single
`PHASE { IMPORT | EXPORT }` action (no separate `START`). The verb is intent-named — it says what direction the
server is moving
(`--direction=import` / `--direction=export`) rather than the mechanism (`switch-direction`) or an operator-facing
label that would imply something it isn't: "cutover"/"rollback" imply the tool moves client traffic, which it does not
— the application performs the traffic cutover. Setting the direction the migration is already in is a no-op, not an
error, so there is nothing to guard against re-issuing the same call twice. The only pre-existing destructive verb in
multiadmin is `ExpireBackups`/`expire-backups` — no `Delete`/`Drop`/`Remove` precedent — so
`drop-migration`/`DropMigration` sets that convention. `pause`/`resume` are deferred to Roadmap.

### RPCs

`proto/multiadminservice.proto` (Connect plus Vanguard). Each is a thin forwarder: resolve the Multigres Migrator on
the database's catalog shard (the shard's leader pooler, found by `findPoolerForMigration` in
`go/services/multiadmin/backup.go`), forward, and return the same response message the Multigres Migrator RPC itself
returns —
multiadmin's forwarders mirror `migratorservice.proto` (`proto/migratorservice.proto`) one-to-one, they do not define
their own request/response shapes:

- `CreateMigration(CreateMigrationRequest) → CreateMigrationResponse`
- `GetMigration(GetMigrationRequest) → GetMigrationResponse` — one migration by id or name.
- `ListMigrations(ListMigrationsRequest) → ListMigrationsResponse` — the ids of every migration (at most one exists
  at a time today); fetch each one's full status via `GetMigration`.
- `GetMigrationJournal(GetMigrationJournalRequest) → GetMigrationJournalResponse` — a migration's durable,
  append-only audit log, retained after the migration is dropped.
- `SetMigrationDirection(SetMigrationDirectionRequest) → SetMigrationDirectionResponse` — the one RPC for every
  direction change. On a not-yet-started migration, `direction=IMPORT` runs the setup pipeline (there is no separate
  start RPC); otherwise it cuts over to serving (IMPORT→EXPORT) or rolls back (EXPORT→IMPORT); setting the current
  direction is a no-op. The request carries `max_lag_bytes` and `wait_timeout_seconds` (the EXPORT-cutover readiness
  gate; ignored for IMPORT) — an unmet threshold returns `FAILED_PRECONDITION`.
- `DropMigration(DropMigrationRequest) → DropMigrationResponse`
- `CreateConnection(CreateConnectionRequest) → CreateConnectionResponse`, `GetConnection(GetConnectionRequest) →
GetConnectionResponse`, `ListConnections(ListConnectionsRequest) → ListConnectionsResponse`,
  `DropConnection(DropConnectionRequest) → DropConnectionResponse` — manage the stored, named source Connections
  migrations reference (see _[Design decisions](#design-decisions)_, item 3). No CLI commands wrap these yet; they are
  reachable over gRPC/multiadmin and over gateway SQL (`CREATE`/`DROP`/`SHOW CONNECTION[S]`).
- Every RPC's response carries both the migration's static `MigrationRecord` (id, name, `source_tablegroup`,
  `operation_id`, `connection_name`, target,
  table selection, `sequence_margin`) and its live `MigrationStatus` (phase, `active_direction`, lag, `caught_up`,
  per-table copy progress, `last_error`); `serving` is not itself a field — it follows `active_direction`/phase (see
  _[The import fence](#the-import-fence)_) and `SetMigrationDirection` is the one operator verb that drives it.

**Which shard multiadmin forwards to.** A database's connections and migrations live on its catalog shard: the single
shard of its default tablegroup. multiadmin forwards every RPC there. `CreateMigration` takes the database from its
target (`target.database`) and is forwarded with the resolved catalog shard as its target. Every other request carries
a `database` field, which only multiadmin reads. An empty database means the cluster's only database. With several
databases the request must name one, or it fails with `INVALID_ARGUMENT`. A named database that does not exist is
`NOT_FOUND`, so clients do not retry a misspelled name. The CLI sets the field from `--database` on every command
except `create-migration`, which uses `--target-database`.

## Multipooler changes

The target-side logical-replication administration lives inside multipooler, as the `migration` package
(`go/services/multipooler/internal/migration`) — the coordinator is active only on the shard's current primary and
persists its state in a replicated sidecar table (`multigres.migration`), so the migration row and its subscription
share one failover fate: a promoted standby already carries both and resumes coordinating without re-reading any
external store. It drives the **target** entirely through its own local Postgres connections (no Postgres wire
handling on its own target-side beyond that); the **source** it reaches over a DSN (to the source shard's gateway, or
directly to an on-prem server).

**1. A dedicated gRPC service, not an addition to the manager proto.** The migration RPCs are their own proto service,
`Migrator` (`proto/migratorservice.proto`; see _[Multiadmin changes → RPCs](#rpcs)_ above for the full list), not an
extension of `multipoolermanagerservice.proto`. `go/services/multipooler/grpcmigrationservice/service.go` implements
the handlers and registers them directly on multipooler's existing gRPC server
(`RegisterMigrationServices`, called from multipooler's own startup) — one more registered service alongside the
pooler and manager services, not a new process or port. Each handler fetches the primary-gated coordinator via
`MigrationCoordinatorIfPrimary` and delegates to it. An **unmanaged** pooler (one fronting an external database
multigres does not own) gets no coordinator at all — every migration RPC on it answers `Unimplemented`.

**2. Validation is a plain method, not an RPC.**
`source.Validate(...)` (`go/services/multipooler/internal/migration/source.go`) checks `wal_level`, table existence,
and replica identity in-process — no RPC hop, no manager-service involvement.
Selection is whole-table/whole-schema only today (see _[Options](#options-for-create-migration)_), so there is no
filter-column check yet; once row/column filtering ships (Roadmap), the same validation will need to verify every
referenced column is covered by the table's replica identity — because a publication that replicates `UPDATE`/`DELETE`
may only filter on replica-identity columns (the WAL carries only those for the old row image).

**3. Connection handling.** Publication/subscription DDL runs on the admin/superuser connection's autocommit path
(`CREATE`/`DROP SUBSCRIPTION` cannot run inside a transaction block), reusing the executor's existing admin-query path
rather than a bespoke one. `NewLogicalReplicationConn` serves walsender / `replication=database` needs, and the
LSN/wait helpers already in `manager/pg_replication.go` back the drain-to-lag-zero barrier.

**4. Primary-only gating.** `MigrationCoordinatorIfPrimary` is the single gate every handler goes through — on a
replica it returns a not-primary error, so the caller (multiadmin, or the gateway's DDL path) re-resolves the current
primary and retries. This reuses the existing serving-state / role checks rather than adding a parallel notion.

**5. Idempotency.** Every coordinator step is safe to retry, because resuming after a primary failover means the
newly-promoted primary's own coordinator re-enters the current phase from scratch (`DROP ... IF EXISTS`, existence
pre-checks before `CREATE`, range-safe `setval`). This lets a mid-phase failover resume cleanly with no special-cased
recovery path.

**6. Failover-slot integration.** Publication slots created for the source side must be **failover slots** (synced to
standbys) so a source-primary failover does not lose the slot — this depends on the existing logical-slot-failover
work. The same applies to the reverse slot the switch pre-creates on the target in EXPORT direction
(`target.CreateLogicalSlot`), which already requests `failover := true` — surviving an EXPORT-direction target-primary
failover still requires `--enable-slot-based-replication` on that shard. Subscriptions and their replication origins
are within-cluster catalog/WAL state and already survive a target failover.

**7. Security.** The subscription `CONNECTION` is built from the source endpoint plus credentials and passed to `CREATE
SUBSCRIPTION`; conninfo and passwords are never logged.

No changes to the query-serving (gateway-facing) path of multipooler are required — the migration surface is a
separate gRPC service on the same server.

## Component summary (implementation)

There is no separate service, binary, Docker image, topo type, or service constant — "Multigres Migrator" names the
feature, not a deployable. The implementation is entirely inside existing processes:

- **Coordinator**: `go/services/multipooler/internal/migration` — `coordinator.go` (the phase state machine),
  `source.go`/`target.go` (source- and target-side SQL), `store.go` (persistence), `connection.go` (the `Connection`
  object), `journal.go` (the append-only audit log), `barrier.go` (the drain/sequence barrier), `stat_migration.go`
  (the `multigres.stat_migration` view). Active only on the shard's current primary; the manager package
  (`go/services/multipooler/internal/manager`) constructs it and passes it an Executor, and must not be imported back
  by the `migration` package.
- **gRPC surface**: `go/services/multipooler/grpcmigrationservice/service.go` — registers the `Migrator` service
  (`proto/migratorservice.proto`) directly on multipooler's existing gRPC server; every handler is primary-gated via
  `MigrationCoordinatorIfPrimary`.
- **Persistence**: plain Postgres tables on the target, not a topo object — `multigres.migration`,
  `multigres.migration_journal`, `multigres.connections` (the last on the catalog shard only), managed by `store.go`.
  Failover safety comes from physical replication of these tables to the promoted standby, not from a separate
  workflow-object CRUD layer in `topoclient`.
- **Protos**: `proto/migratorservice.proto` (the `Migrator` service and its messages — `MigrationRecord`,
  `MigrationStatus`, `Connection`, journal entries); `proto/multiadminservice.proto` extended with the matching
  forwarder RPCs.
- **multiadmin forwarding**: `go/services/multiadmin/migration.go` — no cached client; each RPC dials the target
  shard's current leader pooler per-call (`leaderMigrationClient`, reusing the existing `findPooler` helper backup
  operations already use) and forwards. multiadmin holds no migration state of its own.

**Reuse (do not reinvent), as actually used today:** pooler discovery/leader-resolution via the existing `findPooler`
helper (shared with backup operations, `go/services/multiadmin/backup.go`); the admin/superuser connection's
autocommit path and `NewLogicalReplicationConn` for replication-protocol sessions; the LSN/wait helpers in
`go/services/multipooler/internal/manager/pg_replication.go`; `go/common/mterrors`; type OIDs in
`go/common/parser/ast/oids.go`.

## Alternatives considered

- **Multigres Migrator per pooler / per Postgres pod (sidecar).** Pins the migration to one Postgres process: a primary
  failover inside the shard strands the migration on a demoted/dead node and bypasses the routing plus connection
  management that multigateway/multipooler already provide. Rejected — this is the motivation for the shard-scoped
  design.
- **Multigres Migrator opens Postgres connections directly to the primary pooler's backend.** Failover-aware if
  Multigres Migrator watches topo, but Multigres Migrator then owns pg wire handling, credentials,
  autocommit/replication-connection management, and reconnect-on-failover — duplicating what multipooler already does.
  Rejected in favor of multipooler migration RPCs.
- **Target-side administration via the target's multigateway (SQL client path).** The gateway is a multi-shard,
  client-hot-path query router; the target-side _control plane_ (autocommit `CREATE SUBSCRIPTION`, slot administration)
  does not fit its routed-query model and would add load/blast radius to the query path. Rejected **for the target** —
  the target is driven through its primary multipooler instead (see _Why multipooler, not multigateway_). Note this does
  not apply to the **source**: the coordinator has no multipooler access to a source cluster, so a multigres source is
  reached over a DSN to its gateway (failover-stable routing), and the gateway's `replication=database` tunnel also
  carries the subscription's data-plane stream and, in EXPORT, the external reverse subscription.
- **Source-side Multigres Migrator agent (one per source pod).** Keeps source admin credentials local and offers a home
  for future source-local work, but has the same per-pod failover fragility and cannot be deployed at all on
  managed/on-prem sources. Rejected; non-multigres sources use a direct DSN, and source-local execution can be revisited
  later (Roadmap).

## Verification

1. **Unit** — the multipooler migration RPCs against a real Postgres: publication/subscription/slot created,
   `copy_data=false` creates no rows, `srsubstate` reaches `r`, lag reaches 0, `setval` advances sequences, teardown
   idempotent; `source.Validate` (missing replica identity → reject, `FULL` → warn). The coordinator's state-machine
   transitions (incl. `SetMigrationDirection(EXPORT)` then `SetMigrationDirection(IMPORT)` flipping
   IMPORT→EXPORT→IMPORT, and the fence awaited for IMPORT) against `fakeStore`/
   `fakeTarget`/`fakeSource` test doubles, without a live Postgres. A multiadmin forwarder unit test (resolves the
   target shard's leader pooler, forwards, holds no state).
2. **End-to-end**, modeled on the existing shard-setup and logical-replication-stream tests:
   - Shard→shard: two-shard cluster, seed source, `create-migration` then `set-migration-direction --direction=import`
     (source addressed by a Connection whose DSN targets the source shard's gateway); write load during copy; assert
     target equals source via full-table
     identity (row count plus `hashtextextended` content-sum — the no-data-loss invariant);
     `set-migration-direction --direction=export` (assert that the target's fence is lifted, sequences
     advanced, next new-source insert does not PK-collide, new writes stream to old source); then
     `set-migration-direction --direction=import` and assert that the target is fenced again (the roll-back path).
   - **Failover during migration**: kill/step-down the target (and separately the source) primary mid-copy; assert the
     newly-promoted primary's own coordinator resumes the migration, with the source slot preserved via failover
     slots.
   - `copy_data=false` path: pre-seed target, subscribe without copy, assert only streamed changes apply.
   - Non-multigres source (direct DSN): a standalone PG with only `wal_level=logical` plus a replication role, addressed
     by a Connection whose DSN connects directly; assert Multigres Migrator creates the publication directly and the
     target catches up. Also test a TLS DSN (`sslmode=verify-full`).
3. **Manual smoke** via a local cluster and the multiadmin client.

## Deliverables: documentation (ship with the feature)

- **Operator guide**: create/start/status/switch/drop lifecycle; replica-identity requirement plus `FULL` warning;
  creating a Connection and source addressing (a multigres-shard gateway DSN vs a direct on-prem DSN) and
  encrypted-source connection options.
- **On-prem onboarding guide**: minimal source setup (`wal_level=logical`, replication role, network reachability, TLS).
- **`copy_data=false` seeding guide**: seed the target out-of-band (backup/restore) and attach with no initial copy,
  incl. the alignment caveat (safe only when the seed matches the slot start).
- **Cutover limitations note**: replication direction flips, but client query routing does not (what an operator must do
  manually / what gateway routing will require); VDiff-style verification is not built in (the manual checksum available
  today).

## Roadmap

### Delivery steps (connection topology)

Delivered in this order; each builds on the previous.

1. **Multigres Migrator co-located with the target.** We always deploy Multigres Migrator together with the target. The
   source is reached by a **DSN** and the target through its **primary multipooler** — this establishes the deployment
   shape and the `SourceConn` (DSN) / target-conn (multipooler RPC) abstraction that steps 2 and 3 use.
2. **Direct DSN to the source server, multipooler as the target.** Multigres Migrator connects directly (by DSN) to a
   plain source Postgres and uses the target's multipooler for the target side. This is the on-prem / standalone
   onboarding case and supports **v2 migrations**.
3. **Multigres-shard source via its gateway, resolved automatically.** Today a Connection pointed at a multigres-shard
   source still needs the operator to supply the gateway's conninfo directly, the same as any other DSN; this step adds
   resolving a source shard's gateway address from topo and building that DSN automatically, so a multigres shard can
   be named as a source without the operator looking up its gateway address by hand. Because the source is still
   just a DSN — now pointing at a gateway that re-pins across failover — this reuses the step-2 machinery rather
   than adding a separate source path; the target is still via multipooler.

### Feature follow-ups (roughly in priority order)

- **DDL/schema propagation (fast-follow, nearest item):** keep schema in sync across shards without manual drift;
  ordering rules so replication never errors mid-migration.
- **Auto-resume the initial setup phases:** `Reconcile` already rolls a crashed direction switch forward and
  re-attaches a missing EXPORT link (see "Failover during a direction switch" above), but has no case for
  `VALIDATING`/`SCHEMA_COPY`/`CREATE_PUBLICATION` — a coordinator crash during the initial setup pipeline leaves the
  migration parked at whatever phase was last persisted until an operator re-issues `SetMigrationDirection(IMPORT)`
  (safe and idempotent via `phaseRank`, but not automatic).
- **Pause/resume:** `pause-migration`/`resume-migration` via `ALTER SUBSCRIPTION DISABLE/ENABLE` (plus multipooler RPC
  and a `PAUSED` phase).
- **VDiff-style data verification** (consistent, lag-aware) — MVP ships only a checksum spot-check.
- **Gateway query/traffic routing and cross-shard cutover atomicity** (shard-map flip) — MVP flips replication direction
  only, not client writes.
- **Resumable/chunked copy** (export-snapshot plus slot-per-chunk) — MVP uses stock tablesync; `copy_data=false` leaves
  the seam.
- **Keyrange filters, fan-out/fan-in** (split/merge) — MVP is 1→1 whole-table.
- **Cross-shard observability rollup** — aggregate status/lag across many shards/streams into one workflow view.
- **Source-local execution** — a source-side agent (or offloaded work) for chunked copy / snapshot export / throttling,
  revisited if those features need to run next to the source.
- **SELECT-based transformations; load-aware throttling.**
