# Tablegroup operations

How a tablegroup goes from a `CREATE TABLEGROUP` statement to serving shards,
and from `DROP TABLEGROUP` back to nothing. The concepts (tablegroup, shard,
keyrange) are in [design.md](design.md). This document covers the control
plane: who records the intent, who provisions, and who decides an operation
is finished.

## Authority

- **The sharding catalog** (`multigres.*` on the catalog shard, the default
  tablegroup's `0-inf` shard) owns which tablegroups should exist, their shard
  layouts, their lifecycle, and the operations that change them. It is the
  single source of truth for desired state.
- **Cluster configuration** (the operator's YAML) owns templates, cells,
  replica counts, storage, images, and policy.
- **Topology** holds runtime pooler registrations.
- **Multiorch** bootstraps shards and elects primaries. Unchanged.

Desired state flows one way: catalog, then API, then provisioner, then pods.
The provisioner reports nothing back. Multigres detects completion from its
own topology.

## The statements

`CREATE TABLEGROUP` and `DROP TABLEGROUP` run in the gateway, which never
sends them to postgres. They are off unless the gateway runs with
`--enable-tablegroup-ddl`: only a cluster whose provisioner acts on the
catalog can complete them. Without the flag the gateway rejects them with
`feature_not_supported`. Minigres has no such flag: a database served by one
pooler cannot add shards.

Each statement:

1. Checks the caller's own session on the catalog shard and refuses, where
   and in the order PostgreSQL refuses `CREATE DATABASE`: a read-only session
   (`transaction_read_only`, always on for a session on the replica-reads
   port, whose queries run on a standby), a transaction block, and a
   statement after another in the same extended-protocol pipeline, unless
   that one committed on its own (a transaction statement, `DISCARD ALL`,
   `VACUUM`, `CREATE DATABASE` and the other statements PostgreSQL commits as
   soon as they complete, which start the next statement clean). Then the
   caller's current role must be a superuser.
2. Records the intent through the catalog primary (below) and sends a
   `NOTICE` naming the operation id. If the call fails without an answer (a
   timeout, an unreachable or failing-over primary, or the statement
   cancelled), the intent may have been recorded anyway, and the error says
   so: running the statement again with `IF NOT EXISTS` or `IF EXISTS` joins
   the operation.
3. Waits, polling the operation every second, until it is `DONE` or
   `FAILED`.

Cancelling the statement, a statement timeout, or closing the connection only
stops the wait. The operation is durable in the catalog and continues; the
notice says so and names where to follow it. `statement_timeout` applies as
it does to `CREATE DATABASE`, and the gateway's default is 30 seconds, so a
session that wants the statement to wait out provisioning sets
`statement_timeout = 0` first.

## Components

**Catalog primary pooler.** The multipooler that is primary for the catalog
shard is the only writer of the catalog tables, through its admin connection.
It serves seven RPCs on the pooler manager service:

- `CreateTableGroup(name, shards, if_not_exists)` records the intent in one
  transaction: a `multigres.tablegroup` row in state `creating`, one
  `multigres.shard` row per shard in state `preparing`, and a
  `multigres.operation` row of kind `create_tablegroup` in state `creating`.
  It returns the operation id and the tablegroup's catalog id.
- `CreateForeignTableGroup(name, connection, if_not_exists, caller_role)`
  records the same rows for a [foreign tablegroup](#foreign-tablegroups), with
  one shard, `0-inf`, and a `multigres.foreign_tablegroup` row naming the
  connection.
- `DropTableGroup(name, if_exists)` moves an active tablegroup to `dropping`
  and records a `drop_tablegroup` operation in state `dropping`, in one
  transaction. For a tablegroup still `creating` it sets `cancel_requested`
  on the creation instead and returns that operation. For a tablegroup
  already `dropping` it returns the drop operation, recording one first if
  the tablegroup has none, which is the case after a failed creation.
- `DropForeignTableGroup(name, if_exists)` does the same for a foreign
  tablegroup.
- `AlterForeignTableGroupTables(name, action, all_tables, schemata, tables, caller_role)`
  registers or removes an active foreign tablegroup's
  [tables](#foreign-tablegroup-tables). It records no operation: the change
  is complete when the RPC returns.
- `GetOperation(id)` returns the operation's state. Progress is read from
  topology at call time: `shards_serving` for a creation,
  `poolers_registered` for a drop.
- `ListTableGroups()` returns every non-default tablegroup, in any state, with
  its shard layout, catalog id and, for a foreign tablegroup, its
  `connection`: `creating` and `active`
  ones for the provisioner to provision, `dropping` ones for it to remove.

All seven need the elected primary of the catalog shard: postgres out of
recovery and the pooler the active consensus leader, which is its routing
role `PRIMARY`. Out of recovery is not enough on its own: a standby promoted
before its rule is committed and a former primary not yet demoted are both out
of recovery, and either may lag the real primary, so `GetOperation` would
miss a write the caller just made and `ListTableGroups` would describe an
older desired state.

**Multiadmin** serves `ListDesiredTableGroups(database)` for provisioners. It
finds the catalog shard's serving primary in topology, taking the highest rule
if two poolers claim the role during a failover, and forwards to its
`ListTableGroups`. Multiadmin owns no state and no workflow.

**The provisioner** (the Kubernetes operator) reads tablegroups through
multiadmin. For a `creating` or `active` tablegroup it has nothing for yet, it
first writes a **provision claim** for the tablegroup's catalog id in the
global topology (`TableGroupProvisionClaim`, at
`databases/<database>/TableGroupClaims/<id>`,
`topoclient.ClaimTableGroupProvisioning`), reads the list again, and only if
the tablegroup is still `creating` or `active` provisions every shard: its
poolers, with `--tablegroup-id` set to the id, and a multiorch watching the
shard. If it is not, the provisioner releases the claim and provisions
nothing. The second read is what closes the gap between a list and a claim: a
tablegroup that was never claimed is deleted as soon as its drop is recorded,
so a provisioner that listed it `creating` just before could otherwise claim
and provision an id the catalog has already forgotten. It keys everything it
provisions by the id, so acting on one incarnation of a name never touches
another.

For a `dropping` tablegroup it removes what it provisioned, deletes those
poolers' records from topology, and **last** releases its claim
(`ReleaseTableGroupProvisioning`). The claim is the provisioner's word
that it still holds something for the id, and the catalog does not delete the
tablegroup while it stands (below).

A tablegroup missing from a list is never a reason to remove anything, and
neither is a failed read, which is never an empty list. A list from a node
whose catalog lags can therefore delay a change, but never removes what should
exist. The rule is that the one that owns the processes writes the record
first and deletes it last.

A tablegroup that lists a `connection` is a foreign tablegroup, served by an
external PostgreSQL, which the provisioner runs as described in
[Foreign tablegroups](#foreign-tablegroups).

**Poolers and multiorch** are unchanged. A new pooler registers in topology
with its database, tablegroup, shard, and tablegroup id. Multiorch bootstraps
each shard and appoints a primary.

**Backups.** Every shard has its own pgBackRest repository under the
database's backup location, since all shards use the same stanza name and
cannot share one. The catalog shard's repository is the location's base path,
where it has always been. Any other shard's is
`tablegroups/<tablegroup>/<tablegroup id>/<shard>` below it:
`<path>/tablegroups/commerce/7/0-80` on a filesystem,
`/<prefix>/tablegroups/commerce/7/0-80/multigres` on S3. The fixed
`tablegroups` directory keeps any tablegroup name out of the catalog shard's
own repository layout. The catalog id keeps a tablegroup recreated under a
dropped one's name from reusing its repository, whose backups are kept. A
provisioner needs no per-shard backup configuration, only write access to
everything under the location.

Because the path includes the catalog id, the id of a running shard must
never change. A shard's repository is created once, at its first backup, so
a pooler pointed at another path finds no stanza there: archiving fails and
WAL builds up, and a new replica has nothing to restore. Each pooler therefore
records its repository's path below the location in
`<pooler-dir>/pgbackrest/repository_scope` on its first start, and refuses to
serve when a later start, with a different `--table-group`, `--tablegroup-id`
or `--shard`, would use another. Removing that file accepts the new
repository.

## Following operations from SQL

Two catalog objects let a superuser follow and steer operations with plain
SQL on the catalog shard; the gateway's `CREATE TABLEGROUP` and
`DROP TABLEGROUP` notices name them.

- `multigres.operations` is a view over `multigres.operation` with the
  request unpacked: `operation_id`, `kind`, `state`, `tablegroup_id`,
  `tablegroup_name`, `shards`, `cancel_requested`, `last_error`,
  `created_at`, `updated_at`. An operation stays readable after its
  tablegroup's rows are gone.
- `multigres.cancel_operation(uuid)` sets `cancel_requested` on a creation
  still in flight and returns whether this call set it: `false` for an
  operation that is not a pending creation or was already cancelled. The
  completion loop then fails the creation, exactly as `DROP TABLEGROUP` on a
  creating tablegroup does.

The view has no grant and the function's default `EXECUTE` for `PUBLIC` is
revoked, so only superusers can use them, like the statements. Like every
catalog write, `cancel_operation` takes the `catalog_state` row lock first and
holds it until its transaction ends: call it on its own, not inside a
transaction left open, or every catalog write waits on it.

## Validation

`CreateTableGroup` validates before touching the catalog:

- The name is a lowercase DNS label, letters, digits and hyphens, at most 25
  characters. The name is used unchanged as a Kubernetes name and label, a
  pooler flag, a topology key, and a backup path, so it is held to the
  strictest of those rules. Lifting the rule later is additive.
- The shard list covers the whole keyspace with no gaps, overlaps, or
  duplicates (`keyrange.ValidateShardLayout`). It may be given in any order;
  the catalog stores it in canonical order. An empty list means one `0-inf`
  shard.
- `CreateForeignTableGroup` has no shard list. An empty connection name, or
  the default tablegroup's name, is `INVALID_ARGUMENT`. With `caller_role`
  set, the connection must be one that role may use: its `owner_role`, or a
  role it has `USAGE` of through membership, as the migrator checks
  connections; one it may not use is `NOT_FOUND`, like one that does not
  exist, so its name cannot be probed. The connection must then be one the
  pooler would accept (one server with host, port, database and user, and only
  the parameters a pooler's connection carries) and serve the cluster's
  database (`FAILED_PRECONDITION`). The foreign tablegroup's pooler would
  refuse to start on any of these, so the creation refuses first. A
  connection that already serves another foreign tablegroup, in any state, is
  also `FAILED_PRECONDITION` (see [Foreign tablegroups](#foreign-tablegroups)).

`CreateTableGroup` also refuses a new managed tablegroup while an import is
unfinished. An import is a migration whose connection serves a foreign
tablegroup, and it is unfinished until it is finished or cancelled; a failed
import still counts. An import copies the source's schemas into the default
tablegroup only, so a tablegroup created during one would hold none of them.
The refusal is `FAILED_PRECONDITION`, with an `object_not_in_prerequisite_state`
(`55000`) diagnostic whose hint says to finish or cancel the import first. The
check runs in the catalog transaction, after the name is claimed, and locks
the connections of the foreign tablegroups, so an import whose insert is still
in flight is seen once it commits. Tablegroups that already exist are not
affected, `CreateForeignTableGroup` is never refused, and an import created
after the tablegroup is not refused either. A repeat that joins a creation
already recorded, or `IF NOT EXISTS` of an existing tablegroup, creates
nothing and is not checked.

Idempotency on the name:

| Existing row | `CreateTableGroup` or `CreateForeignTableGroup`                                                                                                  | `DropTableGroup` or `DropForeignTableGroup`  |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------- |
| none         | new tablegroup, shards, and operation                                                                                                            | `NOT_FOUND`, or `not_found` with `if_exists` |
| `creating`   | the existing operation if the layout matches or with `if_not_exists` (the kind and connection must match either way), else `FAILED_PRECONDITION` | cancels the creation and returns it          |
| `active`     | `ALREADY_EXISTS`, or `already_exists` with `if_not_exists` (the kind and connection must match either way, else `FAILED_PRECONDITION`)           | new drop operation                           |
| `dropping`   | `FAILED_PRECONDITION`                                                                                                                            | the existing drop operation                  |

`if_not_exists` ignores a different shard layout, as `IF NOT EXISTS` does in
PostgreSQL, but not a different kind: creating a managed tablegroup whose name
is taken by a foreign one, a foreign tablegroup whose name is taken by a
managed one, or a foreign tablegroup on another connection than the one it
has, in the `creating` or the `active` state, is `FAILED_PRECONDITION` with
or without it.

`DropTableGroup` refuses a foreign tablegroup, and `DropForeignTableGroup` a
managed one, as PostgreSQL's `DROP TABLE` refuses a foreign table: `INVALID_ARGUMENT`, with a `wrong_object_type` (`42809`) diagnostic
that names the statement to use, which the gateway returns as it is.

Both also refuse the default tablegroup and any tablegroup that contains
tables, with `FAILED_PRECONDITION`.

The default tablegroup is seeded `active` at catalog creation, so creating it
is `ALREADY_EXISTS` like any other active tablegroup.

## Foreign tablegroups

A foreign tablegroup is served by an external PostgreSQL that multigres does
not manage: a database being migrated into the cluster, or one that stays
where it is. It is created by `CreateForeignTableGroup` and has one shard,
`0-inf`. Its `multigres.tablegroup` and `multigres.shard` rows are like any
other tablegroup's; what only a foreign tablegroup has is a row in
`multigres.foreign_tablegroup`, keyed by the tablegroup's id, whose
`connection_id` is a foreign key to the named connection in
`multigres.connections`, as `pg_foreign_table` holds what only a foreign table
has. A tablegroup without that row is managed. The row is written in the
creation's transaction and never changed.

A connection serves at most one foreign tablegroup (`connection_id` is
unique), so one external database has one pooler in front of it. Two would
each size their pools to the database's whole `max_connections`, and a fence on
one tablegroup would leave writes through the other open. A tablegroup being
dropped keeps its connection until the drop completes. The check is by
connection: two connections that name the same database are not detected, and
whoever creates the connections must not do that.

The creation reads the connection `FOR KEY SHARE`, so a concurrent delete of
the connection waits for the creation and then fails instead of the creation
failing on the foreign key. A connection cannot be deleted while a foreign
tablegroup uses it: the migrator's `DropConnection` refuses it as in use
(`FAILED_PRECONDITION`). The row is deleted with the tablegroup, which releases
the connection: when the drop completes, or when a cancelled creation that no
provisioner claimed is deleted.

`CREATE MIGRATION` imports a foreign tablegroup's tables, its members. They
stay its members until the import's cutover: the catalog write that creates
the import's operation moves no table, and neither does cancelling the import.
Membership is plain placement, which no operation owns. The same write makes the
foreign tablegroup the database's home tablegroup and fences the default
tablegroup (`setHomeTableGroupTx`). The write that cancels the import lifts the
fence and leaves the home where it is, so the external database keeps serving,
and the same tablegroup can be imported again. Dropping the foreign tablegroup
makes the default tablegroup the home in the write that marks it `dropping`. The
drop is refused while the import is unfinished, and while the tablegroup has
tables.

The cutover (`PHASE EXPORT`) moves the tables to the default tablegroup in one
catalog write that also makes the default tablegroup the home and lifts its
fence; the foreign tablegroup stays fenced. The gateway routes a table by its
placement first, so the tables move with the home. A switch back moves them
to the foreign tablegroup again. The foreign tablegroup keeps its selectors.
Once the import is done, it has no members and can be dropped.

The routing snapshot lists each unfinished import (`Snapshot.operations`).
Only `DROP MIGRATION` finishes an import's operation; switching does not.
Creating an import and ending it both advance `routing_version`, so the list
changes only when `routing_version` advances. A gateway refuses schema and role
changes while the list is not empty (see [the tablegroup DDL](ddl.md)). The list
carries only imports, because other operations change state without advancing
`routing_version`.

A tablegroup is either foreign or managed, and `CreateTableGroup` never creates
a foreign one. The default tablegroup is never foreign. A foreign tablegroup's shard
cannot be split: no operation changes a tablegroup's shards after creation yet
(the gateway refuses `ALTER TABLEGROUP`), and the one that does must refuse a
foreign tablegroup, whose connection names a single external database for the
whole key range.

A foreign tablegroup's shard is served by one unmanaged pooler, started with `--tablegroup-id`
and `--shard` and no flag that says it is unmanaged: it has no standby, no
pgctld, no multiorch and no backups. It is its shard's routing primary for as
long as it runs, and it serves while its backend is ready: a backend that is
down leaves it `PRIMARY` and `DISABLED`, so that what keys on the primary role
sees no role change with every blip of the backend.

**How the pooler learns it is unmanaged.** It is told only its tablegroup id
and its shard. At startup it decides how it is managed in this order: its own
topology record, if one exists (the mode of a pooler name never changes);
otherwise the catalog, read through the default primary with
`GetBackingConnection(tablegroup_id)`, which returns the connection of the
tablegroup if it is foreign or says the tablegroup is managed. The lookup takes
no shard: a foreign tablegroup is not sharded, and its connection hangs off the
tablegroup. A static leader and a pooler of the
default tablegroup are managed without a lookup. A pooler of any other
tablegroup must be given `--tablegroup-id`, the tablegroup's catalog id: one
started without it (or with 0) refuses to start, before it registers anything,
since it could not tell a foreign tablegroup from a managed one and would
register as a managed pooler for good. A read that fails is retried until it answers: the pooler waits, and
never starts as a managed pooler for want of an answer. The wait ends at once
with the error, and the pooler exits, on an answer that asking again does not
change: the request is refused (`INVALID_ARGUMENT`), the tablegroup is not in
the catalog (`NOT_FOUND`), the tablegroup cannot be served
(`FAILED_PRECONDITION`: it is being dropped, or its stored connection is not
one a pooler can front), or the reply says nothing. `UNAVAILABLE` and transport
errors are waited out, as the default primary may be starting or failing over. Once
it is known to be unmanaged, the flags of a pgctld-managed postgres
(`--pg-port`, `--pooler-dir`, `--socket-file`, `--pgctld-addr`, the pgBackRest
flags) are refused: at once if its topology record already says unmanaged,
otherwise when the catalog has said so.

### Foreign tablegroup tables

A foreign tablegroup's tables are rows of `multigres.tablegroup_table`, as any
tablegroup's are. `AlterForeignTableGroupTables` with `ADD` and `schemata`
writes them; with `DROP` and `all_tables` it deletes them. Any other request
(`ADD` with `all_tables` or `tables`, `DROP` with `schemata` or `tables`) is
`UNIMPLEMENTED`.

`ADD` also records what it was asked for in
`multigres.foreign_tablegroup_selector`: one row per selector, with a `kind`
and the names it carries. The members are the resolution; the selectors are
the intent, which a later check re-resolves (`migration.DiffSourceTables`) and
a future refresh will. A member does not point at the selector that produced
it. `kind` is validated in Go (`migration.TableSelector`), not in SQL, so a new
form needs no catalog format change: `all_tables` names no schema or table,
`schema` a schema, and `table` a schema and a table. Only `schema` is written
today, once per distinct schema. The selectors are deleted with the members by
`DROP`, and with the `multigres.foreign_tablegroup` row (`ON DELETE CASCADE`)
when the tablegroup's drop completes. They are not routing state: no snapshot
carries them, and writing them alone advances no version.

`ADD` first refuses a schema the external database reserves for itself or
that Multigres does (`migration.ReservedSchemaDetail`): `information_schema`,
a name that starts with `pg_`, and `multigres`. A superuser, or a role that may
use a catalog table's owner, would otherwise resolve catalog tables as its
own, or another session's temporary tables, and routing would send the
gateway's catalog queries to the external database.

`ADD` then reads the tablegroup, its connection and the schemas its
selectors name without locks, and checks that the tablegroup is foreign and
active, and that `caller_role` may use the connection (with
`migration.ConnectionUseDeniedSQL`, as `CreateForeignTableGroup` does). It
leaves out the named schemas the tablegroup already selects. When none is
left, it only locks the tablegroup and checks that nothing uses it, then
returns the member count with a notice. Otherwise it dials the external
database with the connection, as the connection's role, and resolves the
tables that role owns in the new schemas, without partitions and extension
members, which it reports separately, and the named schemas the database lacks
(`migration.ResolveSourceTables`), with a 60-second limit. This resolution
has a query of its own: the migrator's resolution of `*` keeps partitions. It
runs with an empty `search_path`, which leaves `pg_catalog` the only schema
searched: the external database's settings for the role could otherwise put a
schema of the role's ahead of `pg_catalog`, whose tables and operators would
then answer for the catalog's. Holding no catalog
lock while it talks to another server is the point of resolving first. Then,
in one catalog transaction under the catalog_state lock, it locks the
tablegroup row `FOR UPDATE`, checks that it is the same tablegroup (a drop and
re-create in between is `ABORTED`) and still active, and that no unfinished
operation refers to it. It then checks that it
selects none of the new schemas yet (one added in between is `ABORTED`), that
the members and the new tables together are at most 10,000, and that no
tablegroup has any of the new tables. Last, it inserts the new selectors and
tables, and invalidates cached plans. `DROP` takes the same lock, checks under it that
`caller_role` may use the connection and that nothing uses the tablegroup,
then deletes the selectors and the tables; deleting no table changes no
snapshot, not even the routing version. Neither reads the
connection `FOR KEY SHARE` as `CreateForeignTableGroup` does: there the lock
keeps a concurrent `DropConnection` from deleting the row before the insert
that references it, and here the tablegroup already references it, so
`DropConnection` refuses it. Unlike `CreateForeignTableGroup`, which reports a
connection the caller may not use as not existing, these name the tablegroup
and refuse with `PERMISSION_DENIED`, without naming the connection.

Refusals, by status and SQLSTATE:

| Case                                                  | gRPC status           | SQLSTATE at the gateway            |
| ----------------------------------------------------- | --------------------- | ---------------------------------- |
| A system, temporary or `multigres` schema             | `INVALID_ARGUMENT`    | `invalid_parameter_value`          |
| No tablegroup of the name                             | `NOT_FOUND`           | `undefined_object`                 |
| A managed tablegroup                                  | `INVALID_ARGUMENT`    | `wrong_object_type`                |
| Not active                                            | `FAILED_PRECONDITION` | `object_not_in_prerequisite_state` |
| The caller may not use the connection                 | `PERMISSION_DENIED`   | `insufficient_privilege`           |
| The external database cannot be reached or read       | `FAILED_PRECONDITION` | `object_not_in_prerequisite_state` |
| A named schema the external database does not have    | `FAILED_PRECONDITION` | `invalid_schema_name`              |
| A named schema with no table the role owns            | `FAILED_PRECONDITION` | `object_not_in_prerequisite_state` |
| A partitioned table                                   | `UNIMPLEMENTED`       | `feature_not_supported`            |
| A partition whose parent the resolution does not find | `UNIMPLEMENTED`       | `feature_not_supported`            |
| An unlogged table                                     | `UNIMPLEMENTED`       | `feature_not_supported`            |
| A table whose name has a dot or a newline             | `UNIMPLEMENTED`       | `feature_not_supported`            |
| More than 10,000 tables, with the members             | `RESOURCE_EXHAUSTED`  | `program_limit_exceeded`           |
| A table another tablegroup has                        | `ALREADY_EXISTS`      | `duplicate_object`                 |
| An unfinished operation uses it                       | `FAILED_PRECONDITION` | `object_in_use`                    |

`DropForeignTableGroup` refuses a foreign tablegroup that has tables, with a
hint to remove them with `ALTER FOREIGN TABLEGROUP ... DROP ALL TABLES`.

`migration.DiffSourceTables` compares the members with a fresh resolution of
the stored selectors: the tables the external database has that are not
members, and the members it no longer has. `CREATE MIGRATION` refuses an
import from a foreign tablegroup when either list is not empty, naming the
tables.

## Completion

A tablegroup **creation** is complete when every shard in its layout has a
pooler registered in topology that:

- carries the tablegroup's catalog id (`Multipooler.tablegroup_id`),
- is the routing primary of its shard (`routing_state.role == PRIMARY`),
- has serving status `SERVING`, and
- has lifecycle `ACTIVE`, or no lifecycle at all for a record written by an
  older pooler.

A **drop** is complete when no pooler record carrying the tablegroup's
catalog id remains in topology **and** no provision claim for the id is held.
A pooler that stops gracefully leaves its record behind marked shut down, and
one that crashes leaves it as it was, so the provisioner deleting the records
is part of what completes a drop. The claim covers the case the records
cannot: a provisioner that has created resources whose poolers have not
registered yet. Without it, a drop issued in that window would complete at
once, the tablegroup would vanish from the list before the provisioner ever
saw it `dropping`, and the resources would be orphaned. A tablegroup that was
never claimed completes as soon as its drop is recorded.

The tablegroup id is what keeps poolers of one incarnation of a name from
counting toward another, in both directions.

The check runs in a loop on the catalog primary (`tablegroup_loop.go`),
started by the multipooler service on the catalog shard and relaunched on
every reopen. It is level-triggered on purpose: every pass derives everything
from the catalog and a topology read, keeps nothing in memory between passes,
and so resumes after a failover or restart by running again. The first pass
runs immediately on start, then every three seconds. There is no topology
watch and no wake-up on a new operation; a pass with nothing pending is two
small queries over tiny tables and reads no topology, and a few seconds of
latency is invisible next to provisioning. Only the elected primary runs a
pass; any other pooler skips it.

When the rule holds, one catalog write finishes the change. Like every
catalog write it runs through `catalogStore.write` (`catalog_store.go`), which
locks `catalog_state` first, checks the snapshot the write would leave,
advances `catalog_state.routing_version`, commits, and publishes the new
version on the primary's health stream so gateways refetch their cached
snapshot at once. A creation flips the operation to `done` and the shards and
tablegroup to `active`. A drop deletes the shard and tablegroup rows and flips
the drop operation, if there is one, to `done`. In the same write, before it
commits, it deletes each shard's initialization claim from topology, which is
keyed by name and would otherwise stop the next tablegroup of that name from
bootstrapping. A claim that cannot be deleted rolls the write back, so the next
pass retries it; until the commit the `dropping` row keeps the name from being
reused, so no newer tablegroup's claim can be deleted. Topology is not part of
the transaction, so a write that fails after deleting claims leaves the
tablegroup `dropping` with claims missing. That is safe to stay in and to retry
from, on this primary or the next: `dropping` never goes back to `active`,
nothing is left to bootstrap under the name once no pooler carries the id and
the provision claim is released, and deleting a claim that is already gone is
not an error. The first statement is a
compare-and-set on the operation's or tablegroup's state, so a repeated or
concurrent completion finds nothing to do and advances nothing. Recording or
clearing a transient `last_error` goes through the same path and, touching
only operation rows, advances nothing. A demoted primary cannot commit because
its postgres is read-only, which is the writer fence.

A creation that has not completed within an hour is failed with that reason:
provisioning that has produced no serving shards in that long is stuck, and a
failed operation is inspectable and frees the name, where a pending one holds
it. Cancelling a creation sooner is `DROP TABLEGROUP` on it.

## Failure and cancellation

A creation fails when `cancel_requested` is set on its row. Failing marks the
operation `failed` with the reason and moves the tablegroup to `dropping`,
which tells the provisioner to remove whatever it provisioned. The rows are
deleted under the drop rule above, once no pooler record and no claim remain,
and that is what frees the name for a retry. The operation keeps its request,
so it stays inspectable.

A drop never fails: its teardown cannot be undone, so it stays `dropping`
until the provisioner finishes. Backups of the dropped shards are left in
place.

A transient error while checking either rule, such as topology being
unreachable, is recorded in the operation's `last_error`, once, and the next
pass tries again; the loop logs the outage when it starts and when it ends. It
does not fail the operation. A tablegroup dropping because its creation failed
has no drop operation to record on, and is covered by the log alone.

What this looks like from each side:

| Scenario                                                     | Behavior                                                                                                                                                                                                                                                                                                                                  |
| ------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Caller disconnects while waiting                             | The operation continues; `GetOperation` shows it                                                                                                                                                                                                                                                                                          |
| `DropTableGroup` while the tablegroup is still being created | The creation is cancelled and fails on the next pass, leaving the tablegroup `dropping`. The gateway then drops again and waits for the rows to go, so `DROP TABLEGROUP` succeeds only once the name is free. A cancel that lands before the completing write commits wins; one that lands after finds the tablegroup active and drops it |
| Catalog primary fails over                                   | The new primary's first pass resumes every pending operation                                                                                                                                                                                                                                                                              |
| Provisioner restarts                                         | It reconciles from the list; nothing in Multigres changes                                                                                                                                                                                                                                                                                 |
| Multiadmin or the catalog unreachable from the provisioner   | The provisioner must add nothing and remove nothing until a read succeeds                                                                                                                                                                                                                                                                 |
| Teardown never deletes the pooler records                    | The drop stays `dropping`, with `poolers_registered` showing what is left                                                                                                                                                                                                                                                                 |
| The provisioner never releases its claim                     | The drop stays `dropping` until the claim is released or an operator removes it, like a leaked Kubernetes finalizer                                                                                                                                                                                                                       |
| The list comes from a former primary that lags               | A change is delayed; nothing is removed, since absence is not a signal                                                                                                                                                                                                                                                                    |
| Duplicate `CreateTableGroup` or `DropTableGroup`             | The second caller gets the same operation                                                                                                                                                                                                                                                                                                 |
| Drop then recreate with the same name                        | The new id excludes the old poolers                                                                                                                                                                                                                                                                                                       |
