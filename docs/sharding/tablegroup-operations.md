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
It serves six RPCs on the pooler manager service:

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
- `GetOperation(id)` returns the operation's state. Progress is read from
  topology at call time: `shards_serving` for a creation,
  `poolers_registered` for a drop.
- `ListTableGroups()` returns every non-default tablegroup, in any state, with
  its shard layout, catalog id and, for a foreign tablegroup, its
  `connection`: `creating` and `active`
  ones for the provisioner to provision, `dropping` ones for it to remove.

All six need the elected primary of the catalog shard: postgres out of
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
tables, with `FAILED_PRECONDITION`, and an active tablegroup that an open
transaction holds (see [Tablegroups held by a transaction](#tablegroups-held-by-a-transaction)).

The default tablegroup is seeded `active` at catalog creation, so creating it
is `ALREADY_EXISTS` like any other active tablegroup.

## Tablegroups held by a transaction

A sharded `CREATE TABLE` or `DROP TABLE` runs in the client's transaction,
which holds the table on every shard of its tablegroup until it commits. Two
things follow: the catalog must not show a table the client then rolls back,
and the tablegroup must not be dropped while the transaction is open.

**Nothing is written to the catalog before the commit.** The gateway keeps the
tables a transaction created and dropped, and sends them to the catalog
primary in one `ChangeShardedTables` call as it commits the transaction. The
call is one catalog write, like every other: it takes the `catalog_state`
lock, checks each change against the catalog, writes the rows, advances
`routing_version` and `plan_epoch` once, and commits. A transaction that rolls
back sends nothing.

**The transaction holds the tablegroup with a row lock.** Before the
statement runs on the shards, the gateway calls
`multigres.lock_tablegroup(name)` in the client's transaction on the catalog
shard. The function takes a shared row lock (`FOR SHARE`) on the tablegroup's
row and on the rows of its active shards, which lasts until that transaction
ends, and returns those shards.

- Any number of transactions hold a tablegroup at once, so sharded DDL in one
  transaction never waits for another's.
- `DropTableGroup` locks the row `FOR UPDATE NOWAIT`. While any transaction
  holds the tablegroup it is refused at once with `FAILED_PRECONDITION` and
  an `object_in_use` (`55006`) diagnostic, as PostgreSQL refuses to drop a
  database that has sessions. It does not wait: it has the `catalog_state`
  lock by then, and waiting would stop every other catalog write, the one the
  holding transaction makes as it commits included.
- The lock needs no release and no expiry. It ends with the transaction,
  whether that commits, rolls back, or loses its connection, and with the
  catalog primary if that fails over, which also ends the client's
  transaction there. `ChangeShardedTables` cannot tell whether its caller
  still holds the tablegroup, so the gateway commits the shards only while
  its transaction on the catalog shard is still open, and fails the client's
  commit otherwise.
- The function raises `undefined_object` for a tablegroup that does not
  exist, `object_not_in_prerequisite_state` for one that is not active, and
  `wrong_object_type` for a foreign one, so a statement fails before it has
  created anything.

The function is `SECURITY DEFINER`, because the catalog tables have no
grants, and any role may call it. A caller gets that one lock, and learns
whether a tablegroup of that name exists, its state if it is not active, and
the names of its active shards; it reads nothing else of the catalog. With
the lock, a role can keep a managed tablegroup from being dropped for as long
as it keeps a transaction open, whether or not it may create tables there.
The function does not check a privilege because the catalog shard has none
to check: the table, and the schema it is created in, are on the
tablegroup's shards.

Every catalog writer that locks a tablegroup's row while a transaction may
hold it takes `FOR SHARE` (`ChangeShardedTables`, and `CreateTableGroup` on a
name that exists), or `FOR UPDATE NOWAIT` if it has to change the row
(`DropTableGroup`). A plain `FOR UPDATE` would wait for the client, with the
`catalog_state` lock held.

The same goes for an operation that changes which shards of an active
tablegroup are active, as a reshard will: it first moves the tablegroup's row
out of `active`, under `FOR UPDATE NOWAIT`, so it is refused while a
transaction is creating or dropping a table there, and a transaction that
arrives during it is told the tablegroup is not active. The locks on the shard
rows are the backstop for an operation that does not: the active shards cover
the whole keyspace, so it cannot change them without updating or deleting a
row some transaction holds.

Both locks are also what makes the returned shards right under `REPEATABLE
READ`, where a plain read returns the shards as they were when the transaction
took its snapshot. A locking read of a row that has changed since raises
`serialization_failure` instead, so a transaction that began before the
tablegroup or its shards changed is told to retry.

A transaction that holds a tablegroup also holds table-level locks on
`multigres.tablegroup`, `multigres.shard` and `multigres.foreign_tablegroup`
until it ends. They are weak ones, which no read or write of those tables
waits for, but a change of a table's shape does, and the catalog ensure makes
those (see [catalog-schema.md](catalog-schema.md)). The ensure runs before a
pooler serves as the primary, and a pooler that restarts ends every
transaction that went through it, so the transaction of a client on the
primary port is never in its way. One that reached PostgreSQL another way can
be: a session connected to it directly, or one on the replica-reads port that
called the function on a pooler whose PostgreSQL had left recovery and that
was not serving as the primary yet. An ensure that alters one of the three
tables waits its 1s `lock_timeout` behind such a transaction, fails, and is
retried until the transaction has ended, as it is behind any long reader of a
catalog table.

The catalog write is not atomic with the shards: the gateway commits the
shards first and calls `ChangeShardedTables` after, so a failure between the
two leaves tables on the shards that the catalog does not have. The call does
not stop when its caller stops waiting, to keep that window to the catalog
write itself, and a call whose answer was lost can be repeated: a removal
names the table by its catalog id, and a registration the catalog already
has, exactly, changes nothing. A repeated registration is wrong in one case,
when another transaction dropped the table between the call and its repeat:
the table is registered again. Closing these is left to two-phase commit.

The gateway does not run sharded table DDL yet; the catalog side above is in
place for it.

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
catalog write it runs through `writeCatalog` (`routing_snapshot.go`), which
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
| `DropTableGroup` while a transaction holds the tablegroup    | Refused at once with `object_in_use`; the caller retries once the transaction has ended                                                                                                                                                                                                                                                   |
| Duplicate `CreateTableGroup` or `DropTableGroup`             | The second caller gets the same operation                                                                                                                                                                                                                                                                                                 |
| Drop then recreate with the same name                        | The new id excludes the old poolers                                                                                                                                                                                                                                                                                                       |
