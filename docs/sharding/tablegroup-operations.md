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
tables, with `FAILED_PRECONDITION`, and an active tablegroup in which an open
transaction is creating or dropping a table (see [Sharded table intents](#sharded-table-intents)).

The default tablegroup is seeded `active` at catalog creation, so creating it
is `ALREADY_EXISTS` like any other active tablegroup.

## Sharded table intents

A sharded `CREATE TABLE` or `DROP TABLE` runs in the client's transaction,
which holds the table on every shard of its tablegroup until it commits. Three
things follow:

- the catalog must not show a table the client then rolls back;
- two transactions must not both create a table of one name, or both drop one
  table, and find out only when the second commits;
- the tablegroup must not be dropped while the transaction is open.

The catalog holds no lock for the life of the client's transaction to get
these. It records an **intent**: a row of `multigres.table_intent` that says
what the statement will do and which transaction it runs in. The intent is
written when the statement runs, turned into the table's catalog rows when
the client commits, and deleted when it rolls back. Whatever would conflict
with it reads the intents in its own catalog write, and is refused at once.

The gateway runs no loop and retries nothing: it makes each call once, on the
path of the statement, the commit or the rollback. An intent whose
transaction ended without the gateway saying so stays until an
`AbortShardedTableChanges` call removes it: nothing finds it yet (see
[What is not covered](#what-is-not-covered)).

The gateway does not run sharded table DDL yet. The catalog side is in place
for it, and what follows includes what the gateway has to do.

### What an intent records

| Column                                                  | Meaning                                                                                                                                            |
| ------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `intent_id`                                             | What the gateway keeps for the statement, and names when it commits or aborts it                                                                   |
| `kind`                                                  | `create` or `drop`                                                                                                                                 |
| `schema_name`, `table_name`                             | The table                                                                                                                                          |
| `tablegroup_id`                                         | The table's tablegroup. `DropTableGroup` reads it                                                                                                  |
| `table_id`                                              | `drop` only: the registered table the statement removes                                                                                            |
| `shard_index_id`, `shard_key_name`, `shard_key_columns` | `create` only: the primary shard key, as it was checked when the statement ran                                                                     |
| `replaces_intent_id`                                    | `create` only: the `drop` intent of the same transaction that frees the name (see [Statements in one transaction](#statements-in-one-transaction)) |
| `shard_id`, `xact_id`, `xact_start_usec`                | The client's transaction, as one shard of the tablegroup knows it: the shard, the transaction's id there, and when it began there                  |
| `coordinator_term`, `leader_subterm`                    | The consensus rule that shard was served under, as the gateway knew it when the statement ran                                                      |
| `created_at`                                            | When the intent was written, for whoever looks at one that stayed                                                                                  |

A partial unique index allows one `create` intent for a name, and another one
`drop` intent for a table.

Intents are in a table of their own, not a state of `tablegroup_table` rows. A
transaction may drop a table and create another of its name, so the table
that is registered and the one that is pending exist at once, under a name
the table has unique. And a routing snapshot reads `tablegroup_table` whole:
no reader has to know to leave pending rows out.

An intent is not part of the routing snapshot. Writing or deleting one
advances neither `routing_version` nor `plan_epoch`, so no gateway reloads
for it.

The transaction and the rule are recorded so that the shard can be asked what
became of a transaction that ended without removing its intent. So far the
catalog only compares the transaction, to tell a transaction's own intents
from another's.

### The calls

All three go to the catalog primary, and each is one catalog write, like every
other: it takes the `catalog_state` lock, so nothing it reads changes before
it writes.

**`BeginShardedTableChange`** records the intent of one statement. The request
has the registration or the removal, and the client's transaction. The call
makes every check the catalog can make, so that a statement fails before the
client commits, not as it does:

- A registration is refused if a table of the name is registered
  (`duplicate_table`), unless the statement says `IF NOT EXISTS` and the table
  is in the same tablegroup, where the statement is a no-op on the shards
  too: the call then returns intent id 0 and records nothing. A table that
  another transaction is dropping is not skipped: the call is refused as for
  any table in use (below), because the shards would create the table once
  the drop commits. The tablegroup must exist, be active and be managed, and
  cannot be the default one. The shard index must exist, be active, and take
  the key's columns.
- A removal names the table by the id the gateway's snapshot has for it, and
  is refused with `ABORTED` if the catalog has no table of that name and id.
- Either is refused with `ABORTED` unless the shards the statement runs on
  are exactly the tablegroup's active shards. A gateway that planned on a
  snapshot the catalog has moved on from would otherwise leave a shard with a
  table the others lack.
- A table that an intent of **another** transaction is creating or dropping
  is refused at once, with `FAILED_PRECONDITION` and an `object_in_use`
  (`55006`) diagnostic. The call does not wait for that transaction: it holds
  the `catalog_state` lock, and the transaction may never end.
- An intent of the **same** transaction is the caller's own: this call again
  after its answer was lost, or the statement of a savepoint the client
  rolled back to. A registration takes its place, under a new intent id that
  the gateway keeps instead of the earlier one, and a removal, which says
  nothing but which table, is answered with the id of the intent there is.

**`CommitShardedTableChanges`** is called once the gateway has committed the
client's transaction on the shards. It lists the transaction's intents, in
the order of their statements, and the transaction. In one write it applies
each intent (a `create` inserts the `tablegroup_table`, `shard_key` and
`shard_key_column` rows, a `drop` deletes them), deletes them, deletes every
other intent of the same transaction, and advances `routing_version` and
`plan_epoch` once. If any listed intent is not recorded the call is
`NOT_FOUND` and nothing is applied: a transaction's tables are registered
together or not at all. The write does not stop when its caller stops
waiting.

**`AbortShardedTableChanges`** deletes intents: the ones listed, and every
intent of the transactions listed. An intent that is already gone is skipped,
so the call can be repeated. It changes no snapshot.

### What the gateway does

1. **At the statement.** In the client's transaction on the first of the
   tablegroup's active shards, in range order, the gateway reads the
   transaction's identity:

   ```sql
   SELECT pg_current_xact_id()::text,
          (extract(epoch FROM transaction_timestamp()) * 1000000)::bigint
   ```

   Any role may run it. `pg_current_xact_id()` gives the transaction an id if
   it had none and returns the top-level transaction's id inside a savepoint,
   so every statement of a transaction reads the same pair. The gateway sends
   it with the shard's name and the consensus rule it knows the shard's
   primary to serve under, and keeps the intent id it gets back. A refusal
   fails the statement.

   The catalog needs the transaction to be open, with its id, when the call
   is made, and no more than that. Calling before the statement runs on the
   shards has the advantage that a name another transaction is creating is
   refused at once, where the shards would make the statement wait for that
   transaction.

   An answer of intent id 0, to an `IF NOT EXISTS` of a registered table,
   means the catalog expects the statement to change nothing. The gateway
   then requires every shard to skip the statement, which PostgreSQL reports
   with the notice `relation ... already exists, skipping` (`42P07`), and
   fails the statement if any shard created the table. A transaction can
   drop the table between the call and the statement, and a table the shards
   then create has no intent to make it the catalog's.

2. **At `COMMIT`.** The gateway commits the shards, then calls
   `CommitShardedTableChanges` with the intents it kept and the transaction,
   and answers the client. If the call fails, the transaction is committed
   on the shards and the catalog has not followed; see
   [What is not covered](#what-is-not-covered).

3. **At `ROLLBACK`**, or when the transaction fails, the gateway calls
   `AbortShardedTableChanges` with the transaction. If the call fails, or the
   gateway is gone, the intents stay; see
   [What is not covered](#what-is-not-covered).

4. **At `ROLLBACK TO SAVEPOINT`.** The gateway calls
   `AbortShardedTableChanges` with the intents of the statements that were
   rolled back. If the call fails, those intents stay until the transaction
   ends, which harms nothing: a statement the client runs again takes the
   place of the intent it left, the commit deletes every intent of the
   transaction that it does not list, and a rollback deletes them all.

### Statements in one transaction

| The client runs                                     | The gateway calls                                                                                                                                                                                          |
| --------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `CREATE TABLE t`, then `DROP TABLE t`               | `Abort` of the `create` intent. The table was never registered, so there is nothing to remove                                                                                                              |
| `DROP TABLE t`, then `CREATE TABLE t`               | `Begin` of the removal, then `Begin` of the registration with `replaces_intent_id` set to the removal's intent. At commit the removal is listed before the registration, or the call is `INVALID_ARGUMENT` |
| The same, then `ROLLBACK TO` before the `DROP`      | `Abort` of the removal. The registration goes with it: `replaces_intent_id` is a foreign key with `ON DELETE CASCADE`, so no `create` intent is left waiting for a name that will not be freed             |
| `CREATE TABLE IF NOT EXISTS t`, with `t` registered | `Begin` returns 0: nothing to commit or abort. Every shard must skip the statement, or it fails                                                                                                            |
| The same, while another transaction is dropping `t` | `Begin` is refused with `object_in_use`, as for any table in use                                                                                                                                           |
| `DROP TABLE t`, then `CREATE TABLE IF NOT EXISTS t` | As for `DROP TABLE t`, then `CREATE TABLE t`: the statement creates the table, so the registration names the removal. Without `replaces_intent_id` the call is `INVALID_ARGUMENT`                          |
| `CREATE TABLE IF NOT EXISTS t`, twice               | One `Begin`. The second statement is a no-op on the shards, and the gateway already has the intent                                                                                                         |
| Tables in two tablegroups                           | An intent per statement, each naming the transaction on the first shard of its own tablegroup. One `Commit`, or one `Abort`, lists them all                                                                |

### DROP TABLEGROUP

`DropTableGroup` refuses a tablegroup that has an intent, as it refuses one
that has a table: at once, with `FAILED_PRECONDITION` and an `object_in_use`
(`55006`) diagnostic, as PostgreSQL refuses to drop a database that has
sessions. It does not wait, for the reason `BeginShardedTableChange` does
not. A statement that arrives after the drop is told the tablegroup is not
active, before it has created anything.

The shards a statement runs on are checked when it runs, not again at the
commit. Whatever changes which shards of an active tablegroup are active, as
a reshard will, must therefore treat an intent as `DropTableGroup` does:
refuse to start while the tablegroup has one, and move the tablegroup out of
`active` so that no new one is recorded.

### What is not covered

- **The commit is not atomic.** The gateway commits the shards and then the
  catalog. If the second step fails, the shards have a table the catalog
  lacks, or lack one it has, until someone repeats the call. The intent
  stays and keeps the name held. Closing this is the job of two-phase commit,
  in which committing the intent becomes one of the transaction's
  participants.
- **Intents nobody removed.** An intent outlives its transaction when the
  gateway died, when its connection to the shard broke, or when the `Abort`
  call failed. It then holds the table's name and its tablegroup until an
  `AbortShardedTableChanges` call names it. Finding such intents is not built
  yet.
- **Checks the catalog cannot make.** That the key column exists, is
  `NOT NULL` and has a type the shard index accepts is left to the gateway,
  which sees the statement.
- **Names the catalog does not place.** A table without a shard key has no
  catalog row, and the gateway sends the statements that name it to the home
  tablegroup. The catalog does not know its name, so the registration of a
  sharded table of that name is not refused. Once it commits, every statement
  that names the table goes to the new, empty one. The other table is still
  in the home tablegroup, and is reached again when the sharded one is
  dropped. Only the gateway can see this, by looking for a relation of the
  name in the home tablegroup before it calls `BeginShardedTableChange`. That
  narrows the window and does not close it: a table created there at the same
  moment is not seen. It is a follow-up, with the gateway's side of the DDL.

### The design that was not chosen

Before this one, a transaction held its tablegroup with a row lock: a
`SECURITY DEFINER` function took `FOR SHARE` on the tablegroup's row in the
client's transaction on the catalog shard, and `DropTableGroup` asked for it
`NOWAIT`. That needed a transaction on the catalog shard for as long as the
client's was open, a function any role could call, and every catalog writer
to know which lock strength to use so as not to wait for a client. It also
reserved no name: two transactions could create the same table and learn of
it at the second commit.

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
| `DropTableGroup` while the tablegroup has a table intent     | Refused at once with `object_in_use`; the caller retries once the transaction has ended                                                                                                                                                                                                                                                   |
| Duplicate `CreateTableGroup` or `DropTableGroup`             | The second caller gets the same operation                                                                                                                                                                                                                                                                                                 |
| Drop then recreate with the same name                        | The new id excludes the old poolers                                                                                                                                                                                                                                                                                                       |
