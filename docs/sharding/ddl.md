# Sharding DDL syntax

User-facing SQL for declaring shard layouts. The concepts (tablegroup, shard,
keyrange-id, sharding function) are defined in [design.md](design.md). This
document grows with the implementation: it currently covers tablegroups.
Table placement and shard keys will be added when their syntax lands.

**Status:** the syntax below is parsed and deparsed by `go/common/parser`
(grammar in `postgres.y`, nodes in `ast/sharding.go`). `CREATE [FOREIGN]
TABLEGROUP`, `DROP [FOREIGN] TABLEGROUP` and `ALTER FOREIGN TABLEGROUP ...
ADD TABLES IN SCHEMA` and `... DROP ALL TABLES` execute in the gateway when it
runs with
`--enable-tablegroup-ddl`; how they record intent, provision and complete is
in [tablegroup-operations.md](tablegroup-operations.md). Only `CREATE
TABLEGROUP` works end to end today: the catalog primary does not implement the
`DropTableGroup` RPC yet, so `DROP TABLEGROUP` passes the gateway's checks and
then fails with `feature_not_supported`. What this document says about
dropping is the intended behavior. Without the flag,
and for `ALTER TABLEGROUP`, the gateway rejects the statement with
`feature_not_supported` rather than forwarding it to postgres, where it would
fail with a syntax error. The rules below that go beyond syntax (coverage,
contiguity, protected objects) are not enforced by the grammar; the catalog
primary enforces them.

Square brackets mark optional clauses; braces with `|` mark alternatives.
All existing PostgreSQL syntax remains available. The new keywords
(`TABLEGROUP`, `SHARDS`, `RESHARD`) are unreserved: they still work as
column, table, and label names.

## Tablegroups

A tablegroup owns a shard map shared by its member tables. Names are local to
the current database. Each database starts with a tablegroup named `default`.
Because `DEFAULT` is a reserved word, that tablegroup is always written
quoted: `"default"`.

```sql
CREATE TABLEGROUP [IF NOT EXISTS] group_name
    [SHARDS ('range' [, ...])];

CREATE FOREIGN TABLEGROUP [IF NOT EXISTS] group_name
    CONNECTION connection_name;

ALTER FOREIGN TABLEGROUP group_name ADD TABLES IN SCHEMA schema_name [, ...];

ALTER FOREIGN TABLEGROUP group_name DROP ALL TABLES;

ALTER TABLEGROUP group_name RENAME TO new_name;

ALTER TABLEGROUP group_name
    RESHARD ('source_range' [, ...])
    INTO ('target_range' [, ...]);

DROP TABLEGROUP [IF EXISTS] group_name [RESTRICT | CASCADE];

DROP FOREIGN TABLEGROUP [IF EXISTS] group_name [RESTRICT | CASCADE];
```

Without `SHARDS`, a tablegroup has a single shard, `0-inf`, and is unsharded.
A tablegroup is sharded exactly when it has more than one shard.

`CREATE TABLEGROUP` is refused while an import is unfinished: a migration from
a foreign tablegroup that is not yet finished or cancelled. An import copies
the source's schemas into the default tablegroup only. The error is
`object_not_in_prerequisite_state` (`55000`), and its hint says to finish the
import with `DROP MIGRATION`, or cancel it with `DROP MIGRATION ... FORCE`,
first. `CREATE FOREIGN TABLEGROUP` is still allowed.

A foreign tablegroup is served by the external database that
`connection_name` names, a connection created with `CREATE CONNECTION`,
instead of postgres instances of its own. It has one shard, `0-inf`, and no
`SHARDS` clause. The connection must exist, be one the caller's role may use
(as for `CREATE MIGRATION`), name one server, serve the database the cluster
serves, and not already serve another foreign tablegroup. The default
tablegroup is never foreign, and the connection cannot be dropped while a
foreign tablegroup uses it. `IF NOT EXISTS` finds a
managed tablegroup of the name, or a foreign one on another connection, an
error, not a skipped statement. `DROP TABLEGROUP` refuses a foreign
tablegroup and `DROP FOREIGN TABLEGROUP` a managed one (`wrong_object_type`),
as `DROP TABLE` and `DROP FOREIGN TABLE` do. `ALTER TABLEGROUP` has no foreign
form; `ALTER FOREIGN TABLEGROUP` only changes which of the external database's
tables belong to the tablegroup (see
[Foreign tablegroup tables](#foreign-tablegroup-tables)). See
[tablegroup-operations.md](tablegroup-operations.md).

A foreign tablegroup is the source of an import:
`CREATE MIGRATION name FROM group_name INTO default` copies the external
database into the default tablegroup. See
[the migration SQL interface](../migration/migrator_sql_interface.md#migrations).

A migration imports the foreign tablegroup's tables, the ones
`ALTER FOREIGN TABLEGROUP ... ADD TABLES IN SCHEMA` registered, so its `FOR` clause
can only be `ALL TABLES`. A foreign tablegroup without tables is refused with
`object_not_in_prerequisite_state` and a hint to add them. `CREATE MIGRATION`
also resolves the tablegroup's recorded schemas again and compares the result
with its tables. If the external database has tables the tablegroup lacks, or
lacks tables the tablegroup has, the migration is refused with
`object_not_in_prerequisite_state`, naming those tables, and a hint to run
`DROP ALL TABLES` then `ADD TABLES IN SCHEMA` with the same schemas.

The import copies the schemas the tables are in, whole: every object in them,
with owners and privileges. Each must be absent from the default tablegroup or
empty there, and `CREATE MIGRATION` tries the copy and rolls it back first, so
a copy the default tablegroup cannot apply is refused before anything is
recorded (see [the migration SQL interface](../migration/migrator_sql_interface.md#notes)).

The tables stay members of the foreign tablegroup until the import's cutover.
`CREATE MIGRATION` moves none, and neither does cancelling the migration
(`DROP MIGRATION ... FORCE`).

`CREATE MIGRATION` makes the foreign tablegroup the database's home
tablegroup, so the external database serves the statements sent to the gateway
while the import runs. It is refused while the default tablegroup has tables of
its own. Cancelling the migration leaves the foreign tablegroup the
home, so the external database keeps serving everything it served before. From
there, `CREATE MIGRATION` can import the same tablegroup again; an import from
another one is refused. `DROP FOREIGN TABLEGROUP` makes the default tablegroup
the home.

Ending an import never drops, truncates or changes the external database's
tables. `DROP MIGRATION` removes only the publication and slot the import
added there; the data stays until the operator removes it.

From `CREATE MIGRATION` until `DROP MIGRATION`, the gateway refuses
statements that change the database's schema, with
`object_not_in_prerequisite_state`: the import's replication does not carry
them. It also refuses statements that change roles, because a role must be the
same on the default tablegroup, where the gateway authenticates clients, and on
the source, and a role statement reaches only one of them. It still runs
queries, data changes, temporary objects, `SET ROLE`, and the migration,
connection and tablegroup statements. The checks are best effort. A gateway sees
the import only once its catalog snapshot has caught up with `CREATE MIGRATION`,
and it does not see a schema or role change made inside a function, a procedure
or a `DO` block.

After a cancelled import, schema changes run on the external database again.
Role changes stay refused while the foreign tablegroup is the home, because
clients still log in against the default tablegroup.

A tablegroup name is a lowercase DNS label: letters, digits and hyphens,
starting and ending with a letter or digit, at most 25 characters. The name is
reused as a Kubernetes resource name, a pooler flag and a backup path, so it is
held to the strictest of their rules.

`CREATE [FOREIGN] TABLEGROUP`, `DROP [FOREIGN] TABLEGROUP` and
`ALTER FOREIGN TABLEGROUP` require a superuser. Like
`CREATE DATABASE`, they cannot run inside a transaction block, a pipeline or a
function body, nor in a read-only session, which includes every session on the
gateway's replica-reads port. They return once the change is complete: for
`CREATE`, every shard has a serving primary; for `DROP`, every shard has been
torn down. Cancelling the statement only stops the wait; the change continues
as a row of `multigres.operation` on the catalog shard (the statement's
notices call it `multigres.operations`, which does not exist yet). The table
has no `PUBLIC` grant; the operation is read with the catalog primary's
`GetOperation` RPC. If the statement fails before it
names its operation, for instance because the catalog primary is failing over,
the change may still have been recorded: running it again with `IF NOT EXISTS`
or `IF EXISTS` waits for it.

Ranges use `lower-upper` notation, with hexadecimal boundaries and an
exclusive upper bound. `0-inf` covers the entire keyspace. A shard map must
cover the keyspace without gaps or overlaps.

`RESHARD` replaces a contiguous range of active shards with new shards that
cover exactly the same range, for example
`RESHARD ('10-30', '30-40') INTO ('10-20', '20-40')`. Splits and merges are
special cases.

- Resharding a tablegroup's single shard (`RESHARD ('0-inf') INTO (...)`)
  makes it sharded. It is rejected unless every member table has a primary
  shard key.
- Merging a sharded tablegroup back into `0-inf` makes it unsharded again.
  Its tables keep their shard keys.
- The default tablegroup can never be resharded (see below).

`IF NOT EXISTS` and `IF EXISTS` behave as in PostgreSQL: the statement is a
no-op with a notice instead of an error.

`DROP TABLEGROUP` defaults to `RESTRICT`, requiring the tablegroup to be
empty. `CASCADE` drops its contained objects and recursively follows their
dependencies, using PostgreSQL dependency semantics; the gateway rejects it
with `feature_not_supported`. A foreign tablegroup with tables is not empty:
`DROP FOREIGN TABLEGROUP` refuses it with `object_not_in_prerequisite_state`
and a hint to run `ALTER FOREIGN TABLEGROUP ... DROP ALL TABLES` first, which
leaves the external database's tables where they are. It also refuses one that a
migration uses, with `object_in_use`. All applicable privilege and protected-object
checks must pass before execution. Dropping a tablegroup that is still being
created cancels the creation and, like any drop, returns once the name is
free again.

The default tablegroup is protected: it cannot be renamed, resharded, or
dropped. It houses the metadata tables and the database catalog (MUL-1783),
which the implementation locates by name and expects on a single shard.

### Foreign tablegroup tables

A foreign tablegroup's tables are the external database's tables that route to
it. They are recorded in the catalog as the tablegroup's members, by schema
and table name, and are read from the external database, never created there.

`ALTER FOREIGN TABLEGROUP group_name ADD TABLES IN SCHEMA schema_name [, ...]`
connects to the external database as the connection's role and registers
every table that role owns (directly or through a role it is a member of) in
the named schemas. A schema named twice counts once. A partition is not a
table of its own here: its rows belong to its parent, so the resolution leaves
partitions out. The resolution is live: the set follows the role, so a change
to the connection's user or to who owns a table changes what the next `ADD`
finds. Tables in those schemas that the role does not own are left out, and a
notice names them. A superuser counts as an owner of every table, so with a
superuser connection role the set is every table in the schema, whoever owns
it. Tables that belong to an extension are the extension's,
not the application's: they are left out too, and a notice names them. The
catalog also records the named schemas, so the set can be resolved again later
from what was asked for.

`ADD` adds schemas, and each schema is all or nothing:

- A named schema the tablegroup already has is skipped, and a notice names it.
  An `ADD` that names only such schemas changes nothing. Tables created in a
  schema since its `ADD` are not picked up: to pick them up, run
  `DROP ALL TABLES` and then `ADD TABLES IN SCHEMA` again.
- It refuses a system schema (`pg_catalog`, `information_schema`, or any
  other name that starts with `pg_`, such as `pg_toast`), a temporary schema
  (`pg_temp_N`), and the `multigres` schema, before it connects
  (`invalid_parameter_value`), as `ALTER PUBLICATION ... ADD TABLES IN SCHEMA`
  refuses the system and temporary ones.
- It refuses the whole set, registering nothing, when a named schema does not
  exist on the external database (`invalid_schema_name`), when it finds a
  partitioned table, or a partition whose parent it does not find, which it
  names (`feature_not_supported`; partitioned tables are not supported yet),
  when it finds an unlogged table, which logical replication cannot carry
  (`feature_not_supported`), when a named schema has no table the role owns
  (`object_not_in_prerequisite_state`), when the tablegroup would have more
  than 10,000 tables (`program_limit_exceeded`), or when it finds a table
  another tablegroup already has (`duplicate_object`).
- `DROP ALL TABLES` removes every member, and the recorded schemas, and leaves
  the external tables untouched.

Neither form runs while the tablegroup is in use: while an operation that has
not finished, such as a migration, refers to it (`object_in_use`). This holds
even for an `ADD` that would change nothing. Both run only on an active foreign
tablegroup and refuse a managed one (`wrong_object_type`). Like `CREATE FOREIGN TABLEGROUP`, both also
require the caller's role to be one that may use the tablegroup's connection
(`insufficient_privilege`); a superuser always may. The other forms parse, as
in `ALTER PUBLICATION`, but are refused with `feature_not_supported`: `ADD ALL
TABLES`, `ADD TABLE name [, ...]`, `ADD TABLES IN SCHEMA CURRENT_SCHEMA`
(the gateway session's schema says nothing about the external database), and
`DROP` with a list of tables or schemas. The statement returns once the catalog
records the change; there is no operation to wait for.

Registering a table does not by itself make multigres see every write to it.
In this version every writer of a foreign tablegroup's tables, DDL included,
must go through the gateways; a client that writes to the external database
directly is not supported.
