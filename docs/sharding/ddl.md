# Sharding DDL syntax

User-facing SQL for declaring shard layouts. The concepts (tablegroup, shard,
keyrange-id, sharding function) are defined in [design.md](design.md). This
document grows with the implementation: it currently covers tablegroups and
sharded tables. Secondary shard keys, reference tables and shard-index DDL
will be added when their syntax lands.

**Status:** the syntax below is parsed and deparsed by `go/common/parser`
(grammar in `postgres.y`, nodes in `ast/sharding.go`). `CREATE [FOREIGN]
TABLEGROUP`, `DROP [FOREIGN] TABLEGROUP`, and `CREATE TABLE` and `DROP TABLE`
of a [sharded table](#tables) execute in the gateway when it runs with
`--enable-tablegroup-ddl`; how tablegroup statements record intent, provision
and complete is in [tablegroup-operations.md](tablegroup-operations.md).
Without the flag, and for `ALTER TABLEGROUP`, the gateway rejects the
statement with `feature_not_supported` rather than forwarding it to postgres,
where it would fail with a syntax error. The rules below that go beyond syntax
(coverage, contiguity, protected objects, which shard key fits which table)
are not enforced by the grammar; the gateway and the catalog primary enforce
them.

Square brackets mark optional clauses; braces with `|` mark alternatives.
All existing PostgreSQL syntax remains available. The new keywords
(`TABLEGROUP`, `SHARD`, `SHARDS`, `RESHARD`) are unreserved: they still work
as column, table, and label names.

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

ALTER TABLEGROUP group_name RENAME TO new_name;

ALTER TABLEGROUP group_name
    RESHARD ('source_range' [, ...])
    INTO ('target_range' [, ...]);

DROP TABLEGROUP [IF EXISTS] group_name [RESTRICT | CASCADE];

DROP FOREIGN TABLEGROUP [IF EXISTS] group_name [RESTRICT | CASCADE];
```

Without `SHARDS`, a tablegroup has a single shard, `0-inf`, and is unsharded.
A tablegroup is sharded exactly when it has more than one shard.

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
form. See [tablegroup-operations.md](tablegroup-operations.md).

A tablegroup name is a lowercase DNS label: letters, digits and hyphens,
starting and ending with a letter or digit, at most 25 characters. The name is
reused as a Kubernetes resource name, a pooler flag and a backup path, so it is
held to the strictest of their rules.

`CREATE [FOREIGN] TABLEGROUP` and `DROP [FOREIGN] TABLEGROUP` require a superuser. Like
`CREATE DATABASE`, they cannot run inside a transaction block, a pipeline or a
function body, nor in a read-only session, which includes every session on the
gateway's replica-reads port. They return once the change is complete: for
`CREATE`, every shard has a serving primary; for `DROP`, every shard has been
torn down. Cancelling the statement only stops the wait; the change continues
as an operation on the catalog shard, which the statement's notices name. The
view `multigres.operations` shows it, and
`SELECT multigres.cancel_operation('<id>')` cancels it (see
[tablegroup-operations.md](tablegroup-operations.md)). If the statement fails
before it names its operation, for instance because the catalog primary is
failing over, the change may still have been recorded: running it again with
`IF NOT EXISTS` or `IF EXISTS` waits for it.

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
empty (no [sharded table](#tables) is in it) and named by no routing rule.
`CASCADE` drops its contained objects and recursively follows their
dependencies, using PostgreSQL dependency semantics; the gateway rejects it
with `feature_not_supported`. All applicable privilege and protected-object
checks must pass before execution. Dropping a tablegroup that is still being
created cancels the creation and, like any drop, returns once the name is
free again.

The default tablegroup is protected: it cannot be renamed, resharded, or
dropped. It houses the metadata tables and the database catalog (MUL-1783),
which the implementation locates by name and expects on a single shard.

## Tables

A table is placed in a tablegroup when it is created. Its **primary shard
key**, an ordered list of its columns given to a
[shard index](shard-indexes.md), decides which shard of the tablegroup each
row belongs to.

```sql
CREATE TABLE [IF NOT EXISTS] table_name (
    { column_definition | table_constraint } [, ...],
    PRIMARY SHARD KEY [key_name] (column_name [, ...]) [USING shard_index]
) TABLEGROUP group_name;

DROP TABLE [IF EXISTS] table_name [, ...] [RESTRICT | CASCADE];
```

`PRIMARY SHARD KEY` is a table element, written among the columns and
constraints. `TABLEGROUP` is the statement's last clause, after `WITH`,
`ON COMMIT` and `TABLESPACE`. The rest of the statement is PostgreSQL's
`CREATE TABLE`.

```sql
CREATE TABLE orders (
    id       bigint PRIMARY KEY,
    customer bigint NOT NULL,
    PRIMARY SHARD KEY (id)
) TABLEGROUP commerce;
```

The gateway creates `orders` on every shard of `commerce`, running the
statement there without its two sharding clauses, and records the table, its
key and the key's columns in the sharding catalog. The table does not exist on
the default tablegroup's shard.

- **Which tables are sharded.** A table with a `PRIMARY SHARD KEY` must name a
  tablegroup other than `"default"`, and a table in such a tablegroup must
  have a `PRIMARY SHARD KEY`, also when the tablegroup has a single shard.
  Every other table is a regular table in the default tablegroup, with or
  without `TABLEGROUP "default"`, and has no row in the sharding catalog.
- **The key's name** defaults to `<table>_shard_key`.
- **The shard index** defaults to `hash`, the only one a new database has. It
  takes one column. The index must exist and be active.
- **The key's columns** must be columns the statement defines. Each must be
  `NOT NULL` (a `PRIMARY KEY` column is), of a type the shard index maps (for
  `hash`: `smallint`, `integer`, `bigint`, `text`, `varchar`, `character`,
  `uuid`, `bytea`, and not a domain over one of them), and, for a text type,
  of a deterministic collation.
- **Privileges.** The statement needs what `CREATE TABLE` needs, on the
  tablegroup's shards as well: the schema and the caller's role must exist
  there with `CREATE` on the schema. Nothing creates them on a new
  tablegroup's shards yet.
- **Names.** A sharded table's name cannot be that of another relation in its
  schema, and the reverse: `CREATE TABLE`, `CREATE TABLE AS`, `SELECT INTO`,
  `CREATE VIEW`, `CREATE SEQUENCE`, `CREATE FOREIGN TABLE` and a rename fail
  with `duplicate_table` on a sharded table's name, or are skipped with a
  notice when they say `IF NOT EXISTS`. An unqualified name is resolved
  through the session's `search_path`, as PostgreSQL resolves it, so a
  temporary table may have a sharded table's name and hides it from its
  session. The rule is not applied to statements the gateway does not see: a
  table created inside a function or a `DO` block, or in the moment between
  another session's sharded `CREATE TABLE` and its `COMMIT`.

A sharded table cannot be `TEMPORARY` or `UNLOGGED`, partitioned
(`PARTITION BY`, `PARTITION OF`), inherit (`INHERITS`), be typed (`OF`), or
copy another table (`LIKE`). It cannot have a `serial` or identity column:
each shard would number its rows on its own. The sharding clauses are refused
in `CREATE FOREIGN TABLE`, in a `CREATE TABLE` inside `CREATE SCHEMA`, and in
a function body.

`DROP TABLE` of a sharded table drops it on every shard of its tablegroup and
removes it from the catalog. One statement drops sharded tables of one
tablegroup, or other tables, but not both.

### In a transaction

Both statements are transactional, as `CREATE TABLE` and `DROP TABLE` are in
PostgreSQL: in a transaction block they take effect at `COMMIT` and are undone
by `ROLLBACK`, by a later error in the transaction, and when the session
ends. Outside a transaction block each is its own transaction.

A transaction that creates or drops a sharded table holds the sharding
catalog's write lock from that statement until it ends. Other statements that
change the catalog (sharded table DDL in other sessions, `CREATE` and `DROP
TABLEGROUP`) wait for it, for about 10 seconds, and then fail, to be retried:
sharded table DDL with `cannot_connect_now`. So `DROP TABLEGROUP` cannot
overtake a table being created in the tablegroup. The catalog primary gives
such a transaction two minutes: past that it rolls the catalog change back,
and the transaction's `COMMIT` fails and rolls back everything else.

`COMMIT` first has the catalog primary check that the catalog change can still
commit, then commits the shards, then commits the catalog change. The three
steps are not atomic yet. If the session's `COMMIT` returns an error that says
the shards committed but the catalog may not have, or the commit fails on
some of several shards, the shards and the catalog can disagree about the
table. Running the statement again repairs it: `CREATE TABLE IF NOT EXISTS`
records the table and creates it on the shards that lack it, and `DROP TABLE
IF EXISTS` removes it from the catalog and from the shards that still have
it. Two-phase commit across the catalog and the shards will close this window.

Not supported yet in a transaction that creates or drops a sharded table:
`SAVEPOINT` (and the statement itself after a savepoint), and `PREPARE
TRANSACTION`. In an extended-protocol pipeline outside a transaction block,
the statement must be the first one of the pipeline.

### What else works on a sharded table

Nothing yet. The gateway does not route queries to tablegroup shards: a
`SELECT` or `INSERT` on a sharded table fails on the default tablegroup's
shard with `undefined_table`. DDL that names a sharded table (`ALTER TABLE`,
`CREATE INDEX`, `TRUNCATE`, `CREATE TRIGGER`, `DROP TRIGGER`, `GRANT`, a
foreign key that references it, and so on) is refused with
`feature_not_supported`, and so are
`DROP SCHEMA` and `ALTER SCHEMA ... RENAME` of a schema that has sharded
tables. Indexes and constraints are given in the `CREATE TABLE` statement.

Another gateway learns of a new sharded table when it next refreshes its copy
of the catalog, usually within a few seconds. Until then it does not apply the
name rules above to that table.
