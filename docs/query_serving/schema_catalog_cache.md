# Schema catalog cache

The gateway keeps a copy of the user schema: for each tablegroup of each
database, the relations with their columns, indexes and constraints. The
gateway's query planner will resolve names and types against it. Nothing reads
it yet, so it is off by default and switched on per gateway with
`--enable-schema-catalog` (or `MT_ENABLE_SCHEMA_CATALOG=true`), read once at
startup.

The builtin catalog (types, functions, operators, casts and collations from
PostgreSQL's `.dat` files, `go/common/pgcatalog`) is compiled into the gateway
and is not part of this cache.

## How the catalog is loaded

The gateway loads a catalog with the `GetSchemaCatalog` manager RPC of a
primary pooler. The pooler answers from one `REPEATABLE READ, READ ONLY`
transaction on its admin pool:

1. it pins the settings that change how PostgreSQL prints catalog text
   (`search_path`, `DateStyle`, `TimeZone`, ...), local to the transaction;
2. it computes the schema token, with the statement the schema tracker uses;
3. it reads the relations, columns, indexes and constraints.

The response is `{ schema_token, relations, consensus_rule }`. It covers the relations the
token covers: ordinary and partitioned tables, views, materialized views and
foreign tables, outside the `pg_*` schemas, `information_schema` and the
`multigres` schema. The filter is one SQL fragment shared by the token and the
read (`go/services/multipooler/internal/schematracker`).

Everything is identified by name. A relation has a different OID on each
shard, so none is returned. A column's type and collation OIDs are returned,
and mean the same on every shard only for builtin objects; a column whose type
OID is 16384 or above (an enum, a domain, a composite, an extension's type) is
marked as not builtin.

The rows come from the transaction's snapshot. The texts PostgreSQL deparses
(`pg_get_indexdef`, `pg_get_constraintdef`, `pg_get_viewdef`, `pg_get_expr`,
`format_type`) come from its catalog caches, which see every commit. DDL that
commits during the read can therefore show in those texts without being in
the response's token. The tracker's next token differs, and the gateway loads
again.

Only a managed pooler that is the elected primary of its shard serves the RPC.
Any other managed pooler answers `FAILED_PRECONDITION`. An unmanaged pooler
runs no schema tracker and does not serve it.

### Why a manager RPC

The design first said the gateway would load the catalog "through the existing
query path". That path runs every statement as the user of a client
connection, and a background loader has none. The catalog is loaded as the
sharding catalog is: by a manager RPC that runs on the pooler's admin pool.
This also lets the pooler compute the token in the transaction that reads the
rows, so every response says which token it corresponds to.

## When the catalog is reloaded

A primary pooler publishes a schema token on its health stream
(`StreamPoolerHealthResponse.schema_token`), recomputed every
`--schema-token-interval`. A token is opaque and comparable only with other
tokens of the same pooler.

A tablegroup's catalog is loaded from the primary of its **source shard**: its
first active shard in range order in the sharding catalog, which is its only
shard when the tablegroup is not sharded. A health report schedules a load of
the pooler's tablegroup when all of these hold:

- the pooler is a live routing primary, and not of a shard other than the
  tablegroup's source shard. While the sharding catalog does not yet say which
  shard that is, a primary of any shard schedules the load, which is retried
  until the sharding catalog says it;
- the token is not empty;
- the pooler is not the primary under a consensus rule older than the one the
  installed catalog's pooler was the primary under. While a failover is under
  way two poolers can both report as the primary; the one under the older rule
  is no longer it;
- the installed catalog was not loaded from this pooler at this token.

So a changed token loads, and so does the token of a pooler the catalog was
not loaded from, which is how a failover loads from the new primary. Reports
of other shards and of replicas are ignored.

The gateway remembers no reports: each one is compared with the installed
catalog only. A response is installed unless one of these holds:

- the installed catalog came from the same pooler at the same token. So a
  report of a token older than the one the last load read costs one load that
  installs nothing;
- the pooler that answered was the primary under a consensus rule older than
  the installed catalog's. A load asks the pooler the gateway routes writes
  to, which is an older primary while the gateway has lost the health stream
  of the newer one. The catalog never goes back to it. The rule is the one in
  the response (`consensus_rule`), which the pooler read for that read, and
  not the one of its last health report.

Consensus rules are compared only between poolers of one shard: a catalog
loaded from another shard, after the source shard changed, is replaced
whatever its rule.

Each tablegroup has one loader, so at most one load is in flight and reports
that arrive during it cause exactly one more. A failed load is retried with
exponential backoff (500ms doubling to 30s).

A tablegroup the sharding catalog snapshot does not have is not loaded and not
retried, and `/debug/schema-catalog` does not list it. One the snapshot drops
loses its catalog and its loader, and a load of it in flight is cancelled; a
report after it is back starts a new loader. One whose primary reports before
any snapshot has it gets a loader that waits, and the snapshot that has it
wakes that loader.

### One shard stands for the tablegroup

Only the source shard is read, and its relations are taken as the
tablegroup's. That is correct when every shard of a tablegroup has the same
schema, which DDL applied atomically across the shards guarantees. The cache
does not check it: until DDL is applied that way, a tablegroup whose shards
have different schemas is described by its source shard's.

## Finding a relation

The gateway keeps two caches: the sharding catalog cache (tablegroups, shards,
which table is in which tablegroup, shard keys, routing rules) and this one
(columns, indexes, constraints). A reader asks one interface,
`schemacache.SchemaInformation`, and gets both.

The sharding catalog cache pushes each snapshot it installs to this cache. For
each database this cache keeps one `DatabaseSchema`: that snapshot, the
catalog of each loaded tablegroup, and the generation. A `DatabaseSchema`
never changes. An installed load, and a pushed snapshot, each replace the
database's `DatabaseSchema` with a new one; a pushed snapshot sets again, on
every loaded relation of the database, what the relation takes from the
sharding catalog, and drops the catalog of a tablegroup the snapshot does not
have.

A reader takes the database's `DatabaseSchema` once for a statement
(`SchemaInformation.Database`) and asks it for each relation by schema and
name (`DatabaseSchema.FindRelation`). Everything it learns for the statement
is then of one schema and one sharding catalog snapshot. It does not say which
tablegroup: the snapshot says which tablegroup a table is in, and a table it
does not register is in the default tablegroup. The relation it gets back
carries:

- its columns, indexes, constraints and view definition, as loaded from the
  shard;
- its tablegroup, with its shards, from the sharding catalog;
- the sharding catalog's entry for the table, with its shard keys and routing
  rule, when the sharding catalog registers it.

`DatabaseSchema.Sharding` returns the snapshot itself, for what a reader needs
that is not about one relation.

Names are matched exactly, as PostgreSQL stores them; the reader folds case
and resolves the search path. `Database` fails with `UNAVAILABLE` when the
sharding catalog of the database is not loaded yet. `FindRelation` fails with
`undefined_table` (42P01) when there is no such relation, and with
`UNAVAILABLE` when the schema of that tablegroup is not loaded yet.

### Version

What a reader derives from a `DatabaseSchema` (a cached plan) is current for
as long as the database's current `DatabaseSchema` has the same version
(`DatabaseSchema.Version`). A version is a pair: the schema generation
described below and the `plan_epoch` of the sharding catalog snapshot.

## Generation

Each database has a generation: a counter local to the gateway that grows by
one each time a catalog of any of the database's tablegroups is installed. It
is the schema half of the version. It is per database because a
statement can read relations of several tablegroups of its database, and one
number covers them; it is not global because DDL in one database must not
discard the plans of the others.

## Global and shard-local

Each shard enforces its indexes and constraints over its own rows. Every index
and constraint in a catalog is flagged as global or shard-local, by whether
what it enforces holds over the whole table:

| Object                                                                 | Global when                                                           |
| ---------------------------------------------------------------------- | --------------------------------------------------------------------- |
| Anything in a tablegroup that is not sharded                           | Always                                                                |
| Unique index, primary key, unique constraint, sharded                  | Its key columns include every column of the table's primary shard key |
| The same, on a table with no primary shard key in the sharding catalog | Never                                                                 |
| `NOT NULL`, `CHECK`                                                    | Always                                                                |
| Foreign key, sharded                                                   | Never, for now                                                        |
| Exclusion constraint, constraint trigger, sharded                      | Never                                                                 |
| Index that is not unique                                               | Always: it enforces nothing                                           |

Shard keys come from the `DatabaseSchema`'s sharding catalog snapshot. Expressions and
`INCLUDE` columns of an index do not count as key columns. The flags are set
again when the sharding catalog cache pushes a snapshot; that does not advance
the generation, since the sharding catalog has its own `plan_epoch`.

## Observability

`/debug/schema-catalog` on the gateway's HTTP port returns JSON: per
tablegroup, the source shard and pooler, the installed token, the
database's generation, when it was loaded, and each relation's kind and its counts of
columns, indexes and constraints. A failed load is in the gateway's log and
counted by the `loads` metric.

Metrics:

| Metric                                    | Meaning                                                                                                            |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `mg.gateway.schema_catalog.loads`         | Loads, per database and tablegroup, by outcome (`installed`, `unchanged`, `superseded`, `no_tablegroup`, `failed`) |
| `mg.gateway.schema_catalog.load.duration` | Duration of a load, with the same attributes                                                                       |
| `mg.gateway.schema_catalog.generation`    | The generation of each database                                                                                    |

## Not done yet

- DDL applied atomically across the shards of a tablegroup, which the cache
  relies on to read one shard for all of them.
- A synchronous reload on the gateway that routes a DDL statement. Until then
  a gateway sees a change after the pooler's next token computation.
- Refusing statements on sharded tables after DDL in an open transaction.
- User-defined types, functions, operators and casts.
- Row-level security policies. The relation's `relrowsecurity` and
  `relforcerowsecurity` flags are loaded; the policies stay on the shards.
- Foreign keys that are global: one whose referenced table is a reference
  table, or whose tables are co-located on the key's columns.
- Partitioning (partition keys and bounds), which the token covers and the
  catalog does not carry.
- Minigres: the gateway calls its in-process pooler directly and has no
  manager client for it, so the flag does not exist there.
- A response is one gRPC message, bounded by the gRPC message size limit.
- Cheaper reloads. Every gateway reads the whole catalog of a tablegroup from
  the primary each time its token changes, so a migration that changes the
  schema many times costs the primary that many full reads per gateway.
- Any consumer: parse analysis and the planner.
