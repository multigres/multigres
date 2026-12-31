# Sharding: database-owned shards

A database's data is split into **shards**. Each shard belongs to one **table
group**, and each table group belongs to one **database**. A shard is served by
one **pooler cohort** (postgres + its multipoolers). Ownership runs top to
bottom — a table group, its shards, and their poolers all belong to a single
database.

```text
database ─┬─ table group ─┬─ shard ── pooler cohort (postgres + multipoolers)
          │               └─ shard ── pooler cohort
          └─ table group ─── shard ── pooler cohort
```

Placement is structural: a table's physical location is determined by its
position in the `database → table group → shard` tree, and a pooler holds
exactly one database's shard. Each pooler carries its identity as
`{database, table_group, shard}`.

## Status

This document is the design. Only part of it is implemented:

- **Implemented:** the hierarchy itself (every pooler registers with a
  `ShardRef{database, table_group, shard}`), shard names and key ranges
  (`go/common/keyrange`), the sharding catalog that stores tablegroups and
  their shards in the `multigres` schema of each database's catalog shard,
  creating a tablegroup with a shard layout
  ([tablegroup-operations.md](tablegroup-operations.md)), and the bookkeeping
  for admission fences ([admission_fences.md](admission_fences.md)).
- **Implemented:** routing a statement to the tablegroup that holds the
  tables it names, between tablegroups with one shard each (see
  [Routing between tablegroups](#routing-between-tablegroups)).
- **Not implemented:** DDL that places a table in a tablegroup, sharding
  functions (hash, range, lookup, multicol, reference), resolving a query to a
  shard of a tablegroup with several, scatter, and resharding. The catalog has
  tables for table membership, shard indexes and shard keys, and the snapshot
  carries them, but no DDL writes them: tests place tables by writing
  `multigres.tablegroup_table` directly.

The [Proto](#proto) section below is the design sketch, not the committed
schema; see the note there.

## Terms

**Database** — the top of the hierarchy and the ownership boundary. Its table
groups, shards, and the poolers serving them belong to it alone.

**TableGroup** — a co-location unit within one database: a set of member tables
that share one set of shards (key ranges tiling the keyrange-id space). Tables in
the same group co-locate — they can be joined and transacted locally. The group
defines the shards; each member table brings its own sharding function — keeping
it per-table lets one group host tables keyed differently on the same shards
(e.g. a table and its differently-keyed lookup index).

**Table** — a member of a group, with a sharding function and the shard-key
columns that function is evaluated on. Because the function is per-table, one
group can mix functions over the same shards: a table sharded by
`hash(customer_id)` can sit beside the `hash(invoice_id)` lookup index that
routes lookups against it, both on the same shards and pooler cohorts.

**Shard** — one key-range slice of a table group, served by a pooler cohort
forming one HA/consensus domain. The shard is the logical slice — a unit of
ownership and routing that lives in the catalog; the **pooler cohort** is the
physical processes (postgres + its multipoolers) that serve it. They map
one-to-one, but the shard is metadata while the cohort is the running deployment.
Identified by `(database, table_group,
key_range)`; its name is derived from the range as `<start>-<end>`, where the
start is `0` (the start of the keyspace) or a hex bound and the end is `inf`
(the end of the keyspace) or a hex bound — so `[-, 0x80)` is `"0-80"`,
`[0x80, -)` is `"80-inf"`, and the full range is `"0-inf"`. A hex bound is
lowercase, of even length, and has no trailing zero byte, so every range has
exactly one name (`keyrange.ShardName`, `keyrange.ParseShardName`).

**ShardingFunction** — how a table's rows are placed:

- **hash** — even distribution; a point lookup on the key hits one shard, a scan
  scatters.
- **range** — order-preserving; a range scan touches only the overlapping
  shards.
- **lookup** — resolves the keyrange-id through a lookup-index table, which
  can itself be a member of the same table group.
- **multicol** — composite key over several columns; each column is mapped by its
  own sub-function and contributes a fixed number of leading bytes to the
  keyrange-id, so a leading-prefix predicate narrows to a subrange (see Examples).
- **reference** — owns no shards; the table is replicated onto every shard in the
  database, so it joins locally from anywhere. Distinct from unsharded (below): an
  unsharded table has one physical copy on its group's single full-range shard,
  whereas a reference table is copied onto every shard of every group.

Unset function ⇒ unsharded: the group has one full-range shard.

## The two functions

Two composable steps map a query to a shard:

| Step                  | Owned by                                           | Answers                                                              |
| --------------------- | -------------------------------------------------- | -------------------------------------------------------------------- |
| `value → keyrange-id` | the **table's** function + the **table's** columns | how a row's shard-key value becomes a point in the keyrange-id space |
| `keyrange-id → shard` | the **table group's** shard key ranges             | which shard owns that point                                          |

A keyrange-id is a variable-length, **most-significant-byte-first** byte string,
not a fixed-width integer. Read it as a base-256 fraction in `[0, 1)`: the byte
string `b₁ b₂ … bₙ` denotes `0.b₁ b₂ … bₙ` in hex. A bound is therefore a
position on the number line, and trailing zero bytes don't change it:

| bound    | reads as | value   |
| -------- | -------- | ------- |
| `0x80`   | `0.80`   | ½       |
| `0x8000` | `0.8000` | ½       |
| `0x01`   | `0.01`   | 1/256   |
| `0x0001` | `0.0001` | 1/65536 |

Because this space is dense, there is no 256-shard cap: between any two bounds
you can always insert another by appending bytes — `[0x00, 0x01)` subdivides
into `[0x00, 0x0001)`, `[0x0001, 0x0002)`, … — so a group can hold arbitrarily
many shards, independent of how many distinct key values exist. `hash`
distributes values uniformly across this space; `range` maps them
order-preservingly, so a day-of-year key (say) lands at an ordered position
regardless of how finely the range is split.

## Proto

The messages below are the design sketch. The committed schema is
`proto/shardingcatalog.proto`, which differs in shape: a `Snapshot` holds flat
lists of `TableGroup`, `Shard`, `Table`, `ShardIndex`, `ShardKey`,
and `Fence` that refer to each other by catalog id, and entities
carry a lifecycle state. Instead of a `ShardingFunction` on each table, it
models a database-wide named **shard index** (`type` is free text such as
`hash` or `lookup`, with JSON `params`) and a **shard key** that binds a
table's columns to a shard index with a role (`PRIMARY` places rows,
`SECONDARY` only finds them). There is no `ShardingSchema` or `Database`
message: a snapshot is the catalog of one database.

Shard index implementations, and the exact definition of `hash`, are described
in [Shard indexes](./shard-indexes.md).

```proto
// The complete routing catalog.
message ShardingSchema {
  repeated Database databases = 1;
}

// The ownership boundary. Everything below belongs to this database alone.
message Database {
  string name = 1;
  repeated TableGroup table_groups = 2;
}

// Co-location unit, scoped to one database: member tables + the shards they
// share. The function is per-table (see Table), not on the group. A group whose
// tables are all reference tables has no shards.
message TableGroup {
  string name = 1;
  repeated Table tables = 2;
  repeated Shard shards = 3;   // empty for a reference-only group
}

// A member table: its sharding function and the shard-key columns that function
// is evaluated on. Unset function => unsharded (routes to the group's single
// full-range shard). A reference table sets function=reference and carries no
// columns.
message Table {
  string schema = 1;               // empty => default schema
  string name = 2;
  ShardingFunction function = 3;   // per-table; unset => unsharded
  repeated string columns = 4;     // shard key; empty for reference/unsharded
}

// One physical partition: a key range served by one pooler cohort. Identified
// by (database, table_group, key_range); the name is derived from the range:
// "0-80", "80-inf", "0-inf".
message Shard {
  clustermetadata.KeyRange key_range = 1; // start incl / end excl
}

// A table's placement kind. hash/range/lookup map a shard-key value to a
// keyrange-id; multicol composes several columns into one; reference replicates
// the table onto every group's shards.
message ShardingFunction {
  oneof kind {
    HashFunction      hash      = 1;
    RangeFunction     range     = 2;
    LookupFunction    lookup    = 3;
    ReferenceFunction reference = 4;
    MultiColFunction  multicol  = 5;
  }
}
message HashFunction {}
message RangeFunction {}
message ReferenceFunction {}
message LookupFunction {
  string schema = 1;
  string table  = 2;   // lookup-index table in this database (often a group member)
  string from_column = 3;
  string to_column   = 4;
}

// Composite key: each part maps one column (positionally aligned with
// Table.columns) and contributes `bytes` leading bytes to the keyrange-id, the
// parts concatenated in order, most-significant first. A predicate binding a
// leading prefix of the columns yields a keyrange-id prefix — a contiguous
// subrange — rather than a full scatter.
message MultiColFunction {
  repeated ColumnPart parts = 1;
}
message ColumnPart {
  ShardingFunction function = 1;   // per-column mapping (hash/range)
  uint32 bytes = 2;                // leading bytes this column contributes to the keyrange-id
}
```

`Shard.key_range` reuses the existing `clustermetadata.KeyRange`. Resolution
produces `clustermetadata.ShardRef{database, table_group, shard}` — the
identifier every `Multipooler` already advertises (`Multipooler.shard_ref`) and
`query.Target` already carries — so a resolved target routes to poolers with no
new wire types.

## Examples

Keyranges are written as shard names: `0-80` is `[0x00, 0x80)`, `80-inf` is
`[0x80, +inf)`.

### Unsharded table

One table group, one full-range shard; every query routes there.

```text
Database{ name: "db2", table_groups: [
  TableGroup{ name: "default",
              tables: [{schema:"sc2", name:"t3"}],   // no function => unsharded
              shards: [ {key_range: 0-inf} ] }
]}
```

### Hash-sharded table

```text
TableGroup{ name: "by_user",
  tables: [ {schema:"sc1", name:"t1", function:{hash:{}}, columns:["user_id"]} ],
  shards: [ {key_range:0-80}, {key_range:80-inf} ] }
```

`WHERE user_id = 42` → `hash(42)` → one shard. No `user_id` predicate → scatter
to both shards, gather.

### Multi-column shard key

A composite key is its own function (`multicol`).
Each column is mapped independently by its own sub-function, and the first few
bytes of each result are concatenated in column order, most-significant first,
to form the keyrange-id. Each column declares how many bytes it contributes.
Here `orders` keys on `(tenant_id, order_id)`, giving two bytes to each:

```text
TableGroup{ name: "by_tenant_order",
  tables: [ {schema:"sc1", name:"orders",
             function:{multicol:{parts:[{function:{hash:{}}, bytes:2},
                                         {function:{hash:{}}, bytes:2}]}},
             columns:["tenant_id","order_id"]} ],
  shards: [ {key_range:0-80}, {key_range:80-inf} ] }
```

`WHERE tenant_id = 7 AND order_id = 42` fills all four bytes → one shard. Because
`tenant_id` owns the high-order bytes, `WHERE tenant_id = 7` alone resolves a
keyrange-id **prefix** — a contiguous subrange — so it narrows to just the shards
overlapping that prefix rather than scattering to all of them. A predicate on a
non-leading column only (`WHERE order_id = 42`, no `tenant_id`) can't form a
prefix, so it scatters.

### Co-located tables

`t1` and `t2` in the same group on the same key. For any `user_id` both rows
share a keyrange-id, so `t1 JOIN t2 ON user_id` runs within one shard.
Co-location is group membership.

```text
tables: [ {schema:"sc1", name:"t1", function:{hash:{}}, columns:["user_id"]},
          {schema:"sc1", name:"t2", function:{hash:{}}, columns:["user_id"]} ]
```

### Reference table

`countries` is replicated onto every shard in the database, so joins against it
are local anywhere. A reference table owns no shards, so a group holding only
reference tables has none.

```text
Database{ name: "db1", table_groups: [
  TableGroup{ name: "by_user",        shards: [0-80, 80-inf], tables: [ {..t1, function:{hash:{}},  columns:["user_id"]} ] },
  TableGroup{ name: "events_by_time", shards: [0-80, 80-inf], tables: [ {..events, function:{range:{}}, columns:["created_at"]} ] },
  TableGroup{ name: "reference",      shards: [],             tables: [ {..countries, function:{reference:{}}} ] },
]}
```

`countries` lives on all four backing shards; `t1 JOIN countries` and
`events JOIN countries` are both local. A standalone `SELECT * FROM countries`
routes to one copy; a join is co-resident with whichever backing shard the
sharded side lands on. (`reference` could equivalently be a `bool` on `Table` —
an open encoding choice.)

### Range-sharded

```text
TableGroup{ name: "events_by_time",
  tables: [ {schema:"sc1", name:"events", function:{range:{}}, columns:["created_at"]} ],
  shards: [ {key_range:0-mid}, {key_range:mid-inf} ] }
```

`WHERE created_at BETWEEN … AND …` maps to a contiguous keyrange-id range and
hits only the overlapping shards.

### Resharding — a shard-list edit

Split `0-80` into `0-40` and `40-80`. Only the shard list changes; table
membership, functions, and columns are untouched, and the names are derived from
the ranges.

```diff
 TableGroup{ name: "by_user", shards: [
-  {key_range: 0-80},
+  {key_range: 0-40},
+  {key_range: 40-80},
   {key_range: 80-inf},
]}
```

### Lookup index co-located

A `sales` group holds three tables that route on different columns but share one
set of shards:

```text
TableGroup{ name: "sales", shards: [0-80, 80-inf], tables: [
  {schema:"public", name:"invoice",              function:{hash:{}},                       columns:["customer_id"]},
  {schema:"public", name:"invoice_line",         function:{lookup:{table:"invoice_customer_idx",
                                                                   from_column:"invoice_id",
                                                                   to_column:"keyrange_id"}}, columns:["invoice_id"]},
  {schema:"public", name:"invoice_customer_idx", function:{hash:{}},                       columns:["invoice_id"]},
]}
```

`invoice` is hashed on `customer_id`; `invoice_line` routes through a lookup;
`invoice_customer_idx` — the lookup index backing that lookup — is hashed on
`invoice_id`. All three are members of `sales`, so they share its shards and
pooler cohorts.

## Diagram

```mermaid
flowchart TD
  subgraph db1[Database db1]
    tg1[TableGroup by_user]
    tg2[TableGroup events_by_time]
    tgr[TableGroup reference - no shards]
  end
  tg1 --> s1["Shard 0-80 (pooler cohort)"]
  tg1 --> s2["Shard 80-inf (pooler cohort)"]
  tg2 --> s3["Shard 0-mid (pooler cohort)"]
  tg2 --> s4["Shard mid-inf (pooler cohort)"]
  tgr -.->|replicated onto| s1
  tgr -.->|replicated onto| s2
  tgr -.->|replicated onto| s3
  tgr -.->|replicated onto| s4
  subgraph db2[Database db2]
    tg3[TableGroup default - unsharded]
  end
  tg3 --> s5["Shard 0-inf (pooler cohort)"]
```

## Routing between tablegroups

The gateway sends each statement to the tablegroup that holds the tables it
names. This is routing between tablegroups only: every tablegroup it routes to
has exactly one active shard.

A gateway without a catalog (a single pooler, minigres) and a catalog that
places no table outside `default` behave the same: every statement goes to
`default`/`0-inf`, and nothing below applies.

A gateway that has a catalog runs no statement of a database before it has
loaded that database's first snapshot: until then it can't tell where the
statement's tables are. The statement waits for the snapshot, for at most
`--buffer-window`, and is refused with `MTF04` when it doesn't arrive. Nothing
of it has run, so the client can retry. A snapshot, once loaded, is kept
through any outage of the catalog shard, so this only happens after a gateway
starts.

### The rule

1. **Collect** the tables the statement names from the raw parse tree: every
   relation name in it. That covers FROM and JOIN, subqueries, CTE bodies, the
   target and USING of INSERT, UPDATE, DELETE and MERGE, COPY (the table or
   the query), the statement inside EXPLAIN, PREPARE, CREATE TABLE AS and
   DECLARE CURSOR, the relations DDL names (ALTER TABLE, CREATE INDEX,
   TRUNCATE, DROP TABLE), and, for EXECUTE, the body of the session's prepared
   statement. A name that refers to a CTE in scope isn't a table.
2. **Resolve** each name to a schema. A qualified name is used as written. An
   unqualified name is looked up in each schema of the session's search path,
   in order, and the first schema in which the catalog places a table of that
   name decides.
3. **Look up** each table in one catalog snapshot, read once for the
   statement. A table in the `multigres` schema belongs to `default`, where
   the catalog lives. A table the catalog doesn't place belongs to the
   catalog's **home tablegroup**.
4. **Route:**

   | The statement names                               | It goes to                |
   | ------------------------------------------------- | ------------------------- |
   | no table                                          | the home tablegroup       |
   | tables of one tablegroup with one active shard    | that tablegroup's shard   |
   | tables of more than one tablegroup                | refused, SQLSTATE `0A000` |
   | a table of a tablegroup without exactly one shard | refused, SQLSTATE `0A000` |

   A placed table and an unplaced one are in two tablegroups unless the placed
   one is in the home tablegroup.

The catalog snapshot, not the planner, says where things go
(`go/common/shardingcatalog`): `Home` is the home tablegroup, `TableGroupOf`
is the tablegroup that serves a table, and `SingleDestination` is true when
every statement goes to the home tablegroup whatever it names, so the gateway
skips the lookup.

The home tablegroup is a catalog value,
`multigres.catalog_state.home_tablegroup_id`, which the snapshot carries. NULL
is `default`. It is always an active tablegroup with exactly one active shard:
every catalog write checks that, so no write commits a home that is not. A
managed tablegroup cannot be dropped while it is the home; dropping a foreign one
makes `default` the home in the same write. An import moves the home to
its foreign tablegroup while it runs, so that everything no table places
reaches the external database, and back to `default` at the cutover
(`setHomeTableGroupTx` on the catalog primary). An import cancelled before the
cutover leaves the home at the foreign tablegroup. No statement moves the home by
itself. Moving it advances
`plan_epoch`, since every cached plan that routed by the home is stale. The
column came with catalog format 4, so a binary from before it that becomes the
primary leaves the catalog alone and the home survives a rollback.

Session state lives on the home tablegroup: temporary tables, `WITH HOLD`
cursors, session advisory locks and the backend a pinned session holds. The
statements that act on it name no table and go to the home with it: `SET`,
`RESET` and `SHOW` when they reach a backend, `CLOSE`, `DISCARD`,
`DEALLOCATE`, and a savepoint that opens a deferred transaction. What stays on
`default` wherever the home is: logins, catalog reads, tablegroup and
migration DDL, and `NOTIFY`, since the gateway listens there.

Prepared transactions are on `default` only. `COMMIT PREPARED` and `ROLLBACK
PREPARED` name nothing that says where the transaction is, and may come from
another session, so they always go to `default`; `PREPARE TRANSACTION` in a
transaction that runs on any other tablegroup is refused with SQLSTATE
`0A000` and rolls the transaction back. The home tablegroup is `default`
everywhere below.

The same rule applies on every path that reaches a shard: a simple query;
Parse (inside a transaction, where it is sent to a backend at once), Describe
and Bind/Execute of the extended protocol; SQL `PREPARE` and `EXECUTE`; and
`COPY`. A statement Execute would refuse is refused at Describe and Parse too.

Only names in the parse tree count. A view, function or trigger in one
tablegroup that reads a table of another isn't detected: the statement goes
where its own names say, and the shard there answers as PostgreSQL does for a
relation it doesn't have. The gateway never returns rows from a tablegroup
the statement's names didn't select.

### Statements that keep their own path

| Statement                                 | Path                                                                                                              |
| ----------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| Authentication                            | the `default` tablegroup                                                                                          |
| `SET`, `RESET`, `SHOW`                    | answered by the gateway, or validated on `default`; the pooler applies settings on each shard a statement reaches |
| `BEGIN`, `COMMIT`, `ROLLBACK`, savepoints | the reserved connections of the transaction (see [Transactions](#transactions))                                   |
| `LISTEN`, `UNLISTEN`                      | served by the gateway                                                                                             |
| `NOTIFY`                                  | `default`, which the gateway listens on                                                                           |
| `DISCARD`, `DEALLOCATE`, `CLOSE`          | session state, which lives on `default`                                                                           |
| Tablegroup DDL, migration DDL             | executed by the gateway against the catalog shard                                                                 |
| Replication connections                   | `default`                                                                                                         |

### Search path

The gateway resolves unqualified names with the search path it tracks for the
session: the value a `SET search_path` or `set_config('search_path', ...,
false)` recorded (inside a transaction too; a rollback restores the tracked
value), else the `search_path` startup parameter, else PostgreSQL's built-in
`"$user", public`.

It doesn't see every source of `search_path`:

- A default set with `ALTER ROLE ... SET` or `ALTER DATABASE ... SET`, or in
  `postgresql.conf`, isn't read. The built-in default is used instead, so a
  database that relies on such a default must qualify the names of tables
  placed outside `default`, or set `search_path` in the session.
- `$user` is the login user; `SET ROLE` and `SET SESSION AUTHORIZATION` don't
  change it.
- The catalog knows only placed tables. A table it doesn't place doesn't
  shadow a placed table of the same name later in the path, and neither does
  a temporary table or a `pg_catalog` relation.
- A function's own `SET search_path`, and a `search_path` set inside a
  function or `DO` block, aren't seen.

When the transaction set `search_path` with `SET LOCAL` or `set_config(...,
true)`, which the gateway forwards without tracking the value, or the startup
packet's `options` mention `search_path`, the gateway doesn't guess. Until the
transaction ends, an unqualified name goes to `default` when no schema places
a table of that name outside `default`, and is refused with `0A000` otherwise.
Qualified names are routed as always.

### Transactions

A transaction runs on one shard: the one its first statement to reach a pooler
opened it on (`BEGIN` is deferred until then). A reserved connection on a
second shard would be a second PostgreSQL transaction, started with a plain
`BEGIN` rather than the client's and committed separately; nothing would make
the two atomic. So inside a transaction:

- a statement whose tables are in another tablegroup is refused with `0A000`;
- a statement that names no table (`SAVEPOINT`, `SET LOCAL`, `SELECT 1`, a
  statement the gateway synthesizes) runs on the transaction's shard, not on
  `default`.

A transaction whose first statement names no table opens on `default`, and
stays there. The implicit transaction of a multi-statement simple query or of
an extended-protocol pipeline follows the same rule.

Session state lives on `default`: temporary tables, `WITH HOLD` cursors,
session advisory locks, replication slots and `setseed`. A statement that
creates a temporary table from, or declares a `WITH HOLD` cursor over, tables
of another tablegroup is refused with `0A000`, because the statements that
later use it name no table of that tablegroup and would go to `default`. A
statement naming only a temporary table goes to `default`, where the
session's reserved connection holds it.

### Plan cache

A cached plan depends on where the catalog places its tables. Three things
keep a plan from being served under another placement:

- Every write that adds, removes or moves a row of
  `multigres.tablegroup_table` advances `plan_epoch`.
- A plan records the `plan_epoch` of the snapshot it was built against, and a
  cached plan is served only to a statement routed against a snapshot of the
  same `plan_epoch`. Installing a snapshot with a new `plan_epoch` also
  empties the cache.
- Every pooler request a plan makes carries its `plan_epoch`, and a pooler
  that has read a newer one refuses it with `MTF03` (see
  [admission_fences.md](admission_fences.md)).

The plan cache key holds the database, the normalized statement, and the
schemas of the session's search path that hold placed tables, so two sessions
whose paths resolve a name to different tablegroups don't share a plan. While
the catalog places nothing outside `default`, the key is the database and the
statement alone.

## Out of scope

- DDL / user-facing syntax for declaring sharding: see [ddl.md](ddl.md).
- Resharding execution (cutover, data movement, consistency).
- Cross-shard transactions (2PC) and cross-shard query planning.
- The catalog's storage and its committed proto and table definitions: it is
  stored in postgres, on each database's catalog shard.

The control plane that creates a tablegroup once declared (catalog intent,
provisioner API, completion) is described in
[tablegroup-operations.md](tablegroup-operations.md).
