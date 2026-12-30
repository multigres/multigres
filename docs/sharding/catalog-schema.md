# The sharding catalog schema

The sharding catalog (tablegroups, shards, tables, shard indexes and keys,
operations, named connections, admission fences and their acks)
lives in the `multigres` schema of the catalog shard, the `0-inf` shard of the
`default` tablegroup (`constants.IsCatalogShard`). This page is for anyone who
changes the catalog: how it is kept current, how to change it, what happens
when binaries of different versions share it, and which tests guard it.

The code is in `go/services/multipooler/internal/manager`:
`pg_catalog_declared.sql` (the declaration), `pg_catalog_schema.go` (the
ensure, migrations and seed) and `go/common/schemadiff` (the convergence).

## How the catalog is kept current

Every time a pooler on the catalog shard becomes the serving primary, it
ensures the catalog before it serves (`ensureSidecarSchemas`,
`ensureCatalogShard`). Bootstrap runs the same ensure.

**The fast path.** `multigres.catalog_state` holds the catalog's
`format_version` and the `definition_hash` of the binary that last completed a
full ensure. If the format is this binary's latest and the hash is this
binary's `catalogDefinitionHash`, the pooler skips the ensure entirely: no
transaction, no locks, no write. If the format is newer than this binary knows,
it leaves the catalog untouched and serves. Otherwise it runs the full ensure.

**The full ensure** is one transaction (`ensureCatalogSchema`):

1. Take the advisory lock, set a 1s `lock_timeout`, and lock the
   `catalog_state` row.
2. Run the `statements` of each migration the catalog lacks, in order.
3. Converge the `multigres` schema to `pg_catalog_declared.sql`
   (`schemadiff.Converge`):
   - run the declaration into a scratch schema, `multigres_declared`, under a
     savepoint, introspect it, and roll back to the savepoint;
   - introspect the live schema, diff it against the declaration, and apply
     the diff;
   - introspect again, and fail if anything still differs.

   The diff keeps tables, views and functions the declaration does not have
   (`KeepExtra`): the same schema also holds the rest of the sidecar schema,
   such as the migrator's tables. On a catalog that already matches, the diff
   is empty and no DDL runs.

4. Run `catalogSeed`, the idempotent inserts of the catalog's initial rows.
5. Run the `postStatements` of each migration the catalog lacked, in order.
6. Run `fillConnInfo`, then record the latest format.
7. Advance the routing snapshot's versions if an applied migration declared a
   `change`, and commit.

Then it ensures the migrator's schema, and records its definition hash.

Any failure rolls the whole transaction back, and the pooler does not serve as
the primary until a later attempt succeeds. Every attempt is counted in
`mg_pooler_serving_primary_sidecar_ensure_total`, with `status="failure"` for
a failed one.

## The parts and what each is for

| Part                           | Holds                                                                                                      | Changed by                               |
| ------------------------------ | ---------------------------------------------------------------------------------------------------------- | ---------------------------------------- |
| `pg_catalog_declared.sql`      | The shape of every catalog table, view and function, as plain DDL                                          | Editing it                               |
| `catalogMigrations`            | Renames, drops of whole tables, views and functions, and changes to rows (backfills, conversions, deletes) | Appending a numbered entry               |
| `catalogSeed`                  | The rows every catalog starts with                                                                         | Appending an idempotent insert           |
| `catalog_state.format_version` | How many migrations the catalog has applied                                                                | Appending a migration; never set by hand |
| `catalogDefinitionHash`        | Whether a binary would apply exactly what was last applied                                                 | Computed from the SQL above              |
| `catalogEnsureRevision`        | The Go steps of the ensure, which no SQL text shows                                                        | Bumping it when those steps change       |

**The format** has three jobs: each migration runs once, in order; a binary
leaves alone a catalog at a format newer than it knows; and the fast path
applies only at the latest format.

**The definition hash** covers `catalogEnsureRevision`, the latest format,
every migration's SQL, the declaration, the seed and the migrator's schema. A
change to any of them makes every catalog run one full ensure. A change to the
ensure's Go code (`fillConnInfo`, the convergence, the order of the steps)
changes none of them, so it must bump `catalogEnsureRevision`, or catalogs that
recorded the old hash never run the new code.

## How to change the catalog

1. **A change of shape** (add or change a table, view or function; add, drop
   or change a column, constraint or index) is an edit of
   `pg_catalog_declared.sql`. Every catalog gets it at its next full ensure.
   - A new table, column, view or function is also added to
     `go/test/endtoend/schemadiff/testdata/catalog/ever_declared.sql`, which
     only grows: it records everything the declaration has declared, so that
     a later drop or retype of it fails
     `TestCatalogDeclaration_BreakingChangesAreListed`.
   - A change that drops or retypes a column, or redefines a view or
     function, fails that test until its statement is listed in
     `catalogBreakingChanges` (`catalog_test.go`). That edit is where the
     change is reviewed.
   - A new column on a table that can hold rows must be nullable or have a
     default.
   - A new key must be an identity column, never `serial`: schemadiff does not
     create sequences.
   - Keep the order of the existing statements: it fixes the names
     PostgreSQL gave unnamed constraints, which deployed catalogs already
     have. Name the constraints of new tables.
2. **A row every catalog starts with** is an insert appended to `catalogSeed`.
   Never edit an existing entry: deployed catalogs have already run it, and
   its `WHERE NOT EXISTS` guard would skip the edit there, so only fresh
   catalogs would get it. `TestCatalogSchema_Golden` fails on such an edit.
3. **A change the diff would make by losing data, or would not make at all,**
   also needs a migration,
   appended to `catalogMigrations` in the same pull request as the edit of
   the declaration. Appending it bumps the format.
   - **A rename:** the diff would drop the old column and add an empty new
     one. Put the `ALTER ... RENAME` in the migration's `statements`, which run
     before the convergence, so the diff finds the new name in place. They run
     before any table exists on a fresh shard, so they must be no-ops there
     (`IF EXISTS`).
   - **A table, view or function to drop:** the diff keeps it, since it keeps
     what the schema has beyond the catalog. Put the `DROP ... IF EXISTS` in
     the migration's `statements`. If an older binary still reads it, see
     [Dropping or renaming what older binaries read](#dropping-or-renaming-what-older-binaries-read)
     first.
   - **Rows to backfill, convert or delete:** put the SQL in the migration's
     `postStatements`, which run after the convergence and the seed. They must
     find nothing to do on a fresh shard.
   - **A migration that rewrites the rows a routing snapshot holds** also sets
     `change`, so that gateways refetch their snapshot.

Never edit or reorder an existing migration: deployed catalogs have applied it.

## Upgrades, downgrades and mixed versions

During a rolling upgrade, a rollback, or a failover in the middle of either,
binaries of different versions take turns as the catalog shard's primary. Each
binary converges the catalog to its own declaration when it becomes the
primary:

| The newer binary's change                                                                                          | Upgrade (newer binary becomes primary) | Downgrade (older binary becomes primary)                                                     |
| ------------------------------------------------------------------------------------------------------------------ | -------------------------------------- | -------------------------------------------------------------------------------------------- |
| A new table, view or function                                                                                      | Created                                | Kept (`KeepExtra`)                                                                           |
| A new column, index or constraint on an existing table                                                             | Created                                | Dropped, with a column's data; the newer binary adds it back, empty, at its next full ensure |
| A change paired with a migration (a format bump)                                                                   | Migrated, then converged               | The older binary sees a newer format and leaves the catalog alone                            |
| Something new that depends on what the older binary would drop or change back, such as a view reading a new column | Created                                | **The older binary's convergence fails, and the shard has no serving primary**               |
| A change the older binary cannot undo, such as a retype whose data does not convert back                           | Changed                                | **The older binary's convergence fails, and the shard has no serving primary**               |

**A change is upgrade and downgrade safe when whichever binary becomes the
primary serves.** A downgrade that serves but drops what a newer binary added
within the same format is accepted. The ensure warns about each statement it
applied that drops or retypes what the catalog had, and counts them in
`mg_pooler_catalog_breaking_changes_total`, so a rollback that deleted catalog
data shows up. A change that leaves either binary unable to serve is not safe,
since a rollback or a failover during a roll would take the catalog shard
down.

To make an unsafe change of shape safe, pair it with a migration, so that the
format bump makes older binaries leave the catalog's shape alone. A migration
must have at least one statement; its statements can be the change's own DDL,
written to be a no-op on a fresh shard and where the change is already in
place, as format 3 does with `ALTER TABLE IF EXISTS multigres.catalog_state
ALTER COLUMN plan_epoch SET DEFAULT 1`.

### Dropping or renaming what older binaries read

A format bump stops an older binary from changing the catalog's shape, not
from reading it. An older binary that becomes the primary still loads the
catalog with its own queries, and if a table or column it reads is gone, the
load fails and it never serves. So dropping or renaming anything an older
binary reads takes two releases:

1. Stop reading it, and leave it in place. If the declaration no longer has
   it, the convergence keeps a whole table, view or function; keep a column
   in the declaration instead.
2. Drop it in a later release, with a migration, once no binary that reads it
   can become the primary.

`multigres.routing_rule` is in step 1: routing rules are gone and the
declaration no longer has the table, but no migration drops it, because
binaries from before its removal read it to load the catalog.

## The tests that guard the catalog

| Test                                                                                            | Where                                             | Guards                                                                                                                                                                                        |
| ----------------------------------------------------------------------------------------------- | ------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TestCatalogSchema_Golden`                                                                      | manager unit tests                                | No `catalogSeed` entry is edited or removed without a new migration                                                                                                                           |
| `TestEnsureCatalogSchema_*`                                                                     | manager unit tests                                | The ensure's order, locking and error handling; the real-PostgreSQL ones also check an up-to-date ensure writes nothing                                                                       |
| `TestCatalogHistory_*`                                                                          | `go/test/endtoend/schemadiff`                     | Every frozen past shape of the catalog diffs to every other                                                                                                                                   |
| `TestCatalogDeclaration_*`                                                                      | `go/test/endtoend/schemadiff`                     | Every past shape, an empty schema and catalogs a newer binary extended converge to the declaration; the migrator's schema is kept; the scratch schema depends on nothing in `multigres`       |
| `TestCatalogDeclaration_BreakingChangesAreListed`                                               | `go/test/endtoend/schemadiff`                     | Converging a frozen past shape, or anything the declaration has declared since (`ever_declared.sql`), to the declaration drops or retypes nothing that `catalogBreakingChanges` does not list |
| `TestCatalogShard_SwitchoverToAnOlderBinaryAndBack`, `TestCatalogShard_FailoverToAnOlderBinary` | `go/test/endtoend/multipooler`, upgrade mode only | A change is upgrade and downgrade safe, as defined above                                                                                                                                      |

The frozen snapshots in `go/test/endtoend/schemadiff/testdata/catalog` record
the catalog's shapes up to pr1807, the last before the declaration. They take
no new entries: `current`, the declaration itself, is diffed against all of
them.

### The upgrade and downgrade tests

The `Upgrade (...)` jobs (`.github/workflows/test-integration-upgrade.yml`)
build the `pgctld` and `multipooler` of the pull request's base and set
`MULTIGRES_E2E_BASELINE_BINDIR` to them. In that mode every end-to-end shard
is bootstrapped by the base's binaries and then rolled, one pod at a time, to
the pull request's, so the whole suite also checks upgrading. A pull request
whose binary cannot serve on the base's catalog fails there, in setup.

The two `TestCatalogShard_` tests then check the other direction. One rolls
the standby back to the base's binaries (`shardsetup.DowngradePod`), switches
the primary to it, and switches back. The other rolls both standbys back and
kills the primary's postgres. Each time, the new primary must serve: its
routing snapshot reads and the gateway's writes reach it, and the catalog's
format does not change. On a failure, the test logs which step broke and how
to fix it. `Upgrade (multipooler)` is a required check, so an unsafe change
cannot merge.

The check compares each pull request with its base only. Safety does not
compose: two changes that are each safe against their base can together break
a rollback that spans both, such as a column added in one and a view reading
it added in the next, rolled back to before either. Covering a rollback across
releases needs a baseline of the oldest binary a rollback can go to, which
waits on a release cadence.

Outside upgrade mode, both tests skip. To run them locally, build the binaries
of the commit to compare against, such as your branch's base:

```bash
git worktree add --detach /tmp/catalog-base "$(git merge-base upstream/main HEAD)"
(cd /tmp/catalog-base && mkdir -p bin && go build -o bin/ ./go/cmd/pgctld ./go/cmd/multipooler \
  && ./tools/install-wal-commands.sh bin)
make build
MULTIGRES_E2E_BASELINE_BINDIR=/tmp/catalog-base/bin \
  go test -count=1 -run 'TestCatalogShard_' ./go/test/endtoend/multipooler/
```

The directory must be an absolute path.

## Checklist for a catalog change

- The shape is edited in `pg_catalog_declared.sql`; new columns are nullable or
  defaulted, new keys are identity columns, new constraints are named.
- What the declaration gains is added to `ever_declared.sql`, and nothing
  there is removed or changed; a drop or retype is listed in
  `catalogBreakingChanges`.
- Renames and row changes come with a migration in the same pull request, and
  the migration's statements are no-ops on a fresh shard.
- Seed rows are only appended.
- A change to the ensure's Go steps bumps `catalogEnsureRevision`.
- The `schemadiff` end-to-end tests pass, and the upgrade and downgrade tests
  pass against your branch's base.
