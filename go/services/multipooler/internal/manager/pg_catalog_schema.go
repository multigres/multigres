// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package manager

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/schemadiff"
	"github.com/multigres/multigres/go/common/shardindex"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// ============================================================================
// Sharding Catalog Schema (catalog shard only)
//
// The sharding catalog lives in the multigres schema on the catalog shard (see
// constants.IsCatalogShard). ensureCatalogShard keeps it current each time a
// pooler becomes the serving primary (see ensureSidecarSchemas), from:
//
//   - catalogDeclaration (pg_catalog_declared.sql): every catalog table, view
//     and function, as plain DDL. Every full ensure converges the schema to
//     it (schemadiff.Converge).
//   - catalogMigrations: renames and row changes, which the convergence
//     cannot make without losing data, numbered and applied once, in order.
//     multigres.catalog_state.format_version counts how many have been
//     applied.
//   - catalogSeed: the initial rows, inserted idempotently by every full
//     ensure.
//
// How to change the catalog is at the top of pg_catalog_declared.sql.
//
// After them, fillConnInfo gives a connection stored before multigres.connections had a conninfo
// column its conninfo, converted from its dsn.
//
// A full ensure writes, so ensureCatalogShard skips it when catalog_state
// already records this binary's format and catalogDefinitionHash.
// ============================================================================

// catalogSchemaLockKey is the pg_advisory_xact_lock key that serializes
// concurrent ensureCatalogSchema runs (e.g. bootstrap and a serving transition). The value
// is the ASCII bytes of "multigrs", to keep it distinctive.
const catalogSchemaLockKey int64 = 0x6d756c7469677273

// catalogSchemaTimeout bounds a whole ensureCatalogSchema transaction,
// including the wait for the advisory lock.
const catalogSchemaTimeout = 10 * time.Second

// catalogSchemaLockTimeout bounds each table lock ensureCatalogSchema waits
// for once it holds the advisory lock. The DDL a migration or the convergence
// runs takes table locks (ALTER TABLE an AccessExclusiveLock, CREATE INDEX a
// ShareLock), and a lock request waiting behind a long-running reader of the
// table also queues every new reader behind it. A timeout fails the ensure,
// and the monitor retries it. A catalog that already has what the declaration
// declares gets no DDL, so the convergence takes no lock on its tables.
const catalogSchemaLockTimeout = "1s"

// catalogMigration upgrades the catalog from format version-1 to version, in
// two phases inside ensureCatalogSchema's transaction: statements run before
// the convergence to catalogDeclaration, and postStatements after it and
// catalogSeed. Each phase runs the missing formats in order. What goes in
// which is at the top of pg_catalog_declared.sql.
//
// change declares what the migration does to the rows a routing snapshot
// contains, as a catalogStore.write writer does: a migration that rewrites or
// backfills them must say catalogRoutingChange (or catalogInvalidatesPlans),
// so gateways holding a snapshot at the old routing_version refetch. The zero
// value, catalogNoSnapshotChange, advances nothing.
type catalogMigration struct {
	version        int
	statements     []string
	postStatements []string
	change         catalogChange
}

// selectUnfilledConnectionsSQL lists the connections that have a dsn and no conninfo, and
// fillConnInfoSQL gives one its conninfo and the canonical rendering of it as its dsn. The write
// names the row and requires the column to be empty, so it changes nothing that a concurrent setup
// or CreateConnection has written.
const (
	selectUnfilledConnectionsSQL = `SELECT connection_id, name, dsn FROM multigres.connections WHERE conninfo IS NULL ORDER BY connection_id`
	fillConnInfoSQL              = `UPDATE multigres.connections SET conninfo = $1::jsonb, dsn = $2 WHERE connection_id = $3 AND conninfo IS NULL`
)

// catalogMigrations lists the catalog's migrations, in order. Entry i
// upgrades format i to format i+1. Append new formats; never edit or reorder
// an existing entry, since deployed catalogs have already applied it.
var catalogMigrations = []catalogMigration{
	{
		// Format 1 drops the legacy catalog tables (tablegroup,
		// tablegroup_table, shard), which only ever held the default/0-inf
		// rows and were never read, so dropping them loses nothing. On a fresh
		// shard it is a no-op. The convergence then creates the current
		// tables under the same names.
		version: 1,
		statements: []string{
			`DROP TABLE IF EXISTS multigres.shard, multigres.tablegroup_table, multigres.tablegroup`,
		},
	},
	{
		// Format 2 deletes the admission fences of finished operations. From
		// format 2 on, the write that finishes an operation deletes its fences
		// (see admission_fences.go), so every fence row holds its scope; a
		// fence a finished operation never lifted, left by an older pooler,
		// would otherwise close its scope for good. The fences are in the
		// snapshot. It needs admission_fence, which a catalog from before
		// fences lacks until the convergence creates it, so it runs after
		// it; on a fresh shard, or one whose catalog predates fences, the
		// table is new and empty.
		version: 2,
		postStatements: []string{
			`DELETE FROM multigres.admission_fence f USING multigres.operation o
WHERE f.operation_id = o.operation_id AND o.state IN ('` + opStateDone + `', '` + opStateFailed + `')`,
		},
		change: catalogRoutingChange,
	},
	{
		// Format 3 starts plan_epoch at 1, so that no catalog has plan_epoch
		// 0 and a request's plan_epoch of 0 means it claims none (see
		// query.Target.plan_epoch): a gateway that planned before the first
		// bump would otherwise send 0 and be admitted after it. An existing
		// catalog advances its plan_epoch once, which takes it from 0 to 1
		// (catalogInvalidatesPlans), and gets the new default; a fresh one
		// starts at 1 from the convergence.
		version: 3,
		statements: []string{
			`ALTER TABLE IF EXISTS multigres.catalog_state ALTER COLUMN plan_epoch SET DEFAULT 1`,
		},
		change: catalogInvalidatesPlans,
	},
	{
		// Format 4 adds catalog_state.home_tablegroup_id, the database's home
		// tablegroup (home_tablegroup.go). The convergence would add the
		// column by itself; the format is what keeps it. Without it, a binary
		// from before the column that becomes the primary, as in a rollback
		// or a failover during a roll, converges the catalog to its own
		// declaration and drops the column, and the home an import had set
		// reads as the default tablegroup once a newer binary is the primary
		// again. At a format newer than it knows, that binary leaves the
		// catalog alone. The convergence adds the column's foreign key. On a
		// fresh shard catalog_state does not exist yet and the statement is a
		// no-op. A NULL home is the default tablegroup, which is what every
		// snapshot said before, so no version advances.
		version: 4,
		statements: []string{
			`ALTER TABLE IF EXISTS multigres.catalog_state ADD COLUMN IF NOT EXISTS home_tablegroup_id bigint`,
		},
	},
	{
		// Format 5 is the built-in hash shard index (seedHashShardIndexSQL),
		// which a PRIMARY SHARD KEY uses unless it names another. The seed
		// inserts the row, in the same ensure, into a catalog created before
		// the seed had it. Shard indexes are in the snapshot and the seed
		// advances no version, so the format has no statements of its own
		// and exists to declare the change.
		version: 5,
		change:  catalogRoutingChange,
	},
	// multigres.routing_rule is no longer declared, but no migration drops
	// it: binaries from before routing rules were removed read it to load the
	// catalog, so a catalog without it would leave them unable to serve as
	// the primary after a rollback. The convergence keeps it where it exists,
	// and such a binary, at the same format, creates it where it does not.
	// Drop it in a later format, once no such binary can become the primary.
}

// seedHashShardIndexSQL inserts the built-in hash shard index under the name
// of its type. It is the shard index of a primary shard key that names none
// (docs/sharding/ddl.md).
const seedHashShardIndexSQL = `INSERT INTO multigres.shard_index (name, type, state)
	SELECT '` + shardindex.HashType + `', '` + shardindex.HashType + `', 'active'
	WHERE NOT EXISTS (SELECT 1 FROM multigres.shard_index WHERE name = '` + shardindex.HashType + `')
	ON CONFLICT (name) DO NOTHING`

// catalogScratchSchema is the schema the convergence runs catalogDeclaration
// into, inside the ensure's transaction, to introspect what it declares. It is
// rolled back before the convergence changes anything, so it never exists
// outside that transaction.
const catalogScratchSchema = "multigres_declared"

// convergeCatalog converges the catalog to catalogDeclaration, in tx (see
// schemadiff.Converge). It is a variable so that the unit tests, whose query
// mocks cannot answer an introspection, can replace it; the tests against a
// real postgres keep it.
var convergeCatalog = func(ctx context.Context, tx executor.InternalTx) ([]schemadiff.Change, error) {
	return schemadiff.Converge(ctx, tx, constants.MultigresSchema, catalogDeclaration, catalogScratchSchema)
}

// catalogSeed inserts the catalog's initial rows. Every insert is idempotent
// and runs on every full ensure after the convergence, so a row that already
// exists is never changed. Entries are only appended: deployed catalogs have
// run every existing one, and never run an edit of it.
//
// Rows in a table with an identity key are guarded by WHERE NOT EXISTS, not
// just ON CONFLICT DO NOTHING: INSERT evaluates the identity default before it
// detects the conflict, so an unguarded insert would consume an id on every
// full ensure. ON CONFLICT stays as a backstop.
//
// The seed does not advance routing_version (see routing_snapshot.go): its
// rows are only ever inserted in the transaction that creates catalog_state,
// so no snapshot can be read without them, and every later ensure changes
// nothing.
var catalogSeed = []string{
	// format_version starts at 0; ensureCatalogSchema sets the real format
	// right after the seed.
	`INSERT INTO multigres.catalog_state (format_version) VALUES (0) ON CONFLICT (singleton) DO NOTHING`,
	`INSERT INTO multigres.tablegroup (name, state)
	SELECT 'default', 'active'
	WHERE NOT EXISTS (SELECT 1 FROM multigres.tablegroup WHERE name = 'default')
	ON CONFLICT (name) DO NOTHING`,
	`INSERT INTO multigres.shard (tablegroup_id, shard_name, state)
	SELECT tg.tablegroup_id, '0-inf', 'active' FROM multigres.tablegroup tg
	WHERE tg.name = 'default'
	  AND NOT EXISTS (SELECT 1 FROM multigres.shard s WHERE s.tablegroup_id = tg.tablegroup_id AND s.shard_name = '0-inf')
	ON CONFLICT (tablegroup_id, shard_name) DO NOTHING`,
	seedHashShardIndexSQL,
}

// latestCatalogFormat returns the newest catalog format this binary knows.
func latestCatalogFormat() int {
	return catalogMigrations[len(catalogMigrations)-1].version
}

// catalogEnsureRevision versions what the full catalog ensure does beyond the
// SQL catalogDefinitionHash covers: its Go steps, such as the convergence,
// fillConnInfo and legacyConnInfo, and their order. Bump it on any change to
// them, or catalogs that recorded the previous hash never run the changed
// steps.
const catalogEnsureRevision = 4

// catalogDefinitionHash identifies everything a full ensure of the catalog
// shard (ensureCatalogShard) applies: catalogEnsureRevision,
// latestCatalogFormat, every migration's statements, catalogDeclaration,
// catalogSeed and the migration store's schema. Two binaries with the same
// hash apply the same catalog, so one whose hash catalog_state already records
// has nothing to apply. A change to the full ensure must change this hash: SQL
// through the lists, anything else through catalogEnsureRevision.
var catalogDefinitionHash = computeCatalogDefinitionHash()

// computeCatalogDefinitionHash computes catalogDefinitionHash from what it
// covers.
func computeCatalogDefinitionHash() string {
	h := sha256.New()
	add := func(stmts ...string) {
		for _, stmt := range stmts {
			// The length prefix keeps the boundaries between statements in the hash.
			fmt.Fprintf(h, "%d:%s\n", len(stmt), stmt)
		}
	}
	add(fmt.Sprintf("ensure revision %d", catalogEnsureRevision))
	add(fmt.Sprintf("format %d", latestCatalogFormat()))
	for _, m := range catalogMigrations {
		add(fmt.Sprintf("migration %d", m.version))
		add(m.statements...)
		add(m.postStatements...)
	}
	add("declaration")
	add(catalogDeclaration)
	add("seed")
	add(catalogSeed...)
	add("migration schema")
	add(migration.SchemaSQL()...)
	return hex.EncodeToString(h.Sum(nil))
}

// catalogDefinitionSQL reads the format and definition hash catalog_state
// records. to_jsonb reads the hash without failing on a catalog_state from
// before the column existed, so one plain SELECT answers for every catalog
// that has catalog_state.
const catalogDefinitionSQL = `SELECT format_version, to_jsonb(s)->>'definition_hash' FROM multigres.catalog_state s`

// recordCatalogDefinitionSQL records the definition hash of the binary that
// completed a full ensure. It writes only at this binary's format, so it never
// marks a newer format as ensured, and only when the hash changes.
const recordCatalogDefinitionSQL = `UPDATE multigres.catalog_state SET definition_hash = $1
WHERE format_version = $2 AND definition_hash IS DISTINCT FROM $1`

// ensureCatalogShard brings the catalog shard's catalog and the migrator's
// schema that depends on it up to date, and records catalogDefinitionHash
// once both are. When catalog_state already records this binary's format and
// hash, it returns after one read, without a lock or a write: a full ensure
// takes the catalog_state row lock and runs DDL, so it assigns a transaction
// id, and under synchronous replication its commit would wait for a standby
// on every serving transition.
//
// A catalog at a format newer than this binary knows is left untouched,
// including the migrator's schema, as ensureCatalogSchema leaves it: a newer
// binary already ensured both. An older binary can still serve on it.
//
// Mixed versions during a roll: a newer format is never touched (above). At
// the same format, a binary whose hash differs runs the full ensure, which
// converges the catalog to its own declaration, dropping what a newer binary
// added to it at that format, and runs its catalogSeed, which is append-only
// and idempotent. It then records its own hash, so the other binary runs its
// full ensure again on its next serving transition.
// The exception is the migrator's stat_migration view, which is replaced only
// if its definition differs from the running binary's. A real replacement
// needs an exclusive view lock; a stale catalog hash by itself does not.
func (pm *MultipoolerManager) ensureCatalogShard(ctx context.Context, rule *clustermetadatapb.RuleNumber) error {
	current, err := pm.catalogDefinitionCurrent(ctx)
	if err != nil {
		return err
	}
	if current {
		return nil
	}
	if err := pm.ensureCatalogSchema(ctx, rule); err != nil {
		return err
	}
	// The migrator's schema needs multigres.connections, so it goes after the
	// catalog.
	if err := pm.ensureCatalogMigrationSchema(ctx); err != nil {
		return err
	}
	execCtx, cancel := context.WithTimeout(ctx, catalogSchemaTimeout)
	defer cancel()
	if err := pm.adminExecArgs(execCtx, recordCatalogDefinitionSQL, catalogDefinitionHash, latestCatalogFormat()); err != nil {
		return mterrors.Wrap(err, "failed to record the catalog definition hash")
	}
	return nil
}

// catalogDefinitionCurrent reports whether the catalog needs no full ensure:
// catalog_state records this binary's format and catalogDefinitionHash, or a
// newer format. A missing catalog_state needs one.
func (pm *MultipoolerManager) catalogDefinitionCurrent(ctx context.Context) (bool, error) {
	execCtx, cancel := context.WithTimeout(ctx, catalogSchemaTimeout)
	defer cancel()
	res, err := pm.adminQuery(execCtx, catalogDefinitionSQL)
	if mterrors.ExtractSQLSTATE(err) == mterrors.PgSSUndefinedTable {
		return false, nil
	}
	if err != nil {
		return false, mterrors.Wrap(err, "failed to read the catalog definition")
	}
	var format int
	var hash *string
	if err := executor.ScanSingleRow(res, &format, &hash); err != nil {
		return false, mterrors.Wrap(err, "failed to read the catalog definition")
	}
	latest := latestCatalogFormat()
	if format > latest {
		pm.logger.WarnContext(ctx, "catalog format is newer than this binary knows; leaving it unchanged",
			"format_version", format, "latest_known_format_version", latest)
		return true, nil
	}
	return format == latest && hash != nil && *hash == catalogDefinitionHash, nil
}

// ensureCatalogSchema brings the catalog shard's catalog up to date in one
// transaction: it applies the statements of the missing catalogMigrations in
// order, then converges the catalog to catalogDeclaration and runs
// catalogSeed, then applies the missing migrations' postStatements in order,
// then records latestCatalogFormat. The convergence and catalogSeed run on
// every call, including when the format is already current: the convergence
// is how an existing catalog picks up what a later release adds.
//
// A catalog at a format newer than this binary knows (written by a newer
// pooler) is left untouched, including the convergence and catalogSeed: a
// newer format may have dropped or renamed something this binary would
// recreate.
//
// It runs under a transaction-scoped advisory lock, so concurrent callers
// serialize and the loser sees the winner's format once it acquires the lock.
// On an existing catalog it also locks the catalog_state row before anything
// else, keeping catalogStore.write's lock order (catalog_state, then the other
// catalog tables, which the DDL of a migration or the convergence locks), and
// advances the versions as the applied migrations declare. A fresh or
// legacy catalog has no snapshot to invalidate, so it advances nothing.
//
// rule is the consensus rule this pooler is the primary under, which labels
// the versions it publishes. It is passed in rather than read from the
// StateManager because the serving transition that runs this has not yet made
// this pooler the primary there.
func (pm *MultipoolerManager) ensureCatalogSchema(ctx context.Context, rule *clustermetadatapb.RuleNumber) error {
	latest := latestCatalogFormat()
	var (
		current  int
		changes  []schemadiff.Change
		versions catalogVersions
	)
	ensure := func(execCtx context.Context, tx executor.InternalTx) error {
		if _, err := tx.QueryArgs(execCtx, "SELECT pg_advisory_xact_lock($1)", catalogSchemaLockKey); err != nil {
			return mterrors.Wrap(err, "failed to lock catalog schema")
		}
		// Set after the advisory lock, whose wait (for another ensure) blocks no
		// reader and is bounded by catalogSchemaTimeout instead.
		if _, err := tx.Query(execCtx, "SET LOCAL lock_timeout = '"+catalogSchemaLockTimeout+"'"); err != nil {
			return mterrors.Wrap(err, "failed to set the catalog schema lock timeout")
		}

		var existed bool
		var err error
		if current, existed, err = readCatalogFormat(execCtx, tx); err != nil {
			return err
		}
		if current > latest {
			pm.logger.WarnContext(ctx, "catalog format is newer than this binary knows; leaving it unchanged",
				"format_version", current, "latest_known_format_version", latest)
			return errCatalogNothingToCommit
		}

		// change is the strongest effect any applied migration declares; the
		// catalogChange values are ordered by strength.
		change := catalogNoSnapshotChange
		if current < latest {
			pm.logger.InfoContext(ctx, "upgrading catalog schema",
				"from_format_version", current, "to_format_version", latest)
			for _, m := range catalogMigrations[current:] {
				for _, stmt := range m.statements {
					if _, err := tx.Query(execCtx, stmt); err != nil {
						return mterrors.Wrap(err, fmt.Sprintf("failed to apply catalog format %d migration", m.version))
					}
				}
				change = max(change, m.change)
			}
		}

		if changes, err = convergeCatalog(execCtx, tx); err != nil {
			return mterrors.Wrap(err, "failed to converge the catalog to its declaration")
		}
		if len(changes) > 0 {
			objects := make([]string, len(changes))
			for i, c := range changes {
				objects[i] = c.Object
			}
			pm.logger.InfoContext(ctx, "converged the catalog to its declaration",
				"statements", len(changes), "objects", slices.Compact(objects))
		}
		for _, stmt := range catalogSeed {
			if _, err := tx.Query(execCtx, stmt); err != nil {
				return mterrors.Wrap(err, "failed to seed catalog")
			}
		}
		if current < latest {
			for _, m := range catalogMigrations[current:] {
				for _, stmt := range m.postStatements {
					if _, err := tx.Query(execCtx, stmt); err != nil {
						return mterrors.Wrap(err, fmt.Sprintf("failed to apply catalog format %d data migration", m.version))
					}
				}
			}
		}
		if err := fillConnInfo(execCtx, tx, pm.logger); err != nil {
			return err
		}

		// Skip the write when the format is already current, so an ensure at the
		// current format does not rewrite the catalog_state row.
		if _, err := tx.QueryArgs(execCtx,
			"UPDATE multigres.catalog_state SET format_version = $1 WHERE format_version IS DISTINCT FROM $1", latest); err != nil {
			return mterrors.Wrap(err, "failed to record catalog format version")
		}

		if existed && change != catalogNoSnapshotChange {
			if versions, err = advanceCatalogVersions(execCtx, tx, change == catalogInvalidatesPlans); err != nil {
				return err
			}
		}
		return nil
	}
	// The convergence and the seed write only what is missing, and nothing
	// here counts what they wrote, so an ensure reports that it wrote.
	err := pm.catalog.transact(ctx, catalogSchemaTimeout, "catalog schema", func(execCtx context.Context, tx executor.InternalTx) (bool, error) {
		return true, ensure(execCtx, tx)
	})
	if err != nil {
		return err
	}
	pm.reportBreakingCatalogChanges(ctx, changes)
	// During a serving transition the health streamer does not yet advertise
	// this pooler as the primary under rule, so it drops this; the gateways
	// refetch the snapshot of a new primary anyway, and the catalog version
	// refresh rereads catalog_state.
	if versions != (catalogVersions{}) {
		pm.publishCatalogWrite(rule, versions)
	}

	if current < latest {
		pm.logger.InfoContext(ctx, "successfully upgraded catalog schema", "format_version", latest)
	}
	return nil
}

// fillConnInfo gives every connection that has no conninfo the conninfo and the dsn
// CreateConnection stores for its dsn (legacyConnInfo), so that a converted connection is the one
// that would be created now. It runs on every full ensure and finds nothing to do, and writes
// nothing, once the connections are filled. A dsn that does not parse or does not validate (no password, a socket host) leaves
// its connection as it is, without a conninfo, which every reader reports as a connection to drop
// and create again; the log names the connection and never the dsn or anything parsed from it,
// which holds the password.
//
// A change to what fillConnInfo or legacyConnInfo does is a change to the full
// ensure: bump catalogEnsureRevision with it.
func fillConnInfo(ctx context.Context, tx executor.InternalTx, logger *slog.Logger) error {
	res, err := tx.Query(ctx, selectUnfilledConnectionsSQL)
	if err != nil {
		return mterrors.Wrap(err, "failed to list connections without a conninfo")
	}
	for _, row := range res.Rows {
		var id int64
		var name, dsn string
		if err := executor.ScanRow(row, &id, &name, &dsn); err != nil {
			return mterrors.Wrap(err, "failed to read a connection without a conninfo")
		}
		conninfo, rendering, err := legacyConnInfo(dsn)
		if err != nil {
			logger.WarnContext(ctx, "connection cannot be converted and is unusable until it is dropped and created again",
				"connection", name)
			continue
		}
		if _, err := tx.QueryArgs(ctx, fillConnInfoSQL, conninfo, rendering, id); err != nil {
			return mterrors.Wrap(err, "failed to store the conninfo of a connection")
		}
	}
	return nil
}

// legacyConnInfo returns what CreateConnection stores for a dsn: the conninfo, as JSON, and the
// dsn column's canonical rendering of it. The error holds nothing of the dsn.
func legacyConnInfo(dsn string) (conninfo, rendering string, err error) {
	conn, err := backingconn.FromDSN(dsn)
	if err != nil {
		return "", "", err
	}
	encoded, err := json.Marshal(conn)
	if err != nil {
		return "", "", err
	}
	return string(encoded), conn.DSN(), nil
}

// readCatalogFormat returns the catalog's current format version and whether
// multigres.catalog_state exists. A missing catalog_state means format 0:
// either a fresh shard or the legacy (pre-versioning) catalog tables. When it
// exists, the read locks its row for the rest of the transaction, which is
// the first catalog lock ensureCatalogSchema takes.
func readCatalogFormat(ctx context.Context, tx executor.InternalTx) (int, bool, error) {
	result, err := tx.Query(ctx, "SELECT to_regclass('multigres.catalog_state') IS NOT NULL")
	if err != nil {
		return 0, false, mterrors.Wrap(err, "failed to check for catalog_state table")
	}
	var exists bool
	if err := executor.ScanSingleRow(result, &exists); err != nil {
		return 0, false, mterrors.Wrap(err, "failed to check for catalog_state table")
	}
	if !exists {
		return 0, false, nil
	}

	result, err = tx.Query(ctx, "SELECT format_version FROM multigres.catalog_state FOR UPDATE")
	if err != nil {
		return 0, true, mterrors.Wrap(err, "failed to read catalog format version")
	}
	var version int
	if err := executor.ScanSingleRow(result, &version); err != nil {
		return 0, true, mterrors.Wrap(err, "failed to read catalog format version")
	}
	return version, true, nil
}

// reportBreakingCatalogChanges warns about, and counts, the statements a
// committed convergence applied that drop or retype what the catalog had
// (schemadiff.Change.Breaking). Within a format, that is what a binary does to
// what a newer binary added, as after a rollback: a dropped column loses its
// data.
func (pm *MultipoolerManager) reportBreakingCatalogChanges(ctx context.Context, changes []schemadiff.Change) {
	var breaking []string
	for _, c := range changes {
		if c.Breaking {
			breaking = append(breaking, c.SQL)
		}
	}
	if len(breaking) == 0 {
		return
	}
	pm.logger.WarnContext(ctx, "the catalog ensure dropped or retyped what the catalog had, as a binary does to what a newer one added",
		"statements", breaking)
	pm.metrics.recordCatalogBreakingChanges(ctx, len(breaking))
}
