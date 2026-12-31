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
	"fmt"
	"slices"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/schemadiff"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// ============================================================================
// The multigres Schema of a Shard
//
// Every shard has the multigres schema. ensureShardSchema keeps all of it
// current, with the same code on every shard, each time a pooler becomes the
// serving primary and at bootstrap, from:
//
//   - shardDeclaration (sidecar_declared.go): the schema as plain DDL. Every
//     shard has the per-shard sidecar (sidecar_declared.sql); the catalog
//     shard (constants.IsCatalogShard) also has the sharding catalog
//     (pg_catalog_declared.sql) and what depends on it.
//   - schemaMigrations: renames and row changes, numbered and applied once,
//     in order. A shard's format is how many it is past.
//   - on the catalog shard, catalogSeed (pg_catalog_schema.go), the catalog's
//     initial rows, and the migration store's schema.
//
// multigres.sidecar_state, one row on every shard, records the shard's
// format and the schemaDefinitionHash of the binary that last completed a
// full ensure. A full ensure writes, so ensureShardSchema skips it when the
// row already records this binary's format and hash.
//
// How to change the schema is at the top of pg_catalog_declared.sql.
// ============================================================================

// migrationScope says which shards a schemaMigration's statements run on.
type migrationScope int

const (
	// everyShard is every shard.
	everyShard migrationScope = iota
	// catalogShardOnly is the catalog shard (constants.IsCatalogShard).
	catalogShardOnly
)

// schemaMigration upgrades a shard's multigres schema from format version-1
// to version, in two phases inside ensureSchemaTransaction's transaction:
// statements run before the catalog shard's convergence to
// catalogDeclaration, and postStatements after it and catalogSeed. Each phase
// runs the missing formats in order. What goes in which is at the top of
// pg_catalog_declared.sql.
//
// scope says which shards run the statements. A shard a migration does not
// apply to runs none of them and still moves its format past the migration,
// so a format means the same migrations on every shard.
//
// change declares what the migration does to the rows a routing snapshot
// contains, as a catalogStore.write writer does: a migration that rewrites or
// backfills them must say catalogRoutingChange (or catalogInvalidatesPlans),
// so gateways holding a snapshot at the old routing_version refetch. The zero
// value, catalogNoSnapshotChange, advances nothing. Only the catalog shard
// has those rows, so only a catalogShardOnly migration may declare a change
// (TestSchemaMigrations_OnlyCatalogMigrationsDeclareAChange).
type schemaMigration struct {
	version        int
	scope          migrationScope
	statements     []string
	postStatements []string
	change         catalogChange
}

// appliesTo reports whether the migration's statements run on a shard that
// is, or is not, the catalog shard.
func (m schemaMigration) appliesTo(catalogShard bool) bool {
	return m.scope == everyShard || catalogShard
}

// schemaMigrations lists the migrations of the multigres schema, in order.
// Entry i upgrades format i to format i+1. Append new formats; never edit or
// reorder an existing entry, since deployed shards are already past it.
var schemaMigrations = []schemaMigration{
	{
		// Format 1 drops the legacy catalog tables (tablegroup,
		// tablegroup_table, shard), which only ever held the default/0-inf
		// rows and were never read, so dropping them loses nothing. On a fresh
		// shard it is a no-op. The convergence then creates the current
		// tables under the same names.
		version: 1,
		scope:   catalogShardOnly,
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
		scope:   catalogShardOnly,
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
		scope:   catalogShardOnly,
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
		scope:   catalogShardOnly,
		statements: []string{
			`ALTER TABLE IF EXISTS multigres.catalog_state ADD COLUMN IF NOT EXISTS home_tablegroup_id bigint`,
		},
	},
	// multigres.routing_rule is no longer declared, but no migration drops
	// it: binaries from before routing rules were removed read it to load the
	// catalog, so a catalog without it would leave them unable to serve as
	// the primary after a rollback. The convergence keeps it where it exists,
	// and such a binary, at the same format, creates it where it does not.
	// Drop it in a later format, once no such binary can become the primary.
}

// latestSchemaFormat returns the newest format this binary knows.
func latestSchemaFormat() int {
	return schemaMigrations[len(schemaMigrations)-1].version
}

// schemaEnsureRevision versions what the full ensure does beyond the SQL
// schemaDefinitionHash covers: its Go steps, such as ensureShardRefType,
// createBackendVpidTable, upgradeHeartbeatTable, the convergence, fillConnInfo
// and legacyConnInfo, and their order. Bump it on any change to them, or
// shards that recorded the previous hash never run the changed steps.
const schemaEnsureRevision = 5

// The schemaDefinitionHash of the catalog shard and of every other shard. A
// hash identifies everything a full ensure applies on that kind of shard:
// schemaEnsureRevision, latestSchemaFormat, every migration with its scope,
// shardDeclaration and, on the catalog shard, catalogSeed and the migration
// store's schema. Two binaries with the same hash apply the same schema, so
// one whose hash the shard already records has nothing to apply. A change to
// the full ensure must change the hash: SQL through the lists and the
// declarations, anything else through schemaEnsureRevision.
var (
	catalogShardDefinitionHash = computeSchemaDefinitionHash(schemaEnsureRevision, true)
	otherShardDefinitionHash   = computeSchemaDefinitionHash(schemaEnsureRevision, false)
)

// schemaDefinitionHash returns the hash of this pooler's kind of shard.
func (pm *MultipoolerManager) schemaDefinitionHash() string {
	if pm.isCatalogShard() {
		return catalogShardDefinitionHash
	}
	return otherShardDefinitionHash
}

// computeSchemaDefinitionHash computes the schemaDefinitionHash of the
// catalog shard, or of every other shard, at the ensure revision given.
func computeSchemaDefinitionHash(revision int, catalogShard bool) string {
	h := sha256.New()
	add := func(stmts ...string) {
		for _, stmt := range stmts {
			// The length prefix keeps the boundaries between statements in the hash.
			fmt.Fprintf(h, "%d:%s\n", len(stmt), stmt)
		}
	}
	add(fmt.Sprintf("ensure revision %d", revision))
	add(fmt.Sprintf("format %d", latestSchemaFormat()))
	for _, m := range schemaMigrations {
		add(fmt.Sprintf("migration %d scope %d", m.version, m.scope))
		add(m.statements...)
		add("post")
		add(m.postStatements...)
	}
	add("declaration")
	add(shardDeclaration(catalogShard))
	if catalogShard {
		add("seed")
		add(catalogSeed...)
		add("migration schema")
		add(migration.SchemaSQL()...)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// The statements of the two state rows. multigres.sidecar_state is on every
// shard. multigres.catalog_state, on the catalog shard, also holds the format
// and hash, for the binaries that know no sidecar_state (see
// ensureShardSchema).
const (
	// createSidecarStateSQL creates multigres.sidecar_state.
	createSidecarStateSQL = `CREATE TABLE IF NOT EXISTS multigres.sidecar_state (
	singleton       boolean PRIMARY KEY DEFAULT true CHECK (singleton),
	format_version  integer NOT NULL,
	definition_hash text
)`

	// sidecarStateSQL reads the format and definition hash sidecar_state
	// records: one row, or none. It takes no row lock and writes nothing.
	sidecarStateSQL = `SELECT format_version, definition_hash FROM multigres.sidecar_state`

	// catalogDefinitionSQL reads the format and definition hash catalog_state
	// records. to_jsonb reads the hash without failing on a catalog_state
	// from before the column existed, so one plain SELECT answers for every
	// catalog that has catalog_state.
	catalogDefinitionSQL = `SELECT format_version, to_jsonb(s)->>'definition_hash' FROM multigres.catalog_state s`

	// seedSidecarStateSQL inserts the row of sidecar_state, at format 0,
	// where the table has none, as catalogSeed inserts the row of
	// catalog_state.
	seedSidecarStateSQL = `INSERT INTO multigres.sidecar_state (format_version) VALUES (0) ON CONFLICT (singleton) DO NOTHING`
)

// recordFormatSQL returns the statement that records the format ($1) in the
// row of a state table. It only raises a format: it never lowers one, and
// writes nothing when the row is already at it.
func recordFormatSQL(table string) string {
	return "UPDATE multigres." + table + " SET format_version = $1 WHERE format_version < $1"
}

// recordDefinitionSQL returns the statement that records, in the row of a
// state table, the definition hash ($1) of the binary that completed a full
// ensure. It writes only at this binary's format ($2), so it never marks a
// newer format as ensured, and only when the hash changes.
func recordDefinitionSQL(table string) string {
	return "UPDATE multigres." + table + " SET definition_hash = $1\nWHERE format_version = $2 AND definition_hash IS DISTINCT FROM $1"
}

// The format and hash records of the two state rows.
var (
	recordSidecarFormatSQL     = recordFormatSQL("sidecar_state")
	recordCatalogFormatSQL     = recordFormatSQL("catalog_state")
	recordSidecarDefinitionSQL = recordDefinitionSQL("sidecar_state")
	recordCatalogDefinitionSQL = recordDefinitionSQL("catalog_state")
)

// ensureShardSchema brings the whole multigres schema of this pooler's shard
// up to date. It runs the same steps on every shard; the ones that concern
// the sharding catalog run only on the catalog shard (pm.isCatalogShard).
//
// Called from two locations:
//
//   - createSidecarSchema, so a freshly bootstrapping primary has the whole
//     schema, and its state recorded, before the first backup.
//
//   - beforeServingPrimary, the StateManager hook that runs on every
//     transition to serving primary (open, resume, promotion, the release of a
//     serving hold), so a pooler never serves as the primary of a shard whose
//     schema is out of date. A failure keeps it from serving as the primary
//     until a later transition succeeds.
//
// Because it gates serving, it must write nothing when everything is already
// in place: a write assigns a transaction id, and under synchronous
// replication its commit waits for a standby. In order, it:
//
//  1. Reads the recorded state with plain SELECTs, without a lock or a write
//     (schemaStateCurrent). When the state is current, or at a format newer
//     than this binary knows, it goes to step 4.
//  2. Runs the sidecar helpers, each of which reads before it writes:
//     ensureShardRefType, createBackendVpidTable and upgradeHeartbeatTable.
//     ensureShardRefType goes first: it renames a legacy multigres.shard_key
//     composite type, which must be gone before the catalog shard's
//     convergence creates the multigres.shard_key table.
//  3. Runs ensureSchemaTransaction, one transaction that applies the missing
//     schemaMigrations and records the format, and on the catalog shard also
//     converges the catalog and seeds it. On the catalog shard it then
//     ensures the migration store's schema, which needs the catalog. Last, it
//     records this binary's schemaDefinitionHash. An error anywhere returns
//     before the hash is recorded, so the next call runs steps 2 and 3 again.
//  4. Grants the probe role its read access to the heartbeat table, on every
//     call that reaches it: the role can be created after the shard's schema
//     was ensured. The grant checks before it writes, and a failure is
//     logged, not returned.
//
// The state is current when multigres.sidecar_state records this binary's
// latestSchemaFormat and schemaDefinitionHash. On the catalog shard,
// multigres.catalog_state must record them too. Binaries that know no
// sidecar_state read and write only catalog_state: one of them that becomes
// the primary converges the catalog to its own declaration and records its
// own hash there, leaving sidecar_state as it was, and catalog_state is what
// shows it.
//
// A format newer than this binary knows, in either row, means a newer binary
// ensured the schema and may have dropped or renamed something this binary
// would create again. The schema is then left untouched, with a warning, in
// step 1 and again under the lock in step 3.
//
// The format a full ensure starts from is the one sidecar_state records. On
// the catalog shard it is the lower of that and the one catalog_state
// records, where a missing catalog_state counts as 0 and a missing
// sidecar_state row is not counted; so a catalog shard that has no
// sidecar_state starts from catalog_state's format. A shard with neither row
// starts from 0.
//
// Mixed versions during a roll: a newer format is never touched (above). At
// the same format, a binary whose hash differs from a recorded one runs the
// full ensure and records its own hash, so the other binary runs its full
// ensure again on its next serving transition. On the catalog shard that
// ensure converges the catalog to its own declaration, dropping what a newer
// binary added to it at that format. The exception is the migrator's
// stat_migration view, which is replaced only if its definition differs from
// the running binary's.
//
// rule is the consensus rule this pooler is the primary under, which labels
// the catalog versions the ensure publishes. It is passed in rather than read
// from the StateManager because the serving transition that runs this has not
// yet made this pooler the primary there.
func (pm *MultipoolerManager) ensureShardSchema(ctx context.Context, rule *clustermetadatapb.RuleNumber) error {
	current, err := pm.schemaStateCurrent(ctx)
	if err != nil {
		return err
	}
	if !current {
		if err := pm.ensureShardSchemaFully(ctx, rule); err != nil {
			return err
		}
	}

	// The probe role can be created after bootstrap, so grant on every
	// ensure. The probe is optional, so a failure is not returned.
	if err := pm.grantHeartbeatToProbe(ctx); err != nil {
		pm.logger.WarnContext(ctx, "failed to grant heartbeat read access to the probe role", "error", err)
	}
	return nil
}

// schemaStateCurrent reports whether the shard needs no full ensure: every
// state row it has to have records this binary's format and
// schemaDefinitionHash, or one of them records a newer format, which it warns
// about. A missing table or row needs a full ensure.
func (pm *MultipoolerManager) schemaStateCurrent(ctx context.Context) (bool, error) {
	reads := []struct{ table, sql string }{{"sidecar_state", sidecarStateSQL}}
	if pm.isCatalogShard() {
		reads = append(reads, struct{ table, sql string }{"catalog_state", catalogDefinitionSQL})
	}
	latest, want := latestSchemaFormat(), pm.schemaDefinitionHash()
	current := true
	for _, read := range reads {
		format, hash, recorded, err := pm.readSchemaState(ctx, read.table, read.sql)
		if err != nil {
			return false, err
		}
		if recorded && format > latest {
			pm.logger.WarnContext(ctx, "schema format is newer than this binary knows; leaving the multigres schema unchanged",
				"state", read.table, "format_version", format, "latest_known_format_version", latest)
			return true, nil
		}
		if !recorded || format != latest || hash == nil || *hash != want {
			current = false
		}
	}
	return current, nil
}

// readSchemaState reads the format and definition hash one state row records,
// with one plain SELECT. recorded is false when the table or its row is
// missing.
func (pm *MultipoolerManager) readSchemaState(ctx context.Context, table, sql string) (format int, hash *string, recorded bool, err error) {
	execCtx, cancel := context.WithTimeout(ctx, catalogSchemaTimeout)
	defer cancel()
	res, err := pm.adminQuery(execCtx, sql)
	if mterrors.ExtractSQLSTATE(err) == mterrors.PgSSUndefinedTable {
		return 0, nil, false, nil
	}
	if err != nil {
		return 0, nil, false, mterrors.Wrapf(err, "failed to read %s", table)
	}
	if res == nil || len(res.Rows) == 0 {
		return 0, nil, false, nil
	}
	if err := executor.ScanSingleRow(res, &format, &hash); err != nil {
		return 0, nil, false, mterrors.Wrapf(err, "failed to read %s", table)
	}
	return format, hash, true, nil
}

// ensureShardSchemaFully is steps 2 and 3 of ensureShardSchema: the sidecar
// helpers, ensureSchemaTransaction, the migration store's schema on the
// catalog shard, and the record of the hash.
func (pm *MultipoolerManager) ensureShardSchemaFully(ctx context.Context, rule *clustermetadatapb.RuleNumber) error {
	// shard_ref goes first: ensuring it renames a legacy multigres.shard_key
	// composite, which must happen before the convergence creates the
	// multigres.shard_key table on the catalog shard.
	if err := pm.ensureShardRefType(ctx); err != nil {
		return err
	}
	// backend_vpid maps live backend pids to gateway virtual pids.
	if err := pm.createBackendVpidTable(ctx); err != nil {
		return err
	}
	// The heartbeat table is created once at bootstrap, so a shard bootstrapped by an
	// older release lacks the columns this release's heartbeat queries name. A failure
	// stops the pooler serving as the primary: it could not write heartbeats.
	if err := pm.upgradeHeartbeatTable(ctx); err != nil {
		return err
	}

	leftAlone, err := pm.ensureSchemaTransaction(ctx, rule)
	if err != nil || leftAlone {
		return err
	}
	catalogShard := pm.isCatalogShard()
	if catalogShard {
		// The migrator's schema needs multigres.connections, so it goes
		// after the catalog.
		if err := pm.ensureCatalogMigrationSchema(ctx); err != nil {
			return err
		}
	}

	records := []string{recordSidecarDefinitionSQL}
	if catalogShard {
		records = append(records, recordCatalogDefinitionSQL)
	}
	for _, record := range records {
		execCtx, cancel := context.WithTimeout(ctx, catalogSchemaTimeout)
		err := pm.adminExecArgs(execCtx, record, pm.schemaDefinitionHash(), latestSchemaFormat())
		cancel()
		if err != nil {
			return mterrors.Wrap(err, "failed to record the schema definition hash")
		}
	}
	return nil
}

// ensureSchemaTransaction brings the shard's schema to latestSchemaFormat in
// one transaction. It applies the statements of the missing schemaMigrations
// that apply to the shard, in order. On the catalog shard it then converges
// the catalog to catalogDeclaration and runs catalogSeed, on every call,
// including when the format is already current: the convergence is how an
// existing catalog picks up what a later release adds. It then applies the
// missing migrations' postStatements, in order, on the catalog shard fills
// the conninfo of the connections that lack one (fillConnInfo), and records
// the format in sidecar_state and, on the catalog shard, in catalog_state.
//
// A schema at a format newer than this binary knows is left untouched, which
// leftAlone reports: nothing is written and the caller records no hash.
//
// It runs under a transaction-scoped advisory lock, so concurrent callers
// serialize and the loser sees the winner's format once it acquires the lock.
// On the catalog shard it locks the catalog_state row, where there is one,
// before anything else, keeping catalogStore.write's lock order (catalog_state,
// then the other catalog tables, which the DDL of a migration or the
// convergence locks), runs in catalogStore.transact, as every transaction
// that writes a catalog table does, and advances the catalog versions as the
// applied migrations declare. A fresh or legacy catalog has no snapshot to
// invalidate, so it advances nothing. On any other shard it is a plain
// transaction on the admin pool.
func (pm *MultipoolerManager) ensureSchemaTransaction(ctx context.Context, rule *clustermetadatapb.RuleNumber) (leftAlone bool, err error) {
	catalogShard := pm.isCatalogShard()
	latest := latestSchemaFormat()
	var (
		current  int
		changes  []schemadiff.Change
		versions catalogVersions
	)
	ensure := func(execCtx context.Context, tx executor.InternalTx) error {
		if _, err := tx.QueryArgs(execCtx, "SELECT pg_advisory_xact_lock($1)", catalogSchemaLockKey); err != nil {
			return mterrors.Wrap(err, "failed to lock the shard schema")
		}
		// Set after the advisory lock, whose wait (for another ensure) blocks no
		// reader and is bounded by catalogSchemaTimeout instead.
		if _, err := tx.Query(execCtx, "SET LOCAL lock_timeout = '"+catalogSchemaLockTimeout+"'"); err != nil {
			return mterrors.Wrap(err, "failed to set the shard schema lock timeout")
		}

		// The catalog_state row is the first catalog lock.
		var catalogFormat int
		var catalogExisted bool
		var err error
		if catalogShard {
			var table bool
			if catalogFormat, table, catalogExisted, err = readStateFormat(execCtx, tx, "catalog_state"); err != nil {
				return err
			}
			// catalogSeed inserts the row in the transaction that creates
			// the table, so the table never commits without it.
			if table && !catalogExisted {
				return mterrors.New(mtrpcpb.Code_INTERNAL, "failed to read catalog format version: catalog_state has no row")
			}
		}
		sidecarFormat, sidecarTable, sidecarRow, err := readStateFormat(execCtx, tx, "sidecar_state")
		if err != nil {
			return err
		}
		if max(catalogFormat, sidecarFormat) > latest {
			pm.logger.WarnContext(ctx, "schema format is newer than this binary knows; leaving the multigres schema unchanged",
				"sidecar_format_version", sidecarFormat, "catalog_format_version", catalogFormat, "latest_known_format_version", latest)
			leftAlone = true
			return errCatalogNothingToCommit
		}
		switch {
		case catalogShard && sidecarRow:
			current = min(sidecarFormat, catalogFormat)
		case catalogShard:
			current = catalogFormat
		default:
			current = sidecarFormat
		}
		if !sidecarTable {
			if _, err := tx.Query(execCtx, createSidecarStateSQL); err != nil {
				return mterrors.Wrap(err, "failed to create the sidecar_state table")
			}
		}
		if !sidecarRow {
			if _, err := tx.Query(execCtx, seedSidecarStateSQL); err != nil {
				return mterrors.Wrap(err, "failed to insert the sidecar_state row")
			}
		}

		// change is the strongest effect any applied migration declares; the
		// catalogChange values are ordered by strength.
		change := catalogNoSnapshotChange
		missing := schemaMigrations[current:]
		if len(missing) > 0 {
			pm.logger.InfoContext(ctx, "upgrading the multigres schema",
				"from_format_version", current, "to_format_version", latest)
		}
		for _, m := range missing {
			if !m.appliesTo(catalogShard) {
				continue
			}
			for _, stmt := range m.statements {
				if _, err := tx.Query(execCtx, stmt); err != nil {
					return mterrors.Wrap(err, fmt.Sprintf("failed to apply schema format %d migration", m.version))
				}
			}
			change = max(change, m.change)
		}

		if catalogShard {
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
		}
		for _, m := range missing {
			if !m.appliesTo(catalogShard) {
				continue
			}
			for _, stmt := range m.postStatements {
				if _, err := tx.Query(execCtx, stmt); err != nil {
					return mterrors.Wrap(err, fmt.Sprintf("failed to apply schema format %d data migration", m.version))
				}
			}
		}
		if catalogShard {
			if err := fillConnInfo(execCtx, tx, pm.logger); err != nil {
				return err
			}
		}

		if _, err := tx.QueryArgs(execCtx, recordSidecarFormatSQL, latest); err != nil {
			return mterrors.Wrap(err, "failed to record the schema format version")
		}
		if catalogShard {
			if _, err := tx.QueryArgs(execCtx, recordCatalogFormatSQL, latest); err != nil {
				return mterrors.Wrap(err, "failed to record catalog format version")
			}
			if catalogExisted && change != catalogNoSnapshotChange {
				if versions, err = advanceCatalogVersions(execCtx, tx, change == catalogInvalidatesPlans); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := pm.schemaTransact(ctx, ensure); err != nil {
		return false, err
	}
	if leftAlone {
		return true, nil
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
		pm.logger.InfoContext(ctx, "successfully upgraded the multigres schema", "format_version", latest)
	}
	return false, nil
}

// schemaTransact runs body in one transaction on the admin pool, under
// catalogSchemaTimeout, and commits it unless body returns an error;
// errCatalogNothingToCommit ends it without a commit and without failing. On
// the catalog shard the transaction writes catalog tables, so it runs in
// catalogStore.transact, which records where it ended. On any other shard it
// is a plain transaction.
func (pm *MultipoolerManager) schemaTransact(ctx context.Context, body func(ctx context.Context, tx executor.InternalTx) error) error {
	if pm.isCatalogShard() {
		// The convergence and the seed write only what is missing, and
		// nothing here counts what they wrote, so an ensure reports that it
		// wrote.
		return pm.catalog.transact(ctx, catalogSchemaTimeout, "shard schema", func(execCtx context.Context, tx executor.InternalTx) (bool, error) {
			return true, body(execCtx, tx)
		})
	}
	queryService := pm.internalQueryService()
	if queryService == nil {
		return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "internal query service unavailable for the shard schema")
	}
	execCtx, cancel := context.WithTimeout(ctx, catalogSchemaTimeout)
	defer cancel()
	tx, err := queryService.BeginAdmin(execCtx)
	if err != nil {
		return mterrors.Wrap(err, "failed to begin shard schema transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := body(execCtx, tx); err != nil {
		if err == errCatalogNothingToCommit { //nolint:errorlint // the sentinel itself, never wrapped
			return nil
		}
		return err
	}
	if err := tx.Commit(execCtx); err != nil {
		return mterrors.Wrap(err, "failed to commit shard schema transaction")
	}
	return nil
}

// readStateFormat returns the format a state table (sidecar_state or
// catalog_state) records, whether the table exists and whether it holds its
// row. A missing table or row means format 0. When the row exists, the read
// locks it for the rest of the transaction.
func readStateFormat(ctx context.Context, tx executor.InternalTx, table string) (format int, tableExists, rowExists bool, err error) {
	result, err := tx.Query(ctx, "SELECT to_regclass('multigres."+table+"') IS NOT NULL")
	if err != nil {
		return 0, false, false, mterrors.Wrapf(err, "failed to check for %s table", table)
	}
	if err := executor.ScanSingleRow(result, &tableExists); err != nil {
		return 0, false, false, mterrors.Wrapf(err, "failed to check for %s table", table)
	}
	if !tableExists {
		return 0, false, false, nil
	}
	result, err = tx.Query(ctx, "SELECT format_version FROM multigres."+table+" FOR UPDATE")
	if err != nil {
		return 0, true, false, mterrors.Wrapf(err, "failed to read %s format version", table)
	}
	if result == nil || len(result.Rows) == 0 {
		return 0, true, false, nil
	}
	if err := executor.ScanSingleRow(result, &format); err != nil {
		return 0, true, false, mterrors.Wrapf(err, "failed to read %s format version", table)
	}
	return format, true, true, nil
}
