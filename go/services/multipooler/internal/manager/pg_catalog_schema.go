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
	"time"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/shardindex"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/migration"
)

// ============================================================================
// Sharding Catalog Schema (catalog shard only)
//
// The sharding catalog (tablegroups, shards, tables, shard indexes and keys,
// operations, named connections, routing rules, admission fences and their
// acks) lives in the multigres schema on the catalog shard (see
// constants.IsCatalogShard). ensureCatalogShard keeps it current each time a
// pooler becomes the serving primary (see ensureSidecarSchemas), from three
// lists:
//
//   - catalogMigrations: breaking changes (drop or rename a table or column,
//     change a type or constraint, backfill or delete data), numbered and
//     applied once, in order. A migration's schema changes run before
//     catalogTables and its data changes after it (see catalogMigration).
//     multigres.catalog_state.format_version counts how many have been
//     applied.
//   - catalogTables: every catalog table, declared idempotently and re-run by
//     every full ensure. Additive changes (a new table, a new nullable or
//     defaulted column) are appended here and need no format bump.
//   - catalogSeed: the initial rows, inserted idempotently by every full
//     ensure.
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
// for once it holds the advisory lock. Its DDL takes table locks (CREATE INDEX
// IF NOT EXISTS a ShareLock, ALTER TABLE ... ADD COLUMN IF NOT EXISTS an
// AccessExclusiveLock) even when it changes nothing, and a lock request
// waiting behind a long-running reader of the table also queues every new
// reader behind it. A timeout fails the ensure, and the monitor retries it.
const catalogSchemaLockTimeout = "1s"

// catalogMigration upgrades the catalog from format version-1 to version, in
// two phases inside ensureCatalogSchema's transaction:
//
//   - statements run before catalogTables, against the catalog as the previous
//     format left it: a schema change (drop, rename, retype) that catalogTables
//     must not see the old shape of. On a fresh shard the tables do not exist
//     yet, so these must be no-ops there (IF EXISTS).
//   - postStatements run after catalogTables and catalogSeed, so every current
//     table and the initial rows exist: a data migration (a backfill, or
//     deleting rows an older binary left) that is plain SQL against the
//     current tables. On a fresh shard the tables are new, so these must find
//     nothing to do there.
//
// Each phase runs the missing formats in order.
//
// change declares what the migration does to the rows a routing snapshot
// contains, as a writeCatalog writer does: a migration that rewrites or
// backfills them must say catalogRoutingChange (or catalogInvalidatesPlans),
// so gateways holding a snapshot at the old routing_version refetch. The zero
// value, catalogNoSnapshotChange, advances nothing.
type catalogMigration struct {
	version        int
	statements     []string
	postStatements []string
	change         catalogChange
}

// connectionsTableSQL declares multigres.connections: named connections to a
// postgres, shared by every feature that stores one (the migrator's sources,
// unmanaged poolers). dsn is a libpq connection string, in either form: a
// postgres:// URI or space-separated keyword=value pairs. It includes the
// password, so the table gets no PUBLIC grant and is readable only through the
// admin pool, like every other catalog table.
//
// connection_id is GENERATED BY DEFAULT, not ALWAYS: the migrator assigns its
// own ids (the creation time in nanoseconds), which are far above any value the
// sequence reaches. Rows created without an id take the sequence.
const connectionsTableSQL = `CREATE TABLE IF NOT EXISTS multigres.connections (
	connection_id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
	name          text NOT NULL UNIQUE,
	dsn           text NOT NULL,
	owner_role    text NOT NULL DEFAULT '',
	created_at    timestamptz NOT NULL DEFAULT now()
)`

// connectionsConnInfoColumnSQL adds multigres.connections.conninfo: the connection as JSON
// (backingconn.Conn), the source of truth that every consumer reads; dsn is its canonical
// rendering. It holds the password, like dsn, and is protected the same way. It is an ALTER, not
// part of the CREATE TABLE, so that it also reaches a catalog that has created the table.
//
// The column is nullable, so it can be added to a table that has rows. A row created before the
// column existed has no conninfo until fillConnInfo gives it one, and one that cannot be given one
// keeps none; every reader treats a NULL as a connection it cannot read. CreateConnection always
// writes it.
//
// The CHECK constraint keeps what is structurally wrong out of the column, whoever writes it: an
// object whose host and port are arrays of at least one entry, every host a non-empty string,
// every port a whole number from 1 to 65535, and one port or one for each host. libpq's other
// rules are checked in Go (backingconn.Conn.Validate). The CASE evaluates the paths only for a
// value of the shape they expect, which a plain AND does not: strict jsonpath fails a missing key
// with an error and not with a false, and a NULL where a CHECK needs a false would let the row in.
// A NULL conninfo is allowed by the first branch, explicitly.
//
// ADD COLUMN IF NOT EXISTS skips the whole clause, constraint included, where the column exists.
const connectionsConnInfoColumnSQL = `ALTER TABLE multigres.connections ADD COLUMN IF NOT EXISTS conninfo jsonb
	CONSTRAINT connections_conninfo_servers CHECK (
		conninfo IS NULL OR CASE
			WHEN coalesce(jsonb_typeof(conninfo) = 'object', false)
			 AND coalesce(jsonb_typeof(conninfo->'host') = 'array', false)
			 AND coalesce(jsonb_typeof(conninfo->'port') = 'array', false)
			THEN jsonb_array_length(conninfo->'host') >= 1
			 AND jsonb_array_length(conninfo->'port') >= 1
			 AND NOT jsonb_path_exists(conninfo, 'strict $.host[*] ? (@.type() != "string" || @ == "")')
			 AND NOT jsonb_path_exists(conninfo, 'strict $.port[*] ? (@.type() != "number" || @ < 1 || @ > 65535 || @ != @.floor())')
			 AND (jsonb_array_length(conninfo->'port') = 1
			      OR jsonb_array_length(conninfo->'port') = jsonb_array_length(conninfo->'host'))
			ELSE false
		END
	)`

// catalogTableEnsureSQL keeps the historical DDL intact but avoids taking an
// AccessExclusiveLock for an already-present conninfo column. A reader of
// stat_migration also holds AccessShareLock on connections.
func catalogTableEnsureSQL(stmt string) string {
	if stmt != connectionsConnInfoColumnSQL {
		return stmt
	}
	return `DO $conninfo$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_attribute
    WHERE attrelid = to_regclass('multigres.connections') AND attname = 'conninfo' AND NOT attisdropped) THEN
    ` + stmt + `;
  END IF;
END $conninfo$`
}

// selectUnfilledConnectionsSQL lists the connections that have a dsn and no conninfo, and
// fillConnInfoSQL gives one its conninfo and the canonical rendering of it as its dsn. The write
// names the row and requires the column to be empty, so it changes nothing that a concurrent setup
// or CreateConnection has written.
const (
	selectUnfilledConnectionsSQL = `SELECT connection_id, name, dsn FROM multigres.connections WHERE conninfo IS NULL ORDER BY connection_id`
	fillConnInfoSQL              = `UPDATE multigres.connections SET conninfo = $1::jsonb, dsn = $2 WHERE connection_id = $3 AND conninfo IS NULL`
)

// catalogMigrations lists the breaking catalog changes, in order. Entry i
// upgrades format i to format i+1. Append new formats; never edit or reorder
// an existing entry, since deployed catalogs have already applied it.
//
// A migration's statements run before catalogTables, so on a fresh shard they
// run against tables that do not exist yet and must be no-ops there (IF
// EXISTS); a fresh shard gets the current shape from catalogTables directly.
// Its postStatements run after catalogTables, as plain SQL against the
// current tables, and must find nothing to do on a fresh shard. A migration that
// changes the shape of something catalogTables declares must also edit or
// remove that catalogTables statement in the same change, or the next full ensure
// recreates the old shape; the golden test in pg_catalog_schema_test.go allows
// such an edit only together with a new migration.
var catalogMigrations = []catalogMigration{
	{
		// Format 1 drops the legacy catalog tables (tablegroup,
		// tablegroup_table, shard), which only ever held the default/0-inf
		// rows and were never read, so dropping them loses nothing. On a fresh
		// shard it is a no-op. catalogTables then creates the current tables
		// under the same names.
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
		// fences lacks until catalogTables creates it, so it runs after the
		// tables; on a fresh shard, or one whose catalog predates fences, the
		// table is new and empty.
		version: 2,
		postStatements: []string{
			`DELETE FROM multigres.admission_fence f USING multigres.operation o
WHERE f.operation_id = o.operation_id AND o.state IN ('` + opStateDone + `', '` + opStateFailed + `')`,
		},
		change: catalogRoutingChange,
	},
	{
		// Format 3 inserts the built-in hash shard index
		// (seedHashShardIndexSQL) into a catalog created before the seed had
		// it. A PRIMARY SHARD KEY uses that index unless it names another.
		// Shard indexes are in the snapshot, and the seed advances no
		// version, so the insert into an existing catalog is a migration that
		// declares the change; the seed then finds the row there. On a fresh
		// shard the table does not exist yet and the seed inserts the row.
		version: 3,
		statements: []string{`DO $do$ BEGIN
	IF to_regclass('multigres.shard_index') IS NOT NULL THEN
		` + seedHashShardIndexSQL + `;
	END IF;
	END $do$`},
		change: catalogRoutingChange,
	},
}

// seedHashShardIndexSQL inserts the built-in hash shard index under the name
// of its type. It is the shard index of a primary shard key that names none
// (docs/sharding/ddl.md).
const seedHashShardIndexSQL = `INSERT INTO multigres.shard_index (name, type, state)
	SELECT '` + shardindex.HashType + `', '` + shardindex.HashType + `', 'active'
	WHERE NOT EXISTS (SELECT 1 FROM multigres.shard_index WHERE name = '` + shardindex.HashType + `')
	ON CONFLICT (name) DO NOTHING`

// catalogTables declares every catalog table, in foreign-key dependency
// order. Every statement is idempotent and runs on every full ensure, which is
// how an existing catalog picks up tables added by a later release.
//
// Additive changes are appended: a new table as CREATE TABLE IF NOT EXISTS, a
// new nullable or defaulted column as ALTER TABLE ... ADD COLUMN IF NOT EXISTS
// after its table's CREATE, a view or function inside a DO block that creates
// it only when to_regclass or to_regprocedure finds nothing, since CREATE OR
// REPLACE is not a no-op on an existing object: it takes an AccessExclusiveLock
// on a view, which a reader idle in a transaction would block the open on, and
// rewrites the catalog row either way. Never edit a statement on its own:
// existing catalogs already have the object, so the guard skips it and they
// would never see the edit. A changed shape needs a numbered migration in
// catalogMigrations (see its comment).
//
// CREATE INDEX IF NOT EXISTS takes a ShareLock on its table before finding
// the index already exists, so every full ensure briefly blocks writes to
// shard_key until ensureCatalogSchema commits.
var catalogTables = []string{
	`CREATE TABLE IF NOT EXISTS multigres.catalog_state (
	singleton       boolean PRIMARY KEY DEFAULT true CHECK (singleton),
	format_version  integer NOT NULL,
	routing_version bigint  NOT NULL DEFAULT 0,
	plan_epoch      bigint  NOT NULL DEFAULT 0
)`,
	// A tablegroup is sharded exactly when it has more than one shard;
	// that is derived from shard rows, never stored.
	`CREATE TABLE IF NOT EXISTS multigres.tablegroup (
	tablegroup_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	name          text NOT NULL UNIQUE,
	state         text NOT NULL CHECK (state IN ('creating', 'active', 'dropping')),
	created_at    timestamptz NOT NULL DEFAULT now()
)`,
	// range_start NULL = start of keyspace; range_end NULL = end
	// (exclusive). shard_name must equal keyrange.ShardName of the
	// range, which is enforced in Go rather than SQL.
	`CREATE TABLE IF NOT EXISTS multigres.shard (
	shard_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	tablegroup_id bigint NOT NULL REFERENCES multigres.tablegroup (tablegroup_id),
	shard_name    text   NOT NULL,
	range_start   bytea,
	range_end     bytea,
	state         text   NOT NULL CHECK (state IN ('preparing', 'active', 'retired')),
	UNIQUE (tablegroup_id, shard_name)
)`,
	// Table names are unique within their schema regardless of
	// tablegroup. Whether a table is sharded comes from its tablegroup.
	`CREATE TABLE IF NOT EXISTS multigres.tablegroup_table (
	table_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	schema_name   text   NOT NULL,
	table_name    text   NOT NULL,
	tablegroup_id bigint NOT NULL REFERENCES multigres.tablegroup (tablegroup_id),
	UNIQUE (schema_name, table_name)
)`,
	// A shard index is a database-wide, named way to compute a routing
	// identifier. type is unconstrained in SQL: besides the built-in types
	// (hash, range, lookup, multicol), users can define their own shard
	// index types. params holds the per-type settings, e.g. multicol
	// components or the lookup backing table/tablegroup/owner/uniqueness.
	`CREATE TABLE IF NOT EXISTS multigres.shard_index (
	shard_index_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	name           text  NOT NULL UNIQUE,
	type           text  NOT NULL,
	params         jsonb NOT NULL DEFAULT '{}',
	state          text  NOT NULL CHECK (state IN ('preparing', 'active', 'retired'))
)`,
	// A shard key binds a table's columns to a shard index.
	`CREATE TABLE IF NOT EXISTS multigres.shard_key (
	shard_key_id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	table_id       bigint NOT NULL REFERENCES multigres.tablegroup_table (table_id),
	shard_index_id bigint NOT NULL REFERENCES multigres.shard_index (shard_index_id),
	name           text   NOT NULL,
	role           text   NOT NULL CHECK (role IN ('primary', 'secondary')),
	state          text   NOT NULL CHECK (state IN ('preparing', 'active', 'retired')),
	UNIQUE (table_id, name)
)`,
	// At most one active primary shard key per table.
	`CREATE UNIQUE INDEX IF NOT EXISTS shard_key_one_active_primary
	ON multigres.shard_key (table_id) WHERE role = 'primary' AND state = 'active'`,
	`CREATE TABLE IF NOT EXISTS multigres.shard_key_column (
	shard_key_id bigint  NOT NULL REFERENCES multigres.shard_key (shard_key_id),
	position     integer NOT NULL,
	column_name  text    NOT NULL,
	PRIMARY KEY (shard_key_id, position)
)`,
	`CREATE TABLE IF NOT EXISTS multigres.operation (
	operation_id     uuid PRIMARY KEY,
	kind             text NOT NULL,
	state            text NOT NULL,
	request          jsonb NOT NULL DEFAULT '{}',
	initiating_role  text,
	cancel_requested boolean NOT NULL DEFAULT false,
	last_error       text,
	created_at       timestamptz NOT NULL DEFAULT now(),
	updated_at       timestamptz NOT NULL DEFAULT now()
)`,
	connectionsTableSQL,
	// A routing rule says that traffic the catalog would send to a
	// tablegroup (scope 'tablegroup': the target shard's range of it) or
	// to a table (scope 'table') is served elsewhere while its operation
	// runs. The rules are validated in Go (routing_rules.go) under the
	// catalog_state row lock rather than by constraints here.
	`CREATE TABLE IF NOT EXISTS multigres.routing_rule (
	rule_id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	operation_id       uuid   NOT NULL REFERENCES multigres.operation (operation_id),
	scope              text   NOT NULL CHECK (scope IN ('tablegroup', 'table')),
	from_tablegroup_id bigint NOT NULL REFERENCES multigres.tablegroup (tablegroup_id),
	from_table_id      bigint REFERENCES multigres.tablegroup_table (table_id),
	to_tablegroup_id   bigint NOT NULL REFERENCES multigres.tablegroup (tablegroup_id),
	to_shard_id        bigint REFERENCES multigres.shard (shard_id),
	to_shard_key_id    bigint REFERENCES multigres.shard_key (shard_key_id),
	created_at         timestamptz NOT NULL DEFAULT now(),
	created_version    bigint NOT NULL,
	CHECK ((scope = 'table') = (from_table_id IS NOT NULL)),
	CHECK ((scope = 'tablegroup') = (to_shard_id IS NOT NULL))
)`,
	connectionsConnInfoColumnSQL,
	// An admission fence closes a scope to application work while its
	// operation changes routing: a whole tablegroup (shard_id NULL) or one
	// shard of it. A scope has at most one row, enforced in Go
	// (admission_fences.go) under the catalog_state row lock, and a row exists
	// only while its scope is fenced: lifting a fence deletes it. version is
	// the routing_version the fence was set at.
	`CREATE TABLE IF NOT EXISTS multigres.admission_fence (
	fence_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	operation_id  uuid   NOT NULL REFERENCES multigres.operation (operation_id),
	tablegroup_id bigint NOT NULL REFERENCES multigres.tablegroup (tablegroup_id),
	shard_id      bigint REFERENCES multigres.shard (shard_id),
	state         text   NOT NULL CHECK (state IN ('FENCING', 'FENCED')),
	version       bigint NOT NULL
)`,
	// definition_hash is the catalogDefinitionHash of the binary that last
	// completed a full ensure of this catalog, NULL until one has.
	`ALTER TABLE multigres.catalog_state ADD COLUMN IF NOT EXISTS definition_hash text`,
	// multigres.operations is how a user follows a catalog operation from SQL;
	// the gateway's CREATE and DROP TABLEGROUP notices point at it. The request
	// JSON is unpacked so the tablegroup an operation is about is readable
	// after its rows are gone. No grant: like the tablegroup statements, only a
	// superuser may read it.
	`DO $do$ BEGIN
	IF to_regclass('multigres.operations') IS NULL THEN
		CREATE VIEW multigres.operations AS
		SELECT operation_id, kind, state,
		       (request->>'tablegroup_id')::bigint AS tablegroup_id,
		       request->>'name' AS tablegroup_name,
		       request->'shards' AS shards,
		       cancel_requested, last_error, created_at, updated_at
		FROM multigres.operation;
	END IF;
	END $do$`,
	// multigres.cancel_operation asks the catalog primary's completion loop to
	// fail a tablegroup creation still in flight, which then tears down what
	// was provisioned, like DROP TABLEGROUP on a creating tablegroup. It returns
	// whether this call set the flag: false for an operation that is not a
	// pending creation or was already cancelled. Functions are executable by
	// PUBLIC by default, so that is revoked: superusers only, like the view.
	`DO $do$ BEGIN
	IF to_regprocedure('multigres.cancel_operation(uuid)') IS NULL THEN
		CREATE FUNCTION multigres.cancel_operation(uuid) RETURNS boolean
		LANGUAGE plpgsql AS $fn$
		BEGIN
			-- The catalog_state row lock every catalog writer takes first
			-- (writeCatalog in routing_snapshot.go).
			PERFORM 1 FROM multigres.catalog_state FOR UPDATE;
			UPDATE multigres.operation SET cancel_requested = true, updated_at = now()
			WHERE operation_id = $1 AND kind = 'create_tablegroup' AND state = 'creating' AND NOT cancel_requested;
			RETURN FOUND;
		END
		$fn$;
		REVOKE EXECUTE ON FUNCTION multigres.cancel_operation(uuid) FROM PUBLIC;
	END IF;
	END $do$`,
	// An admission fence ack records that a shard's primary was drained for
	// a fence: one row per fence and shard, so a tablegroup fence gets one
	// per shard (fence_acks.go). Deleting a fence deletes its acks.
	// coordinator_term and leader_subterm are the consensus rule the sender
	// was primary under, NULL for an unmanaged pooler.
	`CREATE TABLE IF NOT EXISTS multigres.admission_fence_ack (
	fence_id         bigint NOT NULL REFERENCES multigres.admission_fence (fence_id) ON DELETE CASCADE,
	shard_id         bigint NOT NULL REFERENCES multigres.shard (shard_id),
	pooler_id        text   NOT NULL,
	coordinator_term bigint,
	leader_subterm   bigint,
	acked_at         timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (fence_id, shard_id)
)`,
	// A foreign tablegroup is served by the external PostgreSQL its connection
	// names rather than by postgres instances of its own. Its row in
	// multigres.tablegroup is like any other; this row holds what only a
	// foreign tablegroup has, as pg_foreign_table does for a foreign table's
	// pg_class row. A tablegroup without one is managed. Written by the
	// creation, never updated, and deleted with the tablegroup. A connection
	// serves at most one foreign tablegroup, so one database has one pooler in
	// front of it. Appended because it references connections.
	`CREATE TABLE IF NOT EXISTS multigres.foreign_tablegroup (
	tablegroup_id bigint PRIMARY KEY REFERENCES multigres.tablegroup (tablegroup_id),
	connection_id bigint NOT NULL UNIQUE REFERENCES multigres.connections (connection_id)
)`,
	// Each shard's newest registered primary: one row per shard, the
	// registration under the newest consensus rule (shard_primary.go). A
	// registration under an older rule changes nothing, so after a failover
	// the row names the old primary until the new one registers. FenceScopes
	// counts an ack from the shard only if it was sent under this rule or a
	// newer one. Not in the routing snapshot. Deleted with its shard.
	`CREATE TABLE IF NOT EXISTS multigres.shard_primary (
	shard_id         bigint PRIMARY KEY REFERENCES multigres.shard (shard_id) ON DELETE CASCADE,
	coordinator_term bigint NOT NULL,
	leader_subterm   bigint NOT NULL,
	pooler_id        text   NOT NULL,
	registered_at    timestamptz NOT NULL DEFAULT now()
)`,
}

// catalogSeed inserts the catalog's initial rows. Every insert is idempotent
// and runs on every full ensure after catalogTables, so a row that already
// exists is never changed. The same append-only rule as catalogTables applies.
//
// Rows in a table with an identity key are guarded by WHERE NOT EXISTS, not
// just ON CONFLICT DO NOTHING: INSERT evaluates the identity default before it
// detects the conflict, so an unguarded insert would consume an id on every
// full ensure. ON CONFLICT stays as a backstop.
//
// The seed does not advance routing_version (see routing_snapshot.go): its
// rows are only ever inserted in the transaction that creates catalog_state,
// so no snapshot can be read without them, and every later ensure changes
// nothing. A row appended to the seed later needs a numbered migration that
// inserts it into existing catalogs and declares the change, as format 3
// does; otherwise the seed would insert it there without advancing anything.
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
// SQL lists catalogDefinitionHash covers: its Go steps, such as fillConnInfo
// and legacyConnInfo, and their order. Bump it on any change to them, or
// catalogs that recorded the previous hash never run the changed steps.
const catalogEnsureRevision = 2

// catalogDefinitionHash identifies everything a full ensure of the catalog
// shard (ensureCatalogShard) applies: catalogEnsureRevision,
// latestCatalogFormat, every migration's statements, catalogTables,
// catalogSeed and the migration store's schema. Two binaries with the same
// hash apply the same catalog, so one whose hash catalog_state already records
// has nothing to apply. A change to the full ensure must change this hash: SQL
// through the lists, anything else through catalogEnsureRevision.
var catalogDefinitionHash = computeCatalogDefinitionHash()

// computeCatalogDefinitionHash computes catalogDefinitionHash from the lists
// it covers.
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
	add("tables")
	add(catalogTables...)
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
// Mixed versions during a roll cannot downgrade the catalog. A newer format
// is never touched (above). At the same format, a binary whose hash differs
// runs the full ensure, which only re-runs its own catalogTables and
// catalogSeed: they are append-only and idempotent, so on a catalog a newer
// binary ensured they find everything already there and change nothing. It
// then records its own hash, so the other binary runs its full ensure again
// on its next serving transition, which is idempotent too. The exception is
// the migrator's stat_migration view, which is replaced only if its definition
// differs from the running binary's. A real replacement needs an exclusive
// view lock; a stale catalog hash by itself does not.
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
// order, then runs catalogTables and catalogSeed, then applies the missing
// migrations' postStatements in order, then records latestCatalogFormat.
// catalogTables and catalogSeed run on every call, including when the format
// is already current; they are idempotent, and they are how an existing
// catalog picks up tables added by a later release.
//
// A catalog at a format newer than this binary knows (written by a newer
// pooler) is left untouched, including catalogTables and catalogSeed: a newer
// format may have dropped or renamed something this binary would recreate.
// The catalog is never downgraded.
//
// It runs under a transaction-scoped advisory lock, so concurrent callers
// serialize and the loser sees the winner's format once it acquires the lock.
// On an existing catalog it also locks the catalog_state row before anything
// else, keeping writeCatalog's lock order (catalog_state, then the other
// catalog tables; CREATE INDEX IF NOT EXISTS takes a ShareLock on shard_key),
// and advances the versions as the applied migrations declare. A fresh or
// legacy catalog has no snapshot to invalidate, so it advances nothing.
//
// rule is the consensus rule this pooler is the primary under, which labels
// the versions it publishes. It is passed in rather than read from the
// StateManager because the serving transition that runs this has not yet made
// this pooler the primary there.
func (pm *MultipoolerManager) ensureCatalogSchema(ctx context.Context, rule *clustermetadatapb.RuleNumber) error {
	queryService := pm.internalQueryService()
	if queryService == nil {
		return mterrors.Errorf(mtrpcpb.Code_UNAVAILABLE, "internal query service unavailable for catalog schema")
	}

	execCtx, cancel := context.WithTimeout(ctx, catalogSchemaTimeout)
	defer cancel()

	tx, err := queryService.BeginAdmin(execCtx)
	if err != nil {
		return mterrors.Wrap(err, "failed to begin catalog schema transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.QueryArgs(execCtx, "SELECT pg_advisory_xact_lock($1)", catalogSchemaLockKey); err != nil {
		return mterrors.Wrap(err, "failed to lock catalog schema")
	}
	// Set after the advisory lock, whose wait (for another ensure) blocks no
	// reader and is bounded by catalogSchemaTimeout instead.
	if _, err := tx.Query(execCtx, "SET LOCAL lock_timeout = '"+catalogSchemaLockTimeout+"'"); err != nil {
		return mterrors.Wrap(err, "failed to set the catalog schema lock timeout")
	}

	current, existed, err := readCatalogFormat(execCtx, tx)
	if err != nil {
		return err
	}

	latest := latestCatalogFormat()
	if current > latest {
		pm.logger.WarnContext(ctx, "catalog format is newer than this binary knows; leaving it unchanged",
			"format_version", current, "latest_known_format_version", latest)
		return nil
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

	for _, stmt := range catalogTables {
		if _, err := tx.Query(execCtx, catalogTableEnsureSQL(stmt)); err != nil {
			return mterrors.Wrap(err, "failed to ensure catalog tables")
		}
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

	var versions catalogVersions
	if existed && change != catalogNoSnapshotChange {
		if versions, err = advanceCatalogVersions(execCtx, tx, change == catalogInvalidatesPlans); err != nil {
			return err
		}
	}

	if err := tx.Commit(execCtx); err != nil {
		return mterrors.Wrap(err, "failed to commit catalog schema")
	}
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
