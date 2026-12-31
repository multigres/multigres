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
	"encoding/json"
	"log/slog"
	"time"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/schemadiff"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// ============================================================================
// Sharding Catalog Schema (catalog shard only)
//
// The sharding catalog lives in the multigres schema on the catalog shard (see
// constants.IsCatalogShard). It has no ensure of its own: ensureShardSchema
// (shard_schema.go) keeps the whole multigres schema of every shard current,
// and runs what is in this file only on the catalog shard, inside
// ensureSchemaTransaction:
//
//   - convergeCatalog converges the schema to catalogDeclaration
//     (pg_catalog_declared.sql): every catalog table, view and function, as
//     plain DDL (schemadiff.Converge).
//   - catalogSeed inserts the catalog's initial rows, idempotently.
//   - fillConnInfo gives a connection stored before multigres.connections
//     had a conninfo column its conninfo, converted from its dsn.
//
// The migrations, the format, the definition hash and the skip of an ensure
// that has nothing to apply are schema-wide, and in shard_schema.go. How to
// change the catalog is at the top of pg_catalog_declared.sql.
// ============================================================================

// catalogSchemaLockKey is the pg_advisory_xact_lock key that serializes
// concurrent ensureSchemaTransaction runs on a shard (e.g. bootstrap and a serving transition). The value
// is the ASCII bytes of "multigrs", to keep it distinctive.
const catalogSchemaLockKey int64 = 0x6d756c7469677273

// catalogSchemaTimeout bounds a whole ensureSchemaTransaction transaction,
// including the wait for the advisory lock.
const catalogSchemaTimeout = 10 * time.Second

// catalogSchemaLockTimeout bounds each table lock ensureSchemaTransaction waits
// for once it holds the advisory lock. The DDL a migration or the convergence
// runs takes table locks (ALTER TABLE an AccessExclusiveLock, CREATE INDEX a
// ShareLock), and a lock request waiting behind a long-running reader of the
// table also queues every new reader behind it. A timeout fails the ensure,
// and the monitor retries it. A catalog that already has what the declaration
// declares gets no DDL, so the convergence takes no lock on its tables.
const catalogSchemaLockTimeout = "1s"

// selectUnfilledConnectionsSQL lists the connections that have a dsn and no conninfo, and
// fillConnInfoSQL gives one its conninfo and the canonical rendering of it as its dsn. The write
// names the row and requires the column to be empty, so it changes nothing that a concurrent setup
// or CreateConnection has written.
const (
	selectUnfilledConnectionsSQL = `SELECT connection_id, name, dsn FROM multigres.connections WHERE conninfo IS NULL ORDER BY connection_id`
	fillConnInfoSQL              = `UPDATE multigres.connections SET conninfo = $1::jsonb, dsn = $2 WHERE connection_id = $3 AND conninfo IS NULL`
)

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
	// format_version starts at 0; ensureSchemaTransaction sets the real format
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
// ensure: bump schemaEnsureRevision with it.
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
