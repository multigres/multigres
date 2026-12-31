// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package migration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/shardref"
	"github.com/multigres/multigres/go/services/multipooler/internal/tableschema"
)

// ErrNotFound is returned by Store.Get when no migration with the given id
// exists.
var ErrNotFound = errors.New("migration not found")

// Store persists migrations via the admin (true-superuser) pool. The migration
// row lives in multigres.migration; its table list is normalized into the child
// multigres.migration_tables (one row per schema.table) and joined back in on
// read. Writes that touch both (Insert/Update) run in a transaction.
type Store struct {
	qs executor.InternalQueryService

	// mu guards cache, serializing the read RPCs (Get/List) against the writes
	// that keep it warm. It is independent of the coordinator's lock.
	mu sync.Mutex
	// cache holds every migration keyed by id, loaded lazily on the first
	// Get/List (nil means "not loaded"). Writes keep it warm rather than dropping
	// it whole: Update and Delete write through (replace or remove the one entry),
	// while Insert invalidates (created_at is DB-generated, so the in-memory row
	// is not yet accurate — the next Get/List reloads it). A written-through entry
	// is an independent copy, never the caller's *Migration, so the cache is never
	// mutated in place by a caller that keeps working with its object. Get/List
	// return the cached *Migration directly (no copy), so callers MUST treat the
	// result as read-only — see the doc on Migration.
	cache map[int64]*Migration
	// forgotten marks the cache for dropping by the next Get/List (see Forget).
	// It is atomic rather than guarded by mu because mu is held across the load
	// query, and Forget must not wait on that.
	forgotten atomic.Bool
}

// NewStore returns a Store backed by the given admin query service.
func NewStore(qs executor.InternalQueryService) *Store {
	return &Store{qs: qs}
}

// EnsureSchema creates the migration tables if they do not already exist, and adds
// the multigres.migration columns that a shard bootstrapped by an older release
// lacks. It is idempotent and safe to call on every coordinator start, covering
// shards bootstrapped before the tables were added to createSidecarSchema.
// The shared multigres.shard_ref type (see package shardref) is ensured first:
// migration.migration_target and stat_migration.migration_target both
// store/cast into it. Every shard also ensures it with its sidecar schema, but
// the store ensures it itself so it never depends on that ordering.
// migration_tables is created after migration (it references it).
//
// The connections table is not created here: it is a catalog table (see
// ensureCatalogSchema in the manager package) and exists on the catalog shard
// only. Where it exists, EnsureSchema adds the foreign key from
// migration.connection_id into it (AddConnectionForeignKeySQL) and creates the
// stat_migration view, which joins it. Where it does not, EnsureSchema creates
// everything else and returns ErrNoConnectionsTable. A shard that is not the
// catalog shard expects that. On the catalog shard it means the catalog ensure
// has not completed, so the caller must retry rather than treat the schema as
// ensured.
func (s *Store) EnsureSchema(ctx context.Context) error {
	return s.ensureSchema(ctx, false)
}

// EnsureSchemaForTenure repairs missing objects, but does not re-install an
// existing view: the catalog primary's full, hash-gated pre-serving ensure
// owns changes to its definition. Avoid issuing even idempotent index/view
// DDL when it would lock a busy relation merely to discover it already exists.
func (s *Store) EnsureSchemaForTenure(ctx context.Context) error {
	return s.ensureSchema(ctx, true)
}

// Skip only the specific operations proven unnecessary by catalog reads.
// Future appended upgrade steps still execute, including on non-catalog shards.
func migrationSchemaDDL(stmt string, tenure bool) string {
	var needed string
	switch stmt {
	case MigrationNameUniqueIndexSQL:
		needed = "to_regclass('multigres.migration_name_key') IS NULL"
	case MigrationJournalMigrationIndexSQL:
		needed = "to_regclass('multigres.migration_journal_migration_id_idx') IS NULL"
	case CreateStatMigrationViewSQL:
		if !tenure {
			return ensureStatMigrationViewSQL
		}
		// Let CREATE OR REPLACE VIEW reject a same-named non-view before GRANT.
		needed = "NOT EXISTS (SELECT FROM pg_class WHERE oid = to_regclass('multigres.stat_migration') AND relkind = 'v')"
	case GrantStatMigrationSQL:
		needed = `NOT EXISTS (SELECT 1 FROM pg_class c, aclexplode(c.relacl) a
    WHERE c.oid = to_regclass('multigres.stat_migration') AND a.grantee = 0 AND a.privilege_type = 'SELECT')`
	default:
		return stmt
	}
	return "DO $migration_schema$ BEGIN IF " + needed + " THEN " + stmt + "; END IF; END $migration_schema$"
}

func (s *Store) ensureSchema(ctx context.Context, tenure bool) error {
	run := func(stmt string) error {
		_, err := s.qs.QueryAdmin(ctx, migrationSchemaDDL(stmt, tenure))
		return err
	}
	if _, err := shardref.Ensure(ctx, s.qs); err != nil {
		return fmt.Errorf("ensure migration schema: %w", err)
	}
	for _, sql := range schemaTableSQL {
		if err := run(sql); err != nil {
			return fmt.Errorf("ensure migration schema: %w", err)
		}
	}
	if err := tableschema.AddMissingColumns(ctx, s.qs, constants.MultigresSchema, "migration", migrationUpgradeColumns); err != nil {
		return fmt.Errorf("ensure migration schema: %w", err)
	}
	res, err := s.qs.QueryAdmin(ctx, connectionsPresentSQL)
	if err != nil {
		return fmt.Errorf("ensure migration schema: probe connections table: %w", err)
	}
	var haveConnections bool
	if err := executor.ScanSingleRow(res, &haveConnections); err != nil {
		return fmt.Errorf("ensure migration schema: probe connections table: %w", err)
	}
	if !haveConnections {
		return ErrNoConnectionsTable
	}
	for _, stmt := range schemaConnectionsSQL {
		if err := run(stmt.sql); err != nil {
			return fmt.Errorf("ensure migration schema: %s: %w", stmt.label, err)
		}
	}
	return nil
}

// schemaTableSQL is what EnsureSchema runs on every shard, after the
// shard_ref type, and schemaConnectionsSQL what it runs after them where
// multigres.connections exists.
var (
	schemaTableSQL = []string{
		CreateMigrationSQL, CreateMigrationTablesSQL, CreateMigrationJournalSQL,
		MigrationNameUniqueIndexSQL, MigrationJournalMigrationIndexSQL,
	}
	schemaConnectionsSQL = []struct{ label, sql string }{
		{"add foreign key to connections", AddConnectionForeignKeySQL},
		{"create stat_migration view", CreateStatMigrationViewSQL},
		{"grant stat_migration", GrantStatMigrationSQL},
	}
)

// SchemaSQL returns every statement EnsureSchema can run, in order,
// including the shard_ref type it ensures first. A caller that skips
// EnsureSchema when the schema it last ensured is unchanged compares these.
func SchemaSQL() []string {
	out := []string{shardref.CreateTypeSQL}
	out = append(out, schemaTableSQL...)
	out = append(out, tableschema.AddColumnsSQL(constants.MultigresSchema, "migration", migrationUpgradeColumns)...)
	for _, s := range schemaConnectionsSQL {
		out = append(out, s.sql)
	}
	return out
}

// connectionsPresentSQL probes for multigres.connections, which exists on the
// catalog shard only.
const connectionsPresentSQL = `SELECT to_regclass('multigres.connections') IS NOT NULL`

// insertMigrationSQL's args $5-$7 are (TargetDatabase, TargetShard,
// TargetTableGroup) in Insert's own call order, but shard_ref's declared
// field order is (database, table_group, shard) — ROW($5,$7,$6) maps $7
// (TargetTableGroup) into the table_group slot and $6 (TargetShard) into the
// shard slot, matching the type correctly despite the Go args and the
// composite's fields not sharing one order.
const insertMigrationSQL = `INSERT INTO multigres.migration
	(migration_id, migration_phase, migration_name, connection_id, migration_target,
	 sequence_margin, copy_data, direction, quiesce_roles, public_had_connect, quiesce_role_conn_limits, quiesce_roles_had_connect, owner_role,
	 operation_id, source_tablegroup, source_shard)
	VALUES ($1,$2,$3,$4,ROW($5,$7,$6)::multigres.shard_ref,$8,$9,$10,$11,$12,$13,$14,$15,$16::uuid,$17,$18)`

// Insert writes a new migration row and its table list atomically. created_at
// defaults to now(); streaming_since starts NULL.
func (s *Store) Insert(ctx context.Context, m *Migration) error {
	tx, err := s.qs.BeginAdmin(ctx)
	if err != nil {
		return fmt.Errorf("begin insert migration: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := insertMigration(ctx, tx, m); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit insert migration: %w", err)
	}
	s.invalidateCache()
	return nil
}

// InsertIn is Insert inside the caller's transaction tx, which commits or
// rolls it back: a migration whose row must commit with a catalog write (see
// ImportCatalog). The cache is dropped either way, so the next Get/List reads
// what the transaction left.
func (s *Store) InsertIn(ctx context.Context, tx executor.InternalTx, m *Migration) error {
	defer s.invalidateCache()
	return insertMigration(ctx, tx, m)
}

// insertMigration writes a migration row and its table list in tx.
func insertMigration(ctx context.Context, tx executor.InternalTx, m *Migration) error {
	quiesceRolesJSON := marshalQuiesceColumn(m.QuiesceRoles, "[]")
	connLimitsJSON := marshalQuiesceColumn(m.QuiesceRoleConnLimits, "{}")
	hadConnectJSON := marshalQuiesceColumn(m.QuiesceRolesHadConnect, "{}")
	if _, err := tx.QueryArgs(
		ctx, insertMigrationSQL,
		m.ID, string(m.Phase), nullableString(m.Name), m.ConnectionID,
		m.TargetDatabase, m.TargetShard, m.TargetTableGroup, m.SequenceMargin, m.CopyData,
		string(m.effectiveDirection()), quiesceRolesJSON, m.PublicHadConnect, connLimitsJSON, hadConnectJSON, m.OwnerRole,
		nullableString(m.OperationID), m.SourceTableGroup, m.SourceShard,
	); err != nil {
		if isConnectionsFKViolation(err) {
			// The connection was deleted by another process after it was resolved.
			return fmt.Errorf("insert migration: %w", ErrConnectionNotFound)
		}
		return fmt.Errorf("insert migration: %w", err)
	}
	return insertMigrationTables(ctx, tx, m.ID, m.Tables)
}

// updateMigrationSQL updates the mutable fields of a migration row. It does not
// touch the table list (which is replaced separately in Update) or the
// immutable migration_target.
const (
	updateMigrationSQL = `UPDATE multigres.migration SET
	migration_phase=$2, connection_id=$3,
	sequence_margin=$4, last_error=$5, streaming_since=$6, direction=$7, public_had_connect=$8,
	quiesce_role_conn_limits=$9, reverse_link_error=$10, quiesce_applied=$11, quiesce_roles_had_connect=$12, copy_recovery=$13::jsonb,
	created_schemas=$14
	WHERE migration_id=$1`

	deleteMigrationTablesSQL = `DELETE FROM multigres.migration_tables WHERE migration_id=$1`
)

// Update writes back the mutable fields of a migration and replaces its table
// list, atomically. The id and migration_target are immutable and not updated.
func (s *Store) Update(ctx context.Context, m *Migration) error {
	// Invalid intent never reaches the database.
	if m.CopyRecovery != nil {
		if err := validateCopyRecovery(m.CopyRecovery); err != nil {
			return fmt.Errorf("update migration: %w", err)
		}
	}
	tx, err := s.qs.BeginAdmin(ctx)
	if err != nil {
		return fmt.Errorf("begin update migration: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := updateMigration(ctx, tx, m); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit update migration: %w", err)
	}
	s.cacheStore(m)
	return nil
}

// UpdateIn is Update inside the caller's transaction tx, which commits or
// rolls it back (see InsertIn). The cache is dropped either way.
func (s *Store) UpdateIn(ctx context.Context, tx executor.InternalTx, m *Migration) error {
	defer s.invalidateCache()
	return updateMigration(ctx, tx, m)
}

// updateMigration writes back m's mutable fields and table list in tx.
func updateMigration(ctx context.Context, tx executor.InternalTx, m *Migration) error {
	var copyRecoveryJSON any
	if m.CopyRecovery != nil {
		if err := validateCopyRecovery(m.CopyRecovery); err != nil {
			return fmt.Errorf("update migration: %w", err)
		}
		data, err := json.Marshal(m.CopyRecovery)
		if err != nil {
			return fmt.Errorf("marshal copy recovery: %w", err)
		}
		copyRecoveryJSON = string(data)
	}
	var streamingSince any
	if m.StreamingSince != nil {
		streamingSince = *m.StreamingSince
	}
	connLimitsJSON := marshalQuiesceColumn(m.QuiesceRoleConnLimits, "{}")
	hadConnectJSON := marshalQuiesceColumn(m.QuiesceRolesHadConnect, "{}")
	if _, err := tx.QueryArgs(
		ctx, updateMigrationSQL,
		m.ID, string(m.Phase), m.ConnectionID,
		m.SequenceMargin, m.LastError, streamingSince, string(m.effectiveDirection()), m.PublicHadConnect,
		connLimitsJSON, m.ReverseLinkError, m.QuiesceApplied, hadConnectJSON, copyRecoveryJSON,
		marshalQuiesceColumn(m.CreatedSchemas, "[]"),
	); err != nil {
		return fmt.Errorf("update migration: %w", err)
	}
	// Replace the table set. Only update-migration (while CREATED) changes it, but
	// it is rewritten unconditionally for simplicity — safe because the DELETE
	// runs before the INSERTs within this transaction, so no PK conflict with the
	// rows being removed.
	if _, err := tx.QueryArgs(ctx, deleteMigrationTablesSQL, m.ID); err != nil {
		return fmt.Errorf("clear migration tables: %w", err)
	}
	return insertMigrationTables(ctx, tx, m.ID, m.Tables)
}

const deleteMigrationSQL = `DELETE FROM multigres.migration WHERE migration_id=$1`

// DeleteIn is Delete inside the caller's transaction tx, which commits or
// rolls it back (see InsertIn). The cache is dropped either way.
func (s *Store) DeleteIn(ctx context.Context, tx executor.InternalTx, id int64) error {
	defer s.invalidateCache()
	if _, err := tx.QueryArgs(ctx, deleteMigrationSQL, id); err != nil {
		return fmt.Errorf("delete migration: %w", err)
	}
	return nil
}

// Delete removes a migration row; migration_tables rows cascade. Idempotent.
func (s *Store) Delete(ctx context.Context, id int64) error {
	if _, err := s.qs.QueryAdminArgs(ctx, deleteMigrationSQL, id); err != nil {
		return fmt.Errorf("delete migration: %w", err)
	}
	s.cacheDelete(id)
	return nil
}

const insertJournalSQL = `INSERT INTO multigres.migration_journal
		(migration_id, migration_name, event, phase, direction, from_lsn, to_lsn, last_error, detail)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`

// InsertJournal appends one row to the append-only migration journal. seq and
// created_at are DB-generated (BIGSERIAL / now() defaults) and are not read back
// here — the entry is fire-and-forget from the caller's perspective. The journal
// is a separate concern from the cached migration state, so this does not touch
// the read-cache.
func (s *Store) InsertJournal(ctx context.Context, e *JournalEntry) error {
	if _, err := s.qs.QueryAdminArgs(
		ctx, insertJournalSQL,
		e.MigrationID, e.MigrationName, string(e.Event), string(e.Phase),
		string(e.Direction), e.FromLSN, e.ToLSN, e.LastError, e.Detail,
	); err != nil {
		return fmt.Errorf("insert migration journal: %w", err)
	}
	return nil
}

// ListJournal returns the journal entries for a migration in seq order (oldest
// first). It reads the table directly by migration_id, independent of the
// migration read-cache, so it also returns entries for a migration whose row has
// already been dropped (the journal is retained for audit after a drop).
func (s *Store) ListJournal(ctx context.Context, migrationID int64) ([]*JournalEntry, error) {
	res, err := s.qs.QueryAdminArgs(ctx, selectJournalSQL, migrationID)
	if err != nil {
		return nil, fmt.Errorf("list migration journal: %w", err)
	}
	out := make([]*JournalEntry, 0)
	if res != nil {
		for _, row := range res.Rows {
			e, err := scanJournalEntry(row)
			if err != nil {
				return nil, err
			}
			out = append(out, e)
		}
	}
	return out, nil
}

// selectJournalSQL reads one migration's journal entries in seq order. It filters
// by migration_id directly (not via the migration read-cache), so it also returns
// entries for a migration whose row has been dropped.
const selectJournalSQL = `SELECT seq, migration_id, migration_name, event, phase,
	direction, from_lsn, to_lsn, last_error, detail, created_at
	FROM multigres.migration_journal
	WHERE migration_id=$1
	ORDER BY seq`

// scanJournalEntry decodes a result row (in selectJournalSQL column order) into a
// JournalEntry.
func scanJournalEntry(row *sqltypes.Row) (*JournalEntry, error) {
	var (
		e         JournalEntry
		event     string
		phase     string
		direction string
	)
	err := executor.ScanRow(row, &e.Seq, &e.MigrationID, &e.MigrationName, &event, &phase,
		&direction, &e.FromLSN, &e.ToLSN, &e.LastError, &e.Detail, &e.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("scan migration journal entry: %w", err)
	}
	e.Event = JournalEvent(event)
	e.Phase = Phase(phase)
	e.Direction = Direction(direction)
	return &e, nil
}

// selectMigrationSQL reads every migration and joins in its table list,
// aggregated to a JSON array of "schema.table" (order unspecified). It is used
// only to (re)load the read-cache — per-id lookup and ordering happen in memory.
// The plain LEFT JOIN yields one all-NULL row for a migration with no tables, so
// the CASE returns '[]' (rather than '[null]') when the group has no table rows.
const selectMigrationSQL = `SELECT m.migration_id, m.migration_phase, COALESCE(m.migration_name, ''),
	m.connection_id, (m.migration_target).database, (m.migration_target).shard, (m.migration_target).table_group,
	m.sequence_margin,
	m.copy_data, m.direction, m.quiesce_roles, m.public_had_connect,
	m.quiesce_applied, m.quiesce_role_conn_limits, m.quiesce_roles_had_connect, m.last_error, m.reverse_link_error,
	m.created_at, m.streaming_since, m.owner_role,
	COALESCE(m.operation_id::text, ''), m.source_tablegroup, m.source_shard, m.created_schemas,
	CASE WHEN count(t.table_name) = 0 THEN '[]'
	     ELSE json_agg(t.schema_name || '.' || t.table_name)::text
	END AS tables,
	m.copy_recovery::text
	FROM multigres.migration m
	LEFT JOIN multigres.migration_tables t USING (migration_id)
	GROUP BY m.migration_id`

// loadCacheLocked (re)populates the cache with every migration in one query. The
// caller must hold s.mu.
func (s *Store) loadCacheLocked(ctx context.Context) error {
	res, err := s.qs.QueryAdmin(ctx, selectMigrationSQL)
	if err != nil {
		return fmt.Errorf("load migrations: %w", err)
	}
	cache := make(map[int64]*Migration)
	if res != nil {
		for _, row := range res.Rows {
			m, err := scanMigration(row)
			if err != nil {
				return err
			}
			cache[m.ID] = m
		}
	}
	s.cache = cache
	return nil
}

// invalidateCache drops the cache so the next Get/List reloads from the database.
// Used by Insert, where created_at is DB-generated and not yet known in memory.
func (s *Store) invalidateCache() {
	s.mu.Lock()
	s.cache = nil
	s.mu.Unlock()
}

// Forget drops the cache before the next Get/List, which then reloads from the
// database. It never blocks: it only marks the cache, so a load in flight when
// it is called is discarded rather than waited for.
func (s *Store) Forget() {
	s.forgotten.Store(true)
}

// ensureLoadedLocked loads the cache if it is absent or has been forgotten. The
// caller must hold s.mu.
func (s *Store) ensureLoadedLocked(ctx context.Context) error {
	if s.forgotten.Swap(false) {
		s.cache = nil
	}
	if s.cache != nil {
		return nil
	}
	return s.loadCacheLocked(ctx)
}

// cacheStore write-through-updates the entry for m after a successful Update, so
// the cache stays warm (no reload on the next Get/List). It stores an
// independent copy — never the caller's *Migration — so a caller that keeps
// mutating its object cannot corrupt the cache. No-op when the cache is not
// loaded; the next Get/List loads everything.
func (s *Store) cacheStore(m *Migration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cache == nil {
		return
	}
	cp := *m
	cp.Tables = append([]string(nil), m.Tables...)
	cp.QuiesceRoles = append([]string(nil), m.QuiesceRoles...)
	cp.CreatedSchemas = append([]string(nil), m.CreatedSchemas...)
	cp.QuiesceRoleConnLimits = maps.Clone(m.QuiesceRoleConnLimits)
	cp.QuiesceRolesHadConnect = maps.Clone(m.QuiesceRolesHadConnect)
	if m.StreamingSince != nil {
		streamingSince := *m.StreamingSince
		cp.StreamingSince = &streamingSince
	}
	if m.CopyRecovery != nil {
		recovery := *m.CopyRecovery
		recovery.Tables = append([]CopyRecoveryTable(nil), m.CopyRecovery.Tables...)
		cp.CopyRecovery = &recovery
	}
	s.cache[m.ID] = &cp
}

// cacheDelete drops one entry after a successful Delete, keeping the rest of the
// cache warm. No-op when the cache is not loaded.
func (s *Store) cacheDelete(id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cache != nil {
		delete(s.cache, id)
	}
}

// Get returns the migration with the given id, or ErrNotFound. The returned
// *Migration is the cached entry itself, not a copy — callers MUST treat it as
// read-only (see the doc on Migration).
func (s *Store) Get(ctx context.Context, id int64) (*Migration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureLoadedLocked(ctx); err != nil {
		return nil, err
	}
	m, ok := s.cache[id]
	if !ok {
		return nil, ErrNotFound
	}
	return m, nil
}

// GetByRef returns the migration addressed by ref: an exact id match takes
// precedence, then a unique name match. Returns ErrNotFound if neither matches.
// An empty ref never matches (an unnamed migration is not addressable by name).
// The returned *Migration is the cached entry itself, not a copy — callers MUST
// treat it as read-only (see the doc on Migration).
func (s *Store) GetByRef(ctx context.Context, ref Ref) (*Migration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureLoadedLocked(ctx); err != nil {
		return nil, err
	}
	if ref.ID != 0 {
		if m, ok := s.cache[ref.ID]; ok {
			return m, nil
		}
	} else if ref.Name != "" {
		for _, m := range s.cache {
			if m.Name == ref.Name {
				return m, nil
			}
		}
	}
	return nil, ErrNotFound
}

// List returns all migrations ordered by creation time. The returned *Migration
// values are the cached entries themselves, not copies — callers MUST treat them
// as read-only (see the doc on Migration).
func (s *Store) List(ctx context.Context) ([]*Migration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureLoadedLocked(ctx); err != nil {
		return nil, err
	}
	out := make([]*Migration, 0, len(s.cache))
	for _, m := range s.cache {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out, nil
}

// ErrConnectionNotFound is returned by connection lookups when no connection
// with the given ref matches.
var ErrConnectionNotFound = errors.New("connection not found")

// ErrNoConnectionsTable is returned when multigres.connections does not exist:
// by EnsureSchema, after the migration tables are created and before the
// stat_migration view, which needs it, is; and by every connection query,
// which maps PostgreSQL undefined_table on that relation to it (see
// connectionsErr). The table exists on the catalog shard only, and on the
// catalog shard it is created when the pooler opens, so the same error means
// "not the catalog shard" elsewhere and "catalog ensure not complete yet" there.
var ErrNoConnectionsTable = errors.New("multigres.connections does not exist")

// NoConnectionsTableMessage is what a caller sees when a connection query finds no
// multigres.connections. It is true on both kinds of shard: connections live on the catalog
// shard only, and there the table is created when the pooler opens, so on the catalog shard the
// error means that has not completed yet.
const NoConnectionsTableMessage = "multigres.connections is not available on this shard: " +
	"connections live on the catalog shard (tablegroup default, shard 0-inf), " +
	"and on the catalog shard the table is created when the pooler opens"

// ErrInvalidConnection is returned for a connection that is not valid (backingconn.Conn.Validate,
// or the strict parse of its dsn). The message never carries a part of it, which holds the
// password.
var ErrInvalidConnection = errors.New("invalid connection")

// ErrConnectionUnreadable is returned when a stored connection cannot be decoded (a field this
// version does not know, or not JSON). Asking again does not help.
var ErrConnectionUnreadable = errors.New("stored connection cannot be read")

// ErrConnectionInUse is returned by DeleteConnection when a migration or a
// foreign tablegroup still references the connection.
var ErrConnectionInUse = errors.New("connection is referenced by a migration or a foreign tablegroup")

// connectionsErr wraps a failed connection query as "<op>: <err>", reporting
// ErrNoConnectionsTable when PostgreSQL says undefined_table for
// multigres.connections itself. Other undefined_table errors (the migration
// table, for example) are not that condition and keep their own text.
func connectionsErr(op string, err error) error {
	var diag *mterrors.PgDiagnostic
	if errors.As(err, &diag) && diag.Code == mterrors.PgSSUndefinedTable &&
		strings.Contains(diag.Message, `"multigres.connections"`) {
		return fmt.Errorf("%s: %w", op, ErrNoConnectionsTable)
	}
	return fmt.Errorf("%s: %w", op, err)
}

const insertConnectionSQL = `INSERT INTO multigres.connections
	(connection_id, name, dsn, owner_role, conninfo)
	VALUES ($1,$2,$3,$4,$5::jsonb)`

// InsertConnection writes a new connection row. created_at defaults to now().
// Connections are read rarely compared to migrations, so — unlike Migration —
// there is no cache: every read goes straight to the database. This is
// load-bearing, not an oversight: a cached, stale Connection would silently
// defeat the point of migrations referencing connections live.
func (s *Store) InsertConnection(ctx context.Context, c *Connection) error {
	conninfo, err := json.Marshal(c.ConnInfo)
	if err != nil {
		return fmt.Errorf("encode connection: %w", err)
	}
	if _, err := s.qs.QueryAdminArgs(
		ctx, insertConnectionSQL,
		c.ID, c.Name, c.DSN, c.OwnerRole, string(conninfo),
	); err != nil {
		return connectionsErr("insert connection", err)
	}
	return nil
}

// deleteConnectionSQL checks for a referencing migration and deletes the row
// unless one exists, in one statement, so both see the same snapshot: a
// migration dropped between a delete and a separate probe cannot turn an
// existing connection into "not found". It returns (deleted, referenced); both
// false means there is no such connection. On the catalog shard a foreign key
// from multigres.migration stops the delete as well, whichever process wrote the
// reference (see AddConnectionForeignKeySQL); the check is here so the usual
// refusal is ErrConnectionInUse, not a constraint violation.
const deleteConnectionSQL = `WITH ref AS (
	SELECT EXISTS (SELECT 1 FROM multigres.migration WHERE connection_id = $1) AS referenced
), del AS (
	DELETE FROM multigres.connections
	WHERE connection_id = $1 AND NOT (SELECT referenced FROM ref)
	RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM del), (SELECT referenced FROM ref)`

// migrationConnectionsFKey is the foreign key from multigres.migration to
// multigres.connections (see AddConnectionForeignKeySQL).
const migrationConnectionsFKey = "migration_connections_fkey"

// foreignTableGroupConnectionsFKey is the foreign key from
// multigres.foreign_tablegroup.connection_id to multigres.connections. The
// delete statement above does not check it, so the foreign key is what
// refuses the delete.
const foreignTableGroupConnectionsFKey = "foreign_tablegroup_connection_id_fkey"

// isConnectionsFKViolation reports whether err is PostgreSQL's
// foreign_key_violation on one of the foreign keys that reference
// multigres.connections, and no other constraint.
func isConnectionsFKViolation(err error) bool {
	var diag *mterrors.PgDiagnostic
	return errors.As(err, &diag) && diag.Code == mterrors.PgSSForeignKeyViolation &&
		(diag.Constraint == migrationConnectionsFKey || diag.Constraint == foreignTableGroupConnectionsFKey)
}

// DeleteConnection removes a connection row. It returns ErrConnectionInUse if
// a migration or a foreign tablegroup references the connection, and ErrConnectionNotFound if there is
// no such row. A migration inserted by another process while the delete runs is
// not seen by the statement's own check: the delete waits for that insert, then
// the foreign key refuses it, and that is reported as ErrConnectionInUse too.
func (s *Store) DeleteConnection(ctx context.Context, id int64) error {
	res, err := s.qs.QueryAdminArgs(ctx, deleteConnectionSQL, id)
	if err != nil {
		if isConnectionsFKViolation(err) {
			return ErrConnectionInUse
		}
		return connectionsErr("delete connection", err)
	}
	var deleted, referenced bool
	if err := executor.ScanSingleRow(res, &deleted, &referenced); err != nil {
		return fmt.Errorf("delete connection: %w", err)
	}
	switch {
	case deleted:
		return nil
	case referenced:
		return ErrConnectionInUse
	default:
		return ErrConnectionNotFound
	}
}

const selectConnectionsSQL = `SELECT connection_id, name, dsn, owner_role, created_at, coalesce(conninfo::text, '')
	FROM multigres.connections`

const selectConnectionByIDSQL = `SELECT connection_id, name, dsn, owner_role, created_at, coalesce(conninfo::text, '')
	FROM multigres.connections WHERE connection_id = $1`

const selectConnectionByNameSQL = `SELECT connection_id, name, dsn, owner_role, created_at, coalesce(conninfo::text, '')
	FROM multigres.connections WHERE name = $1`

// GetConnectionByRef returns the connection addressed by ref: an exact id match
// takes precedence, then a unique name match. Returns ErrConnectionNotFound if
// neither matches. A single indexed row lookup, not a full-table scan: this
// runs on every resolveSourceDSN call, i.e. close to every coordinator action.
func (s *Store) GetConnectionByRef(ctx context.Context, ref Ref) (*Connection, error) {
	var (
		res *sqltypes.Result
		err error
	)
	switch {
	case ref.ID != 0:
		res, err = s.qs.QueryAdminArgs(ctx, selectConnectionByIDSQL, ref.ID)
	case ref.Name != "":
		res, err = s.qs.QueryAdminArgs(ctx, selectConnectionByNameSQL, ref.Name)
	default:
		return nil, ErrConnectionNotFound
	}
	if err != nil {
		return nil, connectionsErr("get connection", err)
	}
	if res == nil || len(res.Rows) == 0 {
		return nil, ErrConnectionNotFound
	}
	return scanConnection(res.Rows[0])
}

// ListConnections returns every stored connection, unordered by id for a
// deterministic listing.
func (s *Store) ListConnections(ctx context.Context) ([]*Connection, error) {
	res, err := s.qs.QueryAdmin(ctx, selectConnectionsSQL)
	if err != nil {
		return nil, connectionsErr("list connections", err)
	}
	out := make([]*Connection, 0)
	if res != nil {
		for _, row := range res.Rows {
			c, err := scanConnection(row)
			if err != nil {
				return nil, err
			}
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// scanConnection decodes a result row (in selectConnectionsSQL order) into a
// Connection.
func scanConnection(row *sqltypes.Row) (*Connection, error) {
	var (
		c        Connection
		conninfo string
	)
	if err := executor.ScanRow(row, &c.ID, &c.Name, &c.DSN, &c.OwnerRole, &c.CreatedAt, &conninfo); err != nil {
		return nil, fmt.Errorf("scan connection: %w", err)
	}
	c.ConnInfo, c.connInfoErr = decodeConnInfo(c.Name, conninfo)
	return &c, nil
}

// scanMigration decodes a result row (in selectMigrationSQL order) into a
// Migration. The tables column is a JSON array of "schema.table".
func scanMigration(row *sqltypes.Row) (*Migration, error) {
	var (
		m                Migration
		phase            string
		direction        string
		quiesceRolesJSON string
		connLimitsJSON   string
		hadConnectJSON   string
		streaming        *time.Time
		tablesJSON       string
		recoveryJSON     *string
		createdJSON      string
	)
	err := executor.ScanRow(row, &m.ID, &phase, &m.Name, &m.ConnectionID, &m.TargetDatabase, &m.TargetShard, &m.TargetTableGroup, &m.SequenceMargin, &m.CopyData, &direction, &quiesceRolesJSON, &m.PublicHadConnect, &m.QuiesceApplied, &connLimitsJSON, &hadConnectJSON, &m.LastError, &m.ReverseLinkError, &m.CreatedAt, &streaming, &m.OwnerRole, &m.OperationID, &m.SourceTableGroup, &m.SourceShard, &createdJSON, &tablesJSON, &recoveryJSON)
	if err != nil {
		return nil, fmt.Errorf("scan migration: %w", err)
	}
	m.Phase = Phase(phase)
	m.Direction = Direction(direction)
	m.StreamingSince = streaming
	if tablesJSON != "" {
		if err := json.Unmarshal([]byte(tablesJSON), &m.Tables); err != nil {
			return nil, fmt.Errorf("unmarshal tables: %w", err)
		}
	}
	if connLimitsJSON != "" && connLimitsJSON != "{}" {
		if err := json.Unmarshal([]byte(connLimitsJSON), &m.QuiesceRoleConnLimits); err != nil {
			return nil, fmt.Errorf("unmarshal quiesce_role_conn_limits: %w", err)
		}
	}
	if hadConnectJSON != "" && hadConnectJSON != "{}" {
		if err := json.Unmarshal([]byte(hadConnectJSON), &m.QuiesceRolesHadConnect); err != nil {
			return nil, fmt.Errorf("unmarshal quiesce_roles_had_connect: %w", err)
		}
	}
	if createdJSON != "" && createdJSON != "[]" {
		if err := json.Unmarshal([]byte(createdJSON), &m.CreatedSchemas); err != nil {
			return nil, fmt.Errorf("unmarshal created_schemas: %w", err)
		}
	}
	if quiesceRolesJSON != "" {
		if err := json.Unmarshal([]byte(quiesceRolesJSON), &m.QuiesceRoles); err != nil {
			return nil, fmt.Errorf("unmarshal quiesce_roles: %w", err)
		}
	}
	if recoveryJSON != nil {
		if err := json.Unmarshal([]byte(*recoveryJSON), &m.CopyRecovery); err != nil {
			return nil, fmt.Errorf("unmarshal copy recovery: %w", err)
		}
		if err := validateCopyRecovery(m.CopyRecovery); err != nil {
			return nil, fmt.Errorf("unmarshal copy recovery: %w", err)
		}
	}
	return &m, nil
}

// marshalQuiesceColumn encodes a quiesce column value (the role list, the
// connection-limit map or the prior-CONNECT map) as the JSON text stored in
// its column. A nil/empty value encodes as the column default, empty ("[]" or
// "{}"). These types always marshal, so there is no error to return.
func marshalQuiesceColumn[T []string | map[string]int32 | map[string]bool](v T, empty string) string {
	if len(v) == 0 {
		return empty
	}
	b, _ := json.Marshal(v)
	return string(b)
}

// validateCopyRecovery refuses incomplete persisted repair intent.
// Unknown stages must stop coordination rather than restart destructive steps.
func validateCopyRecovery(recovery *CopyRecovery) error {
	if recovery == nil {
		return errors.New("copy recovery must be an object")
	}
	switch recovery.Stage {
	case CopyRecoveryDetach, CopyRecoveryAttach, CopyRecoveryWait:
	default:
		return fmt.Errorf("invalid copy recovery stage %q", recovery.Stage)
	}
	if recovery.SubscriptionOID <= 0 || recovery.SystemID == "" || len(recovery.Tables) == 0 {
		return errors.New("copy recovery requires subscription, system, and table identities")
	}
	names := make(map[string]bool, len(recovery.Tables))
	oids := make(map[int64]bool, len(recovery.Tables))
	for _, table := range recovery.Tables {
		schema, name, qualified := strings.Cut(table.Name, ".")
		if !qualified || schema == "" || name == "" || table.OID <= 0 {
			return fmt.Errorf("invalid copy recovery table identity %q", table.Name)
		}
		if names[table.Name] || oids[table.OID] {
			return fmt.Errorf("duplicate copy recovery table identity %q", table.Name)
		}
		names[table.Name] = true
		oids[table.OID] = true
	}
	return nil
}

// nullableString maps an empty string to a SQL NULL — used for migration.name,
// so the partial-unique index on name admits multiple unnamed migrations; a
// non-empty string is stored verbatim.
func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// insertMigrationTables inserts one multigres.migration_tables row per table
// (small N) inside the caller's transaction. Each entry is a canonical
// "schema.table" (produced by the resolver as nspname || '.' || relname), split
// on its single dot.
func insertMigrationTables(ctx context.Context, tx executor.InternalTx, id int64, tables []string) error {
	for _, qualified := range tables {
		schema, table, ok := strings.Cut(qualified, ".")
		if !ok || schema == "" || table == "" {
			return fmt.Errorf("invalid table name %q: expected schema.table", qualified)
		}
		if _, err := tx.QueryArgs(ctx,
			`INSERT INTO multigres.migration_tables (migration_id, schema_name, table_name) VALUES ($1,$2,$3)`,
			id, schema, table); err != nil {
			return fmt.Errorf("insert migration table %q: %w", qualified, err)
		}
	}
	return nil
}
