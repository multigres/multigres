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
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/tools/retry"
)

// target runs the local (Multigres) Postgres side of a migration through the
// admin/superuser pool. CREATE/DROP SUBSCRIPTION and CREATE/DROP PUBLICATION
// cannot run inside a transaction block, so they use the single-statement
// autocommit admin path (QueryAdmin), and the admin pool authenticates as a
// true superuser, which CREATE SUBSCRIPTION requires.
type target struct {
	qs executor.InternalQueryService
}

func newTarget(qs executor.InternalQueryService) *target { return &target{qs: qs} }

// ApplySchema applies schema SQL (pg_dump --schema-only output, psql backslash
// meta-commands already stripped) on the local Postgres, as one implicit
// transaction, and resets the session parameters the script set (see
// applySchemaEnd).
func (t *target) ApplySchema(ctx context.Context, schemaSQL string) error {
	if err := t.qs.QueryAdminMultiStatement(ctx, schemaSQL+applySchemaEnd); err != nil {
		return fmt.Errorf("apply schema: %w", err)
	}
	return nil
}

// applySchemaEnd ends a script ApplySchema applies. A pg_dump script sets
// session parameters (search_path, statement_timeout and others) that outlast
// its transaction, and the admin connection it runs on goes back to the pool
// as it is: RESET ALL returns them to the values the connection started with.
const applySchemaEnd = "\nRESET ALL;"

// dryRunSQLState is the SQLSTATE of the error DryRunSchema raises once a
// script has applied whole.
const dryRunSQLState = "MGDRY"

// dryRunEnd ends a script DryRunSchema applies: it raises dryRunSQLState,
// which aborts the implicit transaction the whole script runs in.
const dryRunEnd = "\nDO $multigres_dry_run$ BEGIN RAISE EXCEPTION USING ERRCODE = '" + dryRunSQLState +
	"', MESSAGE = 'dry run'; END $multigres_dry_run$;"

// DryRunSchema applies schemaSQL as ApplySchema does, and rolls it back: the
// script runs as one implicit transaction, and a statement added at its end
// raises an error that aborts it. It returns the error of the statement that
// failed, or nil if the whole script applied.
func (t *target) DryRunSchema(ctx context.Context, schemaSQL string) error {
	err := t.qs.QueryAdminMultiStatement(ctx, schemaSQL+dryRunEnd)
	switch {
	case mterrors.ExtractSQLSTATE(err) == dryRunSQLState:
		return nil
	case err == nil:
		// Unreachable: the added statement always raises. Should the script
		// have ended the transaction it ran in, what it applied stays.
		return errors.New("dry run of the schema: the script was not rolled back")
	}
	return err
}

// ConnectionUseDeniedSQL returns a row when role $1 may not use a connection
// whose owner_role is $2: $1 is not $2 and has no USAGE on it through
// membership, or $2 no longer exists. Callers skip it when either role is
// empty. See CheckConnectionOwnership.
const ConnectionUseDeniedSQL = `SELECT 1
FROM (VALUES ($2::name)) AS t(owner)
LEFT JOIN pg_roles r ON r.rolname = t.owner
WHERE r.rolname IS NULL OR NOT pg_has_role($1::name, r.rolname, 'USAGE')`

// CheckConnectionOwnership verifies that callerRole could use the connection
// ownerRole created, under PostgreSQL's own privilege model — pg_has_role's
// USAGE check covers both the creator itself and any role whose privileges
// include it (e.g. a group the creator belongs to), confirmed against a live
// server. A named connection carries no ACL of its own: without this, any
// role that passes the gateway's CanCreateMigration gate could name any
// connection on the shard and use its stored credentials to pull another
// operator's source data into a target table the caller does own, without
// ever holding that source's own credentials. Callers skip this entirely
// when either role is empty (see CreateMigration's doc comment on
// CallerRole and Connection.OwnerRole for when that happens); the error
// message never names the connection, so a caller cannot use it to learn
// whether a given connection name exists.
//
// pg_has_role errors outright if ownerRole no longer exists as a server
// role (e.g. dropped after the connection recorded it). The LEFT JOIN
// feeds it NULL instead in that case, which the STRICT pg_has_role returns
// NULL for rather than erroring, so the OR still treats it as denied.
func (t *target) CheckConnectionOwnership(ctx context.Context, callerRole, ownerRole string) error {
	res, err := t.qs.QueryAdminArgs(ctx, ConnectionUseDeniedSQL, callerRole, ownerRole)
	if err != nil {
		return fmt.Errorf("check connection ownership: %w", err)
	}
	if res != nil && len(res.Rows) > 0 {
		return mterrors.NewPgError("ERROR", mterrors.PgSSInsufficientPrivilege,
			fmt.Sprintf("role %q lacks privilege to use this connection", callerRole), "")
	}
	return nil
}

// DeniedConnectionOwners returns the subset of ownerRoles that callerRole
// could NOT use, under the same privilege model CheckConnectionOwnership
// checks — one batched query instead of one round trip per owner role, so
// ListConnections can filter every stored connection in a single call. An
// empty ownerRoles returns an empty set without issuing a query.
func (t *target) DeniedConnectionOwners(ctx context.Context, callerRole string, ownerRoles []string) (map[string]bool, error) {
	if len(ownerRoles) == 0 {
		return nil, nil
	}
	sql := "SELECT t.owner FROM " + ownerRolesValuesClause(ownerRoles) +
		" LEFT JOIN pg_roles r ON r.rolname = t.owner" +
		" WHERE r.rolname IS NULL OR NOT pg_has_role($1::name, r.rolname, 'USAGE')"
	res, err := t.qs.QueryAdminArgs(ctx, sql, callerRole)
	if err != nil {
		return nil, fmt.Errorf("check connection ownership: %w", err)
	}
	if res == nil || len(res.Rows) == 0 {
		return nil, nil
	}
	denied := make(map[string]bool, len(res.Rows))
	for _, row := range res.Rows {
		var owner string
		if err := executor.ScanRow(row, &owner); err != nil {
			return nil, fmt.Errorf("scan denied-owner check result: %w", err)
		}
		denied[owner] = true
	}
	return denied, nil
}

// ownerRolesValuesClause builds a VALUES list of owner role names, the same
// pattern tablesValuesClause uses, so DeniedConnectionOwners can check every
// owner role in one query instead of one per connection.
func ownerRolesValuesClause(ownerRoles []string) string {
	values := make([]string, len(ownerRoles))
	for i, r := range ownerRoles {
		values[i] = "(" + ast.QuoteStringLiteral(r) + ")"
	}
	return "(VALUES " + strings.Join(values, ", ") + ") AS t(owner)"
}

// CreatePublication creates a publication FOR TABLE the given tables on the
// local Postgres. Used when this side is the publisher (EXPORT direction).
func (t *target) CreatePublication(ctx context.Context, name string, tables []string) error {
	if _, err := t.qs.QueryAdmin(ctx, createPublicationSQL(name, tables)); err != nil {
		return fmt.Errorf("create publication: %w", err)
	}
	return nil
}

// DropPublication drops a publication on the local Postgres. Idempotent.
func (t *target) DropPublication(ctx context.Context, name string) error {
	stmt := "DROP PUBLICATION IF EXISTS " + ast.QuoteIdentifier(name)
	if _, err := t.qs.QueryAdmin(ctx, stmt); err != nil {
		return fmt.Errorf("drop publication: %w", err)
	}
	return nil
}

// PublicationExists reports whether a publication with the given name exists.
func (t *target) PublicationExists(ctx context.Context, name string) (bool, error) {
	return t.existsCount(ctx, "SELECT count(*) FROM pg_publication WHERE pubname = $1", name)
}

func (t *target) existsCount(ctx context.Context, sql, arg string) (bool, error) {
	res, err := t.qs.QueryAdminArgs(ctx, sql, arg)
	if err != nil {
		return false, err
	}
	var n int64
	if err := executor.ScanSingleRow(res, &n); err != nil {
		return false, err
	}
	return n > 0, nil
}

// CurrentLSN returns the local Postgres's current WAL LSN (call on a
// publisher/primary, e.g. the target in EXPORT direction).
func (t *target) CurrentLSN(ctx context.Context) (string, error) {
	res, err := t.qs.QueryAdmin(ctx, "SELECT pg_current_wal_lsn()::text")
	if err != nil {
		return "", fmt.Errorf("read target LSN: %w", err)
	}
	var lsn string
	if err := executor.ScanSingleRow(res, &lsn); err != nil {
		return "", fmt.Errorf("scan target LSN: %w", err)
	}
	return lsn, nil
}

// SlotExists reports whether a replication slot of the given name exists locally.
func (t *target) SlotExists(ctx context.Context, name string) (bool, error) {
	return t.existsCount(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1", name)
}

// CreateLogicalSlot creates a logical replication slot (pgoutput plugin) on the
// local Postgres. Used to pre-create the EXPORT reverse slot during the switch,
// before serving turns on, so it captures every subsequent target write; the
// reverse subscription later attaches to it with create_slot=false. Requests
// failover (the slot-sync flag): harmless without
// --enable-slot-based-replication, but what lets the slot survive a
// target-primary failover when that flag is on.
func (t *target) CreateLogicalSlot(ctx context.Context, name string) error {
	if _, err := t.qs.QueryAdminArgs(ctx,
		"SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)", name); err != nil {
		return fmt.Errorf("create logical slot %q: %w", name, err)
	}
	return nil
}

// AdvanceSlot moves the named logical slot forward to targetLSN (forward-only, per
// pg_replication_slot_advance), so it starts delivering exactly at the handoff
// point and skips the switch's own catalog WAL. Call while the slot is inactive.
func (t *target) AdvanceSlot(ctx context.Context, name, targetLSN string) error {
	if _, err := t.qs.QueryAdminArgs(ctx, "SELECT pg_replication_slot_advance($1, $2::pg_lsn)", name, targetLSN); err != nil {
		return fmt.Errorf("advance slot %q to %s: %w", name, targetLSN, err)
	}
	return nil
}

// dropSlotRetryBaseDelay/dropSlotRetryMaxDelay back off retries of a
// replication-slot-active drop failure; dropSlotRetryBudget bounds the total
// time DropLogicalSlot spends retrying before giving up.
const (
	dropSlotRetryBaseDelay = 100 * time.Millisecond
	dropSlotRetryMaxDelay  = 1 * time.Second
	dropSlotRetryBudget    = 5 * time.Second
)

// DropLogicalSlot drops the named replication slot if it exists. Used to tear
// down the EXPORT reverse slot (create_slot=false means dropping the subscription
// does not drop it).
//
// The caller disables the opposite side's subscription just before this runs,
// which stops its local apply worker, but the walsender here that was serving
// the slot releases it only once it independently notices that disconnect —
// an asynchronous step with no synchronous handshake. An immediate drop can
// therefore race a still-active slot (SQLSTATE 55006), so retry with backoff
// instead of failing outright.
func (t *target) DropLogicalSlot(ctx context.Context, name string) error {
	if exists, err := t.SlotExists(ctx, name); err != nil {
		return err
	} else if !exists {
		return nil
	}

	retryCtx, cancel := context.WithTimeout(ctx, dropSlotRetryBudget)
	defer cancel()
	r := retry.New(dropSlotRetryBaseDelay, dropSlotRetryMaxDelay)
	var lastErr error
	for _, attemptErr := range r.Attempts(retryCtx) {
		if attemptErr != nil {
			if lastErr == nil {
				lastErr = attemptErr
			}
			break
		}
		_, lastErr = t.qs.QueryAdminArgs(retryCtx, "SELECT pg_drop_replication_slot($1)", name)
		if lastErr == nil {
			return nil
		}
		if !mterrors.IsReplicationSlotActiveError(lastErr) {
			return fmt.Errorf("drop slot %q: %w", name, lastErr)
		}
	}
	return fmt.Errorf("drop slot %q: %w", name, lastErr)
}

// ReplicationLag returns the current replication lag for the named slot on
// the local (target) Postgres when it is the publisher: byte lag =
// pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) and time lag =
// the walsender's replay_lag in seconds. present is false when the slot does
// not exist. Mirrors source.ReplicationLag for the reverse direction.
func (t *target) ReplicationLag(ctx context.Context, slot string) (lagBytes uint64, lagSeconds float64, present bool, err error) {
	const lagSQL = `SELECT
		GREATEST(pg_wal_lsn_diff(pg_current_wal_lsn(), sl.confirmed_flush_lsn), 0)::bigint,
		COALESCE(EXTRACT(EPOCH FROM sr.replay_lag), 0)::float8
	FROM pg_replication_slots sl
	LEFT JOIN pg_stat_replication sr ON sr.pid = sl.active_pid
	WHERE sl.slot_name = $1`
	res, err := t.qs.QueryAdminArgs(ctx, lagSQL, slot)
	if err != nil {
		return 0, 0, false, fmt.Errorf("read target replication lag for slot %q: %w", slot, err)
	}
	if res == nil || len(res.Rows) == 0 {
		return 0, 0, false, nil
	}
	var b int64
	var secs float64
	if err := executor.ScanSingleRow(res, &b, &secs); err != nil {
		return 0, 0, false, fmt.Errorf("scan target replication lag: %w", err)
	}
	return uint64(b), secs, true, nil
}

// WaitSlotConfirmed blocks until the named local replication slot has
// confirmed_flush_lsn >= targetLSN, or ctx is done. Call on the publisher side
// (target in EXPORT direction).
func (t *target) WaitSlotConfirmed(ctx context.Context, slot, targetLSN string) error {
	return pollSlotConfirmed(ctx, func(c context.Context) (bool, error) {
		res, err := t.qs.QueryAdminArgs(c,
			"SELECT confirmed_flush_lsn >= $1::pg_lsn FROM pg_replication_slots WHERE slot_name = $2",
			targetLSN, slot)
		if err != nil {
			return false, err
		}
		if res == nil || len(res.Rows) == 0 {
			// Absent is terminal, not "not yet": a slot that once existed and is
			// now gone (e.g. lost in a target-primary failover without
			// --enable-slot-based-replication) will never reappear on its own, so
			// polling for it would just stall until the caller's deadline.
			return false, fmt.Errorf("replication slot %q is missing — it may have been lost in a "+
				"target-primary failover; enable --enable-slot-based-replication so the slot survives failover",
				slot)
		}
		var ok bool
		if err := executor.ScanSingleRow(res, &ok); err != nil {
			return false, err
		}
		return ok, nil
	})
}

// SlotReady reports whether the named replication slot exists and is usable —
// not temporary (synced-but-not-yet-persisted, see CreateLogicalSlot; PostgreSQL
// drops a still-temporary synced slot at promotion) and not invalidated (e.g.
// fell too far behind). Either failure mode leaves the slot equally unusable, so
// callers that find it not ready should drop and recreate it rather than try to
// repair it in place. Deliberately does not check the synced column: that is a
// standby-local concept, and this is called against whichever node is currently
// primary.
func (t *target) SlotReady(ctx context.Context, name string) (bool, error) {
	res, err := t.qs.QueryAdminArgs(ctx,
		"SELECT NOT temporary AND invalidation_reason IS NULL FROM pg_replication_slots WHERE slot_name = $1", name)
	if err != nil {
		return false, fmt.Errorf("check slot %q readiness: %w", name, err)
	}
	if res == nil || len(res.Rows) == 0 {
		return false, nil
	}
	var ready bool
	if err := executor.ScanSingleRow(res, &ready); err != nil {
		return false, err
	}
	return ready, nil
}

// AdvanceSequences sets each migrated table's owned sequences past their current
// max plus margin on the local Postgres, so the target does not collide with
// copied values when it becomes a writer.
func (t *target) AdvanceSequences(ctx context.Context, tables []string, margin int64) error {
	for _, tbl := range tables {
		res, err := t.qs.QueryAdminArgs(ctx, ownedSequencesSQL, tbl)
		if err != nil {
			return fmt.Errorf("list sequences for %q: %w", tbl, err)
		}
		if res == nil {
			continue
		}
		for _, row := range res.Rows {
			var col string
			var seq *string
			if err := executor.ScanRow(row, &col, &seq); err != nil {
				return fmt.Errorf("scan sequence for %q: %w", tbl, err)
			}
			if seq == nil || *seq == "" {
				continue
			}
			if _, err := t.qs.QueryAdmin(ctx, setvalSQL(*seq, col, tbl, margin)); err != nil {
				return fmt.Errorf("advance sequence %s: %w", *seq, err)
			}
		}
	}
	return nil
}

// createPublicationSQL builds a CREATE PUBLICATION ... FOR TABLE statement,
// quoting each (optionally schema-qualified) table name.
func createPublicationSQL(name string, tables []string) string {
	quoted := make([]string, len(tables))
	for i, tbl := range tables {
		quoted[i] = quoteQualifiedName(tbl)
	}
	return fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s",
		ast.QuoteIdentifier(name), strings.Join(quoted, ", "))
}

// quoteQualifiedName quotes a canonical "schema.table" string, splitting on
// its single separating dot. A schema or table name containing a literal dot
// is part of one component, not a third qualifier.
func quoteQualifiedName(name string) string {
	schema, table, ok := strings.Cut(name, ".")
	if !ok {
		return ast.QuoteIdentifier(name)
	}
	return ast.QuoteIdentifier(schema) + "." + ast.QuoteIdentifier(table)
}

// tablesValuesClause builds a "(VALUES ('a'),('b')) AS t(tbl)" clause from a
// list of schema-qualified table names, for joining the caller's table list
// against a catalog table keyed by to_regclass(t.tbl).
func tablesValuesClause(tables []string) string {
	values := make([]string, len(tables))
	for i, tbl := range tables {
		values[i] = "(" + ast.QuoteStringLiteral(tbl) + ")"
	}
	return "(VALUES " + strings.Join(values, ", ") + ") AS t(tbl)"
}

// maxNamedSchemaObjects is how many objects SchemaObjects names per schema.
const maxNamedSchemaObjects = 10

// schemaObjectsSQL lists, for the schemas $1 that exist, the objects in each,
// at most maxNamedSchemaObjects+1 per schema, as pg_identify_object names
// them: "table app.items", qualified whatever the search_path. A schema with no object still has a row, with a NULL
// object. An object that depends on another as a member of an extension
// (deptype 'e') or as part of it (deptype 'i') does not count: CREATE
// EXTENSION or the other object made it, and goes with it. That leaves out an
// extension's members, which the import does not carry, and what PostgreSQL
// makes alongside an object: a relation's row type, an array type, a range's
// multirange type and constructors, a constraint's index.
var schemaObjectsSQL = fmt.Sprintf(`
WITH s AS (SELECT oid, nspname FROM pg_catalog.pg_namespace WHERE nspname = ANY ($1::text[])),
o AS (
  SELECT relnamespace AS ns, 'pg_catalog.pg_class'::regclass AS classid, oid FROM pg_catalog.pg_class
  UNION ALL SELECT pronamespace, 'pg_catalog.pg_proc'::regclass, oid FROM pg_catalog.pg_proc
  UNION ALL SELECT typnamespace, 'pg_catalog.pg_type'::regclass, oid FROM pg_catalog.pg_type
  UNION ALL SELECT collnamespace, 'pg_catalog.pg_collation'::regclass, oid FROM pg_catalog.pg_collation
  UNION ALL SELECT connamespace, 'pg_catalog.pg_conversion'::regclass, oid FROM pg_catalog.pg_conversion
  UNION ALL SELECT oprnamespace, 'pg_catalog.pg_operator'::regclass, oid FROM pg_catalog.pg_operator
  UNION ALL SELECT opcnamespace, 'pg_catalog.pg_opclass'::regclass, oid FROM pg_catalog.pg_opclass
  UNION ALL SELECT opfnamespace, 'pg_catalog.pg_opfamily'::regclass, oid FROM pg_catalog.pg_opfamily
  UNION ALL SELECT stxnamespace, 'pg_catalog.pg_statistic_ext'::regclass, oid FROM pg_catalog.pg_statistic_ext
  UNION ALL SELECT cfgnamespace, 'pg_catalog.pg_ts_config'::regclass, oid FROM pg_catalog.pg_ts_config
  UNION ALL SELECT dictnamespace, 'pg_catalog.pg_ts_dict'::regclass, oid FROM pg_catalog.pg_ts_dict
  UNION ALL SELECT prsnamespace, 'pg_catalog.pg_ts_parser'::regclass, oid FROM pg_catalog.pg_ts_parser
  UNION ALL SELECT tmplnamespace, 'pg_catalog.pg_ts_template'::regclass, oid FROM pg_catalog.pg_ts_template
),
named AS (
  SELECT s.nspname, (SELECT i.type || ' ' || i.identity FROM pg_catalog.pg_identify_object(o.classid, o.oid, 0) i) AS object,
         row_number() OVER (PARTITION BY s.nspname ORDER BY o.classid, o.oid) AS n
    FROM s JOIN o ON o.ns = s.oid
   WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
                      WHERE d.classid = o.classid AND d.objid = o.oid AND d.objsubid = 0
                        AND d.deptype IN ('e', 'i'))
)
SELECT s.nspname::text, named.object
  FROM s LEFT JOIN named ON named.nspname = s.nspname AND named.n <= %d
 ORDER BY 1, named.n`, maxNamedSchemaObjects+1)

// SchemaObjects reports which of schemas exist on the target, and for each
// that does, up to maxNamedSchemaObjects+1 of the objects in it (see
// schemaObjectsSQL). An existing schema with no object maps to an empty list.
func (t *target) SchemaObjects(ctx context.Context, schemas []string) (map[string][]string, error) {
	res, err := t.qs.QueryAdminArgs(ctx, schemaObjectsSQL, schemas)
	if err != nil {
		return nil, fmt.Errorf("read the target's schemas: %w", err)
	}
	out := make(map[string][]string, len(res.Rows))
	for _, row := range res.Rows {
		var schema string
		var object *string
		if err := executor.ScanRow(row, &schema, &object); err != nil {
			return nil, fmt.Errorf("read the target's schemas: %w", err)
		}
		objects := out[schema]
		if object != nil {
			objects = append(objects, *object)
		}
		out[schema] = objects
	}
	return out, nil
}

// MissingRolesAndExtensions returns those of roles and extensions the
// target does not have, each sorted.
func (t *target) MissingRolesAndExtensions(ctx context.Context, roles, extensions []string) (missingRoles, missingExtensions []string, err error) {
	res, err := t.qs.QueryAdminArgs(ctx, `SELECT 'role', r FROM unnest($1::text[]) AS r
		  WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = r)
		UNION ALL
		SELECT 'extension', e FROM unnest($2::text[]) AS e
		  WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = e)
		ORDER BY 1, 2`, roles, extensions)
	if err != nil {
		return nil, nil, fmt.Errorf("read the target's roles and extensions: %w", err)
	}
	for _, row := range res.Rows {
		var kind, name string
		if err := executor.ScanRow(row, &kind, &name); err != nil {
			return nil, nil, fmt.Errorf("read the target's roles and extensions: %w", err)
		}
		if kind == "role" {
			missingRoles = append(missingRoles, name)
		} else {
			missingExtensions = append(missingExtensions, name)
		}
	}
	return missingRoles, missingExtensions, nil
}

// RoleRights returns the SUPERUSER and BYPASSRLS attributes of those of
// names the target has, sorted by name.
func (t *target) RoleRights(ctx context.Context, names []string) ([]RoleRights, error) {
	res, err := t.qs.QueryAdminArgs(ctx, `SELECT rolname::text, rolsuper, rolbypassrls FROM pg_catalog.pg_roles
		WHERE rolname = ANY ($1::text[]) ORDER BY 1`, names)
	if err != nil {
		return nil, fmt.Errorf("read the target's role attributes: %w", err)
	}
	out := make([]RoleRights, 0, len(res.Rows))
	for _, row := range res.Rows {
		var r RoleRights
		if err := executor.ScanRow(row, &r.Name, &r.Superuser, &r.BypassRLS); err != nil {
			return nil, fmt.Errorf("read the target's role attributes: %w", err)
		}
		out = append(out, r)
	}
	return out, nil
}

// HasObject reports whether the target has the object at the address typ,
// names, args, as pg_identify_object_as_address gives it.
func (t *target) HasObject(ctx context.Context, typ string, names, args []string) (bool, error) {
	_, err := t.qs.QueryAdminArgs(ctx, `SELECT pg_catalog.pg_get_object_address($1, $2::text[], $3::text[])`, typ, names, args)
	switch mterrors.ExtractSQLSTATE(err) {
	case "":
		return true, nil
	case mterrors.PgSSInvalidSchemaName, mterrors.PgSSUndefinedObject, mterrors.PgSSUndefinedTable, mterrors.PgSSUndefinedFunction:
		return false, nil
	}
	return false, fmt.Errorf("look up %s %s on the target: %w", typ, strings.Join(names, "."), err)
}

// DropSchemas drops schemas, and everything in them, on the target. A schema
// that does not exist is skipped.
func (t *target) DropSchemas(ctx context.Context, schemas []string) error {
	if len(schemas) == 0 {
		return nil
	}
	quoted := make([]string, len(schemas))
	for i, s := range schemas {
		quoted[i] = ast.QuoteIdentifier(s)
	}
	if _, err := t.qs.QueryAdmin(ctx, "DROP SCHEMA IF EXISTS "+strings.Join(quoted, ", ")+" CASCADE"); err != nil {
		return fmt.Errorf("drop the schemas the import created: %w", err)
	}
	return nil
}
