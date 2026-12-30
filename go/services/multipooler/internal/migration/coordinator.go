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
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// Coordinator drives table migrations on the shard primary: it persists state in
// the multigres.migration table (Store), runs target-side SQL locally through
// the admin pool (target), and source-side SQL over the operator-supplied DSN
// (source). It is active only when its multipooler is the shard primary; the
// caller (the migration gRPC service and the become-primary reconcile hook) is
// responsible for that gating.
type Coordinator struct {
	store  migrationStore
	target migrationTarget
	logger *slog.Logger

	// catalog is the catalog side of an import (see ImportCatalog). May be
	// nil, in which case no migration can be created and a migration that has
	// a catalog operation cannot be dropped.
	catalog ImportCatalog

	// newSource opens the external source side over the operator-supplied DSN. It is
	// a field (defaulted to the real newSource in NewCoordinator) so unit tests can
	// substitute a fake source without a live Postgres — see ports.go.
	newSource func(ctx context.Context, src *backingconn.Conn) (migrationSource, error)

	// tableGroupShards returns the names of the active shards of the active
	// tablegroup tableGroup, and none when there is no such tablegroup. It
	// answers only with durable catalog state, so a migration never records a
	// shard that a failover could take back.
	tableGroupShards func(ctx context.Context, tableGroup string) ([]string, error)

	// diffSourceTables compares a foreign tablegroup's tables with what its
	// external database has now (see DiffSourceTables). A field for the same
	// reason as newSource.
	diffSourceTables func(ctx context.Context, src *backingconn.Conn, selectors []TableSelector, members []string) (*TableDiff, error)

	// pgDumpVersion is this pooler's pg_dump version, as server_version_num
	// reads (see checkPgDump). A field for the same reason as newSource.
	pgDumpVersion func(ctx context.Context) (int, error)

	// targetConnInfo builds a libpq conninfo the external source can use to reach
	// this (target) Postgres, for the reverse subscription in EXPORT direction.
	// May be nil, in which case EXPORT is unavailable.
	targetConnInfo func(database string) (string, error)

	now func() time.Time

	// mu serializes state transitions so concurrent operator calls on the same
	// migration cannot interleave phase writes.
	mu sync.Mutex

	// reverseSubOwnerChecked holds the migrations whose reverse subscription
	// owner checkReverseSubscriptionOwner has already read. Guarded by mu.
	reverseSubOwnerChecked map[int64]struct{}
}

// NewCoordinator builds a Coordinator over the given admin query service.
// tableGroupShards reads a tablegroup's shards from the sharding catalog (see
// the tableGroupShards field).
// targetConnInfo builds the target-reachable conninfo used for the EXPORT-side
// reverse subscription; pass nil if EXPORT is not supported in this deployment.
// catalog is the catalog side of an import (see ImportCatalog).
func NewCoordinator(qs executor.InternalQueryService, logger *slog.Logger, catalog ImportCatalog, tableGroupShards func(ctx context.Context, tableGroup string) ([]string, error), targetConnInfo func(database string) (string, error)) *Coordinator {
	return &Coordinator{
		store:            NewStore(qs),
		catalog:          catalog,
		target:           newTarget(qs),
		newSource:        func(ctx context.Context, src *backingconn.Conn) (migrationSource, error) { return newSource(ctx, src) },
		diffSourceTables: DiffSourceTables,
		pgDumpVersion:    pgDumpVersionNum,
		logger:           logger,
		tableGroupShards: tableGroupShards,
		targetConnInfo:   targetConnInfo,
		now:              time.Now,
	}
}

// ForgetCachedMigrations drops the store's in-memory copy of the migration
// table, so the next read loads it from postgres. That copy is only right for
// one continuous primary tenure of this node: while it is a standby another
// primary may create, advance or drop migrations, and before bootstrap its
// postgres runs briefly out of recovery with no migrations at all. Its manager
// calls this on every promotion. It takes no lock, c.mu included, so a
// promotion never waits behind a migration operation or a slow load.
func (c *Coordinator) ForgetCachedMigrations() {
	c.store.Forget()
}

// EnsureSchema creates the migration table if absent (covers shards bootstrapped
// before the table existed). Safe to call on every coordinator start.
func (c *Coordinator) EnsureSchema(ctx context.Context) error {
	return c.store.EnsureSchemaForTenure(ctx)
}

// resolveSourceConn returns m's current source connection, validated: a fresh (uncached) lookup
// of the connection m.ConnectionID references (the live-reference semantics documented on
// Migration.ConnectionID). Every client of it is dialed with a string rendered from it.
func (c *Coordinator) resolveSourceConn(ctx context.Context, m *Migration) (*backingconn.Conn, error) {
	stored, err := c.store.GetConnectionByRef(ctx, Ref{ID: m.ConnectionID})
	if err != nil {
		return nil, err
	}
	return stored.Conn()
}

// openSource resolves m's current source connection and opens a connection to it.
// The caller releases it with close.
func (c *Coordinator) openSource(ctx context.Context, m *Migration) (migrationSource, error) {
	src, err := c.resolveSourceConn(ctx, m)
	if err != nil {
		return nil, err
	}
	return c.newSource(ctx, src)
}

// CreateConnection stores a new named connection. conn.ID is assigned here,
// not accepted from the caller. Connections are immutable once created —
// there is no in-place update, only create/drop. Takes c.mu, the same lock
// every other coordinator method that mutates migration/connection state
// holds.
//
// The dsn is checked here, once, with the strict libpq parser (backingconn.FromDSN): a connection
// libpq would refuse, or read differently from what was meant, is refused now and not found out by
// a migration or a pooler later. The connection is made self-contained (Conn.Complete, and
// Validate requires host, user and password), so that no client takes them from its environment.
// The checked structure is stored as the conninfo, which every consumer renders
// its client's string from; the dsn column is its canonical rendering. Whether a pooler can front
// the connection is not asked here, since one for the migrator may carry parameters a pooler
// cannot: Conn.ForPooler is applied where a foreign tablegroup is created on it and where it is served.
func (c *Coordinator) CreateConnection(ctx context.Context, conn *Connection) error {
	if conn.Name == "" {
		return fmt.Errorf("%w: connection name is required", ErrInvalidConnection)
	}
	if conn.DSN == "" {
		return fmt.Errorf("%w: connection dsn is required", ErrInvalidConnection)
	}
	conninfo, err := backingconn.FromDSN(conn.DSN)
	if err != nil {
		return fmt.Errorf("%w: connection %q: %w", ErrInvalidConnection, conn.Name, err)
	}
	conninfo.Name = ""
	conn.ConnInfo = conninfo
	conn.DSN = conninfo.DSN()

	c.mu.Lock()
	defer c.mu.Unlock()

	conn.ID = c.now().UnixNano()
	return c.store.InsertConnection(ctx, conn)
}

// DropConnection removes a connection, addressed by ref (id or name). Fails
// with ErrConnectionInUse if a migration still references it. ifExists turns
// a not-found (including an ownership-masked one, below) into a silent
// no-op rather than an error. Takes c.mu, the same lock every other
// coordinator method that mutates migration/connection state holds.
//
// callerRole gates the same ownership check as GetConnection (see its doc
// comment for the model); a rejected caller sees ErrConnectionNotFound.
//
// Resolves ref itself rather than taking an already-resolved id, so the
// caller (the gRPC handler) does not have to fetch the connection via
// GetConnection first just to learn its id for ifExists handling — that
// used to mean every DropConnection call fetched the same row twice.
func (c *Coordinator) DropConnection(ctx context.Context, ref Ref, callerRole string, ifExists bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	conn, err := c.store.GetConnectionByRef(ctx, ref)
	if err != nil {
		if ifExists && errors.Is(err, ErrConnectionNotFound) {
			return nil
		}
		return err
	}
	if err := c.checkConnectionOwnership(ctx, conn, callerRole, ErrConnectionNotFound); err != nil {
		if ifExists && errors.Is(err, ErrConnectionNotFound) {
			return nil
		}
		return err
	}
	return c.store.DeleteConnection(ctx, conn.ID)
}

// GetConnection returns one connection, addressed by ref (id or name).
//
// callerRole gates an ownership check against the connection's stored
// OwnerRole — the same check DropConnection, ListConnections, and the
// migration/journal methods below use. A rejected caller sees the same
// not-found error the resource's absence would, so it can't tell "doesn't
// exist" from "exists but not mine." Empty on the CLI/multiadmin path,
// where the check is skipped. See checkConnectionOwnership for details.
func (c *Coordinator) GetConnection(ctx context.Context, ref Ref, callerRole string) (*Connection, error) {
	conn, err := c.store.GetConnectionByRef(ctx, ref)
	if err != nil {
		return nil, err
	}
	if err := c.checkConnectionOwnership(ctx, conn, callerRole, ErrConnectionNotFound); err != nil {
		return nil, err
	}
	if err := conn.Unreadable(); err != nil {
		return nil, err
	}
	return conn, nil
}

// ListConnections returns every stored connection callerRole may use.
//
// callerRole gates the same ownership check as GetConnection (see its doc
// comment), applied here as a filter (an unowned connection is silently
// omitted) rather than a rejection. Left empty on the CLI/multiadmin path:
// every connection is returned unfiltered, unchanged from before this
// parameter existed.
//
// A connection that cannot be read is listed like any other the caller may see, and reports it
// with Unreadable: one bad connection does not keep its owner from listing the rest.
//
// Checks every distinct OwnerRole in one batched DeniedConnectionOwners call
// rather than one CheckConnectionOwnership round trip per connection, so this
// stays a single extra query regardless of how many connections are stored —
// and, since there is no longer a per-row loop around the privilege check, a
// genuine backend failure propagates as this call's own error instead of
// being indistinguishable from "not owned" and silently dropping that row.
func (c *Coordinator) ListConnections(ctx context.Context, callerRole string) ([]*Connection, error) {
	conns, err := c.store.ListConnections(ctx)
	if err != nil {
		return nil, err
	}
	visible := conns
	if callerRole != "" {
		ownerSet := make(map[string]bool)
		for _, conn := range conns {
			if conn.OwnerRole != "" {
				ownerSet[conn.OwnerRole] = true
			}
		}
		owners := make([]string, 0, len(ownerSet))
		for r := range ownerSet {
			owners = append(owners, r)
		}
		denied, err := c.target.DeniedConnectionOwners(ctx, callerRole, owners)
		if err != nil {
			return nil, err
		}
		visible = make([]*Connection, 0, len(conns))
		for _, conn := range conns {
			if conn.OwnerRole == "" || !denied[conn.OwnerRole] {
				visible = append(visible, conn)
			}
		}
	}
	return visible, nil
}

// checkConnectionOwnership verifies that callerRole could use conn, under
// PostgreSQL's own privilege model (CheckConnectionOwnership). A genuine
// privilege denial returns errMasked — never the real privilege-denied
// error — so a caller cannot distinguish "not owned" from whatever errMasked
// itself signals (typically "does not exist"), mirroring CreateMigration's
// anti-enumeration model. Any other failure (a backend/infra error, not a
// privilege denial) propagates as-is instead of being masked, so a transient
// failure is never silently indistinguishable from an ordinary denial — a
// caller in a loop (ListConnections, ListMigrations) can then tell "omit
// this one, it's not owned" from "something is actually broken, stop and
// report it." Skipped (nil) when callerRole is empty (no SQL-authenticated
// identity) or conn.OwnerRole is empty (predates ownership tracking).
//
// A conn.OwnerRole that no longer exists as a server role is masked as an
// ordinary denial rather than erroring — CheckConnectionOwnership handles
// this; treating it as allowed would let anyone claim an orphaned connection.
func (c *Coordinator) checkConnectionOwnership(ctx context.Context, conn *Connection, callerRole string, errMasked error) error {
	if callerRole == "" || conn.OwnerRole == "" {
		return nil
	}
	err := c.target.CheckConnectionOwnership(ctx, callerRole, conn.OwnerRole)
	if err == nil {
		return nil
	}
	if isPrivilegeDenied(err) {
		return errMasked
	}
	return err
}

// isPrivilegeDenied reports whether err is the specific insufficient_privilege
// (SQLSTATE 42501) PgDiagnostic CheckConnectionOwnership returns for a
// genuine ownership denial, as opposed to some other backend/infra failure
// (a wrapped connection error, a timeout) that happens to come back from the
// same call.
func isPrivilegeDenied(err error) bool {
	var diag *mterrors.PgDiagnostic
	return errors.As(err, &diag) && diag.Code == mterrors.PgSSInsufficientPrivilege
}

// checkConnectionOwnershipByID resolves the connection identified by connID
// and applies checkConnectionOwnership — the pattern DropConnection,
// DropMigration, and SetMigrationDirection need, since unlike CreateMigration
// and GetConnection none of them already hold a resolved *Connection. A
// connection that fails to resolve at all is masked as errMasked too, the
// same as a resolved-but-unowned one, so the two stay indistinguishable all
// the way through the RPC response. Masking is skipped (the real resolve
// error is returned) when callerRole is empty, matching
// checkConnectionOwnership's own skip condition.
func (c *Coordinator) checkConnectionOwnershipByID(ctx context.Context, connID int64, callerRole string, errMasked error) error {
	if callerRole == "" {
		return nil
	}
	conn, err := c.store.GetConnectionByRef(ctx, Ref{ID: connID})
	if err != nil {
		if errors.Is(err, ErrConnectionNotFound) {
			return errMasked
		}
		return err
	}
	return c.checkConnectionOwnership(ctx, conn, callerRole, errMasked)
}

// CreateParams is the input to CreateMigration.
type CreateParams struct {
	// SourceTableGroup names the foreign tablegroup the migration imports
	// from: the migration is an import (see ImportCatalog). The migration
	// keeps a reference to the connection that serves it, resolved at
	// creation, for as long as the migration exists; connections cannot be
	// changed, and one a migration references cannot be dropped.
	SourceTableGroup string
	TargetDatabase   string
	// TargetTableGroup is the tablegroup the migration imports into. Empty
	// means the default tablegroup, the only one supported: the coordinator
	// runs on the catalog shard and migrates into its own Postgres.
	TargetTableGroup string
	// TargetShard must be empty. A migration names no shard: its shards come
	// from TargetTableGroup (see resolveTarget), and the migration records
	// them.
	TargetShard string
	// Name is optional; when set it must be unique per target database.
	Name string
	// Tables is the flat selection ("*", "schema.*", "schema.table"); the RPC
	// handler folds the structured selection (all_tables/schemas/table_specs) into
	// it before calling. A migration takes all of the tablegroup's tables, so
	// it must be "*": the tables are the ones ALTER FOREIGN TABLEGROUP ... ADD
	// TABLES IN SCHEMA registered.
	Tables []string
	// CopyData chooses the initial-copy behavior (default true).
	CopyData       bool
	SequenceMargin int64
	// QuiesceRoles are the optional application role names whose CONNECT on the
	// source is revoked during the ACTIVATE cutover, so they cannot write once
	// the source becomes a subscriber. Validated at create time.
	QuiesceRoles []string
	// CallerRole is the PostgreSQL role the gateway's SCRAM-authenticated SQL
	// client is connected as. Set only on the gateway SQL path (CREATE
	// MIGRATION); gates the connection-ownership check below — see
	// GetConnection's doc comment for the model. Left empty on the
	// CLI/multiadmin path, which has no SQL-authenticated identity to set it
	// from.
	CallerRole string
}

// resolveTarget returns the tablegroup and the shard a new migration targets.
// A migration names its target tablegroup and no shard: the shards come from
// the tablegroup in the sharding catalog. Only the default tablegroup is
// supported, since the coordinator runs on the catalog shard and migrates into
// its own Postgres, and it has a single shard.
func (c *Coordinator) resolveTarget(ctx context.Context, tableGroup, shard string) (string, string, error) {
	if shard != "" {
		return "", "", mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"a migration's target names no shard: its shards come from its target tablegroup")
	}
	if tableGroup == "" {
		tableGroup = constants.DefaultTableGroup
	}
	if tableGroup != constants.DefaultTableGroup {
		return "", "", mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"migration target tablegroup %q is not supported: a migration's target is the %s tablegroup",
			tableGroup, constants.DefaultTableGroup)
	}
	shards, err := c.tableGroupShards(ctx, tableGroup)
	if err != nil {
		return "", "", err
	}
	if len(shards) != 1 {
		return "", "", mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"tablegroup %q has %d active shards: a migration needs a target tablegroup with exactly one",
			tableGroup, len(shards))
	}
	return tableGroup, shards[0], nil
}

// checkNoMigration refuses when a migration already exists: only one migration
// at a time is supported.
func (c *Coordinator) checkNoMigration(ctx context.Context) error {
	existing, err := c.store.List(ctx)
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		return fmt.Errorf("migration %d already exists (phase %s); only one migration is supported at a time, drop it first", existing[0].ID, existing[0].Phase)
	}
	return nil
}

// CreateMigration records a new migration (phase CREATED). It makes no changes
// to either database, but it does validate the source read-only up front —
// reachability, wal_level, and a usable replica identity per table — so an
// unusable source is rejected at create time rather than at start.
//
// A migration is an import from a foreign tablegroup (SourceTableGroup): it
// takes the tablegroup's tables, and its row commits with the import's catalog
// operation.
func (c *Coordinator) CreateMigration(ctx context.Context, p CreateParams) (*Projection, error) {
	if p.SourceTableGroup == "" {
		return nil, errors.New("source tablegroup is required")
	}
	if p.TargetDatabase == "" {
		return nil, errors.New("target database is required")
	}
	if len(p.Tables) == 0 {
		return nil, errors.New("at least one table is required")
	}

	// An import's catalog operation commits with the migration row, which
	// needs the coordinator to serve the catalog (see ImportCatalog).
	if c.catalog == nil {
		return nil, errors.New("migrations are not available on this pooler: it does not serve the catalog")
	}
	if len(p.Tables) != 1 || p.Tables[0] != "*" {
		return nil, unsupportedMigration(fmt.Sprintf(
			"migrating some tables of foreign tablegroup %q is not supported: a migration takes all its tables (FOR ALL TABLES)",
			p.SourceTableGroup))
	}
	// The source tablegroup's connection and tables. selectors are what the
	// tablegroup was asked for (see ImportSource.Selectors).
	source, err := c.catalog.ResolveImportSource(ctx, p.SourceTableGroup)
	if err != nil {
		return nil, err
	}
	connectionName, selection, selectors := source.ConnectionName, source.Tables, source.Selectors

	// The source's connection. Its DSN is used once, here, to validate
	// reachability — it is not what gets persisted on the row (the row
	// references the connection live by id; see m.ConnectionID below).
	conn, err := c.store.GetConnectionByRef(ctx, Ref{Name: connectionName})
	if err != nil {
		if errors.Is(err, ErrConnectionNotFound) {
			return nil, fmt.Errorf("connection %q does not exist", connectionName)
		}
		return nil, err
	}

	// A named connection carries no ACL of its own — any role that passes the
	// gateway's CanCreateMigration gate could otherwise name any connection on
	// the shard and ride its stored credentials into a target table the
	// caller does own, reading another operator's source data without ever
	// holding that source's credentials. checkConnectionOwnership masks a
	// denial as the same "does not exist" error below, so a probing caller
	// cannot learn whether a given connection name exists.
	if err := c.checkConnectionOwnership(ctx, conn, p.CallerRole, fmt.Errorf("connection %q does not exist", connectionName)); err != nil {
		return nil, err
	}
	// Only a caller who may use the connection is told it cannot be read.
	if err := conn.Unreadable(); err != nil {
		return nil, err
	}
	if len(selection) == 0 {
		return nil, noImportTables(p.SourceTableGroup)
	}

	// After the connection lookup, which reports a shard that is not the
	// catalog shard, and before the slow source validation.
	targetTableGroup, targetShard, err := c.resolveTarget(ctx, p.TargetTableGroup, p.TargetShard)
	if err != nil {
		return nil, err
	}

	// A connection that is not valid, a passwordless one included, is refused before anything
	// is created.
	srcConn, err := conn.Conn()
	if err != nil {
		return nil, err
	}

	// The tablegroup's tables must still be every table its selectors
	// resolve to now: a table the source has gained would not be migrated,
	// and one it has lost cannot be.
	diff, err := c.diffSourceTables(ctx, srcConn, selectors, selection)
	if err != nil {
		return nil, err
	}
	if len(diff.Missing) > 0 || len(diff.Extra) > 0 {
		return nil, staleImportTables(p.SourceTableGroup, selectors, diff.Missing, diff.Extra)
	}
	if err := checkImportTables(p.SourceTableGroup, diff); err != nil {
		return nil, err
	}
	// The import copies the tablegroup's schemas whole, into schemas the
	// default tablegroup does not have, or has empty. absentSchemas are the
	// ones it does not have.
	absentSchemas, err := c.checkTargetSchemas(ctx, importSchemas(selection))
	if err != nil {
		return nil, err
	}

	// Validate the source read-only before recording anything (no DB changes).
	// The tables are named tables.
	src, err := c.newSource(ctx, srcConn)
	if err != nil {
		return nil, err
	}
	defer src.close()
	info, resolvedTables, warnings, err := src.Validate(selection)
	if err != nil {
		return nil, err
	}
	for _, w := range warnings {
		c.logger.WarnContext(ctx, "migration source validation warning", "warning", w)
	}
	if err := checkSourceVersion(info.ServerVersionNum); err != nil {
		return nil, err
	}
	if err := c.checkPgDump(ctx, info.ServerVersionNum); err != nil {
		return nil, err
	}
	if err := checkSchemaUsage(src, importSchemas(selection)); err != nil {
		return nil, err
	}
	if err := c.checkRolesAndExtensions(ctx, src, importSchemas(selection)); err != nil {
		return nil, err
	}
	if err := c.checkLoginVerifiers(ctx, src); err != nil {
		return nil, err
	}
	if err := c.checkOutsideReferences(ctx, src, importSchemas(selection)); err != nil {
		return nil, err
	}
	if err := c.dryRunImport(ctx, src, importSchemas(selection), absentSchemas); err != nil {
		return nil, err
	}
	// Validate quiesce roles up front so a bad role fails at create time
	// rather than mid-cutover.
	if err := src.checkQuiesceRoles(p.QuiesceRoles); err != nil {
		return nil, err
	}
	// The source's replication slots the migration does not own are only
	// reported: they never refuse it, and neither does failing to read them.
	otherSlots, err := src.OtherReplicationSlots()
	if err != nil {
		c.logger.WarnContext(ctx, "could not list the migration source's replication slots", "error", err)
		otherSlots = nil
	}
	// EXPORT makes the source a subscriber; if it cannot create subscriptions
	// (PG<16 without superuser), warn now so the operator knows fail-back is
	// unavailable. IMPORT is unaffected.
	if !info.CanCreateSubscription {
		c.logger.WarnContext(ctx, "source cannot create subscriptions; EXPORT (fail-back) will be unavailable for this migration",
			"server_version_num", info.ServerVersionNum)
	} else if err := checkFailbackTableOwner(src, info, resolvedTables); err != nil {
		// The switch to EXPORT refuses these tables, which can be long after
		// the IMPORT finished; say so now. The owners can still change before
		// then, so the switch checks again.
		c.logger.WarnContext(ctx, "EXPORT (fail-back) will be refused for these tables unless this is fixed first",
			"server_version_num", info.ServerVersionNum, "error", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Only one migration at a time is supported: an import takes
	// the default tablegroup's fence and the database's home for itself. c.mu
	// serializes creates on the primary, so this check-then-insert cannot race
	// another create in this coordinator. A FAILED migration still counts — its
	// row must be explicitly dropped first.
	if err := c.checkNoMigration(ctx); err != nil {
		return nil, err
	}

	// The connection was resolved before the (slow) source validation above,
	// outside c.mu, so a DropConnection may have removed it since. DropConnection
	// holds c.mu too, so the connection cannot go away between this check and the
	// insert in this process; on the catalog shard the foreign key on
	// migration.connection_id covers another process (see AddConnectionForeignKeySQL).
	if _, err := c.store.GetConnectionByRef(ctx, Ref{ID: conn.ID}); err != nil {
		if errors.Is(err, ErrConnectionNotFound) {
			return nil, fmt.Errorf("connection %q does not exist", connectionName)
		}
		return nil, err
	}

	m := &Migration{
		ID:               c.now().UnixNano(),
		Phase:            PhaseCreated,
		Name:             p.Name,
		ConnectionID:     conn.ID,
		TargetDatabase:   p.TargetDatabase,
		TargetShard:      targetShard,
		TargetTableGroup: targetTableGroup,
		Tables:           resolvedTables,
		CopyData:         p.CopyData,
		SequenceMargin:   p.SequenceMargin,
		QuiesceRoles:     p.QuiesceRoles,
		OwnerRole:        p.CallerRole,
		// Default state for a migration that never reaches a hard quiesce; the
		// hard quiesce overwrites this with the source's actual PUBLIC CONNECT
		// state before revoking it.
		PublicHadConnect: true,
	}
	m.SourceTableGroup = p.SourceTableGroup
	m.SourceShard = constants.DefaultShard
	m.OperationID = uuid.NewString()
	// The row commits with the import's catalog operation, or not at all. The
	// tables stay members of the source tablegroup until the cutover. m.Tables
	// is the one list: the row stores it, and the publication and the schema
	// copy read it back from the row. The catalog write checks the source and
	// its tables again under the catalog lock, so a source dropped, rebound or
	// changed since it was resolved above is refused.
	if err := c.catalog.CreateImport(ctx, m.OperationID, m.SourceTableGroup, m.ConnectionID, m.ID, m.Tables,
		func(ctx context.Context, tx executor.InternalTx) error { return c.store.InsertIn(ctx, tx, m) }); err != nil {
		return nil, err
	}
	c.journal(ctx, m, JournalEventCreate, "")
	proj := c.project(ctx, m, nil)
	if notice := otherSlotsNotice(otherSlots); notice != "" {
		proj.Notices = append(proj.Notices, notice)
	}
	return proj, nil
}

// runSetup runs VALIDATING -> SCHEMA_COPY -> CREATE_PUBLICATION -> COPYING.
// It copies the import's schemas whole (copyImportSchemas).
func (c *Coordinator) runSetup(ctx context.Context, m *Migration) error {
	// A migration without a catalog operation was created by the removed
	// CREATE MIGRATION ... CONNECTION form, before an upgrade. Its setup no
	// longer exists: it can only be dropped.
	if m.OperationID == "" {
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
			fmt.Sprintf("migration %q was created with the removed CREATE MIGRATION ... CONNECTION form and cannot run", m.displayName()), "")
		diag.Hint = "DROP MIGRATION ... FORCE removes it; then create it from a foreign tablegroup."
		return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
	}
	srcConn, err := c.resolveSourceConn(ctx, m)
	if err != nil {
		return err
	}
	// One source connection drives the whole setup (validate, publication);
	// DumpSchemas still shells out to pg_dump separately.
	src, err := c.newSource(ctx, srcConn)
	if err != nil {
		return err
	}
	defer src.close()

	// An import whose setup stopped after it recorded the schemas it creates
	// may have created them. Its setup is not run again: the schemas would no
	// longer be empty.
	if len(m.CreatedSchemas) > 0 {
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
			fmt.Sprintf("the setup of migration %q stopped while it copied the schemas and cannot be resumed", m.displayName()), "")
		diag.Hint = "DROP MIGRATION ... FORCE cancels it and drops the schemas it created; then create it again."
		return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
	}

	if err := c.advancePhase(ctx, m, PhaseValidating); err != nil {
		return err
	}
	info, _, warnings, err := src.Validate(m.Tables)
	if err != nil {
		return err
	}
	for _, w := range warnings {
		c.logger.WarnContext(ctx, "migration source validation warning", "migration", m.ID, "warning", w)
	}
	// Check again what CREATE MIGRATION checked: the schemas, their
	// privileges, roles, extensions and references, the login roles'
	// verifiers, pg_dump, the migration's tables and its quiesce roles. They
	// run before the drain, so a failing check never drains the shard, and
	// just before the dump. create are the schemas the copy creates.
	if err := checkSourceVersion(info.ServerVersionNum); err != nil {
		return err
	}
	if err := c.checkPgDump(ctx, info.ServerVersionNum); err != nil {
		return err
	}
	if err := checkSchemaUsage(src, importSchemas(m.Tables)); err != nil {
		return err
	}
	if err := c.checkRolesAndExtensions(ctx, src, importSchemas(m.Tables)); err != nil {
		return err
	}
	if err := c.checkLoginVerifiers(ctx, src); err != nil {
		return err
	}
	if err := c.checkOutsideReferences(ctx, src, importSchemas(m.Tables)); err != nil {
		return err
	}
	create, err := c.checkTargetSchemas(ctx, importSchemas(m.Tables))
	if err != nil {
		return err
	}
	if err := c.checkMigrationTables(ctx, m, srcConn); err != nil {
		return err
	}
	if err := src.checkQuiesceRoles(m.QuiesceRoles); err != nil {
		return err
	}

	// Close the target to application work, and drain what it admitted, before
	// the schema copy or streaming, so no client write lands in a table the
	// copy creates. The import has held the fence since it was created; this
	// waits until the target has acknowledged it. It runs after the read-only
	// checks above, so a source that fails them never waits for a drain.
	if err := c.catalog.FenceImport(ctx, m.OperationID, ImportSideTarget, 0); err != nil {
		return fmt.Errorf("fence the target before import setup: %w", err)
	}

	if err := c.advancePhase(ctx, m, PhaseSchemaCopy); err != nil {
		return err
	}
	if err := c.copyImportSchemas(ctx, m, src, create); err != nil {
		return err
	}

	if err := c.advancePhase(ctx, m, PhaseCreatePublication); err != nil {
		return err
	}
	if err := src.CreatePublication(m.PublicationName(), m.Tables); err != nil {
		return err
	}

	// Create the subscription — with copy_data per the migration's choice (default
	// true starts the initial copy; false subscribes without one) — and only then
	// record COPYING, so the migration table reflects COPYING once the copy has
	// actually started (not before, where a failed CreateSubscription would leave
	// the row wrongly claiming COPYING).
	if err := c.target.CreateSubscription(ctx, m.SubscriptionName(), srcConn.LibpqString(), m.PublicationName(), m.CopyData); err != nil {
		return err
	}
	return c.advancePhase(ctx, m, PhaseCopying)
}

// copyImportSchemas copies an import's schemas whole: it records the schemas
// in create, which the target does not have, then applies the source's
// definitions of every object in the schemas, owners and privileges included.
// The definitions apply in one transaction, so a failure leaves nothing
// behind. The target applies them as they are: nothing runs as the admin
// role on the import's behalf after the copy, since the subscription applies
// each table's rows as its owner.
func (c *Coordinator) copyImportSchemas(ctx context.Context, m *Migration, src migrationSource, create []string) error {
	if len(create) > 0 {
		// Recorded before the schemas exist, so a crash in between leaves a
		// record that DROP MIGRATION ... FORCE acts on, rather than a schema
		// it does not know it created.
		m.CreatedSchemas = create
		if err := c.store.Update(ctx, m); err != nil {
			return err
		}
	}
	script, err := src.DumpSchemas(importSchemas(m.Tables), create)
	if err != nil {
		return err
	}
	return c.target.ApplySchema(ctx, script)
}

// GetMigration returns the projection for one migration.
//
// It takes c.mu even though it only reads: the store hands back the shared cache
// entry (no copy), and the write paths mutate that same *Migration in place
// (setPhase, reconcileLocked) while holding c.mu. Reading its fields here
// (liveStatus, project) without c.mu would race those writers. Modifications are
// rare, so this short read-side lock is cheap.
//
// callerRole gates the same ownership check as GetConnection (see its doc
// comment), applied against the migration's connection — a migration has no
// owner of its own. A rejected caller sees ErrNotFound.
func (c *Coordinator) GetMigration(ctx context.Context, ref Ref, callerRole string) (*Projection, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, err := c.store.GetByRef(ctx, ref)
	if err != nil {
		return nil, err
	}
	if err := c.checkConnectionOwnershipByID(ctx, m.ConnectionID, callerRole, ErrNotFound); err != nil {
		return nil, err
	}
	status, _ := c.liveStatus(ctx, m)
	return c.project(ctx, m, status), nil
}

// ListMigrations returns projections for every migration callerRole may use.
// It takes c.mu for the same reason as GetMigration: the cached *Migration
// values it reads are the ones the write paths mutate in place under c.mu.
//
// callerRole gates the same ownership check as GetConnection (see its doc
// comment), applied here as a filter like ListConnections — an unowned
// migration is silently omitted rather than rejecting the whole call, but a
// genuine failure checking ownership still propagates as this call's own
// error. Left empty on the CLI/multiadmin path: every migration is returned
// unfiltered.
func (c *Coordinator) ListMigrations(ctx context.Context, callerRole string) ([]*Projection, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ms, err := c.store.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*Projection, 0, len(ms))
	for _, m := range ms {
		if err := c.checkConnectionOwnershipByID(ctx, m.ConnectionID, callerRole, ErrNotFound); err != nil {
			if errors.Is(err, ErrNotFound) {
				continue
			}
			return nil, err
		}
		status, _ := c.liveStatus(ctx, m)
		out = append(out, c.project(ctx, m, status))
	}
	return out, nil
}

// GetMigrationJournal returns a migration's journal entries, oldest first. It
// reads the journal table directly, so it also returns entries for a migration
// whose row has already been dropped (the journal is retained for audit after a
// drop). ref is an id or name: a live migration is resolved by either, but a
// dropped migration is addressable only by its id (the row that held the name is
// gone). The journal never contains credentials, so entries are returned as-is.
//
// callerRole gates the same ownership check as GetConnection (see its doc
// comment), against the still-live migration's connection. A dropped
// migration's connection can no longer be resolved to verify ownership
// against, so a non-empty callerRole is denied (ErrNotFound) rather than
// trusted by default in that case.
func (c *Coordinator) GetMigrationJournal(ctx context.Context, ref Ref, callerRole string) ([]*JournalEntry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	id := ref.ID
	m, err := c.store.GetByRef(ctx, ref)
	switch {
	case err == nil:
		id = m.ID
		if err := c.checkConnectionOwnershipByID(ctx, m.ConnectionID, callerRole, ErrNotFound); err != nil {
			return nil, err
		}
	case errors.Is(err, ErrNotFound):
		if callerRole != "" {
			return nil, ErrNotFound
		}
	default:
		return nil, err
	}
	// A dropped migration is addressable only by id: with no live row and no id
	// (name-only ref), there is nothing to look up.
	if id == 0 {
		return nil, ErrNotFound
	}
	return c.store.ListJournal(ctx, id)
}

// DropOptions controls DropMigration. Default (neither set) drains to lag zero
// first and requires a caught-up state (IMPORTING or EXPORTING). Wait blocks until it becomes
// completable; Force skips the drain and tears down from any phase.
type DropOptions struct {
	Wait        bool
	WaitTimeout time.Duration
	Force       bool

	// CallerRole is the PostgreSQL role the gateway's SCRAM-authenticated SQL
	// client is connected as. Set only on the gateway SQL path (DROP
	// MIGRATION); gates an ownership check against the migration's connection
	// — see GetConnection's doc comment for the model. Left empty on the
	// CLI/multiadmin path, which has no SQL-authenticated identity to set it
	// from.
	CallerRole string
}

// DropMigration tears down a migration's replication link and removes the row.
// Default: drain (quiesce publisher, wait slot-confirmed), advance the surviving
// writer's sequences, then drop sub/pub/slot. Requires a caught-up state
// (IMPORTING or EXPORTING) unless Wait (block until caught up) or Force (skip
// the drain).
func (c *Coordinator) DropMigration(ctx context.Context, ref Ref, opts DropOptions) (*Projection, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	m, err := c.store.GetByRef(ctx, ref)
	if err != nil {
		return nil, err
	}

	// Re-verified against the migration's connection here, not just at create
	// time, since a migration is addressed by id/name alone, without naming
	// (and so without having to own) its connection — see GetConnection's doc
	// comment for the model; SetMigrationDirection re-verifies the same way.
	if err := c.checkConnectionOwnershipByID(ctx, m.ConnectionID, opts.CallerRole, ErrNotFound); err != nil {
		return nil, err
	}

	// A row already in COMPLETING is a drop that committed the phase but did not
	// finish. Finish it idempotently from the persisted direction, regardless
	// of force/wait, rather than re-running the drain from a non-streaming phase.
	if m.Phase == PhaseCompleting {
		dir := m.effectiveDirection()
		c.teardown(ctx, m, dir)
		c.journal(ctx, m, JournalEventDrop, "")
		if err := c.deleteMigration(ctx, m, dir); err != nil {
			return nil, err
		}
		return c.project(ctx, m, nil), nil
	}

	// A switch in progress finishes, or is undone, on its own: dropping the
	// migration in the middle of it could leave both sides fenced.
	if m.Phase == PhaseSwitchingToExport || m.Phase == PhaseSwitchingToImport {
		return nil, mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
			fmt.Sprintf("migration %q is switching direction (%s) and cannot be dropped", m.displayName(), m.Phase),
			"Drop it once the switch has finished or been undone."), mtrpcpb.Code_FAILED_PRECONDITION)
	}

	// An import completes by switching to its target (PHASE EXPORT) and then
	// dropping the migration. Before that, it can only be cancelled.
	if m.OperationID != "" && !opts.Force && m.Phase != PhaseExporting {
		return nil, mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
			fmt.Sprintf("migration %q has not switched to its target and cannot be completed", m.displayName()),
			"PHASE EXPORT switches it; DROP MIGRATION ... FORCE cancels it."), mtrpcpb.Code_FAILED_PRECONDITION)
	}

	// Capture the direction while the phase still carries one — PhaseCompleting
	// below does not, so drain and teardown must be told which side is which.
	dir := directionOf(m.Phase)
	// dropLSN is the drained-to (quiesce) LSN of a graceful drop's barrier, recorded
	// in the DROP journal entry as the final position of the surviving writer; empty
	// for a forced (undrained) drop.
	var dropLSN string

	if !opts.Force {
		// Advance the phase from live status first, so a just-caught-up migration
		// (COPYING with caught_up=true, before the reconcile poller ticked) is
		// recognized as completable rather than rejected.
		if err := c.reconcileLocked(ctx, m); err != nil {
			return nil, err
		}
		if !isStreaming(m.Phase) {
			if phaseRank(m.Phase) < phaseRank(PhaseCopying) {
				return nil, fmt.Errorf("migration %d has not started (phase %s); use --force to remove it", m.ID, m.Phase)
			}
			if !opts.Wait {
				return nil, fmt.Errorf("migration %d is not caught up (phase %s); wait for it to catch up, re-run with --wait, or --force to tear down now", m.ID, m.Phase)
			}
			waitCtx := ctx
			if opts.WaitTimeout > 0 {
				var cancel context.CancelFunc
				waitCtx, cancel = context.WithTimeout(ctx, opts.WaitTimeout)
				defer cancel()
			}
			if err := c.waitStreamingLocked(waitCtx, m); err != nil {
				return nil, err
			}
		}
		// reconcileLocked/waitStreamingLocked may have advanced the phase (e.g.
		// COPYING -> IMPORTING); re-derive the direction from the settled phase.
		dir = directionOf(m.Phase)
		origPhase := m.Phase
		m.Phase = PhaseCompleting
		m.Direction = dir
		if err := c.store.Update(ctx, m); err != nil {
			return nil, err
		}
		lsn, err := c.drainAndAdvance(ctx, m, dir)
		if err != nil {
			// The drain did not complete (e.g. the subscriber never reached lag
			// zero and the deadline fired). Roll the phase back to its streaming
			// state so the migration is not stranded in COMPLETING, which only
			// the recovery's teardown leaves.
			// The restore runs on a context detached from the request deadline: the
			// most common drain failure IS the deadline firing, and the rollback must
			// still land then (a reconcile-poller heal is the crash-only backstop, not
			// the path for an ordinary slow drain).
			restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			m.Phase = origPhase
			if uerr := c.store.Update(restoreCtx, m); uerr != nil {
				c.logger.WarnContext(restoreCtx, "restore migration phase after failed drain", "migration", m.ID, "error", uerr)
			}
			cancel()
			return nil, fmt.Errorf("drain before dropping migration %d failed (left in %s, serving preserved): %w", m.ID, origPhase, err)
		}
		dropLSN = lsn
	} else {
		// Force skips the drain but must still record the direction so teardown
		// (which no longer inspects the phase) drops the correct side's objects.
		m.Direction = dir
	}

	c.teardown(ctx, m, dir)
	// A cancelled import drops the schemas it created, and only those, so that
	// the same import can be created again. A failure keeps the row, and the
	// drop can be run again. An import that completes keeps them: they hold
	// its data.
	if dir == DirectionImport && len(m.CreatedSchemas) > 0 {
		if err := c.target.DropSchemas(ctx, m.CreatedSchemas); err != nil {
			return nil, err
		}
	}
	// DROP journal entry, best-effort (audit only). from_lsn carries a graceful
	// drop's drained-to LSN (the final quiesce position); empty for a forced drop.
	if err := c.store.InsertJournal(ctx, &JournalEntry{
		MigrationID:   m.ID,
		MigrationName: m.Name,
		Event:         JournalEventDrop,
		Phase:         m.Phase,
		Direction:     dir,
		FromLSN:       dropLSN,
	}); err != nil {
		c.logger.WarnContext(ctx, "append migration journal entry", "migration", m.ID, "event", string(JournalEventDrop), "error", err)
	}
	if err := c.deleteMigration(ctx, m, dir); err != nil {
		return nil, err
	}
	return c.project(ctx, m, nil), nil
}

// cancelledImportReason is the last error a cancelled import's catalog
// operation ends with.
const cancelledImportReason = "cancelled by DROP MIGRATION"

// deleteMigration removes m's row, after its replication in direction dir
// has been torn down. A migration with a catalog operation is an import: the
// row goes in one transaction with the end of the operation. An import that
// exports has switched to its target, and completes (the operation ends
// done); one that imports is cancelled (failed, and the source stays the
// home). If the pooler fails between the teardown and this, the row
// remains, and dropping the migration again finishes the job: the teardown is
// idempotent, and so is ending an operation that has already ended so.
func (c *Coordinator) deleteMigration(ctx context.Context, m *Migration, dir Direction) error {
	if m.OperationID == "" {
		return c.store.Delete(ctx, m.ID)
	}
	if c.catalog == nil {
		return fmt.Errorf("migration %d has a catalog operation, and this pooler does not serve the catalog", m.ID)
	}
	write := func(ctx context.Context, tx executor.InternalTx) error { return c.store.DeleteIn(ctx, tx, m.ID) }
	if dir == DirectionExport {
		return c.catalog.CompleteImport(ctx, m.OperationID, write)
	}
	return c.catalog.CancelImport(ctx, m.OperationID, cancelledImportReason, write)
}

// maxNamedImportTables caps the tables an import refusal names in each list.
const maxNamedImportTables = 20

// noImportTables is the error for a migration from a foreign tablegroup that
// has no tables.
func noImportTables(source string) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		fmt.Sprintf("foreign tablegroup %q has no tables", source), "")
	diag.Hint = fmt.Sprintf("ALTER FOREIGN TABLEGROUP %s ADD TABLES IN SCHEMA registers them.", source)
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// staleImportTables is the error for a migration from a foreign tablegroup
// whose tables are no longer the tables its selectors resolve to: missing are
// tables the external database has that are not the tablegroup's, extra the
// tablegroup's tables it no longer has. The hint registers them again from
// the same schemas.
func staleImportTables(source string, selectors []TableSelector, missing, extra []string) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		fmt.Sprintf("the tables of foreign tablegroup %q no longer match its external database", source), "")
	diag.Detail = staleTablesDetail("Not in the tablegroup", missing, extra)
	diag.Hint = registerAgain(source, selectors) + ", registers its current tables."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// staleMigrationTables is the error for the first PHASE IMPORT of m when its
// tables are no longer the tables the selectors of its source resolve to:
// missing are tables the external database has that m does not, extra m's
// tables it no longer has. A migration's tables are fixed when it is created,
// so the hint cancels it, registers the tables again and creates it again.
func staleMigrationTables(m *Migration, selectors []TableSelector, missing, extra []string) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		fmt.Sprintf("the tables of migration %q no longer match the external database of foreign tablegroup %q",
			m.displayName(), m.SourceTableGroup), "")
	diag.Detail = staleTablesDetail("Not in the migration", missing, extra)
	diag.Hint = recreateMigrationHint(m, selectors)
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// recreateMigrationHint is the hint of a refused setup of m whose tables no
// longer match: cancel it, register the source's tables again from
// selectors, and create it again.
func recreateMigrationHint(m *Migration, selectors []TableSelector) string {
	drop := "DROP MIGRATION ... FORCE"
	if m.Name != "" {
		drop = "DROP MIGRATION " + ast.QuoteIdentifier(m.Name) + " FORCE"
	}
	return fmt.Sprintf("A migration's tables are fixed when it is created. %s cancels it; then %s registers the current tables, and CREATE MIGRATION creates it again.",
		drop, registerAgain(m.SourceTableGroup, selectors))
}

// staleTablesDetail names the tables missing, under notIn, and extra.
func staleTablesDetail(notIn string, missing, extra []string) string {
	var detail []string
	if len(missing) > 0 {
		detail = append(detail, notIn+": "+namedTables(missing)+".")
	}
	if len(extra) > 0 {
		detail = append(detail, "No longer in the external database: "+namedTables(extra)+".")
	}
	return strings.Join(detail, " ")
}

// registerAgain is the statements that register the current tables of the
// foreign tablegroup source again, from the schemas of selectors.
func registerAgain(source string, selectors []TableSelector) string {
	schemas := make([]string, 0, len(selectors))
	for _, s := range selectors {
		if s.Kind == SelectorSchema {
			schemas = append(schemas, ast.QuoteIdentifier(s.Schema))
		}
	}
	return fmt.Sprintf("ALTER FOREIGN TABLEGROUP %[1]s DROP ALL TABLES, then ALTER FOREIGN TABLEGROUP %[1]s ADD TABLES IN SCHEMA %[2]s",
		source, strings.Join(schemas, ", "))
}

// checkMigrationTables refuses the setup of m unless its tables are still
// the members of its source in the catalog, and every table the selectors of
// the source resolve to on the source srcConn, each one the connection's role
// owns and none unlogged: the checks CREATE MIGRATION ran. The tables stay
// members of the source until the cutover, and ALTER FOREIGN TABLEGROUP is
// refused while the import exists, so the members change only if the catalog
// was changed some other way. The schema copy dumps the schemas whole, so a
// table created on the source since would be copied empty, and one dropped
// since cannot be published.
func (c *Coordinator) checkMigrationTables(ctx context.Context, m *Migration, srcConn *backingconn.Conn) error {
	if c.catalog == nil {
		return errors.New("migrations are not available on this pooler: it does not serve the catalog")
	}
	source, err := c.catalog.ResolveImportSource(ctx, m.SourceTableGroup)
	if err != nil {
		return err
	}
	if missing, extra := diffTableNames(source.Tables, m.Tables); len(missing) > 0 || len(extra) > 0 {
		return changedMigrationTables(m, source.Selectors, missing, extra)
	}
	diff, err := c.diffSourceTables(ctx, srcConn, source.Selectors, m.Tables)
	if err != nil {
		return err
	}
	if len(diff.Missing) > 0 || len(diff.Extra) > 0 {
		return staleMigrationTables(m, source.Selectors, diff.Missing, diff.Extra)
	}
	return checkImportTables(m.SourceTableGroup, diff)
}

// diffTableNames compares members, a foreign tablegroup's tables, with tables,
// a migration's: missing are the members the migration lacks, extra the
// migration's tables that are not members. Both are sorted and unique.
func diffTableNames(members, tables []string) (missing, extra []string) {
	inTables := make(map[string]bool, len(tables))
	for _, t := range tables {
		inTables[t] = true
	}
	inMembers := make(map[string]bool, len(members))
	for _, m := range members {
		inMembers[m] = true
		if !inTables[m] {
			missing = append(missing, m)
		}
	}
	for _, t := range tables {
		if !inMembers[t] {
			extra = append(extra, t)
		}
	}
	slices.Sort(missing)
	slices.Sort(extra)
	return slices.Compact(missing), slices.Compact(extra)
}

// changedMigrationTables is the refusal of the setup of m when the members of
// its source are no longer its tables: missing are the members it lacks,
// extra its tables that are no longer members.
func changedMigrationTables(m *Migration, selectors []TableSelector, missing, extra []string) error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		fmt.Sprintf("the tables of foreign tablegroup %q changed since migration %q was created",
			m.SourceTableGroup, m.displayName()), "")
	var detail []string
	if len(missing) > 0 {
		detail = append(detail, "Not in the migration: "+namedTables(missing)+".")
	}
	if len(extra) > 0 {
		detail = append(detail, "No longer in the tablegroup: "+namedTables(extra)+".")
	}
	diag.Detail = strings.Join(detail, " ")
	diag.Hint = recreateMigrationHint(m, selectors)
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// namedTables lists tables, at most maxNamedImportTables of them.
func namedTables(tables []string) string {
	named := strings.Join(tables[:min(len(tables), maxNamedImportTables)], ", ")
	if more := len(tables) - maxNamedImportTables; more > 0 {
		named += fmt.Sprintf(", and %d more", more)
	}
	return named
}

// unsupportedMigration is the error for a migration shape this release does
// not support, with the SQLSTATE a SQL client sees.
func unsupportedMigration(message string) error {
	return mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSFeatureNotSupported, message, ""),
		mtrpcpb.Code_UNIMPLEMENTED)
}

// waitStreamingLocked polls until the migration reaches a caught-up streaming
// state (IMPORTING/EXPORTING) or ctx ends. Caller holds c.mu.
func (c *Coordinator) waitStreamingLocked(ctx context.Context, m *Migration) error {
	ticker := time.NewTicker(slotPollInterval)
	defer ticker.Stop()
	for {
		if err := c.reconcileLocked(ctx, m); err != nil {
			return err
		}
		if isStreaming(m.Phase) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out waiting for migration %d to catch up (phase %s): %w", m.ID, m.Phase, ctx.Err())
		case <-ticker.C:
		}
	}
}

// drainCurrent quiesces the current publisher, captures its LSN, and waits until
// the subscriber has consumed past it (lag zero). Returns the captured LSN. dir is
// the active direction, passed in because a drop may have already moved the phase
// to PhaseCompleting (which carries no direction).
//
// hard selects a HARD quiesce of the IMPORT publisher: it revokes PUBLIC's
// CONNECT and the opt-in quiesce roles', terminates every remaining client
// backend, then captures the LSN, so nothing can commit past the barrier. Only
// the named-role fencing is opt-in; the PUBLIC revoke and the termination are
// part of the barrier and apply to every ACTIVATE cutover, whether or not
// QuiesceRoles is set. It is set only for the ACTIVATE
// cutover, since the source is about to become a subscriber. The barrier is
// best effort: unnamed roles that can still connect, superusers, the migrator's
// own role and non-client writers are not blocked (see the migrator design doc).
// A graceful drop
// passes hard=false and only sets read-only, since the source stays the
// application's primary. hard has no effect in the EXPORT branch.
//
// DefaultDrainWaitTimeout bounds the drain regardless of the caller's own
// deadline (context.WithTimeout only ever shortens one): a drain that never
// catches up — e.g. the slot it is waiting on was lost in a failover — must not
// hold c.mu past this ceiling, since c.mu also guards quick reads like
// GetMigration/ListMigrations that would otherwise starve for as long as the
// drain runs. A var, not a const, so tests can shorten it rather than actually
// waiting out the default.
var DefaultDrainWaitTimeout = 30 * time.Second

func (c *Coordinator) drainCurrent(ctx context.Context, m *Migration, dir Direction, hard bool) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultDrainWaitTimeout)
	defer cancel()
	if dir == DirectionImport {
		src, err := c.openSource(ctx, m)
		if err != nil {
			return "", err
		}
		defer src.close()
		// fenced is set once a revoke may have reached the source. A failure from
		// then on would leave the application locked out of a source whose cutover
		// never completed, so abort un-fences it before returning the error.
		fenced := false
		abort := func(err error) (string, error) {
			if fenced {
				c.unfenceFailedQuiesce(ctx, m)
			}
			return "", err
		}
		if hard {
			// Capture and persist the pre-revoke state only once. A crash-resumed
			// switch re-enters here after the revoke already ran, when the live state
			// is the already-revoked one and would overwrite the correct record.
			// RevokeConnect below is idempotent, so it still runs on every pass.
			if !m.QuiesceApplied {
				if err := c.captureQuiesceState(ctx, m, src); err != nil {
					return "", err
				}
			}
			// Fence PUBLIC and the named app roles first, while this session is still
			// writable: REVOKE is a catalog write and would be rejected once
			// SetReadOnly flips the session read-only. Revoking before read-only also
			// means a client the next step terminates cannot reconnect and slip a
			// write in. A resumed switch opens a fresh connection after the earlier pass
			// already set the cluster-wide read-only default, so this session needs its
			// own writable override for the REVOKE; SetReadOnly below restores it.
			if err := src.setSessionReadOnly(false); err != nil {
				return "", err
			}
			fenced = true
			if err := src.RevokeConnect(m.QuiesceRoles); err != nil {
				return abort(err)
			}
		}
		if err := src.SetReadOnly(true); err != nil {
			return abort(err)
		}
		if hard {
			// Cut every remaining live client backend before capturing the LSN, so the
			// barrier point is airtight and nothing in flight can still commit.
			if err := src.TerminateClientBackends(); err != nil {
				return abort(err)
			}
		}
		lsn, err := src.BarrierLSN()
		if err != nil {
			return abort(err)
		}
		if err := src.WaitSlotConfirmed(m.SubscriptionName(), lsn); err != nil {
			return abort(err)
		}
		c.logBarrierCaptured(ctx, m, src, lsn, hard)
		c.logBarrierConfirmed(ctx, m, src, lsn)
		return lsn, nil
	}
	// EXPORT: the target is the publisher. Its GUC is not flipped (it would
	// interfere with the pooler); the operator stops application writes.
	//
	// On a DEACTIVATE (EXPORT->IMPORT) this barrier runs AFTER the import's
	// fence has closed the target to application work. It waits for the reverse
	// subscription — whose walsender streams the target's WAL to the source over
	// the gateway replication tunnel — to confirm past the captured LSN, so the
	// source has consumed every target write before the reverse link is torn down
	// and the target re-imports with copy_data=false. That requires the reverse
	// tunnel to survive the fence's drain: the pooler exempts logical-replication
	// streaming tunnels from the drain force-close and counter, because a
	// read-only walsender cannot diverge the subscriber. Without that exemption
	// the drain severed the tunnel and this poll blocked forever.
	lsn, err := c.target.CurrentLSN(ctx)
	if err != nil {
		return "", err
	}
	if err := c.target.WaitSlotConfirmed(ctx, m.SubscriptionName(), lsn); err != nil {
		return "", err
	}
	return lsn, nil
}

// logBarrierCaptured records the source's WAL positions next to the barrier LSN.
// It runs after the slot confirmed the barrier so a slow diagnostic cannot delay
// the required wait, and a failed read is logged, never returned: this is
// diagnostics for a cutover that must not fail because of it.
func (c *Coordinator) logBarrierCaptured(ctx context.Context, m *Migration, src migrationSource, barrierLSN string, hard bool) {
	pos, err := src.WALPositions()
	if err != nil {
		c.logger.WarnContext(ctx, "migration barrier captured; WAL positions unavailable", "id", m.ID, "barrier_lsn", barrierLSN, "hard", hard, "error", err)
		return
	}
	c.logger.InfoContext(ctx, "migration barrier captured",
		"id", m.ID, "barrier_lsn", barrierLSN, "hard", hard,
		"wal_write_lsn", pos.Write, "wal_insert_lsn", pos.Insert, "wal_flush_lsn", pos.Flush)
}

// logBarrierConfirmed records how far the migration slot and its walsender are
// once the barrier is reported confirmed.
func (c *Coordinator) logBarrierConfirmed(ctx context.Context, m *Migration, src migrationSource, barrierLSN string) {
	p, err := src.SlotProgress(m.SubscriptionName())
	if err != nil {
		c.logger.WarnContext(ctx, "migration barrier confirmed; slot progress unavailable", "id", m.ID, "barrier_lsn", barrierLSN, "error", err)
		return
	}
	c.logger.InfoContext(ctx, "migration barrier confirmed",
		"id", m.ID, "barrier_lsn", barrierLSN,
		"confirmed_flush_lsn", p.ConfirmedFlushLSN, "restart_lsn", p.RestartLSN,
		"walsender_flush_lsn", p.WalsenderFlushLSN, "walsender_replay_lsn", p.WalsenderReplay,
		"slot_active", p.Active)
}

// logApplyProgressBeforeDrop records the target apply worker's position just
// before the forward subscription is dropped, so it can be compared with the
// last commit the source made. The barrier is a logical message that pgoutput
// does not send, so origin_remote_lsn tracks the last applied commit and can
// legitimately stay below the barrier LSN; it is not a cutover failure by itself.
// The query is capped at diagnosticTimeout so it cannot hold up the drop.
func (c *Coordinator) logApplyProgressBeforeDrop(ctx context.Context, m *Migration) {
	ctx, cancel := context.WithTimeout(ctx, diagnosticTimeout)
	defer cancel()
	p, err := c.target.ApplyProgress(ctx, m.SubscriptionName())
	if err != nil {
		c.logger.WarnContext(ctx, "forward subscription apply progress unavailable before drop", "id", m.ID, "error", err)
		return
	}
	c.logger.InfoContext(ctx, "dropping forward subscription",
		"id", m.ID, "origin_remote_lsn", p.OriginRemoteLSN, "origin_local_lsn", p.OriginLocalLSN,
		"received_lsn", p.ReceivedLSN, "latest_end_lsn", p.LatestEndLSN)
}

// captureQuiesceState re-validates the quiesce roles, records the source's
// pre-revoke CONNECT state on m, and persists it before the revoke changes
// anything live. Called once per migration (guarded by QuiesceApplied).
func (c *Coordinator) captureQuiesceState(ctx context.Context, m *Migration, src migrationSource) error {
	// The roles were validated at create time, but may since have been dropped,
	// renamed, or made superusers (which REVOKE CONNECT and CONNECTION LIMIT
	// cannot fence). Fail now, before anything is revoked, instead of mid-cutover
	// with the source partially fenced.
	if err := src.checkQuiesceRoles(m.QuiesceRoles); err != nil {
		return err
	}
	// Record whether PUBLIC currently has CONNECT, before revoking it, so the
	// later restore does not re-grant it to an operator who had already locked
	// PUBLIC out. RevokeConnect always revokes PUBLIC's CONNECT, since read-only
	// alone cannot stop a reconnecting client from issuing BEGIN READ WRITE, so
	// this is captured regardless of QuiesceRoles.
	hasPublic, err := src.PublicHasConnect()
	if err != nil {
		return err
	}
	m.PublicHadConnect = hasPublic
	if len(m.QuiesceRoles) > 0 {
		// Same idea, per role: RevokeConnect also caps each quiesce role's
		// CONNECTION LIMIT to 0, closing the inheritance gap plain REVOKE CONNECT
		// cannot. Record each role's current limit so the restore sets it back
		// instead of discarding an operator-set custom limit.
		limits, err := src.RoleConnLimits(m.QuiesceRoles)
		if err != nil {
			return err
		}
		m.QuiesceRoleConnLimits = limits
		// Record whether each quiesce role held its own direct CONNECT grant, since
		// a role may only have been reachable via PUBLIC's grant. The restore only
		// re-grants roles this map marks true.
		hadConnect, err := src.RolesHadConnect(m.QuiesceRoles)
		if err != nil {
			return err
		}
		m.QuiesceRolesHadConnect = hadConnect
	}
	// QuiesceApplied marks that this migration's hard quiesce ran, so
	// teardown/rollback must attempt a GrantConnect restore. QuiesceRoleConnLimits
	// alone cannot prove this, since it stays empty when QuiesceRoles is empty
	// even though PUBLIC was still revoked.
	m.QuiesceApplied = true
	// Persist before the revoke: a crash between the two must not lose the record
	// of what to restore.
	return c.store.Update(ctx, m)
}

// restoreSourceConnect undoes the hard quiesce's CONNECT revoke. Failure is
// non-fatal to the caller (the switch or drop it belongs to has already done
// its real work), so it is logged and appended to the migration journal, which
// outlives the migration row, leaving a durable record that some role may still
// be fenced and need a manual GRANT.
//
// A successful restore clears QuiesceApplied, so the next cutover captures a
// fresh snapshot and re-validates the roles instead of reusing this one, and a
// later teardown does not restore it again. The caller persists the cleared
// flag with the completed switch. Until then, and after a failed restore, the
// flag stays set, so a retry of the same cutover keeps its snapshot.
func (c *Coordinator) restoreSourceConnect(ctx context.Context, m *Migration, src migrationSource) {
	// Legacy EXPORT rows may have a default PublicHadConnect value without
	// ever having captured an ACL snapshot. Only restore a recorded quiesce.
	if !m.QuiesceApplied {
		return
	}
	err := src.GrantConnect(m.quiesceRolesToRestoreConnect(), m.PublicHadConnect, m.QuiesceRoleConnLimits)
	if err == nil {
		m.QuiesceApplied = false
		return
	}
	c.recordRestoreFailure(ctx, m, err)
}

// recordRestoreFailure logs a failed CONNECT restore and appends it to the
// migration journal.
func (c *Coordinator) recordRestoreFailure(ctx context.Context, m *Migration, err error) {
	c.logger.WarnContext(ctx, "restore source connect failed", "migration", m.ID, "error", err)
	c.journal(ctx, m, JournalEventQuiesceRestoreFailed, err.Error())
}

// unfenceFailedQuiesce puts the source back the way it was after a hard
// quiesce failed past the revoke (the barrier could not be reached, a write
// privilege was missing, the subscriber never caught up), so a failed ACTIVATE
// does not leave the application locked out until the migration is dropped.
// A failure is journaled and QuiesceApplied stays set, so the reconcile loop
// tries again while the migration imports, and so does the teardown of a
// forced drop.
func (c *Coordinator) unfenceFailedQuiesce(ctx context.Context, m *Migration) {
	if err := c.unquiesceSource(ctx, m); err != nil {
		c.recordRestoreFailure(ctx, m, err)
	}
}

// unquiesceSource undoes a hard quiesce of the source: it lifts the read-only
// default, and restores CONNECT and the connection limits. It tries both, and
// clears QuiesceApplied only once both are done; the caller persists it. It
// runs on a fresh connection and a detached context, since the quiesce's own
// context may be the thing that expired.
func (c *Coordinator) unquiesceSource(ctx context.Context, m *Migration) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	src, err := c.openSource(ctx, m)
	if err != nil {
		return fmt.Errorf("reconnect to the source to un-fence it: %w", err)
	}
	defer src.close()
	// The cluster-wide default may already be read-only, and the restore is a
	// catalog write, so this session needs its own writable override first.
	if err := src.setSessionReadOnly(false); err != nil {
		return err
	}
	var errs []error
	if err := src.GrantConnect(m.quiesceRolesToRestoreConnect(), m.PublicHadConnect, m.QuiesceRoleConnLimits); err != nil {
		errs = append(errs, err)
	}
	if err := src.SetReadOnly(false); err != nil {
		errs = append(errs, fmt.Errorf("lift the source's read-only default: %w", err))
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	m.QuiesceApplied = false
	return nil
}

// retryUnquiesceSource finishes undoing a hard quiesce for a migration that
// imports: its source serves, but the undo of a switch could not reach it, so
// it may still be read-only or refuse the application's logins.
func (c *Coordinator) retryUnquiesceSource(ctx context.Context, m *Migration) error {
	if err := c.unquiesceSource(ctx, m); err != nil {
		return fmt.Errorf("undo the quiesce of the source: %w", err)
	}
	if err := c.store.Update(ctx, m); err != nil {
		m.QuiesceApplied = true
		return err
	}
	c.logger.InfoContext(ctx, "source un-quiesced after a failed switch", "migration", m.ID)
	return nil
}

// drainAndAdvance runs the drain barrier and advances the surviving writer's
// sequences (the target in IMPORT, the source in EXPORT). dir is the active
// direction (see drainCurrent). It returns the drained-to (quiesce) LSN captured
// by the barrier, for the drop's journal entry.
func (c *Coordinator) drainAndAdvance(ctx context.Context, m *Migration, dir Direction) (string, error) {
	// A graceful drop leaves the current publisher in place as a standalone
	// database, so a soft, read-only quiesce is enough; no need to terminate or
	// fence its client backends.
	drainedLSN, err := c.drainCurrent(ctx, m, dir, false)
	if err != nil {
		return "", err
	}
	if dir == DirectionImport {
		return drainedLSN, c.target.AdvanceSequences(ctx, m.Tables, m.SequenceMargin)
	}
	src, err := c.openSource(ctx, m)
	if err != nil {
		return "", err
	}
	defer src.close()
	return drainedLSN, src.AdvanceSequences(m.Tables, m.SequenceMargin)
}

// Cutover readiness tuning. The activation cutover quiesces the source and drains
// the residual lag to zero under a read-only barrier; during that window the gateway
// buffers client queries (bounded by its failover buffer-window, default ~10s, and
// max-failover-duration, ~20s). The readiness gate below bounds how much residual
// there is when the barrier starts, so the drain plus the fixed flip/serving-on
// overhead fits inside that window and buffered queries are replayed, not refused.
const (
	// DefaultActivateMaxLagBytes is the readiness threshold used when the request
	// leaves max_lag_bytes at 0. Chosen well under MaxActivateMaxLagBytes so a caught-
	// up stream (lag ~0 in the IMPORTING steady state) proceeds immediately, while a
	// backlog under write load blocks until it drains.
	DefaultActivateMaxLagBytes uint64 = 8 << 20 // 8 MiB
	// MaxActivateMaxLagBytes is the recommended upper bound on the readiness
	// threshold. NOTE: it is advisory only and is NOT enforced (see the note on
	// ActivateOptions.resolve). Above roughly this much residual, at realistic apply
	// throughput the drain may not finish within the gateway buffer window and the
	// buffer could overflow, so operators should keep max_lag_bytes at or below it,
	// in step with the gateway's buffer-window / max-failover-duration.
	MaxActivateMaxLagBytes uint64 = 16 << 20 // 16 MiB
	// DefaultActivateWaitTimeout bounds the readiness wait when the request leaves
	// wait_timeout_seconds at 0.
	DefaultActivateWaitTimeout = 30 * time.Second
	// activateLagPollInterval is how often the readiness gate re-reads live lag.
	activateLagPollInterval = 500 * time.Millisecond
)

// ErrNotReady is returned by Activate when the migration cannot be cut over yet:
// the live replication lag did not fall to the requested threshold within the wait
// timeout. The migration is left untouched in the IMPORT direction (no cutover, no
// serving change), so the operator can retry (optionally with a larger threshold or
// timeout, or after write load subsides). The gRPC layer maps it to
// FAILED_PRECONDITION.
var ErrNotReady = errors.New("migration not ready to activate")

// ActivateOptions parameterizes the cutover readiness gate. The zero value uses the
// server defaults (DefaultActivateMaxLagBytes, DefaultActivateWaitTimeout).
type ActivateOptions struct {
	// MaxLagBytes is the readiness threshold: activation waits until the live
	// replication lag is at or below this before it quiesces the source and cuts
	// over. 0 uses DefaultActivateMaxLagBytes. MaxActivateMaxLagBytes is the
	// recommended upper bound; a larger value is not refused.
	MaxLagBytes uint64
	// WaitTimeout bounds the readiness wait. 0 uses DefaultActivateWaitTimeout.
	WaitTimeout time.Duration

	// CallerRole is the PostgreSQL role the gateway's SCRAM-authenticated
	// client is connected as, set only on the gateway SQL path (ALTER
	// MIGRATION ... PHASE). It gates an ownership check against the
	// migration's connection (see GetConnection's doc comment for that
	// model). Empty on the CLI/multiadmin path, which never touches the
	// gateway and has no SQL-authenticated identity to check; the check is
	// skipped in that case.
	CallerRole string
}

// resolve fills in the server defaults for any unset option.
//
// NOTE: the up-front "threshold too large" check is intentionally NOT enforced here.
// Whether a given max_lag_bytes is too large depends on the gateway's buffer window,
// which the coordinator cannot observe across services, and the CLI/multiadmin path
// never touches the gateway at all — so a hard refuse here would be guessing.
// MaxActivateMaxLagBytes remains as advisory guidance; choosing a threshold small
// enough that the drain fits the buffer window is the operator's responsibility.
// Revisit if the gateway buffer window becomes visible to the coordinator.
func (o ActivateOptions) resolve() (uint64, time.Duration) {
	lag := o.MaxLagBytes
	if lag == 0 {
		lag = DefaultActivateMaxLagBytes
	}
	wait := o.WaitTimeout
	if wait == 0 {
		wait = DefaultActivateWaitTimeout
	}
	return lag, wait
}

// waitForCutoverReadiness polls the live source-slot lag until it is at or below
// maxLag, or returns ErrNotReady once wait elapses. It runs before the source is
// quiesced, so it observes the real streaming backlog under concurrent write load.
func (c *Coordinator) waitForCutoverReadiness(ctx context.Context, m *Migration, maxLag uint64, wait time.Duration) error {
	src, err := c.openSource(ctx, m)
	if err != nil {
		return err
	}
	defer src.close()

	deadline := c.now().Add(wait)
	ticker := time.NewTicker(activateLagPollInterval)
	defer ticker.Stop()
	for {
		lag, _, present, err := src.ReplicationLag(m.SubscriptionName())
		if err != nil {
			return err
		}
		if present && lag <= maxLag {
			c.logger.InfoContext(ctx, "migration ready to activate", "id", m.ID, "lag_bytes", lag, "max_lag_bytes", maxLag)
			return nil
		}
		if !c.now().Before(deadline) {
			if !present {
				return fmt.Errorf("%w: replication slot %q not found on source after %s (nothing consumed yet)", ErrNotReady, m.SubscriptionName(), wait)
			}
			return fmt.Errorf("%w: replication lag %d bytes did not fall to %d within %s (source still under write load?)", ErrNotReady, lag, maxLag, wait)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// checkExportPreconditions fails fast, before any destructive drain/switch or
// readiness wait, on the EXPORT-direction preconditions: a target conninfo
// must be configured for the reverse subscription, the source must be able
// to create a subscription (PG<16 without superuser cannot), and before
// PostgreSQL 16 the fail-back apply role must be able to apply to the tables
// (see checkFailbackTableOwner). All are cheap, local checks, so this always
// runs before the potentially long readiness-gate wait in SetMigrationDirection
// — otherwise a misconfigured switch would only surface after wasting
// opts.WaitTimeout polling live lag, or worse, mid-switch after the current
// link has already been torn down.
func (c *Coordinator) checkExportPreconditions(ctx context.Context, m *Migration) error {
	if c.targetConnInfo == nil {
		return errors.New("EXPORT direction is not configured (no target conninfo for the reverse subscription)")
	}
	// Building the reverse-subscription conninfo enforces the EXPORT
	// preconditions (a gateway advertise host is configured, slot-based
	// replication is enabled).
	if _, err := c.targetConnInfo(m.TargetDatabase); err != nil {
		return err
	}
	src, err := c.openSource(ctx, m)
	if err != nil {
		return err
	}
	defer src.close()
	info, err := src.Info()
	if err != nil {
		return err
	}
	if !info.CanCreateSubscription {
		return fmt.Errorf("cannot switch to EXPORT: the source cannot create subscriptions (server_version_num %d) — needs superuser, or PostgreSQL 16+ with pg_create_subscription membership", info.ServerVersionNum)
	}
	if err := checkFailbackTableOwner(src, info, m.Tables); err != nil {
		return fmt.Errorf("cannot switch to EXPORT: %w", err)
	}
	return nil
}

// checkFailbackTableOwner refuses, before PostgreSQL 16, tables the reverse
// subscription cannot apply to (see FailbackTableOwner). Creating the reverse
// subscription checks this again, but by then a switch has quiesced the
// source and a reseed has dropped the old link, so callers check first.
func checkFailbackTableOwner(src migrationSource, info *SourceInfo, tables []string) error {
	if info.ServerVersionNum >= failbackApplyRoleBelowVersion {
		return nil
	}
	_, _, err := src.FailbackTableOwner(tables)
	return err
}

// checkReverseLinkCaughtUp blocks a switch back to IMPORT while the reverse
// link's initial copy is unfinished. The EXPORT drain barrier only waits for
// the slot to confirm past a captured LSN, which advances independently of the
// tablesync workers, so a confirmed slot alone would hand writes back to a
// source whose copy is incomplete.
func (c *Coordinator) checkReverseLinkCaughtUp(ctx context.Context, m *Migration) error {
	src, err := c.openSource(ctx, m)
	if err != nil {
		return err
	}
	defer src.close()
	status, err := src.SubscriptionStatus(m.SubscriptionName())
	if err != nil {
		return err
	}
	if !status.CaughtUp {
		return fmt.Errorf("%w: reverse export link's initial copy has not finished for migration %d", ErrNotReady, m.ID)
	}
	return nil
}

// SetMigrationDirection sets the migration's active direction declaratively.
// For a migration that has not yet started (still short of COPYING),
// target=IMPORT runs the initial setup pipeline (validate, schema copy,
// publication, subscription, catch-up) — there is no separate start action,
// since there is nothing yet to resume. Otherwise it performs the symmetric
// barrier + flip: drain the current publisher, advance the new writer's
// sequences, tear down the current link, and establish the reverse link
// (copy_data=false). Setting the current direction is a no-op; the switch
// requires a caught-up state (IMPORTING or EXPORTING).
//
// Switching to EXPORT additionally gates on replication readiness (opts):
// before quiescing the source, it waits until the live replication lag falls
// to opts.MaxLagBytes (bounded by opts.WaitTimeout), so the residual drain
// under the read-only barrier completes inside the gateway's failover-buffer
// window; if the lag does not converge in time it returns ErrNotReady and
// leaves the migration importing. opts is ignored for target=IMPORT.
func (c *Coordinator) SetMigrationDirection(ctx context.Context, ref Ref, target Direction, opts ActivateOptions) (*Projection, error) {
	if target != DirectionImport && target != DirectionExport {
		return nil, fmt.Errorf("invalid direction %q", target)
	}

	c.mu.Lock()
	m, err := c.store.GetByRef(ctx, ref)
	if err != nil {
		c.mu.Unlock()
		return nil, err
	}

	// callerRole gates the same ownership check as GetConnection (see its doc
	// comment), re-verified here (as DropMigration also does) because a
	// migration can be addressed by id/name alone, without naming (and so
	// without having to own) its connection.
	if err := c.checkConnectionOwnershipByID(ctx, m.ConnectionID, opts.CallerRole, ErrNotFound); err != nil {
		c.mu.Unlock()
		return nil, err
	}

	// A migration without a catalog operation came from the removed CREATE
	// MIGRATION ... CONNECTION form; only DROP MIGRATION ... FORCE removes it.
	if m.OperationID == "" && phaseRank(m.Phase) >= phaseRank(PhaseCopying) {
		c.mu.Unlock()
		return nil, unsupportedMigration(fmt.Sprintf(
			"migration %q was created with the removed CREATE MIGRATION ... CONNECTION form and cannot switch", m.displayName()))
	}

	// Not-yet-started IMPORT: subsumes the old StartMigration. A CREATED (or
	// otherwise pre-COPYING) migration's directionOf() is already IMPORT, so
	// without this check the no-op path below would short-circuit before ever
	// running setup. (The directionOf guard is a defensive sanity check: every
	// phase ranked below COPYING is, by construction, always IMPORT direction.)
	if target == DirectionImport && phaseRank(m.Phase) < phaseRank(PhaseCopying) {
		defer c.mu.Unlock()
		if directionOf(m.Phase) != DirectionImport {
			return nil, fmt.Errorf("start is only valid in IMPORT direction; migration %d is %s", m.ID, directionOf(m.Phase))
		}
		c.journal(ctx, m, JournalEventStart, "")
		if err := c.runSetup(ctx, m); err != nil {
			c.fail(ctx, m, err)
			return nil, err
		}
		if err := c.reconcileLocked(ctx, m); err != nil {
			return nil, err
		}
		status, _ := c.target.SubscriptionStatus(ctx, m.SubscriptionName())
		return c.project(ctx, m, status), nil
	}
	// A switch already recorded in the row (crash resume, or a duplicate call):
	// roll the same-target one forward idempotently; reject a conflicting one.
	// Checked here (still locked, before ever unlocking for the gate below) so a
	// conflicting/duplicate call fails fast rather than waiting out the gate first.
	if m.Phase == PhaseSwitchingToExport || m.Phase == PhaseSwitchingToImport {
		defer c.mu.Unlock()
		if switchTarget(m.Phase) != target {
			return nil, fmt.Errorf("a switch to %s is already in progress for migration %d", switchTarget(m.Phase), m.ID)
		}
		return c.applySwitch(ctx, m, target)
	}
	if directionOf(m.Phase) == target {
		defer c.mu.Unlock()
		status, _ := c.liveStatus(ctx, m)
		return c.project(ctx, m, status), nil // no-op
	}
	// EXPORT preconditions are cheap, local checks (config lookup, one source
	// query) — fail fast on them before ever spending opts.WaitTimeout polling
	// live lag below, rather than discovering a misconfiguration only after
	// the wait.
	if target == DirectionExport {
		if err := c.checkExportPreconditions(ctx, m); err != nil {
			c.mu.Unlock()
			return nil, err
		}
	}
	c.mu.Unlock() // re-taken below; released so the readiness wait (if any) doesn't hold it

	// Cutover readiness gate: block until the live lag falls to the readiness
	// threshold BEFORE quiescing the source, so the subsequent read-only drain
	// barrier (drainCurrent, inside applySwitch) has only a small residual to
	// flush and completes inside the gateway buffer window. Only relevant
	// switching IMPORT -> EXPORT from a live IMPORTING state; a resume of an
	// already-recorded switch skips the gate (the source is already read-only
	// past that point).
	if target == DirectionExport && m.Phase == PhaseImporting {
		maxLag, wait := opts.resolve()
		if err := c.waitForCutoverReadiness(ctx, m, maxLag, wait); err != nil {
			return nil, err
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	m, err = c.store.GetByRef(ctx, ref)
	if err != nil {
		return nil, err
	}
	// Re-verified for the same reason the phase is re-validated below: c.mu
	// was released, so ownership could have changed in the meantime.
	if err := c.checkConnectionOwnershipByID(ctx, m.ConnectionID, opts.CallerRole, ErrNotFound); err != nil {
		return nil, err
	}
	// Re-validate against the authoritative, freshly re-locked state: the gate
	// above ran unlocked, so another call (a concurrent duplicate, or a drop)
	// may have changed the migration while this one waited.
	if m.Phase == PhaseSwitchingToExport || m.Phase == PhaseSwitchingToImport {
		if switchTarget(m.Phase) != target {
			return nil, fmt.Errorf("a switch to %s is already in progress for migration %d", switchTarget(m.Phase), m.ID)
		}
		return c.applySwitch(ctx, m, target)
	}
	if directionOf(m.Phase) == target {
		status, _ := c.liveStatus(ctx, m)
		return c.project(ctx, m, status), nil // no-op
	}
	if target == DirectionExport {
		if err := c.checkExportPreconditions(ctx, m); err != nil {
			return nil, err
		}
	}

	if err := c.reconcileLocked(ctx, m); err != nil {
		return nil, err
	}
	if !isStreaming(m.Phase) {
		return nil, fmt.Errorf("migration %d must be caught up (IMPORTING/EXPORTING) to switch direction; current phase %s", m.ID, m.Phase)
	}
	if target == DirectionImport {
		if err := c.checkReverseLinkCaughtUp(ctx, m); err != nil {
			return nil, err
		}
		if err := c.checkSourceLoginVerifiers(ctx, m); err != nil {
			return nil, err
		}
	}

	// Commit the switch intent to the row before touching either database. A crash
	// after this point leaves a directional SWITCHING_TO_* phase that the resume
	// path (reconcileLocked) rolls forward — the row is the switch's write-ahead log.
	m.Phase = switchingPhase(target)
	if err := c.store.Update(ctx, m); err != nil {
		return nil, err
	}
	return c.applySwitch(ctx, m, target)
}

// The switch of an import between its source and its target has a point of
// no return: the drop of the subscription of the direction it leaves (the
// target's in a switch to EXPORT, the source's in a switch to IMPORT). Before
// it, the switch can be undone and the old direction keeps serving; after it,
// the switch can only be finished. Whether that subscription still exists is
// what tells the two apart, also after a crash: it is the marker, and on the
// target it is in the same WAL as the phase.
//
// Switching to EXPORT:
//
//  1. SetMigrationDirection records SWITCHING_TO_EXPORT;
//  2. the source is fenced, and its pooler drained (switchBarrier);
//  3. the source is quiesced hard and drained to a barrier LSN;
//  4. the target's sequences are advanced;
//  5. the forward subscription is dropped: the point of no return;
//  6. the target's publication and the reverse slot are created (switchTo);
//  7. one catalog write moves the tables to the default tablegroup, makes it
//     the home, lifts its fence and commits EXPORTING (SwitchImport);
//  8. the reverse subscription attaches on the source.
//
// Switching to IMPORT is the mirror: the target is fenced and drained, the
// reverse link drained, the source's sequences advanced, the reverse
// subscription dropped (the point of no return), the forward link created
// again, and one catalog write makes the source the home again.

// errSwitchInterrupted is the cause recorded for a switch the reconcile loop
// undoes: a pooler restart or failover stopped it before its point of no
// return.
var errSwitchInterrupted = errors.New("the switch was interrupted before its point of no return")

// The switch fences the side that serves, and the gateway buffers the
// statements the fence holds for its --buffer-window, 10s by default. The
// whole switch must end inside that window, so the fence is bounded well
// inside it: a transaction that outlasts the drain fails the fence, and the
// switch undoes itself, before a buffered statement fails. The rest of the
// window is left for the quiesce, the barrier and the catalog write.
const (
	// switchFenceDrainTimeout bounds each primary's drain of the work it
	// admitted before the fence.
	switchFenceDrainTimeout = 3 * time.Second
	// switchFenceTimeout bounds the whole fence: the drains, the acks, and
	// their retries. A fence that is not FENCED by then is lifted.
	switchFenceTimeout = 5 * time.Second
)

// switchUndoTimeout bounds undoing a switch, which runs on a context detached
// from the request: the request's deadline is often what failed the switch.
const switchUndoTimeout = 30 * time.Second

// importSide is the side of an import that serves direction dir: the source
// while importing, the target while exporting.
func importSide(dir Direction) ImportSide {
	if dir == DirectionExport {
		return ImportSideTarget
	}
	return ImportSideSource
}

// applySwitch performs, or resumes, the switch recorded by m.Phase toward
// target. While the subscription of the direction it leaves exists, it runs
// the barrier (switchBarrier), which ends with that subscription's drop, and
// undoes the switch if the barrier fails before the drop. Then it finishes
// the switch (finishSwitch), which only rolls forward. Caller holds c.mu;
// m.Phase is switchingPhase(target).
func (c *Coordinator) applySwitch(ctx context.Context, m *Migration, target Direction) (*Projection, error) {
	live, err := c.currentLinkLive(ctx, m)
	if err != nil {
		return nil, err
	}
	// drainedLSN is the barrier LSN on the old writer, for the handoff
	// journal entry; empty when a resumed switch had already passed the drop.
	var drainedLSN string
	if live {
		drainedLSN, err = c.switchBarrier(ctx, m, target)
		if err != nil {
			return nil, c.undoOrKeepSwitch(ctx, m, target, err)
		}
	}
	return c.finishSwitch(ctx, m, target, drainedLSN)
}

// resumeSwitch is the reconcile loop's handling of a switch it finds
// recorded: one that is still before its point of no return was interrupted
// and is undone; one past it is finished.
func (c *Coordinator) resumeSwitch(ctx context.Context, m *Migration, target Direction) error {
	live, err := c.currentLinkLive(ctx, m)
	if err != nil {
		return err
	}
	if live {
		return c.undoSwitch(ctx, m, target, errSwitchInterrupted)
	}
	_, err = c.finishSwitch(ctx, m, target, "")
	return err
}

// switchBarrier runs a switch toward target up to and including its point of
// no return. It fences the side that serves now, so that both sides are
// fenced, drains the current link to a barrier LSN, advances the sequences of
// the side about to serve, and drops the subscription of the direction it
// leaves. It returns the barrier LSN.
//
// The drop is the point of no return, so it must be one local transaction.
// A plain DROP SUBSCRIPTION is not: it drops the slot on the publisher before
// it commits, and that drop does not roll back, so a crash in between would
// leave the subscription with no slot behind it, which reads as "not passed"
// and would be undone onto a link that can no longer replicate. So the
// subscription is first disabled and detached from its slot, which stays on
// the publisher; the DROP then changes only the subscriber's catalog; and
// the old slot is dropped after the point of no return (switchTo,
// ensureReverseExportLink). Until the DROP commits, a reattach (undoSwitch)
// resumes the old link from its slot.
func (c *Coordinator) switchBarrier(ctx context.Context, m *Migration, target Direction) (string, error) {
	from := directionOf(m.Phase)
	// A switch retried after it stopped between the detach and the drop finds
	// the old link detached; it streams again for the barrier to confirm.
	if err := c.reattachCurrentLink(ctx, m); err != nil {
		return "", err
	}
	fenceCtx, cancel := context.WithTimeout(ctx, switchFenceTimeout)
	err := c.catalog.FenceImport(fenceCtx, m.OperationID, importSide(from), switchFenceDrainTimeout)
	cancel()
	if err != nil {
		return "", fmt.Errorf("fence the %s before the switch: %w", importSide(from), err)
	}
	if target == DirectionExport {
		// The source is about to become a subscriber, so it is quiesced hard:
		// the fence stops the writes that come through Multigres, the quiesce
		// those that reach the source directly.
		lsn, err := c.drainCurrent(ctx, m, DirectionImport, true)
		if err != nil {
			return "", err
		}
		if err := c.target.AdvanceSequences(ctx, m.Tables, m.SequenceMargin); err != nil {
			return "", err
		}
		c.logApplyProgressBeforeDrop(ctx, m)
		if err := c.target.DetachSubscription(ctx, m.SubscriptionName()); err != nil {
			return "", err
		}
		return lsn, c.target.DropSubscription(ctx, m.SubscriptionName())
	}
	lsn, err := c.drainCurrent(ctx, m, DirectionExport, false)
	if err != nil {
		return "", err
	}
	src, err := c.openSource(ctx, m)
	if err != nil {
		return "", err
	}
	defer src.close()
	if err := src.AdvanceSequences(m.Tables, m.SequenceMargin); err != nil {
		return "", err
	}
	// DropSubscription detaches the reverse subscription from its slot before
	// it drops it, so the drop never dials the target, which is fenced, and
	// changes only the source's catalog. switchTo drops the target's slot.
	return lsn, src.DropSubscription(m.SubscriptionName())
}

// reattachCurrentLink attaches the subscription of m's current direction to
// its slot again and enables it, if the switch detached it. The slot has the
// subscription's name. The subscriber is the target while importing, the
// source while exporting.
func (c *Coordinator) reattachCurrentLink(ctx context.Context, m *Migration) error {
	sub := m.SubscriptionName()
	if directionOf(m.Phase) == DirectionImport {
		return c.target.ReattachSubscription(ctx, sub, sub)
	}
	src, err := c.openSource(ctx, m)
	if err != nil {
		return err
	}
	defer src.close()
	return src.ReattachSubscription(sub, sub)
}

// undoOrKeepSwitch handles a barrier that failed with cause: if the
// subscription it was to drop still exists, the switch is undone; otherwise
// it passed its point of no return, and stays recorded for the reconcile loop
// to finish. It returns the error for the caller.
func (c *Coordinator) undoOrKeepSwitch(ctx context.Context, m *Migration, target Direction, cause error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), switchUndoTimeout)
	defer cancel()
	live, err := c.currentLinkLive(ctx, m)
	if err != nil {
		return fmt.Errorf("%w (the switch stays %s: could not read whether it passed its point of no return: %w)", cause, m.Phase, err)
	}
	if !live {
		return fmt.Errorf("%w (the switch passed its point of no return; it is finished in the background)", cause)
	}
	if err := c.undoSwitch(ctx, m, target, cause); err != nil {
		return fmt.Errorf("%w (undoing the switch failed, and is retried in the background: %w)", cause, err)
	}
	return fmt.Errorf("the switch of migration %q to %s was undone: %w", m.displayName(), target, cause)
}

// undoSwitch undoes a switch toward target that has not passed its point of
// no return: it reattaches the old link, lifts the fence the switch raised on
// the side that served, puts the source back the way it was before a hard quiesce, and records the
// old streaming phase. The side that served serves again. A failure leaves
// the switch recorded, and the reconcile loop undoes it again. A source that
// cannot be put back is the exception: a switch in progress cannot be
// dropped, so waiting for a source that is lost would leave the import stuck.
// The undo completes, and the reconcile loop retries the source on its own
// (retryUnquiesceSource).
func (c *Coordinator) undoSwitch(ctx context.Context, m *Migration, target Direction, cause error) error {
	from := directionOf(m.Phase)
	// The old link streams again from its slot, which the switch kept.
	if err := c.reattachCurrentLink(ctx, m); err != nil {
		return fmt.Errorf("reattach the %s link: %w", from, err)
	}
	// The source is made writable before its fence lifts, so the statements
	// the fence held do not meet a read-only source.
	if target == DirectionExport && m.QuiesceApplied {
		c.unfenceFailedQuiesce(ctx, m)
	}
	if err := c.catalog.UnfenceImport(ctx, m.OperationID, importSide(from)); err != nil {
		return fmt.Errorf("lift the %s's fence: %w", importSide(from), err)
	}
	switching := m.Phase
	m.Phase = streamingPhase(from)
	if err := c.store.Update(ctx, m); err != nil {
		m.Phase = switching
		return err
	}
	c.logger.WarnContext(ctx, "migration switch undone", "migration", m.ID, "target", string(target), "cause", cause)
	c.journal(ctx, m, JournalEventPhase, fmt.Sprintf("%s->%s (undone: %v)", switching, m.Phase, cause))
	return nil
}

// finishSwitch completes a switch toward target that has passed its point of
// no return: it builds the link of the new direction (switchTo), journals the
// handoff, and switches the home and commits the streaming phase in one
// catalog write. A failure leaves the switch recorded, and the reconcile loop
// finishes it. A switch to EXPORT then attaches the reverse subscription.
// drainedLSN is the barrier LSN, empty when the barrier ran before a restart.
func (c *Coordinator) finishSwitch(ctx context.Context, m *Migration, target Direction, drainedLSN string) (*Projection, error) {
	newWriterLSN, err := c.switchTo(ctx, m, target)
	if err != nil {
		return nil, err
	}
	// The handoff entry is appended before the commit, so a switch never
	// commits without one; a retry after a failed commit may append it again.
	handoffEvent := JournalEventActivate
	if target == DirectionImport {
		handoffEvent = JournalEventDeactivate
	}
	if err := c.store.InsertJournal(ctx, &JournalEntry{
		MigrationID:   m.ID,
		MigrationName: m.Name,
		Event:         handoffEvent,
		Phase:         streamingPhase(target),
		Direction:     target,
		FromLSN:       drainedLSN,
		ToLSN:         newWriterLSN,
	}); err != nil {
		return nil, fmt.Errorf("record migration %d handoff journal entry: %w", m.ID, err)
	}
	switching := m.Phase
	m.Phase = streamingPhase(target)
	if err := c.catalog.SwitchImport(ctx, m.OperationID, importSide(target), m.Tables,
		func(ctx context.Context, tx executor.InternalTx) error { return c.store.UpdateIn(ctx, tx, m) }); err != nil {
		m.Phase = switching
		return nil, fmt.Errorf("switch the home of migration %d to its %s: %w", m.ID, importSide(target), err)
	}
	// The reverse subscription attaches now that the target serves. A failure
	// does not fail the switch, which has committed: the reconcile loop keeps
	// ensuring the link.
	if target == DirectionExport {
		if err := c.retryReverseExportLink(ctx, m); err != nil {
			return nil, err
		}
	}
	status, _ := c.liveStatus(ctx, m)
	return c.project(ctx, m, status), nil
}

// Reverse-export retry bounds: the gateway starts serving only once the phase is
// EXPORTING and the monitor propagates that to the pooler's serving status, so
// the source's reverse subscription may see a brief "temporarily unavailable".
const (
	reverseExportRetryFor      = 90 * time.Second
	reverseExportRetryInterval = time.Second
)

// reverseLinkReseedMarker is the ReverseLinkError value ReseedReverseLink
// persists before recreating the slot. It is matched exactly rather than by
// non-emptiness: the field's other values mark a slot that never moved, which
// resumes without a copy.
const reverseLinkReseedMarker = "reseed in progress"

// The reasons markReverseLinkDegraded records. Named so they can be matched
// exactly; which one is stored says whether a subscription existed at the
// time.
const (
	reverseLinkSlotUnusableReason   = "reverse export slot is missing or unusable"
	reverseLinkSubWithBadSlotReason = "reverse export subscription exists but its slot is missing or unusable"
)

// retryReverseExportLink establishes the EXPORT reverse subscription, retrying
// the gateway's transient not-yet-serving signal for a bounded window. Any other
// error, a cancelled context, or the deadline returns immediately.
func (c *Coordinator) retryReverseExportLink(ctx context.Context, m *Migration) error {
	deadline := c.now().Add(reverseExportRetryFor)
	for {
		err := c.ensureReverseExportLink(ctx, m)
		if err == nil {
			return nil
		}
		if !isRetryableUnavailable(err) || ctx.Err() != nil || !c.now().Before(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(reverseExportRetryInterval):
		}
	}
}

// ensureReverseExportLink creates the EXPORT reverse subscription — this source
// subscribing back to the target through the gateway — if it is not already
// present, and detects (but does not repair) a degraded link if the slot it
// depends on has become unusable. Idempotent, so both applySwitch and
// reconcileLocked (crash recovery, when a migration is found already EXPORTING
// but the link is missing or degraded) call it. An attached subscription is
// not yet a healthy link, so it also re-checks the source's copy progress.
//
// The target-side slot is not catalog/WAL state like pg_subscription — a
// freshly-created failover slot is PostgreSQL-internally RS_TEMPORARY until it
// is actually persisted, and a target-primary failover landing before that
// drops it outright, even with --enable-slot-based-replication on. When that
// happens the subscription row survives (its apply worker just errors
// forever), so checking subscription existence alone — the only thing this
// function used to check — reports healthy on a permanently broken link.
//
// There is no safe way to repair a slot in place: a recreated slot starts
// streaming from "now", so resuming the existing subscription into it would
// silently skip everything in between. The only correctness-preserving
// recovery is to drop the stale subscription, recreate the slot, and
// resubscribe with copy_data=true for a fresh full copy — but that is a
// large, unbounded operation against the source (potentially a full copy of
// every migrated table), so it must never run as a side effect of a routine
// reconcile tick with no operator in the loop. This function only detects and
// records the condition; Coordinator.ReseedReverseLink performs the actual
// repair, as an explicit, operator-triggered action.
func (c *Coordinator) ensureReverseExportLink(ctx context.Context, m *Migration) error {
	conninfo, err := c.targetConnInfo(m.TargetDatabase)
	if err != nil {
		return err
	}
	src, err := c.openSource(ctx, m)
	if err != nil {
		return err
	}
	defer src.close()
	sub := m.SubscriptionName()
	c.dropImportSlot(ctx, m, src)

	subExists, err := src.SubscriptionExists(sub)
	if err != nil {
		return err
	}
	slotReady, err := c.target.SlotReady(ctx, sub)
	if err != nil {
		return err
	}

	if subExists && slotReady {
		c.checkReverseSubscriptionOwner(ctx, src, m, sub)
		return c.refreshReverseLinkMarker(ctx, src, m, sub)
	}

	if !slotReady {
		return c.markReverseLinkDegraded(ctx, m, subExists)
	}

	// Slot ready, subscription absent. Either the barrier already aligned both
	// sides at the slot's LSN and the subscription just resumes, or a reseed
	// moved the slot to a fresh position whose copy must be redone. Only the
	// reseed marker separates the two; a degraded-slot reason means the slot
	// never moved, and copying there would duplicate-key against the source.

	// Defensive, unreachable today: this reason is only recorded while the
	// subscription exists, and the code that drops it marks a reseed first. So
	// arriving here means a teardown recorded no intent, leaving copy_data
	// underivable — the lost subscription may have consumed from the slot.
	if m.ReverseLinkError == reverseLinkSubWithBadSlotReason {
		return fmt.Errorf("reverse export subscription %q disappeared with no reseed recorded (%q): refusing to resubscribe", sub, m.ReverseLinkError)
	}
	if err := unquiesceForReverseSubscription(src); err != nil {
		return err
	}
	return createReverseSubscription(src, m, conninfo, m.ReverseLinkError == reverseLinkReseedMarker)
}

// dropImportSlot drops the slot the import's subscription streamed from on
// the source, which the switch to EXPORT detached and left there. It runs
// whenever the reverse link is ensured, so a failure is logged and retried
// on the next reconcile tick: the slot holds WAL on the source.
func (c *Coordinator) dropImportSlot(ctx context.Context, m *Migration, src migrationSource) {
	err := src.setSessionReadOnly(false)
	if err == nil {
		err = src.DropReplicationSlot(m.SubscriptionName())
	}
	if err != nil {
		c.logger.WarnContext(ctx, "drop the import's slot on the source; retried on the next reconcile", "migration", m.ID, "error", err)
	}
}

// failbackApplyRoleBelowVersion is the server_version_num from which the
// reverse subscription no longer needs the fail-back apply role: PostgreSQL
// 16 applies each change as the table's owner rather than the subscription's.
const failbackApplyRoleBelowVersion = 160000

// createReverseSubscription creates the EXPORT reverse subscription on the
// source, attached to the pre-created slot of the same name. Before
// PostgreSQL 16, apply runs every change as the subscription's owner, which
// only a superuser can be when the subscription is created; so the
// subscription is handed to the fail-back apply role, which is not one (see
// EnsureFailbackApplyRole), unless superusers own all the tables. The DSN
// role keeps it then, as it does on PostgreSQL 16+.
func createReverseSubscription(src migrationSource, m *Migration, conninfo string, copyData bool) error {
	info, err := src.Info()
	if err != nil {
		return err
	}
	applyRole := ""
	if info.ServerVersionNum < failbackApplyRoleBelowVersion {
		_, superuser, err := src.FailbackTableOwner(m.Tables)
		if err != nil {
			return err
		}
		if !superuser {
			applyRole = m.FailbackApplyRoleName()
			if err := src.EnsureFailbackApplyRole(applyRole, m.Tables); err != nil {
				return err
			}
		}
	}
	sub := m.SubscriptionName()
	return src.CreateSubscription(sub, conninfo, m.PublicationName(), copyData, sub, applyRole)
}

// checkReverseSubscriptionOwner warns when a reverse subscription on a source
// older than PostgreSQL 16 applies changes as a superuser to tables that
// superusers do not all own. A subscription created before the fail-back
// apply role existed is owned by the superuser Multigres connects as; only a
// new subscription is handed to the apply role. Switching to IMPORT and back
// to EXPORT recreates it under the apply role without a copy, once the tables
// pass FailbackTableOwner. Each migration is checked once while this
// coordinator runs, and a failed read is left for the next tick. It never
// fails the caller: the link itself works. Caller holds c.mu.
func (c *Coordinator) checkReverseSubscriptionOwner(ctx context.Context, src migrationSource, m *Migration, sub string) {
	if _, done := c.reverseSubOwnerChecked[m.ID]; done {
		return
	}
	info, err := src.Info()
	if err != nil {
		return
	}
	if info.ServerVersionNum < failbackApplyRoleBelowVersion {
		owner, super, err := src.SubscriptionOwner(sub)
		if err != nil {
			return
		}
		if super {
			_, tablesSuper, err := src.FailbackTableOwner(m.Tables)
			var refused *failbackTablesRefusedError
			if err != nil && !errors.As(err, &refused) {
				return
			}
			if !tablesSuper {
				attrs := []any{"migration", m.ID, "subscription", sub, "owner", owner}
				if refused != nil {
					attrs = append(attrs, "tables_error", refused.Error())
				}
				c.logger.WarnContext(ctx, "reverse export subscription applies changes as a superuser; switch the migration to IMPORT and back to EXPORT to recreate it under the fail-back apply role", attrs...)
			}
		}
	}
	if c.reverseSubOwnerChecked == nil {
		c.reverseSubOwnerChecked = make(map[int64]struct{})
	}
	c.reverseSubOwnerChecked[m.ID] = struct{}{}
}

// markReverseLinkDegraded records that the EXPORT reverse link is unusable and
// returns an error, so callers (applySwitch, reconcileLocked) surface the
// failure instead of silently repairing it. Idempotent on the persisted state:
// it only writes and journals on the transition into degraded, so a periodic
// reconcile tick re-detecting the same condition does not spam the journal or
// re-persist the same row on every tick — it still returns an error every
// time, though, so the caller keeps logging until ReseedReverseLink repairs it.
func (c *Coordinator) markReverseLinkDegraded(ctx context.Context, m *Migration, subExists bool) error {
	// An in-flight reseed outranks any degradation reason. Its slot was
	// recreated at a fresh position and still owes a full copy, so recording
	// why the slot is unusable would lose that and let a later tick resume
	// without one. The error still goes back, so the caller keeps retrying.
	if m.ReverseLinkError == reverseLinkReseedMarker {
		return fmt.Errorf("%s: %s", reverseLinkSlotUnusableReason, reverseLinkReseedMarker)
	}
	reason := reverseLinkSlotUnusableReason
	if subExists {
		reason = reverseLinkSubWithBadSlotReason
	}
	if m.ReverseLinkError != reason {
		m.ReverseLinkError = reason
		if err := c.store.Update(ctx, m); err != nil {
			return fmt.Errorf("persist reverse link degraded state: %w", err)
		}
		c.journal(ctx, m, JournalEventReverseLinkDegraded, reason)
	}
	return fmt.Errorf("%s: reseed required (call ReseedReverseLink)", reason)
}

// ReseedReverseLink repairs a degraded EXPORT reverse link: the explicit,
// operator-triggered counterpart to ensureReverseExportLink's detection, which
// never repairs the link on its own. Drops the broken subscription (if any),
// recreates the slot fresh, and resubscribes with a full copy (copy_data=true)
// — there is no safe way to resume from a dropped slot, so a fresh full copy
// is the only correctness-preserving recovery.
//
// CREATE SUBSCRIPTION returning says nothing about the copy that follows it,
// which runs asynchronously and can still fail, so this does not clear the
// degraded marker. refreshReverseLinkMarker does, once the source confirms.
//
// Idempotent: if the link is already healthy by the time this runs (someone
// else already fixed it, or the detection was transient), it is a no-op
// beyond re-checking (and possibly clearing) the degraded marker.
//
// Exposed as an operator-only RPC through grpcmigrationservice, multiadmin,
// and the CLI (reseed-reverse-link), mirroring the other ref-addressed
// migration RPCs.
func (c *Coordinator) ReseedReverseLink(ctx context.Context, ref Ref) (*Projection, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, err := c.store.GetByRef(ctx, ref)
	if err != nil {
		return nil, err
	}
	if m.Phase != PhaseExporting {
		return nil, fmt.Errorf("reseed is only valid for an EXPORTING migration; migration %d is %s", m.ID, m.Phase)
	}

	conninfo, err := c.targetConnInfo(m.TargetDatabase)
	if err != nil {
		return nil, err
	}
	src, err := c.openSource(ctx, m)
	if err != nil {
		return nil, err
	}
	defer src.close()
	sub := m.SubscriptionName()

	subExists, err := src.SubscriptionExists(sub)
	if err != nil {
		return nil, err
	}
	slotReady, err := c.target.SlotReady(ctx, sub)
	if err != nil {
		return nil, err
	}

	if subExists && slotReady {
		return c.finalizeReverseLinkStatus(ctx, src, m, sub, false)
	}

	// Checked before anything is dropped: creating the new subscription would
	// refuse these tables only once the old link is gone.
	info, err := src.Info()
	if err != nil {
		return nil, err
	}
	if err := checkFailbackTableOwner(src, info, m.Tables); err != nil {
		return nil, fmt.Errorf("cannot reseed the reverse export link: %w", err)
	}

	// Persist the marker before mutating anything: from here on a ready slot
	// with no subscription means a fresh position needing a full copy, not the
	// barrier's alignment, and that must hold even if this RPC crashes or is
	// retried. It overwrites any existing reason, which would otherwise be
	// indistinguishable from a never-reseeded slot. Nothing has changed yet,
	// so failing here is safely retryable.
	if m.ReverseLinkError != reverseLinkReseedMarker {
		m.ReverseLinkError = reverseLinkReseedMarker
		if err := c.store.Update(ctx, m); err != nil {
			return nil, fmt.Errorf("persist reverse link reseed marker: %w", err)
		}
	}

	if subExists {
		// The subscription's apply worker depends on a slot that is now gone,
		// still temporary, or invalidated. Drop it so the reseed below starts
		// clean rather than racing a worker still trying (and failing) to attach.
		if err := src.DropSubscription(sub); err != nil {
			return nil, err
		}
	}
	// (Re)create the slot fresh. DropLogicalSlot no-ops if there is nothing to
	// drop (e.g. the slot never existed because a prior attempt failed between
	// creating it and the subscription ever attaching).
	if err := c.target.DropLogicalSlot(ctx, sub); err != nil {
		return nil, err
	}
	if err := c.target.CreateLogicalSlot(ctx, sub); err != nil {
		return nil, err
	}
	lsn, err := c.target.CurrentLSN(ctx)
	if err != nil {
		return nil, err
	}
	if err := c.target.AdvanceSlot(ctx, sub, lsn); err != nil {
		return nil, err
	}
	// copy_data=true: the old slot (and whatever position it held) is gone, so
	// resuming from it is not an option — a fresh full copy is the only
	// correctness-preserving choice.
	if err := unquiesceForReverseSubscription(src); err != nil {
		return nil, err
	}
	if err := createReverseSubscription(src, m, conninfo, true); err != nil {
		return nil, err
	}
	c.journal(ctx, m, JournalEventReseed, "operator-triggered reseed of the reverse export link")
	return c.finalizeReverseLinkStatus(ctx, src, m, sub, true)
}

// finalizeReverseLinkStatus re-checks copy readiness and builds the
// projection. Set repairJustCompleted when the destructive sequence has
// already committed and been journaled: the repair does not depend on this
// trailing check, so a transient failure is logged and left to a later tick
// rather than failing the RPC.
func (c *Coordinator) finalizeReverseLinkStatus(ctx context.Context, src migrationSource, m *Migration, sub string, repairJustCompleted bool) (*Projection, error) {
	if err := c.refreshReverseLinkMarker(ctx, src, m, sub); err != nil {
		if !repairJustCompleted {
			return nil, err
		}
		c.logger.WarnContext(ctx, "refresh reverse link marker after reseed", "migration", m.ID, "error", err)
	}
	status, _ := c.liveStatus(ctx, m)
	return c.project(ctx, m, status), nil
}

// refreshReverseLinkMarker clears the persisted degraded marker once the
// source reports every relation copied. Call only with the subscription and
// slot both confirmed present — neither of those says the initial copy has
// finished. A copy still running is left for a later call.
func (c *Coordinator) refreshReverseLinkMarker(ctx context.Context, src migrationSource, m *Migration, sub string) error {
	if m.ReverseLinkError == "" {
		return nil
	}
	status, err := src.SubscriptionStatus(sub)
	if err != nil {
		return err
	}
	if !status.CaughtUp {
		return nil
	}
	m.ReverseLinkError = ""
	if err := c.store.Update(ctx, m); err != nil {
		return fmt.Errorf("clear reverse link degraded state: %w", err)
	}
	return nil
}

// unquiesceForReverseSubscription lifts the cluster-wide read-only barrier
// switchTo left in place and terminates any client backend that reconnected
// in the window since — called immediately
// before CreateSubscription attaches the reverse subscription, the first
// point the source's own writes become safe (the target-side slot this
// attaches to already exists and is anchored at the correct LSN, so nothing
// written from here on is lost). PUBLIC's CONNECT stays revoked throughout,
// so a role holding only PUBLIC's grant cannot reconnect here. Terminating
// unconditionally instead closes the narrower case of a role with its own
// direct CONNECT grant that the operator did not list in QuiesceRoles: it
// could still reconnect the instant the barrier lifts and must be cut again
// before it can commit a write the reverse stream would never capture.
func unquiesceForReverseSubscription(src migrationSource) error {
	if err := src.SetReadOnly(false); err != nil {
		return err
	}
	return src.TerminateClientBackends()
}

// isRetryableUnavailable reports whether err is the gateway's transient
// not-yet-serving signal — SQLSTATE 57P03 (cannot_connect_now) or 08006
// (connection_failure) carrying "temporarily unavailable" — which clears once
// the target's serving status catches up to the EXPORTING phase.
func isRetryableUnavailable(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "temporarily unavailable") ||
		strings.Contains(s, "57P03") || strings.Contains(s, "08006")
}

// currentLinkLive reports whether the current-direction subscription still
// exists — i.e. the switch has not yet dropped it, so the drain barrier is still
// required. The current subscriber is the target while importing, the source
// while exporting.
func (c *Coordinator) currentLinkLive(ctx context.Context, m *Migration) (bool, error) {
	if directionOf(m.Phase) == DirectionImport {
		return c.target.SubscriptionExists(ctx, m.SubscriptionName())
	}
	src, err := c.openSource(ctx, m)
	if err != nil {
		return false, err
	}
	defer src.close()
	return src.SubscriptionExists(m.SubscriptionName())
}

// switchTo builds the link of the new direction once the switch toward
// target has dropped the subscription of the old one (switchBarrier). Every
// step is idempotent, so a switch resumed after a restart runs it again. It
// returns the start LSN on the side that becomes the writer (the handoff
// point, past the switch's own catalog WAL) for the handoff journal entry.
func (c *Coordinator) switchTo(ctx context.Context, m *Migration, target Direction) (string, error) {
	sub, pub := m.SubscriptionName(), m.PublicationName()

	if target == DirectionExport {
		// IMPORT -> EXPORT: the target becomes the publisher. From here the
		// switch needs only the target. The source's publication is dropped
		// best effort, under a session-local override of the source's
		// read-only default, which stays until the reverse subscription
		// attaches (ensureReverseExportLink); the teardown drops it again.
		c.dropSourcePublication(ctx, m)
		if exists, err := c.target.PublicationExists(ctx, pub); err != nil {
			return "", err
		} else if !exists {
			if err := c.target.CreatePublication(ctx, pub, m.Tables); err != nil {
				return "", err
			}
		}
		// Pre-create the reverse slot on the target now, while it is still
		// fenced, so it captures every write the target takes once the switch
		// opens it; then advance it to the current LSN, the handoff point, past
		// the switch's own catalog WAL. The reverse SUBSCRIPTION attaches to it
		// later (create_slot=false), once the target serves, so no write is lost
		// in between. Idempotent on resume: the target takes no application
		// write while fenced, so re-advancing only skips more switch WAL.
		if exists, err := c.target.SlotExists(ctx, sub); err != nil {
			return "", err
		} else if !exists {
			if err := c.target.CreateLogicalSlot(ctx, sub); err != nil {
				return "", err
			}
		}
		lsn, err := c.target.CurrentLSN(ctx)
		if err != nil {
			return "", err
		}
		if err := c.target.AdvanceSlot(ctx, sub, lsn); err != nil {
			return "", err
		}
		return lsn, nil
	}

	// EXPORT -> IMPORT: the source becomes the publisher again.
	srcConn, err := c.resolveSourceConn(ctx, m)
	if err != nil {
		return "", err
	}
	src, err := c.newSource(ctx, srcConn)
	if err != nil {
		return "", err
	}
	defer src.close()
	// The source is the new writer; its current LSN is the handoff point for
	// the journal entry (best effort).
	newWriterLSN, err := src.CurrentLSN()
	if err != nil {
		newWriterLSN = ""
	}
	// The fail-back apply role only existed to own the reverse subscription.
	// Failing to drop it must not hold up the switch; teardown tries again.
	if err := src.DropFailbackApplyRole(m.FailbackApplyRoleName()); err != nil {
		c.logger.WarnContext(ctx, "drop fail-back apply role", "migration", m.ID, "error", err)
	}
	if err := c.target.DropPublication(ctx, pub); err != nil {
		return "", err
	}
	// The reverse subscription attached with create_slot=false, so dropping it
	// does not drop the target's slot: drop it here, or it pins WAL.
	if err := c.target.DropLogicalSlot(ctx, sub); err != nil {
		return "", err
	}
	if exists, err := src.PublicationExists(pub); err != nil {
		return "", err
	} else if !exists {
		if err := src.CreatePublication(pub, m.Tables); err != nil {
			return "", err
		}
	}
	if exists, err := c.target.SubscriptionExists(ctx, sub); err != nil {
		return "", err
	} else if !exists {
		// The subscription creates its slot on the source under its own name.
		// A slot of that name with no subscription is a leftover: the switch
		// to EXPORT's, if its drop failed, or a CREATE SUBSCRIPTION's that
		// stopped before it committed.
		if err := src.DropReplicationSlot(sub); err != nil {
			return "", err
		}
		if err := c.target.CreateSubscription(ctx, sub, srcConn.LibpqString(), pub, false); err != nil {
			return "", err
		}
	}
	// Only now restore the CONNECT privilege the switch to EXPORT revoked: the
	// forward subscription and its slot exist, so a reconnecting client's
	// write is captured. Replication is already reconfigured, so a restore
	// failure is journaled rather than failing the switch.
	c.restoreSourceConnect(ctx, m, src)
	return newWriterLSN, nil
}

// dropSourcePublication drops the import's publication on the source, best
// effort: a failure is logged, and the teardown drops it again. The source
// may still be read-only from the hard quiesce, so the session overrides it.
func (c *Coordinator) dropSourcePublication(ctx context.Context, m *Migration) {
	src, err := c.openSource(ctx, m)
	if err == nil {
		defer src.close()
		if err = src.setSessionReadOnly(false); err == nil {
			err = src.DropPublication(m.PublicationName())
		}
	}
	if err != nil {
		c.logger.WarnContext(ctx, "drop the source's publication after the switch; the teardown drops it", "migration", m.ID, "error", err)
	}
}

// teardown drops the subscription and publication (and thus the slot) on both
// sides for the given direction. dir is passed in rather than derived from m.Phase
// because a drop tears down while the phase is PhaseCompleting, which carries no
// direction. Every drop is IF EXISTS / existence-checked, so teardown is idempotent
// and safe to re-run (the reconcile poller finishes an interrupted drop this way).
// Source-side failures are best-effort — the source may be unreachable during an
// abort — so they are logged, never returned.
//
// Teardown never drops, truncates or alters the source's tables: an import that
// ends leaves the source data in place, and removing it is the operator's call.
func (c *Coordinator) teardown(ctx context.Context, m *Migration, dir Direction) {
	logErr := func(step string, err error) {
		if err != nil {
			c.logger.WarnContext(ctx, "migration teardown step failed", "migration", m.ID, "step", step, "error", err)
		}
	}
	// The source may be unreachable during an abort; still tear down the target
	// side. Source-side drops run only if we could resolve a DSN and connect.
	var src migrationSource
	if srcConn, err := c.resolveSourceConn(ctx, m); err != nil {
		logErr("resolve source connection", err)
	} else if s, err := c.newSource(ctx, srcConn); err != nil {
		logErr("connect source", err)
	} else {
		src = s
		defer src.close()
	}
	if dir == DirectionImport {
		// IMPORT: subscription (apply) on the target, publication (capture) on the source.
		logErr("drop target subscription", c.target.DropSubscription(ctx, m.SubscriptionName()))
		if src != nil {
			// A graceful (non-force) drop drained the source with
			// default_transaction_read_only=on; reset it before the source-side
			// DROP PUBLICATION, which would otherwise be rejected under a read-only
			// transaction, orphaning the publication. Also leaves the abandoned old
			// source writable again (the migration is being torn down). No-op on a
			// force drop that never quiesced.
			logErr("un-quiesce source", src.SetReadOnly(false))
			// A hard quiesce can fail partway through, after REVOKE CONNECT already
			// succeeded but before a later step such as SetReadOnly fails and marks the
			// migration FAILED. Without this, the app roles and PUBLIC would stay
			// locked out, since the EXPORT-direction restore below only runs once
			// ACTIVATE fully succeeds. The helper only restores a recorded quiesce.
			c.restoreSourceConnect(ctx, m, src)
			logErr("drop source publication", src.DropPublication(m.PublicationName()))
			if m.CopyRecovery != nil {
				logErr("drop table recovery publication", src.DropPublication(copyRecoveryPublication(m)))
			}
			// Left behind if a switch back to IMPORT could not drop it.
			logErr("drop fail-back apply role", src.DropFailbackApplyRole(m.FailbackApplyRoleName()))
		}
		return
	}
	// EXPORT: subscription (apply) on the source, publication (capture) on the target.
	if src != nil {
		logErr("drop source subscription", src.DropSubscription(m.SubscriptionName()))
		logErr("drop fail-back apply role", src.DropFailbackApplyRole(m.FailbackApplyRoleName()))
		// The ACTIVATE cutover revoked CONNECT from the app roles; the migration is
		// being torn down, so restore their access to the now-standalone source.
		c.restoreSourceConnect(ctx, m, src)
		// The switch dropped the import's publication best effort, and the
		// reverse link the import's slot.
		logErr("drop source publication", src.DropPublication(m.PublicationName()))
		logErr("drop source import slot", src.DropReplicationSlot(m.SubscriptionName()))
	}
	logErr("drop target publication", c.target.DropPublication(ctx, m.PublicationName()))
	// The reverse slot was pre-created on the target (create_slot=false), so the
	// source-side subscription drop above does not remove it.
	logErr("drop target reverse slot", c.target.DropLogicalSlot(ctx, m.SubscriptionName()))
}

// ReconcileResult is the outcome of one reconcile attempt on one migration.
// Phase is the phase before the attempt, since reconciling can change it.
type ReconcileResult struct {
	Phase Phase
	Err   error
}

// Reconcile refreshes every in-flight migration: it advances COPYING to
// IMPORTING once the initial copy is caught up. It is the body run on the
// become-primary trigger and the periodic timer. It returns the outcome of
// each migration it attempted, successful ones included, and a separate error
// when the migrations could not be listed. A migration whose phase has no
// reconcile work, such as FAILED, is left out. It does not log: the caller
// decides what to report.
func (c *Coordinator) Reconcile(ctx context.Context) (map[int64]ReconcileResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	ms, err := c.store.List(ctx)
	if err != nil {
		return nil, err
	}
	results := make(map[int64]ReconcileResult, len(ms))
	for _, m := range ms {
		phase := m.Phase
		// Only this loop retries it, not reconcileStep, so that a source whose
		// roles cannot be restored does not stop the next switch.
		if phase == PhaseImporting && m.QuiesceApplied {
			results[m.ID] = ReconcileResult{Phase: phase, Err: c.retryUnquiesceSource(ctx, m)}
			continue
		}
		if attempted, err := c.reconcileStep(ctx, m); attempted {
			results[m.ID] = ReconcileResult{Phase: phase, Err: err}
		}
	}
	return results, nil
}

// reconcileLocked advances a single migration. Caller holds c.mu. It moves
// COPYING to IMPORTING once the initial copy is caught up, and rolls a switch
// that was interrupted by a crash/failover forward to completion — the
// directional SWITCHING_TO_* phase is the recorded intent (see the design doc's
// crash-safe-switch section).
func (c *Coordinator) reconcileLocked(ctx context.Context, m *Migration) error {
	_, err := c.reconcileStep(ctx, m)
	return err
}

// reconcileStep is reconcileLocked that also reports whether the phase has
// reconcile work, so a phase with none is not mistaken for a successful retry.
func (c *Coordinator) reconcileStep(ctx context.Context, m *Migration) (bool, error) {
	switch m.Phase {
	case PhaseCopying:
		if m.CopyRecovery != nil {
			return true, c.reconcileCopyRecovery(ctx, m)
		}
		status, err := c.target.SubscriptionStatus(ctx, m.SubscriptionName())
		if err != nil {
			return true, err
		}
		if !status.CaughtUp {
			return true, c.startCopyRecovery(ctx, m)
		}
		if status.CaughtUp {
			now := c.now()
			m.Phase = PhaseImporting
			m.StreamingSince = &now
			if err := c.store.Update(ctx, m); err != nil {
				return true, err
			}
			c.journal(ctx, m, JournalEventPhase, string(PhaseCopying)+"->"+string(PhaseImporting))
		}
		return true, nil
	case PhaseSwitchingToExport:
		return true, c.resumeSwitch(ctx, m, DirectionExport)
	case PhaseSwitchingToImport:
		return true, c.resumeSwitch(ctx, m, DirectionImport)
	case PhaseExporting:
		// Crash recovery: a migration committed to EXPORTING before its reverse
		// subscription was established (applySwitch commits EXPORTING, then creates
		// the link) re-establishes it here. Idempotent — a no-op once the link
		// exists. A degraded link (slot lost) is detected here on every tick, not
		// repaired: ensureReverseExportLink records it and returns an error, which
		// Reconcile reports and moves on from — the actual repair is
		// Coordinator.ReseedReverseLink, an explicit operator action.
		return true, c.ensureReverseExportLink(ctx, m)
	case PhaseCompleting:
		// Crash recovery: a drop committed COMPLETING but did not finish (the
		// primary restarted mid-teardown, or a drain failed after the phase was
		// persisted and the phase-restore did not land). Finish the teardown from
		// the persisted direction and remove the row.
		dir := m.effectiveDirection()
		c.teardown(ctx, m, dir)
		c.journal(ctx, m, JournalEventDrop, "")
		return true, c.deleteMigration(ctx, m, dir)
	}
	return false, nil
}

// liveStatus reads subscription status for phases where it is meaningful.
func (c *Coordinator) liveStatus(ctx context.Context, m *Migration) (*SubscriptionStatus, error) {
	if m.Phase != PhaseCopying && !isStreaming(m.Phase) {
		return nil, nil
	}
	st, err := c.target.SubscriptionStatus(ctx, m.SubscriptionName())
	if err != nil {
		return nil, err
	}
	// Attach live publisher-side lag (best-effort; a lag-probe failure must not fail
	// status). Source-side in IMPORT, target-side in EXPORT — the same slot the drain
	// barrier waits on.
	st.LagBytes, st.LagSeconds = c.liveLag(ctx, m)
	return st, nil
}

// liveLag returns the current replication lag (bytes, seconds) for the migration,
// measured on whichever side is currently the publisher: the external source in
// IMPORT, the local target in EXPORT. It is best-effort — any error (source
// unreachable, slot absent) yields (0, 0) rather than failing status. The IMPORT
// path opens a short-lived source connection, bounded so a slow source cannot stall
// a status read.
func (c *Coordinator) liveLag(ctx context.Context, m *Migration) (uint64, float64) {
	switch directionOf(m.Phase) {
	case DirectionImport:
		lagCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		src, err := c.openSource(lagCtx, m)
		if err != nil {
			return 0, 0
		}
		defer src.close()
		b, s, present, err := src.ReplicationLag(m.SubscriptionName())
		if err != nil || !present {
			return 0, 0
		}
		return b, s
	case DirectionExport:
		b, s, present, err := c.target.ReplicationLag(ctx, m.SubscriptionName())
		if err != nil || !present {
			return 0, 0
		}
		return b, s
	default:
		return 0, 0
	}
}

// setPhase persists a phase transition. Caller holds c.mu.
func (c *Coordinator) setPhase(ctx context.Context, m *Migration, phase Phase) error {
	m.Phase = phase
	return c.store.Update(ctx, m)
}

// advancePhase persists a phase transition (setPhase) and appends a PHASE journal
// entry recording "from->to". Caller holds c.mu. The journal append is
// best-effort (see journal); the phase change itself is the durable record.
func (c *Coordinator) advancePhase(ctx context.Context, m *Migration, phase Phase) error {
	from := m.Phase
	if err := c.setPhase(ctx, m, phase); err != nil {
		return err
	}
	c.journal(ctx, m, JournalEventPhase, string(from)+"->"+string(phase))
	return nil
}

// journal appends one entry to the migration journal, best-effort: a failed
// append is logged but never aborts the migration. The journal is an append-only
// audit log, not the crash-safe intent record — that is the migration row — so a
// lost audit entry must not fail an operation. The one exception is the switch
// handoff record, which applySwitch appends durably (fatal on error) so a switch
// is never committed without its handoff LSNs. Caller holds c.mu.
func (c *Coordinator) journal(ctx context.Context, m *Migration, event JournalEvent, detail string) {
	e := &JournalEntry{
		MigrationID:   m.ID,
		MigrationName: m.Name,
		Event:         event,
		Phase:         m.Phase,
		Direction:     m.effectiveDirection(),
		LastError:     m.LastError,
		Detail:        detail,
	}
	if err := c.store.InsertJournal(ctx, e); err != nil {
		c.logger.WarnContext(ctx, "append migration journal entry", "migration", m.ID, "event", string(event), "error", err)
	}
}

// fail records a terminal error on a migration (best-effort persist). Caller
// holds c.mu. err is most often itself a context deadline/cancellation (a stuck
// drain hitting DefaultDrainWaitTimeout), so persisting must run on a context
// detached from ctx — reusing ctx here would hit the already-expired deadline
// immediately (connpool fails fast on a dead context) and the FAILED phase and
// its journal entry would silently never land, exactly like DropMigration's
// failed-drain rollback a few hundred lines above.
func (c *Coordinator) fail(ctx context.Context, m *Migration, err error) {
	m.Phase = PhaseFailed
	m.LastError = err.Error()
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if uerr := c.store.Update(persistCtx, m); uerr != nil {
		c.logger.WarnContext(persistCtx, "persist failed phase", "migration", m.ID, "error", uerr)
	}
	c.journal(ctx, m, JournalEventFailed, "")
}

// phaseRank orders the linear IMPORT setup phases so the coordinator can resume
// from where it left off. Non-linear phases sort high so they never re-run setup.
func phaseRank(p Phase) int {
	switch p {
	case PhaseCreated:
		return 0
	case PhaseValidating:
		return 1
	case PhaseSchemaCopy:
		return 2
	case PhaseCreatePublication:
		return 3
	case PhaseCopying:
		return 4
	case PhaseImporting, PhaseExporting:
		return 5
	default:
		return 100
	}
}

// Projection is the operator-facing view of a migration: persisted intent plus
// live status. Source holds the redacted host[:port]/db summary of the
// migration's current connection, resolved live (not cached) each time, same
// as resolveSourceDSN.
type Projection struct {
	ID     int64
	Name   string
	Source string // redacted host[:port]/db of the current connection
	// ConnectionName is the name of the Connection this migration's source
	// resolves through (see Migration.ConnectionID). Exposed to the migrator
	// gRPC API as Migration.connection_name.
	ConnectionName string
	// SourceTableGroup and OperationID are the foreign tablegroup the
	// migration imports from and its catalog operation (see Migration).
	SourceTableGroup string
	OperationID      string
	Phase            Phase
	ActiveDirection  Direction
	TargetDatabase   string
	TargetShard      string
	TargetTableGroup string
	Tables           []string
	SequenceMargin   int64
	PublicationName  string
	SubscriptionName string
	TotalRelations   int64
	ReadyRelations   int64
	CaughtUp         bool
	ReceivedLSN      string
	LatestEndLSN     string
	// LagBytes / LagSeconds are the live replication lag on the current publisher
	// (source in IMPORT, target in EXPORT); 0 when not streaming or unavailable.
	LagBytes   uint64
	LagSeconds float64
	LastError  string
	// Notices are messages for the operator that do not refuse the call.
	// Only CreateMigration sets them (see otherSlotsNotice).
	Notices []string
	// ReverseLinkError is non-empty when the EXPORT reverse link is degraded
	// (see Migration.ReverseLinkError) — the migration is still EXPORTING and
	// serving, but its rollback path needs Coordinator.ReseedReverseLink.
	ReverseLinkError string
	CreatedAt        time.Time
	StreamingSince   *time.Time
}

// project builds the redacted projection, merging optional live status. It
// resolves the migration's current connection fresh (not cached) for Source/
// ConnectionName, same as resolveSourceConn — a connection lookup failure (e.g.
// a race with a concurrent drop, which the FK normally prevents) degrades
// those two fields to empty rather than failing the whole projection, since a
// status read should not fail outright over a display-only field.
func (c *Coordinator) project(ctx context.Context, m *Migration, status *SubscriptionStatus) *Projection {
	var source, connectionName string
	if conn, err := c.store.GetConnectionByRef(ctx, Ref{ID: m.ConnectionID}); err == nil && conn.Unreadable() == nil {
		source = redactConn(conn)
		connectionName = conn.Name
	}
	p := &Projection{
		ID:               m.ID,
		Name:             m.Name,
		Source:           source,
		ConnectionName:   connectionName,
		SourceTableGroup: m.SourceTableGroup,
		OperationID:      m.OperationID,
		Phase:            m.Phase,
		ActiveDirection:  directionOf(m.Phase),
		TargetDatabase:   m.TargetDatabase,
		TargetShard:      m.TargetShard,
		TargetTableGroup: m.TargetTableGroup,
		Tables:           m.Tables,
		SequenceMargin:   m.SequenceMargin,
		PublicationName:  m.PublicationName(),
		SubscriptionName: m.SubscriptionName(),
		LastError:        m.LastError,
		ReverseLinkError: m.ReverseLinkError,
		CreatedAt:        m.CreatedAt,
		StreamingSince:   m.StreamingSince,
	}
	if status != nil {
		p.TotalRelations = status.TotalRelations
		p.ReadyRelations = status.ReadyRelations
		p.CaughtUp = status.CaughtUp && m.CopyRecovery == nil
		p.ReceivedLSN = status.ReceivedLSN
		p.LatestEndLSN = status.LatestEndLSN
		p.LagBytes = status.LagBytes
		p.LagSeconds = status.LagSeconds
	}
	return p
}

// redactConn returns host:port/db of a connection, without user or password; empty for one that
// cannot be read, rather than risk leaking credentials.
func redactConn(stored *Connection) string {
	conn, err := stored.Conn()
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%s:%d/%s", conn.Host(), conn.Port(), conn.Database)
}
