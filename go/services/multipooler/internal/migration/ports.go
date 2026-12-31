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
	"time"

	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// The Coordinator collaborates with three side-effecting dependencies: the
// migration Store (state persistence), the target (local Postgres via the admin
// pool), and the source (the external old-database over the operator DSN). It
// holds them behind the interfaces below purely so unit tests can substitute
// in-memory/error-injecting fakes and drive the orchestration's error and
// crash-recovery branches without a live Postgres — the seams are internal
// wiring only, with no effect on the gRPC/RPC surface or any Coordinator
// method signature.

// migrationStore is the subset of *Store the Coordinator uses.
type migrationStore interface {
	EnsureSchemaForTenure(ctx context.Context) error
	Insert(ctx context.Context, m *Migration) error
	InsertIn(ctx context.Context, tx executor.InternalTx, m *Migration) error
	Update(ctx context.Context, m *Migration) error
	UpdateIn(ctx context.Context, tx executor.InternalTx, m *Migration) error
	Delete(ctx context.Context, id int64) error
	DeleteIn(ctx context.Context, tx executor.InternalTx, id int64) error
	GetByRef(ctx context.Context, ref Ref) (*Migration, error)
	List(ctx context.Context) ([]*Migration, error)
	InsertJournal(ctx context.Context, e *JournalEntry) error
	ListJournal(ctx context.Context, migrationID int64) ([]*JournalEntry, error)
	InsertConnection(ctx context.Context, c *Connection) error
	DeleteConnection(ctx context.Context, id int64) error
	GetConnectionByRef(ctx context.Context, ref Ref) (*Connection, error)
	ListConnections(ctx context.Context) ([]*Connection, error)
	Forget()
}

// migrationTarget is the subset of *target the Coordinator uses: the local
// (Multigres) Postgres side, driven through the admin pool.
type migrationTarget interface {
	ApplySchema(ctx context.Context, schemaSQL string) error
	DryRunSchema(ctx context.Context, schemaSQL string) error
	SchemaObjects(ctx context.Context, schemas []string) (map[string][]string, error)
	DropSchemas(ctx context.Context, schemas []string) error
	HasObject(ctx context.Context, typ string, names, args []string) (bool, error)
	MissingRolesAndExtensions(ctx context.Context, roles, extensions []string) (missingRoles, missingExtensions []string, err error)
	RoleRights(ctx context.Context, names []string) ([]RoleRights, error)
	RoleVerifiers(ctx context.Context, names []string) (map[string]string, error)
	CheckConnectionOwnership(ctx context.Context, callerRole, ownerRole string) error
	DeniedConnectionOwners(ctx context.Context, callerRole string, ownerRoles []string) (map[string]bool, error)
	CreatePublication(ctx context.Context, name string, tables []string) error
	DropPublication(ctx context.Context, name string) error
	CreateSubscription(ctx context.Context, name, conninfo, publication string, copyData bool) error
	DropSubscription(ctx context.Context, name string) error
	DetachSubscription(ctx context.Context, name string) error
	ReattachSubscription(ctx context.Context, name, slot string) error
	SubscriptionStatus(ctx context.Context, name string) (*SubscriptionStatus, error)
	CopySnapshot(ctx context.Context, name string) (*CopySnapshot, error)
	WithCopyLock(ctx context.Context, name string, fn func(*CopySnapshot) error) error
	SetSubscriptionPublications(ctx context.Context, name, publication string, recovery *CopyRecovery) error
	TruncateCopyTables(ctx context.Context, name string, recovery *CopyRecovery) error
	SubscriptionExists(ctx context.Context, name string) (bool, error)
	PublicationExists(ctx context.Context, name string) (bool, error)
	CurrentLSN(ctx context.Context) (string, error)
	SlotExists(ctx context.Context, name string) (bool, error)
	CreateLogicalSlot(ctx context.Context, name string) error
	AdvanceSlot(ctx context.Context, name, targetLSN string) error
	DropLogicalSlot(ctx context.Context, name string) error
	WaitSlotConfirmed(ctx context.Context, slot, targetLSN string) error
	SlotReady(ctx context.Context, name string) (bool, error)
	ApplyProgress(ctx context.Context, subscription string) (*ApplyProgress, error)
	ReplicationLag(ctx context.Context, slot string) (lagBytes uint64, lagSeconds float64, present bool, err error)
	AdvanceSequences(ctx context.Context, tables []string, margin int64) error
}

// migrationSource is the subset of *source the Coordinator uses: the external
// old-database side, reached over the operator-supplied DSN. Its methods carry the
// operation context implicitly (cached on the source at open time), matching the
// concrete *source.
type migrationSource interface {
	Validate(patterns []string) (info *SourceInfo, resolved []string, warnings []string, err error)
	Info() (*SourceInfo, error)
	DumpSchemas(schemas, create []string) (string, error)
	SchemasWithoutUsage(schemas []string) ([]string, error)
	SchemaDependencies(schemas []string) (roles, extensions []string, err error)
	OwnerRights(schemas []string) ([]RoleRights, error)
	LoginRoleVerifiers() ([]RoleVerifier, error)
	OtherReplicationSlots() ([]ReplicationSlot, error)
	ExtensionTablesWithRows(schemas []string) ([]string, error)
	OutsideReferences(schemas []string) ([]OutsideReference, error)
	CreatePublication(name string, tables []string) error
	DropPublication(name string) error
	CreateSubscription(name, conninfo, publication string, copyData bool, slotName, applyRole string) error
	DropSubscription(name string) error
	ReattachSubscription(name, slot string) error
	DropReplicationSlot(name string) error
	FailbackTableOwner(tables []string) (owner string, superuser bool, err error)
	EnsureFailbackApplyRole(role string, tables []string) error
	DropFailbackApplyRole(role string) error
	SubscriptionOwner(name string) (owner string, canActAsSuperuser bool, err error)
	SetReadOnly(ro bool) error
	setSessionReadOnly(ro bool) error
	TerminateClientBackends() error
	RevokeConnect(roles []string) error
	GrantConnect(roles []string, restorePublic bool, connLimits map[string]int32) error
	PublicHasConnect() (bool, error)
	RolesHadConnect(roles []string) (map[string]bool, error)
	RoleConnLimits(roles []string) (map[string]int32, error)
	checkQuiesceRoles(roles []string) error
	CurrentLSN() (string, error)
	BarrierLSN() (string, error)
	WALPositions() (*WALPositions, error)
	SlotProgress(slot string) (*SlotProgress, error)
	ReplicationLag(slot string) (lagBytes uint64, lagSeconds float64, present bool, err error)
	SubscriptionStatus(name string) (*SubscriptionStatus, error)
	SubscriptionExists(name string) (bool, error)
	PublicationExists(name string) (bool, error)
	ReadCopySlots(mainSlot string, names []string) (map[string]bool, error)
	EnsureCopyPublication(name string, expected []string) error
	ValidateCopyPublication(name string, expected []string) error
	WaitSlotConfirmed(slot, targetLSN string) error
	AdvanceSequences(tables []string, margin int64) error
	close()
}

// Compile-time assertions that the concrete production types satisfy the ports.
var (
	_ migrationStore  = (*Store)(nil)
	_ migrationTarget = (*target)(nil)
	_ migrationSource = (*source)(nil)
)

// ImportSide is one side of an import: its target, the default tablegroup,
// or its source, the foreign tablegroup it imports from.
type ImportSide int

const (
	// ImportSideTarget is the default tablegroup, which the import fills.
	ImportSideTarget ImportSide = iota
	// ImportSideSource is the foreign tablegroup the import reads from.
	ImportSideSource
)

func (s ImportSide) String() string {
	if s == ImportSideSource {
		return "source"
	}
	return "target"
}

// ImportSource is a foreign tablegroup an import reads from, as the catalog
// has it.
type ImportSource struct {
	// ConnectionName is the connection that serves the tablegroup.
	ConnectionName string
	// Tables are the tablegroup's tables, "schema.table", sorted: what ALTER
	// FOREIGN TABLEGROUP ... ADD TABLES IN SCHEMA registered.
	Tables []string
	// Selectors are what that ADD was asked for, which Tables resolved from,
	// in the order ADD stored them.
	Selectors []TableSelector
}

// ImportCatalog is the catalog side of an import, which the manager serves on
// the catalog primary. A migration from a foreign tablegroup is an import: its
// catalog operation is created with its migration row, and cancelled with the
// row's removal, each in one transaction. CreateImport and CancelImport
// run write, the migration row's own change, inside their catalog write, so
// the row and the catalog commit or roll back together. That is possible
// because an import's target is the default tablegroup, whose primary is the
// catalog primary: both live in one database.
type ImportCatalog interface {
	// ResolveImportSource returns the connection that serves the foreign
	// tablegroup source and its tables, refusing a tablegroup an import cannot
	// read from.
	ResolveImportSource(ctx context.Context, source string) (ImportSource, error)
	// CreateImport creates the import operation operationID of source, served
	// by connectionID, and runs write in the same transaction. It is refused
	// unless tables ("schema.table") are still exactly the tables of source.
	// The tables stay members of source.
	CreateImport(ctx context.Context, operationID, source string, connectionID, migrationID int64, tables []string, write func(context.Context, executor.InternalTx) error) error
	// FenceImport returns once side of the import, the default tablegroup or
	// the source, is closed to application work by the import operation's
	// admission fence: everything it admitted before has ended, and it admits
	// nothing new. CreateImport raises the target's fence; this raises a
	// side's fence if it is gone, and waits. When it fails, the fence it
	// waited for is lifted.
	FenceImport(ctx context.Context, operationID string, side ImportSide, drainTimeout time.Duration) error
	// UnfenceImport lifts the import operation's fence on side, if it holds
	// one.
	UnfenceImport(ctx context.Context, operationID string, side ImportSide) error
	// SwitchImport makes side to the home in one catalog write: the tables
	// ("schema.table") move there from the other side, to's fence is lifted,
	// and write runs in the same transaction. The other side must be the home
	// and be FENCED by the operation.
	SwitchImport(ctx context.Context, operationID string, to ImportSide, tables []string, write func(context.Context, executor.InternalTx) error) error
	// CompleteImport moves the import operation to done, deleting its fences,
	// and runs write in the same transaction. The import must have switched
	// to its target.
	CompleteImport(ctx context.Context, operationID string, write func(context.Context, executor.InternalTx) error) error
	// CancelImport moves the import operation to failed with reason, and runs
	// write in the same transaction. The source stays the home. It is refused
	// once the import has switched to its target.
	CancelImport(ctx context.Context, operationID, reason string, write func(context.Context, executor.InternalTx) error) error
}
