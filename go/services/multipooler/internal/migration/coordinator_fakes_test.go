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
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// These fakes back the coordinator orchestration unit tests. They let a test drive
// the coordinator's error and crash-recovery branches deterministically — without a
// live Postgres — by injecting per-method errors and canned results into the three
// ports (store/target/source). Every side-effecting call is recorded in the shared
// call log so a test can assert which steps ran (e.g. that a teardown took the
// correct direction).

// testMigID is the default numeric id assigned to seeded migrations, and the id
// tests address them by (Ref{ID: testMigID}).
const testMigID int64 = 1

// fakeStore is an in-memory migrationStore.
type fakeStore struct {
	migs  map[int64]*Migration
	conns map[int64]*Connection

	ensureErr        error
	insertErr        error
	updateErr        error
	deleteErr        error
	getErr           error
	listErr          error
	insertJournalErr error
	// connErr, when set, is what GetConnectionByRef returns.
	connErr error

	updates int
	deletes []int64
	// journal accumulates every appended entry across all migrations, in append
	// order, so tests can assert the lifecycle sequence and retention after a drop.
	journal []*JournalEntry
}

func newFakeStore() *fakeStore {
	return &fakeStore{migs: map[int64]*Migration{}, conns: map[int64]*Connection{}}
}

func (f *fakeStore) InsertConnection(_ context.Context, c *Connection) error {
	f.conns[c.ID] = c
	return nil
}

func (f *fakeStore) DeleteConnection(_ context.Context, id int64) error {
	delete(f.conns, id)
	return nil
}

func (f *fakeStore) GetConnectionByRef(_ context.Context, ref Ref) (*Connection, error) {
	if f.connErr != nil {
		return nil, f.connErr
	}
	if ref.ID != 0 {
		if c, ok := f.conns[ref.ID]; ok {
			return c, nil
		}
	} else if ref.Name != "" {
		for _, c := range f.conns {
			if c.Name == ref.Name {
				return c, nil
			}
		}
	}
	return nil, ErrConnectionNotFound
}

func (f *fakeStore) ListConnections(context.Context) ([]*Connection, error) {
	out := make([]*Connection, 0, len(f.conns))
	for _, c := range f.conns {
		out = append(out, c)
	}
	return out, nil
}

func (f *fakeStore) EnsureSchemaForTenure(context.Context) error { return f.ensureErr }

// Forget is a no-op: fakeStore keeps no cache in front of its map.
func (f *fakeStore) Forget() {}

func (f *fakeStore) Insert(_ context.Context, m *Migration) error {
	if f.insertErr != nil {
		return f.insertErr
	}
	f.migs[m.ID] = m
	return nil
}

// InsertIn is Insert: the fake has no transactions, and fakeCatalog runs the
// write before it records the catalog change.
func (f *fakeStore) InsertIn(ctx context.Context, _ executor.InternalTx, m *Migration) error {
	return f.Insert(ctx, m)
}

// DeleteIn is Delete, as InsertIn is Insert.
func (f *fakeStore) DeleteIn(ctx context.Context, _ executor.InternalTx, id int64) error {
	return f.Delete(ctx, id)
}

func (f *fakeStore) Update(_ context.Context, m *Migration) error {
	f.updates++
	if f.updateErr != nil {
		return f.updateErr
	}
	f.migs[m.ID] = m
	return nil
}

func (f *fakeStore) UpdateIn(ctx context.Context, _ executor.InternalTx, m *Migration) error {
	return f.Update(ctx, m)
}

func (f *fakeStore) Delete(_ context.Context, id int64) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	delete(f.migs, id)
	f.deletes = append(f.deletes, id)
	return nil
}

func (f *fakeStore) GetByRef(_ context.Context, ref Ref) (*Migration, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	if ref.ID != 0 {
		if m, ok := f.migs[ref.ID]; ok {
			return m, nil
		}
	} else if ref.Name != "" {
		for _, m := range f.migs {
			if m.Name == ref.Name {
				return m, nil
			}
		}
	}
	return nil, ErrNotFound
}

func (f *fakeStore) List(context.Context) ([]*Migration, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	out := make([]*Migration, 0, len(f.migs))
	for _, m := range f.migs {
		out = append(out, m)
	}
	return out, nil
}

func (f *fakeStore) InsertJournal(_ context.Context, e *JournalEntry) error {
	if f.insertJournalErr != nil {
		return f.insertJournalErr
	}
	cp := *e
	cp.Seq = int64(len(f.journal) + 1)
	f.journal = append(f.journal, &cp)
	return nil
}

func (f *fakeStore) ListJournal(_ context.Context, migrationID int64) ([]*JournalEntry, error) {
	out := make([]*JournalEntry, 0)
	for _, e := range f.journal {
		if e.MigrationID == migrationID {
			cp := *e
			out = append(out, &cp)
		}
	}
	return out, nil
}

// journalEvents returns the event sequence appended for one migration, in order.
func (f *fakeStore) journalEvents(migrationID int64) []JournalEvent {
	var out []JournalEvent
	for _, e := range f.journal {
		if e.MigrationID == migrationID {
			out = append(out, e.Event)
		}
	}
	return out
}

func (f *fakeStore) put(m *Migration) { f.migs[m.ID] = m }

// fakeTarget is an in-memory migrationTarget.
type fakeTarget struct {
	log *[]string

	applySchemaErr error
	lastCallerRole string
	// subscribedWith is the conninfo of every CREATE SUBSCRIPTION handed to the local postgres.
	subscribedWith []string
	// checkConnectionOwnershipErr, when set, is wrapped as a stock
	// insufficient-privilege PgDiagnostic (the same shape the real target
	// returns for an ordinary denial) — not returned verbatim — so the
	// production maskable/propagate-as-is split (see
	// Coordinator.checkConnectionOwnership) treats it as a denial, not a
	// backend failure.
	checkConnectionOwnershipErr error
	// checkConnectionOwnershipAllow, when non-nil, overrides
	// checkConnectionOwnershipErr's single blanket toggle: returns nil only
	// for an ownerRole the map marks true, else a stock insufficient-privilege
	// error — letting a test (e.g. ListConnections filtering) distinguish
	// several differently-owned connections within one call.
	checkConnectionOwnershipAllow map[string]bool
	// checkConnectionOwnershipGenericErr, when set, is what
	// CheckConnectionOwnership returns verbatim — NOT wrapped as a privilege
	// denial — simulating a genuine backend/infra failure distinct from an
	// ordinary ownership denial, so a test can assert that callers propagate
	// it instead of masking/swallowing it.
	checkConnectionOwnershipGenericErr error
	// deniedConnectionOwnersErr, when set, is what DeniedConnectionOwners
	// returns instead of a result — simulating a genuine backend failure in
	// the batched ownership check, distinct from an ordinary privilege
	// denial (checkConnectionOwnershipAllow), so a test can assert that
	// ListConnections propagates the error instead of silently omitting
	// rows.
	deniedConnectionOwnersErr error
	lastOwnerRole             string
	// schemaObjects answers SchemaObjects: the existing schemas, each with
	// the objects in it. schemaObjectsErr fails it.
	schemaObjects    map[string][]string
	schemaObjectsErr error
	// droppedSchemas records every DropSchemas call; dropSchemasErr fails it.
	droppedSchemas [][]string
	dropSchemasErr error
	// appliedSchema is the script of the last ApplySchema call.
	appliedSchema string
	// missingRoles and missingExtensions are what MissingRolesAndExtensions
	// reports; checkedRoles and checkedExtensions record its last call.
	missingRoles, missingExtensions []string
	checkedRoles, checkedExtensions []string
	missingErr                      error
	// roleRights is what RoleRights reports.
	roleRights    []RoleRights
	roleRightsErr error
	// verifiers is what RoleVerifiers reports, by role name.
	verifiers    map[string]string
	verifiersErr error
	// hasObjects are the objects HasObject finds, by their first name
	// joined with "."; lookedUp counts its calls.
	hasObjects map[string]bool
	lookedUp   int
	// dryRunSchema is the script of the last DryRunSchema call.
	dryRunSchema string
	dryRunErr    error
	createPubErr error
	dropPubErr   error
	createSubErr error
	dropSubErr   error
	// detached is set by DetachSubscription and cleared by a reattach.
	detached    bool
	reattachErr error

	status    *SubscriptionStatus
	statusErr error
	// statusErrBySub fails SubscriptionStatus for the named subscriptions only.
	statusErrBySub map[string]error

	subExists     bool
	subExistsErr  error
	pubExists     bool
	pubExistsErr  error
	slotExists    bool
	slotExistsErr error
	slotReady     bool
	slotReadyErr  error

	currentLSN    string
	currentLSNErr error

	applyProgress    *ApplyProgress
	applyProgressErr error

	createSlotErr  error
	advanceSlotErr error
	dropSlotErr    error
	waitSlotErr    error
	// waitSlotBlocks makes WaitSlotConfirmed block until ctx is done and return
	// ctx.Err(), simulating a slot that never confirms (e.g. lost in a failover) —
	// the only thing that stops a real drain in that case is the caller's deadline.
	waitSlotBlocks bool
	advanceSeqErr  error

	lag        uint64
	lagSeconds float64
	lagPresent bool
	lagErr     error
}

func (t *fakeTarget) record(name string) {
	if t.log != nil {
		*t.log = append(*t.log, "target."+name)
	}
}

func (t *fakeTarget) ApplySchema(_ context.Context, script string) error {
	t.record("ApplySchema")
	t.appliedSchema = script
	return t.applySchemaErr
}

func (t *fakeTarget) MissingRolesAndExtensions(_ context.Context, roles, extensions []string) ([]string, []string, error) {
	t.record("MissingRolesAndExtensions")
	t.checkedRoles, t.checkedExtensions = slices.Clone(roles), slices.Clone(extensions)
	return t.missingRoles, t.missingExtensions, t.missingErr
}

func (t *fakeTarget) RoleRights(context.Context, []string) ([]RoleRights, error) {
	t.record("RoleRights")
	return t.roleRights, t.roleRightsErr
}

func (t *fakeTarget) RoleVerifiers(context.Context, []string) (map[string]string, error) {
	t.record("RoleVerifiers")
	return t.verifiers, t.verifiersErr
}

func (t *fakeTarget) HasObject(_ context.Context, _ string, names, _ []string) (bool, error) {
	t.record("HasObject")
	t.lookedUp++
	return t.hasObjects[strings.Join(names, ".")], nil
}

func (t *fakeTarget) DryRunSchema(_ context.Context, script string) error {
	t.record("DryRunSchema")
	t.dryRunSchema = script
	return t.dryRunErr
}

func (t *fakeTarget) SchemaObjects(_ context.Context, schemas []string) (map[string][]string, error) {
	t.record("SchemaObjects")
	if t.schemaObjectsErr != nil {
		return nil, t.schemaObjectsErr
	}
	out := make(map[string][]string)
	for _, s := range schemas {
		if objects, ok := t.schemaObjects[s]; ok {
			out[s] = objects
		}
	}
	return out, nil
}

func (t *fakeTarget) DropSchemas(_ context.Context, schemas []string) error {
	t.record("DropSchemas")
	t.droppedSchemas = append(t.droppedSchemas, slices.Clone(schemas))
	return t.dropSchemasErr
}

func (t *fakeTarget) CheckConnectionOwnership(_ context.Context, callerRole, ownerRole string) error {
	t.record("CheckConnectionOwnership")
	t.lastCallerRole = callerRole
	t.lastOwnerRole = ownerRole
	if t.checkConnectionOwnershipGenericErr != nil {
		return t.checkConnectionOwnershipGenericErr
	}
	if t.checkConnectionOwnershipErr != nil {
		return mterrors.NewPgError("ERROR", mterrors.PgSSInsufficientPrivilege, t.checkConnectionOwnershipErr.Error(), "")
	}
	if t.checkConnectionOwnershipAllow != nil && !t.checkConnectionOwnershipAllow[ownerRole] {
		return mterrors.NewPgError("ERROR", mterrors.PgSSInsufficientPrivilege,
			fmt.Sprintf("role %q lacks privilege to use this connection", callerRole), "")
	}
	return nil
}

func (t *fakeTarget) DeniedConnectionOwners(_ context.Context, _ string, ownerRoles []string) (map[string]bool, error) {
	t.record("DeniedConnectionOwners")
	if t.deniedConnectionOwnersErr != nil {
		return nil, t.deniedConnectionOwnersErr
	}
	denied := make(map[string]bool)
	for _, r := range ownerRoles {
		if t.checkConnectionOwnershipAllow != nil && !t.checkConnectionOwnershipAllow[r] {
			denied[r] = true
		}
	}
	return denied, nil
}

func (t *fakeTarget) CreatePublication(context.Context, string, []string) error {
	t.record("CreatePublication")
	return t.createPubErr
}

func (t *fakeTarget) DropPublication(context.Context, string) error {
	t.record("DropPublication")
	return t.dropPubErr
}

func (t *fakeTarget) CreateSubscription(_ context.Context, _, conninfo, _ string, _ bool) error {
	t.record("CreateSubscription")
	t.subscribedWith = append(t.subscribedWith, conninfo)
	return t.createSubErr
}

func (t *fakeTarget) DropSubscription(context.Context, string) error {
	t.record("DropSubscription")
	if t.dropSubErr != nil {
		return t.dropSubErr
	}
	t.subExists = false
	return nil
}

func (t *fakeTarget) DetachSubscription(context.Context, string) error {
	t.record("DetachSubscription")
	if t.subExists {
		t.detached = true
	}
	return nil
}

func (t *fakeTarget) ReattachSubscription(context.Context, string, string) error {
	t.record("ReattachSubscription")
	if t.reattachErr != nil {
		return t.reattachErr
	}
	t.detached = false
	return nil
}

func (t *fakeTarget) SubscriptionStatus(_ context.Context, sub string) (*SubscriptionStatus, error) {
	if err := t.statusErrBySub[sub]; err != nil {
		return nil, err
	}
	if t.statusErr != nil {
		return nil, t.statusErr
	}
	st := t.status
	if st == nil {
		st = &SubscriptionStatus{}
	}
	// Mirror the real target's derivation so tests only set the relation counts.
	st.CaughtUp = st.TotalRelations > 0 && st.ReadyRelations == st.TotalRelations
	return st, nil
}

func (t *fakeTarget) SubscriptionExists(context.Context, string) (bool, error) {
	return t.subExists, t.subExistsErr
}

func (t *fakeTarget) PublicationExists(context.Context, string) (bool, error) {
	return t.pubExists, t.pubExistsErr
}

func (t *fakeTarget) ApplyProgress(context.Context, string) (*ApplyProgress, error) {
	if t.applyProgressErr != nil {
		return nil, t.applyProgressErr
	}
	if t.applyProgress != nil {
		return t.applyProgress, nil
	}
	return &ApplyProgress{}, nil
}

func (t *fakeTarget) CurrentLSN(context.Context) (string, error) {
	if t.currentLSN == "" {
		return "0/0", t.currentLSNErr
	}
	return t.currentLSN, t.currentLSNErr
}

func (t *fakeTarget) SlotExists(context.Context, string) (bool, error) {
	return t.slotExists, t.slotExistsErr
}

func (t *fakeTarget) SlotReady(context.Context, string) (bool, error) {
	return t.slotReady, t.slotReadyErr
}

func (t *fakeTarget) CreateLogicalSlot(context.Context, string) error {
	t.record("CreateLogicalSlot")
	return t.createSlotErr
}
func (t *fakeTarget) AdvanceSlot(context.Context, string, string) error { return t.advanceSlotErr }
func (t *fakeTarget) DropLogicalSlot(context.Context, string) error {
	t.record("DropLogicalSlot")
	return t.dropSlotErr
}

func (t *fakeTarget) WaitSlotConfirmed(ctx context.Context, _, _ string) error {
	if t.waitSlotBlocks {
		<-ctx.Done()
		return ctx.Err()
	}
	return t.waitSlotErr
}

func (t *fakeTarget) ReplicationLag(context.Context, string) (uint64, float64, bool, error) {
	return t.lag, t.lagSeconds, t.lagPresent, t.lagErr
}

func (t *fakeTarget) AdvanceSequences(context.Context, []string, int64) error {
	t.record("AdvanceSequences")
	return t.advanceSeqErr
}

// fakeSource is an in-memory migrationSource.
type fakeSource struct {
	log *[]string

	info         *SourceInfo
	infoErr      error
	validateInfo *SourceInfo
	resolved     []string
	warnings     []string
	validateErr  error
	// validated records the tables each Validate call was given.
	validated [][]string
	// onValidate, when set, runs at the start of Validate: a hook for a change that
	// lands while the (slow) source validation is running.
	onValidate func()

	dumpSchema string
	dumpErr    error
	// dumpedSchemas and dumpCreate record the last DumpSchemas call.
	dumpedSchemas, dumpCreate []string
	// noUsage are the schemas SchemasWithoutUsage reports.
	noUsage    []string
	noUsageErr error
	// depRoles and depExtensions are what SchemaDependencies reports;
	// extRows, what ExtensionTablesWithRows reports.
	depRoles, depExtensions []string
	depErr                  error
	// owners is what OwnerRights reports.
	owners     []RoleRights
	ownersErr  error
	extRows    []string
	extRowsErr error
	// logins is what LoginRoleVerifiers reports.
	logins    []RoleVerifier
	loginsErr error
	// slots is what OtherReplicationSlots reports.
	slots    []ReplicationSlot
	slotsErr error
	// outside is what OutsideReferences reports.
	outside    []OutsideReference
	outsideErr error

	createPubErr error
	dropPubErr   error
	createSubErr error
	// createSubCopyData captures the copyData argument of the last
	// CreateSubscription call, so tests can assert the coordinator chose the
	// correct full-copy-vs-resume behavior.
	createSubCopyData bool
	// createSubApplyRole captures the applyRole argument of the last
	// CreateSubscription call.
	createSubApplyRole string
	dropSubErr         error
	// detached is set once DropSubscription began, and cleared by a reattach.
	detached        bool
	dropSlotErr     error
	setROErr        error
	setSessionROErr error
	currentLSNErr   error
	currentLSN      string

	// failbackOwnerErr, ensureRoleErr and dropRoleErr are what the fail-back
	// apply role methods return.
	failbackOwnerErr error
	ensureRoleErr    error
	dropRoleErr      error
	// failbackOwnerSuper makes FailbackTableOwner report tables that
	// superusers own.
	failbackOwnerSuper bool
	// subOwner, subOwnerSuper and subOwnerErr are what SubscriptionOwner
	// returns.
	subOwner      string
	subOwnerSuper bool
	subOwnerErr   error

	walPositions    *WALPositions
	walPositionsErr error
	slotProgress    *SlotProgress
	slotProgressErr error

	lag        uint64
	lagSeconds float64
	lagPresent bool
	lagErr     error
	// onReplicationLag, when set, runs at the start of ReplicationLag: a hook
	// for a change that lands while SetMigrationDirection's readiness wait is
	// unlocked (e.g. simulating the connection's ownership changing mid-wait).
	onReplicationLag func()

	// status, when nil, defaults to caught up: most tests exercising the EXPORT
	// reverse link care only about subscription/slot existence, not the
	// source-side copy-readiness gate (see TestReseedReverseLink_* and
	// TestEnsureReverseExportLink_* for the tests that set this explicitly).
	status    *SubscriptionStatus
	statusErr error

	subExists    bool
	subExistsErr error
	pubExists    bool
	pubExistsErr error

	waitSlotErr error
	advSeqErr   error

	terminateErr error
	// onTerminate runs in TerminateClientBackends, to change the source midway
	// through a quiesce.
	onTerminate func()

	revokeConnectErr error

	grantConnectErr error
	// grantConnectRoles captures the roles argument of the last GrantConnect
	// call, so tests can assert the coordinator only restores roles that had a
	// prior direct CONNECT grant (Migration.QuiesceRolesHadConnect), not every
	// QuiesceRoles entry unconditionally.
	grantConnectRoles []string
	// grantConnectRestorePublic captures the restorePublic argument of the last
	// GrantConnect call, so tests can assert the coordinator threaded
	// Migration.PublicHadConnect through correctly.
	grantConnectRestorePublic bool
	// grantConnectLimits captures the connLimits argument of the last
	// GrantConnect call, so tests can assert the coordinator threaded
	// Migration.QuiesceRoleConnLimits through correctly.
	grantConnectLimits map[string]int32

	publicHasConnect    bool
	publicHasConnectErr error
	rolesHadConnect     map[string]bool
	rolesHadConnectErr  error
	roleConnLimits      map[string]int32
	roleConnLimitsErr   error
	checkRolesErr       error

	barrierLSN    string
	barrierLSNErr error

	closed int
}

func (s *fakeSource) record(name string) {
	if s.log != nil {
		*s.log = append(*s.log, "source."+name)
	}
}

func (s *fakeSource) Validate(tables []string) (*SourceInfo, []string, []string, error) {
	s.validated = append(s.validated, slices.Clone(tables))
	if s.onValidate != nil {
		s.onValidate()
	}
	if s.validateErr != nil {
		return nil, nil, nil, s.validateErr
	}
	info := s.validateInfo
	if info == nil {
		info = &SourceInfo{ServerVersionNum: 170000, CanCreateSubscription: true}
	}
	res := s.resolved
	if res == nil {
		res = []string{"public.orders"}
	}
	return info, res, s.warnings, nil
}

func (s *fakeSource) Info() (*SourceInfo, error) {
	if s.infoErr != nil {
		return nil, s.infoErr
	}
	if s.info != nil {
		return s.info, nil
	}
	return &SourceInfo{ServerVersionNum: 170000, CanCreateSubscription: true}, nil
}

func (s *fakeSource) DumpSchemas(schemas, create []string) (string, error) {
	s.record("DumpSchemas")
	s.dumpedSchemas, s.dumpCreate = slices.Clone(schemas), slices.Clone(create)
	return s.dumpSchema, s.dumpErr
}

func (s *fakeSource) SchemasWithoutUsage([]string) ([]string, error) {
	s.record("SchemasWithoutUsage")
	return s.noUsage, s.noUsageErr
}

func (s *fakeSource) SchemaDependencies([]string) ([]string, []string, error) {
	s.record("SchemaDependencies")
	return s.depRoles, s.depExtensions, s.depErr
}

func (s *fakeSource) OwnerRights([]string) ([]RoleRights, error) {
	s.record("OwnerRights")
	return s.owners, s.ownersErr
}

func (s *fakeSource) OtherReplicationSlots() ([]ReplicationSlot, error) {
	s.record("OtherReplicationSlots")
	return s.slots, s.slotsErr
}

func (s *fakeSource) LoginRoleVerifiers() ([]RoleVerifier, error) {
	s.record("LoginRoleVerifiers")
	return s.logins, s.loginsErr
}

func (s *fakeSource) ExtensionTablesWithRows([]string) ([]string, error) {
	s.record("ExtensionTablesWithRows")
	return s.extRows, s.extRowsErr
}

func (s *fakeSource) OutsideReferences([]string) ([]OutsideReference, error) {
	s.record("OutsideReferences")
	return s.outside, s.outsideErr
}

func (s *fakeSource) CreatePublication(string, []string) error {
	s.record("CreatePublication")
	return s.createPubErr
}

func (s *fakeSource) DropPublication(string) error {
	s.record("DropPublication")
	return s.dropPubErr
}

func (s *fakeSource) CreateSubscription(_, _, _ string, copyData bool, _, applyRole string) error {
	s.record("CreateSubscription")
	s.createSubCopyData = copyData
	s.createSubApplyRole = applyRole
	if s.createSubErr != nil {
		return s.createSubErr
	}
	s.subExists = true
	return nil
}

func (s *fakeSource) DropSubscription(string) error {
	s.record("DropSubscription")
	if s.subExists {
		// The real drop detaches first, in statements of their own.
		s.detached = true
	}
	if s.dropSubErr != nil {
		return s.dropSubErr
	}
	s.subExists = false
	return nil
}

func (s *fakeSource) ReattachSubscription(string, string) error {
	s.record("ReattachSubscription")
	s.detached = false
	return nil
}

func (s *fakeSource) DropReplicationSlot(name string) error {
	s.record("DropReplicationSlot(" + name + ")")
	return s.dropSlotErr
}

func (s *fakeSource) FailbackTableOwner([]string) (string, bool, error) {
	s.record("FailbackTableOwner")
	if s.failbackOwnerSuper {
		return "", true, s.failbackOwnerErr
	}
	return "owner", false, s.failbackOwnerErr
}

func (s *fakeSource) EnsureFailbackApplyRole(string, []string) error {
	s.record("EnsureFailbackApplyRole")
	return s.ensureRoleErr
}

func (s *fakeSource) DropFailbackApplyRole(string) error {
	s.record("DropFailbackApplyRole")
	return s.dropRoleErr
}

func (s *fakeSource) SubscriptionOwner(string) (string, bool, error) {
	s.record("SubscriptionOwner")
	return s.subOwner, s.subOwnerSuper, s.subOwnerErr
}

func (s *fakeSource) SetReadOnly(ro bool) error {
	if ro {
		s.record("SetReadOnly(true)")
	} else {
		s.record("SetReadOnly(false)")
	}
	return s.setROErr
}

func (s *fakeSource) setSessionReadOnly(ro bool) error {
	if ro {
		s.record("setSessionReadOnly(true)")
	} else {
		s.record("setSessionReadOnly(false)")
	}
	return s.setSessionROErr
}

func (s *fakeSource) TerminateClientBackends() error {
	s.record("TerminateClientBackends")
	if s.onTerminate != nil {
		s.onTerminate()
	}
	return s.terminateErr
}

func (s *fakeSource) RevokeConnect(roles []string) error {
	s.record("RevokeConnect")
	return s.revokeConnectErr
}

func (s *fakeSource) GrantConnect(roles []string, restorePublic bool, connLimits map[string]int32) error {
	if len(roles) > 0 || restorePublic {
		s.record("GrantConnect")
	}
	s.grantConnectRoles = roles
	s.grantConnectRestorePublic = restorePublic
	s.grantConnectLimits = connLimits
	return s.grantConnectErr
}

func (s *fakeSource) RoleConnLimits(roles []string) (map[string]int32, error) {
	s.record("RoleConnLimits")
	return s.roleConnLimits, s.roleConnLimitsErr
}

func (s *fakeSource) PublicHasConnect() (bool, error) {
	s.record("PublicHasConnect")
	return s.publicHasConnect, s.publicHasConnectErr
}

func (s *fakeSource) RolesHadConnect(roles []string) (map[string]bool, error) {
	s.record("RolesHadConnect")
	return s.rolesHadConnect, s.rolesHadConnectErr
}
func (s *fakeSource) checkQuiesceRoles([]string) error { return s.checkRolesErr }
func (s *fakeSource) WALPositions() (*WALPositions, error) {
	if s.walPositionsErr != nil {
		return nil, s.walPositionsErr
	}
	if s.walPositions != nil {
		return s.walPositions, nil
	}
	return &WALPositions{}, nil
}

func (s *fakeSource) SlotProgress(string) (*SlotProgress, error) {
	if s.slotProgressErr != nil {
		return nil, s.slotProgressErr
	}
	if s.slotProgress != nil {
		return s.slotProgress, nil
	}
	return &SlotProgress{}, nil
}

func (s *fakeSource) BarrierLSN() (string, error) {
	s.record("BarrierLSN")
	if s.barrierLSN != "" {
		return s.barrierLSN, s.barrierLSNErr
	}
	return s.CurrentLSN()
}

func (s *fakeSource) CurrentLSN() (string, error) {
	if s.currentLSN == "" {
		return "0/0", s.currentLSNErr
	}
	return s.currentLSN, s.currentLSNErr
}

func (s *fakeSource) ReplicationLag(string) (uint64, float64, bool, error) {
	if s.onReplicationLag != nil {
		s.onReplicationLag()
	}
	return s.lag, s.lagSeconds, s.lagPresent, s.lagErr
}

func (s *fakeSource) SubscriptionStatus(string) (*SubscriptionStatus, error) {
	if s.statusErr != nil {
		return nil, s.statusErr
	}
	if s.status == nil {
		return &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 1, CaughtUp: true}, nil
	}
	st := s.status
	st.CaughtUp = st.TotalRelations > 0 && st.ReadyRelations == st.TotalRelations
	return st, nil
}

func (s *fakeSource) SubscriptionExists(string) (bool, error) {
	return s.subExists, s.subExistsErr
}

func (s *fakeSource) PublicationExists(string) (bool, error) {
	return s.pubExists, s.pubExistsErr
}

func (s *fakeSource) WaitSlotConfirmed(_, lsn string) error {
	s.record("WaitSlotConfirmed(" + lsn + ")")
	return s.waitSlotErr
}

func (s *fakeSource) AdvanceSequences([]string, int64) error {
	s.record("AdvanceSequences")
	return s.advSeqErr
}
func (s *fakeSource) close() { s.closed++ }

// testSourceTableGroup is the foreign tablegroup fakeCatalog resolves to the
// default connection, "src".
const testSourceTableGroup = "v2"

// testSeedOperationID is the catalog operation of a seeded migration that
// runs its setup: a migration without one was created by the removed
// CONNECTION form.
const testSeedOperationID = "00000000-0000-0000-0000-00000000005e"

// fakeCatalog is the catalog side of an import. It resolves testSourceTableGroup
// (and any tablegroup in sources) to a connection and its tables, and records
// the imports it creates and cancels. Like the real one, it runs the caller's
// write only once its own checks pass, and keeps no catalog change when that
// write fails.
type fakeCatalog struct {
	sources map[string]string
	// members are each source's tables; a source without an entry has
	// public.orders, what fakeSource resolves by default.
	members map[string][]string
	// selectors are each source's selectors; a source without an entry has
	// a schema selector per schema of its members.
	selectors  map[string][]TableSelector
	resolveErr error
	createErr  error
	cancelErr  error

	// created maps each live import's operation id to its source; cancelled
	// lists the operation ids cancelled, with their reasons.
	created   map[string]string
	cancelled []string
	reasons   []string
	// migrationIDs maps each created operation to its migration.
	migrationIDs map[string]int64
	// tables maps each created operation to the tables it was given.
	tables map[string][]string
	// fenceTarget and fenceSource, when set, answer FenceImport for that
	// side; unfenceErr, switchErr and completeErr fail the other calls.
	fenceTarget func() error
	fenceSource func() error
	// fenceSourceCtx, if set, also answers a fence of the source, given the
	// call's context.
	fenceSourceCtx func(context.Context) error
	// drainTimeouts is each FenceImport's drain timeout, in order.
	drainTimeouts []time.Duration
	unfenceErr    error
	switchErr     error
	completeErr   error
	// fenced is the sides the import's operation holds a fence on; home is
	// the side that is the home. CreateImport fences the target and makes the
	// source the home.
	fenced map[ImportSide]bool
	home   ImportSide
	// completed lists the operation ids completed.
	completed []string
	// log, when set, is the shared call log the target and source fakes
	// write to.
	log *[]string
}

// record appends call to the shared log.
func (f *fakeCatalog) record(call string) {
	if f.log != nil {
		*f.log = append(*f.log, call)
	}
}

func newFakeCatalog() *fakeCatalog {
	return &fakeCatalog{
		sources:      map[string]string{testSourceTableGroup: "src"},
		members:      map[string][]string{},
		selectors:    map[string][]TableSelector{},
		created:      map[string]string{},
		migrationIDs: map[string]int64{},
		tables:       map[string][]string{},
		fenced:       map[ImportSide]bool{ImportSideTarget: true},
		home:         ImportSideSource,
	}
}

func (f *fakeCatalog) ResolveImportSource(_ context.Context, source string) (ImportSource, error) {
	if f.resolveErr != nil {
		return ImportSource{}, f.resolveErr
	}
	conn, ok := f.sources[source]
	if !ok {
		return ImportSource{}, fmt.Errorf("tablegroup %q does not exist", source)
	}
	tables, ok := f.members[source]
	if !ok {
		tables = []string{"public.orders"}
	}
	selectors, ok := f.selectors[source]
	if !ok {
		// By default, the schemas the tables are in, as ADD TABLES IN SCHEMA
		// would have stored them.
		var schemas []string
		for _, t := range tables {
			if schema, _, ok := strings.Cut(t, "."); ok && !slices.Contains(schemas, schema) {
				schemas = append(schemas, schema)
			}
		}
		selectors = SchemaSelectors(schemas)
	}
	return ImportSource{ConnectionName: conn, Tables: slices.Clone(tables), Selectors: slices.Clone(selectors)}, nil
}

func (f *fakeCatalog) CreateImport(ctx context.Context, operationID, source string, _, migrationID int64, tables []string, write func(context.Context, executor.InternalTx) error) error {
	if f.createErr != nil {
		return f.createErr
	}
	if err := write(ctx, nil); err != nil {
		return err
	}
	f.created[operationID] = source
	f.migrationIDs[operationID] = migrationID
	f.tables[operationID] = slices.Clone(tables)
	return nil
}

func (f *fakeCatalog) CancelImport(ctx context.Context, operationID, reason string, write func(context.Context, executor.InternalTx) error) error {
	f.record("catalog.CancelImport")
	if f.cancelErr != nil {
		return f.cancelErr
	}
	if err := write(ctx, nil); err != nil {
		return err
	}
	delete(f.created, operationID)
	f.cancelled = append(f.cancelled, operationID)
	f.reasons = append(f.reasons, reason)
	return nil
}

func (f *fakeCatalog) FenceImport(ctx context.Context, _ string, side ImportSide, drainTimeout time.Duration) error {
	f.drainTimeouts = append(f.drainTimeouts, drainTimeout)
	f.record("catalog.FenceImport(" + side.String() + ")")
	if side == ImportSideSource && f.fenceSourceCtx != nil {
		if err := f.fenceSourceCtx(ctx); err != nil {
			return err
		}
	}
	answer := f.fenceTarget
	if side == ImportSideSource {
		answer = f.fenceSource
	}
	if answer != nil {
		if err := answer(); err != nil {
			return err
		}
	}
	f.fenced[side] = true
	return nil
}

func (f *fakeCatalog) UnfenceImport(_ context.Context, _ string, side ImportSide) error {
	f.record("catalog.UnfenceImport(" + side.String() + ")")
	if f.unfenceErr != nil {
		return f.unfenceErr
	}
	delete(f.fenced, side)
	return nil
}

// SwitchImport checks what the manager checks: the other side is the home and
// fenced.
func (f *fakeCatalog) SwitchImport(ctx context.Context, _ string, to ImportSide, _ []string, write func(context.Context, executor.InternalTx) error) error {
	f.record("catalog.SwitchImport(" + to.String() + ")")
	if f.switchErr != nil {
		return f.switchErr
	}
	from := ImportSideSource
	if to == ImportSideSource {
		from = ImportSideTarget
	}
	if f.home != from || !f.fenced[from] {
		return fmt.Errorf("cannot switch to the %s: the %s is not the fenced home", to, from)
	}
	if err := write(ctx, nil); err != nil {
		return err
	}
	f.home = to
	delete(f.fenced, to)
	return nil
}

func (f *fakeCatalog) CompleteImport(ctx context.Context, operationID string, write func(context.Context, executor.InternalTx) error) error {
	f.record("catalog.CompleteImport")
	if f.completeErr != nil {
		return f.completeErr
	}
	if err := write(ctx, nil); err != nil {
		return err
	}
	delete(f.created, operationID)
	f.completed = append(f.completed, operationID)
	f.fenced = map[ImportSide]bool{}
	return nil
}

// testCoord bundles a Coordinator wired to fakes plus handles to those fakes.
type testCoord struct {
	c       *Coordinator
	store   *fakeStore
	tgt     *fakeTarget
	src     *fakeSource
	catalog *fakeCatalog
	log     []string

	// srcErr, when set, makes the source factory fail (source unreachable).
	srcErr error

	// pgDump is the pooler's pg_dump version (default 17.6),
	// and pgDumpErr its failure.
	pgDump    int
	pgDumpErr error

	// dialed is the canonical rendering of every source the coordinator opened.
	dialed []string

	// shards maps a tablegroup to its active shards, as the sharding catalog
	// answers. newTestCoord gives the default tablegroup the single shard
	// 0-inf, as bootstrap creates it. shardsErr, when set, fails the read.
	shards    map[string][]string
	shardsErr error

	// missing and extra are what the coverage check reports (see
	// Coordinator.diffSourceTables), diffErr its failure, and diffed and
	// diffedSelectors the members and selectors it was given.
	missing, extra  []string
	notOwned        []string
	unlogged        []string
	diffErr         error
	diffed          [][]string
	diffedSelectors [][]TableSelector
}

// infoOf is the conninfo of a test connection written as a libpq string: parsed and completed,
// and not validated, so that a fixture can be invalid on purpose.
func infoOf(dsn string) *backingconn.Conn {
	conn, err := backingconn.ParseDSN(dsn)
	if err != nil {
		panic(err)
	}
	conn.Complete()
	return conn
}

// defaultConnID is the id of the connection newTestCoord seeds by default
// (name "src", DSN "host=src dbname=app") — what seed() points an unset
// Migration.ConnectionID at, and the connection fakeCatalog serves
// testSourceTableGroup from, in tests that don't need a distinct source.
const defaultConnID int64 = 1

// newTestCoord builds a Coordinator backed by fakes. targetConnInfo returns a
// usable conninfo so the EXPORT precondition passes by default; individual tests
// override fake fields to steer specific branches.
func newTestCoord(t *testing.T) *testCoord {
	t.Helper()
	tc := &testCoord{store: newFakeStore(), catalog: newFakeCatalog(), pgDump: 170006, shards: map[string][]string{constants.DefaultTableGroup: {constants.DefaultShard}}}
	// slotReady defaults to healthy: most tests exercise applySwitch/Activate/
	// Deactivate paths that incidentally go through ensureReverseExportLink, not
	// the reverse-link repair itself (which has its own dedicated tests below
	// that explicitly set slotReady/subExists to exercise the degraded path).
	tc.tgt = &fakeTarget{log: &tc.log, slotReady: true}
	tc.src = &fakeSource{log: &tc.log}
	tc.catalog.log = &tc.log
	tc.store.conns[defaultConnID] = &Connection{ID: defaultConnID, Name: "src", ConnInfo: infoOf("host=src port=5432 dbname=app user=u password=pw")}
	c := &Coordinator{
		store:   tc.store,
		catalog: tc.catalog,
		tableGroupShards: func(_ context.Context, tableGroup string) ([]string, error) {
			return tc.shards[tableGroup], tc.shardsErr
		},
		target:         tc.tgt,
		logger:         slog.New(slog.DiscardHandler),
		targetConnInfo: func(string) (string, error) { return "host=target dbname=app", nil },
		now:            func() time.Time { return time.Unix(1_700_000_000, 0) },
	}
	c.newSource = func(_ context.Context, src *backingconn.Conn) (migrationSource, error) {
		tc.dialed = append(tc.dialed, src.DSN())
		if tc.srcErr != nil {
			return nil, tc.srcErr
		}
		return tc.src, nil
	}
	c.diffSourceTables = func(_ context.Context, _ *backingconn.Conn, selectors []TableSelector, members []string) (*TableDiff, error) {
		tc.diffed = append(tc.diffed, slices.Clone(members))
		tc.diffedSelectors = append(tc.diffedSelectors, slices.Clone(selectors))
		if tc.diffErr != nil {
			return nil, tc.diffErr
		}
		return &TableDiff{Missing: tc.missing, Extra: tc.extra, NotOwned: tc.notOwned, Unlogged: tc.unlogged}, nil
	}
	c.pgDumpVersion = func(context.Context) (int, error) { return tc.pgDump, tc.pgDumpErr }
	tc.c = c
	return tc
}

// seed inserts a migration directly into the fake store (bypassing CreateMigration)
// so a test can start from any phase — including the transient COMPLETING /
// SWITCHING_TO_* phases a crash would leave behind.
func (tc *testCoord) seed(m *Migration) *Migration {
	if m.ID == 0 {
		m.ID = testMigID
	}
	if m.ConnectionID == 0 {
		m.ConnectionID = defaultConnID
	}
	if len(m.Tables) == 0 {
		m.Tables = []string{"public.orders"}
	}
	// Every migration is an import; store.put seeds one without an operation,
	// as the removed CONNECTION form left. An import reads from the test's
	// source tablegroup.
	if m.OperationID == "" {
		m.OperationID = testSeedOperationID
	}
	if m.SourceTableGroup == "" {
		m.SourceTableGroup = testSourceTableGroup
	}
	// A migration that exports has switched: its target is the home, and its
	// source is fenced.
	if directionOf(m.Phase) == DirectionExport || m.Direction == DirectionExport {
		tc.catalog.home = ImportSideTarget
		tc.catalog.fenced = map[ImportSide]bool{ImportSideSource: true}
	}
	tc.store.put(m)
	return m
}

// seedLegacy is seed for a row of the removed CONNECTION form, which has no
// catalog operation.
func (tc *testCoord) seedLegacy(m *Migration) *Migration {
	tc.seed(m)
	m.OperationID = ""
	m.SourceTableGroup = ""
	return m
}
