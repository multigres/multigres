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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// These tests drive the coordinator's orchestration through the fakes in
// coordinator_fakes_test.go — the error and crash-recovery branches that need a
// failing dependency or a persisted transient phase, neither of which the real-PG
// e2e suite can produce deterministically.

func TestCreateMigration_InputValidation(t *testing.T) {
	tc := newTestCoord(t)
	ctx := context.Background()

	_, err := tc.c.CreateMigration(ctx, CreateParams{TargetDatabase: "app", Tables: []string{"t"}})
	require.ErrorContains(t, err, "source tablegroup is required")

	_, err = tc.c.CreateMigration(ctx, CreateParams{SourceTableGroup: testSourceTableGroup, Tables: []string{"t"}})
	require.ErrorContains(t, err, "target database is required")

	_, err = tc.c.CreateMigration(ctx, CreateParams{SourceTableGroup: testSourceTableGroup, TargetDatabase: "app"})
	require.ErrorContains(t, err, "at least one table is required")
}

func TestCreateMigration_SourceUnreachable(t *testing.T) {
	tc := newTestCoord(t)
	tc.srcErr = errors.New("connection refused")
	_, err := tc.c.CreateMigration(context.Background(), CreateParams{
		SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"},
	})
	require.ErrorContains(t, err, "connection refused")
}

func TestCreateMigration_ValidateError(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.validateErr = errors.New("wal_level is replica")
	_, err := tc.c.CreateMigration(context.Background(), CreateParams{
		SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"},
	})
	require.ErrorContains(t, err, "wal_level is replica")
}

func TestCreateMigration_InvalidQuiesceRoleRejected(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.checkRolesErr = errors.New("source quiesce role(s) do not exist: ghost")
	_, err := tc.c.CreateMigration(context.Background(), CreateParams{
		SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"}, QuiesceRoles: []string{"ghost"},
	})
	require.ErrorContains(t, err, "do not exist")
}

// TestCreateMigration_ConnectionDroppedDuringValidation: the connection is resolved
// before the slow source validation, which runs outside the coordinator's lock, so a
// DropConnection can land in between. The migration must not be recorded against a
// connection that is gone.
func TestCreateMigration_ConnectionDroppedDuringValidation(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.onValidate = func() {
		require.NoError(t, tc.c.DropConnection(context.Background(), Ref{ID: defaultConnID}, "", false))
	}
	_, err := tc.c.CreateMigration(context.Background(), CreateParams{
		SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"},
	})
	require.ErrorContains(t, err, `connection "src" does not exist`)
	left, err := tc.store.List(context.Background())
	require.NoError(t, err)
	require.Empty(t, left, "no migration is recorded against the dropped connection")
}

// TestCreateMigration_NoConnectionsTable: with no multigres.connections the connection
// lookup is the first thing CreateMigration does, so it fails before the slow source
// connection and validation, and again if the table vanishes while it validates.
func TestCreateMigration_NoConnectionsTable(t *testing.T) {
	params := CreateParams{SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"}}

	t.Run("fails before the source is opened", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.connErr = ErrNoConnectionsTable
		tc.srcErr = errors.New("the source was opened")
		_, err := tc.c.CreateMigration(context.Background(), params)
		require.ErrorIs(t, err, ErrNoConnectionsTable)
		require.Equal(t, 0, tc.src.closed)
	})

	t.Run("fails when re-resolving under the lock", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.src.onValidate = func() { tc.store.connErr = ErrNoConnectionsTable }
		_, err := tc.c.CreateMigration(context.Background(), params)
		require.ErrorIs(t, err, ErrNoConnectionsTable)
		require.Empty(t, tc.store.migs)
	})
}

func TestCreateMigration_DuplicateName(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{ID: 99, Name: "nightly", Phase: PhaseImporting})
	_, err := tc.c.CreateMigration(context.Background(), CreateParams{
		SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Name: "nightly", Tables: []string{"*"},
	})
	require.ErrorContains(t, err, "already exists")
}

func TestCreateMigration_InsertError(t *testing.T) {
	tc := newTestCoord(t)
	tc.store.insertErr = errors.New("disk full")
	_, err := tc.c.CreateMigration(context.Background(), CreateParams{
		SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"},
	})
	require.ErrorContains(t, err, "disk full")
}

func TestCreateMigration_Success(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.resolved = []string{"public.orders"}
	tc.src.validateInfo = &SourceInfo{ServerVersionNum: 170000, CanCreateSubscription: false} // warns, still ok
	proj, err := tc.c.CreateMigration(context.Background(), CreateParams{
		SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"}, CopyData: true,
	})
	require.NoError(t, err)
	require.Equal(t, PhaseCreated, proj.Phase)
	require.Equal(t, []string{"public.orders"}, proj.Tables)
	require.Len(t, tc.store.migs, 1)
	require.Equal(t, 1, tc.src.closed, "the validation source connection must be closed")
}

// TestCreateMigration_TargetFromTableGroup: a migration names its target
// tablegroup and no shard. Its shard comes from the tablegroup in the sharding
// catalog and is recorded with it; only the default tablegroup, with a single
// shard, is supported.
func TestCreateMigration_TargetFromTableGroup(t *testing.T) {
	create := func(tc *testCoord, tableGroup, shard string) (*Projection, error) {
		tc.src.resolved = []string{"public.orders"}
		return tc.c.CreateMigration(context.Background(), CreateParams{
			SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", TargetTableGroup: tableGroup, TargetShard: shard,
			Tables: []string{"*"},
		})
	}
	t.Run("the default tablegroup's shard is recorded", func(t *testing.T) {
		for _, tableGroup := range []string{"", constants.DefaultTableGroup} {
			tc := newTestCoord(t)
			proj, err := create(tc, tableGroup, "")
			require.NoError(t, err)
			require.Equal(t, constants.DefaultTableGroup, proj.TargetTableGroup)
			require.Equal(t, constants.DefaultShard, proj.TargetShard)
		}
	})
	t.Run("a target shard is refused", func(t *testing.T) {
		tc := newTestCoord(t)
		_, err := create(tc, "", constants.DefaultShard)
		require.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err), "%v", err)
		require.ErrorContains(t, err, "names no shard")
		require.Empty(t, tc.store.migs)
	})
	t.Run("another tablegroup is refused", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.shards = map[string][]string{"orders": {constants.DefaultShard}}
		_, err := create(tc, "orders", "")
		require.Equal(t, mtrpcpb.Code_INVALID_ARGUMENT, mterrors.Code(err), "%v", err)
		require.ErrorContains(t, err, `tablegroup "orders" is not supported`)
		require.Empty(t, tc.store.migs)
	})
	t.Run("a tablegroup without exactly one active shard is refused", func(t *testing.T) {
		for _, shards := range [][]string{nil, {"-80", "80-"}} {
			tc := newTestCoord(t)
			tc.shards = map[string][]string{constants.DefaultTableGroup: shards}
			_, err := create(tc, "", "")
			require.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err), "%v", err)
			require.ErrorContains(t, err, fmt.Sprintf("has %d active shards", len(shards)))
			require.Empty(t, tc.store.migs)
		}
	})
	t.Run("a catalog read error is returned", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.shardsErr = errors.New("catalog down")
		_, err := create(tc, "", "")
		require.ErrorContains(t, err, "catalog down")
		require.Empty(t, tc.store.migs)
	})
}

// TestCreateMigration_ConnectionOwnership is the regression test for the HIGH
// finding this check guards against: a named connection carries no ACL of its
// own, so without it any caller that passes the gateway's CanCreateMigration
// gate could name any connection on the shard and ride its stored credentials
// into a target table the caller does own, reading another operator's source
// data without ever holding that source's own credentials.
func TestCreateMigration_ConnectionOwnership(t *testing.T) {
	t.Run("a caller lacking usage on the connection's owner is rejected, without revealing whether the connection exists", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("role \"mallory\" lacks privilege to use this connection")
		_, err := tc.c.CreateMigration(context.Background(), CreateParams{
			SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"}, CallerRole: "mallory",
		})
		require.EqualError(t, err, `connection "src" does not exist`, "must not leak that the connection exists but is merely unauthorized")
		require.Equal(t, "mallory", tc.tgt.lastCallerRole)
		require.Equal(t, "alice", tc.tgt.lastOwnerRole)
		require.Empty(t, tc.store.migs, "nothing must be recorded once ownership is refused")
	})

	t.Run("the connection's own owner may use it", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.src.resolved = []string{"public.orders"}
		_, err := tc.c.CreateMigration(context.Background(), CreateParams{
			SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"}, CallerRole: "alice",
		})
		require.NoError(t, err)
	})

	t.Run("an empty CallerRole (CLI/multiadmin path) skips the check entirely", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")
		tc.src.resolved = []string{"public.orders"}
		_, err := tc.c.CreateMigration(context.Background(), CreateParams{
			SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"},
		})
		require.NoError(t, err)
		require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
	})

	t.Run("an empty OwnerRole (a connection predating this check) skips it too", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")
		tc.src.resolved = []string{"public.orders"}
		_, err := tc.c.CreateMigration(context.Background(), CreateParams{
			SourceTableGroup: testSourceTableGroup, TargetDatabase: "app", Tables: []string{"*"}, CallerRole: "mallory",
		})
		require.NoError(t, err)
		require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
	})
}

func TestStartMigration_RunSetupErrorMarksFailed(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCreated})
	tc.tgt.createSubErr = errors.New("subscription blew up")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionImport, ActivateOptions{})
	require.ErrorContains(t, err, "subscription blew up")
	require.Equal(t, PhaseFailed, tc.store.migs[testMigID].Phase, "a runSetup failure must record FAILED")
	require.Contains(t, tc.store.migs[testMigID].LastError, "subscription blew up")
}

func TestStartMigration_SuccessReachesImporting(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCreated})
	tc.tgt.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 1} // caught up

	proj, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err)
	require.Equal(t, PhaseImporting, proj.Phase, "a caught-up subscription must advance COPYING -> IMPORTING")
	// runSetup must have created the publication (source) and subscription (target).
	require.Contains(t, tc.log, "source.CreatePublication")
	require.Contains(t, tc.log, "target.CreateSubscription")
	require.Contains(t, tc.log, "target.DropTables") // schema copy path (not skipped)

	// DisableUserTriggers must run between the schema copy landing and the
	// subscription that would start applying rows under
	// session_replication_role=replica — see its doc comment for the attack
	// this closes (a source trigger otherwise firing, in any mode, with the
	// target admin's privileges). DropUserCheckConstraints, DropUserDomainChecks,
	// DisableUserRewriteRules, DropUserExpressionIndexes, and
	// DropUserGeneratedColumns close the same vector for CHECK constraints,
	// domain CHECK constraints, rewrite rules, expression/partial indexes,
	// and generated columns respectively.
	applySchema := logIndex(tc.log, "target.ApplySchema")
	disableTriggers := logIndex(tc.log, "target.DisableUserTriggers")
	dropChecks := logIndex(tc.log, "target.DropUserCheckConstraints")
	dropDomainChecks := logIndex(tc.log, "target.DropUserDomainChecks")
	disableRules := logIndex(tc.log, "target.DisableUserRewriteRules")
	dropExprIndexes := logIndex(tc.log, "target.DropUserExpressionIndexes")
	dropGeneratedCols := logIndex(tc.log, "target.DropUserGeneratedColumns")
	createSub := logIndex(tc.log, "target.CreateSubscription")
	require.NotEqual(t, -1, disableTriggers, "triggers must be disabled after every schema copy")
	require.NotEqual(t, -1, dropChecks, "check constraints must be dropped after every schema copy")
	require.NotEqual(t, -1, dropDomainChecks, "domain check constraints must be dropped after every schema copy")
	require.NotEqual(t, -1, disableRules, "rewrite rules must be disabled after every schema copy")
	require.NotEqual(t, -1, dropExprIndexes, "expression/partial indexes must be dropped after every schema copy")
	require.NotEqual(t, -1, dropGeneratedCols, "generated columns must be dropped after every schema copy")
	require.Less(t, applySchema, disableTriggers, "triggers can only be disabled once the schema (and its triggers) exist")
	require.Less(t, applySchema, dropChecks, "check constraints can only be dropped once the schema (and its constraints) exist")
	require.Less(t, applySchema, dropDomainChecks, "domain check constraints can only be dropped once the schema (and its domains) exist")
	require.Less(t, applySchema, disableRules, "rewrite rules can only be disabled once the schema (and its rules) exist")
	require.Less(t, applySchema, dropExprIndexes, "expression/partial indexes can only be dropped once the schema (and its indexes) exist")
	require.Less(t, applySchema, dropGeneratedCols, "generated columns can only be dropped once the schema (and its columns) exist")
	require.Less(t, disableTriggers, createSub, "triggers must be disabled before the subscription can apply any row")
	require.Less(t, dropChecks, createSub, "check constraints must be dropped before the subscription can apply any row")
	require.Less(t, dropDomainChecks, createSub, "domain check constraints must be dropped before the subscription can apply any row")
	require.Less(t, disableRules, createSub, "rewrite rules must be disabled before the subscription can apply any row")
	require.Less(t, dropExprIndexes, createSub, "expression/partial indexes must be dropped before the subscription can apply any row")
	require.Less(t, dropGeneratedCols, createSub, "generated columns must be dropped before the subscription can apply any row")
}

// TestStartMigration_ChecksDropPrivilegeBeforeDropTables is the regression
// test for the HIGH finding this ordering guards against: CheckDropPrivilege
// must run, and must run before the admin pool drops anything, so a caller
// who only passed the gateway's CanCreateMigration gate (database CREATE +
// pg_create_subscription, not ownership of these specific tables) cannot have
// an existing target table it does not own destroyed via DropTables.
func TestStartMigration_ChecksDropPrivilegeBeforeDropTables(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCreated})
	tc.tgt.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 1}

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionImport,
		ActivateOptions{CallerRole: "app"})
	require.NoError(t, err)

	checkPriv := logIndex(tc.log, "target.CheckDropPrivilege")
	dropTables := logIndex(tc.log, "target.DropTables")
	require.NotEqual(t, -1, checkPriv, "CheckDropPrivilege must run")
	require.Less(t, checkPriv, dropTables, "the privilege check must run before DropTables, not after")
	require.Equal(t, "app", tc.tgt.lastCallerRole, "ActivateOptions.CallerRole must reach the check")
}

// TestStartMigration_DropPrivilegeErrorMarksFailed is the regression test for
// the HIGH finding this guards against: a CheckDropPrivilege rejection must
// abort setup before DropTables ever runs, not merely get logged or ignored.
func TestStartMigration_DropPrivilegeErrorMarksFailed(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCreated})
	tc.tgt.checkDropPrivilegeErr = errors.New("role \"app\" lacks DROP privilege on existing target table(s): public.orders")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionImport,
		ActivateOptions{CallerRole: "app"})
	require.ErrorContains(t, err, "lacks DROP privilege")
	require.NotContains(t, tc.log, "target.DropTables", "a rejected privilege check must never reach DropTables")
	require.Equal(t, PhaseFailed, tc.store.migs[testMigID].Phase)
}

// TestStartMigration_SkipSchemaCopy is also the regression test for the HIGH
// finding that the sanitizers must run even when SkipSchemaCopy bypasses
// ApplySchema: a caller who owns the pre-existing target table can install
// its own trigger/constraint/rule/index before the migration starts, and the
// subscription's apply worker still runs as the admin/superuser role that
// owns the subscription regardless of who created the table or what is on
// it — so skipping the sanitizers here would let that object fire with
// elevated privilege once replicated rows arrive, same as the ApplySchema
// case the sanitizers were originally written for.
func TestStartMigration_SkipSchemaCopy(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCreated, SkipSchemaCopy: true})
	tc.tgt.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 1}

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionImport, ActivateOptions{CallerRole: "app"})
	require.NoError(t, err)
	require.NotContains(t, tc.log, "target.DropTables", "SkipSchemaCopy must bypass the drop/apply schema step")
	require.NotContains(t, tc.log, "target.ApplySchema")
	require.Contains(t, tc.log, "target.DisableUserTriggers", "the table predates this migration, but its apply worker still runs as admin regardless of who created the table or its triggers")
	require.Contains(t, tc.log, "target.DropUserCheckConstraints", "same reasoning as DisableUserTriggers, for CHECK constraints")
	require.Contains(t, tc.log, "target.DropUserDomainChecks", "same reasoning as DisableUserTriggers, for domain CHECK constraints")
	require.Contains(t, tc.log, "target.DisableUserRewriteRules", "same reasoning as DisableUserTriggers, for rewrite rules")
	require.Contains(t, tc.log, "target.DropUserExpressionIndexes", "same reasoning as DisableUserTriggers, for expression/partial indexes")
	require.Contains(t, tc.log, "target.DropUserGeneratedColumns", "same reasoning as DisableUserTriggers, for generated columns")
	require.Contains(t, tc.log, "target.CheckDropPrivilege", "the privilege check must still run: the subscription below writes into these tables via the admin pool regardless of whether schema copy ran")
}

// TestStartMigration_SkipSchemaCopyStillChecksDropPrivilege is the regression
// test for the HIGH finding this guards against: with SkipSchemaCopy=true,
// CheckDropPrivilege was previously skipped entirely (it lived inside the
// `if !m.SkipSchemaCopy` block alongside DropTables), letting a caller who
// only passed the gateway's CanCreateMigration gate — not ownership of these
// specific tables — have the subscription stream source writes into a
// pre-existing target table it does not own, via the superuser admin pool. A
// rejected privilege check must abort setup before CreateSubscription ever
// runs, exactly as it already does on the non-skip path.
func TestStartMigration_SkipSchemaCopyStillChecksDropPrivilege(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCreated, SkipSchemaCopy: true})
	tc.tgt.checkDropPrivilegeErr = errors.New("role \"app\" lacks DROP privilege on existing target table(s): public.orders")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionImport,
		ActivateOptions{CallerRole: "app"})
	require.ErrorContains(t, err, "lacks DROP privilege")
	require.NotContains(t, tc.log, "target.CreateSubscription", "a rejected privilege check must never reach CreateSubscription")
	require.Equal(t, PhaseFailed, tc.store.migs[testMigID].Phase)
}

// TestSetMigrationDirection_ConnectionOwnership is the regression test for the
// HIGH finding this check guards against: a migration is addressed by id/name
// alone, so a caller that merely passes the gateway's CanCreateMigration gate
// could otherwise flip another operator's migration to EXPORT (or trigger its
// not-yet-started IMPORT setup), reusing that migration's connection
// credentials for replication it was never authorized to drive.
func TestSetMigrationDirection_ConnectionOwnership(t *testing.T) {
	t.Run("a non-owning caller is rejected before switching to EXPORT", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.c.now = time.Now // readiness gate needs a real advancing clock
		m := tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("role \"mallory\" lacks privilege to use this connection")
		tc.src.lagPresent = true
		tc.tgt.subExists = true

		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport,
			ActivateOptions{CallerRole: "mallory", MaxLagBytes: 1024, WaitTimeout: time.Second})
		require.ErrorIs(t, err, ErrNotFound, "must not leak that the migration exists but is merely unauthorized")
		require.NotContains(t, tc.log, "target.CreatePublication", "a rejected ownership check must never reach the switch")
		require.Equal(t, PhaseImporting, tc.store.migs[testMigID].Phase, "a rejected switch must not change phase")
	})

	t.Run("the connection's own owner may switch to EXPORT", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.c.now = time.Now
		m := tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.src.lagPresent = true
		tc.tgt.subExists = true

		proj, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport,
			ActivateOptions{CallerRole: "alice", MaxLagBytes: 1024, WaitTimeout: time.Second})
		require.NoError(t, err)
		require.Equal(t, PhaseExporting, proj.Phase)
	})

	t.Run("ownership revoked during the readiness wait is caught on re-check", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.c.now = time.Now
		m := tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipAllow = map[string]bool{"alice": true}
		tc.src.lagPresent = true
		tc.tgt.subExists = true
		// c.mu is released for the readiness wait; simulate the connection's
		// ownership changing (e.g. DropConnection + re-create under a new
		// owner) in that window, right as the wait is about to succeed.
		tc.src.onReplicationLag = func() {
			tc.tgt.checkConnectionOwnershipAllow = map[string]bool{}
		}

		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport,
			ActivateOptions{CallerRole: "alice", MaxLagBytes: 1024, WaitTimeout: time.Second})
		require.ErrorIs(t, err, ErrNotFound, "must not leak that the migration exists but is merely unauthorized")
		require.NotContains(t, tc.log, "target.CreatePublication", "a rejected re-check must never reach the switch")
		require.Equal(t, PhaseImporting, tc.store.migs[testMigID].Phase, "a rejected switch must not change phase")
	})

	t.Run("a non-owning caller is rejected before a not-yet-started IMPORT runs setup", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseCreated})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("role \"mallory\" lacks privilege to use this connection")

		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionImport,
			ActivateOptions{CallerRole: "mallory"})
		require.ErrorIs(t, err, ErrNotFound, "must not leak that the migration exists but is merely unauthorized")
		require.NotContains(t, tc.log, "target.CreateSubscription", "a rejected ownership check must never reach setup")
		require.Equal(t, PhaseCreated, tc.store.migs[testMigID].Phase, "a rejected start must not advance or fail the phase")
	})

	t.Run("an empty CallerRole (CLI/multiadmin path) skips the check entirely", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.c.now = time.Now
		m := tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")
		tc.src.lagPresent = true
		tc.tgt.subExists = true

		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport,
			ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
		require.NoError(t, err)
		require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
	})

	t.Run("an empty OwnerRole (a connection predating this check) skips it too", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.c.now = time.Now
		m := tc.seed(&Migration{Phase: PhaseImporting})
		tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")
		tc.src.lagPresent = true
		tc.tgt.subExists = true

		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport,
			ActivateOptions{CallerRole: "mallory", MaxLagBytes: 1024, WaitTimeout: time.Second})
		require.NoError(t, err)
		require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
	})
}

func TestDrop_CompletingResume(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCompleting, Direction: DirectionImport})
	_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{})
	require.NoError(t, err)
	require.Equal(t, []int64{testMigID}, tc.store.deletes, "a COMPLETING drop must finish teardown and delete the row")
	require.Contains(t, tc.log, "target.DropSubscription", "IMPORT teardown drops the target subscription")
}

func TestDrop_NotStartedRequiresForce(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCreated})
	_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{})
	require.ErrorContains(t, err, "has not started")
}

func TestDrop_NotCaughtUpRequiresWait(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCopying})
	tc.tgt.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 0} // not caught up
	_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{})
	require.ErrorContains(t, err, "not caught up")
}

func TestDrop_WaitTimeout(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCopying})
	tc.tgt.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 0} // never catches up
	_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{Wait: true, WaitTimeout: 20 * time.Millisecond})
	require.ErrorContains(t, err, "timed out waiting")
}

func TestDrop_ForceSkipsDrain(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseImporting})
	_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{Force: true})
	require.NoError(t, err)
	require.Equal(t, []int64{testMigID}, tc.store.deletes)
	require.NotContains(t, tc.log, "source.SetReadOnly(true)", "force must skip the drain barrier")
}

func TestDrop_GracefulImportSuccess(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseImporting})
	_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{})
	require.NoError(t, err)
	require.Equal(t, []int64{testMigID}, tc.store.deletes)
	require.Contains(t, tc.log, "target.DropSubscription")
}

func TestDrop_GracefulImportSoftQuiesce(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
	_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{})
	require.NoError(t, err)
	// A graceful drop leaves the source a standalone primary, so it uses the soft
	// quiesce: read-only only, never terminating or fencing the app's own backends.
	require.Contains(t, tc.log, "source.SetReadOnly(true)", "graceful drop still drains read-only")
	require.NotContains(t, tc.log, "source.TerminateClientBackends", "graceful drop must not cut the app's backends")
	require.NotContains(t, tc.log, "source.RevokeConnect", "graceful drop must not fence the app roles")
	require.NotContains(t, tc.log, "source.GrantConnect",
		"nothing was ever revoked for this migration, so teardown must not grant CONNECT a role may have been denied for an unrelated reason")
}

func TestDrop_LegacyExportPreservesSourceACL(t *testing.T) {
	tc := newTestCoord(t)
	// The schema upgrade defaults PublicHadConnect to true without a snapshot.
	m := tc.seed(&Migration{Phase: PhaseExporting, PublicHadConnect: true})

	_, err := tc.c.DropMigration(context.Background(), Ref{ID: m.ID}, DropOptions{Force: true})
	require.NoError(t, err)
	require.Equal(t, []int64{m.ID}, tc.store.deletes)
	require.Contains(t, tc.log, "source.DropSubscription")
	require.Contains(t, tc.log, "target.DropPublication")
	require.NotContains(t, tc.log, "source.GrantConnect")
	require.NotContains(t, tc.log, "source.RevokeConnect")
}

func TestDrop_GracefulDrainFailureRestoresPhase(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseExporting})
	tc.tgt.waitSlotErr = errors.New("slot never confirmed") // EXPORT drains via the target slot
	_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{})
	require.ErrorContains(t, err, "drain before dropping")
	require.Equal(t, PhaseExporting, tc.store.migs[testMigID].Phase, "a failed drain must restore the streaming phase")
	require.Empty(t, tc.store.deletes, "a failed drain must not delete the migration")
}

func TestDrop_CompletingUpdateErrorPropagates(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseImporting})
	tc.store.updateErr = errors.New("update rejected") // the COMPLETING commit fails
	_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{})
	require.ErrorContains(t, err, "update rejected")
}

// TestDropMigration_ConnectionOwnership is the regression test for the
// MEDIUM finding this check guards against: DropMigrationRequest.caller_role
// already existed and was documented as gating an ownership check, but
// nothing actually read it, so any caller that merely passed the gateway's
// CanCreateMigration gate could name and abort another operator's migration.
// Migrations carry no owner of their own; ownership is derived from the
// migration's connection, the same model CreateMigration's check uses.
func TestDropMigration_ConnectionOwnership(t *testing.T) {
	t.Run("a non-owning caller is rejected", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("role \"mallory\" lacks privilege to use this connection")

		_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{CallerRole: "mallory"})
		require.ErrorIs(t, err, ErrNotFound, "must not leak that the migration exists but is merely unauthorized")
		require.Empty(t, tc.store.deletes, "a rejected ownership check must not delete the migration")
	})

	t.Run("the connection's own owner may drop it", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"

		_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{CallerRole: "alice"})
		require.NoError(t, err)
		require.Equal(t, []int64{testMigID}, tc.store.deletes)
	})

	t.Run("an empty CallerRole (CLI/multiadmin path) skips the check entirely", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")

		_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{})
		require.NoError(t, err)
		require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
	})

	t.Run("an empty OwnerRole (a connection predating this check) skips it too", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseImporting})
		tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")

		_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{CallerRole: "mallory"})
		require.NoError(t, err)
		require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
	})
}

func TestSetDirection_Invalid(t *testing.T) {
	tc := newTestCoord(t)
	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, Direction("SIDEWAYS"), ActivateOptions{})
	require.ErrorContains(t, err, "invalid direction")
}

func TestSetDirection_NoOp(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseImporting})
	proj, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err)
	require.Equal(t, PhaseImporting, proj.Phase)
	require.Equal(t, 0, tc.store.updates, "a no-op direction set must not write")
}

func TestSetDirection_ConflictingSwitchInProgress(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseSwitchingToExport})
	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionImport, ActivateOptions{})
	require.ErrorContains(t, err, "already in progress")
}

func TestSetDirection_ExportNotConfigured(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.targetConnInfo = nil
	tc.seed(&Migration{Phase: PhaseImporting})
	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionExport, ActivateOptions{})
	require.ErrorContains(t, err, "EXPORT direction is not configured")
}

func TestSetDirection_ExportSourceCannotSubscribe(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.info = &SourceInfo{ServerVersionNum: 150000, CanCreateSubscription: false}
	tc.seed(&Migration{Phase: PhaseImporting})
	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionExport, ActivateOptions{})
	require.ErrorContains(t, err, "cannot switch to EXPORT")
}

func TestSetDirection_NotStreaming(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCopying})
	tc.tgt.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 0}
	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionExport, ActivateOptions{})
	require.ErrorContains(t, err, "must be caught up")
}

func TestActivate_ImportToExportFullSwitch(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = time.Now // readiness gate needs a real advancing clock
	m := tc.seed(&Migration{Phase: PhaseImporting})
	tc.src.lagPresent = true
	tc.src.lag = 0          // ready immediately
	tc.tgt.subExists = true // the import subscription is live (drives currentLinkLive + drain)

	proj, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
	require.NoError(t, err)
	require.Equal(t, PhaseExporting, proj.Phase)
	require.Contains(t, tc.log, "target.CreatePublication", "EXPORT makes the target the publisher")
	require.Contains(t, tc.log, "target.CreateLogicalSlot", "the reverse slot is pre-created on the target")
	require.Contains(t, tc.log, "source.CreateSubscription", "the reverse subscription is established on the source")
}

// logIndex returns the position of the first log entry equal to want, or -1.
func logIndex(log []string, want string) int {
	for i, e := range log {
		if e == want {
			return i
		}
	}
	return -1
}

func TestActivate_HardQuiesceFencesRolesAndTerminates(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = time.Now
	m := tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
	tc.src.lagPresent = true
	tc.src.lag = 0
	tc.tgt.subExists = true

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
	require.NoError(t, err)

	// The hard quiesce fences the named roles and cuts live client backends, and both
	// must happen before the switch tears the import link down (source.DropPublication).
	revoke := logIndex(tc.log, "source.RevokeConnect")
	terminate := logIndex(tc.log, "source.TerminateClientBackends")
	dropPub := logIndex(tc.log, "source.DropPublication")
	require.NotEqual(t, -1, revoke, "activate must revoke CONNECT from the fenced roles")
	require.NotEqual(t, -1, terminate, "activate must terminate live source client backends")
	require.NotEqual(t, -1, dropPub)
	require.Less(t, revoke, dropPub, "the fence must precede the switch")
	require.Less(t, terminate, dropPub, "the write-cut must precede the switch")
}

func TestActivate_BarrierProtectsCutoverOrdering(t *testing.T) {
	const barrier = "0/B4221E"

	newCoord := func(t *testing.T) (*testCoord, *Migration) {
		tc := newTestCoord(t)
		tc.c.now = time.Now
		m := tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
		tc.src.lagPresent = true
		tc.src.currentLSN = "0/A0"
		tc.src.barrierLSN = barrier
		tc.tgt.subExists = true
		return tc, m
	}
	activate := func(tc *testCoord, m *Migration) error {
		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
		return err
	}

	t.Run("slot confirms the exact barrier before the forward subscription is dropped", func(t *testing.T) {
		tc, m := newCoord(t)
		require.NoError(t, activate(tc, m))

		terminate := logIndex(tc.log, "source.TerminateClientBackends")
		emit := logIndex(tc.log, "source.BarrierLSN")
		confirm := logIndex(tc.log, "source.WaitSlotConfirmed("+barrier+")")
		drop := logIndex(tc.log, "target.DropSubscription")
		require.NotEqual(t, -1, terminate, "backends must be terminated")
		require.NotEqual(t, -1, emit, "the barrier must be emitted")
		require.NotEqual(t, -1, confirm, "the slot must confirm the emitted barrier, not the write position")
		require.NotEqual(t, -1, drop, "the forward subscription must be dropped")
		require.Less(t, terminate, emit, "the barrier must be taken after the write-cut")
		require.Less(t, emit, confirm)
		require.Less(t, confirm, drop, "the forward subscription must not be dropped before the barrier is confirmed")
	})

	t.Run("an unconfirmed barrier keeps the forward subscription", func(t *testing.T) {
		tc, m := newCoord(t)
		tc.src.waitSlotErr = errors.New("slot never confirmed")
		require.Error(t, activate(tc, m))
		require.NotEqual(t, -1, logIndex(tc.log, "source.WaitSlotConfirmed("+barrier+")"))
		require.NotContains(t, tc.log, "target.DropSubscription")
	})

	t.Run("a failed barrier emit never waits on the slot", func(t *testing.T) {
		tc, m := newCoord(t)
		tc.src.barrierLSNErr = errors.New("emit failed")
		tc.src.barrierLSN = barrier
		require.Error(t, activate(tc, m))
		for _, e := range tc.log {
			require.NotContains(t, e, "source.WaitSlotConfirmed")
		}
		require.NotContains(t, tc.log, "target.DropSubscription")
	})
}

// TestActivate_RevokeQueriesAndPersistsPublicHadConnect covers the finding this
// test guards against: GrantConnect at a later rollback/teardown must only
// restore PUBLIC's CONNECT when PUBLIC genuinely had it before this
// migration's ACTIVATE cutover revoked it — never when an operator had
// already locked PUBLIC out as a hardening measure. That requires querying
// and persisting the source's actual PUBLIC CONNECT state at revoke time,
// before the revoke overwrites it.
func TestActivate_RevokeQueriesAndPersistsPublicHadConnect(t *testing.T) {
	t.Run("PUBLIC already lacked CONNECT", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.c.now = time.Now
		m := tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
		tc.src.lagPresent = true
		tc.tgt.subExists = true
		tc.src.publicHasConnect = false

		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
		require.NoError(t, err)
		require.Contains(t, tc.log, "source.PublicHasConnect", "the hard quiesce must query PUBLIC's current state before revoking")
		require.False(t, m.PublicHadConnect, "must persist that PUBLIC never had CONNECT")
	})

	t.Run("PUBLIC had CONNECT", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.c.now = time.Now
		m := tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
		tc.src.lagPresent = true
		tc.tgt.subExists = true
		tc.src.publicHasConnect = true

		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
		require.NoError(t, err)
		require.True(t, m.PublicHadConnect, "must persist that PUBLIC had CONNECT")
	})

	t.Run("no quiesce roles still queries and revokes PUBLIC", func(t *testing.T) {
		// Regression test for the finding this guards against: PUBLIC normally
		// holds CONNECT whether or not any QuiesceRoles are configured, and
		// default_transaction_read_only is a USERSET GUC a reconnecting client
		// can override with BEGIN READ WRITE — so an empty QuiesceRoles must
		// not leave the hard quiesce's barrier open to every other role.
		tc := newTestCoord(t)
		tc.c.now = time.Now
		m := tc.seed(&Migration{Phase: PhaseImporting}) // no QuiesceRoles
		tc.src.lagPresent = true
		tc.tgt.subExists = true
		tc.src.publicHasConnect = true

		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
		require.NoError(t, err)
		require.Contains(t, tc.log, "source.PublicHasConnect", "PUBLIC's state must still be queried before revoking it")
		require.Contains(t, tc.log, "source.RevokeConnect", "PUBLIC must still be revoked even with no named roles to fence")
		require.True(t, m.PublicHadConnect)
		require.True(t, m.QuiesceApplied, "a hard quiesce ran, regardless of QuiesceRoles being empty")
	})
}

// TestActivate_RevokeQueriesAndPersistsQuiesceRoleConnLimits covers the finding
// this guards against: REVOKE CONNECT alone does not fence a role that
// inherits CONNECT from an ancestor group role, so RevokeConnect additionally
// caps each quiesce role's CONNECTION LIMIT to 0 (enforced by Postgres at
// authentication time, independent of the privilege-inheritance chain). The
// role's original limit must be queried and persisted before it is zeroed, so
// an operator-set custom limit (not just the default -1/unlimited) is restored
// correctly later.
func TestActivate_RevokeQueriesAndPersistsQuiesceRoleConnLimits(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = time.Now
	m := tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app", "reporting"}})
	tc.src.lagPresent = true
	tc.tgt.subExists = true
	tc.src.roleConnLimits = map[string]int32{"app": 5, "reporting": -1}
	tc.src.rolesHadConnect = map[string]bool{"app": true, "reporting": false}

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
	require.NoError(t, err)
	require.Contains(t, tc.log, "source.RoleConnLimits", "the hard quiesce must query each role's current limit before zeroing it")
	require.Equal(t, map[string]int32{"app": 5, "reporting": -1}, m.QuiesceRoleConnLimits, "must persist the pre-revoke limits, not assume -1/unlimited")
	require.Contains(t, tc.log, "source.RolesHadConnect", "the hard quiesce must query each role's prior direct CONNECT grant before revoking it")
	require.Equal(t, map[string]bool{"app": true, "reporting": false}, m.QuiesceRolesHadConnect, "must persist which roles genuinely had a personal grant, not assume all of them did")
}

// TestDrainCurrent_PersistsRestoreStateBeforeRevoke is the regression test for
// the finding this guards against: PublicHadConnect/QuiesceRoleConnLimits used
// to live only on the in-memory Migration struct until the whole switch's own
// store.Update ran at the very end (after switchTo too) — even though
// RevokeConnect, a live and hard-to-reverse mutation on the source, runs
// immediately after they're captured. A crash in that window (revoke already
// applied for real, but before the switch's own final persist) would lose the
// only record of what GrantConnect's later rollback/teardown should restore:
// it would then re-grant PUBLIC incorrectly (or not at all) and reset each
// role's connection limit to a hardcoded default instead of its real prior
// value. The store must already reflect both fields the moment the hard
// quiesce captures them — before RevokeConnect runs, not after the switch.
func TestDrainCurrent_PersistsRestoreStateBeforeRevoke(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
	tc.src.publicHasConnect = true
	tc.src.roleConnLimits = map[string]int32{"app": 7}
	tc.src.rolesHadConnect = map[string]bool{"app": true}

	_, err := tc.c.drainCurrent(context.Background(), m, DirectionImport, true)
	require.NoError(t, err)

	// fakeStore.Update shares m's pointer with the store (no copy), so reading
	// the stored fields back would pass even without a real persist — asserting
	// on the update counter is what actually proves store.Update was called,
	// not just that the in-memory struct was mutated.
	require.GreaterOrEqual(t, tc.store.updates, 1,
		"drainCurrent's hard quiesce must call store.Update itself, before RevokeConnect runs — not rely on a later caller to persist")
	require.True(t, m.PublicHadConnect)
	require.Equal(t, map[string]int32{"app": 7}, m.QuiesceRoleConnLimits)
	require.Equal(t, map[string]bool{"app": true}, m.QuiesceRolesHadConnect)
}

// TestDrainCurrent_ResumedHardQuiesceKeepsCapturedState guards a crash-resumed
// switch: once QuiesceApplied is set, the revoke already ran, so re-querying the
// live (already-revoked) state must not overwrite the persisted pre-revoke record.
func TestDrainCurrent_ResumedHardQuiesceKeepsCapturedState(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{
		Phase:                  PhaseImporting,
		QuiesceRoles:           []string{"app"},
		QuiesceApplied:         true,
		PublicHadConnect:       true,
		QuiesceRoleConnLimits:  map[string]int32{"app": 7},
		QuiesceRolesHadConnect: map[string]bool{"app": true},
	})
	tc.src.publicHasConnect = false // live state after the earlier revoke
	tc.src.roleConnLimits = map[string]int32{"app": 0}
	tc.src.rolesHadConnect = map[string]bool{"app": false}

	_, err := tc.c.drainCurrent(context.Background(), m, DirectionImport, true)
	require.NoError(t, err)

	require.NotContains(t, tc.log, "source.PublicHasConnect", "a resumed hard quiesce must not re-capture")
	require.Contains(t, tc.log, "source.RevokeConnect", "the idempotent revoke still runs on resume")
	unlock := logIndex(tc.log, "source.setSessionReadOnly(false)")
	revoke := logIndex(tc.log, "source.RevokeConnect")
	require.NotEqual(t, -1, unlock, "a resumed connection inherits the cluster-wide read-only default and needs a session override")
	require.Less(t, unlock, revoke, "the session must be writable before the REVOKE runs")
	require.True(t, m.PublicHadConnect)
	require.Equal(t, map[string]int32{"app": 7}, m.QuiesceRoleConnLimits)
	require.Equal(t, map[string]bool{"app": true}, m.QuiesceRolesHadConnect)
}

// TestDrainCurrent_RevalidatesQuiesceRolesBeforeRevoke guards a role that was
// dropped, renamed, or made a superuser between CREATE and ACTIVATE: the
// cutover must fail before anything is revoked, not mid-way with the source
// partially fenced.
func TestDrainCurrent_RevalidatesQuiesceRolesBeforeRevoke(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
	tc.src.checkRolesErr = errors.New("source quiesce role(s) do not exist: app")

	_, err := tc.c.drainCurrent(context.Background(), m, DirectionImport, true)
	require.ErrorContains(t, err, "do not exist")
	require.NotContains(t, tc.log, "source.RevokeConnect", "nothing may be revoked for an invalid role")
	require.False(t, m.QuiesceApplied, "no restore state may be persisted for a revoke that never ran")
}

// TestDrainCurrent_HardQuiesceStepFailures: every step before the barrier must
// abort the drain with its own error and must not go on to terminate backends
// or capture an LSN.
func TestDrainCurrent_HardQuiesceStepFailures(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		name  string
		setup func(tc *testCoord)
	}{
		{"read PUBLIC CONNECT", func(tc *testCoord) { tc.src.publicHasConnectErr = boom }},
		{"read role connection limits", func(tc *testCoord) { tc.src.roleConnLimitsErr = boom }},
		{"read role CONNECT grants", func(tc *testCoord) { tc.src.rolesHadConnectErr = boom }},
		{"persist restore state", func(tc *testCoord) { tc.store.updateErr = boom }},
		{"session read-only override", func(tc *testCoord) { tc.src.setSessionROErr = boom }},
		{"revoke CONNECT", func(tc *testCoord) { tc.src.revokeConnectErr = boom }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCoord(t)
			m := c.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
			tc.setup(c)

			_, err := c.c.drainCurrent(context.Background(), m, DirectionImport, true)
			require.ErrorIs(t, err, boom)
			require.NotContains(t, c.log, "source.TerminateClientBackends")
		})
	}
}

// TestDeactivate_ClearsQuiesceAppliedAfterRestore: a completed rollback ends the
// quiesce, so the next cutover must capture a fresh snapshot and re-validate
// the roles instead of reusing the first cycle's, and a later teardown must not
// restore the already-restored state again.
func TestDeactivate_ClearsQuiesceAppliedAfterRestore(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.drainForImport = func(context.Context) error { return nil }
	m := tc.seed(&Migration{
		Phase: PhaseExporting, QuiesceRoles: []string{"app"}, QuiesceApplied: true,
		PublicHadConnect: true, QuiesceRolesHadConnect: map[string]bool{"app": true},
	})
	tc.src.subExists = true

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err)
	require.False(t, m.QuiesceApplied, "a successful restore ends the quiesce")

	// The next hard quiesce captures the source's current state again.
	tc.log = nil
	tc.src.publicHasConnect = false
	_, err = tc.c.drainCurrent(context.Background(), m, DirectionImport, true)
	require.NoError(t, err)
	require.Contains(t, tc.log, "source.PublicHasConnect")
	require.False(t, m.PublicHadConnect, "the fresh snapshot replaces the first cycle's")
	require.True(t, m.QuiesceApplied)
}

// TestDeactivate_GrantConnectFailureRollsForward guards a restore failure after
// the switch already reconfigured replication: the migration must not be marked
// FAILED, and the failure must be journaled so a still-fenced role is visible.
func TestDeactivate_GrantConnectFailureRollsForward(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.drainForImport = func(context.Context) error { return nil }
	m := tc.seed(&Migration{Phase: PhaseExporting, QuiesceRoles: []string{"app"}, QuiesceRolesHadConnect: map[string]bool{"app": true}, QuiesceApplied: true})
	tc.src.subExists = true
	tc.src.grantConnectErr = errors.New("role \"app\" does not exist")

	proj, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err)
	require.Equal(t, PhaseImporting, proj.Phase)
	require.NotEqual(t, PhaseFailed, m.Phase)
	require.True(t, m.QuiesceApplied, "a failed restore keeps the snapshot, so a teardown can retry it")
	require.Contains(t, tc.store.journalEvents(m.ID), JournalEventQuiesceRestoreFailed)
}

func TestActivate_HardQuiesceWithoutRolesStillTerminates(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = time.Now
	m := tc.seed(&Migration{Phase: PhaseImporting}) // no QuiesceRoles
	tc.src.lagPresent = true
	tc.src.lag = 0
	tc.tgt.subExists = true

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
	require.NoError(t, err)
	require.Contains(t, tc.log, "source.TerminateClientBackends", "terminate is unconditional at the ACTIVATE barrier")
	require.Contains(t, tc.log, "source.RevokeConnect", "RevokeConnect must still run to fence PUBLIC, even with no named roles")
	// PUBLIC's CONNECT must stay revoked all the way through the reverse
	// subscription attaching — nothing restores it until a later rollback or
	// teardown, so a successful ACTIVATE must never call GrantConnect.
	require.NotContains(t, tc.log, "source.GrantConnect", "CONNECT must not be restored mid-switch")
}

func TestActivate_TerminateErrorAbortsSwitch(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = time.Now
	m := tc.seed(&Migration{Phase: PhaseImporting})
	tc.src.lagPresent = true
	tc.src.lag = 0
	tc.tgt.subExists = true
	tc.src.terminateErr = errors.New("cannot signal backends")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
	require.ErrorContains(t, err, "cannot signal backends")
	require.NotContains(t, tc.log, "source.DropPublication", "a failed write-cut must not proceed into the switch")
}

// TestActivate_PartialHardQuiesceFailureRestoresConnectOnTeardown is the
// regression test for the MEDIUM finding this guards against: a hard quiesce
// can fail partway through its drainCurrent call — REVOKE CONNECT (and the
// per-role connection-limit cap) already applied, then the very next step,
// SetReadOnly(true), fails (e.g. a non-superuser source account lacking the
// ALTER SYSTEM privilege it needs). The migration is marked FAILED, leaving
// the fenced app roles locked out of the source — unless a later forced drop
// restores them via the IMPORT-direction teardown, not just the
// EXPORT-direction one that only ever runs once ACTIVATE has fully succeeded.
func TestActivate_PartialHardQuiesceFailureRestoresConnectOnTeardown(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = time.Now
	m := tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
	tc.src.lagPresent = true
	tc.src.lag = 0
	tc.tgt.subExists = true
	tc.src.roleConnLimits = map[string]int32{"app": 5}
	tc.src.rolesHadConnect = map[string]bool{"app": true}
	tc.src.setROErr = errors.New("permission denied: must be superuser")
	// The un-fence that follows the failure fails too (say the source went away),
	// so the lock-out survives until the forced drop below.
	tc.src.grantConnectErr = errors.New("connection reset")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
	require.ErrorContains(t, err, "must be superuser")
	require.Contains(t, tc.log, "source.RevokeConnect", "the revoke must have already run before the failing step")
	require.Equal(t, PhaseFailed, m.Phase)
	require.Equal(t, map[string]int32{"app": 5}, m.QuiesceRoleConnLimits, "the pre-revoke limits must still be persisted for the later restore to use")
	require.True(t, m.QuiesceApplied, "a failed un-fence keeps the snapshot so the teardown retries it")
	require.Contains(t, tc.store.journalEvents(m.ID), JournalEventQuiesceRestoreFailed)

	// Clear the injected failures and the call log, then force-drop the now-FAILED
	// migration (force is required: it never reached a caught-up streaming
	// state). teardown's IMPORT-direction branch must restore CONNECT using
	// exactly the persisted state captured above.
	tc.src.setROErr = nil
	tc.src.grantConnectErr = nil
	tc.log = nil
	_, err = tc.c.DropMigration(context.Background(), Ref{ID: m.ID}, DropOptions{Force: true})
	require.NoError(t, err)
	require.Contains(t, tc.log, "source.GrantConnect", "CONNECT revoked by the failed hard quiesce must be restored on teardown")
}

// TestActivate_FailureAfterRevokeUnfencesTheSource: once the revoke has reached
// the source, any later failure of the hard quiesce must give the source back
// (CONNECT and limits restored, read-only lifted) instead of leaving the
// application locked out until someone force-drops the migration.
func TestActivate_FailureAfterRevokeUnfencesTheSource(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		name  string
		setup func(tc *testCoord)
	}{
		{"revoke", func(tc *testCoord) { tc.src.revokeConnectErr = boom }},
		{"set read-only", func(tc *testCoord) { tc.src.setROErr = boom }},
		{"terminate backends", func(tc *testCoord) { tc.src.terminateErr = boom }},
		{"read the LSN", func(tc *testCoord) { tc.src.currentLSNErr = boom }},
		{"wait for the slot", func(tc *testCoord) { tc.src.waitSlotErr = boom }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCoord(t)
			m := c.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
			c.src.roleConnLimits = map[string]int32{"app": 5}
			c.src.rolesHadConnect = map[string]bool{"app": true}
			tc.setup(c)

			_, err := c.c.drainCurrent(context.Background(), m, DirectionImport, true)
			require.ErrorIs(t, err, boom)

			require.Contains(t, c.log, "source.RevokeConnect")
			require.Contains(t, c.log, "source.GrantConnect", "CONNECT is restored when the cutover fails")
			require.Contains(t, c.log, "source.SetReadOnly(false)", "the read-only default is lifted")
			require.False(t, m.QuiesceApplied, "a completed un-fence ends the quiesce")
			require.Equal(t, map[string]int32{"app": 5}, c.src.grantConnectLimits, "the original limits come back")
		})
	}
}

// TestActivate_SwitchFailureAfterTheDrainUnfencesTheSource: the drain can
// succeed and the switch still fail (here, advancing the target's sequences).
// The migration is marked FAILED, and the source must not stay revoked and
// read-only until someone force-drops it.
func TestActivate_SwitchFailureAfterTheDrainUnfencesTheSource(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = time.Now
	m := tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
	tc.src.lagPresent = true
	tc.src.lag = 0
	tc.tgt.subExists = true
	tc.src.roleConnLimits = map[string]int32{"app": 5}
	tc.src.rolesHadConnect = map[string]bool{"app": true}
	tc.tgt.advanceSeqErr = errors.New("sequence advance failed")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})

	require.ErrorContains(t, err, "sequence advance failed")
	require.Equal(t, PhaseFailed, m.Phase)
	require.Contains(t, tc.log, "source.RevokeConnect", "the drain fenced the source first")
	require.Contains(t, tc.log, "source.GrantConnect", "the failed switch gives CONNECT back")
	require.Contains(t, tc.log, "source.SetReadOnly(false)", "and lifts the read-only default")
	require.False(t, m.QuiesceApplied)
}

// TestDeactivate_SwitchFailureDoesNotUnfence: only a switch to EXPORT fences the
// source, so a failing switch back to IMPORT must leave the restore to its own
// path instead of running the un-fence.
func TestDeactivate_SwitchFailureDoesNotUnfence(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.drainForImport = func(context.Context) error { return nil }
	m := tc.seed(&Migration{
		Phase: PhaseExporting, QuiesceRoles: []string{"app"}, QuiesceApplied: true,
		QuiesceRolesHadConnect: map[string]bool{"app": true},
	})
	tc.src.subExists = true
	tc.src.advSeqErr = errors.New("sequence advance failed")

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})

	require.ErrorContains(t, err, "sequence advance failed")
	require.NotContains(t, tc.log, "source.GrantConnect")
	require.True(t, m.QuiesceApplied, "the snapshot is kept for the teardown restore")
}

// TestActivate_FailureBeforeRevokeLeavesTheSourceAlone: a failure before
// anything was revoked has nothing to undo.
func TestActivate_FailureBeforeRevokeLeavesTheSourceAlone(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseImporting, QuiesceRoles: []string{"app"}})
	tc.src.publicHasConnectErr = errors.New("boom")

	_, err := tc.c.drainCurrent(context.Background(), m, DirectionImport, true)
	require.Error(t, err)
	require.NotContains(t, tc.log, "source.GrantConnect")
	require.NotContains(t, tc.log, "source.SetReadOnly(false)")
}

// TestActivate_AlreadyActive_IsNoOp covers the unified verb's symmetric no-op
// case for EXPORT (TestSetDirection_NoOp covers IMPORT): setting a migration
// to the direction it is already in succeeds without error or a store write,
// rather than erroring — this used to be the separate Activate RPC's "already
// active" rejection, deliberately replaced per the consolidated
// SetMigrationDirection's documented behavior ("if the current direction is
// already correct, it is a no-op").
func TestActivate_AlreadyActive_IsNoOp(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseExporting})
	proj, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionExport, ActivateOptions{})
	require.NoError(t, err)
	require.Equal(t, PhaseExporting, proj.Phase)
	require.Equal(t, 0, tc.store.updates, "a no-op direction set must not write")
}

func TestActivate_NotReadyTimeout(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = time.Now
	tc.seed(&Migration{Phase: PhaseImporting})
	tc.src.lagPresent = false // slot not found -> never ready
	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: testMigID}, DirectionExport, ActivateOptions{MaxLagBytes: 1, WaitTimeout: 20 * time.Millisecond})
	require.ErrorIs(t, err, ErrNotReady)
}

func TestDeactivate_LegacyExportPreservesSourceACL(t *testing.T) {
	tc := newTestCoord(t)
	// The schema upgrade defaults PublicHadConnect to true without a snapshot.
	m := tc.seed(&Migration{Phase: PhaseExporting, PublicHadConnect: true})
	tc.src.subExists = true // export subscription live on the source (currentLinkLive + reverse-link no-op)

	proj, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err)
	require.Equal(t, PhaseImporting, proj.Phase)
	require.Contains(t, tc.log, "source.CreatePublication", "IMPORT makes the source the publisher again")
	require.Contains(t, tc.log, "target.DropLogicalSlot", "the reverse slot is dropped on the target")
	require.Contains(t, tc.log, "target.CreateSubscription", "the forward subscription is re-established on the target")
	require.NotContains(t, tc.log, "source.GrantConnect")
	require.NotContains(t, tc.log, "source.RevokeConnect")
}

// TestDeactivate_GrantConnectAfterForwardSubscriptionExists is the regression
// test for the finding this guards against: EXPORT->IMPORT used to restore app
// CONNECT before the forward (source-publishes-again) subscription existed, so a
// reconnecting client could write to the source in the window before that
// subscription's slot anchored a start point to capture it — silently losing the
// write. GrantConnect must not run until target.CreateSubscription has
// succeeded. AdvanceSequences must also precede GrantConnect, so a reconnecting
// write cannot collide with an already-migrated sequence value.
func TestDeactivate_GrantConnectAfterForwardSubscriptionExists(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.drainForImport = func(context.Context) error { return nil }
	m := tc.seed(&Migration{Phase: PhaseExporting, QuiesceApplied: true, QuiesceRoles: []string{"app"}, QuiesceRolesHadConnect: map[string]bool{"app": true}})
	tc.src.subExists = true

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err)

	createSub := logIndex(tc.log, "target.CreateSubscription")
	advanceSeqs := logIndex(tc.log, "source.AdvanceSequences")
	grantConnect := logIndex(tc.log, "source.GrantConnect")
	require.NotEqual(t, -1, createSub, "the forward subscription must be (re-)established")
	require.NotEqual(t, -1, grantConnect, "CONNECT must be restored for the fenced app role")
	require.NotEqual(t, -1, advanceSeqs, "sequences must be advanced before writes resume")
	require.Less(t, createSub, grantConnect,
		"CONNECT must not be restored until the forward subscription exists, or a reconnecting write can land before the slot anchors a capture point and be lost")
	require.Less(t, advanceSeqs, grantConnect,
		"sequences must be advanced before CONNECT is restored, or a reconnecting write can collide with an already-migrated sequence value")
}

func TestDeactivate_DrainsTargetAndRestoresConnect(t *testing.T) {
	tc := newTestCoord(t)
	drained := 0
	tc.c.drainForImport = func(context.Context) error { drained++; return nil }
	m := tc.seed(&Migration{Phase: PhaseExporting, QuiesceApplied: true, QuiesceRoles: []string{"app"}, QuiesceRolesHadConnect: map[string]bool{"app": true}})
	tc.src.subExists = true

	proj, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err)
	require.Equal(t, PhaseImporting, proj.Phase)
	require.Equal(t, 1, drained, "deactivate must drain the pooler to non-serving synchronously before the target becomes a subscriber")
	require.Contains(t, tc.log, "source.GrantConnect", "deactivate restores app CONNECT on the source-as-publisher")
}

// TestDeactivate_GrantConnectRestoresPublicOnlyWhenItHadConnect is the
// regression test for the finding: deactivate (rollback) must only restore
// PUBLIC's CONNECT when the prior ACTIVATE recorded that PUBLIC genuinely had
// it — never unconditionally, or an operator who had deliberately locked
// PUBLIC out of a hardened source would find it re-opened to every login role
// after a rollback.
func TestDeactivate_GrantConnectRestoresPublicOnlyWhenItHadConnect(t *testing.T) {
	t.Run("PUBLIC never had CONNECT: not restored", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.c.drainForImport = func(context.Context) error { return nil }
		m := tc.seed(&Migration{Phase: PhaseExporting, QuiesceApplied: true, QuiesceRoles: []string{"app"}, QuiesceRolesHadConnect: map[string]bool{"app": true}, PublicHadConnect: false})
		tc.src.subExists = true

		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
		require.NoError(t, err)
		require.Contains(t, tc.log, "source.GrantConnect", "the named app role is still restored")
		require.False(t, tc.src.grantConnectRestorePublic, "PUBLIC must not be re-granted CONNECT it never had")
	})

	t.Run("PUBLIC had CONNECT: restored", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.c.drainForImport = func(context.Context) error { return nil }
		m := tc.seed(&Migration{Phase: PhaseExporting, QuiesceApplied: true, QuiesceRoles: []string{"app"}, QuiesceRolesHadConnect: map[string]bool{"app": true}, PublicHadConnect: true})
		tc.src.subExists = true

		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
		require.NoError(t, err)
		require.True(t, tc.src.grantConnectRestorePublic, "PUBLIC must be restored since it had CONNECT before ACTIVATE revoked it")
	})
}

// TestDeactivate_GrantConnectRestoresOriginalConnLimits is the restore-side
// regression test for the group-role-inheritance finding: GrantConnect must
// set each quiesce role's CONNECTION LIMIT back to the value persisted at
// ACTIVATE time (Migration.QuiesceRoleConnLimits), not a hardcoded -1 that
// would silently discard an operator-set custom limit.
func TestDeactivate_GrantConnectRestoresOriginalConnLimits(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.drainForImport = func(context.Context) error { return nil }
	m := tc.seed(&Migration{
		QuiesceApplied:        true,
		Phase:                 PhaseExporting,
		QuiesceRoles:          []string{"app", "reporting"},
		QuiesceRoleConnLimits: map[string]int32{"app": 5, "reporting": -1},
	})
	tc.src.subExists = true

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err)
	require.Equal(t, map[string]int32{"app": 5, "reporting": -1}, tc.src.grantConnectLimits)
}

// TestDeactivate_GrantConnectOnlyRestoresRolesThatHadConnect is the regression
// test for the MEDIUM finding this guards against: a quiesce role is not
// guaranteed to have ever held its own personal CONNECT grant — it may only
// have been reachable via PUBLIC's own (separately restored) grant. Restoring
// every QuiesceRoles entry unconditionally, as GrantConnect used to be called,
// would hand such a role a new, permanent personal grant it never had before
// this migration. Only roles QuiesceRolesHadConnect marks true may be passed
// to GrantConnect.
func TestDeactivate_GrantConnectOnlyRestoresRolesThatHadConnect(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.drainForImport = func(context.Context) error { return nil }
	m := tc.seed(&Migration{
		QuiesceApplied:         true,
		Phase:                  PhaseExporting,
		QuiesceRoles:           []string{"app", "reporting"},
		QuiesceRolesHadConnect: map[string]bool{"app": true, "reporting": false},
	})
	tc.src.subExists = true

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err)
	require.Equal(t, []string{"app"}, tc.src.grantConnectRoles,
		"reporting never had its own CONNECT grant and must not be handed a new one on restore")
}

func TestDeactivate_DrainForImportErrorAborts(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.drainForImport = func(context.Context) error { return errors.New("still serving") }
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = true

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.ErrorContains(t, err, "still serving")
	require.NotContains(t, tc.log, "source.CreatePublication", "a failed non-serving drain must not proceed into the switch")
}

// TestDeactivate_StuckDrainFailsWithinCeiling covers the EXPORT-direction
// reverse-slot failover bug: when the slot the drain is waiting on never
// confirms (e.g. lost in a target-primary failover without
// --enable-slot-based-replication), the caller here passes context.Background()
// — no deadline of its own — so without DefaultDrainWaitTimeout the drain, and
// the c.mu it holds, would never return. It must instead fail within the
// ceiling, land the migration as FAILED with a diagnostic LastError (not leave
// it silently stuck in EXPORTING), and leave c.mu free for subsequent calls.
func TestDeactivate_StuckDrainFailsWithinCeiling(t *testing.T) {
	orig := DefaultDrainWaitTimeout
	DefaultDrainWaitTimeout = 50 * time.Millisecond
	t.Cleanup(func() { DefaultDrainWaitTimeout = orig })

	tc := newTestCoord(t)
	tc.tgt.waitSlotBlocks = true
	m := tc.seed(&Migration{Phase: PhaseExporting, QuiesceRoles: []string{"app"}})
	tc.src.subExists = true

	done := make(chan error, 1)
	go func() {
		_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
		done <- err
	}()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(2 * time.Second):
		t.Fatal("Deactivate did not return within DefaultDrainWaitTimeout")
	}

	// FAILED with a diagnostic, not silently stuck in EXPORTING.
	require.Equal(t, PhaseFailed, tc.store.migs[m.ID].Phase)
	require.Contains(t, tc.store.migs[m.ID].LastError, "context deadline exceeded")

	// c.mu must be free: a read that would have queued behind the stuck drain
	// succeeds immediately now that Deactivate has returned.
	proj, err := tc.c.GetMigration(context.Background(), Ref{ID: m.ID}, "")
	require.NoError(t, err)
	require.Equal(t, PhaseFailed, proj.Phase)
	require.Contains(t, proj.LastError, "context deadline exceeded")
}

func TestActivate_ExportGrantsBackOnTeardown(t *testing.T) {
	tc := newTestCoord(t)
	// A fenced EXPORT migration torn down (COMPLETING resume) must restore CONNECT.
	tc.seed(&Migration{Phase: PhaseCompleting, Direction: DirectionExport, QuiesceApplied: true, QuiesceRoles: []string{"app"}, QuiesceRolesHadConnect: map[string]bool{"app": true}})
	_, err := tc.c.Reconcile(context.Background())
	require.NoError(t, err)
	require.Contains(t, tc.log, "source.GrantConnect", "EXPORT teardown restores app CONNECT on the standalone source")
}

func TestReconcile_CopyingToImporting(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCopying})
	tc.tgt.status = &SubscriptionStatus{TotalRelations: 2, ReadyRelations: 2}
	_, err := tc.c.Reconcile(context.Background())
	require.NoError(t, err)
	require.Equal(t, PhaseImporting, tc.store.migs[testMigID].Phase)
	require.NotNil(t, tc.store.migs[testMigID].StreamingSince)
}

func TestReconcile_CompletingFinishesTeardown(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCompleting, Direction: DirectionExport})
	_, err := tc.c.Reconcile(context.Background())
	require.NoError(t, err)
	require.Equal(t, []int64{testMigID}, tc.store.deletes)
	require.Contains(t, tc.log, "target.DropPublication", "EXPORT teardown drops the target publication")
}

func TestReconcile_ExportingReestablishesReverseLink(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = false // reverse subscription missing -> reconcile must recreate it
	tc.tgt.slotReady = true  // the slot itself is fine; only the attach is missing
	_, err := tc.c.Reconcile(context.Background())
	require.NoError(t, err)
	require.Contains(t, tc.log, "source.CreateSubscription")
	require.NotContains(t, tc.log, "target.CreateLogicalSlot", "a ready slot must not be recreated, just attached to")
}

func TestReconcile_SwitchingToExportResumes(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseSwitchingToExport})
	tc.tgt.subExists = true // pre-switch import link still live
	_, err := tc.c.Reconcile(context.Background())
	require.NoError(t, err)
	require.Equal(t, PhaseExporting, tc.store.migs[testMigID].Phase, "an interrupted switch must roll forward to EXPORTING")
}

func TestEnsureReverseExportLink_AlreadyPresentIsNoOp(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = true
	tc.tgt.slotReady = true
	require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))
	require.NotContains(t, tc.log, "source.CreateSubscription", "an existing, healthy reverse link must not be recreated")
	require.NotContains(t, tc.log, "source.DropSubscription", "a healthy link must not be torn down")
}

func TestEnsureReverseExportLink_TargetConnInfoError(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.targetConnInfo = func(string) (string, error) { return "", errors.New("no advertise host") }
	m := tc.seed(&Migration{Phase: PhaseExporting})
	err := tc.c.ensureReverseExportLink(context.Background(), m)
	require.ErrorContains(t, err, "no advertise host")
}

// TestEnsureReverseExportLink_DetectsDegradedSlotLost covers the EXPORT-direction
// reverse-slot failover bug: a target-primary failover can drop the reverse
// slot even though the external subscription row survives (its apply worker
// just errors forever). ensureReverseExportLink must notice the slot is
// unusable and report it — not repair it automatically, since the only
// correctness-preserving recovery (drop, recreate, and resubscribe with a full
// copy) is a large, unbounded operation that must never run unannounced as a
// side effect of a routine reconcile tick. See TestReseedReverseLink_* for the
// explicit, operator-triggered repair.
func TestEnsureReverseExportLink_DetectsDegradedSlotLost(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = true
	tc.tgt.slotReady = false // lost in a target-primary failover

	err := tc.c.ensureReverseExportLink(context.Background(), m)
	require.ErrorContains(t, err, "reseed required")

	require.NotContains(t, tc.log, "source.DropSubscription", "detection must not repair anything")
	require.NotContains(t, tc.log, "target.DropLogicalSlot", "detection must not repair anything")
	require.NotContains(t, tc.log, "target.CreateLogicalSlot", "detection must not repair anything")
	require.NotContains(t, tc.log, "source.CreateSubscription", "detection must not repair anything")

	require.NotEmpty(t, tc.store.migs[m.ID].ReverseLinkError, "the degraded state must be persisted")
	events := tc.store.journalEvents(m.ID)
	require.Contains(t, events, JournalEventReverseLinkDegraded, "the detection must be recorded for audit visibility")
	require.NotContains(t, events, JournalEventReseed, "no repair happened, so no reseed event")
}

// TestEnsureReverseExportLink_DetectsDegradedNothingExists covers the narrower
// case where a prior attempt failed between creating the slot and the
// subscription ever attaching to it — same detection, minus any subscription
// to report as stale.
func TestEnsureReverseExportLink_DetectsDegradedNothingExists(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = false
	tc.tgt.slotReady = false

	err := tc.c.ensureReverseExportLink(context.Background(), m)
	require.ErrorContains(t, err, "reseed required")
	require.NotContains(t, tc.log, "source.CreateSubscription", "detection must not repair anything")
	require.NotEmpty(t, tc.store.migs[m.ID].ReverseLinkError, "the degraded state must be persisted")
}

// TestEnsureReverseExportLink_DetectsDegradedOnlyOnce covers the journal-spam
// guard: a periodic reconcile tick re-detecting the same already-recorded
// degraded condition must keep failing (so Reconcile keeps logging), but must
// not re-journal or re-persist the same state on every tick.
func TestEnsureReverseExportLink_DetectsDegradedOnlyOnce(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = true
	tc.tgt.slotReady = false

	require.Error(t, tc.c.ensureReverseExportLink(context.Background(), m))
	require.Error(t, tc.c.ensureReverseExportLink(context.Background(), m))

	events := tc.store.journalEvents(m.ID)
	count := 0
	for _, e := range events {
		if e == JournalEventReverseLinkDegraded {
			count++
		}
	}
	require.Equal(t, 1, count, "the detection must be journaled once, not on every re-check")
}

// An interrupted reseed leaves a fresh slot that can be briefly unusable.
// Recording a degradation reason over the marker would lose the fact that the
// slot owes a full copy, and the tick that finds it ready again would resume
// without one, clearing the marker while the source is still stale.
func TestEnsureReverseExportLink_DegradationPreservesReseedMarker(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, ReverseLinkError: reverseLinkReseedMarker})
	tc.src.subExists = false
	tc.tgt.slotReady = false

	require.Error(t, tc.c.ensureReverseExportLink(context.Background(), m))
	require.Equal(t, reverseLinkReseedMarker, tc.store.migs[m.ID].ReverseLinkError,
		"a degradation must not clobber the reseed intent")
	require.NotContains(t, tc.store.journalEvents(m.ID), JournalEventReverseLinkDegraded,
		"the reseed already marked the link, so there is no new transition to journal")

	tc.tgt.slotReady = true
	require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))
	require.True(t, tc.src.createSubCopyData, "the fresh slot position still owes a full copy")
}

// TestEnsureReverseExportLink_UnquiescesBeforeAttaching covers the data-loss
// race this function closes: the source must stay cluster-wide read-only
// until the instant the reverse subscription actually attaches, and any
// client that reconnected during that window must be cut again right before
// the attach, not left to race it. This only applies to the healthy
// first-attach path (a ready slot with no subscription yet) — a degraded slot
// is reported, not attached to (see TestEnsureReverseExportLink_Detects*).
func TestEnsureReverseExportLink_UnquiescesBeforeAttaching(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = false
	tc.tgt.slotReady = true

	require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))

	unquiesce := logIndex(tc.log, "source.SetReadOnly(false)")
	terminate := logIndex(tc.log, "source.TerminateClientBackends")
	attach := logIndex(tc.log, "source.CreateSubscription")
	require.NotEqual(t, -1, unquiesce, "the cluster-wide barrier must lift once the reverse subscription is about to attach")
	require.NotEqual(t, -1, terminate, "a client that reconnected during the wait must be cut again before the attach")
	require.Less(t, unquiesce, attach, "the barrier must lift before, not after, the subscription attaches")
	require.Less(t, terminate, attach, "the final cut must happen before the subscription attaches")
}

// TestReseedReverseLink_RepairsDegradedLink covers the explicit,
// operator-triggered repair ensureReverseExportLink's detection defers to: a
// stale subscription must be dropped, the slot recreated fresh, and the
// subscription resubscribed with a full copy (copy_data=true), since there is
// no safe way to resume into a slot that lost its position in the failover.
//
// It also covers the premature-clear bug: the marker must outlive CREATE
// SUBSCRIPTION, since the copy it starts runs asynchronously.
func TestReseedReverseLink_RepairsDegradedLink(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, ReverseLinkError: "reverse export subscription exists but its slot is missing or unusable"})
	tc.src.subExists = true
	tc.tgt.slotReady = false
	tc.src.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 0} // copy still running

	_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})
	require.NoError(t, err)

	require.Contains(t, tc.log, "source.DropSubscription", "the stale subscription must be dropped before reseeding")
	require.Contains(t, tc.log, "target.DropLogicalSlot", "the unusable slot must be dropped before recreating")
	require.Contains(t, tc.log, "target.CreateLogicalSlot", "the slot must be recreated fresh")
	require.Contains(t, tc.log, "source.CreateSubscription", "the subscription must be recreated")

	require.NotEmpty(t, tc.store.migs[m.ID].ReverseLinkError,
		"the marker must stay set until a tick confirms the copy actually finished")
	events := tc.store.journalEvents(m.ID)
	require.Contains(t, events, JournalEventReseed, "the repair must be recorded for audit visibility")

	// A later reconcile tick finds the slot now ready (the reseed just
	// recreated it) and the source reporting the copy caught up.
	tc.tgt.slotReady = true
	tc.src.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 1}
	require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))
	require.Empty(t, tc.store.migs[m.ID].ReverseLinkError, "the tick must clear the marker once the copy is confirmed caught up")
}

// A repair can race ahead of the tick that would have recorded the link
// degraded. The marker is what makes a later tick re-verify the copy, so the
// reseed has to set one itself when it finds none.
func TestReseedReverseLink_SetsPendingMarkerWhenEmpty(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = false
	tc.tgt.slotReady = false
	tc.src.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 0} // copy still running

	_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})
	require.NoError(t, err)

	require.NotEmpty(t, tc.store.migs[m.ID].ReverseLinkError,
		"a pending marker must be set so a later tick keeps re-checking the fresh copy")

	// A later reconcile tick finds the subscription attached, the slot ready
	// (the reseed just recreated it), and the source reporting caught up.
	tc.src.subExists = true
	tc.tgt.slotReady = true
	tc.src.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 1}
	require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))
	require.Empty(t, tc.store.migs[m.ID].ReverseLinkError, "the tick must clear the marker once the copy is confirmed caught up")
}

// The marker has to be durable before the destructive sequence runs, so this
// failure aborts while retrying is still safe.
func TestReseedReverseLink_PendingMarkerPersistErrorFailsRPC(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = false
	tc.tgt.slotReady = false
	tc.src.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 0} // copy still running
	tc.store.updateErr = errors.New("store unavailable")

	_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})
	require.ErrorContains(t, err, "store unavailable")

	require.NotContains(t, tc.log, "source.CreateSubscription", "the repair must not run until the marker has durably persisted")
}

// TestReseedReverseLink_RecreatesWhenNothingExists covers the case where no
// subscription ever attached — same recreate path, minus the drop step since
// there is nothing stale to tear down first.
func TestReseedReverseLink_RecreatesWhenNothingExists(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = false
	tc.tgt.slotReady = false

	_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})
	require.NoError(t, err)

	require.NotContains(t, tc.log, "source.DropSubscription", "nothing to drop when the subscription never existed")
	require.Contains(t, tc.log, "target.CreateLogicalSlot")
	require.Contains(t, tc.log, "source.CreateSubscription")
}

// TestReseedReverseLink_AlreadyHealthyIsNoOp covers calling the repair
// speculatively (an operator need not have perfectly diagnosed the state
// first): if the link is already healthy, nothing destructive happens, and a
// stale degraded marker (e.g. left over from a transient condition that has
// since resolved itself) is still cleared.
func TestReseedReverseLink_AlreadyHealthyIsNoOp(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, ReverseLinkError: "stale"})
	tc.src.subExists = true
	tc.tgt.slotReady = true

	_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})
	require.NoError(t, err)

	require.NotContains(t, tc.log, "source.DropSubscription")
	require.NotContains(t, tc.log, "target.DropLogicalSlot")
	require.NotContains(t, tc.log, "target.CreateLogicalSlot")
	require.NotContains(t, tc.log, "source.CreateSubscription")
	require.Empty(t, tc.store.migs[m.ID].ReverseLinkError, "a stale marker must still be cleared")
}

// On the no-op path nothing has committed, so a failed status read surfaces
// rather than being swallowed.
func TestReseedReverseLink_AlreadyHealthy_StatusCheckError(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, ReverseLinkError: "stale"})
	tc.src.subExists = true
	tc.tgt.slotReady = true
	tc.src.statusErr = errors.New("connection reset")

	_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})
	require.ErrorContains(t, err, "connection reset")
}

// The repair has already committed and been journaled by this point, so a
// failure in the trailing check is logged for a later tick instead of failing
// the RPC.
func TestReseedReverseLink_RepairSucceeds_StatusCheckErrorAfter(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, ReverseLinkError: "stale"})
	tc.src.subExists = false
	tc.tgt.slotReady = false
	tc.src.statusErr = errors.New("connection reset")

	_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})
	require.NoError(t, err, "a trailing status-check failure must not mask the repair's success")

	require.Contains(t, tc.log, "target.CreateLogicalSlot", "the repair itself must still run")
	require.Contains(t, tc.log, "source.CreateSubscription", "the repair itself must still run")
}

// A copy-status read failure propagates once both subscription and slot are
// attached and a marker is set.
func TestEnsureReverseExportLink_CopyStatusError(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, ReverseLinkError: "stale"})
	tc.src.subExists = true
	tc.tgt.slotReady = true
	tc.src.statusErr = errors.New("connection reset")

	err := tc.c.ensureReverseExportLink(context.Background(), m)
	require.ErrorContains(t, err, "connection reset")
}

// A confirmed copy is not enough if clearing the marker cannot be recorded
// durably, so the error surfaces instead of the caller believing it cleared.
func TestRefreshReverseLinkMarker_PersistError(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, ReverseLinkError: "stale"})
	tc.src.subExists = true
	tc.tgt.slotReady = true
	tc.src.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 1}
	tc.store.updateErr = errors.New("store unavailable")

	err := tc.c.ensureReverseExportLink(context.Background(), m)
	require.ErrorContains(t, err, "store unavailable")
}

// Crash recovery mid-reseed: the slot is already fresh but the subscription
// was never created, so a later tick must honor the marker and copy rather
// than mistake it for the barrier's alignment and resume.
func TestEnsureReverseExportLink_ResumeHonorsReseedIntent(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, ReverseLinkError: "reseed in progress"})
	tc.src.subExists = false
	tc.tgt.slotReady = true

	require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))

	require.Contains(t, tc.log, "source.CreateSubscription")
	require.True(t, tc.src.createSubCopyData, "a slot readied by an in-progress reseed needs a fresh full copy, not a resume")
}

// The ordinary path the reseed check must not false-positive on: after a
// fresh switch the barrier has aligned both sides, so attaching resumes
// instead of paying for a full copy.
func TestEnsureReverseExportLink_FreshSwitchUsesResume(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.subExists = false
	tc.tgt.slotReady = true

	require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))

	require.Contains(t, tc.log, "source.CreateSubscription")
	require.False(t, tc.src.createSubCopyData, "a fresh switch's barrier already aligned both sides, so no copy is needed")
}

// A degraded slot that recovers on its own never moved, so resubscribing
// resumes; forcing a copy would duplicate-key against data the source still
// has.
func TestEnsureReverseExportLink_DegradedMarkerDoesNotForceCopy(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, ReverseLinkError: reverseLinkSlotUnusableReason})
	tc.src.subExists = false
	tc.tgt.slotReady = true

	require.NoError(t, tc.c.ensureReverseExportLink(context.Background(), m))

	require.Contains(t, tc.log, "source.CreateSubscription")
	require.False(t, tc.src.createSubCopyData, "a plain degradation marker never moved the slot, so no copy is needed")
}

// The defensive guard: this reason implies the subscription existed, so
// finding none means a teardown recorded no intent and copy_data cannot be
// derived either way.
func TestEnsureReverseExportLink_VanishedSubscriptionRefusesToResubscribe(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, ReverseLinkError: reverseLinkSubWithBadSlotReason})
	tc.src.subExists = false
	tc.tgt.slotReady = true

	err := tc.c.ensureReverseExportLink(context.Background(), m)

	require.ErrorContains(t, err, "no reseed recorded")
	require.NotContains(t, tc.log, "source.CreateSubscription", "nothing may resubscribe on an underivable copy_data")
	require.NotContains(t, tc.log, "source.TerminateClientBackends", "the guard must fail before the barrier is lifted")
}

// TestReseedReverseLink_OverwritesStaleDegradedMarker covers a reseed that
// A reseed starting on an already-degraded link must still leave the reseed
// marker specifically, not just a non-empty field: the slot was recreated, and
// the old reason would make a later tick skip the copy that requires.
func TestReseedReverseLink_OverwritesStaleDegradedMarker(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting, ReverseLinkError: "reverse export slot is missing or unusable"})
	tc.src.subExists = false
	tc.tgt.slotReady = false
	tc.src.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 0} // copy still running

	_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})
	require.NoError(t, err)

	require.Equal(t, reverseLinkReseedMarker, tc.store.migs[m.ID].ReverseLinkError,
		"a stale degradation reason must be overwritten with the reseed marker, not left in place")
}

// The gap drainCurrent's barrier leaves: a slot confirmed past a captured LSN
// says nothing about the per-relation tablesync workers, so the switch must
// check copy readiness itself before persisting.
func TestSetMigrationDirection_DeactivateBlocksOnIncompleteReverseCopy(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseExporting})
	tc.src.status = &SubscriptionStatus{TotalRelations: 2, ReadyRelations: 1} // one table still copying

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionImport, ActivateOptions{})
	require.ErrorIs(t, err, ErrNotReady)

	require.Equal(t, PhaseExporting, tc.store.migs[m.ID].Phase, "the switch intent must not be persisted while the copy is incomplete")
}

// TestReseedReverseLink_RejectsNonExportingPhase covers the guard: this is a
// narrow repair for the EXPORT reverse link specifically, not a general-purpose
// action, so it must refuse to run against a migration in any other phase.
func TestReseedReverseLink_RejectsNonExportingPhase(t *testing.T) {
	tc := newTestCoord(t)
	m := tc.seed(&Migration{Phase: PhaseImporting})

	_, err := tc.c.ReseedReverseLink(context.Background(), Ref{ID: m.ID})
	require.ErrorContains(t, err, "only valid for an EXPORTING migration")
}

// TestActivate_SwitchToExportKeepsSourceReadOnly covers the corrected fix for
// the same race: switchTo's own DropPublication (a catalog change on its own
// connection) needs only a session-local read-only override, not a full lift
// of the cluster-wide barrier — the barrier itself must stay up until
// ensureReverseExportLink's reverse subscription attaches, well after the
// switch commits.
func TestActivate_SwitchToExportKeepsSourceReadOnly(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = time.Now
	m := tc.seed(&Migration{Phase: PhaseImporting})
	tc.src.lagPresent = true
	tc.src.lag = 0
	tc.tgt.subExists = true

	_, err := tc.c.SetMigrationDirection(context.Background(), Ref{ID: m.ID}, DirectionExport, ActivateOptions{MaxLagBytes: 1024, WaitTimeout: time.Second})
	require.NoError(t, err)

	sessionUnlock := logIndex(tc.log, "source.setSessionReadOnly(false)")
	dropPub := logIndex(tc.log, "source.DropPublication")
	clusterUnlock := logIndex(tc.log, "source.SetReadOnly(false)")
	attach := logIndex(tc.log, "source.CreateSubscription")
	require.NotEqual(t, -1, sessionUnlock, "switchTo must use the session-local override for its own DropPublication")
	require.NotEqual(t, -1, clusterUnlock, "the cluster-wide barrier must eventually lift once the reverse subscription attaches")
	require.Less(t, sessionUnlock, dropPub, "the session override must be in place before the switch's own DDL runs")
	require.Greater(t, clusterUnlock, dropPub, "the cluster-wide barrier must still be up when the switch commits its own catalog change")
	require.Less(t, clusterUnlock, attach, "the cluster-wide barrier must lift before the reverse subscription attaches, not after")
}

func TestIsRetryableUnavailable(t *testing.T) {
	require.False(t, isRetryableUnavailable(nil))
	require.True(t, isRetryableUnavailable(errors.New("server temporarily unavailable")))
	require.True(t, isRetryableUnavailable(errors.New("SQLSTATE 57P03")))
	require.True(t, isRetryableUnavailable(errors.New("08006 connection failure")))
	require.False(t, isRetryableUnavailable(errors.New("relation does not exist")))
}

func TestCreateConnection_ValidatesAndAssignsID(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = func() time.Time { return time.Unix(1_800_000_000, 0) }

	err := tc.c.CreateConnection(context.Background(), &Connection{DSN: "host=x dbname=app user=u password=p"})
	require.ErrorIs(t, err, ErrInvalidConnection)
	require.ErrorContains(t, err, "name is required")
	err = tc.c.CreateConnection(context.Background(), &Connection{Name: "src2"})
	require.ErrorIs(t, err, ErrInvalidConnection)
	require.ErrorContains(t, err, "dsn is required")

	conn := &Connection{Name: "src2", DSN: "host=src2 dbname=app user=u password=p"}
	require.NoError(t, tc.c.CreateConnection(context.Background(), conn))
	require.NotZero(t, conn.ID, "CreateConnection must assign an id, not accept one from the caller")

	stored, err := tc.c.GetConnection(context.Background(), Ref{ID: conn.ID}, "")
	require.NoError(t, err)
	require.Equal(t, conn.DSN, stored.DSN)
}

func TestGetConnection_NotFound(t *testing.T) {
	tc := newTestCoord(t)
	_, err := tc.c.GetConnection(context.Background(), Ref{ID: 999}, "")
	require.ErrorIs(t, err, ErrConnectionNotFound)
}

// TestGetConnection_Ownership is the regression test for the HIGH finding
// this check guards against: GetConnection returned a connection's full DSN
// (host/dbname/user/password) with no ownership check at all, so any caller
// that merely passed the gateway's CanCreateMigration gate could read
// another operator's connection, including its password.
func TestGetConnection_Ownership(t *testing.T) {
	t.Run("a non-owning caller is rejected, without revealing whether the connection exists", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("role \"mallory\" lacks privilege to use this connection")

		_, err := tc.c.GetConnection(context.Background(), Ref{ID: defaultConnID}, "mallory")
		require.ErrorIs(t, err, ErrConnectionNotFound, "must not leak that the connection exists but is merely unauthorized")
	})

	t.Run("the connection's own owner may read it", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.conns[defaultConnID].OwnerRole = "alice"

		conn, err := tc.c.GetConnection(context.Background(), Ref{ID: defaultConnID}, "alice")
		require.NoError(t, err)
		require.Equal(t, "src", conn.Name)
	})

	t.Run("an empty CallerRole (CLI/multiadmin path) skips the check entirely", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")

		_, err := tc.c.GetConnection(context.Background(), Ref{ID: defaultConnID}, "")
		require.NoError(t, err)
		require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
	})

	t.Run("an empty OwnerRole (a connection predating this check) skips it too", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")

		_, err := tc.c.GetConnection(context.Background(), Ref{ID: defaultConnID}, "mallory")
		require.NoError(t, err)
		require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
	})
}

func TestListConnections(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.now = func() time.Time { return time.Unix(1_800_000_000, 0) }
	require.NoError(t, tc.c.CreateConnection(context.Background(), &Connection{Name: "extra", DSN: "host=extra dbname=app user=u password=p"}))

	conns, err := tc.c.ListConnections(context.Background(), "")
	require.NoError(t, err)
	names := make([]string, len(conns))
	for i, c := range conns {
		names[i] = c.Name
	}
	// newTestCoord already seeds the default "src" connection (defaultConnID).
	require.ElementsMatch(t, []string{"src", "extra"}, names)
}

// TestListConnections_FiltersByOwnership is the regression test for the
// MEDIUM finding this filter guards against: a named connection carries no
// ACL of its own, so without it any caller that merely passes the gateway's
// CanCreateMigration gate could enumerate every operator's configured source
// host/dbname/user — metadata about credentials it does not hold.
func TestListConnections_FiltersByOwnership(t *testing.T) {
	tc := newTestCoord(t)
	tc.store.conns[defaultConnID].OwnerRole = "alice" // "src"
	tc.store.conns[2] = &Connection{ID: 2, Name: "bobs", DSN: "host=bob", OwnerRole: "bob"}
	tc.store.conns[3] = &Connection{ID: 3, Name: "legacy", DSN: "host=legacy"} // predates ownership tracking
	tc.tgt.checkConnectionOwnershipAllow = map[string]bool{"alice": true}

	conns, err := tc.c.ListConnections(context.Background(), "alice")
	require.NoError(t, err)
	names := make([]string, len(conns))
	for i, c := range conns {
		names[i] = c.Name
	}
	require.ElementsMatch(t, []string{"src", "legacy"}, names,
		"alice sees her own connection and the unowned legacy one, not bob's")
}

func TestListConnections_EmptyCallerRoleSkipsFilter(t *testing.T) {
	tc := newTestCoord(t)
	tc.store.conns[defaultConnID].OwnerRole = "alice"
	tc.store.conns[2] = &Connection{ID: 2, Name: "bobs", DSN: "host=bob", OwnerRole: "bob"}
	tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")

	conns, err := tc.c.ListConnections(context.Background(), "")
	require.NoError(t, err)
	require.Len(t, conns, 2, "an empty CallerRole (CLI/multiadmin path) must see every connection unfiltered")
	require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
}

// TestListConnections_BatchesOwnershipCheck is the regression test for the
// finding this batching guards against: the filter used to call
// CheckConnectionOwnership once per connection — N live Postgres round trips
// for N connections. DeniedConnectionOwners must be called exactly once per
// ListConnections call, regardless of how many connections exist.
func TestListConnections_BatchesOwnershipCheck(t *testing.T) {
	tc := newTestCoord(t)
	tc.store.conns[defaultConnID].OwnerRole = "alice"
	tc.store.conns[2] = &Connection{ID: 2, Name: "bobs", DSN: "host=bob", OwnerRole: "bob"}
	tc.store.conns[3] = &Connection{ID: 3, Name: "carols", DSN: "host=carol", OwnerRole: "carol"}
	tc.tgt.checkConnectionOwnershipAllow = map[string]bool{"alice": true}

	_, err := tc.c.ListConnections(context.Background(), "alice")
	require.NoError(t, err)
	calls := 0
	for _, e := range tc.log {
		if e == "target.DeniedConnectionOwners" {
			calls++
		}
		require.NotEqual(t, "target.CheckConnectionOwnership", e, "must not fall back to one round trip per connection")
	}
	require.Equal(t, 1, calls, "must check every distinct owner role in a single batched call")
}

// TestListConnections_PropagatesGenuineError is the regression test for the
// finding this guards against: the old per-connection filter conflated a
// genuine backend failure with an ordinary ownership denial, silently
// omitting that connection rather than surfacing the error.
func TestListConnections_PropagatesGenuineError(t *testing.T) {
	tc := newTestCoord(t)
	tc.store.conns[defaultConnID].OwnerRole = "alice"
	tc.tgt.deniedConnectionOwnersErr = errors.New("admin pool exhausted")

	_, err := tc.c.ListConnections(context.Background(), "mallory")
	require.ErrorContains(t, err, "admin pool exhausted")
}

func TestDropConnection(t *testing.T) {
	tc := newTestCoord(t)
	require.NoError(t, tc.c.DropConnection(context.Background(), Ref{ID: defaultConnID}, "", false))
	_, err := tc.c.GetConnection(context.Background(), Ref{ID: defaultConnID}, "")
	require.ErrorIs(t, err, ErrConnectionNotFound)
}

// TestDropConnection_Ownership is the regression test for the MEDIUM finding
// this check guards against: DropConnectionRequest carried no caller_role
// field at all, so there was no way to check ownership before deleting —
// any caller that merely passed the gateway's CanCreateMigration gate could
// drop a connection it does not own.
func TestDropConnection_Ownership(t *testing.T) {
	t.Run("a non-owning caller is rejected", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("role \"mallory\" lacks privilege to use this connection")

		err := tc.c.DropConnection(context.Background(), Ref{ID: defaultConnID}, "mallory", false)
		require.ErrorIs(t, err, ErrConnectionNotFound, "must not leak that the connection exists but is merely unauthorized")
		_, getErr := tc.c.GetConnection(context.Background(), Ref{ID: defaultConnID}, "")
		require.NoError(t, getErr, "a rejected ownership check must not delete the connection")
	})

	t.Run("the connection's own owner may drop it", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.conns[defaultConnID].OwnerRole = "alice"

		require.NoError(t, tc.c.DropConnection(context.Background(), Ref{ID: defaultConnID}, "alice", false))
		_, err := tc.c.GetConnection(context.Background(), Ref{ID: defaultConnID}, "")
		require.ErrorIs(t, err, ErrConnectionNotFound)
	})

	t.Run("an empty CallerRole (CLI/multiadmin path) skips the check entirely", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")

		require.NoError(t, tc.c.DropConnection(context.Background(), Ref{ID: defaultConnID}, "", false))
		require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
	})

	t.Run("an empty OwnerRole (a connection predating this check) skips it too", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")

		require.NoError(t, tc.c.DropConnection(context.Background(), Ref{ID: defaultConnID}, "mallory", false))
		require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
	})

	t.Run("IfExists on a connection that exists but isn't owned is a silent no-op", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("role \"mallory\" lacks privilege to use this connection")

		require.NoError(t, tc.c.DropConnection(context.Background(), Ref{ID: defaultConnID}, "mallory", true),
			"the masked ownership denial must be treated the same as IfExists finding nothing")
		_, err := tc.c.GetConnection(context.Background(), Ref{ID: defaultConnID}, "")
		require.NoError(t, err, "IfExists must not delete a connection it merely couldn't prove ownership of")
	})
}

// TestCheckConnectionOwnershipByID_ResolveErrors covers the two ways
// resolving connID itself can fail, independent of the ownership check that
// follows a successful resolve.
func TestCheckConnectionOwnershipByID_ResolveErrors(t *testing.T) {
	t.Run("a connection that doesn't resolve at all is masked the same as a denial", func(t *testing.T) {
		tc := newTestCoord(t)
		err := tc.c.checkConnectionOwnershipByID(context.Background(), 999, "mallory", ErrNotFound)
		require.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("a genuine resolve failure propagates instead of being masked", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.connErr = errors.New("admin pool exhausted")

		err := tc.c.checkConnectionOwnershipByID(context.Background(), defaultConnID, "mallory", ErrNotFound)
		require.ErrorContains(t, err, "admin pool exhausted")
		require.NotErrorIs(t, err, ErrNotFound)
	})
}

func TestListMigrations(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseImporting})

	projs, err := tc.c.ListMigrations(context.Background(), "")
	require.NoError(t, err)
	require.Len(t, projs, 1)
	require.Equal(t, testMigID, projs[0].ID)
}

func TestListMigrations_PropagatesStoreError(t *testing.T) {
	tc := newTestCoord(t)
	tc.store.listErr = errors.New("connection lost")
	_, err := tc.c.ListMigrations(context.Background(), "")
	require.ErrorContains(t, err, "connection lost")
}

// TestGetMigration_Ownership is the regression test for the finding this
// check guards against: GetMigration had no ownership check at all, so any
// caller that merely passed the gateway's CanCreateMigration gate could read
// another operator's migration status.
func TestGetMigration_Ownership(t *testing.T) {
	t.Run("a non-owning caller is rejected", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("role \"mallory\" lacks privilege to use this connection")

		_, err := tc.c.GetMigration(context.Background(), Ref{ID: testMigID}, "mallory")
		require.ErrorIs(t, err, ErrNotFound, "must not leak that the migration exists but is merely unauthorized")
	})

	t.Run("the connection's own owner may read it", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"

		proj, err := tc.c.GetMigration(context.Background(), Ref{ID: testMigID}, "alice")
		require.NoError(t, err)
		require.Equal(t, testMigID, proj.ID)
	})

	t.Run("a genuine backend failure propagates instead of being masked", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipGenericErr = errors.New("admin pool exhausted")

		_, err := tc.c.GetMigration(context.Background(), Ref{ID: testMigID}, "mallory")
		require.ErrorContains(t, err, "admin pool exhausted")
		require.NotErrorIs(t, err, ErrNotFound, "a real backend failure must not be indistinguishable from an ordinary denial")
	})

	t.Run("an empty CallerRole (CLI/multiadmin path) skips the check entirely", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("would reject if called")

		_, err := tc.c.GetMigration(context.Background(), Ref{ID: testMigID}, "")
		require.NoError(t, err)
		require.NotContains(t, tc.log, "target.CheckConnectionOwnership")
	})
}

// TestListMigrations_FiltersByOwnership is the regression test for the
// finding this filter guards against: ListMigrations returned every
// migration unfiltered, so any caller that merely passed the gateway's
// CanCreateMigration gate could enumerate every operator's migration.
func TestListMigrations_FiltersByOwnership(t *testing.T) {
	t.Run("a non-owned migration is omitted, not errored", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("role \"mallory\" lacks privilege to use this connection")

		projs, err := tc.c.ListMigrations(context.Background(), "mallory")
		require.NoError(t, err)
		require.Empty(t, projs)
	})

	t.Run("the connection's own owner sees it", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"

		projs, err := tc.c.ListMigrations(context.Background(), "alice")
		require.NoError(t, err)
		require.Len(t, projs, 1)
	})

	t.Run("a genuine backend failure propagates instead of silently omitting the row", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipGenericErr = errors.New("admin pool exhausted")

		_, err := tc.c.ListMigrations(context.Background(), "mallory")
		require.ErrorContains(t, err, "admin pool exhausted")
	})
}

// TestGetMigrationJournal_Ownership is the regression test for the finding
// this check guards against: GetMigrationJournal had no ownership check at
// all, so any caller that merely passed the gateway's CanCreateMigration
// gate could read another operator's journal (handoff LSNs, phase/event
// history).
func TestGetMigrationJournal_Ownership(t *testing.T) {
	t.Run("a non-owning caller is rejected", func(t *testing.T) {
		tc := newTestCoord(t)
		m := tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		tc.tgt.checkConnectionOwnershipErr = errors.New("role \"mallory\" lacks privilege to use this connection")
		require.NoError(t, tc.store.InsertJournal(context.Background(), &JournalEntry{MigrationID: m.ID}))

		_, err := tc.c.GetMigrationJournal(context.Background(), Ref{ID: m.ID}, "mallory")
		require.ErrorIs(t, err, ErrNotFound, "must not leak that the migration exists but is merely unauthorized")
	})

	t.Run("the connection's own owner may read it", func(t *testing.T) {
		tc := newTestCoord(t)
		m := tc.seed(&Migration{Phase: PhaseImporting})
		tc.store.conns[defaultConnID].OwnerRole = "alice"
		require.NoError(t, tc.store.InsertJournal(context.Background(), &JournalEntry{MigrationID: m.ID}))

		entries, err := tc.c.GetMigrationJournal(context.Background(), Ref{ID: m.ID}, "alice")
		require.NoError(t, err)
		require.Len(t, entries, 1)
	})

	t.Run("a dropped migration denies a non-empty caller by default", func(t *testing.T) {
		tc := newTestCoord(t)
		require.NoError(t, tc.store.InsertJournal(context.Background(), &JournalEntry{MigrationID: 999}))

		_, err := tc.c.GetMigrationJournal(context.Background(), Ref{ID: 999}, "mallory")
		require.ErrorIs(t, err, ErrNotFound, "a dropped migration's connection can no longer be resolved to prove ownership")
	})

	t.Run("a dropped migration is still readable on the CLI/multiadmin path", func(t *testing.T) {
		tc := newTestCoord(t)
		require.NoError(t, tc.store.InsertJournal(context.Background(), &JournalEntry{MigrationID: 999}))

		entries, err := tc.c.GetMigrationJournal(context.Background(), Ref{ID: 999}, "")
		require.NoError(t, err)
		require.Len(t, entries, 1)
	})

	t.Run("a genuine GetByRef failure propagates instead of being treated as dropped", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.store.getErr = errors.New("admin pool exhausted")

		_, err := tc.c.GetMigrationJournal(context.Background(), Ref{ID: testMigID}, "mallory")
		require.ErrorContains(t, err, "admin pool exhausted")
	})
}

func TestEnsureSchema(t *testing.T) {
	tc := newTestCoord(t)
	require.NoError(t, tc.c.EnsureSchema(context.Background()))

	tc.store.ensureErr = errors.New("schema creation failed")
	require.ErrorContains(t, tc.c.EnsureSchema(context.Background()), "schema creation failed")
}
