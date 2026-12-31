// Copyright 2025 Supabase, Inc.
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

package handler

import (
	"bytes"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/pgprotocol/server"
	"github.com/multigres/multigres/go/common/preparedstatement"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/pb/query"
)

func TestNewMultigatewayConnectionState(t *testing.T) {
	state := NewMultigatewayConnectionState()

	require.NotNil(t, state)
	require.NotNil(t, state.Portals)
	require.Empty(t, state.Portals)
}

func TestMultigatewayConnectionState_CanonicalizesSessionVariableNames(t *testing.T) {
	state := NewMultigatewayConnectionState()

	state.SetSessionVariable("TimeZone", "UTC")
	state.SetSessionVariable("timezone", "America/New_York")

	got, ok := state.GetSessionVariable("TIMEZONE")
	require.True(t, ok)
	require.Equal(t, "America/New_York", got)
	require.Equal(t, map[string]string{"timezone": "America/New_York"}, state.GetSessionSettings())

	state.ResetSessionVariable("TIMEZONE")
	_, ok = state.GetSessionVariable("timezone")
	require.False(t, ok)
}

func TestMultigatewayConnectionState_SessionSettingsOverrideStartupParamsCaseInsensitively(t *testing.T) {
	state := NewMultigatewayConnectionState()
	state.StartupParams = map[string]string{"TimeZone": "UTC"}
	state.SetSessionVariable("timezone", "America/New_York")

	require.Equal(t, map[string]string{"timezone": "America/New_York"}, state.GetSessionSettings())
}

func TestMultigatewayConnectionState_GetPortalInfoNonExistent(t *testing.T) {
	state := NewMultigatewayConnectionState()

	portalInfo := state.GetPortalInfo("nonexistent")
	require.Nil(t, portalInfo)
}

func TestMultigatewayConnectionState_StoreAndGetPortalInfo(t *testing.T) {
	state := NewMultigatewayConnectionState()

	// Create a portal
	ps := protoutil.NewPreparedStatement("stmt1", "SELECT 1", nil)
	psi, err := preparedstatement.NewPreparedStatementInfo(ps)
	require.NoError(t, err)
	portal := protoutil.NewPortal("portal1", "stmt1", nil, nil, nil)

	// Store it
	state.StorePortalInfo(portal, psi)

	// Verify it exists
	retrieved := state.GetPortalInfo("portal1")
	require.NotNil(t, retrieved)
	require.Equal(t, "portal1", retrieved.Name)
	require.Equal(t, "SELECT 1", retrieved.Query)
}

func TestMultigatewayConnectionState_DeletePortalInfo(t *testing.T) {
	state := NewMultigatewayConnectionState()

	// Store a portal
	ps := protoutil.NewPreparedStatement("stmt1", "SELECT 1", nil)
	psi, err := preparedstatement.NewPreparedStatementInfo(ps)
	require.NoError(t, err)
	portal := protoutil.NewPortal("portal1", "stmt1", nil, nil, nil)

	state.StorePortalInfo(portal, psi)

	// Verify it exists
	retrieved := state.GetPortalInfo("portal1")
	require.NotNil(t, retrieved)

	// Delete it
	state.DeletePortalInfo("portal1")

	// Verify it's gone
	retrieved = state.GetPortalInfo("portal1")
	require.Nil(t, retrieved)
}

func TestMultigatewayConnectionState_DeleteNonExistentPortal(t *testing.T) {
	state := NewMultigatewayConnectionState()

	// Deleting a non-existent portal should not panic
	state.DeletePortalInfo("nonexistent")

	// Should be safe to call multiple times
	state.DeletePortalInfo("nonexistent")
}

func TestMultigatewayConnectionState_ConcurrentAccess(t *testing.T) {
	state := NewMultigatewayConnectionState()
	var wg sync.WaitGroup
	numGoroutines := 10

	// Create prepared statement info for testing
	ps := protoutil.NewPreparedStatement("stmt1", "SELECT 1", nil)
	psi, err := preparedstatement.NewPreparedStatementInfo(ps)
	require.NoError(t, err)

	// Concurrently access the connection state
	for i := range numGoroutines {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			// Create portal with unique name
			portalName := "portal" + string(rune(id))
			portal := protoutil.NewPortal(portalName, "stmt1", nil, nil, nil)

			// Store portal info
			state.StorePortalInfo(portal, psi)

			// Get it to verify it was stored
			retrieved := state.GetPortalInfo(portalName)
			require.NotNil(t, retrieved)

			// Delete it
			state.DeletePortalInfo(portalName)
		}(i)
	}

	wg.Wait()

	// After all operations, portals should be empty
	require.Empty(t, state.Portals)
}

func TestMultigatewayConnectionState_MultiplePortals(t *testing.T) {
	state := NewMultigatewayConnectionState()

	// Create multiple portals
	ps1 := protoutil.NewPreparedStatement("stmt1", "SELECT 1", nil)
	psi1, err := preparedstatement.NewPreparedStatementInfo(ps1)
	require.NoError(t, err)
	portal1 := protoutil.NewPortal("portal1", "stmt1", nil, nil, nil)

	ps2 := protoutil.NewPreparedStatement("stmt2", "SELECT 2", nil)
	psi2, err := preparedstatement.NewPreparedStatementInfo(ps2)
	require.NoError(t, err)
	portal2 := protoutil.NewPortal("portal2", "stmt2", nil, nil, nil)

	// Store them
	state.StorePortalInfo(portal1, psi1)
	state.StorePortalInfo(portal2, psi2)

	// Verify both exist
	require.NotNil(t, state.GetPortalInfo("portal1"))
	require.NotNil(t, state.GetPortalInfo("portal2"))

	// Delete one
	state.DeletePortalInfo("portal1")

	// Verify only one remains
	require.Nil(t, state.GetPortalInfo("portal1"))
	require.NotNil(t, state.GetPortalInfo("portal2"))

	// Delete the other
	state.DeletePortalInfo("portal2")

	// Verify both are gone
	require.Nil(t, state.GetPortalInfo("portal1"))
	require.Nil(t, state.GetPortalInfo("portal2"))
}

// newTestTarget creates a test Target for the given tableGroup.
func newTestTarget(tableGroup string) *query.Target {
	return protoutil.NewTarget("", tableGroup, "", query.Mode_MODE_WRITABLE)
}

func TestIsInTransaction(t *testing.T) {
	tests := []struct {
		name      string
		txnStatus protocol.TransactionStatus
		expected  bool
	}{
		{"Idle", protocol.TxnStatusIdle, false},
		{"InTransaction", protocol.TxnStatusInBlock, true},
		{"Failed", protocol.TxnStatusFailed, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tc := server.NewTestConn(&bytes.Buffer{})
			tc.Conn.SetTxnStatus(tt.txnStatus)
			require.Equal(t, tt.expected, tc.Conn.IsInTransaction())
		})
	}
}

func TestTransactionState_ShardStateOperations(t *testing.T) {
	state := NewMultigatewayConnectionState()
	target := newTestTarget("tg1")

	// Initially no shard state
	ss := state.GetMatchingShardState(target)
	require.Nil(t, ss)

	// Store a reserved connection
	rs := &query.ReservedState{
		ReservedConnectionId: 42,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell1", Name: "pooler1"},
		ReservationReasons:   protoutil.ReasonTransaction,
	}
	state.SetReservedConnection(target, rs)

	// Verify it's retrievable
	ss = state.GetMatchingShardState(target)
	require.NotNil(t, ss)
	require.Equal(t, uint64(42), ss.ReservedState.GetReservedConnectionId())
	require.Equal(t, "cell1", ss.ReservedState.GetPoolerId().GetCell())
	require.Equal(t, protoutil.ReasonTransaction, ss.ReservedState.GetReservationReasons())

	// Update the same target's reserved connection (reasons should be replaced, not OR'd)
	rs2 := &query.ReservedState{
		ReservedConnectionId: 99,
		PoolerId:             &clustermetadatapb.ID{Cell: "cell2", Name: "pooler2"},
		ReservationReasons:   protoutil.ReasonTempTable,
	}
	state.SetReservedConnection(target, rs2)

	ss = state.GetMatchingShardState(target)
	require.NotNil(t, ss)
	require.Equal(t, uint64(99), ss.ReservedState.GetReservedConnectionId())
	require.Equal(t, "cell2", ss.ReservedState.GetPoolerId().GetCell())
	// Reasons should be replaced (set), not OR'd
	require.Equal(t, protoutil.ReasonTempTable, ss.ReservedState.GetReservationReasons())

	// Different target should not match
	otherTarget := newTestTarget("tg2")
	require.Nil(t, state.GetMatchingShardState(otherTarget))

	// Clear the reserved connection
	state.ClearReservedConnection(target)
	require.Nil(t, state.GetMatchingShardState(target))
	require.Empty(t, state.ShardStates)
}

func TestMultigatewayConnectionState_PortalInfoIntegrity(t *testing.T) {
	state := NewMultigatewayConnectionState()

	// Create portal with specific data
	paramTypes := []uint32{23, 25} // int4, text
	ps := protoutil.NewPreparedStatement("stmt1", "SELECT $1, $2", paramTypes)
	psi, err := preparedstatement.NewPreparedStatementInfo(ps)
	require.NoError(t, err)

	params := [][]byte{[]byte("123"), []byte("hello")}
	paramFormats := []int16{0, 0}
	resultFormats := []int16{0}
	portal := protoutil.NewPortal("portal1", "stmt1", params, paramFormats, resultFormats)

	// Store it
	state.StorePortalInfo(portal, psi)

	// Retrieve and verify data integrity
	retrieved := state.GetPortalInfo("portal1")
	require.NotNil(t, retrieved)
	require.Equal(t, "portal1", retrieved.Name)
	require.Equal(t, "stmt1", retrieved.PreparedStatementName)
	require.Equal(t, "SELECT $1, $2", retrieved.Query)
	require.Equal(t, paramTypes, retrieved.ParamTypes)
	// Reconstruct params from the proto encoding
	retrievedParams := sqltypes.ParamsFromProto(retrieved.ParamLengths, retrieved.ParamValues)
	require.Equal(t, params, retrievedParams)
}

func TestCommitPendingListens(t *testing.T) {
	tests := []struct {
		name           string
		activeChannels []string // channels active before the transaction
		actions        func(state *MultigatewayConnectionState)
		wantSubs       []string
		wantUnsubs     []string
		wantAll        bool
	}{
		{
			name: "listen_then_unlisten_same_channel",
			actions: func(s *MultigatewayConnectionState) {
				s.AddPendingListen("x")
				s.AddPendingUnlisten("x")
			},
		},
		{
			name:           "unlisten_then_listen_same_channel",
			activeChannels: []string{"x"},
			actions: func(s *MultigatewayConnectionState) {
				s.AddPendingUnlisten("x")
				s.AddPendingListen("x")
			},
		},
		{
			name: "listen_new_channel",
			actions: func(s *MultigatewayConnectionState) {
				s.AddPendingListen("x")
			},
			wantSubs: []string{"x"},
		},
		{
			name:           "unlisten_active_channel",
			activeChannels: []string{"x"},
			actions: func(s *MultigatewayConnectionState) {
				s.AddPendingUnlisten("x")
			},
			wantUnsubs: []string{"x"},
		},
		{
			name:           "unlisten_all_then_listen",
			activeChannels: []string{"x"},
			actions: func(s *MultigatewayConnectionState) {
				s.AddPendingUnlistenAll()
				s.AddPendingListen("y")
			},
			wantSubs: []string{"y"},
			wantAll:  true,
		},
		{
			name:           "listen_then_unlisten_all",
			activeChannels: []string{"x"},
			actions: func(s *MultigatewayConnectionState) {
				s.AddPendingListen("y")
				s.AddPendingUnlistenAll()
			},
			wantAll: true,
		},
		{
			name: "duplicate_listen",
			actions: func(s *MultigatewayConnectionState) {
				s.AddPendingListen("x")
				s.AddPendingListen("x")
			},
			wantSubs: []string{"x"},
		},
		{
			name:           "mixed_unlisten_all",
			activeChannels: []string{"z"},
			actions: func(s *MultigatewayConnectionState) {
				s.AddPendingListen("x")
				s.AddPendingUnlistenAll()
				s.AddPendingListen("y")
			},
			wantSubs: []string{"y"},
			wantAll:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := NewMultigatewayConnectionState()
			for _, ch := range tt.activeChannels {
				state.AddListenChannel(ch)
			}

			tt.actions(state)
			require.True(t, state.HasPendingListens())

			subs, unsubs, all := state.CommitPendingListens()

			require.ElementsMatch(t, tt.wantSubs, subs, "subscribes mismatch")
			require.ElementsMatch(t, tt.wantUnsubs, unsubs, "unsubscribes mismatch")
			require.Equal(t, tt.wantAll, all, "unsubscribeAll mismatch")
			require.False(t, state.HasPendingListens(), "pending actions should be cleared")
		})
	}
}

func TestDiscardPendingListens(t *testing.T) {
	state := NewMultigatewayConnectionState()
	state.AddListenChannel("x")
	state.AddPendingListen("y")
	state.AddPendingUnlisten("x")

	require.True(t, state.HasPendingListens())
	state.DiscardPendingListens()
	require.False(t, state.HasPendingListens())

	// ListenChannels should be unchanged after discard.
	require.True(t, state.IsListening("x"))
	require.False(t, state.IsListening("y"))
}

// -----------------------------------------------------------------------------
// HOLD-cursor lifecycle helpers (MUL-389). Cover the OpenHoldCursors,
// Pending{Pin,Release}Portals, snapshot/restore, and savepoint-diff paths the
// e2e suite exercises only along happy paths.
// -----------------------------------------------------------------------------

func TestOpenHoldCursors_AddRemoveHasNames(t *testing.T) {
	state := NewMultigatewayConnectionState()

	require.False(t, state.HasAnyOpenHoldCursor())
	require.Nil(t, state.OpenHoldCursorNames(), "empty set must surface as nil, not an empty slice")
	require.False(t, state.HasOpenHoldCursor("missing"))
	require.False(t, state.RemoveOpenHoldCursor("missing"), "remove of unknown name must return false")

	state.AddOpenHoldCursor("c1")
	state.AddOpenHoldCursor("c2")
	state.AddOpenHoldCursor("c1") // idempotent
	require.True(t, state.HasAnyOpenHoldCursor())
	require.True(t, state.HasOpenHoldCursor("c1"))
	require.True(t, state.HasOpenHoldCursor("c2"))

	names := state.OpenHoldCursorNames()
	require.ElementsMatch(t, []string{"c1", "c2"}, names)

	require.True(t, state.RemoveOpenHoldCursor("c1"))
	require.False(t, state.HasOpenHoldCursor("c1"))
	require.True(t, state.HasOpenHoldCursor("c2"))

	state.ClearOpenHoldCursors()
	require.False(t, state.HasAnyOpenHoldCursor())
	require.Nil(t, state.OpenHoldCursorNames())
}

func TestHoldCursorsDeclaredInTxn(t *testing.T) {
	state := NewMultigatewayConnectionState()

	// No active explicit transaction → returns nil regardless of contents.
	state.AddOpenHoldCursor("c_pre")
	require.Nil(t, state.HoldCursorsDeclaredInTxn(),
		"without a BEGIN-level frame, the helper must return nil")

	// Push BEGIN frame snapshotting the pre-existing cursor.
	state.BeginTransaction()
	require.Nil(t, state.HoldCursorsDeclaredInTxn(),
		"no cursors declared inside txn yet, even with active BEGIN")

	state.AddOpenHoldCursor("c_in")
	require.Equal(t, []string{"c_in"}, state.HoldCursorsDeclaredInTxn(),
		"cursor declared after BEGIN must appear in the diff")

	state.AddOpenHoldCursor("c_in2")
	got := state.HoldCursorsDeclaredInTxn()
	require.ElementsMatch(t, []string{"c_in", "c_in2"}, got)
}

func TestHasOpenHoldCursorFromBeforeTxn(t *testing.T) {
	state := NewMultigatewayConnectionState()
	require.False(t, state.HasOpenHoldCursorFromBeforeTxn())

	// Outside a transaction every open HOLD cursor counts.
	state.AddOpenHoldCursor("c_pre")
	require.True(t, state.HasOpenHoldCursorFromBeforeTxn())
	require.True(t, state.RemoveOpenHoldCursor("c_pre"))

	// A cursor declared in the transaction would not survive its rollback.
	state.BeginTransaction()
	state.AddOpenHoldCursor("c_in")
	require.False(t, state.HasOpenHoldCursorFromBeforeTxn())
	state.RollbackTransaction()
	state.ClearOpenHoldCursors()

	// One from before the transaction would, until it is closed.
	state.AddOpenHoldCursor("c_pre")
	state.BeginTransaction()
	state.AddOpenHoldCursor("c_in")
	require.True(t, state.HasOpenHoldCursorFromBeforeTxn())
	require.True(t, state.RemoveOpenHoldCursor("c_pre"))
	require.False(t, state.HasOpenHoldCursorFromBeforeTxn())
}

func TestRestoreOpenHoldCursorsToBeginSnapshot(t *testing.T) {
	t.Run("no BEGIN frame → wipes the set", func(t *testing.T) {
		state := NewMultigatewayConnectionState()
		state.AddOpenHoldCursor("c1")
		state.RestoreOpenHoldCursorsToBeginSnapshot()
		require.False(t, state.HasAnyOpenHoldCursor())
	})

	t.Run("inner SAVEPOINT only (no BEGIN frame) → also wipes", func(t *testing.T) {
		// PushSavepoint with a name that is non-empty creates a non-BEGIN frame.
		// The restore helper must treat this as "no BEGIN frame" and wipe.
		state := NewMultigatewayConnectionState()
		state.AddOpenHoldCursor("c1")
		state.PushSavepoint("sp1")
		state.RestoreOpenHoldCursorsToBeginSnapshot()
		require.False(t, state.HasAnyOpenHoldCursor(),
			"savepoint-only frame must not be mistaken for a BEGIN snapshot")
	})

	t.Run("with BEGIN frame → restores snapshot subset", func(t *testing.T) {
		state := NewMultigatewayConnectionState()
		state.AddOpenHoldCursor("c_pre")
		state.BeginTransaction()
		state.AddOpenHoldCursor("c_in")
		require.True(t, state.HasOpenHoldCursor("c_in"))

		state.RestoreOpenHoldCursorsToBeginSnapshot()
		require.True(t, state.HasOpenHoldCursor("c_pre"), "pre-BEGIN cursor must survive")
		require.False(t, state.HasOpenHoldCursor("c_in"), "in-txn cursor must be dropped")
	})

	t.Run("pre-BEGIN cursor closed in the transaction stays closed", func(t *testing.T) {
		state := NewMultigatewayConnectionState()
		state.AddOpenHoldCursor("c_closed")
		state.AddOpenHoldCursor("c_kept")
		state.BeginTransaction()
		state.RemoveOpenHoldCursor("c_closed") // CLOSE c_closed

		state.RestoreOpenHoldCursorsToBeginSnapshot()
		// PG semantics: CLOSE is not transactional, so ROLLBACK does not reopen it.
		require.False(t, state.HasOpenHoldCursor("c_closed"),
			"CLOSE inside a rolled-back transaction is not undone by ROLLBACK")
		require.True(t, state.HasOpenHoldCursor("c_kept"))
	})
}

func TestHoldCursorsDeclaredAfterSavepoint(t *testing.T) {
	state := NewMultigatewayConnectionState()
	state.AddOpenHoldCursor("c_pre")
	state.BeginTransaction()
	state.AddOpenHoldCursor("c_before_sp")
	state.PushSavepoint("sp1")
	state.AddOpenHoldCursor("c_after_sp")

	// Unknown savepoint → nil.
	require.Nil(t, state.HoldCursorsDeclaredAfterSavepoint("does_not_exist"))

	// Cursors declared after sp1 → ["c_after_sp"].
	require.Equal(t, []string{"c_after_sp"}, state.HoldCursorsDeclaredAfterSavepoint("sp1"))

	// State must not have been mutated.
	require.True(t, state.HasOpenHoldCursor("c_after_sp"),
		"HoldCursorsDeclaredAfterSavepoint must not mutate OpenHoldCursors")
}

func TestRollbackToSavepoint_OpenHoldCursorsIntersection(t *testing.T) {
	state := NewMultigatewayConnectionState()
	state.BeginTransaction()
	state.AddOpenHoldCursor("c_before")
	state.PushSavepoint("sp1")
	state.AddOpenHoldCursor("c_inside")

	// CLOSE happens to c_before inside the sub-txn (RemoveOpenHoldCursor).
	state.RemoveOpenHoldCursor("c_before")

	state.RollbackToSavepoint("sp1")

	// PG semantics: CLOSE is not transactional → c_before stays closed.
	// c_inside was declared inside the rolled-back sub-txn → gone.
	require.False(t, state.HasOpenHoldCursor("c_before"),
		"CLOSE inside a rolled-back sub-txn is not undone by ROLLBACK TO")
	require.False(t, state.HasOpenHoldCursor("c_inside"),
		"cursors declared inside the rolled-back sub-txn must be dropped")
}

func TestMultigatewayConnectionState_NotificationFlushPreservesTransactionOrder(t *testing.T) {
	state := NewMultigatewayConnectionState()
	asyncCh := make(chan *sqltypes.Notification, 4)
	inTxn := &sqltypes.Notification{Channel: "c", Payload: "in-txn"}
	afterTxn := &sqltypes.Notification{Channel: "c", Payload: "after-txn"}

	state.BeginTransaction()
	require.False(t, state.SendOrBufferNotification(inTxn, asyncCh))
	require.Empty(t, asyncCh)

	state.CommitTransaction()
	require.False(t, state.SendOrBufferNotification(afterTxn, asyncCh), "post-transaction notification must wait behind buffered notifications until flush")
	require.Empty(t, asyncCh)
	require.Empty(t, state.FlushReadyNotifications(asyncCh))

	require.Same(t, inTxn, <-asyncCh)
	require.Same(t, afterTxn, <-asyncCh)
}

func TestMultigatewayConnectionState_NotificationFlushDoesNotDrainActiveTransaction(t *testing.T) {
	state := NewMultigatewayConnectionState()
	asyncCh := make(chan *sqltypes.Notification, 1)
	notif := &sqltypes.Notification{Channel: "c", Payload: "in-txn"}

	state.BeginTransaction()
	require.False(t, state.SendOrBufferNotification(notif, asyncCh))
	require.Empty(t, state.FlushReadyNotifications(asyncCh))
	require.Empty(t, asyncCh)

	state.RollbackTransaction()
	require.Empty(t, state.FlushReadyNotifications(asyncCh))
	require.Same(t, notif, <-asyncCh)
}

func TestMultigatewayConnectionState_NotificationBufferIsBounded(t *testing.T) {
	state := NewMultigatewayConnectionState()
	asyncCh := make(chan *sqltypes.Notification, maxPendingNotifications)

	state.BeginTransaction()
	for range maxPendingNotifications {
		require.False(t, state.SendOrBufferNotification(&sqltypes.Notification{Channel: "c"}, asyncCh))
	}
	require.True(t, state.SendOrBufferNotification(&sqltypes.Notification{Channel: "c"}, asyncCh))
	require.Len(t, state.PendingNotifications, maxPendingNotifications)

	state.CommitTransaction()
	require.Empty(t, state.FlushReadyNotifications(asyncCh))
	require.Len(t, asyncCh, maxPendingNotifications)
}

// TestGetRollbackSessionSettings pins the outcome-conditional conclude map:
// inside a transaction it returns the pre-BEGIN merged view (what
// RollbackTransaction restores), and outside a transaction it returns nil so
// callers fall back to the current map.
func TestGetRollbackSessionSettings(t *testing.T) {
	state := NewMultigatewayConnectionState()
	assert.Nil(t, state.GetRollbackSessionSettings(), "no transaction frame → nil")

	state.StartupParams = map[string]string{"TimeZone": "UTC"}
	state.SetSessionVariable("work_mem", "1MB")
	state.BeginTransaction()
	state.SetSessionVariable("work_mem", "64MB")
	state.SetSessionVariable("search_path", "app")

	rollback := state.GetRollbackSessionSettings()
	require.NotNil(t, rollback)
	assert.Equal(t, "UTC", rollback["timezone"], "startup params merge in, canonicalized")
	assert.Equal(t, "1MB", rollback["work_mem"], "pre-BEGIN session value, not the in-transaction one")
	_, hasInTxnOnly := rollback["search_path"]
	assert.False(t, hasInTxnOnly, "a variable first set inside the transaction is absent from the rollback map")

	current := state.GetSessionSettings()
	assert.Equal(t, "64MB", current["work_mem"], "the current map still carries the in-transaction value")

	state.CommitTransaction()
	assert.Nil(t, state.GetRollbackSessionSettings(), "frames dropped at commit → nil")
}

func TestReparsePendingEndsWithTransaction(t *testing.T) {
	for _, commit := range []bool{true, false} {
		state := NewMultigatewayConnectionState()
		state.MarkReparsePending("stmt")
		if commit {
			state.CommitTransaction()
		} else {
			state.RollbackTransaction()
		}
		assert.False(t, state.ConsumeReparsePending("stmt"), "a later transaction must not inherit an unused rewrite refresh")
	}
}

// HasReservedConnection counts only entries with a reserved-connection id, on
// any shard.
func TestMultigatewayConnectionState_HasReservedConnection(t *testing.T) {
	state := NewMultigatewayConnectionState()
	assert.False(t, state.HasReservedConnection())

	target := &query.Target{ShardRef: &clustermetadatapb.ShardRef{TableGroup: "commerce", Shard: "80-inf"}}
	state.SetReservedConnection(target, &query.ReservedState{})
	assert.False(t, state.HasReservedConnection(), "an entry without an id reserves nothing")

	state.SetReservedConnection(target, &query.ReservedState{ReservedConnectionId: 7})
	assert.True(t, state.HasReservedConnection())

	state.ClearAllReservedConnections()
	assert.False(t, state.HasReservedConnection())
}
