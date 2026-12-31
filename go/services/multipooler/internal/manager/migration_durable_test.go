// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package manager

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus"
)

// newMigrationDurableTest is a catalogStoreTest whose manager has consensus
// state, as every managed pooler does.
func newMigrationDurableTest(t *testing.T) *catalogStoreTest {
	t.Helper()
	st := newCatalogStoreTest(t)
	logger := slog.New(slog.DiscardHandler)
	st.env.pm.consensusMgr = consensus.NewManagerForTesting(t, testPoolerID,
		consensus.NewConsensusPromises("", testPoolerID),
		consensus.NewRuleStore(logger, st.env.qs, noopSyncStandbyManager{}),
		nil)
	return st
}

// awaitRead runs awaitMigrationReadDurable with a read that counts its runs.
func awaitRead(ctx context.Context, pm *MultipoolerManager, reads *int) error {
	return pm.awaitMigrationReadDurable(ctx, func() error {
		*reads++
		return nil
	})
}

// A migration row is written outside the catalog store. The read of it waits
// for the WAL as it ends after the read, not for the last catalog write, which
// the standbys already hold.
func TestAwaitMigrationReadDurable_WaitsForTheStandbys(t *testing.T) {
	st := newMigrationDurableTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())
	st.idle(t)

	st.set("0/200", "0/100") // a migration row committed at 0/200
	st.requireDurable(t, t.Context(), st.store.beginRead(), "a catalog read does not wait for it")

	reads := 0
	done := make(chan error, 1)
	go func() { done <- awaitRead(t.Context(), st.env.pm, &reads) }()
	select {
	case err := <-done:
		t.Fatalf("the read was answered before the standbys held it: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	st.set("0/200", "0/200")
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the read was not released when the standby reached it")
	}
	assert.Equal(t, 1, reads)
}

// A primary that lost its quorum still answers catalog reads with the catalog
// as it stood, until something writes the catalog. A migration read that
// cannot be shown durable does not change that.
func TestAwaitMigrationReadDurable_LeavesCatalogReadsAlone(t *testing.T) {
	st := newMigrationDurableTest(t)
	st.set("0/100", "0/100")
	st.requireDurable(t, t.Context(), st.store.beginRead())
	st.idle(t)

	st.set("0/200", "0/100") // quorum lost; heartbeats move the WAL on
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	reads := 0
	err := awaitRead(ctx, st.env.pm, &reads)
	assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))

	readCtx, readCancel := context.WithTimeout(t.Context(), time.Second)
	defer readCancel()
	st.requireDurable(t, readCtx, st.store.beginRead(), "a catalog read is still answered")
}

func TestAwaitMigrationReadDurable_RefusesWhatIsNotShownDurable(t *testing.T) {
	st := newMigrationDurableTest(t)
	st.set("0/200", "0/100")
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	reads := 0
	err := awaitRead(ctx, st.env.pm, &reads)
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
	assert.Equal(t, 1, reads)
}

func TestAwaitMigrationReadDurable_RefusesWhenThePositionIsUnreadable(t *testing.T) {
	st := newMigrationDurableTest(t)
	st.set("", "")
	reads := 0
	err := awaitRead(t.Context(), st.env.pm, &reads)
	assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
}

// A read that fails is not waited for.
func TestAwaitMigrationReadDurable_ReturnsAFailedRead(t *testing.T) {
	st := newMigrationDurableTest(t)
	st.set("0/200", "0/100")
	failed := errors.New("relation does not exist")
	err := st.env.pm.awaitMigrationReadDurable(t.Context(), func() error { return failed })
	require.ErrorIs(t, err, failed)
	assert.Zero(t, st.rounds())
}

// A read that began before the pooler became primary again is read again.
func TestAwaitMigrationReadDurable_AbortsAReadOfAnEarlierTenure(t *testing.T) {
	st := newMigrationDurableTest(t)
	st.set("0/200", "0/200")
	err := st.env.pm.awaitMigrationReadDurable(t.Context(), func() error {
		st.store.forget()
		return nil
	})
	assert.Equal(t, mtrpcpb.Code_ABORTED, mterrors.Code(err))
}

// A static leader has no standbys: it waits for nothing.
func TestAwaitMigrationReadDurable_StaticLeader(t *testing.T) {
	st := newMigrationDurableTest(t)
	st.env.pm.config.StaticLeader = true
	st.set("", "")
	reads := 0
	require.NoError(t, awaitRead(t.Context(), st.env.pm, &reads))
	assert.Equal(t, 1, reads)
	assert.Zero(t, st.rounds())
}

// A pooler without consensus state has no standbys of its own: it waits for
// nothing.
func TestAwaitMigrationReadDurable_NoConsensusState(t *testing.T) {
	st := newCatalogStoreTest(t)
	require.Nil(t, st.env.pm.consensusMgr)
	st.set("", "")
	reads := 0
	require.NoError(t, awaitRead(t.Context(), st.env.pm, &reads))
	assert.Equal(t, 1, reads)
	assert.Zero(t, st.rounds())
}
