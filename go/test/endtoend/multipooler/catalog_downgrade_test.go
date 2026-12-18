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

package multipooler

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// The tests in this file run in upgrade mode only (shardsetup.HasBaseline),
// where every shard is bootstrapped by the baseline binaries and then rolled
// to the binaries under test, so the catalog shard starts out ensured by both.
// They then make a pooler on the baseline binaries the primary, as a rollback
// or a failover during a roll does, and require it to serve as the primary on
// the catalog the newer binary left, and the newer binary to serve again on
// the catalog the older one then left. Either binary runs its full ensure on
// the other's catalog, since their definition hashes differ.

// requireUpgradeMode skips the test outside upgrade mode.
func requireUpgradeMode(t *testing.T) {
	t.Helper()
	if !shardsetup.HasBaseline() {
		t.Skipf("needs upgrade mode: set %s to the binaries of an earlier build", shardsetup.BaselineBinDirEnv)
	}
}

// explainOnFailure logs, if the test has failed by the time it ends, why that
// fails the pull request and what to do about it: step names the pooler that
// was to become the primary and the binary it runs.
func explainOnFailure(t *testing.T, step *string) {
	t.Helper()
	t.Cleanup(func() {
		if t.Failed() && *step != "" {
			t.Logf("UPGRADE/DOWNGRADE CHECK FAILED while %s. In upgrade mode the baseline binaries are the "+
				"pull request's base, so this change leaves a binary unable to serve as the catalog shard's primary "+
				"on the catalog the other binary left: a rollback, or a failover during a rolling upgrade, would take "+
				"the catalog shard down. Find the ensure error in that pooler's multipooler.log. A change of shape the "+
				"older binary cannot undo needs a numbered migration in catalogMigrations, which bumps the catalog "+
				"format so that older binaries leave the catalog alone (see the guide at the top of "+
				"pg_catalog_declared.sql).", *step)
		}
	})
}

// catalogFormat returns the catalog's format_version.
func catalogFormat(t *testing.T, db *sql.DB) int {
	t.Helper()
	var format int
	require.NoError(t, db.QueryRow(`SELECT format_version FROM multigres.catalog_state`).Scan(&format))
	return format
}

// switchPrimaryTo switches the catalog shard's primary to want, the only
// other pooler, and returns it.
func switchPrimaryTo(t *testing.T, setup *shardsetup.ShardSetup, want *shardsetup.MultipoolerInstance) *shardsetup.MultipoolerInstance {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), utils.ScaleTimeout(60*time.Second))
	defer cancel()
	require.NoError(t, requestSwitchPrimary(ctx, t, setup))
	setup.RequireRecovery(t, "multiorch", shardsetup.RecoveryScenarioPlannedFailover)
	got := setup.RefreshPrimary(t)
	require.Equal(t, want.Name, got.Name)
	return got
}

// TestCatalogShard_SwitchoverToAnOlderBinaryAndBack rolls the standby back to
// the baseline binaries and switches the primary to it: it must serve as the
// primary on the catalog the binaries under test ensured. The primary then
// switches back to the pooler on the binaries under test, which must serve on
// the catalog the baseline then ensured. Neither switch may lower the
// catalog's format.
func TestCatalogShard_SwitchoverToAnOlderBinaryAndBack(t *testing.T) {
	requireUpgradeMode(t)
	setup := newServingPrimarySetup(t)
	gw := openGateway(t, setup)
	require.NoError(t, gatewayWrite(t.Context(), gw, 10*time.Second))

	newer := setup.GetPrimary(t)
	standbys := setup.GetStandbys()
	require.Len(t, standbys, 1)
	older := standbys[0]
	format := catalogFormat(t, connectToPooler(t, newer))
	var step string
	explainOnFailure(t, &step)

	step = "rolling the standby back to the baseline binaries"
	setup.DowngradePod(t, older.Name)
	step = "switching the primary to the baseline binaries (a downgrade)"
	older = switchPrimaryTo(t, setup, older)
	requireServingWithCurrentCatalog(t, older, gw)
	require.Equal(t, format, catalogFormat(t, connectToPooler(t, older)), "the older binary must not change the catalog's format")

	step = "switching the primary back to the binaries under test (an upgrade)"
	newer = switchPrimaryTo(t, setup, newer)
	requireServingWithCurrentCatalog(t, newer, gw)
	require.Equal(t, format, catalogFormat(t, connectToPooler(t, newer)))
	step = ""
}

// TestCatalogShard_FailoverToAnOlderBinary rolls both standbys back to the
// baseline binaries and kills the primary's postgres: whichever standby
// multiorch promotes runs the baseline, and must serve as the primary on the
// catalog the binaries under test ensured, without lowering its format.
func TestCatalogShard_FailoverToAnOlderBinary(t *testing.T) {
	requireUpgradeMode(t)
	setup := newCatalogShardSetup(t, 3)
	gw := openGateway(t, setup)
	require.NoError(t, gatewayWrite(t.Context(), gw, 10*time.Second))

	primary := setup.GetPrimary(t)
	format := catalogFormat(t, connectToPooler(t, primary))
	var step string
	explainOnFailure(t, &step)
	step = "rolling the standbys back to the baseline binaries"
	for _, standby := range setup.GetStandbys() {
		setup.DowngradePod(t, standby.Name)
	}

	step = "failing over to a standby on the baseline binaries (a downgrade)"
	setup.KillPostgres(t, primary.Name)
	name := shardsetup.WaitForNewPrimary(t, setup, primary.Name, utils.ScaleTimeout(60*time.Second))
	require.NotEqual(t, primary.Name, name)
	promoted := setup.GetMultipoolerInstance(name)
	require.NotNil(t, promoted)
	requireServingWithCurrentCatalog(t, promoted, gw)
	require.Equal(t, format, catalogFormat(t, connectToPooler(t, promoted)), "the older binary must not change the catalog's format")
	step = ""
}
