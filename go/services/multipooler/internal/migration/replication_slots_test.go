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
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// CREATE MIGRATION names the source's replication slots the migration does
// not own in a notice, and never refuses because of them.
func TestCreateMigration_NoticesOtherReplicationSlots(t *testing.T) {
	t.Run("named, temporary ones marked", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.slots = []ReplicationSlot{
			{Name: "cdc", Type: "logical"},
			{Name: "realtime_1", Type: "logical", Temporary: true},
			{Name: "standby", Type: "physical"},
		}
		proj, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err)
		assert.Equal(t, []string{"the source has replication slots the migration does not own: " +
			"cdc (logical), realtime_1 (logical, temporary), standby (physical). " +
			"The migration leaves them alone; their consumers are not moved to the default tablegroup."}, proj.Notices)
		assert.Len(t, tc.catalog.created, 1, "the migration is created")
	})
	t.Run("none", func(t *testing.T) {
		tc := importCoord(t)
		proj, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err)
		assert.Empty(t, proj.Notices)
		assert.Contains(t, tc.log, "source.OtherReplicationSlots")
	})
	t.Run("unreadable", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.slotsErr = errors.New("permission denied")
		proj, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err, "a failure to list the slots never refuses the migration")
		assert.Empty(t, proj.Notices)
	})
	t.Run("a refused migration lists nothing", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.slots = []ReplicationSlot{{Name: "cdc", Type: "logical"}}
		tc.catalog.createErr = errors.New("catalog refused")
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.ErrorContains(t, err, "catalog refused")
	})
}

func TestOtherSlotsNotice_Many(t *testing.T) {
	var slots []ReplicationSlot
	for i := range maxNamedSlots + 2 {
		slots = append(slots, ReplicationSlot{Name: fmt.Sprintf("s%02d", i), Type: "physical"})
	}
	notice := otherSlotsNotice(slots)
	assert.Contains(t, notice, "s19 (physical), and 2 more.")
	assert.NotContains(t, notice, "s20")
}

// The source's slots come from pg_replication_slots, without the ones a
// migration's subscription creates.
func TestSourceOtherReplicationSlots_RealPostgres(t *testing.T) {
	port := startTestPostgres(t, "wal_level = logical", "max_replication_slots = 10")
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, pgDSN(port, "postgres", "postgres"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(ctx) })
	for _, sql := range []string{
		"SELECT pg_create_physical_replication_slot('standby')",
		"SELECT pg_create_logical_replication_slot('cdc', 'pgoutput')",
		"SELECT pg_create_logical_replication_slot('mt_sub_42', 'pgoutput')",
		// A temporary slot lasts as long as admin's session.
		"SELECT pg_create_logical_replication_slot('realtime_1', 'pgoutput', true)",
	} {
		_, err := admin.Exec(ctx, sql)
		require.NoError(t, err, sql)
	}

	src, err := newSource(ctx, infoOf(pgDSN(port, "postgres", "postgres")))
	require.NoError(t, err)
	t.Cleanup(src.close)
	got, err := src.OtherReplicationSlots()
	require.NoError(t, err)
	assert.Equal(t, []ReplicationSlot{
		{Name: "cdc", Type: "logical"},
		{Name: "realtime_1", Type: "logical", Temporary: true},
		{Name: "standby", Type: "physical"},
	}, got)

	dead, err := newSource(ctx, infoOf(pgDSN(port, "postgres", "postgres")))
	require.NoError(t, err)
	require.NoError(t, dead.conn.Close(ctx))
	_, err = dead.OtherReplicationSlots()
	require.Error(t, err)
	assert.True(t, strings.HasPrefix(err.Error(), "read the source's replication slots"), err.Error())
}
