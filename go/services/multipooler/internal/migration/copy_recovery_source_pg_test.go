// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package migration

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// newCopySource starts a throwaway PostgreSQL with logical decoding enabled and
// returns a source on it, plus an admin connection for setup.
func newCopySource(t *testing.T) (*source, *pgx.Conn) {
	t.Helper()
	port := startTestPostgres(t, "wal_level = logical")
	ctx := context.Background()
	src, err := newSource(ctx, infoOf(pgDSN(port, "postgres", "postgres")))
	require.NoError(t, err)
	t.Cleanup(src.close)
	admin, err := pgx.Connect(ctx, pgDSN(port, "postgres", "postgres"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(ctx) })
	return src, admin
}

// TestSourceReadCopySlots_RealPostgres reads the slots the repair's diagnosis
// depends on: the main subscription slot must be usable, and a table slot is
// reported present only when it exists.
func TestSourceReadCopySlots_RealPostgres(t *testing.T) {
	src, admin := newCopySource(t)
	ctx := context.Background()
	exec := func(sql string) {
		t.Helper()
		_, err := admin.Exec(ctx, sql)
		require.NoError(t, err, sql)
	}

	_, err := src.ReadCopySlots("", nil)
	require.ErrorContains(t, err, "no main replication slot")

	_, err = src.ReadCopySlots("main_slot", []string{"table_slot"})
	require.ErrorContains(t, err, `main source replication slot "main_slot" is missing`)

	exec("SELECT pg_create_logical_replication_slot('main_slot', 'pgoutput')")
	present, err := src.ReadCopySlots("main_slot", []string{"table_slot"})
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"main_slot": true}, present, "an absent table slot is not reported")

	exec("SELECT pg_create_logical_replication_slot('table_slot', 'pgoutput')")
	present, err = src.ReadCopySlots("main_slot", []string{"table_slot"})
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"main_slot": true, "table_slot": true}, present)

	// A table slot that cannot resume streaming counts as missing, so the repair
	// replaces it. A temporary slot stands in for an unusable one.
	exec("SELECT pg_create_logical_replication_slot('unusable_slot', 'pgoutput', true)")
	present, err = src.ReadCopySlots("main_slot", []string{"table_slot", "unusable_slot"})
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"main_slot": true, "table_slot": true}, present)

	// A temporary slot disappears with its session, so it is not a usable main slot.
	exec("SELECT pg_create_logical_replication_slot('temp_slot', 'pgoutput', true)")
	_, err = src.ReadCopySlots("temp_slot", nil)
	require.ErrorContains(t, err, "missing, invalid, or not on the publisher primary")
}

// TestSourceCopyPublication_RealPostgres creates and validates the publication
// repair uses, and refuses one that is not a plain publication of exactly the
// expected tables.
func TestSourceCopyPublication_RealPostgres(t *testing.T) {
	src, admin := newCopySource(t)
	ctx := context.Background()
	exec := func(sql string) {
		t.Helper()
		_, err := admin.Exec(ctx, sql)
		require.NoError(t, err, sql)
	}
	exec("CREATE TABLE public.a (id int PRIMARY KEY, v text)")
	exec("CREATE TABLE public.b (id int PRIMARY KEY, v text)")

	t.Run("missing publication", func(t *testing.T) {
		require.ErrorContains(t, src.ValidateCopyPublication("absent", []string{"public.a"}), `read table copy publication "absent"`)
	})

	t.Run("created, then validated when it exists", func(t *testing.T) {
		require.NoError(t, src.EnsureCopyPublication("plain", []string{"public.a", "public.b"}))
		exists, err := src.PublicationExists("plain")
		require.NoError(t, err)
		require.True(t, exists)
		require.NoError(t, src.EnsureCopyPublication("plain", []string{"public.b", "public.a"}), "table order does not matter")
		require.NoError(t, src.ValidateCopyPublication("plain", []string{"public.a", "public.b"}))
	})

	t.Run("table set changed", func(t *testing.T) {
		require.NoError(t, src.EnsureCopyPublication("partial", []string{"public.a"}))
		err := src.EnsureCopyPublication("partial", []string{"public.a", "public.b"})
		require.ErrorContains(t, err, "publication table set changed")
	})

	t.Run("empty publication", func(t *testing.T) {
		require.NoError(t, src.EnsureCopyPublication("none", nil))
		require.NoError(t, src.ValidateCopyPublication("none", nil))
	})

	t.Run("unsupported publication options", func(t *testing.T) {
		exec("CREATE PUBLICATION everything FOR ALL TABLES")
		require.ErrorContains(t, src.ValidateCopyPublication("everything", nil), "explicit publication of all changes")

		exec("CREATE PUBLICATION inserts_only FOR TABLE public.a WITH (publish = 'insert')")
		require.ErrorContains(t, src.ValidateCopyPublication("inserts_only", []string{"public.a"}), "explicit publication of all changes")

		exec("CREATE PUBLICATION filtered FOR TABLE public.a WHERE (id > 0)")
		require.ErrorContains(t, src.ValidateCopyPublication("filtered", []string{"public.a"}), "row filter")

		exec("CREATE PUBLICATION columns FOR TABLE public.a (id)")
		require.ErrorContains(t, src.ValidateCopyPublication("columns", []string{"public.a"}), "column list")
	})
}
