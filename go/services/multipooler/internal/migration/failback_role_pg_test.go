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
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestFailbackApplyRole_RealPostgres(t *testing.T) {
	port := startTestPostgres(t)
	ctx := context.Background()

	boot, err := pgx.Connect(ctx, pgDSN(port, "postgres", "postgres"))
	require.NoError(t, err)
	_, err = boot.Exec(ctx, "CREATE DATABASE appdb")
	require.NoError(t, err)
	require.NoError(t, boot.Close(ctx))

	admin, err := pgx.Connect(ctx, pgDSN(port, "postgres", "appdb"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(ctx) })
	run := func(sql string) {
		t.Helper()
		_, err := admin.Exec(ctx, sql)
		require.NoError(t, err, sql)
	}
	for _, sql := range []string{
		"CREATE ROLE app NOLOGIN",
		"CREATE ROLE other NOLOGIN",
		"CREATE TABLE public.orders (id int PRIMARY KEY)",
		"CREATE TABLE public.items (id int PRIMARY KEY)",
		`CREATE TABLE public."Mixed Case" (id int PRIMARY KEY)`,
		"CREATE TABLE public.theirs (id int PRIMARY KEY)",
		"CREATE TABLE public.admins (id int PRIMARY KEY)",
		"ALTER TABLE public.orders OWNER TO app",
		"ALTER TABLE public.items OWNER TO app",
		`ALTER TABLE public."Mixed Case" OWNER TO app`,
		"ALTER TABLE public.theirs OWNER TO other",
		// The quiesce leaves PUBLIC without CONNECT; the role must not need it.
		"REVOKE CONNECT ON DATABASE appdb FROM PUBLIC",
	} {
		run(sql)
	}
	appTables := []string{"public.orders", "public.items", "public.Mixed Case"}

	src, err := newSource(ctx, infoOf(pgDSN(port, "postgres", "appdb")))
	require.NoError(t, err)
	t.Cleanup(src.close)

	type roleState struct {
		exists, login, super, createdb, createrole, replication, bypassrls, inherit, hasPassword, connect bool
		memberOf                                                                                          []string
	}
	state := func(role string) roleState {
		t.Helper()
		var st roleState
		err := admin.QueryRow(ctx, `SELECT true, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolreplication,
				rolbypassrls, rolinherit, rolpassword IS NOT NULL,
				has_database_privilege(oid, 'appdb', 'CONNECT'),
				ARRAY(SELECT DISTINCT g.rolname::text FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid
				       WHERE m.member = a.oid ORDER BY 1)
			FROM pg_authid a WHERE rolname = $1`, role).Scan(
			&st.exists, &st.login, &st.super, &st.createdb, &st.createrole, &st.replication,
			&st.bypassrls, &st.inherit, &st.hasPassword, &st.connect, &st.memberOf)
		if errors.Is(err, pgx.ErrNoRows) {
			return roleState{}
		}
		require.NoError(t, err)
		return st
	}
	wantApplyRole := roleState{exists: true, login: true, inherit: true, connect: true, memberOf: []string{"app"}}

	t.Run("creates a login role that is a member of the tables' owner only", func(t *testing.T) {
		require.NoError(t, src.EnsureFailbackApplyRole("mt_failback_1", appTables))
		require.Equal(t, wantApplyRole, state("mt_failback_1"))

		// It can act on the owner's tables, as apply must.
		run("SET ROLE mt_failback_1")
		run("INSERT INTO public.orders VALUES (1)")
		run("RESET ROLE")
	})

	t.Run("is idempotent", func(t *testing.T) {
		require.NoError(t, src.EnsureFailbackApplyRole("mt_failback_1", appTables))
		require.Equal(t, wantApplyRole, state("mt_failback_1"))
	})

	t.Run("resets an existing role to exactly what it needs", func(t *testing.T) {
		run("CREATE ROLE mt_failback_2 SUPERUSER CREATEDB CREATEROLE REPLICATION BYPASSRLS NOINHERIT NOLOGIN PASSWORD 'x' IN ROLE other")
		require.NoError(t, src.EnsureFailbackApplyRole("mt_failback_2", appTables))
		require.Equal(t, wantApplyRole, state("mt_failback_2"))
	})

	t.Run("refuses tables with more than one owner and changes nothing", func(t *testing.T) {
		err := src.EnsureFailbackApplyRole("mt_failback_3", []string{"public.orders", "public.theirs"})
		require.ErrorContains(t, err, "needs every migrated table to have one owner, found app, other")
		require.False(t, state("mt_failback_3").exists)
	})

	t.Run("refuses a superuser-owned table", func(t *testing.T) {
		_, err := src.FailbackTableOwner([]string{"public.orders", "public.admins"})
		require.ErrorContains(t, err, "cannot apply to tables owned by a superuser: public.admins (owned by postgres)")
		require.Error(t, src.EnsureFailbackApplyRole("mt_failback_3", []string{"public.admins"}))
		require.False(t, state("mt_failback_3").exists)
	})

	t.Run("refuses a missing table", func(t *testing.T) {
		_, err := src.FailbackTableOwner([]string{"public.orders", "public.gone"})
		require.ErrorContains(t, err, "source table(s) do not exist: public.gone")
	})

	t.Run("drop hands what the role created to the owner and removes the role", func(t *testing.T) {
		run("GRANT CREATE ON SCHEMA public TO app")
		run("SET ROLE mt_failback_1")
		run("CREATE TABLE public.made_during_apply (id int)")
		run("RESET ROLE")

		require.NoError(t, src.DropFailbackApplyRole("mt_failback_1"))

		require.False(t, state("mt_failback_1").exists)
		var owner string
		require.NoError(t, admin.QueryRow(ctx,
			"SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'public.made_during_apply'::regclass").Scan(&owner))
		require.Equal(t, "app", owner, "kept, and not handed to a superuser")
	})

	t.Run("drop is a no-op for a role that does not exist", func(t *testing.T) {
		require.NoError(t, src.DropFailbackApplyRole("mt_failback_1"))
	})

	t.Run("drop refuses while the role owns a subscription", func(t *testing.T) {
		// PostgreSQL 16+ lets a non-superuser own a subscription when it may
		// create one; older versions need the subscription dropped anyway.
		run("GRANT pg_create_subscription TO mt_failback_2")
		run("GRANT CREATE ON DATABASE appdb TO mt_failback_2")
		run("CREATE SUBSCRIPTION mt_sub_2 CONNECTION 'host=invalid' PUBLICATION p WITH (connect = false)")
		run("ALTER SUBSCRIPTION mt_sub_2 OWNER TO mt_failback_2")

		err := src.DropFailbackApplyRole("mt_failback_2")
		require.ErrorContains(t, err, `still owns subscription(s) mt_sub_2`)
		require.True(t, state("mt_failback_2").exists)

		run("ALTER SUBSCRIPTION mt_sub_2 SET (slot_name = NONE)")
		run("DROP SUBSCRIPTION mt_sub_2")
		run("REVOKE pg_create_subscription FROM mt_failback_2")
		run("REVOKE CREATE ON DATABASE appdb FROM mt_failback_2")
		require.NoError(t, src.DropFailbackApplyRole("mt_failback_2"))
		require.False(t, state("mt_failback_2").exists)
	})

	t.Run("every method reports a lost connection", func(t *testing.T) {
		dead, err := newSource(ctx, infoOf(pgDSN(port, "postgres", "appdb")))
		require.NoError(t, err)
		require.NoError(t, dead.conn.Close(ctx))

		_, err = dead.FailbackTableOwner(appTables)
		require.Error(t, err)
		require.Error(t, dead.EnsureFailbackApplyRole("mt_failback_9", appTables))
		require.Error(t, dead.DropFailbackApplyRole("mt_failback_9"))
	})
}
