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
	"time"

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
		// climber's owner reaches a superuser through mid.
		"CREATE ROLE boss SUPERUSER NOLOGIN",
		"CREATE ROLE mid NOLOGIN IN ROLE boss",
		"CREATE ROLE climber NOLOGIN IN ROLE mid",
		"CREATE TABLE public.climbs (id int PRIMARY KEY)",
		"ALTER TABLE public.climbs OWNER TO climber",
		"CREATE TABLE public.rls (id int PRIMARY KEY)",
		"ALTER TABLE public.rls OWNER TO app",
		"ALTER TABLE public.rls ENABLE ROW LEVEL SECURITY",
		"CREATE TABLE public.forced (id int PRIMARY KEY)",
		"ALTER TABLE public.forced OWNER TO app",
		"ALTER TABLE public.forced ENABLE ROW LEVEL SECURITY",
		"ALTER TABLE public.forced FORCE ROW LEVEL SECURITY",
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
		require.ErrorContains(t, err, "cannot apply to tables owned by a superuser or a member of one: public.admins (owned by postgres)")
		require.Error(t, src.EnsureFailbackApplyRole("mt_failback_3", []string{"public.admins"}))
		require.False(t, state("mt_failback_3").exists)
	})

	t.Run("refuses a table whose owner belongs to a superuser role", func(t *testing.T) {
		_, err := src.FailbackTableOwner([]string{"public.climbs"})
		require.ErrorContains(t, err, "owned by a superuser or a member of one: public.climbs (owned by climber)")
	})

	t.Run("refuses forced row-level security on PostgreSQL 15 only", func(t *testing.T) {
		// Row-level security that is enabled but not forced does not apply to
		// a member of the owner.
		owner, err := src.FailbackTableOwner([]string{"public.orders", "public.rls"})
		require.NoError(t, err)
		require.Equal(t, "app", owner)

		var version int
		require.NoError(t, admin.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version))
		_, err = src.FailbackTableOwner([]string{"public.orders", "public.forced"})
		if version/10000 == 15 {
			require.ErrorContains(t, err, "cannot apply to tables that force row-level security: public.forced")
		} else {
			require.NoError(t, err)
		}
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
		// Handed over the way CreateSubscription does it, which works on every
		// version: before 16 only a superuser may own a subscription.
		run("ALTER ROLE mt_failback_2 SUPERUSER")
		run("CREATE SUBSCRIPTION mt_sub_2 CONNECTION 'host=invalid' PUBLICATION p WITH (connect = false)")
		run("ALTER SUBSCRIPTION mt_sub_2 OWNER TO mt_failback_2")
		run("ALTER ROLE mt_failback_2 NOSUPERUSER")

		err := src.DropFailbackApplyRole("mt_failback_2")
		require.ErrorContains(t, err, `still owns subscription(s) mt_sub_2`)
		require.True(t, state("mt_failback_2").exists)

		run("ALTER SUBSCRIPTION mt_sub_2 SET (slot_name = NONE)")
		run("DROP SUBSCRIPTION mt_sub_2")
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

// The subscription is created, handed to the apply role and the role demoted
// in one transaction, and only then enabled, so apply never starts as a
// superuser. The publisher here is another database on the same server.
func TestCreateDemotedSubscription_RealPostgres(t *testing.T) {
	port := startTestPostgres(t, "wal_level = logical")
	ctx := context.Background()

	boot, err := pgx.Connect(ctx, pgDSN(port, "postgres", "postgres"))
	require.NoError(t, err)
	for _, sql := range []string{"CREATE DATABASE pubdb", "CREATE DATABASE appdb", "CREATE ROLE app NOLOGIN", "CREATE ROLE su SUPERUSER NOLOGIN"} {
		_, err = boot.Exec(ctx, sql)
		require.NoError(t, err, sql)
	}
	require.NoError(t, boot.Close(ctx))
	exec := func(db string, sqls ...string) {
		t.Helper()
		c, err := pgx.Connect(ctx, pgDSN(port, "postgres", db))
		require.NoError(t, err)
		defer func() { _ = c.Close(ctx) }()
		for _, sql := range sqls {
			_, err := c.Exec(ctx, sql)
			require.NoError(t, err, sql)
		}
	}
	exec("pubdb",
		"CREATE TABLE public.orders (id int PRIMARY KEY)",
		"CREATE PUBLICATION mt_pub_1 FOR TABLE public.orders",
		"SELECT pg_create_logical_replication_slot('mt_sub_1', 'pgoutput')",
		"SELECT pg_create_logical_replication_slot('mt_sub_2', 'pgoutput')",
	)
	// The table owner is the customer. Its trigger fires on every applied row,
	// records who applied it, and tries to make its owner a superuser, which a
	// superuser-owned subscription would let it do. The apply worker runs with
	// an empty search_path, hence the qualified names.
	exec("appdb",
		"CREATE TABLE public.orders (id int PRIMARY KEY)",
		"ALTER TABLE public.orders OWNER TO app",
		"GRANT CREATE ON SCHEMA public TO app",
		"REVOKE CONNECT ON DATABASE appdb FROM PUBLIC",
		"SET ROLE app",
		"CREATE TABLE public.apply_log (applied_as text, super bool, escalation_sqlstate text)",
		`CREATE FUNCTION public.on_apply() RETURNS trigger LANGUAGE plpgsql AS $$
		 DECLARE refused text;
		 BEGIN
		   BEGIN
		     ALTER ROLE app SUPERUSER;
		   EXCEPTION WHEN OTHERS THEN
		     refused := SQLSTATE;
		   END;
		   INSERT INTO public.apply_log SELECT current_user, rolsuper, refused FROM pg_roles WHERE rolname = current_user;
		   RETURN NEW;
		 END $$`,
		"CREATE TRIGGER on_apply BEFORE INSERT ON public.orders FOR EACH ROW EXECUTE FUNCTION public.on_apply()",
		"ALTER TABLE public.orders ENABLE ALWAYS TRIGGER on_apply",
		"RESET ROLE",
	)
	conninfo := pgDSN(port, "postgres", "pubdb")

	src, err := newSource(ctx, infoOf(pgDSN(port, "postgres", "appdb")))
	require.NoError(t, err)
	t.Cleanup(src.close)
	owner := func(sub string) (name string, super, enabled bool) {
		t.Helper()
		require.NoError(t, src.conn.QueryRow(ctx,
			`SELECT r.rolname::text, r.rolsuper, s.subenabled FROM pg_subscription s JOIN pg_roles r ON r.oid = s.subowner WHERE s.subname = $1`,
			sub).Scan(&name, &super, &enabled))
		return name, super, enabled
	}

	t.Run("hands the subscription to the demoted apply role, enabled", func(t *testing.T) {
		require.NoError(t, src.EnsureFailbackApplyRole("mt_failback_1", []string{"public.orders"}))
		require.NoError(t, src.CreateSubscription("mt_sub_1", conninfo, "mt_pub_1", false, "mt_sub_1", "mt_failback_1"))

		name, super, enabled := owner("mt_sub_1")
		require.Equal(t, "mt_failback_1", name)
		require.False(t, super)
		require.True(t, enabled)

		// Changes on the publisher are applied. From PostgreSQL 16 a subscription
		// owned by a role that is not a superuser must authenticate with a
		// password, which this trust-auth server never asks for; the demoted owner
		// is only used before 16.
		var version int
		require.NoError(t, src.conn.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version))
		if version < failbackApplyRoleBelowVersion {
			exec("pubdb", "INSERT INTO public.orders VALUES (1)")
			require.Eventually(t, func() bool {
				var n int
				return src.conn.QueryRow(ctx, "SELECT count(*) FROM public.orders").Scan(&n) == nil && n == 1
			}, 30*time.Second, 100*time.Millisecond)

			var appliedAs, sqlstate string
			var super, appSuper bool
			require.NoError(t, src.conn.QueryRow(ctx,
				"SELECT applied_as, super, coalesce(escalation_sqlstate, ''), (SELECT rolsuper FROM pg_roles WHERE rolname = 'app') FROM public.apply_log").
				Scan(&appliedAs, &super, &sqlstate, &appSuper))
			require.Equal(t, "mt_failback_1", appliedAs)
			require.False(t, super)
			require.Equal(t, "42501", sqlstate, "the trigger must be refused, as insufficient_privilege")
			require.False(t, appSuper)
		}

		require.NoError(t, src.DropSubscription("mt_sub_1"))
		require.NoError(t, src.DropFailbackApplyRole("mt_failback_1"))
		var roleLeft bool
		require.NoError(t, src.conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'mt_failback_1')").Scan(&roleLeft))
		require.False(t, roleLeft)
	})

	t.Run("a failed step leaves no subscription and no superuser", func(t *testing.T) {
		require.NoError(t, src.EnsureFailbackApplyRole("mt_failback_2", []string{"public.orders"}))
		// The role is already a superuser inside the transaction when CREATE
		// SUBSCRIPTION fails to reach the publisher.
		unreachable := "host=127.0.0.1 port=1 user=postgres dbname=pubdb connect_timeout=2"
		err := src.CreateSubscription("mt_sub_2", unreachable, "mt_pub_1", false, "mt_sub_2", "mt_failback_2")
		require.ErrorContains(t, err, "create subscription on source")
		require.NotContains(t, err.Error(), "port=1", "the error must not carry the conninfo")

		var exists, super bool
		require.NoError(t, src.conn.QueryRow(ctx,
			"SELECT EXISTS (SELECT 1 FROM pg_subscription WHERE subname = 'mt_sub_2'), (SELECT rolsuper FROM pg_roles WHERE rolname = 'mt_failback_2')").
			Scan(&exists, &super))
		require.False(t, exists)
		require.False(t, super)
	})

	t.Run("refuses a subscription that creates its own slot", func(t *testing.T) {
		err := src.CreateSubscription("mt_sub_3", conninfo, "mt_pub_1", false, "", "mt_failback_2")
		require.ErrorContains(t, err, "must attach to a pre-created slot")
	})

	t.Run("creates nothing when the owner can act as a superuser", func(t *testing.T) {
		// mt_failback_2 reaches su through mid, so the demotion does not take.
		exec("appdb", "CREATE ROLE mid NOLOGIN IN ROLE su", "GRANT mid TO mt_failback_2")
		err := src.CreateSubscription("mt_sub_2", conninfo, "mt_pub_1", false, "mt_sub_2", "mt_failback_2")
		require.ErrorContains(t, err, `the owner of subscription "mt_sub_2" on source, "mt_failback_2", can act as a superuser; it was not created`)

		var exists, super bool
		require.NoError(t, src.conn.QueryRow(ctx,
			"SELECT EXISTS (SELECT 1 FROM pg_subscription WHERE subname = 'mt_sub_2'), (SELECT rolsuper FROM pg_roles WHERE rolname = 'mt_failback_2')").
			Scan(&exists, &super))
		require.False(t, exists)
		require.False(t, super)
	})

	t.Run("refuses a subscription another role owns", func(t *testing.T) {
		exec("appdb", "CREATE SUBSCRIPTION mt_sub_4 CONNECTION 'host=invalid' PUBLICATION p WITH (connect = false)")
		err := checkSubscriptionOwnerDemoted(ctx, src.conn, "mt_sub_4", "mt_failback_2")
		require.ErrorContains(t, err, `owned by "postgres", not the fail-back apply role "mt_failback_2"`)
	})
}
