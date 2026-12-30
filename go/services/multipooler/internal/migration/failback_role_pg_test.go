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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
	runIn := func(db string, sqls ...string) {
		t.Helper()
		c, err := pgx.Connect(ctx, pgDSN(port, "postgres", db))
		require.NoError(t, err)
		defer func() { _ = c.Close(ctx) }()
		for _, sql := range sqls {
			_, err := c.Exec(ctx, sql)
			require.NoError(t, err, sql)
		}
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
		// The owner gave up privileges apply needs.
		"CREATE TABLE public.noinsert (id int PRIMARY KEY)",
		"ALTER TABLE public.noinsert OWNER TO app",
		"REVOKE INSERT, TRUNCATE ON public.noinsert FROM app",
		"CREATE SCHEMA locked",
		"CREATE TABLE locked.t (id int PRIMARY KEY)",
		"ALTER TABLE locked.t OWNER TO app",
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

	t.Run("superuser-owned tables need no apply role", func(t *testing.T) {
		// climbs is owned by climber, which reaches the superuser boss
		// through mid.
		for _, tables := range [][]string{{"public.admins"}, {"public.climbs"}, {"public.admins", "public.climbs"}} {
			owner, super, err := src.FailbackTableOwner(tables)
			require.NoError(t, err, tables)
			require.True(t, super, tables)
			require.Empty(t, owner)
		}
		err := src.EnsureFailbackApplyRole("mt_failback_3", []string{"public.admins"})
		require.ErrorContains(t, err, "owned by superusers, so fail-back applies to them as a superuser and needs no apply role")
		require.False(t, state("mt_failback_3").exists)
	})

	t.Run("refuses superuser-owned tables mixed with others", func(t *testing.T) {
		_, _, err := src.FailbackTableOwner([]string{"public.orders", "public.admins"})
		require.ErrorContains(t, err, "owned by superusers and by other roles together: public.admins (owned by postgres) are owned by a superuser or a member of one, public.orders (owned by app) are not")
		var refused *failbackTablesRefusedError
		require.ErrorAs(t, err, &refused)

		// More than one other owner as well: the superuser mix is what is
		// reported.
		_, _, err = src.FailbackTableOwner([]string{"public.orders", "public.theirs", "public.climbs"})
		require.ErrorContains(t, err, "public.climbs (owned by climber) are owned by a superuser or a member of one, public.orders (owned by app), public.theirs (owned by other) are not")
		require.Error(t, src.EnsureFailbackApplyRole("mt_failback_3", []string{"public.orders", "public.admins"}))
		require.False(t, state("mt_failback_3").exists)
	})

	t.Run("refuses forced row-level security", func(t *testing.T) {
		// Row-level security that is enabled but not forced does not apply to
		// a member of the owner.
		owner, super, err := src.FailbackTableOwner([]string{"public.orders", "public.rls"})
		require.NoError(t, err)
		require.False(t, super)
		require.Equal(t, "app", owner)

		_, _, err = src.FailbackTableOwner([]string{"public.orders", "public.forced"})
		require.ErrorContains(t, err, "cannot apply to tables that force row-level security: public.forced")
	})

	t.Run("refuses an owner that lacks what apply needs", func(t *testing.T) {
		_, _, err := src.FailbackTableOwner([]string{"public.orders", "public.noinsert", "locked.t"})
		require.ErrorContains(t, err, "which are missing: public.noinsert (app lacks INSERT, TRUNCATE); locked.t (app lacks USAGE on its schema); grant them to the owner")
	})

	t.Run("refuses an empty table list", func(t *testing.T) {
		_, _, err := src.FailbackTableOwner(nil)
		require.ErrorContains(t, err, "no tables")
	})

	t.Run("refuses a missing table", func(t *testing.T) {
		_, _, err := src.FailbackTableOwner([]string{"public.orders", "public.gone"})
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

	t.Run("drop refuses while the role owns a subscription in another database", func(t *testing.T) {
		// The role is cluster-wide, so a subscription anywhere keeps it.
		require.NoError(t, src.EnsureFailbackApplyRole("mt_failback_6", appTables))
		runIn("postgres",
			"ALTER ROLE mt_failback_6 SUPERUSER",
			"CREATE SUBSCRIPTION mt_sub_6 CONNECTION 'host=invalid' PUBLICATION p WITH (connect = false)",
			"ALTER SUBSCRIPTION mt_sub_6 OWNER TO mt_failback_6",
			"ALTER ROLE mt_failback_6 NOSUPERUSER")

		require.ErrorContains(t, src.DropFailbackApplyRole("mt_failback_6"), `still owns subscription(s) mt_sub_6`)
		require.True(t, state("mt_failback_6").exists)

		runIn("postgres", "ALTER SUBSCRIPTION mt_sub_6 SET (slot_name = NONE)", "DROP SUBSCRIPTION mt_sub_6")
		require.NoError(t, src.DropFailbackApplyRole("mt_failback_6"))
	})

	// Without exactly one owner that is not a superuser to hand the role's
	// objects to, the drop reassigns nothing and DROP ROLE fails, naming what
	// the role owns. It runs in one transaction, so the CONNECT grant it
	// revokes first is back.
	for name, memberOf := range map[string][]string{
		"two owners":                   {"app", "other"},
		"no owner":                     nil,
		"only a superuser role (boss)": {"boss"},
	} {
		t.Run("a failed drop changes nothing: "+name, func(t *testing.T) {
			run("CREATE ROLE mt_failback_7 LOGIN")
			run("GRANT CONNECT ON DATABASE appdb TO mt_failback_7")
			for _, g := range memberOf {
				run("GRANT " + g + " TO mt_failback_7")
			}
			run("CREATE TABLE public.left_behind (id int)")
			run("ALTER TABLE public.left_behind OWNER TO mt_failback_7")

			err := src.DropFailbackApplyRole("mt_failback_7")
			require.ErrorContains(t, err, "cannot be dropped because some objects depend on it")

			st := state("mt_failback_7")
			require.True(t, st.exists)
			require.True(t, st.connect)
			var owner string
			require.NoError(t, admin.QueryRow(ctx,
				"SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'public.left_behind'::regclass").Scan(&owner))
			require.Equal(t, "mt_failback_7", owner)

			run("DROP OWNED BY mt_failback_7")
			run("DROP ROLE mt_failback_7")
		})
	}

	t.Run("every method reports a lost connection", func(t *testing.T) {
		dead, err := newSource(ctx, infoOf(pgDSN(port, "postgres", "appdb")))
		require.NoError(t, err)
		require.NoError(t, dead.conn.Close(ctx))

		_, _, err = dead.FailbackTableOwner(appTables)
		require.Error(t, err)
		require.Error(t, dead.EnsureFailbackApplyRole("mt_failback_9", appTables))
		require.Error(t, dead.DropFailbackApplyRole("mt_failback_9"))
	})
}

// The subscription is created, handed to the apply role and the role demoted
// in one transaction, so apply never starts as a superuser. The publisher here
// is another database on the same server.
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
		// A subscription of the same name in another database, owned by a
		// superuser: reading it in place of the one in appdb would fail the
		// owner check.
		"CREATE SUBSCRIPTION mt_sub_1 CONNECTION 'host=invalid' PUBLICATION p WITH (connect = false)",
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
			`SELECT r.rolname::text, r.rolsuper, s.subenabled FROM pg_subscription s JOIN pg_roles r ON r.oid = s.subowner
			  WHERE s.subname = $1 AND s.subdbid = (SELECT oid FROM pg_database WHERE datname = current_database())`,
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
		name, super, err := src.SubscriptionOwner("mt_sub_1")
		require.NoError(t, err)
		require.Equal(t, "mt_failback_1", name, "the subscription in this database, not pubdb's")
		require.False(t, super)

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
		_, _, err = src.SubscriptionOwner("mt_sub_1")
		require.ErrorIs(t, err, pgx.ErrNoRows, "pubdb's mt_sub_1 is not this database's")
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

	created := func(sub string) (exists, roleSuper bool) {
		t.Helper()
		require.NoError(t, src.conn.QueryRow(ctx,
			"SELECT EXISTS (SELECT 1 FROM pg_subscription s JOIN pg_database d ON d.oid = s.subdbid WHERE s.subname = $1 AND d.datname = 'appdb'), (SELECT rolsuper FROM pg_roles WHERE rolname = 'mt_failback_2')",
			sub).Scan(&exists, &roleSuper))
		return exists, roleSuper
	}

	t.Run("a duplicate name creates nothing", func(t *testing.T) {
		exec("appdb", "CREATE SUBSCRIPTION mt_sub_5 CONNECTION 'host=invalid' PUBLICATION p WITH (connect = false)")
		err := src.CreateSubscription("mt_sub_5", conninfo, "mt_pub_1", false, "mt_sub_2", "mt_failback_2")
		require.ErrorContains(t, err, "create subscription on source")
		require.ErrorContains(t, err, "already exists")
		name, _, _ := owner("mt_sub_5")
		require.Equal(t, "postgres", name, "the existing subscription is left alone")
		_, roleSuper := created("mt_sub_5")
		require.False(t, roleSuper)
		exec("appdb", "ALTER SUBSCRIPTION mt_sub_5 SET (slot_name = NONE)", "DROP SUBSCRIPTION mt_sub_5")
	})

	t.Run("a failed hand-over creates nothing, and a retry succeeds", func(t *testing.T) {
		exec("appdb",
			`CREATE FUNCTION public.no_alter_sub() RETURNS event_trigger LANGUAGE plpgsql AS $$
			 BEGIN RAISE EXCEPTION 'no ALTER SUBSCRIPTION today'; END $$`,
			"CREATE EVENT TRIGGER no_alter_sub ON ddl_command_start WHEN TAG IN ('ALTER SUBSCRIPTION') EXECUTE FUNCTION public.no_alter_sub()")
		err := src.CreateSubscription("mt_sub_2", conninfo, "mt_pub_1", false, "mt_sub_2", "mt_failback_2")
		require.ErrorContains(t, err, "hand the subscription to the fail-back apply role")
		require.ErrorContains(t, err, "no ALTER SUBSCRIPTION today")
		exists, roleSuper := created("mt_sub_2")
		require.False(t, exists)
		require.False(t, roleSuper)

		exec("appdb", "DROP EVENT TRIGGER no_alter_sub")
		require.NoError(t, src.CreateSubscription("mt_sub_2", conninfo, "mt_pub_1", false, "mt_sub_2", "mt_failback_2"))
		name, super, enabled := owner("mt_sub_2")
		require.Equal(t, "mt_failback_2", name)
		require.False(t, super)
		require.True(t, enabled)
		require.NoError(t, src.DropSubscription("mt_sub_2"))
	})

	t.Run("creates nothing for a role whose worker could not log in", func(t *testing.T) {
		for _, tt := range []struct{ change, want string }{
			{"ALTER ROLE mt_failback_2 NOLOGIN", `"mt_failback_2" cannot log in`},
			{"ALTER ROLE mt_failback_2 CONNECTION LIMIT 0", `"mt_failback_2" cannot log in`},
			{"REVOKE CONNECT ON DATABASE appdb FROM mt_failback_2", `"mt_failback_2" has no CONNECT on the database`},
		} {
			require.NoError(t, src.EnsureFailbackApplyRole("mt_failback_2", []string{"public.orders"}))
			exec("appdb", tt.change)
			err := src.CreateSubscription("mt_sub_2", conninfo, "mt_pub_1", false, "mt_sub_2", "mt_failback_2")
			require.ErrorContains(t, err, tt.want, tt.change)
			exists, roleSuper := created("mt_sub_2")
			require.False(t, exists, tt.change)
			require.False(t, roleSuper, tt.change)
		}
		require.NoError(t, src.EnsureFailbackApplyRole("mt_failback_2", []string{"public.orders"}))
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

// guardSQLFromDocs returns the guard SQL that migrator_design.md tells
// operators to install, so this test fails when the documented SQL stops
// working.
func guardSQLFromDocs(t *testing.T) string {
	t.Helper()
	doc, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "..", "docs", "migration", "migrator_design.md"))
	require.NoError(t, err)
	_, section, ok := strings.Cut(string(doc), "### Remaining risk: the subscription's connection")
	require.True(t, ok, "the guard's section is gone from migrator_design.md")
	_, block, ok := strings.Cut(section, "```sql\n")
	require.True(t, ok, "the guard's SQL block is gone from migrator_design.md")
	sql, _, ok := strings.Cut(block, "```")
	require.True(t, ok)
	require.Contains(t, sql, "CREATE EVENT TRIGGER")
	return sql
}

// The guard documented for sources older than PostgreSQL 16 refuses the apply
// role's ALTER SUBSCRIPTION and DROP SUBSCRIPTION, both from a client and from
// a trigger while apply runs, and lets the superuser create and drop the
// subscription as Multigres does.
func TestFailbackGuardFromDocs_RealPostgres(t *testing.T) {
	port := startTestPostgres(t, "wal_level = logical")
	ctx := context.Background()

	boot, err := pgx.Connect(ctx, pgDSN(port, "postgres", "postgres"))
	require.NoError(t, err)
	var version int
	require.NoError(t, boot.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version))
	if version >= failbackApplyRoleBelowVersion {
		require.NoError(t, boot.Close(ctx))
		t.Skipf("the guard is for sources older than PostgreSQL 16; this is %d (set %s=postgres:15)", version, testPostgresImageEnv)
	}
	for _, sql := range []string{"CREATE DATABASE pubdb", "CREATE DATABASE appdb", "CREATE ROLE app NOLOGIN"} {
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
	)
	// The table owner's trigger tries to repoint the subscription while apply
	// runs as the apply role, and records the SQLSTATE it gets.
	exec("appdb",
		"CREATE TABLE public.orders (id int PRIMARY KEY)",
		"ALTER TABLE public.orders OWNER TO app",
		"GRANT CREATE ON SCHEMA public TO app",
		"REVOKE CONNECT ON DATABASE appdb FROM PUBLIC",
		"SET ROLE app",
		"CREATE TABLE public.repoint_log (sqlstate text)",
		`CREATE FUNCTION public.repoint() RETURNS trigger LANGUAGE plpgsql AS $$
		 DECLARE got text := 'none';
		 BEGIN
		   BEGIN
		     ALTER SUBSCRIPTION mt_sub_1 CONNECTION 'host=127.0.0.1 port=1 dbname=postgres';
		   EXCEPTION WHEN OTHERS THEN
		     got := SQLSTATE;
		   END;
		   INSERT INTO public.repoint_log VALUES (got);
		   RETURN NEW;
		 END $$`,
		"CREATE TRIGGER repoint BEFORE INSERT ON public.orders FOR EACH ROW EXECUTE FUNCTION public.repoint()",
		"ALTER TABLE public.orders ENABLE ALWAYS TRIGGER repoint",
		"RESET ROLE",
	)
	conninfo := pgDSN(port, "postgres", "pubdb")

	src, err := newSource(ctx, infoOf(pgDSN(port, "postgres", "appdb")))
	require.NoError(t, err)
	t.Cleanup(src.close)
	create := func() {
		t.Helper()
		require.NoError(t, src.EnsureFailbackApplyRole("mt_failback_1", []string{"public.orders"}))
		require.NoError(t, src.CreateSubscription("mt_sub_1", conninfo, "mt_pub_1", false, "mt_sub_1", "mt_failback_1"))
	}
	asApplyRole := func(sql string) error {
		t.Helper()
		c, err := pgx.Connect(ctx, pgDSN(port, "postgres", "appdb"))
		require.NoError(t, err)
		defer func() { _ = c.Close(ctx) }()
		_, err = c.Exec(ctx, "SET ROLE mt_failback_1")
		require.NoError(t, err)
		_, err = c.Exec(ctx, sql)
		return err
	}
	subConninfo := func() string {
		t.Helper()
		var ci string
		require.NoError(t, src.conn.QueryRow(ctx, "SELECT subconninfo FROM pg_subscription WHERE subname = 'mt_sub_1'").Scan(&ci))
		return ci
	}

	// Without the guard the apply role can repoint its subscription: the
	// risk the guard is for.
	create()
	require.NoError(t, asApplyRole("ALTER SUBSCRIPTION mt_sub_1 CONNECTION '"+conninfo+"'"))
	require.NoError(t, src.DropSubscription("mt_sub_1"))

	exec("appdb", guardSQLFromDocs(t))

	// Creating and dropping the subscription, which Multigres does as a
	// superuser, still work.
	create()
	require.NoError(t, src.DropSubscription("mt_sub_1"))
	create()
	before := subConninfo()

	for _, sql := range []string{
		"ALTER SUBSCRIPTION mt_sub_1 CONNECTION 'host=127.0.0.1 port=1 dbname=postgres'",
		"DROP SUBSCRIPTION mt_sub_1",
	} {
		err := asApplyRole(sql)
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr, sql)
		require.Equal(t, "42501", pgErr.Code, sql)
		require.Contains(t, pgErr.Message, "only a superuser may alter or drop a subscription")
	}

	exec("pubdb", "INSERT INTO public.orders VALUES (1)")
	require.Eventually(t, func() bool {
		var n int
		return src.conn.QueryRow(ctx, "SELECT count(*) FROM public.orders").Scan(&n) == nil && n == 1
	}, 30*time.Second, 100*time.Millisecond)
	var got string
	require.NoError(t, src.conn.QueryRow(ctx, "SELECT sqlstate FROM public.repoint_log").Scan(&got))
	require.Equal(t, "42501", got, "the trigger's ALTER SUBSCRIPTION must be refused during apply")
	require.Equal(t, before, subConninfo())

	require.NoError(t, src.DropSubscription("mt_sub_1"))
	require.NoError(t, src.DropFailbackApplyRole("mt_failback_1"))
}
