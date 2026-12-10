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
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/multigres/multigres/go/common/parser/ast"
)

// The fail-back apply role owns the EXPORT reverse subscription on a source
// older than PostgreSQL 16.
//
// Before PostgreSQL 16, only a superuser can create a subscription, and the
// apply worker runs every replicated change as the subscription's owner. The
// owner's identity reaches every trigger, CHECK and domain function, generated
// column and index expression on the replicated tables. When a superuser owns
// the subscription, whoever owns those tables can run code as a superuser. So
// the subscription is handed to this role, which is no superuser, and which
// holds the privileges of the tables' owner and nothing more. Code on the
// tables then runs with the privileges it would have had anyway.
//
// The role logs in, because pre-16 workers are refused for a role without
// LOGIN, and has no password. It gets CONNECT on the database directly, because
// a hard quiesce revokes CONNECT from PUBLIC.

// failbackApplyRoleAttrs are the attributes the apply role is created with, and
// reset to when it already exists, so a role left behind with other attributes
// never applies changes with them.
const failbackApplyRoleAttrs = "LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS INHERIT CONNECTION LIMIT -1 PASSWORD NULL"

// failbackTableOwnersSQL reads, for each table in $1 (quoted
// "schema"."table" names) in order, its owner, whether that owner can act as
// a superuser, and whether the apply role would be subject to the table's
// row-level security on this server. A table that does not resolve yields a
// NULL owner.
//
// A member of the owner bypasses row-level security as the owner does, unless
// the table forces it. PostgreSQL 15 then refuses to copy or apply into the
// table. Before 15 apply does not check row-level security, and the copy does
// not apply it, so the table replicates as it did under a superuser.
const failbackTableOwnersSQL = `
SELECT t.i, r.rolname::text, ` + canActAsSuperuserSQL + `,
       c.relrowsecurity AND c.relforcerowsecurity
         AND current_setting('server_version_num')::int BETWEEN 150000 AND 159999
  FROM unnest($1::text[]) WITH ORDINALITY AS t(tbl, i)
  LEFT JOIN pg_class c ON c.oid = to_regclass(t.tbl)
  LEFT JOIN pg_roles r ON r.oid = c.relowner
 ORDER BY t.i`

// failbackApplyRoleMembershipsSQL lists the roles $1 is a direct member of.
const failbackApplyRoleMembershipsSQL = `
SELECT DISTINCT g.rolname::text, g.rolsuper
  FROM pg_auth_members m
  JOIN pg_roles g ON g.oid = m.roleid
  JOIN pg_roles r ON r.oid = m.member
 WHERE r.rolname = $1
 ORDER BY 1`

// queryer is what the fail-back reads go through: the source connection or a
// transaction on it.
type queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// FailbackTableOwner returns the single role that owns every given table, or an
// error saying why the tables cannot be applied to by a fail-back apply role.
// The apply role becomes a member of the owner, so:
//
//   - the owner must not be a superuser, or belong to one: a member of a
//     superuser role can SET ROLE to it and become a superuser, which is what
//     the apply role exists to prevent;
//   - all tables must share one owner: a member of several owners would let
//     code on one owner's table act on another owner's tables with that
//     owner's privileges;
//   - on PostgreSQL 15, no table may force row-level security, because the
//     server refuses to replicate into it as a role subject to its policies.
//
// The switch to EXPORT and the reseed call this before they touch the current
// link, so a refusal leaves the link as it was.
func (s *source) FailbackTableOwner(tables []string) (string, error) {
	return failbackTableOwner(s.ctx, s.conn, tables)
}

func failbackTableOwner(ctx context.Context, q queryer, tables []string) (string, error) {
	if len(tables) == 0 {
		return "", errors.New("no tables to read the owner of")
	}
	quoted := make([]string, len(tables))
	for i, tbl := range tables {
		quoted[i] = quoteQualifiedName(tbl)
	}
	rows, err := q.Query(ctx, failbackTableOwnersSQL, quoted)
	if err != nil {
		return "", fmt.Errorf("read source table owners: %w", err)
	}
	defer rows.Close()
	var owners []string
	var missing, superOwned, forcedRLS []string
	for rows.Next() {
		var i int
		var owner *string
		var super, forced *bool
		if err := rows.Scan(&i, &owner, &super, &forced); err != nil {
			return "", fmt.Errorf("scan source table owner: %w", err)
		}
		tbl := tables[i-1]
		if owner == nil {
			missing = append(missing, tbl)
			continue
		}
		if *super {
			superOwned = append(superOwned, fmt.Sprintf("%s (owned by %s)", tbl, *owner))
		} else if !slices.Contains(owners, *owner) {
			owners = append(owners, *owner)
		}
		if *forced {
			forcedRLS = append(forcedRLS, tbl)
		}
	}
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("read source table owners: %w", err)
	}
	if len(missing) > 0 {
		return "", fmt.Errorf("source table(s) do not exist: %s", strings.Join(missing, ", "))
	}
	if len(superOwned) > 0 {
		return "", fmt.Errorf("fail-back from a source older than PostgreSQL 16 cannot apply to tables owned by a superuser or a member of one: %s; change their owner to a role that is neither", strings.Join(superOwned, ", "))
	}
	if len(forcedRLS) > 0 {
		return "", fmt.Errorf("fail-back from PostgreSQL 15 cannot apply to tables that force row-level security: %s; run ALTER TABLE ... NO FORCE ROW LEVEL SECURITY on them", strings.Join(forcedRLS, ", "))
	}
	if len(owners) > 1 {
		slices.Sort(owners)
		return "", fmt.Errorf("fail-back from a source older than PostgreSQL 16 needs every migrated table to have one owner, found %s; change the tables to one owner", strings.Join(owners, ", "))
	}
	return owners[0], nil
}

// EnsureFailbackApplyRole creates the fail-back apply role for the given tables,
// or resets an existing one to exactly what it needs: the attributes in
// failbackApplyRoleAttrs, membership in the tables' owner and in no other role,
// and CONNECT on the database. It fails, changing nothing, when the tables
// cannot be applied to by such a role (see FailbackTableOwner). Idempotent.
//
// The caller must be a superuser: the apply role is only used on a source older
// than PostgreSQL 16, where only a superuser can create the subscription.
func (s *source) EnsureFailbackApplyRole(role string, tables []string) error {
	tx, err := s.conn.Begin(s.ctx)
	if err != nil {
		return fmt.Errorf("begin fail-back apply role setup: %w", err)
	}
	defer func() { _ = tx.Rollback(s.ctx) }()

	owner, err := failbackTableOwner(s.ctx, tx, tables)
	if err != nil {
		return err
	}
	var db string
	if err := tx.QueryRow(s.ctx, "SELECT current_database()").Scan(&db); err != nil {
		return fmt.Errorf("read source current_database: %w", err)
	}
	var exists bool
	if err := tx.QueryRow(s.ctx, "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)", role).Scan(&exists); err != nil {
		return fmt.Errorf("check fail-back apply role: %w", err)
	}
	memberships, _, err := failbackApplyRoleMemberships(s.ctx, tx, role)
	if err != nil {
		return err
	}

	q := ast.QuoteIdentifier(role)
	verb := "CREATE ROLE "
	if exists {
		verb = "ALTER ROLE "
	}
	stmts := []string{verb + q + " " + failbackApplyRoleAttrs}
	for _, m := range memberships {
		if m != owner {
			stmts = append(stmts, "REVOKE "+ast.QuoteIdentifier(m)+" FROM "+q)
		}
	}
	if !slices.Contains(memberships, owner) {
		stmts = append(stmts, "GRANT "+ast.QuoteIdentifier(owner)+" TO "+q)
	}
	stmts = append(stmts,
		"GRANT CONNECT ON DATABASE "+ast.QuoteIdentifier(db)+" TO "+q,
		"COMMENT ON ROLE "+q+" IS "+ast.QuoteStringLiteral("Multigres fail-back apply role; owns the migration's reverse subscription"),
	)
	for _, stmt := range stmts {
		if _, err := tx.Exec(s.ctx, stmt); err != nil {
			return fmt.Errorf("set up fail-back apply role %q: %w", role, err)
		}
	}
	if err := tx.Commit(s.ctx); err != nil {
		return fmt.Errorf("commit fail-back apply role setup: %w", err)
	}
	return nil
}

// DropFailbackApplyRole drops the fail-back apply role. Drop the subscription it
// owns first; it refuses while the role still owns one. Anything else the role
// owns in this database, which only code running during apply could have
// created, is handed to the tables' owner rather than dropped, since it may
// hold the customer's data, and never to a superuser, since a function it owns
// could be SECURITY DEFINER. Idempotent: a role that does not exist is a no-op.
func (s *source) DropFailbackApplyRole(role string) error {
	tx, err := s.conn.Begin(s.ctx)
	if err != nil {
		return fmt.Errorf("begin fail-back apply role drop: %w", err)
	}
	defer func() { _ = tx.Rollback(s.ctx) }()

	var exists bool
	if err := tx.QueryRow(s.ctx, "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)", role).Scan(&exists); err != nil {
		return fmt.Errorf("check fail-back apply role: %w", err)
	}
	if !exists {
		return nil
	}
	var subs []string
	rows, err := tx.Query(s.ctx,
		"SELECT subname::text FROM pg_subscription s JOIN pg_roles r ON r.oid = s.subowner WHERE r.rolname = $1 ORDER BY 1", role)
	if err != nil {
		return fmt.Errorf("read subscriptions of fail-back apply role: %w", err)
	}
	for rows.Next() {
		var sub string
		if err := rows.Scan(&sub); err != nil {
			rows.Close()
			return fmt.Errorf("scan subscription of fail-back apply role: %w", err)
		}
		subs = append(subs, sub)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read subscriptions of fail-back apply role: %w", err)
	}
	if len(subs) > 0 {
		return fmt.Errorf("fail-back apply role %q still owns subscription(s) %s; drop them first", role, strings.Join(subs, ", "))
	}

	_, owners, err := failbackApplyRoleMemberships(s.ctx, tx, role)
	if err != nil {
		return err
	}
	var db string
	if err := tx.QueryRow(s.ctx, "SELECT current_database()").Scan(&db); err != nil {
		return fmt.Errorf("read source current_database: %w", err)
	}

	q := ast.QuoteIdentifier(role)
	stmts := []string{"REVOKE CONNECT ON DATABASE " + ast.QuoteIdentifier(db) + " FROM " + q}
	// With one owner to hand them to, the role's objects in this database are
	// reassigned and then DROP OWNED, finding none, only revokes its remaining
	// privileges. Without one, both are skipped: DROP OWNED would drop the
	// objects, so DROP ROLE fails instead and says what the role still owns.
	if len(owners) == 1 {
		stmts = append(stmts,
			"REASSIGN OWNED BY "+q+" TO "+ast.QuoteIdentifier(owners[0]),
			"DROP OWNED BY "+q,
		)
	}
	stmts = append(stmts, "DROP ROLE "+q)
	for _, stmt := range stmts {
		if _, err := tx.Exec(s.ctx, stmt); err != nil {
			return fmt.Errorf("drop fail-back apply role %q: %w", role, err)
		}
	}
	if err := tx.Commit(s.ctx); err != nil {
		return fmt.Errorf("commit fail-back apply role drop: %w", err)
	}
	return nil
}

// failbackApplyRoleMemberships lists every role the apply role is a direct
// member of (all), and those of them that are not superusers (notSuper): the
// tables' owner, when EnsureFailbackApplyRole set the role up.
func failbackApplyRoleMemberships(ctx context.Context, q queryer, role string) (all, notSuper []string, err error) {
	rows, err := q.Query(ctx, failbackApplyRoleMembershipsSQL, role)
	if err != nil {
		return nil, nil, fmt.Errorf("read fail-back apply role memberships: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var super bool
		if err := rows.Scan(&name, &super); err != nil {
			return nil, nil, fmt.Errorf("scan fail-back apply role membership: %w", err)
		}
		all = append(all, name)
		if !super {
			notSuper = append(notSuper, name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("read fail-back apply role memberships: %w", err)
	}
	return all, notSuper, nil
}
