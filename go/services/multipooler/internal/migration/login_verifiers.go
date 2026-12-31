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
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// During an import the gateway checks a login against the default
// tablegroup, then passes the client's SCRAM keys on to the source. The login
// works on both sides only if both store the same SCRAM verifier for the
// role: the same salt, iteration count and keys. checkLoginVerifiers refuses
// an import whose login roles don't.

// scramVerifierPrefix starts every SCRAM-SHA-256 verifier in pg_authid.
const scramVerifierPrefix = "SCRAM-SHA-256$"

// maxNamedRoles is how many roles each part of a login-verifier refusal
// names.
const maxNamedRoles = 20

// RoleVerifier is a login role and the password verifier pg_authid stores
// for it: empty when the role has no password. The verifier never leaves the
// process: String and LogValue print only the role's name.
type RoleVerifier struct {
	Name     string
	verifier string
}

// String returns the role's name, never its verifier.
func (r RoleVerifier) String() string { return r.Name }

// LogValue logs the role's name, never its verifier.
func (r RoleVerifier) LogValue() slog.Value { return slog.StringValue(r.Name) }

// loginRoleVerifiersSQL lists every role that can log in, with its password
// verifier, empty when it has none. Reading pg_authid needs a superuser, or
// SELECT granted on it.
const loginRoleVerifiersSQL = `SELECT rolname::text, COALESCE(rolpassword, '') FROM pg_catalog.pg_authid WHERE rolcanlogin ORDER BY 1`

// LoginRoleVerifiers returns every role that can log in to the source, with
// its password verifier, sorted by name. When the connection's role cannot
// read pg_authid, the error says so (see errSourceAuthidUnreadable).
func (s *source) LoginRoleVerifiers() ([]RoleVerifier, error) {
	rows, err := s.conn.Query(s.ctx, loginRoleVerifiersSQL)
	if err != nil {
		return nil, loginRoleVerifiersErr(err)
	}
	defer rows.Close()
	var out []RoleVerifier
	for rows.Next() {
		var r RoleVerifier
		if err := rows.Scan(&r.Name, &r.verifier); err != nil {
			return nil, loginRoleVerifiersErr(err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, loginRoleVerifiersErr(err)
	}
	return out, nil
}

// loginRoleVerifiersErr is the error for a failed read of the source's login
// roles: errSourceAuthidUnreadable when the connection's role may not read
// pg_authid.
func loginRoleVerifiersErr(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == mterrors.PgSSInsufficientPrivilege {
		return errSourceAuthidUnreadable()
	}
	return fmt.Errorf("read the source's login roles: %w", err)
}

// errSourceAuthidUnreadable is the error for a source whose connection's role
// may not read pg_authid, which the login-verifier check needs.
func errSourceAuthidUnreadable() error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSInsufficientPrivilege,
		"the connection's role cannot read pg_catalog.pg_authid on the source", "")
	diag.Detail = "A migration compares the password verifiers of the source's login roles with the default tablegroup's."
	diag.Hint = "Make the connection's role a superuser on the source, or GRANT SELECT ON pg_catalog.pg_authid TO it."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// roleVerifiersSQL reads the password verifiers of the roles named $1.
const roleVerifiersSQL = `SELECT rolname::text, COALESCE(rolpassword, '') FROM pg_catalog.pg_authid WHERE rolname = ANY ($1::text[])`

// RoleVerifiers returns the password verifiers of those of names the target
// has, by role name: empty for a role without a password.
func (t *target) RoleVerifiers(ctx context.Context, names []string) (map[string]string, error) {
	res, err := t.qs.QueryAdminArgs(ctx, roleVerifiersSQL, names)
	if err != nil {
		return nil, fmt.Errorf("read the target's login roles: %w", err)
	}
	out := make(map[string]string, len(res.Rows))
	for _, row := range res.Rows {
		var name, verifier string
		if err := executor.ScanRow(row, &name, &verifier); err != nil {
			return nil, fmt.Errorf("read the target's login roles: %w", err)
		}
		out[name] = verifier
	}
	return out, nil
}

// checkLoginVerifiers refuses unless every role that can log in to the source
// src exists in the default tablegroup with the same SCRAM verifier: the
// whole verifier string, so the same salt, iteration count and keys. It names
// the roles that are missing there, the roles whose verifier differs, and the
// roles whose password on the source is not SCRAM, a role without one
// included. It reads the source's pg_authid over src, so the connection's
// role must be able to read it. CREATE MIGRATION and the first PHASE IMPORT
// run it, and so must going back to the source after a cutover.
func (c *Coordinator) checkLoginVerifiers(ctx context.Context, src migrationSource) error {
	onSource, err := src.LoginRoleVerifiers()
	if err != nil || len(onSource) == 0 {
		return err
	}
	names := make([]string, len(onSource))
	for i, r := range onSource {
		names[i] = r.Name
	}
	onTarget, err := c.target.RoleVerifiers(ctx, names)
	if err != nil {
		return err
	}
	var notScram, missing, differ []string
	for _, r := range onSource {
		t, ok := onTarget[r.Name]
		switch {
		case !strings.HasPrefix(r.verifier, scramVerifierPrefix):
			notScram = append(notScram, r.Name)
		case !ok:
			missing = append(missing, r.Name)
		case t != r.verifier:
			differ = append(differ, r.Name)
		}
	}
	if len(notScram) == 0 && len(missing) == 0 && len(differ) == 0 {
		return nil
	}
	var detail []string
	if len(missing) > 0 {
		detail = append(detail, "Not in the default tablegroup: "+namedRoles(missing)+".")
	}
	if len(differ) > 0 {
		detail = append(detail, "A different SCRAM verifier in the default tablegroup: "+namedRoles(differ)+".")
	}
	if len(notScram) > 0 {
		detail = append(detail, "No SCRAM password on the source: "+namedRoles(notScram)+".")
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		"login roles on the source do not have the same SCRAM verifier in the default tablegroup", "")
	diag.Detail = strings.Join(detail, " ")
	diag.Hint = "The gateway checks a login against the default tablegroup and passes it on to the source, so each role needs the same SCRAM verifier on both. " +
		"Give each role a SCRAM password on the source, then copy its verifier, unchanged, to the default tablegroup."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// namedRoles lists roles, quoted where they need to be, at most
// maxNamedRoles of them.
func namedRoles(roles []string) string {
	named := quoteNames(roles[:min(len(roles), maxNamedRoles)])
	if len(roles) > maxNamedRoles {
		named += fmt.Sprintf(", and %d more", len(roles)-maxNamedRoles)
	}
	return named
}

// checkSourceLoginVerifiers is checkLoginVerifiers over a connection of its
// own to m's source: a switch back to the source runs it before it fences the
// target, since the gateway then passes the clients' keys to the source again.
func (c *Coordinator) checkSourceLoginVerifiers(ctx context.Context, m *Migration) error {
	src, err := c.openSource(ctx, m)
	if err != nil {
		return err
	}
	defer src.close()
	return c.checkLoginVerifiers(ctx, src)
}
