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
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// Test verifiers: a fixed shape, never a real password's.
const (
	appVerifier   = "SCRAM-SHA-256$4096:c2FsdA==$c3RvcmVk:c2VydmVy"
	otherVerifier = "SCRAM-SHA-256$4096:b3RoZXI=$c3RvcmVk:c2VydmVy"
)

// Every login role on the source must have the same SCRAM verifier in the
// default tablegroup.
func TestImport_ChecksLoginVerifiers(t *testing.T) {
	t.Run("the same verifiers", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.logins = []RoleVerifier{{Name: "app", verifier: appVerifier}, {Name: "reader", verifier: otherVerifier}}
		tc.tgt.verifiers = map[string]string{"app": appVerifier, "reader": otherVerifier}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err)
		assert.Contains(t, tc.log, "target.RoleVerifiers")
	})
	t.Run("missing, different and not SCRAM", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.logins = []RoleVerifier{
			{Name: "app", verifier: appVerifier},
			{Name: "Gone", verifier: appVerifier},
			{Name: "hashed", verifier: "md5" + strings.Repeat("0", 32)},
			{Name: "nopass"},
			{Name: "other", verifier: appVerifier},
			{Name: "plain", verifier: "secret"},
		}
		tc.tgt.verifiers = map[string]string{"app": appVerifier, "hashed": "md5" + strings.Repeat("0", 32), "other": otherVerifier}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, "login roles on the source do not have the same SCRAM verifier in the default tablegroup", diag.Message)
		assert.Equal(t, `Not in the default tablegroup: "Gone". A different SCRAM verifier in the default tablegroup: other. No SCRAM password on the source: hashed, nopass, plain.`, diag.Detail)
		assert.Contains(t, diag.Hint, "copy its verifier, unchanged, to the default tablegroup")
		for _, s := range []string{appVerifier, otherVerifier, "secret", "md5"} {
			assert.NotContains(t, err.Error()+diag.Detail+diag.Hint, s, "no verifier is shown")
		}
		assert.Empty(t, tc.catalog.created)
	})
	t.Run("a role differs only in its keys", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.logins = []RoleVerifier{{Name: "app", verifier: appVerifier}}
		tc.tgt.verifiers = map[string]string{"app": strings.Replace(appVerifier, "c2VydmVy", "b3RoZXI=", 1)}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, "A different SCRAM verifier in the default tablegroup: app.", diag.Detail)
	})
	t.Run("many roles", func(t *testing.T) {
		tc := importCoord(t)
		for i := range maxNamedRoles + 3 {
			tc.src.logins = append(tc.src.logins, RoleVerifier{Name: fmt.Sprintf("r%02d", i)})
		}
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.True(t, strings.HasSuffix(diag.Detail, "r19, and 3 more."), diag.Detail)
	})
	t.Run("no login roles", func(t *testing.T) {
		tc := importCoord(t)
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.NoError(t, err)
		assert.NotContains(t, tc.log, "target.RoleVerifiers", "nothing to compare")
	})
	t.Run("the source cannot be read", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.loginsErr = errSourceAuthidUnreadable()
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSInsufficientPrivilege)
		assert.Contains(t, diag.Hint, "GRANT SELECT ON pg_catalog.pg_authid")
	})
	t.Run("the target cannot be read", func(t *testing.T) {
		tc := importCoord(t)
		tc.src.logins = []RoleVerifier{{Name: "app", verifier: appVerifier}}
		tc.tgt.verifiersErr = errors.New("boom")
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.ErrorContains(t, err, "boom")
	})
	t.Run("checked again before the drain", func(t *testing.T) {
		tc := importCoord(t)
		ctx := context.Background()
		p, err := tc.c.CreateMigration(ctx, importParams())
		require.NoError(t, err)
		tc.src.logins = []RoleVerifier{{Name: "app", verifier: appVerifier}}
		drained := 0
		tc.c.drainForImport = func(context.Context) error { drained++; return nil }
		_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
		diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSObjectNotInPrerequisiteState)
		assert.Equal(t, "Not in the default tablegroup: app.", diag.Detail)
		assert.Zero(t, drained, "the shard is not drained")
	})
}

// A RoleVerifier prints and logs its name only.
func TestRoleVerifier_HidesTheVerifier(t *testing.T) {
	r := RoleVerifier{Name: "app", verifier: appVerifier}
	assert.Equal(t, "app", fmt.Sprint(r))
	assert.Equal(t, "[app]", fmt.Sprintf("%v", []RoleVerifier{r}))
	assert.NotContains(t, fmt.Sprintf("%+v", r), "SCRAM")
	var buf bytes.Buffer
	slog.New(slog.NewTextHandler(&buf, nil)).Info("x", "role", r)
	assert.Contains(t, buf.String(), "role=app")
	assert.NotContains(t, buf.String(), "SCRAM")
}

// A source that refuses to read pg_authid is told what the connection's
// role needs; any other failure is passed on.
func TestLoginRoleVerifiersErr(t *testing.T) {
	err := loginRoleVerifiersErr(fmt.Errorf("query: %w", &pgconn.PgError{Code: mterrors.PgSSInsufficientPrivilege, Message: "permission denied for table pg_authid"}))
	diag := requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSInsufficientPrivilege)
	assert.Equal(t, "the connection's role cannot read pg_catalog.pg_authid on the source", diag.Message)

	err = loginRoleVerifiersErr(errors.New("connection reset"))
	assert.EqualError(t, err, "read the source's login roles: connection reset")
}

// The default tablegroup's verifiers are read by name; a role without a
// password reads as empty.
func TestTargetRoleVerifiers(t *testing.T) {
	qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{roleVerifiersSQL: {Rows: []*sqltypes.Row{
		{Values: []sqltypes.Value{sqltypes.Value("app"), sqltypes.Value(appVerifier)}},
		{Values: []sqltypes.Value{sqltypes.Value("nopass"), sqltypes.Value("")}},
	}}}}
	got, err := newTarget(qs).RoleVerifiers(context.Background(), []string{"app", "nopass", "gone"})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"app": appVerifier, "nopass": ""}, got)
	require.Len(t, qs.adminArgs, 1)
	assert.Equal(t, []any{[]string{"app", "nopass", "gone"}}, qs.adminArgs[0].args)

	qs = &fakeQS{scriptedErrs: map[string]error{roleVerifiersSQL: errors.New("boom")}}
	_, err = newTarget(qs).RoleVerifiers(context.Background(), []string{"app"})
	require.EqualError(t, err, "read the target's login roles: boom")
}

// The source's login roles come from pg_authid: roles that cannot log in are
// left out, a verifier set from another server's is stored unchanged, and a
// role that cannot read pg_authid is told what it needs.
func TestSourceLoginRoleVerifiers_RealPostgres(t *testing.T) {
	port := startTestPostgres(t)
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, pgDSN(port, "postgres", "postgres"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(ctx) })
	for _, sql := range []string{
		"ALTER ROLE postgres PASSWORD NULL",
		"CREATE ROLE app LOGIN PASSWORD 'app-password'",
		"CREATE ROLE copied LOGIN",
		"SET password_encryption = 'md5'",
		"CREATE ROLE hashed LOGIN PASSWORD 'hashed-password'",
		"RESET password_encryption",
		"CREATE ROLE nopass LOGIN",
		"CREATE ROLE grp NOLOGIN PASSWORD 'grp-password'",
	} {
		_, err := admin.Exec(ctx, sql)
		require.NoError(t, err, sql)
	}
	// Copy app's verifier to copied, as the platform copies a role's.
	var appStored string
	require.NoError(t, admin.QueryRow(ctx, "SELECT rolpassword FROM pg_authid WHERE rolname = 'app'").Scan(&appStored))
	_, err = admin.Exec(ctx, "ALTER ROLE copied PASSWORD '"+appStored+"'")
	require.NoError(t, err)

	src, err := newSource(ctx, infoOf(pgDSN(port, "postgres", "postgres")))
	require.NoError(t, err)
	t.Cleanup(src.close)
	got, err := src.LoginRoleVerifiers()
	require.NoError(t, err)
	byName := map[string]string{}
	var names []string
	for _, r := range got {
		byName[r.Name] = r.verifier
		names = append(names, r.Name)
	}
	assert.Equal(t, []string{"app", "copied", "hashed", "nopass", "postgres"}, names, "login roles only, sorted")
	assert.True(t, strings.HasPrefix(byName["app"], scramVerifierPrefix))
	assert.Equal(t, byName["app"], byName["copied"], "a copied verifier is stored unchanged")
	assert.True(t, strings.HasPrefix(byName["hashed"], "md5"))
	assert.Empty(t, byName["nopass"])

	// A role that cannot read pg_authid; trust auth lets it connect.
	weak, err := newSource(ctx, infoOf(pgDSN(port, "app", "postgres")))
	require.NoError(t, err)
	t.Cleanup(weak.close)
	_, err = weak.LoginRoleVerifiers()
	_ = requirePgCode(t, err, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.PgSSInsufficientPrivilege)

	// Granted SELECT on pg_authid is enough.
	_, err = admin.Exec(ctx, "GRANT SELECT ON pg_catalog.pg_authid TO app")
	require.NoError(t, err)
	got, err = weak.LoginRoleVerifiers()
	require.NoError(t, err)
	assert.Len(t, got, 5)
}
