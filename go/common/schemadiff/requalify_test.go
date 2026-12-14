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

package schemadiff

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

func TestRequalify(t *testing.T) {
	// want is the deparsed statement, which differs from stmt in its
	// formatting as well as its schema.
	for _, tt := range []struct{ name, stmt, want string }{
		{
			// A name in another schema is left as it is.
			name: "table, reference and other schemas",
			stmt: "CREATE TABLE a.t (id bigint PRIMARY KEY, p bigint REFERENCES a.p (id), o bigint REFERENCES other.o (id))",
			want: "CREATE TABLE b.t (id BIGINT PRIMARY KEY, p BIGINT REFERENCES b.p(id), o BIGINT REFERENCES other.o(id))",
		},
		{
			// So is a string literal.
			name: "index",
			stmt: "CREATE UNIQUE INDEX i ON a.t (x) WHERE y = 'a.t'",
			want: "CREATE UNIQUE INDEX i ON b.t USING btree ( x ) WHERE y = 'a.t'",
		},
		{
			name: "view reading a table and calling a function",
			stmt: "CREATE VIEW a.v AS SELECT a.f(x)::a.ty AS y FROM a.t",
			want: "CREATE VIEW b.v AS SELECT CAST(b.f(x) AS b.ty) AS y FROM b.t",
		},
		{
			// And a string body.
			name: "plpgsql function",
			stmt: "CREATE FUNCTION a.f(uuid) RETURNS boolean LANGUAGE plpgsql AS $fn$ BEGIN PERFORM 1 FROM a.t; RETURN true; END $fn$",
			want: "CREATE FUNCTION b.f (UUID) RETURNS BOOLEAN LANGUAGE plpgsql AS $$ BEGIN PERFORM 1 FROM a.t; RETURN true; END $$",
		},
		{
			name: "BEGIN ATOMIC function",
			stmt: "CREATE FUNCTION a.f() RETURNS bigint LANGUAGE sql BEGIN ATOMIC SELECT count(*) FROM a.t; END",
			want: "CREATE FUNCTION b.f () RETURNS BIGINT LANGUAGE sql BEGIN ATOMIC SELECT COUNT(*) FROM b.t; END",
		},
		{
			name: "revoke",
			stmt: "REVOKE EXECUTE ON FUNCTION a.f(uuid) FROM PUBLIC",
			want: "REVOKE EXECUTE ON FUNCTION b.f(UUID) FROM PUBLIC",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Requalify(tt.stmt, "a", "b")
			require.NoError(t, err)
			assert.Equal(t, []string{tt.want}, got)
		})
	}
}

func TestRequalify_Script(t *testing.T) {
	got, err := Requalify(`-- A comment.
CREATE TABLE a.t (id bigint);

-- Another.
CREATE VIEW a.v AS SELECT id FROM a.t;
`, "a", "b")
	require.NoError(t, err)
	assert.Equal(t, []string{
		"CREATE TABLE b.t (id BIGINT)",
		"CREATE VIEW b.v AS SELECT id FROM b.t",
	}, got)

	_, err = Requalify("CREATE TABLE (", "a", "b")
	require.Error(t, err)
}

// TestRequalify_RefusesWhatItDoesNotRewrite requires a statement with a name
// Requalify would miss to fail, not keep that name in the old schema.
func TestRequalify_RefusesWhatItDoesNotRewrite(t *testing.T) {
	for _, stmt := range []string{
		"CREATE TYPE a.e AS ENUM ('x')",
		"CREATE DOMAIN a.d AS integer CHECK (VALUE > 0)",
		"CREATE TRIGGER tr BEFORE INSERT ON a.t FOR EACH ROW EXECUTE FUNCTION a.tf()",
		"GRANT USAGE ON SCHEMA a TO PUBLIC",
		"GRANT SELECT ON ALL TABLES IN SCHEMA a TO PUBLIC",
		"CREATE TABLE a.t (id bigint); CREATE TYPE a.e AS ENUM ('x')",
	} {
		_, err := Requalify(stmt, "a", "b")
		require.ErrorContains(t, err, "requalify does not support", stmt)
		assert.Equal(t, mtrpcpb.Code_UNIMPLEMENTED, mterrors.Code(err), stmt)
	}
}
