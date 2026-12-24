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
			// A reference of fewer than three parts has no schema.
			name: "qualified column references",
			stmt: "CREATE VIEW a.v AS SELECT a.t.x, a.t.*, db.a.t.y, t.z FROM a.t",
			want: "CREATE VIEW b.v AS SELECT b.t.x, b.t.*, db.b.t.y, t.z FROM b.t",
		},
		{
			name: "catalog-qualified names",
			stmt: "CREATE VIEW a.v AS SELECT db.a.f(x)::db.a.ty AS y FROM db.a.t",
			want: "CREATE VIEW b.v AS SELECT CAST(db.b.f(x) AS db.b.ty) AS y FROM db.b.t",
		},
		{
			name: "collations",
			stmt: "CREATE TABLE a.t (x text COLLATE a.c CHECK (x COLLATE a.c > ''))",
			want: "CREATE TABLE b.t (x TEXT COLLATE b.c CHECK (x COLLATE b.c > ''))",
		},
		{
			name: "index collation and operator class",
			stmt: "CREATE INDEX i ON a.t (x COLLATE a.c a.ops)",
			want: "CREATE INDEX i ON b.t USING btree ( x COLLATE b.c b.ops )",
		},
		{
			name: "partition key collation and operator class",
			stmt: "CREATE TABLE a.t (x text) PARTITION BY RANGE (x COLLATE a.c a.ops)",
			want: "CREATE TABLE b.t (x TEXT) PARTITION BY range (x COLLATE b.c b.ops)",
		},
		{
			name: "exclusion operator",
			stmt: "CREATE TABLE a.t (r int4range, EXCLUDE USING gist (r a.ops WITH OPERATOR(a.&&)))",
			want: "CREATE TABLE b.t (r int4range, EXCLUDE USING gist (r b.ops WITH OPERATOR(b.&&)))",
		},
		{
			name: "operators",
			stmt: "CREATE VIEW a.v AS SELECT x OPERATOR(a.+) 1 AS y FROM a.t WHERE x OPERATOR(a.=) ANY (SELECT x FROM a.u) ORDER BY x USING OPERATOR(a.<)",
			want: "CREATE VIEW b.v AS SELECT x OPERATOR(b.+) 1 AS y FROM b.t WHERE x OPERATOR(b.=) ANY (SELECT x FROM b.u) ORDER BY x USING OPERATOR(b.<)",
		},
		{
			name: "tablesample method",
			stmt: "CREATE VIEW a.v AS SELECT x FROM a.t TABLESAMPLE a.m (10)",
			want: "CREATE VIEW b.v AS SELECT x FROM b.t TABLESAMPLE b.m (10)",
		},
		{
			name: "support function",
			stmt: "CREATE FUNCTION a.f(int) RETURNS int LANGUAGE sql SUPPORT a.s AS 'SELECT 1'",
			want: "CREATE FUNCTION b.f (INT) RETURNS INT LANGUAGE sql SUPPORT b.s AS $$SELECT 1$$",
		},
		{
			name: "foreign key added to a table",
			stmt: "ALTER TABLE a.t ADD CONSTRAINT t_p_fkey FOREIGN KEY (p) REFERENCES a.p (id) NOT VALID",
			want: "ALTER TABLE b.t ADD CONSTRAINT t_p_fkey FOREIGN KEY (p) REFERENCES b.p(id) NOT VALID",
		},
		{
			name: "check and exclusion added to a table",
			stmt: "ALTER TABLE a.t ADD CONSTRAINT c CHECK (a.f(x) > 0) NOT VALID, ADD CONSTRAINT e EXCLUDE USING gist (r WITH OPERATOR(a.&&))",
			want: "ALTER TABLE b.t ADD CONSTRAINT c CHECK (b.f(x) > 0) NOT VALID, ADD CONSTRAINT e EXCLUDE USING gist (r WITH OPERATOR(b.&&))",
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
		"CREATE TYPE a.rng AS RANGE (subtype = integer)",
		"CREATE DOMAIN a.d AS integer CHECK (VALUE > 0)",
		"CREATE TRIGGER tr BEFORE INSERT ON a.t FOR EACH ROW EXECUTE FUNCTION a.tf()",
		"GRANT USAGE ON SCHEMA a TO PUBLIC",
		"ALTER TABLE a.t SET SCHEMA a",
		"ALTER TABLE a.t ADD COLUMN c a.ty",
		"ALTER TABLE a.t ADD CONSTRAINT c CHECK (x > 0), DROP COLUMN y",
		"ALTER INDEX a.i RENAME TO j",
		"GRANT SELECT ON ALL TABLES IN SCHEMA a TO PUBLIC",
		"CREATE TABLE a.t (id bigint); CREATE TYPE a.e AS ENUM ('x')",
	} {
		_, err := Requalify(stmt, "a", "b")
		require.ErrorContains(t, err, "requalify does not support", stmt)
		assert.Equal(t, mtrpcpb.Code_UNIMPLEMENTED, mterrors.Code(err), stmt)
	}
}

func TestRequalify_CompositeType(t *testing.T) {
	got, err := Requalify(`CREATE TYPE a.r AS (database text, nested a.other, n text COLLATE a.c, many a.other[]);
CREATE TABLE a.t (target a.r)`, "a", "b")
	require.NoError(t, err)
	assert.Equal(t, []string{
		"CREATE TYPE b.r AS (database TEXT, nested b.other, n TEXT COLLATE b.c, many b.other[])",
		"CREATE TABLE b.t (target b.r)",
	}, got)
}
