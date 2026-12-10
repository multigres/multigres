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
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

func TestSplitStatements(t *testing.T) {
	script := `-- a comment
SET x = 1;;
CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql
    BEGIN ATOMIC
     SELECT CASE WHEN x > 0 THEN 1 ELSE 0 END;
     SELECT x;
    END;
CREATE FUNCTION g() RETURNS text AS $$ begin return 'a;b'; end $$ LANGUAGE plpgsql;
CREATE RULE r AS ON INSERT TO v DO INSTEAD (INSERT INTO t VALUES (1); SELECT 1);
/* a; comment */ SELECT ';'
`
	got, err := splitStatements(script)
	require.NoError(t, err)
	assert.Equal(t, []string{
		"SET x = 1;",
		"CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql\n    BEGIN ATOMIC\n     SELECT CASE WHEN x > 0 THEN 1 ELSE 0 END;\n     SELECT x;\n    END;",
		"CREATE FUNCTION g() RETURNS text AS $$ begin return 'a;b'; end $$ LANGUAGE plpgsql;",
		"CREATE RULE r AS ON INSERT TO v DO INSTEAD (INSERT INTO t VALUES (1); SELECT 1);",
		"SELECT ';'",
	}, got)
}

func TestRewriteDump_Import(t *testing.T) {
	dump, err := os.ReadFile("testdata/import_dump.sql")
	require.NoError(t, err)
	got, err := rewriteDump(string(dump), dumpImportRules([]string{"app", "public"}, []string{"app"})...)
	require.NoError(t, err)

	assert.NotContains(t, got, `\restrict`, "psql meta-commands go")
	for _, gone := range []string{
		"CREATE SCHEMA public;",
		"ALTER SCHEMA public OWNER TO pg_database_owner;",
		"COMMENT ON SCHEMA public IS 'pub';",
		"GRANT USAGE ON SCHEMA public TO bob;",
	} {
		assert.NotContains(t, got, gone, "the existing schema is left as it is")
	}
	for _, kept := range []string{
		"CREATE SCHEMA app;",
		"ALTER SCHEMA app OWNER TO alice;",
		"COMMENT ON SCHEMA app IS 'the app';",
		"GRANT USAGE ON SCHEMA app TO bob;",
		"ALTER TABLE ONLY app.items ALTER COLUMN note SET (n_distinct=5);",
		"    BEGIN ATOMIC\n SELECT\n",
		"CREATE TABLE public.orders (",
	} {
		assert.Contains(t, got, kept)
	}

	before, err := splitStatements(stripMetaCommands(string(dump)))
	require.NoError(t, err)
	after, err := splitStatements(got)
	require.NoError(t, err)
	assert.Len(t, after, len(before)-4, "only the four statements on the existing schema go")
	for _, stmt := range after {
		assert.Contains(t, string(dump), stmt, "every other statement is applied as pg_dump wrote it")
	}
}

func TestRewriteDump_DropsPgAttver(t *testing.T) {
	for name, c := range map[string]struct{ in, want string }{
		"the only option":   {"ALTER TABLE ONLY app.items ALTER COLUMN id SET (pg_attver=1);", ""},
		"one of several":    {"ALTER TABLE ONLY app.items ALTER COLUMN note SET (n_distinct=5, pg_attver=1);", "ALTER TABLE ONLY app.items ALTER COLUMN note SET (n_distinct = 5);\n"},
		"no pg_attver":      {"ALTER TABLE ONLY app.items ALTER COLUMN note SET (n_distinct=5);", "ALTER TABLE ONLY app.items ALTER COLUMN note SET (n_distinct=5);\n"},
		"another statement": {"ALTER TABLE app.items ADD COLUMN pg_attver int;", "ALTER TABLE app.items ADD COLUMN pg_attver int;\n"},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := rewriteDump(c.in, dumpImportRules(nil, nil)...)
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
		})
	}
}

func TestRewriteDump_KeepsWhatItCannotParse(t *testing.T) {
	in := "CREATE SCHEMA public;\nTHIS IS NOT SQL;\n"
	got, err := rewriteDump(in, dumpImportRules([]string{"public"}, nil)...)
	require.NoError(t, err)
	assert.Equal(t, "THIS IS NOT SQL;\n", got)
	assert.False(t, strings.Contains(got, "CREATE SCHEMA"))
}

// ApplySchema ends the script with RESET ALL, so the session parameters a
// pg_dump script sets do not stay on the pooled admin connection.
func TestApplySchema_ResetsTheSessionParameters(t *testing.T) {
	qs := mock.NewQueryService()
	var sent string
	qs.AddQueryPatternWithCallback(`(?s)^SET search_path`, &sqltypes.Result{}, func(q string) { sent = q })
	require.NoError(t, newTarget(qs).ApplySchema(context.Background(), "SET search_path = '';\nCREATE TABLE app.t ();"))
	assert.Equal(t, "SET search_path = '';\nCREATE TABLE app.t ();\nRESET ALL;", sent)
}

// DryRunSchema succeeds only when the script applied whole, which the error
// its added last statement raises shows.
func TestDryRunSchema(t *testing.T) {
	for name, c := range map[string]struct {
		err     error
		wantErr string
	}{
		"the script applied whole": {err: mterrors.NewPgError("ERROR", dryRunSQLState, "dry run", "")},
		"a statement failed":       {err: mterrors.NewPgError("ERROR", "22023", `unrecognized parameter "pg_attver"`, ""), wantErr: "pg_attver"},
		"nothing failed":           {wantErr: "not rolled back"},
	} {
		t.Run(name, func(t *testing.T) {
			qs := mock.NewQueryService()
			var sent string
			if c.err != nil {
				qs.AddQueryPatternWithError(`(?s)^CREATE TABLE`, c.err)
			} else {
				qs.AddQueryPatternWithCallback(`(?s)^CREATE TABLE`, &sqltypes.Result{}, func(q string) { sent = q })
			}
			err := newTarget(qs).DryRunSchema(context.Background(), "CREATE TABLE app.t ();")
			if c.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, c.wantErr)
			if c.err == nil {
				assert.True(t, strings.HasSuffix(sent, dryRunEnd), "the script ends with the statement that raises")
			}
		})
	}
}
