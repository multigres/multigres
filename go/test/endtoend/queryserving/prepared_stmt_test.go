// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package queryserving

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestSimpleProtocolPreparedStatements tests PREPARE/EXECUTE/DEALLOCATE via the
// simple query protocol, verifying that the gateway handles them locally using
// the prepared statement consolidator (analogous to the extended query protocol).
// Each subtest runs against both direct PostgreSQL and multigateway to ensure
// the proxy behavior matches native PostgreSQL exactly.
func TestSimpleProtocolPreparedStatements(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping prepared statement test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	setup := getSharedSetup(t)

	for _, target := range setup.ComparisonTargets(t) {
		t.Run(target.Name, func(t *testing.T) {
			connStr := shardsetup.GetTestUserDSN("localhost", target.Port, "sslmode=disable", "connect_timeout=5")
			db, err := sql.Open("postgres", connStr)
			require.NoError(t, err)
			defer db.Close()

			// Force a single connection so all statements go to the same session.
			db.SetMaxOpenConns(1)

			ctx := utils.WithTimeout(t, 30*time.Second)

			tableName := fmt.Sprintf("prep_test_%d", time.Now().UnixNano())
			_, err = db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, value TEXT)", tableName))
			require.NoError(t, err)
			defer func() {
				_, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+tableName)
			}()

			_, err = db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 'hello'), (2, 'world'), (3, 'foo')", tableName))
			require.NoError(t, err)

			t.Run("prepare_and_execute_no_params", func(t *testing.T) {
				_, err := db.ExecContext(ctx, fmt.Sprintf("PREPARE allrows AS SELECT id, value FROM %s ORDER BY id", tableName))
				require.NoError(t, err)

				rows, err := db.QueryContext(ctx, "EXECUTE allrows")
				require.NoError(t, err)
				defer rows.Close()

				var ids []int
				var vals []string
				for rows.Next() {
					var id int
					var val string
					require.NoError(t, rows.Scan(&id, &val))
					ids = append(ids, id)
					vals = append(vals, val)
				}
				require.NoError(t, rows.Err())
				assert.Equal(t, []int{1, 2, 3}, ids)
				assert.Equal(t, []string{"hello", "world", "foo"}, vals)

				_, err = db.ExecContext(ctx, "DEALLOCATE allrows")
				require.NoError(t, err)
			})

			t.Run("prepare_and_execute_with_params", func(t *testing.T) {
				_, err := db.ExecContext(ctx, fmt.Sprintf("PREPARE byid (int) AS SELECT value FROM %s WHERE id = $1", tableName))
				require.NoError(t, err)

				var value string
				err = db.QueryRowContext(ctx, "EXECUTE byid(1)").Scan(&value)
				require.NoError(t, err)
				assert.Equal(t, "hello", value)

				err = db.QueryRowContext(ctx, "EXECUTE byid(2)").Scan(&value)
				require.NoError(t, err)
				assert.Equal(t, "world", value)

				_, err = db.ExecContext(ctx, "DEALLOCATE byid")
				require.NoError(t, err)
			})

			t.Run("prepare_and_execute_with_string_param", func(t *testing.T) {
				_, err := db.ExecContext(ctx, fmt.Sprintf("PREPARE byval (text) AS SELECT id FROM %s WHERE value = $1", tableName))
				require.NoError(t, err)

				var id int
				err = db.QueryRowContext(ctx, "EXECUTE byval('foo')").Scan(&id)
				require.NoError(t, err)
				assert.Equal(t, 3, id)

				_, err = db.ExecContext(ctx, "DEALLOCATE byval")
				require.NoError(t, err)
			})

			t.Run("execute_nonexistent_fails", func(t *testing.T) {
				_, err := db.ExecContext(ctx, "EXECUTE nonexistent")
				require.Error(t, err)
				var pqErr *pq.Error
				require.True(t, errors.As(err, &pqErr), "expected *pq.Error, got %T", err)
				assert.Equal(t, pqerror.Code(mterrors.PgSSInvalidSQLStatementName), pqErr.Code)
			})

			t.Run("deallocate_nonexistent_fails", func(t *testing.T) {
				_, err := db.ExecContext(ctx, "DEALLOCATE nonexistent")
				require.Error(t, err)
				var pqErr *pq.Error
				require.True(t, errors.As(err, &pqErr), "expected *pq.Error, got %T", err)
				assert.Equal(t, pqerror.Code(mterrors.PgSSInvalidSQLStatementName), pqErr.Code)
			})

			t.Run("deallocate_all", func(t *testing.T) {
				_, err := db.ExecContext(ctx, fmt.Sprintf("PREPARE plan1 AS SELECT 1 FROM %s", tableName)) //nolint:perfsprint // gosec G202 flags string concatenation
				require.NoError(t, err)
				_, err = db.ExecContext(ctx, fmt.Sprintf("PREPARE plan2 AS SELECT 2 FROM %s", tableName)) //nolint:perfsprint // gosec G202 flags string concatenation
				require.NoError(t, err)

				_, err = db.ExecContext(ctx, "DEALLOCATE ALL")
				require.NoError(t, err)

				// Both should be gone
				_, err = db.ExecContext(ctx, "EXECUTE plan1")
				require.Error(t, err)
				_, err = db.ExecContext(ctx, "EXECUTE plan2")
				require.Error(t, err)
			})

			t.Run("prepare_duplicate_name_fails", func(t *testing.T) {
				_, err := db.ExecContext(ctx, fmt.Sprintf("PREPARE dup_name AS SELECT id FROM %s WHERE id = 1", tableName))
				require.NoError(t, err)
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE dup_name") }()

				_, err = db.ExecContext(ctx, fmt.Sprintf("PREPARE dup_name AS SELECT id FROM %s WHERE id = 2", tableName))
				require.Error(t, err)
				var pqErr *pq.Error
				require.True(t, errors.As(err, &pqErr), "expected *pq.Error, got %T", err)
				assert.Equal(t, pqerror.Code(mterrors.PgSSDuplicatePreparedStmt), pqErr.Code)

				// The original statement must still resolve to its first definition.
				var id int
				err = db.QueryRowContext(ctx, "EXECUTE dup_name").Scan(&id)
				require.NoError(t, err)
				assert.Equal(t, 1, id)
			})

			t.Run("prepare_reuse", func(t *testing.T) {
				_, err := db.ExecContext(ctx, fmt.Sprintf("PREPARE reusable AS SELECT id, value FROM %s ORDER BY id LIMIT 1", tableName))
				require.NoError(t, err)

				// Execute multiple times - should work each time
				for i := range 3 {
					var id int
					var val string
					err = db.QueryRowContext(ctx, "EXECUTE reusable").Scan(&id, &val)
					require.NoError(t, err, "EXECUTE attempt %d", i+1)
					assert.Equal(t, 1, id)
					assert.Equal(t, "hello", val)
				}

				_, err = db.ExecContext(ctx, "DEALLOCATE reusable")
				require.NoError(t, err)
			})
		})
	}
}

// TestPreparedStatementTransactionSemantics verifies that SQL-level prepared
// statements follow PostgreSQL's session-scoped lifecycle, not transaction
// rollback semantics. In particular, PREPARE and DEALLOCATE are not undone by
// ROLLBACK or ROLLBACK TO SAVEPOINT.
func TestPreparedStatementTransactionSemantics(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping prepared statement transaction semantics test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	setup := getSharedSetup(t)

	for _, target := range setup.ComparisonTargets(t) {
		t.Run(target.Name, func(t *testing.T) {
			connStr := shardsetup.GetTestUserDSN("localhost", target.Port, "sslmode=disable", "connect_timeout=5")
			db, err := sql.Open("postgres", connStr)
			require.NoError(t, err)
			defer db.Close()

			// Force a single client session so PREPARE/EXECUTE/DEALLOCATE and the
			// transaction control statements all target the same PostgreSQL session.
			db.SetMaxOpenConns(1)

			ctx := utils.WithTimeout(t, 30*time.Second)
			suffix := strconv.FormatInt(time.Now().UnixNano(), 10)

			t.Run("prepare_inside_transaction_survives_full_rollback", func(t *testing.T) {
				stmtName := "tx_p_" + suffix
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE "+stmtName) }()
				defer func() { _, _ = db.ExecContext(ctx, "ROLLBACK") }()

				execPreparedTestSQL(t, ctx, db, "BEGIN")
				execPreparedTestSQL(t, ctx, db, "PREPARE "+stmtName+" AS SELECT 'tx_p survived full rollback' AS proof, 42 AS val")
				execPreparedTestSQL(t, ctx, db, "ROLLBACK")

				var proof string
				var val int
				err := db.QueryRowContext(ctx, "EXECUTE "+stmtName).Scan(&proof, &val)
				require.NoError(t, err)
				assert.Equal(t, "tx_p survived full rollback", proof)
				assert.Equal(t, 42, val)
			})

			t.Run("prepare_inside_savepoint_survives_rollback_to_savepoint", func(t *testing.T) {
				stmtName := "sp_p_" + suffix
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE "+stmtName) }()
				defer func() { _, _ = db.ExecContext(ctx, "ROLLBACK") }()

				execPreparedTestSQL(t, ctx, db, "BEGIN")
				execPreparedTestSQL(t, ctx, db, "SAVEPOINT sp")
				execPreparedTestSQL(t, ctx, db, "PREPARE "+stmtName+" AS SELECT 'sp_p survived rollback to savepoint' AS proof, 43 AS val")
				execPreparedTestSQL(t, ctx, db, "ROLLBACK TO SAVEPOINT sp")

				var proof string
				var val int
				err := db.QueryRowContext(ctx, "EXECUTE "+stmtName).Scan(&proof, &val)
				require.NoError(t, err)
				assert.Equal(t, "sp_p survived rollback to savepoint", proof)
				assert.Equal(t, 43, val)

				execPreparedTestSQL(t, ctx, db, "ROLLBACK")
			})

			t.Run("deallocate_inside_transaction_is_not_undone_by_full_rollback", func(t *testing.T) {
				stmtName := "del_p_" + suffix
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE "+stmtName) }()
				defer func() { _, _ = db.ExecContext(ctx, "ROLLBACK") }()

				execPreparedTestSQL(t, ctx, db, "PREPARE "+stmtName+" AS SELECT 'del_p should be gone' AS proof, 44 AS val")
				execPreparedTestSQL(t, ctx, db, "BEGIN")
				execPreparedTestSQL(t, ctx, db, "DEALLOCATE "+stmtName)
				execPreparedTestSQL(t, ctx, db, "ROLLBACK")

				_, err := db.ExecContext(ctx, "EXECUTE "+stmtName)
				assertInvalidPreparedStatementName(t, err)
			})

			t.Run("deallocate_inside_savepoint_is_not_undone_by_rollback_to_savepoint", func(t *testing.T) {
				stmtName := "del_sp_p_" + suffix
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE "+stmtName) }()
				defer func() { _, _ = db.ExecContext(ctx, "ROLLBACK") }()

				execPreparedTestSQL(t, ctx, db, "PREPARE "+stmtName+" AS SELECT 'del_sp_p should be gone' AS proof, 45 AS val")
				execPreparedTestSQL(t, ctx, db, "BEGIN")
				execPreparedTestSQL(t, ctx, db, "SAVEPOINT sp")
				execPreparedTestSQL(t, ctx, db, "DEALLOCATE "+stmtName)
				execPreparedTestSQL(t, ctx, db, "ROLLBACK TO SAVEPOINT sp")

				_, err := db.ExecContext(ctx, "EXECUTE "+stmtName)
				assertInvalidPreparedStatementName(t, err)
			})

			t.Run("backend_prepared_connstate_survives_reserved_rollback", func(t *testing.T) {
				// The temp table pins the multigateway session to one multipooler
				// backend after ROLLBACK. SELECT 1 is the first statement after BEGIN,
				// so it opens the backend transaction and captures the transaction
				// snapshot. The following wrapped EXECUTE parses the canonical prepared
				// statement on that backend inside the already-open transaction, after
				// the snapshot was captured. If multipooler transaction snapshots
				// restored PreparedStatements, ROLLBACK would drop the in-memory entry
				// while the backend still has the prepared statement, and the second
				// wrapped EXECUTE would try to Parse the same canonical name again.
				stmtName := "backend_p_" + suffix
				proofWant := "backend prepared statement survived rollback " + suffix
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE "+stmtName) }()
				defer func() { _, _ = db.ExecContext(ctx, "DISCARD TEMP") }()
				defer func() { _, _ = db.ExecContext(ctx, "ROLLBACK") }()

				execPreparedTestSQL(t, ctx, db, "CREATE TEMP TABLE ps_pin_"+suffix+"(x int)")
				execPreparedTestSQL(t, ctx, db, "PREPARE "+stmtName+" AS SELECT '"+proofWant+"' AS proof, 9001 AS val")
				execPreparedTestSQL(t, ctx, db, "BEGIN")

				var one int
				err := db.QueryRowContext(ctx, "SELECT 1").Scan(&one)
				require.NoError(t, err)
				assert.Equal(t, 1, one)

				drainPreparedRows(t, ctx, db, "EXPLAIN (COSTS OFF) EXECUTE "+stmtName)

				execPreparedTestSQL(t, ctx, db, "ROLLBACK")

				drainPreparedRows(t, ctx, db, "EXPLAIN (COSTS OFF) EXECUTE "+stmtName)

				execPreparedTestSQL(t, ctx, db, "DEALLOCATE "+stmtName)
				execPreparedTestSQL(t, ctx, db, "DISCARD TEMP")
			})
		})
	}
}

func execPreparedTestSQL(t *testing.T, ctx context.Context, db *sql.DB, query string) {
	t.Helper()
	_, err := db.ExecContext(ctx, query)
	require.NoError(t, err)
}

func drainPreparedRows(t *testing.T, ctx context.Context, db *sql.DB, query string) {
	t.Helper()
	rows, err := db.QueryContext(ctx, query)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
	}
	require.NoError(t, rows.Err())
}

func assertInvalidPreparedStatementName(t *testing.T, err error) {
	t.Helper()
	assertPQErrorCode(t, err, mterrors.PgSSInvalidSQLStatementName)
}

func assertPQErrorCode(t *testing.T, err error, code string) {
	t.Helper()
	require.Error(t, err)
	var pqErr *pq.Error
	require.True(t, errors.As(err, &pqErr), "expected *pq.Error, got %T", err)
	assert.Equal(t, pqerror.Code(code), pqErr.Code)
}

// TestSQLPrepareEagerParseInTransaction verifies PostgreSQL's prepare-time
// transaction semantics: PREPARE inside a transaction validates immediately and
// holds relation locks until the transaction ends.
func TestSQLPrepareEagerParseInTransaction(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping SQL PREPARE eager parse test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	setup := getSharedSetup(t)

	for _, target := range setup.ComparisonTargets(t) {
		t.Run(target.Name, func(t *testing.T) {
			ctx := utils.WithTimeout(t, 30*time.Second)
			connStr := shardsetup.GetTestUserDSN("localhost", target.Port, "sslmode=disable", "connect_timeout=5")

			t.Run("missing_table_fails_at_prepare_time", func(t *testing.T) {
				db, err := sql.Open("postgres", connStr)
				require.NoError(t, err)
				defer db.Close()
				db.SetMaxOpenConns(1)

				_, err = db.ExecContext(ctx, "BEGIN")
				require.NoError(t, err)
				defer func() { _, _ = db.ExecContext(ctx, "ROLLBACK") }()

				_, err = db.ExecContext(ctx, "PREPARE missing_prepare AS SELECT * FROM prepare_missing_relation")
				assertPQErrorCode(t, err, "42P01")

				_, err = db.ExecContext(ctx, "SELECT 1")
				assertPQErrorCode(t, err, mterrors.PgSSInFailedTransaction)

				_, err = db.ExecContext(ctx, "ROLLBACK")
				require.NoError(t, err)
			})

			t.Run("prepare_lock_blocks_drop_until_transaction_ends", func(t *testing.T) {
				db1, err := sql.Open("postgres", connStr)
				require.NoError(t, err)
				defer db1.Close()
				db1.SetMaxOpenConns(1)

				db2, err := sql.Open("postgres", connStr)
				require.NoError(t, err)
				defer db2.Close()
				db2.SetMaxOpenConns(1)

				suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
				tableName := "prepare_lock_" + suffix
				stmtName := "prepare_lock_stmt_" + suffix
				_, err = db1.ExecContext(ctx, "CREATE TABLE "+tableName+" (id int)")
				require.NoError(t, err)
				defer func() { _, _ = db1.ExecContext(ctx, "DROP TABLE IF EXISTS "+tableName) }()

				_, err = db1.ExecContext(ctx, "BEGIN")
				require.NoError(t, err)
				defer func() { _, _ = db1.ExecContext(ctx, "ROLLBACK") }()
				_, err = db1.ExecContext(ctx, "PREPARE "+stmtName+" AS SELECT * FROM "+tableName)
				require.NoError(t, err)

				_, err = db2.ExecContext(ctx, "SET lock_timeout = '250ms'")
				require.NoError(t, err)
				_, err = db2.ExecContext(ctx, "ALTER TABLE "+tableName+" ADD COLUMN blocked int")
				assertPQErrorCode(t, err, "55P03")
				_, err = db2.ExecContext(ctx, "DROP TABLE "+tableName)
				assertPQErrorCode(t, err, "55P03")

				_, err = db1.ExecContext(ctx, "ROLLBACK")
				require.NoError(t, err)
				_, err = db2.ExecContext(ctx, "DROP TABLE "+tableName)
				require.NoError(t, err)
			})
		})
	}
}

// TestWrappedPreparedStatementExecution covers wrapped EXECUTE forms
// (EXPLAIN EXECUTE and CREATE TABLE AS EXECUTE). Without the wrapped-EXECUTE
// fix (MUL-314), multigateway stores SQL-level PREPARE only in the gateway
// consolidator and the backend session has no such statement, so any wrapper
// that references the prepared statement by name fails with
// "prepared statement ... does not exist".
//
// The fix unwraps these statements in the planner: the inner ExecuteStmt.Name
// is rewritten from the user name to the canonical consolidator name, and the
// PreparedStatement metadata is attached to the Route so the multipooler
// calls ensurePrepared() on the backend connection before running the query.
// This test exercises the full pipeline against both direct PostgreSQL and
// multigateway via GetComparisonTargets.
func TestWrappedPreparedStatementExecution(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping wrapped prepared statement test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	setup := getSharedSetup(t)

	for _, target := range setup.ComparisonTargets(t) {
		t.Run(target.Name, func(t *testing.T) {
			connStr := shardsetup.GetTestUserDSN("localhost", target.Port, "sslmode=disable", "connect_timeout=5")
			db, err := sql.Open("postgres", connStr)
			require.NoError(t, err)
			defer db.Close()

			// Single connection so PREPARE and subsequent wrapped EXECUTE land
			// on the same client session.
			db.SetMaxOpenConns(1)

			ctx := utils.WithTimeout(t, 30*time.Second)

			tableName := fmt.Sprintf("wrapexec_test_%d", time.Now().UnixNano())
			_, err = db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, value TEXT)", tableName))
			require.NoError(t, err)
			defer func() {
				_, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+tableName)
			}()

			_, err = db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')", tableName))
			require.NoError(t, err)

			t.Run("explain_execute_no_params", func(t *testing.T) {
				_, err := db.ExecContext(ctx, fmt.Sprintf("PREPARE p_noparam AS SELECT id FROM %s ORDER BY id", tableName))
				require.NoError(t, err)
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE p_noparam") }()

				// Parameterless EXECUTE still works (baseline sanity).
				func() {
					rows, err := db.QueryContext(ctx, "EXECUTE p_noparam")
					require.NoError(t, err)
					defer rows.Close()
				}()

				// EXPLAIN EXECUTE of the same prepared statement must succeed.
				// We don't compare the EXPLAIN output (it varies between
				// PostgreSQL versions and plan caches); we just verify that
				// the query executes without the "does not exist" error.
				rows, err := db.QueryContext(ctx, "EXPLAIN (COSTS OFF) EXECUTE p_noparam")
				require.NoError(t, err)
				defer rows.Close()
				// Drain rows.
				for rows.Next() {
					var line string
					require.NoError(t, rows.Scan(&line))
				}
				require.NoError(t, rows.Err())
			})

			t.Run("explain_execute_with_params", func(t *testing.T) {
				_, err := db.ExecContext(ctx, fmt.Sprintf("PREPARE p_withparam (int) AS SELECT value FROM %s WHERE id = $1", tableName))
				require.NoError(t, err)
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE p_withparam") }()

				// Baseline: parameterized EXECUTE works.
				var value string
				err = db.QueryRowContext(ctx, "EXECUTE p_withparam(2)").Scan(&value)
				require.NoError(t, err)
				assert.Equal(t, "beta", value)

				// EXPLAIN EXECUTE with the same params must succeed.
				rows, err := db.QueryContext(ctx, "EXPLAIN (COSTS OFF) EXECUTE p_withparam(2)")
				require.NoError(t, err)
				defer rows.Close()
				for rows.Next() {
					var line string
					require.NoError(t, rows.Scan(&line))
				}
				require.NoError(t, rows.Err())
			})

			t.Run("create_table_as_execute", func(t *testing.T) {
				targetTable := fmt.Sprintf("ctas_target_%d", time.Now().UnixNano())
				_, err := db.ExecContext(ctx, fmt.Sprintf("PREPARE p_ctas AS SELECT id, value FROM %s ORDER BY id", tableName))
				require.NoError(t, err)
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE p_ctas") }()
				defer func() { _, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+targetTable) }()

				_, err = db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s AS EXECUTE p_ctas", targetTable))
				require.NoError(t, err)

				// The CTAS target must contain the same rows as the source.
				var count int
				err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+targetTable).Scan(&count)
				require.NoError(t, err)
				assert.Equal(t, 3, count)
			})

			t.Run("create_temp_table_as_execute", func(t *testing.T) {
				// CREATE TEMP TABLE ... AS EXECUTE plans a Route with
				// ExecInfo.TempTable → reserveAndStreamExecute, which creates a
				// brand-new reserved connection. The prepared statement must be parsed on that
				// new connection before the rewritten SQL runs — otherwise
				// the backend errors with "prepared statement does not exist".
				_, err := db.ExecContext(ctx, fmt.Sprintf("PREPARE p_ctas_temp AS SELECT id, value FROM %s ORDER BY id", tableName))
				require.NoError(t, err)
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE p_ctas_temp") }()

				_, err = db.ExecContext(ctx, "CREATE TEMP TABLE temp_ctas_target AS EXECUTE p_ctas_temp")
				require.NoError(t, err)
				defer func() { _, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS temp_ctas_target") }()

				// The temp table must contain the same rows as the source.
				var count int
				err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM temp_ctas_target").Scan(&count)
				require.NoError(t, err)
				assert.Equal(t, 3, count)
			})

			t.Run("explain_create_table_as_execute", func(t *testing.T) {
				// Doubly-nested: EXPLAIN wrapping CREATE TABLE AS EXECUTE.
				// pgregress select_into.sql and write_parallel.sql use this shape.
				_, err := db.ExecContext(ctx, fmt.Sprintf("PREPARE p_nested AS SELECT id FROM %s ORDER BY id", tableName))
				require.NoError(t, err)
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE p_nested") }()

				rows, err := db.QueryContext(ctx, "EXPLAIN (COSTS OFF) CREATE TABLE t_nested_plan AS EXECUTE p_nested")
				require.NoError(t, err)
				defer rows.Close()
				for rows.Next() {
					var line string
					require.NoError(t, rows.Scan(&line))
				}
				require.NoError(t, rows.Err())
			})

			t.Run("explain_execute_missing_prepared_statement_errors", func(t *testing.T) {
				_, err := db.ExecContext(ctx, "EXPLAIN EXECUTE nonexistent_wrapped")
				require.Error(t, err)
				var pqErr *pq.Error
				require.True(t, errors.As(err, &pqErr), "expected *pq.Error, got %T", err)
				assert.Equal(t, pqerror.Code(mterrors.PgSSInvalidSQLStatementName), pqErr.Code)
			})

			t.Run("batch_prepare_and_wrapped_execute", func(t *testing.T) {
				// Multi-statement batch: two PREPAREs followed by two EXPLAIN
				// EXECUTEs. Each statement flows through the planner separately,
				// and each wrapped EXECUTE must resolve its own prepared
				// statement by user name.
				_, err := db.ExecContext(ctx, fmt.Sprintf(
					"PREPARE p_batch1 AS SELECT id FROM %s WHERE id = 1; "+
						"PREPARE p_batch2 AS SELECT value FROM %s WHERE id = 2",
					tableName, tableName))
				require.NoError(t, err)
				defer func() { _, _ = db.ExecContext(ctx, "DEALLOCATE p_batch1; DEALLOCATE p_batch2") }()

				for _, name := range []string{"p_batch1", "p_batch2"} {
					func() {
						rows, err := db.QueryContext(ctx, "EXPLAIN (COSTS OFF) EXECUTE "+name)
						require.NoError(t, err, "EXPLAIN EXECUTE %s failed", name)
						defer rows.Close()
						for rows.Next() {
							var line string
							require.NoError(t, rows.Scan(&line))
						}
						require.NoError(t, rows.Err())
					}()
				}
			})
		})
	}
}

// TestWrappedPreparedStatementExecutionProtocols runs wrapped EXECUTE forms
// (EXPLAIN EXECUTE / CREATE TABLE AS EXECUTE) over both the simple and the
// extended query protocols. On the extended protocol the gateway forwards the
// rewritten statement in place of the client's prepared statement, so the
// backend never sees the gateway-managed name and the result must match direct
// PostgreSQL on either protocol.
func TestWrappedPreparedStatementExecutionProtocols(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping wrapped prepared statement protocol test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	setup := getSharedSetup(t)

	for _, target := range setup.ComparisonTargets(t) {
		for _, mode := range []string{"simple_protocol", "exec"} {
			t.Run(target.Name+"/"+mode, func(t *testing.T) {
				ctx := utils.WithTimeout(t, 30*time.Second)
				connStr := shardsetup.GetTestUserDSN("localhost", target.Port,
					"sslmode=disable", "connect_timeout=5", "default_query_exec_mode="+mode)
				conn, err := pgx.Connect(ctx, connStr)
				require.NoError(t, err)
				defer conn.Close(context.Background())

				tableName := fmt.Sprintf("wrapexec_proto_%s_%d", mode, time.Now().UnixNano())
				_, err = conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id INT, value TEXT)", tableName))
				require.NoError(t, err)
				defer func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+tableName) }()
				_, err = conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')", tableName))
				require.NoError(t, err)

				_, err = conn.Exec(ctx, fmt.Sprintf("PREPARE p_wrap_proto(int) AS SELECT id, value FROM %s WHERE id >= $1", tableName))
				require.NoError(t, err)
				defer func() { _, _ = conn.Exec(context.Background(), "DEALLOCATE p_wrap_proto") }()

				t.Run("explain_execute", func(t *testing.T) {
					rows, err := conn.Query(ctx, "EXPLAIN (COSTS OFF) EXECUTE p_wrap_proto(2)")
					require.NoError(t, err)
					var lines []string
					for rows.Next() {
						var line string
						require.NoError(t, rows.Scan(&line))
						lines = append(lines, line)
					}
					require.NoError(t, rows.Err())
					require.NotEmpty(t, lines, "EXPLAIN EXECUTE must return a plan")
				})

				t.Run("create_temp_table_as_execute", func(t *testing.T) {
					tmpTable := "wrapexec_proto_tmp"
					defer func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+tmpTable) }()
					// Query, not Exec: pgx's Exec falls back to the simple protocol
					// when there are no arguments.
					rows, err := conn.Query(ctx, "CREATE TEMP TABLE "+tmpTable+" AS EXECUTE p_wrap_proto(2)")
					require.NoError(t, err)
					rows.Close()
					require.NoError(t, rows.Err())

					var count int
					require.NoError(t, conn.QueryRow(ctx, "SELECT count(*) FROM "+tmpTable).Scan(&count))
					assert.Equal(t, 2, count, "CREATE TEMP TABLE AS EXECUTE must materialize the substituted body")
				})
			})
		}
	}
}

// TestMultigateway_MigrationPattern reproduces the failure seen when running
// Miniflux against the multigateway. Miniflux uses database/sql with lib/pq
// and runs schema migrations that mix simple and extended query protocols:
//
//  1. DDL (CREATE TABLE) via simple protocol (no params) — including the
//     schema_version table itself, all within the same transaction.
//  2. A parameterized INSERT to record the migration version, which causes pq
//     to switch to extended query protocol (Parse → Describe → Bind → Execute).
//
// The Describe step fails because the multipooler's Executor.Describe() uses a
// regular pool connection (GetRegularConnWithSettings) instead of the reserved
// transactional connection. The regular connection cannot see the schema_version
// table because it was created inside the uncommitted transaction on the reserved
// connection. The fix is for Executor.Describe() to check options.ReservedConnectionId
// and use the reserved connection, like StreamExecute and ExecuteQuery already do.
func TestMultigateway_MigrationPattern(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping migration pattern test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found, skipping")
	}

	setup := getSharedSetup(t)
	setup.SetupTest(t)

	ctx := utils.WithTimeout(t, 60*time.Second)

	connStr := shardsetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5")
	db, err := sql.Open("postgres", connStr)
	require.NoError(t, err)
	defer db.Close()

	// Single connection — pq must reuse it for the entire transaction.
	db.SetMaxOpenConns(1)

	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	schemaVersionTable := "schema_version_" + suffix
	usersTable := "mig_users_" + suffix

	defer func() {
		// Clean up outside any transaction.
		_, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+usersTable)
		_, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+schemaVersionTable)
	}()

	// --- Reproduce Miniflux migration v1 ---
	//
	// The schema_version table is created INSIDE the transaction as part of the
	// DDL block. Then a parameterized INSERT records the version. The INSERT
	// triggers extended protocol (Parse → Describe → Bind → Execute). The
	// Describe must use the reserved transactional connection because
	// schema_version only exists within the uncommitted transaction.
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)

	// Multi-statement DDL including schema_version — all via simple protocol.
	migrationSQL := fmt.Sprintf(`
		CREATE TABLE %s (
			version TEXT NOT NULL
		);
		CREATE TABLE %s (
			id SERIAL PRIMARY KEY,
			username TEXT NOT NULL UNIQUE,
			password TEXT,
			is_admin BOOLEAN DEFAULT FALSE
		);
	`, schemaVersionTable, usersTable)

	_, err = tx.ExecContext(ctx, migrationSQL)
	require.NoError(t, err, "DDL migration via simple protocol should succeed")

	_, err = tx.ExecContext(ctx, "TRUNCATE "+schemaVersionTable)
	require.NoError(t, err, "TRUNCATE should succeed")

	// This is the failing step: pq sends Parse → Describe → Sync for the
	// parameterized query. The Describe must use the reserved connection
	// because schema_version only exists within this transaction.
	_, err = tx.ExecContext(ctx,
		fmt.Sprintf("INSERT INTO %s (version) VALUES ($1)", schemaVersionTable), "1")
	require.NoError(t, err,
		"parameterized INSERT into transaction-local table should succeed "+
			"(Describe must use reserved connection, not regular pool)")

	err = tx.Commit()
	require.NoError(t, err, "commit should succeed")

	// Verify the migration was recorded.
	var version string
	err = db.QueryRowContext(ctx,
		"SELECT version FROM "+schemaVersionTable).Scan(&version)
	require.NoError(t, err)
	assert.Equal(t, "1", version)
}

// TestTransactionParseMaterializesOnce checks the backend's actual prepared
// statement identity and creation time across Parse, Describe and Execute.
func TestTransactionParseMaterializesOnce(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found")
	}
	setup := getSharedSetup(t)
	ctx := utils.WithTimeout(t, 30*time.Second)
	conn := connectLowLevelToPort(t, ctx, setup.ClientPort())
	defer conn.Close()
	_, err := conn.Query(ctx, "BEGIN")
	require.NoError(t, err)
	defer func() { _, _ = conn.Query(ctx, "ROLLBACK") }()

	// Whitespace differs from the cached route's normalized SQL. Multiple
	// client Parses before execution also rule out reuse of the unnamed slot.
	const sql = "SELECT  $1::int + 7 AS single_parse_value"
	require.NoError(t, conn.Parse(ctx, "single_parse", sql, nil))
	lookup := "SELECT name, prepare_time::text FROM pg_prepared_statements WHERE statement = '" + sql + "'"
	before, err := conn.Query(ctx, lookup)
	require.NoError(t, err)
	require.Len(t, before, 1)
	require.Len(t, before[0].Rows, 1, "Parse must immediately create a named backend statement")
	name := string(before[0].Rows[0].Values[0])
	preparedAt := string(before[0].Rows[0].Values[1])
	require.NotEmpty(t, name)
	require.NoError(t, conn.Parse(ctx, "another_parse", "SELECT 42", nil))
	_, err = conn.DescribePrepared(ctx, "single_parse")
	require.NoError(t, err)
	for range 2 {
		var value string
		_, err = conn.BindAndExecute(ctx, "", "single_parse", [][]byte{[]byte("5")}, nil, nil, 0,
			func(_ context.Context, result *sqltypes.Result) error {
				if len(result.Rows) > 0 {
					value = string(result.Rows[0].Values[0])
				}
				return nil
			})
		require.NoError(t, err)
		require.Equal(t, "12", value)
	}
	after, err := conn.Query(ctx, lookup)
	require.NoError(t, err)
	require.Len(t, after, 1)
	require.Len(t, after[0].Rows, 1)
	require.Equal(t, name, string(after[0].Rows[0].Values[0]))
	require.Equal(t, preparedAt, string(after[0].Rows[0].Values[1]), "Describe and Execute must not re-Parse")
	// Execution must not materialize a second, whitespace-normalized variant.
	variants, err := conn.Query(ctx, "SELECT count(*) FROM pg_prepared_statements WHERE statement LIKE 'SELECT%AS single_parse_value'")
	require.NoError(t, err)
	require.Len(t, variants, 1)
	require.Len(t, variants[0].Rows, 1)
	require.Equal(t, "1", string(variants[0].Rows[0].Values[0]))
}
