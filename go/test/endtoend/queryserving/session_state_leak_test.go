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
	"bufio"
	"bytes"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// TestHiddenFunctionStateDoesNotLeak is the acceptance test for the
// statement-rejection gate: a set_config hidden inside a SQL function body is
// invisible to the gateway's session-state tracking, so under the
// gateway-authoritative model the only sound handling is to reject creating
// such a function (creation-time body analysis). Until that gate lands, this
// reproduces a real cross-client session-state leak on both the regular and
// reserved pools and is skipped.
//
// Remove the skip when the creation-time rejection gate ships: the CREATE
// FUNCTION below must then fail (or, if certified body analysis lands
// instead, the leak assertions must hold).
func TestHiddenFunctionStateDoesNotLeak(t *testing.T) {
	t.Skip("known limitation: hidden set_config in routine bodies is untracked; " +
		"blocked on the creation-time statement-rejection gate")

	if testing.Short() {
		t.Skip("skipping session state leak test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found")
	}
	setup := getSharedSetup(t)
	setup.SetupTest(t)
	ctx := utils.WithTimeout(t, 2*time.Minute)

	gatewayDSN := shardsetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5")
	primaryDSN := shardsetup.GetTestUserDSN("localhost", setup.PostgresPort(t), "sslmode=disable", "connect_timeout=5")
	primary, err := sql.Open("postgres", primaryDSN)
	require.NoError(t, err)
	defer primary.Close()

	// Install directly so the mutation is absent from the client's top-level SQL.
	_, err = primary.ExecContext(ctx, `CREATE OR REPLACE FUNCTION hidden_set()
		RETURNS text LANGUAGE sql AS $$SELECT set_config('work_mem', '123MB', false)$$`)
	require.NoError(t, err)
	defer primary.ExecContext(ctx, "DROP FUNCTION IF EXISTS hidden_set()") //nolint:errcheck

	connA, err := sql.Open("postgres", gatewayDSN)
	require.NoError(t, err)
	connA.SetMaxIdleConns(0)
	_, err = connA.ExecContext(ctx, "SELECT hidden_set()")
	require.NoError(t, err)
	require.NoError(t, connA.Close())

	connB, err := sql.Open("postgres", gatewayDSN)
	require.NoError(t, err)
	defer connB.Close()
	var workMem string
	require.NoError(t, connB.QueryRowContext(ctx, "SHOW work_mem").Scan(&workMem))
	require.NotEqual(t, "123MB", workMem, "hidden regular-pool state leaked across logical clients")

	// The same assertion for a reserved wrapper's underlying regular connection
	// after final reservation release.
	reservedA, err := sql.Open("postgres", gatewayDSN)
	require.NoError(t, err)
	reservedA.SetMaxIdleConns(0)
	_, err = reservedA.ExecContext(ctx, "CREATE TEMP TABLE leak_pin(i integer)")
	require.NoError(t, err)
	_, err = reservedA.ExecContext(ctx, "SELECT hidden_set()")
	require.NoError(t, err)
	require.NoError(t, reservedA.Close())

	reservedB, err := sql.Open("postgres", gatewayDSN)
	require.NoError(t, err)
	defer reservedB.Close()
	require.NoError(t, reservedB.QueryRowContext(ctx, "SHOW work_mem").Scan(&workMem))
	require.NotEqual(t, "123MB", workMem, "hidden reserved-pool state leaked across logical clients")
}

// scrubSweepWait bounds how long a scrubber test waits for the contaminated
// backend to be replaced. The scrubber probes one idle connection per tick
// (default 10s) and works in passes: each tick probes, from the next
// non-empty stack in rotation, the topmost connection not yet probed in the
// current pass. In a full-suite run earlier tests leave many stacks populated
// with several idle connections each, so the contaminated connection can be
// up to one full pass away: the total number of idle connections, times the
// tick. Observed at 89s under the old top-only probing. Standalone runs
// finish in one or two ticks.
const scrubSweepWait = 4 * time.Minute

// scrubDivergenceMsg is the message of the line the scrubber logs for each
// checker that finds a backend whose real state differs from its tracked one.
const scrubDivergenceMsg = "session-state divergence detected; replacing backend"

// scrubDivergence is one such line.
type scrubDivergence struct {
	Checker    string   `json:"checker"`
	Untracked  []string `json:"untracked"`
	Phantom    []string `json:"phantom"`
	Mismatched []string `json:"mismatched"`

	// attrs is the line as logged, without its timestamp: everything the
	// scrubber said about the divergence. The tests search it for values
	// that must never be logged.
	attrs string
}

// scrubLogAccounted maps a pooler log to how far the scrubber tests have
// accounted for its divergence lines: each of them moves the mark to the end
// of the log when it finishes, since it caused the divergences behind it. The
// canary in TestSessionScrubberReplacesHiddenState reads from the mark, so it
// covers all traffic since the cluster started the first time it runs, and
// still holds when the tests run again in the same process (-count).
var scrubLogAccounted = map[string]int64{}

// scrubLogTail is the part of a pooler log written after a test began
// watching it.
type scrubLogTail struct {
	path  string
	start int64
}

// tailScrubLog returns the tail of the pooler log that starts at its current
// end, so that divergences reports only what the scrubber logs from now on.
func tailScrubLog(t *testing.T, setup shardsetup.Cluster) scrubLogTail {
	t.Helper()
	path := setup.PoolerLogFile(t)
	t.Cleanup(func() {
		if info, err := os.Stat(path); err == nil {
			scrubLogAccounted[path] = info.Size()
		}
	})
	info, err := os.Stat(path)
	require.NoError(t, err)
	return scrubLogTail{path: path, start: info.Size()}
}

// divergences returns the divergence lines in the tail.
func (l scrubLogTail) divergences(t *testing.T) []scrubDivergence {
	t.Helper()
	return readScrubDivergences(t, l.path, l.start)
}

// readScrubDivergences returns the divergence lines in the pooler log that
// start at or after offset.
//
// The scrubber tests assert on these lines and not on the whole file. The log
// is shared by every test in the package and is written at debug level: it
// holds the text of each statement, and every line carries a nanosecond
// timestamp and several IDs. A search of the whole file for a short value,
// such as a nine-digit advisory lock key, can match a line the scrubber never
// wrote, and a search for a checker's name can match a line from an earlier
// test.
func readScrubDivergences(t *testing.T, path string, offset int64) []scrubDivergence {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()

	// Start one byte early and drop everything up to the first newline. That
	// is the newline alone when offset is the start of a line, and the rest
	// of a line the pooler was still writing otherwise.
	if offset > 0 {
		_, err = f.Seek(offset-1, io.SeekStart)
		require.NoError(t, err)
	}
	r := bufio.NewReader(f)
	if offset > 0 {
		if _, err = r.ReadBytes('\n'); err != nil {
			require.ErrorIs(t, err, io.EOF)
			return nil
		}
	}

	var divs []scrubDivergence
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			// A line without its newline is still being written; the next
			// read gets it whole.
			require.ErrorIs(t, err, io.EOF)
			return divs
		}
		if !bytes.Contains(line, []byte(scrubDivergenceMsg)) {
			continue
		}
		var attrs map[string]json.RawMessage
		var msg string
		if json.Unmarshal(line, &attrs) != nil || json.Unmarshal(attrs["msg"], &msg) != nil || msg != scrubDivergenceMsg {
			// Another line that quotes the message, such as one holding a
			// statement's text.
			continue
		}
		var div scrubDivergence
		require.NoError(t, json.Unmarshal(line, &div), "divergence line: %s", line)
		delete(attrs, "time")
		rest, err := json.Marshal(attrs)
		require.NoError(t, err)
		div.attrs = string(rest)
		divs = append(divs, div)
	}
}

// divergencesBy returns the divergences that the named checker reported.
func divergencesBy(divs []scrubDivergence, checker string) []scrubDivergence {
	var found []scrubDivergence
	for _, div := range divs {
		if div.Checker == checker {
			found = append(found, div)
		}
	}
	return found
}

// TestReadScrubDivergences checks the log reader the scrubber tests share
// against the kinds of line that a search of the whole log matched by mistake.
func TestReadScrubDivergences(t *testing.T) {
	const key = "987654321"
	divergence := func(stamp, checker, untracked string) string {
		return `{"time":"2026-12-22T09:12:01.` + stamp + `Z","level":"WARN","msg":"` + scrubDivergenceMsg +
			`","pool":"regular:postgres","checker":"` + checker + `","untracked":["` + untracked +
			`"],"phantom":null,"mismatched":null}` + "\n"
	}
	earlier := divergence("5", "advisory_locks", "session_advisory_lock")
	content := earlier +
		// The key in a timestamp and in a statement, and a statement that
		// quotes the scrubber's message.
		`{"time":"2026-12-22T09:12:01.` + key + `Z","level":"DEBUG","msg":"sync"}` + "\n" +
		`{"time":"2026-12-22T09:12:02.5Z","level":"DEBUG","msg":"executing query","query":"SELECT ` + key + `"}` + "\n" +
		`{"time":"2026-12-22T09:12:03.5Z","level":"DEBUG","msg":"executing query","query":"SELECT '` + scrubDivergenceMsg + `'"}` + "\n" +
		divergence(key, "advisory_locks", "session_advisory_lock") +
		divergence("5", "temp_objects", "domain") +
		// A line the pooler has not finished writing.
		`{"time":"2026-12-22T09:12:04.5Z","level":"WARN","msg":"` + scrubDivergenceMsg
	path := filepath.Join(t.TempDir(), "multipooler.log")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))

	require.Len(t, readScrubDivergences(t, path, 0), 3)

	// From the end of the first line, and from inside it, the reader starts
	// at the second line.
	for _, offset := range []int64{int64(len(earlier)), int64(len(earlier)) - 10} {
		divs := readScrubDivergences(t, path, offset)
		require.Len(t, divs, 2)
		require.Equal(t, "advisory_locks", divs[0].Checker)
		require.Equal(t, []string{"session_advisory_lock"}, divs[0].Untracked)
		require.Equal(t, []string{"domain"}, divergencesBy(divs, "temp_objects")[0].Untracked)
		for _, div := range divs {
			require.NotContains(t, div.attrs, key, "a timestamp is not part of what the scrubber reported")
		}
	}
	require.Empty(t, readScrubDivergences(t, path, int64(len(content))))

	// A key the scrubber did log is still found.
	leak := divergence("5", "advisory_locks", "session_advisory_lock "+key)
	require.NoError(t, os.WriteFile(path, []byte(leak), 0o600))
	divs := readScrubDivergences(t, path, 0)
	require.Len(t, divs, 1)
	require.Contains(t, divs[0].attrs, key)
}

// TestSessionScrubberReplacesHiddenState verifies the pool's session-state
// scrubber: a set_config hidden inside a SQL function body escapes the
// gateway's session tracking and leaves real session GUC state on a pooled
// backend whose settings label doesn't know it. The scrubber (default 10s
// interval) probes idle connections, detects the divergence, and replaces the
// contaminated backend, so no later client can observe the leaked value.
//
// This is the detection net behind the creation-time rejection gates; see
// TestHiddenFunctionStateDoesNotLeak above for the gate itself.
func TestSessionScrubberReplacesHiddenState(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping session scrubber test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found")
	}
	setup := getSharedSetup(t)
	setup.SetupTest(t)
	ctx := utils.WithTimeout(t, scrubSweepWait+2*time.Minute)

	gatewayDSN := shardsetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5")
	primaryDSN := shardsetup.GetTestUserDSN("localhost", setup.PostgresPort(t), "sslmode=disable", "connect_timeout=5")
	primary, err := sql.Open("postgres", primaryDSN)
	require.NoError(t, err)
	defer primary.Close()

	// Canary: before contaminating anything, normal traffic must produce
	// ZERO divergence. The untracked rule assumes connection bootstrap
	// leaves no session-source GUC state outside the settings label (see
	// the invariant note in regular.Pool.Open); a future bootstrap-time SET
	// that bypasses the label would make the scrubber replace every backend
	// each sweep and trip this assertion. Warm the pool, wait for at least
	// one scrub sweep (default interval 10s), then assert that the log holds
	// no divergence. In full-suite runs this also covers all scrub sweeps
	// during the earlier tests' traffic (see scrubLogAccounted).
	warmup, err := sql.Open("postgres", gatewayDSN)
	require.NoError(t, err)
	var one int
	require.NoError(t, warmup.QueryRowContext(ctx, "SELECT 1").Scan(&one))
	require.NoError(t, warmup.Close())
	time.Sleep(15 * time.Second)
	logFile := setup.PoolerLogFile(t)
	require.Empty(t, readScrubDivergences(t, logFile, scrubLogAccounted[logFile]),
		"normal traffic must not diverge: connection bootstrap created session state outside the settings label")
	logTail := tailScrubLog(t, setup)

	// Install directly so the mutation is absent from the client's top-level SQL.
	_, err = primary.ExecContext(ctx, `CREATE OR REPLACE FUNCTION hidden_scrub_set()
		RETURNS text LANGUAGE sql AS $$SELECT set_config('work_mem', '123MB', false)$$`)
	require.NoError(t, err)
	defer primary.ExecContext(ctx, "DROP FUNCTION IF EXISTS hidden_scrub_set()") //nolint:errcheck

	// Contaminate one pooled backend and capture its PID in the same
	// statement so both values come from the same physical connection.
	connA, err := sql.Open("postgres", gatewayDSN)
	require.NoError(t, err)
	connA.SetMaxIdleConns(0)
	var ignored string
	var leakedPID int
	err = connA.QueryRowContext(ctx, "SELECT hidden_scrub_set(), pg_backend_pid()").Scan(&ignored, &leakedPID)
	require.NoError(t, err)
	require.NoError(t, connA.Close())

	// The scrubber must find the diverged backend while it sits idle in the
	// pool and terminate it.
	require.Eventually(t, func() bool {
		var alive int
		if err := primary.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", leakedPID).Scan(&alive); err != nil {
			return false
		}
		return alive == 0
	}, scrubSweepWait, time.Second, "scrubber should have replaced the contaminated backend (pid %d)", leakedPID)

	// The replacement must have been the scrubber's doing, not routine pool
	// churn: the multipooler logged the divergence with the leaked GUC name.
	divs := logTail.divergences(t)
	found := divergencesBy(divs, "session_state")
	require.NotEmpty(t, found, "multipooler log should record the scrubber replacing the backend")
	require.Contains(t, found[0].Untracked, "work_mem",
		"divergence log should name the leaked GUC")
	for _, div := range divs {
		require.NotContains(t, strings.ToLower(div.attrs), "123mb",
			"divergence log must never carry GUC values")
	}

	// And no later client can observe the leaked value.
	connB, err := sql.Open("postgres", gatewayDSN)
	require.NoError(t, err)
	defer connB.Close()
	var workMem string
	require.NoError(t, connB.QueryRowContext(ctx, "SHOW work_mem").Scan(&workMem))
	require.NotEqual(t, "123MB", workMem, "hidden session state leaked past the scrubber")
}

// TestSessionScrubberReplacesHiddenAdvisoryLock covers the advisory-lock
// checker end to end: a session-level advisory lock acquired inside a SQL
// function body escapes the gateway's reservation routing (the call site is
// an opaque UDF, so the backend is never pinned and pg_advisory_unlock_all
// never runs at release). The lock stays on a pooled backend; the scrubber
// must detect it and replace the backend.
func TestSessionScrubberReplacesHiddenAdvisoryLock(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping session scrubber test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found")
	}
	setup := getSharedSetup(t)
	setup.SetupTest(t)
	ctx := utils.WithTimeout(t, scrubSweepWait+2*time.Minute)
	logTail := tailScrubLog(t, setup)

	gatewayDSN := shardsetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5")
	primaryDSN := shardsetup.GetTestUserDSN("localhost", setup.PostgresPort(t), "sslmode=disable", "connect_timeout=5")
	primary, err := sql.Open("postgres", primaryDSN)
	require.NoError(t, err)
	defer primary.Close()

	// Install directly so the acquisition is absent from the client's
	// top-level SQL. The key is arbitrary; the scrubber must never log it.
	const lockKey = "987654321"
	_, err = primary.ExecContext(ctx, `CREATE OR REPLACE FUNCTION hidden_scrub_lock()
		RETURNS bool LANGUAGE sql AS $$SELECT pg_catalog.pg_advisory_lock(`+lockKey+`); SELECT true$$`)
	require.NoError(t, err)
	defer primary.ExecContext(ctx, "DROP FUNCTION IF EXISTS hidden_scrub_lock()") //nolint:errcheck

	connA, err := sql.Open("postgres", gatewayDSN)
	require.NoError(t, err)
	connA.SetMaxIdleConns(0)
	var ignored bool
	var leakedPID int
	err = connA.QueryRowContext(ctx, "SELECT hidden_scrub_lock(), pg_backend_pid()").Scan(&ignored, &leakedPID)
	require.NoError(t, err)
	require.NoError(t, connA.Close())

	// The lock really is on the pooled backend, unpinned and idle.
	var held bool
	require.NoError(t, primary.QueryRowContext(ctx,
		"SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND pid = $1)", leakedPID).Scan(&held))
	require.True(t, held, "test setup: hidden advisory lock should be held by backend %d", leakedPID)

	require.Eventually(t, func() bool {
		var alive int
		if err := primary.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", leakedPID).Scan(&alive); err != nil {
			return false
		}
		return alive == 0
	}, scrubSweepWait, time.Second, "scrubber should have replaced the backend holding the hidden advisory lock (pid %d)", leakedPID)

	divs := logTail.divergences(t)
	require.NotEmpty(t, divergencesBy(divs, "advisory_locks"),
		"multipooler log should attribute the replacement to the advisory-lock checker")
	for _, div := range divs {
		require.NotContains(t, div.attrs, lockKey,
			"divergence log must never carry the lock key")
	}
}

// TestSessionScrubberReplacesHiddenTempObjects covers the temp-object checker
// end to end across catalogs: a SQL function body creates a domain, an
// operator, a collation, and a statistics object in pg_temp. The call site is
// an opaque UDF, so the gateway's pg_temp CREATE rejection and its
// temp-statement reservation never see the creations, and the objects stay on
// a pooled backend. The domain is the dangerous one (pg_temp is searched
// before pg_catalog for unqualified type names, so it would shadow a catalog
// type for the next borrower); the others are stale state. The scrubber must
// detect all four kinds on one sweep and replace the backend.
func TestSessionScrubberReplacesHiddenTempObjects(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping session scrubber test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found")
	}
	setup := getSharedSetup(t)
	setup.SetupTest(t)
	ctx := utils.WithTimeout(t, scrubSweepWait+2*time.Minute)
	logTail := tailScrubLog(t, setup)

	gatewayDSN := shardsetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5")
	primaryDSN := shardsetup.GetTestUserDSN("localhost", setup.PostgresPort(t), "sslmode=disable", "connect_timeout=5")
	primary, err := sql.Open("postgres", primaryDSN)
	require.NoError(t, err)
	defer primary.Close()

	// Install directly so the CREATEs are absent from the client's top-level
	// SQL. Object names share a marker that the scrubber must never log.
	const nameMarker = "hidden_scrub_secret"
	_, err = primary.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+nameMarker+"_t (a int, b int)")
	require.NoError(t, err)
	defer primary.ExecContext(ctx, "DROP TABLE IF EXISTS "+nameMarker+"_t") //nolint:errcheck
	_, err = primary.ExecContext(ctx, `CREATE OR REPLACE FUNCTION hidden_scrub_temp_objects()
		RETURNS bool LANGUAGE sql AS $$
		CREATE DOMAIN pg_temp.`+nameMarker+`_d AS int;
		CREATE OPERATOR pg_temp.=== (LEFTARG = int, RIGHTARG = int, FUNCTION = int4eq);
		CREATE COLLATION pg_temp.`+nameMarker+`_c (locale = 'C');
		CREATE STATISTICS pg_temp.`+nameMarker+`_s ON a, b FROM `+nameMarker+`_t;
		SELECT true$$`)
	require.NoError(t, err)
	defer primary.ExecContext(ctx, "DROP FUNCTION IF EXISTS hidden_scrub_temp_objects()") //nolint:errcheck

	connA, err := sql.Open("postgres", gatewayDSN)
	require.NoError(t, err)
	connA.SetMaxIdleConns(0)
	var ignored bool
	var leakedPID int
	err = connA.QueryRowContext(ctx, "SELECT hidden_scrub_temp_objects(), pg_backend_pid()").Scan(&ignored, &leakedPID)
	require.NoError(t, err)
	require.NoError(t, connA.Close())

	require.Eventually(t, func() bool {
		var alive int
		if err := primary.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", leakedPID).Scan(&alive); err != nil {
			return false
		}
		return alive == 0
	}, scrubSweepWait, time.Second, "scrubber should have replaced the backend holding the hidden temp objects (pid %d)", leakedPID)

	divs := logTail.divergences(t)
	found := divergencesBy(divs, "temp_objects")
	require.NotEmpty(t, found, "multipooler log should attribute the replacement to the temp-object checker")
	for _, kind := range []string{"domain", "operator", "collation", "statistics"} {
		require.Contains(t, found[0].Untracked, kind,
			"divergence log should name the %s kind", kind)
	}
	for _, div := range divs {
		require.NotContains(t, div.attrs, nameMarker,
			"divergence log must never carry object names")
	}
}

// TestSessionScrubberReplacesHiddenHoldableCursor covers the holdable-cursor
// checker end to end: a WITH HOLD cursor declared via dynamic EXECUTE inside
// a PL/pgSQL body outlives its transaction on a pooled backend. The call site
// is an opaque UDF, so no portal reservation pins the connection and the
// cursor stays open on an idle backend. The scrubber must detect it and
// replace the backend, never logging the cursor name.
func TestSessionScrubberReplacesHiddenHoldableCursor(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping session scrubber test in short mode")
	}
	if utils.ShouldSkipRealPostgres() {
		t.Skip("PostgreSQL binaries not found")
	}
	setup := getSharedSetup(t)
	setup.SetupTest(t)
	ctx := utils.WithTimeout(t, scrubSweepWait+2*time.Minute)
	logTail := tailScrubLog(t, setup)

	gatewayDSN := shardsetup.GetTestUserDSN("localhost", setup.ClientPort(), "sslmode=disable", "connect_timeout=5")
	primaryDSN := shardsetup.GetTestUserDSN("localhost", setup.PostgresPort(t), "sslmode=disable", "connect_timeout=5")
	primary, err := sql.Open("postgres", primaryDSN)
	require.NoError(t, err)
	defer primary.Close()

	const cursorName = "hidden_scrub_secret_cursor"
	_, err = primary.ExecContext(ctx, `CREATE OR REPLACE FUNCTION hidden_scrub_cursor()
		RETURNS bool LANGUAGE plpgsql AS $$BEGIN
		EXECUTE 'DECLARE `+cursorName+` CURSOR WITH HOLD FOR SELECT 1';
		RETURN true; END$$`)
	require.NoError(t, err)
	defer primary.ExecContext(ctx, "DROP FUNCTION IF EXISTS hidden_scrub_cursor()") //nolint:errcheck

	connA, err := sql.Open("postgres", gatewayDSN)
	require.NoError(t, err)
	connA.SetMaxIdleConns(0)
	var ignored bool
	var leakedPID int
	err = connA.QueryRowContext(ctx, "SELECT hidden_scrub_cursor(), pg_backend_pid()").Scan(&ignored, &leakedPID)
	require.NoError(t, err)
	require.NoError(t, connA.Close())

	require.Eventually(t, func() bool {
		var alive int
		if err := primary.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", leakedPID).Scan(&alive); err != nil {
			return false
		}
		return alive == 0
	}, scrubSweepWait, time.Second, "scrubber should have replaced the backend holding the hidden WITH HOLD cursor (pid %d)", leakedPID)

	divs := logTail.divergences(t)
	require.NotEmpty(t, divergencesBy(divs, "holdable_cursors"),
		"multipooler log should attribute the replacement to the holdable-cursor checker")
	for _, div := range divs {
		require.NotContains(t, div.attrs, cursorName,
			"divergence log must never carry the cursor name")
	}
}
