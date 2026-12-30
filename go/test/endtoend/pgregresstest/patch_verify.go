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

package pgregresstest

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/multigres/multigres/go/test/endtoend/suiteutil"
)

// Patch-based verification compares pg_regress's actual .out against the
// checked-in expected .out, absorbing known, accepted divergences recorded as
// per-test patches. The shared verify/generate mechanics (apply patch, diff,
// regenerate) live in suiteutil; this file holds the pgregress-specific parts:
// reading the .out files, the whitespace normalization those files need, and
// mapping the shared outcome into a VerifyOutcome.

// PatchMode is an alias for the shared mode so existing pgregress call sites
// (e.g. `mode == PatchModeGenerate`) keep working unchanged.
type PatchMode = suiteutil.PatchMode

const (
	PatchModeVerify   = suiteutil.PatchModeVerify
	PatchModeGenerate = suiteutil.PatchModeGenerate
)

// PatchModeEnv is the environment variable that selects the mode. When unset
// or empty, verify mode is used.
const PatchModeEnv = "PGREGRESS_PATCH_MODE"

// GetPatchMode reads the mode from the environment. Defaults to verify.
func GetPatchMode() PatchMode {
	return suiteutil.PatchModeFromEnv(PatchModeEnv)
}

// VerifyOutcome is the result of applying patch-based verification to one test.
type VerifyOutcome struct {
	Name         string `json:"name"`
	Status       string `json:"status"` // "pass" | "fail"
	PatchApplied bool   `json:"patch_applied"`
	// PatchPath is the path to the patch file relative to the repo root, for
	// links in status reports. Empty if no patch was used.
	PatchPath string `json:"patch_path,omitempty"`
	// Reason is a short human-readable description when Status == "fail".
	Reason string `json:"reason,omitempty"`
	// Diff is the residual unified diff on failure. Populated only on fail.
	Diff string `json:"diff,omitempty"`
}

// VerifyInput describes one test's inputs to VerifyTest. All paths are absolute.
type VerifyInput struct {
	// Name is the bare test name (e.g. "boolean").
	Name string
	// ExpectedPath points at postgres's checked-in expected output
	// (e.g. /tmp/multigres_pg_cache/source/REL_17_12/postgres/src/test/regress/expected/boolean.out).
	ExpectedPath string
	// ActualPath points at the output produced by this test run
	// (e.g. <buildDir>/src/test/regress/results/boolean.out).
	ActualPath string
	// PatchDir is the directory containing per-test patch files
	// (e.g. <repo>/go/test/endtoend/pgregresstest/testdata/pg17/patches).
	PatchDir string
	// RepoRoot is used only to compute a nice relative PatchPath for reports.
	RepoRoot string
}

// VerifyTest runs the patch-based verification pipeline for one test. It reads
// and whitespace-normalizes the expected and actual .out files, then delegates
// the apply/diff/regenerate mechanics to suiteutil.VerifyPatch and maps the
// shared outcome into a VerifyOutcome.
//
// In verify mode a failed patch apply (likely stale after an upstream change)
// and a residual diff are both reported as Status == "fail", with the residual
// diff attached in the latter case. In generate mode any residual diff is
// absorbed by (re)writing the patch and stale patches are removed, so the test
// ends up passing.
func VerifyTest(ctx context.Context, in VerifyInput, mode PatchMode) (*VerifyOutcome, error) {
	out := &VerifyOutcome{Name: in.Name}

	rawExpected, err := os.ReadFile(in.ExpectedPath)
	if err != nil {
		return nil, fmt.Errorf("read expected %q: %w", in.ExpectedPath, err)
	}
	rawActual, err := os.ReadFile(in.ActualPath)
	if err != nil {
		return nil, fmt.Errorf("read actual %q: %w", in.ActualPath, err)
	}
	// Normalize dynamic output so diff/patch operate on canonical,
	// run-independent bytes. See the normalize* helpers for the rationale.
	patchPath := filepath.Join(in.PatchDir, in.Name+".patch")
	expected := normalizeTestOutput(in.Name, in.PatchDir, normalizeRunPaths(normalizeWhitespace(normalizeNotificationPIDs(rawExpected))))
	actual := normalizeTestOutput(in.Name, in.PatchDir, normalizeRunPaths(normalizeWhitespace(normalizeNotificationPIDs(rawActual))))
	res, err := suiteutil.VerifyPatch(ctx, suiteutil.PatchInput{
		Expected:  expected,
		Actual:    actual,
		PatchPath: patchPath,
	}, mode)
	if err != nil {
		return nil, fmt.Errorf("verify %s: %w", in.Name, err)
	}

	out.PatchApplied = res.PatchApplied
	if res.PatchApplied {
		out.PatchPath = relForReport(in.RepoRoot, patchPath)
	}

	switch {
	case res.ApplyErr != "":
		out.Status = "fail"
		out.Reason = res.ApplyErr
	case res.Matched:
		out.Status = "pass"
	default:
		out.Status = "fail"
		out.Reason = "actual output does not match patched expected"
		out.Diff = res.ResidualDiff
	}
	return out, nil
}

var (
	isolationNotifyPIDRe = regexp.MustCompile(`(: NOTIFY "[^"\n]+" with payload "[^"\n]*" from )PID [0-9]+`)
	psqlNotifyPIDRe      = regexp.MustCompile(`from server process with PID [0-9]+`)
	poolerPreparedNameRe = regexp.MustCompile(`\bppstmt[0-9]+\b`)
	psqlRowCountRe       = regexp.MustCompile(`^\([0-9]+ rows?\)$`)
	// runBuildDirRe matches the per-run timestamped build directory that
	// pg_regress substitutes into test scripts via @abs_builddir@ / @abs_srcdir@
	// and that then surfaces in client-side output — e.g. psql's `could not open
	// file "/tmp/multigres_pg_cache/builds/<ts>/build/..."` in largeobject when a
	// preceding lo_export was rejected. The timestamp changes every run, so
	// without masking no committed patch containing such a line could ever
	// verify.
	runBuildDirRe = regexp.MustCompile(`builds/\d{8}-\d{6}\.\d+`)
	// traceSourceLocationRe matches the source file, line and routine of an
	// error or notice in a libpq regress-mode trace, which prints them masked.
	// They name PostgreSQL's C source, and the gateway does not forward them,
	// so the libpq_pipeline suite compares traces without them.
	traceSourceLocationRe = regexp.MustCompile(` F "SSSS" L "SSSS" R "SSSS"`)
)

func normalizeTestOutput(name, patchDir string, input []byte) []byte {
	if filepath.Base(patchDir) == libpqPipelinePatchSubdir {
		return traceSourceLocationRe.ReplaceAll(input, nil)
	}
	if filepath.Base(patchDir) == "isolation" {
		switch name {
		case "stats":
			return normalizeIsolationStats(input)
		case detachPartitionCancelTest:
			return bytes.ReplaceAll(input, []byte(detachPartitionPIDPinned), []byte(detachPartitionPIDOriginal))
		}
	}
	if name == "prepare" || name == "guc" {
		input = normalizePoolerPreparedStatementViews(normalizePoolerPreparedNames(input))
	}
	if name == "psql" {
		input = normalizePoolerPreparedNames(input)
	}
	if name == "stats" || name == "sysviews" {
		input = normalizePreparedStatementCatalog(input)
	}
	if name == "stats" {
		input = normalizeDatabaseSessionsCheck(input)
		input = normalizeTenk2IndexScanCheck(input)
	}
	if name == "event_trigger_login" {
		input = normalizeEventTriggerLoginCount(input)
	}
	return input
}

// normalizeEventTriggerLoginCount masks the user_logins row count in the
// event_trigger_login test. PostgreSQL 17 login event triggers fire once per
// backend session start; under connection pooling that is once per pooled
// backend creation, not per client \c reconnect. How many logins the counter
// has recorded when the test reads it therefore depends on pooled-backend
// lifecycle timing (observed as 0 or 1 across runs) rather than on client
// activity, so it is not stable run to run and is masked on both the expected
// and actual output before comparison. The deterministic divergences (the
// WARNING/HINT at CREATE EVENT TRIGGER ... ON login and the absent per-\c
// NOTICEs) are still handled by the patch.
func normalizeEventTriggerLoginCount(input []byte) []byte {
	return maskScalarResult(input, "SELECT COUNT(*) FROM user_logins;", isAllDigits, "<user_logins_count>")
}

// normalizeDatabaseSessionsCheck masks the `sessions > :db_stat_sessions`
// boolean in the stats test. pg_stat_database.sessions counts backend starts,
// which under pooling happen on multipooler's own schedule (session scrubber,
// reserved-connection inactivity kill, rebalancer) rather than on the client's
// \c reconnect, so whether the counter moved inside the test's window is
// timing (observed as both t and f across CI runs) and is masked on both the
// expected and actual output before comparison.
func normalizeDatabaseSessionsCheck(input []byte) []byte {
	return maskScalarResult(input,
		"SELECT sessions > :db_stat_sessions FROM pg_stat_database WHERE datname = (SELECT current_database());",
		isPsqlBool, "<sessions_incremented>")
}

// tenk2ScanCheckQuery is the stats test's tenk2 scan-counter check, one entry
// per echoed line, whitespace-trimmed. The WHERE line alone also ends the
// pg_statio_user_tables check that follows it, so the whole query is matched.
var tenk2ScanCheckQuery = []string{
	"SELECT st.seq_scan >= pr.seq_scan + 1,",
	"st.seq_tup_read >= pr.seq_tup_read + cl.reltuples,",
	"st.idx_scan >= pr.idx_scan + 1,",
	"st.idx_tup_fetch >= pr.idx_tup_fetch + 1",
	"FROM pg_stat_user_tables AS st, pg_class AS cl, prevstats AS pr",
	"WHERE st.relname='tenk2' AND cl.relname='tenk2';",
}

// normalizeTenk2IndexScanCheck masks the idx_scan and idx_tup_fetch columns
// of the stats test's tenk2 scan-counter check. The test's enable_bitmapscan=off
// index scan runs on whichever pooled backend serves that settings bucket, and
// a backend flushes its pending stats only when idle and at most once per
// second; pg_stat_force_next_flush() arms only the backend that runs it. Whether
// the index-scan counters reach pg_stat_user_tables before the check reads them
// is therefore timing (observed as both t and f across runs), so those two
// columns are masked on both the expected and actual output before comparison.
// The seq_scan and seq_tup_read columns stay strict.
func normalizeTenk2IndexScanCheck(input []byte) []byte {
	lines := strings.Split(string(input), "\n")
	n := len(tenk2ScanCheckQuery)
	// psql prints the result three lines below the last echoed query line
	// (header, separator, value).
	for i := 0; i+n+2 < len(lines); i++ {
		// The header must follow directly; an errored query prints no result
		// table there, and nothing is masked.
		if !linesMatchTrimmed(lines[i:i+n], tenk2ScanCheckQuery) ||
			strings.TrimSpace(lines[i+n]) != "?column? | ?column? | ?column? | ?column?" {
			continue
		}
		valueLine := i + n + 2
		cells := strings.Split(lines[valueLine], "|")
		if len(cells) != 4 {
			continue
		}
		allBool := true
		for _, cell := range cells {
			if !isPsqlBool(strings.TrimSpace(cell)) {
				allBool = false
				break
			}
		}
		if !allBool {
			continue
		}
		cells[2] = strings.Replace(cells[2], strings.TrimSpace(cells[2]), "<idx_scan_advanced>", 1)
		cells[3] = strings.Replace(cells[3], strings.TrimSpace(cells[3]), "<idx_tup_fetch_advanced>", 1)
		lines[valueLine] = strings.Join(cells, "|")
	}
	return []byte(strings.Join(lines, "\n"))
}

func linesMatchTrimmed(lines, want []string) bool {
	for k, w := range want {
		if strings.TrimSpace(lines[k]) != w {
			return false
		}
	}
	return true
}

// maskScalarResult replaces the single-column, single-row result of every
// occurrence of query with placeholder. psql prints that result three lines
// below the echoed query (header, separator, value), so only that line is
// touched, and only when isValue accepts it; an errored query leaves no
// value there and nothing is masked.
func maskScalarResult(input []byte, query string, isValue func(string) bool, placeholder string) []byte {
	lines := strings.Split(string(input), "\n")
	for i, line := range lines {
		if strings.TrimSpace(line) != query || i+3 >= len(lines) {
			continue
		}
		if isValue(strings.TrimSpace(lines[i+3])) {
			lines[i+3] = placeholder
		}
	}
	return []byte(strings.Join(lines, "\n"))
}

func isPsqlBool(s string) bool {
	return s == "t" || s == "f"
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

const poolerPreparedViewMarker = "<pooler internal prepared statements>"

// normalizePoolerPreparedStatementViews collapses pg_prepared_statements result
// tables in tests that inspect them. The view exposes whichever physical
// backend a pooled logical session receives, so its internal ppstmt rows and
// counts legitimately vary with parallel test scheduling. SQL PREPARE behavior
// outside these observability-only result tables remains patch-verified.
func normalizePoolerPreparedStatementViews(input []byte) []byte {
	lines := strings.Split(string(input), "\n")
	out := make([]string, 0, len(lines))
	awaitingResult := false

	for i := 0; i < len(lines); i++ {
		line := lines[i]
		if strings.Contains(strings.ToLower(line), "from pg_prepared_statements") {
			awaitingResult = true
			out = append(out, line)
			continue
		}
		if awaitingResult && i+1 < len(lines) && isPsqlTableSeparator(lines[i+1]) {
			for end := i + 2; end < len(lines); end++ {
				if psqlRowCountRe.MatchString(strings.TrimSpace(lines[end])) {
					out = append(out, poolerPreparedViewMarker)
					i = end
					awaitingResult = false
					break
				}
			}
			if !awaitingResult {
				continue
			}
		}
		out = append(out, line)
	}

	return []byte(strings.Join(out, "\n"))
}

func isPsqlTableSeparator(line string) bool {
	line = strings.TrimSpace(line)
	if line == "" {
		return false
	}
	for _, c := range line {
		if c != '-' && c != '+' {
			return false
		}
	}
	return true
}

// normalizePoolerPreparedNames masks only the numeric allocator suffix of
// multipooler's internal prepared-statement names. Consolidation intentionally
// exposes ppstmt* through backend diagnostics and pg_prepared_statements, while
// concurrent test order determines the number assigned to otherwise identical
// statements.
func normalizePoolerPreparedNames(input []byte) []byte {
	return poolerPreparedNameRe.ReplaceAll(input, []byte("ppstmt<ID>"))
}

// normalizePreparedStatementCatalog masks only pg_prepared_statements result
// blocks in tests that inspect the view. The view is intentionally backend-local
// under pooling, so its rows and plan counters depend on which backend is picked.
func normalizePreparedStatementCatalog(input []byte) []byte {
	lines := strings.Split(string(input), "\n")
	for i := 0; i < len(lines); i++ {
		if !strings.Contains(strings.ToLower(lines[i]), "pg_prepared_statements") {
			continue
		}

		separator := -1
		for j := i + 1; j < len(lines); j++ {
			if isTableSeparator(lines[j]) {
				separator = j
				break
			}
		}
		if separator < 1 {
			continue
		}

		end := -1
		for j := separator + 1; j < len(lines); j++ {
			if psqlRowCountRe.MatchString(lines[j]) {
				end = j
				break
			}
		}
		if end < 0 {
			continue
		}

		lines = append(lines[:separator-1], append([]string{"<pg_prepared_statements result>"}, lines[end+1:]...)...)
		i = separator - 1
	}
	return []byte(strings.Join(lines, "\n"))
}

func isTableSeparator(line string) bool {
	if line == "" {
		return false
	}
	for _, r := range line {
		if r != '-' && r != '+' {
			return false
		}
	}
	return true
}

// normalizeIsolationStats masks only counters whose exact value depends on
// which pooled backend executes pg_stat_force_next_flush(). Stable booleans,
// write counters, tuple counts, and all other output remain patch-verified.
func normalizeIsolationStats(input []byte) []byte {
	lines := strings.Split(string(input), "\n")
	relationStatsRow := false
	for i, line := range lines {
		fields := strings.Split(line, "|")
		if len(fields) == 4 && strings.HasPrefix(strings.TrimSpace(fields[0]), "test_stat_func") {
			for j := range fields {
				fields[j] = strings.TrimSpace(fields[j])
			}
			fields[1] = "<calls>"
			lines[i] = strings.Join(fields, "|")
			continue
		}
		if line == "seq_scan|seq_tup_read|n_tup_ins|n_tup_upd|n_tup_del|n_live_tup|n_dead_tup|vacuum_count" {
			relationStatsRow = true
			continue
		}
		if relationStatsRow && len(fields) == 8 {
			for j := range fields {
				fields[j] = strings.TrimSpace(fields[j])
			}
			fields[0] = "<seq_scan>"
			fields[1] = "<seq_tup_read>"
			lines[i] = strings.Join(fields, "|")
			relationStatsRow = false
		}
	}
	return []byte(strings.Join(lines, "\n"))
}

// normalizeNotificationPIDs canonicalises PostgreSQL backend PIDs in NOTIFY
// output. Multigres preserves LISTEN/NOTIFY delivery but reports the physical
// PostgreSQL backend PID, not the gateway virtual PID, so raw values vary by run.
func normalizeNotificationPIDs(input []byte) []byte {
	s := isolationNotifyPIDRe.ReplaceAllString(string(input), `${1}PostgreSQL backend PID`)
	return []byte(psqlNotifyPIDRe.ReplaceAllString(s, "from PostgreSQL backend PID"))
}

// normalizeRunPaths masks per-run path segments so diff/patch operate on
// run-independent bytes.
func normalizeRunPaths(input []byte) []byte {
	input = bytes.ReplaceAll(input, []byte("/private/tmp/"), []byte("/tmp/"))
	return runBuildDirRe.ReplaceAll(input, []byte("builds/[RUN]"))
}

// normalizeWhitespace canonicalises whitespace so byte-level comparison is
// stable across platforms. Each line has runs of `[ \t]+` collapsed to a
// single space and leading/trailing whitespace stripped. Newlines are
// preserved.
//
// Why: BSD diff (macOS) and GNU diff (Linux) drift on `-b` for some
// whitespace-only changes. Normalising here lets us drop `-b` and invoke
// plain `diff -U3` against bytes with no whitespace ambiguity left.
func normalizeWhitespace(input []byte) []byte {
	if len(input) == 0 {
		return input
	}
	// Track whether the input ended with a newline so we can preserve that
	// (or lack thereof) on output.
	hasTrailingNewline := input[len(input)-1] == '\n'

	lines := bytes.Split(input, []byte("\n"))
	if hasTrailingNewline {
		// bytes.Split leaves a trailing empty element when the input ends
		// with the separator; drop it so we don't synthesize an extra blank
		// line, then re-add the newline at the very end.
		lines = lines[:len(lines)-1]
	}

	for i, line := range lines {
		var b []byte
		prevWS := false
		for _, c := range line {
			if c == ' ' || c == '\t' {
				if !prevWS {
					b = append(b, ' ')
					prevWS = true
				}
			} else {
				b = append(b, c)
				prevWS = false
			}
		}
		// Strip leading and trailing single-space runs (already collapsed).
		b = bytes.TrimSpace(b)
		lines[i] = b
	}

	out := bytes.Join(lines, []byte("\n"))
	if hasTrailingNewline {
		out = append(out, '\n')
	}
	return out
}

// relForReport returns path relative to repoRoot when possible, otherwise the
// absolute path unchanged. Used purely to prettify PatchPath in JSON output.
func relForReport(repoRoot, path string) string {
	if repoRoot == "" {
		return path
	}
	rel, err := filepath.Rel(repoRoot, path)
	if err != nil || strings.HasPrefix(rel, "..") {
		return path
	}
	return rel
}
