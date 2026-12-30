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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/multigres/multigres/go/test/endtoend/suiteutil"
	"github.com/multigres/multigres/go/tools/executil"
)

// The libpq_pipeline suite.
//
// PostgreSQL's src/test/modules/libpq_pipeline is a C program that drives
// libpq's pipeline mode and its cancel API, and asserts on what comes back.
// Upstream runs it from t/001_libpq_pipeline.pl, which always starts a server
// of its own, so this file is that Perl driver in Go, pointed at multigateway:
// ask the program for its tests, run it once per test, and compare the libpq
// trace of the tests that have one against upstream's traces/<name>.trace
// through the patch pipeline the other suites use.

const (
	// libpqPipelineRows is upstream's $numrows (t/001_libpq_pipeline.pl).
	libpqPipelineRows = "700"

	// libpqPipelineTestTimeout bounds one test. uniqviol queues pipelined
	// inserts until the socket is full, and how many that takes depends on the
	// kernel's buffers: through the gateway it runs for seconds to a minute.
	libpqPipelineTestTimeout = 5 * time.Minute

	// libpqPipelinePatchSubdir is the suite's directory under PatchesDir().
	libpqPipelinePatchSubdir = "libpq_pipeline"

	// libpqPipelineTestsEnv narrows the run to the tests it names.
	libpqPipelineTestsEnv = "PGPIPELINE_TESTS"
)

// libpqPipelineKnownGaps lists the tests that fail against the gateway for a
// reason that is tracked instead of accepted. Such a test still runs. While it
// fails it is reported as skipped, with the reason; once it passes the suite
// fails until its entry is removed, so an entry cannot outlive its gap.
var libpqPipelineKnownGaps = map[string]string{
	"prepared": "a protocol-level Describe or Close of a portal created by SQL DECLARE CURSOR " +
		"is answered from the gateway's own portal table, which never holds it " +
		"(34000 portal does not exist)",
	// New in PostgreSQL 18.
	"protocol_version": "the gateway only speaks protocol 3.0, and refuses a 3.2 startup packet " +
		"instead of negotiating down",
}

func libpqPipelineModuleDir(root string) string {
	return filepath.Join(root, "src", "test", "modules", "libpq_pipeline")
}

// libpqPipelineProbeIndent is how libpq_pipeline.c indents the probe queries.
const libpqPipelineProbeIndent = "\t\t\t\t\t\t\t   "

// libpqPipelineProbeRewrites are the source changes the cancel test needs. It
// waits for its own backend to go idle, and then to sleep, by looking it up in
// pg_stat_activity under PQbackendPID. Through the gateway that is a virtual
// pid, which pg_stat_activity never lists, and the wait has no timeout. The
// rewrites map the virtual pid to its backend through multigres.backend_vpid,
// as the isolation suite's lock probe does (see patchIsolationtester). A
// session that holds no backend counts as idle.
var libpqPipelineProbeRewrites = []struct{ what, orig, patched string }{
	{
		what: "idle probe",
		orig: libpqPipelineProbeIndent + "\"SELECT count(*) FROM pg_stat_activity WHERE \"\n" +
			libpqPipelineProbeIndent + "\"pid = $1 AND state = $2\",\n",
		patched: libpqPipelineProbeIndent + "\"SELECT (count(*) = 0)::int FROM multigres.backend_vpid bv \"\n" +
			libpqPipelineProbeIndent + "\"JOIN pg_stat_activity sa ON sa.pid = bv.backend_pid \"\n" +
			libpqPipelineProbeIndent + "\"WHERE bv.vpid = $1 AND sa.state <> $2\",\n",
	},
	{
		what: "wait-event probe",
		orig: libpqPipelineProbeIndent + "\"SELECT count(*) FROM pg_stat_activity WHERE \"\n" +
			libpqPipelineProbeIndent + "\"pid = $1 AND wait_event = $2\",\n",
		patched: libpqPipelineProbeIndent + "\"SELECT count(*) FROM multigres.backend_vpid bv \"\n" +
			libpqPipelineProbeIndent + "\"JOIN pg_stat_activity sa ON sa.pid = bv.backend_pid \"\n" +
			libpqPipelineProbeIndent + "\"WHERE bv.vpid = $1 AND sa.wait_event = $2\",\n",
	},
}

// rewriteLibpqPipelineProbes applies libpqPipelineProbeRewrites to the source
// of libpq_pipeline.c. Each probe must be present exactly once, so a
// PostgreSQL upgrade that moves one fails the build instead of leaving the
// cancel test to hang.
func rewriteLibpqPipelineProbes(src []byte) ([]byte, error) {
	for _, r := range libpqPipelineProbeRewrites {
		if n := bytes.Count(src, []byte(r.orig)); n != 1 {
			return nil, fmt.Errorf("%s found %d times, want 1 (PG version drift?)", r.what, n)
		}
		src = bytes.Replace(src, []byte(r.orig), []byte(r.patched), 1)
	}
	return src, nil
}

// patchLibpqPipeline rewrites the cancel test's backend probes in the cached
// PostgreSQL checkout. Idempotent: the file is reset via `git checkout` first.
func (pb *PostgresBuilder) patchLibpqPipeline(t *testing.T, ctx context.Context) error {
	t.Helper()
	rel := filepath.Join("src", "test", "modules", "libpq_pipeline", "libpq_pipeline.c")
	abs := filepath.Join(pb.SourceDir, rel)

	reset := executil.Command(ctx, "git", "-C", pb.SourceDir, "checkout", "--", rel)
	if out, err := reset.CombinedOutput(); err != nil {
		return fmt.Errorf("reset %s: %w\n%s", rel, err, out)
	}
	src, err := os.ReadFile(abs)
	if err != nil {
		return fmt.Errorf("read %s: %w", abs, err)
	}
	patched, err := rewriteLibpqPipelineProbes(src)
	if err != nil {
		return fmt.Errorf("%s: %w", rel, err)
	}
	if err := os.WriteFile(abs, patched, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", abs, err)
	}
	t.Logf("Patched %s: the cancel test finds its backend through multigres.backend_vpid", rel)
	return nil
}

// BuildLibpqPipeline builds the libpq_pipeline test program. Must be called
// after Build(): the top-level make does not descend into src/test/modules,
// and the program links against the installed libpq.
func (pb *PostgresBuilder) BuildLibpqPipeline(t *testing.T, ctx context.Context) error {
	t.Helper()
	if err := pb.patchLibpqPipeline(t, ctx); err != nil {
		return fmt.Errorf("patch libpq_pipeline: %w", err)
	}
	cmd := executil.Command(ctx, "make", "-C", libpqPipelineModuleDir(pb.BuildDir), "all")
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("make libpq_pipeline failed: %w\n%s", err, out)
	}
	return nil
}

// libpqPipelineTests asks the program for its tests, as the upstream driver
// does, so a PostgreSQL upgrade that adds one runs it without a change here.
func libpqPipelineTests(ctx context.Context, bin string) ([]string, error) {
	out, err := executil.Command(ctx, bin, "tests").Output()
	if err != nil {
		return nil, fmt.Errorf("list libpq_pipeline tests: %w", err)
	}
	tests := strings.Fields(string(out))
	if len(tests) == 0 {
		return nil, errors.New("libpq_pipeline listed no tests")
	}
	return tests, nil
}

// selectLibpqPipelineTests narrows all to the tests named in selection, a
// space-separated list, keeping the order given. An empty selection keeps all.
func selectLibpqPipelineTests(all []string, selection string) ([]string, error) {
	selected := strings.Fields(selection)
	if len(selected) == 0 {
		return all, nil
	}
	for _, name := range selected {
		if !slices.Contains(all, name) {
			return nil, fmt.Errorf("%s: %q is not a libpq_pipeline test (have: %s)",
				libpqPipelineTestsEnv, name, strings.Join(all, " "))
		}
	}
	return selected, nil
}

// RunLibpqPipelineTests runs the libpq_pipeline tests against multigateway and
// verifies their traces. It also returns how many tests the program lists.
//
// The cluster must be freshly initialized, with backend vpid tracking on: the
// traces record the NOTICE of each test's first DROP TABLE IF EXISTS, and the
// patched cancel test reads multigres.backend_vpid.
func (pb *PostgresBuilder) RunLibpqPipelineTests(t *testing.T, ctx context.Context, multigatewayPort int, password string) (*TestResults, int, error) {
	t.Helper()

	bin := filepath.Join(libpqPipelineModuleDir(pb.BuildDir), "libpq_pipeline")
	outDir := filepath.Join(pb.OutputDir, "libpq_pipeline")
	if err := os.MkdirAll(filepath.Join(outDir, "traces"), 0o755); err != nil {
		return nil, 0, fmt.Errorf("create libpq_pipeline output directory: %w", err)
	}

	all, err := libpqPipelineTests(ctx, bin)
	if err != nil {
		return nil, 0, err
	}
	tests, err := selectLibpqPipelineTests(all, os.Getenv(libpqPipelineTestsEnv))
	if err != nil {
		return nil, 0, err
	}
	t.Logf("Running %d libpq_pipeline tests against multigateway on port %d; output in %s", len(tests), multigatewayPort, outDir)

	run := libpqPipelineRun{
		bin:            bin,
		expectedTraces: filepath.Join(libpqPipelineModuleDir(pb.SourceDir), "traces"),
		outDir:         outDir,
		patchDir:       filepath.Join(PatchesDir(), libpqPipelinePatchSubdir),
		patchMode:      GetPatchMode(),
		env: []string{
			"PGHOST=localhost",
			fmt.Sprintf("PGPORT=%d", multigatewayPort),
			"PGUSER=postgres",
			"PGPASSWORD=" + password,
			"PGDATABASE=postgres",
			"PGCONNECT_TIMEOUT=10",
			// The cancel test sleeps this many seconds and expects to be
			// canceled first, so a cancel that never lands fails the test when
			// the sleep returns instead of holding it for upstream's 180s.
			"PG_TEST_TIMEOUT_DEFAULT=30",
		},
	}

	results := &TestResults{}
	var diffs strings.Builder
	started := time.Now()
	for _, name := range tests {
		if ctx.Err() != nil {
			break
		}
		res, diff := run.test(ctx, name)
		if diff != "" {
			fmt.Fprintf(&diffs, "=== %s\n%s\n", name, diff)
		}
		t.Logf("  %-24s %-5s %8s  %s", res.Name, res.Status, res.Duration, res.FailReason)
		results.Tests = append(results.Tests, res)
	}
	recountResults(results)
	results.Duration = time.Since(started)
	results.TimedOut = errors.Is(ctx.Err(), context.DeadlineExceeded)

	if diffs.Len() > 0 {
		diffsPath := filepath.Join(outDir, "regression.diffs")
		if err := os.WriteFile(diffsPath, []byte(diffs.String()), 0o644); err != nil {
			t.Logf("Warning: failed to write %s: %v", diffsPath, err)
		}
	}
	return results, len(all), nil
}

// libpqPipelineRun holds what every test of one suite run shares.
type libpqPipelineRun struct {
	bin            string    // the libpq_pipeline program
	expectedTraces string    // upstream's traces directory
	outDir         string    // receives <test>.stdout, <test>.stderr and traces/
	patchDir       string    // holds <test>.patch for the accepted trace divergences
	patchMode      PatchMode // verify the patches, or regenerate them
	env            []string  // connection settings for the program
}

// test runs one test and gives its verdict, plus the trace diff when the trace
// is what failed it. The program's exit status comes first and its trace
// second: a patch can accept a trace that differs from upstream's, but nothing
// accepts a test whose own assertions failed.
func (r libpqPipelineRun) test(ctx context.Context, name string) (IndividualTestResult, string) {
	res := IndividualTestResult{Name: name, Status: "pass"}
	var diff string

	// Upstream compares a trace for exactly the tests that ship one.
	args := []string{"-r", libpqPipelineRows}
	expectedTrace := filepath.Join(r.expectedTraces, name+".trace")
	actualTrace := filepath.Join(r.outDir, "traces", name+".trace")
	hasTrace := suiteutil.FileExists(expectedTrace)
	if hasTrace {
		args = append(args, "-t", actualTrace)
	}
	args = append(args, name)

	testCtx, cancel := context.WithTimeout(ctx, libpqPipelineTestTimeout)
	defer cancel()
	var stdout, stderr bytes.Buffer
	cmd := executil.Command(testCtx, r.bin, args...).AddEnv(r.env...)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	started := time.Now()
	runErr := cmd.Run()
	res.Duration = fmt.Sprintf("%dms", time.Since(started).Milliseconds())
	// Best effort: the verdict below does not depend on these files.
	_ = os.WriteFile(filepath.Join(r.outDir, name+".stdout"), stdout.Bytes(), 0o644)
	_ = os.WriteFile(filepath.Join(r.outDir, name+".stderr"), stderr.Bytes(), 0o644)

	switch {
	case errors.Is(testCtx.Err(), context.DeadlineExceeded):
		res.Status = "fail"
		res.FailReason = fmt.Sprintf("timed out after %s", libpqPipelineTestTimeout)
	case runErr != nil:
		res.Status = "fail"
		res.FailReason = lastLine(stderr.String())
		if res.FailReason == "" {
			res.FailReason = runErr.Error()
		}
	case hasTrace:
		outcome, err := VerifyTest(ctx, VerifyInput{
			Name:         name,
			ExpectedPath: expectedTrace,
			ActualPath:   actualTrace,
			PatchDir:     r.patchDir,
			RepoRoot:     findRepoRoot(),
		}, r.patchMode)
		if err != nil {
			res.Status = "fail"
			res.FailReason = err.Error()
			break
		}
		res.Status = outcome.Status
		res.PatchApplied = outcome.PatchApplied
		res.PatchPath = outcome.PatchPath
		res.FailReason = outcome.Reason
		diff = outcome.Diff
	}

	return applyKnownGap(res, libpqPipelineKnownGaps), diff
}

// applyKnownGap turns the verdict of a test listed in gaps around: its failure
// is the expected state and is reported as a skip, and its pass is a failure
// that asks for the entry to go.
func applyKnownGap(res IndividualTestResult, gaps map[string]string) IndividualTestResult {
	gap, known := gaps[res.Name]
	if !known {
		return res
	}
	if res.Status == "fail" {
		res.Status = "skip"
		res.FailReason = fmt.Sprintf("known gap: %s; failed with: %s", gap, res.FailReason)
		return res
	}
	res.Status = "fail"
	res.FailReason = "listed in libpqPipelineKnownGaps but passed; remove its entry"
	return res
}

// lastLine returns the last non-empty line of s, which is where the program
// prints the assertion that stopped it.
func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return strings.TrimSpace(lines[len(lines)-1])
}
