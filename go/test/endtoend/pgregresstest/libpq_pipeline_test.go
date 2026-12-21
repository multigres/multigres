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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/multigres/multigres/go/test/endtoend/pgbuilder"
)

// upstreamProbes is the part of libpq_pipeline.c that rewriteLibpqPipelineProbes
// changes, as REL_17_12 has it.
const upstreamProbes = "\t\tif (state != NULL)\n" +
	"\t\t\tres = PQexecParams(monitorConn,\n" +
	"\t\t\t\t\t\t\t   \"SELECT count(*) FROM pg_stat_activity WHERE \"\n" +
	"\t\t\t\t\t\t\t   \"pid = $1 AND state = $2\",\n" +
	"\t\t\t\t\t\t\t   2, paramTypes, paramValues, NULL, NULL, 0);\n" +
	"\t\telse\n" +
	"\t\t\tres = PQexecParams(monitorConn,\n" +
	"\t\t\t\t\t\t\t   \"SELECT count(*) FROM pg_stat_activity WHERE \"\n" +
	"\t\t\t\t\t\t\t   \"pid = $1 AND wait_event = $2\",\n" +
	"\t\t\t\t\t\t\t   2, paramTypes, paramValues, NULL, NULL, 0);\n"

func TestRewriteLibpqPipelineProbes(t *testing.T) {
	got, err := rewriteLibpqPipelineProbes([]byte(upstreamProbes))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(got), "FROM pg_stat_activity WHERE") {
		t.Fatalf("a probe still looks its backend up by pid:\n%s", got)
	}
	for _, want := range []string{
		"WHERE bv.vpid = $1 AND sa.state <> $2",
		"WHERE bv.vpid = $1 AND sa.wait_event = $2",
	} {
		if !strings.Contains(string(got), want) {
			t.Fatalf("rewritten source does not contain %q:\n%s", want, got)
		}
	}
}

// A PostgreSQL upgrade that changes or repeats a probe must fail the build:
// an unpatched probe makes the cancel test wait forever.
func TestRewriteLibpqPipelineProbesRejectsDrift(t *testing.T) {
	for name, src := range map[string]string{
		"missing probe":  strings.Replace(upstreamProbes, "wait_event = $2", "wait_event = $3", 1),
		"repeated probe": upstreamProbes + upstreamProbes,
	} {
		if _, err := rewriteLibpqPipelineProbes([]byte(src)); err == nil || !strings.Contains(err.Error(), "PG version drift?") {
			t.Errorf("%s: err = %v, want a version drift error", name, err)
		}
	}
}

func TestSelectLibpqPipelineTests(t *testing.T) {
	all := []string{"cancel", "nosync", "prepared"}

	got, err := selectLibpqPipelineTests(all, "")
	if err != nil || !slices.Equal(got, all) {
		t.Fatalf("empty selection = %v, %v; want every test", got, err)
	}
	got, err = selectLibpqPipelineTests(all, " prepared  cancel ")
	if err != nil || !slices.Equal(got, []string{"prepared", "cancel"}) {
		t.Fatalf("selection = %v, %v; want [prepared cancel]", got, err)
	}
	if _, err := selectLibpqPipelineTests(all, "cancel no_such_test"); err == nil || !strings.Contains(err.Error(), "no_such_test") {
		t.Fatalf("unknown test: err = %v, want it named", err)
	}
}

func TestApplyKnownGap(t *testing.T) {
	gaps := map[string]string{"gapped": "the gateway has no such portal"}

	failing := applyKnownGap(IndividualTestResult{Name: "gapped", Status: "fail", FailReason: "prog:1: boom"}, gaps)
	if failing.Status != "skip" ||
		!strings.Contains(failing.FailReason, "the gateway has no such portal") ||
		!strings.Contains(failing.FailReason, "prog:1: boom") {
		t.Errorf("failing known gap = %+v, want a skip that keeps both reasons", failing)
	}

	passing := applyKnownGap(IndividualTestResult{Name: "gapped", Status: "pass"}, gaps)
	if passing.Status != "fail" || !strings.Contains(passing.FailReason, "remove its entry") {
		t.Errorf("passing known gap = %+v, want a failure asking for the entry to go", passing)
	}

	for _, status := range []string{"pass", "fail"} {
		other := IndividualTestResult{Name: "nosync", Status: status, FailReason: "as it was"}
		if got := applyKnownGap(other, gaps); got != other {
			t.Errorf("test without a known gap changed: %+v -> %+v", other, got)
		}
	}
}

func TestNormalizeLibpqPipelineTrace(t *testing.T) {
	in := `B NN ErrorResponse S "ERROR" V "ERROR" C "22012" M "division by zero" F "SSSS" L "SSSS" R "SSSS" \x00` + "\n"
	want := `B NN ErrorResponse S "ERROR" V "ERROR" C "22012" M "division by zero" \x00` + "\n"
	if got := string(normalizeTestOutput("transaction", "/patches/"+libpqPipelinePatchSubdir, []byte(in))); got != want {
		t.Fatalf("normalized trace = %q, want %q", got, want)
	}
	if got := string(normalizeTestOutput("transaction", "/patches", []byte(in))); got != in {
		t.Fatalf("output outside the libpq_pipeline suite changed: %q", got)
	}
}

func TestMarkdownSummaryExplainsKnownGap(t *testing.T) {
	pb := &PostgresBuilder{Builder: &pgbuilder.Builder{OutputDir: t.TempDir()}}
	results := &TestResults{Tests: []IndividualTestResult{
		{Name: "prepared", Status: "skip", FailReason: "known gap: no portal"},
	}}
	summary, err := pb.WriteMarkdownSummary(t, []SuiteResult{{Name: "libpq Pipeline Tests", Results: results}})
	if err != nil {
		t.Fatal(err)
	}
	if want := "- `prepared` skipped: known gap: no portal"; !strings.Contains(summary, want) {
		t.Fatalf("summary does not contain %q:\n%s", want, summary)
	}
}

// fakeLibpqPipeline stands in for the libpq_pipeline program. Like the real
// one it takes `-r ROWS [-t TRACEFILE] TESTNAME`; the test name picks what it
// does.
const fakeLibpqPipeline = `#!/bin/sh
trace=
while [ $# -gt 1 ]; do
	case "$1" in
	-t) trace=$2; shift 2 ;;
	*) shift 2 ;;
	esac
done
case "$1" in
matching) printf 'F\t4\tSync\n' >"$trace" ;;
differing) printf 'F\t4\tFlush\n' >"$trace" ;;
asserts)
	printf 'F\t4\tSync\n' >"$trace"
	echo "asserts... " >&2
	echo "libpq_pipeline:42: expected COMMAND_OK" >&2
	exit 1
	;;
untraced)
	if [ -n "$trace" ]; then
		echo "untraced: asked to trace" >&2
		exit 1
	fi
	;;
esac
`

func newFakeLibpqPipelineRun(t *testing.T) libpqPipelineRun {
	t.Helper()
	dir := t.TempDir()
	run := libpqPipelineRun{
		bin:            filepath.Join(dir, "libpq_pipeline"),
		expectedTraces: filepath.Join(dir, "upstream-traces"),
		outDir:         filepath.Join(dir, "out"),
		patchDir:       filepath.Join(dir, "patches", libpqPipelinePatchSubdir),
		patchMode:      PatchModeVerify,
	}
	if err := os.WriteFile(run.bin, []byte(fakeLibpqPipeline), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{run.expectedTraces, filepath.Join(run.outDir, "traces"), run.patchDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// Upstream ships a trace for these three tests, and none for "untraced".
	for _, name := range []string{"matching", "differing", "asserts"} {
		if err := os.WriteFile(filepath.Join(run.expectedTraces, name+".trace"), []byte("F\t4\tSync\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return run
}

func TestLibpqPipelineRunVerdict(t *testing.T) {
	run := newFakeLibpqPipelineRun(t)

	t.Run("matching trace passes", func(t *testing.T) {
		res, diff := run.test(t.Context(), "matching")
		if res.Status != "pass" || res.PatchApplied || diff != "" {
			t.Fatalf("result = %+v, diff = %q; want a clean pass", res, diff)
		}
	})

	t.Run("differing trace fails with its diff", func(t *testing.T) {
		res, diff := run.test(t.Context(), "differing")
		if res.Status != "fail" || !strings.Contains(diff, "Flush") {
			t.Fatalf("result = %+v, diff = %q; want a failure showing the trace diff", res, diff)
		}
	})

	// The exit status is the verdict even when the trace matches upstream's.
	t.Run("failed assertion fails despite a matching trace", func(t *testing.T) {
		res, _ := run.test(t.Context(), "asserts")
		if res.Status != "fail" || res.FailReason != "libpq_pipeline:42: expected COMMAND_OK" {
			t.Fatalf("result = %+v; want a failure carrying the assertion", res)
		}
	})

	t.Run("test without an upstream trace is not traced", func(t *testing.T) {
		res, _ := run.test(t.Context(), "untraced")
		if res.Status != "pass" {
			t.Fatalf("result = %+v; want a pass", res)
		}
	})
}
