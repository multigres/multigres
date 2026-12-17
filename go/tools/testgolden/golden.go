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

// Package testgolden compares a test's output with a golden file, and rewrites
// the file instead when asked to, so every golden test regenerates the same way:
//
//	UPDATE_GOLDEN=1 go test ./...
//
// (or make update-golden). Review the resulting diff before committing it.
// Golden files are never rewritten in CI.
package testgolden

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"

	"github.com/pmezard/go-difflib/difflib"
)

// EnvUpdate names the environment variable that asks golden tests to rewrite
// their golden files instead of comparing against them.
const EnvUpdate = "UPDATE_GOLDEN"

// Update reports whether golden files should be rewritten. Tests whose golden
// files need custom handling can call it directly instead of Check.
func Update() bool {
	return os.Getenv(EnvUpdate) == "1"
}

// maxDiffLines bounds the diff a failure prints.
const maxDiffLines = 200

// TB is the part of testing.TB that Check uses.
type TB interface {
	Helper()
	Logf(format string, args ...any)
	Fatalf(format string, args ...any)
}

// Check fails t if got differs from the golden file at path, showing a
// unified diff. When Update() is true it writes got to path instead, creating
// its directory if needed, and logs that it did; in CI (the CI environment
// variable is set) it refuses, so a stray setting can't make a test pass.
func Check(t TB, path string, got []byte) {
	t.Helper()
	if Update() {
		if os.Getenv("CI") != "" {
			t.Fatalf("%s is set in CI; golden files are only rewritten locally", EnvUpdate)
			return
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("creating the directory for %s: %v", path, err)
			return
		}
		if err := os.WriteFile(path, got, 0o600); err != nil {
			t.Fatalf("writing %s: %v", path, err)
			return
		}
		t.Logf("rewrote %s", path)
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v (to create it, rerun with %s=1)", path, err, EnvUpdate)
		return
	}
	if bytes.Equal(want, got) {
		return
	}
	t.Fatalf("%s differs from the output:\n%s\nIf the change is intended, rerun with %s=1 and review the diff.",
		path, unifiedDiff(path, want, got), EnvUpdate)
}

// unifiedDiff renders a unified diff from the golden file to got, cut short
// after maxDiffLines lines.
func unifiedDiff(path string, want, got []byte) string {
	diff, err := difflib.GetUnifiedDiffString(difflib.UnifiedDiff{
		A:        splitLines(want),
		B:        splitLines(got),
		FromFile: path,
		ToFile:   "test output",
		Context:  2,
	})
	if err != nil {
		return "(no diff: " + err.Error() + ")"
	}
	lines := strings.Split(diff, "\n")
	if len(lines) > maxDiffLines {
		lines = append(lines[:maxDiffLines], "... diff cut short")
	}
	return strings.Join(lines, "\n")
}

// splitLines splits data into lines that keep their newlines, without the
// empty line difflib.SplitLines adds after a final newline.
func splitLines(data []byte) []string {
	lines := strings.SplitAfter(string(data), "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	return lines
}
