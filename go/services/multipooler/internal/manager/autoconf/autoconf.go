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

// Package autoconf edits postgresql.auto.conf directly, for when postgres is
// stopped and ALTER SYSTEM isn't available.
package autoconf

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/tools/fileutil"
)

// FileName is the name of the file in the postgres data directory.
const FileName = "postgresql.auto.conf"

// File is one postgres instance's postgresql.auto.conf.
type File struct {
	path   string
	logger *slog.Logger
}

// New returns the postgresql.auto.conf in dataDir. It doesn't touch the file.
func New(dataDir string, logger *slog.Logger) File {
	return File{path: filepath.Join(dataDir, FileName), logger: logger}
}

// Edit reads postgresql.auto.conf, applies transform, and replaces it
// durably, preserving owner, group and mode, only when the transform reports a
// change. Call it only while postgres is stopped: unlike ALTER SYSTEM, the
// file edit is not coordinated with the running server.
func (f File) Edit(ctx context.Context, transform func(content string) (string, bool)) error {
	return f.EditWith(ctx, fileutil.AtomicReplaceFile, transform)
}

// EditWith is Edit with write in place of the durable file replacement, for a
// caller that must check something just before publishing.
func (f File) EditWith(ctx context.Context, write func(string, []byte) error, transform func(content string) (string, bool)) error {
	info, err := os.Lstat(f.path)
	if err != nil {
		return mterrors.Wrap(err, "failed to stat postgresql.auto.conf")
	}
	if !info.Mode().IsRegular() {
		return mterrors.New(mtrpcpb.Code_FAILED_PRECONDITION, "postgresql.auto.conf is not a regular file")
	}
	content, err := os.ReadFile(f.path)
	if err != nil {
		return mterrors.Wrap(err, "failed to read postgresql.auto.conf")
	}

	updated, changed := transform(string(content))
	if !changed {
		return nil
	}

	f.logger.InfoContext(ctx, "rewriting postgresql.auto.conf", "file", f.path)
	if err := write(f.path, []byte(updated)); err != nil {
		return mterrors.Wrap(err, "failed to write postgresql.auto.conf")
	}
	return nil
}

// lineSets reports whether an auto.conf line sets the named setting,
// matching the name at a token boundary so e.g. "primary_conninfo" does not
// also match "primary_conninfo_extra".
func lineSets(line, name string) bool {
	key, _ := SplitSetting(line)
	return strings.EqualFold(key, name)
}

// SplitSetting splits a postgresql.auto.conf line into its setting's name and
// value, which keeps its quotes.
//
// PostgreSQL setting names are case-insensitive and the '=' is optional.
// Split only the name; command paths, arguments and quotes keep their case.
func SplitSetting(line string) (name, value string) {
	line = strings.TrimSpace(line)
	i := strings.IndexAny(line, " \t=")
	if i < 0 {
		return line, ""
	}
	return line[:i], strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line[i:]), "="))
}

// Drop removes every postgresql.auto.conf line that sets one of
// the named settings. postgresql.auto.conf holds one "name = 'value'" ALTER
// SYSTEM entry per line, so a line-oriented filter is sufficient. No-op when none
// are present.
func (f File) Drop(ctx context.Context, names ...string) error {
	return f.Edit(ctx, func(content string) (string, bool) {
		lines := strings.Split(content, "\n")
		kept := lines[:0]
		dropped := false
		for _, line := range lines {
			match := false
			for _, name := range names {
				if lineSets(line, name) {
					match = true
					break
				}
			}
			if match {
				dropped = true
				continue
			}
			kept = append(kept, line)
		}
		return strings.Join(kept, "\n"), dropped
	})
}

// nameRe matches a valid GUC name: an identifier, optionally qualified
// with one dot (the extension/custom-GUC form). Anything else — spaces, '=',
// quotes, line breaks — would corrupt the line-oriented auto.conf format.
var nameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

// Set writes a "name = 'value'" entry into postgresql.auto.conf,
// replacing an existing entry for name in place (dropping any duplicates —
// postgres reads the last occurrence, so stray duplicates must not survive a
// set) or appending one when absent. Idempotent: no write when the entry
// already matches. Like Drop it edits the file directly, so it
// is safe while postgres is stopped — which is its whole reason to exist:
// ALTER SYSTEM needs a postgres that can accept connections, and the paths
// that need this helper run exactly when postgres can't.
//
// An invalid name or an unquotable value (embedded line break) is rejected
// rather than written: either would indicate a bug in the caller, and writing
// it would corrupt the config file postgres reads at startup.
func (f File) Set(ctx context.Context, name, value string) error {
	if !nameRe.MatchString(name) {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT,
			fmt.Sprintf("invalid configuration parameter name %q", name))
	}
	quoted, err := ast.QuoteConfValue(value)
	if err != nil {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, err.Error())
	}
	entry := name + " = " + quoted
	return f.Edit(ctx, func(content string) (string, bool) {
		lines := strings.Split(content, "\n")
		out := make([]string, 0, len(lines)+1)
		replaced := false
		changed := false
		for _, line := range lines {
			if !lineSets(line, name) {
				out = append(out, line)
				continue
			}
			if replaced {
				// Duplicate entry: drop it (last-occurrence-wins would otherwise
				// override the entry written above).
				changed = true
				continue
			}
			replaced = true
			out = append(out, entry)
			if strings.TrimSpace(line) != strings.TrimSpace(entry) {
				changed = true
			}
		}
		if !replaced {
			// Append, keeping the file newline-terminated like ALTER SYSTEM does.
			for len(out) > 0 && out[len(out)-1] == "" {
				out = out[:len(out)-1]
			}
			out = append(out, entry, "")
			changed = true
		}
		return strings.Join(out, "\n"), changed
	})
}
