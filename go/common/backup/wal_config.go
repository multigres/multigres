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

package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/safefs"
)

type WALSetting struct{ Name, Stable string }

// Match only commands that previous releases wrote for this pooler. Never
// install a missing restore_command: consensus clears it on cohort members.
var WALSettings = [...]WALSetting{
	{"archive_command", ArchiveWALCommand},
	{"restore_command", RestoreWALCommand},
}

// Extract a candidate former root, then reconstruct the entire known command.
// Do not migrate a shell pipeline, extra options, or mismatched PID/config roots.
var oldWALRoot = regexp.MustCompile(`--config='*(/[^'\r\n]*?)/pgbackrest/pgbackrest\.conf`)

func (s WALSetting) Matches(value, dir string) bool {
	roots := []string{dir}
	if match := oldWALRoot.FindStringSubmatch(value); match != nil && match[1] != dir {
		// Old direct commands did not shell-quote paths. Do not mistake custom
		// command-line arguments for part of a relocated directory name.
		quotedRoot := strings.HasPrefix(strings.TrimPrefix(value, "'"), "pgctld restore-wrapper ")
		if quotedRoot || !strings.ContainsAny(match[1], " \t\r\n\"'\\`$;&|<>()[]{}*?!~") {
			roots = append(roots, match[1])
		}
	}
	for _, root := range roots {
		archive, restore := LegacyWALCommands(ClientConfigPath(root), root)
		forms := []string{archive}
		if s.Name == "restore_command" {
			forms = []string{restore, fmt.Sprintf(`pgbackrest --config=%s --stanza=multigres archive-get %%f "%%p"`, ClientConfigPath(root))}
		}
		for _, form := range forms {
			form, err := ast.QuoteConfValue(form)
			if err != nil {
				continue
			}
			if value == form {
				return true
			}
		}
	}
	return false
}

func SplitAutoConfSetting(line string) (name, value string) {
	line = strings.TrimSpace(line)
	i := strings.IndexAny(line, " \t=")
	if i < 0 {
		return line, ""
	}
	return line[:i], strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line[i:]), "="))
}

// ErrWALCommandUnrecognized means the entire file was left unchanged.
var ErrWALCommandUnrecognized = errors.New("wal_command_unrecognized")

// ConvertStoppedWALCommands updates only recognised auto.conf assignments.
// Callers already own stopped PGDATA. The PID-file veto is a second check
// before the atomic write. A missing command is never added.
func ConvertStoppedWALCommands(ctx context.Context, root *safefs.Root, rel, dir string) error {
	stopped := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := root.Stat(filepath.Join(filepath.Dir(rel), "postmaster.pid")); !errors.Is(err, os.ErrNotExist) {
			return errors.New("cannot convert WAL settings while PGDATA may be owned by a postmaster")
		}
		return nil
	}
	content, err := root.ReadFile(rel)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	lines := strings.Split(string(content), "\n")
	changed := false
	for i, line := range lines {
		name, value := SplitAutoConfSetting(line)
		for _, cmd := range WALSettings {
			if !strings.EqualFold(name, cmd.Name) {
				continue
			}
			stable := "'" + strings.ReplaceAll(cmd.Stable, "'", "''") + "'"
			if value == stable || value == "''" {
				continue
			}
			if !cmd.Matches(value, dir) {
				return fmt.Errorf("%w: refusing to replace %s", ErrWALCommandUnrecognized, cmd.Name)
			}
			lines[i] = cmd.Name + " = " + stable
			changed = true
		}
	}
	if !changed {
		return nil
	}
	if err := stopped(); err != nil {
		return err
	}
	info, err := root.Stat(rel)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("postgresql.auto.conf is not a regular file")
	}
	return root.WriteFile(rel, []byte(strings.Join(lines, "\n")), info.Mode().Perm())
}
