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

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/tools/fileutil"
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
var oldWALRoot = regexp.MustCompile(`--config='*(/[a-zA-Z0-9_./ -]+)/pgbackrest/pgbackrest\.conf`)

func (s WALSetting) Matches(value, dir string) bool {
	roots := []string{dir}
	if match := oldWALRoot.FindStringSubmatch(value); match != nil && match[1] != dir {
		// Old direct commands did not shell-quote paths. Do not mistake custom
		// command-line arguments for part of a relocated directory name.
		quotedRoot := strings.HasPrefix(strings.TrimPrefix(value, "'"), "pgctld restore-wrapper ")
		if quotedRoot || !strings.Contains(match[1], " ") {
			roots = append(roots, match[1])
		}
	}
	for _, root := range roots {
		archive, restore := LegacyWALCommands(ClientConfigPath(root), root)
		forms := []string{archive, fmt.Sprintf(`pgbackrest --config=%s --stanza=multigres archive-push %%p`, ClientConfigPath(root))}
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

// NormalizeStoppedWALCommands updates known commands in a stopped instance's
// auto.conf; the caller must own the stopped instance for the entire operation.
func NormalizeStoppedWALCommands(ctx context.Context, dataDir, poolerDir string) error {
	path := filepath.Join(dataDir, "postgresql.auto.conf")
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("postgresql.auto.conf is not a regular file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	lines := strings.Split(string(data), "\n")
	changed := false
	for i, line := range lines {
		name, value, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok {
			continue
		}
		for _, setting := range WALSettings {
			if !strings.EqualFold(strings.TrimSpace(name), setting.Name) {
				continue
			}
			if setting.Matches(strings.TrimSpace(value), poolerDir) {
				stable, _ := ast.QuoteConfValue(setting.Stable)
				lines[i] = setting.Name + " = " + stable
				changed = true
			}
		}
	}
	if !changed {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := os.Lstat(filepath.Join(dataDir, constants.PostmasterPIDFile)); !errors.Is(err, os.ErrNotExist) {
		return errors.New("cannot normalize WAL commands while postmaster ownership is unresolved")
	}
	return fileutil.AtomicReplaceFile(path, []byte(strings.Join(lines, "\n")))
}

const SidecarPostmasterOption = "multigres.wal_backend=sidecar-v2"

// RequireSidecarPostmaster checks the running instance's launch record.
func RequireSidecarPostmaster(dataDir string) error {
	options, err := os.ReadFile(filepath.Join(dataDir, "postmaster.opts"))
	if err != nil || !strings.Contains(string(options), `"-c" "`+SidecarPostmasterOption+`"`) {
		return errors.New("PostgreSQL was not started with sidecar WAL wrappers; a managed restart is required")
	}
	return nil
}
