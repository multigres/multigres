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

package command

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func processMightBePostmaster(pid int, dataDir string, _ int64) bool {
	proc := fmt.Sprintf("/proc/%d", pid)
	exe, err := os.Readlink(filepath.Join(proc, "exe"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) { // a zombie or an exited process has no executable
			if _, statErr := os.Stat(proc); errors.Is(statErr, os.ErrNotExist) {
				return false
			}
		}
		return true
	}
	name := filepath.Base(strings.TrimSuffix(exe, " (deleted)"))
	if name != "postgres" && name != "postmaster" {
		return false
	}
	cwd, err := os.Stat(filepath.Join(proc, "cwd"))
	if err != nil {
		return true
	}
	data, err := os.Stat(dataDir)
	return err != nil || os.SameFile(cwd, data)
}
