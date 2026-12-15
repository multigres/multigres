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

package clustersetup

import (
	"context"
	"os/exec"
	"regexp"
	"strings"
	"testing"

	"github.com/multigres/multigres/go/tools/executil"
)

// longFlagRE matches the flag a help line declares, with an optional short form
// before it. Flags merely mentioned in a description do not match.
var longFlagRE = regexp.MustCompile(`(?m)^\s*(?:-[A-Za-z0-9],\s*)?(--[A-Za-z0-9][A-Za-z0-9-]*)`)

// supportedFlags returns the long flags that the binary at exe lists in the
// --help output of the given subcommand path (empty for the root command).
func supportedFlags(exe string, subcommand ...string) (map[string]bool, error) {
	// --help exits 0 for cobra commands; ignore the exit status and judge by output.
	out, err := exec.Command(exe, append(subcommand, "--help")...).CombinedOutput()
	flags := map[string]bool{}
	for _, m := range longFlagRE.FindAllStringSubmatch(string(out), -1) {
		flags[m[1]] = true
	}
	if len(flags) == 0 {
		return nil, err
	}
	return flags, nil
}

// dropUnsupportedFlags removes flags (and their separate values) that the
// older binary at exe does not know, so the harness's current command line can
// start a baseline release. It returns the filtered args and the dropped flag
// names. If the binary's flags cannot be determined the args are unchanged.
// The leading arguments before the first flag name the subcommand whose help
// lists the flags.
func dropUnsupportedFlags(exe string, args []string) (kept, dropped []string) {
	var subcommand []string
	for _, a := range args {
		if strings.HasPrefix(a, "-") {
			break
		}
		subcommand = append(subcommand, a)
	}
	known, err := supportedFlags(exe, subcommand...)
	if err != nil || known == nil {
		return args, nil
	}
	for i := 0; i < len(args); i++ {
		a := args[i]
		if !isFlagArg(a) {
			kept = append(kept, a)
			continue
		}
		name, _, hasValue := strings.Cut(a, "=")
		if known[name] {
			kept = append(kept, a)
			continue
		}
		dropped = append(dropped, name)
		if !hasValue && i+1 < len(args) && !isFlagArg(args[i+1]) {
			i++
		}
	}
	return kept, dropped
}

// isFlagArg reports whether a is a long flag. An argument with whitespace is a
// value even if it starts with "--", as in --pg-initdb-args "--no-locale
// --encoding=UTF8".
func isFlagArg(a string) bool {
	return strings.HasPrefix(a, "--") && !strings.ContainsAny(a, " \t")
}

// executable returns the program to start for p: BinaryPath when set, else
// Binary resolved through PATH.
func (p *ProcessInstance) executable() string {
	if p.BinaryPath != "" {
		return p.BinaryPath
	}
	return p.Binary
}

// newCommand builds the command that starts p with args. For a baseline
// process it first removes the flags the older binary does not support.
func (p *ProcessInstance) newCommand(ctx context.Context, t *testing.T, args []string) *executil.Cmd {
	exe := p.executable()
	if p.Baseline {
		t.Logf("%s runs the baseline binary %s", p.Name, exe)
		var dropped []string
		args, dropped = dropUnsupportedFlags(exe, args)
		if len(dropped) > 0 {
			t.Logf("%s: dropped flags the baseline binary does not support: %v", p.Name, dropped)
		}
	}
	return executil.Command(ctx, exe, args...).WithProcessGroup()
}
