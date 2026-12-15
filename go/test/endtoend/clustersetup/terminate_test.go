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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/tools/executil"
)

func startShell(t *testing.T, script string) *ProcessInstance {
	t.Helper()
	cmd := executil.Command(t.Context(), "sh", "-c", script).WithProcessGroup()
	require.NoError(t, cmd.Start())
	return &ProcessInstance{Name: "fake", Binary: "fake", Process: cmd}
}

func TestTerminateGracefullyReportsAGracefulExit(t *testing.T) {
	p := startShell(t, "exec sleep 30")
	assert.True(t, p.TerminateGracefully(t.Logf, 5*time.Second))
}

func TestTerminateGracefullyReportsAKilledProcess(t *testing.T) {
	// The shell ignores SIGTERM, so only SIGKILL stops it once the budget is
	// used up. TerminateGracefully still stops it but must not call that graceful.
	ready := filepath.Join(t.TempDir(), "ready")
	p := startShell(t, "trap '' TERM; touch '"+ready+"'; while :; do sleep 0.1; done")
	// SIGTERM sent before the trap is installed would end the shell normally.
	require.Eventually(t, func() bool { _, err := os.Stat(ready); return err == nil },
		5*time.Second, 10*time.Millisecond)
	assert.False(t, p.TerminateGracefully(t.Logf, 500*time.Millisecond))
}

func TestTerminateGracefullyWithoutAProcess(t *testing.T) {
	assert.True(t, (&ProcessInstance{Name: "idle"}).TerminateGracefully(t.Logf, time.Second))
}
