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

package backupfaults

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/provisioner/local"
	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
)

func TestSidecar_KilledMidRestoreRecovers(t *testing.T) {
	if os.Getenv("TEST_PGBACKREST_PID_NAMESPACE") != "1" {
		t.Skip("run the PID-namespace gate in an isolated Linux container with CAP_SYS_ADMIN for PID and proc mount setup")
	}
	unshare, err := exec.LookPath("unshare")
	require.NoError(t, err)
	testRestoreRestart(t, "pid-namespace", &restoreCrashTest{
		configure: func(pg *clustersetup.ProcessInstance) {
			pg.ConfigureSidecarCommand = func(cmd *exec.Cmd) {
				cmd.Args = append([]string{unshare, "--mount", "--pid", "--fork", "--mount-proc", "--kill-child=SIGTERM", "--", cmd.Path}, cmd.Args[1:]...)
				cmd.Path = unshare
				cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			}
		},
		whileHeld: func(t *testing.T, pg *clustersetup.ProcessInstance, probe string) {
			t.Helper()
			launcher := pg.PgBackRestdProcess()
			require.NotNil(t, launcher)
			kids := childPIDs(strconv.Itoa(launcher.Pid))
			require.Len(t, kids, 1, "unshare must be waiting on the sidecar's namespace PID 1")
			pid, err := strconv.Atoi(kids[0])
			require.NoError(t, err)
			sidecar, err := os.FindProcess(pid)
			require.NoError(t, err)
			defer func() {
				if err := sidecar.Release(); err != nil {
					t.Errorf("release the sidecar process handle: %v", err)
				}
			}()
			proc := filepath.Join("/proc", kids[0])
			status, err := os.ReadFile(filepath.Join(proc, "status"))
			require.NoError(t, err)
			require.Regexp(t, `(?m)^NSpid:\s+\d+\s+1$`, string(status), "sidecar must be PID 1 inside the new namespace")
			state := local.NewPgBackRestdPaths(pg.PoolerDir).StateDir
			require.FileExists(t, filepath.Join(state, "lock", "multigres.stop"))
			var restoreWorker string
			require.Eventually(t, func() bool {
				for _, service := range childPIDs(kids[0]) {
					for _, worker := range childPIDs(service) {
						child := filepath.Join("/proc", worker)
						args, _ := os.ReadFile(filepath.Join(child, "cmdline"))
						if strings.Contains(string(args), "\x00restore\x00") && strings.Contains(string(args), state) {
							restoreWorker = child
							return true
						}
					}
				}
				return false
			}, 5*time.Second, 50*time.Millisecond, "a live pgBackRest restore descendant must own the gated restore")
			require.NoError(t, sidecar.Kill(), "send SIGKILL to PID 1 only") //nolint:gocritic // The test exercises abrupt PID namespace teardown without graceful shutdown.
			require.Eventually(t, func() bool {
				_, err1 := os.Stat(proc)
				_, err2 := os.Stat(restoreWorker)
				return os.IsNotExist(err1) && os.IsNotExist(err2)
			}, 10*time.Second, 20*time.Millisecond, "namespace teardown must reap the real writer before restart")
			require.NoError(t, pg.StopPgBackRestd()) // Unregister the exited child from the fixture.
			require.FileExists(t, probe, "the partial PGDATA must remain while the sidecar is gone")
			require.FileExists(t, filepath.Join(state, "lock", "multigres.stop"), "replacement must recover a retained stop file")
			t.Logf("SIGKILL of namespace PID 1 reaped real restore worker %s with PGDATA/state retained", restoreWorker)
		},
	})
}

func childPIDs(pid string) []string {
	tasks, _ := filepath.Glob(filepath.Join("/proc", pid, "task", "*", "children"))
	var children []string
	for _, task := range tasks {
		kids, _ := os.ReadFile(task)
		children = append(children, strings.Fields(string(kids))...)
	}
	return children
}
