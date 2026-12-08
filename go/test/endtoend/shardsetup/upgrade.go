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

package shardsetup

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
	"github.com/multigres/multigres/go/test/utils"
)

// BaselineBinDirEnv names an absolute directory holding the pgctld and
// multipooler binaries of an earlier build. When it is set, every initialized shard created
// by New is bootstrapped with those binaries and then upgraded in place. Each
// Postgres pod, meaning a multipooler and its pgctld, is upgraded as a unit: the
// multipooler and pgctld are gracefully stopped (which also stops Postgres, as
// in a real rolling upgrade) and restarted from the binaries under test,
// reusing the same data directory. Multiorch and multigateway always run the
// binaries under test. The tests then run against the upgraded shard, so the
// whole end-to-end suite doubles as an upgrade test.
//
// Shards created uninitialized or with a deferred multipooler start are not
// upgraded, since their tests drive the bootstrap themselves.
const BaselineBinDirEnv = "MULTIGRES_E2E_BASELINE_BINDIR"

func baselineBinDir() string {
	return os.Getenv(BaselineBinDirEnv)
}

// prepareUpgrade switches the shard to baseline pods when upgrade mode is on
// and the shard is bootstrapped by the harness (eligible).
func (s *ShardSetup) prepareUpgrade(t *testing.T, eligible bool) {
	if baselineBinDir() == "" || !eligible {
		return
	}
	s.upgradePending = true
	s.useBaselinePods(t)
}

// finishUpgrade runs after multiorch has bootstrapped the shard on baseline
// pods. It replaces them with the binaries under test while multiorch is still
// running, as an orchestrated rollout would, waits for the shard to settle
// again, and returns the primary. Outside upgrade mode it returns primaryName
// unchanged. The shard counts as settled only once multiorch reports no
// remaining problems, so a standby is replicating and eligible when the tests
// start.
func (s *ShardSetup) finishUpgrade(ctx context.Context, t *testing.T, orchName, primaryName string) string {
	if !s.upgradePending {
		return primaryName
	}
	s.PrimaryName = primaryName
	s.upgradePods(t)
	primaryName, err := waitForShardBootstrap(ctx, t, s)
	if err != nil {
		s.DumpServiceLogs()
		t.Fatalf("shard did not settle after upgrading the pods: %v", err)
	}
	s.PrimaryName = primaryName
	s.RequireRecovery(t, orchName, RecoveryScenarioInitialSettle)
	s.upgradePending = false
	return primaryName
}

// isBaselinePooler reports whether mp runs the baseline binary. Such a
// multipooler may only report Postgres ready once multiorch has bootstrapped
// the shard, so callers must not wait for it before the bootstrap.
func isBaselinePooler(mp *clustersetup.ProcessInstance) bool {
	return mp.Baseline
}

// useBaselinePods points every pgctld and multipooler at the baseline binaries.
func (s *ShardSetup) useBaselinePods(t *testing.T) {
	t.Helper()
	pgctldBin := baselineBinary(t, "pgctld")
	multipoolerBin := baselineBinary(t, "multipooler")
	for _, inst := range s.Multipoolers {
		setBaseline(inst.Pgctld, pgctldBin)
		setBaseline(inst.Multipooler, multipoolerBin)
		inst.Multipooler.PgBackRestCertPaths = s.PgBackRestCertPaths
		inst.Multipooler.PgBackRestPort = inst.Pgctld.PgBackRestPort
	}
	t.Logf("upgrade mode: bootstrapping with baseline pgctld %s and multipooler %s", pgctldBin, multipoolerBin)
}

// checkBaselineBinDir rejects a relative directory. A relative one such as "."
// would reduce the binary path to a bare name that process launch looks up on
// PATH, silently running the build under test, and under `go test` it would be
// resolved against the package directory, not where the variable was set.
func checkBaselineBinDir(dir string) error {
	if !filepath.IsAbs(dir) {
		return fmt.Errorf("%s must be an absolute path, got %q", BaselineBinDirEnv, dir)
	}
	return nil
}

// baselineBinary returns the path of the baseline binary name.
func baselineBinary(t *testing.T, name string) string {
	t.Helper()
	dir := baselineBinDir()
	if err := checkBaselineBinDir(dir); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, name)
	if _, err := os.Stat(bin); err != nil {
		t.Fatalf("%s: baseline %s not found: %v", BaselineBinDirEnv, name, err)
	}
	return bin
}

func setBaseline(p *clustersetup.ProcessInstance, bin string) {
	p.BinaryPath = bin
	p.Baseline = true
}

func clearBaseline(p *clustersetup.ProcessInstance) {
	p.BinaryPath = ""
	p.Baseline = false
}

// upgradePods restarts every Postgres pod (its multipooler and pgctld) from the
// binaries under test, standbys first and the primary last. Within a pod the
// multipooler stops first and pgctld last, and they start in the reverse order.
func (s *ShardSetup) upgradePods(t *testing.T) {
	t.Helper()
	order := s.GetStandbys()
	order = append(order, s.GetPrimary(t))

	for i, inst := range order {
		t.Logf("upgrade mode: restarting pod %s on the binaries under test", inst.Name)
		s.terminateInGracePeriod(t, inst.Name, inst.Multipooler)
		s.terminateInGracePeriod(t, inst.Name, inst.Pgctld)
		for _, p := range []*clustersetup.ProcessInstance{inst.Multipooler, inst.Pgctld} {
			if p.IsRunningOrZombie() {
				s.DumpServiceLogs()
				t.Fatalf("upgrade mode: baseline %s of pod %s did not stop; cannot start its replacement", p.Binary, inst.Name)
			}
		}
		clustersetup.WaitForPortFree(t, inst.Pgctld.PgPort, 60*time.Second)
		clearBaseline(inst.Pgctld)
		clearBaseline(inst.Multipooler)

		if err := inst.Pgctld.Start(s.runningCtx, t); err != nil {
			s.DumpServiceLogs()
			t.Fatalf("upgrade mode: failed to start upgraded pgctld %s: %v", inst.Name, err)
		}
		if err := inst.Multipooler.Start(s.runningCtx, t); err != nil {
			s.DumpServiceLogs()
			t.Fatalf("upgrade mode: failed to start upgraded multipooler %s: %v", inst.Name, err)
		}
		start := time.Now()
		WaitForManagerReady(t, inst.Multipooler)
		t.Logf("upgrade mode: pod %s ready after %s", inst.Name, time.Since(start).Round(time.Millisecond))

		// Accepting connections does not mean a standby streams and counts in
		// the durability cohort again. Wait for that before taking down the next
		// pod, so a rollout never drops the shard below quorum. The last pod is
		// covered by the settle wait in finishUpgrade.
		if i < len(order)-1 {
			if _, err := waitForShardBootstrap(s.runningCtx, t, s); err != nil {
				s.DumpServiceLogs()
				t.Fatalf("upgrade mode: shard did not settle after upgrading pod %s: %v", inst.Name, err)
			}
		}
	}
}

// upgradeStopGracePeriod is how long a baseline pooler or pgctld gets to exit on
// its own, including its Postgres fast stop, before the upgrade fails. Raise it
// if a pod that is only slow to stop makes the upgrade fail.
const upgradeStopGracePeriod = 60 * time.Second

// terminateInGracePeriod stops p and fails the test unless it exited on its own
// within upgradeStopGracePeriod. A process that had to be killed skips its
// shutdown hooks, such as announcing that it is no longer eligible, so the
// restart would not resemble a real rolling upgrade and must not count as one.
func (s *ShardSetup) terminateInGracePeriod(t *testing.T, pod string, p *clustersetup.ProcessInstance) {
	t.Helper()
	grace := utils.ScaleTimeout(upgradeStopGracePeriod)
	if !p.TerminateGracefully(t.Logf, grace) {
		s.DumpServiceLogs()
		t.Fatalf("upgrade mode: baseline %s of pod %s did not exit within %s and was killed; "+
			"if it is only slow to stop, raise upgradeStopGracePeriod", p.Binary, pod, grace)
	}
}
