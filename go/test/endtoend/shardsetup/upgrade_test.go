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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/endtoend/clustersetup"
)

func newFakePod(name string) *MultipoolerInstance {
	return &MultipoolerInstance{
		Name:        name,
		Pgctld:      &clustersetup.ProcessInstance{Binary: "pgctld"},
		Multipooler: &clustersetup.ProcessInstance{Binary: "multipooler"},
	}
}

func newFakeShard() *ShardSetup {
	return &ShardSetup{Multipoolers: map[string]*MultipoolerInstance{
		"pooler-1": newFakePod("pooler-1"),
		"pooler-2": newFakePod("pooler-2"),
	}}
}

func TestPrepareUpgrade(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"pgctld", "multipooler"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o755))
	}

	t.Run("without the environment variable nothing changes", func(t *testing.T) {
		t.Setenv(BaselineBinDirEnv, "")
		s := newFakeShard()
		s.prepareUpgrade(t, true)
		assert.False(t, s.upgradePending)
		for _, inst := range s.Multipoolers {
			assert.False(t, isBaselinePooler(inst.Multipooler))
			assert.Empty(t, inst.Pgctld.BinaryPath)
		}
	})

	t.Run("an ineligible shard is left alone", func(t *testing.T) {
		t.Setenv(BaselineBinDirEnv, dir)
		s := newFakeShard()
		s.prepareUpgrade(t, false)
		assert.False(t, s.upgradePending)
		for _, inst := range s.Multipoolers {
			assert.False(t, inst.Multipooler.Baseline)
		}
	})

	t.Run("an eligible shard switches every pod to the baseline", func(t *testing.T) {
		t.Setenv(BaselineBinDirEnv, dir)
		s := newFakeShard()
		s.prepareUpgrade(t, true)
		assert.True(t, s.upgradePending)
		for _, inst := range s.Multipoolers {
			assert.True(t, inst.Pgctld.Baseline)
			assert.True(t, isBaselinePooler(inst.Multipooler))
			assert.Equal(t, filepath.Join(dir, "pgctld"), inst.Pgctld.BinaryPath)
			assert.Equal(t, filepath.Join(dir, "multipooler"), inst.Multipooler.BinaryPath)
		}
	})
}

func TestCheckBaselineBinDir(t *testing.T) {
	assert.NoError(t, checkBaselineBinDir(t.TempDir()))
	for _, dir := range []string{".", "baseline-bin", "./baseline-bin", "../bin"} {
		err := checkBaselineBinDir(dir)
		require.Error(t, err, dir)
		assert.Contains(t, err.Error(), BaselineBinDirEnv)
		assert.Contains(t, err.Error(), "absolute")
	}
}

func TestClearBaseline(t *testing.T) {
	p := &clustersetup.ProcessInstance{Binary: "multipooler"}
	setBaseline(p, "/opt/old/multipooler")
	assert.True(t, p.Baseline)
	assert.Equal(t, "/opt/old/multipooler", p.BinaryPath)

	clearBaseline(p)
	assert.False(t, p.Baseline)
	assert.Empty(t, p.BinaryPath)
	assert.Equal(t, "multipooler", p.Binary)
}

func TestFinishUpgradeOutsideUpgradeMode(t *testing.T) {
	s := newFakeShard()
	assert.Equal(t, "pooler-1", s.finishUpgrade(t.Context(), t, "multiorch", "pooler-1"))
}
