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

package manager

import (
	"context"
	"path/filepath"

	commonbackup "github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/sandbox"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/backup"
)

// DefaultDataVolumeRoot is the mount root of the pooler data volume in a pod.
const DefaultDataVolumeRoot = "/var/lib/pooler"

func (pm *MultipoolerManager) dataVolumeAnchor() sandbox.AnchorMode {
	if pm.config == nil {
		return sandbox.AnchorMount
	}
	return pm.config.DataVolumeAnchor
}

// dataVolumeRoot is the mount root that postgresql.auto.conf is reached
// through: the volume is shared with the sidecar.
func (pm *MultipoolerManager) dataVolumeRoot() string {
	if pm.config != nil && pm.config.DataVolumeRoot != "" {
		return pm.config.DataVolumeRoot
	}
	return DefaultDataVolumeRoot
}

// backupEngineSettings builds the engine settings.
func (pm *MultipoolerManager) backupEngineSettings() backup.Settings {
	return backup.Settings{
		PgDataDir:      postgresDataDir(),
		DataVolumeRoot: pm.dataVolumeRoot(),
		// A static leader is its shard's only pooler, so its action lock
		// already excludes every other backup.
		NoBackupLease:    pm.config.StaticLeader,
		DataVolumeAnchor: pm.dataVolumeAnchor(),
		ArchiveCommand: func() string {
			return commonbackup.ArchiveWALCommand
		},
		RestoreCommand: func(string) string {
			return commonbackup.RestoreWALCommand
		},
	}
}

// convertStoppedWALCommands rewrites only recognised local commands. The
// caller holds the shard action lock; postmaster.pid is checked again before
// the anchored write, and pgctld independently checks the effective GUCs.
func (pm *MultipoolerManager) convertStoppedWALCommands(ctx context.Context) error {
	data, dir := postgresDataDir(), pm.record.PoolerDir()
	if !filepath.IsAbs(data) || !filepath.IsAbs(dir) {
		return nil
	}
	root, rel, err := backup.OpenAutoConf(data, pm.dataVolumeRoot(), pm.dataVolumeAnchor())
	if err != nil {
		return err
	}
	defer root.Close()
	return commonbackup.ConvertStoppedWALCommands(ctx, root, rel, dir)
}
