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

package backup

import (
	"context"
	"log/slog"
	"testing"
	"time"

	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonbackup "github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/test/utils"
)

// fakeIdentity is a test Identity for the backup engine. It exposes a fixed
// pooler ID/shard.
type fakeIdentity struct {
	id       *clustermetadatapb.ID
	shardRef *clustermetadatapb.ShardRef
}

func (f *fakeIdentity) Id() *clustermetadatapb.ID             { return f.id }
func (f *fakeIdentity) ShardRef() *clustermetadatapb.ShardRef { return f.shardRef }

// newTestEngine builds a backup engine with a fake identity, optionally
// resolving a repo config from the given backup location.
func newTestEngine(t *testing.T, poolerDir, tableGroup, shard, backupLocation string) (*Engine, *fakeIdentity) {
	t.Helper()

	database := "test-database"
	if tableGroup == "" {
		tableGroup = constants.DefaultTableGroup
	}
	if shard == "" {
		shard = constants.DefaultShard
	}

	id := &clustermetadatapb.ID{
		Component: clustermetadatapb.ID_MULTIPOOLER,
		Cell:      "zone1",
		Name:      "test-multipooler",
	}
	fid := &fakeIdentity{
		id: id,
		shardRef: &clustermetadatapb.ShardRef{
			TableGroup: tableGroup,
			Shard:      shard,
			Database:   database,
		},
	}

	var backupConfig *commonbackup.Config
	if backupLocation != "" {
		backupConfig, _ = commonbackup.NewConfig(utils.FilesystemBackupLocation(backupLocation))
	}

	logger := slog.Default()
	e := NewEngine(logger, fid, Settings{PgDataDir: poolerDir})
	if backupConfig != nil {
		e.SetBackupConfig(backupConfig)
	}
	return e, fid
}

func infoReply(json string) SidecarRunFunc {
	return func(_ context.Context, req *pb.RunRequest) ([]byte, []byte, int32, error) {
		if req.GetCommand() == pb.Command_COMMAND_INFO {
			return []byte(json), nil, 0, nil
		}
		return nil, nil, 0, nil
	}
}

func exitReply(out, diagnostic string, code int32) SidecarRunFunc {
	return func(context.Context, *pb.RunRequest) ([]byte, []byte, int32, error) {
		return []byte(out), []byte(diagnostic), code, nil
	}
}

func TestFindByJobID(t *testing.T) {
	tests := []struct {
		name          string
		jobID         string
		jsonOutput    string
		wantBackupID  string
		wantError     bool
		errorContains string
	}{
		{
			name:  "Single matching backup",
			jobID: "20250104-100000.000000_mp-zone1",
			jsonOutput: `[{
				"backup": [{
					"label": "20250104-100000F",
					"annotation": {
						"multipooler_id": "zone1-multipooler1",
						"job_id": "20250104-100000.000000_mp-zone1"
					}
				}]
			}]`,
			wantBackupID: "20250104-100000F",
			wantError:    false,
		},
		{
			name:  "Multiple backups, one match",
			jobID: "20250104-120000.000000_mp-zone1",
			jsonOutput: `[{
				"backup": [{
					"label": "20250104-100000F",
					"annotation": {
						"multipooler_id": "zone1-multipooler1",
						"job_id": "20250104-100000.000000_mp-zone1"
					}
				}, {
					"label": "20250104-120000F",
					"annotation": {
						"multipooler_id": "zone1-multipooler1",
						"job_id": "20250104-120000.000000_mp-zone1"
					}
				}]
			}]`,
			wantBackupID: "20250104-120000F",
			wantError:    false,
		},
		{
			name:  "No matching backup",
			jobID: "20250104-180000.000000_mp-zone1",
			jsonOutput: `[{
				"backup": [{
					"label": "20250104-100000F",
					"annotation": {
						"multipooler_id": "zone1-multipooler1",
						"job_id": "20250104-100000.000000_mp-zone1"
					}
				}]
			}]`,
			wantError:     true,
			errorContains: "no backup found",
		},
		{
			name:          "No backups at all",
			jobID:         "20250104-100000.000000_mp-zone1",
			jsonOutput:    `[{"backup": []}]`,
			wantError:     true,
			errorContains: "no backups found",
		},
		{
			name:  "Duplicate matching backups",
			jobID: "20250104-100000.000000_mp-zone1",
			jsonOutput: `[{
				"backup": [{
					"label": "20250104-100000F",
					"annotation": {
						"multipooler_id": "zone1-multipooler1",
						"job_id": "20250104-100000.000000_mp-zone1"
					}
				}, {
					"label": "20250104-100000F_20250104-110000I",
					"annotation": {
						"multipooler_id": "zone1-multipooler1",
						"job_id": "20250104-100000.000000_mp-zone1"
					}
				}]
			}]`,
			wantError:     true,
			errorContains: "found 2 backups",
		},
		{
			name:  "Backup without annotations",
			jobID: "20250104-100000.000000_mp-zone1",
			jsonOutput: `[{
				"backup": [{
					"label": "20250104-100000F"
				}]
			}]`,
			wantError:     true,
			errorContains: "no backup found",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			poolerDir := t.TempDir()
			e, _ := newTestEngine(t, poolerDir, "test-tg", "0", poolerDir)
			e.settings.Sidecar = infoReply(tt.jsonOutput)

			backupID, err := e.FindByJobID(context.Background(), tt.jobID)

			if tt.wantError {
				require.Error(t, err)
				if tt.errorContains != "" {
					assert.Contains(t, err.Error(), tt.errorContains)
				}
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.wantBackupID, backupID)
			}
		})
	}
}

func TestRequireBackupConfig(t *testing.T) {
	t.Run("Error when backup config is not set", func(t *testing.T) {
		e, _ := newTestEngine(t, t.TempDir(), "test-tg", "0", "") // no backup location
		cfg, err := e.requireBackupConfig()
		require.Error(t, err)
		assert.Nil(t, cfg)
		assert.Contains(t, err.Error(), "backup config not set")
	})

	t.Run("Returns config when set", func(t *testing.T) {
		e, _ := newTestEngine(t, t.TempDir(), "test-tg", "0", "/tmp/backups")
		cfg, err := e.requireBackupConfig()
		require.NoError(t, err)
		assert.NotNil(t, cfg)
	})
}

func TestEngineAccessors(t *testing.T) {
	e, _ := newTestEngine(t, t.TempDir(), "test-tg", "myshard", "/tmp/backups")
	assert.Equal(t, "myshard", e.shardID())
	assert.NotNil(t, e.Metrics())
}

func TestRepositoryRequestsBoundDeadline(t *testing.T) {
	e, _ := newTestEngine(t, t.TempDir(), "tg1", "0", "/tmp/backups")
	e.settings.Sidecar = func(ctx context.Context, req *pb.RunRequest) ([]byte, []byte, int32, error) {
		want := commonbackup.InfoTimeout
		if req.GetCommand() == pb.Command_COMMAND_STANZA_CREATE {
			want = 5 * time.Second
		}
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.Positive(t, time.Until(deadline))
		require.LessOrEqual(t, time.Until(deadline), want)
		return infoReply(`[]`)(ctx, req)
	}
	_, err := e.ListBackups(t.Context())
	require.NoError(t, err)
	require.NoError(t, e.StanzaCreate(t.Context()))
}
