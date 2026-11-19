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
	"errors"
	"fmt"

	commonbackup "github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

// RepositoryInfo is what one `pgbackrest info` reports about the stanza.
type RepositoryInfo struct {
	// Backups are this shard's backups; those annotated for another shard are left out.
	Backups []*multipoolermanagerdata.BackupMetadata
	// TotalBackups counts every backup under the stanza, whichever shard made
	// it. Repositories from before shard-scoped paths can hold several shards' backups.
	TotalBackups int
	// StanzaExists is false only when pgbackrest reports the stanza never existed.
	StanzaExists bool
}

// RepositoryInfo runs `pgbackrest info` once, uncached. Callers reset the
// stanza on an empty answer, so unlike ListBackups any failed run is an error.
func (e *Engine) RepositoryInfo(ctx context.Context) (RepositoryInfo, error) {
	if _, err := e.requireBackupConfig(); err != nil {
		return RepositoryInfo{}, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "backup config not loaded from topology")
	}

	output, err := e.runInfoCmd(ctx)
	if err != nil {
		return RepositoryInfo{}, mterrors.New(mtrpcpb.Code_INTERNAL,
			fmt.Sprintf("pgbackrest info failed: %v\nOutput: %s", err, output))
	}

	infoData, err := commonbackup.DecodeInfo(output)
	if err != nil {
		return RepositoryInfo{}, err
	}
	if err := commonbackup.RepoStatusError(infoData); err != nil {
		return RepositoryInfo{}, err
	}
	if err := commonbackup.RequireKnownBackupInventory(infoData); err != nil {
		return RepositoryInfo{}, err
	}

	info := RepositoryInfo{
		Backups:      e.parseBackups(ctx, infoData),
		StanzaExists: commonbackup.StanzaExists(infoData),
	}
	if len(infoData) > 0 {
		info.TotalBackups = len(infoData[0].Backup)
	}
	return info, nil
}

// VerifyFirstBackup rereads the real repository after the backup and verify
// commands. A successful exit or a backup from another initdb is not proof.
func (e *Engine) VerifyFirstBackup(ctx context.Context, label string, systemID uint64) error {
	return e.verifyFirstBackup(ctx, label, "", systemID)
}

// VerifyBootstrapJob checks the attempt annotation written before the backup.
// Unlike its label, the manager knows this identifier before dispatch.
func (e *Engine) VerifyBootstrapJob(ctx context.Context, label, jobID string, systemID uint64) error {
	if jobID == "" {
		return errors.New("missing bootstrap job identifier")
	}
	return e.verifyFirstBackup(ctx, label, jobID, systemID)
}

func (e *Engine) verifyFirstBackup(ctx context.Context, label, jobID string, systemID uint64) error {
	output, err := e.runInfoCmd(ctx)
	if err != nil {
		return err
	}
	stanzas, err := commonbackup.DecodeInfo(output)
	if err != nil {
		return err
	}
	if err := commonbackup.RepoStatusError(stanzas); err != nil {
		return err
	}
	for _, st := range stanzas {
		if st.Name != stanzaName || (label == "" && jobID == "") || systemID == 0 {
			continue
		}
		for _, b := range st.Backup {
			if b.Label == "" || (label != "" && b.Label != label) || (jobID != "" && b.Annotation["job_id"] != jobID) || b.Error || b.Timestamp.Stop <= 0 || b.Database.ID <= 0 || b.Database.RepoKey <= 0 {
				continue
			}
			for _, repo := range st.Repo {
				if repo.Key != b.Database.RepoKey || !repo.Status.CodePresent || repo.Status.Code != commonbackup.RepoStatusOK {
					continue
				}
				for _, db := range st.Database {
					if db.ID == b.Database.ID && db.RepoKey == repo.Key && db.SystemID == systemID {
						return nil
					}
				}
			}
		}
	}
	return fmt.Errorf("initial backup %q is not confirmed for PostgreSQL system ID %d", label, systemID)
}
