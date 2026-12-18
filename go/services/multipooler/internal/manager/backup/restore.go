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
	"fmt"

	commonbackup "github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// Restore runs pgbackrest restore to recreate PGDATA from the given backup.
// The manager orchestrates the surrounding PG lifecycle (archive config,
// starting postgres, reopening the pooler).
func (e *Engine) Restore(ctx context.Context, backupID, ticket string) error {
	defer e.listCache.Invalidate()
	restoreCtx, cancel := context.WithTimeout(ctx, commonbackup.RestoreTimeout)
	defer cancel()
	args := []string{"--type=standby"}

	if backupID != "" {
		args = append(args, "--set="+backupID)
	}

	args = append(args, "restore")

	cmd := e.command(restoreCtx, args...)
	cmd.request.RestoreId = ticket
	e.health.RestoreStarted()
	defer e.health.RestoreFinished()
	output, err := e.output(cmd)
	if err != nil {
		return mterrors.New(mtrpcpb.Code_INTERNAL,
			fmt.Sprintf("pgbackrest restore failed: %v\nOutput: %s", err, output))
	}

	return nil
}
