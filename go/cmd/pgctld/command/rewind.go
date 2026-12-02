// Copyright 2025 Supabase, Inc.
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

package command

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/multigres/multigres/go/services/pgctld"
	"github.com/multigres/multigres/go/tools/executil"
)

type PgRewindResult struct {
	// Status message
	Message string
	Output  string
}

func PgRewindWithResult(ctx context.Context, logger *slog.Logger, poolerDir, sourceServer, password string, dryRun bool, extraArgs []string) (*PgRewindResult, error) {
	result := &PgRewindResult{}
	dataDir := pgctld.PostgresDataDir()

	args := []string{
		"--source-server", sourceServer,
		"--target-pgdata", dataDir,
	}
	if dryRun {
		args = append(args, "--dry-run")
	}
	args = append(args, extraArgs...)

	logger.InfoContext(ctx, "executing pg_rewind command",
		"command", "pg_rewind",
		"args", args,
		"source_server", sourceServer,
		"target_pgdata", dataDir,
		"dry_run", dryRun)

	env, err := walChildEnv(ctx, poolerDir)
	if err != nil {
		result.Message = "Rewind failed"
		return result, fmt.Errorf("prepare WAL environment: %w", err)
	}
	cmd := executil.Command(ctx, "pg_rewind", args...).AddEnv(env...)

	// Set PGPASSWORD environment variable for pg_rewind to use
	// pg_rewind doesn't reliably use passwords from connection strings
	if password != "" {
		cmd.AddEnv("PGPASSWORD=" + password)
	}

	// Capture both Stdout and Stderr. Time the subprocess so the raw pg_rewind
	// runtime is visible in pgctld logs (the multipooler records it as the
	// multipooler.rewind.execution.duration metric); pg_rewind runtime scales with
	// retained pg_wal and can run for minutes, so it is worth surfacing.
	start := time.Now()
	output, err := cmd.CombinedOutput()
	duration := time.Since(start)
	result.Output = string(output)
	if err != nil {
		result.Message = "Rewind failed"
		logger.ErrorContext(ctx, "pg_rewind command failed",
			"error", err,
			"duration", duration.String(),
			"dry_run", dryRun,
			"output", string(output))
		return result, fmt.Errorf("pg_rewind failed: %w", err)
	}

	result.Message = "Rewind completed successfully"
	logger.InfoContext(ctx, "pg_rewind command completed successfully",
		"duration", duration.String(),
		"dry_run", dryRun,
		"output", string(output))
	return result, nil
}
