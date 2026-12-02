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
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/multigres/multigres/go/common/constants"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
	"github.com/multigres/multigres/go/tools/fileutil"
)

func restoreTicketValid(id string) bool {
	if len(id) != 32 || strings.ToLower(id) != id {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

func (pm *MultipoolerManager) restoreMarkerPresent() (bool, error) {
	return restoreMarkerPresent(pm.record.PoolerDir())
}

func restoreMarkerPresent(poolerDir string) (bool, error) {
	_, err := os.Lstat(filepath.Join(poolerDir, constants.RestoreSentinelFile))
	if os.IsNotExist(err) {
		return false, nil
	}
	return err == nil, err
}

// restoreSettled fences late admission and waits for the exact marked writer to
// leave before reporting whether that restore succeeded. The caller holds the
// action lock.
func (pm *MultipoolerManager) restoreSettled(ctx context.Context) (success bool, err error) {
	if pm.sidecar == nil {
		return false, errors.New("restore settlement unconfirmed: pgbackrestd is not configured")
	}
	file, err := os.Open(pm.restoreSentinel().path)
	if err != nil {
		return false, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, 34))
	if err != nil {
		return false, err
	}
	// Markers written by the previous release have no ticket. Retry the
	// restore through the guarded disposal path rather than finalize it.
	if string(data) == legacyRestoreMarker {
		return false, nil
	}
	id := strings.TrimSuffix(string(data), "\n")
	if !restoreTicketValid(id) {
		return false, errors.New("restore marker has no valid ticket")
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sidecarDrainTimeout)
	defer cancel()
	if err := pm.sidecar.abortRestore(ctx, id); err != nil {
		return false, fmt.Errorf("restore settlement unconfirmed: %w", err)
	}
	status, err := pm.sidecar.status(ctx)
	if err != nil {
		return false, fmt.Errorf("check settled restore: %w", err)
	}
	if status.GetRunningRestoreId() != "" {
		return false, errors.New("another restore is running; refusing PGDATA disposition")
	}
	// Recover the missing startup advertisement through the existing publisher.
	// This is only metadata and does not grant authority to dispose of PGDATA.
	if port := status.GetServerPort(); pm.record.Port("pgbackrest") == 0 && port > 0 && port <= 65535 {
		if err := pm.record.Mutate(ctx, func(s *MutablePoolerRecordState) { s.pgBackRestPort = int32(port) }); err != nil {
			return false, err
		}
	}
	return status.GetLastSettledRestoreId() == id && status.GetLastRestoreOutcome() == pb.RestoreOutcome_RESTORE_OUTCOME_SUCCEEDED, nil
}

// assertRestoreTarget refuses data that could belong to a retained postmaster.
// An absent target is already stopped: pgctld Stop rejects uninitialized PGDATA.
func (pm *MultipoolerManager) assertRestoreTarget(ctx context.Context, marked bool) error {
	if pm.pgctldClient == nil {
		return errors.New("pgctld is required to verify the restore target")
	}
	status, err := pm.pgctldClient.Status(ctx, &pgctldpb.StatusRequest{})
	if err != nil {
		return fmt.Errorf("check PostgreSQL before restore: %w", err)
	}
	if status.GetPid() != 0 || (status.GetStatus() != pgctldpb.ServerStatus_NOT_INITIALIZED && (!marked || status.GetStatus() != pgctldpb.ServerStatus_STOPPED)) {
		return errors.New("restore requires stopped and disposable PGDATA")
	}
	dir := postgresDataDir()
	if !filepath.IsAbs(dir) {
		return errors.New("restore requires an absolute PGDATA")
	}
	for _, name := range []string{constants.PostmasterPIDFile, "PG_VERSION"} {
		if marked && name == "PG_VERSION" {
			continue
		}
		if _, err := os.Lstat(filepath.Join(dir, name)); err == nil {
			return fmt.Errorf("cannot establish absence of %s before restore: file exists", name)
		} else if !os.IsNotExist(err) {
			return fmt.Errorf("cannot establish absence of %s before restore: %w", name, err)
		}
	}
	if !marked {
		f, err := os.Open(dir)
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		defer f.Close()
		if _, err := f.Readdirnames(1); err == nil {
			return errors.New("restore requires empty PGDATA")
		} else if err != io.EOF {
			return fmt.Errorf("check empty PGDATA before restore: %w", err)
		}
	}
	return nil
}

func (pm *MultipoolerManager) runMarkedRestore(ctx context.Context, backupID string) error {
	if err := pm.requireNoRestore(); err != nil {
		return err
	}
	if err := pm.assertRestoreTarget(ctx, false); err != nil {
		return err
	}
	status, err := pm.ensureSidecar(ctx)
	if err != nil {
		return err
	}
	id := status.GetNextRestoreId()
	if !restoreTicketValid(id) {
		return errors.New("pgbackrestd has no unused restore ticket")
	}
	if err := fileutil.AtomicWriteFile(pm.restoreSentinel().path, []byte(id+"\n"), 0o600); err != nil {
		return err
	}
	runErr := pm.backup.Restore(ctx, backupID, id)
	success, err := pm.restoreSettled(ctx)
	if err != nil {
		return errors.Join(runErr, err)
	}
	if !success {
		return errors.Join(runErr, errors.New("no successful outcome for marked restore"))
	}
	return pm.prepareRestore(ctx, true)
}

// prepareRestore retires the ticket only after one safe disposition. Success is
// finalized and retained; callers can discard failed/unknown data only after
// confirming a complete replacement backup.
func (pm *MultipoolerManager) prepareRestore(ctx context.Context, success bool) error {
	if err := pm.assertRestoreTarget(ctx, true); err != nil {
		return err
	}
	if success {
		if !pm.hasDataDirectory() {
			return errors.New("successful restore is missing PG_VERSION")
		}
		if _, err := pm.ensureSidecar(ctx); err != nil {
			return err
		}
		if err := pm.backup.FinalizeRestore(ctx); err != nil {
			return err
		}
		if err := pm.rewriteReplicationPassfile(); err != nil {
			return err
		}
	} else {
		if err := pm.removeDataDirectory(); err != nil {
			return err
		}
		if err := fsyncPath(filepath.Dir(postgresDataDir())); err != nil {
			return err
		}
	}
	return pm.restoreSentinel().remove()
}

func (pm *MultipoolerManager) requireNoRestore() error {
	present, err := pm.restoreMarkerPresent()
	if err != nil {
		return err
	}
	if present {
		return errors.New("marked restore must be settled and disposed before starting PostgreSQL")
	}
	// Retry directory sync even after a prior unlink succeeded but its sync failed.
	return fsyncPath(pm.record.PoolerDir())
}
