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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/parser/ast"
	metadata "github.com/multigres/multigres/go/pb/clustermetadata"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	pgctldpb "github.com/multigres/multigres/go/pb/pgctldservice"
	"github.com/multigres/multigres/go/tools/fileutil"
	"github.com/multigres/multigres/go/tools/pgutil"
)

var errWALSegmentSizeUnreadable = errors.New("could not read WAL segment size from pg_control")

// sidecarUnavailableError distinguishes a failed readiness gate from failed PostgreSQL recovery.
type sidecarUnavailableError struct{ cause error }

func (e *sidecarUnavailableError) Error() string { return e.cause.Error() }
func (e *sidecarUnavailableError) Unwrap() error { return e.cause }

func (pm *MultipoolerManager) ensureSidecar(ctx context.Context) (*pb.StatusResponse, error) {
	status, err := pm.configureSidecar(ctx)
	if err != nil {
		return nil, &sidecarUnavailableError{cause: err}
	}
	return status, nil
}

func (pm *MultipoolerManager) configureSidecar(ctx context.Context) (*pb.StatusResponse, error) {
	if pm.sidecar == nil {
		return nil, errors.New("pgbackrestd control client is not configured")
	}
	ctx, cancel := context.WithTimeout(ctx, sidecarDrainTimeout)
	defer cancel()
	pm.mu.Lock()
	fingerprint, encrypted := pm.backupFingerprint, pm.backupEncrypted
	pm.mu.Unlock()
	if fingerprint == "" || pm.pgctldClient == nil {
		return nil, errors.New("cannot configure sidecar before shard and pgctld are available")
	}
	status, err := pm.sidecar.status(ctx)
	if err != nil {
		return nil, err
	}
	pg, err := pm.pgctldClient.Status(ctx, &pgctldpb.StatusRequest{})
	if err != nil {
		return nil, err
	}
	if pg.ObservedWalSegmentSizeBytes != nil && pg.GetObservedWalSegmentSizeBytes() == 0 {
		return nil, errWALSegmentSizeUnreadable
	}
	size := uint64(status.GetWalSegmentSizeBytes())
	if size < 1<<20 || size > 1<<30 || (size&(size-1)) != 0 {
		return nil, errors.New("pgbackrestd did not provide a valid trusted WAL segment size")
	}
	if pg.ObservedWalSegmentSizeBytes != nil && pg.GetObservedWalSegmentSizeBytes() != size {
		return nil, fmt.Errorf("WAL segment size mismatch: pg_control reports %d bytes, pgbackrestd expects %d", pg.GetObservedWalSegmentSizeBytes(), size)
	}
	if err := pm.sidecar.configure(ctx, status, fingerprint, encrypted); err != nil {
		return nil, err
	}
	return status, nil
}

func (pm *MultipoolerManager) prepareSidecarStart(ctx context.Context) error {
	if pm.sidecar == nil {
		return nil
	}
	if err := pm.requireNoRestore(); err != nil {
		return err
	}
	_, err := pm.ensureSidecar(ctx)
	return err
}

func (pm *MultipoolerManager) writeReplicationPassfile() (string, error) {
	user, password := constants.DefaultPostgresUser, os.Getenv(constants.PgPasswordEnvVar)
	if pm.connPoolMgr != nil {
		user = pm.connPoolMgr.PgUser()
		var ok bool
		password, ok = pm.connPoolMgr.PgPassword()
		if !ok {
			return "", errors.New("replication password not resolved")
		}
	}
	if strings.ContainsAny(user+password, "\r\n") {
		return "", errors.New("replication credential cannot be stored in a passfile")
	}
	escape := strings.NewReplacer(`\`, `\\`, `:`, `\:`)
	escapedUser := escape.Replace(user)
	if user == "*" {
		escapedUser = `\*` // A literal role name, not a user wildcard.
	}
	// WAL streaming looks up "replication", but slot sync looks up the dbname
	// in primary_conninfo. The passfile is written before a restore can supply
	// retained conninfo, so match any database for this replication role only.
	path := filepath.Join(pm.record.PoolerDir(), "replication.pgpass")
	return path, fileutil.AtomicWriteFile(path, fmt.Appendf(nil, "*:*:*:%s:%s\n", escapedUser, escape.Replace(password)), 0o600)
}

func (pm *MultipoolerManager) rewriteReplicationPassfile() error {
	passfile := pm.pgpassFilePath()
	info, err := os.Stat(passfile)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		return errors.New("replication passfile must be a regular 0600 file")
	}
	f, err := os.Open(passfile)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	path := filepath.Join(postgresDataDir(), "postgresql.auto.conf")
	data, err := readWALInventory(path)
	if err != nil {
		return err
	}
	var updated strings.Builder
	for line := range strings.SplitAfterSeq(string(data), "\n") {
		name, value := splitAutoConfSetting(line)
		if strings.EqualFold(name, "primary_conninfo") && value != "''" {
			if len(value) < 2 || value[0] != '\'' || value[len(value)-1] != '\'' {
				return errors.New("invalid primary_conninfo setting")
			}
			value = strings.ReplaceAll(strings.ReplaceAll(value[1:len(value)-1], "''", "'"), `\\`, `\`)
			kv := pgutil.ParseConnInfo(value)
			if len(kv) == 0 {
				return errors.New("invalid primary_conninfo")
			}
			if kv["passfile"] != passfile {
				kv["passfile"] = passfile
				v, err := ast.QuoteConfValue(pgutil.ConnInfoString(kv))
				if err != nil {
					return err
				}
				fmt.Fprintf(&updated, "primary_conninfo = %s\n", v)
				continue
			}
		}
		updated.WriteString(line)
	}
	if updated.String() == string(data) {
		return nil
	}
	return fileutil.AtomicReplaceFile(path, []byte(updated.String()))
}

func (pm *MultipoolerManager) checkBootstrapEncryption(ctx context.Context, location *metadata.BackupLocation) error {
	status, err := pm.ensureSidecar(ctx)
	if err != nil {
		return err
	}
	if location.GetRequireInitialRepoEncryption() && !status.GetCipherKeyPresent() {
		return errors.New("backup encryption is required but pgbackrestd has no usable cipher key")
	}
	return nil
}
