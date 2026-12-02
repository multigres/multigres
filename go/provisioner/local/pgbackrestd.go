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

package local

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/tools/executil"
	"github.com/multigres/multigres/go/tools/fileutil"
)

// PgBackRestdPaths keeps private state and the two sockets outside PGDATA.
type PgBackRestdPaths struct {
	Dir, StateDir, WALSocket, ControlSocket, PasswordFile, S3KeyDir string
}

func NewPgBackRestdPaths(poolerDir string) PgBackRestdPaths {
	dir := filepath.Join(filepath.Dir(poolerDir), "br-"+filepath.Base(poolerDir))
	return PgBackRestdPaths{
		Dir: dir, StateDir: filepath.Join(dir, "state"),
		WALSocket: filepath.Join(dir, "w", "wal.sock"), ControlSocket: filepath.Join(dir, "c", "control.sock"),
		PasswordFile: filepath.Join(dir, "pg-password"), S3KeyDir: filepath.Join(dir, "s3-keys"),
	}
}

func (p PgBackRestdPaths) Prepare(password string) error {
	for _, socket := range []string{p.WALSocket, p.ControlSocket} {
		if len(socket) >= 104 {
			return fmt.Errorf("pgbackrestd socket path too long: %q", socket)
		}
		if err := os.MkdirAll(filepath.Dir(socket), 0o700); err != nil {
			return err
		}
	}
	return fileutil.AtomicWriteFile(p.PasswordFile, []byte(password), 0o600)
}

// WriteS3Keys installs the sidecar's file-based credentials for subsequent commands.
func (p PgBackRestdPaths) WriteS3Keys(key, secret, token string) error {
	if key == "" || secret == "" {
		return errors.New("AWS access key and secret are required for local S3 backups")
	}
	if err := os.MkdirAll(p.S3KeyDir, 0o700); err != nil {
		return err
	}
	for _, entry := range [][2]string{{"AWS_ACCESS_KEY_ID", key}, {"AWS_SECRET_ACCESS_KEY", secret}, {"AWS_SESSION_TOKEN", token}} {
		path := filepath.Join(p.S3KeyDir, entry[0])
		if entry[1] == "" {
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) { //nolint:gosec // G703: fixed filename under the pooler state directory.
				return err
			}
		} else if err := fileutil.AtomicWriteFile(path, []byte(entry[1]), 0o600); err != nil {
			return err
		}
	}
	return nil
}

type PgBackRestdConfig struct {
	PoolerDir, PgUser, TableGroup, Shard, TLSCertDir, CipherKeyFile string
	PgPort, ServerPort                                              int
	TableGroupID                                                    int64
	WALSegmentBytes                                                 uint32
	Location                                                        *clustermetadata.BackupLocation
	PeerPGDataByPort                                                map[int]string
}

// BuildArgs uses the same pgBackRest installation the local environment selects.
func (c PgBackRestdConfig) BuildArgs() ([]string, error) {
	bin, err := exec.LookPath("pgbackrest")
	if err != nil {
		return nil, err
	}
	bin, err = filepath.Abs(bin)
	if err != nil {
		return nil, err
	}
	p := NewPgBackRestdPaths(c.PoolerDir)
	args := []string{
		"serve", "--pgbackrest-binary", bin,
		"--wal-socket", p.WALSocket, "--control-socket", p.ControlSocket, "--state-dir", p.StateDir,
		"--data-volume", c.PoolerDir, "--pgdata", filepath.Join(c.PoolerDir, "pg_data"),
		"--pg-user", c.PgUser, "--pg-port", strconv.Itoa(c.PgPort), "--pg-password-file", p.PasswordFile,
		"--pg-socket-dir", constants.PostgresSocketDir(c.PoolerDir),
		"--wal-segment-size-bytes", strconv.FormatUint(uint64(c.WALSegmentBytes), 10),
		"--table-group", c.TableGroup, "--tablegroup-id", strconv.FormatInt(c.TableGroupID, 10), "--shard", c.Shard,
		"--tls-cert-dir", c.TLSCertDir, "--server-port", strconv.Itoa(c.ServerPort),
	}
	if c.CipherKeyFile != "" {
		args = append(args, "--cipher-key-file", c.CipherKeyFile)
	}
	for _, port := range slices.Sorted(maps.Keys(c.PeerPGDataByPort)) {
		path := c.PeerPGDataByPort[port]
		if strings.ContainsAny(path, ",\"\n\r") {
			return nil, fmt.Errorf("invalid peer PGDATA path for TLS port %d", port)
		}
		args = append(args, "--peer-pgdata-by-port", strconv.Itoa(port)+"="+path)
	}
	switch {
	case c.Location.GetFilesystem() != nil:
		args = append(args, "--location-type", "filesystem", "--fs-repo-path", c.Location.GetFilesystem().GetPath())
	case c.Location.GetS3() != nil:
		s3 := c.Location.GetS3()
		args = append(args, "--location-type", "s3", "--s3-bucket", s3.GetBucket(), "--s3-region", s3.GetRegion(),
			"--s3-endpoint", s3.GetEndpoint(), "--s3-key-prefix", s3.GetKeyPrefix(),
			"--s3-cred-source", "static", "--s3-static-key-dir", p.S3KeyDir, "--s3-ca-file", s3.GetCaFile())
		if s3.GetSkipTlsVerify() {
			args = append(args, "--s3-skip-tls-verify")
		}
	default:
		return nil, errors.New("pgbackrestd requires a filesystem or S3 backup location")
	}
	return args, nil
}

// InitdbWALSegmentBytes interprets the same extra arguments as pgctld.
// With no explicit size, initdb selects 16 MiB.
func InitdbWALSegmentBytes(extraArgs string) (uint32, error) {
	args := strings.Fields(extraArgs)
	mb := uint64(16)
	for i := 0; i < len(args); i++ {
		value, found := strings.CutPrefix(args[i], "--wal-segsize=")
		if args[i] == "--wal-segsize" && i+1 < len(args) {
			i++
			value, found = args[i], true
		}
		if args[i] == "--wal-segsize" || found {
			n, err := strconv.ParseUint(value, 10, 32)
			if err != nil || n < 1 || n > 1024 || n&(n-1) != 0 {
				return 0, errors.New("initdb --wal-segsize must be a power of two between 1 and 1024 MiB")
			}
			mb = n
		}
	}
	return uint32(mb << 20), nil
}

// WaitForPgBackRestd waits for the control socket, not for repository or PostgreSQL health.
func WaitForPgBackRestd(ctx context.Context, socket string, exited <-chan struct{}) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		if conn, err := (&net.Dialer{Timeout: 100 * time.Millisecond}).DialContext(ctx, "unix", socket); err == nil {
			return conn.Close()
		}
		select {
		case <-exited:
			return errors.New("pgbackrestd exited before opening its control socket")
		case <-ctx.Done():
			return fmt.Errorf("wait for pgbackrestd control socket: %w", ctx.Err())
		case <-tick.C:
		}
	}
}

func (p *localProvisioner) startPgBackRestd(ctx context.Context, poolerDir, database, tableGroup, shard, pgUser, password string, pgPort, tlsPort int) (int, error) {
	location, err := p.buildBackupLocation()
	if err != nil {
		return 0, err
	}
	paths := NewPgBackRestdPaths(poolerDir)
	if err := paths.Prepare(password); err != nil {
		return 0, err
	}
	// An existing credential directory may hold keys newer than this process's environment.
	if location.GetS3() != nil {
		if _, err := os.Stat(paths.S3KeyDir); errors.Is(err, os.ErrNotExist) {
			key, secret := os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY")
			if key != "" && secret != "" {
				if err := paths.WriteS3Keys(key, secret, os.Getenv("AWS_SESSION_TOKEN")); err != nil {
					return 0, err
				}
			}
		}
	}
	size, err := InitdbWALSegmentBytes(os.Getenv(constants.PgInitdbArgsEnvVar))
	if err != nil {
		return 0, err
	}
	peers := make(map[int]string, len(p.config.Cells))
	for _, cell := range p.config.Cells {
		if port := cell.Pgctld.PgBackRestPort; port > 0 && cell.Pgctld.PoolerDir != "" {
			peers[port] = filepath.Join(cell.Pgctld.PoolerDir, "pg_data")
		}
	}
	cfg := PgBackRestdConfig{
		PoolerDir: poolerDir, PgUser: pgUser, TableGroup: tableGroup, Shard: shard,
		TLSCertDir: p.certDir(), CipherKeyFile: p.cipherKeyFilePath, PgPort: pgPort, ServerPort: tlsPort,
		WALSegmentBytes: size, Location: location, PeerPGDataByPort: peers,
	}
	args, err := cfg.BuildArgs()
	if err != nil {
		return 0, err
	}
	logPath, err := p.createLogFile("pgbackrestd", filepath.Base(poolerDir), database)
	if err != nil {
		return 0, err
	}
	bin, err := p.findBinary("pgbackrestd", nil)
	if err != nil {
		return 0, err
	}
	cmd := executil.Command(context.WithoutCancel(ctx), bin, append(args, "--log-output", logPath)...)
	cmd.SetEnv(withoutLocalS3Keys(os.Environ()))
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	pid := cmd.Process.Pid
	if err := WaitForPgBackRestd(ctx, paths.ControlSocket, exited); err != nil {
		return 0, errors.Join(err, stopPgBackRestd(ctx, pid))
	}
	return pid, nil
}

// SIGKILL can leave a restore child running. Stop the cluster to recover
// locally; do not replace a sidecar mid-restore by hard-killing it.
func stopPgBackRestd(ctx context.Context, pid int) error {
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 35*time.Second)
	defer cancel()
	if !executil.TerminatePID(stop, pid) {
		return fmt.Errorf("pgbackrestd %d did not exit after SIGTERM", pid)
	}
	return nil
}

func withoutLocalS3Keys(env []string) []string {
	return slices.DeleteFunc(env, func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return key == "AWS_ACCESS_KEY_ID" || key == "AWS_SECRET_ACCESS_KEY" || key == "AWS_SESSION_TOKEN"
	})
}
