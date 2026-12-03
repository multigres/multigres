// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pgbackrestd

import (
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"connectrpc.com/connect"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/backup/s3endpoint"
	meta "github.com/multigres/multigres/go/pb/clustermetadata"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

const (
	Stanza                    = backup.WALStanza
	ServerPort                = 8432
	LocationS3                = backup.LocationTypeS3
	LocationFilesystem        = backup.LocationTypeFilesystem
	CredWebIdentity           = "web-identity"
	CredStatic                = "static"
	CredAuto                  = "auto"
	DefaultArchiveGetQueueMax = "256MiB"
	dirConf                   = "conf"
	dirSpool                  = "spool"
	dirLock                   = "lock"
	filePgpass                = "pgpass"
	fileClientConf            = dirConf + "/pgbackrest.conf"
	fileServerConf            = dirConf + "/pgbackrest-server.conf"
)

// Config contains only trusted launcher settings. RPCs cannot replace them.
type Config struct {
	// PgBackRestBinary is an absolute startup input for local installations.
	PgBackRestBinary                            string
	WALSocket, ControlSocket, StateDir          string
	PGData, PGSocketDir, PGUser, PGPasswordFile string
	PGPort, ServerPort                          int
	WALSegmentSizeBytes                         uint32
	// PeerPGDataByPort is a local launcher's override for peers on the same host.
	// When present, a peer port must be listed. Pods use the shared PGDATA layout.
	PeerPGDataByPort                            map[int]string
	LocationType, FSRepoPath                    string
	S3Bucket, S3Region, S3Endpoint, S3KeyPrefix string
	S3CredSource, S3StaticKeyDir                string
	S3CAFile                                    string
	S3SkipTLSVerify                             bool
	// DataVolume is the launcher-supplied root PostgreSQL can write. Required with S3CAFile.
	DataVolume                                    string
	TableGroup, Shard                             string
	TableGroupID                                  int64
	TLSCertDir, CipherKeyFile, ArchiveGetQueueMax string
}

func (c Config) serverPort() int {
	if c.ServerPort == 0 {
		return ServerPort
	}
	return c.ServerPort
}

func (c Config) stateSub(rel string) string { return filepath.Join(c.StateDir, rel) }

func (c Config) backupConfig() (*backup.Config, error) {
	loc := &meta.BackupLocation{}
	switch c.LocationType {
	case LocationS3:
		loc.Location = &meta.BackupLocation_S3{S3: &meta.S3Backup{
			Bucket: c.S3Bucket, Region: c.S3Region, Endpoint: c.S3Endpoint, KeyPrefix: c.S3KeyPrefix,
			CaFile: c.S3CAFile, SkipTlsVerify: c.S3SkipTLSVerify,
		}}
	case LocationFilesystem:
		loc.Location = &meta.BackupLocation_Filesystem{Filesystem: &meta.FilesystemBackup{Path: c.FSRepoPath}}
	default:
		return nil, errors.New("invalid backup location type")
	}
	cfg, err := backup.NewConfig(loc)
	if err != nil {
		return nil, err
	}
	return cfg.ForShard(c.TableGroup, c.TableGroupID, c.Shard)
}

func cleanAbsolute(v string) bool {
	return filepath.IsAbs(v) && filepath.Clean(v) == v && !strings.ContainsFunc(v, unicode.IsControl)
}

func pathWithin(parent, target string) bool {
	rel, err := filepath.Rel(parent, target)
	return err == nil && filepath.IsLocal(rel)
}

func (c Config) validateS3TLS() error {
	if c.S3CAFile == "" {
		return nil
	}
	if c.S3SkipTLSVerify {
		return errors.New("--s3-ca-file and --s3-skip-tls-verify cannot be combined")
	}
	if !cleanAbsolute(c.S3CAFile) || !cleanAbsolute(c.DataVolume) {
		return errors.New("--s3-ca-file and its PostgreSQL data volume must be clean absolute paths")
	}
	if pathWithin(c.DataVolume, c.S3CAFile) {
		return errors.New("--s3-ca-file must not be on the PostgreSQL data volume")
	}
	ca, err := filepath.EvalSymlinks(c.S3CAFile)
	if err != nil {
		return errors.New("cannot resolve --s3-ca-file")
	}
	volume, err := filepath.EvalSymlinks(c.DataVolume)
	if err != nil {
		volume = c.DataVolume
	}
	if pathWithin(volume, ca) {
		return errors.New("--s3-ca-file must not resolve onto the PostgreSQL data volume")
	}
	if info, err := os.Stat(ca); err != nil || !info.Mode().IsRegular() {
		return errors.New("--s3-ca-file must be a regular file")
	}
	raw, err := os.ReadFile(ca)
	if err != nil {
		return errors.New("cannot read --s3-ca-file")
	}
	if !x509.NewCertPool().AppendCertsFromPEM(raw) {
		return errors.New("--s3-ca-file holds no PEM certificate")
	}
	return nil
}

func validWALSegmentSize(n uint32) bool {
	return n >= 1<<20 && n <= 1<<30 && n&(n-1) == 0
}

func (c Config) validateLocal() error {
	if !validWALSegmentSize(c.WALSegmentSizeBytes) {
		return errors.New("--wal-segment-size-bytes must be a power of two between 1MiB and 1GiB")
	}
	for _, p := range []struct{ flag, value string }{
		{"state-dir", c.StateDir},
		{"wal-socket", c.WALSocket},
		{"control-socket", c.ControlSocket},
		{"pgdata", c.PGData},
		{"pg-socket-dir", c.PGSocketDir},
		{"tls-cert-dir", c.TLSCertDir},
	} {
		if !cleanAbsolute(p.value) {
			return fmt.Errorf("--%s must be a clean absolute path", p.flag)
		}
	}
	wal, control := filepath.Dir(c.WALSocket), filepath.Dir(c.ControlSocket)
	if pathWithin(wal, control) || pathWithin(control, wal) {
		return errors.New("WAL and control sockets need separate directories")
	}
	if c.PGPort < 1 || c.PGPort > 65535 || c.PGUser == "" || strings.ContainsFunc(c.PGUser, unicode.IsControl) {
		return errors.New("invalid PostgreSQL port or user")
	}
	if c.serverPort() < 1 || c.serverPort() > 65535 {
		return errors.New("invalid pgBackRest TLS server port")
	}
	for port, path := range c.PeerPGDataByPort {
		if port < 1 || port > 65535 || !cleanAbsolute(path) {
			return errors.New("invalid local peer port or PGDATA")
		}
	}
	_, err := queueMaxBytes(c.ArchiveGetQueueMax)
	return err
}

func (c Config) validateS3Endpoint() error {
	if c.LocationType == LocationS3 && c.S3Endpoint != "" {
		_, err := s3endpoint.Host(c.S3Endpoint)
		return err
	}
	return nil
}

func (c Config) validateRepo() error {
	if err := c.validateS3Endpoint(); err != nil {
		return err
	}
	return c.validateRepoSettings()
}

func (c Config) validateRepoSettings() error {
	for _, p := range []string{c.CipherKeyFile, c.S3StaticKeyDir} {
		if p != "" && !cleanAbsolute(p) {
			return errors.New("cipher and static S3 credential paths must be clean absolute paths")
		}
	}
	switch c.LocationType {
	case LocationS3:
		switch c.S3CredSource {
		case CredStatic:
			if c.S3StaticKeyDir == "" {
				return errors.New("static S3 credentials need --s3-static-key-dir")
			}
		case CredAuto:
			if c.S3StaticKeyDir != "" {
				return errors.New("auto S3 credentials cannot be combined with --s3-static-key-dir")
			}
		case CredWebIdentity:
			// The token is checked when preparing a repository child.
		default:
			return errors.New("invalid S3 credential source")
		}
		for _, value := range []string{c.S3Bucket, c.S3Region, c.S3KeyPrefix} {
			if strings.ContainsFunc(value, unicode.IsControl) {
				return errors.New("invalid S3 location value")
			}
		}
	case LocationFilesystem:
		if !cleanAbsolute(c.FSRepoPath) {
			return errors.New("filesystem repository must be a clean absolute path")
		}
	}
	_, err := c.backupConfig()
	return err
}

func (c Config) repositoryEnv(command string) ([]string, error) {
	if err := c.validateRepo(); err != nil {
		return nil, err
	}
	if err := c.validateS3TLS(); err != nil {
		return nil, err
	}
	pass, err := c.loadCipherPass()
	if err != nil {
		return nil, err
	}
	return c.envFor(command, pass)
}

func (c Config) checkConfigure(req *pb.ConfigureRequest) error {
	if err := c.validateRepoSettings(); err != nil {
		return unavailable(err.Error())
	}
	cfg, err := c.backupConfig()
	if err != nil {
		return connect.NewError(connect.CodeInternal, err)
	}
	if req.GetLocationFingerprint() != cfg.LocationFingerprint().Hash() {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("backup location fingerprint mismatch"))
	}
	n := req.GetWalSegmentSizeBytes()
	if !validWALSegmentSize(n) {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("WAL segment size must be a power of two between 1MiB and 1GiB"))
	}
	if n != c.WALSegmentSizeBytes {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("WAL segment size differs from the trusted launcher value"))
	}
	return nil
}

var queueSize = regexp.MustCompile(`(?i)^([0-9]+)([kmgt]?)(?:i?b)?$`)

func queueMaxBytes(value string) (uint64, error) {
	if value == "" {
		value = DefaultArchiveGetQueueMax
	}
	m := queueSize.FindStringSubmatch(value)
	if m != nil {
		shift := uint(0)
		if m[2] != "" {
			shift = 10 * uint(1+strings.Index("kmgt", strings.ToLower(m[2])))
		}
		if n, err := strconv.ParseUint(m[1], 10, 64); err == nil && n > 0 && n <= uint64(1<<63-1)>>shift {
			return n << shift, nil
		}
	}
	return 0, errors.New("invalid archive get queue size")
}
