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

package pgbackrestd

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	meta "github.com/multigres/multigres/go/pb/clustermetadata"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

func testConfig(t *testing.T) Config {
	return Config{
		WALSegmentSizeBytes: 16 << 20,
		WALSocket:           "/run/pgbackrest-wal/wal.sock", ControlSocket: "/run/pgbackrest-control/control.sock",
		StateDir: t.TempDir(), PGData: "/data/pg_data", PGUser: "postgres", PGPort: 5432, PGSocketDir: "/data/sockets", TLSCertDir: "/certs",
		LocationType: LocationFilesystem, FSRepoPath: "/backups", TableGroup: "app", TableGroupID: 99, Shard: "0-80",
	}
}

func TestCheckConfigure(t *testing.T) {
	cfg := testConfig(t)
	require.NoError(t, cfg.validate())
	bc, err := cfg.backupConfig()
	require.NoError(t, err)
	req := &pb.ConfigureRequest{LocationFingerprint: bc.LocationFingerprint().Hash(), WalSegmentSizeBytes: 16 << 20}
	require.NoError(t, cfg.checkConfigure(req))
	require.NoError(t, cfg.checkConfigure(req))
	other := cfg
	other.TableGroupID++
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(other.checkConfigure(req)))
	for _, size := range []uint32{0, 2, 3 << 20, 1 << 31} {
		req.WalSegmentSizeBytes = size
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(cfg.checkConfigure(req)))
	}
	req.WalSegmentSizeBytes = 1 << 30
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(cfg.checkConfigure(req)))
	cfg.WALSegmentSizeBytes = req.WalSegmentSizeBytes
	require.NoError(t, cfg.checkConfigure(req))
	req.LocationFingerprint = ""
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(cfg.checkConfigure(req)))
}

func TestConfigValidation(t *testing.T) {
	cfg := testConfig(t)
	for _, change := range []func(*Config){
		func(c *Config) { c.ControlSocket = c.WALSocket },
		func(c *Config) { c.ControlSocket = "/run/pgbackrest-wal/internal/control.sock" },
		func(c *Config) { c.PGData = "/data/new\nrepo1-path=/unexpected" },
		func(c *Config) { c.PeerPGDataByPort = map[int]string{8432: "relative"} },
		func(c *Config) { c.ArchiveGetQueueMax = "900000000000T" },
		func(c *Config) { c.ArchiveGetQueueMax = "256Mega" },
		func(c *Config) { c.Shard = "" },
		func(c *Config) { c.FSRepoPath = "/backups/../bad" },
	} {
		c := cfg
		change(&c)
		require.Error(t, c.validate())
	}
}

func testS3Config(t *testing.T) Config {
	cfg := testConfig(t)
	cfg.LocationType, cfg.S3Bucket, cfg.S3Region = LocationS3, "test", "us-east-1"
	cfg.S3CredSource = CredWebIdentity
	cfg.DataVolume = t.TempDir()
	return cfg
}

func writeTestCA(t *testing.T, path string) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		DNSNames: []string{"s3.example"},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, key.Public(), key)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	return path
}

func TestValidateS3CredentialSource(t *testing.T) {
	cfg := testS3Config(t)
	keyDir := t.TempDir()
	for _, tc := range []struct {
		name, source, keyDir, tokenFile, want string
	}{
		{name: "auto", source: CredAuto},
		{name: "auto with static key dir", source: CredAuto, keyDir: keyDir, want: "cannot be combined"},
		{name: "auto with token path", source: CredAuto, tokenFile: "/not-read/token"},
		{name: "web identity defers token validation", source: CredWebIdentity},
		{name: "web identity retains optional key dir", source: CredWebIdentity, keyDir: keyDir},
		{name: "static", source: CredStatic, keyDir: keyDir},
		{name: "static ignores token path", source: CredStatic, keyDir: keyDir, tokenFile: "/not-read/token"},
		{name: "static needs key dir", source: CredStatic, want: "need --s3-static-key-dir"},
		{name: "no implicit auto", want: "invalid S3 credential source"},
		{name: "unknown source", source: "other", want: "invalid S3 credential source"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", tc.tokenFile)
			cfg := cfg
			cfg.S3CredSource, cfg.S3StaticKeyDir = tc.source, tc.keyDir
			if tc.want != "" {
				require.ErrorContains(t, cfg.validate(), tc.want)
				return
			}
			require.NoError(t, cfg.validate())
		})
	}
}

func TestS3LocationFingerprintIgnoresCredentialSource(t *testing.T) {
	cfg := testS3Config(t)
	bc, err := cfg.backupConfig()
	require.NoError(t, err)
	req := &pb.ConfigureRequest{LocationFingerprint: bc.LocationFingerprint().Hash(), WalSegmentSizeBytes: 16 << 20}
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	require.NoError(t, cfg.checkConfigure(req))
	cfg.S3CredSource = CredAuto
	require.NoError(t, cfg.checkConfigure(req))
	cfg.S3CredSource, cfg.S3StaticKeyDir = CredStatic, t.TempDir()
	require.NoError(t, cfg.checkConfigure(req))
}

func TestValidateS3Endpoint(t *testing.T) {
	cfg := testS3Config(t)
	for _, endpoint := range []string{"", "https://s3.example", "https://s3.example:9000/", "s3.example", "s3.example:9000", "[::1]:9000"} {
		cfg.S3Endpoint = endpoint
		require.NoError(t, cfg.validate(), "%q", endpoint)
	}
	for _, endpoint := range []string{
		"s3.example/", "s3.example:0", "http://s3.example", "https:///bucket", "https://:9000", "https://s3.example:70000",
		"https://s3.example/bucket", "https://user:secret@s3.example", "https://s3.example?token=secret", "https://s3.example#secret",
		"https://s3.example\nrepo1-storage-verify-tls=n",
	} {
		cfg.S3Endpoint = endpoint
		err := cfg.validate()
		require.Error(t, err)
		require.NotContains(t, err.Error(), "secret")
	}
}

func TestValidateS3CA(t *testing.T) {
	cfg := testS3Config(t)
	ca := writeTestCA(t, filepath.Join(t.TempDir(), "ca.pem"))
	badPEM := filepath.Join(t.TempDir(), "invalid.pem")
	require.NoError(t, os.WriteFile(badPEM, []byte("secret-file-content"), 0o600))
	projected := filepath.Join(t.TempDir(), "projected.pem")
	require.NoError(t, os.Symlink(ca, projected))
	inside := writeTestCA(t, filepath.Join(cfg.DataVolume, "ca.pem"))
	linkInside := filepath.Join(t.TempDir(), "inside.pem")
	require.NoError(t, os.Symlink(inside, linkInside))
	for _, tc := range []struct {
		name, path, want string
		skip             bool
	}{
		{name: "system roots"},
		{name: "self-signed", path: ca},
		{name: "projected CA", path: projected},
		{name: "skip only", skip: true},
		{name: "both", path: ca, skip: true, want: "cannot be combined"},
		{name: "relative", path: "ca.pem", want: "clean absolute paths"},
		{name: "missing", path: filepath.Join(t.TempDir(), "missing.pem"), want: "cannot resolve"},
		{name: "directory", path: t.TempDir(), want: "regular file"},
		{name: "invalid PEM", path: badPEM, want: "no PEM certificate"},
		{name: "writable volume", path: inside, want: "must not be on"},
		{name: "link to writable volume", path: linkInside, want: "must not resolve onto"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := cfg
			cfg.S3CAFile, cfg.S3SkipTLSVerify = tc.path, tc.skip
			err := cfg.validate()
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), "secret-file-content")
		})
	}
}

func TestCheckConfigureS3TLS(t *testing.T) {
	cfg := testS3Config(t)
	cfg.S3Endpoint = "https://s3.example:9000"
	ca := writeTestCA(t, filepath.Join(t.TempDir(), "ca.pem"))
	s3 := &meta.S3Backup{Bucket: cfg.S3Bucket, Region: cfg.S3Region, Endpoint: cfg.S3Endpoint}
	location := &meta.BackupLocation{Location: &meta.BackupLocation_S3{S3: s3}}
	bc, err := backup.NewConfig(location)
	require.NoError(t, err)
	bc, err = bc.ForShard(cfg.TableGroup, cfg.TableGroupID, cfg.Shard)
	require.NoError(t, err)
	for _, tc := range []struct {
		name, ca string
		skip     bool
	}{
		{name: "private CA", ca: ca},
		{name: "verification off", skip: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := cfg
			cfg.S3CAFile, cfg.S3SkipTLSVerify = tc.ca, tc.skip
			require.NoError(t, cfg.validate())
			s3.CaFile, s3.SkipTlsVerify = tc.ca, tc.skip
			req := &pb.ConfigureRequest{LocationFingerprint: bc.LocationFingerprint().Hash(), WalSegmentSizeBytes: 16 << 20}
			require.NoError(t, cfg.checkConfigure(req))
			s3.CaFile, s3.SkipTlsVerify = "", false
			req.LocationFingerprint = bc.LocationFingerprint().Hash()
			err := cfg.checkConfigure(req)
			require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
			require.ErrorContains(t, err, "backup location fingerprint mismatch")
			require.NotContains(t, err.Error(), ca)
			require.NotContains(t, err.Error(), req.LocationFingerprint)
		})
	}
}

func (c Config) validate() error {
	if err := c.validateLocal(); err != nil {
		return err
	}
	if err := c.validateRepo(); err != nil {
		return err
	}
	return c.validateS3TLS()
}
