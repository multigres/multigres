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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
)

func TestRenderConfigs(t *testing.T) {
	cfg := testConfig(t)
	require.NoError(t, os.Mkdir(cfg.stateSub(dirConf), 0o700))
	client := cfg.stateSub(fileClientConf)
	require.NoError(t, os.WriteFile(client, []byte("old"), 0o644))
	cfg.PGPasswordFile = filepath.Join(t.TempDir(), "pg-password")
	require.NoError(t, os.WriteFile(cfg.PGPasswordFile, []byte("pg:secret\\part\n"), 0o600))
	cfg.CipherKeyFile = filepath.Join(t.TempDir(), "cipher")
	require.NoError(t, os.WriteFile(cfg.CipherKeyFile, []byte(`{"1":"cipher-secret","2":"unused"}`), 0o600))
	cipher, err := cfg.loadCipherPass()
	require.NoError(t, err)
	require.Equal(t, "cipher-secret", cipher)
	require.NoError(t, cfg.renderClientConf(16<<20, cipher != ""))
	b := privateFile(t, client)
	for _, line := range []string{
		"repo1-type=posix", "repo1-path=/backups/tablegroups/app/99/0-80", "repo1-cipher-type=" + backup.CipherType,
		"pg1-port=5432", "pg1-path=" + cfg.PGData, "pg1-socket-path=" + cfg.PGSocketDir, "pg1-user=postgres",
		"archive-async=y", "archive-get-queue-max=268435456", "log-level-file=off",
	} {
		require.Contains(t, b, line+"\n")
	}
	for _, bad := range []string{"archive-push-queue-max=", "cipher-pass=", "cipher-secret", "repo2-", "pg:secret"} {
		require.NotContains(t, b, bad)
	}
	require.NoError(t, cfg.renderClientConf(16<<20, true))
	require.Equal(t, b, privateFile(t, client))
	require.NoError(t, cfg.renderClientConf(1<<30, true))
	require.Contains(t, privateFile(t, client), "archive-get-queue-max=2147483648\n")
	require.NoError(t, cfg.renderServerConf())
	b = privateFile(t, cfg.stateSub(fileServerConf))
	for _, line := range []string{"tls-server-port=8432", "tls-server-auth=pgbackrest=multigres", "log-level-file=off", "pg1-path=" + cfg.PGData} {
		require.Contains(t, b, line+"\n")
	}
	require.NotContains(t, b, "repo1-")
	require.NoError(t, cfg.writePgpass())
	require.Equal(t, `*:*:*:postgres:pg\:secret\\part`+"\n", privateFile(t, cfg.stateSub(filePgpass)))
}

func TestRenderS3(t *testing.T) {
	cfg := testS3Config(t)
	require.NoError(t, os.Mkdir(cfg.stateSub(dirConf), 0o700))
	cfg.S3Endpoint, cfg.S3KeyPrefix = "https://s3.example:9000", "prefix/"
	require.NoError(t, cfg.validate())
	t.Setenv("AWS_ACCESS_KEY_ID", "never-written")
	require.NoError(t, cfg.renderClientConf(16<<20, false))
	b := privateFile(t, cfg.stateSub(fileClientConf))
	for _, line := range []string{"repo1-path=/prefix/tablegroups/app/99/0-80/multigres", "repo1-s3-key-type=web-id", "repo1-s3-sts-host=sts.us-east-1.api.aws", "repo1-s3-uri-style=path", "repo1-s3-endpoint=s3.example:9000"} {
		require.Contains(t, b, line+"\n")
	}
	for _, opt := range []string{"verify-tls=", "storage-ca-file="} {
		require.NotContains(t, b, opt)
	}
	cfg.S3Endpoint = "s3.example:9000"
	require.NoError(t, cfg.renderClientConf(16<<20, false))
	require.Equal(t, b, privateFile(t, cfg.stateSub(fileClientConf)))

	cfg.S3CredSource, cfg.S3StaticKeyDir = CredStatic, t.TempDir()
	require.NoError(t, cfg.validate())
	require.NoError(t, cfg.renderClientConf(16<<20, false))
	b = privateFile(t, cfg.stateSub(fileClientConf))
	require.Contains(t, b, "repo1-s3-key-type=shared\n")
	for _, bad := range []string{"s3-key=", "s3-key-secret=", "s3-token=", "never-written", "storage-ca-file=", "verify-tls=", "s3-sts-host=", "cipher-type="} {
		require.NotContains(t, b, bad)
	}
}

func TestRenderS3Auto(t *testing.T) {
	cfg := testS3Config(t)
	cfg.S3CredSource = CredAuto
	require.NoError(t, os.Mkdir(cfg.stateSub(dirConf), 0o700))
	// The shared renderer can select web identity from the ambient environment.
	// The sidecar renders the metadata default; each auto child selects its own mode.
	t.Setenv("AWS_ROLE_ARN", "test-role")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "/not-read/token")
	require.NoError(t, cfg.renderClientConf(16<<20, false))
	body := privateFile(t, cfg.stateSub(fileClientConf))
	require.Contains(t, body, "repo1-s3-key-type=auto\n")
	for _, bad := range []string{"web-id", "s3-sts-host=", "s3-key=", "s3-key-secret=", "s3-token=", "test-role", "/not-read/token"} {
		require.NotContains(t, body, bad)
	}
}

func TestRenderS3TLS(t *testing.T) {
	cfg := testS3Config(t)
	cfg.S3Endpoint = "https://s3.example"
	require.NoError(t, os.Mkdir(cfg.stateSub(dirConf), 0o700))
	t.Setenv("AWS_SECRET_ACCESS_KEY", "never-written")
	cfg.S3CAFile = writeTestCA(t, filepath.Join(t.TempDir(), "ca.pem"))
	require.NoError(t, cfg.validate())
	require.NoError(t, cfg.renderClientConf(16<<20, false))
	body := privateFile(t, cfg.stateSub(fileClientConf))
	require.Contains(t, body, "repo1-storage-ca-file="+cfg.S3CAFile+"\n")
	require.NotContains(t, body, "verify-tls=")
	require.NotContains(t, body, "BEGIN CERTIFICATE")
	require.NotContains(t, body, "never-written")

	cfg.S3CAFile, cfg.S3SkipTLSVerify = "", true
	require.NoError(t, cfg.validate())
	require.NoError(t, cfg.renderClientConf(16<<20, false))
	body = privateFile(t, cfg.stateSub(fileClientConf))
	require.Contains(t, body, "repo1-storage-verify-tls=n\n")
	require.NotContains(t, body, "s3-verify-tls=")
	require.NotContains(t, body, "storage-ca-file=")
	require.NotContains(t, body, "never-written")
}

func privateFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	return string(b)
}
