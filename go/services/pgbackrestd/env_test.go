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
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRepoChildReadsStaticKeysAtLaunch(t *testing.T) {
	cfg := testConfig(t)
	cfg.LocationType, cfg.S3CredSource, cfg.S3StaticKeyDir = LocationS3, CredStatic, t.TempDir()
	t.Setenv("AWS_ACCESS_KEY_ID", "inherited-do-not-use")
	t.Setenv("PGBACKREST_REPO1_PATH", "/wrong")
	secret := filepath.Join(cfg.S3StaticKeyDir, "AWS_SECRET_ACCESS_KEY")
	require.NoError(t, os.WriteFile(secret, []byte("test-secret\n"), 0o600))
	token := filepath.Join(cfg.S3StaticKeyDir, "AWS_SESSION_TOKEN")
	require.NoError(t, os.WriteFile(token, []byte("test-token"), 0o600))
	for _, key := range []string{"first", "rotated"} {
		require.NoError(t, os.WriteFile(filepath.Join(cfg.S3StaticKeyDir, "AWS_ACCESS_KEY_ID"), []byte(key), 0o600))
		env, err := cfg.envFor("info", "test-cipher")
		require.NoError(t, err)
		cmd := exec.Command("/usr/bin/env")
		cmd.Env = env
		out, err := cmd.Output()
		require.NoError(t, err)
		require.Contains(t, string(out), "PGBACKREST_REPO1_S3_KEY="+key+"\n")
		require.Contains(t, string(out), "PGBACKREST_REPO1_S3_KEY_SECRET=test-secret\n")
		require.Contains(t, string(out), "PGBACKREST_REPO1_CIPHER_PASS=test-cipher\n")
		require.NotContains(t, string(out), "inherited-do-not-use")
		require.NotContains(t, string(out), "PGBACKREST_REPO1_PATH")
		if key == "first" {
			require.Contains(t, string(out), "PGBACKREST_REPO1_S3_TOKEN=test-token\n")
			require.NoError(t, os.Remove(token))
		} else {
			require.NotContains(t, string(out), "PGBACKREST_REPO1_S3_TOKEN")
		}
	}
	// A directory is unreadable as a file even when the test runs as root.
	require.NoError(t, os.Remove(secret))
	require.NoError(t, os.Mkdir(secret, 0o700))
	env, err := cfg.envFor("archive-push", "test-cipher")
	require.Error(t, err)
	require.Nil(t, env)
	require.NotContains(t, err.Error(), "test-secret")
	for _, command := range []string{"server", "start", "stop", "version"} {
		env, err := cfg.envFor(command, "test-cipher")
		require.NoError(t, err)
		require.NotContains(t, env, "PGBACKREST_REPO1_CIPHER_PASS=test-cipher")
		require.NotContains(t, env, "PGBACKREST_REPO1_S3_KEY=rotated")
	}
}

func TestWebIdentityEnvironment(t *testing.T) {
	cfg := testConfig(t)
	cfg.LocationType, cfg.S3CredSource = LocationS3, CredWebIdentity
	t.Setenv("AWS_ROLE_ARN", "test-role")
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("test-token"), 0o600))
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", token)
	t.Setenv("AWS_SECRET_ACCESS_KEY", "ambient")
	env, err := cfg.envFor("backup", "")
	require.NoError(t, err)
	require.Contains(t, env, "AWS_ROLE_ARN=test-role")
	require.Contains(t, env, "AWS_WEB_IDENTITY_TOKEN_FILE="+token)
	require.NotContains(t, env, "AWS_SECRET_ACCESS_KEY=ambient")
	env, err = cfg.envFor("server", "")
	require.NoError(t, err)
	require.Contains(t, env, "PGBACKREST_CONFIG="+cfg.stateSub(fileServerConf))
	require.NotContains(t, env, "AWS_ROLE_ARN=test-role")
}

func TestAutoRepositoryEnvironment(t *testing.T) {
	cfg := testS3Config(t)
	cfg.S3CredSource = CredAuto
	t.Setenv("AWS_ACCESS_KEY_ID", "ambient-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "ambient-secret")
	t.Setenv("AWS_SESSION_TOKEN", "ambient-token")
	t.Setenv("PGBACKREST_REPO1_S3_KEY", "ambient-option")
	t.Setenv("PGBACKREST_REPO1_S3_KEY_TYPE", "shared")
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("test-token"), 0o600))
	base := []string{"PATH=/usr/bin:/bin", "HOME=" + cfg.StateDir, "LANG=C.UTF-8", "PGPASSFILE=" + cfg.stateSub(filePgpass)}
	for _, tc := range []struct {
		name, tokenFile, role string
		wantWebID             bool
	}{
		{name: "both", tokenFile: token, role: "test-role", wantWebID: true},
		{name: "neither"},
		{name: "token only", tokenFile: token},
		{name: "role only", role: "test-role"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", tc.tokenFile)
			t.Setenv("AWS_ROLE_ARN", tc.role)
			env, err := cfg.repositoryEnv("info")
			require.NoError(t, err)
			want := base
			if tc.wantWebID {
				want = append(want, "AWS_ROLE_ARN="+tc.role, "AWS_WEB_IDENTITY_TOKEN_FILE="+tc.tokenFile,
					"PGBACKREST_REPO1_S3_KEY_TYPE=web-id", "PGBACKREST_REPO1_S3_STS_HOST=sts.us-east-1.api.aws")
			}
			require.Equal(t, want, env)
		})
	}

	// Once both variables select web identity, a bad token does not trigger
	// fallback to instance metadata.
	t.Setenv("AWS_ROLE_ARN", "test-role")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", token+"-missing")
	env, err := cfg.repositoryEnv("info")
	require.ErrorContains(t, err, "missing or empty AWS_WEB_IDENTITY_TOKEN_FILE")
	require.NotContains(t, err.Error(), token)
	require.Nil(t, env)
}

func TestWebIdentityRepositoryRequiresToken(t *testing.T) {
	cfg := testS3Config(t)
	t.Setenv("AWS_ROLE_ARN", "test-role")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	env, err := cfg.repositoryEnv("info")
	require.ErrorContains(t, err, "missing or empty AWS_WEB_IDENTITY_TOKEN_FILE")
	require.Nil(t, env)

	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("test-token"), 0o600))
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", token)
	env, err = cfg.repositoryEnv("info")
	require.NoError(t, err)
	require.Contains(t, env, "AWS_WEB_IDENTITY_TOKEN_FILE="+token)
}
