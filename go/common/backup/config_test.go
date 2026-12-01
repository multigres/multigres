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
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/test/utils"
)

func TestAuthoritativeGeneration(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/var/backups")

	cfg, err := NewConfig(loc)
	require.NoError(t, err)
	assert.Equal(t, int64(InitialRepoGeneration), cfg.AuthoritativeGeneration(),
		"unset means the conventional initial generation")

	loc.AuthoritativeGeneration = 2
	cfg, err = NewConfig(loc)
	require.NoError(t, err)
	assert.Equal(t, int64(2), cfg.AuthoritativeGeneration())
}

func TestNewConfig_Filesystem(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/var/backups")

	cfg, err := NewConfig(loc)
	require.NoError(t, err)
	assert.Equal(t, "filesystem", cfg.Type())
}

func TestConfig_FullPath_Filesystem(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/var/backups")

	cfg, err := NewConfig(loc)
	require.NoError(t, err)

	path, err := cfg.FullPath("mydb", "default", "0")
	require.NoError(t, err)
	assert.Equal(t, "/var/backups/mydb/default/0", path)
}

func TestConfig_FullPath_S3(t *testing.T) {
	loc := utils.S3BackupLocation("my-backups", "us-east-1",
		utils.WithS3KeyPrefix("prod/"))

	cfg, err := NewConfig(loc)
	require.NoError(t, err)

	path, err := cfg.FullPath("mydb", "default", "0")
	require.NoError(t, err)
	assert.Equal(t, "s3://my-backups/prod/mydb/default/0", path)
}

func TestConfig_PgBackRestConfig_Filesystem(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/var/backups")

	cfg, err := NewConfig(loc)
	require.NoError(t, err)

	pgbrCfg, err := cfg.PgBackRestConfig(1, 1, "multigres")
	require.NoError(t, err)

	assert.Equal(t, "posix", pgbrCfg["repo1-type"])
	assert.Equal(t, "/var/backups", pgbrCfg["repo1-path"])
}

func TestConfig_PgBackRestConfig_S3_Basic(t *testing.T) {
	loc := utils.S3BackupLocation("my-backups", "us-east-1")

	cfg, err := NewConfig(loc)
	require.NoError(t, err)

	pgbrCfg, err := cfg.PgBackRestConfig(1, 1, "multigres")
	require.NoError(t, err)

	assert.Equal(t, "s3", pgbrCfg["repo1-type"])
	assert.Equal(t, "my-backups", pgbrCfg["repo1-s3-bucket"])
	assert.Equal(t, "us-east-1", pgbrCfg["repo1-s3-region"])
	assert.Equal(t, "auto", pgbrCfg["repo1-s3-key-type"])
	assert.Equal(t, "/multigres", pgbrCfg["repo1-path"])

	// S3-specific performance and efficiency settings
	assert.Equal(t, "y", pgbrCfg["repo1-block"])
	assert.Equal(t, "y", pgbrCfg["repo1-bundle"])
	assert.Equal(t, "10MiB", pgbrCfg["repo1-storage-upload-chunk-size"])
	assert.Equal(t, "n", pgbrCfg["repo1-symlink"])
}

func TestConfig_PgBackRestConfig_S3_WithPrefix(t *testing.T) {
	loc := utils.S3BackupLocation("my-backups", "us-east-1",
		utils.WithS3KeyPrefix("prod/"))

	cfg, err := NewConfig(loc)
	require.NoError(t, err)

	pgbrCfg, err := cfg.PgBackRestConfig(1, 1, "multigres")
	require.NoError(t, err)

	assert.Equal(t, "/prod/multigres", pgbrCfg["repo1-path"])
}

func TestConfig_PgBackRestConfig_S3_WithEndpoint(t *testing.T) {
	loc := utils.S3BackupLocation("my-backups", "us-east-1",
		utils.WithS3Endpoint("https://s3.example.com"))

	cfg, err := NewConfig(loc)
	require.NoError(t, err)

	pgbrCfg, err := cfg.PgBackRestConfig(1, 1, "multigres")
	require.NoError(t, err)

	// The legacy renderer passes the endpoint through; the sidecar uses the authority.
	assert.Equal(t, "https://s3.example.com", pgbrCfg["repo1-s3-endpoint"])
	host, err := cfg.CustomS3EndpointHost()
	require.NoError(t, err)
	assert.Equal(t, "s3.example.com", host)
	// Custom endpoints should use path-style URIs
	assert.Equal(t, "path", pgbrCfg["repo1-s3-uri-style"])
	// Custom endpoints should skip TLS verification
	assert.Equal(t, "n", pgbrCfg["repo1-s3-verify-tls"])
}

func TestConfig_PgBackRestConfig_S3_AWS_AutoEndpoint(t *testing.T) {
	loc := utils.S3BackupLocation("my-backups", "us-east-1")

	cfg, err := NewConfig(loc)
	require.NoError(t, err)

	pgbrCfg, err := cfg.PgBackRestConfig(1, 1, "multigres")
	require.NoError(t, err)

	// AWS S3 should auto-generate the dual-stack endpoint
	assert.Equal(t, "s3.dualstack.us-east-1.amazonaws.com", pgbrCfg["repo1-s3-endpoint"])
	// AWS S3 should use virtual-hosted style
	assert.Equal(t, "host", pgbrCfg["repo1-s3-uri-style"])
	// AWS S3 should use TLS verification (not explicitly set, defaults to y)
	assert.NotContains(t, pgbrCfg, "repo1-s3-verify-tls")
}

func TestConfig_PgBackRestConfig_S3_AWS_MultipleRegions(t *testing.T) {
	tests := []struct {
		name             string
		region           string
		expectedEndpoint string
	}{
		{
			name:             "us-west-2",
			region:           "us-west-2",
			expectedEndpoint: "s3.dualstack.us-west-2.amazonaws.com",
		},
		{
			name:             "eu-west-1",
			region:           "eu-west-1",
			expectedEndpoint: "s3.dualstack.eu-west-1.amazonaws.com",
		},
		{
			name:             "ap-southeast-1",
			region:           "ap-southeast-1",
			expectedEndpoint: "s3.dualstack.ap-southeast-1.amazonaws.com",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loc := utils.S3BackupLocation("my-backups", tt.region)

			cfg, err := NewConfig(loc)
			require.NoError(t, err)

			pgbrCfg, err := cfg.PgBackRestConfig(1, 1, "multigres")
			require.NoError(t, err)

			assert.Equal(t, tt.expectedEndpoint, pgbrCfg["repo1-s3-endpoint"])
			assert.Equal(t, "host", pgbrCfg["repo1-s3-uri-style"])
		})
	}
}

func TestNewConfig_Validation(t *testing.T) {
	tests := []struct {
		name    string
		loc     *clustermetadatapb.BackupLocation
		wantErr string
	}{
		{
			name:    "nil location",
			loc:     nil,
			wantErr: "backup location cannot be nil",
		},
		{
			name:    "no location set",
			loc:     &clustermetadatapb.BackupLocation{},
			wantErr: "no backup location configured",
		},
		{
			name:    "filesystem missing path",
			loc:     utils.FilesystemBackupLocation(""),
			wantErr: "filesystem path is required",
		},
		{
			name:    "s3 missing bucket",
			loc:     utils.S3BackupLocation("", "us-east-1"),
			wantErr: "s3 bucket is required",
		},
		{
			name:    "s3 missing region",
			loc:     utils.S3BackupLocation("my-backups", ""),
			wantErr: "s3 region is required",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewConfig(tt.loc)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestConfig_FullPath_Validation(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/var/backups")

	cfg, err := NewConfig(loc)
	require.NoError(t, err)

	tests := []struct {
		name       string
		database   string
		tableGroup string
		shard      string
		wantErr    string
	}{
		{
			name:       "empty database",
			database:   "",
			tableGroup: "default",
			shard:      "0",
			wantErr:    "database cannot be empty",
		},
		{
			name:       "empty tableGroup",
			database:   "mydb",
			tableGroup: "",
			shard:      "0",
			wantErr:    "table group cannot be empty",
		},
		{
			name:       "empty shard",
			database:   "mydb",
			tableGroup: "default",
			shard:      "",
			wantErr:    "shard cannot be empty",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := cfg.FullPath(tt.database, tt.tableGroup, tt.shard)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestUsesEnvCredentials(t *testing.T) {
	tests := []struct {
		name     string
		location *clustermetadatapb.BackupLocation
		expected bool
	}{
		{
			name: "S3 with UseEnvCredentials true",
			location: utils.S3BackupLocation("test-bucket", "us-east-1",
				utils.WithS3EnvCredentials()),
			expected: true,
		},
		{
			name:     "S3 with UseEnvCredentials false",
			location: utils.S3BackupLocation("test-bucket", "us-east-1"),
			expected: false,
		},
		{
			name:     "Filesystem backup",
			location: utils.FilesystemBackupLocation("/backups"),
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := NewConfig(tt.location)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, cfg.UsesEnvCredentials())
		})
	}
}

func TestPgBackRestConfig_SharedCredentials(t *testing.T) {
	// Set environment variables for test
	os.Setenv("AWS_ACCESS_KEY_ID", "test-key-id")
	os.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
	defer os.Unsetenv("AWS_ACCESS_KEY_ID")
	defer os.Unsetenv("AWS_SECRET_ACCESS_KEY")

	location := utils.S3BackupLocation("test-bucket", "us-east-1",
		utils.WithS3EnvCredentials())

	cfg, err := NewConfig(location)
	require.NoError(t, err)

	result, err := cfg.PgBackRestConfig(1, 1, "test-stanza")
	require.NoError(t, err)

	assert.Equal(t, "s3", result["repo1-type"])
	assert.Equal(t, "shared", result["repo1-s3-key-type"])
	// Credentials should NOT be in main config when UseEnvCredentials is true
	assert.NotContains(t, result, "repo1-s3-key")
	assert.NotContains(t, result, "repo1-s3-key-secret")
	assert.Equal(t, "test-bucket", result["repo1-s3-bucket"])
	assert.Equal(t, "us-east-1", result["repo1-s3-region"])
}

func TestPgBackRestConfig_AutoCredentials(t *testing.T) {
	location := utils.S3BackupLocation("test-bucket", "us-east-1")

	cfg, err := NewConfig(location)
	require.NoError(t, err)

	result, err := cfg.PgBackRestConfig(1, 1, "test-stanza")
	require.NoError(t, err)

	assert.Equal(t, "s3", result["repo1-type"])
	assert.Equal(t, "auto", result["repo1-s3-key-type"])
	assert.NotContains(t, result, "repo1-s3-key")
	assert.NotContains(t, result, "repo1-s3-key-secret")
}

func TestPgBackRestConfig_ExcludesCredentialsWhenSeparate(t *testing.T) {
	// Set environment variables for test
	os.Setenv("AWS_ACCESS_KEY_ID", "test-key-id")
	os.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
	os.Setenv("AWS_SESSION_TOKEN", "test-token")
	defer os.Unsetenv("AWS_ACCESS_KEY_ID")
	defer os.Unsetenv("AWS_SECRET_ACCESS_KEY")
	defer os.Unsetenv("AWS_SESSION_TOKEN")

	location := utils.S3BackupLocation("test-bucket", "us-east-1",
		utils.WithS3EnvCredentials())

	cfg, err := NewConfig(location)
	require.NoError(t, err)

	result, err := cfg.PgBackRestConfig(1, 1, "test-stanza")
	require.NoError(t, err)

	// Should NOT contain credentials when separate file is needed
	assert.NotContains(t, result, "repo1-s3-key")
	assert.NotContains(t, result, "repo1-s3-key-secret")
	assert.NotContains(t, result, "repo1-s3-token")

	// Should still contain other S3 config
	assert.Equal(t, "s3", result["repo1-type"])
	assert.Equal(t, "test-bucket", result["repo1-s3-bucket"])
	assert.Equal(t, "us-east-1", result["repo1-s3-region"])
}

func TestPgBackRestCredentials(t *testing.T) {
	tests := []struct {
		name     string
		location *clustermetadatapb.BackupLocation
		envVars  map[string]string
		want     map[string]string
		wantErr  bool
	}{
		{
			name: "S3 with env credentials - all vars set",
			location: utils.S3BackupLocation("test-bucket", "us-east-1",
				utils.WithS3EnvCredentials()),
			envVars: map[string]string{
				"AWS_ACCESS_KEY_ID":     "AKIAIOSFODNN7EXAMPLE",
				"AWS_SECRET_ACCESS_KEY": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
				"AWS_SESSION_TOKEN":     "FwoGZXIvYXdzEBYaDEXAMPLE",
			},
			want: map[string]string{
				"repo1-s3-key":        "AKIAIOSFODNN7EXAMPLE",
				"repo1-s3-key-secret": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
				"repo1-s3-token":      "FwoGZXIvYXdzEBYaDEXAMPLE",
			},
			wantErr: false,
		},
		{
			name: "S3 with env credentials - no session token",
			location: utils.S3BackupLocation("test-bucket", "us-east-1",
				utils.WithS3EnvCredentials()),
			envVars: map[string]string{
				"AWS_ACCESS_KEY_ID":     "AKIAIOSFODNN7EXAMPLE",
				"AWS_SECRET_ACCESS_KEY": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
			},
			want: map[string]string{
				"repo1-s3-key":        "AKIAIOSFODNN7EXAMPLE",
				"repo1-s3-key-secret": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
			},
			wantErr: false,
		},
		{
			name: "S3 with env credentials - missing access key",
			location: utils.S3BackupLocation("test-bucket", "us-east-1",
				utils.WithS3EnvCredentials()),
			envVars: map[string]string{
				"AWS_SECRET_ACCESS_KEY": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
			},
			want:    nil,
			wantErr: true,
		},
		{
			name: "S3 with env credentials - missing secret key",
			location: utils.S3BackupLocation("test-bucket", "us-east-1",
				utils.WithS3EnvCredentials()),
			envVars: map[string]string{
				"AWS_ACCESS_KEY_ID": "AKIAIOSFODNN7EXAMPLE",
			},
			want:    nil,
			wantErr: true,
		},
		{
			name:     "S3 without env credentials",
			location: utils.S3BackupLocation("test-bucket", "us-east-1"),
			envVars:  map[string]string{},
			want:     nil,
			wantErr:  false,
		},
		{
			name:     "Filesystem backup",
			location: utils.FilesystemBackupLocation("/backups"),
			envVars:  map[string]string{},
			want:     nil,
			wantErr:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clear all AWS env vars first
			os.Unsetenv("AWS_ACCESS_KEY_ID")
			os.Unsetenv("AWS_SECRET_ACCESS_KEY")
			os.Unsetenv("AWS_SESSION_TOKEN")

			// Set test env vars
			for k, v := range tt.envVars {
				os.Setenv(k, v)
				defer os.Unsetenv(k)
			}

			cfg, err := NewConfig(tt.location)
			require.NoError(t, err)

			got, err := cfg.PgBackRestCredentials(1)
			if tt.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestPgBackRestConfig_S3KeyType_IRSADetection(t *testing.T) {
	tests := []struct {
		name            string
		location        *clustermetadatapb.BackupLocation
		irsaEnvVars     map[string]string
		expectedKeyType string
		// Empty means repo1-s3-sts-host must not be set.
		expectedStsHost string
	}{
		{
			name:     "IRSA env vars present - should use web-id",
			location: utils.S3BackupLocation("test-bucket", "us-east-1"),
			irsaEnvVars: map[string]string{
				"AWS_WEB_IDENTITY_TOKEN_FILE": "/var/run/secrets/eks.amazonaws.com/serviceaccount/token",
				"AWS_ROLE_ARN":                "arn:aws:iam::123456789012:role/my-role",
			},
			expectedKeyType: "web-id",
			expectedStsHost: "sts.us-east-1.api.aws",
		},
		{
			name:            "IRSA env vars absent - should use auto",
			location:        utils.S3BackupLocation("test-bucket", "us-east-1"),
			irsaEnvVars:     map[string]string{},
			expectedKeyType: "auto",
		},
		{
			name:     "Only AWS_WEB_IDENTITY_TOKEN_FILE set - should use auto",
			location: utils.S3BackupLocation("test-bucket", "us-east-1"),
			irsaEnvVars: map[string]string{
				"AWS_WEB_IDENTITY_TOKEN_FILE": "/var/run/secrets/eks.amazonaws.com/serviceaccount/token",
			},
			expectedKeyType: "auto",
		},
		{
			name:     "Only AWS_ROLE_ARN set - should use auto",
			location: utils.S3BackupLocation("test-bucket", "us-east-1"),
			irsaEnvVars: map[string]string{
				"AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/my-role",
			},
			expectedKeyType: "auto",
		},
		{
			name:     "UseEnvCredentials true - should use shared regardless of IRSA",
			location: utils.S3BackupLocation("test-bucket", "us-east-1", utils.WithS3EnvCredentials()),
			irsaEnvVars: map[string]string{
				"AWS_WEB_IDENTITY_TOKEN_FILE": "/var/run/secrets/eks.amazonaws.com/serviceaccount/token",
				"AWS_ROLE_ARN":                "arn:aws:iam::123456789012:role/my-role",
			},
			expectedKeyType: "shared",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clear IRSA env vars
			os.Unsetenv("AWS_WEB_IDENTITY_TOKEN_FILE")
			os.Unsetenv("AWS_ROLE_ARN")

			// Set test env vars
			for k, v := range tt.irsaEnvVars {
				os.Setenv(k, v)
				defer os.Unsetenv(k)
			}

			cfg, err := NewConfig(tt.location)
			require.NoError(t, err)

			result, err := cfg.PgBackRestConfig(1, 1, "test-stanza")
			require.NoError(t, err)

			assert.Equal(t, tt.expectedKeyType, result["repo1-s3-key-type"],
				"Expected repo1-s3-key-type to be %q", tt.expectedKeyType)
			if tt.expectedStsHost == "" {
				assert.NotContains(t, result, "repo1-s3-sts-host")
			} else {
				assert.Equal(t, tt.expectedStsHost, result["repo1-s3-sts-host"])
			}
		})
	}
}

func TestRepoStorageConfigGenerationPaths(t *testing.T) {
	fsCfg, err := NewConfig(&clustermetadatapb.BackupLocation{
		Location: &clustermetadatapb.BackupLocation_Filesystem{
			Filesystem: &clustermetadatapb.FilesystemBackup{Path: "/backups"},
		},
	})
	require.NoError(t, err)
	s3Cfg, err := NewConfig(&clustermetadatapb.BackupLocation{
		Location: &clustermetadatapb.BackupLocation_S3{
			S3: &clustermetadatapb.S3Backup{Bucket: "bucket", Region: "us-east-1", KeyPrefix: "prod/"},
		},
	})
	require.NoError(t, err)

	// Generation 1 is the base path (byte-identical to the pre-generation
	// layout); later generations get a distinct gen-<N> component.
	cfg, err := fsCfg.PgBackRestConfig(1, 1, "multigres")
	require.NoError(t, err)
	assert.Equal(t, "/backups", cfg["repo1-path"])

	cfg, err = fsCfg.PgBackRestConfig(2, 3, "multigres")
	require.NoError(t, err)
	assert.Equal(t, "/backups/gen-3", cfg["repo2-path"])
	assert.Equal(t, "posix", cfg["repo2-type"])

	cfg, err = s3Cfg.PgBackRestConfig(1, 1, "multigres")
	require.NoError(t, err)
	assert.Equal(t, "/prod/multigres", cfg["repo1-path"])

	cfg, err = s3Cfg.PgBackRestConfig(2, 2, "multigres")
	require.NoError(t, err)
	assert.Equal(t, "/prod/multigres/gen-2", cfg["repo2-path"])
	assert.Equal(t, "bucket", cfg["repo2-s3-bucket"])
}

func TestRepoRetentionConfig(t *testing.T) {
	// repo1 carries the default retention values.
	cfg := repoRetentionConfig(1)
	assert.Equal(t, RetentionDifferential, cfg["repo1-retention-diff"])
	assert.Equal(t, RetentionFull, cfg["repo1-retention-full"])
	assert.Equal(t, RetentionFullType, cfg["repo1-retention-full-type"])
	assert.Equal(t, RetentionHistory, cfg["repo1-retention-history"])

	// A later repo index prefixes every key with its own repoN-.
	cfg = repoRetentionConfig(2)
	assert.Equal(t, RetentionDifferential, cfg["repo2-retention-diff"])
	assert.Equal(t, RetentionFull, cfg["repo2-retention-full"])
	assert.Equal(t, RetentionFullType, cfg["repo2-retention-full-type"])
	assert.Equal(t, RetentionHistory, cfg["repo2-retention-history"])
}

// Every shard but the catalog shard gets its own repository below the base
// path; the catalog shard's repository stays where it has always been.
func TestConfig_RepositoryScope(t *testing.T) {
	fs, err := NewConfig(utils.FilesystemBackupLocation("/var/backups"))
	require.NoError(t, err)
	for _, tt := range []struct {
		tableGroup, shard string
		tableGroupID      int64
		want              string
	}{
		{"default", "0-inf", 1, ""},
		{"commerce", "0-80", 7, "tablegroups/commerce/7/0-80"},
		{"commerce", "0-80", 0, "tablegroups/commerce/0-80"},
	} {
		scoped, err := fs.ForShard(tt.tableGroup, tt.tableGroupID, tt.shard)
		require.NoError(t, err)
		assert.Equal(t, tt.want, scoped.RepositoryScope(), "%s/%d/%s", tt.tableGroup, tt.tableGroupID, tt.shard)
	}
}

func TestConfig_ForShard_RepositoryPaths(t *testing.T) {
	fs, err := NewConfig(utils.FilesystemBackupLocation("/var/backups"))
	require.NoError(t, err)
	s3, err := NewConfig(utils.S3BackupLocation("bucket", "us-east-1", utils.WithS3KeyPrefix("proj")))
	require.NoError(t, err)

	tests := []struct {
		name              string
		cfg               *Config
		tableGroup, shard string
		tableGroupID      int64
		generation        int64
		want              string
	}{
		{"catalog shard on a filesystem keeps the base path", fs, "default", "0-inf", 1, 1, "/var/backups"},
		{"catalog shard on S3 keeps the base path", s3, "default", "0-inf", 1, 1, "/proj/multigres"},
		{"another shard on a filesystem", fs, "commerce", "0-80", 7, 1, "/var/backups/tablegroups/commerce/7/0-80"},
		{"another shard on S3", s3, "commerce", "80-inf", 7, 1, "/proj/tablegroups/commerce/7/80-inf/multigres"},
		{"a recreated tablegroup gets a fresh repository", fs, "commerce", "0-80", 9, 1, "/var/backups/tablegroups/commerce/9/0-80"},
		{"an unknown catalog id leaves the id out", fs, "commerce", "0-80", 0, 1, "/var/backups/tablegroups/commerce/0-80"},
		{"later generations nest under the shard", fs, "commerce", "0-80", 7, 2, "/var/backups/tablegroups/commerce/7/0-80/gen-2"},
		{"a tablegroup named like the catalog stanza stays out of its repository", s3, "multigres", "0-inf", 7, 1, "/proj/tablegroups/multigres/7/0-inf/multigres"},
		{"a tablegroup named like a generation stays out of the catalog's", fs, "gen-2", "0-inf", 7, 1, "/var/backups/tablegroups/gen-2/7/0-inf"},
		{"later generations on S3", s3, "commerce", "0-80", 7, 2, "/proj/tablegroups/commerce/7/0-80/multigres/gen-2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scoped, err := tt.cfg.ForShard(tt.tableGroup, tt.tableGroupID, tt.shard)
			require.NoError(t, err)
			got, err := scoped.PgBackRestConfig(1, tt.generation, "multigres")
			require.NoError(t, err)
			assert.Equal(t, tt.want, got["repo1-path"])
		})
	}

	t.Run("path traversal in a name stays below the base path", func(t *testing.T) {
		scoped, err := fs.ForShard("../evil", 3, "0-inf")
		require.NoError(t, err)
		got, err := scoped.PgBackRestConfig(1, 1, "multigres")
		require.NoError(t, err)
		assert.Regexp(t, `^/var/backups/tablegroups/[^/]+/3/0-inf$`, got["repo1-path"])
	})
	t.Run("unscoped config is unchanged", func(t *testing.T) {
		got, err := fs.PgBackRestConfig(1, 1, "multigres")
		require.NoError(t, err)
		assert.Equal(t, "/var/backups", got["repo1-path"])
	})
	t.Run("both names and a valid id are required", func(t *testing.T) {
		_, err := fs.ForShard("", 7, "0-inf")
		require.Error(t, err)
		_, err = fs.ForShard("commerce", 7, "")
		require.Error(t, err)
		_, err = fs.ForShard("commerce", -1, "0-80")
		require.Error(t, err)
	})
}
