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

package cluster

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/provisioner/local"
	"github.com/multigres/multigres/go/test/utils"
)

func TestRefreshCredentials(t *testing.T) {
	tests := []struct {
		name           string
		setupConfig    func(t *testing.T, dir string)
		envVars        map[string]string
		wantErr        bool
		wantErrContain string
	}{
		{
			name: "error when no config file exists",
			setupConfig: func(t *testing.T, dir string) {
				// Don't create config file
			},
			envVars: map[string]string{
				"AWS_ACCESS_KEY_ID":     "AKIAACCESSKEY",
				"AWS_SECRET_ACCESS_KEY": "secretkey",
			},
			wantErr:        true,
			wantErrContain: "multigres.yaml not found",
		},
		{
			name: "error when backup is not S3",
			setupConfig: func(t *testing.T, dir string) {
				utils.NewTestConfig().
					WithLocalBackup("/tmp/backups").
					WriteToDir(t, dir)
			},
			envVars: map[string]string{
				"AWS_ACCESS_KEY_ID":     "AKIAACCESSKEY",
				"AWS_SECRET_ACCESS_KEY": "secretkey",
			},
			wantErr:        true,
			wantErrContain: "not configured for S3 backups",
		},
		{
			name: "error when UseEnvCredentials is false",
			setupConfig: func(t *testing.T, dir string) {
				utils.NewTestConfig().
					WithS3Backup("test-bucket", "us-east-1").
					WithEnvCredentials(false).
					WriteToDir(t, dir)
			},
			envVars: map[string]string{
				"AWS_ACCESS_KEY_ID":     "AKIAACCESSKEY",
				"AWS_SECRET_ACCESS_KEY": "secretkey",
			},
			wantErr:        true,
			wantErrContain: "not configured to use environment credentials",
		},
		{
			name: "error when AWS_ACCESS_KEY_ID is not set",
			setupConfig: func(t *testing.T, dir string) {
				utils.NewTestConfig().
					WithS3Backup("test-bucket", "us-east-1").
					WriteToDir(t, dir)
			},
			envVars: map[string]string{
				"AWS_SECRET_ACCESS_KEY": "secretkey",
			},
			wantErr:        true,
			wantErrContain: "AWS_ACCESS_KEY_ID",
		},
		{
			name: "error when AWS_SECRET_ACCESS_KEY is not set",
			setupConfig: func(t *testing.T, dir string) {
				utils.NewTestConfig().
					WithS3Backup("test-bucket", "us-east-1").
					WriteToDir(t, dir)
			},
			envVars: map[string]string{
				"AWS_ACCESS_KEY_ID": "AKIAACCESSKEY",
			},
			wantErr:        true,
			wantErrContain: "AWS_SECRET_ACCESS_KEY",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create temp directory
			tmpDir := t.TempDir()

			// Setup config
			tt.setupConfig(t, tmpDir)

			// Set environment variables
			for k, v := range tt.envVars {
				t.Setenv(k, v)
			}

			// Create command with config-path pointing to temp dir
			cmd := &cobra.Command{}
			cmd.Flags().StringSlice("config-path", []string{tmpDir}, "config paths")

			// Run refresh credentials
			rcmd := &refreshCredentialsCmd{}
			err := rcmd.runRefreshCredentials(cmd, nil)

			// Check error
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if tt.wantErrContain != "" && !strings.Contains(err.Error(), tt.wantErrContain) {
					t.Errorf("error = %v, want to contain %q", err, tt.wantErrContain)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestWriteSidecarCredentials(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture-secret")
	t.Setenv("AWS_SESSION_TOKEN", "fixture-token")
	dirs := []string{filepath.Join(t.TempDir(), "pooler-a"), filepath.Join(t.TempDir(), "pooler-b")}
	cells := make(map[string]any)
	for _, dir := range dirs {
		cells[filepath.Base(dir)] = map[string]any{"pgctld": map[string]any{"pooler-dir": dir}}
	}
	cfg := map[string]any{"cells": cells}
	require.NoError(t, writeSidecarCredentials(cfg, ""))
	t.Setenv("AWS_ACCESS_KEY_ID", "replacement-key")
	t.Setenv("AWS_SESSION_TOKEN", "")
	require.NoError(t, writeSidecarCredentials(cfg, ""))
	for _, dir := range dirs {
		keys := local.NewPgBackRestdPaths(dir).S3KeyDir
		keyPath := filepath.Join(keys, "AWS_ACCESS_KEY_ID")
		data, err := os.ReadFile(keyPath)
		require.NoError(t, err)
		require.Equal(t, "replacement-key", string(data))
		info, err := os.Stat(keyPath)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		require.NoFileExists(t, filepath.Join(keys, "AWS_SESSION_TOKEN"))
	}
}
