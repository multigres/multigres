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
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/multigres/multigres/go/provisioner/local"
	s3tools "github.com/multigres/multigres/go/tools/s3"
)

// refreshCredentialsCmd holds the refresh-credentials command configuration
type refreshCredentialsCmd struct{}

// AddRefreshCredentialsCommand adds the refresh-credentials subcommand
func AddRefreshCredentialsCommand(clusterCmd *cobra.Command) {
	rcmd := &refreshCredentialsCmd{}

	cmd := &cobra.Command{
		Use:   "refresh-credentials",
		Short: "Refresh AWS credentials for S3 backups",
		Long: `Refreshes AWS credentials for S3 backups after obtaining new temporary credentials.

This command reads fresh credentials from environment variables (AWS_ACCESS_KEY_ID,
AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN) and writes them to each pooler's sidecar credential
directory. New pgBackRest commands read the files without a restart.

Run this command after refreshing your AWS credentials (e.g., via 'aws sso login') to
ensure backup operations continue to work with the new credentials.

Requirements:
  - Select the cluster directory containing multigres.yaml with --config-path (use . from that directory)
  - Cluster must be configured for S3 backups with UseEnvCredentials=true
  - Required environment variables must be set:
    - AWS_ACCESS_KEY_ID
    - AWS_SECRET_ACCESS_KEY
    - AWS_SESSION_TOKEN (optional, but required for temporary credentials)

Example:
  # Refresh credentials after AWS SSO login
  export AWS_ACCESS_KEY_ID=<new-key>
  export AWS_SECRET_ACCESS_KEY=<new-secret>
  export AWS_SESSION_TOKEN=<new-token>
  multigres cluster refresh-credentials --config-path .`,
		RunE: rcmd.runRefreshCredentials,
	}

	clusterCmd.AddCommand(cmd)
}

func (rcmd *refreshCredentialsCmd) runRefreshCredentials(cmd *cobra.Command, args []string) error {
	fmt.Println("Refreshing AWS credentials for S3 backups...")
	fmt.Println()

	// Get config paths
	configPaths, err := getConfigPaths(cmd)
	if err != nil {
		return err
	}

	// Load cluster config
	config, configFile, err := LoadConfig(configPaths)
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}

	fmt.Printf("Loaded configuration from: %s\n", configFile)
	fmt.Println()

	// Get backup config from provisioner-config
	provisionerConfig, ok := config.ProvisionerConfig["backup"].(map[string]any)
	if !ok {
		return errors.New("backup configuration not found in multigres.yaml")
	}

	backupType, _ := provisionerConfig["type"].(string)
	if backupType != "s3" {
		return fmt.Errorf("cluster is not configured for S3 backups (backup type: %s)", backupType)
	}

	// Get S3 config
	s3Config, ok := provisionerConfig["s3"].(map[string]any)
	if !ok {
		return errors.New("S3 configuration not found in backup config")
	}

	// Check if using env credentials (can be string or bool)
	useEnvCreds := false
	if val, ok := s3Config["use-env-credentials"].(bool); ok {
		useEnvCreds = val
	} else if val, ok := s3Config["use-env-credentials"].(string); ok {
		useEnvCreds = (val == "true")
	}

	if !useEnvCreds {
		return errors.New("cluster is not configured to use environment credentials (s3-use-env-credentials: false)")
	}

	if err := writeSidecarCredentials(config.ProvisionerConfig, configFile); err != nil {
		return err
	}
	fmt.Println("Credentials refreshed successfully. New pgBackRest commands use the updated files.")
	return nil
}

// Init seeds credentials in the layout it just generated. Refresh passes the
// selected YAML so it can resolve and check existing targets before writing.
func writeSidecarCredentials(config map[string]any, configFile string) error {
	creds, err := s3tools.ReadCredentialsFromEnv()
	if err != nil {
		return err
	}
	cells, _ := config["cells"].(map[string]any)
	if len(cells) == 0 {
		return errors.New("no configured poolers for sidecar credentials")
	}
	targets := make(map[string]local.PgBackRestdPaths, len(cells))
	for name, cell := range cells {
		services, _ := cell.(map[string]any)
		pgctld, _ := services["pgctld"].(map[string]any)
		dir, _ := pgctld["pooler-dir"].(string)
		if configFile != "" && dir != "" && !filepath.IsAbs(dir) {
			// Generated pooler paths already include the configured root prefix.
			// Keep the path relative to that root, not to the refresh cwd.
			root, _ := config["root-working-dir"].(string)
			rel, err := filepath.Rel(root, dir)
			if err != nil || root == "" {
				return fmt.Errorf("cell %s: cannot anchor relative pgctld pooler directory to multigres.yaml", name)
			}
			dir = filepath.Join(filepath.Dir(configFile), rel)
		}
		if dir == "" {
			return fmt.Errorf("cell %s pgctld pooler directory: pooler directory is empty", name)
		}
		dir, err := filepath.Abs(dir)
		if err != nil {
			return fmt.Errorf("cell %s pgctld pooler directory: %w", name, err)
		}
		paths := local.NewPgBackRestdPaths(dir)
		if configFile != "" {
			info, err := os.Stat(paths.S3KeyDir)
			if err != nil {
				return fmt.Errorf("cell %s sidecar credential directory: %w", name, err)
			}
			if !info.IsDir() {
				return fmt.Errorf("cell %s sidecar credential path %q is not a directory", name, paths.S3KeyDir)
			}
		}
		targets[name] = paths
	}
	for name, paths := range targets {
		if err := paths.WriteS3Keys(creds.AccessKey, creds.SecretKey, creds.SessionToken); err != nil {
			return fmt.Errorf("write sidecar credentials for cell %s: %w", name, err)
		}
	}
	return nil
}
