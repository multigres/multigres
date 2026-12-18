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
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/multigres/multigres/go/common/backup/s3access"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/provisioner"
	s3tools "github.com/multigres/multigres/go/tools/s3"
	"github.com/multigres/multigres/go/tools/viperutil"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

// initCmd holds the init command configuration
type initCmd struct {
	provisioner    viperutil.Value[string]
	topology       viperutil.Value[string]
	backupPath     viperutil.Value[string]
	backupURL      viperutil.Value[string]
	region         viperutil.Value[string]
	encryptBackups viperutil.Value[bool]
	s3Endpoint     viperutil.Value[string]
	s3CAFile       viperutil.Value[string]
	s3SkipTLS      viperutil.Value[bool]
}

// getConfigPaths returns the list of config paths.
func getConfigPaths(cmd *cobra.Command) ([]string, error) {
	configPaths, err := cmd.Flags().GetStringSlice("config-path")
	if err != nil {
		return nil, fmt.Errorf("failed to get config-path flag: %w", err)
	}
	if len(configPaths) == 0 {
		return nil, errors.New("no config paths specified")
	}

	return configPaths, nil
}

// buildConfigFromFlags creates a MultigresConfig based on command flags
func (icmd *initCmd) buildConfigFromFlags(cmd *cobra.Command, configPaths []string) (*MultigresConfig, error) {
	provisionerName := icmd.provisioner.Get()

	// Parse and validate backup configuration
	backupConfig, err := icmd.buildBackupConfig(configPaths)
	if err != nil {
		return nil, err
	}

	// DefaultConfig's options map carries backup settings and the topology
	// choice together — both are just named options the provisioner reads,
	// not separate mechanisms.
	if topology := icmd.topology.Get(); topology != "" {
		if topology != constants.ServiceMinigres {
			return nil, fmt.Errorf("unknown --topology %q (supported: %q, or omit for the default multi-process topology)", topology, constants.ServiceMinigres)
		}
		backupConfig["topology"] = topology
	}

	// Get the provisioner instance
	p, err := provisioner.GetProvisioner(provisionerName)
	if err != nil {
		return nil, fmt.Errorf("failed to get provisioner '%s': %w", provisionerName, err)
	}

	defaultConfig := p.DefaultConfig(configPaths, backupConfig)

	return &MultigresConfig{
		Provisioner:       provisionerName,
		ProvisionerConfig: defaultConfig,
	}, nil
}

// buildBackupConfig reads backup flags and builds config map
func (icmd *initCmd) buildBackupConfig(configPaths []string) (map[string]string, error) {
	backupURL := icmd.backupURL.Get()
	encryptBackups := icmd.encryptBackups.Get()

	// If no backup URL, use local backups
	if backupURL == "" {
		config := map[string]string{"type": "local"}
		backupPath := icmd.backupPath.Get()
		if backupPath != "" {
			config["path"] = backupPath
		}
		if encryptBackups {
			config["encrypt"] = "true"
		}
		return config, nil
	}

	// Parse S3 URL
	bucket, keyPrefix, err := parseBackupURL(backupURL)
	if err != nil {
		return nil, err
	}

	region := icmd.region.Get()

	// Validate region requirement
	if region == "" {
		return nil, fmt.Errorf("--region required for S3 backups\nExample: --backup-url=%s --region=us-east-1", backupURL)
	}

	// Generate timestamped prefix
	timestamp := time.Now().UTC().Format("20060102-150405")
	if keyPrefix == "" {
		keyPrefix = "backups/"
	}
	timestampedPrefix := keyPrefix + timestamp + "/"

	config := map[string]string{
		"type":                   "s3",
		"s3-bucket":              bucket,
		"s3-region":              region,
		"s3-key-prefix":          timestampedPrefix,
		"s3-use-env-credentials": "true",
	}
	if encryptBackups {
		config["encrypt"] = "true"
	}

	// A self-hosted S3 service: where it is, and how its certificate is
	// verified. The sidecar reads the CA file by this path, so it is stored
	// absolute.
	endpoint := icmd.s3Endpoint.Get()
	caFile := icmd.s3CAFile.Get()
	skipTLSVerify := icmd.s3SkipTLS.Get()
	if caFile != "" && skipTLSVerify {
		return nil, errors.New("--s3-ca-file and --s3-skip-tls-verify cannot be combined: a CA has no effect when the certificate is not verified")
	}
	if err := s3access.ValidateEndpoint(endpoint); err != nil {
		return nil, fmt.Errorf("--s3-endpoint: %w", err)
	}
	if endpoint != "" {
		config["s3-endpoint"] = endpoint
	}
	if caFile != "" {
		abs, err := filepath.Abs(caFile)
		if err != nil {
			return nil, fmt.Errorf("--s3-ca-file: %w", err)
		}
		caFile = abs
		config["s3-ca-file"] = caFile
	}
	if skipTLSVerify {
		config["s3-skip-tls-verify"] = "true"
		fmt.Println("WARNING: --s3-skip-tls-verify: the S3 server identity will not be verified. Prefer --s3-ca-file.")
	}

	fmt.Printf("Generated S3 backup prefix: %s\n", timestampedPrefix)

	// Validate credentials and S3 access
	creds, err := s3tools.ReadCredentialsFromEnv()
	if err != nil {
		return nil, fmt.Errorf("AWS credentials not found in environment variables: %w\nSet these environment variables:\n  export AWS_ACCESS_KEY_ID=your-key-id\n  export AWS_SECRET_ACCESS_KEY=your-secret-key\n  export AWS_SESSION_TOKEN=your-token  # Optional", err)
	}
	accessKey := creds.AccessKey
	secretKey := creds.SecretKey
	sessionToken := creds.SessionToken

	fmt.Println("AWS credentials detected in environment ✓")
	fmt.Println("Validating S3 access...")

	//nolint:gocritic // CLI entry point, no parent context available
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = s3access.ValidateAccess(ctx, s3access.ValidationConfig{
		Bucket:        bucket,
		Region:        region,
		Endpoint:      endpoint,
		KeyPrefix:     timestampedPrefix,
		AccessKey:     accessKey,
		SecretKey:     secretKey,
		SessionToken:  sessionToken,
		CAFile:        caFile,
		SkipTLSVerify: skipTLSVerify,
	})
	if err != nil {
		return nil, fmt.Errorf("S3 validation failed: %w\n\nFix the issue and try again, or run 'multigres cluster check-backup-config' to diagnose", err)
	}

	fmt.Println("✓ S3 backup configuration validated successfully")

	return config, nil
}

// createConfigFile creates and writes the multigres configuration file
func createConfigFile(config *MultigresConfig, configPaths []string) (string, error) {
	// Validate the configuration before writing it
	if err := validateConfig(config); err != nil {
		return "", fmt.Errorf("configuration validation failed: %w", err)
	}

	// Marshal to YAML
	yamlData, err := yaml.Marshal(config)
	if err != nil {
		return "", fmt.Errorf("failed to marshal config to YAML: %w", err)
	}

	// Determine config file path - use the first config path
	configDir := configPaths[0]
	configFile := filepath.Join(configDir, "multigres.yaml")

	// Check if config file already exists
	if _, err := os.Stat(configFile); err == nil {
		return "", fmt.Errorf("config file already exists: %s", configFile)
	}

	// Check if config directory exists
	if _, err := os.Stat(configDir); err != nil {
		if os.IsNotExist(err) {
			fmt.Printf("Creating config directory %s...\n", configDir)
			if err := os.MkdirAll(configDir, 0o755); err != nil {
				return "", fmt.Errorf("failed to create config directory %s: %w", configDir, err)
			}
		} else {
			return "", fmt.Errorf("failed to access config directory %s: %w", configDir, err)
		}
	}

	// Print the generated configuration
	fmt.Println("\nGenerated configuration:")
	fmt.Println("======================")
	fmt.Print(string(yamlData))

	// Write config file
	if err := os.WriteFile(configFile, yamlData, 0o644); err != nil {
		return "", fmt.Errorf("failed to write config file %s: %w", configFile, err)
	}

	return configFile, nil
}

// runInit handles the initialization of a multigres cluster configuration
func (icmd *initCmd) runInit(cmd *cobra.Command, args []string) error {
	configPaths, err := getConfigPaths(cmd)
	if err != nil {
		return err
	}

	fmt.Println("Initializing Multigres cluster configuration...")

	// Build configuration from flags
	config, err := icmd.buildConfigFromFlags(cmd, configPaths)
	if err != nil {
		return err
	}

	// Create and write config file
	configFile, err := createConfigFile(config, configPaths)
	if err != nil {
		return err
	}

	if icmd.backupURL.Get() != "" {
		if err := writeSidecarCredentials(config.ProvisionerConfig, ""); err != nil {
			return err
		}
	}

	fmt.Printf("Created configuration file: %s\n", configFile)
	fmt.Println("Cluster configuration created successfully!")
	return nil
}

// validateConfig validates the configuration using the appropriate provisioner
func validateConfig(config *MultigresConfig) error {
	// Get the provisioner instance
	p, err := provisioner.GetProvisioner(config.Provisioner)
	if err != nil {
		return fmt.Errorf("failed to get provisioner '%s': %w", config.Provisioner, err)
	}

	// Validate the provisioner-specific configuration
	if err := p.ValidateConfig(config.ProvisionerConfig); err != nil {
		return fmt.Errorf("provisioner validation failed: %w", err)
	}

	return nil
}

// AddInitCommand adds the init subcommand to the cluster command
func AddInitCommand(clusterCmd *cobra.Command) {
	reg := viperutil.NewRegistry()

	icmd := &initCmd{
		provisioner: viperutil.Configure(reg, "provisioner", viperutil.Options[string]{
			Default:  "local",
			FlagName: "provisioner",
			Dynamic:  false,
		}),
		topology: viperutil.Configure(reg, "topology", viperutil.Options[string]{
			Default:  "",
			FlagName: "topology",
			Dynamic:  false,
		}),
		backupPath: viperutil.Configure(reg, "backup-path", viperutil.Options[string]{
			Default:  "",
			FlagName: "backup-path",
			Dynamic:  false,
		}),
		backupURL: viperutil.Configure(reg, "backup-url", viperutil.Options[string]{
			Default:  "",
			FlagName: "backup-url",
			Dynamic:  false,
		}),
		region: viperutil.Configure(reg, "region", viperutil.Options[string]{
			Default:  "",
			FlagName: "region",
			Dynamic:  false,
		}),
		encryptBackups: viperutil.Configure(reg, "encrypt-backups", viperutil.Options[bool]{
			Default:  false,
			FlagName: "encrypt-backups",
			Dynamic:  false,
		}),
		s3Endpoint: viperutil.Configure(reg, "s3-endpoint", viperutil.Options[string]{
			Default:  "",
			FlagName: "s3-endpoint",
			Dynamic:  false,
		}),
		s3CAFile: viperutil.Configure(reg, "s3-ca-file", viperutil.Options[string]{
			Default:  "",
			FlagName: "s3-ca-file",
			Dynamic:  false,
		}),
		s3SkipTLS: viperutil.Configure(reg, "s3-skip-tls-verify", viperutil.Options[bool]{
			Default:  false,
			FlagName: "s3-skip-tls-verify",
			Dynamic:  false,
		}),
	}

	cmd := &cobra.Command{
		Use:   "init",
		Short: "Initialize a local cluster configuration",
		Long: `Initialize a new Multigres cluster configuration for local development.

Currently, only the 'local' provisioner is supported. This creates a multi-cell
cluster configuration on a single machine that can be started with 'multigres cluster start'.

By default this generates the classic multi-process topology (separate
multigateway, multipooler and multiorch services across 3 cells). Pass
--topology minigres to generate a single-cell topology running one minigres
process (gateway and pooler combined, no multiorch) instead — see
docs/general/minigres.md for what Minigres is and its known limitations.

The cluster can be configured with either local filesystem backups or S3-compatible
backups (including AWS S3, s3mock for testing, etc.). Backups can optionally be
encrypted client-side with --encrypt-backups.

S3 Backup Examples:
  # AWS S3
  multigres cluster init --backup-url=s3://my-bucket/backups/ --region=us-east-1

  # Self-hosted S3 (MinIO, Garage, RustFS, Ceph RGW) behind a private CA or
  # with a self-signed certificate
  multigres cluster init --backup-url=s3://my-bucket/backups/ --region=us-east-1 \
    --s3-endpoint=https://s3.internal.example:9000 --s3-ca-file=/etc/ssl/private-ca.pem

  # Encrypted local backups
  multigres cluster init --encrypt-backups`,
		RunE: icmd.runInit,
	}

	cmd.Flags().String("provisioner", icmd.provisioner.Default(), "Provisioner to use (only 'local' is supported)")
	cmd.Flags().String("topology", icmd.topology.Default(), "Cluster topology: omit for the default multi-process topology, or 'minigres' for a single-cell minigres topology")
	cmd.Flags().String("backup-path", icmd.backupPath.Default(), "Path for local backups (defaults to {configDir}/data/backups)")
	cmd.Flags().String("backup-url", icmd.backupURL.Default(), "S3 backup URL (format: s3://bucket/prefix)")
	cmd.Flags().String("region", icmd.region.Default(), "AWS region (required for S3 backups)")
	cmd.Flags().Bool("encrypt-backups", icmd.encryptBackups.Default(), "Encrypt backups client-side: the cluster generates a cipher key file and encrypts the initial repository at stanza creation")

	cmd.Flags().String("s3-endpoint", icmd.s3Endpoint.Default(), "HTTPS URL or host[:port] of a self-hosted S3 service (default: AWS S3)")
	cmd.Flags().String("s3-ca-file", icmd.s3CAFile.Default(), "PEM file of the certificate authorities that verify the S3 endpoint's TLS certificate, in place of the system trust store; a self-signed server certificate works as its own CA")
	cmd.Flags().Bool("s3-skip-tls-verify", icmd.s3SkipTLS.Default(), "Do not verify the S3 endpoint's TLS certificate (insecure; prefer --s3-ca-file)")

	viperutil.BindFlags(cmd.Flags(), icmd.provisioner, icmd.topology, icmd.backupPath,
		icmd.backupURL, icmd.region, icmd.encryptBackups, icmd.s3Endpoint, icmd.s3CAFile, icmd.s3SkipTLS)

	clusterCmd.AddCommand(cmd)
}
