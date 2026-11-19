// Copyright 2025 Supabase, Inc.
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

package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/multigres/multigres/config"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/pgsecret"
	"github.com/multigres/multigres/go/common/removedflags"
	"github.com/multigres/multigres/go/common/servenv"
	"github.com/multigres/multigres/go/services/pgctld"
	"github.com/multigres/multigres/go/tools/telemetry"
	"github.com/multigres/multigres/go/tools/viperutil"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// skipTelemetryAnnotation, when set to "true" in a (sub)command's
// Annotations, opts it out of root's telemetry init/shutdown.
// Used by restore-wrapper, which postgres invokes once per WAL
// segment during catch-up and which isn't itself instrumented,
// so the OpenTelemetry lifecycle overhead buys nothing there.
const skipTelemetryAnnotation = "skip-telemetry"

// PgCtlCommand holds the configuration for pgctld commands.
// This contains all flags and information necessary to run any pgctld command.
type PgCtlCommand struct {
	reg            *viperutil.Registry
	pgDatabase     viperutil.Value[string]
	pgUser         viperutil.Value[string]
	pgPassword     viperutil.Value[string]
	pgPasswordFile viperutil.Value[string]
	// flagSet is the persistent flag set, saved during GetRootCommand so
	// GetPostgresPassword can use pflag.Flag.Changed to distinguish "flag
	// explicitly set" from "flag at default value".
	flagSet            *pflag.FlagSet
	poolerDir          viperutil.Value[string]
	timeout            viperutil.Value[int]
	pgPort             viperutil.Value[int]
	pgListenAddresses  viperutil.Value[string]
	pgHbaTemplate      viperutil.Value[string]
	postgresConfigTmpl viperutil.Value[string]
	pgInitdbArgs       viperutil.Value[string]
	pgInitdbSQLFiles   viperutil.Value[[]string]
	pgInitdbSQLDirs    viperutil.Value[[]string]
	pgInitdbExtraConf  viperutil.Value[[]string]
	pgInitSecretsFile  viperutil.Value[string]

	vc        *viperutil.ViperConfig
	lg        *servenv.Logger
	telemetry *telemetry.Telemetry
}

// GetRootCommand creates and returns the root command for pgctld with all subcommands
func GetRootCommand() (*cobra.Command, *PgCtlCommand) {
	telemetry := telemetry.NewTelemetry()
	reg := viperutil.NewRegistry()
	// The removed pgBackRest settings were config file keys as well as flags:
	// loading a config file that sets one fails.
	reg.SetConfigPreparer(func(settings map[string]any) (map[string]any, error) {
		return nil, removedflags.CheckConfig(settings, constants.ServicePgctld, removedflags.PgctldServer)
	})
	pc := &PgCtlCommand{
		reg: reg,
		pgDatabase: viperutil.Configure(reg, "pg-database", viperutil.Options[string]{
			Default:  constants.DefaultPostgresDatabase,
			FlagName: "pg-database",
			EnvVars:  []string{constants.PgDatabaseEnvVar},
			Dynamic:  false,
		}),
		pgUser: viperutil.Configure(reg, "pg-user", viperutil.Options[string]{
			Default:  constants.DefaultPostgresUser,
			FlagName: "pg-user",
			EnvVars:  []string{constants.PgUserEnvVar},
			Dynamic:  false,
		}),
		pgPassword: viperutil.Configure(reg, "pg-password", viperutil.Options[string]{
			Default: "",
			EnvVars: []string{constants.PgPasswordEnvVar},
			Dynamic: false,
			// No FlagName — env var only, no CLI flag
		}),
		pgPasswordFile: viperutil.Configure(reg, "pg-password-file", viperutil.Options[string]{
			Default:  "",
			FlagName: "pg-password-file",
			EnvVars:  []string{constants.PgPasswordFileEnvVar},
			Dynamic:  false,
		}),
		timeout: viperutil.Configure(reg, "timeout", viperutil.Options[int]{
			Default:  30,
			FlagName: "timeout",
			Dynamic:  false,
		}),
		poolerDir: viperutil.Configure(reg, "pooler-dir", viperutil.Options[string]{
			Default:  "",
			FlagName: "pooler-dir",
			Dynamic:  false,
		}),
		pgPort: viperutil.Configure(reg, "pg-port", viperutil.Options[int]{
			Default:  5432,
			FlagName: "pg-port",
			Dynamic:  false,
		}),
		pgListenAddresses: viperutil.Configure(reg, "pg-listen-addresses", viperutil.Options[string]{
			Default:  "*",
			FlagName: "pg-listen-addresses",
			Dynamic:  false,
		}),
		pgHbaTemplate: viperutil.Configure(reg, "pg-hba-template", viperutil.Options[string]{
			Default:  "",
			FlagName: "pg-hba-template",
			Dynamic:  false,
		}),
		postgresConfigTmpl: viperutil.Configure(reg, "postgres-config-template", viperutil.Options[string]{
			Default:  "",
			FlagName: "postgres-config-template",
			EnvVars:  []string{constants.PgConfigTemplateEnvVar},
			Dynamic:  false,
		}),
		pgInitdbArgs: viperutil.Configure(reg, "pg-initdb-args", viperutil.Options[string]{
			Default:  "",
			FlagName: "pg-initdb-args",
			EnvVars:  []string{constants.PgInitdbArgsEnvVar},
			Dynamic:  false,
		}),
		pgInitdbSQLFiles: viperutil.Configure(reg, "pg-initdb-sql-files", viperutil.Options[[]string]{
			Default:  []string{},
			FlagName: "pg-initdb-sql-files",
			EnvVars:  []string{constants.PgInitdbSQLFilesEnvVar},
			Dynamic:  false,
		}),
		pgInitdbSQLDirs: viperutil.Configure(reg, "pg-initdb-sql-dirs", viperutil.Options[[]string]{
			Default:  []string{},
			FlagName: "pg-initdb-sql-dirs",
			EnvVars:  []string{constants.PgInitdbSQLDirsEnvVar},
			Dynamic:  false,
		}),
		pgInitdbExtraConf: viperutil.Configure(reg, "pg-initdb-extra-conf", viperutil.Options[[]string]{
			Default:  []string{},
			FlagName: "pg-initdb-extra-conf",
			EnvVars:  []string{constants.PgInitdbExtraConfEnvVar},
			Dynamic:  false,
		}),
		pgInitSecretsFile: viperutil.Configure(reg, "pg-init-secrets-file", viperutil.Options[string]{
			Default:  "",
			FlagName: "pg-init-secrets-file",
			EnvVars:  []string{constants.PgInitSecretsFileEnvVar},
			Dynamic:  false,
		}),
		vc:        viperutil.NewViperConfig(reg),
		lg:        servenv.NewLogger(reg, telemetry),
		telemetry: telemetry,
	}

	var span trace.Span

	root := &cobra.Command{
		Use:   constants.ServicePgctld,
		Short: "PostgreSQL control daemon for Multigres",
		Long: `pgctld manages PostgreSQL server instances within the Multigres cluster.
It provides lifecycle management including start, stop, restart, and configuration
management for PostgreSQL servers.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) != 0 {
				return fmt.Errorf("unknown command %q", args[0])
			}
			return cmd.Help()
		},
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			// Flags parsed successfully at this point — suppress usage for any subsequent
			// runtime errors so the error message is not buried under the usage text.
			cmd.Root().SilenceUsage = true
			// First, before logging or telemetry are set up: a pod that passes a
			// removed pgBackRest flag has no sidecar and must not start.
			if err := removedflags.Check(cmd.Flags(), constants.ServicePgctld, removedflags.PgctldServer); err != nil {
				return err
			}
			pc.lg.SetupLogging()
			if cmd.Annotations[skipTelemetryAnnotation] == "true" {
				return nil
			}
			// Initialize telemetry for CLI commands (server command will re-initialize via ServEnv.Init)
			var err error
			if span, err = pc.telemetry.InitForCommand(cmd, constants.ServicePgctld, cmd.Use != "server" /* startSpan */); err != nil {
				return fmt.Errorf("failed to initialize OpenTelemetry: %w", err)
			}

			return nil
		},
		PersistentPostRunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Annotations[skipTelemetryAnnotation] == "true" {
				return nil
			}
			span.End()

			// Shutdown OpenTelemetry to flush all pending spans
			// For server command, this runs after the server has shut down
			ctx, cancel := context.WithTimeout(cmd.Context(), 5*time.Second)
			defer cancel()
			if err := pc.telemetry.ShutdownTelemetry(ctx); err != nil {
				return fmt.Errorf("failed to shutdown OpenTelemetry: %w", err)
			}
			return nil
		},
	}

	root.PersistentFlags().StringP("pg-database", "D", pc.pgDatabase.Default(), "PostgreSQL database name (overrides "+constants.PgDatabaseEnvVar+" env var)")
	root.PersistentFlags().StringP("pg-user", "U", pc.pgUser.Default(), "PostgreSQL username (overrides "+constants.PgUserEnvVar+" env var)")
	root.PersistentFlags().IntP("timeout", "t", pc.timeout.Default(), "Operation timeout in seconds")
	root.PersistentFlags().String("pooler-dir", pc.poolerDir.Default(), "The directory to multipooler data")
	root.PersistentFlags().IntP("pg-port", "p", pc.pgPort.Default(), "PostgreSQL port")
	root.PersistentFlags().String("pg-listen-addresses", pc.pgListenAddresses.Default(), "PostgreSQL listen addresses")
	root.PersistentFlags().String("pg-hba-template", pc.pgHbaTemplate.Default(), "Path to custom pg_hba.conf template file")
	root.PersistentFlags().String("postgres-config-template", pc.postgresConfigTmpl.Default(), "Path to custom postgresql.conf template file (overrides "+constants.PgConfigTemplateEnvVar+" env var)")
	root.PersistentFlags().String("pg-password-file", pc.pgPasswordFile.Default(), "Path to a file containing the PostgreSQL password (plaintext, docker-library/postgres convention). Takes precedence over "+constants.PgPasswordEnvVar+". Also reads "+constants.PgPasswordFileEnvVar+" env var.")
	root.PersistentFlags().String("pg-initdb-args", pc.pgInitdbArgs.Default(), "Extra arguments passed to initdb (overrides "+constants.PgInitdbArgsEnvVar+" env var)")
	root.PersistentFlags().StringSlice("pg-initdb-sql-files", pc.pgInitdbSQLFiles.Default(), "Path to an .sql file to run against the target database after data directory initialization. Repeat the flag to run multiple files in order (overrides "+constants.PgInitdbSQLFilesEnvVar+" env var).")
	root.PersistentFlags().StringSlice("pg-initdb-sql-dirs", pc.pgInitdbSQLDirs.Default(), "Directory of .sql files to run after initdb, in role:path format. Files run in lexicographic order under SET SESSION AUTHORIZATION <role>. Repeat for multiple directories (overrides "+constants.PgInitdbSQLDirsEnvVar+" env var).")
	root.PersistentFlags().StringSlice("pg-initdb-extra-conf", pc.pgInitdbExtraConf.Default(), "Path to a postgresql.conf snippet live-included (via include_if_exists) at the end of the generated config. The file is re-read on every start and reload, so edits to it take effect on restart. Repeat the flag to include multiple files in order; postgres applies last-write-wins (overrides "+constants.PgInitdbExtraConfEnvVar+" env var).")
	root.PersistentFlags().String("pg-init-secrets-file", pc.pgInitSecretsFile.Default(), "Path to a JSON file of per-project day-0 state (role passwords/verifiers and database settings) applied during the transient init phase, after init SQL runs. See init_secrets.go for the format (overrides "+constants.PgInitSecretsFileEnvVar+" env var).")

	// Backwards-compat alias: --init-db-sql-file → --pg-initdb-sql-files.
	// Remove once downstream users have migrated.
	root.SetGlobalNormalizationFunc(func(_ *pflag.FlagSet, name string) pflag.NormalizedName {
		if name == "init-db-sql-file" {
			name = "pg-initdb-sql-files"
		}
		return pflag.NormalizedName(name)
	})

	pc.vc.RegisterFlags(root.PersistentFlags())
	pc.lg.RegisterFlags(root.PersistentFlags())

	viperutil.BindFlags(root.PersistentFlags(),
		pc.pgDatabase,
		pc.pgUser,
		pc.pgPassword,
		pc.pgPasswordFile,
		pc.timeout,
		pc.poolerDir,
		pc.pgPort,
		pc.pgListenAddresses,
		pc.pgHbaTemplate,
		pc.postgresConfigTmpl,
		pc.pgInitdbArgs,
		pc.pgInitdbSQLFiles,
		pc.pgInitdbSQLDirs,
		pc.pgInitdbExtraConf,
		pc.pgInitSecretsFile,
	)

	// Save the persistent flag set so GetPostgresPassword can use
	// pflag.Flag.Changed to distinguish "flag explicitly set" from
	// "flag at default value".
	pc.flagSet = root.PersistentFlags()

	// Add all subcommands
	AddServerCommand(root, pc)
	AddInitCommand(root, pc)
	AddStartCommand(root, pc)
	AddStopCommand(root, pc)
	AddRestartCommand(root, pc)
	AddStatusCommand(root, pc)
	AddVersionCommand(root, pc)
	AddReloadCommand(root, pc)
	AddRestoreWrapperCommand(root)

	return root, pc
}

// validateGlobalFlags validates required global flags for all pgctld commands
func (pc *PgCtlCommand) validateGlobalFlags(_ *cobra.Command, _ []string) error {
	// Validate pooler-dir is required and non-empty for all commands
	poolerDir := pc.GetPoolerDir()
	if poolerDir == "" {
		return errors.New("pooler-dir needs to be set")
	}

	if os.Getenv(constants.PgDataDirEnvVar) == "" {
		return fmt.Errorf("%s environment variable is required", constants.PgDataDirEnvVar)
	}

	// If pg-hba-template is specified, read and replace the default template
	pgHbaTemplatePath := pc.pgHbaTemplate.Get()
	if pgHbaTemplatePath != "" {
		contents, err := os.ReadFile(pgHbaTemplatePath)
		if err != nil {
			return fmt.Errorf("failed to read pg-hba-template file %s: %w", pgHbaTemplatePath, err)
		}
		config.PostgresHbaDefaultTmpl = string(contents)
		pc.GetLogger().Info("replaced default pg_hba.conf template", "path", pgHbaTemplatePath)
	}

	// If postgres-config-template is specified, read and replace the default template
	postgresConfigTemplatePath := pc.postgresConfigTmpl.Get()
	if postgresConfigTemplatePath != "" {
		contents, err := os.ReadFile(postgresConfigTemplatePath)
		if err != nil {
			return fmt.Errorf("failed to read postgres-config-template file %s: %w", postgresConfigTemplatePath, err)
		}
		config.PostgresConfigDefaultTmpl = string(contents)
		pc.GetLogger().Info("replaced default postgresql.conf template", "path", postgresConfigTemplatePath)
	}

	return nil
}

// GetLogger returns the configured logger instance
func (pc *PgCtlCommand) GetLogger() *slog.Logger {
	return pc.lg.GetLogger()
}

// PasswordSource describes where GetPostgresPassword resolved the password
// from. Used in log lines so tests and operators can confirm which input was
// consumed without exposing the password itself.
type PasswordSource string

const (
	PasswordSourceNone PasswordSource = "none"
	PasswordSourceFile PasswordSource = "POSTGRES_PASSWORD_FILE" //nolint:gosec // env var name, not a credential
	PasswordSourceEnv  PasswordSource = "POSTGRES_PASSWORD"      //nolint:gosec // env var name, not a credential
)

// buildServiceConfig assembles a PgCtldServiceConfig from this command's
// resolved flags / env vars. Shared between the `server` and `init`
// subcommands so they construct identical configs and stay in sync as
// fields are added. Returns an error from GetPostgresPassword unchanged so
// callers can surface a CLI error.
func (pc *PgCtlCommand) buildServiceConfig() (PgCtldServiceConfig, error) {
	password, passwordSource, passwordFile, err := pc.GetPostgresPassword()
	if err != nil {
		return PgCtldServiceConfig{}, err
	}
	return PgCtldServiceConfig{
		Port:                 pc.pgPort.Get(),
		User:                 pc.pgUser.Get(),
		Database:             pc.pgDatabase.Get(),
		Password:             password,
		PasswordSource:       passwordSource,
		PasswordFile:         passwordFile,
		InitdbArgs:           pc.pgInitdbArgs.Get(),
		InitdbSQLFiles:       pc.pgInitdbSQLFiles.Get(),
		InitdbSQLDirs:        pc.pgInitdbSQLDirs.Get(),
		InitdbExtraConfFiles: pc.pgInitdbExtraConf.Get(),
		InitSecretsFile:      pc.pgInitSecretsFile.Get(),
	}, nil
}

// GetPostgresPassword resolves the postgres superuser password and reports
// which source it came from. Sources are tried in order:
//
//  1. --pg-password-file flag / POSTGRES_PASSWORD_FILE env, if the file exists
//     and has non-empty content. Returns PasswordSourceFile and the file path
//     so downstream code (initdb --pwfile) can read it directly.
//  2. POSTGRES_PASSWORD env, if set to a non-empty value. Returns
//     PasswordSourceEnv.
//
// Two independent inputs are considered, in strict precedence order — once
// a higher-precedence input is "explicitly set" it is authoritative and
// lower-precedence inputs are NOT consulted, even when the higher-precedence
// value turns out to be empty (those empty cases become errors instead of
// fallthroughs):
//
//  1. File path: --pg-password-file flag (Changed), or POSTGRES_PASSWORD_FILE
//     env (LookupEnv).
//     - Path explicitly empty                  → error.
//     - Path set, file content empty           → error.
//     - Path set, file content non-empty       → use it, source=File.
//  2. Env var: POSTGRES_PASSWORD (LookupEnv).
//     - Env set to empty                       → error.
//     - Env set to non-empty                   → use it, source=Env.
//
// Reached the end with no input explicitly set: error "not configured".
// pgctld does not expose a --pg-password flag, so the "option" row from the
// multipooler resolver does not apply here. "Explicitly set" uses
// os.LookupEnv and pflag.Flag.Changed to detect operator intent — viperutil
// collapses unset and empty into the same "" via os.Getenv.
func (pc *PgCtlCommand) GetPostgresPassword() (password string, source PasswordSource, file string, err error) {
	// File path: flag or env.
	if path, explicit, isEmpty := pc.passwordFileExplicit(); explicit {
		if isEmpty {
			return "", PasswordSourceNone, "", errors.New("postgres password file path is set to the empty string; unset it or provide a path")
		}
		pw, err := pgsecret.ReadPasswordFile(path)
		if err != nil {
			return "", PasswordSourceNone, "", err
		}
		if pw == "" {
			return "", PasswordSourceNone, "", fmt.Errorf("postgres password file %q is empty", path)
		}
		return pw, PasswordSourceFile, path, nil
	}
	// Env var: POSTGRES_PASSWORD.
	if v, ok := os.LookupEnv(constants.PgPasswordEnvVar); ok {
		if v == "" {
			return "", PasswordSourceNone, "", fmt.Errorf("env var %s is set to the empty string; unset it or provide a non-empty password", constants.PgPasswordEnvVar)
		}
		return v, PasswordSourceEnv, "", nil
	}
	return "", PasswordSourceNone, "", errors.New("postgres password must be set via POSTGRES_PASSWORD, POSTGRES_PASSWORD_FILE, or --pg-password-file")
}

// passwordFileExplicit reports whether the file-path input was explicitly
// set (via --pg-password-file or POSTGRES_PASSWORD_FILE) and whether the
// resulting path is the empty string. It does NOT consider viperutil
// defaults — pflag.Flag.Changed and os.LookupEnv are the source of truth.
func (pc *PgCtlCommand) passwordFileExplicit() (path string, explicit, isEmpty bool) {
	if pc.flagSet != nil {
		if flag := pc.flagSet.Lookup("pg-password-file"); flag != nil && flag.Changed {
			v := flag.Value.String()
			return v, true, v == ""
		}
	}
	if v, ok := os.LookupEnv(constants.PgPasswordFileEnvVar); ok {
		return v, true, v == ""
	}
	return "", false, false
}

// GetPoolerDir returns the configured pooler directory as an absolute path
func (pc *PgCtlCommand) GetPoolerDir() string {
	poolerDir := pc.poolerDir.Get()
	if poolerDir == "" {
		return ""
	}

	absPath, err := pgctld.ExpandToAbsolutePath(poolerDir)
	if err != nil {
		// If we can't expand the path, return the original to avoid breaking existing behavior
		// This should rarely happen in practice
		return poolerDir
	}

	return absPath
}

// validateInitialized validates that the PostgreSQL data directory has been initialized
// This should be called by all commands except 'init'
func (pc *PgCtlCommand) validateInitialized(cmd *cobra.Command, args []string) error {
	// First run the standard global validation
	if err := pc.validateGlobalFlags(cmd, args); err != nil {
		return err
	}

	// Check if data directory is initialized
	if !pgctld.IsDataDirInitialized() {
		dataDir := pgctld.PostgresDataDir()
		return fmt.Errorf("data directory not initialized: %s. Run 'pgctld init' first", dataDir)
	}

	return nil
}
