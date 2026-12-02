// Copyright 2025 Supabase, Inc.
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
	"fmt"
	"os"
	"path/filepath"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/provisioner/local/ports"
	"github.com/multigres/multigres/go/tools/stringutil"

	"gopkg.in/yaml.v3"
)

// BackupConfig holds backup configuration (local or S3)
type BackupConfig struct {
	Type  string       `yaml:"type"` // "local", "s3", "azure", etc.
	Local *LocalBackup `yaml:"local,omitempty"`
	S3    *S3Backup    `yaml:"s3,omitempty"`
	// Encrypt requires client-side backup encryption. When true the provisioner
	// generates a cipher key file (if absent) and supplies it to every sidecar, so the initial repository is encrypted at
	// stanza creation. Applies to both local and S3 backups.
	Encrypt bool `yaml:"encrypt,omitempty"`
	// CipherKeyFile is the path to the JSON cipher key file mapping repository
	// generation to passphrase ({"1": "<passphrase>"}). Only the path lives in
	// config; the passphrase itself stays in the referenced file. Defaults to
	// <root-working-dir>/pgbackrest-cipher-keys.json. Meaningful only when
	// Encrypt is true.
	CipherKeyFile string `yaml:"cipher-key-file,omitempty"`
}

// LocalBackup holds filesystem backup configuration
type LocalBackup struct {
	Path string `yaml:"path"`
}

// S3Backup holds S3 backup configuration
type S3Backup struct {
	CAFile            string `yaml:"ca-file,omitempty"`
	SkipTLSVerify     bool   `yaml:"skip-tls-verify,omitempty"`
	Bucket            string `yaml:"bucket"`
	Region            string `yaml:"region"`
	Endpoint          string `yaml:"endpoint,omitempty"`
	KeyPrefix         string `yaml:"key-prefix,omitempty"`
	UseEnvCredentials bool   `yaml:"use-env-credentials,omitempty"`
}

// DefaultCipherKeyFileName is the filename of the backup cipher key file the
// provisioner generates under the root working directory when encryption is
// enabled without an explicit cipher-key-file path.
const DefaultCipherKeyFileName = "pgbackrest-cipher-keys.json"

// CellConfig holds the configuration for a single cell
type CellConfig struct {
	Name     string `yaml:"name"`
	RootPath string `yaml:"root-path"`
}

// TopologyConfig holds the configuration for cluster topology
type TopologyConfig struct {
	GlobalRootPath string       `yaml:"global-root-path"`
	Cells          []CellConfig `yaml:"cells"`
}

// CellServicesConfig holds the service configuration for a specific cell.
// Which of Multigateway/Multipooler/Multiorch/Minigres actually run in a
// given cell is decided purely by which of these have a non-empty Path —
// the same convention validateBinaryPaths and the provisioning fan-out in
// ProvisionDatabase already use. A classic cell populates the first three
// and leaves Minigres zero-valued; a minigres cell populates only Minigres.
// Nothing reads a separate "topology" flag to decide this.
type CellServicesConfig struct {
	Multigateway MultigatewayConfig `yaml:"multigateway,omitempty"`
	Multipooler  MultipoolerConfig  `yaml:"multipooler,omitempty"`
	Multiorch    MultiorchConfig    `yaml:"multiorch,omitempty"`
	Minigres     MinigresConfig     `yaml:"minigres,omitempty"`
	Pgctld       PgctldConfig       `yaml:"pgctld"`
}

// LocalProvisionerConfig represents the typed configuration for the local provisioner
type LocalProvisionerConfig struct {
	RootWorkingDir string                        `yaml:"root-working-dir"`
	DefaultDbName  string                        `yaml:"default-db-name"`
	Backup         BackupConfig                  `yaml:"backup"`
	Etcd           EtcdConfig                    `yaml:"etcd"`
	Topology       TopologyConfig                `yaml:"topology"`
	Multiadmin     MultiadminConfig              `yaml:"multiadmin"`
	Cells          map[string]CellServicesConfig `yaml:"cells,omitempty"`
}

// EtcdConfig holds etcd service configuration
type EtcdConfig struct {
	Version     string `yaml:"version"`
	DataDir     string `yaml:"data-dir"`
	Port        int    `yaml:"port"`                   // Client port
	PeerPort    int    `yaml:"peer-port,omitempty"`    // Optional peer port, defaults to Port+1
	MetricsPort int    `yaml:"metrics-port,omitempty"` // Optional metrics port, defaults to Port+2
}

// MultigatewayConfig holds multigateway service configuration
type MultigatewayConfig struct {
	Path     string `yaml:"path"`
	HttpPort int    `yaml:"http-port"`
	GrpcPort int    `yaml:"grpc-port"`
	PgPort   int    `yaml:"pg-port"`
	LogLevel string `yaml:"log-level"`
}

// MultipoolerConfig holds multipooler service configuration
type MultipoolerConfig struct {
	Path           string `yaml:"path"`
	Database       string `yaml:"database"`
	TableGroup     string `yaml:"table-group"`
	Shard          string `yaml:"shard"`
	ServiceID      string `yaml:"service-id"`
	HttpPort       int    `yaml:"http-port"`
	GrpcPort       int    `yaml:"grpc-port"`
	GRPCSocketFile string `yaml:"grpc-socket-file"` // Unix socket file path for gRPC
	LogLevel       string `yaml:"log-level"`
}

// MinigresConfig holds minigres service configuration. Minigres runs a
// multigateway and a multipooler in one process (docs/general/minigres.md),
// so its config is the union of the fields each half needs, minus the ones
// the combined process doesn't expose (e.g. Multigateway has no separate
// GrpcPort from Multipooler, since there is only one process to address).
type MinigresConfig struct {
	Path       string `yaml:"path"`
	Database   string `yaml:"database"`
	TableGroup string `yaml:"table-group"`
	Shard      string `yaml:"shard"`
	ServiceID  string `yaml:"service-id"`
	HttpPort   int    `yaml:"http-port"`
	GrpcPort   int    `yaml:"grpc-port"`
	PgPort     int    `yaml:"pg-port"`
	LogLevel   string `yaml:"log-level"`
}

// MultiorchConfig holds multiorch service configuration
type MultiorchConfig struct {
	Path                      string `yaml:"path"`
	HttpPort                  int    `yaml:"http-port"`
	GrpcPort                  int    `yaml:"grpc-port"`
	LogLevel                  string `yaml:"log-level"`
	PoolerHealthCheckInterval string `yaml:"pooler-health-check-interval,omitempty"`
	RecoveryCycleInterval     string `yaml:"recovery-cycle-interval,omitempty"`
	// AllowUnsafeInitialCohort lets a shard bootstrap with a cohort that
	// satisfies the durability policy but can't survive losing any single
	// member. Test topologies that only ever provision the bare minimum
	// number of poolers per shard (as this provisioner's own e2e tests do)
	// can never be failure-safe by construction, so they need this set;
	// production and any test exercising real HA should leave it false.
	AllowUnsafeInitialCohort bool `yaml:"allow-unsafe-initial-cohort,omitempty"`
}

// MultiadminConfig holds multiadmin service configuration
type MultiadminConfig struct {
	Path     string `yaml:"path"`
	HttpPort int    `yaml:"http-port"`
	GrpcPort int    `yaml:"grpc-port"`
	LogLevel string `yaml:"log-level"`
}

// PgctldConfig holds pgctld service configuration
type PgctldConfig struct {
	Path              string `yaml:"path"`
	HttpPort          int    `yaml:"http-port"`           // HTTP port for health endpoints
	PoolerDir         string `yaml:"pooler-dir"`          // Base directory for this pgctld instance
	GrpcPort          int    `yaml:"grpc-port"`           // gRPC port for pgctld server
	GRPCSocketFile    string `yaml:"grpc-socket-file"`    // Unix socket file path for gRPC
	PgPort            int    `yaml:"pg-port"`             // PostgreSQL port
	PgDatabase        string `yaml:"pg-database"`         // PostgreSQL database name
	PgUser            string `yaml:"pg-user"`             // PostgreSQL username
	PgPassword        string `yaml:"pg-password"`         // PostgreSQL password (default: "postgres")
	Timeout           int    `yaml:"timeout"`             // Operation timeout in seconds
	LogLevel          string `yaml:"log-level"`           // Log level
	PgBackRestPort    int    `yaml:"pgbackrest-port"`     // pgBackRest TLS server port
	PgBackRestCertDir string `yaml:"pgbackrest-cert-dir"` // pgBackRest TLS certificate directory
}

// LoadConfig loads the provisioner-specific configuration from the given config paths
func (p *localProvisioner) LoadConfig(configPaths []string) error {
	// Try to find the config file in the provided paths
	for _, configPath := range configPaths {
		configFile := filepath.Join(configPath, "multigres.yaml")
		if _, err := os.Stat(configFile); err == nil {
			data, err := os.ReadFile(configFile)
			if err != nil {
				return fmt.Errorf("failed to read config file %s: %w", configFile, err)
			}

			// Parse the full config file
			var fullConfig struct {
				Provisioner       string         `yaml:"provisioner"`
				ProvisionerConfig map[string]any `yaml:"provisioner-config,omitempty"`
			}
			if err := yaml.Unmarshal(data, &fullConfig); err != nil {
				return fmt.Errorf("failed to parse config file %s: %w", configFile, err)
			}

			// Validate that this is for the local provisioner
			if fullConfig.Provisioner != "local" {
				return fmt.Errorf("config file %s is for provisioner '%s', not 'local'", configFile, fullConfig.Provisioner)
			}

			if err := p.ValidateConfig(fullConfig.ProvisionerConfig); err != nil {
				return fmt.Errorf("failed to validate config file %s: %w", configFile, err)
			}

			// Convert the provisioner-config section to our typed config
			yamlData, err := yaml.Marshal(fullConfig.ProvisionerConfig)
			if err != nil {
				return fmt.Errorf("failed to marshal provisioner config: %w", err)
			}

			p.config = &LocalProvisionerConfig{}
			if err := yaml.Unmarshal(yamlData, p.config); err != nil {
				return fmt.Errorf("failed to unmarshal provisioner config: %w", err)
			}

			if p.config.Backup.Type == "s3" {
				return p.config.resolveS3LocalPaths()
			}
			return nil
		}
	}

	return fmt.Errorf("multigres.yaml not found in any of the provided paths: %v", configPaths)
}

// Resolve paths once before S3 provisioning so pgctld, sidecar, TLS peers
// and the topology fingerprint see the same clean absolute paths as refresh.
func (c *LocalProvisionerConfig) resolveS3LocalPaths() error {
	resolve := func(paths ...*string) error {
		for _, path := range paths {
			if *path == "" {
				continue
			}
			abs, err := filepath.Abs(*path)
			if err != nil {
				return err
			}
			*path = abs
		}
		return nil
	}
	if err := resolve(&c.RootWorkingDir, &c.Etcd.DataDir, &c.Backup.CipherKeyFile); err != nil {
		return err
	}
	if c.Backup.S3 != nil {
		if err := resolve(&c.Backup.S3.CAFile); err != nil {
			return err
		}
	}
	for zone, cell := range c.Cells {
		if err := resolve(&cell.Pgctld.PoolerDir, &cell.Pgctld.PgBackRestCertDir, &cell.Pgctld.GRPCSocketFile, &cell.Multipooler.GRPCSocketFile); err != nil {
			return err
		}
		c.Cells[zone] = cell
	}
	return nil
}

// buildBackupConfig creates a BackupConfig from flag values
// buildBackupConfig creates a BackupConfig from flag values
func buildBackupConfig(backupConfig map[string]string, baseDir string) BackupConfig {
	backupType := backupConfig["type"]
	if backupType == "" {
		backupType = "local" // default
	}

	config := BackupConfig{Type: backupType}

	switch backupType {
	case "local":
		path := backupConfig["path"]
		if path == "" {
			path = filepath.Join(baseDir, "data", "backups")
		}
		config.Local = &LocalBackup{
			Path: path,
		}
	case "s3":
		config.S3 = &S3Backup{
			CAFile:            backupConfig["s3-ca-file"],
			SkipTLSVerify:     backupConfig["s3-skip-tls-verify"] == "true",
			Bucket:            backupConfig["s3-bucket"],
			Region:            backupConfig["s3-region"],
			Endpoint:          backupConfig["s3-endpoint"],
			KeyPrefix:         backupConfig["s3-key-prefix"],
			UseEnvCredentials: backupConfig["s3-use-env-credentials"] == "true",
		}
	}

	// Backup encryption applies regardless of backend. The passphrase is
	// generated into the key file at provision time; here we only record that
	// encryption is required and where the key file lives.
	if backupConfig["encrypt"] == "true" {
		config.Encrypt = true
		config.CipherKeyFile = filepath.Join(baseDir, DefaultCipherKeyFileName)
	}

	return config
}

// defaultMultigresCells builds the classic 3-cell, full-triad topology: each
// cell gets its own multigateway, multipooler, multiorch and pgctld.
func defaultMultigresCells(binDir, baseDir, dbName, tableGroup, shard string) ([]CellConfig, map[string]CellServicesConfig) {
	zones := []string{"zone1", "zone2", "zone3"}
	cellConfigs := make([]CellConfig, 0, len(zones))
	cells := make(map[string]CellServicesConfig, len(zones))

	for i, zone := range zones {
		serviceID := stringutil.RandomString(8)
		cellConfigs = append(cellConfigs, CellConfig{Name: zone, RootPath: "/multigres/" + zone})
		cells[zone] = CellServicesConfig{
			Multigateway: MultigatewayConfig{
				Path:     filepath.Join(binDir, "multigateway"),
				HttpPort: ports.DefaultMultigatewayHTTP + i,
				GrpcPort: ports.DefaultMultigatewayGRPC + i,
				PgPort:   ports.DefaultMultigatewayPG + i,
				LogLevel: "info",
			},
			Multipooler: MultipoolerConfig{
				Path:           filepath.Join(binDir, "multipooler"),
				Database:       dbName,
				TableGroup:     tableGroup,
				Shard:          shard,
				ServiceID:      serviceID,
				HttpPort:       ports.DefaultMultipoolerHTTP + i,
				GrpcPort:       ports.DefaultMultipoolerGRPC + i,
				GRPCSocketFile: filepath.Join(baseDir, "sockets", "multipooler-"+zone+".sock"),
				LogLevel:       "info",
			},
			Multiorch: MultiorchConfig{
				Path:                      filepath.Join(binDir, "multiorch"),
				HttpPort:                  ports.DefaultMultiorchHTTP + i,
				GrpcPort:                  ports.DefaultMultiorchGRPC + i,
				LogLevel:                  "info",
				PoolerHealthCheckInterval: "500ms",
				RecoveryCycleInterval:     "500ms",
			},
			Pgctld: PgctldConfig{
				Path:              filepath.Join(binDir, "pgctld"),
				HttpPort:          ports.DefaultPgctldHTTP + i,
				PoolerDir:         GeneratePoolerDir(baseDir, serviceID),
				GrpcPort:          ports.DefaultPgctldGRPC + i,
				GRPCSocketFile:    filepath.Join(baseDir, "sockets", "pgctld-"+zone+".sock"),
				PgPort:            ports.DefaultLocalPostgresPort + i,
				PgDatabase:        dbName,
				PgUser:            constants.DefaultPostgresUser,
				PgPassword:        "postgres",
				Timeout:           30,
				LogLevel:          "info",
				PgBackRestPort:    ports.DefaultPgbackRestPort + i,
				PgBackRestCertDir: filepath.Join(baseDir, "certs", "pgbackrest"),
			},
		}
	}

	return cellConfigs, cells
}

// defaultMinigresCells builds a single-cell topology with one combined
// minigres service (and its paired pgctld) instead of a separate
// multigateway/multipooler/multiorch triad — matching minigres's own scope
// of one pooler, no replicas, no shards (docs/general/minigres.md).
func defaultMinigresCells(binDir, baseDir, dbName, tableGroup, shard string) ([]CellConfig, map[string]CellServicesConfig) {
	const zone = "zone1"
	serviceID := stringutil.RandomString(8)

	cellConfigs := []CellConfig{{Name: zone, RootPath: "/multigres/" + zone}}
	cells := map[string]CellServicesConfig{
		zone: {
			Minigres: MinigresConfig{
				Path:       filepath.Join(binDir, "minigres"),
				Database:   dbName,
				TableGroup: tableGroup,
				Shard:      shard,
				ServiceID:  serviceID,
				HttpPort:   ports.DefaultMinigresHTTP,
				GrpcPort:   ports.DefaultMinigresGRPC,
				PgPort:     ports.DefaultMinigresPG,
				LogLevel:   "info",
			},
			Pgctld: PgctldConfig{
				Path:              filepath.Join(binDir, "pgctld"),
				HttpPort:          ports.DefaultPgctldHTTP,
				PoolerDir:         GeneratePoolerDir(baseDir, serviceID),
				GrpcPort:          ports.DefaultPgctldGRPC,
				GRPCSocketFile:    filepath.Join(baseDir, "sockets", "pgctld-"+zone+".sock"),
				PgPort:            ports.DefaultLocalPostgresPort,
				PgDatabase:        dbName,
				PgUser:            constants.DefaultPostgresUser,
				PgPassword:        "postgres",
				Timeout:           30,
				LogLevel:          "info",
				PgBackRestPort:    ports.DefaultPgbackRestPort,
				PgBackRestCertDir: filepath.Join(baseDir, "certs", "pgbackrest"),
			},
		},
	}

	return cellConfigs, cells
}

// DefaultConfig returns the default configuration for the local provisioner.
// options["topology"] selects the cell shape to generate: the classic
// multi-process triad (default, or any value other than "minigres"), or a
// single minigres cell when set to constants.ServiceMinigres. This is the
// only place that branches on topology — everything downstream (provisioning,
// start, stop) only ever looks at which fields are present in the resulting
// config, never at this choice itself.
func (p *localProvisioner) DefaultConfig(configPaths []string, options map[string]string) map[string]any {
	baseDir := configPaths[0]
	binDir, err := getExecutablePath()
	if err != nil {
		binDir = "./bin"
		fmt.Println("Warning: Could not determine executable path, will use ./bin to find binaries")
	}

	tableGroup := "default"
	shard := "0-inf"
	dbName := constants.DefaultPostgresDatabase

	var cellConfigs []CellConfig
	var cells map[string]CellServicesConfig
	if options["topology"] == constants.ServiceMinigres {
		cellConfigs, cells = defaultMinigresCells(binDir, baseDir, dbName, tableGroup, shard)
	} else {
		cellConfigs, cells = defaultMultigresCells(binDir, baseDir, dbName, tableGroup, shard)
	}

	// Create typed configuration with defaults
	localConfig := LocalProvisionerConfig{
		RootWorkingDir: baseDir,
		DefaultDbName:  dbName,
		Backup:         buildBackupConfig(options, baseDir),
		Etcd: EtcdConfig{
			Version: "3.5.9",
			DataDir: filepath.Join(baseDir, "data", "etcd-data"),
			Port:    ports.DefaultEtcdPort,
		},
		Topology: TopologyConfig{
			GlobalRootPath: "/multigres/global",
			Cells:          cellConfigs,
		},
		Multiadmin: MultiadminConfig{
			Path:     filepath.Join(binDir, "multiadmin"),
			HttpPort: ports.DefaultMultiadminHTTP,
			GrpcPort: ports.DefaultMultiadminGRPC,
			LogLevel: "info",
		},
		Cells: cells,
	}

	// Convert to map[string]any via YAML marshaling to preserve struct ordering
	yamlData, err := yaml.Marshal(localConfig)
	if err != nil {
		// Fallback to empty config if marshaling fails
		fmt.Printf("Warning: failed to marshal default config: %v\n", err)
		return map[string]any{}
	}

	var configMap map[string]any
	if err := yaml.Unmarshal(yamlData, &configMap); err != nil {
		// Fallback to empty config if unmarshaling fails
		fmt.Printf("Warning: failed to unmarshal default config: %v\n", err)
		return map[string]any{}
	}

	return configMap
}

// getServiceConfig gets the configuration for a specific service (global services only)
func (p *localProvisioner) getServiceConfig(service string) map[string]any {
	switch service {
	case "etcd":
		return map[string]any{
			"version":      p.config.Etcd.Version,
			"data-dir":     p.config.Etcd.DataDir,
			"port":         p.config.Etcd.Port,
			"peer-port":    p.config.Etcd.PeerPort,
			"metrics-port": p.config.Etcd.MetricsPort,
		}
	case constants.ServiceMultiadmin:
		return map[string]any{
			"path":      p.config.Multiadmin.Path,
			"http_port": p.config.Multiadmin.HttpPort,
			"grpc_port": p.config.Multiadmin.GrpcPort,
			"log_level": p.config.Multiadmin.LogLevel,
		}
	default:
		// Return empty config if not found
		return map[string]any{}
	}
}

// getCellServiceConfig gets the configuration for a specific service in a specific cell
func (p *localProvisioner) getCellServiceConfig(cellName, service string) (map[string]any, error) {
	cellServices, exists := p.config.Cells[cellName]
	if !exists {
		return nil, fmt.Errorf("cell %s not found in configuration", cellName)
	}

	switch service {
	case constants.ServiceMultigateway:
		return map[string]any{
			"path":      cellServices.Multigateway.Path,
			"http_port": cellServices.Multigateway.HttpPort,
			"grpc_port": cellServices.Multigateway.GrpcPort,
			"pg_port":   cellServices.Multigateway.PgPort,
			"log_level": cellServices.Multigateway.LogLevel,
		}, nil
	case constants.ServiceMultipooler:
		return map[string]any{
			"path":             cellServices.Multipooler.Path,
			"database":         cellServices.Multipooler.Database,
			"table_group":      cellServices.Multipooler.TableGroup,
			"shard":            cellServices.Multipooler.Shard,
			"service-id":       cellServices.Multipooler.ServiceID,
			"http_port":        cellServices.Multipooler.HttpPort,
			"grpc_port":        cellServices.Multipooler.GrpcPort,
			"grpc_socket_file": cellServices.Multipooler.GRPCSocketFile,
			"log_level":        cellServices.Multipooler.LogLevel,
		}, nil
	case constants.ServiceMultiorch:
		return map[string]any{
			"path":                         cellServices.Multiorch.Path,
			"http_port":                    cellServices.Multiorch.HttpPort,
			"grpc_port":                    cellServices.Multiorch.GrpcPort,
			"log_level":                    cellServices.Multiorch.LogLevel,
			"pooler_health_check_interval": cellServices.Multiorch.PoolerHealthCheckInterval,
			"recovery_cycle_interval":      cellServices.Multiorch.RecoveryCycleInterval,
			"allow_unsafe_initial_cohort":  cellServices.Multiorch.AllowUnsafeInitialCohort,
		}, nil
	case constants.ServiceMinigres:
		return map[string]any{
			"path":        cellServices.Minigres.Path,
			"database":    cellServices.Minigres.Database,
			"table_group": cellServices.Minigres.TableGroup,
			"shard":       cellServices.Minigres.Shard,
			"service-id":  cellServices.Minigres.ServiceID,
			"http_port":   cellServices.Minigres.HttpPort,
			"grpc_port":   cellServices.Minigres.GrpcPort,
			"pg_port":     cellServices.Minigres.PgPort,
			"log_level":   cellServices.Minigres.LogLevel,
		}, nil
	case constants.ServicePgctld:
		return map[string]any{
			"path":                cellServices.Pgctld.Path,
			"http_port":           cellServices.Pgctld.HttpPort,
			"pooler_dir":          cellServices.Pgctld.PoolerDir,
			"grpc_port":           cellServices.Pgctld.GrpcPort,
			"grpc_socket_file":    cellServices.Pgctld.GRPCSocketFile,
			"pg_port":             cellServices.Pgctld.PgPort,
			"pg_database":         cellServices.Pgctld.PgDatabase,
			"pg_user":             cellServices.Pgctld.PgUser,
			"password":            cellServices.Pgctld.PgPassword,
			"timeout":             cellServices.Pgctld.Timeout,
			"log_level":           cellServices.Pgctld.LogLevel,
			"pgbackrest_port":     cellServices.Pgctld.PgBackRestPort,
			"pgbackrest_cert_dir": cellServices.Pgctld.PgBackRestCertDir,
		}, nil
	default:
		return nil, fmt.Errorf("unknown service %s", service)
	}
}
