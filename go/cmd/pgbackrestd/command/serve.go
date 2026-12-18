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

package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/multigres/multigres/go/services/pgbackrestd"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// initServeTelemetry starts OpenTelemetry for the long-running server so the
// pgbackrest.server.* gauges reach the collector (export is an outbound push
// configured through the standard OTEL_* environment). Only serve does this:
// health runs per probe and is not instrumented.
func initServeTelemetry(ctx context.Context, tel *telemetry.Telemetry) (shutdown func(), err error) {
	// The Prometheus autoexporter runs an HTTP listener. This process only
	// allows outbound telemetry and the pgBackRest TLS listener.
	if os.Getenv("OTEL_METRICS_EXPORTER") == "prometheus" {
		if err := os.Setenv("OTEL_METRICS_EXPORTER", "none"); err != nil {
			return nil, err
		}
	}
	if err := tel.InitTelemetry(ctx, serviceName); err != nil {
		return nil, fmt.Errorf("initialize OpenTelemetry: %w", err)
	}
	return func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := tel.ShutdownTelemetry(sctx); err != nil {
			slog.WarnContext(sctx, "shutdown OpenTelemetry", "error", err)
		}
	}, nil
}

func newServeCommand(logger func() *slog.Logger, tel *telemetry.Telemetry) *cobra.Command {
	var cfg pgbackrestd.Config
	var peerPaths map[string]string
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the pgBackRest sidecar server",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if cfg.LocationType == pgbackrestd.LocationS3 && cfg.S3CredSource == pgbackrestd.CredAuto && cmd.Flags().Changed("s3-static-key-dir") {
				return errors.New("--s3-cred-source=auto cannot be combined with --s3-static-key-dir")
			}
			if len(peerPaths) > 0 {
				cfg.PeerPGDataByPort = make(map[int]string, len(peerPaths))
				for port, path := range peerPaths {
					n, err := strconv.Atoi(port)
					if err != nil || strconv.Itoa(n) != port {
						return fmt.Errorf("invalid local peer port %q", port)
					}
					cfg.PeerPGDataByPort[n] = path
				}
			}
			shutdownTelemetry, err := initServeTelemetry(cmd.Context(), tel)
			if err != nil {
				return err
			}
			defer shutdownTelemetry()
			srv, err := pgbackrestd.New(cfg, logger())
			if err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, syscall.SIGINT)
			defer stop()
			logger().Info("pgbackrestd serving", "wal_socket", cfg.WALSocket, "control_socket", cfg.ControlSocket)
			return srv.Serve(ctx)
		},
	}

	f := cmd.Flags()
	f.StringVar(&cfg.PgBackRestBinary, "pgbackrest-binary", "", "Absolute pgBackRest executable for local installations")
	f.StringVar(&cfg.WALSocket, "wal-socket", "/run/pgbackrest-wal/wal.sock", "Unix socket for the WAL archive API")
	f.StringVar(&cfg.ControlSocket, "control-socket", "/run/pgbackrest-control/control.sock", "Unix socket for the control API")
	f.StringVar(&cfg.StateDir, "state-dir", "/var/lib/pgbackrestd", "Private state directory")
	f.StringVar(&cfg.DataVolume, "data-volume", "", "PostgreSQL data volume mount point (required with --s3-ca-file)")
	f.StringVar(&cfg.PGData, "pgdata", "", "PostgreSQL data directory")
	f.StringVar(&cfg.PGSocketDir, "pg-socket-dir", "", "PostgreSQL unix socket directory")
	f.Uint32Var(&cfg.WALSegmentSizeBytes, "wal-segment-size-bytes", 0, "WAL segment size selected by initdb, in bytes")
	f.IntVar(&cfg.PGPort, "pg-port", 5432, "PostgreSQL port")
	f.StringVar(&cfg.PGUser, "pg-user", "", "PostgreSQL user")
	f.StringVar(&cfg.PGPasswordFile, "pg-password-file", "", "File holding the PostgreSQL password")
	f.StringVar(&cfg.LocationType, "location-type", "", "Repository location type: s3 or filesystem")
	f.StringVar(&cfg.S3Bucket, "s3-bucket", "", "S3 bucket")
	f.StringVar(&cfg.S3Region, "s3-region", "", "S3 region")
	f.StringVar(&cfg.S3Endpoint, "s3-endpoint", "", "S3 endpoint")
	f.StringVar(&cfg.S3KeyPrefix, "s3-key-prefix", "", "S3 key prefix")
	f.StringVar(&cfg.S3CredSource, "s3-cred-source", "", "S3 credential source: web-identity, static, or auto (web identity if AWS_WEB_IDENTITY_TOKEN_FILE and AWS_ROLE_ARN are both non-empty, otherwise instance metadata; no --s3-static-key-dir)")
	f.StringVar(&cfg.S3CAFile, "s3-ca-file", "", "PEM file of the certificate authorities that verify the S3 endpoint's TLS certificate, in place of the system trust store; a self-signed server certificate works as its own CA")
	f.BoolVar(&cfg.S3SkipTLSVerify, "s3-skip-tls-verify", false, "Do not verify the S3 endpoint's TLS certificate. Anyone who can intercept the connection can read and replace backups and WAL. Cannot be combined with --s3-ca-file")
	f.StringVar(&cfg.S3StaticKeyDir, "s3-static-key-dir", "", "Directory holding the AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY files for --s3-cred-source=static")
	f.StringVar(&cfg.CipherKeyFile, "cipher-key-file", "", "Backup cipher key file")
	f.StringVar(&cfg.FSRepoPath, "fs-repo-path", "", "Repository path for --location-type=filesystem")
	f.StringVar(&cfg.TableGroup, "table-group", "", "Table group this sidecar's shard belongs to (required); same meaning as multipooler --table-group")
	f.StringVar(&cfg.Shard, "shard", "", "Shard this sidecar serves (required); same meaning as multipooler --shard")
	f.Int64Var(&cfg.TableGroupID, "tablegroup-id", 0, "Catalog id of the table group, as reported by ListDesiredTableGroups; 0 when unknown (the default table group, or one configured outside the catalog); same meaning as multipooler --tablegroup-id")
	f.StringVar(&cfg.TLSCertDir, "tls-cert-dir", "", "Directory holding the pgBackRest TLS certificates")
	f.IntVar(&cfg.ServerPort, "server-port", pgbackrestd.ServerPort, "pgBackRest TLS server port")
	f.StringVar(&cfg.ArchiveGetQueueMax, "archive-get-queue-max", "256MiB", "archive-get prefetch queue size")
	f.StringToStringVar(&peerPaths, "peer-pgdata-by-port", nil, "Local peer TLS port to PGDATA mapping")
	return cmd
}
