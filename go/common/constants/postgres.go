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

package constants

import (
	"fmt"
	"path/filepath"
	"time"
)

// The identity/secrets environment contract between pgctld and multipooler.
//
// A colocated pgctld + multipooler pair agrees on the PostgreSQL identity
// (database, superuser role) and its credential by default through the
// environment: both processes independently read the same variables with the
// same defaults and the same precedence rules. This is a deliberate contract,
// not a coincidence — deployments (the local provisioner, the cluster image,
// k8s manifests) must set these variables identically for both processes:
//
//   - PgDatabaseEnvVar (POSTGRES_DB): the database the pair serves. pgctld
//     creates it at initdb; the multipooler's --database defaults from it.
//   - PgUserEnvVar (POSTGRES_USER): the superuser role. pgctld creates it at
//     initdb and runs as it; the multipooler's admin pool authenticates as it.
//   - PgPasswordEnvVar / PgPasswordFileEnvVar (POSTGRES_PASSWORD(_FILE)):
//     the credential for that role. File-over-env precedence on both sides,
//     matching the docker-library/postgres convention. Neither service
//     accepts the password as a CLI flag — a password on the command line is
//     visible in `ps` and shell history.
//   - PgDataDirEnvVar (PGDATA): the PostgreSQL data directory. pgctld
//     initializes and manages it; the multipooler requires it at startup.
//
// Per-service overrides remain: pgctld's --pg-database/--pg-user flags, the
// multipooler's --database flag, and the deprecated CONNPOOL_ADMIN_USER /
// CONNPOOL_ADMIN_PASSWORD variables (which the multipooler consults before
// the POSTGRES_* ones). The contract therefore holds by default, not by
// construction: an override set on one side of the pair without the other
// breaks the pairing, and keeping overrides consistent is the deployment's
// responsibility.
//
// Values pgctld owns operationally (ports, pooler directory, pgBackRest
// endpoint) travel over its Status RPC instead — see the multipooler's
// adoptPgctldValues. Secrets must never ride an RPC; they stay in the
// environment.
//
// PostgreSQL default values - semantically separate concepts.
// These are distinct constants despite having the same string value because
// they represent different concepts that could diverge in the future.
const (
	// DefaultPostgresUser is the default PostgreSQL superuser name.
	// This is the administrative user that owns the database cluster and is used
	// by pgctld for all internal operations.
	DefaultPostgresUser = "postgres"

	// PgUserEnvVar is the environment variable for the PostgreSQL role used by pgctld.
	PgUserEnvVar = "POSTGRES_USER"

	// PgPasswordEnvVar is the environment variable for the PostgreSQL password.
	PgPasswordEnvVar = "POSTGRES_PASSWORD" //nolint:gosec // This is an env var name, not a credential

	// PgPasswordFileEnvVar names an environment variable that points at a file
	// containing the PostgreSQL password. Takes precedence over PgPasswordEnvVar
	// when set. Matches the docker-library/postgres convention: the file holds
	// the plaintext password, not a pre-hashed SCRAM verifier.
	PgPasswordFileEnvVar = "POSTGRES_PASSWORD_FILE" //nolint:gosec // env var name, not a credential

	// PgDatabaseEnvVar is the environment variable for the PostgreSQL database name.
	PgDatabaseEnvVar = "POSTGRES_DB"

	// PgDataDirEnvVar is the environment variable for the PostgreSQL data directory.
	PgDataDirEnvVar = "PGDATA"

	// PgInitdbArgsEnvVar is the environment variable for extra arguments passed to initdb.
	PgInitdbArgsEnvVar = "POSTGRES_INITDB_ARGS"

	// PgInitdbSQLFilesEnvVar is the environment variable for init SQL files to run after initdb.
	// Multiple files are comma-separated.
	PgInitdbSQLFilesEnvVar = "POSTGRES_INITDB_SQL_FILES"

	// PgInitdbSQLDirsEnvVar is the environment variable for init SQL dirs to run after initdb.
	// Multiple entries are comma-separated, each in role:path format.
	PgInitdbSQLDirsEnvVar = "POSTGRES_INITDB_SQL_DIRS"

	// PgInitSecretsFileEnvVar names an environment variable that points at a JSON
	// file of per-project day-0 state (role passwords/verifiers and database
	// settings) applied during the transient init phase.
	PgInitSecretsFileEnvVar = "POSTGRES_INIT_SECRETS_FILE" //nolint:gosec // env var name, not a credential

	// PgInitdbExtraConfEnvVar is the environment variable for extra postgresql.conf
	// files live-included (via include_if_exists) at the end of the generated
	// config. Multiple files are comma-separated. Postgres applies
	// last-write-wins, so extras override values from the templated defaults.
	// The referenced files are re-read on every server start and reload, so
	// editing them (e.g. an operator-managed ConfigMap) takes effect on restart
	// rather than being frozen at first initdb.
	PgInitdbExtraConfEnvVar = "POSTGRES_INITDB_EXTRA_CONF"

	// PgConfigTemplateEnvVar is the environment variable for the path to a
	// custom postgresql.conf Go template, replacing pgctld's embedded default
	// (config/postgres/template.cnf). Some settings the embedded default
	// deliberately leaves unset for compatibility with stock PostgreSQL
	// images -- e.g. shared_preload_libraries for extensions a custom base
	// image bundles (supautils, pgaudit, pg_cron, ...) -- can be set
	// correctly here instead. Unlike PgInitdbExtraConfEnvVar (which is
	// live-included unrendered), this file is rendered through the same
	// template engine as the embedded default, so it must use the same
	// {{.Field}} placeholders (see PostgresServerConfig's template fields).
	PgConfigTemplateEnvVar = "POSTGRES_CONFIG_TEMPLATE_PATH"

	// DefaultPostgresDatabase is the default database that always exists in PostgreSQL.
	// This database is created during cluster initialization.
	DefaultPostgresDatabase = "postgres"

	// PostgresExecutable is the name of the PostgreSQL server binary.
	PostgresExecutable = "postgres"

	// MultigresSchema is the schema that holds the objects Multigres creates in
	// PostgreSQL: the gateway-provided functions (e.g. `multigres.version()`),
	// namespaced so they do not shadow PostgreSQL's own built-ins of the same
	// name, and the sidecar tables the multipooler maintains.
	MultigresSchema = "multigres"

	// DefaultSearchPath is PostgreSQL's built-in value of search_path: the one
	// a session has when no startup parameter, SET, role or database setting,
	// or postgresql.conf gives it another.
	DefaultSearchPath = `"$user", public`

	// MultigresMarkerDirectory is the name of the directory used by pgctld to
	// mark a PostgreSQL data directory as managed by pgctld. This is also where
	// all marker files are stored, such as the file indicating that the cluster
	// is in the process of being initialized. This directory is created inside
	// the PostgreSQL data directory.
	MultigresMarkerDirectory = "multigres"

	// ConsensusPromisesFile is the name of the file used to persist a
	// multipooler instance's consensus promises (term revocation and
	// recruit-position floor). It is stored under the pooler directory.
	ConsensusPromisesFile = "consensus_promises.json"

	// BootstrapSentinelFile marks an in-progress first-backup bootstrap. Written
	// before initdb and removed after the final data-directory cleanup; its
	// presence on startup means a prior attempt crashed and the stale pg_data
	// can be removed. Lives in pooler_dir (not PGDATA) to stay out of pgBackRest
	// backups.
	BootstrapSentinelFile = ".multigres-bootstrap-in-progress"

	// RewindSentinelFile marks an in-progress pg_rewind. Written before the actual
	// (mutating) pg_rewind runs and removed only after postgres is verified back up
	// as a standby; its presence on startup means a prior rewind was interrupted
	// (e.g. the pod was killed mid-rewind) and the data directory is partially
	// rewound — unstartable and, per PostgreSQL guidance, generally unrecoverable.
	// The monitor uses it to force the rewind-repair path instead of starting
	// postgres on the half-rewound directory, and to quarantine if repair keeps
	// failing. Lives in pooler_dir (not PGDATA) so it stays out of pgBackRest
	// backups, and on the local volume so it survives a pod restart on the same PVC.
	RewindSentinelFile = ".multigres-rewind-in-progress"

	// RewindAttemptFile marks a pg_rewind run that has been launched and has not yet
	// been assessed. Its modification time is the reference for detecting whether the
	// run modified the data directory: pg_rewind writes no marker of its own before
	// its point of no return, so any PGDATA entry newer than this file means the run
	// started modifying it. Removed once the run succeeds or a failure is assessed as
	// having left the directory untouched. Lives in pooler_dir for the same reasons
	// as RewindSentinelFile.
	RewindAttemptFile = ".multigres-rewind-attempt"

	// RewindRunningFile is written by pgctld while a mutating pg_rewind it launched is
	// running and removed once that process has exited, whatever the outcome. The
	// pooler waits for it to disappear before it assesses a failed run: a call that
	// failed on a timeout or cancellation can return while pg_rewind is still being
	// killed and may still write. Lives in pooler_dir, which pgctld and the pooler
	// share, for the same reasons as RewindSentinelFile.
	RewindRunningFile = ".multigres-rewind-running"

	// RewindTaintedFile is the durable verdict that a failed pg_rewind modified the
	// data directory and did not complete. Such a directory is a mix of old and new
	// files, so it must never be rewound again or started: the node is quarantined
	// for replacement. Unlike the other rewind markers it lives in the data directory
	// itself, because it describes that directory: replacing the directory (restore,
	// re-init, volume wipe) removes the verdict with it. It is written only after
	// pg_rewind has exited and a tainted directory is never rewound again, so
	// pg_rewind, which removes files that exist only in the target, cannot delete
	// it. It is excluded from pgBackRest backups so that a backup of a tainted node
	// does not carry the verdict into a restored one.
	RewindTaintedFile = ".multigres-rewind-tainted"

	// RestoreSentinelFile marks an in-progress pgBackRest restore. Written before
	// pgbackrest restore starts writing PGDATA and removed once the restore
	// completes (or once the partial data directory is removed after a failed
	// one); its presence on startup means a prior restore was interrupted (e.g.
	// the pod was killed mid-restore) and the data directory is a partial
	// restore. A partial restore can already contain PG_VERSION, which would
	// otherwise make it look initialized, so the monitor uses the sentinel to
	// remove it and restore again instead of starting postgres on it, and
	// pgctld refuses to start postgres while it is present. Lives in pooler_dir
	// (not PGDATA) so it stays out of pgBackRest backups, and on the local
	// volume so it survives a pod restart on the same PVC.
	RestoreSentinelFile = ".multigres-restore-in-progress"

	// StandbySignalFile is PostgreSQL's marker file (in PGDATA) whose presence
	// puts the server into standby mode. Notably, postgres --single refuses to
	// run with it present, so crash recovery removes and recreates it.
	StandbySignalFile = "standby.signal"

	// PgDefaultSuperuserReservedConnections and PgDefaultReservedConnections
	// are PostgreSQL's compiled-in defaults for the reserved-slot GUCs
	// (reserved_connections is PG 16+). Used as stand-ins when a server has
	// not reported its effective values.
	PgDefaultSuperuserReservedConnections = 3
	PgDefaultReservedConnections          = 0

	// PgMaxTupleAttributeNumber is PostgreSQL's MaxTupleAttributeNumber
	// (htup_details.h:34): the most columns a tuple, and so a query's target
	// list, can have.
	PgMaxTupleAttributeNumber = 1664

	// DefaultSlowQueryThreshold is the duration after which a query is logged at WARN level.
	DefaultSlowQueryThreshold = 1 * time.Second

	// CrashRecoveryMaxAttempts bounds the retry window used by pgctld to wait out
	// the orphan-cleanup race after a postmaster crash. Suggested by MUL-394:
	// ~5s covers the worst-case worker PostmasterIsAlive() detection latency
	// observed in practice.
	CrashRecoveryMaxAttempts = 10

	// CrashRecoveryRetryDelay caps the delay between `postgres --single` retry
	// attempts during the orphan-cleanup window.
	CrashRecoveryRetryDelay = 500 * time.Millisecond

	// PgLocksAdvisoryProbeSQL reports whether the current backend still holds any
	// advisory lock. Run only outside a transaction, where every advisory lock
	// visible here is session-level (transaction-level advisory locks are
	// released at transaction end), so a false result means the session has
	// released all of its advisory locks and the backend can be unpinned.
	// Schema-qualified so a pg_temp relation or a search_path function cannot
	// shadow the catalog (see SessionSourceProbeSQL).
	PgLocksAdvisoryProbeSQL = "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks WHERE locktype = 'advisory' AND pid = pg_catalog.pg_backend_pid())"

	// PreparedStatementsProbeSQL lists the named prepared statements the
	// current backend holds with their bodies, protocol-level (Parse) and
	// SQL-level (PREPARE) alike. The unnamed statement is never listed. For a
	// Parse-created statement the body is the query string as submitted; for
	// a SQL PREPARE it is the full PREPARE text. Run by the multipooler
	// scrubber to compare against the pool's tracked prepared statements,
	// body included: a name can survive a hidden DEALLOCATE plus re-PREPARE
	// with a different body.
	PreparedStatementsProbeSQL = "SELECT name, statement FROM pg_catalog.pg_prepared_statements"

	// HoldableCursorsProbeSQL lists the current backend's open cursors. Run
	// only outside a transaction, where every cursor still listed is WITH
	// HOLD (others close at transaction end), so any row means a holdable
	// cursor outlived its transaction on a pooled backend. Run by the
	// multipooler scrubber; an idle pooled backend must hold none.
	HoldableCursorsProbeSQL = "SELECT name FROM pg_catalog.pg_cursors"

	// TempObjectsProbeSQL returns one row per object in the current backend's
	// temporary schema, tagged by kind, across every namespace-scoped catalog
	// the gateway's pg_temp CREATE rejection covers: a relkind code per
	// pg_class entry, 'function' per pg_proc entry (aggregates included),
	// 'type:' plus the typtype code per standalone pg_type entry (domains,
	// enums, ranges, multiranges), and a fixed tag per operator, collation,
	// statistics object, operator class, operator family, conversion, and
	// text-search parser/dictionary/template/configuration. Composite types
	// are counted through pg_class, and the array type PostgreSQL creates
	// alongside every type is skipped, so each user-created object yields
	// one row. pg_my_temp_schema() is 0 when the session has no temp schema,
	// which no namespace OID matches, so the probe returns no rows.
	//
	// Run by the multipooler scrubber; an idle pooled backend must own none.
	// Relations and types are the dangerous classes: pg_temp is searched
	// before pg_catalog for unqualified relation and type names (verified: a
	// pg_temp domain named text captures unqualified ::text), so a leftover
	// shadows the catalog for the next borrower. Operators, collations, and
	// the rest are never resolved through pg_temp, even with pg_temp listed
	// in search_path; they are reported as stale state for completeness.
	TempObjectsProbeSQL = "SELECT relkind::text FROM pg_catalog.pg_class WHERE relnamespace = pg_catalog.pg_my_temp_schema()" +
		" UNION ALL SELECT 'function' FROM pg_catalog.pg_proc WHERE pronamespace = pg_catalog.pg_my_temp_schema()" +
		" UNION ALL SELECT 'type:' || typtype::text FROM pg_catalog.pg_type WHERE typnamespace = pg_catalog.pg_my_temp_schema()" +
		" AND typtype <> 'c' AND NOT (typtype = 'b' AND typelem <> 0)" +
		" UNION ALL SELECT 'operator' FROM pg_catalog.pg_operator WHERE oprnamespace = pg_catalog.pg_my_temp_schema()" +
		" UNION ALL SELECT 'collation' FROM pg_catalog.pg_collation WHERE collnamespace = pg_catalog.pg_my_temp_schema()" +
		" UNION ALL SELECT 'statistics' FROM pg_catalog.pg_statistic_ext WHERE stxnamespace = pg_catalog.pg_my_temp_schema()" +
		" UNION ALL SELECT 'operator_class' FROM pg_catalog.pg_opclass WHERE opcnamespace = pg_catalog.pg_my_temp_schema()" +
		" UNION ALL SELECT 'operator_family' FROM pg_catalog.pg_opfamily WHERE opfnamespace = pg_catalog.pg_my_temp_schema()" +
		" UNION ALL SELECT 'conversion' FROM pg_catalog.pg_conversion WHERE connamespace = pg_catalog.pg_my_temp_schema()" +
		" UNION ALL SELECT 'ts_parser' FROM pg_catalog.pg_ts_parser WHERE prsnamespace = pg_catalog.pg_my_temp_schema()" +
		" UNION ALL SELECT 'ts_dictionary' FROM pg_catalog.pg_ts_dict WHERE dictnamespace = pg_catalog.pg_my_temp_schema()" +
		" UNION ALL SELECT 'ts_template' FROM pg_catalog.pg_ts_template WHERE tmplnamespace = pg_catalog.pg_my_temp_schema()" +
		" UNION ALL SELECT 'ts_config' FROM pg_catalog.pg_ts_config WHERE cfgnamespace = pg_catalog.pg_my_temp_schema()"

	// SessionSourceProbeSQL is the session-state probe run by the multipooler
	// scrubber. It reads the backend's real session GUC state in one
	// round trip and compares it against the connection's tracked settings label.
	// Three sources are combined, because pg_settings alone cannot see everything
	// (verified on PostgreSQL 17):
	//
	//   - 'session' rows: pg_settings WHERE source = 'session' — every defined
	//     GUC whose current value was installed by this session (SET,
	//     set_config(..., false), including any hidden inside routine bodies).
	//     current_setting() is used instead of pg_settings.setting because it
	//     returns the SHOW-style display form, which is also what set_config
	//     returns in the normalization probe, keeping comparisons
	//     apples-to-apples.
	//     Both pg_settings and current_setting are schema-qualified: pg_temp
	//     is searched before pg_catalog for unqualified relation names, and a
	//     client's search_path could shadow an unqualified function name.
	//   - 'identity' rows: role and session_authorization are GUC_NO_SHOW_ALL —
	//     they NEVER appear in pg_settings — so they are read explicitly.
	//     current_setting('role') reports 'none' when no SET ROLE is in effect;
	//     session_user is the current session authorization.
	//   - 'custom' rows: placeholder GUCs (names with a dot, e.g. 'my.tenant')
	//     are also hidden from pg_settings until an extension defines them, so
	//     every custom name in the tracked label is read explicitly with
	//     current_setting(name, missing_ok := true), which returns NULL when the
	//     session has never seen the GUC.
	//
	// Known blind spot: a custom GUC set behind tracking's back on a connection
	// whose label does not contain it is undetectable — placeholder GUCs cannot
	// be enumerated from SQL. The creation-time rejection gates remain the
	// defense for that class.
	SessionSourceProbeSQL = "SELECT name, pg_catalog.current_setting(name), 'session' FROM pg_catalog.pg_settings WHERE source = 'session'" +
		" UNION ALL SELECT 'role', pg_catalog.current_setting('role'), 'identity'" +
		" UNION ALL SELECT 'session_authorization', session_user::text, 'identity'"

	// PostgresSocketDirName is the directory under the pooler directory where
	// pgctld points postgres's unix_socket_directories. Use PostgresSocketDir /
	// PostgresSocketFilePath to build paths rather than joining this by hand.
	PostgresSocketDirName = "pg_sockets"

	// RestoreCommandPIDFile is the filename (joined onto the pooler directory)
	// that `pgctld restore-wrapper` writes its own PID to, so pgctld's
	// StopRestoreCommand RPC can check liveness or signal it. Shared between
	// go/services/pgctld (which writes/reads it directly) and
	// go/services/multipooler (which constructs the wrapped restore_command
	// string embedding this path) — a plain constant here avoids
	// go/services/multipooler needing to import go/services/pgctld, which
	// pgctld-isolation forbids. Lives in the pooler dir, not PGDATA, so it
	// survives restore_command being cleared and PGDATA being wiped by a
	// subsequent restore.
	RestoreCommandPIDFile = "restore_command.pid"

	// PostmasterPIDFile is the filename (joined onto PGDATA) postgres itself
	// writes its lock file to, recording the postmaster's PID and start time
	// among other fields. Fixed by PostgreSQL itself, not configurable.
	PostmasterPIDFile = "postmaster.pid"
)

// PostgresSocketDir returns the Unix socket directory for a pooler directory:
// <poolerDir>/pg_sockets. This is the value pgctld passes to postgres as
// unix_socket_directories, so every component that dials the socket must build
// paths from here. Shared by pgctld, multipooler, and the provisioner — the
// canonical home for the formula, since services cannot import each other.
func PostgresSocketDir(poolerDir string) string {
	return filepath.Join(poolerDir, PostgresSocketDirName)
}

// PostgresSocketFilePath returns the full path of the socket file postgres
// creates in PostgresSocketDir for the given port: .s.PGSQL.<port> (the name
// is fixed by postgres, not configurable).
func PostgresSocketFilePath(poolerDir string, pgPort int) string {
	return filepath.Join(PostgresSocketDir(poolerDir), fmt.Sprintf(".s.PGSQL.%d", pgPort))
}

// PgBackRestCertFiles returns the fixed pgBackRest TLS material paths inside
// a cert directory: pgbackrest.crt, pgbackrest.key, ca.crt. This is the
// contract between pgctld's --pgbackrest-cert-dir and every consumer of the
// material (the pgbackrest-server.conf template, the local provisioner's cert
// generator, and the multipooler when it adopts cert paths from pgctld's
// Status).
func PgBackRestCertFiles(dir string) (certFile, keyFile, caFile string) {
	return filepath.Join(dir, "pgbackrest.crt"), filepath.Join(dir, "pgbackrest.key"), filepath.Join(dir, "ca.crt")
}
