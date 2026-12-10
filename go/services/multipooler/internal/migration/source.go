// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package migration

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/multigres/multigres/go/common/backingconn"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/tools/executil"
)

// source runs the external (old-database) side of a migration over the
// operator-supplied connection. It uses pgx rather than the multigres pgprotocol
// client, because on-prem/v2/v3 sources commonly use MD5 auth, which the
// pgprotocol client rejects. newSource opens one connection and caches it on
// the struct; every method reuses it, so one source drives all of a phase's
// source-side calls over one connection. The caller releases it with close.
type source struct {
	src  *backingconn.Conn
	ctx  context.Context
	conn *pgx.Conn
}

// migratorAppName is the application_name stamped on every migrator source
// connection. TerminateClientBackends excludes it so the hard-quiesce write-cut
// never kills the migrator's own (or a concurrent migrator) connection, and it
// makes migrator sessions identifiable in pg_stat_activity.
const migratorAppName = "multigres_migrator"

// dialConfig builds the pgx config a source is dialed with, from the connection alone. pgx parses
// the string every client of the connection is dialed with (Conn.LibpqString), so what the string
// leaves to the environment is what params.go says, and a bare string's gaps (PGPORT, PGSSLMODE,
// PGHOST, PGOPTIONS, a password file, a client certificate) are not filled in from it.
//
// pgx sends every key it does not parse itself to the server as a setting, so every key that is a
// parameter of the table is dropped from RuntimeParams, except application_name, which is one. What
// pgx has no parameter for is honored here: hostaddr by resolving each host to its address, the
// keepalives by the dialer. A service cannot be pinned, so PGSERVICE in the environment refuses
// every source.
func dialConfig(conn *backingconn.Conn) (*pgx.ConnConfig, error) {
	if os.Getenv("PGSERVICE") != "" {
		return nil, errors.New("PGSERVICE is set in the environment, which would add the settings of a service to every connection")
	}
	cfg, err := pgx.ParseConfig(conn.LibpqString())
	if err != nil {
		return nil, err
	}
	for key := range cfg.RuntimeParams {
		if key != "application_name" && backingconn.IsParam(key) {
			delete(cfg.RuntimeParams, key)
		}
	}
	cfg.Password = conn.Password

	if addrs, ok := conn.Params["hostaddr"]; ok {
		byHost := map[string][]string{}
		for i, addr := range strings.Split(addrs, ",") {
			byHost[conn.Hosts[i]] = append(byHost[conn.Hosts[i]], addr)
		}
		cfg.LookupFunc = func(_ context.Context, host string) ([]string, error) { return byHost[host], nil }
	}
	if dialer := keepaliveDialer(conn, cfg.ConnectTimeout); dialer != nil {
		cfg.DialFunc = dialer.DialContext
	}
	return cfg, nil
}

// keepaliveDialer is the dialer that honors the keepalives parameters of the connection, or nil
// when it has none, which leaves pgx the dialer it chose from connect_timeout. libpq counts in
// seconds, and 0 is the system default.
func keepaliveDialer(conn *backingconn.Conn, timeout time.Duration) *net.Dialer {
	number := func(key string) int { n, _ := strconv.Atoi(conn.Params[key]); return n }
	if !slices.ContainsFunc([]string{"keepalives", "keepalives_idle", "keepalives_interval", "keepalives_count"},
		func(key string) bool { _, ok := conn.Params[key]; return ok }) {
		return nil
	}
	dialer := &net.Dialer{Timeout: timeout}
	if _, ok := conn.Params["keepalives"]; ok && number("keepalives") == 0 {
		dialer.KeepAlive = -1
		return dialer
	}
	dialer.KeepAliveConfig = net.KeepAliveConfig{
		Enable:   true,
		Idle:     time.Duration(number("keepalives_idle")) * time.Second,
		Interval: time.Duration(number("keepalives_interval")) * time.Second,
		Count:    number("keepalives_count"),
	}
	return dialer
}

// newSource opens the source connection and caches it on the returned source;
// every method reuses it. The caller releases it with close.
//
// Rejects a Unix-domain socket host before dialing: CREATE CONNECTION has no
// authorization check on a connection's host, so a malicious DSN could point
// at the target's own trust-authenticated local socket instead of a genuine
// external source. Also checks every entry in cfg.Fallbacks, not just
// cfg.Host — pgx.ParseConfig keeps only the first host of a comma-separated
// list there, trying the rest as fallbacks, so a socket path hidden behind an
// unreachable first host would otherwise slip through.
func newSource(ctx context.Context, src *backingconn.Conn) (*source, error) {
	cfg, err := dialConfig(src)
	if err != nil {
		return nil, fmt.Errorf("parse source connection: %w", err)
	}
	if strings.HasPrefix(cfg.Host, "/") {
		return nil, errors.New("connect to source: a Unix-domain socket host is not permitted")
	}
	// Same rejection for every fallback host (see doc comment above).
	for _, fb := range cfg.Fallbacks {
		if strings.HasPrefix(fb.Host, "/") {
			return nil, errors.New("connect to source: a Unix-domain socket host is not permitted")
		}
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect to source: %w", err)
	}
	// Stamp a distinctive application_name so the hard-quiesce write-cut can
	// exclude migrator connections, overriding any application_name the
	// operator set in the DSN. migratorAppName is a compile-time constant, so
	// the inlined literal carries no injection risk.
	if _, err := conn.Exec(ctx, "SET application_name = '"+migratorAppName+"'"); err != nil {
		_ = conn.Close(ctx)
		return nil, fmt.Errorf("set migrator application_name on source: %w", err)
	}
	return &source{src: src, ctx: ctx, conn: conn}, nil
}

// close releases the cached connection if one is open. Safe to call more than
// once and on a source that never connected.
func (s *source) close() {
	if s.conn != nil {
		_ = s.conn.Close(s.ctx)
		s.conn = nil
		s.ctx = nil
	}
}

// SourceInfo captures source-server capabilities read at validation time.
type SourceInfo struct {
	// ServerVersionNum is PostgreSQL's numeric version (e.g. 160004).
	ServerVersionNum int
	// CanCreateSubscription is whether the DSN role can CREATE SUBSCRIPTION here
	// (superuser, or PG16+ with pg_create_subscription membership). This gates
	// EXPORT, where the source becomes the subscriber.
	CanCreateSubscription bool
}

// rolesQuery's last column is CanCreateSubscription: true for a superuser
// regardless of server version, or — on PG16+ only, where the pg_create_subscription
// role exists — a non-superuser who is a member of it. pg_has_role errors outright
// for a role name that doesn't exist, and pg_create_subscription doesn't exist
// before PG16, so the membership check is wrapped in a CASE gated on
// server_version_num: unlike a plain AND/OR, Postgres guarantees a CASE's
// branches short-circuit, so pg_has_role is never evaluated against a source
// older than PG16.
const rolesQuery = `
SELECT current_setting('server_version_num')::int,
       r.rolsuper,
	   r.rolreplication,
	   r.rolsuper OR CASE
	       WHEN current_setting('server_version_num')::int >= 160000
	       THEN pg_has_role(current_user, 'pg_create_subscription', 'MEMBER')
	       ELSE false
	   END
  FROM pg_roles r WHERE r.rolname = current_user`

// capabilities reads the source's version and the current role's attributes in a
// single pg_roles round-trip, then derives what the DSN role can do: whether it
// can create subscriptions (canCreateSubscription — superuser, or PG16+ with
// pg_create_subscription membership; gates EXPORT) and whether it can stream
// (canReplicate — rolsuper OR rolreplication).
func (s *source) capabilities() (info *SourceInfo, canReplicate bool, err error) {
	info = &SourceInfo{}
	var isSuper, isReplication bool
	if err = s.conn.QueryRow(s.ctx, rolesQuery).Scan(&info.ServerVersionNum, &isSuper, &isReplication, &info.CanCreateSubscription); err != nil {
		return nil, false, fmt.Errorf("read role attributes: %w", err)
	}
	return info, isSuper || isReplication, nil
}

// Info opens a connection and reads the source capabilities (version,
// subscribe-capability). Used to gate EXPORT before switching direction.
func (s *source) Info() (*SourceInfo, error) {
	info, _, err := s.capabilities()
	return info, err
}

// Validate checks that the source is usable for logical replication: wal_level
// must be logical, every table must exist and have a usable replica identity for
// UPDATE/DELETE (reject missing), and it returns a warning for any table using
// REPLICA IDENTITY FULL (works, but expensive). It also returns the source's
// capabilities (version, subscribe-capability) read on the same connection.
func (s *source) Validate(patterns []string) (info *SourceInfo, resolved []string, warnings []string, err error) {
	var walLevel string
	if err := s.conn.QueryRow(s.ctx, "SHOW wal_level").Scan(&walLevel); err != nil {
		return nil, nil, nil, fmt.Errorf("read wal_level: %w", err)
	}
	if walLevel != "logical" {
		return nil, nil, nil, fmt.Errorf("source wal_level is %q, must be logical", walLevel)
	}

	var canReplicate bool
	info, canReplicate, err = s.capabilities()
	if err != nil {
		return nil, nil, nil, err
	}

	// Role-level IMPORT permissions the migration will need later, checked now so
	// an under-privileged DSN fails at create rather than at start. The role must
	// be able to stream (REPLICATION) and create the publication (CREATE on the
	// database); table ownership and SELECT are checked per table below.
	if !canReplicate {
		return nil, nil, nil, errors.New("source role lacks the REPLICATION attribute (needed to stream); grant REPLICATION or use a replication-capable role")
	}
	var canCreateDB bool
	if err := s.conn.QueryRow(
		s.ctx,
		"SELECT has_database_privilege(current_user, current_database(), 'CREATE')",
	).Scan(&canCreateDB); err != nil {
		return nil, nil, nil, fmt.Errorf("read database CREATE privilege: %w", err)
	}
	if !canCreateDB {
		return nil, nil, nil, errors.New("source role lacks CREATE on the database (needed to create the publication)")
	}

	// Split the requested patterns into the "*" (all owned tables) marker, the
	// "schema.*" schema names, and the plain table names. readTableMetadata
	// resolves the wildcards and the named tables in a single query, returning the
	// concrete table list (de-duplicated, unspecified order) and per-table metadata.
	var tables, schemas []string
	allTables := false
	for _, e := range patterns {
		switch {
		case e == "*":
			allTables = true
		case strings.HasSuffix(e, ".*"):
			schemas = append(schemas, strings.TrimSuffix(e, ".*"))
		default:
			tables = append(tables, e)
		}
	}

	// The resolution query returns only rows that exist, so a typo'd schema or
	// table would silently vanish. Reject non-existent schemas ("schema.*") and
	// explicitly-named tables up front so they fail loudly at create.
	if err := s.checkSchemasExist(schemas); err != nil {
		return nil, nil, nil, err
	}
	if err := s.checkTablesExist(tables); err != nil {
		return nil, nil, nil, err
	}

	resolved, meta, err := s.readTableMetadata(allTables, schemas, tables)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(resolved) == 0 {
		return nil, nil, nil, errors.New("no tables to migrate (a wildcard matched no tables owned by the source role)")
	}
	// resolved order is unspecified; every entry exists (checked above).
	for _, tbl := range resolved {
		m := meta[tbl]
		if !m.isOwner {
			return nil, nil, nil, fmt.Errorf("source role does not own table %q", tbl)
		}
		if !m.canSelect {
			return nil, nil, nil, fmt.Errorf("source role lacks SELECT on table %q needed for initial copy", tbl)
		}
		// A bare `FOR TABLE <t>` (without ONLY) sets include_descendants, which is
		// a no-op for an ordinary table but means partition fan-out for a
		// partitioned one — not yet supported, so reject it here where the catalog
		// relkind is known (rather than in the parser, which cannot tell them apart).
		if m.relkind == relkindPartitioned {
			return nil, nil, nil, mterrors.NewFeatureNotSupported(
				fmt.Sprintf("table %q is a partitioned table; partitioned-table migration is not yet supported", tbl),
			)
		}

		switch m.relreplident {
		case replicaIdentityNothing:
			return nil, nil, nil, fmt.Errorf("table %q has no replica identity", tbl)
		case replicaIdentityDefault:
			if !m.hasPK {
				return nil, nil, nil, fmt.Errorf("table %q has no primary key and default replica identity; add a primary key, a unique index (REPLICA IDENTITY USING INDEX), or FULL", tbl)
			}
		case replicaIdentityFull:
			warnings = append(warnings, fmt.Sprintf("table %q uses REPLICA IDENTITY FULL (works, but expensive)", tbl))
		}
	}
	return info, resolved, warnings, nil
}

// tableMeta is the per-table validation data read from pg_class.
type tableMeta struct {
	relreplident string // pg_class.relreplident (n/d/f/i)
	relkind      string // pg_class.relkind (r = ordinary, p = partitioned)
	hasPK        bool
	isOwner      bool
	canSelect    bool
}

// relkindPartitioned is pg_class.relkind for a partitioned table (the parent).
const relkindPartitioned = "p"

const (
	replicaIdentityDefault = "d"
	replicaIdentityFull    = "f"
	replicaIdentityIndex   = "i"
	replicaIdentityNothing = "n"
)

// tableMetadataSQL resolves the requested tables and reads their validation
// metadata in one round-trip. It takes three parameters: $1 the "schema.*"
// schema names, $2 the explicitly-named tables, and $3 whether "*" (all
// search_path tables) was requested.
//
// Two CTEs name the inputs the main query matches against:
//   - tables: the OIDs of the explicitly-named tables ($2), each resolved with
//     to_regclass through the connection's search_path (so a bare "orders"
//     becomes public.orders). A name that doesn't resolve yields NULL, but the
//     caller rejects those via checkTablesExist before this query runs.
//   - schemas: the set of schema names to sweep whole. It is the union of the
//     connection's search_path schemas (current_schemas(true), included only
//     when $3 is true) and the explicit "schema.*" schemas ($1); both drop the
//     system schemas (pg_catalog, information_schema, pg_*).
//
// A table is included when its schema is in `schemas` (the wildcard path) or its
// oid is in `tables` (the explicit path). The wildcard path is restricted to
// ordinary tables (relkind r/p) the role owns, since v1 publishes them via
// CREATE PUBLICATION FOR TABLE (which needs ownership). The explicit path is
// unfiltered, so a named-but-unowned or non-ordinary table still surfaces (with
// isOwner false / a replica-identity error) rather than silently vanishing.
// Because it is a single SELECT over pg_class, a table matched by both paths
// yields exactly one row — dedup is automatic. Names are the canonical
// "schema.table"; row order is unspecified (callers treat it as a set).
const tableMetadataSQL = `
WITH
  tables  AS (SELECT to_regclass(t) AS table_oid FROM unnest($2::text[]) AS t),
  schemas AS (
  	SELECT schema_name
	  FROM unnest(current_schemas(true)) AS schema_name
	 WHERE schema_name NOT IN ('pg_catalog','information_schema')
	   AND schema_name NOT LIKE 'pg\_%'
	   AND $3::bool
	UNION ALL
	SELECT schema_name
	  FROM unnest($1::text[]) AS schema_name
	 WHERE schema_name NOT IN ('pg_catalog','information_schema')
	   AND schema_name NOT LIKE 'pg\_%'
  )
SELECT n.nspname::text,
	   c.relname::text,
       c.relreplident::text,
       c.relkind::text,
       EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary),
       pg_has_role(current_user, c.relowner, 'USAGE'),
       has_table_privilege(current_user, c.oid, 'SELECT')
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind IN ('r','p')
   AND pg_has_role(current_user, c.relowner, 'USAGE')
   AND n.nspname IN (SELECT schema_name FROM schemas)
    OR c.oid IN (SELECT table_oid FROM tables)
`

// checkTablesExist errors if any explicitly-named table cannot be resolved on the
// source (to_regclass returns NULL), listing every missing one. Symmetric with
// checkSchemasExist and needed because the resolution query returns only rows
// that exist, so a missing name would otherwise vanish silently.
func (s *source) checkTablesExist(tables []string) error {
	if len(tables) == 0 {
		return nil
	}
	rows, err := s.conn.Query(s.ctx,
		`SELECT t FROM unnest($1::text[]) AS t WHERE to_regclass(t) IS NULL ORDER BY t`, tables)
	if err != nil {
		return fmt.Errorf("check tables exist: %w", err)
	}
	defer rows.Close()
	var missing []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return fmt.Errorf("scan table: %w", err)
		}
		missing = append(missing, t)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("check tables exist: %w", err)
	}
	if len(missing) > 0 {
		return fmt.Errorf("source table(s) do not exist: %s", strings.Join(missing, ", "))
	}
	return nil
}

// checkSchemasExist errors if any requested "schema.*" schema is absent from the
// source, listing every missing one. This turns a typo'd schema into a create
// error instead of a wildcard that silently matches nothing.
func (s *source) checkSchemasExist(schemas []string) error {
	if len(schemas) == 0 {
		return nil
	}
	rows, err := s.conn.Query(s.ctx,
		`SELECT s FROM unnest($1::text[]) AS s
		  WHERE NOT EXISTS (SELECT 1 FROM pg_namespace n WHERE n.nspname = s)
		  ORDER BY s`, schemas)
	if err != nil {
		return fmt.Errorf("check schemas exist: %w", err)
	}
	defer rows.Close()
	var missing []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return fmt.Errorf("scan schema: %w", err)
		}
		missing = append(missing, s)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("check schemas exist: %w", err)
	}
	if len(missing) > 0 {
		return fmt.Errorf("source schema(s) do not exist: %s", strings.Join(missing, ", "))
	}
	return nil
}

// SchemasWithoutUsage returns those of schemas the connection's role has no
// USAGE on, sorted. pg_dump locks every table it dumps, which needs USAGE on
// the table's schema.
func (s *source) SchemasWithoutUsage(schemas []string) ([]string, error) {
	rows, err := s.conn.Query(s.ctx,
		`SELECT s FROM unnest($1::text[]) AS s
		  WHERE NOT pg_catalog.has_schema_privilege(s, 'USAGE')
		  ORDER BY s`, schemas)
	if err != nil {
		return nil, fmt.Errorf("check schema privileges: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var schema string
		if err := rows.Scan(&schema); err != nil {
			return nil, fmt.Errorf("check schema privileges: %w", err)
		}
		out = append(out, schema)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("check schema privileges: %w", err)
	}
	return out, nil
}

// schemaDependenciesSQL lists the roles and extensions the definitions of
// the schemas $1 use, as (kind, name) rows: the roles that own the objects
// pg_dump dumps, that their privileges name as grantee or grantor, that their
// policies name, and that the schemas' default privileges name; and the
// extensions installed in the schemas, or one of whose members an object in
// them depends on. pg_dump leaves out extension members, and so does this.
const schemaDependenciesSQL = `WITH s AS (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = ANY ($1::text[])),
objs AS (
  SELECT 'pg_catalog.pg_class'::regclass AS classid, oid, relowner AS owner, relacl AS acl FROM pg_catalog.pg_class WHERE relnamespace IN (SELECT oid FROM s)
  UNION ALL SELECT 'pg_catalog.pg_proc'::regclass, oid, proowner, proacl FROM pg_catalog.pg_proc WHERE pronamespace IN (SELECT oid FROM s)
  UNION ALL SELECT 'pg_catalog.pg_type'::regclass, oid, typowner, typacl FROM pg_catalog.pg_type WHERE typnamespace IN (SELECT oid FROM s)
  UNION ALL SELECT 'pg_catalog.pg_namespace'::regclass, oid, nspowner, nspacl FROM pg_catalog.pg_namespace WHERE oid IN (SELECT oid FROM s)
  UNION ALL SELECT 'pg_catalog.pg_collation'::regclass, oid, collowner, NULL FROM pg_catalog.pg_collation WHERE collnamespace IN (SELECT oid FROM s)
  UNION ALL SELECT 'pg_catalog.pg_conversion'::regclass, oid, conowner, NULL FROM pg_catalog.pg_conversion WHERE connamespace IN (SELECT oid FROM s)
  UNION ALL SELECT 'pg_catalog.pg_operator'::regclass, oid, oprowner, NULL FROM pg_catalog.pg_operator WHERE oprnamespace IN (SELECT oid FROM s)
  UNION ALL SELECT 'pg_catalog.pg_opclass'::regclass, oid, opcowner, NULL FROM pg_catalog.pg_opclass WHERE opcnamespace IN (SELECT oid FROM s)
  UNION ALL SELECT 'pg_catalog.pg_opfamily'::regclass, oid, opfowner, NULL FROM pg_catalog.pg_opfamily WHERE opfnamespace IN (SELECT oid FROM s)
  UNION ALL SELECT 'pg_catalog.pg_statistic_ext'::regclass, oid, stxowner, NULL FROM pg_catalog.pg_statistic_ext WHERE stxnamespace IN (SELECT oid FROM s)
  UNION ALL SELECT 'pg_catalog.pg_ts_config'::regclass, oid, cfgowner, NULL FROM pg_catalog.pg_ts_config WHERE cfgnamespace IN (SELECT oid FROM s)
  UNION ALL SELECT 'pg_catalog.pg_ts_dict'::regclass, oid, dictowner, NULL FROM pg_catalog.pg_ts_dict WHERE dictnamespace IN (SELECT oid FROM s)
),
dumped AS (
  SELECT * FROM objs o WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
    WHERE d.classid = o.classid AND d.objid = o.oid AND d.objsubid = 0 AND d.deptype = 'e')
),
roles AS (
  SELECT owner AS r FROM dumped
  UNION SELECT (pg_catalog.aclexplode(acl)).grantee FROM dumped WHERE acl IS NOT NULL
  UNION SELECT (pg_catalog.aclexplode(acl)).grantor FROM dumped WHERE acl IS NOT NULL
  UNION SELECT (pg_catalog.aclexplode(a.attacl)).grantee FROM pg_catalog.pg_attribute a JOIN dumped o ON o.classid = 'pg_catalog.pg_class'::regclass AND a.attrelid = o.oid WHERE a.attacl IS NOT NULL
  UNION SELECT (pg_catalog.aclexplode(a.attacl)).grantor FROM pg_catalog.pg_attribute a JOIN dumped o ON o.classid = 'pg_catalog.pg_class'::regclass AND a.attrelid = o.oid WHERE a.attacl IS NOT NULL
  UNION SELECT unnest(p.polroles) FROM pg_catalog.pg_policy p JOIN dumped o ON o.classid = 'pg_catalog.pg_class'::regclass AND p.polrelid = o.oid
  UNION SELECT defaclrole FROM pg_catalog.pg_default_acl WHERE defaclnamespace IN (SELECT oid FROM s)
  UNION SELECT (pg_catalog.aclexplode(defaclacl)).grantee FROM pg_catalog.pg_default_acl WHERE defaclnamespace IN (SELECT oid FROM s)
)
SELECT 'role', rolname::text FROM roles JOIN pg_catalog.pg_roles ON pg_roles.oid = roles.r
UNION
SELECT 'extension', e.extname::text FROM pg_catalog.pg_extension e
 WHERE e.extnamespace IN (SELECT oid FROM s)
    OR EXISTS (SELECT 1 FROM dumped o JOIN pg_catalog.pg_depend d ON d.classid = o.classid AND d.objid = o.oid
               JOIN pg_catalog.pg_depend m ON m.classid = d.refclassid AND m.objid = d.refobjid AND m.deptype = 'e'
                AND m.refclassid = 'pg_catalog.pg_extension'::regclass AND m.refobjid = e.oid)
ORDER BY 1, 2`

// SchemaDependencies returns the roles and extensions the definitions of
// schemas use (see schemaDependenciesSQL), each sorted.
func (s *source) SchemaDependencies(schemas []string) (roles, extensions []string, err error) {
	rows, err := s.conn.Query(s.ctx, schemaDependenciesSQL, schemas)
	if err != nil {
		return nil, nil, fmt.Errorf("read the roles and extensions the schemas use: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var kind, name string
		if err := rows.Scan(&kind, &name); err != nil {
			return nil, nil, fmt.Errorf("read the roles and extensions the schemas use: %w", err)
		}
		if kind == "role" {
			roles = append(roles, name)
		} else {
			extensions = append(extensions, name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("read the roles and extensions the schemas use: %w", err)
	}
	return roles, extensions, nil
}

// OutsideReference is an object in the schemas an import copies that
// depends on an object outside them.
type OutsideReference struct {
	// Object and Referenced name the two objects, as pg_identify_object
	// does: "table constraint fk on app.items", "table auth.users".
	Object, Referenced string
	// Type, Names and Args are the referenced object's address, as
	// pg_identify_object_as_address gives it, for pg_get_object_address.
	Type        string
	Names, Args []string
}

// outsideReferencesSQL lists the dependencies (pg_depend deptype 'n' or 'a')
// of the objects in the schemas $1 on objects in other schemas, other than
// the system's and extension members (see SchemaDependencies). A default,
// rule, trigger or policy is in its table's schema. A reference to an index
// goes with one to its table, so it is left out. Function bodies are not
// parsed, and what they use is not listed.
const outsideReferencesSQL = `WITH sel AS (SELECT unnest($1::text[]) AS nspname),
d AS (
  SELECT DISTINCT d.classid, d.objid, d.refclassid, d.refobjid
    FROM pg_catalog.pg_depend d
   WHERE d.deptype IN ('n', 'a')
     AND d.refclassid <> 'pg_catalog.pg_namespace'::regclass
),
pairs AS (
  SELECT o.type || ' ' || o.identity AS object, r.type AS ref_type, r.identity AS ref_identity,
         d.refclassid, d.refobjid
    FROM d
   CROSS JOIN LATERAL pg_catalog.pg_identify_object(d.classid, d.objid, 0) o
   CROSS JOIN LATERAL pg_catalog.pg_identify_object(d.refclassid, d.refobjid, 0) r
   WHERE COALESCE(o.schema, (
           SELECT n.nspname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE c.oid = CASE d.classid
              WHEN 'pg_catalog.pg_attrdef'::regclass THEN (SELECT adrelid FROM pg_catalog.pg_attrdef WHERE oid = d.objid)
              WHEN 'pg_catalog.pg_rewrite'::regclass THEN (SELECT ev_class FROM pg_catalog.pg_rewrite WHERE oid = d.objid)
              WHEN 'pg_catalog.pg_trigger'::regclass THEN (SELECT tgrelid FROM pg_catalog.pg_trigger WHERE oid = d.objid)
              WHEN 'pg_catalog.pg_policy'::regclass THEN (SELECT polrelid FROM pg_catalog.pg_policy WHERE oid = d.objid)
            END)) IN (SELECT nspname FROM sel)
     AND r.schema IS NOT NULL
     AND r.type <> 'index'
     AND r.schema NOT IN (SELECT nspname FROM sel)
     AND r.schema NOT IN ('pg_catalog', 'information_schema')
     AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend e
                      WHERE e.classid = d.refclassid AND e.objid = d.refobjid AND e.deptype = 'e')
)
SELECT p.object, p.ref_type || ' ' || p.ref_identity, a.type, a.object_names::text[], a.object_args::text[]
  FROM pairs p
 CROSS JOIN LATERAL pg_catalog.pg_identify_object_as_address(p.refclassid, p.refobjid, 0) a
 ORDER BY 1, 2`

// OutsideReferences returns the dependencies of objects in schemas on
// objects outside them (see outsideReferencesSQL), sorted.
func (s *source) OutsideReferences(schemas []string) ([]OutsideReference, error) {
	rows, err := s.conn.Query(s.ctx, outsideReferencesSQL, schemas)
	if err != nil {
		return nil, fmt.Errorf("read references outside the schemas: %w", err)
	}
	defer rows.Close()
	var out []OutsideReference
	for rows.Next() {
		var r OutsideReference
		if err := rows.Scan(&r.Object, &r.Referenced, &r.Type, &r.Names, &r.Args); err != nil {
			return nil, fmt.Errorf("read references outside the schemas: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read references outside the schemas: %w", err)
	}
	return out, nil
}

// extensionConfigTablesSQL lists the configuration tables of extensions in
// the schemas $1 (pg_extension.extconfig), with the condition that selects
// the rows a user added (extcondition, a WHERE clause, or empty for all).
const extensionConfigTablesSQL = `SELECT pg_catalog.format('%I.%I', n.nspname, c.relname), COALESCE(e.extcondition[u.i], '')
  FROM pg_catalog.pg_extension e
  CROSS JOIN LATERAL pg_catalog.unnest(e.extconfig) WITH ORDINALITY AS u(cfg, i)
  JOIN pg_catalog.pg_class c ON c.oid = u.cfg
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY ($1::text[]) AND c.relkind = 'r'
 ORDER BY 1`

// ExtensionTablesWithRows returns the configuration tables of extensions in
// schemas that hold rows a user added, by their condition, sorted. The
// checks run in a read-only transaction, since the conditions come from the
// source's catalog.
func (s *source) ExtensionTablesWithRows(schemas []string) ([]string, error) {
	tx, err := s.conn.BeginTx(s.ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("read extension configuration tables: %w", err)
	}
	defer func() { _ = tx.Rollback(s.ctx) }()
	rows, err := tx.Query(s.ctx, extensionConfigTablesSQL, schemas)
	if err != nil {
		return nil, fmt.Errorf("read extension configuration tables: %w", err)
	}
	type configTable struct{ name, condition string }
	var tables []configTable
	for rows.Next() {
		var t configTable
		if err := rows.Scan(&t.name, &t.condition); err != nil {
			rows.Close()
			return nil, fmt.Errorf("read extension configuration tables: %w", err)
		}
		tables = append(tables, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read extension configuration tables: %w", err)
	}
	var withRows []string
	for _, t := range tables {
		var has bool
		if err := tx.QueryRow(s.ctx, "SELECT EXISTS (SELECT 1 FROM "+t.name+" "+t.condition+")").Scan(&has); err != nil {
			return nil, fmt.Errorf("read extension configuration table %s: %w", t.name, err)
		}
		if has {
			withRows = append(withRows, t.name)
		}
	}
	return withRows, nil
}

// readTableMetadata resolves the "*" (allTables) and "schema.*" (schemas)
// wildcards together with the explicit table names in a single query and reads
// each matched table's validation metadata. It returns the concrete table list
// (canonical "schema.table", unspecified order, already unique) and the metadata
// keyed by that name.
func (s *source) readTableMetadata(allTables bool, schemas, explicit []string) ([]string, map[string]tableMeta, error) {
	rows, err := s.conn.Query(s.ctx, tableMetadataSQL, schemas, explicit, allTables)
	if err != nil {
		return nil, nil, fmt.Errorf("read table metadata: %w", err)
	}
	defer rows.Close()
	meta := make(map[string]tableMeta)
	var resolved []string
	for rows.Next() {
		var nspname, relname string
		var m tableMeta
		if err := rows.Scan(&nspname, &relname, &m.relreplident, &m.relkind, &m.hasPK, &m.isOwner, &m.canSelect); err != nil {
			return nil, nil, fmt.Errorf("scan table metadata: %w", err)
		}
		if err := checkQualifiedNamePartsSupported(nspname, relname); err != nil {
			return nil, nil, err
		}
		name := nspname + "." + relname
		meta[name] = m
		resolved = append(resolved, name) // single SELECT over pg_class => already unique
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("read table metadata: %w", err)
	}
	return resolved, meta, nil
}

// checkQualifiedNamePartsSupported rejects a schema or table name containing
// a literal dot or an embedded newline — both valid in a quoted PostgreSQL
// identifier, and both unsafe for this package to carry further once resolved
// for migration.
//
//   - A literal dot: the canonical name joins schema and table with a bare
//     dot, and quoteQualifiedName later splits on that same dot to rebuild
//     DDL. A dot inside either part makes that split ambiguous — e.g. schema
//     "my.schema" with table "orders" joins to "my.schema.orders" and splits
//     back as schema "my", table "schema.orders", silently misidentifying the
//     relation (and, for DropTables's CASCADE, risking an unrelated existing
//     target table).
//   - An embedded newline: pg_dump emits a quoted identifier's raw bytes
//     verbatim, and DumpSchema itself does line-based processing on that
//     output (stripping psql meta-commands) — a crafted identifier could
//     split a legitimate DDL statement across lines in a way that processing
//     mishandles.
func checkQualifiedNamePartsSupported(nspname, relname string) error {
	if strings.ContainsAny(nspname, ".\n\r") || strings.ContainsAny(relname, ".\n\r") {
		name := nspname + "." + relname
		switch {
		case strings.Contains(nspname, ".") || strings.Contains(relname, "."):
			return mterrors.NewFeatureNotSupported(
				fmt.Sprintf("table %q: a literal dot in the schema or table name is not yet supported (ambiguous with the schema.table separator)", name),
			)
		default:
			return mterrors.NewFeatureNotSupported(
				fmt.Sprintf("table %q: a newline in the schema or table name is not supported", name),
			)
		}
	}
	return nil
}

// DumpSchema runs pg_dump --schema-only against the source for the named tables
// and strips psql backslash meta-commands (pg_dump emits a few that only psql
// understands). pg_dump accepts a libpq conninfo as its dbname argument, but
// any password in it must not travel that way: positional/flag arguments are
// visible to any local user or co-resident process that can read this
// process's argv. The password is left out of the conninfo passed as the
// argument and supplied instead via the PGPASSWORD environment variable,
// which libpq checks when the conninfo has no password of its own.
//
// The returned dump is applied by ApplySchema exactly as pg_dump wrote it,
// including any trigger fire-mode statement a source trigger carries — this
// package does not try to textually identify and strip it from pg_dump's
// output. DisableUserTriggers, called right after ApplySchema, neutralizes it
// instead.
func (s *source) DumpSchema(tables []string) (string, error) {
	args := dumpSchemaArgs(tables)
	// The dbname argument is the string a libpq client is dialed with (Conn.LibpqString), without
	// the password (see above).
	noPassword := s.src.Clone()
	noPassword.Password = ""
	args = append(args, noPassword.LibpqString())
	cmd := executil.Command(s.ctx, "pg_dump", args...)
	cmd.AddEnv("PGPASSWORD=" + s.src.Password)
	out, err := cmd.Output()
	if err != nil {
		// pg_dump's standard error says why; it never repeats the password, which was not an argument.
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
			return "", fmt.Errorf("pg_dump: %w: %s", err, strings.TrimSpace(string(exitErr.Stderr)))
		}
		return "", fmt.Errorf("pg_dump: %w", err)
	}
	return stripMetaCommands(string(out)), nil
}

// DumpSchemas dumps the definitions of schemas from the source, owners and
// privileges included, as a script ApplySchema runs. Each schema's own
// statements, its CREATE SCHEMA, owner, privileges and comment, are kept only
// for the schemas in create, which do not exist on the target yet; for the
// others they are left out, and the target's schema is left as it is. The
// script goes through rewriteDump (see dumpImportRules). The password travels
// as for DumpSchema.
func (s *source) DumpSchemas(schemas, create []string) (string, error) {
	args := []string{"--schema-only", "--no-publications", "--no-subscriptions"}
	for _, schema := range schemas {
		// Quoted, the name is an exact, case-sensitive literal rather than a
		// pattern.
		args = append(args, "--schema="+ast.QuoteIdentifier(schema))
	}
	noPassword := s.src.Clone()
	noPassword.Password = ""
	args = append(args, noPassword.LibpqString())
	out, err := runDumpTool(executil.Command(s.ctx, "pg_dump", args...).AddEnv("PGPASSWORD="+s.src.Password), "pg_dump")
	if err != nil {
		return "", err
	}
	return rewriteDump(string(out), dumpImportRules(schemas, create)...)
}

// runDumpTool runs pg_dump or pg_restore and returns its standard output. A
// failure carries its standard error, which never holds the password.
func runDumpTool(cmd *executil.Cmd, name string) ([]byte, error) {
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
			return nil, fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(string(exitErr.Stderr)))
		}
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return out, nil
}

// stripMetaCommands drops the psql backslash meta-commands pg_dump and
// pg_restore emit, which only psql understands.
func stripMetaCommands(script string) string {
	var b strings.Builder
	for line := range strings.SplitSeq(script, "\n") {
		if strings.HasPrefix(line, "\\") {
			continue
		}
		b.WriteString(line)
		b.WriteString("\n")
	}
	return b.String()
}

// pgDumpVersionNum runs pg_dump --version and returns its version as
// server_version_num does: major*10000 + minor.
func pgDumpVersionNum(ctx context.Context) (int, error) {
	out, err := runDumpTool(executil.Command(ctx, "pg_dump", "--version"), "pg_dump")
	if err != nil {
		return 0, err
	}
	return parsePgDumpVersion(string(out))
}

// parsePgDumpVersion parses pg_dump --version output, such as
// "pg_dump (PostgreSQL) 17.12 (Homebrew)".
func parsePgDumpVersion(out string) (int, error) {
	fields := strings.Fields(out)
	if len(fields) < 3 || fields[0] != "pg_dump" {
		return 0, fmt.Errorf("unrecognized pg_dump version %q", strings.TrimSpace(out))
	}
	major, minor, _ := strings.Cut(fields[2], ".")
	// A development build reads "18devel" or "18beta1": its minor is 0.
	ma, err := strconv.Atoi(leadingDigits(major))
	if err != nil {
		return 0, fmt.Errorf("unrecognized pg_dump version %q", strings.TrimSpace(out))
	}
	mi, _ := strconv.Atoi(leadingDigits(minor))
	return ma*10000 + mi, nil
}

// leadingDigits returns the digits s starts with.
func leadingDigits(s string) string {
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	return s[:i]
}

// dumpSchemaArgs builds the fixed pg_dump flags plus one --table= per table.
// pg_dump's --table treats its argument as a pattern, not a literal name — an
// unquoted table name containing a pattern metacharacter (*, ?, [...], all
// valid in a quoted Postgres identifier) would match beyond the exact table
// resolved for this migration, dumping schema this migration never selected.
// quoteQualifiedName double-quotes each identifier part, which pg_dump takes
// as an exact, case-sensitive literal rather than a pattern.
func dumpSchemaArgs(tables []string) []string {
	args := []string{"--schema-only", "--no-owner", "--no-privileges", "--no-publications", "--no-subscriptions"}
	for _, tbl := range tables {
		args = append(args, "--table="+quoteQualifiedName(tbl))
	}
	return args
}

// CreatePublication creates a publication FOR TABLE the given tables on the
// source (IMPORT direction: the source is the publisher).
func (s *source) CreatePublication(name string, tables []string) error {
	if _, err := s.conn.Exec(s.ctx, createPublicationSQL(name, tables)); err != nil {
		return fmt.Errorf("create publication on source: %w", err)
	}
	return nil
}

// DropPublication drops a publication on the source. Idempotent.
func (s *source) DropPublication(name string) error {
	if _, err := s.conn.Exec(s.ctx, "DROP PUBLICATION IF EXISTS "+ast.QuoteIdentifier(name)); err != nil {
		return fmt.Errorf("drop publication on source: %w", err)
	}
	return nil
}

// SetReadOnly quiesces (or un-quiesces) the source by flipping
// default_transaction_read_only cluster-wide and reloading, so the barrier is in
// effect for every session — including ones opened after this call returns, not
// just this one. New transactions are affected; the operator is responsible for
// stopping in-flight application writes during a cutover.
//
// Un-quiescing (ro=false) uses ALTER SYSTEM RESET, not SET ... = off: RESET
// removes the override this function's own earlier SET ro=true call wrote into
// postgresql.auto.conf, letting whatever the operator had configured in
// postgresql.conf take effect again. A hardcoded SET ... = off would instead
// permanently force the GUC off — silently discarding an operator who had
// configured the source read-only as a hardening measure of their own, well
// before this migration ever quiesced it.
func (s *source) SetReadOnly(ro bool) error {
	stmt := "ALTER SYSTEM RESET default_transaction_read_only"
	if ro {
		stmt = "ALTER SYSTEM SET default_transaction_read_only = on"
	}
	if _, err := s.conn.Exec(s.ctx, stmt); err != nil {
		return fmt.Errorf("set source read_only: %w", err)
	}
	if _, err := s.conn.Exec(s.ctx, "SELECT pg_reload_conf()"); err != nil {
		return fmt.Errorf("reload source conf: %w", err)
	}
	// Also set it on THIS session. ALTER SYSTEM + pg_reload_conf() propagates
	// asynchronously (the reload is processed between statements, and only by other
	// backends at their next transaction), so a caller that writes on this same
	// connection right after — e.g. teardown's DROP PUBLICATION after un-quiescing
	// on a graceful IMPORT drop — would otherwise still run read-only and fail. The
	// session SET takes effect immediately for this connection.
	return s.setSessionReadOnly(ro)
}

// setSessionReadOnly sets default_transaction_read_only for the current session
// only, leaving the cluster-wide barrier (set by a prior SetReadOnly) untouched
// for every other session. Used where this connection's own catalog change (not
// a client write) must proceed while app clients stay fenced.
func (s *source) setSessionReadOnly(ro bool) error {
	val := "off"
	if ro {
		val = "on"
	}
	if _, err := s.conn.Exec(s.ctx, "SET default_transaction_read_only = "+val); err != nil {
		return fmt.Errorf("set source read_only (session): %w", err)
	}
	return nil
}

// TerminateClientBackends disconnects every ordinary client backend on the
// source database except the migrator's own connections, so a hard quiesce
// leaves no in-flight writer able to commit after the drain barrier. It
// targets only backend_type = 'client backend', never walsenders, background
// workers, or the logical-replication apply/tablesync workers, so replication
// is untouched. It excludes rows matching both application_name =
// migratorAppName and usename = current_user, so it never kills the migrator,
// this or a concurrent one; application_name alone is a freely client-settable
// GUC an ordinary application could spoof to dodge termination, so it must
// also match current_user, which an unprivileged application role cannot
// assume. pg_terminate_backend requires no more than the pg_signal_backend
// role for same-database peers; the migrator's admin/superuser DSN has it.
// Call under default_transaction_read_only=on so terminated clients cannot
// reconnect and write before the LSN is captured. pg_terminate_backend only
// signals the backend, so it also waits until no matching backend remains, so
// a commit already in flight finishes before the caller captures the LSN.
// Idempotent.
func (s *source) TerminateClientBackends() error {
	ctx, cancel := context.WithTimeout(s.ctx, terminateClientBackendsWait)
	defer cancel()
	for {
		if _, err := s.conn.Exec(ctx, terminateClientBackendsSQL, migratorAppName); err != nil {
			return fmt.Errorf("terminate source client backends: %w", err)
		}
		var remaining int
		if err := s.conn.QueryRow(ctx, remainingClientBackendsSQL, migratorAppName).Scan(&remaining); err != nil {
			return fmt.Errorf("count remaining source client backends: %w", err)
		}
		if remaining == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%d source client backend(s) still connected after terminate: %w", remaining, ctx.Err())
		case <-time.After(terminateClientBackendsPoll):
		}
	}
}

// terminateClientBackendsWait bounds how long TerminateClientBackends waits for
// signalled backends to exit; terminateClientBackendsPoll is the re-check
// interval.
const (
	terminateClientBackendsWait = 10 * time.Second
	terminateClientBackendsPoll = 50 * time.Millisecond
)

// remainingClientBackendsSQL counts the backends terminateClientBackendsSQL
// targets; the two filters must stay identical.
const remainingClientBackendsSQL = `SELECT count(*)
	FROM pg_stat_activity
	WHERE datname = current_database()
	  AND pid <> pg_backend_pid()
	  AND backend_type = 'client backend'
	  AND NOT (application_name = $1 AND usename = current_user)`

// terminateClientBackendsSQL is the query behind TerminateClientBackends (see
// its doc comment); it additionally excludes pg_backend_pid() so the caller
// never terminates itself.
const terminateClientBackendsSQL = `SELECT pg_terminate_backend(pid)
	FROM pg_stat_activity
	WHERE datname = current_database()
	  AND pid <> pg_backend_pid()
	  AND backend_type = 'client backend'
	  AND NOT (application_name = $1 AND usename = current_user)`

// RevokeConnect revokes CONNECT on the source database from PUBLIC and the
// given roles, so neither can reconnect and write once the source becomes a
// subscriber. It complements TerminateClientBackends and the read-only
// default: those can be bypassed with BEGIN READ WRITE, losing CONNECT
// cannot. PUBLIC is always revoked, even with an empty role list, since it
// normally holds CONNECT regardless of QuiesceRoles. Superusers bypass the
// CONNECT check. GrantConnect reverses this on rollback or teardown.
//
// Before revoking PUBLIC it grants CONNECT directly to the migrator's own
// role (current_user), so a role that only reached the database through
// PUBLIC can still reconnect for the rest of the cutover and the later
// restore. That grant is never undone: the role is the migrator's own
// identity, never a fenced application role (checkQuiesceRoles rejects it).
// Idempotent.
func (s *source) RevokeConnect(roles []string) error {
	db, err := s.currentDatabase()
	if err != nil {
		return err
	}
	var self string
	if err := s.conn.QueryRow(s.ctx, "SELECT current_user").Scan(&self); err != nil {
		return fmt.Errorf("read source current_user: %w", err)
	}
	if _, err := s.conn.Exec(s.ctx, "GRANT CONNECT ON DATABASE "+ast.QuoteIdentifier(db)+" TO "+ast.QuoteIdentifier(self)); err != nil {
		return fmt.Errorf("grant connect to migrator role on source: %w", err)
	}
	for _, stmt := range connectGrantSQL(false, true, db, roles) {
		if _, err := s.conn.Exec(s.ctx, stmt); err != nil {
			return fmt.Errorf("revoke connect on source: %w", err)
		}
	}
	// Also cap CONNECTION LIMIT to 0: REVOKE above only removes each role's own
	// direct grant, not one inherited from a group role, and CONNECTION LIMIT
	// is enforced regardless of how CONNECT is derived.
	zero := make(map[string]int32, len(roles))
	for _, r := range roles {
		zero[r] = 0
	}
	if err := s.SetConnLimits(zero); err != nil {
		return err
	}
	return s.verifyRevoked()
}

// verifyRevoked checks that RevokeConnect took effect. GRANT and REVOKE ... ON
// DATABASE by a role that is neither a superuser nor the database owner only
// raise a WARNING, not an error, so without this a migrator role lacking that
// privilege would report success while PUBLIC could still connect and write.
// It also checks that the migrator itself kept CONNECT, which RevokeConnect
// grants it directly for exactly that reason.
func (s *source) verifyRevoked() error {
	has, err := s.PublicHasConnect()
	if err != nil {
		return err
	}
	if has {
		return errors.New("PUBLIC still holds CONNECT on the source after REVOKE: the migrator's role must be a superuser or own the database")
	}
	var self bool
	if err := s.conn.QueryRow(s.ctx, "SELECT has_database_privilege(current_user, current_database(), 'CONNECT')").Scan(&self); err != nil {
		return fmt.Errorf("read the migrator role's CONNECT privilege: %w", err)
	}
	if !self {
		return errors.New("the migrator's role lost CONNECT on the source after REVOKE and could not reconnect")
	}
	return nil
}

// GrantConnect restores the CONNECT privilege revoked by RevokeConnect,
// granting it back to each named role so applications can reach the source
// again once it is a publisher or primary. restorePublic additionally
// restores PUBLIC; pass Migration.PublicHadConnect so PUBLIC is only
// restored when it genuinely had CONNECT before. Idempotent; a no-op when
// there is nothing to restore. Best-effort at teardown: a failure is
// logged, not returned, so it never blocks a drop.
func (s *source) GrantConnect(roles []string, restorePublic bool, connLimits map[string]int32) error {
	// Connection limits are restored even when no CONNECT grant is, since a role
	// that only had group-inherited CONNECT was still capped to 0.
	if len(roles) > 0 || restorePublic {
		db, err := s.currentDatabase()
		if err != nil {
			return err
		}
		for _, stmt := range connectGrantSQL(true, restorePublic, db, roles) {
			if _, err := s.conn.Exec(s.ctx, stmt); err != nil {
				return fmt.Errorf("grant connect on source: %w", err)
			}
		}
	}
	return s.SetConnLimits(connLimits)
}

// PublicHasConnect reports whether the PUBLIC pseudo-role currently holds
// CONNECT on the source database. Call before RevokeConnect so the result
// can be persisted for GrantConnect's later restore.
func (s *source) PublicHasConnect() (bool, error) {
	var has bool
	if err := s.conn.QueryRow(s.ctx, "SELECT has_database_privilege('public', current_database(), 'CONNECT')").Scan(&has); err != nil {
		return false, fmt.Errorf("read source PUBLIC CONNECT privilege: %w", err)
	}
	return has, nil
}

// RolesHadConnect reports, per named role, whether it holds its own direct
// CONNECT grant on the source database, as opposed to access inherited
// through PUBLIC or a group role, which has_database_privilege alone cannot
// distinguish. Call before RevokeConnect so the result can be persisted for
// GrantConnect's later restore, which must only re-grant roles that held a
// personal grant. A role missing from the returned map was not found on the
// source.
func (s *source) RolesHadConnect(roles []string) (map[string]bool, error) {
	rows, err := s.conn.Query(s.ctx, `SELECT r.rolname, EXISTS (
		SELECT 1 FROM aclexplode(COALESCE(d.datacl, acldefault('d', d.datdba))) a
		WHERE a.grantee = r.oid AND a.privilege_type = 'CONNECT'
	) FROM pg_roles r, pg_database d
	WHERE d.datname = current_database() AND r.rolname = ANY($1::text[])`, roles)
	if err != nil {
		return nil, fmt.Errorf("read source role CONNECT grants: %w", err)
	}
	defer rows.Close()
	hadConnect := make(map[string]bool, len(roles))
	for rows.Next() {
		var name string
		var had bool
		if err := rows.Scan(&name, &had); err != nil {
			return nil, fmt.Errorf("scan role CONNECT grant: %w", err)
		}
		hadConnect[name] = had
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read source role CONNECT grants: %w", err)
	}
	return hadConnect, nil
}

// RoleConnLimits reads each named role's current pg_roles.rolconnlimit,
// where -1 means no limit. Call before RevokeConnect zeroes them, so
// GrantConnect's later restore can set each role back to its original limit
// instead of assuming unlimited. A role missing from the returned map was
// not found on the source.
func (s *source) RoleConnLimits(roles []string) (map[string]int32, error) {
	rows, err := s.conn.Query(s.ctx, "SELECT rolname, rolconnlimit FROM pg_roles WHERE rolname = ANY($1::text[])", roles)
	if err != nil {
		return nil, fmt.Errorf("read source role connection limits: %w", err)
	}
	defer rows.Close()
	limits := make(map[string]int32, len(roles))
	for rows.Next() {
		var name string
		var limit int32
		if err := rows.Scan(&name, &limit); err != nil {
			return nil, fmt.Errorf("scan role connection limit: %w", err)
		}
		limits[name] = limit
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read source role connection limits: %w", err)
	}
	return limits, nil
}

// SetConnLimits sets each named role's CONNECTION LIMIT to the given value.
// Postgres enforces this at authentication time regardless of how a role
// derives its CONNECT privilege. ALTER ROLE ... CONNECTION LIMIT is a
// role-level, instance-wide attribute, not scoped to the migration's
// database like CONNECT, so a fenced role is also capped on every other
// database on the instance until the limit is restored. A no-op for an empty
// map.
func (s *source) SetConnLimits(limits map[string]int32) error {
	for role, limit := range limits {
		stmt := fmt.Sprintf("ALTER ROLE %s CONNECTION LIMIT %d", ast.QuoteIdentifier(role), limit)
		if _, err := s.conn.Exec(s.ctx, stmt); err != nil {
			return fmt.Errorf("set connection limit for role %q: %w", role, err)
		}
	}
	return nil
}

// connectGrantSQL builds the GRANT or REVOKE CONNECT statements for the
// database and roles, plus PUBLIC when includePublic is set. Every
// identifier is quoted. includePublic still produces the PUBLIC statement
// with an empty role list, since PUBLIC's CONNECT is the real barrier
// against a fresh connection writing after the quiesce. Returns nil when
// there is nothing to do.
func connectGrantSQL(grant, includePublic bool, db string, roles []string) []string {
	if len(roles) == 0 && !includePublic {
		return nil
	}
	verb, dir := "REVOKE", "FROM"
	if grant {
		verb, dir = "GRANT", "TO"
	}
	prefix := verb + " CONNECT ON DATABASE " + ast.QuoteIdentifier(db) + " " + dir + " "
	var stmts []string
	if includePublic {
		stmts = append(stmts, prefix+"PUBLIC")
	}
	for _, r := range roles {
		stmts = append(stmts, prefix+ast.QuoteIdentifier(r))
	}
	return stmts
}

// checkQuiesceRoles validates operator-supplied quiesce roles at create
// time: each must exist on the source, none may be the DSN's own role,
// since revoking its CONNECT could lock out the migrator, and none may be
// a superuser, since superusers can't be fenced by REVOKE CONNECT or
// CONNECTION LIMIT. Returns a clear create-time error rather than failing
// mid-cutover. A no-op when roles is empty.
func (s *source) checkQuiesceRoles(roles []string) error {
	if len(roles) == 0 {
		return nil
	}
	var currentUser string
	if err := s.conn.QueryRow(s.ctx, "SELECT current_user").Scan(&currentUser); err != nil {
		return fmt.Errorf("read source current_user: %w", err)
	}
	for _, r := range roles {
		if r == currentUser {
			return fmt.Errorf("quiesce role %q is the source connection's own role; revoking its CONNECT would lock out the migrator", r)
		}
	}
	rows, err := s.conn.Query(s.ctx,
		`SELECT r FROM unnest($1::text[]) AS r WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) ORDER BY r`, roles)
	if err != nil {
		return fmt.Errorf("check quiesce roles exist: %w", err)
	}
	defer rows.Close()
	var missing []string
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			return fmt.Errorf("scan quiesce role: %w", err)
		}
		missing = append(missing, r)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("check quiesce roles exist: %w", err)
	}
	if len(missing) > 0 {
		return fmt.Errorf("source quiesce role(s) do not exist: %s", strings.Join(missing, ", "))
	}
	// Superusers bypass REVOKE CONNECT and CONNECTION LIMIT entirely, so reject
	// them here rather than fail to fence them mid-cutover.
	superRows, err := s.conn.Query(s.ctx,
		`SELECT rolname FROM pg_roles WHERE rolname = ANY($1::text[]) AND rolsuper ORDER BY rolname`, roles)
	if err != nil {
		return fmt.Errorf("check quiesce roles for superuser: %w", err)
	}
	defer superRows.Close()
	var supers []string
	for superRows.Next() {
		var r string
		if err := superRows.Scan(&r); err != nil {
			return fmt.Errorf("scan quiesce role: %w", err)
		}
		supers = append(supers, r)
	}
	if err := superRows.Err(); err != nil {
		return fmt.Errorf("check quiesce roles for superuser: %w", err)
	}
	if len(supers) > 0 {
		return fmt.Errorf("source quiesce role(s) are superusers and cannot be fenced by REVOKE CONNECT/CONNECTION LIMIT: %s", strings.Join(supers, ", "))
	}
	return nil
}

// currentDatabase reads the source connection's database name, needed
// because GRANT/REVOKE ... ON DATABASE requires the literal name.
func (s *source) currentDatabase() (string, error) {
	var db string
	if err := s.conn.QueryRow(s.ctx, "SELECT current_database()").Scan(&db); err != nil {
		return "", fmt.Errorf("read source current_database: %w", err)
	}
	return db, nil
}

// CurrentLSN returns the source's current WAL LSN (call on a publisher/primary).
func (s *source) CurrentLSN() (string, error) {
	var lsn string
	if err := s.conn.QueryRow(s.ctx, "SELECT pg_current_wal_lsn()::text").Scan(&lsn); err != nil {
		return "", fmt.Errorf("read source LSN: %w", err)
	}
	return lsn, nil
}

// BarrierLSN returns an LSN at or beyond every commit already inserted into the
// source's WAL. CurrentLSN is not enough for this: it is the WAL write position,
// which trails the insert position for a transaction committed with
// synchronous_commit=off (or a session that sets it), so a commit acknowledged to
// a client just before the quiesce can sit past it and never be covered by a drain
// that waits for the slot to confirm it. The barrier instead emits a
// non-transactional logical message: it is inserted after every earlier record, so
// its LSN covers them. The three-argument form is used because the flush argument
// only exists from PostgreSQL 17 and the slot cannot confirm the barrier before the
// walsender has the WAL flushed anyway. pgoutput ignores the message, and it is
// allowed on a read-only session and for any role.
func (s *source) BarrierLSN() (string, error) {
	var lsn string
	if err := s.conn.QueryRow(s.ctx, "SELECT pg_logical_emit_message(false, 'multigres.barrier', '')::text").Scan(&lsn); err != nil {
		return "", fmt.Errorf("emit source barrier: %w", err)
	}
	return lsn, nil
}

// diagnosticTimeout caps how long one diagnostic query may run. It is enforced
// by the server (statement_timeout inside a transaction), which leaves the
// shared connection usable, unlike cancelling the client context, which closes it.
const diagnosticTimeout = 2 * time.Second

// diagnosticQueryRow runs a single-row diagnostic query under diagnosticTimeout
// so a slow diagnostic cannot hold up the cutover on the shared connection.
func (s *source) diagnosticQueryRow(sql string, args []any, dest ...any) error {
	ctx, cancel := context.WithTimeout(s.ctx, 2*diagnosticTimeout)
	defer cancel()
	tx, err := s.conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL statement_timeout = %d", diagnosticTimeout.Milliseconds())); err != nil {
		return err
	}
	return tx.QueryRow(ctx, sql, args...).Scan(dest...)
}

// WALPositions is the source's WAL write, insert and flush positions. A commit
// is only guaranteed to be at or below Write once it has been written, so an
// Insert position above the Write position at the barrier means WAL that
// exists but sits past the barrier LSN.
type WALPositions struct {
	Write  string
	Insert string
	Flush  string
}

// WALPositions reads the source's current WAL write, insert and flush LSNs in
// one statement. Diagnostic only.
func (s *source) WALPositions() (*WALPositions, error) {
	var w WALPositions
	err := s.diagnosticQueryRow(
		"SELECT pg_current_wal_lsn()::text, pg_current_wal_insert_lsn()::text, pg_current_wal_flush_lsn()::text",
		nil, &w.Write, &w.Insert, &w.Flush)
	if err != nil {
		return nil, fmt.Errorf("read source WAL positions: %w", err)
	}
	return &w, nil
}

// SlotProgress is how far a publisher slot and its walsender have advanced.
type SlotProgress struct {
	ConfirmedFlushLSN string
	RestartLSN        string
	WalsenderFlushLSN string
	WalsenderReplay   string
	Active            bool
}

// SlotProgress reads the named slot's confirmed_flush_lsn and restart_lsn and
// its walsender's flush and replay positions. Diagnostic only; an absent slot
// yields the zero value.
func (s *source) SlotProgress(slot string) (*SlotProgress, error) {
	const slotProgressSQL = `SELECT coalesce(sl.confirmed_flush_lsn::text, ''),
		coalesce(sl.restart_lsn::text, ''),
		coalesce(sr.flush_lsn::text, ''),
		coalesce(sr.replay_lsn::text, ''),
		sl.active
	FROM pg_replication_slots sl
	LEFT JOIN pg_stat_replication sr ON sr.pid = sl.active_pid
	WHERE sl.slot_name = $1`
	var p SlotProgress
	err := s.diagnosticQueryRow(slotProgressSQL, []any{slot}, &p.ConfirmedFlushLSN, &p.RestartLSN, &p.WalsenderFlushLSN, &p.WalsenderReplay, &p.Active)
	if errors.Is(err, pgx.ErrNoRows) {
		return &SlotProgress{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read source slot progress for %q: %w", slot, err)
	}
	return &p, nil
}

// ReplicationLag returns the current replication lag for the named slot on
// this publisher: byte lag = pg_wal_lsn_diff(pg_current_wal_lsn(),
// confirmed_flush_lsn), and time lag = the walsender's replay_lag in seconds.
// present is false when the slot does not exist yet — the readiness gate
// treats that as not-ready, not lag zero. Call on the publisher side (source
// in IMPORT). It is both the live readiness metric the cutover polls and the
// lag surfaced in migration status.
func (s *source) ReplicationLag(slot string) (lagBytes uint64, lagSeconds float64, present bool, err error) {
	const lagSQL = `SELECT
		GREATEST(pg_wal_lsn_diff(pg_current_wal_lsn(), sl.confirmed_flush_lsn), 0)::bigint,
		COALESCE(EXTRACT(EPOCH FROM sr.replay_lag), 0)::float8
	FROM pg_replication_slots sl
	LEFT JOIN pg_stat_replication sr ON sr.pid = sl.active_pid
	WHERE sl.slot_name = $1`
	var b int64
	var secs float64
	if err := s.conn.QueryRow(s.ctx, lagSQL, slot).Scan(&b, &secs); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, 0, false, nil
		}
		return 0, 0, false, fmt.Errorf("read source replication lag for slot %q: %w", slot, err)
	}
	return uint64(b), secs, true, nil
}

// PublicationExists reports whether a publication with the given name exists on
// the source.
func (s *source) PublicationExists(name string) (bool, error) {
	var n int64
	if err := s.conn.QueryRow(s.ctx, "SELECT count(*) FROM pg_publication WHERE pubname = $1", name).Scan(&n); err != nil {
		return false, fmt.Errorf("check source publication: %w", err)
	}
	return n > 0, nil
}

// WaitSlotConfirmed blocks until the named replication slot on the source has
// confirmed_flush_lsn >= targetLSN (the subscriber has consumed past the barrier
// point), or the context is done. Call on the publisher side (source in IMPORT).
func (s *source) WaitSlotConfirmed(slot, targetLSN string) error {
	const waitSlotConfirmedSQL = "SELECT confirmed_flush_lsn >= $1::pg_lsn FROM pg_replication_slots WHERE slot_name = $2"
	return pollSlotConfirmed(s.ctx, func(c context.Context) (bool, error) {
		var ok bool
		err := s.conn.QueryRow(c, waitSlotConfirmedSQL, targetLSN, slot).Scan(&ok)
		if errors.Is(err, pgx.ErrNoRows) {
			// Absent is terminal, not "not yet": a slot that once existed and is
			// now gone (e.g. lost to a source-side failover or a manual drop) will
			// never reappear on its own, so polling for it would just stall until
			// the caller's deadline.
			return false, fmt.Errorf("replication slot %q is missing on the source", slot)
		}
		return ok, err
	})
}

// AdvanceSequences sets each migrated table's owned sequences past their current
// max plus margin, so the side about to take writes does not collide with copied
// values (sequences are not replicated).
func (s *source) AdvanceSequences(tables []string, margin int64) error {
	for _, tbl := range tables {
		rows, err := s.conn.Query(s.ctx, ownedSequencesSQL, tbl)
		if err != nil {
			return fmt.Errorf("list sequences for %q: %w", tbl, err)
		}
		var seqs [][2]string // seq, col
		for rows.Next() {
			var col string
			var seq *string
			if err := rows.Scan(&col, &seq); err != nil {
				rows.Close()
				return fmt.Errorf("scan sequence for %q: %w", tbl, err)
			}
			if seq != nil && *seq != "" {
				seqs = append(seqs, [2]string{*seq, col})
			}
		}
		rows.Close()
		for _, sc := range seqs {
			if _, err := s.conn.Exec(s.ctx, setvalSQL(sc[0], sc[1], tbl, margin)); err != nil {
				return fmt.Errorf("advance sequence %s: %w", sc[0], err)
			}
		}
	}
	return nil
}
