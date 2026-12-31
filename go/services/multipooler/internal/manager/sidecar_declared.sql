-- The per-shard sidecar: what every shard has in the multigres schema,
-- declared as plain DDL. It is the sidecar_state table, the shard_ref type,
-- the heartbeat table, the pgBackRest repository table, the consensus rule
-- tables, the migrator's tables and backend_vpid. The catalog shard has more:
-- shardDeclaration (sidecar_declared.go) appends the sharding catalog
-- (pg_catalog_declared.sql) and what depends on it.
--
-- Nothing applies this file. Every object in it is created by the Go code
-- named above its statement, and the tests in sidecar_declared_test.go require
-- a strict schemadiff.Diff between a shard that code set up and this file to
-- be empty. A change to one of those statements is therefore also an edit of
-- this file.
--
-- schemaDefinitionHash (shard_schema.go) covers this file, comments
-- included. Any change to it changes the hash, so every shard runs one full
-- ensure, on its next transition to serving primary.
--
-- What stays in Go, because schemadiff neither compares nor creates it:
--
--   - GRANT USAGE ON SCHEMA multigres TO PUBLIC (createSchema): a privilege
--     on the schema, not on an object in it.
--   - The probe role's SELECT on heartbeat and USAGE on the schema
--     (heartbeat.GrantProbeReadSQL): the role may not exist, and of a table's
--     grants only PUBLIC's are compared.
--   - The rename of the legacy multigres.shard_key composite type to
--     shard_ref (shardref.Ensure): a rename diffs as a drop and an add.
--   - The rows the tables start with: the current_rule row
--     (CreateRuleTables), the pgbackrest_repos row
--     (insertInitialPgBackRestRepo) and the sidecar_state row
--     (seedSidecarStateSQL).
--
-- Statements come in dependency order, so they run, in order, into an empty
-- schema. Within a table, the order of the unnamed constraints fixes the
-- names PostgreSQL gives them, which deployed shards already have: keep it.

-- createSidecarStateSQL (shard_schema.go), which the full ensure runs where
-- the table is missing. One row, for the shard's whole multigres schema:
-- format_version, how many schemaMigrations the shard is past, and
-- definition_hash, the schemaDefinitionHash of the binary that last completed
-- a full ensure. The row is not declared: that ensure writes it. The catalog
-- shard also records both in multigres.catalog_state, for the binaries that
-- read no sidecar_state.
CREATE TABLE multigres.sidecar_state (
	singleton       boolean PRIMARY KEY DEFAULT true CHECK (singleton),
	format_version  integer NOT NULL,
	definition_hash text
);

-- shardref.CreateTypeSQL. The target of a migration, as
-- clustermetadata.ShardRef. The attribute order is the one deployed shards
-- have, and the migration store's ROW(...) values rely on it.
CREATE TYPE multigres.shard_ref AS (
	database    text,
	table_group text,
	shard       text
);

-- heartbeat.CreateTableSQL. quorum_commit_lsn and quorum_commit_ts were added
-- after the table first shipped (heartbeat.UpgradeSchema adds them to an older
-- table) and are nullable.
CREATE TABLE multigres.heartbeat (
	shard_id          bytea PRIMARY KEY,
	leader_id         text   NOT NULL,
	ts                bigint NOT NULL,
	quorum_commit_lsn pg_lsn,
	quorum_commit_ts  timestamptz
);

-- createPgBackRestReposTable. The two table-level checks are unnamed:
-- PostgreSQL names them pgbackrest_repos_check and pgbackrest_repos_check1,
-- in this order.
CREATE TABLE multigres.pgbackrest_repos (
	generation      bigint  PRIMARY KEY,
	repo_number     bigint  NOT NULL UNIQUE CHECK (repo_number >= 1),
	encrypted       boolean NOT NULL,
	key_fingerprint text    NOT NULL DEFAULT '',
	state           text    NOT NULL CHECK (state IN ('staged', 'seeded', 'active', 'retiring')),
	authoritative   boolean NOT NULL DEFAULT false,
	version         bigint  NOT NULL DEFAULT 1,
	updated_at      timestamptz NOT NULL DEFAULT now(),
	CHECK (encrypted = (key_fingerprint <> '')),
	CHECK (authoritative = (repo_number = 1))
);

-- CreateRuleTables (consensus/rule_store.go). One row per shard: the current
-- consensus rule and the proposal in flight.
CREATE TABLE multigres.current_rule (
	shard_id                           bytea PRIMARY KEY,
	decision_coordinator_term          bigint NOT NULL,
	decision_leader_subterm            bigint NOT NULL,
	leader_id                          text,
	coordinator_id                     text   NOT NULL,
	cohort_members                     text[] NOT NULL,
	durability_policy_name             text   NOT NULL,
	durability_quorum_type             text   NOT NULL,
	durability_required_count          integer NOT NULL,
	created_at                         timestamptz NOT NULL,
	proposal_coordinator_term          bigint,
	proposal_leader_subterm            bigint,
	proposal_leader_id                 text,
	proposal_cohort_members            text[],
	proposal_durability_policy_name    text,
	proposal_durability_quorum_type    text,
	proposal_durability_required_count integer,
	proposal_created_at                timestamptz
);

-- CreateRuleTables. One row per rule number.
CREATE TABLE multigres.rule_history (
	coordinator_term          bigint  NOT NULL,
	leader_subterm            bigint  NOT NULL,
	event_type                text    NOT NULL,
	leader_id                 text,
	coordinator_id            text    NOT NULL,
	wal_position              text,
	accepted_members          text[],
	reason                    text    NOT NULL,
	cohort_members            text[]  NOT NULL,
	durability_policy_name    text    NOT NULL,
	durability_quorum_type    text    NOT NULL,
	durability_required_count integer NOT NULL,
	operation                 text,
	decided                   boolean NOT NULL,
	created_at                timestamptz NOT NULL,
	PRIMARY KEY (coordinator_term, leader_subterm)
);

-- migration.CreateMigrationSQL, with the columns the migration store's
-- EnsureSchema adds to it (migrationUpgradeColumns), of which copy_recovery is
-- not in CreateMigrationSQL. connection_id has no foreign key here:
-- multigres.connections exists on the catalog shard only.
CREATE TABLE multigres.migration (
	migration_id              bigint PRIMARY KEY,
	migration_name            text,
	created_at                timestamptz NOT NULL DEFAULT now(),
	migration_phase           text    NOT NULL,
	migration_target          multigres.shard_ref NOT NULL,
	connection_id             bigint  NOT NULL,
	owner_role                text    NOT NULL DEFAULT '',
	sequence_margin           bigint  NOT NULL DEFAULT 0,
	copy_data                 boolean NOT NULL DEFAULT true,
	skip_schema_copy          boolean NOT NULL DEFAULT false,
	direction                 text    NOT NULL DEFAULT 'IMPORT',
	quiesce_roles             text    NOT NULL DEFAULT '[]',
	public_had_connect        boolean NOT NULL DEFAULT true,
	quiesce_applied           boolean NOT NULL DEFAULT false,
	quiesce_role_conn_limits  text    NOT NULL DEFAULT '{}',
	quiesce_roles_had_connect text    NOT NULL DEFAULT '{}',
	last_error                text    NOT NULL DEFAULT '',
	reverse_link_error        text    NOT NULL DEFAULT '',
	streaming_since           timestamptz,
	copy_recovery             jsonb
);

-- migration.MigrationNameUniqueIndexSQL. Partial, so that any number of
-- unnamed migrations coexist. Only the migration store's EnsureSchema creates
-- it, as it does copy_recovery: a shard has both once its primary has run
-- that ensure (ensureMigrationSchema, or ensureCatalogMigrationSchema on the
-- catalog shard), not from createSidecarSchema alone.
CREATE UNIQUE INDEX migration_name_key
	ON multigres.migration (migration_name) WHERE migration_name IS NOT NULL;

-- migration.CreateMigrationTablesSQL.
CREATE TABLE multigres.migration_tables (
	migration_id bigint NOT NULL REFERENCES multigres.migration (migration_id) ON DELETE CASCADE,
	schema_name  text   NOT NULL,
	table_name   text   NOT NULL,
	PRIMARY KEY (migration_id, schema_name, table_name)
);

-- migration.CreateMigrationJournalSQL. seq is a serial column, not an
-- identity column: schemadiff creates a serial column only when its default
-- is nextval('migration_journal_seq_seq'), so the table and the column keep
-- their names. migration_id has no foreign key, so a journal row outlives its
-- migration.
CREATE TABLE multigres.migration_journal (
	seq            bigserial PRIMARY KEY,
	migration_id   bigint NOT NULL,
	migration_name text   NOT NULL DEFAULT '',
	event          text   NOT NULL,
	phase          text   NOT NULL,
	direction      text   NOT NULL,
	from_lsn       text   NOT NULL DEFAULT '',
	to_lsn         text   NOT NULL DEFAULT '',
	last_error     text   NOT NULL DEFAULT '',
	detail         text   NOT NULL DEFAULT '',
	created_at     timestamptz NOT NULL DEFAULT now()
);

-- migration.MigrationJournalMigrationIndexSQL.
CREATE INDEX migration_journal_migration_id_idx
	ON multigres.migration_journal (migration_id, seq);

-- createBackendVpidTable. The one sidecar table any role may read: PUBLIC
-- holds SELECT on it and nothing else. A storage option's value compares as
-- the text written, so each is written as createBackendVpidTable writes it.
CREATE UNLOGGED TABLE multigres.backend_vpid (
	backend_pid integer PRIMARY KEY,
	vpid        bigint  NOT NULL,
	updated_at  timestamptz NOT NULL DEFAULT now()
) WITH (
	autovacuum_vacuum_scale_factor = 0,
	autovacuum_vacuum_threshold = 100,
	autovacuum_analyze_scale_factor = 0,
	autovacuum_analyze_threshold = 100
);

GRANT SELECT ON TABLE multigres.backend_vpid TO PUBLIC;
