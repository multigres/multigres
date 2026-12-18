-- The sharding catalog (tablegroups, shards, tables, shard indexes and keys,
-- operations, named connections, admission fences and their acks), declared
-- as plain DDL. It lives in the multigres schema on the catalog shard only.
-- Every full ensure (ensureCatalogSchema in pg_catalog_schema.go) converges
-- that schema to this script with schemadiff.Converge: it runs the script,
-- requalified, into a scratch schema, diffs the live catalog against what it
-- declares there, and applies the diff. The diff keeps what the schema has
-- beyond the catalog, such as the migrator's tables.
--
-- How to change the catalog (the full picture, including what is upgrade and
-- downgrade safe and which tests check it, is in
-- docs/sharding/catalog-schema.md):
--
--   1. A change of shape (add or change a table, view or function; add, drop
--      or change a column, constraint or index) is an edit of this file, and
--      nothing else.
--      A new column on a table that can hold rows must be nullable or have a
--      default, and a new key must be an identity column, never serial,
--      whose sequence schemadiff does not create.
--   2. A row every catalog starts with is an insert appended to catalogSeed
--      (pg_catalog_schema.go). Never edit an existing one: deployed catalogs
--      have already run it.
--   3. A change the diff would make by losing data, or would not make at
--      all, also needs a migration, appended to catalogMigrations
--      (pg_catalog_schema.go), in the same change as the edit of this file.
--      Appending it bumps the catalog's format, which also makes older
--      binaries leave the catalog alone.
--        - A rename, which the diff would make as a drop and an add: the
--          ALTER ... RENAME goes in its statements, which run before the
--          convergence, so the diff then finds the new name in place. On a
--          fresh shard they run before any table exists, so they must be
--          no-ops there (IF EXISTS).
--        - A table, view or function to drop, which the diff keeps because
--          it keeps what the schema has beyond the catalog: the DROP ... IF
--          EXISTS goes in its statements, as for a rename.
--        - Rows to backfill, convert or delete: the SQL goes in its
--          postStatements, which run after the convergence and catalogSeed,
--          against the current tables. On a fresh shard they must find
--          nothing to do.
--        - A migration that rewrites the rows a routing snapshot holds also
--          sets change, so gateways refetch their snapshot.
--
-- Statements come in dependency order, so they run, in order, into an empty
-- schema. The order also fixes the names PostgreSQL gives unnamed
-- constraints, which deployed catalogs already have: keep the existing order,
-- and name the constraints of new tables.

-- The catalog's format (catalogMigrations), the versions of the routing
-- snapshot (routing_snapshot.go), and definition_hash: the
-- catalogDefinitionHash of the binary that last completed a full ensure,
-- NULL until one has.
CREATE TABLE multigres.catalog_state (
	singleton       boolean PRIMARY KEY DEFAULT true CHECK (singleton),
	format_version  integer NOT NULL,
	routing_version bigint  NOT NULL DEFAULT 0,
	plan_epoch      bigint  NOT NULL DEFAULT 1,
	definition_hash text
);

-- A tablegroup is sharded exactly when it has more than one shard; that is
-- derived from shard rows, never stored.
CREATE TABLE multigres.tablegroup (
	tablegroup_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	name          text NOT NULL UNIQUE,
	state         text NOT NULL CHECK (state IN ('creating', 'active', 'dropping')),
	created_at    timestamptz NOT NULL DEFAULT now()
);

-- range_start NULL = start of keyspace; range_end NULL = end (exclusive).
-- shard_name must equal keyrange.ShardName of the range, which is enforced in
-- Go rather than SQL.
CREATE TABLE multigres.shard (
	shard_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	tablegroup_id bigint NOT NULL REFERENCES multigres.tablegroup (tablegroup_id),
	shard_name    text   NOT NULL,
	range_start   bytea,
	range_end     bytea,
	state         text   NOT NULL CHECK (state IN ('preparing', 'active', 'retired')),
	UNIQUE (tablegroup_id, shard_name)
);

-- Table names are unique within their schema regardless of tablegroup.
-- Whether a table is sharded comes from its tablegroup.
CREATE TABLE multigres.tablegroup_table (
	table_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	schema_name   text   NOT NULL,
	table_name    text   NOT NULL,
	tablegroup_id bigint NOT NULL REFERENCES multigres.tablegroup (tablegroup_id),
	UNIQUE (schema_name, table_name)
);

-- A shard index is a database-wide, named way to compute a routing
-- identifier. type is unconstrained in SQL: besides the built-in types (hash,
-- range, lookup, multicol), users can define their own shard index types.
-- params holds the per-type settings, e.g. multicol components or the lookup
-- backing table/tablegroup/owner/uniqueness.
CREATE TABLE multigres.shard_index (
	shard_index_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	name           text  NOT NULL UNIQUE,
	type           text  NOT NULL,
	params         jsonb NOT NULL DEFAULT '{}',
	state          text  NOT NULL CHECK (state IN ('preparing', 'active', 'retired'))
);

-- A shard key binds a table's columns to a shard index.
CREATE TABLE multigres.shard_key (
	shard_key_id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	table_id       bigint NOT NULL REFERENCES multigres.tablegroup_table (table_id),
	shard_index_id bigint NOT NULL REFERENCES multigres.shard_index (shard_index_id),
	name           text   NOT NULL,
	role           text   NOT NULL CHECK (role IN ('primary', 'secondary')),
	state          text   NOT NULL CHECK (state IN ('preparing', 'active', 'retired')),
	UNIQUE (table_id, name)
);

-- At most one active primary shard key per table.
CREATE UNIQUE INDEX shard_key_one_active_primary
	ON multigres.shard_key (table_id) WHERE role = 'primary' AND state = 'active';

CREATE TABLE multigres.shard_key_column (
	shard_key_id bigint  NOT NULL REFERENCES multigres.shard_key (shard_key_id),
	position     integer NOT NULL,
	column_name  text    NOT NULL,
	PRIMARY KEY (shard_key_id, position)
);

CREATE TABLE multigres.operation (
	operation_id     uuid PRIMARY KEY,
	kind             text NOT NULL,
	state            text NOT NULL,
	request          jsonb NOT NULL DEFAULT '{}',
	initiating_role  text,
	cancel_requested boolean NOT NULL DEFAULT false,
	last_error       text,
	created_at       timestamptz NOT NULL DEFAULT now(),
	updated_at       timestamptz NOT NULL DEFAULT now()
);

-- Named connections to a postgres, shared by every feature that stores one
-- (the migrator's sources, unmanaged poolers). dsn is a libpq connection
-- string, in either form: a postgres:// URI or space-separated keyword=value
-- pairs. It includes the password, so the table gets no PUBLIC grant and is
-- readable only through the admin pool, like every other catalog table.
--
-- connection_id is GENERATED BY DEFAULT, not ALWAYS: the migrator assigns its
-- own ids (the creation time in nanoseconds), which are far above any value
-- the sequence reaches. Rows created without an id take the sequence.
--
-- conninfo is the connection as JSON (backingconn.Conn), the source of truth
-- that every consumer reads; dsn is its canonical rendering. It holds the
-- password, like dsn, and is protected the same way. It is nullable, since it
-- was added to a table that had rows: a row created before the column existed
-- has no conninfo until fillConnInfo gives it one, and one that cannot be
-- given one keeps none; every reader treats a NULL as a connection it cannot
-- read. CreateConnection always writes it.
--
-- The CHECK constraint keeps what is structurally wrong out of the column,
-- whoever writes it: an object whose host and port are arrays of at least one
-- entry, every host a non-empty string, every port a whole number from 1 to
-- 65535, and one port or one for each host. libpq's other rules are checked in
-- Go (backingconn.Conn.Validate). The CASE evaluates the paths only for a
-- value of the shape they expect, which a plain AND does not: strict jsonpath
-- fails a missing key with an error and not with a false, and a NULL where a
-- CHECK needs a false would let the row in. A NULL conninfo is allowed by the
-- first branch, explicitly.
CREATE TABLE multigres.connections (
	connection_id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
	name          text NOT NULL UNIQUE,
	dsn           text NOT NULL,
	owner_role    text NOT NULL DEFAULT '',
	created_at    timestamptz NOT NULL DEFAULT now(),
	conninfo      jsonb CONSTRAINT connections_conninfo_servers CHECK (
		conninfo IS NULL OR CASE
			WHEN coalesce(jsonb_typeof(conninfo) = 'object', false)
			 AND coalesce(jsonb_typeof(conninfo->'host') = 'array', false)
			 AND coalesce(jsonb_typeof(conninfo->'port') = 'array', false)
			THEN jsonb_array_length(conninfo->'host') >= 1
			 AND jsonb_array_length(conninfo->'port') >= 1
			 AND NOT jsonb_path_exists(conninfo, 'strict $.host[*] ? (@.type() != "string" || @ == "")')
			 AND NOT jsonb_path_exists(conninfo, 'strict $.port[*] ? (@.type() != "number" || @ < 1 || @ > 65535 || @ != @.floor())')
			 AND (jsonb_array_length(conninfo->'port') = 1
			      OR jsonb_array_length(conninfo->'port') = jsonb_array_length(conninfo->'host'))
			ELSE false
		END
	)
);

-- An admission fence closes a scope to application work while its operation
-- changes routing: a whole tablegroup (shard_id NULL) or one shard of it. A
-- scope has at most one row, enforced in Go (admission_fences.go) under the
-- catalog_state row lock, and a row exists only while its scope is fenced:
-- lifting a fence deletes it. version is the routing_version the fence was set
-- at.
CREATE TABLE multigres.admission_fence (
	fence_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	operation_id  uuid   NOT NULL REFERENCES multigres.operation (operation_id),
	tablegroup_id bigint NOT NULL REFERENCES multigres.tablegroup (tablegroup_id),
	shard_id      bigint REFERENCES multigres.shard (shard_id),
	state         text   NOT NULL CHECK (state IN ('FENCING', 'FENCED')),
	version       bigint NOT NULL
);

-- An admission fence ack records that a shard's primary was drained for a
-- fence: one row per fence and shard, so a tablegroup fence gets one per shard
-- (fence_acks.go). Deleting a fence deletes its acks. coordinator_term and
-- leader_subterm are the consensus rule the sender was primary under, NULL for
-- an unmanaged pooler.
CREATE TABLE multigres.admission_fence_ack (
	fence_id         bigint NOT NULL REFERENCES multigres.admission_fence (fence_id) ON DELETE CASCADE,
	shard_id         bigint NOT NULL REFERENCES multigres.shard (shard_id),
	pooler_id        text   NOT NULL,
	coordinator_term bigint,
	leader_subterm   bigint,
	acked_at         timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (fence_id, shard_id)
);

-- A foreign tablegroup is served by the external PostgreSQL its connection
-- names rather than by postgres instances of its own. Its row in
-- multigres.tablegroup is like any other; this row holds what only a foreign
-- tablegroup has, as pg_foreign_table does for a foreign table's pg_class row.
-- A tablegroup without one is managed. Written by the creation, never updated,
-- and deleted with the tablegroup. A connection serves at most one foreign
-- tablegroup, so one database has one pooler in front of it.
CREATE TABLE multigres.foreign_tablegroup (
	tablegroup_id bigint PRIMARY KEY REFERENCES multigres.tablegroup (tablegroup_id),
	connection_id bigint NOT NULL UNIQUE REFERENCES multigres.connections (connection_id)
);

-- Each shard's newest registered primary: one row per shard, the registration
-- under the newest consensus rule (shard_primary.go). A registration under an
-- older rule changes nothing, so after a failover the row names the old
-- primary until the new one registers. FenceScopes counts an ack from the
-- shard only if it was sent under this rule or a newer one. Not in the routing
-- snapshot. Deleted with its shard.
CREATE TABLE multigres.shard_primary (
	shard_id         bigint PRIMARY KEY REFERENCES multigres.shard (shard_id) ON DELETE CASCADE,
	coordinator_term bigint NOT NULL,
	leader_subterm   bigint NOT NULL,
	pooler_id        text   NOT NULL,
	registered_at    timestamptz NOT NULL DEFAULT now()
);

-- How a user follows a catalog operation from SQL; the gateway's CREATE and
-- DROP TABLEGROUP notices point at it. The request JSON is unpacked so the
-- tablegroup an operation is about is readable after its rows are gone. No
-- grant: like the tablegroup statements, only a superuser may read it.
CREATE VIEW multigres.operations AS
SELECT operation_id, kind, state,
       (request->>'tablegroup_id')::bigint AS tablegroup_id,
       request->>'name' AS tablegroup_name,
       request->'shards' AS shards,
       cancel_requested, last_error, created_at, updated_at
FROM multigres.operation;

-- Asks the catalog primary's completion loop to fail a tablegroup creation
-- still in flight, which then tears down what was provisioned, like DROP
-- TABLEGROUP on a creating tablegroup. It returns whether this call set the
-- flag: false for an operation that is not a pending creation or was already
-- cancelled. Functions are executable by PUBLIC by default, so that is
-- revoked: superusers only, like the view.
--
-- The body, indentation included, is the text deployed catalogs hold, which
-- the DO block that used to create the function gave it. The catalog stores a
-- body as written, so a change to it, even of whitespace, is a change to the
-- function.
CREATE FUNCTION multigres.cancel_operation(uuid) RETURNS boolean
LANGUAGE plpgsql AS $fn$
		BEGIN
			-- The catalog_state row lock every catalog writer takes first
			-- (writeCatalog in routing_snapshot.go).
			PERFORM 1 FROM multigres.catalog_state FOR UPDATE;
			UPDATE multigres.operation SET cancel_requested = true, updated_at = now()
			WHERE operation_id = $1 AND kind = 'create_tablegroup' AND state = 'creating' AND NOT cancel_requested;
			RETURN FOUND;
		END
		$fn$;

REVOKE EXECUTE ON FUNCTION multigres.cancel_operation(uuid) FROM PUBLIC;

-- Holds a tablegroup for the rest of the caller's transaction, and returns
-- the names of its active shards in range order. The gateway calls it in the
-- client's transaction, on the catalog shard, before a statement creates or
-- drops a sharded table on those shards (docs/sharding/tablegroup-operations.md).
-- The row lock it takes is shared, so any number of transactions hold a
-- tablegroup at once, and it conflicts with the FOR UPDATE that DROP
-- TABLEGROUP takes: a tablegroup is not dropped under a table that is being
-- created in it, as PostgreSQL does not drop a schema under one. The lock
-- ends with the transaction, so nothing has to release it.
--
-- The rows of the shards it returns are locked the same way. The active
-- shards cover the whole keyspace, so nothing changes which shards are
-- active without updating or deleting one of those rows, and that waits for
-- the transaction or, with NOWAIT, is refused. It also makes the list right
-- under REPEATABLE READ: a plain read there returns the shards as they were
-- when the transaction took its snapshot, where a locking read of a row
-- that has changed since raises serialization_failure.
--
-- It raises undefined_object for a tablegroup that does not exist,
-- object_not_in_prerequisite_state for one that is not active, and
-- wrong_object_type for a foreign one, which holds no sharded tables. The
-- WHERE clause names the state so that a tablegroup that is being created or
-- dropped is never locked, and so that a call that waited for a DROP
-- TABLEGROUP to commit finds no row. The two reads are separate statements,
-- so a creation can complete between them; the loop then locks the
-- tablegroup after all.
--
-- SECURITY DEFINER, because the catalog tables have no grants. Any role may
-- call it. A caller gets this one lock, and learns whether a tablegroup of
-- that name exists, its state if it is not active, and its active shards'
-- names; it reads nothing else. With the lock a role can keep a managed
-- tablegroup from being dropped for as long as its transaction stays open,
-- and no more: DROP TABLEGROUP is refused at once and nothing waits.
-- search_path is pinned, and every name is qualified, so the body resolves
-- nothing through the caller's schemas.
--
-- While a transaction holds a tablegroup it also holds a ROW SHARE lock on
-- multigres.tablegroup and multigres.shard, and an ACCESS SHARE lock on
-- multigres.foreign_tablegroup, which only a change of those tables' shape
-- conflicts with: an ensure that changes one waits its lock_timeout and is
-- retried until the transaction has ended (pg_catalog_schema.go).
CREATE FUNCTION multigres.lock_tablegroup(tablegroup_name text) RETURNS text[]
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
	locked_id bigint;
	found_state text;
	shards text[];
BEGIN
	LOOP
		SELECT t.tablegroup_id INTO locked_id FROM multigres.tablegroup t
		WHERE t.name = tablegroup_name AND t.state = 'active' FOR SHARE;
		EXIT WHEN FOUND;
		SELECT t.state INTO found_state FROM multigres.tablegroup t WHERE t.name = tablegroup_name;
		IF NOT FOUND THEN
			RAISE EXCEPTION 'tablegroup "%" does not exist', tablegroup_name USING ERRCODE = 'undefined_object';
		END IF;
		CONTINUE WHEN found_state = 'active';
		RAISE EXCEPTION 'tablegroup "%" is %, not active', tablegroup_name, found_state
			USING ERRCODE = 'object_not_in_prerequisite_state';
	END LOOP;
	IF EXISTS (SELECT 1 FROM multigres.foreign_tablegroup f WHERE f.tablegroup_id = locked_id) THEN
		RAISE EXCEPTION 'tablegroup "%" is a foreign tablegroup', tablegroup_name USING ERRCODE = 'wrong_object_type';
	END IF;
	SELECT coalesce(array_agg(l.shard_name ORDER BY l.range_start NULLS FIRST), '{}') INTO shards
	FROM (
		SELECT s.shard_name, s.range_start FROM multigres.shard s
		WHERE s.tablegroup_id = locked_id AND s.state = 'active' FOR SHARE
	) l;
	RETURN shards;
END
$fn$;
