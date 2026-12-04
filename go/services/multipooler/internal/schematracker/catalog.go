// Copyright 2026 Supabase, Inc.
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

package schematracker

import (
	"context"
	"encoding/json"
	"strconv"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	schemacatalogpb "github.com/multigres/multigres/go/pb/schemacatalog"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// firstNormalObjectID is PostgreSQL's FirstNormalObjectId: the first OID given
// to an object created after initdb. A type below it is builtin and has the
// same OID in every cluster of the same major version.
const firstNormalObjectID = 16384

// The statements ReadCatalog reads the user schema with, one per kind of
// object. Each selects through userRelationsCTE, so it covers exactly the
// relations the token does, names every object instead of giving its OID, and
// orders its rows bytewise by schema, relation, and then the object's own
// position or name. Lists are returned as JSON text, which needs no escaping
// rules of its own for names with unusual characters.
const (
	catalogRelationsQuery = `
WITH ` + userRelationsCTE + `
SELECT n.nspname, c.relname, c.relkind, c.relpersistence, c.relrowsecurity, c.relforcerowsecurity,
       CASE WHEN c.relkind IN ('v', 'm')
            THEN COALESCE(pg_catalog.pg_get_viewdef(c.oid), '') ELSE '' END
FROM pg_catalog.pg_class c
JOIN rels r ON r.oid = c.oid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
ORDER BY n.nspname COLLATE "C", c.relname COLLATE "C"`

	// pg_attrdef holds a generated column's expression in the row that holds
	// any other column's default; attgenerated tells them apart.
	catalogColumnsQuery = `
WITH ` + userRelationsCTE + `
SELECT n.nspname, c.relname, a.attnum, a.attname, a.atttypid, a.atttypmod,
       pg_catalog.format_type(a.atttypid, a.atttypmod), a.attcollation, a.attnotnull,
       a.attgenerated, a.attidentity,
       COALESCE(pg_catalog.pg_get_expr(d.adbin, d.adrelid), '')
FROM pg_catalog.pg_attribute a
JOIN rels r ON r.oid = a.attrelid
JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
WHERE a.attnum > 0 AND NOT a.attisdropped
ORDER BY n.nspname COLLATE "C", c.relname COLLATE "C", a.attnum`

	// indkey lists the key columns and then the INCLUDE columns; indnkeyatts
	// is how many of them are key columns. An expression has attribute number
	// zero there, and its text is the index's definition of that column.
	catalogIndexesQuery = `
WITH ` + userRelationsCTE + `
SELECT n.nspname, c.relname, ic.relname, i.indisunique, i.indisprimary, i.indimmediate,
       i.indnullsnotdistinct, i.indisvalid, i.indnkeyatts,
       pg_catalog.array_to_json(i.indkey::pg_catalog.int2[])::pg_catalog.text,
       (SELECT COALESCE(pg_catalog.json_agg(
                 COALESCE(pg_catalog.pg_get_indexdef(i.indexrelid, k.ord::pg_catalog.int4, false), '')
                 ORDER BY k.ord), '[]')::pg_catalog.text
          FROM pg_catalog.unnest(i.indkey::pg_catalog.int2[]) WITH ORDINALITY AS k(attnum, ord)
         WHERE k.attnum = 0 AND k.ord <= i.indnkeyatts),
       COALESCE(pg_catalog.pg_get_expr(i.indpred, i.indrelid), ''),
       COALESCE(pg_catalog.pg_get_indexdef(i.indexrelid), '')
FROM pg_catalog.pg_index i
JOIN rels r ON r.oid = i.indrelid
JOIN pg_catalog.pg_class c ON c.oid = i.indrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
ORDER BY n.nspname COLLATE "C", c.relname COLLATE "C", ic.relname COLLATE "C"`

	// conindid is also set on a foreign key, to the referenced table's index,
	// so the enforcing index is read for the constraint types that have one.
	catalogConstraintsQuery = `
WITH ` + userRelationsCTE + `
SELECT n.nspname, c.relname, k.conname, k.contype, k.condeferrable, k.condeferred,
       COALESCE(pg_catalog.pg_get_constraintdef(k.oid), ''),
       (SELECT COALESCE(pg_catalog.json_agg(a.attname ORDER BY u.ord), '[]')::pg_catalog.text
          FROM pg_catalog.unnest(k.conkey) WITH ORDINALITY AS u(attnum, ord)
          JOIN pg_catalog.pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = u.attnum),
       COALESCE(ic.relname, ''),
       COALESCE(fn.nspname, ''), COALESCE(fc.relname, ''),
       (SELECT COALESCE(pg_catalog.json_agg(a.attname ORDER BY u.ord), '[]')::pg_catalog.text
          FROM pg_catalog.unnest(k.confkey) WITH ORDINALITY AS u(attnum, ord)
          JOIN pg_catalog.pg_attribute a ON a.attrelid = k.confrelid AND a.attnum = u.attnum)
FROM pg_catalog.pg_constraint k
JOIN rels r ON r.oid = k.conrelid
JOIN pg_catalog.pg_class c ON c.oid = k.conrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_catalog.pg_class ic ON ic.oid = k.conindid AND k.contype IN ('p', 'u', 'x')
LEFT JOIN pg_catalog.pg_class fc ON fc.oid = k.confrelid AND k.contype = 'f'
LEFT JOIN pg_catalog.pg_namespace fn ON fn.oid = fc.relnamespace
ORDER BY n.nspname COLLATE "C", c.relname COLLATE "C", k.conname COLLATE "C"`
)

// The catalog stores these as one-character codes; the response carries them
// as enums. A code missing from a map reads as UNSPECIFIED, which a reader
// treats as unknown.
var (
	relationKinds = map[string]schemacatalogpb.RelationKind{
		"r": schemacatalogpb.RelationKind_RELATION_KIND_ORDINARY_TABLE,
		"p": schemacatalogpb.RelationKind_RELATION_KIND_PARTITIONED_TABLE,
		"v": schemacatalogpb.RelationKind_RELATION_KIND_VIEW,
		"m": schemacatalogpb.RelationKind_RELATION_KIND_MATERIALIZED_VIEW,
		"f": schemacatalogpb.RelationKind_RELATION_KIND_FOREIGN_TABLE,
	}
	relationPersistences = map[string]schemacatalogpb.RelationPersistence{
		"p": schemacatalogpb.RelationPersistence_RELATION_PERSISTENCE_PERMANENT,
		"u": schemacatalogpb.RelationPersistence_RELATION_PERSISTENCE_UNLOGGED,
		"t": schemacatalogpb.RelationPersistence_RELATION_PERSISTENCE_TEMPORARY,
	}
	columnGenerateds = map[string]schemacatalogpb.ColumnGenerated{
		"":  schemacatalogpb.ColumnGenerated_COLUMN_GENERATED_NONE,
		"s": schemacatalogpb.ColumnGenerated_COLUMN_GENERATED_STORED,
		"v": schemacatalogpb.ColumnGenerated_COLUMN_GENERATED_VIRTUAL,
	}
	columnIdentities = map[string]schemacatalogpb.ColumnIdentity{
		"":  schemacatalogpb.ColumnIdentity_COLUMN_IDENTITY_NONE,
		"a": schemacatalogpb.ColumnIdentity_COLUMN_IDENTITY_ALWAYS,
		"d": schemacatalogpb.ColumnIdentity_COLUMN_IDENTITY_BY_DEFAULT,
	}
	constraintTypes = map[string]schemacatalogpb.ConstraintType{
		"c": schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_CHECK,
		"f": schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_FOREIGN_KEY,
		"n": schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_NOT_NULL,
		"p": schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_PRIMARY_KEY,
		"u": schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_UNIQUE,
		"t": schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_TRIGGER,
		"x": schemacatalogpb.ConstraintType_CONSTRAINT_TYPE_EXCLUSION,
	}
)

// ReadCatalog reads the user schema and the schema token it corresponds to.
// The relations are ordered by schema name and then name, bytewise, and name
// everything they refer to: no relation OID is returned.
//
// It runs one REPEATABLE READ, READ ONLY transaction on the admin pool. The
// token is computed first, as the Tracker computes it (the same settings pins
// and the same hash statement), so it equals the token the Tracker publishes
// for the same schema. The relations are then read in the same transaction,
// under the same pins, and the transaction is rolled back, which discards the
// pins.
//
// The catalog rows are read from the transaction's snapshot. The texts the
// pg_get_* functions and format_type deparse are not: PostgreSQL builds them
// from its catalog caches, which see every commit. So DDL that commits while
// ReadCatalog runs can show in those texts, in the token's input or in the
// rows, without the token reflecting it. The next token the Tracker computes
// does, and differs from this one, so a reader that follows the Tracker's
// token reads again.
func ReadCatalog(ctx context.Context, qs executor.InternalQueryService) (token string, relations []*schemacatalogpb.Relation, err error) {
	tx, err := qs.BeginAdmin(ctx)
	if err != nil {
		return "", nil, mterrors.Wrap(err, "failed to begin schema catalog transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Query(ctx, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"); err != nil {
		return "", nil, mterrors.Wrap(err, "failed to set schema catalog isolation")
	}
	token, err = readToken(ctx, tx)
	if err != nil {
		return "", nil, mterrors.Wrap(err, "failed to compute the schema token")
	}

	r := &catalogReader{byName: make(map[relationName]*schemacatalogpb.Relation)}
	for _, step := range []struct {
		what  string
		query string
		add   func(row *sqltypes.Row) error
	}{
		{"relations", catalogRelationsQuery, r.addRelation},
		{"columns", catalogColumnsQuery, r.addColumn},
		{"indexes", catalogIndexesQuery, r.addIndex},
		{"constraints", catalogConstraintsQuery, r.addConstraint},
	} {
		res, err := tx.Query(ctx, step.query)
		if err != nil {
			return "", nil, mterrors.Wrapf(err, "failed to read %s", step.what)
		}
		for _, row := range res.StructuredRows() {
			if err := step.add(row); err != nil {
				return "", nil, mterrors.Wrapf(err, "failed to read %s", step.what)
			}
		}
	}
	return token, r.relations, nil
}

type relationName struct {
	schema, name string
}

// catalogReader assembles relations from the rows of the catalog statements.
// Relations come first; every other row is attached to its relation, in the
// order the statement returned it.
type catalogReader struct {
	relations []*schemacatalogpb.Relation
	byName    map[relationName]*schemacatalogpb.Relation
}

// relation returns the relation a row belongs to. Every statement reads the
// same snapshot through the same filter, so a row whose relation is missing
// means the statements disagree, which is a bug in them.
func (r *catalogReader) relation(schema, name string) (*schemacatalogpb.Relation, error) {
	rel, ok := r.byName[relationName{schema: schema, name: name}]
	if !ok {
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "row for relation %q.%q, which the relations statement did not return", schema, name)
	}
	return rel, nil
}

func (r *catalogReader) addRelation(row *sqltypes.Row) error {
	var schema, name, kind, persistence, viewDef string
	var rowSecurity, forceRowSecurity bool
	if err := executor.ScanRow(row, &schema, &name, &kind, &persistence, &rowSecurity, &forceRowSecurity, &viewDef); err != nil {
		return err
	}
	rel := &schemacatalogpb.Relation{
		SchemaName:       schema,
		Name:             name,
		Kind:             relationKinds[kind],
		Persistence:      relationPersistences[persistence],
		RowSecurity:      rowSecurity,
		ForceRowSecurity: forceRowSecurity,
		ViewDefinition:   viewDef,
	}
	r.relations = append(r.relations, rel)
	r.byName[relationName{schema: schema, name: name}] = rel
	return nil
}

func (r *catalogReader) addColumn(row *sqltypes.Row) error {
	var schema, name, colName, typeName, generated, identity, expr string
	var attnum, typmod int32
	var typeOID, collationOID int64
	var notNull bool
	if err := executor.ScanRow(row, &schema, &name, &attnum, &colName, &typeOID, &typmod, &typeName,
		&collationOID, &notNull, &generated, &identity, &expr); err != nil {
		return err
	}
	rel, err := r.relation(schema, name)
	if err != nil {
		return err
	}
	col := &schemacatalogpb.Column{
		AttributeNumber: attnum,
		Name:            colName,
		TypeOid:         uint32(typeOID),
		TypeModifier:    typmod,
		TypeName:        typeName,
		TypeIsBuiltin:   typeOID < firstNormalObjectID,
		CollationOid:    uint32(collationOID),
		NotNull:         notNull,
		Generated:       columnGenerateds[generated],
		Identity:        columnIdentities[identity],
	}
	if generated == "" {
		col.DefaultExpression = expr
	} else {
		col.GenerationExpression = expr
	}
	rel.Columns = append(rel.Columns, col)
	return nil
}

func (r *catalogReader) addIndex(row *sqltypes.Row) error {
	var schema, name, indexName, attnumsJSON, expressionsJSON, predicate, definition string
	var unique, primary, immediate, nullsNotDistinct, valid bool
	var keyCount int
	if err := executor.ScanRow(row, &schema, &name, &indexName, &unique, &primary, &immediate,
		&nullsNotDistinct, &valid, &keyCount, &attnumsJSON, &expressionsJSON, &predicate, &definition); err != nil {
		return err
	}
	rel, err := r.relation(schema, name)
	if err != nil {
		return err
	}
	var attnums []int32
	if err := json.Unmarshal([]byte(attnumsJSON), &attnums); err != nil {
		return mterrors.Wrapf(err, "index %q: columns %s", indexName, strconv.Quote(attnumsJSON))
	}
	if keyCount < 0 || keyCount > len(attnums) {
		return mterrors.Errorf(mtrpcpb.Code_INTERNAL, "index %q has %d key columns out of %d", indexName, keyCount, len(attnums))
	}
	var expressions []string
	if err := json.Unmarshal([]byte(expressionsJSON), &expressions); err != nil {
		return mterrors.Wrapf(err, "index %q: expressions", indexName)
	}
	rel.Indexes = append(rel.Indexes, &schemacatalogpb.Index{
		Name:                     indexName,
		Unique:                   unique,
		Primary:                  primary,
		Immediate:                immediate,
		NullsNotDistinct:         nullsNotDistinct,
		Valid:                    valid,
		KeyAttributeNumbers:      attnums[:keyCount],
		IncludedAttributeNumbers: attnums[keyCount:],
		Expressions:              expressions,
		Predicate:                predicate,
		Definition:               definition,
	})
	return nil
}

func (r *catalogReader) addConstraint(row *sqltypes.Row) error {
	var schema, name, conName, conType, definition, columnsJSON, indexName, refSchema, refName, refColumnsJSON string
	var deferrable, deferred bool
	if err := executor.ScanRow(row, &schema, &name, &conName, &conType, &deferrable, &deferred, &definition,
		&columnsJSON, &indexName, &refSchema, &refName, &refColumnsJSON); err != nil {
		return err
	}
	rel, err := r.relation(schema, name)
	if err != nil {
		return err
	}
	var columns, refColumns []string
	if err := json.Unmarshal([]byte(columnsJSON), &columns); err != nil {
		return mterrors.Wrapf(err, "constraint %q: columns", conName)
	}
	if err := json.Unmarshal([]byte(refColumnsJSON), &refColumns); err != nil {
		return mterrors.Wrapf(err, "constraint %q: referenced columns", conName)
	}
	rel.Constraints = append(rel.Constraints, &schemacatalogpb.Constraint{
		Name:                 conName,
		Type:                 constraintTypes[conType],
		Columns:              columns,
		Deferrable:           deferrable,
		InitiallyDeferred:    deferred,
		Definition:           definition,
		IndexName:            indexName,
		ReferencedSchemaName: refSchema,
		ReferencedName:       refName,
		ReferencedColumns:    refColumns,
	})
	return nil
}
