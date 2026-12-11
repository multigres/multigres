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
	"slices"
	"strings"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// An import copies its source tablegroup's schemas whole: pg_dump dumps the
// definitions of every object in them, with owners and privileges, and the
// default tablegroup's primary applies them. Each schema must therefore be
// absent there, or present with nothing in it but the members of an
// extension. The import creates the absent schemas, records them first
// (Migration.CreatedSchemas), and DROP MIGRATION ... FORCE drops them again.
// A schema that was there before is left as it is.

// ReservedSchemaError refuses the multigres schema as one an import or a
// foreign tablegroup selects: on a source it holds what Multigres installs
// there, and on the target, the catalog.
func ReservedSchemaError() error {
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSReservedName,
		fmt.Sprintf("schema %q is reserved for Multigres's own objects", constants.MultigresSchema), "")
	return mterrors.WithCode(diag, mtrpcpb.Code_INVALID_ARGUMENT)
}

// importSchemas returns the schemas of tables, qualified names, without
// repeats and sorted. Every schema an import selects has a table (ADD refuses
// one without), so these are its schemas.
func importSchemas(tables []string) []string {
	var schemas []string
	for _, t := range tables {
		schema, _, _ := strings.Cut(t, ".")
		if !slices.Contains(schemas, schema) {
			schemas = append(schemas, schema)
		}
	}
	slices.Sort(schemas)
	return schemas
}

// checkTargetSchemas refuses an import whose schemas are not each absent on
// the target or empty there, and returns the absent ones, which the import
// creates.
func (c *Coordinator) checkTargetSchemas(ctx context.Context, schemas []string) (absent []string, err error) {
	if slices.Contains(schemas, constants.MultigresSchema) {
		return nil, ReservedSchemaError()
	}
	objects, err := c.target.SchemaObjects(ctx, schemas)
	if err != nil {
		return nil, err
	}
	var full []string
	for _, s := range schemas {
		held, ok := objects[s]
		switch {
		case !ok:
			absent = append(absent, s)
		case len(held) > 0:
			named := strings.Join(held[:min(len(held), maxNamedSchemaObjects)], ", ")
			if len(held) > maxNamedSchemaObjects {
				named += ", and more"
			}
			full = append(full, fmt.Sprintf("%s holds %s", ast.QuoteIdentifier(s), named))
		}
	}
	if len(full) == 0 {
		return absent, nil
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		"a migration copies whole schemas, and the schemas it would copy into the default tablegroup are not empty", "")
	diag.Detail = strings.Join(full, "; ") + "."
	diag.Hint = "Drop or empty those schemas in the default tablegroup, or move them out of the source tablegroup with ALTER FOREIGN TABLEGROUP ... DROP ALL TABLES and ADD TABLES IN SCHEMA."
	return nil, mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// MinSourceVersionNum is the oldest source PostgreSQL an import supports.
const MinSourceVersionNum = 150000

// checkSourceVersion refuses a source older than MinSourceVersionNum.
func checkSourceVersion(sourceVersionNum int) error {
	if sourceVersionNum >= MinSourceVersionNum {
		return nil
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		fmt.Sprintf("the source runs PostgreSQL %s; a migration needs PostgreSQL %d or later",
			versionString(sourceVersionNum), MinSourceVersionNum/10000), "")
	diag.Hint = fmt.Sprintf("Upgrade the source to PostgreSQL %d or later.", MinSourceVersionNum/10000)
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// checkPgDump refuses an import this pooler's pg_dump cannot run: one older
// than the source's major version, which pg_dump refuses to dump. The minor
// versions need not match; rewriteDump handles the known differences.
func (c *Coordinator) checkPgDump(ctx context.Context, sourceVersionNum int) error {
	v, err := c.pgDumpVersion(ctx)
	if err != nil {
		return err
	}
	if v/10000 < sourceVersionNum/10000 {
		return unsupportedMigration(fmt.Sprintf("the source runs PostgreSQL %d, newer than this pooler's pg_dump %s",
			sourceVersionNum/10000, versionString(v)))
	}
	return nil
}

// checkSchemaUsage refuses an import whose connection's role has no USAGE on
// a schema it copies: pg_dump could not dump the schema's tables.
func checkSchemaUsage(src migrationSource, schemas []string) error {
	missing, err := src.SchemasWithoutUsage(schemas)
	if err != nil || len(missing) == 0 {
		return err
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSInsufficientPrivilege,
		"the connection's role has no USAGE on schemas the migration copies: "+quoteNames(missing), "")
	diag.Detail = "pg_dump reads every object in the schemas a migration copies."
	diag.Hint = "Grant the connection's role USAGE on those schemas on the source."
	return mterrors.WithCode(diag, mtrpcpb.Code_PERMISSION_DENIED)
}

// checkRolesAndExtensions refuses an import whose schemas use roles or
// extensions the target does not have: a migration copies neither, and the
// copy would fail on the first one missing. It also refuses one whose schemas
// hold an extension's configuration table with rows a user added, which
// pg_dump --schema-only leaves out and the migration does not copy. And it
// refuses one whose objects' owners have more rights on the target than on
// the source (see checkOwnerRights).
func (c *Coordinator) checkRolesAndExtensions(ctx context.Context, src migrationSource, schemas []string) error {
	roles, extensions, err := src.SchemaDependencies(schemas)
	if err != nil {
		return err
	}
	missingRoles, missingExtensions, err := c.target.MissingRolesAndExtensions(ctx, roles, extensions)
	if err != nil {
		return err
	}
	if len(missingRoles) > 0 || len(missingExtensions) > 0 {
		var detail []string
		if len(missingRoles) > 0 {
			detail = append(detail, "Roles: "+quoteNames(missingRoles)+".")
		}
		if len(missingExtensions) > 0 {
			detail = append(detail, "Extensions: "+quoteNames(missingExtensions)+".")
		}
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedObject,
			"the default tablegroup does not have roles or extensions the schemas the migration copies use", "")
		diag.Detail = strings.Join(detail, " ")
		diag.Hint = "A migration copies no roles or extensions: create them in the default tablegroup first."
		return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
	}
	if err := c.checkOwnerRights(ctx, src, schemas); err != nil {
		return err
	}
	withRows, err := src.ExtensionTablesWithRows(schemas)
	if err != nil || len(withRows) == 0 {
		return err
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		"extension configuration tables in the schemas the migration copies hold rows a user added: "+strings.Join(withRows, ", "), "")
	diag.Detail = "A migration copies the rows of the tables it publishes, and an extension's tables are not among them."
	diag.Hint = "Move those rows out of the extension's tables on the source, or the extension out of the schemas the migration copies."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// checkOwnerRights refuses an import whose objects are owned by a role that
// is a superuser, or bypasses row-level security, on the target but not on
// the source. The copy keeps owners, so that role's SECURITY DEFINER
// functions, views and triggers would run with rights they did not have.
func (c *Coordinator) checkOwnerRights(ctx context.Context, src migrationSource, schemas []string) error {
	owners, err := src.OwnerRights(schemas)
	if err != nil || len(owners) == 0 {
		return err
	}
	names := make([]string, len(owners))
	for i, o := range owners {
		names[i] = o.Name
	}
	onTarget, err := c.target.RoleRights(ctx, names)
	if err != nil {
		return err
	}
	byName := make(map[string]RoleRights, len(onTarget))
	for _, r := range onTarget {
		byName[r.Name] = r
	}
	var gained []string
	for _, o := range owners {
		t, ok := byName[o.Name]
		if !ok {
			continue // checkRolesAndExtensions refuses a missing role
		}
		var rights []string
		if t.Superuser && !o.Superuser {
			rights = append(rights, "SUPERUSER")
		}
		if t.BypassRLS && !o.BypassRLS {
			rights = append(rights, "BYPASSRLS")
		}
		if len(rights) > 0 {
			gained = append(gained, quoteNames([]string{o.Name})+" has "+strings.Join(rights, " and ")+" in the default tablegroup and not on the source.")
		}
	}
	if len(gained) == 0 {
		return nil
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		"roles that own objects in the schemas the migration copies have more rights in the default tablegroup than on the source", "")
	diag.Detail = strings.Join(gained, " ")
	diag.Hint = "A migration keeps owners. Give those roles the same SUPERUSER and BYPASSRLS attributes on both, or give the objects another owner on the source."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// maxNamedReferences is how many references outside the schemas an import's
// refusal names.
const maxNamedReferences = 20

// checkOutsideReferences refuses an import whose objects depend on objects
// outside the schemas it copies that the target does not have: the copy
// would fail on them, or, for a reference pg_dump does not check, leave it
// dangling.
func (c *Coordinator) checkOutsideReferences(ctx context.Context, src migrationSource, schemas []string) error {
	refs, err := src.OutsideReferences(schemas)
	if err != nil {
		return err
	}
	present := make(map[string]bool)
	var absent []string
	for _, r := range refs {
		key := r.Type + "\x00" + strings.Join(r.Names, "\x00") + "\x00\x00" + strings.Join(r.Args, "\x00")
		has, seen := present[key]
		if !seen {
			if has, err = c.target.HasObject(ctx, r.Type, r.Names, r.Args); err != nil {
				return err
			}
			present[key] = has
		}
		if !has {
			absent = append(absent, r.Object+" references "+r.Referenced)
		}
	}
	if len(absent) == 0 {
		return nil
	}
	detail := strings.Join(absent[:min(len(absent), maxNamedReferences)], "; ")
	if len(absent) > maxNamedReferences {
		detail += fmt.Sprintf("; and %d more", len(absent)-maxNamedReferences)
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		"objects in the schemas the migration copies depend on objects outside them that the default tablegroup does not have", "")
	diag.Detail = detail + "."
	diag.Hint = "Create those objects in the default tablegroup first, or, if their schemas hold tables, add the schemas to the source tablegroup with ALTER FOREIGN TABLEGROUP ... ADD TABLES IN SCHEMA."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// quoteNames joins names, each quoted as an identifier where it needs to be.
func quoteNames(names []string) string {
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = ast.QuoteIdentifier(n)
	}
	return strings.Join(quoted, ", ")
}

// dryRunImport dumps the schemas an import copies, and applies the dump to
// the target in a transaction it rolls back: a dump the target cannot apply
// is refused before anything is recorded. create are the schemas absent on
// the target.
func (c *Coordinator) dryRunImport(ctx context.Context, src migrationSource, schemas, create []string) error {
	script, err := src.DumpSchemas(schemas, create)
	if err != nil {
		return err
	}
	err = c.target.DryRunSchema(ctx, script)
	if err == nil {
		return nil
	}
	detail := err.Error()
	var pg *mterrors.PgDiagnostic
	if errors.As(err, &pg) {
		detail = fmt.Sprintf("%s: %s", pg.Code, pg.Message)
	}
	diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
		"the default tablegroup cannot create the definitions of the schemas the migration would copy", "")
	diag.Detail = detail
	diag.Hint = "A trial run of the schema copy failed and was rolled back; nothing was changed."
	return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
}

// versionString renders a server_version_num-style version as "17.12".
func versionString(v int) string { return fmt.Sprintf("%d.%d", v/10000, v%10000) }

// checkImportTables refuses an import whose schemas hold tables it would not
// copy the rows of: tables the connection's role does not own, which it
// cannot publish, and unlogged tables, which logical replication does not
// carry. Their definitions would arrive with the schema, empty.
func checkImportTables(source string, diff *TableDiff) error {
	if len(diff.NotOwned) > 0 {
		diag := mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState,
			fmt.Sprintf("the schemas of foreign tablegroup %q hold tables the connection's role does not own: %s",
				source, namedTables(diff.NotOwned)), "")
		diag.Detail = "A migration copies whole schemas, and copies the rows only of tables the role owns."
		diag.Hint = "Make the connection's role the owner of those tables, or move them out of the schemas."
		return mterrors.WithCode(diag, mtrpcpb.Code_FAILED_PRECONDITION)
	}
	if len(diff.Unlogged) > 0 {
		return unsupportedMigration(fmt.Sprintf("foreign tablegroup %q has unlogged tables, which a migration cannot copy: %s",
			source, namedTables(diff.Unlogged)))
	}
	return nil
}
