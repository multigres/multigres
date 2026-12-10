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
	"fmt"
	"slices"
	"strings"

	"github.com/multigres/multigres/go/common/parser"
	"github.com/multigres/multigres/go/common/parser/ast"
)

// A dump is changed before it is applied in one pass over its statements.
// Each dumpRule looks at a statement's parse tree and keeps, drops or replaces
// it. A statement no rule changes, or one the parser cannot read, is applied
// exactly as pg_dump wrote it, so the pass never depends on deparsing a
// statement it does not change.

// dumpAction is what a dumpRule does with a statement.
type dumpAction int

const (
	keepStatement dumpAction = iota
	dropStatement
	replaceStatement
)

// dumpRule looks at one statement of a dump. With replaceStatement it also
// returns the statement's new text, without the closing semicolon. A rule may
// change the parse tree it is given.
type dumpRule func(stmt ast.Stmt) (dumpAction, string)

// rewriteDump drops the psql meta-commands from a pg_dump script, then
// applies rules to each statement in turn: the first rule that drops or
// replaces a statement decides it.
func rewriteDump(script string, rules ...dumpRule) (string, error) {
	stmts, err := splitStatements(stripMetaCommands(script))
	if err != nil {
		return "", err
	}
	var b strings.Builder
	for _, text := range stmts {
		out := text
		if tree, err := parser.ParseSQL(text); err == nil && len(tree) == 1 {
			for _, rule := range rules {
				action, replacement := rule(tree[0])
				if action == dropStatement {
					out = ""
					break
				}
				if action == replaceStatement {
					out = replacement + ";"
					break
				}
			}
		}
		if out != "" {
			b.WriteString(out)
			b.WriteString("\n")
		}
	}
	return b.String(), nil
}

// splitStatements splits a script at the semicolons that end statements, as
// psql does: not inside parentheses, and not inside a function body written
// as BEGIN ATOMIC ... END, where each BEGIN or CASE after a statement's first
// word opens a block and each END closes one. Comments between statements
// are left out; each statement keeps its closing semicolon.
func splitStatements(script string) ([]string, error) {
	lexer := parser.NewLexer(script)
	var stmts []string
	start, parens, blocks, words := -1, 0, 0, 0
	for {
		tok := lexer.NextToken()
		if lexer.HasErrors() {
			return nil, fmt.Errorf("read the dump: %w", lexer.FirstError())
		}
		if tok.Type == parser.EOF {
			break
		}
		if start < 0 {
			if tok.Type == ';' {
				continue
			}
			start = tok.Position
		}
		switch tok.Type {
		case '(':
			parens++
		case ')':
			parens = max(parens-1, 0)
		case parser.BEGIN_P, parser.CASE:
			if words > 0 {
				blocks++
			}
		case parser.END_P:
			blocks = max(blocks-1, 0)
		case ';':
			if parens == 0 && blocks == 0 {
				stmts = append(stmts, script[start:tok.Position+1])
				start, words = -1, 0
				continue
			}
		}
		words++
	}
	if start >= 0 {
		if rest := strings.TrimSpace(script[start:]); rest != "" {
			stmts = append(stmts, rest)
		}
	}
	return stmts, nil
}

// skipSchemaEntries drops a dump's statements that create a schema in
// existing, or change its owner, privileges or comment: the target's schema
// is left as it is. A statement that also names a schema not in existing is
// kept, and fails on the existing one rather than changing it.
func skipSchemaEntries(existing []string) dumpRule {
	isExisting := func(nodes ...ast.Node) bool {
		if len(nodes) == 0 {
			return false
		}
		for _, n := range nodes {
			s, ok := n.(*ast.String)
			if !ok || !slices.Contains(existing, s.SVal) {
				return false
			}
		}
		return true
	}
	return func(stmt ast.Stmt) (dumpAction, string) {
		var skip bool
		switch s := stmt.(type) {
		case *ast.CreateSchemaStmt:
			skip = slices.Contains(existing, s.Schemaname)
		case *ast.AlterOwnerStmt:
			skip = s.ObjectType == ast.OBJECT_SCHEMA && isExisting(s.Object)
		case *ast.CommentStmt:
			skip = s.Objtype == ast.OBJECT_SCHEMA && isExisting(s.Object)
		case *ast.GrantStmt:
			skip = s.Objtype == ast.OBJECT_SCHEMA && s.Targtype == ast.ACL_TARGET_OBJECT &&
				s.Objects != nil && isExisting(s.Objects.Items...)
		}
		if skip {
			return dropStatement, ""
		}
		return keepStatement, ""
	}
}

// dropColumnOption removes the column option name from a dump's
// ALTER TABLE ... ALTER COLUMN ... SET (...) statements. A SET left with no
// option goes, and a statement left with no command is dropped.
//
// It removes pg_attver: some PostgreSQL minor releases (17.12, 16.16, 15.20
// and 14.25 among them) record it in every column's options, pg_dump before
// 17.12 dumps it, and a server that does not know it refuses the statement.
func dropColumnOption(name string) dumpRule {
	return func(stmt ast.Stmt) (dumpAction, string) {
		alter, ok := stmt.(*ast.AlterTableStmt)
		if !ok || alter.Cmds == nil {
			return keepStatement, ""
		}
		changed := false
		cmds := alter.Cmds.Items[:0:0]
		for _, n := range alter.Cmds.Items {
			if cmd, ok := n.(*ast.AlterTableCmd); ok && cmd.Subtype == ast.AT_SetOptions {
				if opts, ok := cmd.Def.(*ast.NodeList); ok {
					kept := opts.Items[:0:0]
					for _, o := range opts.Items {
						if d, ok := o.(*ast.DefElem); ok && d.Defnamespace == "" && d.Defname == name {
							continue
						}
						kept = append(kept, o)
					}
					if len(kept) != len(opts.Items) {
						changed = true
						if len(kept) == 0 {
							continue
						}
						opts.Items = kept
					}
				}
			}
			cmds = append(cmds, n)
		}
		switch {
		case !changed:
			return keepStatement, ""
		case len(cmds) == 0:
			return dropStatement, ""
		}
		alter.Cmds.Items = cmds
		return replaceStatement, alter.SqlString()
	}
}

// dumpImportRules are the rules an import's dump of schemas goes through:
// the schemas not in create already exist on the target.
func dumpImportRules(schemas, create []string) []dumpRule {
	var existing []string
	for _, s := range schemas {
		if !slices.Contains(create, s) {
			existing = append(existing, s)
		}
	}
	return []dumpRule{
		skipSchemaEntries(existing),
		dropColumnOption("pg_attver"),
	}
}
