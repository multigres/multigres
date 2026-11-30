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

package plpgsqlast

// PL/pgSQL nodes get their own asthelpergen run, keyed on plpgsqlast.Node, so
// the generated Clone/Rewrite helpers stay self-contained in this subpackage
// instead of bloating package ast. The one cross-hierarchy field
// (PLpgSQL_expr.Parsed, an ast.Stmt) is treated as an opaque boundary: rewrite
// skips it (it does not implement plpgsqlast.Node), clone shallow-copies it
// (foreign-package types are not deep-cloned) and equals compares it with the
// generated ast.EqualsStmt.

//go:generate go run ../../../../tools/asthelpergen/main --in . --iface github.com/multigres/multigres/go/common/parser/ast/plpgsqlast.Node
