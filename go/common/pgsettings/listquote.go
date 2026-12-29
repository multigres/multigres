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

package pgsettings

import (
	"strings"

	"github.com/multigres/multigres/go/common/parser/ast"
)

// listQuoteGUCs is the settings PostgreSQL marks GUC_LIST_QUOTE
// (postgres/src/backend/utils/misc/guc_tables.c): their value is a list of
// identifiers, and SET stores each element quoted as an identifier.
var listQuoteGUCs = map[string]struct{}{
	"search_path":               {},
	"temp_tablespaces":          {},
	"session_preload_libraries": {},
	"shared_preload_libraries":  {},
	"local_preload_libraries":   {},
	"unix_socket_directories":   {},
}

// IsListQuoteGUC reports whether name is a setting whose SET arguments
// PostgreSQL stores quoted as identifiers (GUC_LIST_QUOTE). Names are compared
// as PostgreSQL compares setting names.
func IsListQuoteGUC(name string) bool {
	_, ok := listQuoteGUCs[CanonicalGUCName(name)]
	return ok
}

// QuoteListElement returns one SET argument of a GUC_LIST_QUOTE setting as
// PostgreSQL stores it: quoted as quote_identifier quotes
// (postgres/src/backend/utils/adt/ruleutils.c). The element stays bare only
// when it starts with a lower-case ASCII letter or an underscore, holds
// nothing but lower-case ASCII letters, digits and underscores, and is not a
// keyword other than an unreserved one. Everything else, the empty string
// included, is wrapped in double quotes with each inner quote doubled.
//
// The quoting is what keeps the element's meaning when the value is read back:
// PostgreSQL splits the stored string on commas and folds every unquoted
// element to lower case, so "MySchema" and a name that holds a comma survive
// only quoted.
func QuoteListElement(elem string) string {
	safe := elem != "" && (elem[0] == '_' || (elem[0] >= 'a' && elem[0] <= 'z'))
	for i := 0; safe && i < len(elem); i++ {
		ch := elem[i]
		safe = ch == '_' || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')
	}
	if safe {
		if category, keyword := ast.LookupKeywordCategory(elem); keyword && category != ast.UnreservedKeyword {
			safe = false
		}
	}
	if safe {
		return elem
	}
	return `"` + strings.ReplaceAll(elem, `"`, `""`) + `"`
}
