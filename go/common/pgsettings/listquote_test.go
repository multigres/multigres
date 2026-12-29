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
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsListQuoteGUC(t *testing.T) {
	for _, name := range []string{"search_path", "Search_Path", "SEARCH_PATH", "temp_tablespaces", "session_preload_libraries", "local_preload_libraries"} {
		assert.True(t, IsListQuoteGUC(name), name)
	}
	// List settings that are not quoted (GUC_LIST_INPUT only), and plain ones.
	for _, name := range []string{"datestyle", "log_destination", "work_mem", "application_name", ""} {
		assert.False(t, IsListQuoteGUC(name), name)
	}
}

func TestQuoteListElement(t *testing.T) {
	for elem, want := range map[string]string{
		"public":     "public",
		"_private":   "_private",
		"app2":       "app2",
		"MySchema":   `"MySchema"`,
		"my schema":  `"my schema"`,
		"a, b":       `"a, b"`,
		"$user":      `"$user"`,
		"pay$roll":   `"pay$roll"`,
		"2fast":      `"2fast"`,
		`say "hi"`:   `"say ""hi"""`,
		"ünits":      `"ünits"`,
		"":           `""`,
		"select":     `"select"`,  // reserved keyword
		"between":    `"between"`, // col_name keyword
		"left":       `"left"`,    // type_func_name keyword
		"begin":      "begin",     // unreserved keyword
		"pg_catalog": "pg_catalog",
	} {
		assert.Equal(t, want, QuoteListElement(elem), "%q", elem)
	}
}
