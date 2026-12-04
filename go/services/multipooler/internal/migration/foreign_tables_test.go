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
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDiffTables(t *testing.T) {
	found := []SourceTable{{Schema: "public", Name: "orders"}, {Schema: "app", Name: "items"}, {Schema: "public", Name: "users"}}

	missing, extra := diffTables(found, []string{"public.users", "public.orders", "app.items"})
	assert.Empty(t, missing, "the members are the tables found, in any order")
	assert.Empty(t, extra)

	missing, extra = diffTables(found, []string{"public.orders", "public.gone", "public.gone", "app.archived"})
	assert.Equal(t, []string{"app.items", "public.users"}, missing, "tables found that are not members")
	assert.Equal(t, []string{"app.archived", "public.gone"}, extra, "members not found, once each")

	missing, extra = diffTables(nil, nil)
	assert.Empty(t, missing)
	assert.Empty(t, extra)
}

func TestSourceTable_QualifiedName(t *testing.T) {
	assert.Equal(t, "app.items", SourceTable{Schema: "app", Name: "items"}.QualifiedName())
}
