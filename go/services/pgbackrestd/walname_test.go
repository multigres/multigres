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

package pgbackrestd

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// The WAL route decodes its path component exactly once. An unconfigured
// server answers an accepted name with 503 before starting pgBackRest.
func TestWALRouteNames(t *testing.T) {
	c, _ := fixture(t)
	s, err := New(c, slog.Default())
	require.NoError(t, err)
	router := s.walRouter()
	const seg = "0000000A000000BC000000EF"
	for _, tt := range []struct{ raw, want string }{
		{seg, seg},
		{seg + ".partial", seg + ".partial"},
		{seg + ".A123BCDE.backup", seg + ".A123BCDE.backup"},
		{"0000000A.history", "0000000A.history"},
		{seg + "%2Epartial", seg + ".partial"},
		{"", ""},
		{".", ""},
		{"..", ""},
		{"%2e%2e", ""},
		{"%252e%252e", ""},
		{seg + "%2f", ""},
		{"%2F" + seg, ""},
		{"%2e%2e%2f" + seg, ""},
		{seg + "%5c", ""},
		{seg + ".backup", ""},
		{seg + ".hist", ""},
		{"0000000a.history", ""},
		{seg + "%00", ""},
		{seg + "%", ""},
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://pgbackrestd/wal/"+tt.raw, nil)
		if err != nil {
			require.Empty(t, tt.want, tt.raw)
			continue
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		require.Equal(t, tt.want != "", rec.Code == http.StatusServiceUnavailable, "%s: %d", tt.raw, rec.Code)
	}
}
