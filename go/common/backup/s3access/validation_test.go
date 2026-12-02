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

package s3access

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExplicitEndpointTLS(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	cfg := ValidationConfig{Endpoint: server.URL, Bucket: "test-bucket", Region: "us-east-1", AccessKey: "key", SecretKey: "secret"}
	require.ErrorContains(t, ValidateAccess(t.Context(), cfg), "certificate")
	cfg.CAFile = filepath.Join(t.TempDir(), "ca.pem")
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	require.NoError(t, os.WriteFile(cfg.CAFile, cert, 0o600))
	require.NoError(t, ValidateAccess(t.Context(), cfg))
	cfg.Endpoint = strings.TrimPrefix(server.URL, "https://")
	require.NoError(t, ValidateAccess(t.Context(), cfg))
	cfg.SkipTLSVerify = true
	require.ErrorContains(t, ValidateAccess(t.Context(), cfg), "cannot be combined")
	cfg.CAFile = ""
	require.NoError(t, ValidateAccess(t.Context(), cfg))
	cfg.Endpoint = "http://127.0.0.1:99"
	require.ErrorContains(t, ValidateAccess(t.Context(), cfg), "HTTPS URL")
}

func TestValidateEndpoint(t *testing.T) {
	require.NoError(t, ValidateEndpoint(""))
}
