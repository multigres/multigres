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

//go:build !faultinject

package faultinject

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestCheck_Disabled verifies that a build without -tags faultinject injects
// nothing, even with a faults file configured.
func TestCheck_Disabled(t *testing.T) {
	path := t.TempDir() + "/faults"
	require.NoError(t, os.WriteFile(path, []byte(string(PromoteBeforePgPromote)+" fail\n"), 0o600))
	t.Setenv(EnvFile, path)
	require.NoError(t, Check(t.Context(), PromoteBeforePgPromote))
}
