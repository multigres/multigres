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

package backup

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInfoRepoStatus(t *testing.T) {
	for _, tt := range []struct {
		raw          string
		known, array bool
	}{
		{`[{"backup":[],"repo":[{"key":1,"status":{"code":0}}]}]`, true, true},
		{`[{"backup":null,"repo":[{"key":1,"status":{"code":1}}]}]`, true, false},
		{`[{"repo":[{"key":1,"status":{"code":2}}]}]`, true, false},
		{`[{"repo":[{"key":1,"status":{"code":3}}]}]`, true, false},
		{`[{"repo":[{"key":1,"status":{"code":99,"message":"sensitive-output"}}]}]`, false, false},
		{`[{"repo":[{"key":1,"status":{"code":null}}]}]`, false, false},
		{`[{"repo":[{"key":1,"status":{}}]}]`, false, false},
	} {
		data, err := DecodeInfo(tt.raw)
		require.NoError(t, err)
		err = RepoStatusError(data)
		require.Equal(t, tt.known, err == nil, tt.raw)
		if err != nil {
			require.NotContains(t, err.Error(), "sensitive-output")
		}
		require.Equal(t, tt.array, data[0].Backup != nil, tt.raw)
	}
}

func TestInfoDecodeErrors(t *testing.T) {
	for _, s := range []string{"", `null`, `{}`, `[] []`, `[{"repo":[{"status":{"code":"0"}}]}]`, `[{"name":"` + string([]byte{0xff}) + `"}]`} {
		_, err := DecodeInfo(s)
		require.EqualError(t, err, "invalid pgbackrest info JSON")
	}
}
