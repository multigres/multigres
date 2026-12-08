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
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// repositoryInfoJSON builds a `pgbackrest info` document with the given repo
// status code and backups (label, shard).
func repositoryInfoJSON(statusCode int, backups ...[2]string) string {
	entries := make([]string, 0, len(backups))
	for _, b := range backups {
		entries = append(entries, fmt.Sprintf(
			`{"label":%q,"type":"full","error":false,"annotation":{"table_group":"tg1","shard":%q},"timestamp":{"start":1700000000,"stop":1700000100}}`,
			b[0], b[1]))
	}
	return fmt.Sprintf(`[{"name":"multigres","backup":[%s],"repo":[{"key":1,"status":{"code":%d,"message":"x"}}]}]`,
		strings.Join(entries, ","), statusCode)
}

func TestRepositoryInfo(t *testing.T) {
	tests := []struct {
		name        string
		json        string
		wantExists  bool
		wantTotal   int
		wantBackups int
	}{
		{name: "stanza never created", json: repositoryInfoJSON(pgBackRestRepoStatusMissingStanzaPath)},
		{name: "stanza without backups", json: repositoryInfoJSON(pgBackRestRepoStatusNoValidBackups), wantExists: true},
		{name: "stanza dir without info files", json: repositoryInfoJSON(pgBackRestRepoStatusMissingStanzaData), wantExists: true},
		{name: "no stanza entry in the output", json: "[]", wantExists: true},
		{
			name:        "this shard's backup",
			json:        repositoryInfoJSON(pgBackRestRepoStatusOK, [2]string{"20261116-100000F", "0"}),
			wantExists:  true,
			wantTotal:   1,
			wantBackups: 1,
		},
		{
			name:       "only another shard's backups are not listed but are counted",
			json:       repositoryInfoJSON(pgBackRestRepoStatusOK, [2]string{"20261116-100000F", "1"}, [2]string{"20261116-110000F", "2"}),
			wantExists: true,
			wantTotal:  2,
		},
		{
			name:        "this shard's backup among other shards'",
			json:        repositoryInfoJSON(pgBackRestRepoStatusOK, [2]string{"20261116-100000F", "0"}, [2]string{"20261116-110000F", "1"}),
			wantExists:  true,
			wantTotal:   2,
			wantBackups: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			poolerDir := t.TempDir()
			e, _ := newTestEngine(t, poolerDir, "tg1", "0", "/tmp/backups")
			e.settings.Sidecar = infoReply(tt.json)

			info, err := e.RepositoryInfo(t.Context())
			require.NoError(t, err)
			assert.Equal(t, tt.wantExists, info.StanzaExists)
			assert.Equal(t, tt.wantTotal, info.TotalBackups)
			assert.Len(t, info.Backups, tt.wantBackups)
		})
	}
}

// TestRepositoryInfo_ErrorWhenInfoGivesNoPositiveAnswer covers failed info runs.
// They must be errors, never an empty result, because an empty result leads to
// deleting the stanza.
func TestRepositoryInfo_ErrorWhenInfoGivesNoPositiveAnswer(t *testing.T) {
	tests := []struct {
		name, diagnostic string
		code             int32
	}{
		{name: "nonzero exit with no output", code: 1},
		{name: "killed by a signal with no output", code: -1},
		{name: "nonzero exit with an unrelated error", diagnostic: "[039]", code: 39},
		{name: "nonzero exit with missing file", diagnostic: "[055]", code: 55},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			poolerDir := t.TempDir()
			e, _ := newTestEngine(t, poolerDir, "tg1", "0", "/tmp/backups")
			e.settings.Sidecar = exitReply("", tt.diagnostic, tt.code)

			_, err := e.RepositoryInfo(t.Context())
			require.Error(t, err)
			assert.Contains(t, err.Error(), "pgbackrest info failed")
		})
	}
}

// TestRepositoryInfo_ErrorWhenInfoTimesOut checks an info killed by the expired
// context is an error, not an empty result.
func TestRepositoryInfo_ErrorWhenInfoTimesOut(t *testing.T) {
	poolerDir := t.TempDir()
	e, _ := newTestEngine(t, poolerDir, "tg1", "0", "/tmp/backups")
	e.settings.Sidecar = func(ctx context.Context, _ *pb.RunRequest) ([]byte, []byte, int32, error) {
		<-ctx.Done()
		return nil, nil, -1, ctx.Err()
	}

	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	_, err := e.RepositoryInfo(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "pgbackrest info failed")
}

func TestRepositoryInfo_ErrorsWithoutControlClient(t *testing.T) {
	t.Run("control client not configured", func(t *testing.T) {
		e, _ := newTestEngine(t, t.TempDir(), "tg1", "0", "/tmp/backups")

		_, err := e.RepositoryInfo(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "pgbackrestd control client is not configured")
	})

	t.Run("backup config not loaded", func(t *testing.T) {
		poolerDir := t.TempDir()
		e, _ := newTestEngine(t, poolerDir, "tg1", "0", "")

		_, err := e.RepositoryInfo(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "backup config not loaded")
	})
}

// TestRepositoryInfo_ErrorWhenOutputCannotBeTrusted covers info runs that exit 0
// but leave the repository state unknown. They must be errors.
func TestRepositoryInfo_ErrorWhenOutputCannotBeTrusted(t *testing.T) {
	tests := []struct {
		name        string
		output      string
		errContains string
	}{
		{name: "output that is not JSON", output: "not json", errContains: "failed to parse pgbackrest info JSON"},
		{name: "repository status other than ok", output: repositoryInfoJSON(99), errContains: "pgbackrest repo 1 status"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			poolerDir := t.TempDir()
			e, _ := newTestEngine(t, poolerDir, "tg1", "0", "/tmp/backups")
			e.settings.Sidecar = infoReply(tt.output)

			_, err := e.RepositoryInfo(t.Context())
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.errContains)
		})
	}
}

func TestStanzaExists(t *testing.T) {
	repos := func(codes ...int) []pgBackRestInfo {
		statuses := make([]pgBackRestRepoStatus, 0, len(codes))
		for i, c := range codes {
			statuses = append(statuses, pgBackRestRepoStatus{Key: i + 1, Status: pgBackRestRepoState{Code: c}})
		}
		return []pgBackRestInfo{{Name: "multigres", Repo: statuses}}
	}
	tests := []struct {
		name string
		info []pgBackRestInfo
		want bool
	}{
		{name: "no stanza entry", info: nil, want: true},
		{name: "entry without repositories", info: repos(), want: true},
		{name: "never created", info: repos(pgBackRestRepoStatusMissingStanzaPath), want: false},
		{name: "never created on every repository", info: repos(pgBackRestRepoStatusMissingStanzaPath, pgBackRestRepoStatusMissingStanzaPath), want: false},
		{name: "created on one of two repositories", info: repos(pgBackRestRepoStatusMissingStanzaPath, pgBackRestRepoStatusOK), want: true},
		{name: "stanza data missing", info: repos(pgBackRestRepoStatusMissingStanzaData), want: true},
		{name: "no valid backups", info: repos(pgBackRestRepoStatusNoValidBackups), want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, stanzaExists(tt.info))
		})
	}
}

func TestRepositoryInfo_ReturnsNewestCompleteBackupFirst(t *testing.T) {
	const fixture = `[{"name":"multigres","repo":[{"key":1,"status":{"code":0,"message":"ok"}}],"backup":[
		{"label":"20261116-100000F","type":"full","error":false,"annotation":{"table_group":"tg1","shard":"0"},"timestamp":{"start":1700000000,"stop":1700000100}},
		{"label":"20261116-110000F","type":"full","error":false,"annotation":{"table_group":"tg1","shard":"0"},"timestamp":{"start":1700003600,"stop":1700003700}}
	]}]`
	e, _ := newTestEngine(t, t.TempDir(), "tg1", "0", "/tmp/backups")
	e.settings.Sidecar = infoReply(fixture)
	info, err := e.RepositoryInfo(t.Context())
	require.NoError(t, err)
	require.Len(t, info.Backups, 2)
	require.Equal(t, "20261116-110000F", info.Backups[0].GetBackupId())
	require.Equal(t, "20261116-100000F", info.Backups[1].GetBackupId())
}
