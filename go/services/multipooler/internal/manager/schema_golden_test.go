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

package manager

import (
	"log/slog"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multipooler/internal/heartbeat"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager/consensus"
	"github.com/multigres/multigres/go/tools/testgolden"
)

// TestSidecarSchemaGolden pins the whole multigres schema a shard bootstraps with, so
// that no change to it goes unnoticed. Several of its tables are only created at
// bootstrap, so a change may also need an upgrade step for existing shards.
func TestSidecarSchemaGolden(t *testing.T) {
	for _, tt := range []struct {
		name       string
		tableGroup string
		golden     string
	}{
		{name: "catalog shard", tableGroup: constants.DefaultTableGroup, golden: "schema_catalog_shard.golden"},
		{name: "ordinary shard", tableGroup: "commerce", golden: "schema_ordinary_shard.golden"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			qs := &sessionQueryService{conn: startTestPostgres(t)()}
			// The probe role gets grants only if it exists.
			require.NoError(t, qs.QueryMultiStatement(ctx, "CREATE ROLE "+heartbeat.ProbeRole))

			pm, _ := newTestManagerWithMock(t, tt.tableGroup, constants.DefaultShard)
			pm.qsc = &sessionController{qs: qs}
			// The mock manager's rule store talks to the mock, so build a real one.
			var err error
			pm.consensusMgr, err = consensus.NewConsensusManager(consensus.Deps{
				Logger:       slog.New(slog.DiscardHandler),
				QueryService: qs,
				PoolerDir:    t.TempDir(),
				ID:           pm.serviceID,
			})
			require.NoError(t, err)

			require.NoError(t, pm.createSidecarSchema(ctx, &clustermetadatapb.DurabilityPolicy{
				PolicyName:    "AT_LEAST_2",
				QuorumType:    clustermetadatapb.QuorumType_QUORUM_TYPE_AT_LEAST_N,
				RequiredCount: 2,
			}))

			t.Cleanup(func() {
				if t.Failed() {
					t.Log("Do existing shards need an upgrade step? current_rule, rule_history and heartbeat are " +
						"created only at bootstrap, so editing their CREATE TABLE does not change existing shards.")
				}
			})
			testgolden.Check(t, filepath.Join("testdata", tt.golden), dumpSchema(t, qs))
		})
	}
}

// dumpSchema returns pg_dump's definition of the whole database that qs is connected to, without
// the lines that depend on the postgres version or differ on every run.
func dumpSchema(t *testing.T, qs *sessionQueryService) []byte {
	t.Helper()
	res, err := qs.Query(t.Context(), "SHOW unix_socket_directories")
	require.NoError(t, err)
	cmd := exec.Command("pg_dump", "--schema-only", "-h", string(res.Rows[0].Values[0]), "-p", "5432", "-U", "postgres", "postgres")
	out, err := cmd.Output()
	require.NoError(t, err)

	var schema strings.Builder
	blank := true
	for line := range strings.Lines(string(out)) {
		// Comments, session settings, and psql's \restrict with its random key.
		if strings.HasPrefix(line, "--") || strings.HasPrefix(line, "SET ") ||
			strings.HasPrefix(line, "SELECT pg_catalog.set_config") || strings.HasPrefix(line, `\`) {
			continue
		}
		if line == "\n" && blank {
			continue
		}
		blank = line == "\n"
		schema.WriteString(line)
	}
	return []byte(strings.TrimRight(schema.String(), "\n") + "\n")
}
