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
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/tools/pgutil"
)

func TestWriteReplicationPassfile(t *testing.T) {
	const credential = `test:fixture\value`
	t.Setenv(constants.PgPasswordEnvVar, credential)
	t.Setenv("PGPASSWORD", "")
	pm := &MultipoolerManager{record: &poolerRecord{}}
	pm.record.desired.Store(&clustermetadata.Multipooler{PoolerDir: t.TempDir()})
	path, err := pm.writeReplicationPassfile()
	require.NoError(t, err)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.True(t, info.Mode().IsRegular())
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	ci := pm.expectedPrimaryConnInfoAt("primary.example.com", 5432)
	for _, db := range []string{"replication", ci.GetDbname(), "retained_db"} {
		cfg, err := pgconn.ParseConfig(pgutil.ConnInfoString(map[string]string{
			"host": ci.GetHost(), "port": "5432", "user": ci.GetUser(), "dbname": db, "passfile": path,
		}))
		if err != nil {
			t.Fatalf("could not parse conninfo for database %q", db)
		}
		require.True(t, cfg.Password == credential, "replication credential did not match database %q", db)
	}
}
