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

package shardsetup

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	multipoolermanagerdata "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/executil"
)

// startTestProcessEnv runs a binary with extra environment variables for the
// lifetime of the test, and returns a function that stops it early.
func startTestProcessEnv(t *testing.T, env []string, binary string, args ...string) (stop func()) {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), binary+".log")
	logFile, err := os.Create(logPath)
	require.NoError(t, err)
	cmd := executil.Command(context.Background(), binary, args...).WithProcessGroup()
	cmd.SetStdout(logFile)
	cmd.SetStderr(logFile)
	cmd.SetEnv(append(utils.BaseTestEnv(), env...))
	require.NoError(t, cmd.Start())
	stopped := false
	stop = func() {
		if stopped {
			return
		}
		stopped = true
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, _ = cmd.Stop(ctx)
	}
	t.Cleanup(func() {
		stop()
		_ = logFile.Close()
		if t.Failed() {
			data, _ := os.ReadFile(logPath)
			t.Logf("%s log:\n%s", binary, data)
		}
	})
	return stop
}

// unmanagedPooler is a running unmanaged multipooler process.
type unmanagedPooler struct {
	grpcPort int
	stop     func()
}

// startUnmanagedPooler starts a pooler told only its tablegroup id and shard.
func startUnmanagedPooler(t *testing.T, s *ShardSetup, name, tablegroup string, tablegroupID int64) *unmanagedPooler {
	t.Helper()
	grpcPort := utils.GetFreePort(t)
	args := []string{
		"--database=postgres", "--table-group=" + tablegroup, "--shard=" + constants.DefaultShard,
		"--tablegroup-id=" + strconv.FormatInt(tablegroupID, 10),
		"--cell=" + s.CellName, "--service-id=" + name, "--hostname=localhost",
		"--grpc-port=" + strconv.Itoa(grpcPort), "--http-port=" + strconv.Itoa(utils.GetFreePort(t)),
		"--service-map=grpc-pooler,grpc-poolermanager,grpc-consensus",
		"--topo-global-server-addresses=" + s.EtcdClientAddr, "--topo-global-root=/multigres/global",
	}
	return &unmanagedPooler{grpcPort: grpcPort, stop: startTestProcessEnv(t, nil, "multipooler", args...)}
}

// CreateServedForeignTableGroup creates the foreign tablegroup name on the
// stored connection, the way CREATE FOREIGN TABLEGROUP name CONNECTION
// connection does, and serves it: it starts the unmanaged pooler a provisioner
// would start for it, and waits until the pooler serves and the creation
// completes, so the tablegroup is active. It returns the tablegroup's catalog
// id. The pooler runs until the test ends; the catalog rows stay, for the
// cohort's own teardown.
func (s *ShardSetup) CreateServedForeignTableGroup(t *testing.T, name, connection string) int64 {
	t.Helper()
	ctx := t.Context()
	primary := s.NewPrimaryClient(t)
	defer primary.Close()
	resp, err := primary.Manager.CreateForeignTableGroup(ctx, &multipoolermanagerdata.CreateForeignTableGroupRequest{
		Name: name, Connection: connection,
	})
	require.NoError(t, err, "create foreign tablegroup %s", name)
	id := resp.GetTablegroupId()

	startUnmanagedPooler(t, s, "unmanaged-"+name, name, id)

	admin := s.ConnectPrimaryAdmin(t)
	require.Eventually(t, func() bool {
		var active bool
		err := admin.QueryRow(ctx,
			`SELECT state = 'active' FROM multigres.tablegroup WHERE tablegroup_id = $1`, id).Scan(&active)
		return err == nil && active
	}, 90*time.Second, 250*time.Millisecond, "foreign tablegroup %s never became active", name)
	return id
}
