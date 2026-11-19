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

package multipooler

import (
	"context"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/topoclient/memorytopo"
)

// TestInitRegistersThePoolerOnceTheGrpcServerServes: a pooler in the topology is found and
// dialed at once, so Init must leave the registration to the serving hooks, which servenv fires
// after the gRPC server serves, and not do it from the run hooks, which fire before.
func TestInitRegistersThePoolerOnceTheGrpcServerServes(t *testing.T) {
	ts, _ := memorytopo.NewServerAndFactory(t.Context(), "zone1")
	t.Cleanup(func() { _ = ts.Close() })
	mp := newTestMultipooler()
	mp.connections = &fakeSource{conn: endpointConn("src", "db.example.com", 5432, "db", "u")}
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	mp.RegisterFlags(flags)
	require.NoError(t, flags.Parse([]string{
		"--database=db", "--cell=zone1", "--service-id=ext",
		"--table-group=migrateTG", "--shard=0-inf", "--tablegroup-id=5",
	}))
	require.NoError(t, mp.Init(t.Context(), ts))
	// Shut down as SIGTERM does, before the topology closes: an unmanaged pooler is its shard's
	// routing primary once registered, so its fence reader runs until the manager shuts down.
	t.Cleanup(func() {
		mp.GracefulShutdown()
		mp.Shutdown(context.WithoutCancel(t.Context()))
	})

	require.NoError(t, mp.senv.FireRunHooks())
	registered := func() bool {
		poolers, err := ts.GetMultipoolersByCell(t.Context(), "zone1", nil)
		return err == nil && len(poolers) > 0
	}
	require.False(t, registered(), "the pooler registered from a run hook, before the gRPC server serves")

	mp.senv.FireServingHooks()
	require.Eventually(t, registered, 10*time.Second, 20*time.Millisecond, "the pooler did not register from a serving hook")
}
