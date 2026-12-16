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

package grpcmanagerservice

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	clustermetadata "github.com/multigres/multigres/go/pb/clustermetadata"
	multipoolermanagerpb "github.com/multigres/multigres/go/pb/multipoolermanager"
	multipoolermanagerdata "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/manager"
)

// TestManagerServiceOnAnUnmanagedPooler: an unmanaged pooler has no lifecycle RPCs. Its service
// serves only RefreshCatalog, so every other method, any added later included, answers
// Unimplemented, and a managed pooler serves them all.
func TestManagerServiceOnAnUnmanagedPooler(t *testing.T) {
	for name, tc := range map[string]struct {
		mode       clustermetadata.LeadershipMode
		tablegroup string
		registered bool
	}{
		"unmanaged": {clustermetadata.LeadershipMode_LEADERSHIP_MODE_UNMANAGED, "migrateTG", false},
		"managed":   {clustermetadata.LeadershipMode_LEADERSHIP_MODE_CONSENSUS, "default", true},
	} {
		t.Run(name, func(t *testing.T) {
			server := grpc.NewServer()
			registerManagerService(server, manager.NewManagerForTesting(t, tc.mode, tc.tablegroup))

			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			go func() { _ = server.Serve(lis) }()
			t.Cleanup(server.Stop)
			conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })

			client := multipoolermanagerpb.NewMultipoolerManagerClient(conn)
			_, err = client.Status(t.Context(), &multipoolermanagerdata.StatusRequest{})
			if tc.registered {
				// Served: it answers, or fails for its own reasons, but not as an unknown method.
				require.NotEqual(t, codes.Unimplemented, status.Code(err), "a managed pooler serves the call: %v", err)
			} else {
				require.Equal(t, codes.Unimplemented, status.Code(err))
			}
			// Every pooler serves RefreshCatalog.
			_, err = client.RefreshCatalog(t.Context(), &multipoolermanagerdata.RefreshCatalogRequest{})
			require.NotEqual(t, codes.Unimplemented, status.Code(err), "every pooler serves RefreshCatalog: %v", err)
		})
	}
}
