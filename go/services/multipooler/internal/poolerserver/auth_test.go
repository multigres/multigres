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

package poolerserver

import (
	"context"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/fakepgserver"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/services/multipooler/internal/connpoolmanager"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/admin"
	"github.com/multigres/multigres/go/services/multipooler/internal/pools/connpool"
)

type recordingCredentialQueryRecorder struct {
	errorTypes []string
}

func (r *recordingCredentialQueryRecorder) RecordCredentialQuery(_ context.Context, _ time.Duration, errorType string) {
	r.errorTypes = append(r.errorTypes, errorType)
}

type authTestPoolManager struct {
	connpoolmanager.PoolManager
	adminPool *admin.Pool
	recorder  connpoolmanager.CredentialQueryRecorder
}

func (m *authTestPoolManager) GetAdminConn(ctx context.Context) (admin.PooledConn, error) {
	return m.adminPool.Get(ctx)
}

func (m *authTestPoolManager) CredentialQueryRecorder() connpoolmanager.CredentialQueryRecorder {
	return m.recorder
}

func newAuthTestServerWithConfig(t *testing.T, clientCfg *client.Config) (*QueryPoolerServer, *admin.Pool, *recordingCredentialQueryRecorder) {
	t.Helper()

	adminPool := admin.NewPool(t.Context(), &admin.PoolConfig{
		ClientConfig: clientCfg,
		ConnPoolConfig: &connpool.Config{
			Capacity:     2,
			MaxIdleCount: 2,
		},
	})
	adminPool.Open()
	t.Cleanup(adminPool.Close)

	recorder := &recordingCredentialQueryRecorder{}
	s := newStartRequestTestServer()
	s.servingStatus = clustermetadatapb.PoolerServingStatus_SERVING
	s.poolManager = &authTestPoolManager{
		adminPool: adminPool,
		recorder:  recorder,
	}
	return s, adminPool, recorder
}

func newAuthTestServer(t *testing.T, server *fakepgserver.Server) (*QueryPoolerServer, *admin.Pool, *recordingCredentialQueryRecorder) {
	t.Helper()
	return newAuthTestServerWithConfig(t, server.ClientConfig())
}

// startDropOnQueryProxy starts a TCP proxy in front of backendAddr that
// forwards the PostgreSQL startup handshake normally, then abruptly closes the
// client socket as soon as a Simple Query ('Q') message is sent, simulating a
// primary Postgres SIGKILL crash mid-query (EOF on the admin socket).
func startDropOnQueryProxy(t *testing.T, backendAddr string) (string, int) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			clientConn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				backendConn, err := net.Dial("tcp", backendAddr)
				if err != nil {
					return
				}
				defer backendConn.Close()

				// Forward backend -> client until either side closes.
				go func() {
					_, _ = io.Copy(c, backendConn)
					_ = c.Close()
				}()

				// Forward client -> backend until a Simple Query ('Q') byte
				// arrives, then abruptly close the client socket (EOF).
				buf := make([]byte, 4096)
				for {
					n, err := c.Read(buf)
					if err != nil {
						return
					}
					if n > 0 && buf[0] == 'Q' {
						return
					}
					if _, err := backendConn.Write(buf[:n]); err != nil {
						return
					}
				}
			}(clientConn)
		}
	}()

	host, portStr, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)
	port, err := strconv.Atoi(portStr)
	require.NoError(t, err)
	return host, port
}

const pgAuthIDQueryPattern = `SELECT rolpassword, rolcanlogin, .* FROM pg_catalog\.pg_authid WHERE rolname = .* LIMIT 1`

var pgAuthIDCols = []string{"rolpassword", "rolcanlogin", "password_valid", "rolreplication", "can_create_migration"}

func TestGetAuthCredentials_TransportErrorsReturnUnavailable(t *testing.T) {
	t.Run("server crashes while admin conn is pooled (reconnect/dial failure)", func(t *testing.T) {
		server := fakepgserver.New(t)
		server.SetIdleSessionTimeout(10 * time.Millisecond)

		s, adminPool, recorder := newAuthTestServer(t, server)

		// Warm an idle admin connection, let the server close it while idle,
		// and close the listener so Reconnect fails with connection refused.
		warmed, err := adminPool.Get(t.Context())
		require.NoError(t, err)
		warmed.Recycle()
		time.Sleep(30 * time.Millisecond)
		server.CloseListener()

		_, err = s.GetAuthCredentials(t.Context(), &multipoolerpb.GetAuthCredentialsRequest{
			Username: "postgres",
			Database: "postgres",
		})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		assert.Equal(t, []string{connpoolmanager.CredentialQueryErrorDB}, recorder.errorTypes)
	})

	t.Run("server closes connection mid-query (EOF)", func(t *testing.T) {
		server := fakepgserver.New(t)
		t.Cleanup(server.Close)

		proxyHost, proxyPort := startDropOnQueryProxy(t, server.Address())
		clientCfg := server.ClientConfig()
		clientCfg.Host = proxyHost
		clientCfg.Port = proxyPort

		s, adminPool, recorder := newAuthTestServerWithConfig(t, clientCfg)

		// Warm the admin connection through the proxy so GetAdminConn succeeds
		// and the EOF occurs inside GetRolAuthInfo during the pg_authid query.
		warmed, err := adminPool.Get(t.Context())
		require.NoError(t, err)
		warmed.Recycle()

		_, err = s.GetAuthCredentials(t.Context(), &multipoolerpb.GetAuthCredentialsRequest{
			Username: "postgres",
			Database: "postgres",
		})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		assert.Equal(t, []string{connpoolmanager.CredentialQueryErrorDB}, recorder.errorTypes)
	})

	t.Run("postgres crash_shutdown diagnostic (57P02)", func(t *testing.T) {
		server := fakepgserver.New(t)
		t.Cleanup(server.Close)
		s, _, recorder := newAuthTestServer(t, server)

		server.AddRejectedQuery(
			"SELECT rolpassword, rolcanlogin, (rolvaliduntil IS NULL OR rolvaliduntil > now()) AS password_valid, rolreplication, rolsuper OR (has_database_privilege(rolname, current_database(), 'CREATE') AND pg_has_role(rolname, 'pg_create_subscription', 'USAGE')) AS can_create_migration FROM pg_catalog.pg_authid WHERE rolname = 'postgres' LIMIT 1",
			&mterrors.PgDiagnostic{
				MessageType: 'E',
				Severity:    "FATAL",
				Code:        "57P02",
				Message:     "terminating connection because of crash of another server process",
			},
		)

		_, err := s.GetAuthCredentials(t.Context(), &multipoolerpb.GetAuthCredentialsRequest{
			Username: "postgres",
			Database: "postgres",
		})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_UNAVAILABLE, mterrors.Code(err))
		assert.Equal(t, []string{connpoolmanager.CredentialQueryErrorDB}, recorder.errorTypes)
	})
}

func TestGetAuthCredentials_DBErrorsReturnInternal(t *testing.T) {
	t.Run("SQL PgDiagnostic error returns INTERNAL", func(t *testing.T) {
		server := fakepgserver.New(t)
		t.Cleanup(server.Close)
		s, _, recorder := newAuthTestServer(t, server)

		server.AddRejectedQuery(
			"SELECT rolpassword, rolcanlogin, (rolvaliduntil IS NULL OR rolvaliduntil > now()) AS password_valid, rolreplication, rolsuper OR (has_database_privilege(rolname, current_database(), 'CREATE') AND pg_has_role(rolname, 'pg_create_subscription', 'USAGE')) AS can_create_migration FROM pg_catalog.pg_authid WHERE rolname = 'postgres' LIMIT 1",
			&mterrors.PgDiagnostic{
				MessageType: 'E',
				Severity:    "ERROR",
				Code:        "42501",
				Message:     "permission denied for table pg_authid",
			},
		)

		_, err := s.GetAuthCredentials(t.Context(), &multipoolerpb.GetAuthCredentialsRequest{
			Username: "postgres",
			Database: "postgres",
		})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_INTERNAL, mterrors.Code(err))
		assert.Equal(t, []string{connpoolmanager.CredentialQueryErrorDB}, recorder.errorTypes)
	})

	t.Run("unexpected result shape returns INTERNAL", func(t *testing.T) {
		server := fakepgserver.New(t)
		t.Cleanup(server.Close)
		s, _, recorder := newAuthTestServer(t, server)

		server.AddQueryPattern(
			pgAuthIDQueryPattern,
			fakepgserver.MakeResult([]string{"rolpassword"}, [][]any{{"hash"}}),
		)

		_, err := s.GetAuthCredentials(t.Context(), &multipoolerpb.GetAuthCredentialsRequest{
			Username: "postgres",
			Database: "postgres",
		})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_INTERNAL, mterrors.Code(err))
		assert.Equal(t, []string{connpoolmanager.CredentialQueryErrorDB}, recorder.errorTypes)
	})
}

func TestGetAuthCredentials_SentinelsAndSuccess(t *testing.T) {
	t.Run("user not found returns NOT_FOUND", func(t *testing.T) {
		server := fakepgserver.New(t)
		t.Cleanup(server.Close)
		s, _, recorder := newAuthTestServer(t, server)

		server.AddQueryPattern(pgAuthIDQueryPattern, fakepgserver.MakeResult(pgAuthIDCols, nil))

		_, err := s.GetAuthCredentials(t.Context(), &multipoolerpb.GetAuthCredentialsRequest{
			Username: "missing",
			Database: "postgres",
		})
		require.Error(t, err)
		assert.Equal(t, mtrpcpb.Code_NOT_FOUND, mterrors.Code(err))
		assert.Equal(t, []string{connpoolmanager.CredentialQueryErrorUserNotFound}, recorder.errorTypes)
	})

	t.Run("login disabled returns 28000 PgDiagnostic", func(t *testing.T) {
		server := fakepgserver.New(t)
		t.Cleanup(server.Close)
		s, _, recorder := newAuthTestServer(t, server)

		server.AddQueryPattern(
			pgAuthIDQueryPattern,
			fakepgserver.MakeResult(pgAuthIDCols, [][]any{{"SCRAM-SHA-256$4096:s$h", "f", "t", "f", "f"}}),
		)

		_, err := s.GetAuthCredentials(t.Context(), &multipoolerpb.GetAuthCredentialsRequest{
			Username: "nologin",
			Database: "postgres",
		})
		require.Error(t, err)
		var diag *mterrors.PgDiagnostic
		require.ErrorAs(t, err, &diag)
		assert.Equal(t, mterrors.PgSSInvalidAuthSpec, diag.Code)
		assert.Equal(t, []string{connpoolmanager.CredentialQueryErrorLoginDisabled}, recorder.errorTypes)
	})

	t.Run("password expired returns 28P01 PgDiagnostic", func(t *testing.T) {
		server := fakepgserver.New(t)
		t.Cleanup(server.Close)
		s, _, recorder := newAuthTestServer(t, server)

		server.AddQueryPattern(
			pgAuthIDQueryPattern,
			fakepgserver.MakeResult(pgAuthIDCols, [][]any{{"SCRAM-SHA-256$4096:s$h", "t", "f", "f", "f"}}),
		)

		_, err := s.GetAuthCredentials(t.Context(), &multipoolerpb.GetAuthCredentialsRequest{
			Username: "expired",
			Database: "postgres",
		})
		require.Error(t, err)
		var diag *mterrors.PgDiagnostic
		require.ErrorAs(t, err, &diag)
		assert.Equal(t, mterrors.PgSSAuthFailed, diag.Code)
		assert.Equal(t, []string{connpoolmanager.CredentialQueryErrorPasswordExpired}, recorder.errorTypes)
	})

	t.Run("valid role returns credentials", func(t *testing.T) {
		server := fakepgserver.New(t)
		t.Cleanup(server.Close)
		s, _, recorder := newAuthTestServer(t, server)

		server.AddQueryPattern(
			pgAuthIDQueryPattern,
			fakepgserver.MakeResult(pgAuthIDCols, [][]any{{"SCRAM-SHA-256$4096:s$h", "t", "t", "t", "t"}}),
		)

		resp, err := s.GetAuthCredentials(t.Context(), &multipoolerpb.GetAuthCredentialsRequest{
			Username: "alice",
			Database: "postgres",
		})
		require.NoError(t, err)
		assert.Equal(t, "SCRAM-SHA-256$4096:s$h", resp.ScramHash)
		assert.True(t, resp.IsReplicationRole)
		assert.True(t, resp.CanCreateMigration)
		assert.Equal(t, []string{""}, recorder.errorTypes)
	})
}
