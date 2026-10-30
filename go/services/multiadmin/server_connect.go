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

package multiadmin

import (
	"context"
	"errors"
	"net/http"

	"connectrpc.com/connect"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/multigres/multigres/go/common/servenv"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	multiadminpb "github.com/multigres/multigres/go/pb/multiadmin"
	multiadminconnect "github.com/multigres/multigres/go/pb/multiadmin/multiadminconnect"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

// connectAdapter wraps MultiadminServer to implement the connect-go handler interface.
// Each method unwraps the connect.Request envelope, delegates to MultiadminServer, and wraps the response.
type connectAdapter struct {
	*MultiadminServer
}

// Compile-time check that connectAdapter implements the connect handler interface.
var _ multiadminconnect.MultiadminServiceHandler = (*connectAdapter)(nil)

// newConnectHandler builds the MultiadminService Connect handler used by both the
// Connect/gRPC-Web endpoint and the Vanguard REST transcoder (which wraps this same
// handler, so a bearer-token check added here covers both surfaces).
//
// authPlugin is passed as an accessor rather than a resolved value - see
// GrpcServer.AuthPlugin for why it must be resolved fresh on every request.
func newConnectHandler(srv *MultiadminServer, authPlugin func() servenv.Authenticator) (string, http.Handler) {
	return multiadminconnect.NewMultiadminServiceHandler(
		&connectAdapter{srv},
		connect.WithInterceptors(
			connect.UnaryInterceptorFunc(newJWTConnectInterceptor(authPlugin)),
			connect.UnaryInterceptorFunc(grpcCodeInterceptor),
		),
	)
}

// newJWTConnectInterceptor wraps servenv.AuthenticateBearer for the Connect
// protocol. The accessor supplied by Multiadmin returns nil while
// --enable-auth is disabled, so native gRPC authentication cannot
// accidentally alter this HTTP/Connect surface. Once enabled, missing or
// invalid bearer tokens fail closed.
func newJWTConnectInterceptor(authPlugin func() servenv.Authenticator) func(connect.UnaryFunc) connect.UnaryFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			if ok, err := servenv.AuthenticateBearer(authPlugin, req.Header().Get("Authorization")); !ok {
				return nil, connect.NewError(connect.CodeUnauthenticated, err)
			}
			return next(ctx, req)
		}
	}
}

// grpcCodeInterceptor translates gRPC status errors returned by MultiadminServer
// into connect errors so the canonical code (NotFound, InvalidArgument, ...) is
// preserved over the wire. Without this, connect-go does not recognize gRPC
// status errors and flattens them to CodeUnknown (HTTP 500), masking the real
// failure for both Connect and REST (Vanguard) clients.
func grpcCodeInterceptor(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		resp, err := next(ctx, req)
		if err == nil {
			return resp, nil
		}
		if st, ok := status.FromError(err); ok && st.Code() != codes.OK {
			return resp, connect.NewError(connect.Code(st.Code()), errors.New(st.Message()))
		}
		return resp, err
	}
}

func (a *connectAdapter) GetCell(ctx context.Context, req *connect.Request[multiadminpb.GetCellRequest]) (*connect.Response[multiadminpb.GetCellResponse], error) {
	resp, err := a.MultiadminServer.GetCell(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) GetDatabase(ctx context.Context, req *connect.Request[multiadminpb.GetDatabaseRequest]) (*connect.Response[multiadminpb.GetDatabaseResponse], error) {
	resp, err := a.MultiadminServer.GetDatabase(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) GetCellNames(ctx context.Context, req *connect.Request[multiadminpb.GetCellNamesRequest]) (*connect.Response[multiadminpb.GetCellNamesResponse], error) {
	resp, err := a.MultiadminServer.GetCellNames(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) ListDesiredTableGroups(ctx context.Context, req *connect.Request[multiadminpb.ListDesiredTableGroupsRequest]) (*connect.Response[multiadminpb.ListDesiredTableGroupsResponse], error) {
	resp, err := a.MultiadminServer.ListDesiredTableGroups(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) GetDatabaseNames(ctx context.Context, req *connect.Request[multiadminpb.GetDatabaseNamesRequest]) (*connect.Response[multiadminpb.GetDatabaseNamesResponse], error) {
	resp, err := a.MultiadminServer.GetDatabaseNames(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) GetGateways(ctx context.Context, req *connect.Request[multiadminpb.GetGatewaysRequest]) (*connect.Response[multiadminpb.GetGatewaysResponse], error) {
	resp, err := a.MultiadminServer.GetGateways(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) GetPoolers(ctx context.Context, req *connect.Request[multiadminpb.GetPoolersRequest]) (*connect.Response[multiadminpb.GetPoolersResponse], error) {
	resp, err := a.MultiadminServer.GetPoolers(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) GetOrchs(ctx context.Context, req *connect.Request[multiadminpb.GetOrchsRequest]) (*connect.Response[multiadminpb.GetOrchsResponse], error) {
	resp, err := a.MultiadminServer.GetOrchs(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) Backup(ctx context.Context, req *connect.Request[multiadminpb.BackupRequest]) (*connect.Response[multiadminpb.BackupResponse], error) {
	resp, err := a.MultiadminServer.Backup(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) GetBackupJobStatus(ctx context.Context, req *connect.Request[multiadminpb.GetBackupJobStatusRequest]) (*connect.Response[multiadminpb.GetBackupJobStatusResponse], error) {
	resp, err := a.MultiadminServer.GetBackupJobStatus(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) GetBackups(ctx context.Context, req *connect.Request[multiadminpb.GetBackupsRequest]) (*connect.Response[multiadminpb.GetBackupsResponse], error) {
	resp, err := a.MultiadminServer.GetBackups(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) ExpireBackups(ctx context.Context, req *connect.Request[multiadminpb.ExpireBackupsRequest]) (*connect.Response[multiadminpb.ExpireBackupsResponse], error) {
	resp, err := a.MultiadminServer.ExpireBackups(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) VerifyBackups(ctx context.Context, req *connect.Request[multiadminpb.VerifyBackupsRequest]) (*connect.Response[multiadminpb.VerifyBackupsResponse], error) {
	resp, err := a.MultiadminServer.VerifyBackups(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) GetPoolerStatus(ctx context.Context, req *connect.Request[multiadminpb.GetPoolerStatusRequest]) (*connect.Response[multiadminpb.GetPoolerStatusResponse], error) {
	resp, err := a.MultiadminServer.GetPoolerStatus(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) SetPostgresRestartsEnabled(ctx context.Context, req *connect.Request[multiadminpb.SetPostgresRestartsEnabledRequest]) (*connect.Response[multiadminpb.SetPostgresRestartsEnabledResponse], error) {
	resp, err := a.MultiadminServer.SetPostgresRestartsEnabled(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) GetGatewayQueries(ctx context.Context, req *connect.Request[multiadminpb.GetGatewayQueriesRequest]) (*connect.Response[multiadminpb.GetGatewayQueriesResponse], error) {
	resp, err := a.MultiadminServer.GetGatewayQueries(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) GetGatewayConsolidator(ctx context.Context, req *connect.Request[multiadminpb.GetGatewayConsolidatorRequest]) (*connect.Response[multiadminpb.GetGatewayConsolidatorResponse], error) {
	resp, err := a.MultiadminServer.GetGatewayConsolidator(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) ApplyCertifiedRuleChange(ctx context.Context, req *connect.Request[multiadminpb.ApplyCertifiedRuleChangeRequest]) (*connect.Response[multiadminpb.ApplyCertifiedRuleChangeResponse], error) {
	resp, err := a.MultiadminServer.ApplyCertifiedRuleChange(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (a *connectAdapter) SwitchPrimary(ctx context.Context, req *connect.Request[multiadminpb.SwitchPrimaryRequest]) (*connect.Response[multiadminpb.SwitchPrimaryResponse], error) {
	resp, err := a.MultiadminServer.SwitchPrimary(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// CreateMigration forwards to the Multigres Migrator service.
func (a *connectAdapter) CreateMigration(ctx context.Context, req *connect.Request[migratorpb.CreateMigrationRequest]) (*connect.Response[migratorpb.CreateMigrationResponse], error) {
	resp, err := a.MultiadminServer.CreateMigration(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// SetMigrationDirection forwards to the Multigres Migrator service.
func (a *connectAdapter) SetMigrationDirection(ctx context.Context, req *connect.Request[migratorpb.SetMigrationDirectionRequest]) (*connect.Response[migratorpb.SetMigrationDirectionResponse], error) {
	resp, err := a.MultiadminServer.SetMigrationDirection(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// GetMigration forwards to the Multigres Migrator service.
func (a *connectAdapter) GetMigration(ctx context.Context, req *connect.Request[migratorpb.GetMigrationRequest]) (*connect.Response[migratorpb.GetMigrationResponse], error) {
	resp, err := a.MultiadminServer.GetMigration(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// GetMigrationJournal forwards to the Multigres Migrator service.
func (a *connectAdapter) GetMigrationJournal(ctx context.Context, req *connect.Request[migratorpb.GetMigrationJournalRequest]) (*connect.Response[migratorpb.GetMigrationJournalResponse], error) {
	resp, err := a.MultiadminServer.GetMigrationJournal(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// ListMigrations forwards to the Multigres Migrator service.
func (a *connectAdapter) ListMigrations(ctx context.Context, req *connect.Request[migratorpb.ListMigrationsRequest]) (*connect.Response[migratorpb.ListMigrationsResponse], error) {
	resp, err := a.MultiadminServer.ListMigrations(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// DropMigration forwards to the Multigres Migrator service.
func (a *connectAdapter) DropMigration(ctx context.Context, req *connect.Request[migratorpb.DropMigrationRequest]) (*connect.Response[migratorpb.DropMigrationResponse], error) {
	resp, err := a.MultiadminServer.DropMigration(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// ReseedReverseLink forwards to the Multigres Migrator service.
func (a *connectAdapter) ReseedReverseLink(ctx context.Context, req *connect.Request[migratorpb.ReseedReverseLinkRequest]) (*connect.Response[migratorpb.ReseedReverseLinkResponse], error) {
	resp, err := a.MultiadminServer.ReseedReverseLink(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// CreateConnection forwards to the Multigres Migrator service.
func (a *connectAdapter) CreateConnection(ctx context.Context, req *connect.Request[migratorpb.CreateConnectionRequest]) (*connect.Response[migratorpb.CreateConnectionResponse], error) {
	resp, err := a.MultiadminServer.CreateConnection(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// GetConnection forwards to the Multigres Migrator service.
func (a *connectAdapter) GetConnection(ctx context.Context, req *connect.Request[migratorpb.GetConnectionRequest]) (*connect.Response[migratorpb.GetConnectionResponse], error) {
	resp, err := a.MultiadminServer.GetConnection(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// ListConnections forwards to the Multigres Migrator service.
func (a *connectAdapter) ListConnections(ctx context.Context, req *connect.Request[migratorpb.ListConnectionsRequest]) (*connect.Response[migratorpb.ListConnectionsResponse], error) {
	resp, err := a.MultiadminServer.ListConnections(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// DropConnection forwards to the Multigres Migrator service.
func (a *connectAdapter) DropConnection(ctx context.Context, req *connect.Request[migratorpb.DropConnectionRequest]) (*connect.Response[migratorpb.DropConnectionResponse], error) {
	resp, err := a.MultiadminServer.DropConnection(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// GetRoutingRules reads the routing rules from the database's catalog primary.
func (a *connectAdapter) GetRoutingRules(ctx context.Context, req *connect.Request[multiadminpb.GetRoutingRulesRequest]) (*connect.Response[multiadminpb.GetRoutingRulesResponse], error) {
	resp, err := a.MultiadminServer.GetRoutingRules(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// SetRoutingRules forwards to the database's catalog primary.
func (a *connectAdapter) SetRoutingRules(ctx context.Context, req *connect.Request[multipoolermanagerdatapb.SetRoutingRulesRequest]) (*connect.Response[multipoolermanagerdatapb.SetRoutingRulesResponse], error) {
	resp, err := a.MultiadminServer.SetRoutingRules(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// DeleteRoutingRules forwards to the database's catalog primary.
func (a *connectAdapter) DeleteRoutingRules(ctx context.Context, req *connect.Request[multipoolermanagerdatapb.DeleteRoutingRulesRequest]) (*connect.Response[multipoolermanagerdatapb.DeleteRoutingRulesResponse], error) {
	resp, err := a.MultiadminServer.DeleteRoutingRules(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// FenceScopes forwards to the database's catalog primary.
func (a *connectAdapter) FenceScopes(ctx context.Context, req *connect.Request[multipoolermanagerdatapb.FenceScopesRequest]) (*connect.Response[multipoolermanagerdatapb.FenceScopesResponse], error) {
	resp, err := a.MultiadminServer.FenceScopes(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// UnfenceScopes forwards to the database's catalog primary.
func (a *connectAdapter) UnfenceScopes(ctx context.Context, req *connect.Request[multipoolermanagerdatapb.UnfenceScopesRequest]) (*connect.Response[multipoolermanagerdatapb.UnfenceScopesResponse], error) {
	resp, err := a.MultiadminServer.UnfenceScopes(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// EnsureImportTarget forwards to the database's catalog primary.
func (a *connectAdapter) EnsureImportTarget(ctx context.Context, req *connect.Request[multipoolermanagerdatapb.EnsureImportTargetRequest]) (*connect.Response[multipoolermanagerdatapb.EnsureImportTargetResponse], error) {
	resp, err := a.MultiadminServer.EnsureImportTarget(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}
