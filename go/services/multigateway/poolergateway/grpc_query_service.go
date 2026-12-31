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

package poolergateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"

	"github.com/multigres/multigres/go/common/callerid"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/protoutil"
	"github.com/multigres/multigres/go/common/queryrpc"
	"github.com/multigres/multigres/go/common/queryservice"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/common/topoclient"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/pb/multipoolerservice"
	querypb "github.com/multigres/multigres/go/pb/query"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// grpcQueryService implements queryservice.QueryService using gRPC to communicate with a multipooler instance.
// This is a private implementation used internally by PoolerGateway.
type grpcQueryService struct {
	executeStreams *streamPool
	// conn is the gRPC connection to the multipooler
	conn *grpc.ClientConn

	// client is the generated gRPC client
	client multipoolerservice.MultipoolerServiceClient

	// logger for debugging
	logger *slog.Logger

	// poolerID for logging
	poolerID topoclient.ComponentID

	// copyStreamsMu protects copyStreams map
	copyStreamsMu sync.Mutex

	// copyStreams maps reserved connection IDs to active bidirectional streams for COPY operations
	copyStreams map[uint64]multipoolerservice.MultipoolerService_CopyBidiExecuteClient
}

// newGRPCQueryService creates a new Pooler that uses gRPC to communicate
// with a multipooler instance. Reusable streams are always enabled; the stream
// pool selects dedicated RPCs only when per-call semantics require it.
func newGRPCQueryService(
	conn *grpc.ClientConn,
	poolerID topoclient.ComponentID,
	logger *slog.Logger,
) queryservice.Pooler {
	client := multipoolerservice.NewMultipoolerServiceClient(conn)
	return &grpcQueryService{
		executeStreams: newStreamPool(client, conn),
		conn:           conn,
		client:         client,
		logger:         logger,
		poolerID:       poolerID,
		copyStreams:    make(map[uint64]multipoolerservice.MultipoolerService_CopyBidiExecuteClient),
	}
}

// markStreamStartFailure converts a failure from a generated streaming-client
// constructor into the typed pre-execution signal consumed by failover
// buffering. A non-EOF UNAVAILABLE there is provably a NewStream/pick failure
// (e.g. dialing a dead pooler): the request message never left the gateway, so
// no query can have executed and buffering a retry is safe. The two ways a
// constructor error could follow request delivery cannot reach this marking:
// gRPC-Go's ClientStream.CloseSend always returns nil, and SendMsg on a broken
// stream returns io.EOF (which FromGRPC passes through untranslated, never as
// UNAVAILABLE). Mid-stream transport loss surfaces at stream.Recv instead and
// is deliberately left unmarked — retrying it could double-apply a write.
func markStreamStartFailure(err error) error {
	err = mterrors.FromGRPC(err)
	if mterrors.Code(err) == mtrpcpb.Code_UNAVAILABLE {
		return mterrors.MarkPreExecutionUnavailable(err)
	}
	return err
}

// StreamExecute executes a query and streams results back via callback.
// Returns ReservedState with the authoritative reservation state from the multipooler.
func (g *grpcQueryService) StreamExecute(
	ctx context.Context,
	target *querypb.Target,
	sql string,
	options *querypb.ExecuteOptions,
	reservationOptions *querypb.ReservationOptions,
	callback func(context.Context, *sqltypes.Result) error,
) (resultState *querypb.ReservedState, resultErr error) {
	g.logger.DebugContext(ctx, "streaming query execution",
		"pooler_id", g.poolerID,
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"query", sql)

	// Create the request
	req := &multipoolerservice.StreamExecuteRequest{
		Query:              sql,
		Target:             target,
		Options:            options,
		ReservationOptions: reservationOptions,
		CallerId:           callerid.FromContext(ctx),
	}

	var stream interface {
		Recv() (*multipoolerservice.StreamExecuteResponse, error)
	}
	reused, used, err := g.executeStreams.Open(ctx, req)
	if err != nil {
		if !used {
			return nil, mterrors.Wrapf(markStreamStartFailure(err), "failed to start execute stream")
		}
		return nil, mterrors.FromGRPC(err)
	}
	if used {
		defer func() { resultErr = reused.finishQuery(resultErr) }()
		stream = reused
	} else {
		dedicated, err := g.client.StreamExecute(ctx, req)
		if err != nil {
			return nil, mterrors.Wrapf(markStreamStartFailure(err), "failed to start stream execute")
		}
		defer func() {
			if resultErr != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
				resultErr = mterrors.FromGRPC(completionUnconfirmed())
			}
		}()
		stream = dedicated
	}

	var reservedState *querypb.ReservedState

	// Stream results back via callback
	for {
		response, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			// Stream completed successfully
			g.logger.DebugContext(ctx, "stream completed", "pooler_id", g.poolerID)
			return reservedState, nil
		}
		if err != nil {
			if !used {
				err = dedicatedTimeoutError(ctx, err)
			}
			return reservedState, mterrors.Wrapf(mterrors.FromGRPC(err), "stream receive error")
		}

		// Extract reserved state if present
		if response.GetReservedState().GetReservedConnectionId() != 0 {
			reservedState = response.GetReservedState()
		}

		// Keep reading reservation updates and completion after the timeout,
		// but do not pass late rows to a callback using an expired context.
		if used && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			continue
		}
		// Handle the union type payload (if present)
		if response.Result == nil {
			continue
		}

		switch p := response.Result.GetPayload().(type) {
		case *querypb.QueryResultPayload_Result:
			// Row data - convert and send to callback
			result := sqltypes.ResultFromProto(p.Result)
			if err := callback(ctx, result); err != nil {
				if used && errors.Is(ctx.Err(), context.DeadlineExceeded) {
					continue
				}
				g.logger.DebugContext(ctx, "callback returned error, stopping stream",
					"pooler_id", g.poolerID,
					"error", err)
				return reservedState, err
			}
		case *querypb.QueryResultPayload_Diagnostic:
			// Diagnostic (notice or error) - convert to Result with notice for backwards compat
			diag := mterrors.PgDiagnosticFromProto(p.Diagnostic)
			noticeResult := &sqltypes.Result{
				Notices: []*mterrors.PgDiagnostic{diag},
			}
			if err := callback(ctx, noticeResult); err != nil {
				if used && errors.Is(ctx.Err(), context.DeadlineExceeded) {
					continue
				}
				g.logger.DebugContext(ctx, "callback returned error on notice, stopping stream",
					"pooler_id", g.poolerID,
					"error", err)
				return reservedState, err
			}
		default:
			g.logger.WarnContext(ctx, "received response with unknown payload type", "pooler_id", g.poolerID)
		}
	}
}

// ExecuteQuery implements queryservice.QueryService.
// This should be used sparingly only when we know the result set is small,
// otherwise StreamExecute should be used.
func (g *grpcQueryService) ExecuteQuery(ctx context.Context, target *querypb.Target, sql string, options *querypb.ExecuteOptions) (*sqltypes.Result, *querypb.ReservedState, error) {
	g.logger.DebugContext(ctx, "executing query",
		"pooler_id", g.poolerID,
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"query", sql)

	// Create the request
	req := &multipoolerservice.ExecuteQueryRequest{
		Query:    sql,
		Target:   target,
		Options:  options,
		CallerId: callerid.FromContext(ctx),
	}

	// Call the gRPC ExecuteQuery. FromGRPC restores any *PgDiagnostic attached
	// by the multipooler so the client sees the underlying PostgreSQL error.
	//
	// Unlike the streaming methods, an UNAVAILABLE here is deliberately NOT
	// marked pre-execution (see markStreamStartFailure): a unary RPC gives no
	// way to tell a pick/dial failure from a connection lost after the request
	// was delivered and possibly executed, so marking it could double-apply a
	// write on retry.
	res, err := callUnary(ctx, g, req, g.client.ExecuteQuery)
	if err != nil {
		return nil, nil, mterrors.Wrapf(mterrors.FromGRPC(err), "execute query")
	}

	// Convert proto result to sqltypes (preserves NULL vs empty string)
	return sqltypes.ResultFromProto(res.GetResult()), res.GetReservedState(), nil
}

// PortalStreamExecute executes a portal (bound prepared statement) and streams results back via callback.
// Returns ReservedState containing information about the reserved connection used for this execution.
func (g *grpcQueryService) PortalStreamExecute(
	ctx context.Context,
	target *querypb.Target,
	preparedStatement *querypb.PreparedStatement,
	portal *querypb.Portal,
	options *querypb.ExecuteOptions,
	portalOptions *multipoolerservice.PortalExecuteOptions,
	reservationOptions *querypb.ReservationOptions,
	callback func(context.Context, *sqltypes.Result) error,
) (resultState *querypb.ReservedState, resultErr error) {
	g.logger.DebugContext(ctx, "portal stream execute",
		"pooler_id", g.poolerID,
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"portal", portal.Name)

	// Create the request
	req := &multipoolerservice.PortalStreamExecuteRequest{
		Target:             target,
		PreparedStatement:  preparedStatement,
		Portal:             portal,
		Options:            options,
		PortalOptions:      portalOptions,
		ReservationOptions: reservationOptions,
		CallerId:           callerid.FromContext(ctx),
	}

	var stream interface {
		Recv() (*multipoolerservice.PortalStreamExecuteResponse, error)
	}
	reused, used, err := g.executeStreams.open(ctx, queryrpc.Request(req))
	if err != nil {
		if !used {
			return nil, mterrors.Wrapf(markStreamStartFailure(err), "failed to start portal execute stream")
		}
		return nil, mterrors.FromGRPC(err)
	}
	if used {
		defer func() { resultErr = reused.finishQuery(resultErr) }()
		stream = executionStream[*multipoolerservice.PortalStreamExecuteResponse]{reused}
	} else {
		dedicated, err := g.client.PortalStreamExecute(ctx, req)
		if err != nil {
			return nil, mterrors.Wrapf(markStreamStartFailure(err), "failed to start portal stream execute")
		}
		defer func() {
			if resultErr != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
				resultErr = mterrors.FromGRPC(completionUnconfirmed())
			}
		}()
		stream = dedicated
	}

	var reservedState *querypb.ReservedState

	// Stream results back via callback
	for {
		response, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			// Stream completed successfully
			g.logger.DebugContext(ctx, "portal stream completed", "pooler_id", g.poolerID)
			return reservedState, nil
		}
		if err != nil {
			if !used {
				err = dedicatedTimeoutError(ctx, err)
			}
			return reservedState, mterrors.Wrapf(mterrors.FromGRPC(err), "portal stream receive error")
		}

		// Extract reserved state if present
		if response.GetReservedState().GetReservedConnectionId() != 0 {
			reservedState = response.GetReservedState()
			g.logger.DebugContext(ctx, "received reserved connection",
				"reserved_connection_id", response.GetReservedState().GetReservedConnectionId(),
				"pooler_id", response.GetReservedState().GetPoolerId().String())
		}

		// Keep reading reservation updates and completion after the timeout,
		// but do not pass late rows to a callback using an expired context.
		if used && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			continue
		}
		// Handle the union type payload (if present)
		if response.Result != nil {
			switch p := response.Result.GetPayload().(type) {
			case *querypb.QueryResultPayload_Result:
				// Row data - convert and send to callback
				result := sqltypes.ResultFromProto(p.Result)
				if err := callback(ctx, result); err != nil {
					if used && errors.Is(ctx.Err(), context.DeadlineExceeded) {
						continue
					}
					g.logger.DebugContext(ctx, "callback returned error, stopping stream",
						"pooler_id", g.poolerID,
						"error", err)
					return reservedState, err
				}
			case *querypb.QueryResultPayload_Diagnostic:
				// Diagnostic (notice or error) - convert to Result with notice for backwards compat
				diag := mterrors.PgDiagnosticFromProto(p.Diagnostic)
				noticeResult := &sqltypes.Result{
					Notices: []*mterrors.PgDiagnostic{diag},
				}
				if err := callback(ctx, noticeResult); err != nil {
					if used && errors.Is(ctx.Err(), context.DeadlineExceeded) {
						continue
					}
					g.logger.DebugContext(ctx, "callback returned error on notice, stopping stream",
						"pooler_id", g.poolerID,
						"error", err)
					return reservedState, err
				}
			default:
				g.logger.WarnContext(ctx, "received response with unknown payload type", "pooler_id", g.poolerID)
			}
		}
	}
}

// Describe returns metadata about a prepared statement or portal.
func (g *grpcQueryService) Describe(
	ctx context.Context,
	target *querypb.Target,
	preparedStatement *querypb.PreparedStatement,
	portal *querypb.Portal,
	options *querypb.ExecuteOptions,
) (*querypb.StatementDescription, error) {
	g.logger.DebugContext(ctx, "describing statement/portal",
		"pooler_id", g.poolerID,
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String())

	// Create the request
	req := &multipoolerservice.DescribeRequest{
		Target:            target,
		PreparedStatement: preparedStatement,
		Portal:            portal,
		Options:           options,
		CallerId:          callerid.FromContext(ctx),
	}

	// Call the gRPC Describe
	response, err := callUnary(ctx, g, req, g.client.Describe)
	if err != nil {
		return nil, mterrors.Wrapf(mterrors.FromGRPC(err), "describe failed")
	}

	g.logger.DebugContext(ctx, "describe completed successfully", "pooler_id", g.poolerID)

	// protobuf deserializes an empty `repeated fields` as nil. Restore the
	// non-nil empty slice for a zero-column row-returning statement so the
	// wire layer sends RowDescription(0 fields) instead of NoData. nil +
	// HasFields == zero-column SELECT.
	sqltypes.RestoreStatementDescriptionFields(response.Description)

	return response.Description, nil
}

// Close closes the gRPC connection.
func (g *grpcQueryService) Close() error {
	g.executeStreams.Close()
	g.logger.Debug("closing gRPC query service", "pooler_id", g.poolerID)
	if g.conn != nil {
		return g.conn.Close()
	}
	return nil
}

// CopyReady initiates a COPY FROM STDIN operation and returns format information.
// The stream is stored internally and can be accessed via options.ReservedConnectionId in subsequent calls.
func (g *grpcQueryService) CopyReady(
	ctx context.Context,
	target *querypb.Target,
	copyQuery string,
	options *querypb.ExecuteOptions,
	reservationOptions *querypb.ReservationOptions,
) (resultFormat int16, resultColumns []int16, resultState *querypb.ReservedState, resultErr error) {
	g.logger.DebugContext(ctx, "initiating COPY",
		"pooler_id", g.poolerID,
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"mode", target.GetMode().String(),
		"query", copyQuery)

	// Start the bidirectional stream
	initiateReq := &multipoolerservice.CopyBidiExecuteRequest{
		Phase:              multipoolerservice.CopyBidiExecuteRequest_INITIATE,
		Query:              copyQuery,
		Target:             target,
		Options:            options,
		ReservationOptions: reservationOptions,
		CallerId:           callerid.FromContext(ctx),
	}

	stream, err := g.openCopy(ctx, initiateReq)
	if err != nil {
		return 0, nil, nil, err
	}
	success := false
	defer func() {
		if !success {
			// A deadline must finish cleanup even if the startup response was invalid.
			resultState, resultErr = completeCopy(ctx, stream, resultState, resultErr)
			_ = stream.CloseSend()
			_, _ = stream.Recv()
		}
	}()

	g.logger.DebugContext(ctx, "sent INITIATE message", "pooler_id", g.poolerID)

	// Receive READY response
	resp, err := stream.Recv()
	if err != nil {
		return 0, nil, nil, mterrors.Wrapf(mterrors.FromGRPC(err), "failed to receive READY response")
	}

	// Check for ERROR response. When the multipooler rejects the COPY at
	// initiation (e.g., PG raised "column does not exist") but the underlying
	// reserved connection is still alive — typically because it was already
	// reserved for an unrelated reason such as a transaction or temp tables —
	// it sends an ERROR phase response carrying the surviving ReservedState.
	// Propagate that state to the caller so the gateway keeps tracking the
	// reserved connection; if no state was attached, the connection is gone
	// and the gateway should clear its tracking.
	if resp.Phase == multipoolerservice.CopyBidiExecuteResponse_ERROR {
		return 0, nil, resp.GetReservedState(), copyErrorFromResp(resp)
	}

	// Validate READY response
	if resp.Phase != multipoolerservice.CopyBidiExecuteResponse_READY {
		return 0, nil, nil, fmt.Errorf("expected READY, got %v", resp.Phase)
	}

	// Convert columnFormats from []int32 to []int16
	columnFormats := make([]int16, len(resp.ColumnFormats))
	for i, f := range resp.ColumnFormats {
		columnFormats[i] = int16(f)
	}

	reservedState := resp.GetReservedState()

	// Store the stream keyed by reserved connection ID
	g.copyStreamsMu.Lock()
	g.copyStreams[resp.GetReservedState().GetReservedConnectionId()] = stream
	success = true // Commit point: stream is now managed by copyStreams
	g.copyStreamsMu.Unlock()

	g.logger.DebugContext(ctx, "received READY response",
		"pooler_id", g.poolerID,
		"reserved_conn_id", resp.GetReservedState().GetReservedConnectionId(),
		"format", resp.Format,
		"num_columns", len(columnFormats))

	return int16(resp.Format), columnFormats, reservedState, nil
}

// CopySendData sends a chunk of data for an active COPY operation.
func (g *grpcQueryService) CopySendData(
	ctx context.Context,
	target *querypb.Target,
	data []byte,
	options *querypb.ExecuteOptions,
) error {
	if options == nil || options.ReservedConnectionId == 0 {
		return errors.New("options.ReservedConnectionId is required for CopySendData")
	}

	// Look up the stream by reserved connection ID
	g.copyStreamsMu.Lock()
	stream, ok := g.copyStreams[options.ReservedConnectionId]
	g.copyStreamsMu.Unlock()

	if !ok {
		return fmt.Errorf("no active COPY stream for reserved connection %d", options.ReservedConnectionId)
	}

	dataReq := &multipoolerservice.CopyBidiExecuteRequest{
		Phase: multipoolerservice.CopyBidiExecuteRequest_DATA,
		Data:  data,
	}

	if err := stream.Send(dataReq); err != nil {
		// Keep the stream for CopyAbort to receive any terminal diagnostic
		// and surviving reservation state after a server-side COPY failure.
		return mterrors.Wrapf(mterrors.FromGRPC(err), "failed to send DATA")
	}

	g.logger.DebugContext(ctx, "sent DATA message",
		"pooler_id", g.poolerID,
		"reserved_conn_id", options.ReservedConnectionId,
		"size", len(data))

	return nil
}

// CopyFinalize completes a COPY operation, sending final data and returning the result.
// Returns ReservedState with the authoritative reservation state from the multipooler.
func (g *grpcQueryService) CopyFinalize(
	ctx context.Context,
	target *querypb.Target,
	finalData []byte,
	options *querypb.ExecuteOptions,
) (resultValue *sqltypes.Result, resultState *querypb.ReservedState, resultErr error) {
	if options == nil || options.ReservedConnectionId == 0 {
		return nil, nil, errors.New("options.ReservedConnectionId is required for CopyFinalize")
	}

	// Look up and remove the stream by reserved connection ID
	g.copyStreamsMu.Lock()
	stream, ok := g.copyStreams[options.ReservedConnectionId]
	if ok {
		delete(g.copyStreams, options.ReservedConnectionId)
	}
	g.copyStreamsMu.Unlock()

	if !ok {
		return nil, nil, fmt.Errorf("no active COPY stream for reserved connection %d", options.ReservedConnectionId)
	}
	defer func() { resultState, resultErr = completeCopy(ctx, stream, resultState, resultErr) }()

	// Send DONE message with final data
	doneReq := &multipoolerservice.CopyBidiExecuteRequest{
		Phase: multipoolerservice.CopyBidiExecuteRequest_DONE,
		Data:  finalData,
	}

	if err := stream.Send(doneReq); err != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil, nil, mterrors.Wrapf(mterrors.FromGRPC(err), "failed to send DONE")
	}

	// Close send direction
	if err := stream.CloseSend(); err != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil, nil, fmt.Errorf("failed to close send: %w", err)
	}

	g.logger.DebugContext(ctx, "sent DONE message",
		"pooler_id", g.poolerID,
		"reserved_conn_id", options.ReservedConnectionId,
		"final_data_size", len(finalData))

	// Receive RESULT response
	resp, err := stream.Recv()
	if err != nil {
		return nil, nil, mterrors.Wrapf(mterrors.FromGRPC(err), "failed to receive RESULT response")
	}

	// Check for ERROR response. The multipooler attaches the surviving
	// ReservedState when CopyFinalize hit a PG error (e.g., constraint
	// violation) but the underlying reserved connection is still alive
	// because of another reason such as a transaction. Forward that state
	// so the gateway keeps tracking the connection instead of clearing it.
	// Notices on the ERROR frame were emitted before the ErrorResponse; return
	// them so ScatterConn can write NoticeResponse frames before the error.
	if resp.Phase == multipoolerservice.CopyBidiExecuteResponse_ERROR {
		var result *sqltypes.Result
		if len(resp.Notices) > 0 {
			result = &sqltypes.Result{}
			for _, pd := range resp.Notices {
				result.Notices = append(result.Notices, mterrors.PgDiagnosticFromProto(pd))
			}
		}
		return result, resp.GetReservedState(), copyErrorFromResp(resp)
	}

	// Validate RESULT response
	if resp.Phase != multipoolerservice.CopyBidiExecuteResponse_RESULT {
		return nil, nil, fmt.Errorf("expected RESULT, got %v", resp.Phase)
	}

	result := sqltypes.ResultFromProto(resp.Result)
	if result == nil {
		result = &sqltypes.Result{}
	}
	// Forward NoticeResponse diagnostics that arrived between CopyDone and
	// CommandComplete (e.g. trigger RAISE NOTICE during COPY FROM STDIN).
	// COPY bidi carries them in resp.Notices alongside a notice-free Result;
	// the gateway batches them onto the final Result so it can re-emit them
	// in order before CommandComplete via the per-result callback chain.
	if len(resp.Notices) > 0 {
		for _, pd := range resp.Notices {
			result.Notices = append(result.Notices, mterrors.PgDiagnosticFromProto(pd))
		}
	}

	// Build reserved state from response
	reservedState := resp.GetReservedState()

	g.logger.DebugContext(ctx, "received RESULT response",
		"pooler_id", g.poolerID,
		"reserved_conn_id", options.ReservedConnectionId)

	return result, reservedState, nil
}

// CopyAbort aborts a COPY operation.
// Returns ReservedState with the authoritative reservation state from the multipooler.
func (g *grpcQueryService) CopyAbort(
	ctx context.Context,
	target *querypb.Target,
	errorMsg string,
	options *querypb.ExecuteOptions,
) (resultState *querypb.ReservedState, resultErr error) {
	if options == nil || options.ReservedConnectionId == 0 {
		return nil, errors.New("options.ReservedConnectionId is required for CopyAbort")
	}

	// Look up and remove the stream by reserved connection ID
	g.copyStreamsMu.Lock()
	stream, ok := g.copyStreams[options.ReservedConnectionId]
	if ok {
		delete(g.copyStreams, options.ReservedConnectionId)
	}
	g.copyStreamsMu.Unlock()

	if !ok {
		// Already cleaned up or never existed - that's okay for abort
		g.logger.DebugContext(ctx, "COPY stream already cleaned up",
			"pooler_id", g.poolerID,
			"reserved_conn_id", options.ReservedConnectionId)
		return nil, nil
	}
	defer func() { resultState, resultErr = completeCopy(ctx, stream, resultState, resultErr) }()

	// Send FAIL message
	failReq := &multipoolerservice.CopyBidiExecuteRequest{
		Phase:        multipoolerservice.CopyBidiExecuteRequest_FAIL,
		ErrorMessage: errorMsg,
	}

	if err := stream.Send(failReq); err != nil {
		// Log but don't return error - we're already aborting
		g.logger.DebugContext(ctx, "failed to send FAIL message",
			"pooler_id", g.poolerID,
			"reserved_conn_id", options.ReservedConnectionId,
			"error", err)
	}

	// Close send direction
	if err := stream.CloseSend(); err != nil {
		g.logger.DebugContext(ctx, "failed to close send after FAIL",
			"pooler_id", g.poolerID,
			"reserved_conn_id", options.ReservedConnectionId,
			"error", err)
	}

	// Try to receive response (may be ERROR) and extract reserved state
	var reservedState *querypb.ReservedState
	resp, err := stream.Recv()
	if err != nil && isFatalRPC(err) {
		return nil, mterrors.FromGRPC(err)
	}
	if err != nil && !errors.Is(err, io.EOF) {
		g.logger.DebugContext(ctx, "error receiving response after FAIL (expected)",
			"pooler_id", g.poolerID,
			"reserved_conn_id", options.ReservedConnectionId,
			"error", err)
	} else if resp != nil && resp.GetReservedState().GetReservedConnectionId() != 0 {
		reservedState = resp.GetReservedState()
	}

	g.logger.DebugContext(ctx, "COPY aborted",
		"pooler_id", g.poolerID,
		"reserved_conn_id", options.ReservedConnectionId)

	return reservedState, nil
}

// ConcludeTransaction concludes a transaction on a reserved connection.
// Returns the result and the authoritative reservation state from the multipooler.
func (g *grpcQueryService) ConcludeTransaction(
	ctx context.Context,
	target *querypb.Target,
	options *querypb.ExecuteOptions,
	conclusion multipoolerservice.TransactionConclusion,
	releasePortalNames []string,
	releaseAllPortals bool,
	chain bool,
	rollbackSessionSettings map[string]string,
) (*sqltypes.Result, *querypb.ReservedState, error) {
	g.logger.DebugContext(ctx, "conclude transaction",
		"pooler_id", g.poolerID,
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"conclusion", conclusion.String(),
		"reserved_conn_id", options.ReservedConnectionId,
		"release_portal_names", releasePortalNames,
		"release_all_portals", releaseAllPortals,
		"chain", chain)

	// Create the request
	req := &multipoolerservice.ConcludeTransactionRequest{
		Target:             target,
		Options:            options,
		Conclusion:         conclusion,
		ReleasePortalNames: releasePortalNames,
		ReleaseAllPortals:  releaseAllPortals,
		Chain:              chain,
		CallerId:           callerid.FromContext(ctx),
	}
	if rollbackSessionSettings != nil {
		req.RollbackSessionSettings = &multipoolerservice.SessionSettingsSnapshot{Vars: rollbackSessionSettings}
	}

	// Call the gRPC ConcludeTransaction. FromGRPC restores any *PgDiagnostic
	// attached by the multipooler so the client sees the underlying PostgreSQL
	// error (sqlstate + message); Wrapf adds a debug-context prefix on top
	// without breaking the errors.As chain to that diagnostic.
	response, err := callUnary(ctx, g, req, g.client.ConcludeTransaction)
	if err != nil {
		return nil, reservedStateFromGRPCErr(err), mterrors.Wrapf(mterrors.FromGRPC(err), "conclude transaction")
	}

	result := sqltypes.ResultFromProto(response.Result)
	reservedState := response.GetReservedState()

	if reservedState.GetReservedConnectionId() == 0 {
		g.logger.DebugContext(ctx, "transaction concluded, connection released",
			"pooler_id", g.poolerID,
			"command_tag", result.CommandTag)
	} else {
		g.logger.DebugContext(ctx, "transaction concluded, connection still reserved",
			"pooler_id", g.poolerID,
			"command_tag", result.CommandTag,
			"reservation_reasons", protoutil.ReasonsString(reservedState.GetReservationReasons()))
	}

	return result, reservedState, nil
}

// reservedStateFromGRPCErr extracts a *querypb.ReservedState attached as a
// gRPC status detail, if the multipooler included one (see
// grpcpoolerservice.withReservedStateDetail). ConcludeTransaction is a unary
// RPC, so a handler that returns an error never sends its response message at
// all — this is how the multipooler still tells the gateway the authoritative
// surviving reservation state, e.g. a temp-table reason that outlives a
// COMMIT which failed on a deferred constraint, instead of forcing the
// gateway to assume the whole reservation is gone. Returns nil if err carries
// no such detail.
func reservedStateFromGRPCErr(err error) *querypb.ReservedState {
	st, ok := status.FromError(err)
	if !ok {
		return nil
	}
	for _, detail := range st.Details() {
		if rs, ok := detail.(*querypb.ReservedState); ok {
			return rs
		}
	}
	return nil
}

// DiscardTempTables sends DISCARD TEMP on a reserved connection.
// Returns the result and the authoritative reservation state from the multipooler.
func (g *grpcQueryService) DiscardTempTables(
	ctx context.Context,
	target *querypb.Target,
	options *querypb.ExecuteOptions,
) (*sqltypes.Result, *querypb.ReservedState, error) {
	g.logger.DebugContext(ctx, "discard temp tables",
		"pooler_id", g.poolerID,
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"reserved_conn_id", options.ReservedConnectionId)

	// Create the request
	req := &multipoolerservice.DiscardTempTablesRequest{
		Target:   target,
		Options:  options,
		CallerId: callerid.FromContext(ctx),
	}

	// Call the gRPC DiscardTempTables. FromGRPC restores any *PgDiagnostic
	// attached by the multipooler so the client sees the underlying PostgreSQL
	// error; Wrapf adds a debug-context prefix without breaking the
	// errors.As chain to that diagnostic.
	response, err := callUnary(ctx, g, req, g.client.DiscardTempTables)
	if err != nil {
		return nil, nil, mterrors.Wrapf(mterrors.FromGRPC(err), "discard temp tables")
	}

	result := sqltypes.ResultFromProto(response.Result)
	reservedState := response.GetReservedState()

	if reservedState.GetReservedConnectionId() == 0 {
		g.logger.DebugContext(ctx, "temp tables discarded, connection released",
			"pooler_id", g.poolerID,
			"command_tag", result.CommandTag)
	} else {
		g.logger.DebugContext(ctx, "temp tables discarded, connection still reserved",
			"pooler_id", g.poolerID,
			"command_tag", result.CommandTag,
			"reservation_reasons", protoutil.ReasonsString(reservedState.GetReservationReasons()))
	}

	return result, reservedState, nil
}

// ReleaseReservedConnection releases a reserved connection. See
// queryservice.QueryService.ReleaseReservedConnection for keepStickyReservations.
func (g *grpcQueryService) ReleaseReservedConnection(
	ctx context.Context,
	target *querypb.Target,
	options *querypb.ExecuteOptions,
	keepStickyReservations bool,
) (*querypb.ReservedState, error) {
	if options == nil || options.ReservedConnectionId == 0 {
		return nil, nil
	}

	g.logger.DebugContext(ctx, "releasing reserved connection",
		"pooler_id", g.poolerID,
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"reserved_conn_id", options.ReservedConnectionId)

	// Clean up any stale COPY stream for this connection.
	g.copyStreamsMu.Lock()
	stream, ok := g.copyStreams[options.ReservedConnectionId]
	if ok {
		delete(g.copyStreams, options.ReservedConnectionId)
	}
	g.copyStreamsMu.Unlock()
	if ok {
		// Abandon the reusable lease before closing input: CloseSend alone
		// neither releases it nor interrupts a sender blocked on flow control.
		releaseCopyStream(stream)
		_ = stream.CloseSend()
	}

	req := &multipoolerservice.ReleaseReservedConnectionRequest{
		Target:                 target,
		Options:                options,
		CallerId:               callerid.FromContext(ctx),
		KeepStickyReservations: keepStickyReservations,
	}

	// FromGRPC restores any *PgDiagnostic attached by the multipooler so the
	// client sees the underlying PostgreSQL error; Wrapf adds a debug-context
	// prefix without breaking the errors.As chain to that diagnostic.
	resp, err := callUnary(ctx, g, req, g.client.ReleaseReservedConnection)
	if err != nil {
		return nil, mterrors.Wrapf(mterrors.FromGRPC(err), "release reserved connection")
	}

	g.logger.DebugContext(ctx, "reserved connection released",
		"pooler_id", g.poolerID,
		"reserved_conn_id", options.ReservedConnectionId)

	return resp.GetReservedState(), nil
}

// CancelReservedConnection asks the pooler to cancel whatever is running on a
// reserved connection. See queryservice.QueryService.CancelReservedConnection.
//
// It always goes out as its own unary RPC and never on a reusable execute
// stream: the session's stream is busy with the statement being cancelled, and
// the cancel must not wait for it or share its fate.
func (g *grpcQueryService) CancelReservedConnection(
	ctx context.Context,
	target *querypb.Target,
	options *querypb.ExecuteOptions,
) (bool, error) {
	if options == nil || options.ReservedConnectionId == 0 {
		return false, nil
	}

	req := &multipoolerservice.CancelReservedConnectionRequest{
		Target:   target,
		Options:  options,
		CallerId: callerid.FromContext(ctx),
	}

	resp, err := g.client.CancelReservedConnection(ctx, req)
	if err != nil {
		return false, mterrors.Wrapf(mterrors.FromGRPC(err), "cancel reserved connection")
	}

	g.logger.DebugContext(ctx, "cancel sent to reserved connection",
		"pooler_id", g.poolerID,
		"reserved_conn_id", options.ReservedConnectionId,
		"signaled", resp.GetSignaled())

	return resp.GetSignaled(), nil
}

// StreamReplication opens a bidi replication tunnel to the multipooler, sends
// the Init message, and waits for the backend to be opened. On the first
// server message it either returns the live stream (Ready) for the caller to
// pump opaque replication bytes through, or surfaces the backend's structured
// PG error (Error). The actual byte-pumping and routing are the caller's
// responsibility — this method only performs the open handshake.
func (g *grpcQueryService) StreamReplication(
	ctx context.Context,
	init *multipoolerservice.StreamReplicationInit,
) (queryservice.ReplicationStream, error) {
	g.logger.DebugContext(ctx, "opening replication stream",
		"pooler_id", g.poolerID,
		"mode", init.GetMode().String(),
		"user", init.GetUser())

	init.CallerId = callerid.FromContext(ctx)

	stream, err := g.client.StreamReplication(ctx)
	if err != nil {
		return nil, mterrors.Wrapf(mterrors.FromGRPC(err), "failed to open replication stream")
	}

	// Tear the stream down on any error before we hand it back to the caller.
	success := false
	defer func() {
		if !success {
			_ = stream.CloseSend()
			// Drain a pending response to let the server clean up.
			_, _ = stream.Recv()
		}
	}()

	// The shared open handshake: init first, then Ready or a structured
	// backend error, surfaced as its PgDiagnostic so a caller can re-emit it
	// verbatim as an ErrorResponse.
	if err := queryservice.OpenReplication(stream, init, mterrors.FromGRPC); err != nil {
		return nil, err
	}

	success = true
	g.logger.DebugContext(ctx, "replication stream ready", "pooler_id", g.poolerID)
	return stream, nil
}

// copyErrorFromResp builds an error from a CopyBidiExecuteResponse_ERROR
// frame. When the multipooler attached a structured PgDiagnostic (the common
// case — PG ErrorResponse with full severity/SQLSTATE/DETAIL/HINT), return
// the *mterrors.PgDiagnostic directly so the gateway re-emits a verbatim
// ErrorResponse to the client. Otherwise fall back to the legacy text
// message — used for infrastructure errors that never had a PG diagnostic
// to begin with.
func copyErrorFromResp(resp *multipoolerservice.CopyBidiExecuteResponse) error {
	if diagProto := resp.GetErrorDiagnostic(); diagProto != nil {
		return mterrors.PgDiagnosticFromProto(diagProto)
	}
	return errors.New(resp.GetError())
}

// CopyOutReady opens a bidi stream, sends INITIATE with direction=TO_STDOUT,
// and reads the READY response. The stream is kept open for CopyOutStream
// to pump DATA frames; ownership of the stream lives in copyStreams keyed
// by the multipooler-assigned reserved connection ID, mirroring CopyReady.
func (g *grpcQueryService) CopyOutReady(
	ctx context.Context,
	target *querypb.Target,
	copyQuery string,
	options *querypb.ExecuteOptions,
	reservationOptions *querypb.ReservationOptions,
) (resultFormat int16, resultColumns []int16, resultNotices []*mterrors.PgDiagnostic, resultState *querypb.ReservedState, resultErr error) {
	g.logger.DebugContext(ctx, "initiating COPY TO STDOUT",
		"pooler_id", g.poolerID,
		"tablegroup", target.GetShardRef().GetTableGroup(),
		"shard", target.GetShardRef().GetShard(),
		"query", copyQuery)

	initiateReq := &multipoolerservice.CopyBidiExecuteRequest{
		Phase:              multipoolerservice.CopyBidiExecuteRequest_INITIATE,
		Direction:          multipoolerservice.CopyBidiExecuteRequest_TO_STDOUT,
		Query:              copyQuery,
		Target:             target,
		Options:            options,
		ReservationOptions: reservationOptions,
		CallerId:           callerid.FromContext(ctx),
	}
	stream, err := g.openCopy(ctx, initiateReq)
	if err != nil {
		return 0, nil, nil, nil, err
	}
	success := false
	defer func() {
		if !success {
			// A deadline must finish cleanup even if the startup response was invalid.
			resultState, resultErr = completeCopy(ctx, stream, resultState, resultErr)
			_ = stream.CloseSend()
			_, _ = stream.Recv()
		}
	}()

	resp, err := stream.Recv()
	if err != nil {
		return 0, nil, nil, nil, mterrors.Wrapf(mterrors.FromGRPC(err), "failed to receive READY response")
	}

	if resp.Phase == multipoolerservice.CopyBidiExecuteResponse_ERROR {
		return 0, nil, nil, resp.GetReservedState(), copyErrorFromResp(resp)
	}
	if resp.Phase != multipoolerservice.CopyBidiExecuteResponse_READY {
		return 0, nil, nil, nil, fmt.Errorf("expected READY, got %v", resp.Phase)
	}

	columnFormats := make([]int16, len(resp.ColumnFormats))
	for i, f := range resp.ColumnFormats {
		columnFormats[i] = int16(f)
	}

	notices := make([]*mterrors.PgDiagnostic, 0, len(resp.Notices))
	for _, pd := range resp.Notices {
		notices = append(notices, mterrors.PgDiagnosticFromProto(pd))
	}

	reservedState := resp.GetReservedState()

	g.copyStreamsMu.Lock()
	g.copyStreams[reservedState.GetReservedConnectionId()] = stream
	success = true
	g.copyStreamsMu.Unlock()

	return int16(resp.Format), columnFormats, notices, reservedState, nil
}

// CopyOutStream pumps DATA / RESULT frames from the multipooler. For each
// DATA frame the callback is invoked with either a CopyData chunk or a
// NoticeResponse diagnostic — exactly one of the two is set. On RESULT,
// the final *sqltypes.Result (CommandTag + RowsAffected + post-data
// Notices) and authoritative ReservedState are returned. Caller is
// responsible for handling the result.Notices (re-emit to the client
// before CommandComplete).
//
// The bidi stream is removed from copyStreams on terminal frames (RESULT
// or ERROR), so a stray CopyAbort after a clean completion is a safe
// no-op.
func (g *grpcQueryService) CopyOutStream(
	ctx context.Context,
	target *querypb.Target,
	options *querypb.ExecuteOptions,
	onMessage func(client.CopyOutMessage) error,
) (resultValue *sqltypes.Result, resultState *querypb.ReservedState, resultErr error) {
	if options == nil || options.ReservedConnectionId == 0 {
		return nil, nil, errors.New("options.ReservedConnectionId is required for CopyOutStream")
	}

	g.copyStreamsMu.Lock()
	stream, ok := g.copyStreams[options.ReservedConnectionId]
	g.copyStreamsMu.Unlock()
	if !ok {
		return nil, nil, fmt.Errorf("no active COPY stream for reserved connection %d", options.ReservedConnectionId)
	}
	defer func() { resultState, resultErr = completeCopy(ctx, stream, resultState, resultErr) }()

	for {
		resp, err := stream.Recv()
		if err != nil {
			g.copyStreamsMu.Lock()
			delete(g.copyStreams, options.ReservedConnectionId)
			g.copyStreamsMu.Unlock()
			return nil, nil, mterrors.Wrapf(mterrors.FromGRPC(err), "failed to receive COPY frame")
		}

		switch resp.Phase {
		case multipoolerservice.CopyBidiExecuteResponse_DATA:
			// DATA frame: either a CopyData chunk or a Notice diagnostic
			// (or both — in practice exactly one will be populated).
			if len(resp.Notices) > 0 {
				for _, pd := range resp.Notices {
					if err := onMessage(client.CopyOutMessage{Notice: mterrors.PgDiagnosticFromProto(pd)}); err != nil {
						g.copyStreamsMu.Lock()
						delete(g.copyStreams, options.ReservedConnectionId)
						g.copyStreamsMu.Unlock()
						// CloseSend half-closes the client send direction only.
						// Server cleanup is driven by the caller returning this
						// error up-stack (which cancels the query context) and by
						// send failures in the pooler's data pump.
						_ = stream.CloseSend()
						return nil, nil, err
					}
				}
			}
			if len(resp.Data) > 0 {
				if err := onMessage(client.CopyOutMessage{Data: resp.Data}); err != nil {
					g.copyStreamsMu.Lock()
					delete(g.copyStreams, options.ReservedConnectionId)
					g.copyStreamsMu.Unlock()
					_ = stream.CloseSend()
					return nil, nil, err
				}
			}

		case multipoolerservice.CopyBidiExecuteResponse_RESULT:
			g.copyStreamsMu.Lock()
			delete(g.copyStreams, options.ReservedConnectionId)
			g.copyStreamsMu.Unlock()
			_ = stream.CloseSend()

			result := sqltypes.ResultFromProto(resp.Result)
			if result == nil {
				result = &sqltypes.Result{}
			}
			for _, pd := range resp.Notices {
				result.Notices = append(result.Notices, mterrors.PgDiagnosticFromProto(pd))
			}
			return result, resp.GetReservedState(), nil

		case multipoolerservice.CopyBidiExecuteResponse_ERROR:
			g.copyStreamsMu.Lock()
			delete(g.copyStreams, options.ReservedConnectionId)
			g.copyStreamsMu.Unlock()
			_ = stream.CloseSend()
			return nil, resp.GetReservedState(), copyErrorFromResp(resp)

		default:
			g.copyStreamsMu.Lock()
			delete(g.copyStreams, options.ReservedConnectionId)
			g.copyStreamsMu.Unlock()
			return nil, nil, fmt.Errorf("unexpected phase in COPY TO STDOUT stream: %v", resp.Phase)
		}
	}
}

// Ensure grpcQueryService implements queryservice.QueryService
var _ queryservice.QueryService = (*grpcQueryService)(nil)

// GetAuthCredentials fetches a role's credentials. FromGRPC restores any
// *PgDiagnostic attached by the multipooler so the gateway can read its
// SQLSTATE.
func (g *grpcQueryService) GetAuthCredentials(ctx context.Context, req *multipoolerservice.GetAuthCredentialsRequest) (*multipoolerservice.GetAuthCredentialsResponse, error) {
	resp, err := g.client.GetAuthCredentials(ctx, req)
	return resp, mterrors.FromGRPC(err)
}

// SubscribeHealth opens the pooler's health stream.
func (g *grpcQueryService) SubscribeHealth(ctx context.Context) (func() (*multipoolerservice.StreamPoolerHealthResponse, error), error) {
	stream, err := g.client.StreamPoolerHealth(ctx, &multipoolerservice.StreamPoolerHealthRequest{})
	if err != nil {
		return nil, err
	}
	return stream.Recv, nil
}

// NotificationStream opens the pooler's LISTEN/NOTIFY stream; the gRPC stream
// is itself a queryservice.NotificationStream.
func (g *grpcQueryService) NotificationStream(ctx context.Context) (queryservice.NotificationStream, error) {
	stream, err := g.client.NotificationStream(ctx)
	if err != nil {
		return nil, err
	}
	return stream, nil
}
