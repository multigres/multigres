// Copyright 2025 Supabase, Inc.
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

// Package queryservice contains the interface for the query service definition
// of multipooler.
//
// This interface is implemented by:
// - multipooler instances (actual query execution on PostgreSQL)
// - PoolerGateway (routes to multipooler instances)
// - Mock implementations for testing
package queryservice

import (
	"context"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	"github.com/multigres/multigres/go/common/sqltypes"
	multipoolerpb "github.com/multigres/multigres/go/pb/multipoolerservice"
	"github.com/multigres/multigres/go/pb/query"
)

// QueryService is the interface for executing queries on a multipooler.
// This interface abstracts the communication with multipooler instances
// and can be implemented by different backends (gRPC, local, mock, etc.).
//
// All methods must be safe to be called concurrently.
//
// This interface is implemented by the grpcQueryService which serves as the gRPC client
// to the multipooler, and also by the executor in multipooler which is called by the server of the said
// gRPC connection. It is also implemented by the PoolerGateway to abstract away the complexity of managing
// gRPC pooler connections.
type QueryService interface {
	// ExecuteQuery executes a query and returns the results.
	// This should be used sparingly only when we know the result set is small,
	// otherwise StreamExecute should be used.
	//
	// Returns ReservedState with the authoritative reservation state from the multipooler.
	// If ReservedConnectionId is zero, the connection was destroyed or not reserved.
	ExecuteQuery(
		ctx context.Context,
		target *query.Target,
		sql string,
		options *query.ExecuteOptions,
	) (*sqltypes.Result, *query.ReservedState, error)

	// StreamExecute executes a query and streams results back via callback.
	// The callback will be called for each Result. If the callback returns
	// an error, streaming stops and that error is returned.
	//
	// reservationOptions controls connection reservation behavior. When non-nil with
	// non-zero reasons, StreamExecute creates a new reserved connection (or extends
	// the reasons on an existing one if options.ReservedConnectionId is set).
	//
	// Returns ReservedState with the authoritative reservation state from the multipooler.
	// If ReservedConnectionId is zero, the connection was destroyed or not reserved.
	// The context can be used to cancel the stream.
	StreamExecute(
		ctx context.Context,
		target *query.Target,
		sql string,
		options *query.ExecuteOptions,
		reservationOptions *query.ReservationOptions,
		callback func(context.Context, *sqltypes.Result) error,
	) (*query.ReservedState, error)

	// PortalStreamExecute executes a portal (bound prepared statement) and streams results back via callback.
	// Returns ReservedState containing information about the reserved connection used for this execution.
	// The returned ReservedState should be stored in the connection's shard state to ensure
	// subsequent queries in the same session use the same reserved connection.
	//
	// Parameters:
	//   ctx: Context for cancellation and timeouts
	//   target: Target specifying tablegroup, shard, and pooler type
	//   preparedStatement: The prepared statement to execute
	//   portal: The portal containing bound parameters
	//   options: Execute options including max rows and reserved connection ID
	//   portalOptions: Portal-specific knobs (e.g. include_describe). Nil
	//     leaves all options at their defaults; non-nil overrides per-field.
	//   reservationOptions: controls connection reservation behavior, mirroring
	//     StreamExecute. When non-nil with non-zero reasons and no
	//     options.ReservedConnectionId, the multipooler reserves a new backend
	//     with these reasons (running BeginQuery first if ReasonTransaction is
	//     set) and runs the portal on it atomically. When the connection is
	//     already reserved, the reasons are OR'd onto it before the portal runs.
	//   callback: Function called for each result chunk
	PortalStreamExecute(
		ctx context.Context,
		target *query.Target,
		preparedStatement *query.PreparedStatement,
		portal *query.Portal,
		options *query.ExecuteOptions,
		portalOptions *multipoolerpb.PortalExecuteOptions,
		reservationOptions *query.ReservationOptions,
		callback func(context.Context, *sqltypes.Result) error,
	) (*query.ReservedState, error)

	// Describe returns metadata about a prepared statement or portal.
	// The target specifies which multipooler to query.
	// Either preparedStatement or portal (or both) should be provided.
	//
	// Parameters:
	//   ctx: Context for cancellation and timeouts
	//   target: Target specifying tablegroup, shard, and pooler type
	//   preparedStatement: The prepared statement to describe (nil if describing a portal)
	//   portal: The portal to describe (nil if describing a prepared statement)
	//   options: Execute options including reserved connection ID
	Describe(
		ctx context.Context,
		target *query.Target,
		preparedStatement *query.PreparedStatement,
		portal *query.Portal,
		options *query.ExecuteOptions,
	) (*query.StatementDescription, error)

	// Close closes the query service and releases resources.
	// After Close is called, no other methods should be called.
	Close() error

	// CopyReady initiates a COPY FROM STDIN operation and returns format information.
	// Returns reserved connection state that must be stored and used for subsequent COPY calls
	// via options.ReservedConnectionId.
	//
	// Parameters:
	//   ctx: Context for cancellation and timeouts
	//   target: Target specifying tablegroup, shard, and pooler type
	//   copyQuery: The COPY SQL statement to execute
	//   options: Execute options including user and session settings
	CopyReady(
		ctx context.Context,
		target *query.Target,
		copyQuery string,
		options *query.ExecuteOptions,
		reservationOptions *query.ReservationOptions,
	) (format int16, columnFormats []int16, reservedState *query.ReservedState, err error)

	// CopySendData sends a chunk of data for an active COPY operation.
	// options.ReservedConnectionId must be set to route to the correct connection.
	//
	// Parameters:
	//   ctx: Context for cancellation and timeouts
	//   target: Target specifying tablegroup, shard, and pooler type
	//   data: The chunk of COPY data to send
	//   options: Execute options including reserved connection ID
	CopySendData(
		ctx context.Context,
		target *query.Target,
		data []byte,
		options *query.ExecuteOptions,
	) error

	// CopyFinalize completes a COPY operation, sending final data and returning the result.
	// options.ReservedConnectionId must be set to route to the correct connection.
	//
	// Returns ReservedState with the authoritative reservation state from the multipooler.
	// If ReservedConnectionId is zero, the COPY connection was released (no other reasons remain).
	//
	// On a PG-level error, a notices-only *sqltypes.Result may accompany the
	// non-nil error: notices PostgreSQL delivered before the ErrorResponse
	// (e.g. trigger RAISE NOTICE on the failing row). Callers should emit
	// them before surfacing the error to preserve NOTICE-then-ERROR order.
	//
	// Parameters:
	//   ctx: Context for cancellation and timeouts
	//   target: Target specifying tablegroup, shard, and pooler type
	//   finalData: Any remaining data to send before completing (can be nil)
	//   options: Execute options including reserved connection ID
	CopyFinalize(
		ctx context.Context,
		target *query.Target,
		finalData []byte,
		options *query.ExecuteOptions,
	) (*sqltypes.Result, *query.ReservedState, error)

	// CopyAbort aborts a COPY operation.
	// options.ReservedConnectionId must be set to route to the correct connection.
	//
	// Returns ReservedState with the authoritative reservation state from the multipooler.
	// If ReservedConnectionId is zero, the connection was destroyed or fully released.
	//
	// Parameters:
	//   ctx: Context for cancellation and timeouts
	//   target: Target specifying tablegroup, shard, and pooler type
	//   errorMsg: Error message to send to the server
	//   options: Execute options including reserved connection ID
	CopyAbort(
		ctx context.Context,
		target *query.Target,
		errorMsg string,
		options *query.ExecuteOptions,
	) (*query.ReservedState, error)

	// CopyOutReady initiates a COPY ... TO STDOUT operation and returns
	// format information plus any NoticeResponse diagnostics that arrived
	// before the CopyOutResponse. Reserves the underlying connection for
	// the duration of the COPY just like CopyReady (FROM STDIN).
	CopyOutReady(
		ctx context.Context,
		target *query.Target,
		copyQuery string,
		options *query.ExecuteOptions,
		reservationOptions *query.ReservationOptions,
	) (format int16, columnFormats []int16, notices []*mterrors.PgDiagnostic, reservedState *query.ReservedState, err error)

	// CopyOutStream pumps CopyData / NoticeResponse messages back through
	// the supplied callback until PG sends CopyDone, then drains
	// CommandComplete + ReadyForQuery and returns the final Result (with
	// any notices that arrived between CopyDone and CommandComplete).
	CopyOutStream(
		ctx context.Context,
		target *query.Target,
		options *query.ExecuteOptions,
		onMessage func(client.CopyOutMessage) error,
	) (*sqltypes.Result, *query.ReservedState, error)

	// ConcludeTransaction concludes a transaction on a reserved connection.
	// Executes COMMIT or ROLLBACK based on the conclusion parameter.
	//
	// The connection may remain reserved after the transaction concludes if there
	// are other reasons to keep it reserved (e.g., temporary tables). The returned
	// ReservedState indicates whether the connection is still reserved:
	//   - ReservedConnectionId == 0: Connection released, clear tracking
	//   - ReservedConnectionId != 0: Connection still reserved, keep tracking it
	//
	// Parameters:
	//   ctx: Context for cancellation and timeouts
	//   target: Target specifying tablegroup, shard, and pooler type
	//   options: Execute options including reserved connection ID
	//   conclusion: COMMIT or ROLLBACK
	//   releasePortalNames: cursor names to unpin (used only on ROLLBACK when
	//     releaseAllPortals is false) — typically the WITH HOLD cursors
	//     declared inside the rolled-back transaction block. Cursors declared
	//     outside the block survive PG's ROLLBACK and must NOT appear here.
	//   releaseAllPortals: when true on a ROLLBACK, the multipooler drops every
	//     pin on the reserved connection (historical "release all" semantics).
	//     When false, only the named pins in releasePortalNames are released.
	//     Ignored on COMMIT.
	//   chain: when true, execute COMMIT/ROLLBACK AND CHAIN and keep the
	//     transaction reservation active on the same backend.
	//
	// Returns the result of the COMMIT/ROLLBACK command and the authoritative reservation state.
	//   rollbackSessionSettings: the settings map that is true if the
	//     transaction ends in a rollback (the gateway's pre-BEGIN snapshot);
	//     nil when the caller has no transaction frame. The multipooler labels
	//     the released backend with this map on any rollback outcome —
	//     including a COMMIT request PostgreSQL concluded as a rollback.
	ConcludeTransaction(
		ctx context.Context,
		target *query.Target,
		options *query.ExecuteOptions,
		conclusion multipoolerpb.TransactionConclusion,
		releasePortalNames []string,
		releaseAllPortals bool,
		chain bool,
		rollbackSessionSettings map[string]string,
	) (*sqltypes.Result, *query.ReservedState, error)

	// DiscardTempTables sends DISCARD TEMP on a reserved connection and removes
	// the temp table reservation reason. The connection may remain reserved if
	// there are other reasons (e.g., active transaction). The returned
	// ReservedState indicates whether the connection is still reserved:
	//   - ReservedConnectionId == 0: Connection released, clear tracking
	//   - ReservedConnectionId != 0: Connection still reserved, keep tracking it
	//
	// Parameters:
	//   ctx: Context for cancellation and timeouts
	//   target: Target specifying tablegroup, shard, and pooler type
	//   options: Execute options including reserved connection ID
	//
	// Returns the result of the DISCARD command and the authoritative reservation state.
	DiscardTempTables(
		ctx context.Context,
		target *query.Target,
		options *query.ExecuteOptions,
	) (*sqltypes.Result, *query.ReservedState, error)

	// ReleaseReservedConnection releases a reserved connection. The multipooler
	// handles all cleanup internally: transaction rollback, COPY abort, temp
	// table discard, advisory unlock, portal release. If any cleanup step
	// fails, the connection is tainted and closed so the pool creates a fresh one.
	//
	// keepStickyReservations, when true, leaves the connection reserved
	// instead of returning it to the pool if a sticky reason (no PostgreSQL
	// command undoes it, currently only setseed's ReasonSetSeed) remains
	// after cleanup. Real client-disconnect cleanup always passes false.
	//
	// Parameters:
	//   ctx: Context for cancellation and timeouts
	//   target: Target specifying tablegroup, shard, and pooler type
	//   options: Execute options including reserved connection ID
	//   keepStickyReservations: preserve the reservation if only a sticky reason remains
	//
	// Returns the still-reserved state if a sticky reason kept the connection
	// reserved, nil otherwise.
	ReleaseReservedConnection(
		ctx context.Context,
		target *query.Target,
		options *query.ExecuteOptions,
		keepStickyReservations bool,
	) (*query.ReservedState, error)

	// CancelReservedConnection asks PostgreSQL to cancel whatever is running
	// on a reserved connection, and leaves the connection reserved. It does
	// not wait for the statement: the operation running it gets PostgreSQL's
	// own error (SQLSTATE 57014) and returns it, with the reservation state,
	// the usual way. A backend that is running nothing ignores the cancel.
	//
	// It is how a client's cancel request reaches a statement on a reserved
	// connection without costing the session that connection. It travels as
	// its own request, never on the stream that carries the statement.
	//
	// Parameters:
	//   ctx: Context for cancellation and timeouts
	//   target: Target specifying tablegroup, shard, and pooler type
	//   options: Execute options including the reserved connection ID and user
	//
	// Returns true when the cancel was sent, and false with no error when the
	// pooler no longer holds the reserved connection.
	CancelReservedConnection(
		ctx context.Context,
		target *query.Target,
		options *query.ExecuteOptions,
	) (bool, error)

	// StreamReplication opens a replication tunnel to the pooler, sends the init
	// message, waits for the backend to be opened (Ready), and returns the live
	// stream for the caller to pump opaque bytes through (see OpenReplication).
	// Routing the init to the correct pooler and pumping the byte stream are
	// the caller's responsibility.
	StreamReplication(
		ctx context.Context,
		init *multipoolerpb.StreamReplicationInit,
	) (ReplicationStream, error)
}
