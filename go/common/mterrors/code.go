// Copyright 2022 The Vitess Authors.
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
// Modifications Copyright 2025 Supabase, Inc.

package mterrors

import (
	"errors"
	"fmt"
	"slices"
)

// PostgreSQL SQLSTATE codes used by Multigres when spoofing native PG errors.
// See: https://www.postgresql.org/docs/current/errcodes-appendix.html
const (
	PgSSSuccessfulCompletion      = "00000" // successful_completion (used by NOTICE messages)
	PgSSProtocolViolation         = "08P01" // protocol_violation
	PgSSConnectionFailure         = "08006" // connection_failure
	PgSSFeatureNotSupported       = "0A000" // feature_not_supported
	PgSSInvalidTextRepresentation = "22P02" // invalid_text_representation
	PgSSInvalidParameterValue     = "22023" // invalid_parameter_value
	PgSSForeignKeyViolation       = "23503" // foreign_key_violation
	PgSSUndefinedFunction         = "42883" // undefined_function
	PgSSUndefinedTable            = "42P01" // undefined_table
	PgSSActiveTransaction         = "25001" // active_sql_transaction
	PgSSNoActiveTransaction       = "25P01" // no_active_sql_transaction
	PgSSInFailedTransaction       = "25P02" // in_failed_sql_transaction
	PgSSInvalidSQLStatementName   = "26000" // invalid_sql_statement_name
	PgSSAuthFailed                = "28P01" // invalid_password
	PgSSInvalidAuthSpec           = "28000" // invalid_authorization_specification
	PgSSInvalidCursorName         = "34000" // invalid_cursor_name
	PgSSDuplicatePreparedStmt     = "42P05" // duplicate_prepared_statement
	PgSSInsufficientPrivilege     = "42501" // insufficient_privilege
	PgSSSyntaxError               = "42601" // syntax_error
	PgSSUndefinedObject           = "42704" // undefined_object
	PgSSQueryCanceled             = "57014" // query_canceled
	PgSSAdminShutdown             = "57P01" // admin_shutdown
	PgSSCannotConnectNow          = "57P03" // cannot_connect_now
	PgSSIdleSessionTimeout        = "57P05" // idle_session_timeout
	PgSSInternalError             = "XX000" // internal_error
	PgSSReadOnlyTransaction       = "25006" // read_only_sql_transaction
	PgSSSerializationFailure      = "40001" // serialization_failure
	PgSSObjectInUse               = "55006" // object_in_use

	PgSSDuplicateObject              = "42710" // duplicate_object
	PgSSObjectNotInPrerequisiteState = "55000" // object_not_in_prerequisite_state
	PgSSOperatorIntervention         = "57000" // operator_intervention
	PgSSSystemError                  = "58000" // system_error
)

// SQLSTATEs of sharded table DDL (CREATE TABLE ... PRIMARY SHARD KEY ...
// TABLEGROUP and DROP TABLE of a sharded table).
const (
	PgSSDuplicateTable         = "42P07" // duplicate_table
	PgSSInvalidTableDefinition = "42P16" // invalid_table_definition
)

// PostgreSQL data exceptions raised by scalar evaluation.
const (
	PgSSNumericValueOutOfRange          = "22003" // numeric_value_out_of_range
	PgSSNullValueNotAllowed             = "22004" // null_value_not_allowed
	PgSSDivisionByZero                  = "22012" // division_by_zero
	PgSSInvalidPrecedingOrFollowingSize = "22013" // invalid_preceding_or_following_size
	PgSSInvalidBinaryRepresentation     = "22P03" // invalid_binary_representation
)

// SQLSTATEs raised by expression analysis (postgres src/backend/parser).
const (
	PgSSIndeterminateDatatype = "42P18" // indeterminate_datatype
	PgSSUndefinedParameter    = "42P02" // undefined_parameter
	PgSSAmbiguousParameter    = "42P08" // ambiguous_parameter
	PgSSAmbiguousFunction     = "42725" // ambiguous_function
	PgSSDatatypeMismatch      = "42804" // datatype_mismatch
	PgSSWrongObjectType       = "42809" // wrong_object_type
	PgSSCannotCoerce          = "42846" // cannot_coerce
	PgSSTooManyArguments      = "54023" // too_many_arguments
	PgSSTooManyColumns        = "54011" // too_many_columns
)

// NewQueryCanceled creates a PgDiagnostic for an explicit cancel request
// (e.g. CancelRequest). SQLSTATE 57014 (query_canceled).
func NewQueryCanceled() *PgDiagnostic {
	return NewPgError("ERROR", PgSSQueryCanceled,
		"canceling statement due to user request", "")
}

// NewStatementTimeout creates a PgDiagnostic for a statement timeout expiry.
// SQLSTATE 57014 (query_canceled).
func NewStatementTimeout() *PgDiagnostic {
	return NewPgError("ERROR", PgSSQueryCanceled,
		"canceling statement due to statement timeout", "")
}

// NewIdleSessionTimeout creates a PgDiagnostic for an idle_session_timeout
// expiry. SQLSTATE 57P05, severity FATAL — matches PostgreSQL's behavior of
// terminating the client session after emitting the error.
func NewIdleSessionTimeout() *PgDiagnostic {
	return NewPgError("FATAL", PgSSIdleSessionTimeout,
		"terminating connection due to idle-session timeout", "")
}

// NewAdminShutdown creates the PgDiagnostic that ends a client session because
// the server is shutting down. SQLSTATE 57P01, severity FATAL, with the message
// PostgreSQL sends when it terminates a backend.
func NewAdminShutdown() *PgDiagnostic {
	return NewPgError("FATAL", PgSSAdminShutdown,
		"terminating connection due to administrator command", "")
}

// NewReservedConnectionTerminated creates a PgDiagnostic for a reserved
// connection that was terminated before its in-flight work could continue or
// be concluded. This fires for several distinct, unrelated reasons — most
// commonly the reserved pool's own idle-connection reaper (see
// reserved.Pool's InactivityTimeout), but also an explicit kill, an ordinary
// release racing a lookup, or a planned-failover drain exceeding its grace
// period. The message deliberately does not name a specific cause: it isn't
// determinable at this call site, and naming the wrong one (e.g. blaming
// "planned failover" for what's actually a routine idle timeout) misleads
// whoever reads it during an incident.
//
// The multipooler raises this for any lost reservation: once the connection is
// gone it no longer knows what the reservation held. The multigateway does, and
// passes this error to the client only when the reservation held nothing but a
// transaction. SQLSTATE 40001 (serialization_failure) so clients and ORMs retry
// the transaction, which was rolled back with the connection. When the
// reservation also held session state a retry cannot restore, the multigateway
// ends the session with NewSessionStateLost instead.
//
// This is deliberately NOT MTF01: the connection is gone, so there is nothing
// to buffer or auto-retry inside the cluster — only the client can replay it.
func NewReservedConnectionTerminated(reservedConnID uint64) *PgDiagnostic {
	return NewPgError("ERROR", PgSSSerializationFailure,
		reservedConnectionTerminatedMessage,
		fmt.Sprintf("reserved connection %d was terminated", reservedConnID))
}

// NewSessionStateLost creates the PgDiagnostic that ends a client session whose
// reserved connection was lost while it held session state the client relies on
// (temp tables, session advisory locks, a seeded PRNG, WITH HOLD cursors, ...).
// The next statement would otherwise run on a fresh backend that has none of it,
// silently: a lock another session can now take, a temp table that no longer
// shadows a permanent one. A retry cannot bring that state back, so the session
// ends and the client reconnects. lostState names what was lost.
//
// SQLSTATE 57P01 (admin_shutdown), severity FATAL: what PostgreSQL sends when it
// terminates a backend, which drivers and poolers treat as a lost connection.
func NewSessionStateLost(lostState string) *PgDiagnostic {
	return NewPgError("FATAL", PgSSAdminShutdown,
		"terminating connection because the backend holding its session state was lost",
		"Lost session state: "+lostState+".")
}

const reservedConnectionTerminatedMessage = "reserved connection terminated; please retry"

// IsReservedConnectionTerminated reports whether err is the diagnostic built by
// NewReservedConnectionTerminated, i.e. the multipooler no longer holds the
// reserved connection the request named. It matches the SQLSTATE together with
// the message (which Multigres generates, so it is not localized): a bare 40001
// is also what PostgreSQL itself raises for a real serialization failure, and
// that one leaves the reservation intact.
func IsReservedConnectionTerminated(err error) bool {
	var diag *PgDiagnostic
	return errors.As(err, &diag) &&
		diag.Code == PgSSSerializationFailure &&
		diag.Message == reservedConnectionTerminatedMessage
}

// NewInTransactionBlock creates the PgDiagnostic for a statement that cannot
// run inside a transaction block, as PostgreSQL's PreventInTransactionBlock
// raises it. SQLSTATE 25001 (active_sql_transaction).
func NewInTransactionBlock(statement string) *PgDiagnostic {
	return NewPgError("ERROR", PgSSActiveTransaction,
		statement+" cannot run inside a transaction block", "")
}

// NewInPipeline creates the PgDiagnostic for a statement that cannot run
// inside a transaction block, sent after another statement of the same
// extended-protocol pipeline (before its Sync), as PostgreSQL's
// PreventInTransactionBlock raises it. SQLSTATE 25001 (active_sql_transaction).
func NewInPipeline(statement string) *PgDiagnostic {
	return NewPgError("ERROR", PgSSActiveTransaction,
		statement+" cannot be executed within a pipeline", "")
}

// NewAuthenticationTimeout creates a PgDiagnostic for an authentication_timeout
// expiry during the startup phase (SSLRequest, StartupMessage, or SCRAM
// exchange). SQLSTATE 08006 (connection_failure), severity FATAL — matches
// the way native PostgreSQL closes the connection when the timeout fires.
func NewAuthenticationTimeout() *PgDiagnostic {
	return NewPgError("FATAL", PgSSConnectionFailure,
		"canceling authentication due to timeout", "")
}

// MTError defines a Multigres-specific error code for conditions that have no
// PostgreSQL equivalent. Each instance is a template that produces a
// *PgDiagnostic via its New method. The ID is a 5-character code (e.g.
// "MTD01") placed in the SQLSTATE field, making MT errors directly
// identifiable by clients. For errors that have a real PostgreSQL SQLSTATE
// equivalent, use NewPgError instead.
type MTError struct {
	ID          string // e.g. "MTD01" — 5-char code used as the SQLSTATE
	Description string // long description, used as the Detail field
	Severity    string
	Format      string // fmt format string for message
}

// New builds a *PgDiagnostic from this error definition.
// The MT ID is placed in the SQLSTATE Code field and the Description
// is placed in the Detail field. If args are provided, the Format
// string is passed through fmt.Sprintf.
func (e *MTError) New(args ...any) *PgDiagnostic {
	msg := e.Format
	if len(args) != 0 {
		msg = fmt.Sprintf(e.Format, args...)
	}
	return &PgDiagnostic{
		MessageType: 'E',
		Severity:    e.Severity,
		Code:        e.ID,
		Message:     msg,
		Detail:      e.Description,
	}
}

// NewWithDetail builds a *PgDiagnostic from this error definition, using the
// provided detail string instead of the Description. This is useful for wrapper
// errors where the underlying error message should appear as the Detail field.
func (e *MTError) NewWithDetail(detail string, args ...any) *PgDiagnostic {
	d := e.New(args...)
	d.Detail = detail
	return d
}

var (
	MTD01 = &MTError{
		ID: "MTD01", Severity: "ERROR",
		Format:      "[BUG] %s",
		Description: "This error should not happen and is a bug. Please file an issue on GitHub: https://github.com/multigres/multigres/issues/new/choose.",
	}

	MTD02 = &MTError{
		ID: "MTD02", Severity: "ERROR",
		Format:      "pooler type mismatch: topology says %s but PostgreSQL is %s",
		Description: "The pooler type in the topology does not match the actual PostgreSQL role. This indicates the pooler is in an inconsistent state and requires intervention.",
	}

	MTD03 = &MTError{
		ID: "MTD03", Severity: "ERROR",
		Format:      "internal error",
		Description: "Internal proxy error.",
	}

	MTD04 = &MTError{
		ID: "MTD04", Severity: "ERROR",
		Format:      "parse failed",
		Description: "Extended query Parse could not be processed.",
	}

	MTD05 = &MTError{
		ID: "MTD05", Severity: "ERROR",
		Format:      "bind failed",
		Description: "Extended query Bind could not be processed.",
	}

	MTD06 = &MTError{
		ID: "MTD06", Severity: "ERROR",
		Format:      "describe failed",
		Description: "Extended query Describe could not be processed.",
	}

	MTD07 = &MTError{
		ID: "MTD07", Severity: "ERROR",
		Format:      "close failed",
		Description: "Extended query Close could not be processed.",
	}

	MTD08 = &MTError{
		ID: "MTD08", Severity: "ERROR",
		Format:      "sync failed",
		Description: "Extended query Sync could not be processed.",
	}

	MTE01 = &MTError{
		ID: "MTE01", Severity: "FATAL",
		Format:      "connection startup failed",
		Description: "Invalid startup message.",
	}

	MTB01 = &MTError{
		ID: "MTB01", Severity: "ERROR",
		Format:      "failover buffer full",
		Description: "The request was evicted because the failover buffer is at capacity. Retry the query.",
	}

	MTB02 = &MTError{
		ID: "MTB02", Severity: "ERROR",
		Format:      "failover buffer timeout",
		Description: "The request was evicted because the failover did not complete within the buffer window. Retry the query.",
	}

	MTB03 = &MTError{
		ID: "MTB03", Severity: "ERROR",
		Format:      "failover buffer shutting down",
		Description: "The request was evicted because the gateway is shutting down.",
	}

	// MTF01 is returned by multipooler when it refuses a new request because it
	// is not serving. A planned failover is only one of the reasons: a
	// suspected-divergence hold, an importing migration, a restarting postgres
	// and a disabled pooler all refuse through this same code. Build it with
	// NewNotServing so the message names which one, rather than leaving the
	// reader to assume a failover. The gateway's classifyError uses the code,
	// not the message, to trigger failover buffering for PRIMARY queries. Only
	// those are buffered and retried: a replica returning MTF01 for a
	// MODE_INCONSISTENT query is returned to the client as it is, so the
	// description promises no retry.
	MTF01 = &MTError{
		ID: "MTF01", Severity: "ERROR",
		Format:      "not accepting new queries",
		Description: "The pooler is not serving. The message names what is holding it; if this error reaches the client, retry the query.",
	}

	// MTF02 is returned by multipooler when its target is fenced: an operation
	// moving the target's data has closed it to new application work, before
	// any of the work ran. Unlike MTF01 there is no new leader to wait for:
	// the gateway waits until its sharding catalog snapshot no longer fences
	// the target, plans the statement again and retries it, with backoff while
	// the pooler has not caught up with that snapshot.
	MTF02 = &MTError{
		ID: "MTF02", Severity: "ERROR",
		Format:      "fenced: the target is closed to application traffic while an operation moves its data",
		Description: "The target was fenced by an operation moving its data. The query is retried automatically once the gateway sees the new routing; if this error reaches the client, retry the query.",
	}
	// MTF02Unread is retry-compatible with confirmed fences without implying one exists.
	MTF02Unread = &MTError{
		ID: MTF02.ID, Severity: "ERROR", Format: "admission fences have not yet been read",
		Description: "The primary cannot admit application traffic until it reads its fences. Retry the query.",
	}

	// MTF03 is returned by multipooler when a request was planned under an
	// older sharding catalog than the pooler knows: its target's plan_epoch
	// is lower than the plan_epoch of the newest catalog snapshot the pooler
	// applied, before any of the work ran. The gateway waits until its
	// snapshot's plan_epoch is past the one the request claimed, plans the
	// statement again and retries it. The code is the whole contract: the
	// pooler's plan_epoch in the message is for people and logs, and nothing
	// parses it.
	MTF03 = &MTError{
		ID: "MTF03", Severity: "ERROR",
		Format:      "statement planned under an older catalog: the pooler is at plan epoch %d",
		Description: "The statement was planned before a change to the sharding catalog that the pooler has already seen. The query is retried automatically once the gateway sees the change; if this error reaches the client, retry the query.",
	}

	// MTF04 is returned by multigateway when it has a sharding catalog but
	// has not loaded the database's first snapshot of it, and the snapshot
	// did not arrive within the wait window. Without the snapshot the gateway
	// does not know which tablegroup serves the statement's tables, and it
	// does not guess: nothing of the statement ran.
	MTF04 = &MTError{
		ID: "MTF04", Severity: "ERROR",
		Format:      "the sharding catalog of database %q is not loaded yet",
		Description: "The gateway has not loaded the database's sharding catalog yet, so it cannot tell which tablegroup serves the statement. Nothing ran. Retry the query.",
	}
)

// NewNotServing builds the MTF01 a multipooler query gate returns when it
// refuses a new request, with reason naming what is refusing it: a planned
// failover, a suspected-divergence hold, an importing migration, a restarting
// postgres. An empty reason leaves the bare message.
//
// The reason is for people reading logs and errors; nothing parses it, and the
// code alone decides whether the gateway buffers and retries. It exists because
// the gate fires for any non-serving status while the message used to assert a
// planned failover, which sent at least one investigation after a failover that
// never happened.
func NewNotServing(reason string) *PgDiagnostic {
	d := MTF01.New()
	if reason != "" {
		d.Message += ": " + reason
	}
	return d
}

// NewPgError creates a *PgDiagnostic with a real PostgreSQL SQLSTATE code.
// Use this for errors that should present as native PostgreSQL errors to clients
// (e.g., authentication failures, protocol violations, aborted transactions).
func NewPgError(severity, sqlState, message, detail string) *PgDiagnostic {
	return &PgDiagnostic{
		MessageType: 'E',
		Severity:    severity,
		Code:        sqlState,
		Message:     message,
		Detail:      detail,
	}
}

// NewParseError returns a *PgDiagnostic for a SQL parse/syntax failure, carrying
// SQLSTATE 42601 (syntax_error) — PostgreSQL's class for parse-stage errors. The
// parser produces these so a malformed statement surfaces to clients with the
// same SQLSTATE PostgreSQL itself would send, rather than an opaque internal
// error. This is the single source of truth for the parse-error SQLSTATE.
func NewParseError(message string) *PgDiagnostic {
	return NewPgError("ERROR", PgSSSyntaxError, message, "")
}

// NewParseErrorAt is NewParseError with a cursor position and an optional
// SQLSTATE. position is the 1-based character offset PostgreSQL reports in the
// ErrorResponse "P" field so clients (psql, ORMs) can render the caret under the
// offending token. A position of 0 is omitted from the wire message, matching
// NewParseError.
//
// sqlState overrides NewParseError's 42601 for the parse-stage errors
// PostgreSQL raises with an errcode of their own rather than through yyerror —
// e.g. 22025 (invalid_escape_sequence) for a malformed E'...' Unicode escape.
// Empty means the statement failed to parse in the ordinary way and keeps 42601.
func NewParseErrorAt(message string, position int32, sqlState string) *PgDiagnostic {
	d := NewParseError(message)
	d.Position = position
	if sqlState != "" {
		d.Code = sqlState
	}
	return d
}

// NewPgNotice creates a *PgDiagnostic that will be sent as a NoticeResponse
// ('N') rather than an ErrorResponse ('E'). Use this for non-fatal diagnostics
// (WARNING, NOTICE, INFO, LOG, DEBUG) that PostgreSQL surfaces alongside a
// successful CommandComplete — e.g., the WARNING emitted for `SET LOCAL`
// outside a transaction block.
func NewPgNotice(severity, sqlState, message, detail string) *PgDiagnostic {
	return &PgDiagnostic{
		MessageType: 'N',
		Severity:    severity,
		Code:        sqlState,
		Message:     message,
		Detail:      detail,
	}
}

// NewUnrecognizedParameter creates a PgDiagnostic for an unrecognized configuration
// parameter (SQLSTATE 42704 undefined_object). This matches PostgreSQL's error for
// SHOW/SET/RESET of unknown GUC parameters.
func NewUnrecognizedParameter(name string) *PgDiagnostic {
	return NewPgError("ERROR", PgSSUndefinedObject,
		fmt.Sprintf("unrecognized configuration parameter %q", name), "")
}

// NewInvalidPreparedStatementError creates a PgDiagnostic for a reference to
// a nonexistent prepared statement. SQLSTATE 26000 (invalid_sql_statement_name).
func NewInvalidPreparedStatementError(name string) *PgDiagnostic {
	return NewPgError("ERROR", PgSSInvalidSQLStatementName,
		fmt.Sprintf("prepared statement \"%s\" does not exist", name), "")
}

// NewWrongNumberOfParametersError creates a PgDiagnostic for an EXECUTE whose
// argument count does not match the prepared statement's parameter count.
// SQLSTATE 42601 (syntax_error), matching PostgreSQL's ExecuteQuery check.
func NewWrongNumberOfParametersError(name string, expected, got int) *PgDiagnostic {
	return NewPgError("ERROR", PgSSSyntaxError,
		fmt.Sprintf("wrong number of parameters for prepared statement \"%s\"", name),
		fmt.Sprintf("Expected %d parameters but got %d.", expected, got))
}

// NewInvalidPortalError creates a PgDiagnostic for a reference to
// a nonexistent portal. SQLSTATE 34000 (invalid_cursor_name).
func NewInvalidPortalError(name string) *PgDiagnostic {
	return NewPgError("ERROR", PgSSInvalidCursorName,
		fmt.Sprintf("portal \"%s\" does not exist", name), "")
}

// NewDuplicatePreparedStatementError creates a PgDiagnostic for a PREPARE
// that reuses an existing statement name. SQLSTATE 42P05.
func NewDuplicatePreparedStatementError(name string) *PgDiagnostic {
	return NewPgError("ERROR", PgSSDuplicatePreparedStmt,
		fmt.Sprintf("prepared statement \"%s\" already exists", name), "")
}

// IsErrorCode checks whether err (or a wrapped cause) is a *PgDiagnostic
// whose SQLSTATE Code matches any of the provided codes.
func IsErrorCode(err error, codes ...string) bool {
	if err == nil {
		return false
	}
	var diag *PgDiagnostic
	if errors.As(err, &diag) {
		return slices.Contains(codes, diag.Code)
	}
	return false
}
