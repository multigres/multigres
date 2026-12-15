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

package server

import (
	"bufio"
	"bytes"
	"context"
	"testing"

	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
	"github.com/multigres/multigres/go/common/sqltypes"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// peekTestHandler wraps testHandler, recording the PipelineContinues value
// observed inside each HandleExecute call and the BatchErrored value observed
// inside each HandleSync call.
type peekTestHandler struct {
	testHandler

	executedPortals  []string
	continues        []bool
	syncBatchErrored []bool
}

func (h *peekTestHandler) HandleExecute(ctx context.Context, conn *Conn, portalName string, maxRows int32, includeDescribe bool, callback func(ctx context.Context, result *sqltypes.Result) error) error {
	h.executedPortals = append(h.executedPortals, portalName)
	h.continues = append(h.continues, conn.PipelineContinues())
	return h.testHandler.HandleExecute(ctx, conn, portalName, maxRows, includeDescribe, callback)
}

func (h *peekTestHandler) HandleSync(ctx context.Context, conn *Conn) error {
	h.syncBatchErrored = append(h.syncBatchErrored, conn.BatchErrored())
	return h.testHandler.HandleSync(ctx, conn)
}

func writeTestExecuteMessage(buf *bytes.Buffer, portal string) {
	buf.WriteByte(protocol.MsgExecute)
	writeTestInt32(buf, int32(4+len(portal)+1+4))
	writeTestString(buf, portal)
	writeTestInt32(buf, 0) // maxRows
}

func writeTestSyncMessage(buf *bytes.Buffer) {
	buf.WriteByte(protocol.MsgSync)
	writeTestInt32(buf, 4)
}

// TestExecutePipelinePeek: with the whole batch buffered (one client write),
// each Execute runs on receipt and the handler observes whether the pipeline
// continues past it — true for an Execute followed by another Execute, false
// for the one whose next buffered byte is Sync.
func TestExecutePipelinePeek(t *testing.T) {
	var readBuf, writeBuf bytes.Buffer
	handler := &peekTestHandler{}
	conn := createExtendedQueryTestConn(t, &readBuf, &writeBuf, handler)

	writeTestExecuteMessage(&readBuf, "p1")
	writeTestExecuteMessage(&readBuf, "p2")
	writeTestSyncMessage(&readBuf)

	conn.startWriterBuffering()

	// Execute p1: runs on receipt, peek sees the buffered Execute p2.
	msgType, err := conn.ReadMessageType()
	require.NoError(t, err)
	require.NoError(t, conn.handleMessage(msgType))
	assert.Equal(t, []string{"p1"}, handler.executedPortals, "Execute must run on receipt")

	// Execute p2: peek sees the buffered Sync.
	msgType, err = conn.ReadMessageType()
	require.NoError(t, err)
	require.NoError(t, conn.handleMessage(msgType))

	// Sync: ReadyForQuery.
	msgType, err = conn.ReadMessageType()
	require.NoError(t, err)
	require.NoError(t, conn.handleMessage(msgType))
	require.NoError(t, conn.endWriterBuffering())

	assert.Equal(t, []string{"p1", "p2"}, handler.executedPortals)
	assert.Equal(t, []bool{true, false}, handler.continues,
		"p1 must see the pipeline continuing, p2 must see it ending at Sync")
	assert.False(t, conn.PipelineContinues(), "flag must not leak past the dispatch")

	// Wire order: p1's frames, p2's frames, ReadyForQuery last.
	var got []byte
	for writeBuf.Len() > 0 {
		frameType, _, _ := readMessageTypeAndLength(t, &writeBuf)
		got = append(got, frameType)
	}
	require.NotEmpty(t, got)
	assert.Equal(t, byte(protocol.MsgReadyForQuery), got[len(got)-1])
}

// TestExecutePeekSingleStatementKeepsAutocommitPath: the common
// Parse/Bind/Execute/Sync cycle arrives in one write, so the peek sees the
// buffered Sync and the Execute reports the pipeline as NOT continuing — the
// handler keeps the autocommit fast path.
func TestExecutePeekSingleStatementKeepsAutocommitPath(t *testing.T) {
	var readBuf, writeBuf bytes.Buffer
	handler := &peekTestHandler{}
	conn := createExtendedQueryTestConn(t, &readBuf, &writeBuf, handler)

	writeTestExecuteMessage(&readBuf, "p1")
	writeTestSyncMessage(&readBuf)

	conn.startWriterBuffering()
	for range 2 {
		msgType, err := conn.ReadMessageType()
		require.NoError(t, err)
		require.NoError(t, conn.handleMessage(msgType))
	}
	require.NoError(t, conn.endWriterBuffering())

	assert.Equal(t, []string{"p1"}, handler.executedPortals)
	assert.Equal(t, []bool{false}, handler.continues,
		"a buffered Sync proves the statement is the last of its batch")
}

// TestExecutePeekFlushContinues: Flush is not Sync, so an Execute whose next
// buffered byte is Flush reports the pipeline as continuing (PostgreSQL keeps
// the implicit transaction open across Flush), and its buffered reply is
// flushed to the client.
func TestExecutePeekFlushContinues(t *testing.T) {
	var readBuf, writeBuf bytes.Buffer
	handler := &peekTestHandler{}
	conn := createExtendedQueryTestConn(t, &readBuf, &writeBuf, handler)

	writeTestExecuteMessage(&readBuf, "p1")
	readBuf.WriteByte(protocol.MsgFlush)
	writeTestInt32(&readBuf, 4)

	conn.startWriterBuffering()
	for range 2 {
		msgType, err := conn.ReadMessageType()
		require.NoError(t, err)
		require.NoError(t, conn.handleMessage(msgType))
	}

	assert.Equal(t, []string{"p1"}, handler.executedPortals)
	assert.Equal(t, []bool{true}, handler.continues,
		"Flush keeps the pipeline open; only Sync ends it")
	assert.Positive(t, writeBuf.Len(), "Flush must push the buffered Execute reply to the client")
}

// TestExecutePeekUnknowableDefaultsToContinuing: when no byte of the next
// message has arrived by the time the Execute is processed, the peek cannot
// know whether the pipeline continues and must report true — the safe
// default, under which the handler commits at Sync exactly as PostgreSQL
// does. The late-arriving Sync then concludes the batch normally.
func TestExecutePeekUnknowableDefaultsToContinuing(t *testing.T) {
	var readBuf, writeBuf bytes.Buffer
	handler := &peekTestHandler{}
	conn := createExtendedQueryTestConn(t, &readBuf, &writeBuf, handler)

	// Only the Execute is written; the reader drains it fully, so the peek
	// finds nothing buffered.
	writeTestExecuteMessage(&readBuf, "p1")

	conn.startWriterBuffering()
	msgType, err := conn.ReadMessageType()
	require.NoError(t, err)
	require.NoError(t, conn.handleMessage(msgType))

	assert.Equal(t, []string{"p1"}, handler.executedPortals, "Execute must run on receipt even when the peek is blind")
	assert.Equal(t, []bool{true}, handler.continues,
		"an unknowable next message must default to a continuing pipeline")

	// The Sync arrives later and concludes the batch as usual.
	writeTestSyncMessage(&readBuf)
	msgType, err = conn.ReadMessageType()
	require.NoError(t, err)
	require.NoError(t, conn.handleMessage(msgType))
	require.NoError(t, conn.endWriterBuffering())

	var got []byte
	for writeBuf.Len() > 0 {
		frameType, _, _ := readMessageTypeAndLength(t, &writeBuf)
		got = append(got, frameType)
	}
	require.NotEmpty(t, got)
	assert.Equal(t, byte(protocol.MsgReadyForQuery), got[len(got)-1])
}

// TestExecutePeekErrorEntersDrainMode: a query error in an Execute writes
// ErrorResponse and drains the batch; BatchErrored outlives the drain flag
// (which Sync clears before dispatch) so the handler can still tell at Sync
// that the batch failed.
func TestExecutePeekErrorEntersDrainMode(t *testing.T) {
	var readBuf, writeBuf bytes.Buffer
	closeInvoked := false
	handler := &peekTestHandler{}
	handler.executeFunc = func(ctx context.Context, conn *Conn, portalName string, maxRows int32, callback func(ctx context.Context, result *sqltypes.Result) error) error {
		return assert.AnError
	}
	handler.closeFunc = func(ctx context.Context, conn *Conn, typ byte, name string) error {
		closeInvoked = true
		return nil
	}
	conn := createExtendedQueryTestConn(t, &readBuf, &writeBuf, handler)

	writeTestExecuteMessage(&readBuf, "p1")
	// Close 'C' follows the failing Execute and must be discarded by drain
	// mode, not dispatched.
	readBuf.WriteByte(protocol.MsgClose)
	writeTestInt32(&readBuf, int32(4+1+1))
	readBuf.WriteByte('S')
	writeTestString(&readBuf, "")
	writeTestSyncMessage(&readBuf)

	conn.startWriterBuffering()
	for i := range 3 {
		msgType, err := conn.ReadMessageType()
		require.NoError(t, err, "iter %d", i)
		require.NoError(t, conn.handleMessage(msgType), "iter %d", i)
	}
	require.NoError(t, conn.endWriterBuffering())

	assert.Equal(t, []string{"p1"}, handler.executedPortals)
	assert.False(t, closeInvoked, "messages after the failing Execute must be drained, not dispatched")
	assert.True(t, conn.BatchErrored(), "BatchErrored must survive until the serve loop's batch boundary")

	var got []byte
	for writeBuf.Len() > 0 {
		frameType, _, _ := readMessageTypeAndLength(t, &writeBuf)
		got = append(got, frameType)
	}
	assert.Equal(t, []byte{protocol.MsgErrorResponse, protocol.MsgReadyForQuery}, got)
}

// TestMalformedSyncStillConcludesBatch: a Sync with a non-empty body is a
// protocol violation, but it is still the batch's conclusion — the handler's
// HandleSync must run with BatchErrored set, so an implicit pipeline
// transaction rolls back instead of surviving for a later Sync to commit.
func TestMalformedSyncStillConcludesBatch(t *testing.T) {
	var readBuf, writeBuf bytes.Buffer
	handler := &peekTestHandler{}
	conn := createExtendedQueryTestConn(t, &readBuf, &writeBuf, handler)

	writeTestExecuteMessage(&readBuf, "p1")
	// Sync with a 1-byte body: malformed.
	readBuf.WriteByte(protocol.MsgSync)
	writeTestInt32(&readBuf, 5)
	readBuf.WriteByte('x')

	conn.startWriterBuffering()
	for i := range 2 {
		msgType, err := conn.ReadMessageType()
		require.NoError(t, err, "iter %d", i)
		require.NoError(t, conn.handleMessage(msgType), "iter %d", i)
	}
	require.NoError(t, conn.endWriterBuffering())

	require.Equal(t, []bool{true}, handler.syncBatchErrored,
		"HandleSync must run for a malformed Sync and see the batch errored")

	var got []byte
	for writeBuf.Len() > 0 {
		frameType, _, _ := readMessageTypeAndLength(t, &writeBuf)
		got = append(got, frameType)
	}
	require.NotEmpty(t, got)
	assert.Contains(t, got, byte(protocol.MsgErrorResponse))
	assert.Equal(t, byte(protocol.MsgReadyForQuery), got[len(got)-1])
}

func writeTestCloseMessage(buf *bytes.Buffer, typ byte, name string) {
	buf.WriteByte(protocol.MsgClose)
	writeTestInt32(buf, int32(4+1+len(name)+1))
	buf.WriteByte(typ)
	writeTestString(buf, name)
}

// TestExecutePeekCloseBeforeSyncTakesTransactionPath: the peek autocommits
// only when the next buffered frame is a complete, valid Sync. A Close between
// the Execute and the Sync — the Execute+Close+Sync shape some drivers send —
// takes the transaction path: the Close's contents have not been validated
// yet (an invalid Close aborts the implicit transaction in PostgreSQL, rolling
// the Execute back), so committing at Execute could commit work PostgreSQL
// would discard. The statement commits at Sync instead, which is always
// correct; the Close is still dispatched normally.
func TestExecutePeekCloseBeforeSyncTakesTransactionPath(t *testing.T) {
	var readBuf, writeBuf bytes.Buffer
	closeInvoked := false
	handler := &peekTestHandler{}
	handler.closeFunc = func(ctx context.Context, conn *Conn, typ byte, name string) error {
		closeInvoked = true
		return nil
	}
	conn := createExtendedQueryTestConn(t, &readBuf, &writeBuf, handler)

	writeTestExecuteMessage(&readBuf, "p1")
	writeTestCloseMessage(&readBuf, 'S', "stmt1")
	writeTestSyncMessage(&readBuf)

	conn.startWriterBuffering()
	for i := range 3 {
		msgType, err := conn.ReadMessageType()
		require.NoError(t, err, "iter %d", i)
		require.NoError(t, conn.handleMessage(msgType), "iter %d", i)
	}
	require.NoError(t, conn.endWriterBuffering())

	assert.Equal(t, []string{"p1"}, handler.executedPortals)
	assert.Equal(t, []bool{true}, handler.continues,
		"a buffered Close before the Sync must keep the Execute on the commit-at-Sync path")
	assert.True(t, closeInvoked, "the Close must still be dispatched normally")

	var got []byte
	for writeBuf.Len() > 0 {
		frameType, _, _ := readMessageTypeAndLength(t, &writeBuf)
		got = append(got, frameType)
	}
	require.NotEmpty(t, got)
	assert.Equal(t, byte(protocol.MsgReadyForQuery), got[len(got)-1])
}

// TestExecutePeekFlushBeforeSyncTakesTransactionPath: unlike Close, a
// buffered Flush between Execute and Sync keeps the transaction path even
// though the Sync is visible behind it. Flush delivers the statement's
// replies before Sync, and PostgreSQL has not committed at that point —
// committing at Execute would make work durable that PostgreSQL would still
// discard if the client stopped before Sync.
func TestExecutePeekFlushBeforeSyncTakesTransactionPath(t *testing.T) {
	var readBuf, writeBuf bytes.Buffer
	handler := &peekTestHandler{}
	conn := createExtendedQueryTestConn(t, &readBuf, &writeBuf, handler)

	writeTestExecuteMessage(&readBuf, "p1")
	readBuf.WriteByte(protocol.MsgFlush)
	writeTestInt32(&readBuf, 4)
	writeTestSyncMessage(&readBuf)

	conn.startWriterBuffering()
	for i := range 3 {
		msgType, err := conn.ReadMessageType()
		require.NoError(t, err, "iter %d", i)
		require.NoError(t, conn.handleMessage(msgType), "iter %d", i)
	}
	require.NoError(t, conn.endWriterBuffering())

	assert.Equal(t, []string{"p1"}, handler.executedPortals)
	assert.Equal(t, []bool{true}, handler.continues,
		"a Flush before Sync must keep the statement on the commit-at-Sync path")
}

// TestPeekPipelineContinuesEdgeCases drives peekPipelineContinues directly
// over crafted buffer contents, pinning the strict rule: autocommit only when
// the next buffered frame is a complete, valid Sync ('S' with length exactly
// 4); everything else — partial frames, malformed Sync lengths, Close, Flush —
// takes the commit-at-Sync path. Also pins the test-only setters' roundtrip.
func TestPeekPipelineContinuesEdgeCases(t *testing.T) {
	peekConn := func(data []byte) *Conn {
		r := bufio.NewReader(bytes.NewReader(data))
		if len(data) > 0 {
			_, err := r.Peek(1) // prime bufio's buffer with everything available
			require.NoError(t, err)
		}
		return &Conn{bufferedReader: r}
	}
	closeMsg := func(body []byte) []byte {
		out := []byte{protocol.MsgClose, 0, 0, 0, byte(4 + len(body))}
		return append(out, body...)
	}

	cases := []struct {
		name string
		data []byte
		want bool
	}{
		{"empty buffer: unknowable", nil, true},
		{"complete valid sync: last statement", []byte{protocol.MsgSync, 0, 0, 0, 4}, false},
		{"partial sync header: unknowable (client could disconnect before completing it)", []byte{protocol.MsgSync, 0, 0}, true},
		{"sync type byte alone: unknowable", []byte{protocol.MsgSync}, true},
		{"malformed sync length: aborts in PostgreSQL, must not autocommit", []byte{protocol.MsgSync, 0, 0, 0, 5, 'x'}, true},
		{"execute next: continues", []byte{protocol.MsgExecute, 0, 0, 0, 9}, true},
		{"flush next: continues (replies flushed before commit)", []byte{protocol.MsgFlush, 0, 0, 0, 4, protocol.MsgSync, 0, 0, 0, 4}, true},
		{"close then sync: transaction path (close contents unvalidated)", append(closeMsg([]byte{'S', 0}), protocol.MsgSync, 0, 0, 0, 4), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, peekConn(tc.data).peekPipelineContinues())
		})
	}

	// The test-only setters exist for handler tests in other packages; pin
	// their roundtrip here.
	c := &Conn{}
	c.SetPipelineContinuesForTest(true)
	assert.True(t, c.PipelineContinues())
	c.SetPipelineContinuesForTest(false)
	assert.False(t, c.PipelineContinues())
	c.SetBatchErroredForTest(true)
	assert.True(t, c.BatchErrored())
	c.SetBatchErroredForTest(false)
	assert.False(t, c.BatchErrored())
}

// TestSyncHandlerErrorWritesPreservedError: an error from HandleSync (e.g. the
// implicit pipeline transaction's COMMIT failing) is written as ErrorResponse
// before ReadyForQuery, preserving the PostgreSQL diagnostic.
func TestSyncHandlerErrorWritesPreservedError(t *testing.T) {
	var readBuf, writeBuf bytes.Buffer
	handler := &peekTestHandler{}
	handler.syncFunc = func(ctx context.Context, conn *Conn) error {
		return assert.AnError
	}
	conn := createExtendedQueryTestConn(t, &readBuf, &writeBuf, handler)

	writeTestSyncMessage(&readBuf)
	conn.startWriterBuffering()
	msgType, err := conn.ReadMessageType()
	require.NoError(t, err)
	require.NoError(t, conn.handleMessage(msgType))
	require.NoError(t, conn.endWriterBuffering())

	var got []byte
	for writeBuf.Len() > 0 {
		frameType, _, _ := readMessageTypeAndLength(t, &writeBuf)
		got = append(got, frameType)
	}
	assert.Equal(t, []byte{protocol.MsgErrorResponse, protocol.MsgReadyForQuery}, got)
}

// TestMalformedSyncReportsHandlerError: when HandleSync fails during a
// malformed Sync's conclusion, both the protocol violation and the handler's
// error are written before ReadyForQuery.
func TestMalformedSyncReportsHandlerError(t *testing.T) {
	var readBuf, writeBuf bytes.Buffer
	handler := &peekTestHandler{}
	handler.syncFunc = func(ctx context.Context, conn *Conn) error {
		return assert.AnError
	}
	conn := createExtendedQueryTestConn(t, &readBuf, &writeBuf, handler)

	readBuf.WriteByte(protocol.MsgSync)
	writeTestInt32(&readBuf, 5)
	readBuf.WriteByte('x')

	conn.startWriterBuffering()
	msgType, err := conn.ReadMessageType()
	require.NoError(t, err)
	require.NoError(t, conn.handleMessage(msgType))
	require.NoError(t, conn.endWriterBuffering())

	require.Equal(t, []bool{true}, handler.syncBatchErrored)
	var got []byte
	for writeBuf.Len() > 0 {
		frameType, _, _ := readMessageTypeAndLength(t, &writeBuf)
		got = append(got, frameType)
	}
	assert.Equal(t, []byte{protocol.MsgErrorResponse, protocol.MsgErrorResponse, protocol.MsgReadyForQuery}, got)
}
