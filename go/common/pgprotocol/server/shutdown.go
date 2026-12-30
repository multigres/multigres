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
	"context"
	"errors"
	"sync"
	"time"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/pgprotocol/protocol"
)

// ShutdownNoticeGrace is how long Listener.Shutdown waits, once its ctx has
// ended, for the sessions still open to receive their admin_shutdown error
// and clean up before it closes their sockets.
const ShutdownNoticeGrace = time.Second

// shutdownNoticeWriteTimeout bounds writing the admin_shutdown error to a
// client that doesn't read.
const shutdownNoticeWriteTimeout = 5 * time.Second

// errAdminShutdown ends a session because the listener is shutting down. It is
// also the cancel cause of the backend work Shutdown interrupts.
var errAdminShutdown = mterrors.NewAdminShutdown()

// readDeadlinePassed makes a blocked or future read return a timeout at once.
var readDeadlinePassed = time.Unix(1, 0)

// sessionDrain is the part of a connection's state that Listener.Shutdown
// shares with the connection's own goroutine. Only that goroutine writes the
// admin_shutdown error, so it can't land inside another message. Shutdown sets
// a flag here and wakes the goroutine if it is blocked in a read.
type sessionDrain struct {
	mu sync.Mutex

	// inCommandLoop is true once startup is done and the command loop reads
	// from the socket. Before that, and on a replication connection, there is
	// no command loop to end the session.
	inCommandLoop bool

	// idle is true while the command loop waits for a new command outside a
	// transaction.
	idle bool

	// draining ends the session the next time it is idle.
	draining bool

	// terminating ends the session at its next read, idle or not.
	terminating bool

	// opCtx and opCancel are created by operationContext.
	opOnce   sync.Once
	opCtx    context.Context
	opCancel context.CancelCauseFunc
}

// operationContext returns the context for handler calls that can wait on a
// backend. It ends with the connection's context, or earlier, with
// errAdminShutdown as its cause, when terminateSession ends the session. The
// connection's own context stays usable then, for cleaning up the session.
func (c *Conn) operationContext() context.Context {
	c.drain.opOnce.Do(func() {
		c.drain.opCtx, c.drain.opCancel = context.WithCancelCause(c.ctx)
	})
	return c.drain.opCtx
}

// shutdownError returns errAdminShutdown in place of err, the error of a call
// made with operationContext, if terminateSession has interrupted the session.
func (c *Conn) shutdownError(err error) error {
	if err == nil || fatalDiagnostic(err) != nil {
		return err
	}
	if errors.Is(context.Cause(c.operationContext()), errAdminShutdown) {
		return errAdminShutdown
	}
	return err
}

// enterCommandLoop records that the command loop now owns the socket's reads.
func (c *Conn) enterCommandLoop() {
	c.drain.mu.Lock()
	defer c.drain.mu.Unlock()
	c.drain.inCommandLoop = true
}

// beginMessageWait is called before each read of a message type. It reports
// whether the session must end instead of reading, and otherwise whether it
// armed idle_session_timeout for the read.
func (c *Conn) beginMessageWait(waitingForCommand bool) (idleTimeoutArmed, end bool, err error) {
	c.drain.mu.Lock()
	defer c.drain.mu.Unlock()

	idle := waitingForCommand && c.txnStatus == protocol.TxnStatusIdle
	if c.drain.terminating || (c.drain.draining && idle) {
		return false, true, nil
	}
	idleTimeoutArmed, err = c.armIdleSessionTimeout(waitingForCommand)
	c.drain.idle = idle && err == nil
	return idleTimeoutArmed, false, err
}

// endMessageWait is called after each read of a message type, with the read's
// error. It reports whether the session must end because of the shutdown. If a
// message arrived first, the message is still served, so endMessageWait clears
// the read deadline that idle_session_timeout or the shutdown set.
func (c *Conn) endMessageWait(idleTimeoutArmed bool, readErr error) (end bool, err error) {
	c.drain.mu.Lock()
	defer c.drain.mu.Unlock()

	woken := c.drain.terminating || (c.drain.draining && c.drain.idle)
	c.drain.idle = false
	if readErr != nil {
		return woken && isNetTimeout(readErr), nil
	}
	// A terminating session keeps its deadline: any later read must fail.
	if (idleTimeoutArmed || woken) && !c.drain.terminating {
		return false, c.conn.SetReadDeadline(time.Time{})
	}
	return false, nil
}

// interruptedByShutdown reports whether err is a read that terminateSession
// interrupted partway through a message.
func (c *Conn) interruptedByShutdown(err error) bool {
	if !isNetTimeout(err) {
		return false
	}
	c.drain.mu.Lock()
	defer c.drain.mu.Unlock()
	return c.drain.terminating
}

// drainSession asks the session to end once it is idle outside a transaction,
// which is at once if it already is.
func (c *Conn) drainSession() {
	c.drain.mu.Lock()
	defer c.drain.mu.Unlock()
	c.drain.draining = true
	if c.drain.idle {
		_ = c.conn.SetReadDeadline(readDeadlinePassed)
	}
}

// terminateSession ends the session now: it cancels the work waiting on a
// backend and interrupts any read. It returns false if the connection has no
// command loop to end it, so the caller has to close the socket.
func (c *Conn) terminateSession() bool {
	c.drain.mu.Lock()
	defer c.drain.mu.Unlock()
	if !c.drain.inCommandLoop {
		return false
	}
	c.drain.draining = true
	c.drain.terminating = true
	// Cancel before interrupting the read, so that a statement whose read
	// fails finds the reason in its context.
	c.operationContext()
	c.drain.opCancel(errAdminShutdown)
	_ = c.conn.SetReadDeadline(readDeadlinePassed)
	return true
}

// sendAdminShutdown sends the FATAL that PostgreSQL sends when it shuts down.
// The caller then closes the connection. Write errors are ignored because the
// session is ending either way.
func (c *Conn) sendAdminShutdown() {
	c.logger.Debug("listener is shutting down; closing connection")
	_ = c.conn.SetWriteDeadline(time.Now().Add(shutdownNoticeWriteTimeout))
	c.startWriterBuffering()
	_ = c.writePgDiagnosticResponse(protocol.MsgErrorResponse, errAdminShutdown)
	_ = c.endWriterBuffering()
}
