// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pgbackrestd

import (
	"context"
	"net"
	"os"
	"strconv"
	"time"
)

func (s *Server) superviseServer(ctx context.Context) {
	minDelay := s.retry
	delay := minDelay
	for ctx.Err() == nil {
		s.pgMu.Lock()
		if resumed := s.pgResume; resumed != nil {
			s.pgMu.Unlock()
			select {
			case <-resumed:
			case <-ctx.Done():
			}
			delay = minDelay
			continue
		}
		childCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		s.pgCancel, s.pgDone = cancel, done
		s.pgMu.Unlock()

		began := time.Now()
		s.servePG(childCtx)
		crashed := childCtx.Err() == nil
		cancel()
		s.pgMu.Lock()
		s.pgCancel, s.pgDone = nil, nil
		close(done)
		s.pgMu.Unlock()
		if crashed {
			s.logger.WarnContext(ctx, "pgBackRest TLS server exited; retrying")
		}
		if time.Since(began) > 10*time.Second {
			delay = minDelay
		}
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
		delay = min(2*delay, 5*time.Second)
	}
}

func (s *Server) servePG(ctx context.Context) {
	// Remote backup workers can open a local PostgreSQL connection.
	if err := s.cfg.writePgpass(); err != nil {
		s.logger.ErrorContext(ctx, "cannot start pgBackRest TLS server", "error", err)
		return
	}
	cmd, err := s.child(ctx, "server", nil)
	if err != nil {
		s.logger.ErrorContext(ctx, "cannot start pgBackRest TLS server", "error", err)
		return
	}
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		s.logger.ErrorContext(ctx, "cannot start pgBackRest TLS server", "error", err)
		return
	}
	pid := cmd.Process.Pid
	s.pgMu.Lock()
	s.pgPID = pid
	s.pgMu.Unlock()
	exit := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exit) }()
	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(s.cfg.serverPort()))
	for ctx.Err() == nil {
		select {
		case <-exit:
			goto stopped
		case <-time.After(50 * time.Millisecond):
		}
		d := net.Dialer{Timeout: 50 * time.Millisecond}
		if conn, err := d.DialContext(ctx, "tcp", address); err == nil {
			_ = conn.Close()
			s.pgUp.Store(true)
			break
		}
	}
	<-exit
stopped:
	s.pgUp.Store(false)
	s.killGroup(ctx, pid)
	s.pgMu.Lock()
	s.pgPID = 0
	s.pgMu.Unlock()
}

// pauseServer prevents a restart and waits for the server and its workers.
func (s *Server) pauseServer(ctx context.Context) (func(), error) {
	s.pgMu.Lock()
	resumed := make(chan struct{})
	s.pgResume = resumed
	done := s.pgDone
	if s.pgCancel != nil {
		s.pgCancel()
	}
	s.pgMu.Unlock()
	resume := func() { s.pgMu.Lock(); close(resumed); s.pgResume = nil; s.pgMu.Unlock() }
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			resume()
			return nil, ctx.Err()
		}
	}
	return resume, nil
}
