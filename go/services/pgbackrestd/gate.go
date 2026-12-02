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
	"errors"
	"maps"
	"slices"
	"time"

	"connectrpc.com/connect"

	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

type request struct {
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}
	command pb.Command
	id      string
}

func unavailable(msg string) error { return connect.NewError(connect.CodeUnavailable, errors.New(msg)) }

func (s *Server) admit(ctx context.Context, cmd pb.Command, id string, exclusive bool) (*request, error) {
	if cmd == pb.Command_COMMAND_RESTORE && s.beforeAdmit != nil {
		s.beforeAdmit()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.segment == 0 {
		return nil, unavailable("not configured")
	}
	if s.exclusive {
		return nil, unavailable("exclusive command in progress")
	}
	if id != "" && id != s.ticket {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("restore ticket is not current"))
	}
	if exclusive {
		// Repository commands can wait for new WAL pushes. Only WAL handlers
		// (COMMAND_UNSPECIFIED) can drain after WAL admission closes.
		for other := range s.live {
			if other.command != pb.Command_COMMAND_UNSPECIFIED {
				return nil, unavailable("repository command in progress")
			}
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	r := &request{ctx: ctx, cancel: cancel, done: make(chan struct{}), command: cmd, id: id}
	if id != "" {
		s.ticket = ""
		s.restore = r
	}
	s.exclusive = exclusive
	s.live[r] = struct{}{}
	return r, nil
}

func (s *Server) activeRequests() []*request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Collect(maps.Keys(s.live))
}

func (s *Server) drain(r *request) error {
	ctx, cancel := context.WithTimeout(r.ctx, 60*time.Second)
	defer cancel()
	for _, other := range s.activeRequests() {
		if other == r {
			continue
		}
		select {
		case <-other.done:
		case <-ctx.Done():
			return unavailable("exclusive command could not drain requests")
		}
	}
	return nil
}

func (s *Server) finish(r *request, exclusive bool, code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r == s.restore {
		switch {
		case code == 0:
			s.lastID, s.outcome = r.id, pb.RestoreOutcome_RESTORE_OUTCOME_SUCCEEDED
		case r.ctx.Err() != nil:
			s.lastID, s.outcome = r.id, pb.RestoreOutcome_RESTORE_OUTCOME_ABORTED
		default:
			s.lastID, s.outcome = r.id, pb.RestoreOutcome_RESTORE_OUTCOME_FAILED
		}
		s.restore = nil
		s.ticket = newTicket()
	}
	if exclusive {
		s.exclusive = false
	}
	delete(s.live, r)
	r.cancel()
	close(r.done)
}

// A cancelled transport can return before the server has killed its child.
func (s *Server) awaitCancelled(r *request) error {
	ctx, cancel := context.WithTimeout(r.ctx, 15*time.Second)
	defer cancel()
	for _, other := range s.activeRequests() {
		if other == r || other.ctx.Err() == nil {
			continue
		}
		select {
		case <-other.done:
		case <-ctx.Done():
			return unavailable("cancelled pgBackRest request has not settled")
		}
	}
	return nil
}
