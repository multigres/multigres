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
	"crypto/rand"
	"encoding/hex"

	"connectrpc.com/connect"

	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

func newTicket() string {
	var id [16]byte
	_, _ = rand.Read(id[:]) // crypto/rand terminates the process on entropy failure.
	return hex.EncodeToString(id[:])
}

func (s *Server) Abort(ctx context.Context, req *connect.Request[pb.AbortRequest]) (*connect.Response[pb.AbortResponse], error) {
	id := req.Msg.GetRestoreId()
	if !validRestoreID(id) {
		return nil, rejectArg("restore_id", "invalid restore ticket")
	}
	s.mu.Lock()
	active := s.restore
	if id == s.ticket {
		s.ticket = newTicket()
	}
	if active != nil && active.id == id {
		active.cancel()
	} else {
		active = nil
	}
	s.mu.Unlock()
	if active != nil {
		select {
		case <-active.done:
		case <-ctx.Done():
			return nil, contextRPCError(ctx.Err())
		}
	}
	return connect.NewResponse(&pb.AbortResponse{}), nil
}
