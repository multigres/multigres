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

package pgbackrestd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"time"

	"golang.org/x/sys/unix"

	"github.com/multigres/multigres/go/common/backup"
)

type (
	deleteKey      struct{ Instance, Run string }
	deletePipes    struct{ stop, proof *os.File }
	deletePipesKey struct{}
)

type registeredDelete struct {
	key     deleteKey
	pipes   deletePipes
	started bool
}

func (p deletePipes) close() { _ = p.stop.Close(); _ = p.proof.Close() }
func (p deletePipes) quiet() { _, _ = p.proof.Write([]byte{backup.DeleteQuiet}) }

// restoreDeleteRegistration is called only after acquiring worker ownership.
// The old owner and its children were positively retired by that acquisition;
// a fresh StateDir or a different instance UUID is not proof of retirement.
func (s *Server) restoreDeleteRegistration() error {
	raw, err := os.ReadFile(s.cfg.stateSub("delete-registration"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, &s.retiredDelete)
}

func (s *Server) registerDelete(key deleteKey, pipes deletePipes) bool {
	s.deleteMu.Lock()
	defer s.deleteMu.Unlock()
	if key.Instance != s.incarnation || s.deleteRegistrationClosed || s.deleteEntry != nil || s.restartReason.Load() != nil || s.deleteLatched() || key == s.retiredDelete {
		return false
	}
	if key.Run == "" || len(key.Run) > 100 {
		return false
	}
	raw, err := json.Marshal(key)
	if err != nil || privateWrite(s.cfg.stateSub("delete-registration"), raw) != nil {
		return false
	}
	s.deleteEntry = &registeredDelete{key: key, pipes: pipes}
	return true
}

func (s *Server) acceptDeleteRegistration(conn *net.UnixConn) {
	defer conn.Close()
	instance, run, stop, proof, err := backup.ReceiveDeleteLifetime(conn)
	if err != nil {
		return
	}
	pipes := deletePipes{stop, proof}
	if !s.registerDelete(deleteKey{instance, run}, pipes) {
		pipes.close()
		return
	}
	// An offer whose acknowledgement is lost must not occupy the slot.
	fd, err := unix.FcntlInt(stop.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		s.cancelUndispatchedDelete(deleteKey{instance, run})
		return
	}
	observer := os.NewFile(uintptr(fd), "unclaimed-delete")
	go func() {
		defer observer.Close()
		_, _ = io.Copy(io.Discard, observer)
		s.cancelUndispatchedDelete(deleteKey{instance, run})
	}()
	_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err := conn.Write([]byte{backup.DeleteQuiet}); err != nil {
		s.cancelUndispatchedDelete(deleteKey{instance, run})
	}
}

func (s *Server) serveDeleteRegistrations(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		s.acceptDeleteRegistration(conn.(*net.UnixConn))
	}
}

// claimDelete and cancelUndispatchedDelete serialize authorization with a
// request that was canceled while its Run may still be on the wire.
func (s *Server) claimDelete(key deleteKey) (*registeredDelete, bool) {
	s.deleteMu.Lock()
	defer s.deleteMu.Unlock()
	entry := s.deleteEntry
	if entry == nil || entry.key != key || entry.started {
		return nil, false
	}
	entry.started = true
	return entry, true
}

func (s *Server) cancelUndispatchedDelete(key deleteKey) int {
	s.deleteMu.Lock()
	defer s.deleteMu.Unlock()
	if key == s.retiredDelete {
		return http.StatusNoContent
	}
	entry := s.deleteEntry
	if entry != nil && entry.key == key {
		if entry.started {
			return http.StatusConflict
		}
		s.finishDeleteLocked(entry, true)
		return http.StatusNoContent
	}
	return http.StatusPreconditionFailed
}

func (s *Server) finishDeleteLocked(entry *registeredDelete, quiet bool) {
	if s.deleteEntry != entry {
		return
	}
	if quiet {
		s.retiredDelete = entry.key
		entry.pipes.quiet()
	}
	entry.pipes.close()
	s.deleteEntry = nil
}

func (s *Server) finishDelete(entry *registeredDelete, quiet bool) {
	s.deleteMu.Lock()
	defer s.deleteMu.Unlock()
	s.finishDeleteLocked(entry, quiet)
}

func (s *Server) handleCancelDelete(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(s.cancelUndispatchedDelete(deleteKey{r.PathValue("instance"), r.PathValue("run")}))
}

func withDeletePipes(ctx context.Context, p deletePipes) context.Context {
	return context.WithValue(ctx, deletePipesKey{}, p)
}
