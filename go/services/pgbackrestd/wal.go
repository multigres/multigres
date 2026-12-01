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
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"connectrpc.com/connect"

	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

func (s *Server) walRouter() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /wal/{name}", s.handleWAL)
	mux.HandleFunc("GET /wal/{name}", s.handleWAL)
	mux.HandleFunc("HEAD /wal/{name}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusMethodNotAllowed) })
	return mux
}

func (s *Server) handleWAL(w http.ResponseWriter, req *http.Request) {
	name := req.PathValue("name")
	if !validWALName(name) {
		http.Error(w, "invalid WAL name", http.StatusBadRequest)
		return
	}
	r, err := s.admit(req.Context(), pb.Command_COMMAND_UNSPECIFIED, "", false)
	if err != nil {
		http.Error(w, "WAL service unavailable", http.StatusServiceUnavailable)
		return
	}
	defer s.finish(r, false, 0)
	ctx, cancel := context.WithTimeout(r.ctx, 2*time.Minute)
	defer cancel()
	if req.Method == http.MethodPost {
		code, err := s.runChild(ctx, "archive-push", []string{filepath.Join(s.cfg.PGData, "pg_wal", name)}, nil, os.Stderr)
		if err != nil || code != 0 {
			writeWALError(w, "archive-push failed", err)
			return
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	select {
	case s.fetches <- struct{}{}:
		defer func() { <-s.fetches }()
	default:
		http.Error(w, "fetch limit", http.StatusServiceUnavailable)
		return
	}
	s.fetchWAL(ctx, w, name)
}

func (s *Server) fetchWAL(ctx context.Context, w http.ResponseWriter, name string) {
	const failed = "archive-get failed"
	dir, err := os.MkdirTemp(s.cfg.stateSub(dirTmp), "wal-")
	if err != nil {
		http.Error(w, failed, http.StatusInternalServerError)
		return
	}
	defer os.RemoveAll(dir)
	code, err := s.runChild(ctx, "archive-get", []string{name, filepath.Join(dir, name)}, nil, os.Stderr)
	if err == nil && code == 1 {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if err != nil || code != 0 {
		writeWALError(w, failed, err)
		return
	}
	f, err := os.OpenInRoot(dir, name)
	if err != nil {
		http.Error(w, failed, http.StatusBadGateway)
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		http.Error(w, failed, http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
	w.Header().Set("Content-Type", "application/octet-stream")
	// A disconnected or stalled reader cannot indefinitely retain a fetch slot.
	if deadline, ok := ctx.Deadline(); ok {
		_ = http.NewResponseController(w).SetWriteDeadline(deadline)
	}
	_, _ = io.CopyN(w, f, info.Size())
}

func writeWALError(w http.ResponseWriter, message string, err error) {
	if configErr, ok := errors.AsType[*connect.Error](err); ok {
		http.Error(w, configErr.Message(), http.StatusServiceUnavailable)
		return
	}
	http.Error(w, message, http.StatusBadGateway)
}
