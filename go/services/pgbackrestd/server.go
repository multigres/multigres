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
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

type Server struct {
	cfg         Config
	logger      *slog.Logger
	bin         string
	version     atomic.Pointer[string]
	fetches     chan struct{}
	retry       time.Duration
	beforeAdmit func() // Test seam at decoded Run admission.

	mu        sync.Mutex
	segment   uint32
	live      map[*request]struct{}
	exclusive bool
	ticket    string
	restore   *request
	lastID    string
	outcome   pb.RestoreOutcome
	// archiveStopped is the last failure to remove the stop file an exclusive
	// command left behind; restarting is true while retryArchiveStart runs.
	archiveStopped error
	restarting     bool

	// archiveMu orders the stop/start sequence of an exclusive command against
	// retryArchiveStart, so a retry cannot clear the stop file mid-command.
	archiveMu sync.Mutex
	life      context.Context // Serve's context; it bounds retryArchiveStart.

	pgMu     sync.Mutex
	pgPID    int
	pgUp     atomic.Bool
	pgResume chan struct{}
	pgCancel context.CancelFunc
	pgDone   chan struct{}
}

func New(cfg Config, logger *slog.Logger) (*Server, error) {
	if err := cfg.validateLocal(); err != nil {
		return nil, err
	}
	bin := cfg.PgBackRestBinary
	if bin == "" {
		bin = "/usr/bin/pgbackrest"
	}
	if !cleanAbsolute(bin) {
		return nil, errors.New("--pgbackrest-binary must be a clean absolute path")
	}
	return &Server{
		cfg: cfg, logger: logger, bin: bin,
		fetches: make(chan struct{}, 2), live: make(map[*request]struct{}), ticket: newTicket(), retry: 100 * time.Millisecond,
	}, nil
}

// Serve owns both Unix listeners and the local pgBackRest TLS process.
func (s *Server) Serve(parent context.Context) error {
	fd, err := s.lockDataDirectory()
	if err != nil {
		return err
	}
	keepLock := false
	defer func() {
		// Leave the file in place so every contender locks the same inode.
		// If shutdown times out, a restore may still be writing. In that
		// case only process exit releases the descriptor.
		if !keepLock {
			_ = unix.Close(fd)
		}
	}()
	if err := s.prepare(); err != nil {
		return err
	}
	if err := s.localStep(parent, "start"); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	s.mu.Lock()
	s.life = ctx
	s.mu.Unlock()
	wal, err := listenUnix(s.cfg.WALSocket)
	if err != nil {
		return err
	}
	defer wal.Close()
	control, err := listenUnix(s.cfg.ControlSocket)
	if err != nil {
		return err
	}
	defer control.Close()
	unregister := s.registerPgServerMetrics()
	defer unregister()
	s.startVersionProbe(ctx)
	pgDone := make(chan struct{})
	go func() { defer close(pgDone); s.superviseServer(ctx) }()
	results := make(chan error, 2)
	serve := func(l net.Listener, h http.Handler) *http.Server {
		server := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, MaxHeaderBytes: 16 << 10, BaseContext: func(net.Listener) context.Context { return ctx }}
		go func() { results <- server.Serve(l) }()
		return server
	}
	servers := []*http.Server{serve(wal, s.walRouter()), serve(control, s.controlRouter())}
	select {
	case <-ctx.Done():
	case err = <-results:
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer stop()
	// Closing connections first wakes streams blocked on clients that have stopped reading.
	for _, srv := range servers {
		_ = srv.Close()
	}
	for _, r := range s.activeRequests() {
		select {
		case <-r.done:
		case <-shutdown.Done():
			keepLock = true
			return shutdown.Err()
		}
	}
	select {
	case <-pgDone:
	case <-shutdown.Done():
		keepLock = true
		return shutdown.Err()
	}
	return err
}

func listenUnix(path string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o770); err != nil {
		return nil, err
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, errors.New("refusing to replace a non-socket file")
		}
		if err = os.Remove(path); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	l, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err = os.Chmod(path, 0o660); err != nil {
		l.Close()
		return nil, err
	}
	return l, nil
}
