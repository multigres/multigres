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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	dirTmp       = "tmp"
	restoreLock  = "restore/lock"
	restoreSpool = "restore/spool"
)

// Keep the lock beside PGDATA, outside the files a restore may replace.
// The state and socket directories can be private to each pod.
func (s *Server) lockDataDirectory() (int, error) {
	dir := filepath.Dir(s.cfg.PGData)
	path := filepath.Join(dir, ".pgbackrestd.lock")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return -1, fmt.Errorf("prepare pgbackrestd lock %q: %w", path, err)
	}
	// Close-on-exec keeps pgBackRest children from inheriting ownership.
	fd, err := unix.Open(path, unix.O_CREAT|unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return -1, fmt.Errorf("open pgbackrestd lock %q: %w", path, err)
	}
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = unix.Close(fd)
		if errors.Is(err, unix.EWOULDBLOCK) {
			return -1, fmt.Errorf("another pgbackrestd holds lock %q: %w", path, err)
		}
		return -1, fmt.Errorf("acquire pgbackrestd lock %q: %w", path, err)
	}
	return fd, nil
}

func (s *Server) prepare() error {
	stale := []string{dirTmp, "restore"}
	// Every child reads PGPASSFILE, so a pgpass from a launch that had
	// --pg-password-file would keep supplying its password.
	if s.cfg.PGPasswordFile == "" {
		stale = append(stale, filePgpass)
	}
	for _, sub := range stale {
		if err := os.RemoveAll(s.cfg.stateSub(sub)); err != nil {
			return err
		}
	}
	for _, sub := range []string{"", dirConf, dirSpool, dirLock, dirTmp, restoreLock, restoreSpool} {
		if err := os.MkdirAll(s.cfg.stateSub(sub), 0o700); err != nil {
			return err
		}
	}
	return s.cfg.renderServerConf()
}

func (s *Server) startVersionProbe(ctx context.Context) {
	go func() {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		var out commandOutput
		if n, err := s.runChild(ctx, "version", nil, &out, nil); n == 0 && err == nil {
			data := out.buf.Bytes()
			version := strings.TrimSpace(string(data[:min(len(data), 256)]))
			s.version.Store(&version)
		}
	}()
}
