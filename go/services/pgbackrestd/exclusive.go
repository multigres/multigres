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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect"

	"github.com/multigres/multigres/go/common/backup"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	"github.com/multigres/multigres/go/tools/executil"
)

func (s *Server) localStep(ctx context.Context, command string, args ...string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	code, err := s.runChild(ctx, command, args, os.Stdout, os.Stderr)
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("pgBackRest %s exited %d", command, code)
	}
	return nil
}

func (s *Server) runExclusive(r *request, args []string) (code int, err error) {
	if err := s.drain(r); err != nil {
		return -1, err
	}
	pause, cancel := context.WithTimeout(r.ctx, 10*time.Second)
	resume, err := s.pauseServer(pause)
	cancel()
	if err != nil {
		return -1, err
	}
	defer resume()
	s.archiveMu.Lock()
	defer s.archiveMu.Unlock()
	defer func() {
		startErr := s.localStep(context.WithoutCancel(r.ctx), "start")
		s.setArchiveStopped(startErr)
		if startErr != nil {
			s.logger.Error("could not restart pgBackRest archiving; retrying in the background", "error", startErr)
			code, err = -1, errors.Join(err, startErr)
		}
	}()
	if r.command == pb.Command_COMMAND_STANZA_DELETE {
		if err := s.requireNoBackups(r.ctx); err != nil {
			return -1, err
		}
	}
	// Clearing any old stop file ensures --force visits current archive locks.
	if err := s.localStep(r.ctx, "start"); err != nil {
		return -1, err
	}
	if err := s.localStep(r.ctx, "stop", "--force"); err != nil {
		return -1, err
	}
	if err := s.awaitArchiveWorkers(r.ctx); err != nil {
		return -1, err
	}
	switch r.command {
	case pb.Command_COMMAND_RESTORE:
		ctx, cancel := context.WithTimeout(r.ctx, backup.RestoreTimeout)
		defer cancel()
		if err := s.clearSpool(dirSpool, Stanza+"/in"); err != nil {
			return -1, err
		}
		return s.runChild(ctx, "restore", args, os.Stdout, os.Stderr)
	case pb.Command_COMMAND_STANZA_DELETE:
		ctx, cancel := context.WithTimeout(r.ctx, 60*time.Second)
		defer cancel()
		return s.runChild(ctx, "stanza-delete", []string{"--force"}, os.Stdout, os.Stderr)
	default:
		if err := r.ctx.Err(); err != nil {
			return -1, err
		}
		return 0, s.clearSpool(dirSpool, "")
	}
}

// setArchiveStopped records the outcome of a start that removes an exclusive
// command's stop file. Until a start succeeds every archive-push fails on the
// stop file, so a failure starts retryArchiveStart instead of waiting for the
// next exclusive command or a daemon restart.
func (s *Server) setArchiveStopped(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.archiveStopped = err
	if err == nil || s.restarting {
		return
	}
	s.restarting = true
	go s.retryArchiveStart(s.life)
}

// retryArchiveStart holds archiveMu for each attempt, and archiveStopped only
// changes under archiveMu, so an attempt never runs inside an exclusive command.
func (s *Server) retryArchiveStart(ctx context.Context) {
	for delay := s.retry; ; delay = min(2*delay, 30*time.Second) {
		select {
		case <-ctx.Done():
			s.mu.Lock()
			s.restarting = false
			s.mu.Unlock()
			return
		case <-time.After(delay):
		}
		s.archiveMu.Lock()
		s.mu.Lock()
		stopped := s.archiveStopped != nil
		s.mu.Unlock()
		var err error
		if stopped {
			err = s.localStep(ctx, "start")
		}
		s.mu.Lock()
		s.archiveStopped, s.restarting = err, err != nil
		s.mu.Unlock()
		s.archiveMu.Unlock()
		if err == nil {
			if stopped {
				s.logger.InfoContext(ctx, "pgBackRest archiving restarted")
			}
			return
		}
		s.logger.ErrorContext(ctx, "could not restart pgBackRest archiving", "error", err)
	}
}

func (s *Server) clearSpool(dir, sub string) error {
	root, err := os.OpenRoot(s.cfg.stateSub(dir))
	if err != nil {
		return err
	}
	defer root.Close()
	return root.RemoveAll(filepath.Join("archive", sub))
}

func (s *Server) requireNoBackups(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	refused := connect.NewError(connect.CodeFailedPrecondition, errors.New("cannot establish that the stanza has no backups"))
	var out commandOutput
	n, err := s.runChild(ctx, "info", []string{"--output=json", "--log-level-console=off"}, &out, nil)
	if err != nil {
		return err
	}
	if n != 0 || out.truncated {
		return refused
	}
	info, err := backup.DecodeInfo(out.buf.String())
	if err != nil || backup.RepoStatusError(info) != nil || len(info) != 1 || len(info[0].Repo) != 1 {
		return refused
	}
	if len(info[0].Backup) != 0 {
		return refused
	}
	switch info[0].Repo[0].Status.Code {
	case backup.RepoStatusMissingStanzaPath:
		return nil
	case backup.RepoStatusMissingStanzaData:
		// An interrupted stanza-create can leave archive.info without backup.info.
		// Require a separate positive listing before admitting that partial stanza.
		out = commandOutput{}
		n, err = s.runChild(ctx, "repo-ls", []string{"--output=json", "--log-level-console=off", "backup/" + Stanza}, &out, nil)
		if err != nil {
			return err
		}
		var files map[string]json.RawMessage
		if n != 0 || out.truncated || json.Unmarshal(out.buf.Bytes(), &files) != nil || files == nil {
			return refused
		}
		delete(files, ".")
		if len(files) == 0 {
			return nil
		}
	default:
		if info[0].Backup != nil {
			return nil
		}
	}
	return refused
}

// stop --force unlinks lock files before their owners exit. Wait for the
// detached archive processes, not for names in the lock directory to disappear.
func (s *Server) awaitArchiveWorkers(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		out, err := executil.Command(ctx, "/bin/ps", "-ww", "-axo", "stat=,args=").Output()
		if err != nil {
			return err
		}
		busy := false
		for line := range strings.SplitSeq(string(out), "\n") {
			status, args, ok := strings.Cut(strings.TrimSpace(line), " ")
			if ok && !strings.HasPrefix(status, "Z") && strings.HasPrefix(strings.TrimSpace(args), s.bin+" ") &&
				strings.Contains(args, "--config="+s.cfg.stateSub(fileClientConf)) &&
				(hasProcessArg(args, "archive-push:async") || hasProcessArg(args, "archive-get:async") ||
					hasProcessArg(args, "archive-push:local") || hasProcessArg(args, "archive-get:local")) {
				busy = true
				break
			}
		}
		if !busy {
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func hasProcessArg(args, word string) bool {
	return strings.Contains(" "+args+" ", " "+word+" ")
}
