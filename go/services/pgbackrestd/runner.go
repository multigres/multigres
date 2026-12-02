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
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/tools/executil"
)

func (s *Server) childArgv(ctx context.Context, command string, args []string) []string {
	argv := []string{s.bin}
	switch command {
	case "version":
	case "server":
		argv = append(argv, "--config="+s.cfg.stateSub(fileServerConf))
	case "start", "stop":
		argv = append(argv, "--no-config", "--config-include-path="+s.cfg.stateSub(dirConf), "--stanza="+Stanza, "--lock-path="+s.cfg.stateSub(dirLock), "--log-level-file=off")
	default:
		argv = append(argv, "--config="+s.cfg.stateSub(fileClientConf), "--stanza="+Stanza, "--log-level-file=off")
		switch command {
		case "check", "verify", "repo-ls":
		case "restore":
			argv = append(argv, "--lock-path="+s.cfg.stateSub(restoreLock), "--spool-path="+s.cfg.stateSub(restoreSpool))
		default:
			argv = append(argv, "--lock-path="+s.cfg.stateSub(dirLock))
		}
		if command == "archive-push" {
			argv = append(argv, "--reset-archive-push-queue-max")
		}
		argv = append(argv, backup.IOTimeoutArgs(ctx)...)
	}
	return append(append(argv, command), args...)
}

func (s *Server) child(ctx context.Context, name string, args []string) (*exec.Cmd, error) {
	var env []string
	var err error
	switch name {
	case "server", "start", "stop", "version":
		env, err = s.cfg.envFor(name, "")
	case "backup", "check", "stanza-create":
		// These commands open a database connection. Restore and repository
		// maintenance do not, even when they read files from PGDATA.
		if err = s.cfg.writePgpass(); err == nil {
			env, err = s.cfg.repositoryEnv(name)
		}
	default:
		env, err = s.cfg.repositoryEnv(name)
	}
	if err != nil {
		return nil, unavailable(err.Error())
	}
	argv := s.childArgv(ctx, name, args)
	//nolint:gocritic,gosec // Fixed absolute executable and allowlisted argv. Cancellation owns the whole process group.
	cmd := exec.CommandContext(ctx, s.bin, argv[1:]...)
	cmd.Args, cmd.Env = argv, env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	return cmd, nil
}

func (s *Server) runChild(ctx context.Context, name string, args []string, stdout, stderr io.Writer) (int, error) {
	cmd, err := s.child(ctx, name, args)
	if err != nil {
		return -1, err
	}
	if stdout != nil {
		cmd.Stdout = stdout
	}
	if stderr != nil {
		cmd.Stderr = stderr
	}
	cmd.WaitDelay = time.Second
	if err = cmd.Start(); err != nil {
		return -1, err
	}
	err = cmd.Wait()
	// A failed leader may leave descendants holding a lock or writing PGDATA.
	if ctx.Err() != nil || (err != nil && name != "archive-get" && name != "archive-push") {
		s.killGroup(ctx, cmd.Process.Pid)
	}
	if ctx.Err() != nil {
		return -1, ctx.Err()
	}
	if status, ok := errors.AsType[*exec.ExitError](err); ok {
		return status.ExitCode(), nil
	}
	if err != nil {
		return -1, err
	}
	return 0, nil
}

// processGroups reads process metadata only, not command lines or environments.
func processGroups(ctx context.Context, group, except int) (bool, error) {
	out, err := executil.Command(ctx, "/bin/ps", "-axo", "pid=,pgid=,stat=").Output()
	if err != nil {
		return false, err
	}
	for line := range strings.SplitSeq(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 3 && fields[1] == strconv.Itoa(group) && fields[0] != strconv.Itoa(except) && !strings.HasPrefix(fields[2], "Z") {
			return true, nil
		}
	}
	return false, nil
}

func (s *Server) killGroup(ctx context.Context, pid int) {
	_ = syscall.Kill(-pid, syscall.SIGKILL)
	// Keep the request tracked if a killed process is still stuck in the kernel.
	// Shutdown bounds how long the daemon waits before the container exits.
	for {
		probe, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		alive, err := processGroups(probe, pid, 0)
		cancel()
		if err == nil && !alive {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (s *Server) awaitServerWorkers(ctx context.Context) error {
	window, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for window.Err() == nil {
		s.pgMu.Lock()
		pid := s.pgPID
		s.pgMu.Unlock()
		if pid == 0 {
			return nil
		}
		alive, err := processGroups(window, pid, pid)
		if err == nil && !alive {
			return nil
		}
		select {
		case <-window.Done():
		case <-time.After(20 * time.Millisecond):
		}
	}
	return window.Err()
}
