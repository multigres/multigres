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

package backup

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

type SidecarRunFunc func(context.Context, *pb.RunRequest) ([]byte, []byte, int32, error)

type backupCommand struct {
	ctx     context.Context
	request *pb.RunRequest
}

func (e *Engine) command(ctx context.Context, args ...string) backupCommand {
	req := &pb.RunRequest{}
	for i, arg := range args {
		switch {
		case strings.HasPrefix(arg, "--"):
			req.Args = append(req.Args, arg)
		case arg == "repo-ls":
			req.Command = pb.Command_COMMAND_REPO_LS
			if i+1 >= len(args) {
				break
			}
			path := strings.Split(args[i+1], "/") //nolint:gosec // G602: the index is bounded above.
			if len(path) > 2 {
				req.ArchiveId = path[2]
			}
			if len(path) > 3 {
				req.WalDir = path[3]
			}
			return backupCommand{ctx: ctx, request: req}
		default:
			req.Command = pb.Command(pb.Command_value["COMMAND_"+strings.ReplaceAll(strings.ToUpper(arg), "-", "_")])
		}
	}
	return backupCommand{ctx: ctx, request: req}
}

var diagnosticCode = regexp.MustCompile(`\[[0-9]{3}\]`)

func (e *Engine) runSidecar(ctx context.Context, req *pb.RunRequest) (out, diagnostic []byte, err error) {
	if e.settings.Sidecar == nil {
		return nil, nil, errors.New("pgbackrestd control client is not configured")
	}
	out, diagnostic, code, err := e.settings.Sidecar(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	if code != 0 {
		return nil, nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "pgbackrestd %s exited %d %s", req.Command, code, diagnosticCode.Find(append(out, diagnostic...)))
	}
	return out, diagnostic, nil
}

func (e *Engine) output(cmd backupCommand) (string, error) {
	out, _, err := e.runSidecar(cmd.ctx, cmd.request)
	if err != nil {
		return err.Error(), err
	}
	return string(out), nil
}

func (e *Engine) execute(ctx context.Context, cmd backupCommand, operation string) ([]byte, error) {
	done := make(chan struct{})
	defer close(done)
	e.logger.InfoContext(ctx, "starting command", "operation", operation)
	go func() {
		tick := time.NewTicker(10 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				e.logger.InfoContext(ctx, "command still in progress", "operation", operation)
			}
		}
	}()
	out, diagnostic, err := e.runSidecar(cmd.ctx, cmd.request)
	if cmd.request.GetCommand() == pb.Command_COMMAND_VERIFY && verifyStanzaErrorRe.Match(diagnostic) {
		return []byte("status: error"), err
	}
	if cmd.request.GetCommand() == pb.Command_COMMAND_VERIFY {
		return out, err
	}
	return nil, err
}

func (e *Engine) ResetArchiveSpool(ctx context.Context) error {
	return e.runExclusive(ctx, pb.Command_COMMAND_ARCHIVE_SPOOL_RESET)
}

func (e *Engine) runExclusive(ctx context.Context, command pb.Command) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	_, _, err := e.runSidecar(ctx, &pb.RunRequest{Command: command})
	return err
}
