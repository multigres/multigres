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
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"

	"github.com/multigres/multigres/go/common/backup"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	rpc "github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
)

func (s *Server) controlRouter() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	path, h := rpc.NewPgBackRestdHandler(s, connect.WithReadMaxBytes(64<<10))
	mux.Handle(path, h)
	return mux
}

func (s *Server) Configure(ctx context.Context, req *connect.Request[pb.ConfigureRequest]) (*connect.Response[pb.ConfigureResponse], error) {
	if err := s.cfg.checkConfigure(req.Msg); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	size := req.Msg.GetWalSegmentSizeBytes()
	if s.segment != 0 && s.segment != size {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("WAL segment size cannot change"))
	}
	if s.segment == 0 {
		// Latch the identity without rendering an unusable repository config.
		// Status reports the endpoint error through repositoryEnv.
		if s.cfg.validateS3Endpoint() == nil {
			encrypted := s.cfg.CipherKeyFile != ""
			if err := s.cfg.renderClientConf(size, encrypted); err != nil {
				s.logger.ErrorContext(ctx, "could not render pgBackRest config", "error", err)
				return nil, connect.NewError(connect.CodeInternal, errors.New("could not render pgBackRest config"))
			}
		}
		s.segment = size
	}
	return connect.NewResponse(&pb.ConfigureResponse{Accepted: true}), nil
}

func (s *Server) Status(_ context.Context, _ *connect.Request[pb.StatusRequest]) (*connect.Response[pb.StatusResponse], error) {
	s.mu.Lock()
	result := &pb.StatusResponse{
		Configured: s.segment != 0, ServerUp: s.pgUp.Load(), ServerPort: uint32(s.cfg.serverPort()),
		WalSegmentSizeBytes: s.cfg.WALSegmentSizeBytes,
		NextRestoreId:       s.ticket, LastSettledRestoreId: s.lastID, LastRestoreOutcome: s.outcome,
	}
	if s.restore != nil {
		result.RunningRestoreId = s.restore.id
	}
	for r := range s.live {
		if r.command != pb.Command_COMMAND_UNSPECIFIED {
			result.ActiveCommands = append(result.ActiveCommands, r.command)
		}
	}
	archiveErr := s.archiveStopped
	s.mu.Unlock()
	if archiveErr != nil {
		result.ConfigurationErrors = append(result.ConfigurationErrors, "pgBackRest archiving is stopped: "+archiveErr.Error())
	}
	slices.Sort(result.ActiveCommands)
	if loc, err := s.cfg.backupConfig(); err == nil {
		result.LocationFingerprint = loc.LocationFingerprint().Hash()
	}
	_, passwordErr := s.cfg.pgPassword()
	_, repoErr := s.cfg.repositoryEnv("info")
	for _, err := range []error{passwordErr, repoErr} {
		if err != nil {
			result.ConfigurationErrors = append(result.ConfigurationErrors, err.Error())
		}
	}
	if v := s.version.Load(); v != nil {
		result.PgbackrestVersion = *v
	}
	if pass, err := s.cfg.loadCipherPass(); err == nil && pass != "" {
		result.CipherKeyPresent = true
		result.CipherKeyFingerprint = backup.CipherKeyFingerprint(pass)
	}
	return connect.NewResponse(result), nil
}

func (s *Server) Run(ctx context.Context, req *connect.Request[pb.RunRequest], stream *connect.ServerStream[pb.RunOutput]) error {
	args, err := s.cfg.commandArgs(req.Msg)
	if err != nil {
		return err
	}
	command := req.Msg.GetCommand()
	// Refuse before an exclusive repository command can stop local archiving
	// or consume a restore ticket. Spool reset is local-only.
	if command != pb.Command_COMMAND_ARCHIVE_SPOOL_RESET {
		if err := s.cfg.validateS3Endpoint(); err != nil {
			return unavailable(err.Error())
		}
	}
	exclusive := command == pb.Command_COMMAND_RESTORE || command == pb.Command_COMMAND_STANZA_DELETE || command == pb.Command_COMMAND_ARCHIVE_SPOOL_RESET
	r, err := s.admit(ctx, command, req.Msg.GetRestoreId(), exclusive)
	if err != nil {
		return err
	}
	defer r.cancel()
	code := -1
	truncated := false
	if exclusive {
		code, err = s.runExclusive(r, args)
		s.finish(r, true, code)
	} else {
		// Byte limits live in the writers; the queue also caps tiny writes.
		chunks := make(chan *pb.RunOutput, 8192)
		stdout := runOutput{chunks: chunks}
		stderr := runOutput{chunks: chunks, stderr: true}
		// The child and gate settle independently of a stalled stream.Send.
		go func() {
			code, err = s.runOrdinary(r, args, &stdout, &stderr)
			truncated = stdout.truncated || stderr.truncated
			s.finish(r, false, code)
			close(chunks)
		}()
		for chunk := range chunks {
			if err := stream.Send(chunk); err != nil {
				return err
			}
		}
	}
	if err != nil {
		if ctxErr := contextRPCError(err); ctxErr != nil {
			return ctxErr
		}
		if rpcErr, ok := errors.AsType[*connect.Error](err); ok {
			return rpcErr
		}
		s.logger.ErrorContext(ctx, "pgBackRest command could not complete", "command", command, "error", err)
		return connect.NewError(connect.CodeInternal, errors.New("pgBackRest command could not complete"))
	}
	return stream.Send(&pb.RunOutput{Chunk: &pb.RunOutput_ExitCode{ExitCode: int32(code)}, OutputTruncated: truncated})
}

type runOutput struct {
	chunks            chan<- *pb.RunOutput
	stderr, truncated bool
	written           int
}

func (o *runOutput) Write(p []byte) (int, error) {
	n := min(len(p), outputLimit-o.written)
	o.written += n
	o.truncated = o.truncated || n < len(p)
	for part := range slices.Chunk(p[:n], 32<<10) {
		data := bytes.Clone(part)
		chunk := &pb.RunOutput{Chunk: &pb.RunOutput_Stdout{Stdout: data}}
		if o.stderr {
			chunk.Chunk = &pb.RunOutput_Stderr{Stderr: data}
		}
		select {
		case o.chunks <- chunk:
		default:
			o.truncated = true
		}
	}
	return len(p), nil
}

func contextRPCError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	default:
		return nil
	}
}

const outputLimit = 16 << 20

// commandOutput drains a pipe without waiting on the RPC client. A capped
// stream is explicitly marked truncated even if the command itself succeeded.
type commandOutput struct {
	buf       bytes.Buffer
	truncated bool
}

func (b *commandOutput) Write(p []byte) (int, error) {
	n := min(len(p), outputLimit-b.buf.Len())
	_, _ = b.buf.Write(p[:n])
	b.truncated = b.truncated || n < len(p)
	return len(p), nil
}

func (s *Server) runOrdinary(r *request, args []string, out, diagnostic io.Writer) (int, error) {
	if err := s.awaitCancelled(r); err != nil {
		return -1, err
	}
	name, _ := pgbackrestCommand(r.command)
	var timeout time.Duration
	switch name {
	case "backup":
		timeout = backup.BackupTimeout
		if slices.ContainsFunc(args, func(arg string) bool { return strings.HasPrefix(arg, "--pg2-host=") }) {
			args = append(args, "--backup-standby=y")
		}
	case "expire":
		timeout = backup.ExpireTimeout
	case "check":
		timeout = backup.CheckTimeout
	case "verify":
		timeout = backup.StanzaVerifyTimeout
		if slices.ContainsFunc(args, func(arg string) bool { return strings.HasPrefix(arg, "--set=") }) {
			timeout = backup.VerifyTimeout
		}
	default:
		timeout = backup.InfoTimeout
	}
	if name == "backup" || name == "expire" || name == "stanza-create" {
		if err := s.awaitServerWorkers(r.ctx); err != nil {
			return -1, err
		}
	}
	ctx, cancel := context.WithTimeout(r.ctx, timeout)
	defer cancel()
	return s.runChild(ctx, name, args, out, diagnostic)
}
