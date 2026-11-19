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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/safefs"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	"github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
)

const (
	maxControlRequestBytes = 1 << 20
	versionTimeout         = 10 * time.Second

	// startAttempts bounds retries of the final "pgbackrest start": the stop
	// file it removes blocks archiving until something does.
	startAttempts = backup.StartAttempts
)

// restoreDrainWait is how long a restore waits for in-flight commands and WAL
// requests before giving up and leaving everything running. A variable only so
// a test need not wait it out.
var restoreDrainWait = 60 * time.Second

// Timing a test shortens.
var (
	// restoreTimeout bounds the restore child, matching the local restore.
	restoreTimeout = backup.RestoreTimeout
	// restoreStepTimeout bounds each "stop" and "start" child of the restore
	// sequence, so a wedged one cannot hold the gate, the paused 8432 server
	// and restore_in_progress forever.
	restoreStepTimeout = 60 * time.Second
	startRetryDelay    = backup.StartRetryDelay
	versionRetryTTL    = 30 * time.Second
)

// registerControl mounts the control API. Only multipooler and the sidecar
// itself can reach its socket.
func (s *Server) registerControl(mux *http.ServeMux) {
	path, h := pgbackrestdserviceconnect.NewPgBackRestdHandler(&controlService{s: s},
		connect.WithReadMaxBytes(maxControlRequestBytes))
	mux.Handle(path, h)
	mux.HandleFunc("POST /delete-settle/{instance}/{run}", s.handleCancelDelete)
}

type controlService struct{ s *Server }

func (c *controlService) Shutdown(_ context.Context, req *connect.Request[pb.ShutdownRequest]) (*connect.Response[pb.ShutdownResponse], error) {
	s := c.s
	s.serveMu.Lock()
	defer s.serveMu.Unlock()
	if req.Msg.GetInstanceId() == "" || req.Msg.GetInstanceId() != s.incarnation {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("instance identity mismatch"))
	}
	if s.serveCancel == nil {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("instance is not serving"))
	}
	s.stopAdmission()
	s.serveCancel()
	return connect.NewResponse(&pb.ShutdownResponse{Accepted: true}), nil
}

func (c *controlService) Configure(_ context.Context, req *connect.Request[pb.ConfigureRequest]) (*connect.Response[pb.ConfigureResponse], error) {
	if got := req.Header().Get("X-Multigres-Repository-Scope"); (got != "" || c.s.scope != "") && got != "scope:"+c.s.scope {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("repository scope mismatch"))
	}

	if peer := req.Header().Get(backup.ConfigurePeerInstance); peer != "" && peer != c.s.incarnation {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("Configure peer instance changed"))
	}

	resp, err := c.s.configure(req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (c *controlService) Status(ctx context.Context, req *connect.Request[pb.StatusRequest]) (*connect.Response[pb.StatusResponse], error) {
	if req.Msg.GetAfterConfigure() {
		// Wait out a Configure in progress: what it read (the key files) and
		// what it is about to publish are then part of the answer.
		if err := c.s.waitConfigure(ctx); err != nil {
			code := connect.CodeCanceled
			if errors.Is(err, context.DeadlineExceeded) {
				code = connect.CodeDeadlineExceeded
			}
			return nil, connect.NewError(code, fmt.Errorf("a Configure is still in progress: %w", err))
		}
	}
	return connect.NewResponse(c.s.status(ctx)), nil
}

// waitConfigure returns once no Configure holds configureMu, or with ctx's
// error. A Configure holds the mutex across file writes and syncs, which a
// stalled volume can hold up without bound, and a mutex cannot be waited on
// with a deadline: the caller's handler would stay behind after its request
// ended. A Configure that has not taken the mutex yet is not waited for; it
// reads the key files after this call began.
func (s *Server) waitConfigure(ctx context.Context) error {
	for {
		s.mu.RLock()
		busy := s.configureBusy
		s.mu.RUnlock()
		if busy == nil {
			return nil
		}
		select {
		case <-busy:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *controlService) Run(ctx context.Context, req *connect.Request[pb.RunRequest], stream *connect.ServerStream[pb.RunOutput]) error {
	if got := req.Header().Get("X-Multigres-Repository-Location"); got != "" && got != c.s.cfg.locationFingerprint() {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("repository location mismatch"))
	}
	if got := req.Header().Get("X-Multigres-Repository-Scope"); got != "" && got != "scope:"+c.s.scope {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("repository scope mismatch"))
	}

	if want := req.Msg.GetExpectedInstanceId(); want != "" && want != c.s.incarnation && req.Msg.GetCommand() != pb.Command_COMMAND_STANZA_DELETE {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("sidecar instance changed during bootstrap classification"))
	}
	out := newStreamSender(stream)
	var exit int
	var err error
	switch req.Msg.GetCommand() {
	case pb.Command_COMMAND_RESTORE:
		exit, err = c.s.runRestoreOperation(ctx, req.Msg, out)
	case pb.Command_COMMAND_STANZA_DELETE, pb.Command_COMMAND_ARCHIVE_SPOOL_RESET:
		// Like a restore, these run with the gate closed, so a client that stops
		// reading must lose output rather than stall a child.
		// When the sidecar is latched, this starts its shutdown as the method
		// returns; the graceful shutdown then waits for this response to be
		// written (see exitAfterLatch).
		defer c.s.exitAfterLatch()
		var entry *registeredDelete
		if req.Msg.GetCommand() == pb.Command_COMMAND_STANZA_DELETE {
			var ok bool
			entry, ok = c.s.claimDelete(deleteKey{req.Msg.GetExpectedInstanceId(), req.Msg.GetRunId()})
			if !ok {
				stream.ResponseTrailer().Set(backup.ChildSpawnedTrailer, backup.ChildSpawnedNone)
				if c.s.deleteLatched() {
					return deleteUnprovenError()
				}
				return connect.NewError(connect.CodeFailedPrecondition, errors.New("expected_instance_id or run_id has no live delete lifetime registration"))
			}
			ctx = withDeletePipes(ctx, entry.pipes)
		}
		var spawned bool
		exit, spawned, err = c.s.runExclusive(ctx, req.Msg, out)
		if req.Msg.GetCommand() == pb.Command_COMMAND_STANZA_DELETE {
			c.s.finishDelete(entry, !c.s.deleteLatched())
			if !c.s.deleteLatched() && req.Msg.GetExpectedInstanceId() == c.s.incarnation {
				run := req.Msg.GetRunId()
				c.s.settledDelete.Store(&run)
				stream.ResponseTrailer().Set(backup.DeleteSettledInstanceTrailer, c.s.incarnation)
				stream.ResponseTrailer().Set(backup.DeleteSettledRunTrailer, run)
			}
			// Spawning is diagnostic. Only the exact settlement pair above is proof.
			trailer := backup.ChildSpawnedNone
			if spawned {
				trailer = backup.ChildSpawnedYes
			}
			stream.ResponseTrailer().Set(backup.ChildSpawnedTrailer, trailer)
		}
	default:
		// A caller that parses this output needs all of it, and nothing here is
		// stuck behind a closed gate, so back-pressure beats loss.
		out.blockUntil = ctx
		exit, err = c.s.run(ctx, req.Msg, out)
	}
	final := &pb.RunOutput{Chunk: &pb.RunOutput_ExitCode{ExitCode: int32(exit)}, OutputTruncated: out.truncated.Load()}
	if err != nil {
		// Flush what the command printed, then fail the call.
		_ = out.finish(nil)
		return err
	}
	return out.finish(final)
}

// Configure can refresh credentials in place but cannot move a live repository.
// The next instance reads the staged mapping before it admits any work.
func (s *Server) configure(req *pb.ConfigureRequest) (*pb.ConfigureResponse, error) {
	configDone, ok := s.configureGate.TryEnter()
	if !ok {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("sidecar is retiring; Configure admission stopped"))
	}
	defer configDone()
	s.configureMu.Lock()
	defer s.configureMu.Unlock()
	busy := make(chan struct{})
	s.mu.Lock()
	s.configureBusy = busy
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.configureBusy = nil
		s.mu.Unlock()
		close(busy)
	}()

	// Every Configure names the fingerprint its caller compared. One that
	// names none comes from a caller that compared nothing (a multipooler
	// build that does not send it), and applying it would open the WAL API
	// under settings nobody checked against the topology.
	switch want, own := req.GetLocationFingerprint(), s.cfg.locationFingerprint(); {
	case want == "":
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"the Configure names no location fingerprint; this sidecar serves %q and applies only a Configure from a caller that expects it (multipooler and pgbackrestd must be the same build)", own))
	case want != own:
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"this sidecar was started for location fingerprint %q and the caller expects %q: another backup location, CA file or TLS verification setting", own, want))
	}
	heldRev, oldRepos := s.held()
	if req.GetRevision() < heldRev {
		return &pb.ConfigureResponse{Accepted: false, HeldRevision: heldRev}, nil
	}

	st := persistedState{Revision: req.GetRevision(), WALSegmentSizeBytes: req.GetWalSegmentSizeBytes()}
	if st.WALSegmentSizeBytes == 0 {
		st.WALSegmentSizeBytes = s.walSegmentSize()
	}
	for _, r := range req.GetRepos() {
		st.Repos = append(st.Repos, repoGen{Generation: r.GetGeneration(), RepoNumber: r.GetRepoNumber()})
	}
	sortRepos(st.Repos)
	if err := validateState(st); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	oldSpool, err := s.cfg.repoSpool(oldRepos)
	if err != nil {
		return nil, err
	}
	newSpool, err := s.cfg.repoSpool(st.Repos)
	if err != nil {
		return nil, err
	}
	if s.restartReason.Load() != nil {
		return nil, connect.NewError(connect.CodeUnavailable, errRepositoryRestart)
	}
	remap := s.configured() && oldSpool != newSpool
	if id := req.GetExpectedInstanceId(); id != "" && (id != s.incarnation || !s.configured() || st.Revision != heldRev || remap) {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("WAL authorization repair does not match the current sidecar instance, revision and mapping"))
	}
	if remap && st.Revision == heldRev {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("repository revision conflict at %d: held %v, requested %v", heldRev, oldRepos, st.Repos))
	}

	// The key file is read afresh so a rotated Secret takes effect here. A
	// generation missing from it rejects the whole request.
	snap, err := s.buildSnapshot(st.repoMap())
	if err != nil {
		denied := connect.NewError(connect.CodeFailedPrecondition, err)
		if missing, ok := errors.AsType[*missingCipherGeneration](err); ok {
			denied.Meta().Set(backup.ConfigureMissingCipherKey, strconv.FormatUint(uint64(missing.generation), 10))
		}
		return nil, denied
	}
	if testHookConfigureSnapshotBuilt != nil {
		testHookConfigureSnapshotBuilt()
	}

	if remap {
		// Never render these targets into the running instance's configuration.
		// Validate the replacement's rendered configuration before retiring this one.
		if _, err := s.clientConfBody(st, snap); err != nil {
			return nil, err
		}
		return nil, s.handoffRepository(heldRev, oldRepos, oldSpool, st)
	}
	release, ok := s.gate.TryEnter()
	if !ok {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("the repository is quiesced"))
	}
	defer release()
	oldSnap := s.snapshot()
	wasConfigured := s.configured()
	// Publishing a credential snapshot before its conf can cause a transient
	// credential failure, but neither can name a different physical target.
	s.setRepoSnapshot(snap)
	applyErr := s.applyConfigure(st, snap)
	if applyErr == nil && !s.walCutoverPublished() {
		applyErr = s.updateWALCutover(newSpool)
	}
	if applyErr != nil {
		s.setRepoSnapshot(*oldSnap)
		if rbErr := s.rollbackConfigure(wasConfigured, heldRev, oldRepos, *oldSnap); rbErr != nil {
			s.closeAfterFailedRollback(heldRev, applyErr, rbErr)
		}
		return nil, connect.NewError(connect.CodeInternal, applyErr)
	}

	s.mu.Lock()
	s.revision, s.repos, s.setAsideRepos = st.Revision, st.Repos, nil
	s.mu.Unlock()
	s.walSegBytes.Store(st.WALSegmentSizeBytes)
	s.configuredFlag.Store(true)
	s.setStateError("")
	s.remapFailure.Store(nil)
	s.warnTLSVerifyOff("configure")
	return &pb.ConfigureResponse{Accepted: true, HeldRevision: st.Revision}, nil
}

// warnTLSVerifyOff logs, at every start and at every Configure that renders
// the setting into pgBackRest's conf, that this sidecar does not verify the S3
// endpoint's certificate. The setting is a flag, so nothing else would say so
// after the command line has scrolled away; Status reports it as well.
func (s *Server) warnTLSVerifyOff(when string) {
	if s.cfg.LocationType != LocationS3 || !s.cfg.S3SkipTLSVerify {
		return
	}
	s.logger.Warn("TLS certificate verification of the S3 endpoint is OFF (--s3-skip-tls-verify): backups and WAL can be read and replaced by anyone who can intercept the connection",
		"when", when, "s3_endpoint", s.cfg.S3Endpoint, "s3_bucket", s.cfg.S3Bucket)
}

// rollbackConfigure puts the files back to what they were before a failed
// Configure and then reads them back. A nil return means the conf and the state
// file were both seen to hold the previous configuration, so the server may go
// on serving it. Anything else means the files and the server's memory can no
// longer be shown to agree.
//
// The state file is included because its write can fail after its rename
// (the directory fsync failed): the new list is then on disk under a Configure
// that was reported failed, and a restart would load it.
func (s *Server) rollbackConfigure(wasConfigured bool, rev int64, repos []repoGen, snap RepoSnapshot) error {
	statePath, confPath := s.cfg.stateSub(fileGenerations), s.cfg.stateSub(fileClientConf)
	if !wasConfigured {
		// No previous state: there must be no state file, and the minimal conf
		// that start and stop need before any Configure.
		if err := os.Remove(statePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove the state file of a failed first configure: %w", err)
		}
		if err := os.Remove(confPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove pgbackrest.conf after a failed first configure: %w", err)
		}
		if err := writeMinimalConf(s.cfg); err != nil {
			return fmt.Errorf("restore the minimal pgbackrest.conf: %w", err)
		}
		// The state file may have reached the directory before its write was
		// reported failed. Its removal has to reach the disk as well, or a
		// power loss brings the rejected state back for the next start.
		for _, dir := range []string{filepath.Dir(statePath), filepath.Dir(confPath)} {
			if err := syncDirectory(dir); err != nil {
				return fmt.Errorf("sync %s after a failed first configure: %w", dir, err)
			}
		}
		return nil
	}
	prev := persistedState{Revision: rev, Repos: repos, WALSegmentSizeBytes: s.walSegmentSize(), LocationFingerprint: s.cfg.locationFingerprint()}
	conf, err := s.clientConfBody(prev, snap)
	if err != nil {
		return fmt.Errorf("render the previous pgbackrest.conf: %w", err)
	}
	state, err := encodeState(prev)
	if err != nil {
		return err
	}
	if !fileHolds(confPath, conf) {
		if err := s.writeFile(confPath, conf, 0o600); err != nil {
			return fmt.Errorf("restore the previous pgbackrest.conf: %w", err)
		}
	}
	if !fileHolds(statePath, state) {
		if err := s.writeFile(statePath, state, 0o600); err != nil {
			return fmt.Errorf("restore the previous state file: %w", err)
		}
	}
	if !fileHolds(confPath, conf) || !fileHolds(statePath, state) {
		return errors.New("the previous configuration is not what the files hold after the rollback")
	}
	return nil
}

type repositoryHandoffFailure struct {
	stage, desired string
	revision       int64
}

func (s *Server) handoffRepository(heldRev int64, held []repoGen, currentMapping string, next persistedState) error {
	describe := fmt.Sprintf("revision %d %v to revision %d %v", heldRev, held, next.Revision, next.Repos)
	fail := func(stage string, cause error) error {
		s.remapFailure.Store(&repositoryHandoffFailure{stage: stage, desired: fmt.Sprint(next.Repos), revision: next.Revision})
		err := fmt.Errorf("repository handoff %s failed for %s: %w", stage, describe, cause)
		s.setStateError(err.Error())
		s.logger.Error("repository handoff failed; keeping the current mapping", "error", err)
		return connect.NewError(connect.CodeInternal, err)
	}
	// The gate is reversible until both filesystem operations have succeeded.
	// Configure is serialized, and no new worker can observe another mapping.
	reopen, err := s.gate.Close(s.backgroundCtx(), resetDrainWait)
	if err != nil {
		return fail("drain", err)
	}
	defer reopen()
	// Hold the previous bytes for a possible post-rename staging error.
	statePath := s.cfg.stateSub(fileGenerations)
	previous, err := os.ReadFile(statePath)
	if err != nil {
		return fail("read current state", err)
	}
	if err := s.updateWALCutover(""); err != nil {
		// Unlink may have succeeded just before the directory fsync failed.
		// Refresh in that case; on an unlink failure the original file remains.
		if _, statErr := os.Stat(backup.WALCutoverPath(s.cfg.WALSocket)); errors.Is(statErr, os.ErrNotExist) {
			s.walCutover.Store(nil)
			err = errors.Join(err, s.updateWALCutover(currentMapping))
		}
		return fail("revoke WAL token", err)
	}
	if err := s.writeState(next); err != nil {
		if !fileHolds(statePath, previous) {
			err = errors.Join(err, s.writeFile(statePath, previous, 0o600))
		}
		// We never apply next while serving. Even if restoring a post-rename
		// failure is impossible, an independent restart must revoke this token
		// durably before it reads any mapping from disk.
		return fail("stage replacement state", errors.Join(err, s.updateWALCutover(currentMapping)))
	}
	reason := fmt.Errorf("%w: staged physical repository handoff %s", errRepositoryRestart, describe)
	s.stopForRepositoryRestart(reason)
	s.signalRepositoryRestart()
	return connect.NewError(connect.CodeUnavailable, reason)
}

var errRepositoryRestart = errors.New("repository configuration requires a new pgbackrestd instance")

func (s *Server) stopForRepositoryRestart(reason error) {
	s.restartReason.CompareAndSwap(nil, &reason)
	s.stopAdmission()
}

func (s *Server) signalRepositoryRestart() {
	s.serveMu.Lock()
	defer s.serveMu.Unlock()
	if s.serveCancel != nil {
		s.serveCancel()
	}
}

// An unproven rollback cannot be repaired by the same instance. Retire its
// authorization before a new process renders a coherent configuration.
func (s *Server) closeAfterFailedRollback(floor int64, cause, rollbackErr error) {
	reason := fmt.Errorf("%w: Configure failed (%w) and rollback failed (%w)", errRepositoryRestart, cause, rollbackErr)
	s.stopForRepositoryRestart(reason)
	s.configuredFlag.Store(false)
	s.mu.Lock()
	s.revision = max(s.revision, floor)
	s.mu.Unlock()
	s.setStateError(reason.Error())
	if err := s.updateWALCutover(""); err != nil {
		reason = errors.Join(reason, fmt.Errorf("revoke WAL authorization after failed rollback: %w", err))
		s.restartReason.Store(&reason)
		s.logger.Error("revoke WAL authorization after failed rollback", "error", err)
	}
	s.signalRepositoryRestart()
}

// applyConfigure writes everything a Configure changes on disk, and only what
// differs: multipooler configures on every start, and a Configure that changes
// nothing must not restart the 8432 server (that kills a standby's in-flight
// remote backup through this primary). The state file goes last: it is the
// record of what was accepted, so a failure before it leaves a restart on the
// previous list.
//
// The 8432 server runs sandboxed with a file rule on pgpass, and Landlock pins
// a file rule to the inode open when the ruleset was built. pgpass is replaced
// by temp file plus rename, so a server that kept running would lose read
// access to it (libpq then skips it silently and a standby backup fails with
// "no password supplied"). The server is paused around any write of the three
// files and restarts on the new inodes; a Configure that leaves every file as
// it is (and so the repository mapping, cipher-type and segment-sized queue
// they render) does not touch it, and a changed revision alone only rewrites
// the state file. Pauses nest, so this composes with a restore's own pause.
// pgpass is the only file-level rule on a file the sidecar replaces: the rest
// are directories, the binary, device nodes, and the CA file the operator
// mounts, which the sidecar never rewrites. The secrets snapshot is already
// swapped by the caller and read by S3-command children at spawn.
func (s *Server) applyConfigure(st persistedState, snap RepoSnapshot) error {
	if err := s.pinScope(); err != nil {
		return err
	}
	pgpass, havePgpass, err := s.pgpassBody()
	if err != nil {
		return err
	}
	serverConf, err := s.serverConfBody()
	if err != nil {
		return err
	}
	clientConf, err := s.clientConfBody(st, snap)
	if err != nil {
		return err
	}
	writePgpass := havePgpass && !fileHolds(s.cfg.stateSub(filePgpass), pgpass)
	writeServer := !fileHolds(s.cfg.stateSub(fileServerConf), serverConf)
	writeClient := !fileHolds(s.cfg.stateSub(fileClientConf), clientConf)
	if writePgpass || writeServer || writeClient {
		resume := s.pause()
		defer resume()
	}
	if writePgpass {
		if err := s.writeFile(s.cfg.stateSub(filePgpass), pgpass, 0o600); err != nil {
			return err
		}
	}
	if writeServer {
		if err := s.writeFile(s.cfg.stateSub(fileServerConf), serverConf, 0o600); err != nil {
			return err
		}
	}
	if writeClient {
		if err := s.writeFile(s.cfg.stateSub(fileClientConf), clientConf, 0o600); err != nil {
			return err
		}
	}
	return s.writeState(st)
}

// serverPort is the pgBackRest TLS server port as the wire type. Config.Validate
// holds it to 1..65535 before the server exists; the check here keeps the
// conversion safe on its own, and an out-of-range value reads as 0, a port no
// caller can connect to.
func (s *Server) serverPort() uint32 {
	port := s.cfg.ServerPort
	if port < 1 || port > math.MaxUint16 {
		return 0
	}
	return uint32(port)
}

// status reports the sidecar's state. It has no failure path: every problem
// it could hit shows in a field instead. generations_with_keys comes from the
// key file as it is now, not as of the last Configure, so a caller can see a
// rotated Secret before sending the Configure that needs it.
func (s *Server) status(ctx context.Context) *pb.StatusResponse {
	rev, repos := s.held()
	resp := &pb.StatusResponse{
		Configured:              s.configured(),
		Revision:                rev,
		ServerUp:                s.serverUp(),
		ServerPort:              s.serverPort(),
		PgbackrestVersion:       s.pgbackrestVersion(),
		LocationFingerprint:     s.cfg.locationFingerprint(),
		RepositoryScope:         s.scope,
		S3TlsVerifyDisabled:     s.cfg.LocationType == LocationS3 && s.cfg.S3SkipTLSVerify,
		StateError:              s.stateError(),
		WalAuthorizationMissing: s.configured() && !s.walCutoverPublished(),
		RestoreStartPending:     s.startPending.Load() > 0,
		RestoreInProgress:       s.restoreActive.Load() > 0,
		LastRestoreSucceeded:    s.lastRestoreOK.Load(),
		ActiveCommands:          s.activeCommands(),
		ActiveRuns:              s.activeRuns(),
		DeleteUnproven:          s.deleteLatched(),
	}
	if resp.GetWalAuthorizationMissing() {
		if resp.StateError != "" {
			resp.StateError += "; "
		}
		resp.StateError += "WAL authorization token is not published for this instance"
	}
	if run := s.settledDelete.Load(); run != nil {
		resp.SettledStanzaDeleteRunId = *run
	}

	if resp.DeleteUnproven {
		resp.DeleteUnprovenReason = s.unprovenReason()
	}
	s.restoreMu.Lock()
	resp.RestoreIncarnation = s.incarnation
	resp.InstanceId = s.incarnation
	resp.LifecycleProtocolVersion = 1
	if s.restoreRecord != nil {
		resp.RestoreResult = proto.Clone(s.restoreRecord).(*pb.RestoreResult)
	}
	s.restoreMu.Unlock()
	for _, r := range repos {
		resp.Repos = append(resp.Repos, &pb.RepoGeneration{Generation: r.Generation, RepoNumber: r.RepoNumber})
	}
	if !resp.Configured {
		s.mu.RLock()
		for _, r := range s.setAsideRepos {
			resp.SetAsideRepos = append(resp.SetAsideRepos, &pb.RepoGeneration{Generation: r.Generation, RepoNumber: r.RepoNumber})
		}
		s.mu.RUnlock()
	}
	if s.cfg.CipherKeyFile != "" {
		// An unreadable key file shows as no keys: health calls Status, and a
		// Status that fails would hide the very condition it reports.
		keys, err := loadCipherKeys(s.cfg.CipherKeyFile)
		if err != nil {
			s.logger.WarnContext(ctx, "status: cipher key file unreadable", "error", err)
		}
		for gen, pass := range keys {
			if pass != "" {
				resp.GenerationsWithKeys = append(resp.GenerationsWithKeys, gen)
				// The same function the pgbackrest_repos rows store, so a row
				// seeded from here matches. The key itself is never returned or
				// logged.
				if resp.GenerationFingerprints == nil {
					resp.GenerationFingerprints = map[uint32]string{}
				}
				resp.GenerationFingerprints[gen] = backup.CipherKeyFingerprint(pass)
			}
		}
		slices.Sort(resp.GenerationsWithKeys)
	}
	return resp
}

// pgbackrestVersion returns the version learned so far and never waits for a
// child: health calls Status, and a slow or broken pgbackrest must not stall
// it. When the version is unknown and no attempt is running or recent, a
// background probe starts; a failure is remembered for versionRetryTTL so a
// broken binary is not re-run on every Status.
func (s *Server) pgbackrestVersion() string {
	s.versionMu.Lock()
	defer s.versionMu.Unlock()
	if s.version != "" {
		return s.version
	}
	if !s.versionBusy && (s.versionFailedAt.IsZero() || time.Since(s.versionFailedAt) >= versionRetryTTL) {
		s.versionBusy = true
		s.goBackground(s.probeVersion)
	}
	return ""
}

func (s *Server) probeVersion() {
	ctx, cancel := context.WithTimeout(s.backgroundCtx(), versionTimeout)
	defer cancel()
	var buf bytes.Buffer
	code, err := s.runChild(ctx, KindS3Command, cmdVersion, nil, &buf, io.Discard)
	version := ""
	if err == nil && code == 0 {
		if f := strings.Fields(buf.String()); len(f) > 0 {
			version = f[len(f)-1]
		}
	}
	if version == "" {
		s.logger.WarnContext(ctx, "pgbackrest version", "exit_code", code, "error", err)
	}
	s.versionMu.Lock()
	defer s.versionMu.Unlock()
	s.versionBusy = false
	if version == "" {
		s.versionFailedAt = time.Now()
		return
	}
	s.version = version
}

// goBackground runs f in a goroutine that stopBackground waits for. Once
// stopBackground has begun it refuses (false) rather than add to a WaitGroup
// being waited on.
func (s *Server) goBackground(f func()) bool {
	s.bgMu.Lock()
	defer s.bgMu.Unlock()
	if s.bgStopped {
		return false
	}
	s.pg.bg.Go(f)
	return true
}

// backgroundCtx is the context of the serving process, so work that outlives
// a request ends with Run. It is Background only for a Server that is not
// running.
func (s *Server) backgroundCtx() context.Context {
	if c := s.serveCtx.Load(); c != nil {
		return *c
	}
	return context.Background() //nolint:gocritic // a Server that is not running has no serving context
}

// run executes one allowlisted command and returns its exit code.
func (s *Server) run(ctx context.Context, req *pb.RunRequest, out *streamSender) (int, error) {
	if err := checkRequest(req); err != nil {
		return 0, err
	}
	cmd, args := req.GetCommand(), req.GetArgs()
	name, ok := pgbackrestCommand(cmd)
	if !ok {
		// Not a plain command: stanza delete and spool reset go through runExclusive.
		return 0, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("%v is not run through the ordinary path", cmd))
	}
	if !s.configured() {
		return 0, connect.NewError(connect.CodeFailedPrecondition, errors.New("not configured: no Configure has been accepted"))
	}
	// Registered before the gate, so Status shows the run from the moment it is
	// accepted until its child is reaped.
	lc := s.trackRun(ctx, cmd, req.GetRunId())
	defer s.untrackChild(lc)
	if cmd == pb.Command_COMMAND_RESTORE {
		return s.runRestore(ctx, args, out)
	}
	release, gated := s.gate.TryEnter()
	if !gated {
		return 0, connect.NewError(connect.CodeUnavailable, errors.New("the repository is quiesced"))
	}
	defer release()
	if cmd == pb.Command_COMMAND_STANZA_CREATE && s.deleteLatched() {
		return 0, deleteUnprovenError()
	}
	argv := s.withFixedArgs(cmd, args)
	if cmd == pb.Command_COMMAND_REPO_LS {
		argv = append(argv, repoLsPath(req))
	}
	code, err := s.runChild(ctx, KindS3Command, name, argv, out.writer(false), out.writer(true))
	return code, runError(ctx, err)
}

func runError(ctx context.Context, err error) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return connect.NewError(connect.CodeCanceled, err)
	default:
		return connect.NewError(connect.CodeInternal, err)
	}
}

// withFixedArgs appends the flags the sidecar owns. The allowlist already
// refuses each of these from a caller, so none can appear twice.
func (s *Server) withFixedArgs(cmd pb.Command, args []string) []string {
	argv := slices.Clone(args)
	switch cmd {
	case pb.Command_COMMAND_BACKUP:
		if slices.ContainsFunc(args, func(a string) bool { return strings.HasPrefix(a, "--pg2-host=") }) {
			cert, key, ca := constants.PgBackRestCertFiles(s.cfg.TLSCertDir)
			argv = append(argv,
				"--pg2-host-type=tls",
				"--pg2-host-ca-file="+ca,
				"--pg2-host-cert-file="+cert,
				"--pg2-host-key-file="+key,
			)
		}
	case pb.Command_COMMAND_RESTORE:
		argv = append(argv, "--recovery-option=restore_command="+strings.ReplaceAll(s.restoreCommand(), "'", "''"))
	}
	return argv
}

// restoreCommand is the restore_command recovery fetches WAL with, rendered by
// the function multipooler writes its own with.
func (s *Server) restoreCommand() string {
	return backup.RestoreWALCommand
}

func (s *Server) pause() func() {
	if s.pauseFn != nil {
		return s.pauseFn()
	}
	return s.pauseServer()
}

// runRestore stops everything that uses the repository, restores, and starts
// everything again. The gate keeps new commands and WAL requests out for the
// whole time; "pgbackrest stop" keeps archive-push out (it does not stop
// archive-get, which the gate covers).
//
// Once the gate is closed nothing here may be cut short by the client: a
// multipooler that disconnects retries, and returning with the stop file in
// place would wedge archiving. The deferred start, resume and reopen run on
// every path, in that order. Every child is bounded (the restore by
// restoreTimeout, each stop and start by restoreStepTimeout) and a timeout
// ends only its own step, so a stalled repository or a wedged pgbackrest
// reopens the gate instead of holding it until the sidecar is restarted.
func (s *Server) runRestore(ctx context.Context, args []string, out *streamSender) (exit int, err error) {
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	if s.deleteLatched() {
		return 0, deleteUnprovenError()
	}
	// Visible to Status for the whole sequence, so a caller whose Run call
	// failed can tell the restore is still writing the data directory.
	s.restoreActive.Add(1)
	defer s.restoreActive.Add(-1)
	reopen, gerr := s.gate.Close(ctx, restoreDrainWait)
	if gerr != nil {
		return 0, connect.NewError(connect.CodeUnavailable, fmt.Errorf("could not quiesce for restore: %w", gerr))
	}
	defer reopen()
	// Checked again under the closed gate: a stanza delete can latch between the
	// admission check above and Close, leaving the stop file in place, and this
	// restore's own start would lift it.
	if s.deleteLatched() {
		return 0, deleteUnprovenError()
	}
	resume := s.pause()
	defer resume()

	rctx := context.WithoutCancel(ctx)
	defer func() {
		// A restore that succeeded is not repeated because start failed, so
		// its result stands; the stop file is cleared by the background retry.
		_ = s.restartRepository(rctx, out, restoreStepTimeout)
	}()

	// A stop file left by an earlier restore or a failed start makes
	// "stop --force" a no-op that signals nobody, so a live async worker would
	// survive the barrier. The gate is closed, so clearing it first cannot let
	// a push in.
	if code, serr := s.runStep(rctx, out, restoreStepTimeout, cmdStart, nil); serr != nil || code != 0 {
		return code, serr
	}
	code, rerr := s.runStep(rctx, out, restoreStepTimeout, cmdStop, []string{"--force"})
	if rerr != nil || code != 0 {
		// Without the stop barrier a restore could race an archive worker. A
		// stop that timed out counts as failed: the unwinding still runs.
		return code, rerr
	}
	barrierCtx, barrierCancel := context.WithTimeout(rctx, workerStopWait)
	barrierErr := s.quiesceWorkers(barrierCtx)
	barrierCancel()
	if barrierErr != nil {
		return -1, barrierErr
	}
	if err := s.cleanupRestoreData(ctx); err != nil {
		return -1, err
	}
	if cerr := s.clearPrefetchQueue(); cerr != nil {
		return 0, connect.NewError(connect.CodeInternal, fmt.Errorf("clear archive-get queue: %w", cerr))
	}
	restoreCtx, cancel := context.WithTimeout(rctx, restoreTimeout)
	defer cancel()
	s.lastRestoreOK.Store(false)
	code, rerr = s.runChild(restoreCtx, KindS3Command, cmdRestore, s.withFixedArgs(pb.Command_COMMAND_RESTORE, args), out.writer(false), out.writer(true))
	finishCtx, finishCancel := context.WithTimeout(rctx, workerStopWait)
	finishErr := s.quiesceWorkers(finishCtx)
	finishCancel()
	if finishErr != nil {
		return -1, finishErr
	}
	s.lastRestoreOK.Store(rerr == nil && code == 0)
	if rerr != nil && restoreCtx.Err() != nil && rctx.Err() == nil {
		return -1, connect.NewError(connect.CodeDeadlineExceeded, fmt.Errorf("restore exceeded %s: %w", restoreTimeout, rerr))
	}
	return code, runError(rctx, rerr)
}

// restartRepository lifts the stop file, retrying a few times in place. A
// persistent failure is handed to a background retry and returned, so the
// caller can fail its own request when archiving is left stopped.
func (s *Server) restartRepository(ctx context.Context, out *streamSender, timeout time.Duration) error {
	if s.deleteLatched() {
		return deleteUnprovenError()
	}
	code, err := s.startRepository(ctx, out, timeout)
	if err == nil && code == 0 {
		return nil
	}
	s.logger.ErrorContext(ctx, "pgbackrest start failed; retrying in the background", "exit_code", code, "error", err)
	s.startPending.Add(1)
	if !s.goBackground(func() {
		defer s.startPending.Add(-1)
		s.retryStart(s.backgroundCtx())
	}) {
		s.startPending.Add(-1) // shutting down: the boot start clears the file next run
	}
	if err == nil {
		err = fmt.Errorf("pgbackrest start exited %d", code)
	}
	return err
}

// startRepository lifts the stop file, retrying a few times in place; the
// caller hands a persistent failure to retryStart.
func (s *Server) startRepository(ctx context.Context, out *streamSender, timeout time.Duration) (code int, err error) {
	for attempt := 1; attempt <= startAttempts; attempt++ {
		code, err = s.runStep(ctx, out, timeout, cmdStart, nil)
		if err == nil && code == 0 {
			return 0, nil
		}
		s.logger.ErrorContext(ctx, "pgbackrest start failed", "attempt", attempt, "exit_code", code, "error", err)
		if attempt < startAttempts {
			time.Sleep(startRetryDelay)
		}
	}
	return code, err
}

// runStep runs one child of a quiesced sequence (stop, start, stanza-delete)
// under timeout. A timeout returns DeadlineExceeded, which callers treat as
// that step failing; any other failure is reported as runChild's would be.
func (s *Server) runStep(ctx context.Context, out *streamSender, timeout time.Duration, command string, args []string) (int, error) {
	stepCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	code, err := s.runChild(stepCtx, KindS3Command, command, args, out.writer(false), out.writer(true))
	if err != nil && stepCtx.Err() != nil && ctx.Err() == nil {
		return -1, connect.NewError(connect.CodeDeadlineExceeded, fmt.Errorf("pgbackrest %s exceeded %s: %w", command, timeout, err))
	}
	return code, runError(ctx, err)
}

// clearPrefetchQueue empties archive-get's prefetch directory. Restore may not
// write spool/archive, and WAL prefetched before the restore belongs to the
// timeline being replaced. PID 1 does this itself, through safefs because
// children can plant links in spool/.
func (s *Server) clearPrefetchQueue() error {
	spool, err := s.activeRepoSpool()
	if err != nil {
		return err
	}
	root, err := safefs.OpenRoot(spool)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	return root.RemoveAll("archive/" + Stanza + "/in")
}

// streamSender carries a child's output to the response stream. A child's
// stdout and stderr are copied by separate goroutines, and a stream is not
// safe for concurrent Send, so one pump goroutine sends from a bounded queue.
// For a restore, a write that finds the queue full is dropped (and reported as
// truncation on the final message): a client that stays connected but stops
// reading must not fill the child's pipe and hang it with the gate closed. Any
// other command blocks, ending only with its request. After the first failed Send (the client went away)
// output is likewise dropped without failing the child, which must not die on
// a write error halfway through a restore.
type streamSender struct {
	stream interface{ Send(*pb.RunOutput) error }
	queue  chan *pb.RunOutput
	done   chan struct{}
	mu     sync.Mutex
	err    error
	// blockUntil, when set, makes a write wait for queue space until it is
	// done instead of dropping; it is the request context.
	blockUntil context.Context
	// truncated records that a chunk was dropped.
	truncated atomic.Bool
}

// sendQueueLen is a variable only so a test can fill the queue cheaply.
var sendQueueLen = 256

// sendDrainTimeout is a variable only so a test need not wait it out.
var sendDrainTimeout = 5 * time.Second

func newStreamSender(stream interface{ Send(*pb.RunOutput) error }) *streamSender {
	o := &streamSender{stream: stream, queue: make(chan *pb.RunOutput, sendQueueLen), done: make(chan struct{})}
	go func() {
		defer close(o.done)
		for m := range o.queue {
			_ = o.sendNow(m) // a failed Send latches in o.err
		}
	}()
	return o
}

func (o *streamSender) sendNow(m *pb.RunOutput) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil {
		return o.err
	}
	o.err = o.stream.Send(m)
	return o.err
}

// finish flushes queued output and then sends the final message. A pump stuck
// in Send on a client that stopped reading is abandoned after a bound.
func (o *streamSender) finish(final *pb.RunOutput) error {
	close(o.queue)
	select {
	case <-o.done:
	case <-time.After(sendDrainTimeout):
		return errors.New("client stopped reading the output stream")
	}
	if final == nil {
		return nil
	}
	return o.sendNow(final)
}

type chunkWriter struct {
	o          *streamSender
	stderr     bool
	detached   chan struct{}
	detachOnce sync.Once
}

func (o *streamSender) writer(stderr bool) io.Writer {
	return &chunkWriter{o: o, stderr: stderr, detached: make(chan struct{})}
}

// detachOutput interrupts a backpressured Write before the worker's relay
// drops this writer. No worker output goroutine may retain the response stream
// after foreground completion. Dropped output remains explicit on the wire.
func (w *chunkWriter) detachOutput(truncated bool) {
	if truncated {
		w.o.truncated.Store(true)
	}
	w.detachOnce.Do(func() { close(w.detached) })
}

func (w *chunkWriter) Write(p []byte) (int, error) {
	select {
	case <-w.detached:
		return len(p), nil
	default:
	}
	b := bytes.Clone(p)
	m := &pb.RunOutput{Chunk: &pb.RunOutput_Stdout{Stdout: b}}
	if w.stderr {
		m = &pb.RunOutput{Chunk: &pb.RunOutput_Stderr{Stderr: b}}
	}
	if w.o.blockUntil != nil {
		select {
		case w.o.queue <- m:
		case <-w.o.blockUntil.Done():
			w.o.truncated.Store(true)
		case <-w.detached:
			w.o.truncated.Store(true)
		}
		return len(p), nil
	}
	select {
	case w.o.queue <- m:
	default:
		w.o.truncated.Store(true)
	}
	return len(p), nil
}

// syncDirectory makes the entries of dir durable. It is a variable so a test
// can make the sync fail.
var syncDirectory = func(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// testHookConfigureSnapshotBuilt, when set, is called by a Configure after it
// has read the key files and before it publishes anything.
var testHookConfigureSnapshotBuilt func()
