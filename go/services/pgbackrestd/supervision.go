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
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/pgbackreststate"

	"golang.org/x/sys/unix"
)

// SupervisorSubcommand is routed before command parsing, including in test binaries.
//
// The name carries the version of the protocol between a sidecar and the
// supervisors it starts (the spec, the events and their order). The sidecar
// re-executes its own path for each supervisor, and the file at that path can
// be replaced while the sidecar runs. A binary that speaks another version
// does not know this name, so it exits without reading the spec and starts
// nothing, instead of acting on a protocol whose guarantees it does not give:
// the sidecar reads "exited without an Accepted event" as "started no worker",
// which is only true of a supervisor that writes Accepted before it starts
// one. Change the name whenever the spec, an event, or the order of the
// events changes.
const SupervisorSubcommand = "worker-supervisor-v3"

var (
	workerStopWait = backup.WorkerStopWait
	// Allow buffered foreground output to drain. This is an output truncation
	// bound, never a process-quiescence test; tests shorten it.
	foregroundDrainWait = killWaitDelay
)

type workerSpec struct {
	Argv           []string
	Marker         string
	DeleteLifetime bool
}
type workerEvent struct {
	// Accepted is the supervisor's first event: it holds the complete worker
	// spec and is about to act on it. A supervisor starts a worker only after
	// this event has been written, so a supervisor that exits without the
	// sidecar ever reading it has started nothing.
	Accepted bool   `json:",omitempty"`
	Spawned  int    `json:",omitempty"`
	Exit     *int   `json:",omitempty"`
	Quiet    bool   `json:",omitempty"`
	Error    string `json:",omitempty"`
}

// testHookSupervisor, when set, is called with "started" once a supervisor
// process exists and before its spec is written, and with "accepted" when the
// supervisor's Accepted event has been read.
var testHookSupervisor func(stage string, pid int)

type ownedWorker struct {
	control    *os.File
	once       sync.Once
	done       chan struct{}
	foreground chan workerEvent
	err        error // published by closing done
	// unstarted is set, with err nil, when the supervisor exited before it
	// accepted its spec: no worker exists, so there is nothing left to settle,
	// but the command it was meant to run did not run. Published by closing
	// done.
	unstarted error
}

func (w *ownedWorker) stop() {
	w.once.Do(func() {
		if w.control != nil {
			_ = w.control.Close()
		}
	})
}

func (w *ownedWorker) wait(ctx context.Context) error {
	select {
	case <-w.done:
		return w.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// acquireOwnership runs before any socket replacement or startup cleanup. The
// lock inode is NEVER unlinked. Supervisors inherit its open file description.
// Unsettled same-domain markers fail closed even with a free lock. Only the
// narrow serialized PID-1 container-replacement contract can retire prior-domain
// markers; process identity changes alone are never evidence of quiescence.
func (s *Server) acquireOwnership() error {
	fd, err := unix.Open(s.cfg.stateSub(pgbackreststate.InstanceLockName), unix.O_CREAT|unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0o600)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), "instance.lock")
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		return fmt.Errorf("another sidecar or its workers still own this state directory: %w", err)
	}
	if err := pgbackreststate.ValidateServingProtocol(f); err != nil {
		f.Close()
		return fmt.Errorf("unrecognized supervision protocol: %w", err)
	}
	owner, err := currentWorkerOwner()
	if err != nil {
		f.Close()
		return fmt.Errorf("establish worker process domain: %w", err)
	}
	s.workerOwner = owner
	if err := s.recoverWorkerMarkers(); err != nil {
		f.Close()
		return err
	}
	if err := pgbackreststate.RecordSupervision(s.cfg.StateDir, f); err != nil {
		f.Close()
		return fmt.Errorf("record supervision protocol: %w", err)
	}
	s.instanceLock = f
	return nil
}

// workerObserverKey carries a func(*ownedWorker) in a context. runOwned calls it
// with the worker it registers for that run, so a caller whose own bookkeeping
// must outlive the call (a stanza delete's active_commands entry) can wait for
// that worker's positive settlement.
type workerObserverKey struct{}

func withWorkerObserver(ctx context.Context, observe func(*ownedWorker)) context.Context {
	return context.WithValue(ctx, workerObserverKey{}, observe)
}

// runOwned separates foreground completion from lifetime ownership. An async
// archive command can return while its supervisor stays in workers. Only a
// positive Quiet event AND successful supervisor exit release that entry.
func (s *Server) runOwned(ctx context.Context, child *exec.Cmd, stdout, stderr io.Writer, kind Kind, command string) (exit int, runErr error) {
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	s.workersMu.Lock()
	if s.workersClosing || s.restartReason.Load() != nil {
		s.workersMu.Unlock()
		return -1, errors.New("worker admission closed")
	}
	marker := s.cfg.stateSub("worker-" + uuid.NewString() + ".pending")
	record, err := s.workerMarkerBytes()
	if err != nil {
		s.workersMu.Unlock()
		return -1, err
	}
	spawned := false
	defer func() {
		// Start returning an error proves no supervisor was created. After a
		// successful Start the supervisor retires the marker, or the event
		// reader below does when the supervisor is seen to have exited before
		// it accepted its spec.
		if !spawned {
			runErr = errors.Join(runErr, retireWorkerMarker(marker))
		}
	}()
	if err := privateWrite(marker, record); err != nil {
		s.workersMu.Unlock()
		return -1, err
	}
	controlR, controlW, err := os.Pipe()
	if err != nil {
		s.workersMu.Unlock()
		return -1, err
	}
	eventsR, eventsW, err := os.Pipe()
	if err != nil {
		controlR.Close()
		controlW.Close()
		s.workersMu.Unlock()
		return -1, err
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		controlR.Close()
		controlW.Close()
		eventsR.Close()
		eventsW.Close()
		s.workersMu.Unlock()
		return -1, err
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		controlR.Close()
		controlW.Close()
		eventsR.Close()
		eventsW.Close()
		outR.Close()
		outW.Close()
		s.workersMu.Unlock()
		return -1, err
	}
	// The instance lock belongs only to the supervisor, never to the sandboxed
	// pgBackRest process. The supervisor must survive sidecar death to reap it.
	// Explicit lifetime pipe, not context-driven process-group cancellation.
	cmd := exec.Command(s.self, SupervisorSubcommand)
	cmd.SysProcAttr = supervisorSysProcAttr()
	cmd.Env = child.Env
	cmd.ExtraFiles = []*os.File{controlR, eventsW, s.instanceLock, outW, errW}
	deleteLifetime, hasDeleteLifetime := ctx.Value(deletePipesKey{}).(deletePipes)
	if hasDeleteLifetime && command == cmdStanzaDelete {
		cmd.ExtraFiles = append(cmd.ExtraFiles, deleteLifetime.stop, deleteLifetime.proof)
	} else {
		hasDeleteLifetime = false
	}
	cmd.Stderr = os.Stderr
	err = cmd.Start()
	controlR.Close()
	eventsW.Close()
	outW.Close()
	errW.Close()
	if err != nil {
		controlW.Close()
		eventsR.Close()
		outR.Close()
		errR.Close()
		s.workersMu.Unlock()
		return -1, err
	}
	spawned = true
	s.children.Store(cmd.Process.Pid, struct{}{})
	if kind == KindServer {
		s.serverSupervisorPID.Store(int64(cmd.Process.Pid))
	}
	w := &ownedWorker{control: controlW, done: make(chan struct{}), foreground: make(chan workerEvent, 1)}
	if s.workers == nil {
		s.workers = map[*ownedWorker]struct{}{}
	}
	s.workers[w] = struct{}{}
	if testHookSupervisor != nil {
		testHookSupervisor("started", cmd.Process.Pid)
	}
	if observe, ok := ctx.Value(workerObserverKey{}).(func(*ownedWorker)); ok {
		observe(w)
	}
	go func() {
		defer eventsR.Close()
		decoder := json.NewDecoder(eventsR)
		quiet := false
		accepted := false
		events := 0
		decodeEndedAtEOF := false
		var failure error
		for {
			var event workerEvent
			if err := decoder.Decode(&event); err != nil {
				if !errors.Is(err, io.EOF) {
					failure = err
				} else {
					decodeEndedAtEOF = true
				}
				break
			}
			events++
			if event.Accepted && !accepted {
				accepted = true
				if testHookSupervisor != nil {
					testHookSupervisor("accepted", cmd.Process.Pid)
				}
			}
			if event.Spawned != 0 && kind == KindServer {
				s.serverPID.Store(int64(event.Spawned))
			}
			if event.Exit != nil {
				w.foreground <- event
			}
			if event.Error != "" && event.Exit == nil {
				failure = errors.New(event.Error)
			}
			if event.Quiet {
				quiet = true
			}
		}
		if err := cmd.Wait(); err != nil {
			failure = err
		}
		if !quiet && failure == nil {
			failure = errors.New("supervisor exited without quiescence acknowledgement")
		}
		var unstarted error
		if failure != nil && !accepted && events == 0 && decodeEndedAtEOF {
			// The supervisor is gone (Wait returned and its end of the event
			// pipe is closed) and it never wrote Accepted, the event that
			// precedes every worker start. A supervisor killed between its
			// fork and the delivery of its spec ends here: it started nothing,
			// so its marker records no worker and is retired. A supervisor
			// that wrote Accepted and then died is not covered, whether or not
			// it got as far as starting the worker.
			if err := retireWorkerMarker(marker); err != nil {
				failure = errors.Join(failure, fmt.Errorf("retire the marker of a supervisor that accepted nothing: %w", err))
			} else {
				unstarted = fmt.Errorf("worker supervisor exited before it accepted its worker: %w", failure)
				failure = nil
			}
		}
		s.children.Delete(cmd.Process.Pid)
		if kind == KindServer {
			s.serverPID.Store(0)
			s.serverSupervisorPID.Store(0)
		}
		w.err = failure
		w.unstarted = unstarted
		w.stop()
		s.workersMu.Lock()
		// Failed entries stay latched: no subsequent restore may ignore them.
		if failure == nil {
			delete(s.workers, w)
		}
		close(w.done)
		s.workersMu.Unlock()
	}()

	var outputMu sync.Mutex
	outRelay := newWorkerOutput(&outputMu, stdout)
	errRelay := newWorkerOutput(&outputMu, stderr)
	outDone, errDone := make(chan error, 1), make(chan error, 1)
	go func() { _, err := io.Copy(outRelay, outR); outR.Close(); outDone <- err }()
	go func() { _, err := io.Copy(errRelay, errR); errR.Close(); errDone <- err }()
	copies := []chan error{outDone, errDone}
	truncated := false
	defer func() { detachWorkerOutputs(truncated, outRelay, errRelay) }()

	// Publish the whole spec before shutdown can close this registered worker's
	// lifetime pipe. Otherwise a normal shutdown could interrupt its initial
	// frame and leave an unnecessarily ambiguous pending marker.
	// A stopped or broken supervisor cannot hold the admission mutex forever.
	// After a failed or partial handoff the marker is left to the event reader
	// above: it retires the marker once the supervisor has exited without
	// writing a single event, and keeps it if the supervisor wrote any.
	handoffErr := controlW.SetWriteDeadline(time.Now().Add(workerStopWait))
	if handoffErr == nil {
		handoffErr = json.NewEncoder(controlW).Encode(workerSpec{Argv: child.Args, Marker: marker, DeleteLifetime: hasDeleteLifetime})
		handoffErr = errors.Join(handoffErr, controlW.SetWriteDeadline(time.Time{}))
	}
	s.workersMu.Unlock()
	if handoffErr != nil {
		w.stop()
		return -1, handoffErr
	}
	var event workerEvent
	select {
	case event = <-w.foreground:
	case <-ctx.Done():
		w.stop()
		waitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), workerStopWait)
		defer cancel()
		if err := w.wait(waitCtx); err != nil {
			return -1, fmt.Errorf("cancel quiescence: %w", err)
		}
		return -1, ctx.Err()
	case <-w.done:
		select {
		case event = <-w.foreground:
		default:
			if w.unstarted != nil {
				return -1, w.unstarted
			}
			return -1, fmt.Errorf("worker failed before foreground result: %w", w.err)
		}
	}
	if ctx.Err() != nil {
		w.stop()
		waitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), workerStopWait)
		defer cancel()
		if err := w.wait(waitCtx); err != nil {
			return -1, err
		}
		return -1, ctx.Err()
	}

	// Normally pgBackRest's daemon closes stdio. If a descendant retains it,
	// foreground completion must still be independent of lifetime ownership.
	// After this bound, detach response sinks and continue draining to discard.
	drainCtx, cancel := context.WithTimeout(ctx, foregroundDrainWait)
	defer cancel()
	for _, done := range copies {
		select {
		case err := <-done:
			if err != nil {
				w.stop()
				return -1, err
			}
		case <-drainCtx.Done():
			truncated = true
			if ctx.Err() != nil {
				w.stop()
				return -1, ctx.Err()
			}
			// Wire sinks report truncation explicitly. WAL operations only consume
			// the foreground exit code. Never let a raw parser trust partial output.
			if (outRelay.cancel == nil || errRelay.cancel == nil) && command != cmdArchivePush && command != cmdArchiveGet {
				return -1, errors.New("worker retained foreground output pipes; output truncated")
			}
			return *event.Exit, nil
		}
	}

	if event.Error != "" {
		return -1, errors.New(event.Error)
	}
	return *event.Exit, nil
}

func (s *Server) quiesceWorkers(ctx context.Context) error {
	s.workersMu.Lock()
	workers := make([]*ownedWorker, 0, len(s.workers))
	for w := range s.workers {
		workers = append(workers, w)
		w.stop()
	}
	s.workersMu.Unlock()
	for _, w := range workers {
		if err := w.wait(ctx); err != nil {
			return fmt.Errorf("worker quiescence unproven: %w", err)
		}
	}
	return nil
}

// SupervisorMain owns exactly one invocation and every descendant. This helper
// is deliberately outside Landlock; only its child receives the child policy.
// No control, status or instance-lock descriptor is passed to that child.
func SupervisorMain() error {
	// Inherited ExtraFiles are not automatically CLOEXEC in a Go re-exec.
	// Without this, a daemon can keep the lifetime/event/lock/output FDs open
	// even after redirecting its stdio, defeating both EOF and output draining.
	for fd := 3; fd <= 7; fd++ {
		syscall.CloseOnExec(fd)
	}
	control := os.NewFile(3, "lifetime")
	events := os.NewFile(4, "events")
	lock := os.NewFile(5, "instance-lock")
	defer lock.Close()
	stdout, stderr := os.NewFile(6, "stdout"), os.NewFile(7, "stderr")
	defer stdout.Close()
	defer stderr.Close()
	var spec workerSpec
	decoder := json.NewDecoder(control)
	if err := decoder.Decode(&spec); err != nil {
		return err
	}
	if len(spec.Argv) == 0 {
		return errors.New("missing worker argv")
	}
	if err := becomeSubreaper(); err != nil {
		return err
	}
	// Decode may leave encoder whitespace buffered or still in the pipe.
	// Only EOF/read failure ends ownership, never a successful one-byte read.
	stopping := watchWorkerLifetime(io.MultiReader(decoder.Buffered(), control))
	var directProof, direct *os.File
	if spec.DeleteLifetime {
		syscall.CloseOnExec(8)
		syscall.CloseOnExec(9)
		direct = os.NewFile(8, "delete-lifetime")
		directProof = os.NewFile(9, "delete-quiet")
		defer direct.Close()
		defer directProof.Close()
		directStop := watchWorkerLifetime(direct)
		either, done := make(chan struct{}), make(chan struct{})
		defer close(done)
		sidecarStop := stopping
		go func() {
			select {
			case <-sidecarStop:
			case <-directStop:
			case <-done:
			}
			close(either)
		}()
		stopping = either
	}
	emitProof := func() {
		if directProof != nil {
			_, _ = directProof.Write([]byte{backup.DeleteQuiet})
		}
	}

	encoder := json.NewEncoder(events)
	// Accepted goes out before anything below can start a worker. If it cannot
	// be written, nothing is started. The sidecar treats a supervisor that
	// exited without this event as one that started no worker.
	if err := encoder.Encode(workerEvent{Accepted: true}); err != nil {
		// Nobody is reading: the sidecar is gone, and with it the reader that
		// would have retired the marker. This process holds the complete spec
		// and has started nothing, so the marker records no worker.
		retireErr := retireWorkerMarker(spec.Marker)
		if retireErr == nil {
			emitProof()
		}
		return errors.Join(err, retireErr)
	}
	neverSpawned := func(cause error) error {
		code := -1
		_ = encoder.Encode(workerEvent{Exit: &code, Error: cause.Error()})
		if err := retireWorkerMarker(spec.Marker); err != nil {
			return err
		}
		emitProof()
		return encoder.Encode(workerEvent{Quiet: true})
	}
	// This live supervisor has decoded the complete spec and knows it has not
	// spawned a child. This is not recovery after an unknown supervisor death.
	select {
	case <-stopping:
		return neverSpawned(errors.New("sidecar stopped before worker spawn"))
	default:
	}
	if direct != nil {
		fds := []unix.PollFd{{Fd: int32(direct.Fd()), Events: unix.POLLIN}}
		_, err := unix.Poll(fds, 0)
		if err != nil || fds[0].Revents != 0 {
			return neverSpawned(errors.New("delete caller withdrew before worker spawn"))
		}
	}
	// This process owns all reaping through Wait4, not executil.Wait.
	child := exec.Command(spec.Argv[0], spec.Argv[1:]...)
	child.Env = os.Environ()
	child.Stdout, child.Stderr = stdout, stderr
	child.SysProcAttr = supervisedChildSysProcAttr()
	if err := child.Start(); err != nil {
		return neverSpawned(err)
	}
	pid := child.Process.Pid
	if err := encoder.Encode(workerEvent{Spawned: pid}); err != nil {
		//nolint:gocritic // exclusive Wait4 reaper below must retain PID ownership; stop helpers reap the child
		_ = child.Process.Kill()
	}
	_ = child.Process.Release() // Wait4 below owns ALL reaping, including the root.
	stdout.Close()
	stderr.Close()
	rootDone := false
	var stopAt time.Time
	for {
		select {
		case <-stopping:
			if stopAt.IsZero() {
				stopAt = time.Now()
			}
		default:
		}
		if !stopAt.IsZero() {
			sig := syscall.SIGTERM
			if time.Since(stopAt) >= time.Second {
				sig = syscall.SIGKILL
			}
			if err := signalOwnedChildren(pid, sig); err != nil {
				return err
			}
		}
		var status syscall.WaitStatus
		reaped, err := syscall.Wait4(-1, &status, syscall.WNOHANG, nil)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if errors.Is(err, syscall.ECHILD) {
			if !rootDone {
				return errors.New("lost foreground child")
			}
			if !portableGroupGone(pid) {
				if stopAt.IsZero() {
					stopAt = time.Now()
				}
				time.Sleep(5 * time.Millisecond)
				continue
			}
			// The supervisor retains the portable group anchor through this ACK.
			if err := retireWorkerMarker(spec.Marker); err != nil {
				return err
			}
			emitProof()
			return encoder.Encode(workerEvent{Quiet: true})
		}
		if err != nil {
			return err
		}
		if reaped == pid {
			rootDone = true
			code := status.ExitStatus()
			if status.Signaled() {
				code = 128 + int(status.Signal())
			}
			if err := encoder.Encode(workerEvent{Exit: &code}); err != nil {
				if stopAt.IsZero() {
					stopAt = time.Now()
				}
			}
		}
		if reaped == 0 {
			time.Sleep(5 * time.Millisecond)
		}
	}
}

type lockedWorkerOutput struct {
	mu     *sync.Mutex
	w      io.Writer
	cancel func(bool)
}

func newWorkerOutput(mu *sync.Mutex, w io.Writer) *lockedWorkerOutput {
	relay := &lockedWorkerOutput{mu: mu, w: w}
	if sink, ok := w.(interface{ detachOutput(bool) }); ok {
		relay.cancel = sink.detachOutput
	}
	return relay
}

func (w *lockedWorkerOutput) interrupt(truncated bool) {
	if w.cancel != nil {
		w.cancel(truncated)
	}
}

func (w *lockedWorkerOutput) Write(b []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.w == nil {
		return len(b), nil
	}
	return w.w.Write(b)
}

// Interrupt BOTH sinks before taking the shared lock: one may be inside a
// backpressured Write while holding it. After detachment the drain goroutines
// retain neither a Connect stream nor caller-owned buffers, only nil sinks.
func detachWorkerOutputs(truncated bool, outputs ...*lockedWorkerOutput) {
	for _, output := range outputs {
		output.interrupt(truncated)
	}
	mu := outputs[0].mu
	mu.Lock()
	defer mu.Unlock()
	for _, output := range outputs {
		output.w = nil
		output.cancel = nil
	}
}

// watchWorkerLifetime drains framing leftovers without mistaking them for a
// termination message. The private protocol has one initial JSON frame and EOF
// as its only lifetime signal; it deliberately has no byte-valued stop command.
func watchWorkerLifetime(reader io.Reader) <-chan struct{} {
	ended := make(chan struct{})
	go func() { _, _ = io.Copy(io.Discard, reader); close(ended) }()
	return ended
}

// retireWorkerMarker is only for positively never-spawned or proven settled
// invocations. A missing marker is safe here; a failed directory sync is not.
func retireWorkerMarker(marker string) error {
	if err := os.Remove(marker); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove worker marker: %w", err)
	}
	dir, err := os.Open(filepath.Dir(marker))
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("sync worker marker: %w", err)
	}
	return nil
}
