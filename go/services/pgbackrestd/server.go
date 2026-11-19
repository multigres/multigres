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
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/safefs"
	"github.com/multigres/multigres/go/common/sandbox"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

const shutdownGrace = 10 * time.Second

// Server is the pgbackrestd process.
type Server struct {
	serverState

	cfg Config
	// scope is the repository path below the location's base path, fixed by
	// cfg at start.
	scope  string
	self   string
	token  string
	snap   atomic.Pointer[RepoSnapshot]
	gate   *Gate
	anchor *os.File
	// decision is made once at start and never revisited.
	decision sandbox.Decision
	logger   *slog.Logger
	// bin is the pgBackRest executable; tests substitute a probe.
	bin             string
	serveMu         sync.Mutex
	serveCancel     context.CancelFunc
	closeMu         sync.Mutex
	ownershipClosed bool
	closeErr        error
	workerOwner     workerOwner
	instanceLock    *os.File
	workersMu       sync.Mutex
	workers         map[*ownedWorker]struct{}
	workersClosing  bool
	restoreMu       sync.Mutex
	restoreRecord   *pb.RestoreResult
	restoreRunning  bool
	restoreDone     chan struct{}
	restoreClosed   bool
	restorePoison   error
	incarnation     string
	settledDelete   atomic.Pointer[string]
	// deleteUnproven is non-nil, holding the reason, once a stanza delete's worker
	// could not be proven settled. The stop file stays in place and no start,
	// restore, stanza delete or spool reset runs, and the process exits non-zero.
	// Recovery by restart relies on the container PID-1 contract: the restarted
	// container retires the old domain's worker markers and lifts the stop file at
	// startup. Elsewhere a killed supervisor's marker keeps the next instance from
	// starting until it is removed by hand, and the local provisioner does not
	// restart pgbackrestd. It is never cleared in this process.
	configureGate             *Gate
	deleteMu                  sync.Mutex
	deleteEntry               *registeredDelete
	deleteRegistrationClosed  bool
	retiredDelete             deleteKey
	walCutover                atomic.Pointer[string]
	restartReason             atomic.Pointer[error]
	remapFailure              atomic.Pointer[repositoryHandoffFailure]
	deleteUnproven            atomic.Pointer[string]
	testAfterListenersStarted func()
	// latchExit, when set, replaces the shutdown the latch triggers, so a test can
	// observe it. exitOnce makes the trigger fire once.
	latchExit func()
	exitOnce  sync.Once
}

// New validates cfg, decides once whether children are confined, anchors the
// data volume and prepares the private state directory.
func New(cfg Config) (*Server, error) {
	return newWithProbe(cfg, sandbox.Probe)
}

// newWithProbe is New with the kernel probe injectable, so the decision is
// testable on any host.
func newWithProbe(cfg Config, probe sandbox.ProbeFunc) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	d, err := sandbox.Decide(cfg.sandboxMode(), probe)
	if err != nil {
		return nil, err
	}
	logDecision(slog.Default(), d)
	return newServer(cfg, d)
}

// logDecision is the whole visibility story of the sandbox mode: one line at
// start, at WARN when children run unconfined.
func logDecision(logger *slog.Logger, d sandbox.Decision) {
	level := slog.LevelInfo
	if !d.Enforced() {
		level = slog.LevelWarn
	}
	//nolint:gocritic // start-up entry point: there is no request context yet
	logger.Log(context.Background(), level, "pgbackrestd sandbox decision",
		"requested", string(d.Requested),
		"capability", d.CapabilityText(),
		"effective", string(d.Effective))
}

// command builds the child for one invocation. Under an enforced decision
// every child is wrapped in sandbox-exec, which fails closed; the decision is
// never revisited per child.
func (s *Server) command(ctx context.Context, command string, argv []string) *exec.Cmd {
	if s.decision.Enforced() {
		return sandbox.Command(ctx, s.self, policyFor(command, s.cfg, s.self), argv)
	}
	s.logger.WarnContext(ctx, "running pgBackRest child unconfined", "command", command, "sandbox", string(s.decision.Requested))
	//nolint:gocritic // a cancel must SIGKILL the whole group
	return exec.CommandContext(ctx, argv[0], argv[1:]...) // #nosec G702 -- executable and command words are fixed by the sidecar; configuration and operation arguments are validated.
}

// newServer builds the server for a decision already made. Tests that run fake
// children without Landlock pass an unconfined one.
func newServer(cfg Config, d sandbox.Decision) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// Children are re-executions of this binary, so the path must be the one
	// it actually runs from; it differs under the local provisioner.
	exe, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("locate own executable: %w", err)
	}
	self, err := filepath.EvalSymlinks(exe)
	if err != nil {
		return nil, fmt.Errorf("resolve own executable: %w", err)
	}
	anchor, err := sandbox.OpenAnchor(cfg.DataVolume, cfg.anchorMode())
	if err != nil {
		// Without Landlock there may be no anchor to open (not Linux); an
		// unconfined server has nothing the anchor protects.
		if d.Enforced() || !errors.Is(err, sandbox.ErrUnsupported) {
			return nil, err
		}
		anchor = nil
	}
	closeAnchor := func() {
		if anchor != nil {
			anchor.Close()
		}
	}
	token, err := newCredsToken()
	if err != nil {
		closeAnchor()
		return nil, err
	}
	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		closeAnchor()
		return nil, err
	}

	s := &Server{
		cfg:           cfg,
		self:          self,
		token:         token,
		gate:          NewGate(),
		configureGate: NewGate(),
		anchor:        anchor,
		decision:      d,
		logger:        slog.Default(),
		bin:           "pgbackrest",
	}
	if err := s.acquireOwnership(); err != nil {
		closeAnchor()
		return nil, err
	}
	if err := prepareState(cfg); err != nil {
		s.Close()
		return nil, err
	}
	// A flag change that would move the sidecar to a different repository
	// stops it here, before any child runs against that repository.
	scope, err := cfg.repositoryScope()
	if err != nil {
		s.Close()
		return nil, err
	}
	s.scope = scope
	if err := s.checkScopePin(); err != nil {
		s.Close()
		return nil, err
	}
	if runtime.GOOS != "linux" {
		s.logger.Warn("non-Linux worker fallback: synchronous archive-push/archive-get; detached archive workers disabled")
	}
	s.warnTLSVerifyOff("start")
	if err := s.loadRestoreRecord(); err != nil {
		s.Close()
		return nil, err
	}
	s.walSegBytes.Store(defaultWALSegmentBytes)
	// Fail at startup on an unreadable key file or static key directory. The
	// snapshot stays empty until Configure names the repositories.
	if _, err := s.buildSnapshot(nil); err != nil {
		s.Close()
		return nil, err
	}
	// Revoke stale on-disk authorization before loading any startup mapping,
	// not merely before serving. A delayed response may outlive the old process.
	if err := s.updateWALCutover(""); err != nil {
		s.Close()
		return nil, fmt.Errorf("revoke prior WAL authorization before loading repository state: %w", err)
	}
	s.setRepoSnapshot(RepoSnapshot{})
	if err := s.loadState(); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// binPath returns the pgBackRest executable as a path. A bare name would
// become the child's argv[0], and the asynchronous archive worker pgBackRest
// forks re-executes argv[0] on the child's fixed PATH. That finds
// /usr/bin/pgbackrest in a pod but not one installed elsewhere (Homebrew on a
// dev machine), so the worker would never start and archive-push would wait for
// it until its timeout. The lookup uses PID 1's PATH, at spawn time so a test
// that substitutes a probe on PATH still takes effect.
func (s *Server) binPath() string {
	if strings.ContainsRune(s.bin, filepath.Separator) {
		return s.bin
	}
	p, err := exec.LookPath(s.bin)
	if err != nil {
		return s.bin
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return s.bin
	}
	return abs
}

// stopAdmission is the shared RPC, signal/error and Close boundary. Publish
// restore closure before the stopped gate is observable: decoded restore
// requests use restoreMu, not TryEnter, to publish their durable CAS record.
func (s *Server) stopAdmission() {
	s.configureGate.StopAdmission()
	s.restoreMu.Lock()
	s.restoreClosed = true
	s.gate.StopAdmission()
	s.restoreMu.Unlock()
	s.deleteMu.Lock()
	s.deleteRegistrationClosed = true
	if entry := s.deleteEntry; entry != nil && !entry.started {
		s.finishDeleteLocked(entry, true)
	}
	s.deleteMu.Unlock()
	s.workersMu.Lock()
	s.workersClosing = true
	s.workersMu.Unlock()
}

// Close settles owned workers and handlers before releasing the instance lock
// and data-volume anchor. Unproven settlement retains restart protection.
func (s *Server) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.ownershipClosed {
		return s.closeErr
	}
	s.stopAdmission()
	s.restoreMu.Lock()
	done := s.restoreDone
	s.restoreMu.Unlock()
	//nolint:gocritic // lifecycle teardown has no request context and must settle workers after serve cancellation
	ctx, cancel := context.WithTimeout(context.Background(), workerStopWait)
	defer cancel()
	err := s.quiesceWorkers(ctx)
	if err != nil {
		return fmt.Errorf("workers still unsettled; retaining instance lock: %w", err)
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return fmt.Errorf("restore still unwinding; retaining instance lock: %w", ctx.Err())
		}
	}
	// Drain Configure and ordinary handlers too before releasing the instance
	// lock: none may publish state into a replacement sidecar's lifetime.
	if gerr := s.gate.drainStopped(ctx, workerStopWait); gerr != nil {
		return fmt.Errorf("handlers still active; retaining instance lock: %w", gerr)
	}
	// An exclusive remap owns the instance separately from the repository gate:
	// that gate counts the work a handoff drains, not the handoff itself.
	if err := s.configureGate.drainStopped(ctx, workerStopWait); err != nil {
		return fmt.Errorf("Configure still active; retaining instance lock: %w", err)
	}

	s.ownershipClosed = true
	if s.instanceLock != nil {
		err = errors.Join(err, s.instanceLock.Close())
	}
	if s.anchor != nil {
		err = errors.Join(err, s.anchor.Close())
	}
	s.closeErr = err
	return err
}

// Run serves until ctx is cancelled. There is no TCP listener here: the only
// network port is the pgBackRest server's, which pgBackRest itself opens.
func (s *Server) Run(ctx context.Context) (runErr error) {
	defer func() { runErr = errors.Join(runErr, s.Close()) }()

	// The supervisor and the start retry run on this context and are awaited
	// before Run returns, so no pgBackRest child outlives it.
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		s.stopBackground()
	}()

	s.serveCtx.Store(&ctx)
	// Runs before the cancel and the wait above, so nothing is left writing
	// when PID 1 returns.
	defer s.killChildren()

	if err := s.restoreDeleteRegistration(); err != nil {
		return fmt.Errorf("recover delete registration: %w", err)
	}
	if err := s.runStartupDuties(ctx); err != nil {
		return fmt.Errorf("startup: %w", err)
	}

	walMux, controlMux := http.NewServeMux(), http.NewServeMux()
	s.registerWAL(walMux)
	s.registerControl(controlMux)

	walLn, controlLn, err := listenAPISockets(s.cfg)
	if err != nil {
		return err
	}

	deleteLn, err := listenUnix(backup.DeleteLifetimeSocket(s.cfg.ControlSocket))
	if err != nil {
		walLn.Close()
		controlLn.Close()
		return err
	}
	defer deleteLn.Close()
	go s.serveDeleteRegistrations(deleteLn)
	mapping := ""
	if s.configured() {
		_, repos := s.held()
		mapping, err = s.cfg.repoSpool(repos)
	}
	if err == nil {
		err = s.updateWALCutover(mapping)
	}
	if err != nil {
		walLn.Close()
		controlLn.Close()
		return fmt.Errorf("initialize WAL cutover identity: %w", err)
	}

	if err := s.startCreds(ctx); err != nil {
		walLn.Close()
		controlLn.Close()
		return fmt.Errorf("start creds: %w", err)
	}
	// Every socket is bound now: listenUnix's umask window is over, so
	// forking the version probe cannot inherit it.
	s.pgbackrestVersion()
	if err := s.startPgServer(ctx); err != nil {
		walLn.Close()
		controlLn.Close()
		return fmt.Errorf("start pgbackrest server: %w", err)
	}

	servers := []*http.Server{
		{Handler: walMux, ReadHeaderTimeout: 10 * time.Second},
		{Handler: controlMux, ReadHeaderTimeout: 10 * time.Second},
	}
	s.serveMu.Lock()
	s.serveCancel = cancel
	s.serveMu.Unlock()
	defer func() { s.serveMu.Lock(); s.serveCancel = nil; s.serveMu.Unlock() }()
	errCh := make(chan error, len(servers))
	for i, ln := range []net.Listener{walLn, controlLn} {
		go func() { errCh <- servers[i].Serve(ln) }()
	}

	if s.testAfterListenersStarted != nil {
		s.testAfterListenersStarted()
	}
	select {
	case <-ctx.Done():
	case runErr = <-errCh:
	}

	// Signal-driven and instance-matched shutdown share this exact path.
	s.stopAdmission()
	cancel()
	s.workersMu.Lock()
	for w := range s.workers {
		w.stop()
	}
	s.workersMu.Unlock()

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
	defer cancel()
	if errors.Is(runErr, http.ErrServerClosed) {
		runErr = nil
	}
	for _, srv := range servers {
		if err := srv.Shutdown(shutdownCtx); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("http shutdown: %w", err), srv.Close())
		}
	}
	// Read after the servers have drained: an exclusive handler that is still
	// running when a signal-driven shutdown starts can latch while it finishes.
	if s.deleteLatched() {
		// Exit non-zero so the container restarts.
		runErr = errors.Join(runErr, errDeleteUnprovenExit)
	}
	if reason := s.restartReason.Load(); reason != nil {
		runErr = errors.Join(runErr, *reason)
	}
	return runErr
}

// socketUmask makes the socket come out 0700 at creation, so there is no
// window in which it has another mode and no path-based chmod a peer could
// redirect. The owner's x bit is kept on purpose: the umask is process-wide,
// and anything else created while it is set (a directory, a forked child's
// file) must stay traversable by its owner.
const socketUmask = 0o077

// umaskMu serializes listenUnix against itself only. It does not make the
// umask change safe against other goroutines, so listenUnix must be called
// only at startup, before anything else creates files or forks children.
var umaskMu sync.Mutex

// listenAPISockets binds the WAL socket and the control socket.
//
// Config.Validate already refused two sockets whose directories are the same
// or nested as written. Two different paths can still name one directory (a
// symlink, one volume mounted twice), so the directories are compared as the
// kernel sees them before listenUnix removes or binds anything.
func listenAPISockets(cfg Config) (walLn, controlLn net.Listener, err error) {
	var infos [2]os.FileInfo
	var dirs [2]string
	for i, sock := range []string{cfg.WALSocket, cfg.ControlSocket} {
		dir := filepath.Dir(sock)
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, nil, fmt.Errorf("create socket dir: %w", err)
		}
		if infos[i], err = os.Stat(dir); err != nil {
			return nil, nil, fmt.Errorf("stat socket dir %q: %w", dir, err)
		}
		if dirs[i], err = filepath.EvalSymlinks(dir); err != nil {
			return nil, nil, fmt.Errorf("resolve socket dir %q: %w", dir, err)
		}
	}
	if os.SameFile(infos[0], infos[1]) {
		return nil, nil, fmt.Errorf("--wal-socket %q and --control-socket %q are in the same directory; each needs its own", cfg.WALSocket, cfg.ControlSocket)
	}
	// Nor may one directory lie inside the other, whatever names lead to them:
	// a mount of the outer one would carry both sockets.
	for i := range dirs {
		inside, err := dirInside(infos[1-i], dirs[i])
		if err != nil {
			return nil, nil, err
		}
		if inside {
			return nil, nil, fmt.Errorf("--wal-socket %q and --control-socket %q: one socket directory is inside the other (%q, %q); each needs a directory of its own", cfg.WALSocket, cfg.ControlSocket, dirs[0], dirs[1])
		}
	}
	walLn, err = listenUnix(cfg.WALSocket)
	if err != nil {
		return nil, nil, err
	}
	controlLn, err = listenUnix(cfg.ControlSocket)
	if err != nil {
		walLn.Close()
		return nil, nil, err
	}
	return walLn, controlLn, nil
}

// dirInside reports whether dir, a path without symbolic links, lies inside
// the directory outer describes. Each ancestor of dir is compared with outer
// as the kernel identifies it (device and inode), so it does not matter by
// which name, link or second mount outer was reached.
func dirInside(outer os.FileInfo, dir string) (bool, error) {
	for {
		parent := filepath.Dir(dir)
		if parent == dir {
			return false, nil
		}
		info, err := os.Stat(parent)
		if err != nil {
			return false, fmt.Errorf("stat %q: %w", parent, err)
		}
		if os.SameFile(outer, info) {
			return true, nil
		}
		dir = parent
	}
}

// listenUnix replaces whatever is at path with a fresh socket. The directory
// is shared with a peer that can plant entries in it, so the old entry is
// removed relative to a descriptor on the directory (links are never
// followed, directories are removed recursively but bounded) and the socket
// is bound under a umask that sets its final mode. Startup only.
func listenUnix(path string) (net.Listener, error) {
	dir, base := filepath.Split(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create socket dir: %w", err)
	}
	if err := removeEntry(dir, base); err != nil {
		return nil, err
	}

	umaskMu.Lock()
	old := syscall.Umask(socketUmask)
	ln, err := net.Listen("unix", path)
	syscall.Umask(old)
	umaskMu.Unlock()
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", path, err)
	}
	return ln, nil
}

// removeEntry removes dir/base, whatever it is. A peer that can write the
// directory could plant a non-empty directory there, which must not stop the
// sidecar from starting.
func removeEntry(dir, base string) error {
	root, err := safefs.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("open socket dir %q: %w", dir, err)
	}
	defer root.Close()
	if err := root.RemoveAll(base); err != nil {
		return fmt.Errorf("remove stale %s: %w", filepath.Join(dir, base), err)
	}
	return nil
}
