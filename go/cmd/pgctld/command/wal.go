// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package command

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
)

const walProbeToken = backup.WALProbeToken + "\n"

// RunWALCommand is the standalone executable entry point. No Cobra, logging
// or telemetry initialization is needed on the per-segment path.
func RunWALCommand(name string, args []string) error {
	dir := os.Getenv(backup.WALPoolerDirEnv)
	if !filepath.IsAbs(dir) {
		return fmt.Errorf("%s must be an absolute path", backup.WALPoolerDirEnv)
	}
	// A read-only handshake for checking an existing postmaster's environment.
	// Print a token rather than relying on an old binary's exit status.
	if len(args) == 3 && args[0] == "--probe" && args[1] == "pooler-root" { //nolint:gosec // G602: length is checked before indexing.
		if fmt.Sprintf("%x", sha256.Sum256([]byte(filepath.Clean(dir)))) != args[2] { //nolint:gosec // G602: the probe has exactly three arguments.
			return errors.New("WAL pooler directory mismatch")
		}
		fmt.Print(walProbeToken)
		return nil
	}
	if len(args) == 3 && args[0] == "--probe" && args[1] == "wal-wrapper" && args[2] == "version" { //nolint:gosec // G602: length is checked before indexing.
		fmt.Print(walProbeToken)
		return nil
	}
	argc := 1
	if name == backup.RestoreWALExecutable {
		argc = 2
	}
	if len(args) != argc {
		return fmt.Errorf("%s requires %d arguments", name, argc)
	}
	socket := os.Getenv(backup.WALSocketEnv)
	if !filepath.IsAbs(socket) {
		return fmt.Errorf("%s must be an absolute path", backup.WALSocketEnv)
	}
	segment := filepath.Base(args[0])
	if segment == "." || segment == ".." || segment == "" {
		return errors.New("invalid WAL segment name")
	}
	if name == backup.ArchiveWALExecutable {
		ctx, cancel := context.WithTimeout(context.TODO(), 2*time.Minute)
		defer cancel()
		return sendWAL(ctx, socket, segment, http.MethodPost, nil)
	}
	if len(args) != 2 || segment != args[0] || args[1] == "" {
		return errors.New("invalid WAL restore arguments")
	}
	return fetchTrackedWAL(socket, segment, args[1], filepath.Join(dir, constants.RestoreCommandPIDFile))
}

func sendWAL(ctx context.Context, socket, segment, method string, dst io.Writer) error {
	transport := &http.Transport{DisableCompression: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	defer transport.CloseIdleConnections()
	client := http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, method, "http://pgbackrestd/wal/"+url.PathEscape(segment), nil) //nolint:gosec // G704: fixed host and Unix-only dial, with redirects disabled.
	if err != nil {
		return err
	}
	res, err := client.Do(req) //nolint:gosec // G704: transport dials only the configured Unix socket.
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("pgbackrestd WAL %s returned HTTP %d", method, res.StatusCode)
	}
	if dst == nil {
		return nil
	}
	if res.ContentLength <= 0 || res.ContentLength > 1<<30 {
		return errors.New("invalid WAL response content length")
	}
	_, err = io.CopyN(dst, res.Body, res.ContentLength)
	return err
}

// The postgres launcher and pg_rewind must agree on the absolute executable
// directory and pooler root, including standalone CLI starts and restarts.
func walChildEnv(ctx context.Context, dir string) ([]string, error) {
	binDir, _ := walSiblingDir()
	return walChildEnvForInstall(ctx, walInstall.check, binDir, dir)
}

func walChildEnvForInstall(ctx context.Context, check func(context.Context, string, bool) (uint32, bool), binDir, dir string) ([]string, error) {
	// Always override the inherited value. For a definitively unusable install,
	// an empty value fails the stored shell command's expansion.
	approved := ""
	if filepath.IsAbs(binDir) {
		const attempts = 3
		for attempt := range attempts {
			if attempt > 0 {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(100 * time.Millisecond):
				}
			}
			version, unknown := check(ctx, binDir, true)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !unknown {
				if version == backup.WALWrapperVersion {
					approved = binDir
				}
				break
			}
			// Do not freeze a transient probe failure into the postmaster's
			// environment. If retries are exhausted, let the caller retry launch.
			if attempt == attempts-1 {
				return nil, fmt.Errorf("WAL executable check in %q remained inconclusive after %d attempts", binDir, attempts)
			}
		}
	}
	socket := os.Getenv(backup.WALSocketEnv)
	if socket == "" {
		socket = backup.WALSocketDefault
	}
	env := []string{backup.WALBinDirEnv + "=" + approved, backup.WALSocketEnv + "=" + socket}
	if dir != "" {
		env = append(env, backup.WALPoolerDirEnv+"="+dir)
	}
	return env, nil
}

// Cache definitive results by file identity. Transient failures are retried.
var walInstall walInstallCache

var walExecutableNames = [...]string{backup.ArchiveWALExecutable, backup.RestoreWALExecutable}

type walInstallCache struct {
	mu      sync.Mutex
	entries map[string]*walProbeEntry
}

type walProbeEntry struct {
	info                os.FileInfo
	done                chan struct{}
	compatible, unknown bool
}

func walSiblingDir() (string, error) {
	self, err := os.Executable()
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(self) {
		return "", errors.New("pgctld executable path is not absolute")
	}
	return filepath.Dir(self), nil
}

func installedWALVersion(ctx context.Context, force bool) (version uint32, unknown bool) {
	dir, err := walSiblingDir()
	if err != nil {
		return 0, true
	}
	return walInstall.check(ctx, dir, force)
}

func walExecutableInfo(path string) (info os.FileInfo, unknown bool) {
	fi, err := os.Lstat(path)
	if err != nil {
		return nil, !os.IsNotExist(err) && !os.IsPermission(err)
	}
	// Do not approve symlinks or hard links that may share the mutable
	// pgctld binary. The installer puts independent copies beside pgctld.
	if !fi.Mode().IsRegular() || fi.Mode().Perm()&0o111 == 0 || fi.Sys().(*syscall.Stat_t).Nlink != 1 {
		return nil, false
	}
	return fi, false
}

func sameWALExecutable(a, b os.FileInfo) bool {
	return a != nil && b != nil && os.SameFile(a, b) && a.ModTime().Equal(b.ModTime()) && a.Size() == b.Size() && a.Mode() == b.Mode()
}

func (cache *walInstallCache) check(ctx context.Context, dir string, force bool) (version uint32, unknown bool) {
	// Both handshakes share a deadline; each WaitDelay additionally bounds
	// the stdout drain if a descendant keeps the pipe open.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var infos [len(walExecutableNames)]os.FileInfo
	for i, name := range walExecutableNames {
		fi, u := walExecutableInfo(filepath.Join(dir, name))
		if fi == nil && !u {
			return 0, false
		}
		infos[i] = fi
		unknown = unknown || u
	}
	for i, name := range walExecutableNames {
		if infos[i] == nil {
			continue
		}
		ok, u := cache.checkFile(ctx, filepath.Join(dir, name), infos[i], force)
		if !ok && !u {
			return 0, false
		}
		unknown = unknown || u
	}
	if unknown || ctx.Err() != nil {
		return 0, true
	}
	return backup.WALWrapperVersion, false
}

func (cache *walInstallCache) checkFile(ctx context.Context, path string, fi os.FileInfo, force bool) (compatible, unknown bool) {
	cache.mu.Lock()
	if prev := cache.entries[path]; prev != nil && sameWALExecutable(prev.info, fi) {
		select {
		case <-prev.done:
			if !force {
				cache.mu.Unlock()
				return prev.compatible, prev.unknown
			}
		default:
			cache.mu.Unlock()
			// An ordinary Status need not wait for another RPC's subprocess.
			if !force {
				return false, true
			}
			select {
			case <-prev.done:
				return prev.compatible, prev.unknown
			case <-ctx.Done():
				return false, true
			}
		}
	}
	if ctx.Err() != nil {
		cache.mu.Unlock()
		return false, true
	}
	entry := &walProbeEntry{info: fi, done: make(chan struct{})}
	if cache.entries == nil {
		cache.entries = make(map[string]*walProbeEntry)
	}
	cache.entries[path] = entry
	cache.mu.Unlock()

	compatible, unknown = probeWALExecutable(ctx, path)
	// Never memoize the result against a file that changed during the probe.
	if now, _ := walExecutableInfo(path); !sameWALExecutable(fi, now) {
		compatible, unknown = false, true
	}

	cache.mu.Lock()
	entry.compatible, entry.unknown = compatible, unknown
	if unknown && cache.entries[path] == entry {
		delete(cache.entries, path)
	}
	close(entry.done)
	cache.mu.Unlock()
	return compatible, unknown
}

func probeWALExecutable(ctx context.Context, path string) (compatible, unknown bool) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var out walProbeOutput
	//nolint:gocritic // The fixed handshake needs os/exec to bound pipe drain with WaitDelay.
	cmd := exec.CommandContext(ctx, path, "--probe", "wal-wrapper", "version")
	cmd.Env = append(os.Environ(), backup.WALPoolerDirEnv+"=/")
	cmd.Stdout = &out
	// Leave stderr on /dev/null: only exact stdout establishes compatibility.
	cmd.WaitDelay = 100 * time.Millisecond
	out.cancel = cancel
	err := cmd.Run()
	if out.overflow {
		return false, false
	}
	if ctx.Err() != nil || errors.Is(err, exec.ErrWaitDelay) {
		return false, true
	}
	if err != nil {
		if _, exited := errors.AsType[*exec.ExitError](err); exited || errors.Is(err, syscall.ENOEXEC) || os.IsNotExist(err) || os.IsPermission(err) {
			return false, false
		}
		return false, true
	}
	return string(out.buf[:out.n]) == walProbeToken, false
}

// More than a single token is incompatible. Stop the probe rather than
// buffering (or continuing to drain) an unbounded stream.
type walProbeOutput struct {
	buf      [len(walProbeToken)]byte
	n        int
	overflow bool
	cancel   context.CancelFunc
}

func (out *walProbeOutput) Write(p []byte) (int, error) {
	n := copy(out.buf[out.n:], p)
	out.n += n
	if n < len(p) {
		out.overflow = true
		out.cancel()
		return n, errors.New("excess WAL wrapper probe output")
	}
	return n, nil
}
