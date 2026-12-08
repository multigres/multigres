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
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/tools/executil"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
)

func TestWALCommands(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(backup.WALPoolerDirEnv, dir)
	listener, err := net.Listen("unix", filepath.Join(dir, "wal.sock"))
	require.NoError(t, err)
	t.Setenv(backup.WALSocketEnv, listener.Addr().String())
	requests := make(chan string, 8)
	server := &http.Server{ReadHeaderTimeout: 2 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.Method + " " + r.URL.Path
		switch r.URL.Path {
		case "/wal/00000001.history":
			w.Header().Set("Content-Length", "4")
			_, _ = w.Write([]byte("good"))
		case "/wal/00000002.history":
			w.Header().Set("Content-Length", "4")
			_, _ = w.Write([]byte("bad"))
		case "/wal/00000003.history":
			w.WriteHeader(http.StatusNotFound)
		}
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	require.NoError(t, RunWALCommand(backup.ArchiveWALExecutable, []string{"pg_wal/00000001.history"}))
	require.Equal(t, "POST /wal/00000001.history", <-requests)
	dest := filepath.Join(dir, "target with space")
	require.NoError(t, RunWALCommand(backup.RestoreWALExecutable, []string{"00000001.history", dest}))
	require.Equal(t, "GET /wal/00000001.history", <-requests)
	for _, name := range []string{"00000002.history", "00000003.history"} {
		require.Error(t, RunWALCommand(backup.RestoreWALExecutable, []string{name, dest}))
		require.Equal(t, "GET /wal/"+name, <-requests)
		got, err := os.ReadFile(dest)
		require.NoError(t, err)
		require.Equal(t, "good", string(got))
		temps, err := filepath.Glob(filepath.Join(dir, ".multigres-wal-*"))
		require.NoError(t, err)
		require.Empty(t, temps)
	}
	require.NoFileExists(t, filepath.Join(dir, constants.RestoreCommandPIDFile))
	for _, sub := range []string{backup.ArchiveWALExecutable, backup.RestoreWALExecutable} {
		require.Error(t, RunWALCommand(sub, nil))
		require.Error(t, RunWALCommand(sub, []string{"one", "two", "three"}))
	}
}

func TestWALPublishRefusesSupersededInvocation(t *testing.T) {
	path := filepath.Join(t.TempDir(), constants.RestoreCommandPIDFile)
	older, err := publishPidfile(path, 1)
	require.NoError(t, err)
	defer releasePidfile(path, older)
	newer, err := publishPidfile(path, 2)
	require.NoError(t, err)
	defer releasePidfile(path, newer)
	var result string
	require.NoError(t, publishIfOwner(path, newer, func() error { result = "new"; return nil }))
	require.ErrorContains(t, publishIfOwner(path, older, func() error { result = "old"; return nil }), "no longer owns")
	require.Equal(t, "new", result)
}

func TestUnknownSubcommandFails(t *testing.T) {
	root, _ := GetRootCommand()
	root.SetArgs([]string{"unknown-wal-command", "segment"})
	require.Error(t, root.Execute())
}

// Interpose on the test pg_ctl and capture the environment it actually received.
func captureWALLaunchEnv(t *testing.T, bin, dir string) {
	t.Helper()
	ctl := filepath.Join(bin, "pg_ctl")
	require.NoError(t, os.Rename(ctl, ctl+".real"))
	output := filepath.Join(t.TempDir(), "wal-env")
	t.Setenv("WAL_ENV_OUTPUT", output)
	t.Setenv(backup.WALBinDirEnv, "/inherited-decoy")
	require.NoError(t, os.WriteFile(ctl, []byte(`#!/bin/sh
if [ "$1" = start ]; then
  printf '%s\n' "$MULTIGRES_WAL_POOLER_DIR" "${MULTIGRES_WAL_BIN_DIR-unset}" > "$WAL_ENV_OUTPUT"
fi
exec "$0.real" "$@"
`), 0o700))
	t.Cleanup(func() {
		got, err := os.ReadFile(output)
		require.NoError(t, err)
		// pgctld here is the test binary, without a sibling installation.
		require.Equal(t, dir+"\n\n", string(got))
	})
}

// An older image cannot authorize a wrapper directory. Never run an
// executable by its bare name in this case.
func TestWALCommandsFailClosedOnOldImage(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pgctld"), []byte("#!/bin/sh\nexit 0\n"), 0o700))
	t.Setenv("PATH", dir)
	for _, cmd := range []string{backup.ArchiveWALCommand, backup.RestoreWALCommand} {
		err := executil.Command(t.Context(), "/bin/sh", "-c", cmd).AddEnv(backup.WALBinDirEnv + "=").Run()
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit)
		require.NotZero(t, exit.ExitCode())
	}
}

func TestInvalidWALPoolerDir(t *testing.T) {
	t.Setenv("PGPASSFILE", "/valid/pgbackrest/pgbackrest.pgpass")
	for _, dir := range []string{"relative", ""} {
		t.Setenv(backup.WALPoolerDirEnv, dir)
		require.ErrorContains(t, RunWALCommand(backup.ArchiveWALExecutable, []string{"--probe", "wal-wrapper", "version"}), "absolute path")
	}
	env, err := walChildEnv(t.Context(), "")
	require.NoError(t, err)
	for _, v := range env {
		require.False(t, strings.HasPrefix(v, backup.WALPoolerDirEnv+"="))
	}
}

func TestWALProbeRejectsWrongAbsolutePooler(t *testing.T) {
	dir := t.TempDir()
	expected := fmt.Sprintf("%x", sha256.Sum256([]byte(dir)))
	probe := []string{"--probe", "pooler-root", expected}
	for _, name := range []string{backup.ArchiveWALExecutable, backup.RestoreWALExecutable} {
		t.Setenv(backup.WALPoolerDirEnv, t.TempDir())
		require.ErrorContains(t, RunWALCommand(name, probe), "directory mismatch")
		t.Setenv(backup.WALPoolerDirEnv, dir)
		require.NoError(t, RunWALCommand(name, probe))
	}
}

func TestWALInstallReprobe(t *testing.T) {
	dir := t.TempDir()
	cache := walInstallCache{}
	archive := filepath.Join(dir, backup.ArchiveWALExecutable)
	restore := filepath.Join(dir, backup.RestoreWALExecutable)
	write := func(p, body string) { require.NoError(t, os.WriteFile(p, []byte(body), 0o700)) }
	success := "#!/bin/sh\necho wal-wrapper-v2\n"
	write(archive, success)
	write(restore, success)
	check := func(ctx context.Context, force bool, v uint32, unknown bool) {
		t.Helper()
		got, u := cache.check(ctx, dir, force)
		require.Equal(t, v, got)
		require.Equal(t, unknown, u)
	}
	check(t.Context(), false, backup.WALWrapperVersion, false)
	info, err := os.Stat(archive)
	require.NoError(t, err)
	write(archive, "#!/bin/sh\nexit 127\n"+strings.Repeat("#", len(success)-len("#!/bin/sh\nexit 127\n")))
	require.NoError(t, os.Chtimes(archive, info.ModTime(), info.ModTime()))
	check(t.Context(), true, 0, false)
	check(t.Context(), false, 0, false)
	write(archive, "not an executable format")
	check(t.Context(), false, 0, false)
	write(archive, "#!/bin/sh\nexec sleep 60\n")
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	check(ctx, true, 0, true)
	require.NoError(t, os.Remove(restore))
	check(ctx, true, 0, false)
}

func TestWALInstallCachesIncompatibleOutput(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "probes")
	t.Setenv("TEST_WAL_PROBES", log)
	archive := filepath.Join(dir, backup.ArchiveWALExecutable)
	restore := filepath.Join(dir, backup.RestoreWALExecutable)
	require.NoError(t, os.WriteFile(archive, []byte(`#!/bin/sh
printf 'probe\n' >> "$TEST_WAL_PROBES"
# A valid prefix followed by excess output must not be accepted.
printf 'wal-wrapper-v2\n'
while :; do printf 'excess output\n'; done
`), 0o700))
	require.NoError(t, os.WriteFile(restore, []byte("#!/bin/sh\necho wal-wrapper-v2\n"), 0o700))
	var cache walInstallCache
	for _, force := range []bool{false, false, true, false} {
		version, unknown := cache.check(t.Context(), dir, force)
		require.Zero(t, version)
		require.False(t, unknown)
	}
	got, err := os.ReadFile(log)
	require.NoError(t, err)
	require.Equal(t, "probe\nprobe\n", string(got))
}

func TestWALProbeBoundsDescendantPipeWait(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "descendant.pid")
	t.Setenv("TEST_WAL_DESCENDANT_PID", pidFile)
	path := filepath.Join(dir, backup.ArchiveWALExecutable)
	require.NoError(t, os.WriteFile(path, []byte(`#!/bin/sh
/bin/sleep 10 &
printf '%s\n' "$!" > "$TEST_WAL_DESCENDANT_PID"
echo wal-wrapper-v2
`), 0o700))
	t.Cleanup(func() {
		if data, err := os.ReadFile(pidFile); err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil && pid > 0 {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	ok, unknown := probeWALExecutable(ctx, path)
	require.False(t, ok)
	require.True(t, unknown)
	require.NoError(t, ctx.Err(), "an inherited stdout pipe must not wait for the context deadline")
}

func TestWALInstallOrdinaryCheckDoesNotWaitForForcedProbe(t *testing.T) {
	dir := t.TempDir()
	ready := filepath.Join(dir, "probing")
	t.Setenv("TEST_WAL_PROBE_STARTED", ready)
	archive := filepath.Join(dir, backup.ArchiveWALExecutable)
	restore := filepath.Join(dir, backup.RestoreWALExecutable)
	for _, path := range []string{archive, restore} {
		require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\necho wal-wrapper-v2\n"), 0o700))
	}
	var cache walInstallCache
	version, unknown := cache.check(t.Context(), dir, false)
	require.EqualValues(t, backup.WALWrapperVersion, version)
	require.False(t, unknown)
	require.NoError(t, os.WriteFile(archive, []byte(`#!/bin/sh
: > "$TEST_WAL_PROBE_STARTED"
exec /bin/sleep 10
`), 0o700))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		cache.check(ctx, dir, true)
	}()
	t.Cleanup(func() { cancel(); <-done })
	require.Eventually(t, func() bool {
		_, err := os.Stat(ready)
		return err == nil
	}, 2*time.Second, 10*time.Millisecond)

	status, cancelStatus := context.WithTimeout(t.Context(), time.Second)
	defer cancelStatus()
	version, unknown = cache.check(status, dir, false)
	require.Zero(t, version)
	require.True(t, unknown)
	require.NoError(t, status.Err())
}

func TestWALChildEnvRetriesInconclusiveCheck(t *testing.T) {
	bin := t.TempDir()
	calls := 0
	check := func(_ context.Context, dir string, force bool) (uint32, bool) {
		require.Equal(t, bin, dir)
		require.True(t, force)
		calls++
		if calls == 1 {
			return 0, true
		}
		return backup.WALWrapperVersion, false
	}
	t.Setenv(backup.WALSocketEnv, "")
	env, err := walChildEnvForInstall(t.Context(), check, bin, "/pooler")
	require.NoError(t, err)
	require.Equal(t, []string{backup.WALBinDirEnv + "=" + bin, backup.WALSocketEnv + "=" + backup.WALSocketDefault, backup.WALPoolerDirEnv + "=/pooler"}, env)
	require.Equal(t, 2, calls)
}

func TestWALChildEnvRejectsInconclusiveCheck(t *testing.T) {
	calls := 0
	check := func(context.Context, string, bool) (uint32, bool) {
		calls++
		return 0, true
	}
	env, err := walChildEnvForInstall(t.Context(), check, t.TempDir(), "/pooler")
	require.ErrorContains(t, err, "remained inconclusive")
	require.Nil(t, env)
	require.Equal(t, 3, calls)
}

func TestWALChildEnvKeepsDefinitiveIncompatibilityFailClosed(t *testing.T) {
	bin := t.TempDir()
	t.Setenv(backup.WALSocketEnv, "")
	// A definite result ends the check, even if it follows a transient failure.
	for _, unknownBefore := range []int{1, 0} {
		calls := 0
		check := func(context.Context, string, bool) (uint32, bool) {
			calls++
			return 0, calls <= unknownBefore
		}
		env, err := walChildEnvForInstall(t.Context(), check, bin, "/pooler")
		require.NoError(t, err)
		require.Equal(t, []string{backup.WALBinDirEnv + "=", backup.WALSocketEnv + "=" + backup.WALSocketDefault, backup.WALPoolerDirEnv + "=/pooler"}, env)
		require.Equal(t, unknownBefore+1, calls, "retry only inconclusive checks")
	}
}

func TestWALChildEnvStopsRetryingOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	check := func(context.Context, string, bool) (uint32, bool) {
		calls++
		cancel()
		return 0, true
	}
	env, err := walChildEnvForInstall(ctx, check, t.TempDir(), "/pooler")
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, env)
	require.Equal(t, 1, calls)
}

func TestWALChildEnvDoesNotUsePATHFallback(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "approved bin with spaces")
	require.NoError(t, os.Mkdir(bin, 0o700))
	fallback := t.TempDir()
	t.Setenv("PATH", fallback+":"+os.Getenv("PATH"))
	t.Setenv(backup.WALBinDirEnv, fallback)
	for _, name := range walExecutableNames {
		require.NoError(t, os.WriteFile(filepath.Join(fallback, name), []byte("#!/bin/sh\nexit 0\n"), 0o700))
	}
	var cache walInstallCache
	assertResolution := func(binDir string, wantOK bool) {
		t.Helper()
		env, err := walChildEnvForInstall(t.Context(), cache.check, binDir, "/pooler")
		require.NoError(t, err)
		for _, command := range []string{backup.ArchiveWALCommand, backup.RestoreWALCommand} {
			cmd := executil.Command(t.Context(), "/bin/sh", "-c", command).AddEnv(env...)
			if wantOK {
				out, err := cmd.Output()
				require.NoError(t, err)
				require.Equal(t, "approved sibling\n", string(out))
			} else {
				var exit *exec.ExitError
				require.ErrorAs(t, cmd.Run(), &exit)
				require.NotZero(t, exit.ExitCode())
			}
		}
	}
	assertResolution(bin, false)
	assertResolution("relative", false)
	assertResolution("", false)
	archive := filepath.Join(bin, backup.ArchiveWALExecutable)
	restore := filepath.Join(bin, backup.RestoreWALExecutable)
	for _, path := range []string{archive, restore} {
		require.NoError(t, os.WriteFile(path, []byte(`#!/bin/sh
if [ "$1" = --probe ]; then
  echo wal-wrapper-v2
else
  echo 'approved sibling'
fi
`), 0o700))
	}
	assertResolution(bin, true)

	// A sibling disappearing after launch must not send execution to PATH.
	launchedEnv, err := walChildEnvForInstall(t.Context(), cache.check, bin, "/pooler")
	require.NoError(t, err)
	require.NoError(t, os.Remove(archive))
	err = executil.Command(t.Context(), "/bin/sh", "-c", backup.ArchiveWALCommand).AddEnv(launchedEnv...).Run()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, 127, exit.ExitCode())

	// A symlink to a mutable pgctld file is not an independent wrapper.
	ctl := filepath.Join(bin, "pgctld")
	wrapper, err := os.ReadFile(restore)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(ctl, wrapper, 0o700))
	require.NoError(t, os.Link(ctl, archive))
	assertResolution(bin, true)
	require.NoError(t, os.Remove(archive))
	require.NoError(t, os.Symlink(ctl, archive))
	assertResolution(bin, false)
}

func TestWALFetchSubprocess(t *testing.T) {
	dest := os.Getenv("MULTIGRES_TEST_WAL_FETCH_DEST")
	if dest == "" {
		return
	}
	if err := RunWALCommand(backup.RestoreWALExecutable, []string{os.Getenv("MULTIGRES_TEST_WAL_FETCH_SEGMENT"), dest}); err != nil {
		os.Exit(1) //nolint:forbidigo // The subprocess conveys the real command exit status.
	}
	os.Exit(0) //nolint:forbidigo // Dedicated subprocess entry point.
}

func TestWALFetchSignalAndSupersession(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "w3-wal-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	sock, dest := filepath.Join(dir, "wal.sock"), filepath.Join(dir, "target")
	listener, err := net.Listen("unix", sock)
	require.NoError(t, err)
	release := make(chan struct{})
	server := &http.Server{ReadHeaderTimeout: 2 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "4")
		if strings.HasSuffix(r.URL.Path, "02.history") {
			_, _ = w.Write([]byte("new!"))
			return
		}
		_, _ = w.Write([]byte("o"))
		w.(http.Flusher).Flush()
		select {
		case <-release:
			_, _ = w.Write([]byte("ld!"))
		case <-r.Context().Done():
		}
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	start := func(segment string) (*exec.Cmd, <-chan error) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWALFetchSubprocess$") //nolint:gocritic // Exercise raw child signal handling.
		cmd.Env = append(os.Environ(), backup.WALPoolerDirEnv+"="+dir, backup.WALSocketEnv+"="+sock,
			"MULTIGRES_TEST_WAL_FETCH_DEST="+dest, "MULTIGRES_TEST_WAL_FETCH_SEGMENT="+segment)
		require.NoError(t, cmd.Start())
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		t.Cleanup(func() { _ = cmd.Process.Kill() }) //nolint:gocritic // Reap a stuck helper without retrying the signal under test.
		return cmd, done
	}
	wait := func(done <-chan error) error {
		t.Helper()
		select {
		case err := <-done:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("WAL fetch did not exit")
			return nil
		}
	}
	waitForPartial := func() {
		t.Helper()
		require.Eventually(t, func() bool {
			paths, _ := filepath.Glob(filepath.Join(dir, ".multigres-wal-*"))
			if len(paths) != 1 {
				return false
			}
			fi, err := os.Stat(paths[0])
			return err == nil && fi.Size() == 1
		}, 5*time.Second, 10*time.Millisecond)
	}
	cmd, signalled := start("00000001.history")
	waitForPartial()
	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM)) //nolint:gocritic // Send the exact signal under test.
	var exit *exec.ExitError
	require.ErrorAs(t, wait(signalled), &exit)
	require.Equal(t, 1, exit.ExitCode(), "ordinary nonzero status, not signal death")
	require.NoFileExists(t, dest)
	temps, err := filepath.Glob(filepath.Join(dir, ".multigres-wal-*"))
	require.NoError(t, err)
	require.Empty(t, temps)

	_, older := start("00000001.history")
	waitForPartial()
	_, newer := start("00000002.history")
	require.NoError(t, wait(newer))
	close(release)
	require.ErrorAs(t, wait(older), &exit)
	got, err := os.ReadFile(dest)
	require.NoError(t, err)
	require.Equal(t, "new!", string(got))
	temps, err = filepath.Glob(filepath.Join(dir, ".multigres-wal-*"))
	require.NoError(t, err)
	require.Empty(t, temps)
}
