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
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"

	walcommand "github.com/multigres/multigres/go/cmd/pgctld/command"
	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/tools/executil"
)

// Reproduce pgBackRest's async acknowledgement reuse with real archive-push.
// The first push leaves both .ready and .ok to simulate a lost HTTP response.
// A remapped repo must actually store the segment, not merely exit zero.
func TestRealArchivePushAfterPhysicalRepositoryRemap(t *testing.T) {
	if testing.Short() {
		t.Skip("uses real PostgreSQL and pgBackRest")
	}
	if os.Geteuid() == 0 {
		t.Skip("initdb requires a non-root user")
	}
	for _, name := range []string{"initdb", "pgbackrest"} {
		if _, err := exec.LookPath(name); err != nil {
			t.Skipf("%s unavailable", name)
		}
	}
	h := newControlHarness(t, func(c *Config) { c.PGUser = "postgres" })
	data := h.s.cfg.PGData
	run := func(bin string, args ...string) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		out, err := executil.Command(ctx, bin, args...).CombinedOutput()
		require.NoError(t, err, "%s: %s", bin, out)
	}
	run("initdb", "-D", data, "-A", "trust", "-U", "postgres", "--no-locale")
	walDir := filepath.Join(data, "pg_wal")
	const name = "000000010000000000000001"
	source := filepath.Join(walDir, name)
	require.FileExists(t, source)
	require.NoError(t, os.WriteFile(filepath.Join(walDir, "archive_status", name+".ready"), nil, 0o600))
	config := h.s.cfg.stateSub(fileClientConf)
	pgbr := func(args ...string) {
		run("pgbackrest", append([]string{"--config=" + config, "--stanza=" + Stanza}, args...)...)
	}
	require.True(t, h.configure(t, 1, repos(1, 1)).GetAccepted())
	archive := func(s *Server) {
		t.Helper()
		conf := readFile(t, config)
		require.Contains(t, conf, "archive-async=y")
		pgbr("--no-online", "stanza-create")
		pgbr("--archive-timeout=5", "--reset-archive-push-queue-max", "archive-push", source)
		spool := testActiveRepoSpool(t, s)
		require.FileExists(t, filepath.Join(spool, "archive", Stanza, "out", name+".ok"))
		repo := repoPathLine(t, conf)
		stored, err := filepath.Glob(filepath.Join(repo, "archive", Stanza, "*", "*", name+"-*"))
		require.NoError(t, err)
		require.Len(t, stored, 1)
	}
	archive(h.s)
	oldConf := readFile(t, config)
	next := stageAndReplace(t, h.s, 2, true)
	require.NotEqual(t, oldConf, readFile(t, config))
	require.FileExists(t, source)
	require.FileExists(t, filepath.Join(walDir, "archive_status", name+".ready"))
	archive(next)
}

// stageAndReplace optionally loses the async spool, as on pod replacement.
// The accepted next mapping is persisted before exit; PostgreSQL keeps .ready.
func stageAndReplace(t *testing.T, s *Server, generation uint32, wipeSpool bool) *Server {
	t.Helper()
	oldConf := readFile(t, s.cfg.stateSub(fileClientConf))
	_, err := s.configure(&pb.ConfigureRequest{LocationFingerprint: s.cfg.locationFingerprint(), Revision: int64(generation), Repos: repos(generation, 1)})
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.Equal(t, oldConf, readFile(t, s.cfg.stateSub(fileClientConf)))
	require.NoFileExists(t, backup.WALCutoverPath(s.cfg.WALSocket))
	if wipeSpool {
		require.NoError(t, os.RemoveAll(s.cfg.stateSub(dirSpool)))
	}
	next := restartServer(t, s)
	require.NotEqual(t, s.incarnation, next.incarnation)
	requireConsistent(t, next)
	_, held := next.held()
	mapping, err := next.cfg.repoSpool(held)
	require.NoError(t, err)
	require.NoError(t, next.updateWALCutover(mapping))
	return next
}

// Delay the actual pgBackRest success until after the handler has released
// admission, then deliver it after a replacement serves another mapping.
func TestRealArchiveAcknowledgementCannotCrossPhysicalRemap(t *testing.T) {
	testArchiveAckHandoff(t, false)
}

func TestRealArchiveFailedRevocationDoesNotStageMapping(t *testing.T) {
	testArchiveAckHandoff(t, true)
}

func testArchiveAckHandoff(t *testing.T, failRevoke bool) {
	t.Helper()
	if testing.Short() || os.Geteuid() == 0 {
		t.Skip("requires non-root real PostgreSQL and pgBackRest")
	}
	for _, bin := range []string{"initdb", "pgbackrest"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Skipf("%s unavailable", bin)
		}
	}
	dir, err := os.MkdirTemp("/tmp", "wal-ack-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "wal.sock")
	h := newControlHarness(t, func(c *Config) { c.PGUser = "postgres"; c.WALSocket = sock })
	data := h.s.cfg.PGData
	run := func(name string, args ...string) {
		out, err := executil.Command(t.Context(), name, args...).CombinedOutput()
		require.NoError(t, err, "%s", out)
	}
	run("initdb", "-D", data, "--no-locale", "--no-sync", "-A", "trust", "-U", "postgres")
	require.NoError(t, os.WriteFile(filepath.Join(data, "pg_wal", "archive_status", testSegment+".ready"), nil, 0o600))
	config := h.s.cfg.stateSub(fileClientConf)
	create := func() { run("pgbackrest", "--config="+config, "--stanza="+Stanza, "--no-online", "stanza-create") }
	require.True(t, h.configure(t, 1, repos(1, 1)).GetAccepted())
	create()
	oldRepo := repoPathLine(t, readFile(t, config))
	mux := http.NewServeMux()
	h.s.registerWAL(mux)
	ln, err := net.Listen("unix", sock)
	require.NoError(t, err)
	hit := make(chan *httptest.ResponseRecorder, 1)
	hold := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(hold) }) }
	defer release()
	srv := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, r)
		hit <- rec
		<-hold
		maps.Copy(w.Header(), rec.Header())
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	identity := backup.SidecarWALIdentity(h.s.scope, h.s.cfg.locationFingerprint(), h.s.incarnation)
	require.NoError(t, os.WriteFile(filepath.Join(dir, backup.WALIdentityFile), []byte(identity+"\n"+sock), 0o600))
	t.Setenv(backup.WALSocketEnv, sock)
	t.Setenv(backup.WALPoolerDirEnv, dir)
	result := make(chan error, 1)
	go func() {
		result <- walcommand.RunWALCommand(backup.ArchiveWALExecutable, []string{filepath.Join(data, "pg_wal", testSegment)})
	}()
	select {
	case status := <-hit:
		require.Equal(t, http.StatusOK, status.Code, "%s", status.Body.String())
	case <-time.After(20 * time.Second):
		t.Fatal("no archive response")
	}
	if failRevoke {
		require.NoError(t, os.Chmod(dir, 0o500))
		defer func() { _ = os.Chmod(dir, 0o700) }()
		_, err := h.s.configure(&pb.ConfigureRequest{Revision: 2, LocationFingerprint: h.s.cfg.locationFingerprint(), Repos: repos(2, 1)})
		require.ErrorContains(t, err, "revoke WAL token")
		require.Nil(t, h.s.restartReason.Load())
		requireConsistent(t, h.s)
		require.NoError(t, os.Chmod(dir, 0o700))
		// Even an unrelated replacement removes leftover A authorization before
		// loading its mapping and before publishing the next token.
		next := restartServer(t, h.s)
		require.NoFileExists(t, backup.WALCutoverPath(sock))
		rev, _ := next.held()
		require.Equal(t, int64(1), rev)
		release()
		require.Error(t, <-result)
		return
	}
	stageAndReplace(t, h.s, 2, false)
	create()
	release()
	require.ErrorContains(t, <-result, "repository changed")
	newRepo := repoPathLine(t, readFile(t, config))
	for _, tc := range []struct {
		repo string
		want int
	}{{oldRepo, 1}, {newRepo, 0}} {
		keys, err := filepath.Glob(filepath.Join(tc.repo, "archive", Stanza, "*", "*", testSegment+"-*"))
		require.NoError(t, err)
		require.Len(t, keys, tc.want)
	}
}
