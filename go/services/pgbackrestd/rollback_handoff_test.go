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
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/multigres/multigres/go/common/backup"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

func TestConfigureRepairsMissingWALAuthorization(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires chmod to deny writes")
	}
	fakeBin(t, "exit 0")
	h := newControlHarness(t, nil)
	s := h.s
	require.True(t, h.configure(t, 17, repos(1, 1)).Accepted)
	p := backup.WALCutoverPath(s.cfg.WALSocket)
	old := readFile(t, p)
	d := filepath.Dir(p)
	failWrites(t, s, func(path string) (bool, bool) {
		if isFile(path, fileGenerations) {
			require.NoError(t, os.Chmod(d, 0o500))
			return true, false
		}
		return false, false
	})
	t.Cleanup(func() { _ = os.Chmod(d, 0o700) })
	_, err := s.configure(&pb.ConfigureRequest{Revision: 18, LocationFingerprint: s.cfg.locationFingerprint(), Repos: repos(2, 1)})
	require.ErrorContains(t, err, "stage replacement state")
	require.ErrorContains(t, err, "permission denied")
	require.NoFileExists(t, p)
	require.True(t, s.status(t.Context()).GetWalAuthorizationMissing())
	require.NotNil(t, s.remapFailure.Load())
	require.NoError(t, os.Chmod(d, 0o700))
	s.writeFileFn = nil
	require.True(t, h.configure(t, 19, repos(1, 1)).Accepted)
	mux := http.NewServeMux()
	s.registerWAL(mux)
	w := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/wal/"+testSegment, nil)
	r.Header.Set(backup.WALIdentityHeader, backup.SidecarWALIdentity(s.scope, s.cfg.locationFingerprint(), s.incarnation))
	r.Header.Set(backup.WALCutoverHeader, old)
	mux.ServeHTTP(w, r)
	st := s.status(t.Context())
	t.Logf("configured=%v stateError=%q failure=%v WAL HTTP=%d: %s", st.GetConfigured(), st.GetStateError(), s.remapFailure.Load(), w.Code, w.Body.String())
	require.FileExists(t, p, "accepted A after recovery must reauthorize A")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.False(t, st.GetWalAuthorizationMissing())
	require.Empty(t, st.GetStateError())
	require.NoError(t, os.Remove(p))
	require.True(t, s.status(t.Context()).GetWalAuthorizationMissing(), "health must read actual token")
}

func TestConfigureHandoffDrainTimeoutReportsBlocked(t *testing.T) {
	h := newControlHarness(t, nil)
	s := h.s
	require.True(t, h.configure(t, 17, repos(1, 1)).Accepted)
	leave, ok := s.gate.TryEnter()
	require.True(t, ok)
	defer leave()
	was := resetDrainWait
	resetDrainWait = 50 * time.Millisecond
	defer func() { resetDrainWait = was }()
	for range 3 {
		_, err := s.configure(&pb.ConfigureRequest{Revision: 18, LocationFingerprint: s.cfg.locationFingerprint(), Repos: repos(2, 1)})
		require.ErrorContains(t, err, "deadline exceeded")
	}
	st := s.status(t.Context())
	rd := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(rd)))
	defer otel.SetMeterProvider(prev)
	s.registerRepositoryHandoffMetric()
	var collected metricdata.ResourceMetrics
	require.NoError(t, rd.Collect(t.Context(), &collected))
	for _, sm := range collected.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "pgbackrest.repository_handoff_blocked" {
				require.Equal(t, int64(1), m.Data.(metricdata.Gauge[int64]).DataPoints[0].Value)
			}
		}
	}
	require.ErrorContains(t, errors.New(st.GetStateError()), "handoff drain failed")
	require.NotNil(t, s.remapFailure.Load())
	require.Equal(t, "drain", s.remapFailure.Load().stage)
}

func TestConfigureHandoffRetainsOwnershipThroughShutdown(t *testing.T) {
	fake := newFakeBackrestOpts(t, fakeOpts{infoJSON: infoEmptyStanza})
	h, done, cancel := runRealServer(t, fake)
	s := h.s
	entered, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	oldToken := *s.walCutover.Load()
	failWrites(t, s, func(path string) (bool, bool) {
		if isFile(path, fileGenerations) {
			close(entered)
			<-resume
			return true, false
		}
		return false, false
	})
	go func() {
		_, _ = h.client.Configure(t.Context(), connect.NewRequest(&pb.ConfigureRequest{Revision: 2, LocationFingerprint: s.cfg.locationFingerprint(), Repos: repos(2, 1)}))
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("stage not reached")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "retaining instance lock")
	case <-time.After(35 * time.Second):
		t.Fatal("shutdown did not finish its bounded wait")
	}
	next, err := newForTest(s.cfg)
	if err == nil {
		defer next.Close()
	}
	require.ErrorContains(t, err, "still own this state directory")
	unblock()
	require.NoError(t, s.waitConfigure(t.Context()))
	// Configure has finished its last filesystem write. Only now may the
	// original instance release ownership and its replacement publish.
	require.NoError(t, s.Close())
	next, err = newForTest(s.cfg)
	require.NoError(t, err)
	defer next.Close()
	_, held := next.held()
	mapping, err := next.cfg.repoSpool(held)
	require.NoError(t, err)
	require.NoError(t, next.updateWALCutover(mapping))
	require.NotEqual(t, oldToken, readFile(t, backup.WALCutoverPath(next.cfg.WALSocket)))
}
