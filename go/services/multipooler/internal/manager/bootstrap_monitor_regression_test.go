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

package manager

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/multigres/multigres/go/common/topoclient"
	p "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	pg "github.com/multigres/multigres/go/pb/pgctldservice"
	"github.com/multigres/multigres/go/test/utils"
)

type stoppedBootstrapPgctld struct{ mockPgctldClient }

func (s *stoppedBootstrapPgctld) Status(ctx context.Context, req *pg.StatusRequest, opts ...grpc.CallOption) (*pg.StatusResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return &pg.StatusResponse{Status: pg.ServerStatus_STOPPED}, nil
}

func TestBootstrapMarkerProbeDoesNotBlockPostgresStart(t *testing.T) {
	l := utils.FilesystemBackupLocation("/backups")
	s := newSidecarStartup(t, l, l)
	pm := s.pm
	pm.actionLock = NewTestMultipoolerManager(t).actionLock
	pm.state = ManagerStateReady
	close(pm.readyChan)
	g := &stoppedBootstrapPgctld{}
	pm.pgctldClient = g
	_, err := pm.topoClient.WriteBootstrapAttempt(t.Context(), pm.shardRef(), topoclient.BootstrapAttempt{Holder: "x", SystemID: 22, JobID: "j"}, nil)
	require.NoError(t, err)
	entered, finished := make(chan struct{}), make(chan struct{})
	s.fake.run = func(ctx context.Context, _ *p.RunRequest, _ *connect.ServerStream[p.RunOutput]) error {
		close(entered)
		defer close(finished)
		<-ctx.Done()
		return errors.New("info unavailable")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := pm.monitorPostgresIteration(ctx); done <- err }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("marker was not probed")
	}
	select {
	case err := <-done:
		t.Logf("monitor returned %v", err)
	case <-finished:
		t.Fatal("marker probe ended before required recovery could proceed")
	case <-time.After(3 * time.Second):
		t.Fatal("marker probe blocked the monitor")
	}
	require.True(t, g.startCalled)
	cancel()
	<-finished
}

func TestBootstrapMarkerBackgroundAllowsSlowHealthyInfo(t *testing.T) {
	loc := utils.FilesystemBackupLocation("/backups")
	s := newSidecarStartup(t, loc, loc)
	pm := s.pm
	_, err := pm.topoClient.WriteBootstrapAttempt(t.Context(), pm.shardRef(), topoclient.BootstrapAttempt{Holder: "A", JobID: "job-a", SystemID: 123}, nil)
	require.NoError(t, err)
	s.fake.run = func(ctx context.Context, _ *p.RunRequest, st *connect.ServerStream[p.RunOutput]) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5500 * time.Millisecond):
		}
		raw := `[{"name":"multigres","repo":[{"key":1,"status":{"code":0}}],"db":[{"id":1,"repo-key":1,"system-id":123}],"backup":[{"label":"first","annotation":{"job_id":"job-a"},"database":{"id":1,"repo-key":1},"timestamp":{"stop":10}}]}]`
		if err := st.Send(&p.RunOutput{Chunk: &p.RunOutput_Stdout{Stdout: []byte(raw)}}); err != nil {
			return err
		}
		return st.Send(&p.RunOutput{Chunk: &p.RunOutput_ExitCode{ExitCode: 0}})
	}
	pm.retryBootstrapMarkerInBackground(t.Context())
	require.Eventually(t, func() bool { return !pm.bootstrapMarkerChecking.Load() }, 10*time.Second, 25*time.Millisecond)
	_, v, err := pm.topoClient.ReadBootstrapAttempt(t.Context(), pm.shardRef())
	require.NoError(t, err)
	require.Nil(t, v)
}
