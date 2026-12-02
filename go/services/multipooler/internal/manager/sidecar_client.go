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

package manager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"time"

	"connectrpc.com/connect"

	"github.com/multigres/multigres/go/common/topoclient"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	rpc "github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
)

const sidecarDrainTimeout = 10 * time.Second

type sidecarClient struct {
	rpc.PgBackRestdClient
	transport *http.Transport
}

func newSidecarClient(socket string) (*sidecarClient, error) {
	if !filepath.IsAbs(socket) {
		return nil, errors.New("pgbackrestd control socket must be an absolute path")
	}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, "unix", socket)
		},
	}
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return &sidecarClient{rpc.NewPgBackRestdClient(client, "http://pgbackrestd", connect.WithReadMaxBytes(1<<20)), transport}, nil
}

func (c *sidecarClient) status(ctx context.Context) (*pb.StatusResponse, error) {
	response, err := c.Status(ctx, connect.NewRequest(&pb.StatusRequest{}))
	if err != nil {
		return nil, err
	}
	return response.Msg, nil
}

func (c *sidecarClient) configure(ctx context.Context, s *pb.StatusResponse, fingerprint string, encrypted bool) error {
	if s.GetLocationFingerprint() != fingerprint {
		return errors.New("pgbackrestd backup location fingerprint differs from shard repository")
	}
	if encrypted && !s.GetCipherKeyPresent() {
		return errors.New("backup encryption is required but pgbackrestd has no usable cipher key")
	}
	if s.GetConfigured() {
		return nil
	}
	response, err := c.Configure(ctx, connect.NewRequest(&pb.ConfigureRequest{
		LocationFingerprint: fingerprint, WalSegmentSizeBytes: s.GetWalSegmentSizeBytes(),
	}))
	if err != nil {
		return err
	}
	if !response.Msg.GetAccepted() {
		return errors.New("pgbackrestd rejected Configure")
	}
	return nil
}

func (c *sidecarClient) abortRestore(ctx context.Context, id string) error {
	_, err := c.Abort(ctx, connect.NewRequest(&pb.AbortRequest{RestoreId: id}))
	return err
}

func (c *sidecarClient) run(ctx context.Context, req *pb.RunRequest) (stdout, stderr []byte, exitCode int32, err error) {
	var seen bool
	code, out, diagnostic, err := c.receiveRun(ctx, req, &seen)
	// A broken stream does not mean the sidecar stopped writing. Keep the
	// caller's backup lease while checking, or leave it to expire if unsure.
	if err != nil && takesBackupLock(req.GetCommand()) && !c.waitForRunSettlement(ctx, req.GetCommand(), seen) {
		topoclient.LetLeaseExpire(ctx)
		return nil, nil, -1, fmt.Errorf("pgbackrestd %s settlement unconfirmed: %w", req.GetCommand(), err)
	}
	return out, diagnostic, code, err
}

func (c *sidecarClient) receiveRun(ctx context.Context, req *pb.RunRequest, seen *bool) (int32, []byte, []byte, error) {
	stream, err := c.Run(ctx, connect.NewRequest(req))
	if err != nil {
		return -1, nil, nil, err
	}
	defer stream.Close()
	var out, diagnostic bytes.Buffer
	var code int32
	var terminal, truncated bool
	for stream.Receive() {
		*seen = true
		if terminal {
			return -1, nil, nil, errors.New("pgbackrestd sent output after the Run terminal frame")
		}
		msg := stream.Msg()
		switch chunk := msg.GetChunk().(type) {
		case *pb.RunOutput_Stdout:
			out.Write(chunk.Stdout)
		case *pb.RunOutput_Stderr:
			diagnostic.Write(chunk.Stderr)
		case *pb.RunOutput_ExitCode:
			code, terminal, truncated = chunk.ExitCode, true, msg.GetOutputTruncated()
		default:
			return -1, nil, nil, errors.New("pgbackrestd sent an empty Run frame")
		}
	}
	if err := stream.Err(); err != nil {
		return -1, nil, nil, err
	}
	if !terminal || truncated {
		return -1, nil, nil, errors.New("pgbackrestd Run output is incomplete or truncated")
	}
	return code, out.Bytes(), diagnostic.Bytes(), nil
}

func takesBackupLock(cmd pb.Command) bool {
	switch cmd {
	case pb.Command_COMMAND_BACKUP, pb.Command_COMMAND_EXPIRE, pb.Command_COMMAND_STANZA_CREATE,
		pb.Command_COMMAND_STANZA_DELETE, pb.Command_COMMAND_ARCHIVE_SPOOL_RESET:
		return true
	}
	return false
}

func (c *sidecarClient) waitForRunSettlement(ctx context.Context, cmd pb.Command, receivedFrame bool) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sidecarDrainTimeout)
	defer cancel()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		call, stop := context.WithTimeout(ctx, time.Second)
		status, err := c.status(call)
		stop()
		// Only a frame ties the submitted request to server-side admission.
		if err == nil && receivedFrame && !slices.Contains(status.GetActiveCommands(), cmd) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-tick.C:
		}
	}
}

// SidecarStartupPort discovers the advertised port without requiring the
// repository, stanza or TLS listener to be available. During marked recovery
// an unavailable Status leaves the port unpublished, not guessed. Only a
// restarted manager in an already-started pod can reach this fallback.
func SidecarStartupPort(ctx context.Context, socket, poolerDir string) (int32, error) {
	client, err := newSidecarClient(socket)
	if err != nil {
		return 0, err
	}
	defer client.transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, sidecarDrainTimeout)
	defer cancel()
	status, err := client.status(ctx)
	if err != nil {
		present, markerErr := restoreMarkerPresent(poolerDir)
		if !present && markerErr == nil {
			return 0, err
		}
		// An unreadable marker also enters the existing fail-closed classifier.
		return 0, nil
	}
	return int32(status.GetServerPort()), nil
}
