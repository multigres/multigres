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

package localprovisioner

import (
	"context"
	"crypto/hmac"
	"crypto/tls"
	"encoding/pem"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup/s3endpoint"
	"github.com/multigres/multigres/go/common/constants"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
	rpc "github.com/multigres/multigres/go/pb/pgbackrestdservice/pgbackrestdserviceconnect"
	"github.com/multigres/multigres/go/test/s3mock"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/executil"
)

// TestCredentialRefreshIntegration tests credential publication by the local CLI.
func TestCredentialRefreshIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping credential refresh integration test in short mode")
	}
	dir, err := os.MkdirTemp("/tmp", "br-refresh-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	for _, mode := range []string{"relative", "absolute"} {
		t.Run(mode, func(t *testing.T) {
			s3, err := s3mock.NewServer(0)
			require.NoError(t, err)
			t.Cleanup(func() { _ = s3.Stop() })
			require.NoError(t, s3.CreateBucket("multigres"))
			proxy, recorder := newCredentialRecorder(t, s3.Endpoint())
			require.NoError(t, os.WriteFile(filepath.Join(dir, "s3.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: proxy.Certificate().Raw}), 0o600))

			root := filepath.Join(dir, mode)
			path := root
			if mode == "relative" {
				path = "./relative"
			}
			run := func(ctx context.Context, cwd, command string, args ...string) ([]byte, error) {
				return executil.Command(ctx, "multigres", append([]string{"cluster", command}, args...)...).SetDir(cwd).CombinedOutput()
			}
			cli := func(ctx context.Context, command string, args ...string) ([]byte, error) {
				return run(ctx, dir, command, append([]string{"--config-path", path}, args...)...)
			}
			t.Setenv("AWS_ACCESS_KEY_ID", "init-key")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "init-secret")
			t.Setenv("AWS_SESSION_TOKEN", "init-token")
			args := []string{"--backup-url=s3://multigres/backups/", "--region=us-east-1", "--s3-endpoint=" + proxy.URL}
			if mode == "relative" {
				out, err := cli(t.Context(), "init", args...)
				require.Error(t, err)
				require.True(t, strings.Contains(string(out), "certificate signed by unknown authority"), "untrusted HTTPS endpoint must fail validation")
				require.NoFileExists(t, filepath.Join(root, "multigres.yaml"))
			}
			tlsFlag := "--s3-ca-file=./s3.pem"
			if mode == "absolute" {
				tlsFlag = "--s3-skip-tls-verify"
			}
			out, err := cli(t.Context(), "init", append(args, tlsFlag)...)
			require.NoError(t, err, "CLI init failed")
			require.False(t, strings.Contains(string(out), "init-secret") || strings.Contains(string(out), "init-token"), "CLI leaked credentials")
			poolers, err := filepath.Glob(filepath.Join(root, "data", "br-pooler_*"))
			require.NoError(t, err)
			require.Len(t, poolers, 3)
			check := func(name, want string) {
				t.Helper()
				for _, pooler := range poolers {
					path := filepath.Join(pooler, "s3-keys", name)
					if want == "" {
						require.NoFileExists(t, path)
						continue
					}
					got, err := os.ReadFile(path)
					require.NoError(t, err)
					require.True(t, want == string(got), "incorrect credential file for %s", name)
					info, err := os.Stat(path)
					require.NoError(t, err)
					require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
				}
			}
			check("AWS_ACCESS_KEY_ID", "init-key")
			check("AWS_SECRET_ACCESS_KEY", "init-secret")
			check("AWS_SESSION_TOKEN", "init-token")
			// The real launcher passes the same backup location to the daemon
			// and the topology. Waiting for SQL exercises fingerprint agreement.
			if !utils.ShouldSkipRealPostgres() {
				configFile := filepath.Join(root, "multigres.yaml")
				config := isolateRefreshTestPorts(t, configFile)
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
					defer cancel()
					_, err := cli(ctx, "stop")
					require.NoError(t, err)
				})
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
				defer cancel()
				walBytes := uint32(16 << 20)
				if mode == "absolute" {
					t.Setenv(constants.PgInitdbArgsEnvVar, "--wal-segsize=32")
					walBytes = 32 << 20
				} else {
					t.Setenv(constants.PgInitdbArgsEnvVar, "")
				}
				out, err := cli(ctx, "start", "--wait-for-bootstrap")
				require.NoError(t, err, "cluster startup failed; see %s", filepath.Join(root, "logs"))
				require.False(t, strings.Contains(string(out), "init-secret") || strings.Contains(string(out), "init-token"), "CLI leaked credentials")

				tickets := make(map[string]string, len(poolers))
				for _, pooler := range poolers {
					tickets[pooler] = assertSidecarInfoKey(t, pooler, recorder, "init-key", walBytes)
				}
				other := t.TempDir()
				for _, tc := range []struct{ name, cwd, configPath, shadow string }{
					{"cluster-directory", root, ".", filepath.Join(root, "relative")},
					{"other-directory", other, root, filepath.Join(other, "relative")},
				} {
					t.Run(tc.name, func(t *testing.T) {
						key, secret := "fixture-key-"+tc.name, "fixture-secret-"+tc.name
						t.Setenv("AWS_ACCESS_KEY_ID", key)
						t.Setenv("AWS_SECRET_ACCESS_KEY", secret)
						t.Setenv("AWS_SESSION_TOKEN", "")
						out, err := run(t.Context(), tc.cwd, "refresh-credentials", "--config-path", tc.configPath)
						require.NoError(t, err, "cross-cwd refresh failed")
						require.False(t, strings.Contains(string(out), secret), "CLI leaked credentials")
						assert.NoDirExists(t, tc.shadow)
						for _, pooler := range poolers {
							require.Equal(t, tickets[pooler], assertSidecarInfoKey(t, pooler, recorder, key, walBytes), "rotation must retain the running sidecar and its configure state")
						}
						check("AWS_ACCESS_KEY_ID", key)
						check("AWS_SECRET_ACCESS_KEY", secret)
						check("AWS_SESSION_TOKEN", "")
					})
				}
				// A selected YAML with no provisioned targets must not create a shadow tree.
				if mode == "relative" {
					require.NoError(t, os.WriteFile(filepath.Join(other, "multigres.yaml"), config, 0o600))
					out, err = run(t.Context(), dir, "refresh-credentials", "--config-path", other)
					require.Error(t, err)
					require.True(t, strings.Contains(string(out), "sidecar credential directory"), "missing target should be diagnosed")
					require.False(t, strings.Contains(string(out), "Credentials refreshed successfully"))
					require.NoDirExists(t, filepath.Join(other, "data"))
				}
			} else {
				t.Log("real sidecar signing checks not run: PostgreSQL fixture unavailable")
			}
			require.NoError(t, s3.Stop(), "refresh must work without reaching S3")
			t.Setenv("AWS_ACCESS_KEY_ID", "refresh-key")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "refresh-secret")
			t.Setenv("AWS_SESSION_TOKEN", "")
			_, err = cli(t.Context(), "refresh-credentials")
			require.NoError(t, err)
			check("AWS_ACCESS_KEY_ID", "refresh-key")
			check("AWS_SECRET_ACCESS_KEY", "refresh-secret")
			check("AWS_SESSION_TOKEN", "")
		})
	}
}

// Keep the generated layout and use the test port pool for every listener.
func isolateRefreshTestPorts(t *testing.T, configFile string) []byte {
	t.Helper()
	config, err := os.ReadFile(configFile)
	require.NoError(t, err)
	portLine := regexp.MustCompile(`(?m)^( +)([a-z-]*port): [0-9]+$`)
	config = portLine.ReplaceAllFunc(config, func(line []byte) []byte {
		parts := portLine.FindSubmatch(line)
		indent, name := string(parts[1]), string(parts[2])
		port := indent + name + ": " + strconv.Itoa(utils.GetFreePort(t))
		if name == "port" { // etcd otherwise derives two adjacent ports.
			port += "\n" + indent + "peer-port: " + strconv.Itoa(utils.GetFreePort(t)) +
				"\n" + indent + "metrics-port: " + strconv.Itoa(utils.GetFreePort(t))
		}
		return []byte(port)
	})
	require.NoError(t, os.WriteFile(configFile, config, 0o600))
	return config
}

// Adapted from the T1 probe: retain only fake SigV4 key IDs for backup.info
// GETs. Never store or print authorization headers, signatures or tokens.
type credentialRecorder struct {
	mu     sync.Mutex
	ids    []string
	verify atomic.Bool
}

func (r *credentialRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.ids...)
}

func newCredentialRecorder(t *testing.T, endpoint string) (*httptest.Server, *credentialRecorder) {
	t.Helper()
	host, err := s3endpoint.Host(endpoint)
	require.NoError(t, err)
	target := &url.URL{Scheme: "https", Host: host}
	proxy := httputil.NewSingleHostReverseProxy(target)
	transport := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}} //nolint:gosec // Isolated in-process S3 mock certificate.
	proxy.Transport = transport
	recorder := &credentialRecorder{}
	credential := regexp.MustCompile(`Credential=([^/]+)/`)
	fields := regexp.MustCompile(`SignedHeaders=([^,]+),\s*Signature=([a-f0-9]+)$`)
	keys := map[string]aws.Credentials{
		"init-key": {AccessKeyID: "init-key", SecretAccessKey: "init-secret", SessionToken: "init-token"},
	}
	for _, name := range []string{"cluster-directory", "other-directory"} {
		id := "fixture-key-" + name
		keys[id] = aws.Credentials{AccessKeyID: id, SecretAccessKey: "fixture-secret-" + name}
	}
	signer := v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if recorder.verify.Load() && req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/backup.info") {
			id := ""
			if m := credential.FindStringSubmatch(req.Header.Get("Authorization")); m != nil {
				id = m[1]
			}
			auth := req.Header.Get("Authorization")
			match := fields.FindStringSubmatch(auth)
			key, known := keys[id]
			signedAt, err := time.Parse("20060102T150405Z", req.Header.Get("X-Amz-Date"))
			if !known || len(match) != 3 || err != nil || req.Header.Get("X-Amz-Security-Token") != key.SessionToken {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			check := req.Clone(req.Context())
			check.Header = make(http.Header)
			for h := range strings.SplitSeq(match[1], ";") {
				if values := req.Header.Values(h); len(values) != 0 {
					check.Header[http.CanonicalHeaderKey(h)] = values
				}
			}
			if err := signer.SignHTTP(req.Context(), key, check, req.Header.Get("X-Amz-Content-Sha256"), "s3", "us-east-1", signedAt); err != nil ||
				!hmac.Equal([]byte(match[2]), []byte(signatureSuffix(check.Header.Get("Authorization")))) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			recorder.mu.Lock()
			recorder.ids = append(recorder.ids, id)
			recorder.mu.Unlock()
		}
		proxy.ServeHTTP(w, req)
	}))
	t.Cleanup(func() { server.Close(); transport.CloseIdleConnections() })
	return server, recorder
}

func signatureSuffix(auth string) string {
	_, signature, _ := strings.Cut(auth, "Signature=")
	return signature
}

func assertSidecarInfoKey(t *testing.T, sidecarDir string, recorder *credentialRecorder, want string, walBytes uint32) string {
	t.Helper()
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(sidecarDir, "c", "control.sock"))
	}}
	defer transport.CloseIdleConnections()
	api := rpc.NewPgBackRestdClient(&http.Client{Transport: transport}, "http://pgbackrestd")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var ticket string
	require.Eventually(t, func() bool {
		status, err := api.Status(ctx, connect.NewRequest(&pb.StatusRequest{}))
		if err != nil || !status.Msg.GetConfigured() || !status.Msg.GetServerUp() {
			return false
		}
		require.Equal(t, walBytes, status.Msg.GetWalSegmentSizeBytes(), "CLI must launch each sidecar with the matching custom initdb size")
		ticket = status.Msg.GetNextRestoreId()
		return ticket != ""
	}, 25*time.Second, 200*time.Millisecond)
	recorder.verify.Store(true)
	defer recorder.verify.Store(false)
	before := len(recorder.snapshot())
	stream, err := api.Run(ctx, connect.NewRequest(&pb.RunRequest{Command: pb.Command_COMMAND_INFO}))
	require.True(t, err == nil, "could not run INFO on live sidecar")
	defer stream.Close()
	var succeeded bool
	for stream.Receive() {
		if terminal, ok := stream.Msg().Chunk.(*pb.RunOutput_ExitCode); ok {
			succeeded = terminal.ExitCode == 0 && !stream.Msg().GetOutputTruncated()
		}
	}
	require.True(t, stream.Err() == nil && succeeded, "live sidecar INFO did not complete successfully")
	ids := recorder.snapshot()[before:]
	require.NotEmpty(t, ids, "INFO made no backup metadata GET through the HTTPS recorder")
	for _, id := range ids {
		require.True(t, id == want, "INFO used the wrong SigV4 key ID")
	}
	t.Logf("live sidecar INFO succeeded; verified SigV4 on %d backup metadata GETs", len(ids))
	return ticket
}

// TestCredentialRefreshErrors tests error cases for refresh-credentials
func TestCredentialRefreshErrors(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping credential refresh error test in short mode")
	}

	tests := []struct {
		name          string
		setup         func(*testing.T) string // returns temp dir
		env           map[string]string       // environment variables to set
		errorContains string
	}{
		{
			name: "missing config file",
			setup: func(t *testing.T) string {
				tempDir, err := os.MkdirTemp("/tmp", "multigres_cred_refresh_err_")
				require.NoError(t, err)
				return tempDir
			},
			env: map[string]string{
				"AWS_ACCESS_KEY_ID":     "test-key",
				"AWS_SECRET_ACCESS_KEY": "test-secret",
			},
			errorContains: "failed to load config",
		},
		{
			name: "missing AWS_ACCESS_KEY_ID",
			setup: func(t *testing.T) string {
				tempDir, err := os.MkdirTemp("/tmp", "multigres_cred_refresh_err_")
				require.NoError(t, err)

				utils.NewTestConfig().
					WithS3Backup("test-bucket", "us-east-1").
					WriteToDir(t, tempDir)

				return tempDir
			},
			env: map[string]string{
				"AWS_SECRET_ACCESS_KEY": "test-secret",
			},
			errorContains: "AWS_ACCESS_KEY_ID",
		},
		{
			name: "missing AWS_SECRET_ACCESS_KEY",
			setup: func(t *testing.T) string {
				tempDir, err := os.MkdirTemp("/tmp", "multigres_cred_refresh_err_")
				require.NoError(t, err)

				utils.NewTestConfig().
					WithS3Backup("test-bucket", "us-east-1").
					WriteToDir(t, tempDir)

				return tempDir
			},
			env: map[string]string{
				"AWS_ACCESS_KEY_ID": "test-key",
			},
			errorContains: "AWS_SECRET_ACCESS_KEY",
		},
		{
			name: "not configured for S3 backups",
			setup: func(t *testing.T) string {
				tempDir, err := os.MkdirTemp("/tmp", "multigres_cred_refresh_err_")
				require.NoError(t, err)

				utils.NewTestConfig().
					WithLocalBackup("/tmp/backups").
					WriteToDir(t, tempDir)

				return tempDir
			},
			env: map[string]string{
				"AWS_ACCESS_KEY_ID":     "test-key",
				"AWS_SECRET_ACCESS_KEY": "test-secret",
			},
			errorContains: "not configured for S3 backups",
		},
		{
			name: "not using env credentials",
			setup: func(t *testing.T) string {
				tempDir, err := os.MkdirTemp("/tmp", "multigres_cred_refresh_err_")
				require.NoError(t, err)

				utils.NewTestConfig().
					WithS3Backup("test-bucket", "us-east-1").
					WithEnvCredentials(false).
					WriteToDir(t, tempDir)

				return tempDir
			},
			env: map[string]string{
				"AWS_ACCESS_KEY_ID":     "test-key",
				"AWS_SECRET_ACCESS_KEY": "test-secret",
			},
			errorContains: "not configured to use environment credentials",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tempDir := tt.setup(t)
			defer os.RemoveAll(tempDir)

			// Clear all AWS env vars first
			oldVars := map[string]string{
				"AWS_ACCESS_KEY_ID":     os.Getenv("AWS_ACCESS_KEY_ID"),
				"AWS_SECRET_ACCESS_KEY": os.Getenv("AWS_SECRET_ACCESS_KEY"),
				"AWS_SESSION_TOKEN":     os.Getenv("AWS_SESSION_TOKEN"),
			}
			os.Unsetenv("AWS_ACCESS_KEY_ID")
			os.Unsetenv("AWS_SECRET_ACCESS_KEY")
			os.Unsetenv("AWS_SESSION_TOKEN")

			// Restore after test
			defer func() {
				for k, v := range oldVars {
					if v != "" {
						os.Setenv(k, v)
					} else {
						os.Unsetenv(k)
					}
				}
			}()

			// Set test environment variables
			for k, v := range tt.env {
				os.Setenv(k, v)
			}

			// Run refresh command
			refreshArgs := []string{
				"cluster", "refresh-credentials",
				"--config-path", tempDir,
			}

			refreshCmd := exec.Command("multigres", refreshArgs...)
			refreshOutput, err := refreshCmd.CombinedOutput()

			// Should fail with expected error
			require.Error(t, err, "Command should fail")
			output := string(refreshOutput)
			assert.Contains(t, strings.ToLower(output), strings.ToLower(tt.errorContains),
				"Error output should contain: %s\nActual output: %s", tt.errorContains, output)
		})
	}
}
