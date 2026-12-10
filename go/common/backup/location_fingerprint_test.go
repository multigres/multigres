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

package backup

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	meta "github.com/multigres/multigres/go/pb/clustermetadata"
)

func TestLocationFingerprint(t *testing.T) {
	loc := &meta.BackupLocation{Location: &meta.BackupLocation_S3{S3: &meta.S3Backup{Bucket: "test", Region: "us-east-1"}}}
	cfg, err := NewConfig(loc)
	require.NoError(t, err)
	a, err := cfg.ForShard("commerce", 7, "0-80")
	require.NoError(t, err)
	expected := LocationFingerprint{LocationType: LocationTypeS3, S3Bucket: "test", S3Region: "us-east-1", RepositoryScope: "tablegroups/commerce/7/0-80"}
	require.Equal(t, expected.Hash(), a.LocationFingerprint().Hash())
	b, err := cfg.ForShard("commerce", 8, "0-80")
	require.NoError(t, err)
	require.NotEqual(t, a.LocationFingerprint().Hash(), b.LocationFingerprint().Hash())
	baseline := a.LocationFingerprint().Hash()
	loc.GetS3().UseEnvCredentials = true
	require.Equal(t, baseline, a.LocationFingerprint().Hash())
	loc.GetS3().Endpoint = "https://s3.example:9000"
	https := a.LocationFingerprint()
	require.Equal(t, "https://s3.example:9000", https.S3Endpoint)
	require.NotEqual(t, baseline, https.Hash())
	loc.GetS3().Endpoint = "s3.example:9000"
	bare := a.LocationFingerprint()
	require.Equal(t, "s3.example:9000", bare.S3Endpoint)
	require.NotEqual(t, https.Hash(), bare.Hash())
	require.Equal(t, DefaultFilesystemRepoPath, LocationFingerprintOf(nil).FSRepoPath)
}

func TestLocationFingerprintS3TLS(t *testing.T) {
	for _, tc := range []struct {
		name string
		ca   string
		skip bool
	}{
		{name: "private CA", ca: "/certs/s3-ca.pem"},
		{name: "skip verification", skip: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3 := &meta.S3Backup{Bucket: "test", Region: "us-east-1", Endpoint: "https://s3.example"}
			loc := &meta.BackupLocation{Location: &meta.BackupLocation_S3{S3: s3}}
			want := LocationFingerprintOf(loc)
			baseline := want.Hash()
			want.S3CAFile, want.S3SkipTLSVerify = tc.ca, tc.skip
			s3.CaFile, s3.SkipTlsVerify = tc.ca, tc.skip
			wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(loc)
			require.NoError(t, err)
			var decoded meta.BackupLocation
			require.NoError(t, proto.Unmarshal(wire, &decoded))
			got := LocationFingerprintOf(&decoded)
			require.Equal(t, want, got)
			require.NotEqual(t, baseline, got.Hash())
		})
	}
}
