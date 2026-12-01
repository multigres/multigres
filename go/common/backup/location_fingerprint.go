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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

// LocationFingerprint binds a trusted backup location to its shard repository.
// The field names and order define the bytes hashed by both sides of Configure.
type LocationFingerprint struct {
	LocationType string `json:"location-type"`
	S3Bucket     string `json:"s3-bucket"`
	S3Region     string `json:"s3-region"`
	S3Endpoint   string `json:"s3-endpoint"`
	S3KeyPrefix  string `json:"s3-key-prefix"`
	FSRepoPath   string `json:"fs-repo-path"`
	// Unset TLS fields leave the default fingerprint unchanged.
	S3CAFile        string `json:"s3-ca-file,omitempty"`
	S3SkipTLSVerify bool   `json:"s3-skip-tls-verify,omitempty"`
	RepositoryScope string `json:"repository-scope,omitempty"`
}

const (
	LocationTypeS3            = "s3"
	LocationTypeFilesystem    = "filesystem"
	DefaultFilesystemRepoPath = "/backups"
)

// Hash is the hex SHA-256 of the fingerprint's JSON.
func (f LocationFingerprint) Hash() string {
	b, _ := json.Marshal(f)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// LocationFingerprintOf fingerprints a topology location or the default local repository.
func LocationFingerprintOf(loc *clustermetadatapb.BackupLocation) LocationFingerprint {
	fp := LocationFingerprint{LocationType: LocationTypeFilesystem, FSRepoPath: DefaultFilesystemRepoPath}
	switch l := loc.GetLocation().(type) {
	case *clustermetadatapb.BackupLocation_S3:
		fp = LocationFingerprint{
			LocationType:    LocationTypeS3,
			S3Bucket:        l.S3.GetBucket(),
			S3Region:        l.S3.GetRegion(),
			S3Endpoint:      l.S3.GetEndpoint(),
			S3KeyPrefix:     l.S3.GetKeyPrefix(),
			S3CAFile:        l.S3.GetCaFile(),
			S3SkipTLSVerify: l.S3.GetSkipTlsVerify(),
		}
	case *clustermetadatapb.BackupLocation_Filesystem:
		fp.FSRepoPath = l.Filesystem.GetPath()
	}
	return fp
}

// LocationFingerprint binds the topology location to this Config's shard scope.
func (c *Config) LocationFingerprint() LocationFingerprint {
	fp := LocationFingerprintOf(c.proto)
	fp.RepositoryScope = c.RepositoryScope()
	return fp
}
