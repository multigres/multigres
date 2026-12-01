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
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/multigres/multigres/go/common/backup/s3endpoint"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/safepath"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	s3tools "github.com/multigres/multigres/go/tools/s3"
)

// Config provides a unified interface for backup operations
type Config struct {
	proto *clustermetadatapb.BackupLocation

	// tableGroup, tableGroupID and shard scope the pgBackRest repository to
	// one shard; see ForShard. An empty tableGroup means the location's base
	// path.
	tableGroup   string
	tableGroupID int64
	shard        string
}

// NewConfig creates a Config from a BackupLocation proto
func NewConfig(loc *clustermetadatapb.BackupLocation) (*Config, error) {
	if loc == nil {
		return nil, errors.New("backup location cannot be nil")
	}

	if err := validate(loc); err != nil {
		return nil, err
	}

	return &Config{proto: loc}, nil
}

// ForShard returns c with its pgBackRest repository scoped to one shard.
// Every shard of a database needs its own repository: they all use the same
// stanza name, and two shards' WAL and backups in one repository collide (a
// second shard's stanza-create fails because the repository already belongs
// to another cluster). The catalog shard keeps the location's base path, where
// every repository created before tablegroups existed lives and must stay,
// since a repository cannot move. Any other shard gets
// tablegroups/<tablegroup>/<tablegroupID>/<shard> below the base path, or
// tablegroups/<tablegroup>/<shard> when its catalog id is unknown (0).
//
// The fixed tablegroups component keeps every tablegroup name clear of the
// catalog shard's own repository layout (its archive, backup and gen-N
// directories, and on S3 its stanza directory), whatever the name is. The
// catalog id is in the path because a dropped tablegroup's backups are kept: a
// tablegroup created later under the same name gets a new id, and so a fresh
// repository, instead of restoring the old one's data or failing to create its
// stanza over it. Shard names always contain a hyphen, so the two shapes
// cannot collide.
func (c *Config) ForShard(tableGroup string, tableGroupID int64, shard string) (*Config, error) {
	if tableGroup == "" || shard == "" {
		return nil, errors.New("table group and shard are required to scope a backup repository")
	}
	if tableGroupID < 0 {
		return nil, fmt.Errorf("invalid table group id %d", tableGroupID)
	}
	if constants.IsCatalogShard(tableGroup, shard) {
		return &Config{proto: c.proto}, nil
	}
	return &Config{proto: c.proto, tableGroup: tableGroup, tableGroupID: tableGroupID, shard: shard}, nil
}

// RepositoryScope returns the path ForShard adds below the base path, such as
// "tablegroups/commerce/7/0-80", or "" for the catalog shard, whose
// repository is the base path itself.
func (c *Config) RepositoryScope() string {
	return strings.Join(c.shardPathComponents(), "/")
}

// tableGroupsPathComponent is the directory below the base path that holds the
// repositories of every shard but the catalog shard.
const tableGroupsPathComponent = "tablegroups"

// shardPathComponents returns the path components ForShard adds below the
// base path, or nil for the base path itself.
func (c *Config) shardPathComponents() []string {
	if c.tableGroup == "" {
		return nil
	}
	if c.tableGroupID == 0 {
		return []string{tableGroupsPathComponent, c.tableGroup, c.shard}
	}
	return []string{tableGroupsPathComponent, c.tableGroup, strconv.FormatInt(c.tableGroupID, 10), c.shard}
}

// Type returns the backup location type for logging/metrics
func (c *Config) Type() string {
	switch c.proto.Location.(type) {
	case *clustermetadatapb.BackupLocation_Filesystem:
		return "filesystem"
	case *clustermetadatapb.BackupLocation_S3:
		return "s3"
	default:
		return "unknown"
	}
}

// FullPath returns the complete backup path for a database/tablegroup/shard
func (c *Config) FullPath(database, tableGroup, shard string) (string, error) {
	if database == "" {
		return "", errors.New("database cannot be empty")
	}
	if tableGroup == "" {
		return "", errors.New("table group cannot be empty")
	}
	if shard == "" {
		return "", errors.New("shard cannot be empty")
	}

	switch loc := c.proto.Location.(type) {
	case *clustermetadatapb.BackupLocation_Filesystem:
		return filesystemFullPath(loc.Filesystem.Path, database, tableGroup, shard)
	case *clustermetadatapb.BackupLocation_S3:
		return s3FullPath(loc.S3, database, tableGroup, shard)
	default:
		return "", errors.New("unknown backup location type")
	}
}

// filesystemFullPath builds a filesystem backup path
func filesystemFullPath(basePath, database, tableGroup, shard string) (string, error) {
	return safepath.Join(basePath, database, tableGroup, shard)
}

// s3FullPath builds an S3 backup path
func s3FullPath(s3 *clustermetadatapb.S3Backup, database, tableGroup, shard string) (string, error) {
	// Start with bucket
	path := "s3://" + s3.Bucket + "/"

	// Add prefix if set
	if s3.KeyPrefix != "" {
		path += strings.TrimSuffix(s3.KeyPrefix, "/") + "/"
	}

	// Add database/tablegroup/shard
	path += database + "/" + tableGroup + "/" + shard

	return path, nil
}

// AuthoritativeGeneration returns the repository generation topology names as
// authoritative (the restore hint — see the proto field for semantics). Unset
// means the conventional initial generation.
func (c *Config) AuthoritativeGeneration() int64 {
	if gen := c.proto.GetAuthoritativeGeneration(); gen != 0 {
		return gen
	}
	return InitialRepoGeneration
}

// UsesEnvCredentials returns true if S3 backup uses environment credentials
func (c *Config) UsesEnvCredentials() bool {
	if s3, ok := c.proto.Location.(*clustermetadatapb.BackupLocation_S3); ok {
		return s3.S3.UseEnvCredentials
	}
	return false
}

// PgBackRestCredentials returns credentials for pgBackRest from environment
// variables, keyed for the given repository index (all repositories share the
// same storage location, so the same credentials repeat under each repoN-
// prefix). Returns nil for non-S3 backups or when UseEnvCredentials is false.
// Returns an error if UseEnvCredentials is true but required env vars are missing.
func (c *Config) PgBackRestCredentials(repoIndex int) (map[string]string, error) {
	if !c.UsesEnvCredentials() {
		return nil, nil
	}

	awsCreds, err := s3tools.ReadCredentialsFromEnv()
	if err != nil {
		return nil, err
	}

	prefix := fmt.Sprintf("repo%d-", repoIndex)
	creds := map[string]string{
		prefix + "s3-key":        awsCreds.AccessKey,
		prefix + "s3-key-secret": awsCreds.SecretKey,
	}

	// Only include session token if it's set
	if awsCreds.SessionToken != "" {
		creds[prefix+"s3-token"] = awsCreds.SessionToken
	}

	return creds, nil
}

// GetS3Config returns the S3 configuration, or nil if not using S3 backups
func (c *Config) GetS3Config() *clustermetadatapb.S3Backup {
	if s3, ok := c.proto.Location.(*clustermetadatapb.BackupLocation_S3); ok {
		return s3.S3
	}
	return nil
}

// CustomS3EndpointHost returns the custom pgBackRest S3 authority, or an empty
// string if there is no custom endpoint. PgBackRestConfig passes the configured
// endpoint through verbatim for callers that do not need a bare authority.
func (c *Config) CustomS3EndpointHost() (string, error) {
	endpoint := c.GetS3Config().GetEndpoint()
	if endpoint == "" {
		return "", nil
	}
	return s3endpoint.Host(endpoint)
}

// PgBackRestConfig returns the storage configuration for one repository,
// keyed with the given pgbackrest repo index. Generation determines the
// storage path: generation 1 is the shard's repository path (the backup
// location's base path for the catalog shard; see ForShard), and every later
// generation gets a distinct gen-<N> component under it — repositories must
// never share a path (their archive/backup trees would collide).
//
// Generation 1 deliberately gets no path component of its own: clusters that
// predate repo generations have their repo pinned at the base path (a
// pgbackrest repo cannot move), and a bootstrapping pooler must derive the
// initial repo's path without knowing which era the cluster was created in.
func (c *Config) PgBackRestConfig(index int, generation int64, stanzaName string) (map[string]string, error) {
	prefix := fmt.Sprintf("repo%d-", index)
	switch loc := c.proto.Location.(type) {
	case *clustermetadatapb.BackupLocation_Filesystem:
		path := loc.Filesystem.Path
		if components := c.shardPathComponents(); components != nil {
			var err error
			path, err = safepath.Join(path, components...)
			if err != nil {
				return nil, err
			}
		}
		if generation != InitialRepoGeneration {
			var err error
			path, err = safepath.Join(path, fmt.Sprintf("gen-%d", generation))
			if err != nil {
				return nil, err
			}
		}
		return map[string]string{
			prefix + "type": "posix",
			prefix + "path": path,
		}, nil

	case *clustermetadatapb.BackupLocation_S3:
		config := map[string]string{
			prefix + "type":      "s3",
			prefix + "s3-bucket": loc.S3.Bucket,
			prefix + "s3-region": loc.S3.Region,

			// S3-specific performance and efficiency settings
			prefix + "block":                     "y",
			prefix + "bundle":                    "y",
			prefix + "storage-upload-chunk-size": S3UploadChunkSize,
			prefix + "symlink":                   "n",
		}

		// Set credential type based on configuration
		if loc.S3.UseEnvCredentials {
			// When using env credentials, they should be in a separate file
			// Do not include them in the main config
			config[prefix+"s3-key-type"] = "shared"
		} else {
			// Use web-id for IRSA, since pgBackRest's "auto" only checks EC2 metadata.
			if os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE") != "" && os.Getenv("AWS_ROLE_ARN") != "" {
				config[prefix+"s3-key-type"] = "web-id"
				// pgBackRest's default STS host, sts.amazonaws.com, has no IPv6
				// address, so an IPv6-only pod could never get credentials. The
				// regional dual-stack endpoint answers over either family.
				config[prefix+"s3-sts-host"] = "sts." + loc.S3.Region + ".api.aws"
			} else {
				// Fall back to auto for EC2 instance metadata
				config[prefix+"s3-key-type"] = "auto"
			}
		}

		if loc.S3.Endpoint == "" {
			// Dual-stack, because the plain s3.<region> endpoint has no IPv6
			// address and pods on IPv6-only networks need to reach the bucket.
			config[prefix+"s3-endpoint"] = "s3.dualstack." + loc.S3.Region + ".amazonaws.com"
			// Use virtual-hosted style (AWS default)
			config[prefix+"s3-uri-style"] = "host"
			// TLS verification defaults to 'y', no need to set explicitly
		} else {
			// Custom endpoint (s3mock, etc.)
			config[prefix+"s3-endpoint"] = loc.S3.Endpoint
			config[prefix+"s3-verify-tls"] = "n"
			config[prefix+"s3-uri-style"] = "path"
		}

		// Repo path includes prefix if set
		path := "/" + stanzaName
		for _, component := range slices.Backward(c.shardPathComponents()) {
			path = "/" + safepath.EncodePathComponent(component) + path
		}
		if loc.S3.KeyPrefix != "" {
			path = "/" + strings.TrimSuffix(loc.S3.KeyPrefix, "/") + path
		}
		if generation != InitialRepoGeneration {
			path += fmt.Sprintf("/gen-%d", generation)
		}
		config[prefix+"path"] = path

		return config, nil

	default:
		return nil, errors.New("unknown backup location type")
	}
}

// repoRetentionConfig returns the default pgBackRest retention settings keyed
// for the given repository index. These are placed in the [global] section of
// pgbackrest.conf and apply to all backend types (filesystem and S3).
func repoRetentionConfig(repoIndex int) map[string]string {
	prefix := fmt.Sprintf("repo%d-", repoIndex)
	return map[string]string{
		prefix + "retention-diff":      RetentionDifferential,
		prefix + "retention-full":      RetentionFull,
		prefix + "retention-full-type": RetentionFullType,
		prefix + "retention-history":   RetentionHistory,
	}
}

// validate checks that the backup location is properly configured
func validate(loc *clustermetadatapb.BackupLocation) error {
	if loc.Location == nil {
		return errors.New("no backup location configured")
	}

	switch v := loc.Location.(type) {
	case *clustermetadatapb.BackupLocation_Filesystem:
		if v.Filesystem == nil {
			return errors.New("filesystem backup config is nil")
		}
		if v.Filesystem.Path == "" {
			return errors.New("filesystem path is required")
		}
	case *clustermetadatapb.BackupLocation_S3:
		if v.S3 == nil {
			return errors.New("s3 backup config is nil")
		}
		if v.S3.Bucket == "" {
			return errors.New("s3 bucket is required")
		}
		if v.S3.Region == "" {
			return errors.New("s3 region is required")
		}
	default:
		return errors.New("unknown backup location type")
	}

	return nil
}
