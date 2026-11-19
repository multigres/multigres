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

package topoclient

import (
	"context"
	"encoding/json"
	"errors"
	"path"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/types"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

func bootstrapMarkerPath(shardRef *clustermetadatapb.ShardRef) string {
	return path.Join(DatabasesPath, shardRef.Database, shardRef.TableGroup, shardRef.Shard, BootstrapMarkerFile)
}

// MarkBootstrapInProgress records in the global topology that holder is running
// the shard's first-backup bootstrap. The marker stays until ClearBootstrapMarker.
func (ts *store) MarkBootstrapInProgress(ctx context.Context, shardRef *clustermetadatapb.ShardRef, holder string) error {
	if _, err := ts.globalTopo.Update(ctx, bootstrapMarkerPath(shardRef), []byte(holder), nil); err != nil {
		return mterrors.Wrapf(err, "failed to write bootstrap marker for %s", types.FormatShardRef(shardRef))
	}
	return nil
}

// BootstrapInProgress reports whether a bootstrap marker exists for the shard.
func (ts *store) BootstrapInProgress(ctx context.Context, shardRef *clustermetadatapb.ShardRef) (bool, error) {
	_, _, err := ts.globalTopo.Get(ctx, bootstrapMarkerPath(shardRef))
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, &TopoError{Code: NoNode}):
		return false, nil
	default:
		return false, mterrors.Wrapf(err, "failed to read bootstrap marker for %s", types.FormatShardRef(shardRef))
	}
}

// BootstrapAttempt identifies the producer independently of its retained PGDATA.
// Legacy markers have no job evidence and can guard a retry, but cannot be
// cleared as a completed attempt.
type BootstrapAttempt struct {
	Holder   string `json:"holder"`
	JobID    string `json:"job_id,omitempty"`
	SystemID uint64 `json:"system_id,omitempty"`
}

func (ts *store) ReadBootstrapAttempt(ctx context.Context, shardRef *clustermetadatapb.ShardRef) (BootstrapAttempt, Version, error) {
	raw, ver, err := ts.globalTopo.Get(ctx, bootstrapMarkerPath(shardRef))
	if errors.Is(err, &TopoError{Code: NoNode}) {
		return BootstrapAttempt{}, nil, nil
	}
	if err != nil {
		return BootstrapAttempt{}, nil, err
	}
	var attempt BootstrapAttempt
	if err := json.Unmarshal(raw, &attempt); err != nil {
		attempt = BootstrapAttempt{Holder: string(raw)}
	}
	return attempt, ver, nil
}

// WriteBootstrapAttempt creates a marker when prior is nil, otherwise replaces
// only the observed version. A new holder cannot be overwritten by an old one.
func (ts *store) WriteBootstrapAttempt(ctx context.Context, shardRef *clustermetadatapb.ShardRef, attempt BootstrapAttempt, prior Version) (Version, error) {
	raw, err := json.Marshal(attempt)
	if err != nil {
		return nil, err
	}
	key := bootstrapMarkerPath(shardRef)
	if prior == nil {
		return ts.globalTopo.Create(ctx, key, raw)
	}
	return ts.globalTopo.Update(ctx, key, raw, prior)
}

// ClearBootstrapMarker removes only the version that was verified or rolled
// back. A superseding attempt is never removed.
func (ts *store) ClearBootstrapMarker(ctx context.Context, shardRef *clustermetadatapb.ShardRef, version Version) error {
	if version == nil {
		return errors.New("bootstrap marker revision is required")
	}
	err := ts.globalTopo.Delete(ctx, bootstrapMarkerPath(shardRef), version)
	if err != nil && !errors.Is(err, &TopoError{Code: NoNode}) {
		return mterrors.Wrapf(err, "failed to clear bootstrap marker for %s", types.FormatShardRef(shardRef))
	}
	return nil
}
