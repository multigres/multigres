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

package manager

import (
	"context"

	"github.com/google/uuid"

	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/mterrors"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// The routing catalog is the part of the sharding catalog that fence writes
// validate against (admission_fences.go), read on the catalog shard's primary.
// Every fence write is a writeCatalog writer (routing_snapshot.go), so it
// loads the routing catalog with the catalog_state row already locked: the
// validation sees a catalog no other writer is changing.

// The multigres.operation states of an operation that has finished, whatever
// its kind. A cancelled operation ends failed.
const (
	opStateDone   = "done"
	opStateFailed = "failed"
)

// terminalOperationStates are the states of an operation that has finished:
// it may no longer raise fences.
var terminalOperationStates = []string{opStateDone, opStateFailed}

const (
	selectTablegroupsSQL = `SELECT tablegroup_id, name, state FROM multigres.tablegroup`

	// A shard's key range is read from its name, which the catalog keeps
	// equal to keyrange.ShardName of range_start and range_end.
	selectShardsSQL = `SELECT shard_id, tablegroup_id, shard_name, state FROM multigres.shard`

	// FOR SHARE keeps the operation's state from changing until the fence
	// write commits.
	selectOperationSQL = `SELECT state FROM multigres.operation WHERE operation_id = $1::uuid FOR SHARE`
)

// catalogTablegroup is a multigres.tablegroup row.
type catalogTablegroup struct {
	id    int64
	name  string
	state string
}

// catalogShard is a multigres.shard row.
type catalogShard struct {
	id           int64
	tablegroupID int64
	name         string
	state        string
	keyRange     *clustermetadatapb.KeyRange
}

// routingOperation is the multigres.operation row of the operation a change
// belongs to.
type routingOperation struct {
	state string
}

// routingCatalog is the part of the catalog that fence validation reads, as
// loaded inside the writing transaction (see loadRoutingCatalog).
type routingCatalog struct {
	routingVersion int64

	tablegroups map[int64]*catalogTablegroup
	shards      map[int64]*catalogShard

	// operation is the changed operation's row, or nil if it does not exist.
	operation *routingOperation

	// fences is every admission fence, in fence_id order.
	fences []catalogFence
}

// checkOperationID checks that id is a uuid. It must hold before id is cast
// with ::uuid in SQL.
func checkOperationID(id string) error {
	if _, err := uuid.Parse(id); err != nil {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid operation id %q: %v", id, err)
	}
	return nil
}

// canonicalOperationID returns id in the form the catalog reads operation ids
// back in (operation_id::text: lowercase and hyphenated), so ids from a
// request compare equal to the ones stored. uuid.Parse also accepts upper
// case, no hyphens, braces and a urn:uuid: prefix. An id that is not a uuid is
// returned unchanged, for checkOperationID to refuse.
func canonicalOperationID(id string) string {
	u, err := uuid.Parse(id)
	if err != nil {
		return id
	}
	return u.String()
}

// loadRoutingCatalog reads what fence validation needs, in a transaction that
// holds the catalog_state lock at current.
func loadRoutingCatalog(ctx context.Context, tx executor.InternalTx, current catalogVersions, operationID string) (*routingCatalog, error) {
	cat := &routingCatalog{
		routingVersion: current.routingVersion,
		tablegroups:    map[int64]*catalogTablegroup{},
		shards:         map[int64]*catalogShard{},
	}

	result, err := tx.Query(ctx, selectTablegroupsSQL)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read tablegroups")
	}
	for _, row := range result.Rows {
		tg := &catalogTablegroup{}
		if err := executor.ScanRow(row, &tg.id, &tg.name, &tg.state); err != nil {
			return nil, mterrors.Wrap(err, "failed to read tablegroup")
		}
		cat.tablegroups[tg.id] = tg
	}

	result, err = tx.Query(ctx, selectShardsSQL)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read shards")
	}
	for _, row := range result.Rows {
		s := &catalogShard{}
		if err := executor.ScanRow(row, &s.id, &s.tablegroupID, &s.name, &s.state); err != nil {
			return nil, mterrors.Wrap(err, "failed to read shard")
		}
		if s.keyRange, err = keyrange.ParseShardName(s.name); err != nil {
			return nil, mterrors.Wrapf(err, "shard %d has an invalid name", s.id)
		}
		cat.shards[s.id] = s
	}

	if cat.fences, err = readFences(ctx, tx); err != nil {
		return nil, err
	}

	// An operation id that is not a uuid fails validation before the
	// operation is looked at; don't let the ::uuid cast fail first.
	if checkOperationID(operationID) == nil {
		result, err = tx.QueryArgs(ctx, selectOperationSQL, operationID)
		if err != nil {
			return nil, mterrors.Wrap(err, "failed to read operation")
		}
		if len(result.Rows) > 0 {
			op := &routingOperation{}
			if err := executor.ScanRow(result.Rows[0], &op.state); err != nil {
				return nil, mterrors.Wrap(err, "failed to read operation")
			}
			cat.operation = op
		}
	}
	return cat, nil
}

func (cat *routingCatalog) tablegroupByName(name string) *catalogTablegroup {
	for _, tg := range cat.tablegroups {
		if tg.name == name {
			return tg
		}
	}
	return nil
}

func (cat *routingCatalog) shardByName(tablegroupID int64, name string) *catalogShard {
	for _, s := range cat.shards {
		if s.tablegroupID == tablegroupID && s.name == name {
			return s
		}
	}
	return nil
}

// nullableID maps a zero id to NULL.
func nullableID(id int64) *int64 {
	if id == 0 {
		return nil
	}
	return &id
}

// derefID maps NULL to a zero id.
func derefID(id *int64) int64 {
	if id == nil {
		return 0
	}
	return *id
}
