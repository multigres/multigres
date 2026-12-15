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
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/services/multipooler/internal/poolerserver"
)

// checkRoutingRuleCaller checks that a rule or fence RPC for database reached the
// catalog primary: the database is this pooler's, and this pooler is the
// elected primary of the catalog shard, by the same checkCatalogShard and
// checkCatalogPrimary every catalog writer uses.
func (pm *MultipoolerManager) checkRoutingRuleCaller(ctx context.Context, database string) error {
	if database == "" {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "database is required")
	}
	if own := pm.record.ShardRef().GetDatabase(); database != own {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"database %q does not match this pooler's database %q", database, own)
	}
	// UNAVAILABLE, not the FAILED_PRECONDITION the checks return: not being
	// the catalog primary (a pooler of another tablegroup, a standby, a
	// demoted primary, one still being promoted) says nothing about the
	// catalog's state, so the caller rediscovers the catalog primary and
	// retries.
	if err := pm.checkCatalogShard(); err != nil {
		return mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}
	if err := pm.checkCatalogPrimary(ctx); err != nil {
		return mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}
	return nil
}

// SetRoutingRules replaces every routing rule of an operation.
func (pm *MultipoolerManager) SetRoutingRules(ctx context.Context, req *multipoolermanagerdatapb.SetRoutingRulesRequest) (*multipoolermanagerdatapb.SetRoutingRulesResponse, error) {
	if err := pm.checkRoutingRuleCaller(ctx, req.GetDatabase()); err != nil {
		return nil, err
	}
	change := routingRuleChange{operationID: req.GetOperationId(), expectedRoutingVersion: req.GetExpectedRoutingVersion()}
	for _, r := range req.GetRules() {
		change.rules = append(change.rules, shardRuleSpec{
			fromTablegroup: r.GetFromTablegroup(),
			toTablegroup:   r.GetToTablegroup(),
			toShard:        r.GetToShard(),
		})
	}
	if len(change.rules) == 0 {
		return nil, mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "no routing rules; use DeleteRoutingRules to delete an operation's rules")
	}
	versions, err := pm.writeRoutingRules(ctx, change)
	if err != nil {
		return nil, err
	}
	return &multipoolermanagerdatapb.SetRoutingRulesResponse{RoutingVersion: versions.routingVersion}, nil
}

// DeleteRoutingRules deletes every routing rule of an operation.
func (pm *MultipoolerManager) DeleteRoutingRules(ctx context.Context, req *multipoolermanagerdatapb.DeleteRoutingRulesRequest) (*multipoolermanagerdatapb.DeleteRoutingRulesResponse, error) {
	if err := pm.checkRoutingRuleCaller(ctx, req.GetDatabase()); err != nil {
		return nil, err
	}
	versions, err := pm.writeRoutingRules(ctx, routingRuleChange{
		operationID:            req.GetOperationId(),
		expectedRoutingVersion: req.GetExpectedRoutingVersion(),
	})
	if err != nil {
		return nil, err
	}
	return &multipoolermanagerdatapb.DeleteRoutingRulesResponse{RoutingVersion: versions.routingVersion}, nil
}

// FenceScopes raises an operation's admission fences on a list of scopes and
// returns once every shard in them has acknowledged them (fence_coordinator.go).
// See the RPC's proto comment for the contract.
func (pm *MultipoolerManager) FenceScopes(ctx context.Context, req *multipoolermanagerdatapb.FenceScopesRequest) (*multipoolermanagerdatapb.FenceScopesResponse, error) {
	if err := pm.checkRoutingRuleCaller(ctx, req.GetDatabase()); err != nil {
		return nil, err
	}
	drainTimeout, err := checkFenceDrainTimeout(req.GetDrainTimeout())
	if err != nil {
		return nil, err
	}
	change := fenceChangeOf(req.GetOperationId(), req.GetScopes(), req.GetExpectedRoutingVersion(), false)
	versions, err := pm.fenceScopes(ctx, catalogFenceStore{pm: pm}, change, pm.qsc.FenceDrainTimeout(drainTimeout))
	if err != nil {
		return nil, err
	}
	pm.logger.InfoContext(ctx, "admission fences FENCED",
		"operation_id", change.operationID, "scopes", len(change.scopes), "routing_version", versions.routingVersion)
	return &multipoolermanagerdatapb.FenceScopesResponse{RoutingVersion: versions.routingVersion}, nil
}

// checkFenceDrainTimeout validates a requested drain timeout, as
// RefreshCatalog does: unset or between 0 and poolerserver.MaxFenceDrainTimeout.
// It returns the requested duration, 0 when unset.
func checkFenceDrainTimeout(d *durationpb.Duration) (time.Duration, error) {
	if d == nil {
		return 0, nil
	}
	if err := d.CheckValid(); err != nil || d.AsDuration() < 0 || d.AsDuration() > poolerserver.MaxFenceDrainTimeout {
		return 0, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid drain_timeout %v: it must be between 0 and %v", d, poolerserver.MaxFenceDrainTimeout)
	}
	return d.AsDuration(), nil
}

// UnfenceScopes lifts an operation's admission fences on a list of scopes,
// then refreshes the poolers of the lifted scopes, best effort.
func (pm *MultipoolerManager) UnfenceScopes(ctx context.Context, req *multipoolermanagerdatapb.UnfenceScopesRequest) (*multipoolermanagerdatapb.UnfenceScopesResponse, error) {
	if err := pm.checkRoutingRuleCaller(ctx, req.GetDatabase()); err != nil {
		return nil, err
	}
	change := fenceChangeOf(req.GetOperationId(), req.GetScopes(), req.GetExpectedRoutingVersion(), true)
	result, err := pm.changeFences(ctx, change)
	if err != nil {
		return nil, err
	}
	pm.logger.InfoContext(ctx, "admission fences lifted",
		"operation_id", change.operationID, "scopes", len(change.scopes), "shards", len(result.liftedShards),
		"routing_version", result.versions.routingVersion)
	pm.nudgeUnfencedShards(ctx, result.liftedShards, result.versions.routingVersion)
	return &multipoolermanagerdatapb.UnfenceScopesResponse{RoutingVersion: result.versions.routingVersion}, nil
}

func fenceChangeOf(operationID string, scopes []*multipoolermanagerdatapb.FenceScopeSpec, expectedRoutingVersion int64, lift bool) fenceChange {
	change := fenceChange{operationID: operationID, lift: lift, expectedRoutingVersion: expectedRoutingVersion}
	for _, s := range scopes {
		change.scopes = append(change.scopes, fenceScopeSpec{tablegroup: s.GetTablegroup(), shard: s.GetShard()})
	}
	return change
}

// writeRoutingRules writes change through changeRoutingRules and logs the
// routing version it leaves.
func (pm *MultipoolerManager) writeRoutingRules(ctx context.Context, change routingRuleChange) (catalogVersions, error) {
	versions, err := pm.changeRoutingRules(ctx, change)
	if err != nil {
		return catalogVersions{}, err
	}
	pm.logger.InfoContext(ctx, "routing rules changed",
		"operation_id", change.operationID, "rules", len(change.rules), "routing_version", versions.routingVersion)
	return versions, nil
}
