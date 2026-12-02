// Copyright 2025 Supabase, Inc.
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

// Package rpcclient provides a unified client interface for communicating with multipooler nodes.
//
// This package provides a single MultipoolerClient interface that encompasses both
// consensus and manager RPC services, with support for cached connections with LRU eviction
// to optimize for the continuous monitoring use case in multiorch.
//
// # Architecture
//
// This implementation provides:
//  1. Unified Interface: Single MultipoolerClient interface with both consensus and manager methods
//  2. Connection Cache: Bounded cache with LRU eviction (default capacity: 100 connections)
//  3. Automatic Connection Management: Connections are reused when available, created on demand
//  4. Capacity-Based Eviction: When cache is full, least-recently-used unreferenced connections are evicted
//  5. Explicit Connection Removal: CloseTablet() method to immediately remove a connection from cache
//
// # Design Rationale
//
// The coordinator always needs both consensus and manager RPCs for the same pooler.
// Maintaining separate connection pools would be wasteful. A unified interface is simpler
// and more efficient, with both services sharing the same gRPC connection.
//
// Multiorch continuously monitors a relatively stable set of poolers. Health checks run
// every few seconds on the same poolers. Creating/destroying connections for each RPC is
// expensive. Connection caching minimizes overhead while preventing unbounded resource usage.
//
// # Usage
//
// Basic usage:
//
//	// Create client (typically done once at startup)
//	client := rpcclient.NewMultipoolerClient()
//	defer client.Close()
//
//	// Call consensus methods
//	resp, err := client.Recruit(ctx, tablet, &consensusdatapb.RecruitRequest{
//	    TermRevocation: &clustermetadatapb.TermRevocation{RevokedBelowTerm: 5},
//	})
//
//	// Call manager methods
//	status, err := client.Status(ctx, tablet, &multipoolermanagerdatapb.StatusRequest{})
//
// Connection management:
//
//	// Explicitly remove a pooler connection from cache
//	client.CloseTablet(tablet)
//
//	// Connection will be automatically recreated on next RPC to this tablet
//
// Connection lifecycle and caching:
//
//	// First call to a tablet - creates new connection and adds to cache
//	resp1, err := client.Status(ctx, tablet1, req)
//
//	// Second call to same tablet - reuses cached connection
//	resp2, err := client.Status(ctx, tablet1, req)
//
//	// When cache is full, least-recently-used unreferenced connections are evicted
//	// to make room for new connections
//
// # Implementation Details
//
// The client uses a connection cache (connCache) that maintains:
//   - A map of address -> *cachedConn for O(1) lookups
//   - An eviction queue sorted by reference count and last access time
//   - A semaphore to limit concurrent connection attempts to the cache capacity
//
// Each cached connection holds clients for both consensus and manager services,
// created from the same grpc.ClientConn.
//
// All cache operations are protected by a mutex, making the client safe for
// concurrent use by multiple goroutines.
//
// Connection lifecycle:
//  1. Cache Lookup: Check if connection exists in cache and is available
//  2. Fast Dial: If cache miss and capacity available, dial new connection immediately
//  3. Eviction: If at capacity, wait for evictable (unreferenced) connection, evict it, then dial
//  4. Reuse: Increment reference count while RPC is in flight
//  5. Release: Decrement reference count after RPC completes (via closer function)
//  6. Explicit Removal: CloseTablet() immediately closes and removes a connection
//  7. Shutdown: Close() closes all connections and clears the cache
//
// The three-path dial strategy (cache_fast, sema_fast, sema_poll) is borrowed from
// Vitess's cachedConnDialer and optimizes for high-throughput scenarios while
// preventing unbounded connection growth.
package rpcclient

import (
	"context"

	"google.golang.org/grpc"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	consensusdatapb "github.com/multigres/multigres/go/pb/consensusdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
)

// ManagerHealthStream is the bidirectional health channel to a multipooler.
//
// The stream is established by calling ManagerHealthStream on the
// MultipoolerClient. The caller must send an init message before reading.
//
// Recv delivers full health snapshots whenever the pooler's health state
// changes and as periodic heartbeats. Send is used to send poll requests
// that trigger an immediate snapshot.
//
// The stream remains open until the context passed to ManagerHealthStream is
// cancelled or the pooler closes it.
type ManagerHealthStream interface {
	Recv() (*multipoolermanagerdatapb.ManagerHealthStreamResponse, error)
	Send(*multipoolermanagerdatapb.ManagerHealthStreamClientMessage) error
}

// MultipoolerClient defines the unified interface for communicating with a multipooler node.
// It provides methods for both consensus and manager services, maintaining a cache of
// connections with LRU eviction for optimal performance in monitoring scenarios.
//
// Implementations should:
//   - Cache connections up to a configurable capacity (default: 100)
//   - Evict least-recently-used unreferenced connections when cache is full
//   - Reuse existing connections when available
//   - Be thread-safe for concurrent use
//
// All methods take a *clustermetadatapb.Multipooler parameter to identify the target pooler.
type MultipoolerClient interface {
	//
	// Consensus Service Methods (consensuspb.MultipoolerConsensusClient)
	//

	// Recruit asks a pooler to stop replication participation and record a TermRevocation.
	// Returns the pooler's stable ConsensusStatus (including WAL position) after stopping.
	Recruit(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *consensusdatapb.RecruitRequest) (*consensusdatapb.RecruitResponse, error)

	// Promote sends a role assignment to a recruited pooler: promote to primary (if designated
	// leader) or point replication at the new primary (if replica).
	Promote(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *consensusdatapb.PromoteRequest) (*consensusdatapb.PromoteResponse, error)

	// UpdateConsensusRule updates the synchronous standby list (quorum membership).
	UpdateConsensusRule(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.UpdateConsensusRuleRequest) (*multipoolermanagerdatapb.UpdateConsensusRuleResponse, error)

	// SetPrimary tells a pooler about the current primary and the position the
	// caller knows the cluster is at. The pooler applies the change (update
	// primary_conninfo if standby, demote if stale primary) only when the
	// supplied position is strictly higher than its own. Otherwise it returns
	// success without changes.
	SetPrimary(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *consensusdatapb.SetPrimaryRequest) (*consensusdatapb.SetPrimaryResponse, error)

	//
	// Manager Service Methods - Status and Monitoring
	//

	// Status gets unified status that works for both PRIMARY and REPLICA poolers.
	Status(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.StatusRequest) (*multipoolermanagerdatapb.StatusResponse, error)

	//
	// Manager Service Methods - Replication
	//

	// WaitForLSN waits for the multipooler to replay WAL up to the target LSN.
	WaitForLSN(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.WaitForLSNRequest) (*multipoolermanagerdatapb.WaitForLSNResponse, error)

	// StartReplication starts WAL replay on standby.
	StartReplication(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.StartReplicationRequest) (*multipoolermanagerdatapb.StartReplicationResponse, error)

	// StopReplication stops replication based on the specified mode.
	StopReplication(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.StopReplicationRequest) (*multipoolermanagerdatapb.StopReplicationResponse, error)

	//
	// Manager Service Methods - Backup and Restore
	//

	// Backup performs a backup.
	Backup(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.BackupRequest) (*multipoolermanagerdatapb.BackupResponse, error)

	// GetBackups retrieves backup information.
	GetBackups(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.GetBackupsRequest) (*multipoolermanagerdatapb.GetBackupsResponse, error)

	// GetBackupByJobId queries a multipooler for a backup by its job_id annotation.
	GetBackupByJobId(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.GetBackupByJobIdRequest) (*multipoolermanagerdatapb.GetBackupByJobIdResponse, error)

	// ExpireBackups removes old backups according to retention policy.
	ExpireBackups(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.ExpireBackupsRequest) (*multipoolermanagerdatapb.ExpireBackupsResponse, error)

	// VerifyBackups runs pgbackrest verify against the full stanza.
	VerifyBackups(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.VerifyBackupsRequest) (*multipoolermanagerdatapb.VerifyBackupsResponse, error)

	//
	// Manager Service Methods - PostgreSQL Restart Control
	//

	// ResignLeadership gracefully resigns the pooler from leadership for a planned failover.
	ResignLeadership(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.ResignLeadershipRequest) (*multipoolermanagerdatapb.ResignLeadershipResponse, error)

	// ReconcileFollowers declares to the primary pooler the full set of
	// cohort-eligible follower members it should hold per-follower physical
	// replication slots for; the primary creates missing slots and drops managed
	// slots for members no longer in the set. Used by the orchestrator's
	// discovery-driven reconcile so a late-joining standby's slot exists before it
	// streams.
	ReconcileFollowers(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.ReconcileFollowersRequest) (*multipoolermanagerdatapb.ReconcileFollowersResponse, error)

	// SetPostgresRestartsEnabled enables or disables automatic PostgreSQL restarts on a pooler.
	SetPostgresRestartsEnabled(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.SetPostgresRestartsEnabledRequest) (*multipoolermanagerdatapb.SetPostgresRestartsEnabledResponse, error)

	//
	// Manager Service Methods - Routing Rules
	//

	// GetRoutingSnapshot reads the sharding catalog snapshot, routing rules
	// included, from the catalog primary pooler.
	GetRoutingSnapshot(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.GetRoutingSnapshotRequest) (*multipoolermanagerdatapb.GetRoutingSnapshotResponse, error)

	// SetRoutingRules replaces every routing rule of an operation on the
	// catalog primary pooler.
	SetRoutingRules(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.SetRoutingRulesRequest) (*multipoolermanagerdatapb.SetRoutingRulesResponse, error)

	// DeleteRoutingRules deletes every routing rule of an operation on the
	// catalog primary pooler.
	DeleteRoutingRules(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.DeleteRoutingRulesRequest) (*multipoolermanagerdatapb.DeleteRoutingRulesResponse, error)

	// FenceScopes raises an operation's admission fences on a list of scopes
	// on the catalog primary pooler.
	FenceScopes(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.FenceScopesRequest) (*multipoolermanagerdatapb.FenceScopesResponse, error)

	// UnfenceScopes lifts an operation's admission fences on a list of scopes
	// on the catalog primary pooler.
	UnfenceScopes(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.UnfenceScopesRequest) (*multipoolermanagerdatapb.UnfenceScopesResponse, error)

	// RefreshFences makes a pooler read the admission fences from its
	// database's catalog primary and apply the ones on its scope, draining it
	// when it has just become fenced. Served by every pooler.
	RefreshFences(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.RefreshFencesRequest) (*multipoolermanagerdatapb.RefreshFencesResponse, error)
	// EnsureImportTarget creates an import's operation on the catalog primary
	// pooler, if absent, for a foreign tablegroup, already served from its
	// external database.
	EnsureImportTarget(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.EnsureImportTargetRequest) (*multipoolermanagerdatapb.EnsureImportTargetResponse, error)

	// AckFences records on the catalog primary pooler that the sender's shard
	// is drained for each fence.
	AckFences(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.AckFencesRequest) (*multipoolermanagerdatapb.AckFencesResponse, error)

	//
	// Manager Service Methods - Tablegroup operations (catalog primary only)
	//

	// ListTableGroups returns the tablegroups a provisioner should have provisioned.
	ListTableGroups(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.ListTableGroupsRequest) (*multipoolermanagerdatapb.ListTableGroupsResponse, error)

	//
	// Manager Service Methods - PostgreSQL Configuration Reload
	//

	// ReloadConfig triggers a PostgreSQL configuration reload on a pooler and
	// confirms it took effect, returning the advanced pg_conf_load_time().
	ReloadConfig(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.ReloadConfigRequest) (*multipoolermanagerdatapb.ReloadConfigResponse, error)

	//
	// Manager Service Methods - Health Streaming
	//

	// ManagerHealthStream opens a bidirectional health stream to a pooler.
	//
	// The caller must send an init message via stream.Send before reading.
	// After that, the stream delivers full health snapshots on every state
	// change, in response to poll requests, and as periodic heartbeats.
	// Poll requests are sent via stream.Send with a poll message.
	//
	// The stream stays open until the context is cancelled or the pooler
	// closes it. Recv blocks until a message arrives or an error occurs.
	ManagerHealthStream(ctx context.Context, pooler *clustermetadatapb.Multipooler) (ManagerHealthStream, error)

	//
	// Connection Management Methods
	//

	// Close closes all cached connections and frees resources.
	// After calling Close, this client should not be used anymore.
	Close()

	// CloseTablet closes and removes the cached connection to a specific tablet.
	// This should be called when a pooler is removed from monitoring or becomes unreachable.
	// Subsequent calls to the same tablet will create a new connection.
	CloseTablet(pooler *clustermetadatapb.Multipooler)
}

// NewMultipoolerClient creates a new MultipoolerClient with connection caching.
// The capacity parameter determines the maximum number of simultaneous connections
// to distinct multipoolers. Connections are cached with LRU eviction.
// The transportCreds dial option configures TLS or insecure transport.
//
// For multiorch deployments monitoring many poolers, a capacity of 1000 is recommended.
// For smaller deployments or testing, 100 may be sufficient.
func NewMultipoolerClient(capacity int, transportCreds grpc.DialOption, opts ...Option) MultipoolerClient {
	return NewClient(capacity, transportCreds, opts...)
}
