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

package rpcclient

import (
	"context"
	"sync"

	"google.golang.org/grpc"

	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	consensusdatapb "github.com/multigres/multigres/go/pb/consensusdata"
	multipoolermanagerdatapb "github.com/multigres/multigres/go/pb/multipoolermanagerdata"
	"github.com/multigres/multigres/go/tools/netutil"
)

// Client implements MultipoolerClient using gRPC with cached persistent connections.
// It maintains one persistent connection per pooler address, up to a maximum capacity.
// When capacity is reached, it uses LRU eviction to close least recently used connections.
//
// This follows Vitess's cached connection pattern where:
//   - Each multipooler gets its own persistent gRPC connection
//   - Connections are reused across multiple RPC calls
//   - A capacity limit prevents unbounded connection growth
//   - LRU eviction removes idle connections when capacity is reached
//   - Reference counting prevents eviction of in-use connections
type Client struct {
	cache *connCache
}

// NewClient creates a new gRPC-based MultipoolerClient with specified capacity.
// The capacity parameter determines the maximum number of simultaneous connections
// to distinct multipoolers. When the cache is full, least-recently-used unreferenced
// connections are evicted to make room for new connections.
// The transportCreds dial option configures TLS or insecure transport.
func NewClient(capacity int, transportCreds grpc.DialOption, opts ...Option) *Client {
	return &Client{
		cache: newConnCacheWithCapacity(capacity, transportCreds, opts...),
	}
}

// dialPersistent gets or creates a cached connection to the pooler.
// It returns the connection and a closer function that must be called
// when the RPC is complete to decrement the reference count.
// The closer should be called even if the RPC fails.
func (c *Client) dialPersistent(ctx context.Context, pooler *clustermetadatapb.Multipooler) (*cachedConn, closeFunc, error) {
	addr := getPoolerAddr(pooler)
	return c.cache.getOrDial(ctx, addr, pooler.Id)
}

// getPoolerAddr returns the gRPC address for a pooler.
func getPoolerAddr(pooler *clustermetadatapb.Multipooler) string {
	return netutil.JoinHostPort(pooler.Hostname, pooler.PortMap["grpc"])
}

//
// Consensus Service Methods
//

// Recruit asks a pooler to stop replication participation and record a TermRevocation.
func (c *Client) Recruit(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *consensusdatapb.RecruitRequest) (*consensusdatapb.RecruitResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.consensusClient.Recruit(ctx, request)
}

// Promote sends a role assignment to a recruited pooler.
func (c *Client) Promote(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *consensusdatapb.PromoteRequest) (*consensusdatapb.PromoteResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.consensusClient.Promote(ctx, request)
}

// UpdateConsensusRule updates the synchronous standby list (quorum membership).
func (c *Client) UpdateConsensusRule(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.UpdateConsensusRuleRequest) (*multipoolermanagerdatapb.UpdateConsensusRuleResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.consensusClient.UpdateConsensusRule(ctx, request)
}

// SetPrimary tells a pooler about the current primary, gated on position comparison.
func (c *Client) SetPrimary(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *consensusdatapb.SetPrimaryRequest) (*consensusdatapb.SetPrimaryResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.consensusClient.SetPrimary(ctx, request)
}

//
// Manager Service Methods - Status and Monitoring
//

// Status gets unified status that works for both PRIMARY and REPLICA poolers.
func (c *Client) Status(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.StatusRequest) (*multipoolermanagerdatapb.StatusResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.Status(ctx, request)
}

//
// Manager Service Methods - Replication
//

// WaitForLSN waits for the multipooler to replay WAL up to the target LSN.
func (c *Client) WaitForLSN(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.WaitForLSNRequest) (*multipoolermanagerdatapb.WaitForLSNResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.WaitForLSN(ctx, request)
}

// StartReplication starts WAL replay on standby.
func (c *Client) StartReplication(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.StartReplicationRequest) (*multipoolermanagerdatapb.StartReplicationResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.StartReplication(ctx, request)
}

// StopReplication stops replication based on the specified mode.
func (c *Client) StopReplication(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.StopReplicationRequest) (*multipoolermanagerdatapb.StopReplicationResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.StopReplication(ctx, request)
}

//
// Manager Service Methods - Backup and Restore
//

// Backup performs a backup.
func (c *Client) Backup(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.BackupRequest) (*multipoolermanagerdatapb.BackupResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.Backup(ctx, request)
}

// GetBackups retrieves backup information.
func (c *Client) GetBackups(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.GetBackupsRequest) (*multipoolermanagerdatapb.GetBackupsResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.GetBackups(ctx, request)
}

// GetBackupByJobId queries a multipooler for a backup by its job_id annotation.
func (c *Client) GetBackupByJobId(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.GetBackupByJobIdRequest) (*multipoolermanagerdatapb.GetBackupByJobIdResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.GetBackupByJobId(ctx, request)
}

// ExpireBackups removes old backups according to retention policy.
func (c *Client) ExpireBackups(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.ExpireBackupsRequest) (*multipoolermanagerdatapb.ExpireBackupsResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.ExpireBackups(ctx, request)
}

// VerifyBackups runs pgbackrest verify against the full stanza.
func (c *Client) VerifyBackups(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.VerifyBackupsRequest) (*multipoolermanagerdatapb.VerifyBackupsResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.VerifyBackups(ctx, request)
}

//
// Manager Service Methods - PostgreSQL Restart Control
//

// ResignLeadership gracefully resigns the pooler from leadership for a planned failover.
func (c *Client) ResignLeadership(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.ResignLeadershipRequest) (*multipoolermanagerdatapb.ResignLeadershipResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.ResignLeadership(ctx, request)
}

// ReconcileFollowers declares the full set of cohort-eligible follower members
// the primary should hold per-follower physical replication slots for.
func (c *Client) ReconcileFollowers(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.ReconcileFollowersRequest) (*multipoolermanagerdatapb.ReconcileFollowersResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.ReconcileFollowers(ctx, request)
}

// SetPostgresRestartsEnabled enables or disables automatic PostgreSQL restarts on a pooler.
func (c *Client) SetPostgresRestartsEnabled(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.SetPostgresRestartsEnabledRequest) (*multipoolermanagerdatapb.SetPostgresRestartsEnabledResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.SetPostgresRestartsEnabled(ctx, request)
}

//
// Manager Service Methods - Routing Rules
//

// GetRoutingSnapshot reads the sharding catalog snapshot from the catalog primary pooler.
func (c *Client) GetRoutingSnapshot(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.GetRoutingSnapshotRequest) (*multipoolermanagerdatapb.GetRoutingSnapshotResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.GetRoutingSnapshot(ctx, request)
}

// SetRoutingRules replaces every routing rule of an operation on the catalog primary pooler.
func (c *Client) SetRoutingRules(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.SetRoutingRulesRequest) (*multipoolermanagerdatapb.SetRoutingRulesResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.SetRoutingRules(ctx, request)
}

// DeleteRoutingRules deletes every routing rule of an operation on the catalog primary pooler.
func (c *Client) DeleteRoutingRules(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.DeleteRoutingRulesRequest) (*multipoolermanagerdatapb.DeleteRoutingRulesResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.DeleteRoutingRules(ctx, request)
}

// FenceScopes raises an operation's admission fences on a list of scopes on the catalog primary pooler.
func (c *Client) FenceScopes(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.FenceScopesRequest) (*multipoolermanagerdatapb.FenceScopesResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.FenceScopes(ctx, request)
}

// UnfenceScopes lifts an operation's admission fences on a list of scopes on the catalog primary pooler.
func (c *Client) UnfenceScopes(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.UnfenceScopesRequest) (*multipoolermanagerdatapb.UnfenceScopesResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.UnfenceScopes(ctx, request)
}

// RefreshCatalog makes a pooler read and apply the admission fences on its scope.
func (c *Client) RefreshCatalog(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.RefreshCatalogRequest) (*multipoolermanagerdatapb.RefreshCatalogResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.RefreshCatalog(ctx, request)
}

// AckFences records on the catalog primary pooler that the sender's shard is drained for each fence.
func (c *Client) AckFences(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.AckFencesRequest) (*multipoolermanagerdatapb.AckFencesResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.AckFences(ctx, request)
}

// RegisterShardPrimary records on the catalog primary pooler that the sender is its shard's primary.
func (c *Client) RegisterShardPrimary(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.RegisterShardPrimaryRequest) (*multipoolermanagerdatapb.RegisterShardPrimaryResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.RegisterShardPrimary(ctx, request)
}

//
// Manager Service Methods - PostgreSQL Configuration Reload
//

// ReloadConfig triggers a PostgreSQL configuration reload on a pooler and verifies the result.
func (c *Client) ReloadConfig(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.ReloadConfigRequest) (*multipoolermanagerdatapb.ReloadConfigResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.ReloadConfig(ctx, request)
}

//
// Manager Service Methods - Health Streaming
//

// managerHealthStream wraps the gRPC bidirectional stream and releases the
// connection reference when the stream ends.
type managerHealthStream struct {
	stream grpc.BidiStreamingClient[multipoolermanagerdatapb.ManagerHealthStreamClientMessage, multipoolermanagerdatapb.ManagerHealthStreamResponse]
	closer closeFunc
	once   sync.Once
}

// ManagerHealthStream opens a bidirectional health stream to a pooler.
//
// The caller must send an init message via stream.Send before reading snapshots.
// The connection reference is held for the stream's lifetime and released
// automatically when Recv or Send returns a non-nil error.
func (c *Client) ManagerHealthStream(ctx context.Context, pooler *clustermetadatapb.Multipooler) (ManagerHealthStream, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}

	stream, err := conn.managerClient.ManagerHealthStream(ctx)
	if err != nil {
		_ = closer()
		return nil, err
	}

	return &managerHealthStream{stream: stream, closer: closer}, nil
}

// Recv receives the next health snapshot from the stream.
// Returns a non-nil error on stream end or network failure, and releases the
// connection reference.
func (s *managerHealthStream) Recv() (*multipoolermanagerdatapb.ManagerHealthStreamResponse, error) {
	resp, err := s.stream.Recv()
	if err != nil {
		s.once.Do(func() { _ = s.closer() })
	}
	return resp, err
}

// Send sends a message to the pooler (init or poll request).
// Returns a non-nil error on failure and releases the connection reference.
func (s *managerHealthStream) Send(msg *multipoolermanagerdatapb.ManagerHealthStreamClientMessage) error {
	err := s.stream.Send(msg)
	if err != nil {
		s.once.Do(func() { _ = s.closer() })
	}
	return err
}

//
// Connection Management Methods
//

// Close closes all persistent connections and frees resources.
func (c *Client) Close() {
	c.cache.closeAll()
}

// CloseTablet closes the persistent connection to a specific pooler.
func (c *Client) CloseTablet(pooler *clustermetadatapb.Multipooler) {
	addr := getPoolerAddr(pooler)
	c.cache.close(addr)
}

//
// Manager Service Methods - Tablegroup operations
//

func (c *Client) ListTableGroups(ctx context.Context, pooler *clustermetadatapb.Multipooler, request *multipoolermanagerdatapb.ListTableGroupsRequest) (*multipoolermanagerdatapb.ListTableGroupsResponse, error) {
	conn, closer, err := c.dialPersistent(ctx, pooler)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = closer()
	}()

	return conn.managerClient.ListTableGroups(ctx, request)
}
