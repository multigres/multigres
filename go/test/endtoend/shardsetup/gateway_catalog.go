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

package shardsetup

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/test/utils"
)

// gatewayCatalogTimeout bounds how long a gateway takes to install a catalog
// version. The catalog primary publishes its own writes on its health stream
// at once, and rereads catalog_state every few seconds, which is how a direct
// write (RegisterShardedTable) reaches gateways.
const gatewayCatalogTimeout = 30 * time.Second

// GatewayCatalog is one database's entry in a gateway's
// /debug/sharding-catalog response.
type GatewayCatalog struct {
	Database       string `json:"database"`
	Installed      bool   `json:"installed"`
	RoutingVersion int64  `json:"routing_version"`
	PlanEpoch      int64  `json:"plan_epoch"`
	ConsensusRule  string `json:"consensus_rule"`
	TableGroups    []struct {
		ID     int64  `json:"id"`
		Name   string `json:"name"`
		State  string `json:"state"`
		Shards []struct {
			ID    int64  `json:"id"`
			Name  string `json:"name"`
			State string `json:"state"`
		} `json:"shards"`
		ShardRules int `json:"shard_rules"`
	} `json:"tablegroups"`
}

// ReadGatewayCatalog returns the snapshot gw has installed for the setup's
// database. ok is false until it has installed one, or when gw does not
// answer.
func (s *ShardSetup) ReadGatewayCatalog(t *testing.T, gw *ProcessInstance) (catalog GatewayCatalog, ok bool) {
	t.Helper()
	url := fmt.Sprintf("http://localhost:%d/debug/sharding-catalog", gw.HttpPort)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return GatewayCatalog{}, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return GatewayCatalog{}, false
	}
	var got struct {
		Databases []GatewayCatalog `json:"databases"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&got))
	for _, db := range got.Databases {
		if db.Database == s.database && db.Installed {
			return db, true
		}
	}
	return GatewayCatalog{}, false
}

// WaitForGatewayRoutingVersion waits until the setup's gateway, if it has one,
// has installed a snapshot of the setup's database at routing_version v or
// later.
func (s *ShardSetup) WaitForGatewayRoutingVersion(t *testing.T, v int64) {
	t.Helper()
	gw := s.Multigateway
	if gw == nil {
		return
	}
	var last int64
	require.Eventually(t, func() bool {
		got, ok := s.ReadGatewayCatalog(t, gw)
		last = got.RoutingVersion
		return ok && got.RoutingVersion >= v
	}, utils.ScaleTimeout(gatewayCatalogTimeout), 100*time.Millisecond, "gateway %s never installed routing_version %d", gw.Name, v)
	t.Logf("gateway %s installed routing_version %d (waited for %d)", gw.Name, last, v)
}
