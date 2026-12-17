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

package consensus

import "time"

// DefaultQuorumCommitStaleAfter is the staleness threshold used by both the
// analyzer's AvailabilityPolicy and AppointLeaderAction's live recheck.
//
// It lives here rather than in the multiorch service because it is a
// cross-service contract: the multigateway failover buffer has to outlive it.
// An unplanned primary loss is usually detected by this backstop rather than
// by a failing health check, so a buffer that expires earlier gives up
// exactly when the failover is about to complete. See issue #1734.
const DefaultQuorumCommitStaleAfter = 20 * time.Second
