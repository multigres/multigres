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

package shardsetup

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/multigres/multigres/go/common/mterrors"
)

// TestIsPlannedFailoverInProgress pins the classification that lets SetupTest
// wait out a settling failover instead of declaring the fixture dirty.
//
// The decisive case is the wrapped-over-gRPC one: the clean-state probe calls
// the pooler over gRPC and then wraps the result twice, so the MTF01
// diagnostic the pooler built reaches the fixture as a detail on a gRPC status
// buried under two fmt.Errorf layers. Matching has to recover the typed
// diagnostic from there — not scan the rendered message — or the wait silently
// stops working the first time either wrapper's wording changes.
func TestIsPlannedFailoverInProgress(t *testing.T) {
	// Mirrors the real path: multipooler returns MTF01, grpcpoolerservice
	// converts it with ToGRPC, MultipoolerTestClient.ExecuteQuery wraps it, and
	// ValidateCleanState wraps it again.
	overTheWire := func(err error) error {
		return fmt.Errorf("pooler-2 failed to query pg_is_in_recovery: %w",
			fmt.Errorf("ExecuteQuery failed: %w", mterrors.ToGRPC(err)))
	}

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "MTF01 wrapped over gRPC, as the probe sees it",
			err:  overTheWire(mterrors.MTF01.New()),
			want: true,
		},
		{
			name: "MTF01 in process, never crossed gRPC",
			err:  fmt.Errorf("pooler-2 failed to query pg_is_in_recovery: %w", mterrors.MTF01.New()),
			want: true,
		},
		{
			name: "a different typed pooler error is a real leak",
			err:  overTheWire(mterrors.MTD01.New("unexpected state")),
			want: false,
		},
		{
			name: "a plain error is a real leak",
			err:  errors.New("pooler-2 pg_is_in_recovery=t (expected f)"),
			want: false,
		},
		{
			name: "text that merely reads like the failover message is not enough",
			err:  errors.New("planned failover in progress"),
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, isPlannedFailoverInProgress(tt.err))
		})
	}
}
