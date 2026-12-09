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
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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

// TestAwaitSettledState covers the retry policy that SetupTest's clean-state
// check runs on: wait only for a planned failover that is still settling, and
// treat everything else as the leak the guard exists to catch.
func TestAwaitSettledState(t *testing.T) {
	mtf01 := mterrors.MTF01.New()
	leak := errors.New("pooler-2 pg_is_in_recovery=t (expected f)")

	t.Run("returns once the failover settles", func(t *testing.T) {
		var probes, retries int
		err := awaitSettledState(t, 5*time.Second, func(retry bool) error {
			probes++
			if retry {
				retries++
			}
			if probes < 3 {
				return mtf01
			}
			return nil
		})

		require.NoError(t, err)
		assert.Equal(t, 3, probes, "should keep probing until the failover settles")
		assert.Equal(t, 2, retries, "every probe after the first is a retry, so the caller can refresh stale state")
	})

	t.Run("fails immediately on a real leak", func(t *testing.T) {
		var probes int
		err := awaitSettledState(t, 5*time.Second, func(retry bool) error {
			probes++
			return leak
		})

		require.ErrorIs(t, err, leak)
		assert.Equal(t, 1, probes, "a leak must not be waited out")
	})

	t.Run("fails immediately on a leak that follows a failover", func(t *testing.T) {
		var probes int
		err := awaitSettledState(t, 5*time.Second, func(retry bool) error {
			probes++
			if probes == 1 {
				return mtf01
			}
			return leak
		})

		require.ErrorIs(t, err, leak)
		assert.Equal(t, 2, probes, "the wait must stop as soon as the error stops being a failover")
	})

	t.Run("gives up when the failover never settles", func(t *testing.T) {
		var probes int
		err := awaitSettledState(t, 0, func(retry bool) error {
			probes++
			return mtf01
		})

		require.Error(t, err)
		assert.ErrorIs(t, err, mtf01, "the give-up error must still carry the cause")
		assert.Contains(t, err.Error(), "still in progress")
		assert.Equal(t, 1, probes)
	})

	// A budget shorter than the re-probe interval must expire during the pause,
	// not after it: a sleep that runs to completion would overshoot the budget
	// and buy the wait one more probe it was not entitled to.
	t.Run("the pause cannot outlive the budget", func(t *testing.T) {
		budget := failoverSettleInterval / 5

		var probes int
		start := time.Now()
		err := awaitSettledState(t, budget, func(retry bool) error {
			probes++
			return mtf01
		})
		elapsed := time.Since(start)

		require.Error(t, err)
		assert.ErrorIs(t, err, mtf01, "the give-up error must still carry the cause")
		assert.ErrorIs(t, err, context.DeadlineExceeded, "and say the budget is what ran out")
		assert.Equal(t, 1, probes, "the expired budget must not buy another probe")
		assert.Less(t, elapsed, failoverSettleInterval, "the wait must end with the budget, not with the pause")
	})

	t.Run("passes through success on the first probe", func(t *testing.T) {
		var probes int
		err := awaitSettledState(t, 5*time.Second, func(retry bool) error {
			probes++
			return nil
		})

		require.NoError(t, err)
		assert.Equal(t, 1, probes)
	})
}
