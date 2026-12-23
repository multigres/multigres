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

package multigateway

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDrainContext(t *testing.T) {
	for name, tc := range map[string]struct{ timeout, want time.Duration }{
		"keeps the reserve":            {timeout: 10 * time.Second, want: 10*time.Second - shutdownReserve},
		"short timeout is cut in half": {timeout: 2 * time.Second, want: time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), tc.timeout)
			defer cancel()
			drainCtx, cancelDrain := drainContext(ctx)
			defer cancelDrain()
			deadline, ok := drainCtx.Deadline()
			require.True(t, ok)
			assert.InDelta(t, tc.want.Seconds(), time.Until(deadline).Seconds(), 0.5)
		})
	}

	t.Run("no deadline", func(t *testing.T) {
		drainCtx, cancel := drainContext(t.Context())
		defer cancel()
		_, ok := drainCtx.Deadline()
		assert.False(t, ok)
	})

	t.Run("deadline already passed", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 0)
		defer cancel()
		drainCtx, cancelDrain := drainContext(ctx)
		defer cancelDrain()
		assert.Error(t, drainCtx.Err())
	})
}
