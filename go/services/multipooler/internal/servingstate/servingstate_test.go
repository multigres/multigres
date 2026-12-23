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

package servingstate

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestServingHoldNaming pins what every hold tells a reader. The holds exist to
// be named: a reason that is empty, or a String that falls through to "invalid",
// puts the gate back to asserting a failover it cannot know about.
func TestServingHoldNaming(t *testing.T) {
	holds := []ServingHold{
		HoldSuspectedDivergence,
		HoldMigrationImport,
		HoldPostgresRestart,
		HoldPlannedFailover,
	}

	t.Run("no hold has nothing to say", func(t *testing.T) {
		assert.Empty(t, HoldNone.Reason(), "HoldNone must defer to the serving status")
		assert.Equal(t, "none", HoldNone.String())
	})

	for _, h := range holds {
		t.Run(h.String(), func(t *testing.T) {
			assert.NotEmpty(t, h.Reason(), "a hold that refuses a request must say why")
			assert.NotEqual(t, "invalid", h.String(), "every hold needs a name for logs")
			if h != HoldPlannedFailover {
				assert.NotContains(t, strings.ToLower(h.Reason()), "planned failover",
					"only the planned resignation path may claim a failover")
			}
		})
	}

	// The message that started this: every refusal claimed a planned failover.
	// Only the hold the planned path sets may say so, and the paths that drain
	// without naming a hold, a forced demotion among them, fall back to the
	// serving status rather than to a cause they were never given.
	t.Run("no hold cannot claim a failover", func(t *testing.T) {
		assert.Empty(t, HoldNone.Reason())
		assert.Contains(t, HoldPlannedFailover.Reason(), "planned failover")
	})

	// A value outside the set reaches logs as "invalid" rather than a bare
	// number, and says nothing to a client: a hold nobody declared cannot
	// explain a refusal, so the gate falls back to the serving status.
	t.Run("an unknown hold names itself and claims nothing", func(t *testing.T) {
		unknown := ServingHold(len(holds) + 99)
		assert.Equal(t, "invalid", unknown.String())
		assert.Empty(t, unknown.Reason())
	})

	t.Run("reasons are distinct", func(t *testing.T) {
		seen := map[string]ServingHold{}
		for _, h := range holds {
			if prev, dup := seen[h.Reason()]; dup {
				t.Fatalf("%s and %s share a reason, so neither can be told apart", prev, h)
			}
			seen[h.Reason()] = h
		}
	})
}
