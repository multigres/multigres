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

package consensus

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/multigres/multigres/go/common/constants"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
)

// frozenPromisesFile is a promises file in the format poolers have written. It
// is never regenerated: poolers' files on disk don't change when the code does.
const frozenPromisesFile = "testdata/consensus_promises_frozen.json"

// frozenPromises is what frozenPromisesFile holds, with every field set.
func frozenPromises() *clustermetadatapb.ConsensusPromises {
	return &clustermetadatapb.ConsensusPromises{
		TermRevocation: &clustermetadatapb.TermRevocation{
			RevokedBelowTerm: 7,
			AcceptedCoordinatorId: &clustermetadatapb.ID{
				Component: clustermetadatapb.ID_MULTIORCH, Cell: "zone1", Name: "orch-1",
			},
			CoordinatorInitiatedAt: timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)),
			OutgoingRule:           &clustermetadatapb.RuleNumber{CoordinatorTerm: 6, LeaderSubterm: 2},
			RecruitIntent: &clustermetadatapb.RecruitIntent{
				ReplaceDecision: &clustermetadatapb.RuleNumber{CoordinatorTerm: 5, LeaderSubterm: 1},
				Attempt:         3,
			},
		},
		RecruitBlockedUntil: &clustermetadatapb.LsnPosition{
			Position: &clustermetadatapb.RuleNumberPosition{
				Decision: &clustermetadatapb.RuleNumber{CoordinatorTerm: 6, LeaderSubterm: 2},
				Proposal: &clustermetadatapb.RuleNumber{CoordinatorTerm: 7, LeaderSubterm: 0},
			},
			Lsn: "0/3000060",
		},
	}
}

// TestPromisesFile_ReadsFrozenFormat checks that a promises file poolers have
// already written still reads back in full. The reader ignores unknown keys, so
// renaming a field or enum value would otherwise drop a promise silently.
func TestPromisesFile_ReadsFrozenFormat(t *testing.T) {
	data, err := os.ReadFile(frozenPromisesFile)
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, constants.ConsensusPromisesFile), data, 0o644))

	got, err := NewConsensusPromises(dir, nil).readPromisesFromDisk()
	require.NoError(t, err)
	assert.True(t, proto.Equal(frozenPromises(), got), "read %v", got)
}

// TestPromisesFile_WritesWhatOlderReadersExpect checks that a newly written
// promises file still carries every key of the frozen format, with the same
// value, so a binary rolled back to that format reads it in full. New keys are
// fine: older readers ignore them.
func TestPromisesFile_WritesWhatOlderReadersExpect(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, NewConsensusPromises(dir, nil).writePromisesToDisk(frozenPromises()))
	written, err := os.ReadFile(filepath.Join(dir, constants.ConsensusPromisesFile))
	require.NoError(t, err)
	frozen, err := os.ReadFile(frozenPromisesFile)
	require.NoError(t, err)

	var want, got map[string]any
	require.NoError(t, json.Unmarshal(frozen, &want))
	require.NoError(t, json.Unmarshal(written, &got))
	assertJSONContains(t, "", want, got)
}

// assertJSONContains checks that got has every key in want, with equal leaf
// values, at the same paths.
func assertJSONContains(t *testing.T, path string, want, got map[string]any) {
	t.Helper()
	for key, wantValue := range want {
		keyPath := path + "." + key
		gotValue, ok := got[key]
		if !assert.True(t, ok, "%s is missing from the written file", keyPath) {
			continue
		}
		if wantMap, isMap := wantValue.(map[string]any); isMap {
			gotMap, _ := gotValue.(map[string]any)
			assertJSONContains(t, keyPath, wantMap, gotMap)
			continue
		}
		assert.Equal(t, wantValue, gotValue, keyPath)
	}
}
