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

package dtx

import (
	"math"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const sampleUUID = "3f9c2a1e-7b4d-4c8e-9a51-0d2e6f8b1c47"

func TestNewGID(t *testing.T) {
	gid, err := NewGID(42)
	require.NoError(t, err)
	assert.Equal(t, int64(42), gid.CoordinatorShardID)
	assert.Equal(t, uuid.Version(4), gid.TxnID.Version())

	parsed, err := ParseGID(gid.String())
	require.NoError(t, err)
	assert.Equal(t, gid, parsed)

	other, err := NewGID(42)
	require.NoError(t, err)
	assert.NotEqual(t, gid.TxnID, other.TxnID, "each transaction gets a fresh id")
}

func TestNewGIDRejectsNonPositiveShardID(t *testing.T) {
	for _, id := range []int64{0, -1, math.MinInt64} {
		_, err := NewGID(id)
		assert.Error(t, err, "shard id %d", id)
	}
}

func TestGIDString(t *testing.T) {
	gid := GID{CoordinatorShardID: 42, TxnID: uuid.MustParse(sampleUUID)}
	assert.Equal(t, "multigres:42:"+sampleUUID, gid.String())
}

func TestMaxGIDLen(t *testing.T) {
	assert.Equal(t, 66, MaxGIDLen)

	gid := GID{CoordinatorShardID: math.MaxInt64, TxnID: uuid.MustParse(sampleUUID)}
	assert.Len(t, gid.String(), MaxGIDLen)
	// PostgreSQL's limit is GIDSIZE (200) bytes including the terminator.
	assert.Less(t, MaxGIDLen, 200)
}

func TestIsReserved(t *testing.T) {
	tests := []struct {
		gid  string
		want bool
	}{
		{"multigres:42:" + sampleUUID, true},
		{"multigres:", true},
		{"multigres:anything", true},
		{"multigres", false},
		{"Multigres:42:" + sampleUUID, false},
		{"MULTIGRES:", false},
		{" multigres:", false},
		{"my-app-txn-1", false},
		{"", false},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, IsReserved(tt.gid), "IsReserved(%q)", tt.gid)
	}
}

func TestParseGID(t *testing.T) {
	gid, err := ParseGID("multigres:42:" + sampleUUID)
	require.NoError(t, err)
	assert.Equal(t, GID{CoordinatorShardID: 42, TxnID: uuid.MustParse(sampleUUID)}, gid)

	maxID, err := ParseGID("multigres:9223372036854775807:" + sampleUUID)
	require.NoError(t, err)
	assert.Equal(t, int64(math.MaxInt64), maxID.CoordinatorShardID)
}

func TestParseGIDNotMultigres(t *testing.T) {
	for _, s := range []string{"", "my-app-txn-1", "Multigres:42:" + sampleUUID, "multigres"} {
		_, err := ParseGID(s)
		require.Error(t, err, "ParseGID(%q)", s)
		assert.True(t, IsNotMultigres(err), "ParseGID(%q) should report a non-multigres GID", s)
	}
}

func TestParseGIDMalformed(t *testing.T) {
	tests := []struct {
		name string
		gid  string
	}{
		{"prefix only", "multigres:"},
		{"no separator", "multigres:42"},
		{"empty shard id", "multigres::" + sampleUUID},
		{"zero shard id", "multigres:0:" + sampleUUID},
		{"negative shard id", "multigres:-1:" + sampleUUID},
		{"plus sign", "multigres:+42:" + sampleUUID},
		{"leading zero", "multigres:042:" + sampleUUID},
		{"non-decimal shard id", "multigres:0x2a:" + sampleUUID},
		{"shard id overflows bigint", "multigres:9223372036854775808:" + sampleUUID},
		{"empty uuid", "multigres:42:"},
		{"uppercase uuid", "multigres:42:3F9C2A1E-7B4D-4C8E-9A51-0D2E6F8B1C47"},
		{"unhyphenated uuid", "multigres:42:3f9c2a1e7b4d4c8e9a510d2e6f8b1c47"},
		{"braced uuid", "multigres:42:{" + sampleUUID + "}"},
		{"urn uuid", "multigres:42:urn:uuid:" + sampleUUID},
		{"trailing data", "multigres:42:" + sampleUUID + ":x"},
		{"version 1 uuid", "multigres:42:3f9c2a1e-7b4d-1c8e-9a51-0d2e6f8b1c47"},
		{"non-RFC4122 variant", "multigres:42:3f9c2a1e-7b4d-4c8e-1a51-0d2e6f8b1c47"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseGID(tt.gid)
			require.Error(t, err)
			assert.False(t, IsNotMultigres(err), "a GID with the reserved prefix is malformed, not foreign")
		})
	}
}
