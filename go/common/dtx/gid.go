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

// Package dtx holds the building blocks of distributed (cross-shard)
// transactions that the gateway and the poolers share.
//
// A distributed transaction is committed with PostgreSQL's two-phase commit:
// every participant shard runs PREPARE TRANSACTION under the same global
// transaction identifier (GID), and the coordinator shard records the outcome.
// The GID names the coordinator shard, so any pooler that finds a prepared
// transaction can tell where its outcome is recorded.
package dtx

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

// GIDPrefix starts every GID that Multigres generates. The prefix is reserved
// for the system: clients may not prepare, commit, or roll back a transaction
// whose GID starts with it.
const GIDPrefix = "multigres:"

// MaxGIDLen is the longest GID Multigres generates: the prefix, the decimal
// form of the largest bigint shard ID (19 digits), a separator, and a
// hyphenated UUID (36 characters). PostgreSQL accepts GIDs up to 199 bytes.
const MaxGIDLen = len(GIDPrefix) + 19 + 1 + 36

// GID identifies one distributed transaction. Its text form is
//
//	multigres:<coordinator_shard_id>:<uuid>
//
// for example "multigres:42:3f9c2a1e-7b4d-4c8e-9a51-0d2e6f8b1c47".
//
// CoordinatorShardID is the coordinator shard's shard_id in the sharding
// catalog (multigres.shard.shard_id). The catalog never reuses a shard_id, so
// a GID can't come to name a different shard. TxnID is a random (version 4)
// UUID generated for each transaction.
type GID struct {
	CoordinatorShardID int64
	TxnID              uuid.UUID
}

// NewGID returns a GID for a new distributed transaction coordinated by the
// shard with the given catalog shard_id.
func NewGID(coordinatorShardID int64) (GID, error) {
	if coordinatorShardID <= 0 {
		return GID{}, fmt.Errorf("invalid coordinator shard id %d: must be positive", coordinatorShardID)
	}
	txnID, err := uuid.NewRandom()
	if err != nil {
		return GID{}, fmt.Errorf("generating transaction id: %w", err)
	}
	return GID{CoordinatorShardID: coordinatorShardID, TxnID: txnID}, nil
}

// String returns the GID's text form, as passed to PREPARE TRANSACTION.
func (g GID) String() string {
	return GIDPrefix + strconv.FormatInt(g.CoordinatorShardID, 10) + ":" + g.TxnID.String()
}

// IsReserved reports whether gid starts with GIDPrefix. The match is exact and
// case-sensitive, the same way PostgreSQL compares GIDs, so it decides both
// which client GIDs are refused and which prepared transactions belong to
// Multigres.
func IsReserved(gid string) bool {
	return strings.HasPrefix(gid, GIDPrefix)
}

// errNotMultigres is returned by ParseGID for a GID without the reserved
// prefix, such as one a client prepared itself.
var errNotMultigres = errors.New("not a multigres GID")

// IsNotMultigres reports whether err came from ParseGID being given a GID that
// doesn't start with GIDPrefix.
func IsNotMultigres(err error) bool {
	return errors.Is(err, errNotMultigres)
}

// ParseGID parses the text form of a GID. It accepts only the exact form that
// String produces: a positive shard ID in decimal without leading zeros or a
// sign, and a lowercase hyphenated version 4 UUID. So for every accepted s,
// ParseGID(s).String() == s.
//
// A GID without the reserved prefix returns an error for which IsNotMultigres
// is true. Any other error means the GID has the prefix but is malformed.
func ParseGID(s string) (GID, error) {
	rest, ok := strings.CutPrefix(s, GIDPrefix)
	if !ok {
		return GID{}, errNotMultigres
	}
	shardPart, txnPart, ok := strings.Cut(rest, ":")
	if !ok {
		return GID{}, fmt.Errorf("malformed GID %q: missing separator after shard id", s)
	}

	shardID, err := strconv.ParseInt(shardPart, 10, 64)
	if err != nil || shardID <= 0 || strconv.FormatInt(shardID, 10) != shardPart {
		return GID{}, fmt.Errorf("malformed GID %q: invalid shard id %q", s, shardPart)
	}

	txnID, err := uuid.Parse(txnPart)
	// uuid.Parse also accepts braces, a urn: prefix, uppercase and the
	// unhyphenated form; requiring the canonical form keeps one text per GID.
	if err != nil || txnID.String() != txnPart {
		return GID{}, fmt.Errorf("malformed GID %q: invalid transaction id %q", s, txnPart)
	}
	if txnID.Version() != 4 || txnID.Variant() != uuid.RFC4122 {
		return GID{}, fmt.Errorf("malformed GID %q: transaction id %q is not a version 4 UUID", s, txnPart)
	}

	return GID{CoordinatorShardID: shardID, TxnID: txnID}, nil
}
