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

// Package dtxstore reads and writes multigres.dtx_coordinator, the table in
// which a coordinator shard records the outcome of each distributed
// transaction it coordinates.
//
// A record is inserted as PREPARING before any participant prepares, moves
// once to COMMITTED or ABORTED by a compare-and-set, and is deleted only after
// every participant has finished. The store does only the database access:
// deciding who may call it, and whether a write is durable, is up to the
// caller.
package dtxstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/multigres/multigres/go/common/dtx"
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// State is the state of a coordinator record. The values are stored as is in
// the table's state column.
type State string

const (
	// Preparing means the outcome is not decided yet. Every record starts here.
	Preparing State = "PREPARING"
	// Committed means the transaction is committed: every participant must
	// commit its prepared transaction.
	Committed State = "COMMITTED"
	// Aborted means the transaction is aborted: every participant must roll
	// back its prepared transaction.
	Aborted State = "ABORTED"
)

func (s State) valid() bool {
	return s == Preparing || s == Committed || s == Aborted
}

// Record is one row of multigres.dtx_coordinator.
type Record struct {
	GID dtx.GID
	// Participants are the shards that prepare the transaction, in the order
	// they were inserted. The coordinator shard is one of them.
	Participants []*clustermetadatapb.ShardRef
	State        State
	CreatedAt    time.Time
}

// ErrNotFound is returned when no record exists for a GID.
var ErrNotFound = errors.New("distributed transaction record not found")

// Querier is the part of the pooler's internal query service the store uses.
// Every query runs on the admin pool.
type Querier interface {
	QueryAdmin(ctx context.Context, sql string) (*sqltypes.Result, error)
	QueryAdminArgs(ctx context.Context, sql string, args ...any) (*sqltypes.Result, error)
}

// DefaultTimeout is how long the store waits for each query by default.
const DefaultTimeout = 5 * time.Second

// Store reads and writes multigres.dtx_coordinator.
type Store struct {
	qs Querier
	// timeout bounds each query the store runs. When it expires the store
	// stops waiting: the admin pool closes the connection and never sends a
	// cancel, so a write already sent still finishes in PostgreSQL, and its
	// result is unknown. It does not bound the whole commit; the caller's
	// context does that.
	timeout time.Duration
}

// New returns a Store that runs its queries through qs, waiting
// DefaultTimeout for each.
func New(qs Querier) *Store {
	return NewWithTimeout(qs, DefaultTimeout)
}

// NewWithTimeout returns a Store that runs its queries through qs, waiting
// timeout for each.
func NewWithTimeout(qs Querier, timeout time.Duration) *Store {
	return &Store{qs: qs, timeout: timeout}
}

// TableExistsSQL reports whether the table exists.
const TableExistsSQL = `SELECT to_regclass('multigres.dtx_coordinator') IS NOT NULL`

// CreateTableSQL creates the table. It needs the multigres.shard_ref type.
const CreateTableSQL = `CREATE TABLE IF NOT EXISTS multigres.dtx_coordinator (
	gid          text                  PRIMARY KEY,
	participants multigres.shard_ref[] NOT NULL,
	state        text                  NOT NULL CHECK (state IN ('PREPARING', 'COMMITTED', 'ABORTED')),
	created_at   timestamptz           NOT NULL DEFAULT now()
)`

// EnsureSchema creates the table if it doesn't exist. It writes nothing when
// the table is already there, because it runs each time a pooler becomes a
// shard's primary, and a write would wait for a standby. The
// multigres.shard_ref type must exist first.
func (s *Store) EnsureSchema(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	res, err := s.qs.QueryAdmin(ctx, TableExistsSQL)
	if err != nil {
		return mterrors.Wrap(err, "failed to check for the dtx_coordinator table")
	}
	var exists bool
	if err := executor.ScanSingleRow(res, &exists); err != nil {
		return mterrors.Wrap(err, "failed to check for the dtx_coordinator table")
	}
	if exists {
		return nil
	}
	if _, err := s.qs.QueryAdmin(ctx, CreateTableSQL); err != nil {
		return mterrors.Wrap(err, "failed to create the dtx_coordinator table")
	}
	return nil
}

// insertSQL inserts a PREPARING record. An array of a composite type can't be
// passed as one parameter, so the participants come as three parallel text
// arrays ($2 database, $3 table_group, $4 shard), zipped back together in
// their original order.
const insertSQL = `INSERT INTO multigres.dtx_coordinator (gid, participants, state)
SELECT $1, ARRAY(
	SELECT ROW(p.database, p.table_group, p.shard)::multigres.shard_ref
	FROM unnest($2::text[], $3::text[], $4::text[]) WITH ORDINALITY AS p(database, table_group, shard, n)
	ORDER BY p.n
), 'PREPARING'`

// Insert writes a new PREPARING record. A record with the same GID is an
// error: every transaction gets a fresh GID, and recording one is never retried.
//
// A successful return has the durability of any commit in Multigres: it does
// not prove the standbys have the record (see the design's known limitation).
func (s *Store) Insert(ctx context.Context, gid dtx.GID, participants []*clustermetadatapb.ShardRef) error {
	if len(participants) == 0 {
		return fmt.Errorf("distributed transaction %s has no participants", gid)
	}
	databases := make([]string, len(participants))
	tableGroups := make([]string, len(participants))
	shards := make([]string, len(participants))
	for i, p := range participants {
		if p.GetDatabase() == "" || p.GetTableGroup() == "" || p.GetShard() == "" {
			return fmt.Errorf("distributed transaction %s: participant %d is incomplete: %v", gid, i, p)
		}
		databases[i], tableGroups[i], shards[i] = p.GetDatabase(), p.GetTableGroup(), p.GetShard()
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	if _, err := s.qs.QueryAdminArgs(ctx, insertSQL, gid.String(), databases, tableGroups, shards); err != nil {
		return mterrors.Wrapf(err, "failed to insert distributed transaction %s", gid)
	}
	return nil
}

// decideSQL is the compare-and-set: it moves a PREPARING record to $2.
const decideSQL = `UPDATE multigres.dtx_coordinator SET state = $2
WHERE gid = $1 AND state = 'PREPARING'
RETURNING state`

// readStateSQL reads a record's state.
const readStateSQL = `SELECT state FROM multigres.dtx_coordinator WHERE gid = $1`

// Decide moves a PREPARING record to Committed or Aborted, and returns the
// state the record ends in. That is to when the compare-and-set wins, or the
// state another caller already decided when it doesn't. It returns ErrNotFound
// if the record is gone.
//
// When the compare-and-set changes no row, the state is read in a second
// statement. A single statement would read the table as of its own start, so
// it could report PREPARING for a record that a concurrent caller had already
// decided.
func (s *Store) Decide(ctx context.Context, gid dtx.GID, to State) (State, error) {
	if to != Committed && to != Aborted {
		return "", fmt.Errorf("invalid decision %q for distributed transaction %s", to, gid)
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	res, err := s.qs.QueryAdminArgs(ctx, decideSQL, gid.String(), string(to))
	if err != nil {
		return "", mterrors.Wrapf(err, "failed to decide distributed transaction %s", gid)
	}
	if len(res.Rows) > 0 {
		return to, nil
	}

	res, err = s.qs.QueryAdminArgs(ctx, readStateSQL, gid.String())
	if err != nil {
		return "", mterrors.Wrapf(err, "failed to read distributed transaction %s", gid)
	}
	if len(res.Rows) == 0 {
		return "", ErrNotFound
	}
	state, err := scanState(res.Rows[0], 0)
	if err != nil {
		return "", fmt.Errorf("distributed transaction %s: %w", gid, err)
	}
	if state == Preparing {
		// The compare-and-set found no PREPARING row, so the record was
		// decided or missing when it ran, and a decided record never goes back.
		return "", fmt.Errorf("distributed transaction %s is still PREPARING after its compare-and-set changed no row", gid)
	}
	return state, nil
}

// getSQL reads a record with one row per participant, in their stored order.
// A record without participants can't be inserted, so no record means no rows.
// created_at is returned as UTC without an offset, so reading it doesn't
// depend on the server's TimeZone setting.
const getSQL = `SELECT d.state, d.created_at AT TIME ZONE 'UTC', p.database, p.table_group, p.shard
FROM multigres.dtx_coordinator d,
	unnest(d.participants) WITH ORDINALITY AS p(database, table_group, shard, n)
WHERE d.gid = $1
ORDER BY p.n`

// Get reads a record. It returns ErrNotFound if there is none.
func (s *Store) Get(ctx context.Context, gid dtx.GID) (*Record, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	res, err := s.qs.QueryAdminArgs(ctx, getSQL, gid.String())
	if err != nil {
		return nil, mterrors.Wrapf(err, "failed to read distributed transaction %s", gid)
	}
	if len(res.Rows) == 0 {
		return nil, ErrNotFound
	}

	rec := &Record{GID: gid, Participants: make([]*clustermetadatapb.ShardRef, 0, len(res.Rows))}
	for i, row := range res.Rows {
		var stateText string
		var createdAt time.Time
		p := &clustermetadatapb.ShardRef{}
		if err := executor.ScanRow(row, &stateText, &createdAt, &p.Database, &p.TableGroup, &p.Shard); err != nil {
			return nil, fmt.Errorf("distributed transaction %s: %w", gid, err)
		}
		if i == 0 {
			state := State(stateText)
			if !state.valid() {
				return nil, fmt.Errorf("distributed transaction %s has unknown state %q", gid, stateText)
			}
			rec.State, rec.CreatedAt = state, createdAt
		}
		rec.Participants = append(rec.Participants, p)
	}
	return rec, nil
}

// deleteSQL deletes a record only if it is in state $2.
const deleteSQL = `DELETE FROM multigres.dtx_coordinator WHERE gid = $1 AND state = $2 RETURNING gid`

// Delete deletes a decided record, once every participant has finished. It
// deletes only a record in state expected, which must be Committed or Aborted,
// so a PREPARING record is never deleted. It reports whether a record was
// deleted; false means there was no record in that state, for example because
// an earlier call already deleted it.
func (s *Store) Delete(ctx context.Context, gid dtx.GID, expected State) (bool, error) {
	if expected != Committed && expected != Aborted {
		return false, fmt.Errorf("refusing to delete distributed transaction %s in state %q", gid, expected)
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	res, err := s.qs.QueryAdminArgs(ctx, deleteSQL, gid.String(), string(expected))
	if err != nil {
		return false, mterrors.Wrapf(err, "failed to delete distributed transaction %s", gid)
	}
	return len(res.Rows) > 0, nil
}

// scanState reads a state column and checks it is one of the known states.
func scanState(row *sqltypes.Row, col int) (State, error) {
	text, err := executor.GetString(row, col)
	if err != nil {
		return "", err
	}
	state := State(text)
	if !state.valid() {
		return "", fmt.Errorf("unknown state %q", text)
	}
	return state, nil
}
