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

package manager

import (
	"context"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// ============================================================================
// The home tablegroup (catalog shard only)
//
// A database's home tablegroup serves every statement that names no table,
// and every table the catalog does not place. It is
// multigres.catalog_state.home_tablegroup_id, NULL for the default tablegroup,
// and the snapshot carries it (Snapshot.home_tablegroup_id), so gateways route
// by it. The catalog itself stays on the default tablegroup whatever the home
// is.
//
// The home is an active tablegroup with exactly one active shard. The snapshot
// check every catalog write passes (validateCatalogWrite) enforces that, so no
// write commits a home that is not: neither one that moves the home, nor one
// that changes the tablegroup the home is.
//
// An import moves the home to its foreign tablegroup, and only its switch
// moves it back. A cancelled import leaves it there: the external database
// keeps serving. Dropping that foreign tablegroup then makes the default
// tablegroup the home (leaveHomeTableGroupTx). A managed tablegroup cannot be
// dropped while it is the home (checkNotHomeTableGroup).
// ============================================================================

const (
	// snapshotHomeQuery reads the home tablegroup's catalog id as the snapshot
	// carries it, 0 for the default tablegroup.
	snapshotHomeQuery = "SELECT coalesce(home_tablegroup_id, 0) FROM multigres.catalog_state"

	// selectTableGroupNameSQL reads the name of the tablegroup with catalog id
	// $1.
	selectTableGroupNameSQL = "SELECT name FROM multigres.tablegroup WHERE tablegroup_id = $1"

	// setHomeTableGroupSQL makes the tablegroup with catalog id $1 the home,
	// where 0 is the default tablegroup, stored as NULL. It returns a row only
	// when that changed the home.
	setHomeTableGroupSQL = `UPDATE multigres.catalog_state SET home_tablegroup_id = nullif($1::bigint, 0)
WHERE home_tablegroup_id IS DISTINCT FROM nullif($1::bigint, 0)
RETURNING 1`

	// selectIsHomeTableGroupSQL returns a row when the tablegroup with catalog
	// id $1 is stored as the home. The default tablegroup as the home is
	// stored as NULL, so it never matches.
	selectIsHomeTableGroupSQL = "SELECT 1 FROM multigres.catalog_state WHERE home_tablegroup_id = $1"
)

// setHomeTableGroupTx makes the tablegroup with catalog id tablegroupID the
// database's home tablegroup, in the caller's catalog write (catalogStore.write),
// which holds the catalog_state row lock. 0, like the default tablegroup's own
// id, moves the home back to the default tablegroup. A tablegroup that does
// not exist is refused with NOT_FOUND.
//
// It returns the change for the caller's writer to report:
// catalogInvalidatesPlans when the home moved, since every cached plan that
// routed by the home is stale, and catalogNoSnapshotChange when the tablegroup
// already was the home, in which case nothing was written. A caller that
// writes more in the same transaction reports the strongest of its changes.
//
// It does not check that the tablegroup can be the home (active, with exactly
// one active shard): catalogStore.write's snapshot check refuses the write that
// reports the change.
func setHomeTableGroupTx(ctx context.Context, tx executor.InternalTx, tablegroupID int64) (catalogChange, error) {
	if tablegroupID != 0 {
		res, err := tx.QueryArgs(ctx, selectTableGroupNameSQL, tablegroupID)
		if err != nil {
			return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to look up the home tablegroup")
		}
		if len(res.Rows) == 0 {
			return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_NOT_FOUND, "tablegroup %d does not exist", tablegroupID)
		}
		var name string
		if err := executor.ScanRow(res.Rows[0], &name); err != nil {
			return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read the home tablegroup")
		}
		// One stored value for the default tablegroup as the home.
		if name == constants.DefaultTableGroup {
			tablegroupID = 0
		}
	}
	res, err := tx.QueryArgs(ctx, setHomeTableGroupSQL, tablegroupID)
	if err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to set the home tablegroup")
	}
	if len(res.Rows) == 0 {
		return catalogNoSnapshotChange, nil
	}
	return catalogInvalidatesPlans, nil
}

// setHomeTableGroup moves the database's home tablegroup in a catalog write of
// its own (see setHomeTableGroupTx) and returns the catalog versions after it:
// advanced when the home moved, unchanged when the tablegroup already was the
// home. Nothing in the product calls it yet: an import moves the home inside
// its own catalog write, with setHomeTableGroupTx. It is the entry point the
// tests drive.
func (pm *MultipoolerManager) setHomeTableGroup(ctx context.Context, tablegroupID int64) (catalogVersions, error) {
	return pm.catalog.write(ctx, func(ctx context.Context, tx executor.InternalTx, _ catalogVersions, _ int64) (catalogChange, error) {
		return setHomeTableGroupTx(ctx, tx, tablegroupID)
	})
}

// isHomeTableGroup reports whether the tablegroup with catalog id id is stored
// as the home. It is false for the default tablegroup, which is stored as NULL.
func isHomeTableGroup(ctx context.Context, tx executor.InternalTx, id int64) (bool, error) {
	res, err := tx.QueryArgs(ctx, selectIsHomeTableGroupSQL, id)
	if err != nil {
		return false, mterrors.Wrap(err, "failed to read the home tablegroup")
	}
	return len(res.Rows) > 0, nil
}

// checkNotHomeTableGroup refuses, in DropTableGroup's catalog write, to drop
// the managed tablegroup name with catalog id id while it is the database's
// home tablegroup. A tablegroup that passes moves to dropping, which the
// snapshot check then keeps from becoming the home, so the completion loop's
// delete (finishDropTableGroup) does not check again; the foreign key of
// catalog_state.home_tablegroup_id would refuse it.
func checkNotHomeTableGroup(ctx context.Context, tx executor.InternalTx, name string, id int64) error {
	home, err := isHomeTableGroup(ctx, tx, id)
	if err != nil {
		return err
	}
	if home {
		return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"tablegroup %q is the database's home tablegroup and cannot be dropped", name)
	}
	return nil
}

// leaveHomeTableGroupTx makes the default tablegroup the home if the
// tablegroup with catalog id id is, in the catalog write that drops the
// foreign tablegroup id. It returns what the move changes in a snapshot, as
// setHomeTableGroupTx does; nothing when the home is another tablegroup.
func leaveHomeTableGroupTx(ctx context.Context, tx executor.InternalTx, id int64) (catalogChange, error) {
	home, err := isHomeTableGroup(ctx, tx, id)
	if err != nil || !home {
		return catalogNoSnapshotChange, err
	}
	return setHomeTableGroupTx(ctx, tx, 0)
}
