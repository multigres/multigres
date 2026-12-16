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
// A database's home is the tablegroup that serves the statements no table
// places: a statement that names no table, or only tables the catalog does not
// place. It is multigres.catalog_state.home_tablegroup_id, NULL for the default
// tablegroup, and it is in the snapshot. Gateways plan those statements on the
// home. The catalog itself stays on the default tablegroup whatever the home
// is, so catalog reads and control statements go there.
//
// Changing the home changes how every cached plan routes, so a write that
// changes it invalidates plans: routing_version and plan_epoch both advance.
// ============================================================================

const (
	// selectHomeSQL reads the home's catalog id and name, and the default
	// tablegroup's id. A NULL home is the default tablegroup.
	selectHomeSQL = `SELECT coalesce(h.tablegroup_id, d.tablegroup_id), coalesce(h.name, d.name), d.tablegroup_id
FROM multigres.catalog_state cs
CROSS JOIN multigres.tablegroup d
LEFT JOIN multigres.tablegroup h ON h.tablegroup_id = cs.home_tablegroup_id
WHERE d.name = '` + constants.DefaultTableGroup + `'`

	// setHomeSQL sets the home to the tablegroup $1, storing NULL for the
	// default tablegroup. It returns a row only when the home changed.
	setHomeSQL = `UPDATE multigres.catalog_state SET home_tablegroup_id = h.id
FROM (SELECT (SELECT tablegroup_id FROM multigres.tablegroup
	WHERE tablegroup_id = $1::bigint AND name <> '` + constants.DefaultTableGroup + `') AS id) h
WHERE home_tablegroup_id IS DISTINCT FROM h.id
RETURNING 1`
)

// homeTableGroup is the database's home, as readHome reads it.
type homeTableGroup struct {
	id   int64
	name string
	// defaultID is the default tablegroup's catalog id.
	defaultID int64
}

// isDefault reports whether the home is the default tablegroup.
func (h homeTableGroup) isDefault() bool { return h.id == h.defaultID }

// readHome reads the database's home in tx.
func readHome(ctx context.Context, tx executor.InternalTx) (homeTableGroup, error) {
	res, err := tx.Query(ctx, selectHomeSQL)
	if err != nil {
		return homeTableGroup{}, mterrors.Wrap(err, "failed to read the home tablegroup")
	}
	if len(res.Rows) == 0 {
		return homeTableGroup{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "the %s tablegroup does not exist", constants.DefaultTableGroup)
	}
	var h homeTableGroup
	if err := executor.ScanRow(res.Rows[0], &h.id, &h.name, &h.defaultID); err != nil {
		return homeTableGroup{}, mterrors.Wrap(err, "failed to read the home tablegroup")
	}
	return h, nil
}

// writeHome makes the tablegroup tablegroupID the database's home, in tx,
// which holds the catalog_state row lock. It reports catalogInvalidatesPlans
// when the home changed and catalogNoSnapshotChange when it already was that
// tablegroup.
func writeHome(ctx context.Context, tx executor.InternalTx, tablegroupID int64) (catalogChange, error) {
	res, err := tx.QueryArgs(ctx, setHomeSQL, tablegroupID)
	if err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to set the home tablegroup")
	}
	if len(res.Rows) == 0 {
		return catalogNoSnapshotChange, nil
	}
	return catalogInvalidatesPlans, nil
}
