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

package manager

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/multigres/multigres/go/common/keyrange"
	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// ============================================================================
// Admission fences (catalog shard only)
//
// An admission fence closes a scope (a whole tablegroup, or one shard of it)
// to application work while the operation that owns it changes where the
// scope's traffic goes. A routing rule changes only while both its sides are
// fenced by its operation (see checkRuleFences), so no two placements of the
// same data accept writes at once.
//
// A scope has at most one fence row, which exists only while the scope is
// fenced, and a row always belongs to the operation that inserted it: no
// write changes a row's operation or scope, so its fence_id names one fence of
// one operation, and the acks recorded for it (fence_acks.go) are acks of that
// fence. Raising a fence inserts a FENCING row, stamped with the
// routing_version it commits at; FenceScopes moves it to FENCED once every
// shard in its scope has acknowledged it (fence_coordinator.go); lifting it
// deletes the row and its acks. Like rule writes, fence writes are
// writeCatalog writers, validated here against a routingCatalog loaded under
// the catalog_state row lock. One change fences or unfences a list of scopes,
// all or nothing, at one routing version.
//
// Only an unfinished operation holds fences: a fence can be raised only by an
// operation that has not finished, and every catalog write that finishes an
// operation (moves it to done or failed) deletes its fences in the same
// transaction (deleteOperationFences). Catalog format 2 deleted the fences
// finished operations had left before that. So a fence row in the snapshot
// always means its scope is fenced, in FENCING as in FENCED, and every reader
// uses that one definition (shardingcatalog.TableGroup.Fenced): this
// validation, the pooler's admission gate and the gateway's wait for a fence
// to lift.
//
// The catalog is never fenced against itself. The fence gate guards only
// application work, which reaches postgres through the query service's
// StartRequest; every catalog read and write here (FenceScopes, UnfenceScopes,
// GetRoutingSnapshot, the tablegroup loop, a pooler reading its own fences)
// goes through the internal query service, which never consults the gate. So
// fencing the catalog shard closes it to applications without blocking the
// writes that lift the fence; routing catalog access through the admitted
// query service would deadlock an unfence of the catalog shard.
//
// Primary poolers enforce fences (see the fence gate in poolerserver and
// fence_refresh.go): a pooler whose scope is fenced refuses new application
// work with MTF02 once it has read the fence, which it does on RefreshFences,
// on start and on promotion, and once drained it acknowledges the fence. A
// fence in either state closes the gate; FENCED says, in addition, that every
// shard of the scope has acknowledged it, which is what a rule change needs
// (checkRuleFences).
// ============================================================================

// Fence states, as stored in multigres.admission_fence.state.
const (
	fenceStateFencing = "FENCING"
	fenceStateFenced  = "FENCED"
)

const (
	selectFencesSQL = `SELECT fence_id, operation_id::text, tablegroup_id, shard_id, state, version
FROM multigres.admission_fence ORDER BY fence_id`

	insertFenceSQL = `INSERT INTO multigres.admission_fence (operation_id, tablegroup_id, shard_id, state, version)
VALUES ($1::uuid, $2, $3, $4, $5) RETURNING fence_id`

	// markFenceFencedSQL moves a fence to FENCED. Like every fence write, it
	// leaves the row's operation and scope as they are.
	markFenceFencedSQL = `UPDATE multigres.admission_fence SET state = $2, version = $3 WHERE fence_id = $1`

	deleteFenceSQL = `DELETE FROM multigres.admission_fence WHERE fence_id = $1`

	// deleteOperationFencesSQL deletes every fence of an operation.
	deleteOperationFencesSQL = `DELETE FROM multigres.admission_fence WHERE operation_id = $1::uuid`

	// droppingTableGroupFenceHolderSQL finds the operation of a fence on a
	// dropping tablegroup, if any.
	droppingTableGroupFenceHolderSQL = `SELECT f.operation_id::text FROM multigres.admission_fence f
JOIN multigres.tablegroup t USING (tablegroup_id)
WHERE f.tablegroup_id = $1 AND t.state = $2
ORDER BY f.fence_id LIMIT 1`
)

// fenceScope is the scope of a fence. A zero shardID (NULL) is the whole
// tablegroup.
type fenceScope struct {
	tablegroupID int64
	shardID      int64
}

// overlaps reports whether two scopes share any traffic: the same tablegroup,
// and the same shard or a whole-tablegroup fence on either side.
func (a fenceScope) overlaps(b fenceScope) bool {
	return a.tablegroupID == b.tablegroupID && (a.shardID == 0 || b.shardID == 0 || a.shardID == b.shardID)
}

// catalogFence is a multigres.admission_fence row. Its operation has not
// finished (see the file comment), so it holds its scope.
type catalogFence struct {
	fenceID     int64
	operationID string
	scope       fenceScope
	state       string
	version     int64
}

// fenceScopeSpec names a fence scope: a tablegroup, and a shard of it or ""
// for the whole tablegroup.
type fenceScopeSpec struct {
	tablegroup string
	shard      string
}

// fenceChange raises (lift unset) or lifts operationID's fences on scopes,
// in one catalog write.
type fenceChange struct {
	operationID            string
	scopes                 []fenceScopeSpec
	lift                   bool
	expectedRoutingVersion int64
}

// fencePlan is what a validated fence change writes: the scopes of the change
// whose fence does not already hold, all at one routing version. A plan that
// inserts and deletes nothing is a no-op: nothing is written and the routing
// version does not change.
type fencePlan struct {
	// inserts are, for a raise, the scopes to insert a FENCING fence on.
	inserts []fenceScope
	// deletes are, for a lift, the operation's fences to delete.
	deletes []catalogFence
	// pending are, for a raise, the fences on scopes of the change that the
	// operation already holds FENCING, from an earlier call that did not
	// finish. They are kept as they are, with the acks they have, and
	// FenceScopes waits on them with the fences it inserts.
	pending []catalogFence
}

// fenceChangeResult is what a committed fence change leaves for its RPC.
type fenceChangeResult struct {
	// versions are the catalog versions after the write: the routing version
	// a raise's FENCING fences commit at, or the current versions when the
	// change wrote nothing.
	versions catalogVersions
	// awaitedFences are, for a raise, the FENCING fences FenceScopes waits on
	// for acks: those the raise inserted, then the pending ones the operation
	// already held. Empty when every scope was FENCED.
	awaitedFences []catalogFence
	// insertedFenceIDs are, for a raise, the ids of the fences it inserted:
	// the only ones a FenceScopes that cannot finish deletes.
	insertedFenceIDs []int64
	// liftedShards are, for a lift, the shards of the scopes it unfenced,
	// whose primaries UnfenceScopes refreshes so they reopen at once.
	liftedShards []fenceShard
}

// changeFences validates change and, when it alters any fence, writes it
// through writeCatalog. It returns the versions after the change with what the
// change did; a change that already holds writes nothing and returns the
// current versions.
func (pm *MultipoolerManager) changeFences(ctx context.Context, change fenceChange) (fenceChangeResult, error) {
	var result fenceChangeResult
	versions, err := pm.writeCatalog(ctx, func(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64) (catalogChange, error) {
		written, r, err := applyFenceChange(ctx, tx, current, next, change)
		result = r
		return written, err
	})
	if err != nil {
		return fenceChangeResult{}, err
	}
	result.versions = versions
	return result, nil
}

// applyFenceChange is the catalogWriter body of a fence write: it validates
// change against the catalog at current and writes its fence rows in tx, all
// stamped with next. A raise inserts FENCING rows; a lift deletes rows, with
// their acks.
func applyFenceChange(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64, change fenceChange) (catalogChange, fenceChangeResult, error) {
	change.operationID = canonicalOperationID(change.operationID)
	cat, err := loadRoutingCatalog(ctx, tx, current, change.operationID)
	if err != nil {
		return catalogNoSnapshotChange, fenceChangeResult{}, err
	}
	plan, err := planFenceChange(cat, change)
	if err != nil {
		return catalogNoSnapshotChange, fenceChangeResult{}, err
	}
	var result fenceChangeResult
	for _, f := range plan.deletes {
		if _, err := tx.QueryArgs(ctx, deleteFenceSQL, f.fenceID); err != nil {
			return catalogNoSnapshotChange, fenceChangeResult{}, mterrors.Wrap(err, "failed to delete admission fence")
		}
		result.liftedShards = append(result.liftedShards, cat.scopeShards(f.scope)...)
	}
	for _, scope := range plan.inserts {
		res, err := tx.QueryArgs(ctx, insertFenceSQL, change.operationID, scope.tablegroupID,
			nullableID(scope.shardID), fenceStateFencing, next)
		if err != nil {
			return catalogNoSnapshotChange, fenceChangeResult{}, mterrors.Wrap(err, "failed to insert admission fence")
		}
		var id int64
		if err := executor.ScanSingleRow(res, &id); err != nil {
			return catalogNoSnapshotChange, fenceChangeResult{}, mterrors.Wrap(err, "failed to read the new admission fence's id")
		}
		result.awaitedFences = append(result.awaitedFences, catalogFence{
			fenceID: id, operationID: change.operationID, scope: scope, state: fenceStateFencing, version: next,
		})
		result.insertedFenceIDs = append(result.insertedFenceIDs, id)
	}
	result.awaitedFences = append(result.awaitedFences, plan.pending...)
	if len(plan.inserts) == 0 && len(plan.deletes) == 0 {
		return catalogNoSnapshotChange, result, nil
	}
	return catalogRoutingChange, result, nil
}

// planFenceChange validates change against cat and returns what to write.
// The change is all or nothing: any scope it refuses refuses the whole change.
// Malformed requests fail with INVALID_ARGUMENT; a stale
// expectedRoutingVersion or a change the catalog does not allow fails with
// FAILED_PRECONDITION.
//
// A raise inserts a FENCING fence on each scope that has none. A scope the
// operation already holds is not written: FENCED, it is skipped; FENCING, it
// is pending, kept with its acks for FenceScopes to wait on. A scope another
// operation holds is refused, so a raise never takes over another
// operation's row, or the acks recorded for it. A lift deletes the
// operation's fence on each scope, in either state.
//
// A change with nothing to write returns an empty plan whatever its
// expectedRoutingVersion, so a retry of a change that committed succeeds, and
// a retry of a raise whose FenceScopes did not finish resumes waiting on its
// pending fences.
//
// A fence is checked against the catalog's routing version; a lift only
// against the versions of the fences it lifts (see the comment at the lift).
func planFenceChange(cat *routingCatalog, change fenceChange) (fencePlan, error) {
	if err := checkFenceChangeRequest(change); err != nil {
		return fencePlan{}, err
	}

	type resolved struct {
		scope fenceScope
		tg    *catalogTablegroup
	}
	scopes := make([]resolved, 0, len(change.scopes))
	for _, spec := range change.scopes {
		tg := cat.tablegroupByName(spec.tablegroup)
		if tg == nil {
			return fencePlan{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "tablegroup %q does not exist", spec.tablegroup)
		}
		scope := fenceScope{tablegroupID: tg.id}
		if spec.shard != "" {
			shard := cat.shardByName(tg.id, spec.shard)
			if shard == nil {
				return fencePlan{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
					"shard %q of tablegroup %q does not exist", spec.shard, spec.tablegroup)
			}
			scope.shardID = shard.id
		}
		scopes = append(scopes, resolved{scope: scope, tg: tg})
	}

	var plan fencePlan
	for _, r := range scopes {
		existing := cat.fenceAt(r.scope)
		ours := existing != nil && existing.operationID == change.operationID
		if change.lift {
			// An operation lifts only its own fences; a scope it holds no
			// fence on is already unfenced as far as it is concerned.
			if ours {
				plan.deletes = append(plan.deletes, *existing)
			}
			continue
		}
		switch {
		case existing == nil:
			plan.inserts = append(plan.inserts, r.scope)
		case !ours:
			return fencePlan{}, cat.fencedByOther(*existing)
		case existing.state == fenceStateFencing:
			plan.pending = append(plan.pending, *existing)
		}
	}
	if len(plan.inserts) == 0 && len(plan.deletes) == 0 {
		return plan, nil
	}

	if change.lift {
		// Lifting a fence, like deleting rules, must always be possible,
		// including by an operation that has finished, so its fences can be
		// cleaned up. The only hazard is a delayed unfence lifting a fence
		// raised again after the caller last read it, so the lift is checked
		// against the versions the fences it lifts were set at rather than
		// the catalog's routing version: catalog writes that did not touch
		// them do not force a retry.
		for _, f := range plan.deletes {
			if f.version > change.expectedRoutingVersion {
				return fencePlan{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
					"the fence on %s was set at routing version %d, after the expected %d",
					cat.describeFenceScope(f.scope), f.version, change.expectedRoutingVersion)
			}
		}
		return plan, nil
	}

	if cat.routingVersion != change.expectedRoutingVersion {
		return fencePlan{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"routing version is %d, expected %d", cat.routingVersion, change.expectedRoutingVersion)
	}

	if cat.operation == nil {
		return fencePlan{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "operation %s does not exist", change.operationID)
	}
	if slices.Contains(terminalOperationStates, cat.operation.state) {
		return fencePlan{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"operation %s is %s and may not change fences", change.operationID, cat.operation.state)
	}

	for _, r := range scopes {
		if r.tg.state == "dropping" {
			return fencePlan{}, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION, "tablegroup %q is being dropped", r.tg.name)
		}
		// A fence of another operation keeps every overlapping scope from
		// being fenced.
		for _, f := range cat.fences {
			if f.operationID != change.operationID && f.scope.overlaps(r.scope) {
				return fencePlan{}, cat.fencedByOther(f)
			}
		}
	}
	return plan, nil
}

// fencedByOther refuses to fence a scope that overlaps f, a fence of another
// operation.
func (cat *routingCatalog) fencedByOther(f catalogFence) error {
	return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
		"%s is fenced by operation %s, which has not finished", cat.describeFenceScope(f.scope), f.operationID)
}

// fenceShard is a shard in the scope of a fence, with the names its poolers
// are registered under in the topology.
type fenceShard struct {
	id         int64
	tablegroup string
	name       string
	state      string
}

// String names the shard for logs and errors.
func (s fenceShard) String() string { return s.tablegroup + "/" + s.name }

// scopeShards returns the shards of scope, in shard id order: its own shard,
// or every shard of its tablegroup, in any state.
func (cat *routingCatalog) scopeShards(scope fenceScope) []fenceShard {
	tg := cat.tablegroups[scope.tablegroupID]
	var out []fenceShard
	for _, s := range cat.shards {
		if s.tablegroupID != scope.tablegroupID || (scope.shardID != 0 && s.id != scope.shardID) {
			continue
		}
		out = append(out, fenceShard{id: s.id, tablegroup: tg.name, name: s.name, state: s.state})
	}
	slices.SortFunc(out, func(a, b fenceShard) int { return cmp.Compare(a.id, b.id) })
	return out
}

// fenceByID returns the fence row with id, or nil.
func (cat *routingCatalog) fenceByID(id int64) *catalogFence {
	for i := range cat.fences {
		if cat.fences[i].fenceID == id {
			return &cat.fences[i]
		}
	}
	return nil
}

// checkFenceChangeRequest checks the shape of a change, before it is resolved
// against the catalog: a valid operation id, at least one scope, each naming a
// tablegroup, and no two scopes that overlap (the same scope twice, or a whole
// tablegroup and one of its shards).
func checkFenceChangeRequest(change fenceChange) error {
	if err := checkRuleChangeRequest(routingRuleChange{operationID: change.operationID}); err != nil {
		return err
	}
	if len(change.scopes) == 0 {
		return mterrors.New(mtrpcpb.Code_INVALID_ARGUMENT, "no fence scopes")
	}
	for i, a := range change.scopes {
		if a.tablegroup == "" {
			return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "a fence scope needs a tablegroup, got %+v", a)
		}
		for _, b := range change.scopes[:i] {
			if a.tablegroup == b.tablegroup && (a.shard == "" || b.shard == "" || a.shard == b.shard) {
				return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "fence scopes %s and %s overlap", b, a)
			}
		}
	}
	return nil
}

// String names the scope for error messages.
func (s fenceScopeSpec) String() string {
	if s.shard == "" {
		return fmt.Sprintf("tablegroup %q", s.tablegroup)
	}
	return fmt.Sprintf("shard %q of tablegroup %q", s.shard, s.tablegroup)
}

// checkRuleFences checks that every rule a change inserts or removes is
// fenced on both sides by a FENCED fence of operationID:
//
//   - its source tablegroup, by a fence on the whole tablegroup or on every
//     active shard of it that overlaps the rule's target shard;
//   - its target, by a fence on the whole target tablegroup or on the target
//     shard.
//
// A table rule needs whole-tablegroup fences on both sides.
func (cat *routingCatalog) checkRuleFences(operationID string, rules ...[]routingRule) error {
	for _, set := range rules {
		for _, r := range set {
			if err := cat.checkSourceFenced(operationID, r); err != nil {
				return err
			}
			if cat.fenced(operationID, fenceScope{tablegroupID: r.toTablegroupID}) {
				continue
			}
			target := fenceScope{tablegroupID: r.toTablegroupID, shardID: r.toShardID}
			if r.scope != routingScopeTablegroup || !cat.fenced(operationID, target) {
				return cat.notFenced(operationID, target)
			}
		}
	}
	return nil
}

// checkSourceFenced checks the source side of r for checkRuleFences.
func (cat *routingCatalog) checkSourceFenced(operationID string, r routingRule) error {
	whole := fenceScope{tablegroupID: r.fromTablegroupID}
	if cat.fenced(operationID, whole) {
		return nil
	}
	if r.scope != routingScopeTablegroup {
		return cat.notFenced(operationID, whole)
	}
	target := cat.shards[r.toShardID]
	var sources []*catalogShard
	for _, s := range cat.shards {
		if s.tablegroupID == r.fromTablegroupID && s.state == shardStateActive && keyrange.Overlaps(s.keyRange, target.keyRange) {
			sources = append(sources, s)
		}
	}
	slices.SortFunc(sources, func(a, b *catalogShard) int { return cmp.Compare(a.id, b.id) })
	for _, s := range sources {
		scope := fenceScope{tablegroupID: r.fromTablegroupID, shardID: s.id}
		if !cat.fenced(operationID, scope) {
			return cat.notFenced(operationID, scope)
		}
	}
	return nil
}

// fenced reports whether operationID holds a FENCED fence on exactly scope.
func (cat *routingCatalog) fenced(operationID string, scope fenceScope) bool {
	f := cat.fenceAt(scope)
	return f != nil && f.operationID == operationID && f.state == fenceStateFenced
}

func (cat *routingCatalog) notFenced(operationID string, scope fenceScope) error {
	return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
		"%s is not fenced by operation %s; fence it with FenceScopes before changing its routing rules",
		cat.describeFenceScope(scope), operationID)
}

// fenceAt returns the fence row at exactly scope, or nil.
func (cat *routingCatalog) fenceAt(scope fenceScope) *catalogFence {
	for i := range cat.fences {
		if cat.fences[i].scope == scope {
			return &cat.fences[i]
		}
	}
	return nil
}

// describeFenceScope names scope for error messages.
func (cat *routingCatalog) describeFenceScope(scope fenceScope) string {
	desc := fmt.Sprintf("tablegroup %q", cat.tablegroups[scope.tablegroupID].name)
	if s, ok := cat.shards[scope.shardID]; ok {
		desc = fmt.Sprintf("shard %q of %s", s.name, desc)
	}
	return desc
}

// readFences returns every fence, in fence_id order.
func readFences(ctx context.Context, tx executor.InternalTx) ([]catalogFence, error) {
	result, err := tx.Query(ctx, selectFencesSQL)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read admission fences")
	}
	fences := make([]catalogFence, 0, len(result.Rows))
	for _, row := range result.Rows {
		var f catalogFence
		var shard *int64
		if err := executor.ScanRow(row, &f.fenceID, &f.operationID, &f.scope.tablegroupID, &shard,
			&f.state, &f.version); err != nil {
			return nil, mterrors.Wrap(err, "failed to read admission fence")
		}
		f.scope.shardID = derefID(shard)
		fences = append(fences, f)
	}
	return fences, nil
}

// checkDroppingTableGroupUnfenced refuses, in finishDropTableGroup's
// transaction, to delete a dropping tablegroup that is still fenced: the
// fence's operation may still be changing its routing, so the drop fails with
// FAILED_PRECONDITION and stays pending until the operation lifts the fence or
// finishes, which deletes it.
func checkDroppingTableGroupUnfenced(ctx context.Context, tx executor.InternalTx, name string, tablegroupID int64) error {
	res, err := tx.QueryArgs(ctx, droppingTableGroupFenceHolderSQL, tablegroupID, tableGroupStateDropping)
	if err != nil {
		return mterrors.Wrap(err, "failed to read admission fences")
	}
	if len(res.Rows) == 0 {
		return nil
	}
	var holder string
	if err := executor.ScanRow(res.Rows[0], &holder); err != nil {
		return mterrors.Wrap(err, "failed to read admission fence")
	}
	return mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
		"tablegroup %q is fenced by operation %s, which has not finished", name, holder)
}

// deleteOperationFences deletes every fence of operationID, in the
// transaction of a catalog write that finishes the operation: a finished
// operation holds no fence (see the file comment). The fences are in the
// snapshot, so the write is a routing change.
func deleteOperationFences(ctx context.Context, tx executor.InternalTx, operationID string) error {
	if _, err := tx.QueryArgs(ctx, deleteOperationFencesSQL, operationID); err != nil {
		return mterrors.Wrapf(err, "failed to delete the admission fences of operation %s", operationID)
	}
	return nil
}
