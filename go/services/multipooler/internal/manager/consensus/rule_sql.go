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

package consensus

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	"github.com/multigres/multigres/go/common/timeouts"
	"github.com/multigres/multigres/go/common/topoclient"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/tools/telemetry"
)

// CreateRuleTables creates multigres.current_rule and multigres.rule_history if
// they do not already exist, then inserts the initial row for the default
// shard. It is idempotent and safe to call multiple times.
//
// current_rule holds a single row per shard representing the current cluster rule.
// It is used as a locking target (SELECT FOR UPDATE) to serialise concurrent
// writes; rule_history provides the append-only audit log.
//
// The initial row is written at RuleNumber{0,1} rather than the zero value
// {0,0}: proto3 cannot distinguish an unset ShardRule from one explicitly
// written with all-zero fields, so {0,0} is reserved codebase-wide as the
// "no rule recorded" sentinel (see ruleNumberIsUnset) and must never be a
// real rule number. {0,1} means "no leader has been elected yet" while still
// being an unambiguous, real rule. policy is written into the initial row so
// all subsequent rule reads have a non-nil DurabilityPolicy; operations that
// do not change the policy (e.g. Promote) carry it forward via COALESCE in
// UpdateRule.
//
// bootstrapID becomes the initial row's coordinator_id. The pooler that
// initializes the schema acts as the coordinator for the initial row —
// analogous to how a pooler is the coordinator for leader-led rule changes.
func (rs *ruleStore) CreateRuleTables(ctx context.Context, policy *clustermetadatapb.DurabilityPolicy, bootstrapID *clustermetadatapb.ID) error {
	if policy == nil {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "durability policy required to initialize rule tables")
	}
	if policy.QuorumType == clustermetadatapb.QuorumType_QUORUM_TYPE_UNKNOWN || policy.RequiredCount <= 0 {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT,
			"invalid durability policy: quorum_type=%v required_count=%d", policy.QuorumType, policy.RequiredCount)
	}
	if bootstrapID == nil {
		return mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "bootstrapID is required to initialize rule tables")
	}

	execCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	// TODO: consider two more proposal columns, so that a stuck proposal can be finished as it
	// was meant to be. Existing clusters would need a migration, and NULL must mean "unknown".
	//   - its coordinator, which only rule_history records today;
	//   - whether it skips the outgoing quorum (externally certified). Without this, finishing
	//     it can wait forever for an outgoing cohort that is gone, or empty at bootstrap.
	if _, err := rs.queryService.QueryAdmin(execCtx, `CREATE TABLE multigres.current_rule (
		shard_id                           BYTEA PRIMARY KEY,
		decision_coordinator_term          BIGINT NOT NULL,
		decision_leader_subterm            BIGINT NOT NULL,
		leader_id                          TEXT,
		coordinator_id                     TEXT NOT NULL,
		cohort_members                     TEXT[] NOT NULL,
		durability_policy_name             TEXT NOT NULL,
		durability_quorum_type             TEXT NOT NULL,
		durability_required_count          INT NOT NULL,
		created_at                         TIMESTAMPTZ NOT NULL,
		proposal_coordinator_term          BIGINT,
		proposal_leader_subterm            BIGINT,
		proposal_leader_id                 TEXT,
		proposal_cohort_members            TEXT[],
		proposal_durability_policy_name    TEXT,
		proposal_durability_quorum_type    TEXT,
		proposal_durability_required_count INT,
		proposal_created_at                TIMESTAMPTZ
	)`); err != nil {
		return mterrors.Wrap(err, "failed to create current_rule table")
	}

	if _, err := rs.queryService.QueryAdminArgs(execCtx, `
		INSERT INTO multigres.current_rule
		  (shard_id, decision_coordinator_term, decision_leader_subterm, coordinator_id, cohort_members,
		   durability_policy_name, durability_quorum_type, durability_required_count, created_at)
		VALUES ($1, 0, 1, $2, '{}', $3, $4, $5, now())`,
		[]byte("0"), topoclient.ClusterIDString(bootstrapID), policy.PolicyName, policy.QuorumType.String(), int64(policy.RequiredCount)); err != nil {
		return mterrors.Wrap(err, "failed to initialize current_rule")
	}

	// Each row records a cluster state change (promotion, cohort membership, durability policy).
	// The composite primary key (coordinator_term, leader_subterm) uniquely identifies each rule;
	// leader_subterm is assigned by the application as MAX(leader_subterm)+1 within a coordinator_term.
	//
	// Unlike current_rule, rule_history has no proposal_* columns: a row never needs decision
	// and proposal fields simultaneously, since it's one row per rule number whose lifecycle is
	// tracked by decided instead of by which column group is populated. decided starts false
	// when a proposal is first written and is later UPDATEd to true once confirmed, rather than
	// getting a second row.
	if _, err := rs.queryService.QueryAdmin(execCtx, `CREATE TABLE multigres.rule_history (
		coordinator_term          BIGINT NOT NULL,
		leader_subterm            BIGINT NOT NULL,
		event_type                TEXT NOT NULL,
		leader_id                 TEXT,
		coordinator_id            TEXT NOT NULL,
		wal_position              TEXT,
		accepted_members          TEXT[],
		reason                    TEXT NOT NULL,
		cohort_members            TEXT[] NOT NULL,
		durability_policy_name    TEXT NOT NULL,
		durability_quorum_type    TEXT NOT NULL,
		durability_required_count INT NOT NULL,
		operation                 TEXT,
		decided                   BOOLEAN NOT NULL,
		created_at                TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (coordinator_term, leader_subterm)
	)`); err != nil {
		return mterrors.Wrap(err, "failed to create rule_history table")
	}

	return nil
}

// errRuleConflict is returned by UpdateRule when a compare-and-swap check fails:
// either WithPreviousRule's explicit version check did not match, or a concurrent
// write changed the rule between our read and our write.
var errRuleConflict = errors.New("rule conflict: current rule version changed since last read")

// readCurrentRule reads the current_rule row for the default shard. If forUpdate
// is true, appends FOR UPDATE NOWAIT to acquire a row-level lock; the NOWAIT
// clause causes an immediate error if the row is already locked rather than
// blocking, so callers never wait indefinitely. On a standby this must be false
// since the node is read-only. Returns an error when the sentinel row is missing
// (tables not initialized) or when postgres is unreachable.
//
// The caller is responsible for adding an appropriate context timeout.
func (rs *ruleStore) readCurrentRule(ctx context.Context, forUpdate bool) (*clustermetadatapb.PoolerPosition, error) {
	query := `
		SELECT decision_coordinator_term, decision_leader_subterm, leader_id, coordinator_id, cohort_members,
		       durability_policy_name, durability_quorum_type, durability_required_count,
		       created_at,
		       proposal_coordinator_term, proposal_leader_subterm, proposal_leader_id,
		       proposal_cohort_members, proposal_durability_policy_name,
		       proposal_durability_quorum_type, proposal_durability_required_count,
		       proposal_created_at,
		       CASE
		         WHEN pg_is_in_recovery()
		           THEN COALESCE(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn(), '0/0'::pg_lsn)
		         ELSE pg_current_wal_lsn()
		       END::text AS current_lsn
		FROM multigres.current_rule
		WHERE shard_id = $1`

	var result *sqltypes.Result
	var err error
	if forUpdate {
		// Load-bearing, not just a raw-SQL tripwire: proves a prior
		// action-lock holder's write transaction has actually ended on
		// postgres, even after that holder's own context timed out (see
		// WithPriorRuleWritesDrained).
		result, err = rs.wrapInRollback(ctx, query+" FOR UPDATE NOWAIT", []byte("0"))
	} else {
		result, err = rs.queryService.QueryAdminArgs(ctx, query, []byte("0"))
	}
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to read current_rule")
	}
	if len(result.StructuredRows()) == 0 {
		return nil, mterrors.Errorf(mtrpcpb.Code_INTERNAL, "current_rule initial row missing for shard 0: tables may not be initialized")
	}

	var decision, proposal unvalidatedRuleRow
	var coordinatorIDStr *string
	var lsn string
	if err := executor.ScanRow(result.StructuredRows()[0],
		&decision.coordinatorTerm,
		&decision.leaderSubterm,
		&decision.leaderIDStr,
		&coordinatorIDStr,
		&decision.cohortNames,
		&decision.durabilityPolicyName,
		&decision.durabilityQuorumType,
		&decision.durabilityRequiredCount,
		&decision.createdAt,
		&proposal.coordinatorTerm,
		&proposal.leaderSubterm,
		&proposal.leaderIDStr,
		&proposal.cohortNames,
		&proposal.durabilityPolicyName,
		&proposal.durabilityQuorumType,
		&proposal.durabilityRequiredCount,
		&proposal.createdAt,
		&lsn,
	); err != nil {
		return nil, mterrors.Wrap(err, "failed to scan current_rule")
	}

	var coordinatorIDStrVal string
	if coordinatorIDStr != nil {
		coordinatorIDStrVal = *coordinatorIDStr
	}
	pos, err := buildPoolerPosition(decision, coordinatorIDStrVal, proposal, lsn)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to parse current_rule")
	}
	return pos, nil
}

// wrapInRollback runs query in its own transaction and always rolls back, so
// its implicit write (if any) never waits on synchronous_commit — only
// COMMIT does. Useful for a statement whose WAL-logged side effect doesn't
// need to persist, like SELECT ... FOR UPDATE NOWAIT.
//
// Uses an explicit transaction rather than a "BEGIN; ...; ROLLBACK;" string:
// a NOWAIT lock conflict is the expected case here, and it would abort the
// transaction and skip the remaining statements — including the trailing
// ROLLBACK — leaving the connection idle-in-a-failed-transaction. The
// deferred Rollback below always runs regardless of how the query failed.
//
// Uses BeginAdmin, not Begin: this touches the locked-down multigres schema.
//
// Untested: the synchronous_commit stall this avoids only reproduces against
// real postgres with synchronous_standby_names set to an unreachable
// standby, which the existing rule_store_pg_test.go harness doesn't yet set
// up. The NOWAIT-fails-fast behavior is covered by
// TestRuleStorePG_*_FailsWhenRuleIsLocked; the stall-avoidance itself isn't.
func (rs *ruleStore) wrapInRollback(ctx context.Context, query string, args ...any) (*sqltypes.Result, error) {
	tx, err := rs.queryService.BeginAdmin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	return tx.QueryArgs(ctx, query, args...)
}

// ruleProposalWriteParams holds the resolved values for writeRuleProposal's
// propose write. All fields are pre-resolved by UpdateRule (defaults applied,
// IDs converted to app names, etc.) — this struct is just a wide argument
// list.
type ruleProposalWriteParams struct {
	casTerm, casSubterm int64
	newTerm, newSubterm int64
	newLeaderStr        string
	newCohort           []string
	dpName              string
	dpQuorumType        string
	dpRequiredCount     int64
	createdAt           time.Time
	eventType           string
	walPosition         string
	operation           string
	reason              string
	acceptedMembers     []string
	coordinatorIDStr    string
	isPromotion         bool
}

// newRuleProposalWriteParams converts a rule change to SQL parameters. The write replaces the
// rule numbered current, which must still be the decision by then.
func newRuleProposalWriteParams(update *RuleUpdateBuilder, current, next ruleNumber, values newRuleValues) (ruleProposalWriteParams, error) {
	var leaderStr string
	if values.leader != nil {
		pid, err := NewReplicaID(values.leader)
		if err != nil {
			return ruleProposalWriteParams{}, mterrors.Wrap(err, "invalid leader ID")
		}
		leaderStr = pid.appName
	}

	cohortPIDs, err := ToReplicaIDs(values.cohort)
	if err != nil {
		return ruleProposalWriteParams{}, mterrors.Wrap(err, "invalid cohort member ID")
	}
	cohort := ReplicaIDsToAppNames(cohortPIDs)
	if cohort == nil {
		cohort = []string{}
	}

	var accepted []string
	if len(update.acceptedMembers) > 0 {
		pids, err := ToReplicaIDs(update.acceptedMembers)
		if err != nil {
			return ruleProposalWriteParams{}, mterrors.Wrap(err, "invalid accepted member ID")
		}
		accepted = ReplicaIDsToAppNames(pids)
	}

	return ruleProposalWriteParams{
		casTerm:          current.coordinatorTerm,
		casSubterm:       current.leaderSubterm,
		newTerm:          next.coordinatorTerm,
		newSubterm:       next.leaderSubterm,
		newLeaderStr:     leaderStr,
		newCohort:        cohort,
		dpName:           values.durabilityPolicy.PolicyName,
		dpQuorumType:     values.durabilityPolicy.QuorumType.String(),
		dpRequiredCount:  int64(values.durabilityPolicy.RequiredCount),
		createdAt:        update.createdAt,
		eventType:        update.eventType,
		walPosition:      update.walPosition,
		operation:        update.operation,
		reason:           update.reason,
		acceptedMembers:  accepted,
		coordinatorIDStr: topoclient.ClusterIDString(update.coordinatorID),
		isPromotion:      update.promotionHook != nil,
	}, nil
}

// writeRuleProposal performs the propose step of a rule write: it writes the
// proposal (not the decision) to current_rule and inserts the matching
// decided=false rule_history row. Writing the proposal first means a crash
// or a context timeout between this commit and the finalize step
// (decideProposalOnceDurable) leaves a durably observable trace
// (Position.Proposal, and a decided=false rule_history row) instead of the
// change being silently lost or a fresh coordinator having no record of it
// to discover and recover from.
//
// This write blocks until a sync-standby WAL ack arrives. For promotions the
// ack only arrives after the full SetPrimary round-trip (Recruit clears all
// replication; standbys reconnect only after SetPrimary, including optional
// pg_rewind). For primary-side cohort changes standbys are already streaming
// and the ack is nearly immediate. RuleWriteTimeout covers both cases.
func (rs *ruleStore) writeRuleProposal(ctx context.Context, p ruleProposalWriteParams) error {
	rs.quorum.forget()

	execCtx, cancel := context.WithTimeout(ctx, timeouts.RuleWriteTimeout)
	defer cancel()

	if p.isPromotion {
		var ackSpan trace.Span
		execCtx, ackSpan = telemetry.Tracer().Start(execCtx, "consensus/standby-ack",
			trace.WithAttributes(attribute.Bool("is_promotion", true)))
		defer ackSpan.End()
	}

	result, err := rs.queryService.QueryAdminArgs(execCtx, `
		WITH
		  params AS (
		    -- Name all query parameters once so the rest of the CTE references them by name.
		    SELECT $1::bytea        AS shard_id,
		           $2::bigint       AS cas_term,
		           $3::bigint       AS cas_subterm,
		           $4::bigint       AS new_term,
		           $5::bigint       AS new_subterm,
		           NULLIF($6, '')   AS new_leader_id,
		           $7::text[]       AS new_cohort,
		           $8::text         AS dp_name,
		           $9::text         AS dp_quorum_type,
		           $10::bigint      AS dp_required_count,
		           $11::timestamptz AS created_at,
		           $12::text        AS event_type,
		           NULLIF($13, '')  AS wal_position,
		           NULLIF($14, '')  AS operation,
		           $15::text        AS reason,
		           $16::text[]      AS accepted_members,
		           $17::text        AS new_coordinator_id
		  ),
		  locked AS (
		    -- NOWAIT returns an error immediately if another transaction holds the row lock
		    -- rather than blocking; callers that see an error should retry.
		    -- CAS: only proceed if the decision we read hasn't changed since we
		    -- read it. Always decision, never proposal: propagation above
		    -- (unconditionally, in every mode) finalizes any undecided position
		    -- before this write ever runs, so the row we're CASing against here
		    -- is always already decided.
		    SELECT current_rule.shard_id
		    FROM multigres.current_rule, params
		    WHERE current_rule.shard_id = params.shard_id
		      AND decision_coordinator_term = params.cas_term
		      AND decision_leader_subterm   = params.cas_subterm
		    FOR UPDATE NOWAIT
		  ),
		  updated AS (
		    UPDATE multigres.current_rule
		    SET proposal_coordinator_term          = params.new_term,
		        proposal_leader_subterm            = params.new_subterm,
		        proposal_leader_id                 = params.new_leader_id,
		        proposal_cohort_members            = params.new_cohort,
		        proposal_durability_policy_name    = params.dp_name,
		        proposal_durability_quorum_type    = params.dp_quorum_type,
		        proposal_durability_required_count = params.dp_required_count,
		        proposal_created_at                = params.created_at
		    FROM locked, params
		    WHERE current_rule.shard_id = params.shard_id
		    -- The decision_*/leader_id/coordinator_id/etc. columns below are
		    -- unchanged by this UPDATE (only proposal_* is SET above) — returned
		    -- anyway so the caller can build the full resulting PoolerPosition
		    -- (decision + proposal + a fresh current_lsn) from one round trip,
		    -- rather than reusing a pre-write LSN that's already stale by the
		    -- time this write commits.
		    RETURNING decision_coordinator_term, decision_leader_subterm, leader_id, coordinator_id,
		              cohort_members, durability_policy_name, durability_quorum_type,
		              durability_required_count, current_rule.created_at,
		              proposal_coordinator_term, proposal_leader_subterm, proposal_leader_id,
		              proposal_cohort_members, proposal_durability_policy_name,
		              proposal_durability_quorum_type, proposal_durability_required_count,
		              proposal_created_at
		  ),
		  inserted AS (
		    -- decided starts false: this proposal isn't the decision yet. The
		    -- finalize step (decideProposalOnceDurable) UPDATEs this exact row to decided=true rather
		    -- than inserting a second one — one row per rule number, always.
		    INSERT INTO multigres.rule_history
		      (coordinator_term, leader_subterm, event_type, leader_id, coordinator_id,
		       wal_position, operation, reason, cohort_members, accepted_members,
		       durability_policy_name, durability_quorum_type, durability_required_count,
		       decided, created_at)
		    SELECT params.new_term, params.new_subterm, params.event_type, params.new_leader_id,
		           params.new_coordinator_id, params.wal_position, params.operation, params.reason,
		           params.new_cohort, params.accepted_members,
		           params.dp_name, params.dp_quorum_type, params.dp_required_count,
		           false, params.created_at
		    FROM updated, params
		    RETURNING coordinator_term
		  )
		-- Cross-joining inserted ensures a zero-row history insert (a bug) also returns zero
		-- rows here, causing the caller to surface an error rather than silently succeeding.
		SELECT updated.decision_coordinator_term, updated.decision_leader_subterm,
		       updated.leader_id, updated.coordinator_id, updated.cohort_members,
		       updated.durability_policy_name, updated.durability_quorum_type,
		       updated.durability_required_count, updated.created_at,
		       updated.proposal_coordinator_term, updated.proposal_leader_subterm,
		       updated.proposal_leader_id, updated.proposal_cohort_members,
		       updated.proposal_durability_policy_name, updated.proposal_durability_quorum_type,
		       updated.proposal_durability_required_count, updated.proposal_created_at,
		       CASE
		         WHEN pg_is_in_recovery()
		           THEN COALESCE(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn(), '0/0'::pg_lsn)
		         ELSE pg_current_wal_lsn()
		       END::text AS current_lsn
		FROM updated, inserted`,
		[]byte("0"), // shard_id
		p.casTerm,
		p.casSubterm,
		p.newTerm,
		p.newSubterm,
		p.newLeaderStr,
		p.newCohort,
		p.dpName,
		p.dpQuorumType,
		p.dpRequiredCount,
		p.createdAt,
		p.eventType,
		p.walPosition,
		p.operation,
		p.reason,
		p.acceptedMembers,
		p.coordinatorIDStr,
	)
	if err != nil {
		return mterrors.Wrap(err, "failed to write rule proposal")
	}

	// Zero rows means either the CAS check failed (concurrent write between our read
	// and write) or the shard row is missing (should never happen after initialisation).
	if len(result.StructuredRows()) == 0 {
		return errRuleConflict
	}

	var proposalWriteDecision, proposalWriteProposal unvalidatedRuleRow
	var proposalWriteCoordinatorIDStr, proposalWriteLSN string
	if err := executor.ScanSingleRow(result,
		&proposalWriteDecision.coordinatorTerm,
		&proposalWriteDecision.leaderSubterm,
		&proposalWriteDecision.leaderIDStr,
		&proposalWriteCoordinatorIDStr,
		&proposalWriteDecision.cohortNames,
		&proposalWriteDecision.durabilityPolicyName,
		&proposalWriteDecision.durabilityQuorumType,
		&proposalWriteDecision.durabilityRequiredCount,
		&proposalWriteDecision.createdAt,
		&proposalWriteProposal.coordinatorTerm,
		&proposalWriteProposal.leaderSubterm,
		&proposalWriteProposal.leaderIDStr,
		&proposalWriteProposal.cohortNames,
		&proposalWriteProposal.durabilityPolicyName,
		&proposalWriteProposal.durabilityQuorumType,
		&proposalWriteProposal.durabilityRequiredCount,
		&proposalWriteProposal.createdAt,
		&proposalWriteLSN,
	); err != nil {
		return mterrors.Wrap(err, "failed to scan written rule proposal")
	}

	pos, err := buildPoolerPosition(
		proposalWriteDecision, proposalWriteCoordinatorIDStr, proposalWriteProposal, proposalWriteLSN,
	)
	if err != nil {
		return mterrors.Wrap(err, "failed to parse proposal row into memory")
	}

	// Cache immediately: it's now durable (this write blocked on the
	// sync-standby ack), so a reader must be able to observe it even if this
	// process dies before the finalize step runs.
	rs.cacheRuleObservation(pos)
	return nil
}

// writeRuleDecision promotes the current_rule row's proposal_* columns to decision_*, clears
// proposal_*, and flips the matching rule_history row (keyed by expectedTerm/expectedSubterm)
// from decided=false to decided=true. The caller must have proved that the proposal is durable.
//
// The CAS key is the proposal itself (expectedTerm/expectedSubterm), not the
// prior decision: by the time this is called the proposal is the source of
// truth for what's being decided, and matching it also guards against a
// concurrent writer having raced in since the proposal was written.
func (rs *ruleStore) writeRuleDecision(
	ctx context.Context,
	expectedTerm, expectedSubterm int64,
	coordinatorIDStr string,
	createdAt time.Time,
) (*clustermetadatapb.PoolerPosition, error) {
	execCtx, cancel := context.WithTimeout(ctx, timeouts.RuleWriteTimeout)
	defer cancel()

	result, err := rs.queryService.QueryAdminArgs(execCtx, `
		WITH
		  params AS (
		    SELECT $1::bytea       AS shard_id,
		           $2::bigint      AS expected_term,
		           $3::bigint      AS expected_subterm,
		           $4::text        AS new_coordinator_id,
		           $5::timestamptz AS created_at
		  ),
		  locked AS (
		    -- NOWAIT returns an error immediately if another transaction holds the row lock
		    -- rather than blocking; callers that see an error should retry.
		    -- CAS: only proceed if the pending proposal is exactly the one we expect.
		    SELECT current_rule.shard_id
		    FROM multigres.current_rule, params
		    WHERE current_rule.shard_id     = params.shard_id
		      AND proposal_coordinator_term = params.expected_term
		      AND proposal_leader_subterm   = params.expected_subterm
		    FOR UPDATE NOWAIT
		  ),
		  updated AS (
		    UPDATE multigres.current_rule
		    SET decision_coordinator_term        = proposal_coordinator_term,
		        decision_leader_subterm          = proposal_leader_subterm,
		        leader_id                        = proposal_leader_id,
		        coordinator_id                   = params.new_coordinator_id,
		        cohort_members                   = proposal_cohort_members,
		        durability_policy_name           = proposal_durability_policy_name,
		        durability_quorum_type           = proposal_durability_quorum_type,
		        durability_required_count        = proposal_durability_required_count,
		        created_at                       = params.created_at,
		        proposal_coordinator_term          = NULL,
		        proposal_leader_subterm            = NULL,
		        proposal_leader_id                 = NULL,
		        proposal_cohort_members            = NULL,
		        proposal_durability_policy_name    = NULL,
		        proposal_durability_quorum_type    = NULL,
		        proposal_durability_required_count = NULL,
		        proposal_created_at                = NULL
		    FROM locked, params
		    WHERE current_rule.shard_id = params.shard_id
		    RETURNING decision_coordinator_term, decision_leader_subterm, leader_id, coordinator_id, cohort_members,
		              durability_policy_name, durability_quorum_type, durability_required_count,
		              params.created_at
		  ),
		  history_updated AS (
		    UPDATE multigres.rule_history
		    SET decided = true
		    FROM params
		    WHERE rule_history.coordinator_term = params.expected_term
		      AND rule_history.leader_subterm   = params.expected_subterm
		    RETURNING coordinator_term
		  )
		-- Cross-joining history_updated ensures a missing history row (a bug) also
		-- returns zero rows here, causing the caller to surface an error rather than
		-- silently succeeding.
		SELECT updated.decision_coordinator_term, updated.decision_leader_subterm,
		       updated.leader_id, updated.coordinator_id, updated.cohort_members,
		       updated.durability_policy_name, updated.durability_quorum_type,
		       updated.durability_required_count,
		       updated.created_at,
		       CASE
		         WHEN pg_is_in_recovery()
		           THEN COALESCE(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn(), '0/0'::pg_lsn)
		         ELSE pg_current_wal_lsn()
		       END::text AS current_lsn
		FROM updated, history_updated`,
		[]byte("0"), // shard_id
		expectedTerm,
		expectedSubterm,
		coordinatorIDStr,
		createdAt,
	)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to promote rule proposal to decision")
	}

	// Zero rows means either the CAS check failed (the expected proposal is no
	// longer there — a concurrent writer raced in) or the shard row is missing
	// (should never happen after initialisation).
	if len(result.StructuredRows()) == 0 {
		return nil, errRuleConflict
	}

	var decision unvalidatedRuleRow
	var coordinatorIDStrResult string
	var lsn string
	if err := executor.ScanSingleRow(result,
		&decision.coordinatorTerm,
		&decision.leaderSubterm,
		&decision.leaderIDStr,
		&coordinatorIDStrResult,
		&decision.cohortNames,
		&decision.durabilityPolicyName,
		&decision.durabilityQuorumType,
		&decision.durabilityRequiredCount,
		&decision.createdAt,
		&lsn,
	); err != nil {
		return nil, mterrors.Wrap(err, "failed to scan written rule position")
	}

	// Marking a decision always clears the proposal it came from.
	pos, err := buildPoolerPosition(decision, coordinatorIDStrResult, unvalidatedRuleRow{}, lsn)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to parse written rule position")
	}
	rs.cacheRuleObservation(pos)
	return pos, nil
}

// writeAndAwaitQuorum performs a no-op write to the stuck proposal's own row, under whatever
// synchronous_standby_names policy the caller has already applied. Its purpose is to wait for
// that policy's standbys, which on a promotion may still be reconnecting. A successful COMMIT
// is not proof that they acknowledged it, so decideProposalOnceDurable checks what they hold.
func (rs *ruleStore) writeAndAwaitQuorum(ctx context.Context, expectedTerm, expectedSubterm int64) error {
	execCtx, cancel := context.WithTimeout(ctx, timeouts.RuleWriteTimeout)
	defer cancel()

	result, err := rs.queryService.QueryAdminArgs(execCtx, `
		WITH
		  params AS (
		    SELECT $1::bytea  AS shard_id,
		           $2::bigint AS expected_term,
		           $3::bigint AS expected_subterm
		  ),
		  locked AS (
		    -- NOWAIT returns an error immediately if another transaction holds the row lock
		    -- rather than blocking; callers that see an error should retry.
		    SELECT current_rule.shard_id
		    FROM multigres.current_rule, params
		    WHERE current_rule.shard_id      = params.shard_id
		      AND proposal_coordinator_term = params.expected_term
		      AND proposal_leader_subterm   = params.expected_subterm
		    FOR UPDATE NOWAIT
		  )
		UPDATE multigres.current_rule
		SET proposal_created_at = proposal_created_at
		FROM locked
		WHERE current_rule.shard_id = locked.shard_id
		RETURNING 1`,
		[]byte("0"), // shard_id
		expectedTerm,
		expectedSubterm)
	if err != nil {
		return mterrors.Wrap(err, "the no-op write to the proposal failed")
	}

	// Zero rows means the expected proposal is no longer there — a concurrent
	// writer raced in since it was read.
	if len(result.StructuredRows()) == 0 {
		return errRuleConflict
	}
	return nil
}

// queryRuleHistory returns the most recent rule history records in descending
// order by (coordinator_term, leader_subterm). Returns at most limit records.
func (rs *ruleStore) queryRuleHistory(ctx context.Context, limit int) ([]ruleHistoryRecord, error) {
	queryCtx, cancel := context.WithTimeout(ctx, timeouts.RuleReadTimeout)
	defer cancel()

	result, err := rs.queryService.QueryAdminArgs(queryCtx, `
		SELECT coordinator_term, leader_subterm, event_type, leader_id, coordinator_id,
		       wal_position, operation, reason, cohort_members, accepted_members,
		       durability_policy_name, durability_quorum_type, durability_required_count,
		       decided, created_at
		FROM multigres.rule_history
		ORDER BY coordinator_term DESC, leader_subterm DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, mterrors.Wrap(err, "failed to query rule_history")
	}

	records := make([]ruleHistoryRecord, 0, len(result.StructuredRows()))
	for _, row := range result.StructuredRows() {
		var rec ruleHistoryRecord
		var leaderIDStr *string
		var cohortNames, acceptedNames []string
		var durabilityRequiredCount int64
		if err := executor.ScanRow(row,
			&rec.CoordinatorTerm,
			&rec.LeaderSubterm,
			&rec.EventType,
			&leaderIDStr,
			&rec.CoordinatorID,
			&rec.WALPosition,
			&rec.Operation,
			&rec.Reason,
			&cohortNames,
			&acceptedNames,
			&rec.DurabilityPolicyName,
			&rec.DurabilityQuorumType,
			&durabilityRequiredCount,
			&rec.Decided,
			&rec.CreatedAt,
		); err != nil {
			return nil, mterrors.Wrap(err, "failed to parse rule_history row")
		}
		rec.DurabilityRequiredCount = int32(durabilityRequiredCount)
		if err := scanRuleHistoryRow(&rec, leaderIDStr, cohortNames, acceptedNames); err != nil {
			return nil, mterrors.Wrap(err, "failed to parse rule_history row")
		}
		records = append(records, rec)
	}
	return records, nil
}
