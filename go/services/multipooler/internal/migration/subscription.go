// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package migration

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// SubscriptionStatus is the derived view of a subscription's progress, read live
// from pg_subscription_rel and pg_stat_subscription (never persisted).
type SubscriptionStatus struct {
	TotalRelations int64
	ReadyRelations int64
	CaughtUp       bool
	ReceivedLSN    string
	LatestEndLSN   string
	// LagBytes / LagSeconds are the live replication lag measured on the current
	// publisher (source in IMPORT, target in EXPORT). They are NOT filled by
	// SubscriptionStatus (which is purely subscription-derived); Coordinator.liveStatus
	// populates them best-effort via ReplicationLag so the projection can surface them.
	LagBytes   uint64
	LagSeconds float64
}

// deriveCaughtUp is shared by the source- and target-side readers so the
// readiness definition cannot drift between them.
func (st *SubscriptionStatus) deriveCaughtUp() bool {
	return st.TotalRelations > 0 && st.ReadyRelations == st.TotalRelations
}

// scanRow fills st from one subscriptionStatusSQL row. The two readers reach
// Postgres through different layers (admin pool, source pgx conn) but select
// the same columns, so the destination list lives here next to the query
// rather than in each of them.
func (st *SubscriptionStatus) scanRow(scan func(dest ...any) error) error {
	if err := scan(&st.TotalRelations, &st.ReadyRelations, &st.ReceivedLSN, &st.LatestEndLSN); err != nil {
		return err
	}
	st.CaughtUp = st.deriveCaughtUp()
	return nil
}

const subscriptionStatusSQL = `SELECT count(r.*),
		        count(r.*) FILTER (WHERE r.srsubstate = 'r'),
		        coalesce(max(ss.received_lsn)::text, ''),
		        coalesce(max(ss.latest_end_lsn)::text, '')
		 FROM pg_subscription s
		 LEFT JOIN pg_subscription_rel r ON r.srsubid = s.oid
		 LEFT JOIN pg_stat_subscription ss ON ss.subid = s.oid AND ss.relid IS NULL
		 WHERE s.subname = $1`

// SubscriptionStatus reads a subscription's copy/stream progress via the admin
// pool in a single query.
//
// The per-relation counts come from pg_subscription_rel; the stream position
// comes from the main apply worker's pg_stat_subscription row (relid IS NULL —
// tablesync workers have relid set). That row is absent until the apply worker
// connects, so it is LEFT JOINed and the LSNs coalesce to the empty string.
// Because it is an aggregate with no GROUP BY, the query returns exactly one row
// even for a missing/empty subscription (zero counts, empty LSNs), so the caller
// never special-cases a missing row.
func (t *target) SubscriptionStatus(ctx context.Context, name string) (*SubscriptionStatus, error) {
	res, err := t.qs.QueryAdminArgs(ctx, subscriptionStatusSQL, name)
	if err != nil {
		return nil, fmt.Errorf("read target subscription status: %w", err)
	}
	rowScan := func(dest ...any) error { return executor.ScanSingleRow(res, dest...) }
	st := &SubscriptionStatus{}
	if err := st.scanRow(rowScan); err != nil {
		return nil, fmt.Errorf("scan target subscription status: %w", err)
	}
	return st, nil
}

// SubscriptionStatus mirrors target.SubscriptionStatus on the source side.
// The EXPORT reverse link has no phase of its own to drive off CaughtUp, but
// its callers need "attached" told apart from "attached and done copying".
func (s *source) SubscriptionStatus(name string) (*SubscriptionStatus, error) {
	row := s.conn.QueryRow(s.ctx, subscriptionStatusSQL, name)
	st := &SubscriptionStatus{}
	if err := st.scanRow(row.Scan); err != nil {
		return nil, fmt.Errorf("read source subscription status: %w", err)
	}
	return st, nil
}

// createSubscriptionSQL builds a CREATE SUBSCRIPTION statement. conninfo is a
// string literal (no bind params for utility DDL), doubly quoted — as a libpq
// conninfo by the caller and as a SQL string literal here — and must never be
// logged. When slotName is non-empty, the subscription attaches to a
// pre-existing slot (create_slot = false) instead of creating its own — used
// by the EXPORT reverse subscription, whose slot is pre-created on the target
// during the switch so it captures every post-switch write.
func createSubscriptionSQL(name, conninfo, publication string, copyData bool, slotName string) string {
	// PostgreSQL defaults subscriptions to asynchronous commits, which bypass
	// the configured physical replication quorum.
	opts := fmt.Sprintf("copy_data = %t, synchronous_commit = on", copyData)
	if slotName != "" {
		opts += ", create_slot = false, slot_name = " + ast.QuoteIdentifier(slotName)
	}
	return fmt.Sprintf(
		"CREATE SUBSCRIPTION %s CONNECTION %s PUBLICATION %s WITH (%s)",
		ast.QuoteIdentifier(name),
		ast.QuoteStringLiteral(conninfo),
		ast.QuoteIdentifier(publication),
		opts,
	)
}

// CreateSubscription creates a logical-replication subscription on the local
// Postgres. conninfo is the source DSN, evaluated by the local Postgres. Uses
// QueryAdminNoQueryText, not QueryAdmin: the statement's quoted CONNECTION
// clause carries conninfo as-is, password included, and QueryAdmin's blanket
// IncludeQueryText tracing would otherwise attach that plaintext password to
// a span as db.query.text — confirmed against the tracing layer's own
// semconv.DBQueryText call.
func (t *target) CreateSubscription(ctx context.Context, name, conninfo, publication string, copyData bool) error {
	// create_slot defaults on (slotName ""): the forward IMPORT subscription and
	// the EXPORT->IMPORT reverse subscription both make their own slot on the
	// external source they dial. Only the IMPORT->EXPORT reverse subscription,
	// which dials the target through the gateway, attaches to a pre-created slot.
	if _, err := t.qs.QueryAdminNoQueryText(ctx, createSubscriptionSQL(name, conninfo, publication, copyData, "")); err != nil {
		return fmt.Errorf("create subscription: %w", err)
	}
	return nil
}

// DropSubscription drops a subscription (releasing its slot on the source) on
// the local Postgres. Idempotent.
func (t *target) DropSubscription(ctx context.Context, name string) error {
	stmt := "DROP SUBSCRIPTION IF EXISTS " + ast.QuoteIdentifier(name)
	if _, err := t.qs.QueryAdmin(ctx, stmt); err != nil {
		return fmt.Errorf("drop subscription: %w", err)
	}
	return nil
}

// subscriptionSlotSQL reads whether a subscription ($1) is enabled and the
// name of the slot it streams from, empty when detached.
const subscriptionSlotSQL = `SELECT subenabled, coalesce(subslotname::text, '') FROM pg_subscription WHERE subname = $1`

// DetachSubscription disables a subscription on the local Postgres and
// detaches it from its slot, which stays on the publisher. A DROP
// SUBSCRIPTION of a detached subscription then changes only the local
// catalog, in one transaction. A plain DROP SUBSCRIPTION drops the remote
// slot before its transaction commits, and that drop does not roll back: a
// crash in between leaves a subscription whose slot is gone. ALTER
// SUBSCRIPTION has no IF EXISTS, so it reads the subscription first; a
// missing one is not an error. Neither statement dials the publisher.
func (t *target) DetachSubscription(ctx context.Context, name string) error {
	enabled, slot, exists, err := t.subscriptionSlot(ctx, name)
	if err != nil || !exists {
		return err
	}
	q := ast.QuoteIdentifier(name)
	if enabled {
		if _, err := t.qs.QueryAdmin(ctx, "ALTER SUBSCRIPTION "+q+" DISABLE"); err != nil {
			return fmt.Errorf("disable subscription: %w", err)
		}
	}
	if slot != "" {
		if _, err := t.qs.QueryAdmin(ctx, "ALTER SUBSCRIPTION "+q+" SET (slot_name = NONE)"); err != nil {
			return fmt.Errorf("detach subscription from its slot: %w", err)
		}
	}
	return nil
}

// ReattachSubscription undoes DetachSubscription: it attaches the
// subscription to slot again and enables it. It resumes from the slot and
// the subscription's origin, so nothing the publisher wrote is lost. A
// missing subscription is not an error.
func (t *target) ReattachSubscription(ctx context.Context, name, slot string) error {
	enabled, attached, exists, err := t.subscriptionSlot(ctx, name)
	if err != nil || !exists {
		return err
	}
	q := ast.QuoteIdentifier(name)
	if attached == "" {
		if _, err := t.qs.QueryAdmin(ctx, "ALTER SUBSCRIPTION "+q+" SET (slot_name = "+ast.QuoteStringLiteral(slot)+")"); err != nil {
			return fmt.Errorf("attach subscription to its slot: %w", err)
		}
	}
	if !enabled {
		if _, err := t.qs.QueryAdmin(ctx, "ALTER SUBSCRIPTION "+q+" ENABLE"); err != nil {
			return fmt.Errorf("enable subscription: %w", err)
		}
	}
	return nil
}

func (t *target) subscriptionSlot(ctx context.Context, name string) (enabled bool, slot string, exists bool, err error) {
	res, err := t.qs.QueryAdminArgs(ctx, subscriptionSlotSQL, name)
	if err != nil {
		return false, "", false, fmt.Errorf("read subscription: %w", err)
	}
	if res == nil || len(res.Rows) == 0 {
		return false, "", false, nil
	}
	if err := executor.ScanSingleRow(res, &enabled, &slot); err != nil {
		return false, "", false, fmt.Errorf("read subscription: %w", err)
	}
	return enabled, slot, true, nil
}

// ApplyProgress is how far a subscription's apply worker has received and
// durably applied the publisher's stream.
type ApplyProgress struct {
	OriginRemoteLSN string
	OriginLocalLSN  string
	ReceivedLSN     string
	LatestEndLSN    string
}

const applyProgressSQL = `SELECT coalesce(os.remote_lsn::text, ''),
		coalesce(os.local_lsn::text, ''),
		coalesce(ss.received_lsn::text, ''),
		coalesce(ss.latest_end_lsn::text, '')
	FROM pg_subscription s
	LEFT JOIN pg_replication_origin_status os ON os.external_id = 'pg_' || s.oid::text
	LEFT JOIN pg_stat_subscription ss ON ss.subid = s.oid AND ss.relid IS NULL
	WHERE s.subname = $1`

// ApplyProgress reads the subscription's replication-origin position
// (OriginRemoteLSN is the last publisher LSN whose commit was applied here)
// next to the apply worker's received position. Diagnostic only; an absent
// subscription yields the zero value.
func (t *target) ApplyProgress(ctx context.Context, name string) (*ApplyProgress, error) {
	res, err := t.qs.QueryAdminArgs(ctx, applyProgressSQL, name)
	if err != nil {
		return nil, fmt.Errorf("read subscription apply progress: %w", err)
	}
	p := &ApplyProgress{}
	if res == nil || len(res.Rows) == 0 {
		return p, nil
	}
	if err := executor.ScanSingleRow(res, &p.OriginRemoteLSN, &p.OriginLocalLSN, &p.ReceivedLSN, &p.LatestEndLSN); err != nil {
		return nil, fmt.Errorf("scan subscription apply progress: %w", err)
	}
	return p, nil
}

// SubscriptionExists reports whether a subscription with the given name exists on
// the local Postgres. Used to make the direction switch idempotent on resume.
func (t *target) SubscriptionExists(ctx context.Context, name string) (bool, error) {
	return t.existsCount(ctx, "SELECT count(*) FROM pg_subscription WHERE subname = $1", name)
}

// CreateSubscription creates a subscription on the source (EXPORT direction:
// the source is the subscriber, replicating from the target). Requires a
// superuser DSN, or on PostgreSQL 16+ pg_create_subscription. slotName is
// non-empty for the IMPORT->EXPORT reverse subscription, which attaches
// (create_slot=false) to a slot pre-created on the target during the switch,
// so no target write is missed between serving turning on and this
// subscription attaching.
//
// A non-empty applyRole hands the subscription to that role, which must be
// the fail-back apply role (see EnsureFailbackApplyRole), so apply runs as a
// role that is not a superuser. Use it before PostgreSQL 16, where apply runs
// every change as the subscription's owner. It needs slotName, a superuser
// DSN, and at most one subscription name at a time per role.
func (s *source) CreateSubscription(name, conninfo, publication string, copyData bool, slotName, applyRole string) error {
	if applyRole != "" {
		return s.createDemotedSubscription(name, conninfo, publication, copyData, slotName, applyRole)
	}
	if _, err := s.conn.Exec(s.ctx, createSubscriptionSQL(name, conninfo, publication, copyData, slotName)); err != nil {
		return fmt.Errorf("create subscription on source: %w", err)
	}
	return nil
}

// createDemotedSubscription creates the subscription owned by applyRole.
// Before PostgreSQL 16 only a superuser may own a subscription, so in one
// transaction it makes applyRole a superuser, creates the subscription, hands
// it to applyRole, takes the superuser attribute away again, and checks that
// applyRole can run it as a role that is not a superuser. No other session
// ever sees applyRole as a superuser: the attribute is only set inside the
// transaction, and a failed check rolls everything back.
//
// The apply worker starts at commit and reads its owner then, so it starts
// as the demoted owner even though the subscription is created enabled. A
// crash before commit leaves no subscription, which the reconcile creates
// again. Creating a subscription inside a transaction is only allowed when it
// does not create its own slot, so slotName must be set.
func (s *source) createDemotedSubscription(name, conninfo, publication string, copyData bool, slotName, applyRole string) error {
	if slotName == "" {
		return errors.New("create subscription on source: a subscription owned by the fail-back apply role must attach to a pre-created slot")
	}
	sub, role := ast.QuoteIdentifier(name), ast.QuoteIdentifier(applyRole)
	tx, err := s.conn.Begin(s.ctx)
	if err != nil {
		return fmt.Errorf("begin subscription creation on source: %w", err)
	}
	defer func() { _ = tx.Rollback(s.ctx) }()
	steps := []struct{ what, sql string }{
		{"make the fail-back apply role a superuser", "ALTER ROLE " + role + " SUPERUSER"},
		{"create subscription on source", createSubscriptionSQL(name, conninfo, publication, copyData, slotName)},
		{"hand the subscription to the fail-back apply role", "ALTER SUBSCRIPTION " + sub + " OWNER TO " + role},
		{"take superuser from the fail-back apply role", "ALTER ROLE " + role + " NOSUPERUSER"},
	}
	for _, step := range steps {
		// The error never repeats the statement, so the conninfo stays out of it.
		if _, err := tx.Exec(s.ctx, step.sql); err != nil {
			return fmt.Errorf("%s: %w", step.what, err)
		}
	}
	if err := checkSubscriptionOwnerDemoted(s.ctx, tx, name, applyRole); err != nil {
		return err
	}
	if err := tx.Commit(s.ctx); err != nil {
		return fmt.Errorf("commit subscription creation on source: %w", err)
	}
	return nil
}

// canActAsSuperuserSQL is true when the pg_roles row aliased r is a superuser
// or belongs, directly or not, to one. A member of a superuser role can SET
// ROLE to it.
const canActAsSuperuserSQL = `(r.rolsuper OR EXISTS (SELECT 1 FROM pg_roles g WHERE g.rolsuper AND g.oid <> r.oid AND pg_has_role(r.oid, g.oid, 'MEMBER')))`

// subscriptionOwnerSQL reads the owner of subscription $1 in the current
// database, and whether it can act as a superuser.
const subscriptionOwnerSQL = `
SELECT r.rolname::text, ` + canActAsSuperuserSQL + `
  FROM pg_subscription s
  JOIN pg_roles r ON r.oid = s.subowner
 WHERE s.subname = $1
   AND s.subdbid = (SELECT oid FROM pg_database WHERE datname = current_database())`

// SubscriptionOwner returns the owner of the subscription, and whether that
// owner is a superuser or can act as one through a role it belongs to.
func (s *source) SubscriptionOwner(name string) (owner string, canActAsSuperuser bool, err error) {
	return subscriptionOwner(s.ctx, s.conn, name)
}

func subscriptionOwner(ctx context.Context, q queryer, name string) (owner string, canActAsSuperuser bool, err error) {
	if err := q.QueryRow(ctx, subscriptionOwnerSQL, name).Scan(&owner, &canActAsSuperuser); err != nil {
		return "", false, fmt.Errorf("read owner of subscription %q on source: %w", name, err)
	}
	return owner, canActAsSuperuser, nil
}

// checkSubscriptionOwnerDemoted refuses to go on unless the subscription is
// owned by applyRole, applyRole cannot act as a superuser, and its apply
// worker can log in: applyRole has LOGIN, a connection limit other than zero,
// and CONNECT on the database. EnsureFailbackApplyRole sets all of that just
// before, so this only catches a change made by hand in between. It reads
// through the creating transaction, which the caller rolls back when this
// fails, so the subscription is never created.
func checkSubscriptionOwnerDemoted(ctx context.Context, q queryer, name, applyRole string) error {
	owner, super, err := subscriptionOwner(ctx, q, name)
	if err != nil {
		return err
	}
	if owner != applyRole {
		return fmt.Errorf("subscription %q on source is owned by %q, not the fail-back apply role %q; it was not created", name, owner, applyRole)
	}
	if super {
		return fmt.Errorf("the owner of subscription %q on source, %q, can act as a superuser; it was not created", name, owner)
	}
	var login, connect bool
	if err := q.QueryRow(ctx,
		"SELECT rolcanlogin AND rolconnlimit <> 0, has_database_privilege(oid, current_database(), 'CONNECT') FROM pg_roles WHERE rolname = $1",
		applyRole).Scan(&login, &connect); err != nil {
		return fmt.Errorf("read fail-back apply role %q: %w", applyRole, err)
	}
	if !login {
		return fmt.Errorf("the fail-back apply role %q cannot log in, so the subscription's worker could not start; it was not created", applyRole)
	}
	if !connect {
		return fmt.Errorf("the fail-back apply role %q has no CONNECT on the database, so the subscription's worker could not start; it was not created", applyRole)
	}
	return nil
}

// DropSubscription drops the reverse subscription on the source. Idempotent.
//
// It detaches the slot before dropping so DROP SUBSCRIPTION never dials the
// publisher. The reverse subscription's publisher is the target, reached over
// the gateway's replication tunnel, which is gated the moment a
// switch/teardown flips the shard toward IMPORT. A plain DROP SUBSCRIPTION
// would then try to drop the remote slot over that gated tunnel and fail with
// "database is temporarily unavailable" (SQLSTATE 08006), leaving the
// migration FAILED. The coordinator drops the target-side reverse slot
// itself, so detaching here does not orphan it. ALTER SUBSCRIPTION has no IF
// EXISTS, so guard on existence to stay idempotent; DISABLE first because the
// slot can only be detached while the subscription is disabled.
func (s *source) DropSubscription(name string) error {
	q := ast.QuoteIdentifier(name)
	var exists bool
	if err := s.conn.QueryRow(s.ctx,
		"SELECT EXISTS (SELECT 1 FROM pg_subscription WHERE subname = $1)", name).Scan(&exists); err != nil {
		return fmt.Errorf("check subscription on source: %w", err)
	}
	if exists {
		if _, err := s.conn.Exec(s.ctx, "ALTER SUBSCRIPTION "+q+" DISABLE"); err != nil {
			return fmt.Errorf("disable subscription on source: %w", err)
		}
		if _, err := s.conn.Exec(s.ctx, "ALTER SUBSCRIPTION "+q+" SET (slot_name = NONE)"); err != nil {
			return fmt.Errorf("detach slot from subscription on source: %w", err)
		}
	}
	if _, err := s.conn.Exec(s.ctx, "DROP SUBSCRIPTION IF EXISTS "+q); err != nil {
		return fmt.Errorf("drop subscription on source: %w", err)
	}
	return nil
}

// ReattachSubscription attaches the reverse subscription on the source to
// slot again and enables it, undoing the detach that DropSubscription starts
// with when the drop itself did not run. A missing subscription is not an
// error.
func (s *source) ReattachSubscription(name, slot string) error {
	var enabled bool
	var attached string
	err := s.conn.QueryRow(s.ctx, subscriptionSlotSQL, name).Scan(&enabled, &attached)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read subscription on source: %w", err)
	}
	q := ast.QuoteIdentifier(name)
	if attached == "" {
		if _, err := s.conn.Exec(s.ctx, "ALTER SUBSCRIPTION "+q+" SET (slot_name = "+ast.QuoteStringLiteral(slot)+")"); err != nil {
			return fmt.Errorf("attach subscription on source to its slot: %w", err)
		}
	}
	if !enabled {
		if _, err := s.conn.Exec(s.ctx, "ALTER SUBSCRIPTION "+q+" ENABLE"); err != nil {
			return fmt.Errorf("enable subscription on source: %w", err)
		}
	}
	return nil
}

// dropInactiveSlotSQL drops the slot $1 if it exists and nothing streams
// from it.
const dropInactiveSlotSQL = `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active`

// DropReplicationSlot drops the import's slot on the source, which its
// subscription on the target no longer uses once the switch to EXPORT
// detached and dropped it. A missing slot is not an error.
func (s *source) DropReplicationSlot(name string) error {
	if _, err := s.conn.Exec(s.ctx, dropInactiveSlotSQL, name); err != nil {
		return fmt.Errorf("drop replication slot %q on source: %w", name, err)
	}
	return nil
}

// SubscriptionExists reports whether a subscription with the given name exists on
// the source. Used to make the direction switch idempotent on resume.
func (s *source) SubscriptionExists(name string) (bool, error) {
	var n int64
	if err := s.conn.QueryRow(s.ctx, "SELECT count(*) FROM pg_subscription WHERE subname = $1", name).Scan(&n); err != nil {
		return false, fmt.Errorf("check source subscription: %w", err)
	}
	return n > 0, nil
}
