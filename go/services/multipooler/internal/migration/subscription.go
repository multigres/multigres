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
	"fmt"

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
// superuser DSN. slotName is non-empty for the IMPORT->EXPORT reverse
// subscription, which attaches (create_slot=false) to a slot pre-created on
// the target during the switch, so no target write is missed between serving
// turning on and this subscription attaching.
func (s *source) CreateSubscription(name, conninfo, publication string, copyData bool, slotName string) error {
	if _, err := s.conn.Exec(s.ctx, createSubscriptionSQL(name, conninfo, publication, copyData, slotName)); err != nil {
		return fmt.Errorf("create subscription on source: %w", err)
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

// SubscriptionExists reports whether a subscription with the given name exists on
// the source. Used to make the direction switch idempotent on resume.
func (s *source) SubscriptionExists(name string) (bool, error) {
	var n int64
	if err := s.conn.QueryRow(s.ctx, "SELECT count(*) FROM pg_subscription WHERE subname = $1", name).Scan(&n); err != nil {
		return false, fmt.Errorf("check source subscription: %w", err)
	}
	return n > 0, nil
}
