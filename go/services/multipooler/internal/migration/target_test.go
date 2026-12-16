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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
)

func TestSubscriptionStatus_DeriveCaughtUp(t *testing.T) {
	cases := []struct {
		name           string
		totalRelations int64
		readyRelations int64
		want           bool
	}{
		{"no relations yet", 0, 0, false},
		{"some ready, not all", 3, 2, false},
		{"all ready", 3, 3, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := &SubscriptionStatus{TotalRelations: tc.totalRelations, ReadyRelations: tc.readyRelations}
			require.Equal(t, tc.want, st.deriveCaughtUp())
		})
	}
}

func TestTablesValuesClause(t *testing.T) {
	require.Equal(t, "(VALUES ('public.orders')) AS t(tbl)", tablesValuesClause([]string{"public.orders"}))
	require.Equal(t, "(VALUES ('public.orders'), ('app.items')) AS t(tbl)",
		tablesValuesClause([]string{"public.orders", "app.items"}))
}

func TestCheckConnectionOwnership(t *testing.T) {
	const checkSQL = `SELECT 1
FROM (VALUES ($2::name)) AS t(owner)
LEFT JOIN pg_roles r ON r.rolname = t.owner
WHERE r.rolname IS NULL OR NOT pg_has_role($1::name, r.rolname, 'USAGE')`

	t.Run("caller has usage on the owner role: allowed", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{checkSQL: emptyResult()}}
		tg := newTarget(qs)

		require.NoError(t, tg.CheckConnectionOwnership(context.Background(), "alice", "alice"))

		require.Len(t, qs.adminArgs, 1)
		require.Equal(t, []any{"alice", "alice"}, qs.adminArgs[0].args)
	})

	t.Run("caller lacks usage on the owner role: rejected, without naming the connection", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
			checkSQL: {Rows: []*sqltypes.Row{{Values: []sqltypes.Value{sqltypes.Value("1")}}}},
		}}
		tg := newTarget(qs)

		err := tg.CheckConnectionOwnership(context.Background(), "mallory", "alice")

		require.Error(t, err)
		require.Equal(t, "42501", mterrors.ExtractSQLSTATE(err))
		require.ErrorContains(t, err, `"mallory"`)
		require.NotContains(t, err.Error(), "alice", "must not reveal who owns the connection either")
	})

	t.Run("query failure is wrapped, not reported as a denial", func(t *testing.T) {
		qs := &fakeQS{scriptedErrs: map[string]error{checkSQL: errors.New("connection reset")}}
		tg := newTarget(qs)

		err := tg.CheckConnectionOwnership(context.Background(), "mallory", "alice")

		require.ErrorContains(t, err, "check connection ownership")
		require.ErrorContains(t, err, "connection reset")
		require.NotEqual(t, "42501", mterrors.ExtractSQLSTATE(err), "an infrastructure failure must not look like insufficient_privilege")
	})

	// Regression test: a dropped ownerRole must still come back as an
	// ordinary denial, not a propagated pg_has_role "role does not exist"
	// error (verified against a live server; see target.go's doc comment).
	t.Run("owner role no longer exists: denied, not a backend error", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
			checkSQL: {Rows: []*sqltypes.Row{{Values: []sqltypes.Value{sqltypes.Value("1")}}}},
		}}
		tg := newTarget(qs)

		err := tg.CheckConnectionOwnership(context.Background(), "mallory", "dropped_role")

		require.Error(t, err)
		require.Equal(t, "42501", mterrors.ExtractSQLSTATE(err))
	})
}

// TestDeniedConnectionOwners covers the batched form, including that one
// dropped owner role in the VALUES list must not fail the whole batch.
func TestDeniedConnectionOwners(t *testing.T) {
	t.Run("empty ownerRoles is a no-op", func(t *testing.T) {
		qs := &fakeQS{}
		tg := newTarget(qs)

		denied, err := tg.DeniedConnectionOwners(context.Background(), "app", nil)

		require.NoError(t, err)
		require.Empty(t, denied)
		require.Empty(t, qs.adminArgs, "no query should run for an empty owner-role set")
	})

	t.Run("only the denied owners (including one whose role no longer exists) come back", func(t *testing.T) {
		checkSQL := "SELECT t.owner FROM (VALUES ('alice'), ('mallory'), ('dropped_role')) AS t(owner)" +
			" LEFT JOIN pg_roles r ON r.rolname = t.owner" +
			" WHERE r.rolname IS NULL OR NOT pg_has_role($1::name, r.rolname, 'USAGE')"
		qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
			checkSQL: {Rows: []*sqltypes.Row{
				{Values: []sqltypes.Value{sqltypes.Value("mallory")}},
				{Values: []sqltypes.Value{sqltypes.Value("dropped_role")}},
			}},
		}}
		tg := newTarget(qs)

		denied, err := tg.DeniedConnectionOwners(context.Background(), "app", []string{"alice", "mallory", "dropped_role"})

		require.NoError(t, err)
		require.Equal(t, map[string]bool{"mallory": true, "dropped_role": true}, denied)
	})
}

func TestCreateLogicalSlot_RequestsFailover(t *testing.T) {
	qs := &fakeQS{}
	tg := newTarget(qs)

	require.NoError(t, tg.CreateLogicalSlot(context.Background(), "mt_sub_1"))

	require.Len(t, qs.adminArgs, 1)
	require.Equal(t, "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)",
		qs.adminArgs[0].sql)
	require.Equal(t, []any{"mt_sub_1"}, qs.adminArgs[0].args)
}

func TestWaitSlotConfirmed(t *testing.T) {
	const slotConfirmedSQL = "SELECT confirmed_flush_lsn >= $1::pg_lsn FROM pg_replication_slots WHERE slot_name = $2"

	t.Run("missing slot fails fast, not retried", func(t *testing.T) {
		// emptyResult() (0 rows) is what fakeQS returns for any un-scripted query —
		// exactly what pg_replication_slots reports once the slot is gone, so this
		// also doubles as the regression case for the old "no rows == not yet"
		// behavior that polled forever instead of erroring.
		qs := &fakeQS{}
		tg := newTarget(qs)

		err := tg.WaitSlotConfirmed(context.Background(), "mt_sub_1", "0/100")
		require.ErrorContains(t, err, `replication slot "mt_sub_1" is missing`)
	})

	t.Run("not yet confirmed keeps polling until ctx is done", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
			slotConfirmedSQL: {Rows: []*sqltypes.Row{{Values: []sqltypes.Value{sqltypes.Value("f")}}}},
		}}
		tg := newTarget(qs)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		err := tg.WaitSlotConfirmed(ctx, "mt_sub_1", "0/100")
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})

	t.Run("confirmed returns nil", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
			slotConfirmedSQL: {Rows: []*sqltypes.Row{{Values: []sqltypes.Value{sqltypes.Value("t")}}}},
		}}
		tg := newTarget(qs)

		require.NoError(t, tg.WaitSlotConfirmed(context.Background(), "mt_sub_1", "0/100"))
	})
}

func TestSlotReady(t *testing.T) {
	const slotReadySQL = "SELECT NOT temporary AND invalidation_reason IS NULL FROM pg_replication_slots WHERE slot_name = $1"

	cases := []struct {
		name string
		rows []*sqltypes.Row
		want bool
	}{
		{"missing slot is not ready", nil, false},
		{"ready", []*sqltypes.Row{{Values: []sqltypes.Value{sqltypes.Value("t")}}}, true},
		{"not ready (still temporary or invalidated)", []*sqltypes.Row{{Values: []sqltypes.Value{sqltypes.Value("f")}}}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
				slotReadySQL: {Rows: c.rows},
			}}
			tg := newTarget(qs)
			ready, err := tg.SlotReady(context.Background(), "mt_sub_1")
			require.NoError(t, err)
			require.Equal(t, c.want, ready)
		})
	}
}

func TestCreateSubscriptionSQL(t *testing.T) {
	dsn := "host=gw port=5432 dbname=postgres"
	cases := []struct {
		name     string
		copyData bool
		slotName string
	}{
		{"copy with a new slot", true, ""},
		{"no copy with a new slot", false, ""},
		{"copy with a pre-created slot", true, "mt_sub"},
		{"no copy with a pre-created slot", false, "mt_sub"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := createSubscriptionSQL("mt_sub", dsn, "mt_pub", c.copyData, c.slotName)
			// Safe lowercase identifiers are not quoted.
			require.Contains(t, got, "CREATE SUBSCRIPTION mt_sub ")
			require.Contains(t, got, "PUBLICATION mt_pub ")
			require.Contains(t, got, "synchronous_commit = on")
			if c.copyData {
				require.Contains(t, got, "copy_data = true")
			} else {
				require.Contains(t, got, "copy_data = false")
			}
			if c.slotName == "" {
				// The subscription creates its own slot.
				require.NotContains(t, got, "create_slot")
				require.NotContains(t, got, "slot_name")
			} else {
				// Reverse subscriptions attach to a pre-created slot.
				require.Contains(t, got, "create_slot = false")
				require.Contains(t, got, "slot_name = mt_sub")
			}
		})
	}
}

// TestCreateSubscription_UsesNoQueryTextPath is the regression test for the
// HIGH finding this guards against: the CONNECTION clause embeds conninfo
// as-is, password included, and QueryAdmin's blanket tracing policy
// (IncludeQueryText) would otherwise attach that plaintext password to a
// span as db.query.text. CreateSubscription must route through
// QueryAdminNoQueryText instead, never QueryAdmin.
func TestCreateSubscription_UsesNoQueryTextPath(t *testing.T) {
	qs := &fakeQS{}
	tg := newTarget(qs)

	dsn := "host=src port=5432 dbname=app user=app password=supersecret"
	require.NoError(t, tg.CreateSubscription(context.Background(), "mt_sub", dsn, "mt_pub", true))

	require.Empty(t, qs.adminQueries, "must not go through the traced QueryAdmin path")
	require.Len(t, qs.noQueryTextQueries, 1)
	require.Contains(t, qs.noQueryTextQueries[0], "supersecret", "sanity check: this is indeed the statement carrying the password")
}

// TestDropLogicalSlot covers the retry-on-active-slot regression: disabling
// the opposite side's subscription just before this runs does not guarantee
// the walsender here has already released the slot, so an immediate drop can
// race it (SQLSTATE 55006) and must be retried rather than failing outright.
func TestDropLogicalSlot(t *testing.T) {
	const existsSQL = "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1"
	const dropSQL = "SELECT pg_drop_replication_slot($1)"

	existsResult := func(n string) map[string]*sqltypes.Result {
		return map[string]*sqltypes.Result{
			existsSQL: {Rows: []*sqltypes.Row{{Values: []sqltypes.Value{sqltypes.Value(n)}}}},
		}
	}
	dropCallCount := func(qs *fakeQS) int {
		n := 0
		for _, c := range qs.adminArgs {
			if c.sql == dropSQL {
				n++
			}
		}
		return n
	}
	slotActiveErr := func() error {
		return mterrors.NewPgError("ERROR", mterrors.PgSSObjectInUse,
			`replication slot "mt_sub_1" is active for PID 4242`, "")
	}

	t.Run("missing slot is a no-op", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: existsResult("0")}
		tg := newTarget(qs)

		require.NoError(t, tg.DropLogicalSlot(context.Background(), "mt_sub_1"))
		require.Equal(t, 0, dropCallCount(qs), "must not attempt to drop an absent slot")
	})

	t.Run("drops on the first attempt", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: existsResult("1")}
		tg := newTarget(qs)

		require.NoError(t, tg.DropLogicalSlot(context.Background(), "mt_sub_1"))
		require.Equal(t, 1, dropCallCount(qs))
	})

	t.Run("retries past a transient active-slot error", func(t *testing.T) {
		qs := &fakeQS{
			scriptedResults: existsResult("1"),
			scriptedErrSeq:  map[string][]error{dropSQL: {slotActiveErr(), slotActiveErr()}},
		}
		tg := newTarget(qs)

		require.NoError(t, tg.DropLogicalSlot(context.Background(), "mt_sub_1"))
		require.Equal(t, 3, dropCallCount(qs), "two failures then a success")
	})

	t.Run("gives up immediately on a non-active-slot error", func(t *testing.T) {
		qs := &fakeQS{
			scriptedResults: existsResult("1"),
			scriptedErrs: map[string]error{
				dropSQL: mterrors.NewPgError("ERROR", mterrors.PgSSInsufficientPrivilege, "permission denied", ""),
			},
		}
		tg := newTarget(qs)

		err := tg.DropLogicalSlot(context.Background(), "mt_sub_1")
		require.Error(t, err)
		require.Equal(t, mterrors.PgSSInsufficientPrivilege, mterrors.ExtractSQLSTATE(err))
		require.Equal(t, 1, dropCallCount(qs), "must not retry a non-transient error")
	})

	t.Run("gives up once the retry budget is exhausted", func(t *testing.T) {
		qs := &fakeQS{
			scriptedResults: existsResult("1"),
			scriptedErrs:    map[string]error{dropSQL: slotActiveErr()},
		}
		tg := newTarget(qs)

		// A short deadline bounds this to a quick, deterministic test instead of
		// waiting out the real dropSlotRetryBudget.
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		err := tg.DropLogicalSlot(ctx, "mt_sub_1")
		require.Error(t, err)
		require.True(t, mterrors.IsReplicationSlotActiveError(err), "surfaces the last active-slot error, not a bare context error")
		require.GreaterOrEqual(t, dropCallCount(qs), 1)
	})
}

func TestApplyProgress(t *testing.T) {
	row := func(vals ...string) *sqltypes.Result {
		r := &sqltypes.Row{}
		for _, v := range vals {
			r.Values = append(r.Values, sqltypes.Value(v))
		}
		return &sqltypes.Result{Rows: []*sqltypes.Row{r}}
	}

	t.Run("reads the origin and apply worker positions", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{
			applyProgressSQL: row("0/1100", "0/2000", "0/1200", "0/1300"),
		}}

		p, err := newTarget(qs).ApplyProgress(context.Background(), "mt_sub_7")

		require.NoError(t, err)
		require.Equal(t, &ApplyProgress{OriginRemoteLSN: "0/1100", OriginLocalLSN: "0/2000", ReceivedLSN: "0/1200", LatestEndLSN: "0/1300"}, p)
		require.Equal(t, []qsArgCall{{sql: applyProgressSQL, args: []any{"mt_sub_7"}}}, qs.adminArgs)
	})

	t.Run("an absent subscription yields the zero value", func(t *testing.T) {
		p, err := newTarget(&fakeQS{}).ApplyProgress(context.Background(), "mt_sub_7")

		require.NoError(t, err)
		require.Equal(t, &ApplyProgress{}, p)
	})

	t.Run("a query error is returned", func(t *testing.T) {
		qs := &fakeQS{scriptedErrs: map[string]error{applyProgressSQL: errors.New("boom")}}

		_, err := newTarget(qs).ApplyProgress(context.Background(), "mt_sub_7")

		require.ErrorContains(t, err, "read subscription apply progress")
		require.ErrorContains(t, err, "boom")
	})

	t.Run("a malformed row is a scan error", func(t *testing.T) {
		qs := &fakeQS{scriptedResults: map[string]*sqltypes.Result{applyProgressSQL: row("0/1100")}}

		_, err := newTarget(qs).ApplyProgress(context.Background(), "mt_sub_7")

		require.ErrorContains(t, err, "scan subscription apply progress")
	})
}
