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

package reserved

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/multigres/multigres/go/common/constants"
)

// Transaction outcome attribute values.
const (
	txnOutcomeCommit   = "commit"
	txnOutcomeRollback = "rollback"
	txnOutcomeAbort    = "abort"
)

var outcomeOptions = map[string]metric.MeasurementOption{
	txnOutcomeCommit:   metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", txnOutcomeCommit))),
	txnOutcomeRollback: metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", txnOutcomeRollback))),
	txnOutcomeAbort:    metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", txnOutcomeAbort))),
}

// txnMetrics holds OTel metrics for reserved-connection transaction outcomes.
// commit/rollback are recorded by Conn.Commit/Rollback (so intermediate
// transactions on a long-lived reservation are counted); abort is recorded at
// release for any connection still in-transaction (a clean commit/rollback
// removes the transaction reason, so anything still flagged was not concluded).
type txnMetrics struct {
	duration metric.Float64Histogram
	outcomes metric.Int64Counter
}

func newTxnMetrics() *txnMetrics {
	meter := otel.Meter(constants.ReservedPoolMeterName)
	m := &txnMetrics{}

	var err error
	m.duration, err = meter.Float64Histogram(
		"mg.pooler.txn.duration",
		metric.WithDescription("Reserved-connection transaction lifetime by outcome"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60),
	)
	if err != nil {
		m.duration = noop.Float64Histogram{}
	}

	m.outcomes, err = meter.Int64Counter(
		"mg.pooler.txn.outcomes",
		metric.WithDescription("Reserved-connection transaction outcomes (commit/rollback/abort)"),
		metric.WithUnit("{transaction}"),
	)
	if err != nil {
		m.outcomes = noop.Int64Counter{}
	}

	return m
}

// record counts one transaction outcome and, when d > 0, records its lifetime.
// Nil-safe so connections created without a pool (e.g. in tests) are no-ops.
func (m *txnMetrics) record(ctx context.Context, outcome string, d time.Duration) {
	if m == nil {
		return
	}
	attrs := outcomeOptions[outcome]
	if attrs == nil {
		attrs = metric.WithAttributes(attribute.String("outcome", outcome))
	}
	m.outcomes.Add(ctx, 1, attrs)
	if d > 0 {
		m.duration.Record(ctx, d.Seconds(), attrs)
	}
}

// How a wait for a reserved connection's lock ended (see Pool.Get).
const (
	lockWaitAcquired  = "acquired"
	lockWaitGone      = "gone"
	lockWaitCancelled = "cancelled"
)

var lockWaitOptions = map[string]metric.MeasurementOption{
	lockWaitAcquired:  metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", lockWaitAcquired))),
	lockWaitGone:      metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", lockWaitGone))),
	lockWaitCancelled: metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", lockWaitCancelled))),
}

// useMetrics holds OTel metrics about operations meeting on one reserved
// connection. A connection runs one operation at a time (see Pool.Get), so a
// lookup that arrives while one is running waits; this shows how often that
// happens and how the waits end.
type useMetrics struct {
	lockWaits metric.Int64Counter
}

func newUseMetrics() *useMetrics {
	meter := otel.Meter(constants.ReservedPoolMeterName)
	m := &useMetrics{}

	var err error
	m.lockWaits, err = meter.Int64Counter(
		"mg.pooler.reserved.lock_waits",
		metric.WithDescription("Lookups of a reserved connection that found an operation running on it, by how the wait for it ended (acquired/gone/cancelled)"),
		metric.WithUnit("{lookup}"),
	)
	if err != nil {
		m.lockWaits = noop.Int64Counter{}
	}

	return m
}

// recordLockWait counts one lookup that found an operation running on its
// reserved connection. outcome is how its wait ended: the lookup got the
// connection, the connection was gone by then, or the lookup's context ended
// first (at once, if it had ended already). Nil-safe, like txnMetrics.record.
func (m *useMetrics) recordLockWait(ctx context.Context, outcome string) {
	if m == nil {
		return
	}
	attrs := lockWaitOptions[outcome]
	if attrs == nil {
		attrs = metric.WithAttributes(attribute.String("outcome", outcome))
	}
	m.lockWaits.Add(ctx, 1, attrs)
}
