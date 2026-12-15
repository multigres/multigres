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

package schemacache

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// Values of the outcome attribute of a load.
const (
	// outcomeInstalled is a load whose catalog was installed.
	outcomeInstalled = "installed"
	// outcomeUnchanged is a load that returned the installed catalog's token
	// from the pooler it was loaded from.
	outcomeUnchanged = "unchanged"
	// outcomeSuperseded is a load answered by a pooler that is the primary
	// under an older consensus rule than the installed catalog's pooler.
	outcomeSuperseded = "superseded"
	// outcomeNoTableGroup is a load of a tablegroup the sharding catalog does
	// not have: one that was dropped, or that its snapshot does not have yet.
	outcomeNoTableGroup = "no_tablegroup"
	// outcomeFailed is a load that left the installed catalog in place.
	outcomeFailed = "failed"
)

type metrics struct {
	loads        metric.Int64Counter
	loadDuration metric.Float64Histogram
	generation   metric.Int64Gauge
}

func newMetrics() (*metrics, error) {
	meter := otel.Meter("github.com/multigres/multigres/go/services/multigateway/schemacache")
	m := &metrics{}
	var errs []error
	var err error

	m.loads, err = meter.Int64Counter(
		"mg.gateway.schema_catalog.loads",
		metric.WithDescription("Schema catalog loads, per database and tablegroup, by outcome (installed, unchanged, superseded, no_tablegroup, failed)"),
		metric.WithUnit("{load}"),
	)
	if err != nil {
		errs = append(errs, fmt.Errorf("mg.gateway.schema_catalog.loads counter: %w", err))
		m.loads = noop.Int64Counter{}
	}

	m.loadDuration, err = meter.Float64Histogram(
		"mg.gateway.schema_catalog.load.duration",
		metric.WithDescription("Duration of a schema catalog load, from choosing the source shard to installing the catalog"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60),
	)
	if err != nil {
		errs = append(errs, fmt.Errorf("mg.gateway.schema_catalog.load.duration histogram: %w", err))
		m.loadDuration = noop.Float64Histogram{}
	}

	m.generation, err = meter.Int64Gauge(
		"mg.gateway.schema_catalog.generation",
		metric.WithDescription("Schema catalog generation of a database: the number of catalogs this gateway has installed for it"),
		metric.WithUnit("{generation}"),
	)
	if err != nil {
		errs = append(errs, fmt.Errorf("mg.gateway.schema_catalog.generation gauge: %w", err))
		m.generation = noop.Int64Gauge{}
	}
	return m, errors.Join(errs...)
}

func (m *metrics) loaded(ctx context.Context, key groupKey, outcome string, d time.Duration) {
	attrs := metric.WithAttributes(
		attribute.String("db.namespace", key.database),
		attribute.String("tablegroup", key.tableGroup),
		attribute.String("outcome", outcome),
	)
	m.loads.Add(ctx, 1, attrs)
	m.loadDuration.Record(ctx, d.Seconds(), attrs)
}

func (m *metrics) installed(ctx context.Context, database string, generation uint64) {
	m.generation.Record(ctx, int64(generation), metric.WithAttributes(attribute.String("db.namespace", database)))
}
