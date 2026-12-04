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

package pgbackrestd

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

func (s *Server) registerPgServerMetrics() func() {
	meter := otel.Meter("github.com/multigres/multigres/go/services/pgbackrestd")
	up, err := meter.Int64ObservableGauge("pgbackrest.server.up",
		metric.WithDescription("1 if the pgBackRest TLS server is running, 0 if not"))
	if err == nil {
		var reg metric.Registration
		reg, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
			var value int64
			if s.pgUp.Load() {
				value = 1
			}
			o.ObserveInt64(up, value)
			return nil
		}, up)
		if err == nil {
			return func() { _ = reg.Unregister() }
		}
	}
	s.logger.Warn("register pgBackRest TLS gauge", "error", err)
	return func() {}
}
