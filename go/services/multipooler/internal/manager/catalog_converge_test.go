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
	"context"
	"os"
	"testing"

	"github.com/multigres/multigres/go/common/schemadiff"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// convergeCatalogStubSQL is the one query the unit tests' convergeCatalog
// runs in place of the convergence, whose introspection a query mock cannot
// answer: where it runs in the recorded queries is where the convergence ran,
// and a mock error on it is a failed convergence.
const convergeCatalogStubSQL = "SELECT 'converge the catalog'"

// stubChanges is what the stub convergence reports it applied.
var stubChanges []schemadiff.Change

// withStubChanges makes the stub convergence report changes for the length
// of the test.
func withStubChanges(t *testing.T, changes []schemadiff.Change) {
	t.Helper()
	stubChanges = changes
	t.Cleanup(func() { stubChanges = nil })
}

// realConvergeCatalog is the convergence the tests against a real postgres
// run (useRealCatalogConvergence).
var realConvergeCatalog = convergeCatalog

func TestMain(m *testing.M) {
	convergeCatalog = func(ctx context.Context, tx executor.InternalTx) ([]schemadiff.Change, error) {
		if _, err := tx.Query(ctx, convergeCatalogStubSQL); err != nil {
			return nil, err
		}
		return stubChanges, nil
	}
	os.Exit(m.Run()) //nolint:forbidigo // TestMain returns the suite status.
}

// useRealCatalogConvergence runs the real convergence for the length of the
// test, which needs a real postgres.
func useRealCatalogConvergence(t *testing.T) {
	t.Helper()
	stub := convergeCatalog
	convergeCatalog = realConvergeCatalog
	t.Cleanup(func() { convergeCatalog = stub })
}
