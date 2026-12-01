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

package plpgsql

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/parser/ast/plpgsqlast"
)

// normalizeForEquals returns a copy of fn with every source position reset,
// since EqualsNode ignores them. reflect.DeepEqual over normalized trees is then
// an independent oracle for EqualsNode.
func normalizeForEquals(fn *plpgsqlast.PLpgSQL_function) *plpgsqlast.PLpgSQL_function {
	fn = plpgsqlast.CloneNode(fn).(*plpgsqlast.PLpgSQL_function)
	zeroLocations(reflect.ValueOf(fn))
	return fn
}

func zeroLocations(v reflect.Value) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			zeroLocations(v.Elem())
		}
	case reflect.Slice:
		for i := range v.Len() {
			zeroLocations(v.Index(i))
		}
	case reflect.Struct:
		for i := range v.NumField() {
			f := v.Type().Field(i)
			if !f.IsExported() {
				continue
			}
			fv := v.Field(i)
			if f.Name == "Loc" && f.Type.Kind() == reflect.Int {
				if fv.CanSet() {
					fv.SetZero()
				}
				continue
			}
			zeroLocations(fv)
		}
	}
}

// TestEqualsNodeMatchesDeepEqual checks the generated plpgsqlast.EqualsNode
// against reflect.DeepEqual of normalized trees over the case corpus: each body is parsed twice and
// compared with its own second parse, with its clone, and with the previous
// case's tree so the unequal branch is exercised too.
func TestEqualsNodeMatchesDeepEqual(t *testing.T) {
	for _, filename := range caseFiles {
		t.Run(filename, func(t *testing.T) {
			var prev *plpgsqlast.PLpgSQL_function
			for _, c := range readCases(t, filepath.Join("testdata", filename)) {
				if c.Error != "" {
					continue
				}
				first, err := ParsePLpgSQL(c.Body)
				if err != nil {
					continue
				}
				second, err := ParsePLpgSQL(c.Body)
				require.NoError(t, err)

				assert.Truef(t, plpgsqlast.EqualsNode(first, second),
					"two parses of the same body are not equal\nbody: %s", c.Body)
				assert.Truef(t, plpgsqlast.EqualsNode(first, plpgsqlast.CloneNode(first)),
					"a function is not equal to its clone\nbody: %s", c.Body)
				assert.Truef(t, plpgsqlast.EqualsNode(first, normalizeForEquals(first)),
					"a function is not equal to its normalized copy\nbody: %s", c.Body)
				if prev != nil {
					assert.Equalf(t, reflect.DeepEqual(normalizeForEquals(prev), normalizeForEquals(first)), plpgsqlast.EqualsNode(prev, first),
						"EqualsNode disagrees with reflect.DeepEqual\nprevious: %s\nbody:     %s",
						prev.SqlString(), c.Body)
				}
				prev = first
			}
		})
	}
}
