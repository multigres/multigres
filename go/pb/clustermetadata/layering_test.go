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

package clustermetadata

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// TestProtoFileImports keeps this package's proto files layered:
// clustermetadata.proto is the leaf every proto can import, so it imports none
// of ours, and the other files import only what's listed. A type a topology
// record needs belongs in clustermetadata.proto, not a new import there.
func TestProtoFileImports(t *testing.T) {
	allowed := map[protoreflect.FileDescriptor][]string{
		File_clustermetadata_proto: nil,
		File_consensus_state_proto: {"clustermetadata.proto"},
		File_pooler_signals_proto:  nil,
	}
	for file, ours := range allowed {
		for i := range file.Imports().Len() {
			path := file.Imports().Get(i).Path()
			if strings.HasPrefix(path, "google/protobuf/") {
				continue
			}
			assert.Contains(t, ours, path, "%s must not import %s", file.Path(), path)
		}
	}
}
