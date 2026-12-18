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

// Package removedflags rejects retired pgBackRest flags before startup.
package removedflags

import (
	"fmt"

	"github.com/spf13/pflag"
)

var (
	Multipooler  = []string{"pgbackrest-cert-file", "pgbackrest-key-file", "pgbackrest-ca-file", "pgbackrest-port", "pgbackrest-cipher-key-file"}
	PgctldServer = []string{"pgbackrest-port", "pgbackrest-cert-dir"}
)

func Register(flags *pflag.FlagSet, names []string) {
	for _, name := range names {
		flags.String(name, "", "removed: pgBackRest runs in the pgbackrestd sidecar")
	}
}

func Check(flags *pflag.FlagSet, names []string) error {
	for _, name := range names {
		if flags.Changed(name) {
			return fmt.Errorf("--%s removed: pgBackRest runs in the pgbackrestd sidecar", name)
		}
	}
	return nil
}
