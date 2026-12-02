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

package backup

import (
	"context"
	"strings"
	"time"

	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

// StanzaCreate initializes the stanza without a backup lease.
func (e *Engine) StanzaCreate(ctx context.Context) error {
	defer e.listCache.Invalidate()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := e.output(e.command(ctx, "stanza-create"))
	return err
}

// StanzaDelete removes an unused stanza and its archived WAL. Callers must
// hold the backup lease and have checked that the repository holds no backups.
func (e *Engine) StanzaDelete(ctx context.Context) error {
	defer e.listCache.Invalidate()
	return e.runExclusive(ctx, pb.Command_COMMAND_STANZA_DELETE)
}

// IsStaleStanzaError reports whether err from StanzaCreate is error 028 (info
// files do not match the database) or 055 (an info file is missing), as left by
// another cluster's stanza or an interrupted create or delete. Act on it only
// when the repository holds no backups.
func IsStaleStanzaError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "[028]") || strings.Contains(msg, "[055]")
}
