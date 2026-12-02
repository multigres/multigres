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
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

func TestStanzaAndSpoolOperations(t *testing.T) {
	for _, op := range []struct {
		command pb.Command
		run     func(*Engine, context.Context) error
	}{
		{pb.Command_COMMAND_STANZA_CREATE, (*Engine).StanzaCreate},
		{pb.Command_COMMAND_STANZA_DELETE, (*Engine).StanzaDelete},
		{pb.Command_COMMAND_ARCHIVE_SPOOL_RESET, (*Engine).ResetArchiveSpool},
	} {
		t.Run(op.command.String(), func(t *testing.T) {
			e, _ := newTestEngine(t, t.TempDir(), "", "", "/tmp/backups")
			require.ErrorContains(t, op.run(e, t.Context()), "control client is not configured")
			for _, code := range []int32{0, 55} {
				calls := 0
				e.settings.Sidecar = func(ctx context.Context, req *pb.RunRequest) ([]byte, []byte, int32, error) {
					calls++
					require.Equal(t, op.command, req.GetCommand())
					require.Empty(t, req.GetArgs())
					_, bounded := ctx.Deadline()
					require.True(t, bounded)
					return exitReply("", "[055]", code)(ctx, req)
				}
				err := op.run(e, t.Context())
				if code == 0 {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "[055]")
				}
				require.Equal(t, 1, calls)
			}
		})
	}
}

func TestIsStaleStanzaError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "info files do not match", err: errors.New("stanza-create failed\nERROR: [028]: backup and archive info files exist but do not match the database"), want: true},
		{name: "info file missing", err: errors.New("stanza-create failed\nERROR: [055]: unable to open missing file backup.info"), want: true},
		{name: "stop file present", err: errors.New("ERROR: [062]: stop file exists for stanza multigres"), want: false},
		{name: "cannot connect", err: errors.New("ERROR: [039]: unable to connect"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, IsStaleStanzaError(tt.err))
		})
	}
}
