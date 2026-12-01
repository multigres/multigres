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

package pgbackrestd

import (
	"slices"
	"testing"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

const ticketFixture = "0123456789abcdef0123456789abcdef"

func TestCommandArguments(t *testing.T) {
	cfg := Config{PGData: "/primary-layout/pg_data", TLSCertDir: "/certs"}
	cert, key, ca := constants.PgBackRestCertFiles(cfg.TLSCertDir)
	for _, tt := range []struct {
		cmd                    pb.Command
		name, id, archive, dir string
		argv, fixed, bad       []string
	}{
		{cmd: pb.Command_COMMAND_BACKUP, name: "backup", argv: []string{"--repo=1", "--type=full", "--annotation=job=backup", "--annotation=target=cluster"}, bad: []string{"--type=diff", "--type=other", "--annotation=missing-value", "--pg2-path=/data", "--repo=2"}},
		{cmd: pb.Command_COMMAND_BACKUP, name: "backup", argv: []string{"--type=incr", "--pg2-host=primary.example", "--pg2-host-port=8432"}, fixed: []string{"--pg2-path=" + cfg.PGData, "--pg2-host-type=tls", "--pg2-host-ca-file=" + ca, "--pg2-host-cert-file=" + cert, "--pg2-host-key-file=" + key}, bad: []string{"--pg2-host-type=ssh", "--pg2-host-ca-file=/caller/ca", "--pg2-path=/caller/data"}},
		{cmd: pb.Command_COMMAND_BACKUP, name: "backup", argv: []string{"--type=diff"}},
		{cmd: pb.Command_COMMAND_VERIFY, name: "verify", argv: []string{"--set=20261130-090000F", "--repo=1"}, bad: []string{"--set=../unsafe", "--output=json"}},
		{cmd: pb.Command_COMMAND_INFO, name: "info", argv: []string{"--set=20261130-090000F", "--repo=1", "--output=json", "--log-level-console=off"}, bad: []string{"--log-level-file=off", "--output=text"}},
		{cmd: pb.Command_COMMAND_CHECK, name: "check", argv: []string{"--repo=1"}, bad: []string{"--set=20261130-090000F", "--repo=2"}},
		{cmd: pb.Command_COMMAND_EXPIRE, name: "expire", argv: []string{"--repo=1", "--set=20261130-090000F", "--repo1-retention-full=3", "--repo1-retention-full-type=time", "--repo1-retention-diff=2", "--repo1-retention-history=0", "--repo1-retention-archive=4", "--repo1-retention-archive-type=incr"}, bad: []string{"--repo2-retention-full=2", "--repo01-retention-full=2", "--repo1-retention-full=4", "--repo1-retention-archive-type=all"}},
		{cmd: pb.Command_COMMAND_STANZA_CREATE, name: "stanza-create", bad: []string{"--repo=1", "--force=y"}},
		{cmd: pb.Command_COMMAND_STANZA_DELETE, bad: []string{"--repo=1", "--force=y"}},
		{cmd: pb.Command_COMMAND_ARCHIVE_SPOOL_RESET, bad: []string{"--repo=1", "--spool-path=/caller"}},
		{cmd: pb.Command_COMMAND_RESTORE, name: "restore", id: ticketFixture, argv: []string{"--repo=1", "--set=20261130-090000F", "--type=standby"}, fixed: []string{backup.RestoreWALRecoveryOption()}, bad: []string{"--type=immediate", "--recovery-option=restore_command=caller", "--pg1-path=/caller"}},
		{cmd: pb.Command_COMMAND_REPO_LS, name: "repo-ls", argv: []string{"--output=json"}, fixed: []string{"archive/multigres"}, bad: []string{"--repo=1", "--recurse=y", "../../"}},
		{cmd: pb.Command_COMMAND_REPO_LS, name: "repo-ls", archive: "17-1", argv: []string{"--output=json"}, fixed: []string{"archive/multigres/17-1"}},
		{cmd: pb.Command_COMMAND_REPO_LS, name: "repo-ls", archive: "17-1", dir: "0000000A0000001B", argv: []string{"--output=json", "--log-level-console=off"}, fixed: []string{"archive/multigres/17-1/0000000A0000001B"}},
	} {
		t.Run(tt.cmd.String(), func(t *testing.T) {
			req := &pb.RunRequest{Command: tt.cmd, Args: tt.argv, RestoreId: tt.id, ArchiveId: tt.archive, WalDir: tt.dir}
			got, err := cfg.commandArgs(req)
			require.NoError(t, err)
			require.Equal(t, slices.Concat(tt.argv, tt.fixed), got)
			name, plain := pgbackrestCommand(tt.cmd)
			require.Equal(t, tt.name, name)
			require.Equal(t, tt.name != "", plain)
			for _, bad := range append(tt.bad, "--config=/caller", "--stanza=other", "--rep=1", "--reset-repo=1", "--no-resume=y", "--repo1-s3-key=private-value", "--", "position") {
				req.Args = append(slices.Clone(tt.argv), bad)
				_, err := cfg.commandArgs(req)
				require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err), bad)
				require.NotContains(t, err.Error(), "private-value")
			}
		})
	}
}

func TestInvalidCommandRequests(t *testing.T) {
	for _, req := range []*pb.RunRequest{
		{},
		{Command: pb.Command(100)},
		{Command: pb.Command_COMMAND_BACKUP, Args: []string{"--pg2-host=a"}},
		{Command: pb.Command_COMMAND_BACKUP, Args: []string{"--pg2-host=a", "--pg2-host-port=0"}},
		{Command: pb.Command_COMMAND_BACKUP, Args: []string{"--pg2-host=a/elsewhere", "--pg2-host-port=8432"}},
		{Command: pb.Command_COMMAND_EXPIRE, Args: []string{"--repo1-retention-archive-type=forever"}},
		{Command: pb.Command_COMMAND_EXPIRE, Args: []string{"--repo1-retention-history=-1"}},
		{Command: pb.Command_COMMAND_RESTORE},
		{Command: pb.Command_COMMAND_RESTORE, RestoreId: "malformed"},
		{Command: pb.Command_COMMAND_CHECK, RestoreId: ticketFixture},
		{Command: pb.Command_COMMAND_VERIFY, ArchiveId: "17-1"},
		{Command: pb.Command_COMMAND_REPO_LS},
		{Command: pb.Command_COMMAND_REPO_LS, Args: []string{"--output=json"}, ArchiveId: "17-1/../.."},
		{Command: pb.Command_COMMAND_REPO_LS, Args: []string{"--output=json"}, WalDir: "0000000000000001"},
		{Command: pb.Command_COMMAND_REPO_LS, Args: []string{"--output=json"}, ArchiveId: "17-1", WalDir: "000000000000000a"},
	} {
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(checkRequest(req)), "%v", req)
	}
}

func TestInvalidCommandOptionValues(t *testing.T) {
	for _, tt := range []struct {
		cmd       pb.Command
		name, val string
		restoreID string
	}{
		{cmd: pb.Command_COMMAND_BACKUP, name: "type", val: "other"},
		{cmd: pb.Command_COMMAND_BACKUP, name: "repo", val: "2"},
		{cmd: pb.Command_COMMAND_VERIFY, name: "set", val: "../unsafe"},
		{cmd: pb.Command_COMMAND_INFO, name: "output", val: "text"},
		{cmd: pb.Command_COMMAND_CHECK, name: "repo", val: "2"},
		{cmd: pb.Command_COMMAND_EXPIRE, name: "repo1-retention-archive-type", val: "all"},
		{cmd: pb.Command_COMMAND_RESTORE, name: "type", val: "immediate", restoreID: ticketFixture},
	} {
		t.Run(tt.cmd.String()+"/"+tt.name, func(t *testing.T) {
			req := &pb.RunRequest{Command: tt.cmd, Args: []string{"--" + tt.name + "=" + tt.val}, RestoreId: tt.restoreID}
			err := checkRequest(req)
			require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
			require.EqualError(t, err, "invalid_argument: "+tt.name+": invalid value")
		})
	}
}

func TestLocalPeerDataPath(t *testing.T) {
	cfg := Config{PGData: "/local/pg_data", PeerPGDataByPort: map[int]string{25501: "/peer/pg_data"}}
	req := &pb.RunRequest{Command: pb.Command_COMMAND_BACKUP, Args: []string{"--pg2-host=127.0.0.1", "--pg2-host-port=25501"}}
	args, err := cfg.commandArgs(req)
	require.NoError(t, err)
	require.Contains(t, args, "--pg2-path=/peer/pg_data")
	req.Args[1] = "--pg2-host-port=25502"
	_, err = cfg.commandArgs(req)
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
}
