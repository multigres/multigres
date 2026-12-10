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
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"connectrpc.com/connect"

	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	pb "github.com/multigres/multigres/go/pb/pgbackrestdservice"
)

var (
	restoreIDRe = regexp.MustCompile(`^[0-9a-f]{32}$`)
	digitsRe    = regexp.MustCompile(`^[0-9]{1,9}$`)
	setLabelRe  = regexp.MustCompile(`^[0-9A-Za-z_-]{1,128}$`)
	hostRe      = regexp.MustCompile(`^[0-9A-Za-z._:-]{1,253}$`)
)

func validRestoreID(id string) bool { return restoreIDRe.MatchString(id) }

func oneOf(values ...string) func(string) bool {
	return func(v string) bool { return slices.Contains(values, v) }
}

func intRange(lo, hi int) func(string) bool {
	return func(v string) bool {
		if !digitsRe.MatchString(v) {
			return false
		}
		n, _ := strconv.Atoi(v)
		return n >= lo && n <= hi
	}
}

func validAnnotation(v string) bool {
	key, _, ok := strings.Cut(v, "=")
	return ok && key != "" && !strings.ContainsFunc(v, unicode.IsControl)
}

type options map[string]func(string) bool

var (
	repo1        = oneOf("1")
	label        = setLabelRe.MatchString
	jsonOutput   = oneOf("json")
	consoleLevel = oneOf("off", "error", "warn", "info", "detail", "debug", "trace")
)

// The option names are exact. pgBackRest itself accepts prefixes, resets and negations.
var commands = map[pb.Command]struct {
	name    string
	options options
}{
	pb.Command_COMMAND_BACKUP: {"backup", options{
		"type": oneOf("full", "diff", "incr"), "annotation": validAnnotation, "repo": repo1,
		"pg2-host": hostRe.MatchString, "pg2-host-port": intRange(1, 65535),
	}},
	pb.Command_COMMAND_VERIFY: {"verify", options{"set": label, "repo": repo1}},
	pb.Command_COMMAND_INFO:   {"info", options{"set": label, "repo": repo1, "output": jsonOutput, "log-level-console": consoleLevel}},
	pb.Command_COMMAND_CHECK:  {"check", options{"repo": repo1}},
	pb.Command_COMMAND_EXPIRE: {"expire", options{
		"set": label, "repo": repo1,
		"repo1-retention-full": intRange(1, 9999999), "repo1-retention-full-type": oneOf("count", "time"),
		"repo1-retention-diff": intRange(1, 9999999), "repo1-retention-history": intRange(0, 9999999),
		"repo1-retention-archive": intRange(1, 9999999), "repo1-retention-archive-type": oneOf("full", "diff", "incr"),
	}},
	pb.Command_COMMAND_STANZA_CREATE: {"stanza-create", nil},
	pb.Command_COMMAND_RESTORE:       {"restore", options{"set": label, "repo": repo1, "type": oneOf("standby")}},
	pb.Command_COMMAND_REPO_LS:       {"repo-ls", options{"output": jsonOutput, "log-level-console": consoleLevel}},
	// These are exclusive sequences, not plain pgBackRest invocations.
	pb.Command_COMMAND_STANZA_DELETE:       {},
	pb.Command_COMMAND_ARCHIVE_SPOOL_RESET: {},
}

func pgbackrestCommand(cmd pb.Command) (string, bool) {
	name := commands[cmd].name
	return name, name != ""
}

func checkRequest(req *pb.RunRequest) error {
	cmd := req.GetCommand()
	spec, known := commands[cmd]
	if !known {
		return rejectArg("", "unknown command")
	}
	seen := make(map[string]bool, len(req.GetArgs()))
	for _, arg := range req.GetArgs() {
		rest, prefixed := strings.CutPrefix(arg, "--")
		name, value, assigned := strings.Cut(rest, "=")
		valid := spec.options[name]
		if !prefixed || !assigned || valid == nil {
			return rejectArg("", "option not allowed for this command")
		}
		if seen[name] && name != "annotation" {
			return rejectArg(name, "option repeated")
		}
		if !valid(value) {
			return rejectArg(name, "invalid value")
		}
		seen[name] = true
	}
	if seen["pg2-host"] != seen["pg2-host-port"] {
		return rejectArg("pg2-host", "peer host and port must be supplied together")
	}
	if cmd == pb.Command_COMMAND_RESTORE {
		if !validRestoreID(req.GetRestoreId()) {
			return rejectArg("restore_id", "invalid restore ticket")
		}
	} else if req.GetRestoreId() != "" {
		return rejectArg("restore_id", "only allowed for restore")
	}
	id, dir := req.GetArchiveId(), req.GetWalDir()
	if cmd == pb.Command_COMMAND_REPO_LS {
		if !seen["output"] {
			return rejectArg("output", "repo-ls requires JSON output")
		}
		if id != "" && !backup.ValidArchiveID(id) {
			return rejectArg("archive_id", "expected <pg major>-<history id>")
		}
		if dir != "" && (id == "" || !backup.ValidWALDir(dir)) {
			return rejectArg("wal_dir", "requires archive_id and 16 uppercase hex digits")
		}
	} else if id != "" || dir != "" {
		return rejectArg("archive selectors", "only allowed for repo-ls")
	}
	return nil
}

// repoLsPath constructs a relative path from already validated fields.
func repoLsPath(req *pb.RunRequest) string {
	path := "archive/" + Stanza
	if id := req.GetArchiveId(); id != "" {
		path += "/" + id
	}
	if dir := req.GetWalDir(); dir != "" {
		path += "/" + dir
	}
	return path
}

// commandArgs validates before adding sidecar-owned flags and paths.
func (c Config) commandArgs(req *pb.RunRequest) ([]string, error) {
	if err := checkRequest(req); err != nil {
		return nil, err
	}
	argv := slices.Clone(req.GetArgs())
	switch req.GetCommand() {
	case pb.Command_COMMAND_BACKUP:
		for _, a := range argv {
			portValue, ok := strings.CutPrefix(a, "--pg2-host-port=")
			if !ok {
				continue
			}
			port, _ := strconv.Atoi(portValue)
			path := c.PGData
			if c.PeerPGDataByPort != nil {
				path = c.PeerPGDataByPort[port]
				if path == "" {
					return nil, rejectArg("pg2-host-port", "no trusted PGDATA for peer port")
				}
			}
			cert, key, ca := constants.PgBackRestCertFiles(c.TLSCertDir)
			argv = append(argv, "--pg2-path="+path, "--pg2-host-type=tls", "--pg2-host-ca-file="+ca,
				"--pg2-host-cert-file="+cert, "--pg2-host-key-file="+key)
			break
		}
	case pb.Command_COMMAND_RESTORE:
		argv = append(argv, backup.RestoreWALRecoveryOption())
	case pb.Command_COMMAND_REPO_LS:
		argv = append(argv, repoLsPath(req))
	}
	return argv, nil
}

func rejectArg(name, why string) error {
	if name != "" {
		why = name + ": " + why
	}
	return connect.NewError(connect.CodeInvalidArgument, errors.New(why))
}
