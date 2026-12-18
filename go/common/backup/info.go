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
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// InfoStanza is the part of one `pgbackrest info --output=json` stanza that
// the stanza-delete guard reads. Backup is nil when the array is null or
// absent, and non-nil when pgBackRest listed it, even empty.
type InfoStanza struct {
	Backup []json.RawMessage `json:"backup"`
	Repo   []InfoRepoStatus  `json:"repo"`
}

// InfoRepoStatus is the per-repository result, independent of process exit.
type InfoRepoStatus struct {
	Key    int           `json:"key"`
	Status InfoRepoState `json:"status"`
}

// InfoRepoState distinguishes explicit success from missing status.
type InfoRepoState struct {
	Code        int    `json:"code"`
	Message     string `json:"message"`
	CodePresent bool   `json:"-"`
}

// UnmarshalJSON distinguishes missing or null status codes from explicit zero.
func (s *InfoRepoState) UnmarshalJSON(data []byte) error {
	var wire struct {
		Code    *int   `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*s = InfoRepoState{Message: wire.Message, CodePresent: wire.Code != nil}
	if wire.Code != nil {
		s.Code = *wire.Code
	}
	return nil
}

const (
	RepoStatusOK                = 0 // stanza/repo is healthy
	RepoStatusMissingStanzaPath = 1 // stanza never created (fresh repo)
	RepoStatusNoValidBackups    = 2 // stanza exists but has no backups yet
	RepoStatusMissingStanzaData = 3 // stanza path exists but backup.info is simply absent (not a decrypt failure)
)

// DecodeInfo parses an explicit JSON array. Never include raw command output in an error.
func DecodeInfo(output string) ([]InfoStanza, error) {
	var infoData []InfoStanza
	if !utf8.ValidString(output) || json.Unmarshal([]byte(output), &infoData) != nil || infoData == nil {
		return nil, mterrors.New(mtrpcpb.Code_INTERNAL, "invalid pgbackrest info JSON")
	}
	return infoData, nil
}

// RepoStatusError rejects repositories that pgBackRest could not evaluate.
func RepoStatusError(infoData []InfoStanza) error {
	for _, stanza := range infoData {
		for _, repo := range stanza.Repo {
			if !repo.Status.CodePresent {
				return mterrors.New(mtrpcpb.Code_INTERNAL, "missing pgbackrest repository status code")
			}
			if repo.Status.Code < RepoStatusOK || repo.Status.Code > RepoStatusMissingStanzaData {
				return mterrors.New(mtrpcpb.Code_INTERNAL,
					fmt.Sprintf("pgbackrest repo %d status code %d", repo.Key, repo.Status.Code))
			}
		}
	}
	return nil
}
