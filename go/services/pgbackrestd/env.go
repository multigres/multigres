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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode"
)

// envFor builds a fresh child environment. Only repository children receive
// repository credentials. The TLS server's remote workers use its config.
func (c Config) envFor(command, cipherPass string) ([]string, error) {
	env := []string{"PATH=/usr/bin:/bin", "HOME=" + c.StateDir, "LANG=C.UTF-8", "PGPASSFILE=" + c.stateSub(filePgpass)}
	switch command {
	case "server":
		return append(env, "PGBACKREST_CONFIG="+c.stateSub(fileServerConf)), nil
	case "start", "stop", "version":
		return env, nil
	}
	if cipherPass != "" {
		env = append(env, "PGBACKREST_REPO1_CIPHER_PASS="+cipherPass)
	}
	if c.LocationType != LocationS3 {
		return env, nil
	}
	switch c.S3CredSource {
	case CredAuto, CredWebIdentity:
		tokenFile := os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE")
		role := os.Getenv("AWS_ROLE_ARN")
		if c.S3CredSource == CredAuto && (tokenFile == "" || role == "") {
			// With an incomplete web identity environment, use the config's
			// instance metadata default and pass neither AWS variable.
			break
		}
		//nolint:gosec // The launcher supplies this path, not the RPC.
		if info, err := os.Stat(tokenFile); err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			return nil, errors.New("missing or empty AWS_WEB_IDENTITY_TOKEN_FILE")
		}
		if role == "" {
			return nil, errors.New("web identity requires AWS_ROLE_ARN")
		}
		env = append(env, "AWS_ROLE_ARN="+role, "AWS_WEB_IDENTITY_TOKEN_FILE="+tokenFile)
		if c.S3CredSource == CredAuto {
			// Apply the same pgBackRest options as explicit web identity, scoped
			// to this child so overlapping launches share no mutable config.
			env = append(env, "PGBACKREST_REPO1_S3_KEY_TYPE=web-id", "PGBACKREST_REPO1_S3_STS_HOST="+c.s3STSHost())
		}
	case CredStatic:
		for i, key := range []struct{ file, option string }{
			{"AWS_ACCESS_KEY_ID", "PGBACKREST_REPO1_S3_KEY"},
			{"AWS_SECRET_ACCESS_KEY", "PGBACKREST_REPO1_S3_KEY_SECRET"},
			{"AWS_SESSION_TOKEN", "PGBACKREST_REPO1_S3_TOKEN"},
		} {
			raw, err := os.ReadFile(filepath.Join(c.S3StaticKeyDir, key.file))
			if i == 2 && errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("cannot read static credential %s: %w", key.file, err)
			}
			value := strings.TrimRight(string(raw), "\r\n")
			if value == "" && i == 2 {
				continue
			}
			if value == "" || strings.ContainsFunc(value, unicode.IsControl) {
				return nil, fmt.Errorf("invalid static credential %s", key.file)
			}
			env = append(env, key.option+"="+value)
		}
	default:
		return nil, errors.New("invalid S3 credential source")
	}
	return env, nil
}
