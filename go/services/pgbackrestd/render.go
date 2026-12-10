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
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"text/template"

	"github.com/multigres/multigres/config"
	"github.com/multigres/multigres/go/common/backup"
	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/tools/fileutil"
)

func (c Config) pgSettings(lock string) map[string]any {
	return map[string]any{
		"LockPath": c.stateSub(lock), "LogPath": c.stateSub("log"), "Pg1SocketPath": c.PGSocketDir,
		"Pg1Port": c.PGPort, "Pg1Path": c.PGData, "Pg1User": c.PGUser,
	}
}

func writeConfig(path, src string, data map[string]any) error {
	t, err := template.New("pgbackrest").Option("missingkey=error").Parse(src)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := t.Execute(&buf, data); err != nil {
		return err
	}
	return fileutil.AtomicWriteFile(path, buf.Bytes(), 0o600)
}

// replaceOnce fails closed if a shared template no longer has the expected setting.
func replaceOnce(body, from, to string) (string, error) {
	if strings.Count(body, from) != 1 {
		return "", fmt.Errorf("pgbackrest template must contain exactly one %q", from)
	}
	return strings.Replace(body, from, to, 1), nil
}

func (c Config) s3STSHost() string {
	return "sts." + c.S3Region + ".api.aws"
}

// renderClientConf writes repo1 settings without repository credentials.
func (c Config) renderClientConf(segmentBytes uint32, encrypted bool) error {
	cfg, err := c.backupConfig()
	if err != nil {
		return err
	}
	repo, err := cfg.PgBackRestConfig(1, backup.InitialRepoGeneration, Stanza)
	if err != nil {
		return err
	}
	if c.LocationType == LocationS3 {
		// A custom endpoint does not disable verification.
		delete(repo, "repo1-s3-verify-tls")
		host, err := cfg.CustomS3EndpointHost()
		if err != nil {
			return err
		}
		if host != "" {
			repo["repo1-s3-endpoint"] = host
		}
		if c.S3SkipTLSVerify {
			repo["repo1-storage-verify-tls"] = "n"
		} else if c.S3CAFile != "" {
			repo["repo1-storage-ca-file"] = c.S3CAFile
		}
		delete(repo, "repo1-s3-sts-host")
		switch c.S3CredSource {
		case CredWebIdentity:
			repo["repo1-s3-key-type"] = "web-id"
			repo["repo1-s3-sts-host"] = c.s3STSHost()
		case CredStatic:
			repo["repo1-s3-key-type"] = "shared"
		case CredAuto:
			// Repository children can override this default through envFor.
			repo["repo1-s3-key-type"] = "auto"
		default:
			return errors.New("invalid S3 credential source")
		}
	}
	if encrypted {
		repo["repo1-cipher-type"] = backup.CipherType
	}
	limit, err := queueMaxBytes(c.ArchiveGetQueueMax)
	if err != nil {
		return err
	}
	data := c.pgSettings(dirLock)
	data["SpoolPath"] = c.stateSub(dirSpool)
	data["RepoConfig"] = repo
	data["RepoCredentials"] = nil
	data["RetentionConfig"] = map[string]string{
		"repo1-retention-diff": backup.RetentionDifferential, "repo1-retention-full": backup.RetentionFull,
		"repo1-retention-full-type": backup.RetentionFullType, "repo1-retention-history": backup.RetentionHistory,
	}
	data["ProcessLimits"] = backup.CurrentProcessLimits()
	data["RewindTaintedFile"] = constants.RewindTaintedFile
	src, err := replaceOnce(config.PgBackRestConfigTmpl, "log-level-file=detail", "log-level-file=off")
	if err != nil {
		return err
	}
	src, err = replaceOnce(src, "archive-async=y", "archive-async=y\narchive-get-queue-max="+strconv.FormatUint(max(limit, 2*uint64(segmentBytes)), 10))
	if err != nil {
		return err
	}
	return writeConfig(c.stateSub(fileClientConf), src, data)
}

func (c Config) renderServerConf() error {
	data := c.pgSettings(dirLock)
	data["ServerCertFile"], data["ServerKeyFile"], data["ServerCAFile"] = constants.PgBackRestCertFiles(c.TLSCertDir)
	data["ServerPort"] = c.serverPort()
	src, err := replaceOnce(config.PgBackRestServerConfigTmpl, "log-path={{.LogPath}}", "log-level-file=off")
	if err != nil {
		return err
	}
	src, err = replaceOnce(src, "tls-server-auth=pgbackrest=*", "tls-server-auth=pgbackrest="+Stanza)
	if err != nil {
		return err
	}
	return writeConfig(c.stateSub(fileServerConf), src, data)
}

func (c Config) pgPassword() (string, error) {
	if c.PGPasswordFile == "" {
		return "", nil
	}
	if !cleanAbsolute(c.PGPasswordFile) {
		return "", errors.New("--pg-password-file must be a clean absolute path")
	}
	raw, err := os.ReadFile(c.PGPasswordFile)
	if err != nil {
		return "", errors.New("cannot read postgres password file (--pg-password-file)")
	}
	pw := strings.TrimRight(string(raw), "\r\n")
	if pw == "" || strings.ContainsAny(pw, "\x00\r\n") {
		return "", errors.New("invalid postgres password file (--pg-password-file)")
	}
	return pw, nil
}

func (c Config) writePgpass() error {
	pw, err := c.pgPassword()
	if err != nil || pw == "" {
		return err
	}
	escape := strings.NewReplacer(`\`, `\\`, `:`, `\:`)
	line := "*:*:*:" + escape.Replace(c.PGUser) + ":" + escape.Replace(pw) + "\n"
	if err := fileutil.AtomicWriteFile(c.stateSub(filePgpass), []byte(line), 0o600); err != nil {
		return errors.New("cannot write private pgpass for --pg-password-file")
	}
	return nil
}

func (c Config) loadCipherPass() (string, error) {
	if c.CipherKeyFile == "" {
		return "", nil
	}
	keys, err := backup.LoadCipherKeys(c.CipherKeyFile)
	if err != nil {
		return "", errors.New("cannot load backup cipher key file")
	}
	pass, ok := keys[int(backup.InitialRepoGeneration)]
	if !ok || pass == "" {
		return "", errors.New("backup cipher key file is missing a generation 1 passphrase")
	}
	return pass, nil
}
