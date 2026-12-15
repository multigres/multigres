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

package clustersetup

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeFakeBinary writes an executable shell script that prints helpText for
// any invocation, standing in for a baseline binary's --help output.
func writeFakeBinary(t *testing.T, helpText string) string {
	t.Helper()
	dir := t.TempDir()
	helpFile := filepath.Join(dir, "help.txt")
	require.NoError(t, os.WriteFile(helpFile, []byte(helpText), 0o644))
	exe := filepath.Join(dir, "fake")
	script := "#!/bin/sh\ncat '" + helpFile + "'\n"
	require.NoError(t, os.WriteFile(exe, []byte(script), 0o755))
	return exe
}

func TestSupportedFlags(t *testing.T) {
	exe := writeFakeBinary(t, "Usage:\n  --grpc-port int   port\n  --pooler-dir string\n  -h, --help\n")

	flags, err := supportedFlags(exe)
	require.NoError(t, err)
	assert.True(t, flags["--grpc-port"])
	assert.True(t, flags["--pooler-dir"])
	assert.True(t, flags["--help"])
	assert.False(t, flags["--unknown"])
}

func TestSupportedFlagsIgnoresMentionsInDescriptions(t *testing.T) {
	exe := writeFakeBinary(t, "  --old-flag string   deprecated: use --new-flag instead\nExample: run --other-flag\n")

	flags, err := supportedFlags(exe)
	require.NoError(t, err)
	assert.True(t, flags["--old-flag"])
	assert.False(t, flags["--new-flag"])
	assert.False(t, flags["--other-flag"])
}

func TestSupportedFlagsNoFlags(t *testing.T) {
	exe := writeFakeBinary(t, "no flags here\n")

	flags, err := supportedFlags(exe)
	require.NoError(t, err)
	assert.Nil(t, flags)
}

func TestDropUnsupportedFlags(t *testing.T) {
	exe := writeFakeBinary(t, "  --grpc-port int\n  --database string\n")

	args := []string{
		"--grpc-port", "1234",
		"--new-flag", "value",
		"--database=postgres",
		"--another-new=x",
		"--bool-new",
		"--grpc-port=5678",
	}
	kept, dropped := dropUnsupportedFlags(exe, args)

	assert.Equal(t, []string{"--grpc-port", "1234", "--database=postgres", "--grpc-port=5678"}, kept)
	assert.Equal(t, []string{"--new-flag", "--another-new", "--bool-new"}, dropped)
}

func TestExecutable(t *testing.T) {
	assert.Equal(t, "multipooler", (&ProcessInstance{Binary: "multipooler"}).executable())
	assert.Equal(t, "/opt/old/multipooler",
		(&ProcessInstance{Binary: "multipooler", BinaryPath: "/opt/old/multipooler"}).executable())
}

func TestNewCommand(t *testing.T) {
	t.Run("current binary keeps the executable and args", func(t *testing.T) {
		p := &ProcessInstance{Binary: "multipooler"}
		cmd := p.newCommand(t.Context(), t, []string{"--grpc-port", "1", "--new-flag", "x"})
		assert.Equal(t, []string{"--grpc-port", "1", "--new-flag", "x"}, cmd.Args[1:])
	})

	t.Run("BinaryPath without Baseline keeps all args", func(t *testing.T) {
		fake := writeFakeBinary(t, "  --grpc-port int\n")
		p := &ProcessInstance{Binary: "multipooler", BinaryPath: fake}
		cmd := p.newCommand(t.Context(), t, []string{"--grpc-port", "1", "--new-flag", "x"})
		assert.Equal(t, fake, cmd.Args[0])
		assert.Equal(t, []string{"--grpc-port", "1", "--new-flag", "x"}, cmd.Args[1:])
	})

	t.Run("baseline drops unsupported flags", func(t *testing.T) {
		fake := writeFakeBinary(t, "  --grpc-port int\n")
		p := &ProcessInstance{Binary: "multipooler", BinaryPath: fake, Baseline: true}
		cmd := p.newCommand(t.Context(), t, []string{"--grpc-port", "1", "--new-flag", "x"})
		assert.Equal(t, fake, cmd.Args[0])
		assert.Equal(t, []string{"--grpc-port", "1"}, cmd.Args[1:])
	})
}

func TestDropUnsupportedFlagsUsesSubcommandHelp(t *testing.T) {
	dir := t.TempDir()
	exe := filepath.Join(dir, "fake")
	script := "#!/bin/sh\nif [ \"$1\" = server ]; then echo '  --pooler-dir string'; else echo 'Usage: fake server'; fi\n"
	require.NoError(t, os.WriteFile(exe, []byte(script), 0o755))

	kept, dropped := dropUnsupportedFlags(exe, []string{"server", "--pooler-dir", "/d", "--new-flag", "x"})

	assert.Equal(t, []string{"server", "--pooler-dir", "/d"}, kept)
	assert.Equal(t, []string{"--new-flag"}, dropped)
}

func TestDropUnsupportedFlagsKeepsValuesStartingWithDashes(t *testing.T) {
	exe := writeFakeBinary(t, "  --pg-initdb-args string\n  --grpc-port int\n")

	args := []string{"--pg-initdb-args", "--no-locale --encoding=UTF8", "--grpc-port", "1", "--new-flag", "--also new"}
	kept, dropped := dropUnsupportedFlags(exe, args)

	assert.Equal(t, []string{"--pg-initdb-args", "--no-locale --encoding=UTF8", "--grpc-port", "1"}, kept)
	assert.Equal(t, []string{"--new-flag"}, dropped)
}

func TestDropUnsupportedFlagsUnknownBinary(t *testing.T) {
	args := []string{"--grpc-port", "1234"}
	kept, dropped := dropUnsupportedFlags(filepath.Join(t.TempDir(), "missing"), args)

	assert.Equal(t, args, kept)
	assert.Empty(t, dropped)
}
