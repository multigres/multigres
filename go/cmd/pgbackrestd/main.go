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

package main

import (
	"log/slog"
	"os"

	"github.com/multigres/multigres/go/cmd/pgbackrestd/command"
	"github.com/multigres/multigres/go/tools/initproc"
)

func main() {
	if initproc.IsInit() {
		os.Exit(initproc.Run(slog.New(slog.NewJSONHandler(os.Stderr, nil)))) //nolint:forbidigo // PID 1 returns its child's status.
	}
	root, logger := command.GetRootCommand()
	if err := root.Execute(); err != nil {
		logger().Error("command execution failed", "error", err)
		os.Exit(1) //nolint:forbidigo // main returns failure to its caller.
	}
}
