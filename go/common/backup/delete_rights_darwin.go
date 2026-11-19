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

//go:build darwin

package backup

import (
	"net"
	"syscall"
)

func readDeleteRights(socket *net.UnixConn, buf, oob []byte) (int, int, int, error) {
	// Darwin's net.ReadMsgUnix marks received descriptors close-on-exec after
	// recvmsg. Hold the fork lock only across that bounded receive.
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	n, on, flags, _, err := socket.ReadMsgUnix(buf, oob)
	return n, on, flags, err
}
