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

package utils

import (
	"fmt"
	"net"
	"sync"
)

// portIsFree reports whether a listener can be opened on port.
//
// The probe binds the wildcard address because that is what the services under
// test bind (":<port>"). A probe on the loopback address is not good enough: a
// listener holding the wildcard address does not conflict with a bind to
// 127.0.0.1, so a port held by a running service would look free.
func portIsFree(port int) bool {
	l, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return false
	}
	l.Close()
	return true
}

// portReleaser decides whether a port may go back into circulation when the
// test that allocated it finishes.
//
// A test may hand its port to a process that outlives the test: a cluster
// shared by every test in a package is built with the first test's *testing.T,
// so its ports are released when that test ends while its processes keep
// running for the rest of the package. Releasing such a port lets it be handed
// to another test — in another test binary, through the pool server — whose
// service then fails to bind it.
//
// So a port that is still bound when its test finishes is held for the rest of
// the test binary's life, and never probed again. Re-probing it would be wrong:
// a port being unbound does not mean its owner is gone. Tests deliberately stop
// a service and restart it on the same port — the postgres monitor tests leave
// postgres down for seconds at a time — and a port handed back during that
// window is exactly the collision this guards against. Within one test binary
// there is no way to tell that outage apart from a shutdown, so the only safe
// answer is to keep the reservation.
//
// Holding a port costs nothing: ports come from the OS ephemeral range, the
// ports that end up held are the long-lived cluster ones that would be held to
// the end of the run anyway, and the pool server reclaims every port a client
// still holds when that client disconnects at process exit.
type portReleaser struct {
	// probe reports whether a port is free. Replaced in tests.
	probe func(int) bool

	mu   sync.Mutex
	held map[int]struct{}
}

func newPortReleaser() *portReleaser {
	return &portReleaser{
		probe: portIsFree,
		held:  make(map[int]struct{}),
	}
}

// release runs free if nothing is listening on port, and otherwise holds the
// port for the lifetime of the test binary.
func (r *portReleaser) release(port int, free func()) {
	if r.probe(port) {
		free()
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.held[port] = struct{}{}
}

// heldCount reports how many ports are held for the lifetime of the binary.
func (r *portReleaser) heldCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.held)
}
