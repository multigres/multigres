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
	"os"
	"sync"
	"time"
)

// Backoff bounds for the re-probe loop. A port that is still bound is almost
// always a service that is shutting down, so probe often at first and back off
// for the clusters that stay up for a whole package.
const (
	releaseProbeMinInterval = 250 * time.Millisecond
	releaseProbeMaxInterval = 5 * time.Second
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

// portReleaser frees ports only once nothing is listening on them.
//
// A test may hand its port to a process that outlives the test: a cluster
// shared by every test in a package is built with the first test's *testing.T,
// so its ports are released when that test ends while its processes keep
// running for the rest of the package. A process can also take longer to shut
// down than the test waits for. Releasing such a port lets it be handed to
// another test — in another test binary, through the pool server — whose
// service then fails to bind it.
//
// So release is conditional: a port whose listener is gone is freed straight
// away, and a port that is still bound is re-probed in the background until it
// is. A port that is never freed stays allocated for the lifetime of the test
// binary, which is the safe direction: the pool server reclaims every port a
// client still holds when that client disconnects at process exit.
type portReleaser struct {
	// probe reports whether a port is free. Replaced in tests.
	probe func(int) bool
	// minInterval and maxInterval bound the re-probe backoff.
	minInterval, maxInterval time.Duration

	mu      sync.Mutex
	pending map[int]func() // port -> what to run once it is free
	running bool
}

func newPortReleaser() *portReleaser {
	return &portReleaser{
		probe:       portIsFree,
		minInterval: releaseProbeMinInterval,
		maxInterval: releaseProbeMaxInterval,
		pending:     make(map[int]func()),
	}
}

// release runs free as soon as nothing is listening on port: immediately when
// the port is already free, otherwise from the background re-probe loop.
func (r *portReleaser) release(port int, free func()) {
	if r.probe(port) {
		free()
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.pending[port] = free
	if !r.running {
		r.running = true
		go r.reprobe()
	}
}

// pendingCount reports how many ports are waiting to be freed.
func (r *portReleaser) pendingCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pending)
}

// reprobe retries the pending ports until all of them are free, then exits.
// release starts it again when a port needs holding.
func (r *portReleaser) reprobe() {
	interval := r.minInterval
	for {
		time.Sleep(interval)

		r.mu.Lock()
		ports := make([]int, 0, len(r.pending))
		for port := range r.pending {
			ports = append(ports, port)
		}
		r.mu.Unlock()

		freed := 0
		for _, port := range ports {
			if !r.probe(port) {
				continue
			}
			r.mu.Lock()
			free := r.pending[port]
			delete(r.pending, port)
			r.mu.Unlock()
			if free != nil {
				free()
			}
			freed++
		}

		r.mu.Lock()
		if len(r.pending) == 0 {
			r.running = false
			r.mu.Unlock()
			return
		}
		r.mu.Unlock()

		interval = r.nextInterval(interval, freed)
	}
}

// nextInterval returns the delay before the next re-probe round. It backs off
// while nothing is being freed, because a cluster shared by a whole package
// holds its ports for minutes, and resets as soon as a port comes back.
func (r *portReleaser) nextInterval(current time.Duration, freed int) time.Duration {
	if freed > 0 {
		return r.minInterval
	}
	return min(current*2, r.maxInterval)
}

// warnHeldPort reports a port that could not be freed when the test that
// allocated it finished. It writes to stderr rather than t.Logf because the
// re-probe loop outlives the test.
func warnHeldPort(port int, err error) {
	fmt.Fprintf(os.Stderr, "warning: failed to return port %d to pool server: %v\n", port, err)
}
