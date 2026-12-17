package buffer

import (
	"testing"
	"time"

	commonconsensus "github.com/multigres/multigres/go/common/consensus"
	"github.com/multigres/multigres/go/tools/viperutil"
)

// The gateway's failover buffer can only help if it outlives the time
// multiorch needs to detect that the primary is gone.
//
// multiorch detects a lost primary through one of two paths:
//
//   - the fast path (LeaderUnhealthy), which fires in a few seconds, and
//   - the backstop (LeaderQuorumWritesStalled), which fires once quorum
//     commits have been stale for DefaultQuorumCommitStaleAfter.
//
// The backstop is the path an unplanned primary loss usually takes, so the
// gateway's buffer window has to cover it. When the buffer gives up first,
// every held query is evicted with MTB02 and the clients all reconnect at
// once against a shard that still has no primary.
//
// See issue #1734.
func TestDefaultsOutlivePrimaryLossDetection(t *testing.T) {
	c := NewConfig(viperutil.NewRegistry())

	if got, want := c.Window.Default(), 30*time.Second; got != want {
		t.Errorf("buffer window default = %s, want %s", got, want)
	}
	if got, want := c.MaxFailoverDuration.Default(), 40*time.Second; got != want {
		t.Errorf("buffer max failover duration default = %s, want %s", got, want)
	}

	// The backstop that detects an unplanned primary loss is the binding
	// constraint: the buffer has to outlive it, otherwise the buffer
	// expires while multiorch is still deciding that the primary is gone.
	if c.MaxFailoverDuration.Default() <= commonconsensus.DefaultQuorumCommitStaleAfter {
		t.Errorf("buffer max failover duration default %s does not outlive the "+
			"primary-loss detection backstop %s", c.MaxFailoverDuration.Default(),
			commonconsensus.DefaultQuorumCommitStaleAfter)
	}

	// The per-request window has to outlive the detection backstop too:
	// a request that arrives just before the primary dies is held for the
	// whole window, and the window is what bounds that hold.
	if c.Window.Default() <= commonconsensus.DefaultQuorumCommitStaleAfter {
		t.Errorf("buffer window default %s does not outlive the primary-loss "+
			"detection backstop %s", c.Window.Default(), commonconsensus.DefaultQuorumCommitStaleAfter)
	}
}
