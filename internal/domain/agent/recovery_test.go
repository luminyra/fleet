package agent_test

import (
	"testing"
	"time"

	"github.com/luminyra/fleet/internal/domain/agent"
)

func TestRestarts(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	r := agent.AfterCoordinator()
	if !r.Due(now) || r.Describe().Reason != "coordinator_restarted" || r.Describe().NextAt != nil {
		t.Fatalf("%+v", r.Describe())
	}
	// A failing agent waits longer each time, then for an operator.
	previous := time.Duration(0)
	attempts := 0
	for ; !r.Suspended(); attempts++ {
		if attempts == 20 {
			t.Fatal("restarts never end")
		}
		r.Failed(now, "failed")
		wait := r.Next().Sub(now)
		if wait < 5*time.Second || wait > 7*time.Minute || wait < previous/2 || r.Due(now) {
			t.Fatalf("attempt %d waits %v", attempts, wait)
		}
		previous = wait
		now = r.Next()
	}
	if v := r.Describe(); attempts != 8 || v.State != agent.RecoverySuspended || v.NextAt != nil || v.Attempts != 8 || r.Due(now.Add(24*time.Hour)) {
		t.Fatalf("after %d attempts: %+v", attempts, v)
	}
	// Missing workers are not the agent's fault.
	r = agent.Restarts{}
	for range 100 {
		r.Refused(now, "no_worker")
		if wait := r.Next().Sub(now); wait < 2*time.Second || wait > 75*time.Second || !r.Due(r.Next()) {
			t.Fatalf("refusal waits %v", wait)
		}
	}
	// Short lives add up, a long one starts over.
	r = agent.Restarts{}
	for range 7 {
		r.Exited(now, now.Add(-time.Second), "exited")
	}
	r.Exited(now, now.Add(-time.Hour), "exited")
	if v := r.Describe(); v.State != agent.RecoveryWaiting || v.Attempts != 1 {
		t.Fatalf("%+v", v)
	}
	for range 7 {
		r.Exited(now, time.Time{}, "exited")
	}
	if !r.Suspended() {
		t.Fatal("an agent that never gets ready is restarted forever")
	}
}
