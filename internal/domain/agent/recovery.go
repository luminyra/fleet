package agent

import (
	"math/rand/v2"
	"time"
)

// Desired states of an agent. One that no operator has started counts as
// stopped.
const (
	DesiredRunning = "running"
	DesiredStopped = "stopped"
)

// Recovery states.
const (
	RecoveryWaiting   = "waiting"
	RecoverySuspended = "suspended"
)

// Recovery describes the next automatic start of an agent that should run
// but does not.
type Recovery struct {
	State string `json:"state"`
	// Reason is a stable code for why the agent is not running.
	Reason string `json:"reason"`
	// Attempts counts the starts that failed or did not last, in a row.
	Attempts int        `json:"attempts"`
	NextAt   *time.Time `json:"nextAt,omitempty"`
}

const (
	maxRestarts   = 8
	stableAfter   = time.Minute // a run this long clears earlier failures
	failureDelay  = 5 * time.Second
	failureLimit  = 5 * time.Minute
	refusalDelay  = 2 * time.Second
	refusalLimit  = time.Minute
	spreadPercent = 25
)

// Restarts decides when an agent that should run is started again. The zero
// value allows a start at once.
type Restarts struct {
	reason             string
	failures, refusals int
	next               time.Time
}

// AfterCoordinator is the state of an agent that ran under an earlier
// coordinator.
func AfterCoordinator() Restarts { return Restarts{reason: "coordinator_restarted"} }

// Failed counts a start that failed because of the agent. After maxRestarts
// in a row the agent waits for an operator.
func (r *Restarts) Failed(now time.Time, reason string) {
	r.failures++
	r.refusals = 0
	r.reason = reason
	r.next = now.Add(delay(failureDelay, failureLimit, r.failures))
}

// Refused postpones a start for which there was no place. That says nothing
// about the agent, so it never suspends it.
func (r *Restarts) Refused(now time.Time, reason string) {
	r.refusals++
	r.reason = reason
	r.next = now.Add(delay(refusalDelay, refusalLimit, r.refusals))
}

// Exited counts a process that ended by itself. ready is when it became
// ready, zero if it never did.
func (r *Restarts) Exited(now, ready time.Time, reason string) {
	if !ready.IsZero() && now.Sub(ready) >= stableAfter {
		r.failures = 0
	}
	r.Failed(now, reason)
}

// Suspended reports whether only an operator may start the agent again.
func (r *Restarts) Suspended() bool { return r.failures >= maxRestarts }

// Due reports whether the agent may be started now.
func (r *Restarts) Due(now time.Time) bool { return !r.Suspended() && !now.Before(r.next) }

// Next returns when the agent may be started.
func (r *Restarts) Next() time.Time { return r.next }

// Describe returns the operator's view.
func (r *Restarts) Describe() *Recovery {
	v := &Recovery{State: RecoveryWaiting, Reason: r.reason, Attempts: r.failures}
	if r.Suspended() {
		v.State = RecoverySuspended
	} else if !r.next.IsZero() {
		at := r.next
		v.NextAt = &at
	}
	return v
}

// delay doubles from first to limit and spreads agents that failed together.
func delay(first, limit time.Duration, attempt int) time.Duration {
	d := first
	for ; attempt > 1 && d < limit; attempt-- {
		d *= 2
	}
	d = min(d, limit)
	return d + rand.N(d*spreadPercent/100)
}
