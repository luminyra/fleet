package manager

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/resil"
)

const (
	reconcileInterval = time.Second
	recoveryParallel  = 8

	// After a crash or a lost lock, the previous coordinator needs time to
	// notice and to stop its local agents, and a worker that is cut off keeps
	// its agents until their lease ends. Subprocesses end with a coordinator.
	settleShared = 25 * time.Second
	settleLocal  = 3 * time.Second
)

// Reconcile starts the agents that should run but do not, such as after a
// restart or the loss of a worker, and continues interrupted batches. It
// starts processes only: a run that was cut short is never repeated. Call it
// once the workers can connect. It returns when ctx ends and the starts in
// progress have settled.
func (m *Manager) Reconcile(ctx context.Context) error {
	if !m.controls.Settled() {
		if !resil.Sleep(ctx, m.settling()) {
			return nil
		}
	}
	m.resumeBatches()
	var wg sync.WaitGroup
	defer wg.Wait()
	slots := make(chan struct{}, recoveryParallel)
	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()
	for {
		m.retain(ctx)
		due := m.due(time.Now())
		if len(due) > 0 && m.pg != nil && !m.pg.Healthy(ctx) {
			due = nil // the agents have not failed, so do not count it
		}
		for _, id := range due {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return nil
			}
			wg.Go(func() {
				defer func() { <-slots }()
				m.recover(id)
			})
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// settling returns how long an earlier process may still run agents.
func (m *Manager) settling() time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pg != nil {
		return settleShared
	}
	for _, a := range m.agents {
		if a.Node != "" {
			return settleShared
		}
	}
	return settleLocal
}

// startable runs under mu.
func (m *Manager) startable(a *entry, now time.Time) bool {
	return !m.closed && !a.command && a.shouldStart() && a.restarts.Due(now)
}

// due lists the agents to start, those that have waited longest first.
func (m *Manager) due(now time.Time) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var list []*entry
	for _, a := range m.agents {
		if m.startable(a, now) {
			list = append(list, a)
		}
	}
	slices.SortFunc(list, func(a, b *entry) int {
		return cmp.Or(a.restarts.Next().Compare(b.restarts.Next()), cmp.Compare(a.ID, b.ID))
	})
	ids := make([]string, len(list))
	for i, a := range list {
		ids[i] = a.ID
	}
	return ids
}

// recover makes one automatic start. Reserving the agent like any command
// rules out a second start.
func (m *Manager) recover(id string) {
	m.gate.RLock()
	defer m.gate.RUnlock()
	m.mu.Lock()
	a := m.agents[id]
	if a == nil || !m.startable(a, time.Now()) {
		m.mu.Unlock()
		return
	}
	a.command = true
	a.recovering = make(chan struct{})
	a.dropRefusal()
	m.mu.Unlock()
	err := m.launch(a)
	m.mu.Lock()
	if err != nil {
		m.postpone(a, err)
	}
	a.command = false
	close(a.recovering)
	a.recovering = nil
	m.mu.Unlock()
	if err == nil {
		m.audit.RecordAction(context.Background(), id, agent.ActionStart, nil)
	}
}

// postpone runs under mu.
func (m *Manager) postpone(a *entry, err error) {
	code := failureCode(err)
	if errors.Is(err, agent.ErrNoWorker) || errors.Is(err, ErrCatalogUnavailable) {
		a.restarts.Refused(time.Now(), code)
		return
	}
	a.restarts.Failed(time.Now(), code)
	a.warnSuspended()
}

func (a *entry) warnSuspended() {
	if a.restarts.Suspended() {
		slog.Warn("Fleet stopped restarting an agent that keeps failing", "agent", a.ID, "attempts", a.restarts.Describe().Attempts)
	}
}

// dropRefusal forgets the events of the previous start if nothing happened
// since. Waiting for a worker must not push out the agent's history.
func (a *entry) dropRefusal() {
	n := len(a.Events)
	if n >= 2 && a.Events[n-1].Type == "process.failed" && a.Events[n-1].Text == agent.ErrNoWorker.Error() &&
		a.Events[n-2].Type == "process.starting" {
		a.Events = slices.Delete(a.Events, n-2, n)
	}
}

// retain stores the desired states that could not be stored before.
func (m *Manager) retain(ctx context.Context) {
	type state struct {
		a       *entry
		desired string
	}
	var unsaved []state
	m.mu.Lock()
	for _, a := range m.agents {
		if a.unsaved && !a.command {
			unsaved = append(unsaved, state{a, a.Desired})
		}
	}
	m.mu.Unlock()
	for _, v := range unsaved {
		if m.controls.SaveDesired(ctx, v.a.ID, v.desired) != nil {
			return // the next pass tries again
		}
		m.mu.Lock()
		v.a.unsaved = v.a.Desired != v.desired
		m.mu.Unlock()
	}
}
